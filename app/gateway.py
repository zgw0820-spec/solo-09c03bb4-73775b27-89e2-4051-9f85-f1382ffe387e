"""Modbus TCP 网关: 只转发 FC03/FC06, 带短窗合读、写屏障、可延后读与非法地址拆读。

接单顺序与派发语义(本模块的核心约定):
1. 每个下游请求在网关读循环中按字节到达顺序分配单调递增 seq, 进入唯一队列。
2. 调度器只有一个派发协程, 严格按 seq 顺序处理:
   - 读到 FC03: 开启一个长度为 coalesce_window 的"合读短窗", 把窗内连续到达的
     读请求收集为一批; 窗内若到达 FC06, 该写成为"屏障", 提前关窗。
   - 一批读按 Unit ID 分组, 把地址重叠或相邻的区间合并成连续段, 每段按
     单次最多 125 个寄存器切块, 依次向上游 FC03; 全部成功后按各客户端
     原始 TID 回送各自切片。
   - 若某个合读块收到异常码 02(非法地址), 立即把该组拆成原始的逐个读请求
     重发: 能单读成功的请求照常取数, 确实非法的请求把 02 回给对应客户端。
   - 只有整批读(含拆读重试)全部落地后, 才派发屏障写; 写的应答回来后才继续
     处理队列中更晚的请求(包括写之后到达的读)。
3. 可延后读(写提前)语义, 由 defer_ranges 按 Unit ID 配置寄存器闭区间:
   短窗内收到 FC06 时, 先到的 FC03 只有同时满足"同站(Unit 相同)、整段落于
   配置范围内、区间避开写入地址"三个条件才允许延后到写之后; 其余读仍是写前
   必须完成的读。可延后读若与必读读同属一个合读组件(重叠/相邻), 则搭车在
   同一次上游合读里于写前取数; 否则写前不派发, 在写应答/异常回来后再补齐。
   合读报 02 时, 写前只对必读读拆读; 被延后的成员留到写后批次再拆。
   defer_ranges 为空(默认)时本特性完全关闭, 行为与原写屏障一致。
4. 上游同一时刻只有一个在飞事务(ModbusTcpClient 内置锁 + 调度串行),
   因此本地从站/真实 PLC 看到的实收顺序就是网关派发顺序, 可被 /slave/order 核对。
"""

from __future__ import annotations

import asyncio
import itertools
import struct
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from .modbus import (
    EXC_GATEWAY_TARGET_NO_RESPONSE,
    EXC_ILLEGAL_DATA_ADDRESS,
    EXC_ILLEGAL_DATA_VALUE,
    EXC_ILLEGAL_FUNCTION,
    EXC_SLAVE_DEVICE_FAILURE,
    FC_READ_HOLDING,
    FC_WRITE_SINGLE,
    MAX_READ_REGS,
    ModbusError,
    ModbusTcpClient,
    ProtocolError,
    build_exception_pdu,
    build_frame,
    build_read_response_pdu,
    build_write_response_pdu,
    read_frame,
)

# 下游 FC03 请求数量合法范围
MIN_QTY = 1


def parse_defer_ranges(text: str) -> dict[int, list[tuple[int, int]]]:
    """解析"按 Unit ID 指定可延后读寄存器范围"的配置文本。

    语法(分号分隔多条, 单元内逗号分隔多个闭区间):
        "unit:lo-hi,lo-hi;unit:lo-hi;unit:single"
    例: "1:40-59,80-99;2:100-200" 表示 Unit 1 的 [40,59]/[80,99] 闭区间
        与 Unit 2 的 [100,200] 闭区间内的读可在屏障写前延后。
    空串/纯空白返回 {} —— 特性关闭, 沿用原写屏障语义。
    区间端点为寄存器地址, 合法范围 0..65535; 同单元区间自动排序并合并相交段。
    """
    out: dict[int, list[tuple[int, int]]] = {}
    if not text or not text.strip():
        return out
    for clause in text.split(";"):
        clause = clause.strip()
        if not clause:
            continue
        if ":" not in clause:
            raise ValueError(
                f"defer range 配置缺少 'unit:' 前缀: {clause!r}"
            )
        unit_text, ranges_text = clause.split(":", 1)
        unit = int(unit_text.strip())
        if not 0 <= unit <= 255:
            raise ValueError(f"defer range Unit ID 越界(0..255): {unit}")
        parsed: list[tuple[int, int]] = []
        for part in ranges_text.replace("..", "-").split(","):
            part = part.strip()
            if not part:
                continue
            if "-" in part:
                lo_s, hi_s = part.split("-", 1)
                lo, hi = int(lo_s.strip()), int(hi_s.strip())
            else:
                lo = hi = int(part)
            if lo > hi:
                lo, hi = hi, lo
            if not (0 <= lo <= 65535 and 0 <= hi <= 65535):
                raise ValueError(f"defer range 寄存器地址越界: {part!r}")
            parsed.append((lo, hi))
        if parsed:
            parsed.sort()
            merged: list[tuple[int, int]] = []
            for lo, hi in parsed:
                # 仅相交才合并; 相邻段(lo == 上一段 hi+1)保持独立, 避免把
                # 配置中刻意分开的段意外并成一个大段
                if merged and lo <= merged[-1][1]:
                    merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
                else:
                    merged.append((lo, hi))
            out[unit] = merged
    return out


@dataclass
class ClientRequest:
    """一个下游客户端请求(已通过基本合法性检查)。"""

    seq: int
    conn_id: int
    writer: asyncio.StreamWriter
    write_lock: asyncio.Lock
    tid: int  # 客户端原始事务号, 响应必须原样带回
    unit: int
    fc: int
    addr: int
    qty: int = 0          # FC03
    value: int = 0        # FC06
    arrived_wall: float = field(default_factory=time.time)

    @property
    def kind(self) -> str:
        return "read" if self.fc == FC_READ_HOLDING else "write"


class EventLog:
    """网关派发事件环形日志, 供 FastAPI /gateway/events 与自测核对。"""

    def __init__(self, capacity: int = 1000):
        self._events: deque[dict[str, Any]] = deque(maxlen=capacity)
        self._id = itertools.count(1)

    def add(self, kind: str, **fields: Any) -> dict[str, Any]:
        ev = {
            "id": next(self._id),
            "wall": round(time.time(), 6),
            "kind": kind,
            **fields,
        }
        self._events.append(ev)
        return ev

    def all(self) -> list[dict[str, Any]]:
        return list(self._events)

    def since(self, after_id: int) -> list[dict[str, Any]]:
        return [e for e in self._events if e["id"] > after_id]

    def last_id(self) -> int:
        return self._events[-1]["id"] if self._events else 0


@dataclass
class ReadComponent:
    """同一 Unit 下地址重叠/相邻合并出的连续区间 [lo, hi)(寄存器地址, 右开)。"""

    unit: int
    lo: int
    hi: int
    chunks: list[tuple[int, int]]          # 实际向上游发送的 (start, qty), qty<=125
    members: list[ClientRequest]           # 属于该合并段的原始读请求(按接单顺序)


def plan_read_components(
    batch: list[ClientRequest], max_regs: int = MAX_READ_REGS
) -> list[ReadComponent]:
    """把一批读请求规划为若干合读组件。

    规则: 同 Unit; 地址区间重叠或相邻(prev_end == next_start, 整数寄存器
    无空洞)才合并; 合并后的连续区间按 max_regs 切块发上游。
    组件按区间起点排序; 成员保持网关接单(seq)顺序。
    """
    components: list[ReadComponent] = []
    by_unit: dict[int, list[ClientRequest]] = {}
    for req in batch:
        by_unit.setdefault(req.unit, []).append(req)

    for unit, reqs in by_unit.items():
        intervals = sorted(
            ((r.addr, r.addr + r.qty, r) for r in reqs),
            key=lambda x: (x[0], x[1]),
        )
        # 找出重叠/相邻的连通段
        groups: list[list[tuple[int, int, ClientRequest]]] = []
        cur: list[tuple[int, int, ClientRequest]] = []
        cur_lo = cur_hi = 0
        for lo, hi, req in intervals:
            if not cur:
                cur = [(lo, hi, req)]
                cur_lo, cur_hi = lo, hi
            elif lo <= cur_hi:  # 重叠(lo < cur_hi)或相邻(lo == cur_hi)
                cur.append((lo, hi, req))
                if hi > cur_hi:
                    cur_hi = hi
            else:
                groups.append(cur)
                cur = [(lo, hi, req)]
                cur_lo, cur_hi = lo, hi
        if cur:
            groups.append(cur)

        seq_order = {id(r): i for i, r in enumerate(reqs)}
        for group in groups:
            lo = min(item[0] for item in group)
            hi = max(item[1] for item in group)
            chunks: list[tuple[int, int]] = []
            s = lo
            while s < hi:
                q = min(max_regs, hi - s)
                chunks.append((s, q))
                s += q
            members = [item[2] for item in sorted(group, key=lambda it: seq_order[id(it[2])])]
            components.append(
                ReadComponent(unit=unit, lo=lo, hi=hi, chunks=chunks, members=members)
            )

    components.sort(key=lambda c: (c.unit, c.lo))
    return components


async def send_response(
    writer: asyncio.StreamWriter,
    write_lock: asyncio.Lock,
    tid: int,
    unit: int,
    pdu: bytes,
) -> bool:
    """在客户端连接上回送一帧(用客户端原始 TID)。返回是否写入成功。"""
    frame = build_frame(tid, unit, pdu)
    try:
        async with write_lock:
            writer.write(frame)
            await writer.drain()
        return True
    except (OSError, ConnectionError, RuntimeError):
        return False


class CoalescingScheduler:
    """单派发协程 + 合读短窗 + 写屏障 + 拆读恢复。"""

    def __init__(
        self,
        upstream: ModbusTcpClient,
        events: EventLog,
        *,
        window_ms: float = 20.0,
        max_regs: int = MAX_READ_REGS,
        defer_ranges: dict[int, list[tuple[int, int]]] | None = None,
    ):
        self.upstream = upstream
        self.events = events
        self.window = max(0.0, window_ms / 1000.0)
        self.max_regs = max_regs
        # unit -> 可延后读闭区间列表(已排序合并); 为空字典 => 特性关闭
        self.defer_ranges: dict[int, list[tuple[int, int]]] = {
            int(u): [tuple(r) for r in rs] for u, rs in (defer_ranges or {}).items()
        }
        self.queue: asyncio.Queue[ClientRequest] = asyncio.Queue()
        self._task: asyncio.Task[None] | None = None
        self._stopping = False

    def is_deferrable(self, req: ClientRequest, write: ClientRequest) -> bool:
        """短窗内 FC06 屏障下, 先到的 FC03 是否允许延后到写之后。

        三个条件须同时成立:
        1. 同站: 读请求 Unit ID 与写请求 Unit ID 相同;
        2. 整段可延后: 读区间 [addr, addr+qty) 的每个寄存器都落在该 Unit
           配置的某个可延后闭区间内;
        3. 避开写入地址: 读区间不覆盖写地址(覆盖则该读必须在写前完成)。
        """
        if req.unit != write.unit:
            return False
        ranges = self.defer_ranges.get(req.unit)
        if not ranges:
            return False
        lo, hi = req.addr, req.addr + req.qty - 1  # 闭区间端点
        if write.addr in range(req.addr, req.addr + req.qty):
            return False
        for rlo, rhi in ranges:
            if rlo <= lo and hi <= rhi:
                return True
        return False

    def classify_batch(
        self, batch: list[ClientRequest], barrier_write: ClientRequest | None
    ) -> tuple[list[ClientRequest], list[ClientRequest]]:
        """把一批读拆成 (写前必读读, 可延后读)。

        无屏障写或未配置可延后范围时, 全部为必读, 行为与原写屏障一致。
        """
        if barrier_write is None or not self.defer_ranges:
            return list(batch), []
        required: list[ClientRequest] = []
        deferred: list[ClientRequest] = []
        for req in batch:
            (deferred if self.is_deferrable(req, barrier_write) else required).append(req)
        return required, deferred

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="gw-scheduler")

    async def stop(self) -> None:
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass
            self._task = None

    def accept(self, req: ClientRequest) -> None:
        self.queue.put_nowait(req)

    # ---- 主派发循环 -------------------------------------------------------

    async def _run(self) -> None:
        while not self._stopping:
            try:
                first = await self.queue.get()
            except asyncio.CancelledError:
                raise
            except Exception:
                continue
            try:
                if first.fc == FC_WRITE_SINGLE:
                    await self._handle_write(first)
                    continue

                # 读: 打开合读短窗, 收集窗内后续请求
                batch: list[ClientRequest] = [first]
                barrier_write: ClientRequest | None = None
                if self.window > 0:
                    deadline = asyncio.get_running_loop().time() + self.window
                    while True:
                        remaining = deadline - asyncio.get_running_loop().time()
                        if remaining <= 0:
                            break
                        try:
                            nxt = await asyncio.wait_for(
                                self.queue.get(), timeout=remaining
                            )
                        except asyncio.TimeoutError:
                            break
                        if nxt.fc == FC_WRITE_SINGLE:
                            # 写在短窗内到达 => 屏障: 先完成本批必读, 再派发该写
                            barrier_write = nxt
                            break
                        batch.append(nxt)

                required, deferred = self.classify_batch(batch, barrier_write)
                if deferred:
                    self.events.add(
                        "defer_read_classification",
                        barrier_seq=barrier_write.seq,
                        barrier_addr=barrier_write.addr,
                        barrier_unit=barrier_write.unit,
                        required_seqs=[r.seq for r in required],
                        deferred_seqs=[r.seq for r in deferred],
                        deferred_ranges=[
                            {"seq": r.seq, "unit": r.unit, "addr": r.addr, "qty": r.qty}
                            for r in deferred
                        ],
                    )
                if barrier_write is not None and deferred:
                    # 先对整批规划合读组件: 含必读成员的组件(连同搭车的延后读)
                    # 在写前派发; 全部由延后读组成的组件留到写后补齐。
                    deferred_seq_set = {r.seq for r in deferred}
                    pre_components, held_components = self._classify_components(
                        plan_read_components(batch, self.max_regs),
                        deferred_seq_set,
                    )
                    # 写前合读若报 02, 搭车的延后成员会被暂缓, 并入写后补齐
                    pending_from_pre = await self._handle_component_batch(
                        pre_components,
                        barrier_write=barrier_write,
                        phase="pre_barrier",
                        deferred_seqs=deferred_seq_set,
                    )
                    await self._handle_write(barrier_write)
                    # 写结果(应答或异常)回送后, 补齐被延后的读(含写前 02 暂缓的
                    # 搭车成员), 再继续处理队列
                    post_members = [
                        m for c in held_components for m in c.members
                    ] + pending_from_pre
                    self.events.add(
                        "deferred_read_dispatch",
                        barrier_seq=barrier_write.seq,
                        deferred_seqs=[r.seq for r in deferred],
                        post_barrier_member_seqs=[m.seq for m in post_members],
                    )
                    if post_members:
                        post_components = plan_read_components(
                            post_members, self.max_regs
                        )
                        await self._handle_component_batch(
                            post_components,
                            barrier_write=None,
                            phase="post_barrier",
                            deferred_seqs=deferred_seq_set,
                        )
                else:
                    # 无屏障写或无可延后读: 原路径, 整批按规划派发
                    await self._handle_read_batch(batch)
                    if barrier_write is not None:
                        await self._handle_write(barrier_write)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # 派发循环不能因单个请求异常而退出
                self.events.add("scheduler_error", error=repr(exc))

    # ---- 写 ---------------------------------------------------------------

    async def _handle_write(self, req: ClientRequest) -> None:
        self.events.add(
            "dispatch_write",
            seq=req.seq,
            conn=req.conn_id,
            tid=req.tid,
            unit=req.unit,
            addr=req.addr,
            value=req.value,
        )
        try:
            await self.upstream.write_single_register(req.addr, req.value, req.unit)
            self.events.add(
                "upstream_write_ok",
                seq=req.seq,
                upstream_tid=self.upstream.last_tid,
                addr=req.addr,
                value=req.value,
            )
            ok = await send_response(
                req.writer, req.write_lock, req.tid, req.unit,
                build_write_response_pdu(req.addr, req.value),
            )
            self.events.add("reply_write", seq=req.seq, delivered=ok)
        except ModbusError as exc:
            self.events.add(
                "upstream_write_exception",
                seq=req.seq,
                code=exc.code,
                upstream_tid=self.upstream.last_tid,
            )
            await send_response(
                req.writer, req.write_lock, req.tid, req.unit,
                build_exception_pdu(FC_WRITE_SINGLE, exc.code),
            )
        except Exception as exc:
            self.events.add(
                "upstream_write_failed", seq=req.seq, error=repr(exc)
            )
            await send_response(
                req.writer, req.write_lock, req.tid, req.unit,
                build_exception_pdu(FC_WRITE_SINGLE, EXC_GATEWAY_TARGET_NO_RESPONSE),
            )

    # ---- 读批次 -----------------------------------------------------------

    def _classify_components(
        self,
        components: list[ReadComponent],
        deferred_seqs: set[int],
    ) -> tuple[list[ReadComponent], list[ReadComponent]]:
        """按组件成员构成分类:

        - 含至少一个必读成员的组件 => 写前组件(组件内的延后读"搭车"同一次合读);
        - 全部成员都是延后读的组件 => 写后组件(写应答/异常回来后再补齐)。
        """
        pre: list[ReadComponent] = []
        held: list[ReadComponent] = []
        for comp in components:
            if any(m.seq not in deferred_seqs for m in comp.members):
                pre.append(comp)
            else:
                held.append(comp)
        return pre, held

    async def _handle_component_batch(
        self,
        components: list[ReadComponent],
        *,
        barrier_write: ClientRequest | None,
        phase: str,
        deferred_seqs: set[int] | None = None,
    ) -> list[ClientRequest]:
        """派发一组已经规划好的合读组件(写前阶段或写后补齐阶段)。

        deferred_seqs 是 classify_batch 按"原始请求三条件"给出的分类结果,
        合读组件只沿用该分类, 不再对合并后的大区间重新判定。

        返回写前阶段因合读 02 被暂缓、需在写之后补齐拆读的成员。
        """
        if not components:
            return []
        deferred_seqs = deferred_seqs or set()
        all_members = [m for c in components for m in c.members]
        # 写前阶段只把本批组件内真正搭车的成员标记为 held; 写后阶段无 held
        held_seqs = (
            {m.seq for c in components for m in c.members if m.seq in deferred_seqs}
            if phase == "pre_barrier" else set()
        )
        self.events.add(
            "read_batch",
            seq_list=[r.seq for r in all_members],
            conn_list=[r.conn_id for r in all_members],
            batch_size=len(all_members),
            merged=any(len(c.members) > 1 for c in components),
            phase=phase,
            barrier_seq=barrier_write.seq if barrier_write is not None else None,
            held_deferred_seqs=sorted(held_seqs),
            merged_member_seqs=[
                m.seq for c in components if len(c.members) > 1 for m in c.members
            ],
            components=[
                {
                    "unit": c.unit,
                    "start": c.lo,
                    "end": c.hi,
                    "span": c.hi - c.lo,
                    "chunks": c.chunks,
                    "member_seqs": [m.seq for m in c.members],
                    "member_ranges": [
                        {"seq": m.seq, "addr": m.addr, "qty": m.qty, "tid": m.tid}
                        for m in c.members
                    ],
                }
                for c in components
            ],
        )
        pending: list[ClientRequest] = []
        for comp in components:
            pending.extend(
                await self._handle_component(
                    comp,
                    pre_barrier=phase == "pre_barrier",
                    held_seqs=held_seqs,
                )
            )
        return pending

    async def _handle_read_batch(
        self,
        batch: list[ClientRequest],
        *,
        barrier_write: ClientRequest | None = None,
        deferred_seqs: set[int] | None = None,
    ) -> None:
        """无延后分类时的常规批次路径(保持原写屏障语义)。"""
        components = plan_read_components(batch, self.max_regs)
        deferred_seqs = deferred_seqs or set()
        self.events.add(
            "read_batch",
            seq_list=[r.seq for r in batch],
            conn_list=[r.conn_id for r in batch],
            batch_size=len(batch),
            merged=any(len(c.members) > 1 for c in components),
            phase="normal",
            barrier_seq=barrier_write.seq if barrier_write is not None else None,
            held_deferred_seqs=sorted(deferred_seqs),
            merged_member_seqs=[
                m.seq for c in components if len(c.members) > 1 for m in c.members
            ],
            components=[
                {
                    "unit": c.unit,
                    "start": c.lo,
                    "end": c.hi,
                    "span": c.hi - c.lo,
                    "chunks": c.chunks,
                    "member_seqs": [m.seq for m in c.members],
                    "member_ranges": [
                        {"seq": m.seq, "addr": m.addr, "qty": m.qty, "tid": m.tid}
                        for m in c.members
                    ],
                }
                for c in components
            ],
        )
        for comp in components:
            await self._handle_component(
                comp,
                pre_barrier=barrier_write is not None,
                held_seqs=deferred_seqs,
            )

    async def _handle_component(
        self,
        comp: ReadComponent,
        *,
        pre_barrier: bool = False,
        held_seqs: set[int] | None = None,
    ) -> list[ClientRequest]:
        """派发一个合读组件。

        返回写前合读报 02 时被暂缓、需要在屏障写之后补齐拆读的成员;
        其他情况返回空列表。
        """
        # pre_barrier=True: 本组件在屏障写之前派发; held_seqs 内的成员是
        # "搭车"的可延后读(与必读读同组件)。合读报 02 时, 写前只拆必读成员。
        held_seqs = held_seqs or set()
        # 先尝试整块合读(可能切成多个 <=125 的上游读)
        buffer: dict[int, int] = {}
        try:
            for start, qty in comp.chunks:
                self.events.add(
                    "coalesced_upstream_read",
                    unit=comp.unit,
                    addr=start,
                    qty=qty,
                    chunk_count=len(comp.chunks),
                    member_seqs=[m.seq for m in comp.members],
                    hitchhiker_seqs=[m.seq for m in comp.members if m.seq in held_seqs],
                )
                regs = await self.upstream.read_holding_registers(start, qty, comp.unit)
                self.events.add(
                    "coalesced_upstream_read_ok",
                    unit=comp.unit,
                    addr=start,
                    qty=qty,
                    upstream_tid=self.upstream.last_tid,
                )
                for i, value in enumerate(regs):
                    buffer[start + i] = value
        except ModbusError as exc:
            if exc.code == EXC_ILLEGAL_DATA_ADDRESS:
                if pre_barrier:
                    # 写前 02: 只拆必须先完成的读; 可延后成员留到写后批次再拆
                    required_members = [m for m in comp.members if m.seq not in held_seqs]
                    held_members = [m for m in comp.members if m.seq in held_seqs]
                    self.events.add(
                        "coalesce_illegal_address_split",
                        unit=comp.unit,
                        component_start=comp.lo,
                        component_end=comp.hi,
                        failed_chunk=next(
                            (ch for ch in comp.chunks if ch[0] not in buffer),
                            comp.chunks[0],
                        ),
                        code=exc.code,
                        member_seqs=[m.seq for m in comp.members],
                        split_now_seqs=[m.seq for m in required_members],
                        split_held_seqs=[m.seq for m in held_members],
                        pre_barrier=True,
                    )
                    await self._split_retry(required_members)
                    # 搭车的延后成员不在写前拆, 交回主循环在写之后补齐
                    return held_members
                # 写后批次(无屏障): 全部成员逐个拆读
                self.events.add(
                    "coalesce_illegal_address_split",
                    unit=comp.unit,
                    component_start=comp.lo,
                    component_end=comp.hi,
                    failed_chunk=next(
                        (ch for ch in comp.chunks if ch[0] not in buffer),
                        comp.chunks[0],
                    ),
                    code=exc.code,
                    member_seqs=[m.seq for m in comp.members],
                    split_now_seqs=[m.seq for m in comp.members],
                    split_held_seqs=[],
                    pre_barrier=False,
                )
                await self._split_retry(comp.members)
                return []
            self.events.add(
                "coalesced_read_exception",
                unit=comp.unit,
                code=exc.code,
                member_seqs=[m.seq for m in comp.members],
            )
            for req in comp.members:
                await send_response(
                    req.writer, req.write_lock, req.tid, req.unit,
                    build_exception_pdu(FC_READ_HOLDING, exc.code),
                )
            return []
        except Exception as exc:
            self.events.add(
                "coalesced_read_failed",
                unit=comp.unit,
                error=repr(exc),
                member_seqs=[m.seq for m in comp.members],
            )
            for req in comp.members:
                await send_response(
                    req.writer, req.write_lock, req.tid, req.unit,
                    build_exception_pdu(
                        FC_READ_HOLDING, EXC_GATEWAY_TARGET_NO_RESPONSE
                    ),
                )
            return []

        # 合读全部成功: 按各客户端原始区间切片, 用各自原始 TID 回送
        for req in comp.members:
            try:
                data = [buffer[req.addr + i] for i in range(req.qty)]
            except KeyError:
                self.events.add("slice_error", seq=req.seq)
                await send_response(
                    req.writer, req.write_lock, req.tid, req.unit,
                    build_exception_pdu(FC_READ_HOLDING, EXC_SLAVE_DEVICE_FAILURE),
                )
                continue
            ok = await send_response(
                req.writer, req.write_lock, req.tid, req.unit,
                build_read_response_pdu(data),
            )
            self.events.add(
                "reply_read",
                seq=req.seq,
                tid=req.tid,
                addr=req.addr,
                qty=req.qty,
                delivered=ok,
                source="coalesced",
            )
        return []

    async def _split_retry(self, members: list[ClientRequest]) -> None:
        """拆读: 按接单顺序把每个原始读请求单独发往上游并回送各自结果。"""
        for req in members:
            self.events.add(
                "split_upstream_read",
                seq=req.seq,
                tid=req.tid,
                unit=req.unit,
                addr=req.addr,
                qty=req.qty,
            )
            try:
                data = await self.upstream.read_holding_registers(
                    req.addr, req.qty, req.unit
                )
                self.events.add(
                    "split_upstream_read_ok",
                    seq=req.seq,
                    upstream_tid=self.upstream.last_tid,
                    addr=req.addr,
                    qty=req.qty,
                )
                ok = await send_response(
                    req.writer, req.write_lock, req.tid, req.unit,
                    build_read_response_pdu(data),
                )
                self.events.add(
                    "reply_read",
                    seq=req.seq,
                    tid=req.tid,
                    addr=req.addr,
                    qty=req.qty,
                    delivered=ok,
                    source="split",
                )
            except ModbusError as exc:
                self.events.add(
                    "split_upstream_read_exception",
                    seq=req.seq,
                    code=exc.code,
                    upstream_tid=self.upstream.last_tid,
                )
                await send_response(
                    req.writer, req.write_lock, req.tid, req.unit,
                    build_exception_pdu(FC_READ_HOLDING, exc.code),
                )
            except Exception as exc:
                self.events.add(
                    "split_upstream_read_failed", seq=req.seq, error=repr(exc)
                )
                await send_response(
                    req.writer, req.write_lock, req.tid, req.unit,
                    build_exception_pdu(
                        FC_READ_HOLDING, EXC_GATEWAY_TARGET_NO_RESPONSE
                    ),
                )


class GatewayServer:
    """下游 Modbus TCP 服务端 + 调度器 + 上游客户端的组装。"""

    def __init__(
        self,
        listen_host: str,
        listen_port: int,
        upstream_host: str,
        upstream_port: int,
        *,
        window_ms: float = 20.0,
        max_regs: int = MAX_READ_REGS,
        defer_ranges: dict[int, list[tuple[int, int]]] | None = None,
    ):
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.upstream = ModbusTcpClient(upstream_host, upstream_port)
        self.events = EventLog()
        self.defer_ranges = defer_ranges or {}
        self.scheduler = CoalescingScheduler(
            self.upstream,
            self.events,
            window_ms=window_ms,
            max_regs=max_regs,
            defer_ranges=self.defer_ranges,
        )
        self._server: asyncio.AbstractServer | None = None
        self._conn_counter = itertools.count(1)

    async def start(self) -> asyncio.AbstractServer:
        self.scheduler.start()
        self._server = await asyncio.start_server(
            self._handle_client, self.listen_host, self.listen_port
        )
        self.events.add(
            "gateway_start",
            listen=f"{self.listen_host}:{self.listen_port}",
            upstream=f"{self.upstream.host}:{self.upstream.port}",
            window_ms=self.scheduler.window * 1000,
            max_regs=self.scheduler.max_regs,
            defer_read_ranges={
                str(unit): [list(r) for r in ranges]
                for unit, ranges in self.defer_ranges.items()
            },
            defer_read_enabled=bool(self.defer_ranges),
        )
        return self._server

    async def serve_forever(self) -> None:
        await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except Exception:
                pass
        await self.scheduler.stop()
        await self.upstream.close()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        conn_id = next(self._conn_counter)
        write_lock = asyncio.Lock()
        peer = writer.get_extra_info("peername")
        self.events.add("client_connect", conn=conn_id, peer=str(peer))
        try:
            while True:
                try:
                    tid, unit, pdu = await read_frame(reader)
                except asyncio.IncompleteReadError:
                    break
                except ProtocolError as exc:
                    self.events.add("bad_frame", conn=conn_id, error=str(exc))
                    break
                if not pdu:
                    break
                fc = pdu[0]

                if fc == FC_READ_HOLDING and len(pdu) == 5:
                    addr, qty = struct.unpack(">HH", pdu[1:5])
                    if not (MIN_QTY <= qty <= MAX_READ_REGS):
                        self.events.add(
                            "reject_read_qty",
                            conn=conn_id, tid=tid, addr=addr, qty=qty,
                        )
                        await send_response(
                            writer, write_lock, tid, unit,
                            build_exception_pdu(FC_READ_HOLDING, EXC_ILLEGAL_DATA_VALUE),
                        )
                        continue
                    req = ClientRequest(
                        seq=-1, conn_id=conn_id, writer=writer,
                        write_lock=write_lock, tid=tid, unit=unit,
                        fc=fc, addr=addr, qty=qty,
                    )
                    self._admit(req)

                elif fc == FC_WRITE_SINGLE and len(pdu) == 5:
                    addr, value = struct.unpack(">HH", pdu[1:5])
                    req = ClientRequest(
                        seq=-1, conn_id=conn_id, writer=writer,
                        write_lock=write_lock, tid=tid, unit=unit,
                        fc=fc, addr=addr, value=value,
                    )
                    self._admit(req)

                else:
                    # 需求: 只转发功能码 03 和 06; 其余在网关直接拒绝, 不上游
                    self.events.add(
                        "reject_unsupported_fc",
                        conn=conn_id, tid=tid, fc=fc, pdu_len=len(pdu),
                    )
                    await send_response(
                        writer, write_lock, tid, unit,
                        build_exception_pdu(fc, EXC_ILLEGAL_FUNCTION),
                    )
        except (ConnectionError, OSError, asyncio.CancelledError):
            pass
        except Exception as exc:
            self.events.add("connection_error", conn=conn_id, error=repr(exc))
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except (OSError, ConnectionError):
                pass
            self.events.add("client_disconnect", conn=conn_id)

    def _admit(self, req: ClientRequest) -> None:
        # seq 在事件日志里由网关统一分配; ClientRequest.seq 用调度器侧计数
        req.seq = self.scheduler_next_seq()
        self.events.add(
            "accept",
            seq=req.seq,
            conn=req.conn_id,
            tid=req.tid,
            unit=req.unit,
            fc=req.fc,
            request_kind=req.kind,
            addr=req.addr,
            qty=req.qty,
            value=req.value,
        )
        self.scheduler.accept(req)

    def scheduler_next_seq(self) -> int:
        if not hasattr(self, "_seq_counter"):
            self._seq_counter = itertools.count(0)
        return next(self._seq_counter)
