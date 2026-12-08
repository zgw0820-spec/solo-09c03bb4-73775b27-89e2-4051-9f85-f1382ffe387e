#!/usr/bin/env python3
"""合读网关自测脚本: 合读 / 拆读 / 接单顺序屏障 / 功能码过滤 / 125 上限。

两种模式:
  python3 scripts/selftest.py inproc
      单进程内启动本地从站 + 网关(仅依赖标准库 + app 包), 跑全部断言。
  python3 scripts/selftest.py http [API_BASE] [GW_MODBUS_HOST:PORT]
      对已经用 Docker Compose 或 uvicorn 启动的 FastAPI 栈做黑盒核对,
      并直接用裸 Modbus 帧验证 TID 回带与非 03/06 过滤。

退出码: 0=全部通过; 1=存在失败。
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import struct
import sys
import time
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

SLAVE_PORT = int(os.getenv("SELFTEST_SLAVE_PORT", "15050"))
GW_PORT = int(os.getenv("SELFTEST_GW_PORT", "15020"))
API_BASE = os.getenv("SELFTEST_API_BASE", "http://127.0.0.1:18000")
GW_RAW = os.getenv("SELFTEST_GW_RAW", f"127.0.0.1:{GW_PORT}")


class Suite:
    def __init__(self, name: str):
        self.name = name
        self.passed = 0
        self.failed = 0
        self.failures: list[str] = []

    def check(self, cond: bool, title: str, detail: str = "") -> None:
        if cond:
            self.passed += 1
            print(f"  [PASS] {title}")
        else:
            self.failed += 1
            self.failures.append(f"{title} :: {detail}")
            print(f"  [FAIL] {title}\n         {detail}")

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===")

    def summary(self) -> int:
        print(f"\n--- {self.name}: {self.passed} passed, {self.failed} failed ---")
        for f in self.failures:
            print(f"  FAILED: {f}")
        return 1 if self.failed else 0


# ---------------------------------------------------------------------------
# 裸 Modbus 辅助
# ---------------------------------------------------------------------------

def mbap(tid: int, unit: int, pdu: bytes) -> bytes:
    return struct.pack(">HHHB", tid & 0xFFFF, 0, 1 + len(pdu), unit) + pdu


def raw_read_pdu(addr: int, qty: int) -> bytes:
    return struct.pack(">BHH", 0x03, addr, qty)


def raw_write_pdu(addr: int, value: int, fc: int = 0x06) -> bytes:
    return struct.pack(">BHH", fc, addr, value)


async def raw_roundtrip(host: str, port: int, frames: list[bytes],
                        timeout: float = 6.0) -> list[tuple[int, int, bytes]]:
    """在一条 TCP 连接上发送若干帧(可指定任意 TID), 按帧读回响应。"""
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(host, port), timeout=timeout
    )
    try:
        for f in frames:
            writer.write(f)
        await writer.drain()
        responses: list[tuple[int, int, bytes]] = []
        for _ in frames:
            prefix = await asyncio.wait_for(reader.readexactly(6), timeout=timeout)
            tid, pid, length = struct.unpack(">HHH", prefix)
            body = await asyncio.wait_for(reader.readexactly(length), timeout=timeout)
            responses.append((tid, body[0], body[1:]))
        return responses
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:
            pass


def exception_code(pdu: bytes) -> int | None:
    if pdu and (pdu[0] & 0x80):
        return pdu[1] if len(pdu) > 1 else None
    return None


def read_data(pdu: bytes) -> list[int]:
    bc = pdu[1]
    return list(struct.unpack(f">{bc // 2}H", pdu[2:2 + bc]))


# ---------------------------------------------------------------------------
# 顺序痕迹核对
# ---------------------------------------------------------------------------

def gateway_upstream_calls(events: list[dict[str, Any]]) -> list[tuple[str, int, int, int | None]]:
    """从网关事件重建"实际发往上游"的调用序列(事件按 id 即派发顺序)。

    返回 [(kind, addr, arg, seq_marker)]; read 的 arg=qty, write 的 arg=value。
    """
    calls: list[tuple[str, int, int, Any]] = []
    for e in events:
        k = e.get("kind")
        if k == "coalesced_upstream_read":
            calls.append(("read", e["addr"], e["qty"], e.get("member_seqs")))
        elif k == "split_upstream_read":
            calls.append(("read", e["addr"], e["qty"], e.get("seq")))
        elif k == "dispatch_write":
            calls.append(("write", e["addr"], e["value"], e.get("seq")))
    return calls


def slave_call_seq(order: list[dict[str, Any]]) -> list[tuple[str, int, int]]:
    out = []
    for e in order:
        if e["fc"] == 3:
            out.append(("read", e["addr"], e["qty"]))
        elif e["fc"] == 6:
            out.append(("write", e["addr"], e["value"]))
    return out


def verify_accept_order_invariants(suite: Suite, events: list[dict[str, Any]],
                                   title_prefix: str) -> None:
    """按网关接单 seq 核对写屏障语义(事件因果顺序), 感知可延后读。

    - 普通读(seq<写): 所有上游/回送事件必须早于写派发;
    - 被分类为可延后的读(seq<写): 要么搭车在写前全部完成, 要么首个上游派发
      晚于写应答; 写派发与写应答之间不允许有它的任何事件;
    - 后到读(seq>写): 首个上游派发必须晚于写应答。
    """
    accepts = [e for e in events if e.get("kind") == "accept"]
    seqs = [e["seq"] for e in accepts]
    if not seqs:
        suite.check(False, f"{title_prefix} 存在 accept 事件")
        return

    # 屏障写 seq -> 该屏障下被标记可延后的读 seq 集合
    deferred_map: dict[int, set[int]] = {}
    for e in events:
        if e.get("kind") == "defer_read_classification":
            deferred_map[e["barrier_seq"]] = set(e.get("deferred_seqs") or [])
    # 实际搭车(写前随必读合读完成)的读 seq 集合
    hitchhiked_seqs: set[int] = set()
    for e in events:
        if e.get("kind") == "coalesced_upstream_read" and e.get("hitchhiker_seqs"):
            hitchhiked_seqs.update(e["hitchhiker_seqs"])
    # 写前合读 02 被暂缓、拆读留到写后的读 seq 集合
    held_split_seqs: set[int] = set()
    for e in events:
        if (e.get("kind") == "coalesce_illegal_address_split"
                and e.get("pre_barrier") is True):
            held_split_seqs.update(e.get("split_held_seqs") or [])

    def ids_for_read(seq: int) -> list[int]:
        ids: list[int] = []
        for e in events:
            k = e.get("kind")
            if k in ("coalesced_upstream_read", "coalesced_upstream_read_ok"):
                if seq in (e.get("member_seqs") or []):
                    ids.append(e["id"])
            elif k in ("split_upstream_read", "split_upstream_read_ok",
                       "split_upstream_read_exception", "split_upstream_read_failed",
                       "reply_read"):
                if e.get("seq") == seq:
                    ids.append(e["id"])
        return ids

    def first_dispatch_id(seq: int) -> int | None:
        ds = [
            e["id"] for e in events
            if e.get("kind") in ("coalesced_upstream_read", "split_upstream_read")
            and (
                (e.get("kind") == "coalesced_upstream_read"
                 and seq in (e.get("member_seqs") or []))
                or (e.get("kind") == "split_upstream_read" and e.get("seq") == seq)
            )
        ]
        return min(ds) if ds else None

    writes = [e for e in events if e.get("kind") == "dispatch_write"]
    all_ok = True
    detail = []
    for w in writes:
        wseq = w["seq"]
        wid = w["id"]
        held = deferred_map.get(wseq, set())
        comp = [e for e in events if e.get("kind") in
                ("upstream_write_ok", "upstream_write_exception", "upstream_write_failed")
                and e.get("seq") == wseq]
        if not comp:
            all_ok = False
            detail.append(f"write seq={wseq} 缺少完成事件")
            continue
        wok_id = min(e["id"] for e in comp)
        for rseq in seqs:
            if rseq == wseq:
                continue
            rids = ids_for_read(rseq)
            if not rids:
                continue
            first_dispatch = first_dispatch_id(rseq)
            if rseq < wseq:
                if rseq in held:
                    # 可延后读: 三种合法形态
                    #  (a) 搭车合读成功, 写前全部完成;
                    #  (b) 搭车合读 02 被暂缓: 写前只有合读, 首个拆读晚于写应答;
                    #  (c) 未搭车: 首个上游派发晚于写应答。
                    if max(rids) < wid:
                        if rseq not in hitchhiked_seqs:
                            all_ok = False
                            detail.append(
                                f"可延后读 seq={rseq} 写前完成但未见 hitchhiker 标记")
                        continue
                    if rseq in held_split_seqs:
                        # 合读(写前) + 拆读(写后): 首个拆读派发必须晚于写应答
                        split_dispatch = [
                            e["id"] for e in events
                            if e.get("kind") == "split_upstream_read"
                            and e.get("seq") == rseq
                        ]
                        if split_dispatch and min(split_dispatch) > wok_id:
                            continue
                        all_ok = False
                        detail.append(
                            f"暂缓读 seq={rseq} 的写后拆读未晚于写应答"
                            f"(拆读={split_dispatch}, 写应答={wok_id})")
                    elif first_dispatch is not None and first_dispatch > wok_id:
                        continue
                    else:
                        all_ok = False
                        detail.append(
                            f"可延后读 seq={rseq} 未搭车且事件插入写区间"
                            f"(派发={first_dispatch}, 写派发={wid}, 写应答={wok_id})")
                elif max(rids) >= wid:
                    # 普通先到读: 其所有上游/回送事件必须早于写派发
                    all_ok = False
                    detail.append(
                        f"读 seq={rseq}(事件max={max(rids)}) 晚于写 seq={wseq} 派发(id={wid})")
            else:
                # 后到的读: 其首个上游派发必须晚于写应答
                if first_dispatch is not None and first_dispatch <= wok_id:
                    all_ok = False
                    detail.append(
                        f"后到读 seq={rseq}(派发id={first_dispatch}) 早于写 seq={wseq} 应答(id={wok_id})")
    suite.check(all_ok, f"{title_prefix} 接单顺序屏障不变量(先读先完成/可延后让行/后读等写应答)",
                "; ".join(detail))


def check_trace_matches_slave(suite: Suite, events: list[dict[str, Any]],
                              order: list[dict[str, Any]], title: str) -> None:
    gw_calls = [(k, a, arg) for (k, a, arg, _marker) in gateway_upstream_calls(events)]
    sl_calls = slave_call_seq(order)
    suite.check(
        gw_calls == sl_calls,
        f"{title} 网关派发序列 == 从站实收序列 ({len(gw_calls)} 次上游调用)",
        f"gw={gw_calls}\n         slave={sl_calls}",
    )


# ---------------------------------------------------------------------------
# inproc 模式
# ---------------------------------------------------------------------------

async def run_inproc() -> int:
    from app.gateway import GatewayServer
    from app.slave import SlaveState, run_modbus_server
    from app.trial import DEMO_OPERATIONS, burst_operations, run_concurrent, run_pipelined

    suite = Suite("inproc 自测")
    state = SlaveState()  # 默认非法区间 12..15, 寄存器值 = addr+1
    slave_server = await run_modbus_server(state, "127.0.0.1", SLAVE_PORT)
    gw = GatewayServer("127.0.0.1", GW_PORT, "127.0.0.1", SLAVE_PORT, window_ms=25.0)
    await gw.start()
    await asyncio.sleep(0.3)

    try:
        # T1: 原始 TID 回带 + 基本 FC03/06 转发(写高地址, 避免污染后续 pattern 断言)
        suite.section("T1 原事务号回带与基础转发")
        frames = [
            mbap(0x1111, 1, raw_read_pdu(0, 2)),
            mbap(0x2222, 1, raw_read_pdu(100, 1)),
            mbap(0x3333, 1, raw_write_pdu(900, 0xABCD)),
        ]
        resps = await raw_roundtrip("127.0.0.1", GW_PORT, frames)
        by_tid = {t: (u, p) for t, u, p in resps}
        suite.check(set(by_tid) == {0x1111, 0x2222, 0x3333},
                    "三个自定义 TID 均原样回带", f"tids={[hex(t) for t in by_tid]}")
        p1 = by_tid.get(0x1111, (0, b""))[1]
        suite.check(exception_code(p1) is None and read_data(p1) == [1, 2],
                    "TID=0x1111 读 addr0 qty2 数据为 [1,2]", f"pdu={p1.hex()}")
        p2 = by_tid.get(0x2222, (0, b""))[1]
        suite.check(exception_code(p2) is None and read_data(p2) == [101],
                    "TID=0x2222 读 addr100 数据为 [101]", f"pdu={p2.hex()}")
        p3 = by_tid.get(0x3333, (0, b""))[1]
        suite.check(exception_code(p3) is None and p3 == raw_write_pdu(900, 0xABCD),
                    "TID=0x3333 FC06 回显请求", f"pdu={p3.hex()}")
        suite.check(state.read_regs(900, 1)[0] == 0xABCD, "从站寄存器 900 已被写入 0xABCD")

        # T2: 相邻/重叠读在同一短窗合为一次上游读, 各自切片正确
        suite.section("T2 短窗合读(重叠/相邻)")
        state.reset_demo()  # 恢复 pattern 地图与默认非法区(12..15), 并清空顺序
        marker = gw.events.last_id()
        ops_t2 = [
            {"op": "read", "addr": 0, "qty": 8, "label": "A[0,8)"},
            {"op": "read", "addr": 8, "qty": 4, "label": "B[8,12)相邻"},
            {"op": "read", "addr": 4, "qty": 4, "label": "C[4,8)重叠"},
        ]
        r2 = await run_pipelined("127.0.0.1", GW_PORT, ops_t2)
        order2 = state.get_order()
        ev2 = gw.events.since(marker)
        suite.check(len(order2) == 1, "三个读只产生 1 次上游 FC03(合并 [0,12))",
                    f"slave order={slave_call_seq(order2)}")
        suite.check(order2 and order2[0]["addr"] == 0 and order2[0]["qty"] == 12
                    and order2[0]["result"] == "ok",
                    "合读参数 addr=0 qty=12 且成功",
                    json.dumps(order2, ensure_ascii=False))
        suite.check([r.ok for r in r2] == [True, True, True], "三个客户端请求均成功")
        suite.check(r2[0].data == [1, 2, 3, 4, 5, 6, 7, 8], "A 拿到自己的 [0,8) 切片")
        suite.check(r2[1].data == [9, 10, 11, 12], "B 拿到自己的 [8,12) 切片")
        suite.check(r2[2].data == [5, 6, 7, 8], "C 拿到自己的 [4,8) 切片")
        suite.check(all(r.client_tid for r in r2), "各客户端响应携带各自原 TID(客户端分配)")
        suite.check(any(e.get("kind") == "read_batch" and e.get("merged") for e in ev2),
                    "网关事件记录 read_batch.merged=true")
        check_trace_matches_slave(suite, ev2, order2, "T2")

        # T3: 合读遇非法地址 -> 拆读, 好请求取数, 坏请求收 02, 写在拆读后
        suite.section("T3 合读非法地址 -> 拆读 + 写屏障 + 写后读")
        state.reset_demo()
        marker = gw.events.last_id()
        t0 = time.perf_counter()
        r3 = await run_pipelined("127.0.0.1", GW_PORT, [dict(o) for o in DEMO_OPERATIONS])
        elapsed = time.perf_counter() - t0
        order3 = state.get_order()
        ev3 = gw.events.since(marker)
        by_label = {r.label: r for r in r3}
        expected_seq = [
            ("read", 0, 16),    # 合并 [0,16) 命中非法 12..15 -> 02
            ("read", 0, 8),     # 拆 R1
            ("read", 8, 4),     # 拆 R2
            ("read", 12, 4),    # 拆 R3(仍非法 -> 02)
            ("write", 100, 0x1234),
            ("read", 0, 4),     # R4 写后读
        ]
        actual_seq = slave_call_seq(order3)
        suite.check(actual_seq == expected_seq,
                    "从站实收顺序精确为: 合读16 -> 拆读8/4/4 -> 写100 -> 读0x4",
                    f"expected={expected_seq}\n         actual={actual_seq}")
        results_map = [
            ("R1-趋势图读0-7", True, None, [a + 1 for a in range(0, 8)]),
            ("R2-控制台读8-11", True, None, [a + 1 for a in range(8, 12)]),
            ("R3-读非法区12-15", False, 2, None),
            ("W1-控制台写100", True, None, None),
            ("R4-写后读0-3", True, None, [a + 1 for a in range(0, 4)]),
        ]
        for label, want_ok, want_code, want_data in results_map:
            r = by_label.get(label)
            ok = r is not None and r.ok == want_ok
            detail = "" if r is None else r.to_dict()
            if want_code is not None:
                ok = ok or (r is not None and not r.ok and r.exception_code == want_code)
                suite.check(r is not None and r.exception_code == want_code,
                            f"{label} 返回异常码 0x{want_code:02X}", str(detail))
            elif want_data is not None:
                suite.check(ok and r.data == want_data,
                            f"{label} 数据正确 {want_data[:4]}...", str(detail))
            else:
                suite.check(ok, f"{label} 成功", str(detail))
        suite.check(state.read_regs(100, 1)[0] == 0x1234, "从站 addr100 = 0x1234(屏障写已落地)")
        suite.check(any(e.get("kind") == "coalesce_illegal_address_split" for e in ev3),
                    "网关记录 coalesce_illegal_address_split 事件")
        split_events = [e for e in ev3 if e.get("kind") == "split_upstream_read"]
        suite.check([(e["addr"], e["qty"]) for e in split_events] == [(0, 8), (8, 4), (12, 4)],
                    "拆读按接单顺序发出三个原始区间")
        verify_accept_order_invariants(suite, ev3, "T3")
        check_trace_matches_slave(suite, ev3, order3, "T3")
        print(f"         (T3 端到端耗时 {elapsed*1000:.1f} ms, 合读窗 25ms)")

        # T4: 非 03/06 功能码在网关被拒且不上游; 超 125 数量被网关拒
        suite.section("T4 只转发 FC03/06 与数量上限")
        state.clear_order()
        frames4 = [
            mbap(0x4444, 1, raw_write_pdu(0, 0, fc=0x04)),   # FC04 读输入寄存器
            mbap(0x5555, 1, raw_write_pdu(10, 0xFF00, fc=0x05)),  # FC05 写线圈
            mbap(0x6666, 1, raw_read_pdu(0, 126)),           # FC03 qty=126
            mbap(0x7777, 1, raw_read_pdu(0, 0)),             # FC03 qty=0
        ]
        resps4 = await raw_roundtrip("127.0.0.1", GW_PORT, frames4)
        m4 = {t: p for t, _u, p in resps4}
        suite.check(exception_code(m4.get(0x4444, b"")) == 0x01,
                    "FC04 被网关以异常 01(非法功能)拒绝并回带 TID")
        suite.check(exception_code(m4.get(0x5555, b"")) == 0x01,
                    "FC05 被网关以异常 01 拒绝并回带 TID")
        suite.check(exception_code(m4.get(0x6666, b"")) == 0x03,
                    "FC03 qty=126 被网关以异常 03(非法数据值)拒绝")
        suite.check(exception_code(m4.get(0x7777, b"")) == 0x03,
                    "FC03 qty=0 被网关以异常 03 拒绝")
        await asyncio.sleep(0.1)
        suite.check(state.get_order() == [], "被拒请求均未转发到从站(实收日志为空)")

        # T5: 合并跨度超过 125 时切块, 每块 <=125, 数据拼回正确
        suite.section("T5 单次上游读 <=125 的切块")
        state.reset_demo()
        state.set_illegal_ranges([])  # 本测只验证切块, 关闭非法区干扰
        state.clear_order()
        marker = gw.events.last_id()
        ops_t5 = [
            {"op": "read", "addr": 0, "qty": 125, "label": "big-A"},
            {"op": "read", "addr": 125, "qty": 125, "label": "big-B"},
        ]
        r5 = await run_pipelined("127.0.0.1", GW_PORT, ops_t5)
        order5 = state.get_order()
        ev5 = gw.events.since(marker)
        suite.check(slave_call_seq(order5) == [("read", 0, 125), ("read", 125, 125)],
                    "相邻 125+125 合并 [0,250) 后切成两个 125 上游读",
                    f"actual={slave_call_seq(order5)}")
        suite.check(all(r.ok and len(r.data or []) == 125 for r in r5),
                    "两个客户端各成功收到 125 个寄存器",
                    json.dumps([r.to_dict() for r in r5], ensure_ascii=False)[:600])
        suite.check(r5[0].data == [a + 1 for a in range(0, 125)], "big-A 数据正确")
        suite.check(r5[1].data == [a + 1 for a in range(125, 250)], "big-B 数据正确")
        suite.check(all(e["qty"] <= 125 for e in ev5 if e.get("kind") == "coalesced_upstream_read"),
                    "所有合读块 qty<=125")
        check_trace_matches_slave(suite, ev5, order5, "T5")

        # T6a: 多连接真并发突发(重叠读链 + 屏障写, 合法地图), 核对合读与顺序不变量
        suite.section("T6a 多连接并发重叠读合读(合法地图)")
        state.reset_demo()
        state.set_illegal_ranges([])
        state.clear_order()
        marker = gw.events.last_id()
        ops_t6 = burst_operations(reads=6, base_addr=100, qty=8, with_write=True,
                                  write_addr=300, write_value=0x7788)
        r6 = await run_concurrent("127.0.0.1", GW_PORT, ops_t6)
        await asyncio.sleep(0.2)  # 等事件落盘
        order6 = state.get_order()
        ev6 = gw.events.since(marker)
        suite.check(all(r.ok for r in r6), "并发突发全部成功",
                    json.dumps([r.to_dict() for r in r6], ensure_ascii=False)[:800])
        read_calls6 = [c for c in slave_call_seq(order6) if c[0] == "read"]
        suite.check(len(read_calls6) < 6,
                    f"6 个并发重叠读发生合读(上游读次数 {len(read_calls6)} < 6)")
        suite.check(all(c[2] <= 125 for c in read_calls6), "上游所有读 qty<=125")
        verify_accept_order_invariants(suite, ev6, "T6a")
        check_trace_matches_slave(suite, ev6, order6, "T6a")
        w6 = [e for e in order6 if e["fc"] == 6]
        suite.check(len(w6) == 1 and w6[0]["addr"] == 300 and w6[0]["value"] == 0x7788
                    and w6[0]["result"] == "ok", "屏障写正确到达从站且成功")

        # T6b: 并发突发跨默认非法区 12..15 -> 合读报 02 后拆读; 各请求按自身区间取数
        suite.section("T6b 并发突发跨非法区 -> 拆读, 好请求照常取数")
        state.reset_demo()  # 恢复非法 12..15 与 pattern
        state.clear_order()
        marker = gw.events.last_id()
        ops_t6b = burst_operations(reads=6, base_addr=0, qty=8, with_write=True,
                                   write_addr=300, write_value=0x7799)
        r6b = await run_concurrent("127.0.0.1", GW_PORT, ops_t6b)
        await asyncio.sleep(0.2)
        order6b = state.get_order()
        ev6b = gw.events.since(marker)
        # ops 顺序: read@0(i0) read@4(i1) read@8(i2) write@300(i3)
        #           read@12(i4) read@16(i5) read@20(i6)
        expect_ok = {
            0: [a + 1 for a in range(0, 8)],    # [0,8) 不碰非法区
            1: [a + 1 for a in range(4, 12)],    # [4,12) 不碰 12..15
            5: [a + 1 for a in range(16, 24)],   # [16,24)
            6: [a + 1 for a in range(20, 28)],   # [20,28)
        }
        outcome_ok = True
        detail6b = []
        for idx, data in expect_ok.items():
            r = r6b[idx]
            if not (r.ok and r.data == data):
                outcome_ok = False
                detail6b.append(f"idx{idx} 期望数据{data[:3]}... 实际 {r.to_dict()}")
        for idx in (2, 4):  # [8,16) 与 [12,20) 都覆盖 12..15, 单读也必为 02
            r = r6b[idx]
            if not (not r.ok and r.exception_code == 2):
                outcome_ok = False
                detail6b.append(f"idx{idx} 期望异常02, 实际 {r.to_dict()}")
        suite.check(outcome_ok, "跨非法区的并发请求: 合法区间取数正确, 覆盖非法区的收 02",
                    "; ".join(detail6b))
        rw = r6b[3]
        suite.check(rw.ok and rw.op == "write" and rw.addr == 300, "并发中的屏障写成功")
        suite.check(any(e.get("kind") == "coalesce_illegal_address_split" for e in ev6b)
                    or any(e.get("kind") == "split_upstream_read" for e in ev6b),
                    "网关事件记录了合读失败后的拆读")
        verify_accept_order_invariants(suite, ev6b, "T6b")
        check_trace_matches_slave(suite, ev6b, order6b, "T6b")
        suite.check(state.read_regs(300, 1)[0] == 0x7799, "T6b 屏障写落地")

        # T7: 非法区间可配置 -> 单读非法也回 02; 管理状态一致
        suite.section("T7 非法区间配置生效")
        state.set_illegal_ranges([(50, 50)])
        state.clear_order()
        r7 = await raw_roundtrip("127.0.0.1", GW_PORT, [mbap(0x8888, 1, raw_read_pdu(50, 1))])
        p7 = r7[0][2]
        suite.check(exception_code(p7) == 0x02, "addr=50 配置为非法后单读返回 02")
        state.set_illegal_ranges([])
        r7b = await raw_roundtrip("127.0.0.1", GW_PORT, [mbap(0x9999, 1, raw_read_pdu(50, 1))])
        suite.check(exception_code(r7b[0][2]) is None and read_data(r7b[0][2]) == [51],
                    "清空非法区间后 addr=50 可读且值=51")

        # T8: 可延后读(写提前)特性 —— 独立网关实例
        # defer: unit1=[40,59]∪[80,99](两段独立), unit2=[10,20]
        suite.section("T8 写提前: 可延后读让行 FC06 / 搭车 / 02 写前只拆必读")
        from app.gateway import GatewayServer as _GW, parse_defer_ranges
        defer_cfg = parse_defer_ranges("1:40-59,80-99;2:10-20")
        suite.check(
            defer_cfg == {1: [(40, 59), (80, 99)], 2: [(10, 20)]},
            "T8.0 parse_defer_ranges 解析多 Unit 多区间(相交才合并, 相邻段独立)",
            f"got={defer_cfg}",
        )
        suite.check(parse_defer_ranges("  ") == {}, "空配置解析为 {}(特性关闭)")
        suite.check(
            parse_defer_ranges("1:10-20,15-30") == {1: [(10, 30)]},
            "相交区间自动合并为一个闭段",
        )
        GW2_PORT = int(os.getenv("SELFTEST_GW2_PORT", "15021"))
        gw2 = _GW("127.0.0.1", GW2_PORT, "127.0.0.1", SLAVE_PORT,
                  window_ms=25.0, defer_ranges=defer_cfg)
        await gw2.start()
        await asyncio.sleep(0.2)
        try:
            state.reset_demo()
            state.set_illegal_ranges([])  # T8a 全合法, 纯验证让行/搭车
            state.clear_order()
            marker = gw2.events.last_id()
            ops_t8a = [
                {"op": "read", "addr": 40, "qty": 8, "label": "D1-延后40-47"},
                {"op": "read", "addr": 80, "qty": 4, "label": "D2-延后80-83"},
                {"op": "read", "addr": 20, "qty": 4, "label": "N1-必读20-23"},
                {"op": "read", "addr": 56, "qty": 4, "label": "H1-延后56-59"},
                {"op": "read", "addr": 60, "qty": 4, "label": "N2-必读相邻60-63"},
                {"op": "write", "addr": 300, "value": 0x77AA, "label": "W1-写300"},
                {"op": "read", "addr": 84, "qty": 4, "label": "D3-写后读84-87"},
            ]
            r8a = await run_pipelined("127.0.0.1", GW2_PORT, ops_t8a)
            await asyncio.sleep(0.1)
            order8a = state.get_order()
            ev8a = gw2.events.since(marker)
            expected8a = [
                ("read", 20, 4),     # N1 必读
                ("read", 56, 8),     # H1(延后)搭 N2 相邻合读 [56,64)
                ("write", 300, 0x77AA),  # 写提前: D1/D2 尚未上游
                ("read", 40, 8),     # 写后补 D1
                ("read", 80, 4),     # D2 写后批次(窗在写处关闭, D3 属下一窗)
                ("read", 84, 4),     # D3 写后到达, 独立批次
            ]
            actual8a = slave_call_seq(order8a)
            suite.check(actual8a == expected8a,
                        "T8a 从站实收: 必读+搭车 -> 写提前 -> 写后补齐延后读",
                        f"expected={expected8a}\n         actual={actual8a}")
            by8a = {r.label: r for r in r8a}
            suite.check(by8a["D1-延后40-47"].ok
                        and by8a["D1-延后40-47"].data == [a + 1 for a in range(40, 48)],
                        "D1 延后读写后取数正确")
            suite.check(by8a["H1-延后56-59"].ok
                        and by8a["H1-延后56-59"].data == [a + 1 for a in range(56, 60)],
                        "H1 搭车必读在写前合读中取数正确")
            suite.check(by8a["N1-必读20-23"].ok and by8a["W1-写300"].ok
                        and by8a["D3-写后读84-87"].ok, "全部客户端请求均成功(原 TID 回带)")
            cls8a = [e for e in ev8a if e.get("kind") == "defer_read_classification"]
            suite.check(bool(cls8a) and cls8a[0]["deferred_seqs"]
                        and cls8a[0]["required_seqs"],
                        "T8a 事件记录 defer_read_classification(必读/延后分组)",
                        json.dumps(cls8a, ensure_ascii=False))
            hitch = [e for e in ev8a if e.get("kind") == "coalesced_upstream_read"
                     and e.get("hitchhiker_seqs")]
            suite.check(bool(hitch) and hitch[0]["addr"] == 56
                        and len(hitch[0]["hitchhiker_seqs"]) == 1,
                        "T8a 搭车合读事件带 hitchhiker_seqs",
                        json.dumps(hitch, ensure_ascii=False))
            verify_accept_order_invariants(suite, ev8a, "T8a")
            check_trace_matches_slave(suite, ev8a, order8a, "T8a")

            # T8b: 合读 02 且组件内同时有必读/延后成员 -> 写前只拆必读, 延后写后再拆
            suite.section("T8b 合读 02: 写前只拆必读, 延后成员写后拆")
            state.reset_demo()
            state.set_illegal_ranges([(48, 51)])
            state.clear_order()
            marker = gw2.events.last_id()
            ops_t8b = [
                {"op": "read", "addr": 40, "qty": 8, "label": "D1-延后40-47"},
                {"op": "read", "addr": 48, "qty": 4, "label": "D2-延后含非法48-51"},
                {"op": "read", "addr": 52, "qty": 8, "label": "D3-延后52-59"},
                {"op": "read", "addr": 60, "qty": 4, "label": "N1-必读60-63(范围外,与延后段相邻)"},
                {"op": "write", "addr": 300, "value": 0x3344, "label": "W1-写300"},
                {"op": "read", "addr": 5, "qty": 2, "label": "R-写后读5-6"},
            ]
            r8b = await run_pipelined("127.0.0.1", GW2_PORT, ops_t8b)
            await asyncio.sleep(0.1)
            order8b = state.get_order()
            ev8b = gw2.events.since(marker)
            expected8b = [
                ("read", 40, 24),    # 写前组件 [40,64): D1..D3 延后 + N1 必读, 合读含非法 -> 02
                ("read", 60, 4),     # 写前只拆必读 N1(成功)
                ("write", 300, 0x3344),
                ("read", 40, 20),    # 写后 D1..D3 重新合读 [40,60), 仍含非法 -> 02
                ("read", 40, 8),     # 写后拆 D1(成功)
                ("read", 48, 4),     # 写后拆 D2(仍 02)
                ("read", 52, 8),     # 写后拆 D3(成功)
                ("read", 5, 2),      # 写之后到达的读, 写应答后才派发
            ]
            actual8b = slave_call_seq(order8b)
            suite.check(actual8b == expected8b,
                        "T8b 从站实收: 合读02 -> 写前仅拆必读 -> 写 -> 写后拆延后",
                        f"expected={expected8b}\n         actual={actual8b}")
            split_ev = [e for e in ev8b if e.get("kind") == "coalesce_illegal_address_split"]
            suite.check(bool(split_ev) and split_ev[0].get("pre_barrier") is True
                        and split_ev[0].get("split_held_seqs") == [7, 8, 9]
                        and split_ev[0].get("split_now_seqs") == [10],
                        "T8b 拆读事件区分 split_now_seqs(必读) 与 split_held_seqs(延后)",
                        json.dumps(split_ev, ensure_ascii=False))
            by8b = {r.label: r for r in r8b}
            suite.check(by8b["N1-必读60-63(范围外,与延后段相邻)"].ok
                        and by8b["N1-必读60-63(范围外,与延后段相邻)"].data
                        == [a + 1 for a in range(60, 64)],
                        "必读 N1 写前拆读取数正确")
            suite.check(by8b["D1-延后40-47"].ok
                        and by8b["D1-延后40-47"].data == [a + 1 for a in range(40, 48)],
                        "延后 D1 写后拆读取数正确")
            suite.check(not by8b["D2-延后含非法48-51"].ok
                        and by8b["D2-延后含非法48-51"].exception_code == 2,
                        "延后 D2 写后拆读仍回 02")
            suite.check(by8b["D3-延后52-59"].ok, "延后 D3 写后拆读成功")
            suite.check(by8b["R-写后读5-6"].ok, "T8b 写之后到达的读正常回送")
            verify_accept_order_invariants(suite, ev8b, "T8b")
            check_trace_matches_slave(suite, ev8b, order8b, "T8b")

            # T8c: 分类规则 —— 跨 Unit / 覆盖写地址 / 部分落范围 均不得延后
            suite.section("T8c 可延后判定三条件(同站/整段在范围/避开写地址)")
            sched = gw2.scheduler
            def req(seq, unit, addr, qty, fc=3):
                from app.gateway import ClientRequest
                return ClientRequest(seq=seq, conn_id=1, writer=None,  # type: ignore[arg-type]
                                     write_lock=None,  # type: ignore[arg-type]
                                     tid=seq, unit=unit, fc=fc, addr=addr, qty=qty)
            w = req(99, 1, 50, 0, fc=6); w.value = 0x1234
            suite.check(sched.is_deferrable(req(1, 1, 40, 8), w) is True,
                        "同站+整段在[40,59]+不覆盖写地址 => 可延后")
            suite.check(sched.is_deferrable(req(2, 2, 10, 4), w) is False,
                        "跨 Unit(Unit2 vs 写 Unit1) => 不可延后")
            w_cover = req(98, 1, 50, 0, fc=6); w_cover.value = 0x1234
            suite.check(sched.is_deferrable(req(3, 1, 48, 4), w_cover) is False,
                        "读区间覆盖写入地址 50 => 不可延后")
            suite.check(sched.is_deferrable(req(4, 1, 55, 8), w) is False,
                        "区间 [55,63) 部分落出配置范围 => 不可延后")
            suite.check(sched.is_deferrable(req(5, 1, 70, 4), w) is False,
                        "区间 [70,74) 完全不在配置范围 => 不可延后")
            w_u3 = req(97, 2, 25, 0, fc=6); w_u3.value = 1
            suite.check(sched.is_deferrable(req(6, 2, 12, 4), w_u3) is True,
                        "Unit2 自己的范围 [10,20] 对 Unit2 的写(写地址不被覆盖)可延后")

            # T8d: 未配置 defer 的默认网关(T1..T7 使用的 gw)仍保持原写屏障:
            #      窗内所有读都在写之前完成
            suite.section("T8d 默认配置(无 defer)沿用原写屏障")
            state.reset_demo()
            state.set_illegal_ranges([])
            state.clear_order()
            marker = gw.events.last_id()
            ops_t8d = [
                {"op": "read", "addr": 40, "qty": 8, "label": "A"},
                {"op": "read", "addr": 48, "qty": 4, "label": "B"},
                {"op": "write", "addr": 300, "value": 0x5566, "label": "W"},
                {"op": "read", "addr": 80, "qty": 4, "label": "C"},
            ]
            r8d = await run_pipelined("127.0.0.1", GW_PORT, ops_t8d)
            await asyncio.sleep(0.1)
            order8d = state.get_order()
            ev8d = gw.events.since(marker)
            expected8d = [
                ("read", 40, 12),   # A+B 相邻合读, 写前完成
                ("write", 300, 0x5566),
                ("read", 80, 4),    # 写后到达的读
            ]
            suite.check(slave_call_seq(order8d) == expected8d,
                        "T8d 无 defer 配置: 先到读全部先于写(原屏障语义不变)",
                        f"actual={slave_call_seq(order8d)}")
            suite.check(all(r.ok for r in r8d), "T8d 全部请求成功")
            suite.check(not any(e.get("kind") == "defer_read_classification" for e in ev8d),
                        "T8d 未产生任何 defer_read_classification 事件")
            verify_accept_order_invariants(suite, ev8d, "T8d")
            check_trace_matches_slave(suite, ev8d, order8d, "T8d")
        finally:
            await gw2.stop()

    finally:
        await gw.stop()
        slave_server.close()
        await slave_server.wait_closed()

    return suite.summary()


# ---------------------------------------------------------------------------
# http 黑盒模式
# ---------------------------------------------------------------------------

def http_json(url: str, payload: dict[str, Any] | None = None, method: str | None = None,
              timeout: float = 20.0) -> dict[str, Any]:
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        url, data=data, method=method or ("POST" if payload is not None else "GET"),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode())


async def run_http(api_base: str, gw_host: str, gw_port: int) -> int:
    suite = Suite("http 黑盒自测")

    suite.section("H1 /health")
    health = http_json(f"{api_base}/health")
    suite.check(health.get("status") == "ok" and health.get("forwarded_fc") == [3, 6],
                "健康检查返回网关配置", json.dumps(health, ensure_ascii=False))

    suite.section("H2 /trial/demo 一键合读-拆读-顺序")
    demo = http_json(f"{api_base}/trial/demo", {"reset_slave": True, "mode": "pipelined"})
    checks = demo.get("checks", {})
    suite.check(all(checks.values()), f"demo 五项业务检查全部通过: {checks}",
                json.dumps(demo.get("results"), ensure_ascii=False)[:1200])
    order = demo.get("slave_order", {}).get("order", [])
    ev = demo.get("gateway_events", [])
    expected = [("read", 0, 16), ("read", 0, 8), ("read", 8, 4),
                ("read", 12, 4), ("write", 100, 0x1234), ("read", 0, 4)]
    suite.check(slave_call_seq(order) == expected,
                "API 返回的从站顺序与预期合读/拆读/屏障序列一致",
                f"actual={slave_call_seq(order)}")
    verify_accept_order_invariants(suite, ev, "H2")
    check_trace_matches_slave(suite, ev, order, "H2")

    suite.section("H3 /slave/order 代理可独立查看")
    so = http_json(f"{api_base}/slave/order")
    suite.check("order" in so and len(so["order"]) >= 6,
                f"GET /slave/order 返回 {so.get('count')} 条实收记录")

    suite.section("H4 /trial/burst 并发突发 + 痕迹")
    http_json(f"{api_base}/slave/order/clear", {})
    burst = http_json(f"{api_base}/trial/burst",
                      {"reads": 6, "base_addr": 100, "mode": "concurrent",
                       "include_trace": True})
    suite.check(burst.get("all_ok") is True, "并发突发全部成功",
                json.dumps(burst.get("results"), ensure_ascii=False)[:1000])
    bo = burst.get("slave_order", {}).get("order", [])
    bev = burst.get("gateway_events", [])
    read_calls = [c for c in slave_call_seq(bo) if c[0] == "read"]
    suite.check(len(read_calls) < 6, f"并发重叠读被合读(上游读 {len(read_calls)} < 6)")
    verify_accept_order_invariants(suite, bev, "H4")
    check_trace_matches_slave(suite, bev, bo, "H4")

    suite.section("H5 裸帧: 自定义 TID 回带 + 非 03/06 拒绝(经发布的网关端口)")
    resps = await raw_roundtrip(gw_host, gw_port, [
        mbap(0xABCD, 1, raw_read_pdu(0, 2)),
        mbap(0xBEEF, 1, raw_write_pdu(100, 0x1234)),
        mbap(0xCAFE, 1, raw_write_pdu(0, 0, fc=0x01)),  # FC01 读线圈
    ])
    m = {t: p for t, _u, p in resps}
    suite.check(set(m) == {0xABCD, 0xBEEF, 0xCAFE}, "三个自定义 TID 全部回带")
    suite.check(exception_code(m.get(0xABCD, b"")) is None and read_data(m[0xABCD]) == [1, 2],
                "裸帧 FC03 数据正确")
    suite.check(exception_code(m.get(0xBEEF, b"")) is None
                and m[0xBEEF] == raw_write_pdu(100, 0x1234), "裸帧 FC06 回显正确")
    suite.check(exception_code(m.get(0xCAFE, b"")) == 0x01,
                "FC01 在网关被异常 01 拒绝(只转发 03/06)")

    suite.section("H6 单读/单写接口")
    r = http_json(f"{api_base}/trial/read", {"addr": 0, "qty": 4}, method="POST")
    suite.check(r["results"][0]["ok"] and r["results"][0]["data"] == [1, 2, 3, 4],
                "POST /trial/read 正常")
    w = http_json(f"{api_base}/trial/write", {"addr": 200, "value": 42}, method="POST")
    suite.check(w["results"][0]["ok"], "POST /trial/write 正常")

    suite.section("H7 写提前 /trial/defer-demo(可延后读让行 + 搭车 + 02 拆读)")
    health2 = http_json(f"{api_base}/health")
    defer_enabled = bool(health2.get("defer_read_enabled"))
    if not defer_enabled:
        suite.check(False, "网关已配置 GATEWAY_DEFER_READ_RANGES(特性开启)",
                    json.dumps(health2.get("defer_read_ranges"), ensure_ascii=False))
    else:
        dd = http_json(f"{api_base}/trial/defer-demo",
                       {"configure_slave": True, "mode": "pipelined"})
        dchecks = dd.get("checks", {})
        suite.check(all(dchecks.values()),
                    f"defer-demo 全部核对通过: {dchecks}",
                    json.dumps(dd.get("results"), ensure_ascii=False)[:1200])
        dorder = dd.get("slave_order", {}).get("order", [])
        dev = dd.get("gateway_events", [])
        expected_defer = [
            ("read", 20, 4), ("read", 56, 8), ("write", 300, 0x77AA),
            ("read", 40, 12), ("read", 40, 8), ("read", 48, 4),
            ("read", 80, 4),
        ]
        suite.check(slave_call_seq(dorder) == expected_defer,
                    "defer-demo 从站实收: 必读/搭车 -> 写提前 -> 写后补齐(含02拆读)",
                    f"actual={slave_call_seq(dorder)}")
        suite.check(any(e.get("kind") == "defer_read_classification" for e in dev)
                    and any(e.get("kind") == "deferred_read_dispatch" for e in dev),
                    "事件流含 defer_read_classification / deferred_read_dispatch")
        verify_accept_order_invariants(suite, dev, "H7")
        check_trace_matches_slave(suite, dev, dorder, "H7")

    return suite.summary()


def main() -> int:
    mode = sys.argv[1] if len(sys.argv) > 1 else "inproc"
    if mode == "inproc":
        return asyncio.run(run_inproc())
    if mode == "http":
        api_base = sys.argv[2] if len(sys.argv) > 2 else API_BASE
        raw = sys.argv[3] if len(sys.argv) > 3 else GW_RAW
        if ":" in raw:
            host, port_s = raw.rsplit(":", 1)
            port = int(port_s)
        else:
            host, port = raw, GW_PORT
        return asyncio.run(run_http(api_base, host, port))
    print(f"unknown mode {mode!r}; use 'inproc' or 'http'")
    return 2


if __name__ == "__main__":
    sys.exit(main())
