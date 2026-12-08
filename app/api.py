"""FastAPI 入口: 网关随 API 进程一起启动, 并提供试发/核对接口。

运行(容器内):
    uvicorn app.api:app --host 0.0.0.0 --port 8000

主要接口:
    GET  /health                 服务与配置自检
    GET  /docs                   FastAPI 自带交互文档
    POST /trial/run              按给定 operations 试发并发/流水线读写
    POST /trial/demo             一键运行"合读->非法拆读->写屏障->写后读"脚本
    POST /trial/burst            生成重叠/相邻读 + 屏障写的突发场景
    GET  /gateway/events         查看网关派发/合读/拆读事件
    GET  /slave/order            代理查看本地从站实收顺序
    POST /slave/order/clear      清空从站顺序日志
    GET  /slave/state            代理查看从站寄存器/非法区间
    POST /slave/admin/...        代理从站管理配置
"""

from __future__ import annotations

import asyncio
import json
import os
import urllib.error
import urllib.request
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .gateway import GatewayServer, parse_defer_ranges
from .trial import (
    DEFER_DEMO_ILLEGAL_RANGES,
    DEFER_DEMO_OPERATIONS,
    DEMO_OPERATIONS,
    burst_operations,
    run_operations,
)

# ---- 配置(全部可用环境变量覆盖) -------------------------------------------

GATEWAY_LISTEN_HOST = os.getenv("GATEWAY_LISTEN_HOST", "0.0.0.0")
GATEWAY_LISTEN_PORT = int(os.getenv("GATEWAY_LISTEN_PORT", "5020"))
SLAVE_HOST = os.getenv("SLAVE_HOST", "slave")
SLAVE_MODBUS_PORT = int(os.getenv("SLAVE_MODBUS_PORT", "502"))
SLAVE_ADMIN_URL = os.getenv(
    "SLAVE_ADMIN_URL",
    f"http://{os.getenv('SLAVE_ADMIN_HOST', SLAVE_HOST)}:"
    f"{os.getenv('SLAVE_ADMIN_PORT', '8081')}",
).rstrip("/")
COALESCE_WINDOW_MS = float(os.getenv("COALESCE_WINDOW_MS", "20"))
# 可延后读配置(按 Unit ID 指定可延后寄存器闭区间); 空 => 关闭, 沿用原写屏障
# 语法: "unit:lo-hi,lo-hi;unit:lo-hi", 例如 "1:40-59,80-99;2:100-200"
DEFER_READ_RANGES_TEXT = os.getenv("GATEWAY_DEFER_READ_RANGES", "")
DEFER_READ_RANGES = parse_defer_ranges(DEFER_READ_RANGES_TEXT)
TRIAL_GATEWAY_HOST = os.getenv("TRIAL_GATEWAY_HOST", "127.0.0.1")
TRIAL_GATEWAY_PORT = int(os.getenv("TRIAL_GATEWAY_PORT", str(GATEWAY_LISTEN_PORT)))

gateway: GatewayServer | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global gateway
    gateway = GatewayServer(
        GATEWAY_LISTEN_HOST,
        GATEWAY_LISTEN_PORT,
        SLAVE_HOST,
        SLAVE_MODBUS_PORT,
        window_ms=COALESCE_WINDOW_MS,
        defer_ranges=DEFER_READ_RANGES,
    )
    await gateway.start()
    try:
        yield
    finally:
        await gateway.stop()
        gateway = None


app = FastAPI(
    title="Modbus TCP 合读网关 · 试验与核对 API",
    version="1.1.0",
    description=(
        "只转发 FC03/FC06; 短窗合读重叠/相邻保持寄存器(单读<=125); "
        "按接单顺序以写为屏障; 合读遇非法地址(02)自动拆读; "
        "可按 Unit ID 配置可延后读寄存器范围, 让短窗内的 FC06 写提前。"
    ),
    lifespan=lifespan,
)


# ---- 从站管理 HTTP 代理(标准库 urllib, 放线程池避免阻塞事件循环) -----------

def _admin_request(path: str, method: str = "GET", payload: dict[str, Any] | None = None,
                   timeout: float = 6.0) -> dict[str, Any]:
    url = f"{SLAVE_ADMIN_URL}{path}"
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json; charset=utf-8"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", "replace")
        raise HTTPException(status_code=502, detail=f"slave admin {path} -> HTTP {exc.code}: {body}")
    except (urllib.error.URLError, OSError, TimeoutError) as exc:
        raise HTTPException(
            status_code=502,
            detail=f"无法连接从站管理接口 {url}: {exc!r}(compose 网络内应为 slave:8081)",
        )


async def admin_proxy(path: str, method: str = "GET", payload: dict[str, Any] | None = None
                      ) -> dict[str, Any]:
    return await asyncio.to_thread(_admin_request, path, method, payload)


# ---- 请求模型 ---------------------------------------------------------------

class Operation(BaseModel):
    op: str = Field(..., description="read 或 write")
    addr: int = Field(..., ge=0, le=65535)
    qty: int | None = Field(None, ge=1, le=125)
    value: int | None = Field(None, ge=0, le=0xFFFF)
    unit: int = Field(1, ge=0, le=255)
    label: str | None = None


class TrialRunRequest(BaseModel):
    operations: list[Operation]
    mode: str = Field("pipelined", pattern="^(pipelined|concurrent)$")
    unit: int = Field(1, ge=0, le=255)
    include_trace: bool = True


class ReadRequest(BaseModel):
    addr: int = Field(0, ge=0, le=65535)
    qty: int = Field(1, ge=1, le=125)
    unit: int = Field(1, ge=0, le=255)


class WriteRequest(BaseModel):
    addr: int = Field(0, ge=0, le=65535)
    value: int = Field(..., ge=0, le=0xFFFF)
    unit: int = Field(1, ge=0, le=255)


class BurstRequest(BaseModel):
    reads: int = Field(6, ge=1, le=32)
    base_addr: int = Field(100, ge=0, le=65535)
    qty: int = Field(8, ge=1, le=125)
    with_write: bool = True
    write_addr: int = Field(300, ge=0, le=65535)
    write_value: int = Field(0x55AA, ge=0, le=0xFFFF)
    mode: str = Field("concurrent", pattern="^(pipelined|concurrent)$")
    include_trace: bool = True


class DemoRequest(BaseModel):
    reset_slave: bool = True
    clear_order: bool = True
    mode: str = Field("pipelined", pattern="^(pipelined|concurrent)$")
    include_trace: bool = True


class DeferDemoRequest(BaseModel):
    # 默认把从站非法区间切到 48-51 并清空顺序, 保证演示可重复
    configure_slave: bool = True
    clear_order: bool = True
    mode: str = Field("pipelined", pattern="^(pipelined|concurrent)$")
    include_trace: bool = True


# ---- 基础接口 ---------------------------------------------------------------

@app.get("/health", tags=["meta"])
async def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "service": "modbus-coalescing-gateway",
        "gateway_modbus": f"{GATEWAY_LISTEN_HOST}:{GATEWAY_LISTEN_PORT}",
        "upstream_slave": f"{SLAVE_HOST}:{SLAVE_MODBUS_PORT}",
        "slave_admin": SLAVE_ADMIN_URL,
        "coalesce_window_ms": COALESCE_WINDOW_MS,
        "max_read_registers": 125,
        "forwarded_fc": [3, 6],
        "defer_read_ranges": {
            str(unit): [list(r) for r in ranges]
            for unit, ranges in DEFER_READ_RANGES.items()
        },
        "defer_read_enabled": bool(DEFER_READ_RANGES),
        "defer_read_env": DEFER_READ_RANGES_TEXT,
    }


@app.get("/gateway/events", tags=["trace"])
async def gateway_events(after: int = 0) -> dict[str, Any]:
    if gateway is None:
        raise HTTPException(503, "gateway not started")
    return {"events": gateway.events.since(after), "last_id": gateway.events.last_id()}


@app.get("/slave/order", tags=["slave"])
async def slave_order() -> dict[str, Any]:
    return await admin_proxy("/order")


@app.post("/slave/order/clear", tags=["slave"])
async def slave_order_clear() -> dict[str, Any]:
    return await admin_proxy("/order/clear", "POST", {})


@app.get("/slave/state", tags=["slave"])
async def slave_state(addrs: str | None = None) -> dict[str, Any]:
    path = "/state" + (f"?addrs={addrs}" if addrs else "")
    return await admin_proxy(path)


@app.post("/slave/admin/illegal", tags=["slave"])
async def slave_set_illegal(payload: dict[str, Any]) -> dict[str, Any]:
    return await admin_proxy("/admin/illegal", "POST", payload)


@app.post("/slave/admin/registers", tags=["slave"])
async def slave_set_registers(payload: dict[str, Any]) -> dict[str, Any]:
    return await admin_proxy("/admin/registers", "POST", payload)


@app.post("/slave/admin/reset", tags=["slave"])
async def slave_reset() -> dict[str, Any]:
    return await admin_proxy("/admin/reset", "POST", {})


# ---- 试发接口 ---------------------------------------------------------------

async def _trace_snapshot(marker: int, include_slave_order: bool) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if gateway is not None:
        out["gateway_events"] = gateway.events.since(marker)
        out["gateway_last_id"] = gateway.events.last_id()
    if include_slave_order:
        try:
            out["slave_order"] = await admin_proxy("/order")
        except HTTPException as exc:
            out["slave_order_error"] = exc.detail
    return out


@app.post("/trial/read", tags=["trial"])
async def trial_read(req: ReadRequest) -> dict[str, Any]:
    ops = [{"op": "read", "addr": req.addr, "qty": req.qty, "unit": req.unit,
            "label": "single-read"}]
    results = await run_operations(
        TRIAL_GATEWAY_HOST, TRIAL_GATEWAY_PORT, ops, mode="pipelined"
    )
    return {"results": [r.to_dict() for r in results]}


@app.post("/trial/write", tags=["trial"])
async def trial_write(req: WriteRequest) -> dict[str, Any]:
    ops = [{"op": "write", "addr": req.addr, "value": req.value, "unit": req.unit,
            "label": "single-write"}]
    results = await run_operations(
        TRIAL_GATEWAY_HOST, TRIAL_GATEWAY_PORT, ops, mode="pipelined"
    )
    return {"results": [r.to_dict() for r in results]}


@app.post("/trial/run", tags=["trial"])
async def trial_run(req: TrialRunRequest) -> dict[str, Any]:
    if not req.operations:
        raise HTTPException(400, "operations 不能为空")
    ops = [op.model_dump(exclude_none=True) for op in req.operations]
    marker = gateway.events.last_id() if gateway is not None else 0
    results = await run_operations(
        TRIAL_GATEWAY_HOST, TRIAL_GATEWAY_PORT, ops, mode=req.mode
    )
    resp: dict[str, Any] = {
        "mode": req.mode,
        "target_gateway": f"{TRIAL_GATEWAY_HOST}:{TRIAL_GATEWAY_PORT}",
        "results": [r.to_dict() for r in results],
        "all_ok": all(r.ok for r in results),
    }
    if req.include_trace:
        resp.update(await _trace_snapshot(marker, include_slave_order=True))
    return resp


@app.post("/trial/burst", tags=["trial"])
async def trial_burst(req: BurstRequest) -> dict[str, Any]:
    ops = burst_operations(
        reads=req.reads,
        base_addr=req.base_addr,
        qty=req.qty,
        with_write=req.with_write,
        write_addr=req.write_addr,
        write_value=req.write_value,
    )
    marker = gateway.events.last_id() if gateway is not None else 0
    results = await run_operations(
        TRIAL_GATEWAY_HOST, TRIAL_GATEWAY_PORT, ops, mode=req.mode
    )
    resp: dict[str, Any] = {
        "mode": req.mode,
        "operations": ops,
        "results": [r.to_dict() for r in results],
        "all_ok": all(r.ok for r in results),
    }
    if req.include_trace:
        resp.update(await _trace_snapshot(marker, include_slave_order=True))
    return resp


@app.post("/trial/demo", tags=["trial"])
async def trial_demo(req: DemoRequest) -> dict[str, Any]:
    """一键演示: 重置从站地图 -> 清空顺序 -> 按固定脚本试发 -> 回传全链路痕迹。"""
    if req.reset_slave:
        await admin_proxy("/admin/reset", "POST", {})
    elif req.clear_order:
        await admin_proxy("/order/clear", "POST", {})
    marker = gateway.events.last_id() if gateway is not None else 0
    results = await run_operations(
        TRIAL_GATEWAY_HOST, TRIAL_GATEWAY_PORT,
        [dict(op) for op in DEMO_OPERATIONS], mode=req.mode,
    )
    resp: dict[str, Any] = {
        "scenario": "coalesce_overlap_adjacent_then_illegal_split_then_write_barrier_then_read",
        "expected_slave_sequence": [
            "FC03 addr=0 qty=16  (R1+R2+R3 相邻合并 [0,16), 含非法 12..15 -> 02)",
            "FC03 addr=0 qty=8   (拆读 R1, 成功)",
            "FC03 addr=8 qty=4   (拆读 R2, 成功)",
            "FC03 addr=12 qty=4  (拆读 R3, 仍 02)",
            "FC06 addr=100 value=0x1234 (屏障写)",
            "FC03 addr=0 qty=4   (写后读 R4)",
        ],
        "mode": req.mode,
        "results": [r.to_dict() for r in results],
        "checks": _demo_checks(results),
    }
    if req.include_trace:
        resp.update(await _trace_snapshot(marker, include_slave_order=True))
    return resp


@app.post("/trial/defer-demo", tags=["trial"])
async def trial_defer_demo(req: DeferDemoRequest) -> dict[str, Any]:
    """写提前演示: 配置好从站非法区后运行可延后读脚本, 回传全链路痕迹与核对。

    需要网关以 GATEWAY_DEFER_READ_RANGES="1:40-59,80-99" 启动;
    未配置时 checks.defer_feature_enabled=false, 写不会提前(沿用原屏障)。
    """
    if req.configure_slave:
        await admin_proxy(
            "/admin/illegal", "POST", {"ranges": DEFER_DEMO_ILLEGAL_RANGES}
        )
    if req.clear_order:
        await admin_proxy("/order/clear", "POST", {})
    marker = gateway.events.last_id() if gateway is not None else 0
    results = await run_operations(
        TRIAL_GATEWAY_HOST, TRIAL_GATEWAY_PORT,
        [dict(op) for op in DEFER_DEMO_OPERATIONS], mode=req.mode,
    )
    # 期望从站实收序列:
    # 写前: 必读 N1 合读 20/4; 必读 N2 与搭车 H1 相邻合读 56/8
    #       -> 屏障写 FC06 300(先于 D1/D2 这两个无关点位轮询)
    # 写后补齐: D1+D2 相邻合读 40/12(含非法 -> 02) -> 拆 40/8(ok)、拆 48/4(02)
    # D3 在写应答后才入调度, 属独立窗口批次: 读 80/4
    expected_slave_sequence = [
        ("read", 20, 4),
        ("read", 56, 8),
        ("write", 300, 0x77AA),
        ("read", 40, 12),
        ("read", 40, 8),
        ("read", 48, 4),
        ("read", 80, 4),
    ]
    resp: dict[str, Any] = {
        "scenario": "deferrable_reads_let_fc06_write_advance_with_hitchhike_and_pre_barrier_split",
        "defer_feature_enabled": bool(DEFER_READ_RANGES),
        "defer_read_ranges": {
            str(unit): [list(r) for r in ranges]
            for unit, ranges in DEFER_READ_RANGES.items()
        },
        "mode": req.mode,
        "results": [r.to_dict() for r in results],
        "checks": _defer_demo_checks(results),
        "expected_slave_sequence": [
            {"fc": fc, "addr": addr, "arg": arg}
            for fc, addr, arg in expected_slave_sequence
        ],
    }
    if req.include_trace:
        trace = await _trace_snapshot(marker, include_slave_order=True)
        resp.update(trace)
        order = trace.get("slave_order", {}).get("order", [])
        actual = [
            ("write" if e["fc"] == 6 else "read", e["addr"],
             e["value"] if e["fc"] == 6 else e["qty"])
            for e in order
        ]
        resp["actual_slave_sequence"] = [
            {"fc": fc, "addr": addr, "arg": arg} for fc, addr, arg in actual
        ]
        resp["checks"]["slave_sequence_matches"] = actual == expected_slave_sequence
        # 写提前的直接证据: 从站实收中写的位置早于两个可延后读 D1/D2 的任何上游读
        write_n = next((e["n"] for e in order if e["fc"] == 6), None)
        d_reads_n = [e["n"] for e in order if e["fc"] == 3 and e["addr"] in (40, 48)]
        resp["checks"]["write_advanced_before_deferred"] = bool(
            write_n is not None and d_reads_n and all(write_n < n for n in d_reads_n)
        )
    return resp


def _demo_checks(results: list[Any]) -> dict[str, Any]:
    by_label = {r.label: r for r in results}
    r1 = by_label.get("R1-趋势图读0-7")
    r2 = by_label.get("R2-控制台读8-11")
    r3 = by_label.get("R3-读非法区12-15")
    w1 = by_label.get("W1-控制台写100")
    r4 = by_label.get("R4-写后读0-3")
    return {
        "R1_data_correct": bool(r1 and r1.ok and r1.data == [a + 1 for a in range(0, 8)]),
        "R2_data_correct": bool(r2 and r2.ok and r2.data == [a + 1 for a in range(8, 12)]),
        "R3_illegal_exception_02": bool(r3 and not r3.ok and r3.exception_code == 2),
        "W1_write_ok": bool(w1 and w1.ok),
        "R4_data_correct": bool(r4 and r4.ok and r4.data == [a + 1 for a in range(0, 4)]),
        "original_tids_preserved": all(r.client_tid for r in results),
    }


# 写提前演示在从站侧期望的实收序列(与 DEFER_DEMO_OPERATIONS 对应, 在端点内构造)


def _defer_demo_checks(results: list[Any]) -> dict[str, Any]:
    """写提前演示的客户端结果自动核对。"""
    by_label = {r.label: r for r in results}
    d1 = by_label.get("D1-可延后读40-47")
    d2 = by_label.get("D2-可延后且含非法48-51")
    n1 = by_label.get("N1-必读不在配置范围20-23")
    h1 = by_label.get("H1-可延后读56-59")
    n2 = by_label.get("N2-必读相邻60-63")
    w1 = by_label.get("W1-温控设定写300")
    d3 = by_label.get("D3-写后到达读80-83")
    return {
        "D1_deferred_data_correct": bool(
            d1 and d1.ok and d1.data == [a + 1 for a in range(40, 48)]
        ),
        "D2_deferred_illegal_02": bool(d2 and not d2.ok and d2.exception_code == 2),
        "N1_required_data_correct": bool(
            n1 and n1.ok and n1.data == [a + 1 for a in range(20, 24)]
        ),
        "H1_hitchhiker_data_correct": bool(
            h1 and h1.ok and h1.data == [a + 1 for a in range(56, 60)]
        ),
        "N2_required_data_correct": bool(
            n2 and n2.ok and n2.data == [a + 1 for a in range(60, 64)]
        ),
        "W1_write_ok": bool(w1 and w1.ok),
        "D3_after_write_data_correct": bool(
            d3 and d3.ok and d3.data == [a + 1 for a in range(80, 84)]
        ),
        "original_tids_preserved": all(r.client_tid for r in results),
    }


def main() -> None:
    """便于 `python -m app.api` 直接启动(开发/自测)。"""
    import uvicorn

    uvicorn.run(
        "app.api:app",
        host=os.getenv("API_HOST", "0.0.0.0"),
        port=int(os.getenv("API_PORT", "8000")),
        log_level=os.getenv("UVICORN_LOG_LEVEL", "info"),
    )


if __name__ == "__main__":
    main()
