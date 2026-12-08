"""压力表封签换签服务（双工位共用单实例后端）。

同步端点 + 线程池 + 全局锁：两工位并发请求在临界区串行化，
保证“同一旧号只准一单成功”。
"""
from __future__ import annotations

import os
import threading
import time
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from .store import FAULT_SHORT_WRITE, FAULT_SYNC_FAIL, Store

DATA_DIR = os.environ.get("DATA_DIR", "data")
PRESET = os.environ.get("PRESET", "seed/preset.json")
STATIC = Path(__file__).parent / "static"

app = FastAPI(title="压力表封签换签")
store = Store(DATA_DIR, PRESET)


class ReplaceIn(BaseModel):
    order_no: str = Field(min_length=1, max_length=64)
    old_seal: str = Field(min_length=1, max_length=64)
    simulate_crash: bool = False  # 演练：落盘后崩溃，回执不送达


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(STATIC / "index.html")


@app.get("/api/health")
def health():
    return {"ok": True, "pid": os.getpid()}


@app.post("/api/replace")
def replace(inp: ReplaceIn):
    t0 = time.perf_counter()
    code, body = store.replace(inp.order_no.strip(), inp.old_seal.strip(), t0)
    if code == 200 and not body.get("replayed") and inp.simulate_crash:
        store.hard_crash()  # WAL 已落盘，回执不再发出
    body["total_ms"] = round((time.perf_counter() - t0) * 1000, 2)
    return JSONResponse(body, status_code=code)


@app.get("/api/orders/{order_no}")
def get_order(order_no: str):
    code, body = store.get_order(order_no)
    return JSONResponse(body, status_code=code)


@app.get("/api/seals/{seal_no}")
def get_seal(seal_no: str):
    code, body = store.seal_info(seal_no)
    return JSONResponse(body, status_code=code)


@app.get("/api/state")
def state():
    return store.stats()


@app.post("/admin/kill")
def kill():
    """让进程退出（Docker restart 策略会把它拉起来），演示重启后续办。"""
    threading.Timer(0.3, store.hard_crash).start()
    return {"ok": True, "message": "进程将在 0.3s 后退出"}


@app.post("/admin/torn")
def torn():
    """模拟半写退出：WAL 尾部留半条帧后崩溃，恢复时应被截断丢弃。"""
    threading.Timer(0.3, store.torn_exit).start()
    return {"ok": True, "message": "进程将在写入半条帧后退出"}


class FaultIn(BaseModel):
    mode: str = Field(pattern=f"^({FAULT_SHORT_WRITE}|{FAULT_SYNC_FAIL}|off)$")


@app.post("/admin/fault")
def fault(inp: FaultIn):
    """布防一次性落盘故障（对下一笔换签生效），用于可重复复现短写/同步失败：

    - short_write：write 只写半条帧、续写失败 -> 本单确认未入账，可原单重试
    - sync_fail：帧写全但 fsync 报错 -> 本单待核查，新签暂扣，存储进入故障态
    - off：撤防
    """
    return store.arm_fault(None if inp.mode == "off" else inp.mode)


@app.post("/admin/storage/recover")
def recover():
    """存储恢复：核查待核查单（帧完整则确认入账，残缺则释放新签）、
    清理坏尾、解除故障态，之后可续办。"""
    return store.recover_storage()
