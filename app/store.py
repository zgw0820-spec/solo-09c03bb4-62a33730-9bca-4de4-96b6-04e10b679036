"""换签存储引擎：WAL（预写日志）+ 内存状态。

wal.log 由一串帧组成，每帧格式：
    [4 字节小端 payload 长度][4 字节 crc32(payload)][payload(JSON)]

启动恢复时逐帧校验，遇到半写/校验失败的尾记录即截断丢弃，
已落盘的完整换签记录全部重放回来（包括回执没来得及送到的）。

只有真正改变状态的“换签成功”才写 WAL 并 fsync；
幂等重放、冲突退回、缺号保留均不产生新的 WAL 同步。
"""
from __future__ import annotations

import json
import os
import struct
import threading
import time
import zlib
from pathlib import Path

FRAME_HEADER = struct.Struct("<II")  # (payload_len, crc32)
MAX_PAYLOAD = 1_000_000


class Store:
    def __init__(self, data_dir: str, preset_path: str):
        self.lock = threading.Lock()
        self.data_dir = Path(data_dir)
        self.wal_path = self.data_dir / "wal.log"
        # 内存状态（全部由 WAL 重放/新写入推导）
        self.instruments: dict[str, dict] = {}  # 仪表号 -> {"seal","model"}
        self.seal_index: dict[str, str] = {}    # 当前绑定封签 -> 仪表号
        self.pool: dict[str, str] = {}          # 预印封签 -> "unused" | "used"
        self.orders: dict[str, dict] = {}       # 换签单号 -> 换签记录（不可变历史）
        self.voided: dict[str, dict] = {}       # 已作废旧签 -> {"by_order","new_seal","ts"}
        # 统计
        self.wal_records = 0                    # WAL 中有效记录总数（含重放）
        self.sync_count = 0                     # 本进程实际 fsync 次数
        self.recovery = {"applied": 0, "discarded_bytes": 0, "torn": False, "seeded": False}
        self._open(preset_path)

    # ---------------- 持久化 ----------------

    def _open(self, preset_path: str) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        if self.wal_path.exists() and self.wal_path.stat().st_size > 0:
            self._replay()
            self._wal = open(self.wal_path, "ab", buffering=0)
        else:
            self._wal = open(self.wal_path, "wb", buffering=0)
            self._seed(preset_path)

    def _replay(self) -> None:
        """重放完整帧；第一个坏帧处截断，丢弃半写尾记录。"""
        size = self.wal_path.stat().st_size
        good_end = 0
        torn = False
        with open(self.wal_path, "rb") as f:
            while True:
                header = f.read(FRAME_HEADER.size)
                if len(header) == 0:
                    break  # 正好读到帧边界，干净结束
                if len(header) < FRAME_HEADER.size:
                    torn = True
                    break
                length, crc = FRAME_HEADER.unpack(header)
                if not (0 < length <= MAX_PAYLOAD):
                    torn = True
                    break
                payload = f.read(length)
                if len(payload) < length or (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
                    torn = True
                    break
                self._apply(json.loads(payload.decode("utf-8")))
                self.wal_records += 1
                self.recovery["applied"] += 1
                good_end = f.tell()
        if torn and good_end < size:
            with open(self.wal_path, "r+b") as f:
                f.truncate(good_end)
            self.recovery["torn"] = True
            self.recovery["discarded_bytes"] = size - good_end

    def _seed(self, preset_path: str) -> None:
        preset = json.loads(Path(preset_path).read_text(encoding="utf-8"))
        for inst in preset["instruments"]:
            self._apply(self._append({"type": "instrument", "code": inst["code"],
                                      "seal": inst["seal"], "model": inst.get("model", "")}))
        for seal in preset["pool"]:
            self._apply(self._append({"type": "pool_seal", "seal": seal}))
        self.recovery["seeded"] = True

    @staticmethod
    def _encode(rec: dict) -> bytes:
        payload = json.dumps(rec, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        return FRAME_HEADER.pack(len(payload), zlib.crc32(payload) & 0xFFFFFFFF) + payload

    def _append(self, rec: dict) -> dict:
        """写 WAL 并 fsync，落盘成功后才算数。调用方须持锁。"""
        self.wal_records += 1
        rec = dict(rec)
        rec["seq"] = self.wal_records
        self._wal.write(self._encode(rec))
        os.fsync(self._wal.fileno())
        self.sync_count += 1
        return rec

    def _apply(self, rec: dict) -> None:
        t = rec["type"]
        if t == "instrument":
            self.instruments[rec["code"]] = {"seal": rec["seal"], "model": rec.get("model", "")}
            self.seal_index[rec["seal"]] = rec["code"]
        elif t == "pool_seal":
            self.pool.setdefault(rec["seal"], "unused")
        elif t == "replace":
            inst, old, new = rec["instrument"], rec["old_seal"], rec["new_seal"]
            self.pool[new] = "used"
            self.seal_index.pop(old, None)
            self.seal_index[new] = inst
            if inst in self.instruments:
                self.instruments[inst]["seal"] = new
            self.voided[old] = {"by_order": rec["order_no"], "new_seal": new, "ts": rec["ts"]}
            self.orders[rec["order_no"]] = rec

    # ---------------- 业务操作 ----------------

    def replace(self, order_no: str, old_seal: str, t0: float) -> tuple[int, dict]:
        """换签主流程。返回 (HTTP 状态码, 响应体)。"""
        with self.lock:
            wait_ms = (time.perf_counter() - t0) * 1000
            base = {"order_no": order_no, "old_seal": old_seal, "wait_ms": round(wait_ms, 2)}

            # 1) 单号幂等：原单重试 -> 取回当次新号（哪怕该号后来又换过）
            existing = self.orders.get(order_no)
            if existing is not None:
                if existing["old_seal"] != old_seal:
                    return 409, {**base, "status": "order_mismatch", "wal_synced": 0,
                                 "message": "该换签单已用于另一个封签号，退回",
                                 "existing": {"old_seal": existing["old_seal"],
                                              "new_seal": existing["new_seal"]}}
                return 200, {**base, "status": "ok", "replayed": True, "wal_synced": 0,
                             "instrument": existing["instrument"],
                             "new_seal": existing["new_seal"],
                             "message": "原单重试，取回当次的新号"}

            # 2) 旧签必须还是某台仪表的当前绑定
            inst = self.seal_index.get(old_seal)
            if inst is None:
                v = self.voided.get(old_seal)
                if v is not None:
                    # 另一工位已抢先换过：本单不成功，但能查到换出的号
                    return 409, {**base, "status": "already_replaced", "wal_synced": 0,
                                 "message": "该旧封签已被其他换签单换过",
                                 "replaced_by": v["by_order"], "new_seal": v["new_seal"]}
                return 404, {**base, "status": "unknown_seal", "wal_synced": 0,
                             "message": "旧封签号不在任何仪表的当前绑定上"}

            # 3) 盒里没余号 -> 保留原绑定，不写 WAL，单号不消耗
            new_seal = next((s for s, st in self.pool.items() if st == "unused"), None)
            if new_seal is None:
                return 409, {**base, "status": "no_stock", "wal_synced": 0,
                             "message": "盒里没余号，保留原绑定", "instrument": inst}

            # 4) 作废旧号 + 绑定新号：同一条 WAL 记录，一次落盘，一起生效
            rec = self._append({"type": "replace", "order_no": order_no, "instrument": inst,
                                "old_seal": old_seal, "new_seal": new_seal, "ts": time.time()})
            self._apply(rec)
            return 200, {**base, "status": "ok", "replayed": False, "wal_synced": 1,
                         "instrument": inst, "new_seal": new_seal, "seq": rec["seq"]}

    # ---------------- 查询 ----------------

    def get_order(self, order_no: str) -> tuple[int, dict]:
        with self.lock:
            rec = self.orders.get(order_no)
            if rec is None:
                return 404, {"order_no": order_no, "status": "not_found"}
            return 200, {"status": "ok", "order": rec}

    def seal_info(self, seal: str) -> tuple[int, dict]:
        with self.lock:
            if seal in self.seal_index:
                return 200, {"seal": seal, "where": "bound",
                             "instrument": self.seal_index[seal]}
            if seal in self.voided:
                return 200, {"seal": seal, "where": "voided", "void": self.voided[seal]}
            if seal in self.pool:
                return 200, {"seal": seal, "where": "pool_unused"}
            return 404, {"seal": seal, "where": "unknown"}

    def stats(self) -> dict:
        with self.lock:
            return {
                "pid": os.getpid(),
                "instruments": [{"code": c, "seal": d["seal"], "model": d["model"]}
                                for c, d in self.instruments.items()],
                "pool": [{"seal": s, "status": st} for s, st in self.pool.items()],
                "pool_remaining": sum(1 for st in self.pool.values() if st == "unused"),
                "orders": [dict(o) for o in self.orders.values()],
                "wal": {"records": self.wal_records,
                        "sync_count": self.sync_count,
                        "size_bytes": self.wal_path.stat().st_size,
                        "recovery": dict(self.recovery)},
            }

    # ---------------- 故障演练 ----------------

    def hard_crash(self) -> None:
        """已落盘后立刻崩溃：回执永远送不到客户端。"""
        os._exit(1)

    def torn_exit(self) -> None:
        """模拟半写退出：写半条帧并 fsync 后崩溃，留给恢复流程截断。"""
        ghost = {"type": "replace", "order_no": "GHOST-NEVER-COMMITTED",
                 "instrument": "PG-XXX", "old_seal": "SL-9999",
                 "new_seal": "SL-9998", "ts": time.time()}
        frame = self._encode(ghost)
        half = frame[:FRAME_HEADER.size + len(frame) // 3]  # 头完整、payload 只写了一半
        with self.lock:
            self._wal.write(half)
            os.fsync(self._wal.fileno())
        os._exit(1)
