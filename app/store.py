"""换签存储引擎：WAL（预写日志）+ 内存状态。

wal.log 由一串帧组成，每帧格式：
    [4 字节小端 payload 长度][4 字节 crc32(payload)][payload(JSON)]

启动恢复时逐帧校验，遇到半写/校验失败的尾记录即截断丢弃，
已落盘的完整换签记录全部重放回来（包括回执没来得及送到的）。

只有真正改变状态的“换签成功”才写 WAL 并 fsync；
幂等重放、冲突退回、缺号保留均不产生新的 WAL 同步。

落盘故障处理（本次修复）：
- 整条记录落盘后才回成功：write 必须写完整条帧（短写会续写），
  fsync 必须成功，二者任一失败都不回成功。
- 写失败（短写/写错误）：尾部可能残留半条帧，立即截断到已确认落盘位置，
  本单确认未入账 —— 不占新签、不消耗单号，检定员可用原单重试。
- 同步失败（fsync 报错）：记录是否入账一时查不清，本单登记“待核查”，
  拟定的新签暂扣不再发放；存储进入故障态，新换签暂停（已确认的单仍可查），
  存储恢复（recover_storage）或重启重放后核定：帧完整则确认入账，
  帧残缺则截断释放新签、确认未入账。
"""
from __future__ import annotations

import errno
import json
import os
import struct
import threading
import time
import zlib
from pathlib import Path

FRAME_HEADER = struct.Struct("<II")  # (payload_len, crc32)
MAX_PAYLOAD = 1_000_000

# 故障注入模式（一次性，仅作用于下一次 _append，供本地样例/演练复现故障）
FAULT_SHORT_WRITE = "short_write"  # write 只写半条帧，续写报 ENOSPC
FAULT_SYNC_FAIL = "sync_fail"      # 帧写全，但 fsync 报 EIO


class WalNotPosted(Exception):
    """WAL 写入失败：本单确认未入账（半写尾部已尽量截断），不占新签，可原单重试。"""


class WalSyncUncertain(Exception):
    """fsync 失败：记录是否落盘一时查不清。携带待核查记录，由调用方登记待核查。"""

    def __init__(self, rec: dict, frame_len: int, cause: BaseException):
        super().__init__(f"fsync 失败：{cause}")
        self.rec = rec
        self.frame_len = frame_len


class Store:
    def __init__(self, data_dir: str, preset_path: str):
        self.lock = threading.Lock()
        self.data_dir = Path(data_dir)
        self.wal_path = self.data_dir / "wal.log"
        # 内存状态（全部由 WAL 重放/新写入推导）
        self.instruments: dict[str, dict] = {}  # 仪表号 -> {"seal","model"}
        self.seal_index: dict[str, str] = {}    # 当前绑定封签 -> 仪表号
        self.pool: dict[str, str] = {}          # 预印封签 -> "unused" | "reserved" | "used"
        self.orders: dict[str, dict] = {}       # 换签单号 -> 换签记录（不可变历史）
        self.voided: dict[str, dict] = {}       # 已作废旧签 -> {"by_order","new_seal","ts"}
        # 待核查单：同步失败后一时查不清是否入账的换签单（order_no -> {"rec","frame_len","reason"}）
        # 拟定新签在 pool 里标记 "reserved" 暂扣；存储恢复/重启重放后核定去向。
        self.pending: dict[str, dict] = {}
        self.storage_fault: str | None = None   # 存储故障态：故障期间新换签暂停、查询照常
        # 统计
        self.wal_records = 0                    # WAL 中有效记录总数（含重放）
        self.sync_count = 0                     # 本进程实际 fsync 次数
        self.recovery = {"applied": 0, "discarded_bytes": 0, "torn": False, "seeded": False}
        self._wal_size = 0                      # 已确认落盘的字节位置（好帧尾）
        self._inject: str | None = None         # 一次性故障注入（演练用）
        self._open(preset_path)

    # ---------------- 持久化 ----------------

    def _open(self, preset_path: str) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        if self.wal_path.exists() and self.wal_path.stat().st_size > 0:
            self._replay()
            self._wal = open(self.wal_path, "ab", buffering=0)
        else:
            # 追加模式（O_APPEND）：写入始终落在当前文件尾，
            # 运行中截断坏尾后 fd 偏移不会与文件实际大小脱节
            self._wal = open(self.wal_path, "ab", buffering=0)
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
        self._wal_size = good_end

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

    # ---- 故障注入（演练/本地样例用，一次性） ----

    def arm_fault(self, mode: str | None) -> dict:
        """布防下一次 _append 的故障：short_write（短写）/ sync_fail（同步失败）/ None（撤防）。"""
        if mode not in (None, FAULT_SHORT_WRITE, FAULT_SYNC_FAIL):
            raise ValueError(f"未知故障模式: {mode}")
        with self.lock:
            self._inject = mode
            return {"armed": mode}

    def _write_once(self, data: bytes) -> int:
        """单次写。注入 short_write 时：第一次只写半条帧，续写报 ENOSPC。"""
        if self._inject == FAULT_SHORT_WRITE:
            self._inject = "_short_then_fail"
            return self._wal.write(data[: max(1, len(data) // 2)])
        if self._inject == "_short_then_fail":
            self._inject = None
            raise OSError(errno.ENOSPC, "注入故障：续写剩余字节失败（模拟磁盘满）")
        return self._wal.write(data)

    def _fsync_append(self) -> None:
        """_append 路径的 fsync。注入 sync_fail 时报 EIO（一次性）。"""
        if self._inject == FAULT_SYNC_FAIL:
            self._inject = None
            raise OSError(errno.EIO, "注入故障：fsync 返回 EIO（模拟存储同步错误）")
        os.fsync(self._wal.fileno())

    # ---- WAL 追加与截断 ----

    def _append(self, rec: dict) -> dict:
        """写 WAL 并 fsync。整条记录确认落盘后才返回；失败抛异常，绝不谎报成功。
        调用方须持锁。"""
        rec = dict(rec)
        rec["seq"] = self.wal_records + 1
        frame = self._encode(rec)
        # 0) 防御：已确认落盘位置必须与文件实际大小一致，否则宁可拒写也不把记录写歪
        actual = self.wal_path.stat().st_size
        if actual != self._wal_size:
            self.storage_fault = "size_mismatch"
            raise WalNotPosted(
                f"WAL 文件大小 {actual}B 与已确认落盘位置 {self._wal_size}B 不符，"
                f"已置存储故障态，本单未写入")
        # 1) 写完整条帧：短写（write 返回字数不足）会续写，续写失败即整体失败
        written = 0
        try:
            while written < len(frame):
                n = self._write_once(frame[written:])
                if not n:
                    raise OSError(errno.EIO, f"write 只写了 {written}/{len(frame)} 字节")
                written += n
        except OSError as e:
            truncated = self._truncate_tail()
            detail = "半写尾部已截断" if truncated else "半写尾部截断失败，存储已置故障态"
            raise WalNotPosted(f"WAL 写入失败：{e}（{detail}）") from e
        # 2) fsync 失败：帧已写全但落盘与否一时查不清，交由调用方登记待核查
        try:
            self._fsync_append()
        except OSError as e:
            raise WalSyncUncertain(rec, len(frame), e) from e
        # 3) 到这一步才算落盘成功
        self.wal_records += 1
        self._wal_size += len(frame)
        self.sync_count += 1
        return rec

    def _truncate_tail(self) -> bool:
        """把 WAL 截断到已确认落盘位置（_wal_size）。失败置存储故障态。调用方须持锁。"""
        try:
            size = self.wal_path.stat().st_size
            if size < self._wal_size:
                self.storage_fault = "wal_shrunk"  # 文件比已确认位置还短，异常
                return False
            if size > self._wal_size:
                with open(self.wal_path, "r+b") as f:
                    f.truncate(self._wal_size)
                    f.flush()
                    os.fsync(f.fileno())
            return True
        except OSError:
            self.storage_fault = "truncate_failed"
            return False

    def _read_tail_frame(self) -> tuple[dict, int] | None:
        """读取位于 _wal_size 的帧并校验；必须是文件最后一帧。校验不过返回 None。"""
        try:
            size = self.wal_path.stat().st_size
            with open(self.wal_path, "rb") as f:
                f.seek(self._wal_size)
                header = f.read(FRAME_HEADER.size)
                if len(header) < FRAME_HEADER.size:
                    return None
                length, crc = FRAME_HEADER.unpack(header)
                if not (0 < length <= MAX_PAYLOAD):
                    return None
                payload = f.read(length)
                if len(payload) < length or (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
                    return None
                if f.tell() != size:  # 帧后还有别的字节，无法对应到待核查单
                    return None
                return json.loads(payload.decode("utf-8")), FRAME_HEADER.size + length
        except (OSError, ValueError):
            return None

    def recover_storage(self) -> dict:
        """存储恢复：核查待核查单、清理坏尾、解除故障态，之后可续办。

        待核查单逐条核定：帧完整且对得上 -> 再 fsync 确认入账；
        帧残缺/对不上 -> 截断、确认未入账、释放暂扣新签（可原单重试）。
        """
        with self.lock:
            out: dict = {"confirmed": [], "released": [], "error": None,
                         "fault_before": self.storage_fault}
            for order_no, pend in list(self.pending.items()):
                rec = pend["rec"]
                got = self._read_tail_frame()
                ok = (got is not None and got[1] == pend["frame_len"]
                      and got[0].get("type") == "replace"
                      and got[0].get("order_no") == order_no
                      and got[0].get("seq") == rec.get("seq")
                      and got[0].get("new_seal") == rec.get("new_seal"))
                if ok:
                    try:
                        os.fsync(self._wal.fileno())  # 恢复时再同步一次，确认落盘
                    except OSError as e:
                        out["error"] = f"同步仍失败，{order_no} 保持待核查：{e}"
                        continue
                    self._apply(rec)
                    self.wal_records += 1
                    self._wal_size += pend["frame_len"]
                    self.sync_count += 1
                    out["confirmed"].append(order_no)
                else:
                    self._truncate_tail()
                    self.pool[rec["new_seal"]] = "unused"  # 确认未入账：新签释放回盒
                    out["released"].append(order_no)
                del self.pending[order_no]
            if not self.pending:
                ok = self._truncate_tail()  # 尺寸一致时是空操作；有坏尾则截掉
                if ok:
                    try:
                        os.fsync(self._wal.fileno())
                    except OSError as e:
                        ok = False
                        out["error"] = f"存储仍不可用：{e}"
                if ok:
                    self.storage_fault = None
                elif self.storage_fault is None:
                    self.storage_fault = "fsync_failed"
            out["fault_after"] = self.storage_fault
            out["pending"] = sorted(self.pending)
            return out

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

            # 1.5) 待核查单：同步失败后一时查不清，拟定新签暂扣中，恢复核查前不再发
            pend = self.pending.get(order_no)
            if pend is not None:
                rec = pend["rec"]
                note = "" if rec["old_seal"] == old_seal else (
                    f"（注意：本单待核查记录里的旧签是 {rec['old_seal']}）")
                return 409, {**base, "status": "pending_check", "wal_synced": 0,
                             "tentative": True, "instrument": rec["instrument"],
                             "new_seal": rec["new_seal"],
                             "message": "该单同步失败后待核查" + note +
                                        "：新签已暂扣不再发；请做存储恢复或重启核定后再续办"}

            # 2) 存储故障态：已确认的单仍可查（上面两个分支），新换签暂停
            if self.storage_fault is not None:
                return 503, {**base, "status": "storage_fault", "wal_synced": 0,
                             "fault": self.storage_fault,
                             "message": "存储故障中：已确认的单仍可查，新换签待存储恢复后续办"}

            # 3) 旧签必须还是某台仪表的当前绑定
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

            # 4) 盒里没余号 -> 保留原绑定，不写 WAL，单号不消耗
            new_seal = next((s for s, st in self.pool.items() if st == "unused"), None)
            if new_seal is None:
                return 409, {**base, "status": "no_stock", "wal_synced": 0,
                             "message": "盒里没余号，保留原绑定", "instrument": inst}

            # 5) 作废旧号 + 绑定新号：同一条 WAL 记录，整条落盘后才回成功
            rec = {"type": "replace", "order_no": order_no, "instrument": inst,
                   "old_seal": old_seal, "new_seal": new_seal, "ts": time.time()}
            try:
                rec = self._append(rec)
            except WalNotPosted as e:
                # 确认未入账：不占新签、不消耗单号，可原单重试
                return 503, {**base, "status": "wal_not_posted", "wal_synced": 0,
                             "message": f"{e}；本单确认未入账、未占新签，可用原单重试"}
            except WalSyncUncertain as e:
                # 一时查不清：登记待核查、暂扣新签、进入存储故障态
                self.pending[order_no] = {"rec": e.rec, "frame_len": e.frame_len,
                                          "reason": str(e), "since": time.time()}
                self.pool[new_seal] = "reserved"
                self.storage_fault = "fsync_failed"
                return 503, {**base, "status": "pending_check", "wal_synced": 0,
                             "tentative": True, "instrument": inst, "new_seal": new_seal,
                             "message": "同步失败，是否入账一时查不清：本单待核查，"
                                        "新签已暂扣不再发；存储恢复或重启后核定"}
            self._apply(rec)
            return 200, {**base, "status": "ok", "replayed": False, "wal_synced": 1,
                         "instrument": inst, "new_seal": new_seal, "seq": rec["seq"]}

    # ---------------- 查询 ----------------

    def get_order(self, order_no: str) -> tuple[int, dict]:
        with self.lock:
            rec = self.orders.get(order_no)
            if rec is not None:
                return 200, {"status": "ok", "order": rec}
            pend = self.pending.get(order_no)
            if pend is not None:
                return 200, {"status": "pending_check", "order_no": order_no,
                             "tentative": pend["rec"], "reason": pend["reason"],
                             "message": "同步失败后是否入账一时查不清：本单待核查，"
                                        "新签已暂扣；存储恢复或重启后核定"}
            return 404, {"order_no": order_no, "status": "not_found"}

    def seal_info(self, seal: str) -> tuple[int, dict]:
        with self.lock:
            if seal in self.seal_index:
                return 200, {"seal": seal, "where": "bound",
                             "instrument": self.seal_index[seal]}
            if seal in self.voided:
                return 200, {"seal": seal, "where": "voided", "void": self.voided[seal]}
            if seal in self.pool:
                if self.pool[seal] == "reserved":
                    by = next((o for o, p in self.pending.items()
                               if p["rec"]["new_seal"] == seal), None)
                    return 200, {"seal": seal, "where": "pool_reserved",
                                 "pending_order": by,
                                 "message": "被待核查单暂扣，核查前不再发放"}
                return 200, {"seal": seal, "where": "pool_unused"}
            return 404, {"seal": seal, "where": "unknown"}

    def stats(self) -> dict:
        with self.lock:
            return {
                "pid": os.getpid(),
                "storage_fault": self.storage_fault,
                "instruments": [{"code": c, "seal": d["seal"], "model": d["model"]}
                                for c, d in self.instruments.items()],
                "pool": [{"seal": s, "status": st} for s, st in self.pool.items()],
                "pool_remaining": sum(1 for st in self.pool.values() if st == "unused"),
                "orders": [dict(o) for o in self.orders.values()],
                "pending": [{**p["rec"], "reason": p["reason"]}
                            for p in self.pending.values()],
                "wal": {"records": self.wal_records,
                        "sync_count": self.sync_count,
                        "size_bytes": self.wal_path.stat().st_size,
                        "durable_bytes": self._wal_size,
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
