#!/usr/bin/env python3
"""生成“半写退出”样例：samples/torn-wal/wal.log

用正式预置数据建库、做两笔换签，再在 WAL 尾部追加半条帧，
模拟进程在写 WAL 途中崩溃留下的现场。用法见 samples/torn-wal/README.md。
"""
import json
import os
import shutil
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from app.store import FRAME_HEADER, Store  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "samples", "torn-wal")


def main():
    tmp = tempfile.mkdtemp(prefix="torn-sample-")
    try:
        store = Store(tmp, os.path.join(ROOT, "seed", "preset.json"))
        store.replace("JD-DEMO-0001", "SL-1001", time.perf_counter())
        store.replace("JD-DEMO-0002", "SL-1002", time.perf_counter())

        # 追加半条帧：帧头完整，payload 只写一半，并 fsync 确保落盘
        ghost = {"type": "replace", "order_no": "JD-DEMO-0003",
                 "instrument": "PG-003", "old_seal": "SL-1003",
                 "new_seal": "SL-2003", "ts": time.time()}
        payload = json.dumps(ghost, ensure_ascii=False).encode()
        import zlib
        frame = FRAME_HEADER.pack(len(payload), zlib.crc32(payload) & 0xFFFFFFFF) + payload
        half = frame[:FRAME_HEADER.size + len(payload) // 2]
        store._wal.write(half)
        os.fsync(store._wal.fileno())
        store._wal.close()

        os.makedirs(OUT, exist_ok=True)
        shutil.copy(os.path.join(tmp, "wal.log"), os.path.join(OUT, "wal.log"))
        size = os.path.getsize(os.path.join(OUT, "wal.log"))
        print(f"已生成 {OUT}/wal.log（{size} 字节，尾部含 {len(half)} 字节半写帧）")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
