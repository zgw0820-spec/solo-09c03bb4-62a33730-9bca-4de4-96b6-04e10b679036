#!/usr/bin/env python3
"""端到端自测：起真实 uvicorn 子进程，覆盖关键操作。

用法：  python3 tests/selftest.py
覆盖：正常换签 / 原单重试幂等 / 旧单改号退回 / 双工位并发同旧号 /
      回执丢失后重启找回 / 半写尾记录截断 / 盒空保留原绑定 / 封签溯源 /
      短写故障（确认未入账、不占新签、原单重试）/
      同步失败（待核查、新签暂扣、故障期查已确认单、恢复核定续办）/
      同步失败后重启（重放核定入账）/ 二次重启台账完整
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PORT = 8791
BASE = f"http://127.0.0.1:{PORT}"

passed, failed = [], []


def check(name, cond, detail=""):
    (passed if cond else failed).append(name)
    print(f"  {'PASS' if cond else 'FAIL'}  {name}" + (f"  | {detail}" if detail else ""))


def api(method, path, body=None):
    req = urllib.request.Request(
        BASE + path, method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def start_server(data_dir, log_path):
    env = dict(os.environ, DATA_DIR=data_dir,
               PRESET=os.path.join(ROOT, "tests", "preset_test.json"))
    logf = open(log_path, "ab")
    p = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(PORT)],
        cwd=ROOT, env=env, stdout=logf, stderr=subprocess.STDOUT)
    for _ in range(150):
        if p.poll() is not None:
            raise RuntimeError(f"server exited early, see {log_path}")
        try:
            s, b = api("GET", "/api/health")
            if s == 200:
                return p, b["pid"]
        except Exception:
            time.sleep(0.1)
    raise RuntimeError(f"server did not start, see {log_path}")


def stop_server(p):
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def state():
    return api("GET", "/api/state")[1]


def main():
    tmp = tempfile.mkdtemp(prefix="sealtest-")
    data_dir = os.path.join(tmp, "data")
    log_path = os.path.join(tmp, "server.log")
    wal_file = os.path.join(data_dir, "wal.log")
    print(f"[selftest] data_dir={data_dir}")
    p, pid = start_server(data_dir, log_path)
    try:
        st = state()
        check("首次启动播种：3 台仪表 + 8 张余号",
              len(st["instruments"]) == 3 and st["pool_remaining"] == 8,
              f"wal.sync_count={st['wal']['sync_count']}")

        print("-- T1 正常换签：作废旧号+绑定新号一起生效")
        s, b = api("POST", "/api/replace", {"order_no": "T-001", "old_seal": "SL-1001"})
        check("T1 换签成功，新号取自未用号 SL-2001",
              s == 200 and b["new_seal"] == "SL-2001" and b["wal_synced"] == 1, json.dumps(b, ensure_ascii=False))
        st = state()
        inst = {i["code"]: i["seal"] for i in st["instruments"]}
        check("T1 仪表绑定已切换，旧号作废可查",
              inst["PG-T01"] == "SL-2001" and
              api("GET", "/api/seals/SL-1001")[1]["where"] == "voided")

        print("-- T2 凭原单重试：取回当次新号，不再同步 WAL")
        syncs_before = state()["wal"]["sync_count"]
        s, b = api("POST", "/api/replace", {"order_no": "T-001", "old_seal": "SL-1001"})
        check("T2 重试返回当次新号 SL-2001 且 wal_synced=0",
              s == 200 and b["replayed"] and b["new_seal"] == "SL-2001" and b["wal_synced"] == 0)
        check("T2 全局 WAL 同步次数未增加",
              state()["wal"]["sync_count"] == syncs_before)

        print("-- T3 旧单改填另一个封签号 -> 退回")
        s, b = api("POST", "/api/replace", {"order_no": "T-001", "old_seal": "SL-1002"})
        check("T3 返回 409 order_mismatch", s == 409 and b["status"] == "order_mismatch",
              json.dumps(b, ensure_ascii=False))

        print("-- T4 双工位并发：不同单换同一旧号，只准一单成功")
        barrier = threading.Barrier(2)
        results = {}

        def fire(tag, order):
            barrier.wait()
            results[tag] = api("POST", "/api/replace", {"order_no": order, "old_seal": "SL-1002"})

        ths = [threading.Thread(target=fire, args=("A", "T-100")),
               threading.Thread(target=fire, args=("B", "T-101"))]
        for t in ths: t.start()
        for t in ths: t.join()
        oks = [t for t, (s, b) in results.items() if s == 200]
        losers = [(t, b) for t, (s, b) in results.items() if s != 200]
        check("T4 恰好一单成功", len(oks) == 1, json.dumps(results, ensure_ascii=False))
        t4_winner = "T-100" if results.get("A", (0,))[0] == 200 else "T-101"
        if losers:
            tag, lb = losers[0]
            check("T4 另一单 already_replaced 且能查到换出的号 SL-2002",
                  lb["status"] == "already_replaced" and lb.get("new_seal") == "SL-2002"
                  and "replaced_by" in lb, json.dumps(lb, ensure_ascii=False))

        print("-- T5 回执丢失：落盘后崩溃，重启后凭原单取回")
        try:
            api("POST", "/api/replace",
                {"order_no": "T-200", "old_seal": "SL-1003", "simulate_crash": True})
            crashed = False
        except Exception:
            crashed = True
        check("T5 回执未送达（连接中断）", crashed)
        p.wait(timeout=10)
        p, pid2 = start_server(data_dir, log_path)
        check("T5 进程已重启（新 pid）", pid2 != pid)
        s, b = api("GET", "/api/orders/T-200")
        check("T5 重启后盘上找回该单，新号 SL-2003",
              s == 200 and b["order"]["new_seal"] == "SL-2003", json.dumps(b, ensure_ascii=False))
        s, b = api("POST", "/api/replace", {"order_no": "T-200", "old_seal": "SL-1003"})
        check("T5 重启后原单重试仍取回 SL-2003（幂等）",
              s == 200 and b["replayed"] and b["new_seal"] == "SL-2003")

        print("-- T6 半写退出：丢弃尾记录后可继续换签")
        api("POST", "/admin/torn")
        p.wait(timeout=10)
        p, _ = start_server(data_dir, log_path)
        rc = state()["wal"]["recovery"]
        check("T6 恢复时丢弃了半写尾记录", rc["torn"] and rc["discarded_bytes"] > 0,
              json.dumps(rc))
        s, b = api("POST", "/api/replace", {"order_no": "T-300", "old_seal": "SL-2001"})
        check("T6 截断后可继续换签（PG-T01: SL-2001 -> SL-2004）",
              s == 200 and b["new_seal"] == "SL-2004", json.dumps(b, ensure_ascii=False))

        print("-- T7 短写故障：确认未入账、不占新签、可原单重试（本次修复核心）")
        size_before = os.path.getsize(wal_file)
        api("POST", "/admin/fault", {"mode": "short_write"})
        s, b = api("POST", "/api/replace", {"order_no": "T-500", "old_seal": "SL-2004"})
        check("T7 短写后回执 503 wal_not_posted（不再谎报成功）",
              s == 503 and b["status"] == "wal_not_posted", json.dumps(b, ensure_ascii=False))
        check("T7 半写尾部已截断（WAL 回到故障前大小）",
              os.path.getsize(wal_file) == size_before,
              f"before={size_before} after={os.path.getsize(wal_file)}")
        s, b = api("GET", "/api/orders/T-500")
        check("T7 失败单未入账（404）", s == 404)
        s, b = api("GET", "/api/seals/SL-2005")
        check("T7 拟定新签 SL-2005 未被占用", s == 200 and b["where"] == "pool_unused")
        s, b = api("POST", "/api/replace", {"order_no": "T-500", "old_seal": "SL-2004"})
        check("T7 检定员用原单重试成功，拿到 SL-2005",
              s == 200 and b["new_seal"] == "SL-2005" and b["wal_synced"] == 1,
              json.dumps(b, ensure_ascii=False))

        print("-- T8 同步失败：待核查、新签暂扣、故障期查已确认单、恢复核定续办")
        api("POST", "/admin/fault", {"mode": "sync_fail"})
        s, b = api("POST", "/api/replace", {"order_no": "T-600", "old_seal": "SL-2002"})
        check("T8 同步失败回执 503 pending_check，拟定新签 SL-2006",
              s == 503 and b["status"] == "pending_check" and b["new_seal"] == "SL-2006",
              json.dumps(b, ensure_ascii=False))
        s, b = api("GET", "/api/orders/T-600")
        check("T8 按单号查询显示待核查", s == 200 and b["status"] == "pending_check")
        s, b = api("GET", "/api/seals/SL-2006")
        check("T8 新签 SL-2006 暂扣不再发（pool_reserved）",
              s == 200 and b["where"] == "pool_reserved")
        s, b = api("POST", "/api/replace", {"order_no": "T-601", "old_seal": "SL-2003"})
        check("T8 故障期间新换签被拒 storage_fault",
              s == 503 and b["status"] == "storage_fault" and b.get("fault") == "fsync_failed",
              json.dumps(b, ensure_ascii=False))
        s, b = api("GET", "/api/orders/T-001")
        check("T8 故障期间已确认的单仍可查", s == 200 and b["order"]["new_seal"] == "SL-2001")
        s, b = api("POST", "/api/replace", {"order_no": "T-001", "old_seal": "SL-1001"})
        check("T8 故障期间已确认单幂等重试仍取回 SL-2001",
              s == 200 and b["replayed"] and b["new_seal"] == "SL-2001")
        s, b = api("POST", "/api/replace", {"order_no": "T-600", "old_seal": "SL-2002"})
        check("T8 待核查单重投仍示待核查、不重复占签",
              s == 409 and b["status"] == "pending_check" and b["new_seal"] == "SL-2006")
        s, b = api("POST", "/admin/storage/recover")
        check("T8 存储恢复：T-600 确认入账，故障态解除",
              "T-600" in b["confirmed"] and b["fault_after"] is None,
              json.dumps(b, ensure_ascii=False))
        s, b = api("GET", "/api/orders/T-600")
        check("T8 恢复后 T-600 已确认，新号 SL-2006",
              s == 200 and b["status"] == "ok" and b["order"]["new_seal"] == "SL-2006")
        s, b = api("POST", "/api/replace", {"order_no": "T-600", "old_seal": "SL-2002"})
        check("T8 恢复后原单重试取回 SL-2006（幂等）",
              s == 200 and b["replayed"] and b["new_seal"] == "SL-2006")
        inst = {i["code"]: i["seal"] for i in state()["instruments"]}
        check("T8 恢复后绑定已切换 PG-T02 -> SL-2006", inst["PG-T02"] == "SL-2006")

        print("-- T9 同步失败且尾部帧真丢：恢复核定未入账、释放新签、原单重试")
        api("POST", "/admin/fault", {"mode": "sync_fail"})
        s, b = api("POST", "/api/replace", {"order_no": "T-610", "old_seal": "SL-2003"})
        check("T9 同步失败回执待核查，拟定新签 SL-2007",
              s == 503 and b["status"] == "pending_check" and b["new_seal"] == "SL-2007")
        os.truncate(wal_file, os.path.getsize(wal_file) - 10)  # 模拟那帧其实没留住
        s, b = api("POST", "/admin/storage/recover")
        check("T9 恢复核定：T-610 确认未入账、释放新签、故障解除",
              "T-610" in b["released"] and b["fault_after"] is None,
              json.dumps(b, ensure_ascii=False))
        s, b = api("GET", "/api/orders/T-610")
        check("T9 T-610 确认未入账（404）", s == 404)
        s, b = api("GET", "/api/seals/SL-2007")
        check("T9 SL-2007 释放回盒", s == 200 and b["where"] == "pool_unused")
        s, b = api("POST", "/api/replace", {"order_no": "T-610", "old_seal": "SL-2003"})
        check("T9 原单重试成功，拿回同一新签 SL-2007",
              s == 200 and b["new_seal"] == "SL-2007", json.dumps(b, ensure_ascii=False))

        print("-- T10 同步失败后直接重启：重放核定入账")
        api("POST", "/admin/fault", {"mode": "sync_fail"})
        s, b = api("POST", "/api/replace", {"order_no": "T-700", "old_seal": "SL-2005"})
        check("T10 同步失败回执待核查，拟定新签 SL-2008",
              s == 503 and b["status"] == "pending_check" and b["new_seal"] == "SL-2008")
        stop_server(p)
        p, _ = start_server(data_dir, log_path)
        s, b = api("GET", "/api/orders/T-700")
        check("T10 重启重放核定：T-700 已确认，新号 SL-2008",
              s == 200 and b["status"] == "ok" and b["order"]["new_seal"] == "SL-2008",
              json.dumps(b, ensure_ascii=False))
        st = state()
        inst = {i["code"]: i["seal"] for i in st["instruments"]}
        check("T10 重启后绑定一致 PG-T01 -> SL-2008、盒里余号 0、无待核查",
              inst["PG-T01"] == "SL-2008" and st["pool_remaining"] == 0 and not st["pending"]
              and st["storage_fault"] is None)

        print("-- T11 盒里没余号 -> 保留原绑定，单号不消耗")
        s, b = api("POST", "/api/replace", {"order_no": "T-400", "old_seal": "SL-2008"})
        check("T11 返回 no_stock", s == 409 and b["status"] == "no_stock", json.dumps(b, ensure_ascii=False))
        inst = {i["code"]: i["seal"] for i in state()["instruments"]}
        check("T11 原绑定保留（PG-T01 仍为 SL-2008）", inst["PG-T01"] == "SL-2008")
        s, b = api("GET", "/api/orders/T-400")
        check("T11 失败单未入账（可日后重试）", s == 404)

        print("-- T12 溯源与未知号")
        s, b = api("GET", "/api/seals/SL-1002")
        check("T12 旧签 SL-1002 可查作废去向", s == 200 and b["where"] == "voided"
              and b["void"]["new_seal"] == "SL-2002")
        s, b = api("GET", "/api/seals/SL-2002")
        check("T12 SL-2002 后来也被换出（T-600 -> SL-2006）",
              s == 200 and b["where"] == "voided" and b["void"]["new_seal"] == "SL-2006")
        s, b = api("POST", "/api/replace", {"order_no": "T-500X", "old_seal": "SL-9999"})
        check("T12 未知旧签返回 404 unknown_seal", s == 404 and b["status"] == "unknown_seal")

        print("-- T13 再重启一次：全部台账仍在，每笔成功单都能查到当次新号")
        stop_server(p)
        p, _ = start_server(data_dir, log_path)
        st = state()
        expected = {"T-001": "SL-2001", t4_winner: "SL-2002", "T-200": "SL-2003",
                    "T-300": "SL-2004", "T-500": "SL-2005", "T-600": "SL-2006",
                    "T-610": "SL-2007", "T-700": "SL-2008"}
        got = {o["order_no"]: o["new_seal"] for o in st["orders"]}
        check("T13 重启找回 8 笔完整换签（含短写/同步失败故障前后的单）",
              got == expected, f"got={got}")
        inst = {i["code"]: i["seal"] for i in st["instruments"]}
        check("T13 仪表绑定与台账一致",
              inst == {"PG-T01": "SL-2008", "PG-T02": "SL-2006", "PG-T03": "SL-2007"},
              json.dumps(inst))
        stop_server(p)
    finally:
        stop_server(p)
        shutil.rmtree(tmp, ignore_errors=True)

    print(f"\n[selftest] 通过 {len(passed)} 项，失败 {len(failed)} 项")
    if failed:
        print("失败项:", ", ".join(failed))
        sys.exit(1)


if __name__ == "__main__":
    main()
