# 短写 / 同步失败：可重复触发的本地样例

不依赖任何特殊硬件，用内置的一次性故障注入即可重复复现两类落盘故障，
并观察修复后的行为。故障通过 `POST /admin/fault` 布防，**只对下一笔换签生效**：

| 模式 | 注入的故障 | 期望行为 |
|---|---|---|
| `short_write` | `write()` 只写半条帧、续写报 `ENOSPC`（模拟磁盘满/内核短写） | 回执 `503 wal_not_posted`：确认未入账、不占新签，可原单重试 |
| `sync_fail` | 帧写全但 `fsync()` 报 `EIO`（模拟存储同步错误） | 回执 `503 pending_check`：单转待核查、新签暂扣、存储进入故障态 |
| `off` | 撤防 | — |

## 短写（确认未入账，可原单重试）

```bash
docker compose up --build -d     # 或本地 uvicorn app.main:app --port 8000
B=http://localhost:8080          # 本地裸跑用 http://localhost:8000

curl -X POST $B/admin/fault -H 'Content-Type: application/json' -d '{"mode":"short_write"}'
curl -X POST $B/api/replace  -H 'Content-Type: application/json' \
     -d '{"order_no":"JD-A-0001","old_seal":"SL-1001"}'
# -> 503 wal_not_posted：本单确认未入账、未占新签（半写尾部已截断）

curl $B/api/orders/JD-A-0001     # -> 404，确认未入账
curl $B/api/seals/SL-2001        # -> pool_unused，新签未被占

curl -X POST $B/api/replace  -H 'Content-Type: application/json' \
     -d '{"order_no":"JD-A-0001","old_seal":"SL-1001"}'
# -> 200 ok，检定员用原单重试成功，拿到 SL-2001
```

修复前同样的短写会回 `200 ok` 并把半条帧留在 WAL 尾部；
其后续办的单重启重放时会随坏尾一起被截断 —— 即“成功回执的单重启后查不到”。

## 同步失败（待核查，新签暂扣，恢复/重启后核定）

```bash
curl -X POST $B/admin/fault -H 'Content-Type: application/json' -d '{"mode":"sync_fail"}'
curl -X POST $B/api/replace  -H 'Content-Type: application/json' \
     -d '{"order_no":"JD-B-0001","old_seal":"SL-1002"}'
# -> 503 pending_check：是否入账一时查不清，拟定新签 SL-2002 暂扣

curl $B/api/orders/JD-B-0001     # -> 200 pending_check（待核查）
curl $B/api/seals/SL-2002        # -> pool_reserved（暂扣，不再发放）
curl -X POST $B/api/replace -H 'Content-Type: application/json' \
     -d '{"order_no":"JD-A-0002","old_seal":"SL-1003"}'
# -> 503 storage_fault：故障期间新换签暂停
curl $B/api/orders/JD-A-0001     # -> 200，故障期间已确认的单仍可查
```

核定有两条路：

```bash
# 路 1：存储恢复（不重启）。帧完整 -> 确认入账；帧残缺 -> 释放新签、确认未入账
curl -X POST $B/admin/storage/recover
# -> {"confirmed":["JD-B-0001"], ...} 之后可续办

# 路 2：直接重启（docker restart 策略自动拉起）。启动重放 WAL 核定
curl -X POST $B/admin/kill
curl $B/api/orders/JD-B-0001     # 帧完整 -> 已确认，新号 SL-2002
```

> 说明：本机演示中 `sync_fail` 注入时帧已写进文件（页缓存），所以两条路都核定为
> “确认入账”。要演示“确认未入账”，可在恢复前手动截掉 WAL 尾部
> （`truncate -s -10 data/wal.log`）模拟那帧真的没留住，再调用恢复：
> 结果为 `released`，暂扣新签回盒，可原单重试（`tests/selftest.py` T9 自动覆盖此路径）。

## 双工位页演示

打开 `http://localhost:8080`，「联调操作」栏有对应按钮：
**模拟短写（下一单）/ 模拟同步失败（下一单）/ 存储恢复·核查续办 / 重启服务**。
顶栏实时显示存储是否故障、待核查单数；台账里待核查单以黄色“待核查”标出，
封签盒里被暂扣的新签显示“暂扣”。
