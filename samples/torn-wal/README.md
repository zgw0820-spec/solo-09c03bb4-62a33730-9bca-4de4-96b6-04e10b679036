# 半写退出样例

`wal.log` 是一份真实生成的 WAL 文件，内容为：

1. 预置播种记录（5 台仪表 + 10 张预印封签号）
2. 两笔完整换签：`JD-DEMO-0001`（SL-1001→SL-2001）、`JD-DEMO-0002`（SL-1002→SL-2002）
3. **尾部半条帧**：`JD-DEMO-0003` 的换签记录只写了一半进程就“崩溃”了

由 `python3 scripts/make_torn_sample.py` 生成。

## 怎么用它验证恢复

```bash
# 本地裸跑
rm -rf data && mkdir data
cp samples/torn-wal/wal.log data/wal.log
uvicorn app.main:app
```

```bash
# Docker Compose（./data 已绑定挂载到容器 /data）
rm -rf data && mkdir data
cp samples/torn-wal/wal.log data/wal.log
docker compose up
```

预期：服务正常启动，前两笔换签完整找回（查 `GET /api/orders/JD-DEMO-0001`），
`GET /api/state` 的 `wal.recovery` 显示 `torn: true` 且 `discarded_bytes > 0`，
半写的 `JD-DEMO-0003` 被丢弃、不存在于台账，之后仍可正常换签。
