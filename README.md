# 炉温记录与卷交接服务（furnace-log）

热处理车间交班场景：值班员把**旧记录盘（卷）**送去质检，炉温采样在**新卷**上继续记录。
服务把炉号、采样时间、温度落到本地数据卷的 CSV，落盘成功后返回**全局递增记录号**；
凭**交接单号**封卷，回执给出旧卷的**末笔记录号**；收到成功回执即可取走旧卷，
质检直接从卷上的 `records.csv` 读到该卷全部已确认记录。

仅使用 Python 标准库实现，无第三方依赖；通过 Docker Compose 启动。

## 启动

```bash
docker compose up --build -d
# 服务监听 http://localhost:8000
# 持久化在命名卷 furnace-data -> 容器内 /data
```

本地裸跑（无需安装任何包，Python 3.11+）：

```bash
DATA_DIR=./data PORT=8000 python3 -I app/server.py
```

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/records` | 写入一条炉温记录，落盘后返回全局递增记录号 |
| POST | `/handovers` | 凭交接单号封卷；返回旧卷末笔记录号并创建新卷（幂等） |
| POST | `/handovers/{handover_id}/ack` | 交接成功回执；卷上生成 `handover_receipt.json` |
| GET  | `/handovers/{handover_id}` | 查询交接单状态 |
| GET  | `/volumes` | 列出所有卷及封卷/活动状态 |
| GET  | `/volumes/{volume_id}` | 查询单卷元数据 |
| GET  | `/volumes/{volume_id}/records` | 取该卷 CSV（内容与盘上文件一致） |
| GET  | `/health` | 健康检查、当前活动卷、下一个记录号；缺卷降级时 `degraded=true` 并报出 `missing_volume_id` |

### 缺卷恢复（活动卷没挂上）

换班后若**已经存过记录的活动卷目录不在数据盘上**（卷未挂载/被取走），重启恢复不会
静默创建同号空卷、也不会重发用过的记录号，而是进入**缺卷降级态**：

- `GET /health` 返回 HTTP 200，`degraded=true`、`status="degraded"`，并通过
  `missing_volume_id`（以及同义的 `missing_volume` / `missing_active_volume`、
  `active_volume`）报出缺失卷号；`next_record_no` 给出挂回后应继续的下一号。
- `GET /volumes` 的 `volumes` 仍只列盘上在线卷（缺失卷不混入，与 T6 取走旧卷后的
  列表约定一致），响应另带 `missing_volumes` 数组报出缺失卷号与原因；
  `GET /volumes/{缺失卷}` 与该卷 CSV 仍按“卷不存在”返回 404，卷号以状态接口为准。
- `POST /records` 与**新的** `POST /handovers`（新交接单号）一律返回
  `503 {"code":"active_volume_missing","missing_volume_id":...}`，不写入任何数据。
- 在线的**封存卷**不受影响：`GET /volumes`、`GET /volumes/{id}`、
  `GET /volumes/{id}/records`、`GET /handovers/{id}`、ack 都正常可用；
  同一交接单号的幂等重提仍返回原分界。
- 把**原卷目录挂回原位再重启**：原 `records.csv` 原样可读，活动卷恢复，
  发号从该卷最大记录号（与全局台账）的下一号继续，不重号。

恢复判定依据（见 `allocations.jsonl` 发号台账）：

1. 发号台账证明缺失卷曾拿到记录号 → 确属“用过的活动卷脱落”，按上述缺卷降级；
2. 新格式账上该卷从未发号，且交接台账里分界已保存、新卷目录不存在
   → 即“分界已保存、新卷还没建好”的强停窗口，重启按**原分界自动补齐新卷**完成交接；
3. 旧版数据（没有 `allocations.jsonl`）可直接升级；若旧账无法判明缺失卷属于
   第 1 种还是第 2 种，**先按缺卷降级报出卷号**，绝不猜测重建。

### 1. 写炉温记录

```bash
curl -s -X POST localhost:8000/records \
  -H 'Content-Type: application/json' \
  -d '{"furnace_id":"F-01","temperature":850.5,"sampled_at":"2026-12-09T08:00:00+00:00"}'
# {"record_no":1,"volume_id":"vol-000001","furnace_id":"F-01", ...}
```

`sampled_at` 可省略，省略时取服务端 UTC 时间。记录号在写入 CSV 并 `fsync`
之后才返回，因此返回成功即代表已确认落盘。

### 2. 封卷（交接）

```bash
curl -s -X POST localhost:8000/handovers \
  -H 'Content-Type: application/json' -d '{"handover_id":"HD-1001"}'
# {"handover_id":"HD-1001","old_volume_id":"vol-000001",
#  "new_volume_id":"vol-000002","last_record_no":3,"acked":false, ...}
```

- `last_record_no` 即旧卷末笔记录号；新卷从 `last_record_no + 1` 继续发号。
- **同一交接单号重复提交是幂等的**：返回同一分界，不会再建新卷。
- 即使还没回执，新卷也可以立刻确认写入。

### 3. 成功回执

```bash
curl -s -X POST localhost:8000/handovers/HD-1001/ack
```

回执成功后，旧卷目录生成 `handover_receipt.json`，此时即可取走旧卷目录。
重复 ack 也是幂等的。

### 4. 质检读 CSV

```bash
curl localhost:8000/volumes/vol-000001/records
# 或直接读数据卷文件：/data/volumes/vol-000001/records.csv
```

CSV 格式：

```csv
record_no,furnace_id,sampled_at,temperature
1,F-01,2026-12-09T08:00:00+00:00,850.5
```

## 数据卷布局

```
/data
├── handovers.jsonl                 # 全局 append-only 交接台账（fsync）
├── allocations.jsonl               # 全局 append-only 发号台账（每条已确认记录一行）
└── volumes/
    ├── vol-000001/
    │   ├── records.csv             # 该卷全部已确认记录，质检直接读
    │   ├── volume.json             # 卷元数据（封卷状态、交接单号）
    │   └── handover_receipt.json   # ack 后生成的回执
    └── vol-000002/ ...
```

## 崩溃安全（如何满足交班要求）

1. **记录即确认**：每条记录先追加写 CSV，`flush + fsync` 成功才返回记录号。
2. **换行符即提交标记**：崩溃可能留下写了一半的尾行（无换行）。重启时
   `volumes/*/records.csv` 中末尾不带 `\n` 的行一律截断丢弃，因此已确认记录
   恰好保留一份，不会把半截数据算进去。
3. **封卷先记账**：封卷意图先追加进 `handovers.jsonl` 并 `fsync`，再封旧卷、
   建新卷。强停后重启按台账对账：补齐缺失的新卷、恢复封卷状态，所以
   "新卷已有确认、封卷还未回执就强停，挂两卷重启"后两卷已确认记录各留一份，
   重提同一交接单号沿用原分界。若强停恰好发生在"分界已保存、新卷还没建好"
   的窗口，重启凭台账（辅以 `allocations.jsonl` 证明新卷尚未发号）按原分界
   补齐新卷，交接照常完成。
4. **发号不依赖旧卷在场**：重启后 `下一号 = max(各卷CSV最大记录号, 台账分界号,
   发号台账最大号) + 1`。取走封好的旧卷目录再重启，新卷照常续写、发号不回退、不重号。
5. **元数据原子替换**：`volume.json`、回执文件均以 `tmp + rename + 目录 fsync` 落盘。
6. **缺卷不误建**：恢复时若链尾活动卷目录缺失，先用 `allocations.jsonl` 判定该卷
   是否已经发过记录：发过则进入缺卷降级（报卷号、拒写、保读在线封存卷，挂回重启恢复）；
   旧版账无法判明时一律先报缺卷，绝不重建同号空卷导致重号。

## 测试

端到端测试会自行启停服务子进程，用 `SIGKILL` 模拟强停，覆盖：

- 全局递增发号与 CSV 落盘
- 封卷回执末笔号、新卷从下一号开始、交接单幂等
- 未回执强停 → 挂两卷重启 → 已确认记录各留一份、分界沿用
- CSV 撕裂尾行截断修复
- 成功回执与卷上回执文件
- 取走旧卷目录后重启，新卷续写发号不回退
- 20 并发发号不重不漏、参数校验与 404

```bash
python3 -I tests/test_e2e.py
```
