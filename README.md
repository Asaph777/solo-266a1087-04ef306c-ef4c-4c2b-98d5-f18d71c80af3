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
| POST | `/corrections` | 偏置订正：闭区间内该炉已确认温度加偏置（幂等） |
| GET  | `/corrections/{correction_id}` | 查询订正单（修改条数、涉及卷、逐笔原值/新值） |
| GET  | `/corrections` | 列出全部订正单 |
| GET  | `/health` | 健康检查、当前活动卷、下一个记录号 |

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


### 5. 偏置订正（交接前修正）

```bash
curl -s -X POST localhost:8000/corrections \
  -H 'Content-Type: application/json' \
  -d '{"correction_id":"CO-2001","furnace_id":"F-01",
       "from_record_no":27,"to_record_no":31,"bias":-2.5}'
# {"correction_id":"CO-2001","modified_count":5,
#  "volume_ids":["vol-000002","vol-000003"],"status":"applied", ...}
```

- `from_record_no`..`to_record_no` 是**闭区间**，只订正该炉（`furnace_id`）的记录；
  `bias` 可正可负，按十进制精确相加（不引入浮点误差）。
- 返回 `modified_count`（修改条数）与 `volume_ids`（涉及卷号）；`GET
  /corrections/{id}` 还可查到逐卷、逐笔的 `original_temperature` 与
  `new_temperature`。
- **同单号同参数重发**返回原结果（HTTP 200），不会重复累加；**同单号换参数**
  返回 409。
- **整单拒绝、各卷不变**的情形（HTTP 409）：
  - 区间越过当前最大已确认记录号（取在场各卷最大号与交接台账分界号的较大者）；
  - 区间触及任一交接单号段，而其旧卷目录已移走（无论该单是否已 ack）；
  - 区间触及任一**已 ack** 交接单的号段——该卷 `records.csv` 已定稿，永不再改写；
  - 区间内该炉没有任何可订正的已确认温度（如区间记录全属别的炉）。
- 同卷订正与 ack 并发时两者串行：**ack 一旦成功，盘上 CSV 即定稿**，此后针对
  该卷号段的订正会被拒绝；ack 之前已成功的订正一定已写进定稿文件。
- 订正期间新采样与封卷照常进行（同一队列串行，不丢不重）。

### 6. 订正的崩溃安全

订正先以**绝对新温度**写进 `corrections.jsonl`（含每笔目标行的原值），再逐卷
整文件 `tmp + rename` 原子替换。强停可能停在"只改了一部分卷"，重启时对未标记
`correction_committed` 的订正按绝对值重放：同一单在所涉各卷要么全未生效、
要么恰好生效一次，绝不会叠加两次；重写时按"换行即提交"丢弃撕裂尾行，
读取任何一卷都不会看到残缺行。已提交的订正其结果也会出现在查单结果里。

## 数据卷布局

```
/data
├── handovers.jsonl                 # 全局 append-only 交接台账（fsync）
├── corrections.jsonl               # 全局 append-only 订正台账（fsync）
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
   重提同一交接单号沿用原分界。
4. **发号不依赖旧卷在场**：重启后 `下一号 = max(各卷CSV最大记录号, 台账分界号) + 1`。
   取走封好的旧卷目录再重启，新卷照常续写、发号不回退、不重号。
5. **元数据原子替换**：`volume.json`、回执文件均以 `tmp + rename + 目录 fsync` 落盘。
6. **订正绝对值重放**：`corrections.jsonl` 记录每笔目标行的原值与偏置，落卷时按
   原值 + 偏置算出绝对新温度并整卷原子替换；重启对未完成的订正重放，跨卷订正
   不会出现"只改了一半"的半成品，也不会重复叠加。

## 测试

端到端测试会自行启停服务子进程，用 `SIGKILL` 模拟强停，覆盖：

- 全局递增发号与 CSV 落盘
- 封卷回执末笔号、新卷从下一号开始、交接单幂等
- 未回执强停 → 挂两卷重启 → 已确认记录各留一份、分界沿用
- CSV 撕裂尾行截断修复
- 成功回执与卷上回执文件
- 取走旧卷目录后重启，新卷续写发号不回退
- 20 并发发号不重不漏、参数校验与 404
- 跨卷偏置订正：修改条数/涉及卷、同号同参幂等、同号换参 409、整单拒绝各卷不变
- 订正落盘途中强停 → 重启只生效一次、撕裂行丢弃、新采样照常
- 订正与 ack 并发：ack 定稿后不可再改写、CSV 无残缺行

```bash
python3 -I tests/test_e2e.py
```
