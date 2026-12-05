# 异常归组 API（FastAPI + SQLite）

多个容器副本先后报错时，值班员用它判断它们是不是崩在同一处。服务分批
接收带**启动编号（run_id）**和**行号（line_no）**的 stderr，只处理从
`Traceback (most recent call last):` 标题到单行异常名+消息的普通堆栈；
日志允许乱序、跨批补交，按异常类型和最后一帧的文件/行号归组。

## 实现的功能

| 需求 | 实现方式 |
| --- | --- |
| 分批接收 stderr | `POST /logs/batches`，同批可含多个启动编号的多行 |
| 只处理普通堆栈 | 正则限定头行 / `File "...", line N, in ...` 帧行 / 列 0 异常末行；其余内容不参与归组 |
| 乱序补交 | 行按 `(run_id, line_no)` 存储，解析只看当前已收到的行号集合，与到达顺序无关 |
| 同次启动 + 行号连续 | 完整堆栈要求头行到末行之间每个整数行号都已收到；缺行列 `pending_items` 待补，缺行补齐后自动成组 |
| 归组键 | `异常类型 + 最后一帧文件 + 最后一帧行号`，存于 `groups` 维度表 |
| 同次启动同一起始行只记一次 | `stacks` 表主键 `(run_id, start_line)`，重算时 upsert 语义（先删后插） |
| 按启动编号+行号更正原文 | `PUT /runs/{run_id}/lines/{line_no}`，覆盖原文并标记 `corrected=1` |
| 更正导致不完整/换组 | 只重算受影响启动，重建其堆栈与待补；旧组计数随堆栈删除自动回落，空组被清理 |
| 接收期间照常查询、同一时点 | 每次快照在单个 `BEGIN IMMEDIATE` 事务内完成"重算 dirty → 读计数/堆栈/待补 → 提交"，WAL 模式下读写不互斥 |
| 不重算未变动记录 | 写入仅置 `runs.dirty=1`；查询只重算 dirty 启动，响应中 `recalculated_runs` 列出本次实际重算的启动编号，无变动时为空列表 |
| Docker Compose + /docs | `docker compose up` 后访问 `http://localhost:8000/docs` |

## 取证保全清单（重启前留证）

容器重启会清掉现场文件，值班员需要暂留几台副本，为每类待查故障保留
一处取证现场。服务在归组结果之上提供"两阶段"清单接口：

1. **选取** `POST /retention/select`：接收最多 16 个待重启启动编号
   （候选副本）和一组目标组（异常类型 + 末帧文件/行号），以**当前时点
   已入账日志**的完整堆栈为证据，求覆盖全部目标组的**最少副本**
   （最小集合覆盖，位掩码暴力枚举，候选 ≤16 时最多 2^16 个子集），
   并指出每个目标组在选中副本上当前可查的完整堆栈。
2. **确认** `POST /retention/{retention_id}/confirm`：凭清单编号和清单内
   副本确认。服务以**确认时点**已入账日志重新核对：原清单仍覆盖全部组
   且数量仍最少才确认，并返回其余可先重启的副本与当前可查堆栈；否则
   返回 `409 reselect_required` 请值班员重选。

### 选取响应的两种状态

| status | 含义 |
| --- | --- |
| `ready` | 候选能覆盖全部目标组，已出清单（返回 `retention_id` 与 `retain_run_ids`） |
| `incomplete` | 覆盖不全，**暂不出清单**（`retention_id=null`），`missing_groups` 列出无人覆盖的目标组 |

响应还给出：每组的 `covered_by`（候选中所有能覆盖它的副本）、
`investigable_stacks`（选中副本内该组可查的完整堆栈，含全部帧）、
`unknown_candidate_run_ids`（尚未入账、无任何日志的候选编号）。
只有完整堆栈能充当覆盖证据，待补堆栈不计入。

### 确认时的失效与放行规则

确认事务内先重算 dirty 启动，再读当前堆栈，与出清单时保存的覆盖关系比对：

* 保留副本的堆栈因更正/补交变化，导致原清单**不再覆盖全部目标组**，
  或当前全部已入账副本中已存在**数量更少**的解（含清单外交替补交来的
  新副本）→ `409`，`detail.code=reselect_required`，附 `missing_groups`
  与 `current_minimum_size`，清单保持未确认，可在日志恢复后重试或重新选取。
* 覆盖关系虽变化，但原清单**仍覆盖全部组且数量仍最少** → 正常确认，
  响应中 `coverage_changed=true` 以示区别。
* 确认体与清单副本不一致 → `409 retain_mismatch`；重复确认 →
  `409 already_confirmed`；清单不存在 → `404`。

### 同一时点与确定性

* 选取与确认都在单个 `BEGIN IMMEDIATE` 事务内完成
  "重算 dirty → 读已入账堆栈 → 求解/核对 → 落库"，响应里的覆盖、
  可查堆栈、快照序号必然取自同一时点。
* 最小解存在多个等规模组合时，按启动编号字典序取第一个，结果可复测；
  同一时点重复选取得到相同的副本集合（清单编号不同）。
* 出清单时的候选、目标组、覆盖位掩码与快照序号原样保存在
  `retention_lists` 表，可经 `GET /retention/{id}` 取回核对。

### 待补项的三种 reason

* `awaiting_terminal`：只有头和帧，异常末行还没到
* `missing_lines`：头到末行之间有缺号，`missing_lines` 给出具体缺号
* `malformed_frames`：行号连续但结构不合法（例如帧行被更正成普通日志）

### 边界约定

* 列 0 的普通日志行（`INFO ...`、全大写 `ERROR ...` 等）视为堆栈外噪声，
  不会终止候选——异常末行跨批补交后仍能闭合同一候选；异常名要求至少含
  一个小写字母，避免日志级别被误判成异常。
* 同一 `(run_id, line_no)` 重复提交相同内容返回 `unchanged`；提交不同
  内容返回 `conflicts` 且不写入，必须走更正接口。
* 更正接口只替换内容、不删除行；不存在的行返回 404。

## 目录结构

```
app/
  main.py        FastAPI 路由与 lifespan
  schemas.py     Pydantic 模型
  database.py    SQLite 连接、建表、摄入、更正、增量重算、快照查询、保全清单事务
  parser.py      普通堆栈解析（完整堆栈 / 待补）
  cover.py       最小集合覆盖（候选 ≤16，位掩码暴力枚举）
tests/           pytest 端到端测试（含并发一致性、保全清单选取/确认/失效）
scripts/demo.py  归组功能手工演示脚本
scripts/demo_retention.py  保全清单全流程手工演示脚本
Dockerfile
docker-compose.yml
requirements.txt / requirements-dev.txt
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开交互文档
open http://localhost:8000/docs      # Linux: xdg-open http://localhost:8000/docs
```

SQLite 数据文件在命名卷 `grouper-data` 内（容器路径 `/data/grouper.db`）。

## 不用 Docker 的本地运行方式

```bash
python3 -m venv .venv
.venv/bin/python get-pip.py          # 仅当系统 Python 缺 pip/ensurepip 时
.venv/bin/pip install -r requirements-dev.txt
GROUPER_DB=./data/grouper.db .venv/bin/uvicorn app.main:app --port 8000
.venv/bin/pytest tests/ -v
.venv/bin/python scripts/demo.py http://127.0.0.1:8000
.venv/bin/python scripts/demo_retention.py http://127.0.0.1:8000
```

## API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/logs/batches` | 批量提交日志行 |
| PUT | `/runs/{run_id}/lines/{line_no}` | 更正某行原文 |
| GET | `/snapshot` | 同事务快照；可选 `?run_id=` 过滤 |
| GET | `/runs/{run_id}/lines` | 查看某启动当前原文（含更正标记） |
| POST | `/retention/select` | 选取最少取证副本；覆盖不全时返回 `incomplete` 与缺失组、不出清单 |
| POST | `/retention/{retention_id}/confirm` | 凭清单编号确认；失效返回 409，成功返回可重启副本与可查堆栈 |
| GET | `/retention` | 列出已出清单及确认状态 |
| GET | `/retention/{retention_id}` | 查看清单原始选取记录 |
| GET | `/health` | 健康检查 |
| GET | `/docs` | Swagger UI |

### 最小调用示例

```bash
curl -X POST localhost:8000/logs/batches -H 'Content-Type: application/json' -d '{
  "batch_id": "b1",
  "lines": [
    {"run_id": "replica-A", "line_no": 1, "content": "Traceback (most recent call last):"},
    {"run_id": "replica-A", "line_no": 2, "content": "  File \"/app/w.py\", line 88, in handle_job"},
    {"run_id": "replica-A", "line_no": 3, "content": "    parse(payload)"},
    {"run_id": "replica-A", "line_no": 4, "content": "ValueError: invalid payload"}
  ]
}'
curl 'localhost:8000/snapshot'
```

### 保全清单调用示例

```bash
# 1) 选取：5 个待重启副本，要保全 3 个目标组
curl -X POST localhost:8000/retention/select -H 'Content-Type: application/json' -d '{
  "candidate_run_ids": ["r1", "r2", "r3", "r4", "r5"],
  "target_groups": [
    {"exception_type": "ValueError", "last_file": "/app/a.py", "last_line": 10},
    {"exception_type": "KeyError", "last_file": "/app/b.py", "last_line": 20},
    {"exception_type": "TimeoutError", "last_file": "/app/c.py", "last_line": 30}
  ]
}'
# 覆盖全 -> status=ready，返回 retention_id、retain_run_ids 与每组可查堆栈；
# 覆盖不全 -> status=incomplete、retention_id=null、missing_groups 列出缺失组

# 2) 凭清单编号确认（确认体必须与清单副本一致）
curl -X POST localhost:8000/retention/rt-ab12cd34/confirm \
  -H 'Content-Type: application/json' \
  -d '{"retain_run_ids": ["r3", "r5"]}'
# 成功 -> status=confirmed，restartable_run_ids 给出其余可先重启副本；
# 日志变化致清单失效 -> HTTP 409，detail.code=reselect_required
```

## 并发与一致性

* 所有写事务与快照事务都用 `BEGIN IMMEDIATE` 串行化，配合
  `busy_timeout=30s`，并发写入不会产生 SQLITE_BUSY 失败（会排队）。
* WAL 模式下读不阻塞写；一次快照的计数、组内堆栈、待补项必然同点。
* `tests/test_api.py::test_concurrent_writes_and_reads_are_consistent`
  以 12 个写线程 + 8 个读线程（每线程连查 5 次）压测，断言每个快照内部
  计数自洽、完整堆栈与待补互斥、同线程内快照版本单调不减。
