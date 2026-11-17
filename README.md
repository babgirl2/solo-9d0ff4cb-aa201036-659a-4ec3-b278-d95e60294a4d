# 推理平台副本调度值班台

值班员用于在两台共享推理节点上安排模型副本，核心目标是**避免加载超时后重复占用显存**；
并在接入流量前对同一部署的两个模型副本做**一致性核查**。
FastAPI + SQLite 实现，Docker Compose 一键启动 1 个调度平台 + 2 台可注入故障的本地节点。

## 一、快速启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

| 服务 | 端口 | 说明 |
| --- | --- | --- |
| platform | 8000 | 调度平台（网页 + REST API + 后台轮询/健康监测） |
| node-a | 9101 | 模拟节点 A，固定显存 8192MB |
| node-b | 9102 | 模拟节点 B，固定显存 8192MB |

不使用 Docker 时的本地运行方式：

```bash
pip install -r requirements.txt
# 终端 1/2：两个节点
NODE_ID=node-a NODE_NAME=模拟节点A CAPACITY_MB=8192 \
  uvicorn node.simulator:app --port 9101
NODE_ID=node-b NODE_NAME=模拟节点B CAPACITY_MB=8192 \
  uvicorn node.simulator:app --port 9102
# 终端 3：调度平台
PLATFORM_NODES="node-a|模拟节点A|http://127.0.0.1:9101|8192,node-b|模拟节点B|http://127.0.0.1:9102|8192" \
  uvicorn app.main:app --port 8000
```

## 二、网页操作

- **提交部署**：模型名、每副本显存（MB）、副本数（1～2）。
- **节点账本**：实时显示每台节点容量、已预留、剩余显存与在线状态。
- **部署列表**：每个部署的副本分配（节点、epoch、状态、错误原因）与事件流水。
- **双副本一致性核查**：选择已“可用”的双副本部署并输入测试文本，两台节点分别返回
  带节点标识的模拟推理结果；页面展示“结果一致 / 结果差异 / 无法判定”及两份原始输出。
- **故障注入**：对每台节点一键切换 正常 / 延迟 / 失败(503) / 失联(挂起超时)，
  以及“下次加载失败”“迟到回执”“核查结果分歧/取消分歧”“重置节点”。
  其中“核查结果分歧”仅让该节点的推理输出与另一台不同，用于演练结果差异。
- **手动对账 / 重试**：部署行内按钮；页面 2 秒自动刷新。

## 三、核心调度规则（与需求逐条对应）

1. **副本分散**：同一部署的 2 个副本必须落在不同节点（按剩余显存降序选节点）。
2. **全部确认才可用**：所有副本都被节点确认 `loaded` 后部署才标记 `AVAILABLE`。
3. **并发不超额预留**：预留检查与插入在同一个 SQLite 写事务内串行执行，
   显存账本只统计仍占用的副本（`PENDING/LOADING/LOADED/TIMEOUT/UNVERIFIED/RELEASING`），
   不足时整个部署返回 409，不会产生半分配。
4. **超时/失联保留占用待核**：
   - 传输层错误（超时、连接失败）→ 节点真实状态不可知 → 副本转 `TIMEOUT`，**显存继续占用**；
   - 显式 HTTP 失败（4xx/5xx）→ 节点确认未占用 → 副本转 `LOAD_FAILED` 并释放预留。
5. **恢复对账**：节点恢复后由健康监测或业务调用成功联动触发自动对账，也可手动对账：
   - 节点无残留 → 副本确认 `RELEASED`，显存才可重新分配；
   - 节点其实已加载 → 同一 epoch 内补确认（合法，不算复活）；
   - 节点仍持有旧加载 → 重新下发卸载，直到确认释放；
   - 对账时节点仍失联 → 保持待核并在原因/备注中说明，绝不擅自释放。
6. **迟到回执不复活旧副本**：副本带 `epoch` 标识；重试开启新 epoch，
   节点侧与调度器侧都只接受当前 epoch 的状态，旧 epoch 回执被丢弃。
7. **失败可重试**：仅 `FAILED` 部署允许重试，重试前校验旧副本全部不再占显存，
   旧副本记录保留为终态用于审计。

## 三·补、双副本一致性核查规则

接入流量前，值班员对**已可用（AVAILABLE）的双副本部署**发起核查：

1. **开始即固定快照**：记录部署轮次 `epoch` 与该轮两个 `LOADED` 副本（含节点），
   非可用或单副本部署拒绝发起（409）。
2. **分别推理**：平台向两台节点并发下发同一测试文本，节点返回带 `node_id/node_name`
   标识的确定性模拟结果（同输入同输出，仅节点标识不同）。
3. **一致 / 差异的严格条件**：只有**两份结果都到达**，且结束时固定的轮次与两个副本
   仍然有效（仍是该轮 `LOADED`、节点未失联），才比对输出给出“结果一致/差异”，
   并展示两份完整结果。
4. **无法判定（UNDECIDABLE）**：核查期间出现下列任一情况即终态为无法判定，
   已收到的结果原样保留展示，**即使节点随后恢复也不翻案**：
   - 节点传输层失联（超时/连接异常）；
   - 节点显式 HTTP 失败（含副本已撤销返回的 409）；
   - 固定副本被撤销或不再是可用状态；
   - 部署轮次 `epoch` 发生变化（如重试开启新轮次）；
   - 等待超过 `VERIFY_TIMEOUT` 仍有节点未返回。
5. **迟到响应不覆盖新核查**：每个响应只写入它所属的核查；核查终态后到达的响应、
   或被取代核查的响应一律丢弃，绝不覆盖更新的核查。后台轮询 `poll_checks` 兜底处理
   快照失效与超时，不依赖每个响应恰好返回。

核查状态机：`RUNNING（核查中）→ CONSISTENT（一致）/ DIFFERENT（差异）/ UNDECIDABLE（无法判定）`，
三者均为终态；单节点结果状态：`PENDING / RECEIVED / NODE_LOST / NODE_ERROR / SUPERSEDED / TIMED_OUT`。

## 四、状态机

部署：`PENDING（调度中）→ AVAILABLE（可用）/ FAILED（失败可重试）/ UNVERIFIED（待核）`

副本：
`PENDING → LOADING → LOADED`；异常分支 `TIMEOUT/UNVERIFIED → RELEASING → RELEASED`，
显式失败为 `LOAD_FAILED`（终态，不占显存）。

## 五、REST API 摘要

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| POST | `/api/deployments` | 提交部署 `{model_name, mem_per_replica_mb, replica_count}` |
| GET | `/api/deployments` / `/api/deployments/{id}` | 部署列表/详情（含副本与事件） |
| POST | `/api/deployments/{id}/retry` | 失败部署重试（新 epoch） |
| POST | `/api/deployments/{id}/reconcile` | 手动对账，返回逐条处置说明 |
| POST | `/api/deployments/{id}/verify` | 发起双副本一致性核查 `{input_text}` |
| GET | `/api/verifications` / `/api/verifications/{id}` | 核查列表/详情（含两份节点结果） |
| GET | `/api/nodes` | 节点显存账本与在线状态 |
| POST | `/api/nodes/{id}/control` | 故障注入（mode/延迟/load_fail/diverge 等） |
| POST | `/api/nodes/{id}/reset` | 重置节点模拟器 |
| GET | `/api/events` | 最近事件流水 |

## 六、自测

```bash
pip install -r requirements.txt pytest pytest-asyncio
pytest -q
```

`tests/test_platform.py` 基于 ASGI 传输同时拉起调度器与两台独立节点，覆盖：
完整部署流程、并发超额预留、显式失败释放与重试、失联超时保留占用、
恢复对账撤销旧加载并确认释放、迟到回执不复活旧 epoch、对账失败保持待核并说明原因。

`tests/test_verification.py` 覆盖双副本一致性核查：
正常结果一致且带节点标识、故障面板令单节点分歧判差异、核查中失联判无法判定且恢复不翻案、
迟到响应不覆盖新核查、副本撤销/轮次变化判无法判定、延迟在超时内仍可判定、
核查超时兜底、非可用/单副本拒绝发起、显式 503 失败保留已收结果。
公共夹具见 `tests/conftest.py`（每个用例独立 SQLite 文件，避免后台协程跨用例污染）。

## 七、目录结构

```
app/            调度平台
  config.py     环境配置（节点、超时、轮询间隔）
  db.py         SQLite 访问层（WAL + 写锁事务，含核查表）
  models.py     状态常量与中文映射（部署/副本/核查）
  node_client.py 节点 HTTP 客户端（区分传输失败与显式 HTTP 失败，含推理调用）
  service.py    调度核心：预留/加载/超时/对账/重试/健康监测
  verification.py 双副本一致性核查：快照固定、并发推理、终态判定与兜底轮询
  main.py       FastAPI 入口、后台任务、故障注入代理、核查 API
  static/index.html 值班网页（含核查卡片与分歧开关）
node/
  simulator.py  节点模拟器（应用工厂，支持延迟/失败/失联/迟到回执/推理分歧）
tests/          端到端自测（conftest 公共夹具 + 调度/核查两组用例）
docker-compose.yml / Dockerfile
```

## 八、关键环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PLATFORM_NODES` | 两台 8192MB 节点 | `id|名称|url|容量MB`，逗号分隔 |
| `PLATFORM_DB` | `data/platform.db` | SQLite 路径 |
| `NODE_CALL_TIMEOUT` | `1.5` 秒 | 单次节点 HTTP 调用超时 |
| `LOAD_TIMEOUT` | `30` 秒 | 等待加载确认上限，超时转待核 |
| `VERIFY_TIMEOUT` | `30` 秒 | 一致性核查等待两份结果上限，超时判无法判定 |
| `POLL_INTERVAL` / `HEALTH_INTERVAL` | `1` / `10` 秒 | 轮询与健康探测间隔 |
