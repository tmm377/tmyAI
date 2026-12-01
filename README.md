# Streaming Agent

React + FastAPI 的流式 Agent 示例。目前已接入统一模型接口、单轮 Agent、Run 事件存储、实时 SSE、权限校验及单个/批量取消。默认模型是本地 Mock，不访问外部 API。

## 启动与认证配置

### 1. 安装 Python 后端

需要 Python 3.11+；本机使用项目虚拟环境。项目依赖定义见 [pyproject.toml](<backend/pyproject.toml>)，精确版本约束见 [requirements.lock](<backend/requirements.lock>)。

```bash
cd backend
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -c requirements.lock -e .
```

已有环境可以直接使用 `.venv/bin/python`，不必重新安装。HTTPX 是 OpenAI 适配器的运行时依赖，不再仅是测试依赖。

### 2. 配置服务端身份后启动

**权限必须来自服务端验证的身份，不能来自 `X-User`、`X-Admin`、请求体或 `?admin=true`。** 当前使用静态 Bearer Token，作为可运行的初版，不是完整用户系统。

在后端终端生成随机凭证并配置用户：

```bash
export ALICE_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
export ADMIN_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
export RUN_API_TOKENS="$(python3 - <<'PY'
import json, os
print(json.dumps({
    os.environ['ALICE_TOKEN']: {'user_id': 'alice', 'is_admin': False},
    os.environ['ADMIN_TOKEN']: {'user_id': 'operator', 'is_admin': True},
}))
PY
)"
USE_OPENAI=0 .venv/bin/python -m app
```

- `RUN_API_TOKENS` 的键是秘密令牌，值是服务端指定的 `user_id` / `is_admin`；配置在启动时读取，修改后需重启。
- 未配置令牌时，受保护接口返回 **503**；已配置但缺失/错误凭证返回 **401**，不会默认开放匿名管理员。
- 普通用户只能查看/订阅/取消自己的 Run；管理员可操作全部 Run。他人 Run 与未知 ID 均返回 **404**，不泄露其存在性。
- `/health` 和 `/docs` 公开。默认后端 `http://localhost:3001`，`HOST` / `PORT` 可覆盖监听地址和端口。
- `USE_OPENAI=1` 才启用真实模型，此时还需要 `OPENAI_API_KEY`，会产生上游 API 费用。当前默认模型名仍为 `gpt-3.5-turbo`，可在适配器构造参数中修改；未实现自动读取模型名/地址环境变量。
- 不要把令牌提交到仓库、放进 URL、打印到日志或写入前端源码。下面示例中 `$ALICE_TOKEN` 必须在调用终端中安全配置，不能使用空变量。

默认不自动重载。需要重载时先停止原服务，再执行，不能同时占用同一端口：

```bash
.venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 3001 --reload --timeout-graceful-shutdown 5
```

### 3. React 与原生 EventSource

```bash
cd frontend
npm install
npm start
```

前端地址为 `http://localhost:3000`。页面已实现**单轮输入输出、令牌登录、流式回复、停止生成和事件诊断**，不再在打开页面时自动访问 `/sse` 创建演示运行。

使用流程：

1. 保持配置了 `RUN_API_TOKENS` 的后端终端运行。
2. 打开前端；若尚未登录，在页面的“后端访问令牌”输入框粘贴后端认可的令牌，点击登录。如果需要查看生成的令牌，可在启动后端前于本地运行 `printf '%s\n' "$ALICE_TOKEN"`；不要重新生成一个不同的令牌。
3. 输入文字，点击“发送”。前端 `POST /run` 提交 `{ "prompt": "当前输入" }`，再按返回的 `runId` 订阅 `/run/{runId}/events?after_seq=0`。
4. `text.delta` 只追加到助手正文；心跳单独显示在“事件与连接信息”。Mock 会立即输出第一段、12 秒后输出第二段，**不会理解输入或调用真实 API**。
5. 点击“停止生成”调用取消 API；收到后端终态前一直显示正在停止，不把 HTTP 202 误认为已完成清理。
6. 完成、失败或取消后，前端关闭本次订阅；可再次发送。**新请求替换上一轮展示，每次只提交当前输入，不携带历史上下文。**

原生 EventSource 不能自定义 Authorization 头，所以页面先通过 `POST /auth/session` 建立 HttpOnly 会话；后续 fetch 使用 `credentials: 'include'`，EventSource 使用 `withCredentials: true`。令牌不写入 URL、源码或 localStorage；登录成功后清空令牌输入。

网络断线会对**同一个 Run**退避重连，使用最新 `after_seq` 补齐历史，并按 seq 去重，不会重新 POST 创建任务。最多自动重试 5 次，仍失败则暂停自动重连；可检查服务/重新登录，再点击“重新连接回复”。未确认终态前不允许发送另一条请求，避免误开多个后台任务。

**刷新/离开页面只关闭订阅，不会取消独立后台 Run**，当前没有跨页面恢复运行或对话历史功能。如需停止，请离开前点击“停止生成”。后端重启会丢失内存中的 Run。

登录响应不回显 token；浏览器通过 HttpOnly、SameSite=Lax cookie 携带身份。写请求使用 cookie 时必须带同源/可信来源；兼容的 `GET /sse` 会创建运行，也强制做来源校验。不要混用 `localhost` 与 `127.0.0.1`，否则 cookie/同站策略可能不一致。

跨源白名单当前仅为 `http://localhost:3000`，允许 GET/POST/DELETE、Authorization/Content-Type 和 credentials；其他部署来源需调整应用工厂的来源配置。生产必须使用 HTTPS、`RUN_COOKIE_SECURE=1`、可信 Host/反向代理设置，以及真正的令牌过期、轮换、撤销和限流机制。退出会话只清 cookie，不会撤销静态 token。

## API

所有业务接口需要 `Authorization: Bearer <token>` 或已建立的会话。浏览器 cookie 写请求需 `credentials: 'include'`，浏览器会自动带 Origin；不要使用 URL query 传递 token。

| 方法 | 路径 | 行为 |
| --- | --- | --- |
| GET | `/health` | 公开存活检查 |
| POST | `/auth/session` | 必须使用 Bearer 登录并设置 HttpOnly cookie |
| GET | `/auth/me` | 当前已验证身份 |
| DELETE | `/auth/session` | 退出 cookie 会话，不撤销静态 token |
| POST | `/run` | 创建独立后台运行，返回 201 和 Run 信息 |
| GET | `/run/active` | 可见的 running / cancelling Run |
| GET | `/run/{runId}` | 归属、统一状态、时间、lastSeq |
| POST | `/run/{runId}/cancel` | 单个取消；202 已接受，200 已经结束 |
| POST | `/run/cancel_batch` | 批量取消，HTTP 200，逐项返回结果 |
| GET | `/run/{runId}/history` | 业务事件历史快照，JSON 格式，不含心跳 |
| GET | `/run/{runId}/events?after_seq=0` | 回放历史再订阅实时事件；断开不取消后台 Run |
| GET | `/sse?prompt=hello` | 兼容入口：创建并订阅，断开请求取消该 Run |

创建运行的 prompt 长度为 1～32000，不能全为空白；取消原因长度为 1～200，不能全为空白；非法输入返回 422。请求体不允许额外的 `ownerId` / `admin` 等字段。

### 创建 → 订阅 → 查询 → 取消

以下命令在已经设置 `$ALICE_TOKEN` 的终端执行：

```bash
# 创建独立后台 Run，保存响应中的 runId。
curl -sS http://localhost:3001/run \
  -H "Authorization: Bearer ${ALICE_TOKEN:?请先配置访问令牌}" \
  -H 'Content-Type: application/json' \
  -d '{"prompt":"你好"}'

# 将返回的实际 ID 填入变量。
RUN_ID='替换为响应中的runId'

# 持续订阅。Ctrl+C 只关闭订阅，不停止这类独立后台运行。
curl -N "http://localhost:3001/run/${RUN_ID:?}/events" \
  -H "Authorization: Bearer ${ALICE_TOKEN:?}"

# 取消运行（也可在另一个安全配置了令牌的终端中发起）。
curl -i -X POST "http://localhost:3001/run/${RUN_ID:?}/cancel" \
  -H "Authorization: Bearer ${ALICE_TOKEN:?}" \
  -H 'Content-Type: application/json' \
  -d '{"reason":"用户停止生成"}'

curl -sS "http://localhost:3001/run/${RUN_ID:?}" \
  -H "Authorization: Bearer ${ALICE_TOKEN:?}"
```

取消接受时响应示例：

```json
{"runId":"...","status":"cancelling","outcome":"cancel_requested"}
```

这不是“已停止”的保证。执行器等待模型关闭后才写入 `cancelled`；重复请求幂等，已结束时返回原终态和 `outcome: "already_finished"`，不会把 completed 改成 cancelled。

### 批量取消

```bash
curl -sS -X POST http://localhost:3001/run/cancel_batch \
  -H "Authorization: Bearer ${ALICE_TOKEN:?}" \
  -H 'Content-Type: application/json' \
  -d '{"runIds":["run-a","run-b","unknown"],"reason":"批量停止"}'
```

```json
{
  "results": [
    {"runId":"run-a","status":"cancelling","outcome":"cancel_requested","httpStatus":202},
    {"runId":"run-b","status":"completed","outcome":"already_finished","httpStatus":200},
    {"runId":"unknown","status":null,"outcome":"not_found","httpStatus":404}
  ]
}
```

每批 1～100 项，每个 ID 最长 128。按输入顺序逐项处理，允许重复 ID；不存在/无权限的项不影响其他项。这不是跨 Run 事务，不采用“一个失败整批回滚”。管理员权限只取决于服务端配置的令牌。

## 统一状态与取消语义

```text
running ───────────────────────→ completed
   │  └───────────────────────→ failed
   └────→ cancelling ─────────→ cancelled
```

- `running`：已建档并调度执行，可能尚未输出第一条正文。
- `cancelling`：已接受取消，正在中断模型并等待资源清理。
- `completed / failed / cancelled`：不可回退的终态。
- 完成和取消在同一 Store 锁内竞争：先完成则取消不改状态；先进入 cancelling 则拒绝后续普通输出/完成事件。
- 控制接口只设置每次 Run 固定的取消 Event；执行器负责取消模型任务、等待 finally，再写唯一终态。没有把临时的 SSE `anext()` 任务当作推理任务。
- 取消成功不意味着上游已退款或能回滚已发送内容。模型实现必须合作响应取消并关闭资源；故意吞掉 CancelledError 的模型可能持续停在 cancelling。
- 独立订阅断开不等于取消推理；显式调用取消接口才停止独立 Run。兼容 `/sse` 入口的连接拥有其新建 Run，断开时会请求取消。

## RunEvent 与 SSE

前后端契约见 [run-event.ts](<shared/run-event.ts>) 和 [run_event.py](<backend/app/core/run_event.py>)。为保持兼容，仍使用四类业务事件：

| type | data | 对应状态 |
| --- | --- | --- |
| `run.started` | `{}` | running |
| `text.delta` | `{ "delta": "新增文字" }` | running |
| `run.completed` | `{}` | completed |
| `run.failed` | `{ "code": "MODEL_ERROR", "message": "..." }` | failed |
| `run.failed` | `{ "code": "CANCELLED", "message": "..." }` | cancelled |

执行器自身异常使用 `INTERNAL_ERROR`；面向客户端的错误说明不带原始上游异常。每个 Run 从 seq=1 的 started 开始，以唯一 completed/failed 结束，seq 连续；取消早于执行器启动时也补齐 started + CANCELLED，不产生无首尾历史。

- 业务帧：`data: <RunEvent JSON>\n\n`，由 EventSource.onmessage 接收。
- 心跳帧：`event: heartbeat\ndata: {"timestamp":"..."}\n\n`，不占业务 seq、不入历史。
- **连续 5 秒没有任何输出才发送心跳**；实际业务帧和心跳帧都会重置空闲期限。计时采用单调时钟，心跳不会取消仍在等待的模型生成。
- 默认 Mock：立即输出 started/第一段正文，12 秒后输出第二段正文和 completed。因此心跳大致出现在第 5、10、17、22…秒。
- 成功、失败或取消后，SSE **仍保持连接并继续空闲心跳**。需要断开时由客户端 `EventSource.close()` 或取消 fetch 读取；不要把计算终态误认为 HTTP 连接自动结束。
- `/sse` 的浏览器自动重连会创建新 Run，原 Run 会因断线被取消。要复用执行，应保存 runId 并连接 `/run/{id}/events?after_seq=<最后已处理seq>`。当前没有 SSE id / Last-Event-ID 自动恢复，游标由客户端管理。
- 历史订阅支持多个独立读者；读历史与开始等待在锁内衔接，但所有 yield 都在锁外，不会被慢客户端锁住存储。

## 代码阅读顺序

后端入口保留在应用包顶层，其他业务模块统一放入 `core/`；启动命令与 HTTP 接口不变：

```text
backend/app/
├── __init__.py
├── __main__.py       # python -m app 启动入口
├── main.py           # 应用工厂与 HTTP 路由入口
└── core/             # 其他业务代码统一放在这里
    ├── __init__.py
    ├── agent_loop.py
    ├── api_models.py
    ├── auth.py
    ├── openai_adapter.py
    ├── run_control.py
    ├── run_event.py
    ├── run_store.py
    ├── sse.py
    └── streaming_model.py
```

核心文件内包含详细中文注释，重点说明职责边界、取消竞态、资源关闭和权限来源：

1. [main.py](<backend/app/main.py>)：应用工厂、HTTP 路由、SSE 连接所有权和清理。
2. [auth.py](<backend/app/core/auth.py>)：身份验证、管理员角色、HttpOnly cookie 与来源检查。
3. [run_control.py](<backend/app/core/run_control.py>)：固定执行器、取消信号、批量权限校验和任务收尾。
4. [run_store.py](<backend/app/core/run_store.py>)：唯一状态源、原子追加、终态保护和历史/实时订阅。
5. [agent_loop.py](<backend/app/core/agent_loop.py>)：模型正文转换为业务事件，模型异常转失败，显式关闭内层迭代器。
6. [streaming_model.py](<backend/app/core/streaming_model.py>) / [openai_adapter.py](<backend/app/core/openai_adapter.py>)：统一迭代接口和上游 SSE 校验/关闭。
7. [sse.py](<backend/app/core/sse.py>)：输出编码、5 秒空闲心跳、不因心跳超时取消取数。
8. [api_models.py](<backend/app/core/api_models.py>)：请求校验、camelCase 响应和批量输入上限。

## 验证

在项目根目录执行：

```bash
cd backend
.venv/bin/python -m pip check
USE_OPENAI=0 .venv/bin/python -m unittest discover -s tests -v
```

测试中的模型和 OpenAI HTTP 响应全部是本地替身，不读取真实 API Key 发请求。HTTP/SSE 集成测试仅在随机本地端口启动临时 Uvicorn，验证真实 5 秒心跳、取消终态后保活、权限、批量部分失败和断线清理。

前端检查（离线测试需要 Node.js 22+，推荐使用当前 LTS 版本）：

```bash
cd frontend
npm test
npx tsc --noEmit
npm run build
```

前端测试使用现有 TypeScript 编译器和 Node 内置测试工具，以假的 fetch、EventSource 和定时器验证提交、流式拼接、终态关闭、取消确认、断线补齐及畸形事件处理，不访问外部 API。

## 当前边界

- Store 和运行句柄均为**单进程内存**，重启丢失，没有数据库持久化、TTL、历史容量限制、跨 worker 取消或分布式事件通知。当前只能单 worker 运行；长时间/高并发使用前需要持久化与配额设计。
- 已有前端单轮问答、登录和停止控件；没有多轮上下文、会话历史持久化、刷新后恢复运行、工具调用、后台队列、完整用户系统或审计落盘。
- 部署到代理后需要关闭 SSE 缓冲并配置合适的长连接超时；心跳不能保证网络永不断线。
- 原 Node 后端已经移除，不提供 Node 回退入口。前端仍使用 React/TypeScript/Webpack。
