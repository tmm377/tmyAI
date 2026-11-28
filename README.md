# Streaming Agent

从零开发 Streaming Agent 的项目骨架，已实现 RunEvent 协议、SSE 编码、空闲心跳与前端接收演示。后端现使用 Python；尚未接入实际 Agent、模型或数据库。

## 技术框架

- 前端：React + TypeScript + Webpack，开发端口 `3000`，本次迁移不修改前端。
- 后端：Python 3.11+、FastAPI、Uvicorn、Pydantic，默认 `127.0.0.1:3001`。
- Python 依赖使用项目内虚拟环境隔离，并提供已测试的版本约束。
- 旧 Node/Express 源码和依赖暂留作回退，不是当前 Python 服务的依赖。

## 目录

```text
shared/
  run-event.ts             前端 RunEvent 类型契约
  run-event.type-test.ts   TypeScript 编译期协议检查
frontend/
  src/App.tsx              SSE 接收、连接状态和最近心跳
  src/sseDecode.ts         业务事件 JSON 解码
backend/
  app/
    __main__.py            python -m app 启动入口
    main.py                /health、/sse、CORS 与演示业务源
    run_event.py           Pydantic RunEvent 可辨识联合类型
    sse.py                 SSE 编码与 5 秒空闲心跳
  tests/
    test_run_event.py      四种事件、JSON 编码与非法数据测试
    test_sse.py            心跳、计时重置、取消和清理测试
    test_http.py           真实 Uvicorn HTTP/SSE 集成测试
  pyproject.toml           Python 依赖和项目元数据
  requirements.lock        已测试的精确依赖版本约束（含测试依赖）
  server.js                旧 Node 入口，仅用于回退
  sseEncode.js             旧 Node 编码器
  sseEncode.test.js         旧 Node 编码测试
  sse.integration.test.js  也可测试已运行的 Python SSE 端口
```

## 启动

前后端分别在两个终端运行。前端建议使用 Node.js 22 或更新的受支持 LTS，后端需要 Python 3.11+（本机已使用 Python 3.13 验证）。

### Python 后端

首次安装，在项目根目录执行：

```bash
cd backend
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -c requirements.lock -e '.[test]'
python -m app
```

已有虚拟环境和依赖时，在项目根目录直接执行：

```bash
cd backend
.venv/bin/python -m app
```

`HOST`、`PORT` 环境变量可覆盖监听地址和端口，例如：

```bash
HOST=127.0.0.1 PORT=3002 .venv/bin/python -m app
```

`python -m app` 默认不自动重载，关闭服务时最多等待 5 秒让活动请求退出，避免无限 SSE 阻止服务停止。开发时需要热重载，可改用下列命令，不要同时启动两份服务：

```bash
.venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 3001 --timeout-graceful-shutdown 5 --reload
```

先停止旧的 3001 服务，再启动新服务，避免端口冲突。macOS 不支持 Linux 的 `fuser -k 3001/tcp` 写法；优先在运行服务的原终端使用 Ctrl+C。

### React 前端

在项目根目录的另一个终端执行：

```bash
cd frontend
npm install
npm start
```

已经安装依赖时可跳过 `npm install`。

- 前端：<http://localhost:3000/>，自动连接 SSE，显示业务事件、连接状态和最近心跳。
- 健康检查：<http://localhost:3001/health>，仍返回 `{"status":"healthy"}`。
- SSE：<http://localhost:3001/sse>，可执行 `curl -N http://localhost:3001/sse` 观察原始流。
- Python API 文档：<http://localhost:3001/docs>。
- CORS 允许来源保持为 `http://localhost:3000`；使用其他前端来源时需要同步调整配置。

## RunEvent 协议

前端类型定义在 [run-event.ts](<shared/run-event.ts>)，Python 对应模型在 [run_event.py](<backend/app/run_event.py>)。两端使用相同 JSON 协议，修改字段时需要同步维护；目前没有自动类型生成。

| type | data | 含义 |
| --- | --- | --- |
| `run.started` | `{}` | 执行开始 |
| `text.delta` | `{ delta: string }` | 新增文本片段，不是累计全文 |
| `run.completed` | `{}` | 执行成功结束 |
| `run.failed` | `{ code: string, message: string }` | 执行失败结束 |

每个业务事件都有 `runId`、`seq`、`timestamp`：

- 同一次执行使用同一个 `runId`，`seq` 从 1 开始逐个递增。
- `timestamp` 使用带时区的 ISO 8601 字符串，后端输出 UTC 毫秒格式。
- Python 内部字段 `run_id` 序列化后仍为 `runId`，不改变前端协议。
- Python 使用 Pydantic 校验事件结构和字段，拒绝额外字段；序号的跨事件连续性、生命周期还需要业务逻辑保证。
- 正式的 Run 应以 `run.started` 开始，以 `run.completed` 或 `run.failed` 结束；终止事件后不再产生该 Run 的业务事件。
- 当前仍是等价迁移的定时演示：只发送开始和两段正文，不模拟完整 Run 生命周期。
- 前端解码器目前仍是 JSON 解析与类型断言，没有完整的运行时结构校验。

## SSE 和空闲心跳

- 业务事件编码为 `data: <RunEvent JSON>\n\n`，由 EventSource 的 `onmessage` 接收。
- 演示在第 0 秒发送 `run.started`，第 3、15 秒发送 `text.delta`。
- 每次业务输出后重新计算空闲期：连续 5 秒没有数据才发心跳，继续空闲则每 5 秒重复。
- 预期时间线：0 秒业务 → 3 秒业务 → 8 秒心跳 → 13 秒心跳 → 15 秒业务 → 20 秒心跳。
- 心跳编码为 `event: heartbeat\ndata: {"timestamp":"..."}\n\n`，由命名事件监听器接收；不计入 RunEvent，不占用 `seq`，不混入正文。
- 等待心跳超时不会取消正在生成的业务任务；没有数据时也不会忙循环。
- 业务源结束后，传输层仍保持连接、继续发送心跳。Run 完成与 SSE 关闭是两件事。
- 客户端断开时，StreamingResponse 取消生成器；传输层随后取消待处理业务任务并关闭上游生成器。
- 前端保留 EventSource 默认自动重连；每次重连会启动新的演示流，当前不支持断点续传或历史补发。
- 心跳不能保证网络永不断开。当前没有 SSE 事件 `id`、多 Run 通道、模型调用或后台任务队列。

## 检查

在项目根目录执行 Python 测试，包含约 20 秒的真实 Uvicorn SSE 连接测试：

```bash
cd backend
.venv/bin/python -m pip check
.venv/bin/python -m unittest discover -s tests -v
```

前端检查，在项目根目录执行：

```bash
cd frontend
npx tsc --noEmit
npm run build
```

还可用保留的 JavaScript 流测试检查正在运行的 Python 服务是否兼容原协议。在项目根目录执行（需要保留的 Node 测试依赖）：

```bash
SSE_TEST_URL=http://localhost:3001/sse node backend/sse.integration.test.js
```

## 回退到旧 Node 后端

仅需要回退时使用：先停止 Python 服务，再在项目根目录执行以下命令。两者不能同时占用 3001。

```bash
npm --prefix backend install
npm --prefix backend start
```

旧代码仍在 [server.js](<backend/server.js>)；后续功能优先在 Python 后端中实现，旧代码不会自动同步新功能。Python 服务运行不需要安装 backend 的 npm 依赖。
