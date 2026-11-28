# Streaming Agent

用于从零开发 Streaming Agent 的项目骨架。已定义共享 RunEvent 协议，并提供 SSE 编码、空闲心跳与前端接收演示；尚未接入实际 Agent 或模型。

## 技术框架

- 前端：React + TypeScript + Webpack，开发端口 `3000`。
- 后端：Node.js + Express，默认端口 `3001`，可通过 `PORT` 环境变量修改。
- 保留现有依赖、锁文件及构建配置，不需要更换技术栈。

## 目录

```text
shared/
  run-event.ts            前后端共享事件协议（仅类型）
  run-event.type-test.ts  协议的编译期类型检查用例
frontend/
  public/index.html  HTML 模板
  src/index.tsx      React 挂载入口
  src/App.tsx        SSE 接收演示与连接状态
  src/sseDecode.ts   EventSource data 的 JSON 解码
  src/App.css        基础样式
  webpack.config.js
  tsconfig.json
  package.json
  package-lock.json
backend/
  server.js          Express 入口，提供健康检查和 /sse 演示
  sseEncode.js       RunEvent 与独立心跳的 SSE 编码
  sseEncode.test.js  编码断言测试
  sse.integration.test.js  SSE 持续连接与空闲心跳测试
  package.json
  package-lock.json
```

## RunEvent 协议

`shared/run-event.ts` 是事件结构的唯一类型定义，包含四种事件：

| type | data | 含义 |
| --- | --- | --- |
| `run.started` | `{}` | 执行开始 |
| `text.delta` | `{ delta: string }` | 本次新增文本，不是累计全文 |
| `run.completed` | `{}` | 执行成功结束 |
| `run.failed` | `{ code: string, message: string }` | 执行失败结束 |

每个事件都有 `runId`、`seq`、`timestamp`：

- 同一次执行的 `runId` 相同；`seq` 从 1 开始逐个递增。
- `timestamp` 使用 ISO 8601 字符串，例如 `2026-11-27T08:00:00.000Z`。
- 以 `run.started` 开始，以 `run.completed` 或 `run.failed` 之一结束，结束后不再发送事件。
- 无载荷事件的 `data` 使用 `Record<string, never>`，而不是 TypeScript 中含义更宽的 `{}`。

前端组件可使用类型导入（不产生运行时代码）：

```ts
// 在 frontend/src 下的文件中使用
import type { RunEvent } from '../../shared/run-event';
```

后端保持 JavaScript 技术栈不变，后续实现事件发送器时可通过 JSDoc 引用同一份类型：

```js
// 在 backend/server.js 中使用
/** @typedef {import('../shared/run-event').RunEvent} RunEvent */
```

协议类型本身不负责运行时 JSON 校验。
序号递增、时间格式和生命周期约束需要运行逻辑保证，不能仅靠类型声明强制执行。
运行下方的 `npx tsc --noEmit` 会同时检查共享协议与类型测试用例。

## 启动

推荐使用 Node.js 22 或更新的受支持 LTS 版本。前后端分别在两个终端运行：

```bash
cd backend
npm install
npm start
```

```bash
cd frontend
npm install
npm start
```

已安装依赖时，可跳过 `npm install`。

- 前端：<http://localhost:3000/>，自动连接 SSE，显示业务事件、连接状态和最近心跳。
- 后端：<http://localhost:3001/health>，返回 `{"status":"healthy"}`。
- SSE：<http://localhost:3001/sse>，可用 `curl -N http://localhost:3001/sse` 观察原始流。

### SSE 空闲心跳

- 演示连接在第 0 秒发送 `run.started`，第 3、15 秒发送 `text.delta`。
- 每次发送业务数据后重新计算空闲期；连续 5 秒未发送数据才发送一次心跳，继续空闲则每 5 秒重复。
- 预期时间线：0 秒业务 → 3 秒业务 → 8 秒心跳 → 13 秒心跳 → 15 秒业务 → 20 秒心跳。
- 心跳使用独立 SSE 命名事件 `heartbeat`，载荷为 `{ timestamp }`，不伪装成 `text.delta`，也不占用 RunEvent 的 `seq`。
- EventSource 的 `onmessage` 只接收业务事件，`addEventListener('heartbeat', ...)` 接收心跳。
- 服务端不会主动结束这个演示连接；客户端断开后清理心跳和演示业务定时器。
- 连接中断时前端显示重连状态，保留 EventSource 默认自动重连。重连会启动新的演示流，当前没有断点续传或历史补发。
- 心跳不能保证网络永不断开；当前前端 JSON 解码器也还没有完整的运行时 RunEvent 结构校验。

后端使用 `node server.js`，修改代码后必须重启，不会自动加载新代码。macOS 不支持 Linux 的 `fuser -k 3001/tcp` 写法；优先在原终端 Ctrl+C 后重新 `npm start`，不要重复启动造成端口冲突。

## 检查

```bash
# 在项目根目录运行
node --check backend/server.js
npm --prefix backend test  # 包含约 20 秒的真实 SSE 连接测试
# 也可检查已经运行的服务：
# SSE_TEST_URL=http://localhost:3001/sse node backend/sse.integration.test.js

cd frontend
npx tsc --noEmit
npm run build
```

前后端可以独立启动；后续在当前 SSE 演示基础上接入实际 Agent 业务。
