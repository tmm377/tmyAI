# Streaming Agent

用于从零开发新应用的空白骨架，目前没有实现任何 Agent 或流式业务逻辑。

## 技术框架

- 前端：React + TypeScript + Webpack，开发端口 `3000`。
- 后端：Node.js + Express，默认端口 `3001`，可通过 `PORT` 环境变量修改。
- 保留现有依赖、锁文件及构建配置，不需要更换技术栈。

## 目录

```text
frontend/
  public/index.html  HTML 模板
  src/index.tsx      React 挂载入口
  src/App.tsx        空白页面，新增 UI 的起点
  src/App.css        基础样式
  webpack.config.js
  tsconfig.json
  package.json
  package-lock.json
backend/
  server.js          Express 入口，仅提供健康检查
  package.json
  package-lock.json
```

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

- 前端：<http://localhost:3000/>，显示空白页面是预期行为。
- 后端：<http://localhost:3001/health>，返回 `{"status":"healthy"}`。
- 前端不会自动连接后端，也不会自动创建会话或发起业务请求。
- 开发服务器自己的热更新连接保留，与业务无关。

## 检查

```bash
# 在项目根目录运行
node --check backend/server.js

cd frontend
npx tsc --noEmit
npm run build
```

前后端可以独立启动；后续从空白页面和 Express 入口添加新的业务实现。
