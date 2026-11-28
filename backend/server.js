const express = require('express');
const cors = require('cors');
const bodyParser = require('body-parser');

const app = express();

app.use(cors({ origin: 'http://localhost:3000' }));
app.use(bodyParser.json());

// 仅用于确认服务可用；业务接口从这里重新开始添加。
app.get('/health', (req, res) => {
  res.json({ status: 'healthy' });
});

const { randomUUID } = require('crypto');
const { encodeSSEEvent, encodeSSEHeartbeat } = require('./sseEncode');

app.get('/sse', (req, res) => {
  res.set({
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    'X-Accel-Buffering': 'no',
    'Connection': 'keep-alive',
  });
  res.flushHeaders();

  let seq = 1;
  const runId = randomUUID();
  const nowISO = () => new Date().toISOString();
  let heartbeatTimer = null;
  let closed = false;
  const businessTimers = [];

  function canWrite() {
    return !closed && !res.destroyed && !res.writableEnded;
  }

  /** @param {import('../shared/run-event').RunEvent} event */
  function sendEvent(event) {
    if (!canWrite()) return;
    res.write(encodeSSEEvent(event));
    // 所有业务输出都经由这里，发送后重新计算 5 秒空闲期。
    scheduleHeartbeat();
  }

  function scheduleHeartbeat() {
    clearTimeout(heartbeatTimer);
    if (!canWrite()) return;
    heartbeatTimer = setTimeout(() => {
      if (!canWrite()) return;
      res.write(encodeSSEHeartbeat());
      scheduleHeartbeat();
    }, 5000);
  }

  function cleanup() {
    closed = true;
    clearTimeout(heartbeatTimer);
    businessTimers.forEach(clearTimeout);
  }

  // 监听响应连接关闭，而不是把请求读取完成误认为 SSE 响应关闭。
  res.once('close', cleanup);
  res.once('error', cleanup);

  // 初次业务事件
  const started = {
    runId,
    seq: seq++,
    timestamp: nowISO(),
    type: 'run.started',
    data: {},
  };
  sendEvent(started);

  // 模拟业务事件：3秒后推送
  businessTimers.push(setTimeout(() => {
    const ev = {
      runId,
      seq: seq++,
      timestamp: nowISO(),
      type: 'text.delta',
      data: { delta: '🚀 这是业务内容事件' }
    };
    sendEvent(ev);
  }, 3000));

  // 15秒后再推送一个业务事件
  businessTimers.push(setTimeout(() => {
    const ev = {
      runId,
      seq: seq++,
      timestamp: nowISO(),
      type: 'text.delta',
      data: { delta: '✨ 又一个业务事件（15秒时触发）' }
    };
    sendEvent(ev);
  }, 15000));

  // 不调用 res.end()；没有业务数据时继续发送空闲心跳，直到客户端断开。
});

module.exports = app;

if (require.main === module) {
  const port = process.env.PORT ?? 3001;
  app.listen(port, () => {
    console.log(`Backend listening on http://localhost:${port}`);
  });
}
