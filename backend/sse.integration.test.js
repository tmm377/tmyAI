// 默认启动临时端口测试当前代码；SSE_TEST_URL 可用于检查实际运行的服务。
const assert = require('assert').strict;
const http = require('http');
const app = require('./server');

function verifyStream(url) {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const frames = [];
    let buffer = '';
    let settled = false;
    const expected = ['run.started', 'text.delta', 'heartbeat', 'heartbeat', 'text.delta', 'heartbeat'];
    const deadline = setTimeout(() => finish(new Error('27 秒内未收到预期事件和心跳')), 27000);
    const req = http.get(url, { headers: { Origin: 'http://localhost:3000' } });

    function finish(error) {
      if (settled) return;
      settled = true;
      clearTimeout(deadline);
      req.destroy(); // 由测试客户端断开，服务端不应主动结束响应。
      if (error) reject(error);
      else resolve();
    }

    req.on('error', finish);
    req.on('response', res => {
      try {
        assert.equal(res.statusCode, 200);
        assert.match(res.headers['content-type'], /^text\/event-stream/);
        assert.equal(res.headers['access-control-allow-origin'], 'http://localhost:3000');
      } catch (error) {
        finish(error);
        return;
      }
      res.setEncoding('utf8');
      res.on('end', () => finish(new Error('服务端主动结束了 SSE 响应')));
      res.on('error', finish);
      res.on('data', chunk => {
        if (settled) return;
        buffer += chunk;
        let boundary;
        while (!settled && (boundary = buffer.indexOf('\n\n')) !== -1) {
          const raw = buffer.slice(0, boundary);
          buffer = buffer.slice(boundary + 2);
          try {
            const lines = raw.split('\n');
            const eventLine = lines.find(line => line.startsWith('event: '));
            const dataLine = lines.find(line => line.startsWith('data: '));
            assert.ok(dataLine, '应收到 data 字段');
            const data = JSON.parse(dataLine.slice(6));
            const type = eventLine ? eventLine.slice(7) : data.type;
            const elapsed = Date.now() - started;
            assert.equal(type, expected[frames.length]);
            if (type === 'heartbeat') {
              const idleMs = elapsed - frames[frames.length - 1].elapsed;
              assert.ok(idleMs >= 4800 && idleMs < 7000, `心跳应在空闲约 5 秒后发送，实际 ${idleMs}ms`);
              assert.equal(typeof data.timestamp, 'string');
              assert.equal(data.seq, undefined, '心跳不占用 RunEvent 序号');
            }
            frames.push({ type, data, elapsed });
            console.log(`${elapsed}ms ${type}`);
            if (frames.length === expected.length) {
              const business = frames.filter(frame => frame.type !== 'heartbeat');
              assert.deepEqual(business.map(frame => frame.data.seq), [1, 2, 3]);
              assert.equal(new Set(business.map(frame => frame.data.runId)).size, 1);
              assert.ok(elapsed >= 19800, '连接应持续到至少 20 秒');
              finish();
            }
          } catch (error) {
            finish(error);
          }
        }
      });
    });
  });
}

async function main() {
  let server;
  try {
    let url = process.env.SSE_TEST_URL;
    if (!url) {
      server = app.listen(0, '127.0.0.1');
      await new Promise((resolve, reject) => {
        server.once('listening', resolve);
        server.once('error', reject);
      });
      url = `http://127.0.0.1:${server.address().port}/sse`;
    }
    await verifyStream(url);
    console.log('SSE 集成测试通过：空闲心跳、业务重置计时、不主动断开。');
  } finally {
    if (server) await new Promise(resolve => server.close(resolve));
  }
}

main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
