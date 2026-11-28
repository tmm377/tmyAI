// backend/sseEncode.test.js

const assert = require('assert').strict;
const { encodeSSEEvent, encodeSSEBatch, encodeSSEHeartbeat } = require('./sseEncode');

/** @type {import('../shared/run-event').RunEvent[]} */
const exampleEvents = [
  {
    runId: 'r1',
    seq: 1,
    timestamp: '2026-11-27T09:00:00.000Z',
    type: 'run.started',
    data: {},
  },
  {
    runId: 'r1',
    seq: 2,
    timestamp: '2026-11-27T09:00:00.500Z',
    type: 'text.delta',
    data: { delta: '你好' }
  },
  {
    runId: 'r1',
    seq: 3,
    timestamp: '2026-11-27T09:00:01.000Z',
    type: 'run.completed',
    data: {}
  },
];

for (const event of exampleEvents) {
  assert.equal(encodeSSEEvent(event), `data: ${JSON.stringify(event)}\n\n`);
}
assert.equal(encodeSSEBatch(exampleEvents), exampleEvents.map(encodeSSEEvent).join(''));
assert.equal(encodeSSEBatch([]), '');

const multiline = { ...exampleEvents[1], data: { delta: '第一行\n\n第二行\r\n你好🌍' } };
const encoded = encodeSSEEvent(multiline);
assert.deepEqual(JSON.parse(encoded.slice(6).trim()), multiline);
assert.equal(encoded.split('\n\n').length, 2, '正文换行不能产生额外 SSE 帧');

const timestamp = '2026-11-28T08:00:00.000Z';
assert.equal(encodeSSEHeartbeat(timestamp), `event: heartbeat\ndata: {"timestamp":"${timestamp}"}\n\n`);
console.log('SSE 编码测试通过：单条、批量、换行转义和独立心跳。');
