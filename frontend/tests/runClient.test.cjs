const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const path = require('node:path');
const { test } = require('node:test');
const { compileFunction } = require('node:vm');
const ts = require('typescript');

// 只在内存编译被测模块，不加载浏览器、不生成文件，也不读取或修改项目 tsconfig。
const compiled = new Map(['runClient', 'sseDecode'].map((name) => {
  const filename = path.join(__dirname, '..', 'src', `${name}.ts`);
  const { outputText } = ts.transpileModule(readFileSync(filename, 'utf8'), {
    fileName: filename,
    compilerOptions: { target: ts.ScriptTarget.ES2020, module: ts.ModuleKind.CommonJS },
  });
  return [name, { filename, outputText }];
}));

// 定时器完全由测试驱动，支持取消；即使断言失败，也不会遗留真实等待或重连任务。
function fakeTimers() {
  let nextId = 1;
  const pending = new Map();
  return {
    pending,
    setTimeout(callback, delay) {
      const id = nextId++;
      pending.set(id, { callback, delay });
      return id;
    },
    clearTimeout(id) { pending.delete(id); },
    runNext() {
      const entry = pending.entries().next().value;
      assert.ok(entry, '应当存在待执行的重连定时器');
      const [id, { callback, delay }] = entry;
      pending.delete(id);
      callback();
      return delay;
    },
  };
}

function loadModules(globals) {
  const cache = new Map();
  function load(name) {
    if (cache.has(name)) return cache.get(name).exports;
    const { filename, outputText } = compiled.get(name);
    const module = { exports: {} };
    cache.set(name, module);
    const localRequire = (id) => {
      assert.equal(id, './sseDecode', '禁止加载意外依赖');
      return load('sseDecode');
    };
    compileFunction(outputText, [
      'exports', 'require', 'module', '__filename', '__dirname',
      'setTimeout', 'clearTimeout', 'fetch', 'EventSource',
    ], { filename })(
      module.exports, localRequire, module, filename, path.dirname(filename),
      globals.timers.setTimeout, globals.timers.clearTimeout, globals.fetch, globals.EventSource,
    );
    return module.exports;
  }
  return { ...load('runClient'), ...load('sseDecode') };
}

function event(type, seq, data = {}, runId = 'run /中文?') {
  return { runId, seq, timestamp: '2026-01-02T03:04:05.000Z', type, data };
}

function harness(t, options = {}) {
  const timers = fakeTimers();
  const sources = [];
  const requests = [];
  const phases = [];
  const events = [];
  const errors = [];
  const runIds = [];
  const heartbeats = [];
  let text = '';
  class FakeEventSource {
    constructor(url, init) {
      if (options.sourceError) throw options.sourceError;
      this.url = url;
      this.init = init;
      this.closed = false;
      this.closeCount = 0;
      this.listeners = new Map();
      sources.push(this);
    }
    close() { this.closed = true; this.closeCount += 1; }
    addEventListener(type, callback) { this.listeners.set(type, callback); }
    open() { this.onopen?.({}); }
    message(value) { this.raw(JSON.stringify(value)); }
    raw(data) { this.onmessage?.({ data }); }
    heartbeat(data) { this.listeners.get('heartbeat')?.({ data: JSON.stringify(data) }); }
    error() { this.onerror?.({}); }
  }
  const fetch = async (url, init) => {
    requests.push({ url, init });
    if (options.fetch) return options.fetch(url, init);
    return {
      ok: true,
      status: url.endsWith('/cancel') ? 202 : 200,
      json: async () => url.endsWith('/cancel') ? { accepted: true } : { runId: 'run /中文?' },
    };
  };
  const modules = loadModules({ timers, fetch, EventSource: FakeEventSource });
  const run = new modules.SingleTurnRun({
    onPhase: (phase) => phases.push(phase),
    onRunCreated: (runId) => runIds.push(runId),
    onEvent: (value) => {
      events.push(value);
      if (value.type === 'text.delta') text += value.data.delta;
    },
    onHeartbeat: (timestamp) => heartbeats.push(timestamp),
    onError: (error) => errors.push(error),
  });
  t.after(() => run.dispose());
  return {
    ...modules, timers, sources, requests, phases, events, errors, runIds, heartbeats, run,
    get text() { return text; },
  };
}

test('POST 仅发送本轮 prompt，获取 runId 后以凭证订阅编码后的 URL', async (t) => {
  const h = harness(t);
  const prompt = '你好\n只发送本轮输入';
  await h.run.start(prompt);
  assert.deepEqual(h.requests, [{
    url: 'http://localhost:3001/run',
    init: {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ prompt }), credentials: 'include',
    },
  }]);
  assert.deepEqual(h.runIds, ['run /中文?']);
  assert.deepEqual(h.phases, ['creating', 'connecting']);
  assert.equal(h.sources[0].url,
    'http://localhost:3001/run/run%20%2F%E4%B8%AD%E6%96%87%3F/events?after_seq=0');
  assert.deepEqual(h.sources[0].init, { withCredentials: true });
  h.sources[0].open();
  assert.equal(h.phases.at(-1), 'streaming');
  await h.run.start('不应再次创建');
  assert.equal(h.requests.length, 1);
  assert.equal(h.sources.length, 1);
});

test('有序 delta 回调可拼接正文，重复及旧事件不重复追加', async (t) => {
  const h = harness(t);
  await h.run.start('问题');
  const source = h.sources[0];
  source.message(event('run.started', 1));
  source.message(event('text.delta', 2, { delta: '你' }));
  source.message(event('text.delta', 2, { delta: '重复' }));
  source.message(event('run.started', 1));
  source.message(event('text.delta', 3, { delta: '好🌍' }));
  assert.equal(h.text, '你好🌍');
  assert.deepEqual(h.events.map((value) => value.seq), [1, 2, 3]);
  assert.deepEqual(h.errors, []);
});

for (const [type, data, phase, error] of [
  ['run.completed', {}, 'completed', undefined],
  ['run.failed', { code: 'MODEL_ERROR', message: '模型失败' }, 'failed', '模型失败'],
  ['run.failed', { code: 'CANCELLED', message: '已取消' }, 'cancelled', undefined],
]) {
  test(`${type}/${phase} 终态关闭订阅，并忽略后续事件及操作`, async (t) => {
    const h = harness(t);
    await h.run.start('问题');
    const source = h.sources[0];
    source.message(event(type, 1, data));
    assert.equal(source.closed, true);
    assert.equal(h.phases.at(-1), phase);
    assert.deepEqual(h.errors.map((value) => value.message), error ? [error] : []);
    const phases = [...h.phases];
    source.message(event('text.delta', 2, { delta: '终态后正文' }));
    source.open();
    source.error();
    source.heartbeat({ timestamp: '忽略' });
    h.run.resume();
    await h.run.stop();
    assert.deepEqual(h.phases, phases);
    assert.equal(h.events.length, 1);
    assert.equal(h.requests.length, 1);
    assert.equal(h.sources.length, 1);
    assert.equal(h.timers.pending.size, 0);
    assert.deepEqual(h.heartbeats, []);
  });
}

test('取消 API 返回 202 只表示受理，等待 CANCELLED 终态才关闭', async (t) => {
  const h = harness(t);
  await h.run.start('问题');
  const source = h.sources[0];
  source.open();
  source.message(event('run.started', 1));
  await h.run.stop();
  assert.deepEqual(h.requests[1], {
    url: 'http://localhost:3001/run/run%20%2F%E4%B8%AD%E6%96%87%3F/cancel',
    init: {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ reason: '用户点击停止生成' }), credentials: 'include',
    },
  });
  assert.equal(h.phases.at(-1), 'cancelling');
  assert.equal(source.closed, false);
  await h.run.stop();
  assert.equal(h.requests.length, 2);
  source.message(event('text.delta', 2, { delta: '取消前在途片段' }));
  assert.equal(h.text, '取消前在途片段');
  assert.equal(h.phases.at(-1), 'cancelling');
  source.message(event('run.failed', 3, { code: 'CANCELLED', message: '用户取消' }));
  assert.equal(h.phases.at(-1), 'cancelled');
  assert.equal(source.closed, true);
  assert.deepEqual(h.errors, []);
});

test('断线重连携带最新 after_seq，不重新 POST，旧连接回调无效', async (t) => {
  const h = harness(t);
  await h.run.start('问题');
  const source = h.sources[0];
  source.message(event('run.started', 1));
  source.message(event('text.delta', 2, { delta: '前半' }));
  source.error();
  assert.equal(source.closed, true);
  assert.equal(h.phases.at(-1), 'reconnecting');
  assert.equal(h.timers.runNext(), 1000);
  const resumed = h.sources[1];
  assert.ok(resumed.url.endsWith('/events?after_seq=2'));
  source.open();
  source.error();
  source.message(event('text.delta', 3, { delta: '旧连接' }));
  resumed.open();
  resumed.message(event('text.delta', 2, { delta: '重复边界' }));
  resumed.message(event('text.delta', 3, { delta: '后半' }));
  assert.equal(h.text, '前半后半');
  assert.equal(h.requests.length, 1);
  assert.equal(h.timers.pending.size, 0);
  assert.deepEqual(h.errors, []);
});

test('重连退避有上限，连续六次失败后停止自动重试', async (t) => {
  const h = harness(t);
  await h.run.start('问题');
  for (const delay of [1000, 2000, 4000, 5000, 5000]) {
    h.sources.at(-1).error();
    assert.equal(h.timers.runNext(), delay);
  }
  h.sources.at(-1).error();
  assert.equal(h.phases.at(-1), 'disconnected');
  assert.match(h.errors[0].message, /连接多次失败/);
  assert.equal(h.timers.pending.size, 0);
  assert.equal(h.requests.length, 1);
});

test('手动 resume 取消待重连定时器，并从游标恢复而非创建新任务', async (t) => {
  const h = harness(t);
  await h.run.start('问题');
  h.sources[0].message(event('run.started', 1));
  h.sources[0].error();
  h.run.resume();
  assert.equal(h.timers.pending.size, 0);
  assert.equal(h.sources.length, 2);
  assert.ok(h.sources[1].url.endsWith('after_seq=1'));
  assert.equal(h.requests.length, 1);
});

test('取消期间断线仍保持 cancelling，重连后继续等终态', async (t) => {
  const h = harness(t);
  await h.run.start('问题');
  await h.run.stop();
  h.sources[0].error();
  assert.equal(h.phases.at(-1), 'cancelling');
  h.timers.runNext();
  h.sources[1].open();
  assert.equal(h.phases.at(-1), 'cancelling');
  h.sources[1].message(event('run.failed', 1, { code: 'CANCELLED', message: '取消' }));
  assert.equal(h.phases.at(-1), 'cancelled');
  assert.equal(h.requests.length, 2);
});

test('dispose 关闭连接且不请求取消，迟到回调和所有公开操作无效', async (t) => {
  const h = harness(t);
  await h.run.start('问题');
  const source = h.sources[0];
  h.run.dispose();
  const phases = [...h.phases];
  source.open();
  source.message(event('text.delta', 1, { delta: '迟到' }));
  source.heartbeat({ timestamp: '迟到' });
  source.error();
  h.run.resume();
  await h.run.stop();
  await h.run.start('另一个问题');
  h.run.dispose();
  assert.equal(source.closed, true);
  assert.equal(source.closeCount, 1);
  assert.equal(h.requests.length, 1);
  assert.equal(h.sources.length, 1);
  assert.equal(h.timers.pending.size, 0);
  assert.deepEqual(h.phases, phases);
  assert.deepEqual(h.events, []);
  assert.deepEqual(h.heartbeats, []);
  assert.deepEqual(h.errors, []);
});

test('dispose 清除待执行重连定时器', async (t) => {
  const h = harness(t);
  await h.run.start('问题');
  h.sources[0].error();
  assert.equal(h.timers.pending.size, 1);
  h.run.dispose();
  assert.equal(h.timers.pending.size, 0);
  assert.equal(h.requests.length, 1);
  assert.equal(h.sources.length, 1);
});

test('创建请求未完成时 dispose，迟到响应不建立订阅', async (t) => {
  let resolve;
  const h = harness(t, { fetch: () => new Promise((done) => { resolve = done; }) });
  const starting = h.run.start('问题');
  h.run.dispose();
  resolve({ ok: true, json: async () => ({ runId: 'late' }) });
  await starting;
  assert.deepEqual(h.phases, ['creating']);
  assert.deepEqual(h.runIds, []);
  assert.deepEqual(h.sources, []);
});

test('创建请求网络失败进入 failed，不订阅、不重试、不留下定时器', async (t) => {
  const h = harness(t, { fetch: async () => { throw new Error('网络不可用'); } });
  await h.run.start('问题');
  assert.deepEqual(h.phases, ['creating', 'failed']);
  assert.equal(h.errors[0].message, '网络不可用');
  assert.equal(h.requests.length, 1);
  assert.equal(h.sources.length, 0);
  assert.equal(h.timers.pending.size, 0);
});

for (const body of [null, {}, { runId: '' }, { runId: 123 }]) {
  test(`创建响应缺少合法 runId：${JSON.stringify(body)}`, async (t) => {
    const h = harness(t, { fetch: async () => ({ ok: true, json: async () => body }) });
    await h.run.start('问题');
    assert.equal(h.phases.at(-1), 'failed');
    assert.match(h.errors[0].message, /缺少 runId/);
    assert.equal(h.sources.length, 0);
  });
}

test('EventSource 创建抛错进入 disconnected，可手动恢复且不重新 POST', async (t) => {
  const options = { sourceError: new Error('订阅创建失败') };
  const h = harness(t, options);
  await h.run.start('问题');
  assert.equal(h.phases.at(-1), 'disconnected');
  assert.equal(h.errors[0].message, '订阅创建失败');
  options.sourceError = null;
  h.run.resume();
  assert.equal(h.sources.length, 1);
  assert.equal(h.requests.length, 1);
});

for (const [status, message] of [[401, /登录/], [403, /来源/], [404, /不存在/],
  [422, /输入/], [503, /未配置认证/], [500, /HTTP 500/]]) {
  test(`HTTP ${status} 创建失败保留 ApiError 状态和友好错误`, async (t) => {
    const h = harness(t, { fetch: async () => ({ ok: false, status }) });
    await h.run.start('问题');
    assert.equal(h.phases.at(-1), 'failed');
    assert.ok(h.errors[0] instanceof h.ApiError);
    assert.equal(h.errors[0].status, status);
    assert.match(h.errors[0].message, message);
    assert.equal(h.sources.length, 0);
  });
}

test('取消请求失败不伪造终态，允许重新发送取消', async (t) => {
  let failCancel = true;
  const h = harness(t, { fetch: async (url) => {
    if (url.endsWith('/cancel') && failCancel) throw new Error('取消网络失败');
    return { ok: true, status: url.endsWith('/cancel') ? 202 : 200,
      json: async () => ({ runId: 'run /中文?' }) };
  } });
  await h.run.start('问题');
  await h.run.stop();
  assert.equal(h.phases.at(-1), 'disconnected');
  assert.equal(h.sources[0].closed, false);
  assert.equal(h.errors[0].message, '取消网络失败');
  failCancel = false;
  await h.run.stop();
  assert.equal(h.phases.at(-1), 'cancelling');
  assert.equal(h.requests.length, 3);
});

for (const [label, value, message] of [
  ['畸形 JSON', '{', /JSON/],
  ['其他运行', JSON.stringify(event('run.started', 1, {}, 'other')), /其他运行/],
  ['事件跳号', JSON.stringify(event('text.delta', 2, { delta: '不可追加' })), /序号不连续/],
]) {
  test(`${label} 关闭订阅并报告错误，不推进游标`, async (t) => {
    const h = harness(t);
    await h.run.start('问题');
    h.sources[0].raw(value);
    assert.equal(h.sources[0].closed, true);
    assert.equal(h.phases.at(-1), 'disconnected');
    assert.match(h.errors[0].message, message);
    assert.deepEqual(h.events, []);
    assert.equal(h.timers.pending.size, 0);
    h.run.resume();
    assert.ok(h.sources[1].url.endsWith('after_seq=0'));
  });
}

test('心跳单独回调且重置重连退避，不推进事件游标', async (t) => {
  const h = harness(t);
  await h.run.start('问题');
  h.sources[0].error();
  h.timers.runNext();
  h.sources[1].heartbeat({ timestamp: '2026-01-02T03:04:05.000Z' });
  assert.deepEqual(h.heartbeats, ['2026-01-02T03:04:05.000Z']);
  assert.deepEqual(h.events, []);
  h.sources[1].error();
  assert.equal(h.timers.runNext(), 1000);
  assert.ok(h.sources[2].url.endsWith('after_seq=0'));
});

test('畸形心跳关闭订阅并报告格式错误', async (t) => {
  const h = harness(t);
  await h.run.start('问题');
  h.sources[0].heartbeat({ timestamp: 123 });
  assert.equal(h.sources[0].closed, true);
  assert.equal(h.phases.at(-1), 'disconnected');
  assert.match(h.errors[0].message, /心跳格式错误/);
});

const valid = event('text.delta', 1, { delta: '有效正文' });
const malformed = [
  ['非法 JSON', '{'],
  ['null', 'null'],
  ['数组', '[]'],
  ['字符串', '"text"'],
  ['空对象', '{}'],
  ...Object.entries({
    runId: ['', null, 1],
    seq: [0, -1, 1.5, '1', Number.MAX_SAFE_INTEGER + 1, null],
    timestamp: ['', 'not-a-date', null, 1],
    data: [null, [], 'text'],
    type: ['unknown', null],
  }).flatMap(([key, values]) => values.map((value) => [
    `${key}=${JSON.stringify(value)}`, JSON.stringify({ ...valid, [key]: value }),
  ])),
  ['生命周期 data 非空', JSON.stringify(event('run.started', 1, { extra: true }))],
  ['完成事件 data 非空', JSON.stringify(event('run.completed', 1, { extra: true }))],
  ['delta 缺失', JSON.stringify(event('text.delta', 1))],
  ['delta 类型错误', JSON.stringify(event('text.delta', 1, { delta: 123 }))],
  ['失败 code 缺失', JSON.stringify(event('run.failed', 1, { message: '失败' }))],
  ['失败 message 缺失', JSON.stringify(event('run.failed', 1, { code: 'ERROR' }))],
  ['失败 code 类型错误', JSON.stringify(event('run.failed', 1, { code: 1, message: '失败' }))],
  ['失败 message 类型错误', JSON.stringify(event('run.failed', 1, { code: 'ERROR', message: 1 }))],
];

for (const [label, json] of malformed) {
  test(`decodeRunEvent 拒绝畸形数据：${label}`, (t) => {
    const h = harness(t);
    assert.throws(() => h.decodeRunEvent(json));
  });
}

for (const value of [event('run.started', 1), valid,
  event('text.delta', 2, { delta: '' }), event('run.completed', 3),
  event('run.failed', 4, { code: 'CANCELLED', message: '已取消' })]) {
  test(`decodeRunEvent 接受合法 ${value.type}（seq=${value.seq}）`, (t) => {
    const h = harness(t);
    assert.deepEqual(h.decodeRunEvent(JSON.stringify(value)), value);
  });
}
