// 仅用于 tsc 静态检查，不在应用中导入或执行。
import type { RunEvent, RunEventBase } from './run-event';

const base: RunEventBase = {
  runId: 'run-example',
  seq: 1,
  timestamp: '2026-11-27T08:00:00.000Z',
};

const validEvents: RunEvent[] = [
  { ...base, type: 'run.started', data: {} },
  { ...base, seq: 2, type: 'text.delta', data: { delta: '你好' } },
  { ...base, seq: 3, type: 'run.completed', data: {} },
  // 失败是另一种结束方式，不是 completed 之后继续发送的事件。
  { ...base, seq: 3, type: 'run.failed', data: { code: 'MODEL_ERROR', message: '模型请求失败' } },
];

// 验证根据 type 可以收窄 data，并且 switch 覆盖全部事件类型。
function checkNarrowing(event: RunEvent): string {
  switch (event.type) {
    case 'run.started':
    case 'run.completed':
      return event.runId;
    case 'text.delta':
      return event.data.delta;
    case 'run.failed':
      return `${event.data.code}: ${event.data.message}`;
    default: {
      const exhaustive: never = event;
      return exhaustive;
    }
  }
}

// @ts-expect-error 不支持未定义的事件类型。
const unknownEvent: RunEvent = { ...base, type: 'run.cancelled', data: {} };
// @ts-expect-error text.delta 必须携带 delta。
const missingDelta: RunEvent = { ...base, type: 'text.delta', data: {} };
// @ts-expect-error 错误事件必须同时提供 code 和 message。
const missingMessage: RunEvent = { ...base, type: 'run.failed', data: { code: 'ERROR' } };
// @ts-expect-error 无载荷事件不能携带业务字段。
const unexpectedData: RunEvent = { ...base, type: 'run.started', data: { delta: '不允许' } };
// @ts-expect-error seq 必须是数字。
const invalidSeq: RunEvent = { ...base, seq: '1', type: 'run.completed', data: {} };
// @ts-expect-error timestamp 是所有事件的必填字段。
const missingTimestamp: RunEvent = { runId: 'run-example', seq: 1, type: 'run.started', data: {} };

void validEvents;
void checkNarrowing;
void unknownEvent;
void missingDelta;
void missingMessage;
void unexpectedData;
void invalidSeq;
void missingTimestamp;
