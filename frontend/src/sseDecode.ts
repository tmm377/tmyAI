// frontend/src/sseDecode.ts
import type { RunEvent } from '../../shared/run-event';

/**
 * 将 EventSource 推送的 data 字符串解为 RunEvent。
 * @throws 解析失败时抛出异常
 */
export function decodeRunEvent(json: string): RunEvent {
  // 如有更严格式校验可后续补充
  return JSON.parse(json) as RunEvent;
}
