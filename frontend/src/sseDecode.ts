import type { RunEvent } from "../../shared/run-event";

/** 类型断言不会校验网络数据：先检查字段，再交给消费端拼接正文。 */
export function decodeRunEvent(json: string): RunEvent {
  const value: unknown = JSON.parse(json);
  if (!isRecord(value) || typeof value.runId !== "string" || !value.runId
    || typeof value.seq !== "number" || !Number.isSafeInteger(value.seq) || value.seq < 1
    || typeof value.timestamp !== "string" || Number.isNaN(Date.parse(value.timestamp))
    || !isRecord(value.data)) {
    throw new Error("RunEvent 公共字段格式错误");
  }
  switch (value.type) {
    case "run.started":
    case "run.completed":
      if (Object.keys(value.data).length !== 0) throw new Error("生命周期事件 data 必须为空对象");
      break;
    case "text.delta":
      if (typeof value.data.delta !== "string") throw new Error("文本片段必须是字符串");
      break;
    case "run.failed":
      if (typeof value.data.code !== "string" || typeof value.data.message !== "string") {
        throw new Error("失败事件缺少错误代码或说明");
      }
      break;
    default:
      throw new Error("未知 RunEvent 类型");
  }
  return value as RunEvent;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
