/** 一次 Agent 执行产生的所有事件共用的字段。 */
export type RunEventBase = {
  /** 同一次执行的所有事件使用相同的 runId。 */
  runId: string;
  /** 执行内的事件序号，从 1 开始，每发送一个事件递增 1。 */
  seq: number;
  /** 事件产生时间，使用 ISO 8601 字符串。 */
  timestamp: string;
};

/**
 * 前后端共享的流式事件协议，与 SSE / WebSocket 等传输方式无关。
 *
 * 一次执行以 run.started 开始，以 run.completed 或 run.failed 之一结束。
 * 终止事件之后不能再发送事件。序号、时间格式与生命周期由后续运行逻辑保证，
 * 此处仅定义静态类型，不负责校验外部 JSON 数据。
 */
export type RunEvent = RunEventBase & (
  | {
      type: 'run.started';
      data: Record<string, never>;
    }
  | {
      type: 'text.delta';
      data: {
        /** 本次新增的文本片段，而非累计全文。 */
        delta: string;
      };
    }
  | {
      type: 'run.completed';
      data: Record<string, never>;
    }
  | {
      type: 'run.failed';
      data: {
        code: string;
        message: string;
      };
    }
);
