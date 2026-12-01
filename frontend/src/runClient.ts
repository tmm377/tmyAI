import { decodeRunEvent } from "./sseDecode";
import type { RunEvent } from "../../shared/run-event";

export const API_BASE = "http://localhost:3001";
export type RunPhase = "idle" | "creating" | "connecting" | "streaming" | "reconnecting"
  | "cancelling" | "completed" | "cancelled" | "failed" | "disconnected";

export class ApiError extends Error {
  constructor(public status: number, message: string) {
    super(message);
  }
}

/** 凭证只通过 HttpOnly cookie 发送；不把 token 放进 URL、日志或本地存储。 */
export async function requestJSON<T>(path: string, init: RequestInit = {}): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, { ...init, credentials: "include" });
  if (!response.ok) {
    const messages: Record<number, string> = {
      401: "登录已失效或令牌错误，请重新登录。",
      403: "请求来源不被允许，请使用 http://localhost:3000 打开前端。",
      404: "运行不存在或当前用户无权访问，后端重启也会丢失内存中的运行。",
      422: "输入不符合接口要求，请检查输入长度和内容。",
      503: "后端未配置认证或正在关闭，请检查 RUN_API_TOKENS 和启动日志。",
    };
    throw new ApiError(response.status, messages[response.status] ?? `请求失败（HTTP ${response.status}）`);
  }
  return response.json() as Promise<T>;
}

interface Callbacks {
  onPhase: (phase: RunPhase) => void;
  onRunCreated: (runId: string) => void;
  onEvent: (event: RunEvent) => void;
  onHeartbeat: (timestamp: string) => void;
  onError: (error: Error) => void;
}

interface Dependencies {
  request?: typeof requestJSON;
  createSource?: (url: string) => EventSource;
}

/** 一次实例只管理一次单轮运行；React 负责展示，本类负责连接、游标和资源释放。 */
export class SingleTurnRun {
  private source: EventSource | null = null;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private runId: string | null = null;
  private lastSeq = 0;
  private retries = 0;
  private disposed = false;
  private terminal = false;
  private cancelling = false;
  private started = false;
  private readonly request: typeof requestJSON;
  private readonly createSource: (url: string) => EventSource;

  constructor(private callbacks: Callbacks, dependencies: Dependencies = {}) {
    this.request = dependencies.request ?? requestJSON;
    this.createSource = dependencies.createSource ?? ((url) => new EventSource(url, { withCredentials: true }));
  }

  async start(prompt: string): Promise<void> {
    if (this.started || this.disposed) return;
    this.started = true;
    this.callbacks.onPhase("creating");
    try {
      // POST 只提交本次输入，不发送界面上先前的消息；这是单轮而不是多轮记忆。
      const run = await this.request<{ runId: string }>("/run", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ prompt }),
      });
      if (this.disposed) return;
      if (!run || typeof run.runId !== "string" || !run.runId) throw new Error("创建响应缺少 runId");
      this.runId = run.runId;
      this.callbacks.onRunCreated(run.runId);
      this.callbacks.onPhase("connecting");
      this.connect();
    } catch (error) {
      if (this.disposed) return;
      this.callbacks.onPhase(this.runId ? "disconnected" : "failed");
      this.callbacks.onError(asError(error));
    }
  }

  private closeConnection(): void {
    this.source?.close();
    this.source = null;
    if (this.timer !== null) clearTimeout(this.timer);
    this.timer = null;
  }

  private connect(): void {
    if (!this.runId || this.disposed || this.terminal) return;
    this.closeConnection();
    // EventSource 默认重连会重新使用旧 URL；手动重建才能带上最新 seq，避免重复文字。
    const source = this.createSource(
      `${API_BASE}/run/${encodeURIComponent(this.runId)}/events?after_seq=${this.lastSeq}`,
    );
    this.source = source;
    const current = () => !this.disposed && !this.terminal && this.source === source;

    source.onopen = () => {
      if (current()) this.callbacks.onPhase(this.cancelling ? "cancelling" : "streaming");
    };
    source.onmessage = (message) => {
      if (!current()) return;
      try {
        const event = decodeRunEvent(message.data);
        if (event.runId !== this.runId) throw new Error("收到了其他运行的事件");
        if (event.seq <= this.lastSeq) return; // 重放边界的重复事件不能再次追加正文。
        if (event.seq !== this.lastSeq + 1) throw new Error("事件序号不连续，请重新连接补齐历史");
        this.lastSeq = event.seq;
        this.retries = 0;
        this.callbacks.onEvent(event);
        if (event.type === "run.completed" || event.type === "run.failed") {
          this.terminal = true;
          // 后端按协议在终态后继续心跳；前端已收齐本次回复，可以主动关闭订阅。
          this.closeConnection();
          this.callbacks.onPhase(event.type === "run.completed" ? "completed"
            : event.data.code === "CANCELLED" ? "cancelled" : "failed");
          if (event.type === "run.failed" && event.data.code !== "CANCELLED") {
            this.callbacks.onError(new Error(event.data.message));
          }
        }
      } catch (error) {
        this.closeConnection();
        this.callbacks.onPhase("disconnected");
        this.callbacks.onError(asError(error));
      }
    };
    source.addEventListener("heartbeat", (message) => {
      if (!current()) return;
      try {
        const heartbeat: unknown = JSON.parse((message as MessageEvent<string>).data);
        if (typeof heartbeat !== "object" || heartbeat === null
          || !("timestamp" in heartbeat) || typeof heartbeat.timestamp !== "string") {
          throw new Error("心跳格式错误");
        }
        this.retries = 0;
        this.callbacks.onHeartbeat(heartbeat.timestamp);
      } catch (error) {
        this.closeConnection();
        this.callbacks.onPhase("disconnected");
        this.callbacks.onError(asError(error));
      }
    });
    source.onerror = () => {
      if (!current()) return;
      this.closeConnection();
      this.retries += 1;
      if (this.retries > 5) {
        this.callbacks.onPhase("disconnected");
        this.callbacks.onError(new Error("连接多次失败。请检查后端或重新登录，再点击重新连接。后台运行可能仍在继续。"));
        return;
      }
      this.callbacks.onPhase(this.cancelling ? "cancelling" : "reconnecting");
      // 有上限的退避，不在网络错误时重新 POST 创建任务，也不吞掉已收到的部分回复。
      this.timer = setTimeout(() => {
        this.timer = null;
        try { this.connect(); }
        catch (error) {
          this.callbacks.onPhase("disconnected");
          this.callbacks.onError(asError(error));
        }
      }, Math.min(1000 * 2 ** (this.retries - 1), 5000));
    };
  }

  resume(): void {
    if (!this.runId || this.disposed || this.terminal) return;
    this.retries = 0;
    this.callbacks.onPhase(this.cancelling ? "cancelling" : "connecting");
    try { this.connect(); }
    catch (error) {
      this.callbacks.onPhase("disconnected");
      this.callbacks.onError(asError(error));
    }
  }

  async stop(): Promise<void> {
    if (!this.runId || this.disposed || this.terminal || this.cancelling) return;
    this.cancelling = true;
    this.callbacks.onPhase("cancelling");
    try {
      await this.request(`/run/${encodeURIComponent(this.runId)}/cancel`, {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ reason: "用户点击停止生成" }),
      });
      if (this.disposed || this.terminal) return;
      // 202 只代表接受请求；继续等 Store 中的终态，不能立即显示“已停止”。
      if (this.source === null && this.timer === null) this.connect();
    } catch (error) {
      if (this.disposed || this.terminal) return;
      this.cancelling = false;
      this.callbacks.onPhase("disconnected");
      this.callbacks.onError(asError(error));
    }
  }

  dispose(): void {
    this.disposed = true;
    this.closeConnection();
    // 关闭订阅不等于取消推理；用户必须点停止按钮调用取消 API。
  }
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}
