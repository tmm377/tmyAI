import React, { useEffect, useRef, useState } from "react";
import { ApiError, requestJSON, SingleTurnRun } from "./runClient";
import type { RunPhase } from "./runClient";
import type { RunEvent } from "../../shared/run-event";

interface Identity { userId: string; isAdmin: boolean }
const phaseLabels: Record<RunPhase, string> = {
  idle: "等待输入", creating: "正在创建运行", connecting: "正在连接回复流",
  streaming: "正在生成", reconnecting: "连接中断，正在重连", cancelling: "正在停止，等待模型清理",
  completed: "回复完成", cancelled: "已停止", failed: "请求失败", disconnected: "回复连接已中断",
};
const activePhases: RunPhase[] = ["creating", "connecting", "streaming", "reconnecting", "cancelling", "disconnected"];

export default function App() {
  const [identity, setIdentity] = useState<Identity | null>(null);
  const [checking, setChecking] = useState(true);
  const [loginOpen, setLoginOpen] = useState(false);
  const [token, setToken] = useState("");
  const [loggingIn, setLoggingIn] = useState(false);
  const [authError, setAuthError] = useState<string | null>(null);
  const [input, setInput] = useState("");
  const [question, setQuestion] = useState("");
  const [answer, setAnswer] = useState("");
  const [phase, setPhase] = useState<RunPhase>("idle");
  const [runId, setRunId] = useState<string | null>(null);
  const [events, setEvents] = useState<RunEvent[]>([]);
  const [heartbeat, setHeartbeat] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const clientRef = useRef<SingleTurnRun | null>(null);
  const busyRef = useRef(false);
  const mountedRef = useRef(false);
  const active = activePhases.includes(phase);

  useEffect(() => {
    mountedRef.current = true;
    const controller = new AbortController();
    // 页面加载只检查登录，不自动创建 Run，避免 StrictMode 或刷新触发额外推理。
    requestJSON<Identity>("/auth/me", { signal: controller.signal })
      .then((user) => {
        if (!controller.signal.aborted) setIdentity(user);
      })
      .catch((failure: unknown) => {
        if (controller.signal.aborted) return;
        setLoginOpen(true);
        if (!(failure instanceof ApiError && failure.status === 401)) {
          setAuthError(failure instanceof Error ? failure.message : "无法连接后端，请确认 3001 端口服务已启动。");
        }
      })
      .finally(() => { if (!controller.signal.aborted) setChecking(false); });
    return () => {
      mountedRef.current = false;
      controller.abort();
      clientRef.current?.dispose();
    };
  }, []);

  async function login(event: React.FormEvent) {
    event.preventDefault();
    if (loggingIn || !token.trim()) return;
    setLoggingIn(true);
    setAuthError(null);
    try {
      const user = await requestJSON<Identity>("/auth/session", {
        method: "POST", headers: { Authorization: `Bearer ${token.trim()}` },
      });
      if (!mountedRef.current) return;
      setIdentity(user);
      setToken(""); // 令牌不保存到 localStorage；后续请求依赖 HttpOnly cookie。
      setLoginOpen(false);
      if (phase === "disconnected") {
        setError(null);
        clientRef.current?.resume();
      }
    } catch (failure) {
      if (mountedRef.current) setAuthError(failure instanceof Error ? failure.message : "登录失败");
    } finally {
      if (mountedRef.current) setLoggingIn(false);
    }
  }

  function send(event: React.FormEvent) {
    event.preventDefault();
    const prompt = input.trim();
    // ref 同步挡住快速双击；仅靠 React state 要等下一次渲染才生效。
    if (!identity || busyRef.current || !prompt || prompt.length > 32000) return;
    busyRef.current = true;
    clientRef.current?.dispose();
    setQuestion(prompt);
    setAnswer("");
    setInput("");
    setRunId(null);
    setEvents([]);
    setHeartbeat(null);
    setError(null);
    const current = () => mountedRef.current && clientRef.current === client;
    const client = new SingleTurnRun({
      onPhase(next) {
        if (!current()) return;
        busyRef.current = activePhases.includes(next);
        setPhase(next);
      },
      onRunCreated(id) { if (current()) setRunId(id); },
      onEvent(runEvent) {
        if (!current()) return;
        setEvents((previous) => [...previous, runEvent]);
        if (runEvent.type === "text.delta") {
          setAnswer((previous) => previous + runEvent.data.delta);
        }
      },
      onHeartbeat(timestamp) { if (current()) setHeartbeat(timestamp); },
      onError(failure) {
        if (!current()) return;
        setError(failure instanceof TypeError ? "无法连接后端，请检查服务和网络。" : failure.message);
        if (failure instanceof ApiError && failure.status === 401) setLoginOpen(true);
      },
    });
    clientRef.current = client;
    void client.start(prompt);
  }

  return (
    <main className="app">
      <header className="page-header">
        <div>
          <p className="eyebrow">STREAMING AGENT</p>
          <h1>单轮对话</h1>
          <p className="muted">每次只发送当前输入，不携带历史上下文。模型使用后端启动时的配置；Mock 模式返回固定演示文字。</p>
        </div>
        <div className="account">
          <span>{checking ? "检查登录中…" : identity ? `已登录：${identity.userId}` : "尚未登录"}</span>
          <button type="button" className="secondary" disabled={checking || (active && phase !== "disconnected")}
            onClick={() => setLoginOpen((open) => !open)}>
            {loginOpen ? "收起登录" : "令牌登录"}
          </button>
        </div>
      </header>

      {(loginOpen || (!checking && !identity)) && (
        <form className="panel login-form" onSubmit={login}>
          <label htmlFor="token">后端访问令牌</label>
          <p className="muted">使用 RUN_API_TOKENS 中配置的用户令牌，不是 OpenAI API Key。令牌仅用于建立当前浏览器会话。</p>
          <div className="login-controls">
            <input id="token" type="password" autoComplete="off" value={token} disabled={loggingIn}
              onChange={(event) => setToken(event.target.value)} placeholder="粘贴本机生成的访问令牌" required />
            <button disabled={loggingIn || !token.trim()}>{loggingIn ? "登录中…" : "登录"}</button>
          </div>
          {authError && <p className="error" role="alert">{authError}</p>}
        </form>
      )}

      <section className="panel conversation" aria-label="本次问答">
        <div className="conversation-heading">
          <h2>本次问答</h2>
          <span className={`badge ${active ? "active" : ""}`} role="status">{phaseLabels[phase]}</span>
        </div>
        {!question ? <div className="empty">在下方输入内容，点击发送。页面不会自动发起模型请求。</div> : (
          <>
            <article className="message user-message">
              <h3>你</h3><p className="message-text">{question}</p>
            </article>
            <article className="message assistant-message">
              <h3>助手</h3>
              <div className="message-text" aria-live="polite">{answer || (
                <span className="muted">{active ? "等待模型输出…" : "本次没有收到正文。"}</span>
              )}</div>
            </article>
          </>
        )}
        {error && <p className="error" role="alert">{error}</p>}
        {phase === "disconnected" && (
          <div className="recovery">
            <p className="muted">后台任务可能仍在运行。请先重连或停止，不要重复创建任务。</p>
            <button type="button" className="secondary" onClick={() => {
              setError(null);
              clientRef.current?.resume();
            }}>重新连接回复</button>
          </div>
        )}
      </section>

      <form className="panel composer" onSubmit={send}>
        <label htmlFor="prompt">输入内容</label>
        <textarea id="prompt" value={input} maxLength={32000} rows={4}
          onChange={(event) => setInput(event.target.value)}
          placeholder="输入本次想发送给模型的内容…" disabled={checking || !identity}
          aria-describedby="input-hint" />
        <div className="composer-footer">
          <span className="muted" id="input-hint">{input.length} / 32000 · Enter 换行，点击按钮发送</span>
          <div className="actions">
            <button type="button" className="secondary" disabled={!active || !runId || phase === "cancelling"}
              onClick={() => { setError(null); void clientRef.current?.stop(); }}>停止生成</button>
            <button disabled={checking || !identity || active || !input.trim()}>
              {active ? "本次运行处理中…" : "发送"}
            </button>
          </div>
        </div>
        <p className="muted hint">新请求会替换上一次问答。刷新页面只会断开订阅，不会取消后台运行；离开前如需停止，请点击“停止生成”。</p>
      </form>

      <details className="panel diagnostics">
        <summary>事件与连接信息{events.length > 0 ? `（${events.length} 个业务事件）` : ""}</summary>
        <p className="metadata">Run ID：{runId ?? "尚未创建"}</p>
        <p className="metadata">最近心跳：{heartbeat ?? "尚未收到；连接空闲 5 秒后发送"}</p>
        <p className="muted">心跳不进入正文。收到完成或取消终态后，前端会主动关闭本次订阅。</p>
        <ol className="event-list">{events.map((event) => (
          <li key={`${event.runId}-${event.seq}`}>
            <code>#{event.seq} {event.type}</code>
            {event.type === "text.delta" && <span> {event.data.delta}</span>}
            {event.type === "run.failed" && <span> {event.data.code}：{event.data.message}</span>}
          </li>
        ))}</ol>
      </details>
    </main>
  );
}
