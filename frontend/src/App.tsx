import React, { useEffect, useRef, useState } from "react";
import { decodeRunEvent } from "./sseDecode";
import type { RunEvent } from "../../shared/run-event";

export default function App() {
  const [events, setEvents] = useState<RunEvent[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [status, setStatus] = useState('正在连接');
  const [lastHeartbeat, setLastHeartbeat] = useState<string | null>(null);
  const eventSourceRef = useRef<EventSource | null>(null);

  useEffect(() => {
    const es = new window.EventSource("http://localhost:3001/sse");
    eventSourceRef.current = es;

    es.onopen = () => {
      setStatus('已连接');
      setError(null);
    };

    es.addEventListener('heartbeat', (event: MessageEvent<string>) => {
      try {
        const heartbeat = JSON.parse(event.data);
        if (typeof heartbeat?.timestamp !== 'string') {
          throw new Error('缺少心跳时间戳');
        }
        setLastHeartbeat(heartbeat.timestamp);
      } catch (e) {
        setError('心跳解码失败: ' + (e instanceof Error ? e.message : String(e)));
        setStatus('已关闭');
        es.close();
      }
    });

    es.onmessage = (event) => {
      try {
        const runEvent = decodeRunEvent(event.data);
        setEvents((prev) => [...prev, runEvent]);
      } catch (e) {
        setError("解码失败: " + (e instanceof Error ? e.message : String(e)));
        setStatus('已关闭');
        es.close();
      }
    };

    es.onerror = () => {
      if (es.readyState === EventSource.CONNECTING) {
        // 网络中断时保留浏览器的自动重连，不主动 close() 禁用重连。
        setStatus('连接中断，正在自动重连');
      } else {
        setStatus('已关闭');
        setError('SSE 连接已关闭，请检查后端服务后刷新页面。');
      }
    };

    return () => {
      es.close();
    };
  }, []);

  return (
    <div style={{ fontFamily: "monospace", padding: 16 }}>
      <h2>👀 Streaming Agent - SSE 事件实时流</h2>
      <p role="status">连接状态：{status}</p>
      <p>
        最近心跳：{lastHeartbeat ?? '尚未收到（空闲 5 秒后发送）'}
        <br />
        心跳不属于正文事件；业务输出会重置 5 秒空闲计时。
      </p>
      {error && (
        <div style={{ color: "red", marginBottom: 8 }}>错误: {error}</div>
      )}
      <ol>
        {events.map((ev, i) => (
          <li key={ev.runId + '-' + ev.seq}>
            <span style={{ color: "#888", marginRight: 8 }}>
              [{ev.seq}][{ev.type}]
            </span>
            <span style={{ color: ev.type === "text.delta" ? "#06c" : "#222" }}>
              {ev.type === "text.delta"
                ? ev.data.delta
                : ev.type === "run.failed"
                  ? `${ev.data.code}: ${ev.data.message}`
                  : null}
            </span>
            <span style={{ marginLeft: 8, fontSize: 10, color: "#aaa" }}>
              @ {ev.timestamp}
            </span>
          </li>
        ))}
      </ol>
    </div>
  );
}
