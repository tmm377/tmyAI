// backend/sseEncode.js

/**
 * @typedef {import('../shared/run-event').RunEvent} RunEvent
 */

/**
 * 将单条 RunEvent 编码为 SSE 文本。
 * @param {RunEvent} event
 * @returns {string}
 */
function encodeSSEEvent(event) {
  // 按 SSE 协议每条消息以 data: ... + \n\n 输出
  return `data: ${JSON.stringify(event)}\n\n`;
}

/**
 * 批量编码事件（用于批量测试）
 * @param {RunEvent[]} events
 * @returns {string}
 */
function encodeSSEBatch(events) {
  return events.map(encodeSSEEvent).join('');
}

/**
 * 传输层心跳：使用独立的 SSE 事件，不占用 RunEvent 的 seq，也不混入文本。
 * @param {string} [timestamp]
 * @returns {string}
 */
function encodeSSEHeartbeat(timestamp = new Date().toISOString()) {
  return `event: heartbeat\ndata: ${JSON.stringify({ timestamp })}\n\n`;
}

module.exports = {
  encodeSSEEvent,
  encodeSSEBatch,
  encodeSSEHeartbeat,
};
