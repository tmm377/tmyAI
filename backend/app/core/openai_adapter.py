"""OpenAI 适配器：把上游 Chat Completions SSE 转换成纯文本片段。

这里只处理厂商协议与资源释放；RunEvent 和业务失败事件由上层 Agent 负责。
"""

import json
import os
from typing import AsyncIterator

import httpx

from .streaming_model import StreamingModel


class OpenAIStreamingModel(StreamingModel):
    """实现统一流接口，不把 HTTP 错误、协议错误或任务取消伪装成正常结束。"""

    def __init__(
        self,
        api_key: str | None = None,
        api_base: str = "https://api.openai.com/v1",
        model: str = "gpt-3.5-turbo",
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        # 保留原有三个构造参数及其默认值；仅额外注入 transport，便于完全离线测试。
        # 不替调用方选择其他模型，也不自动读取地址或模型的环境变量。
        self.api_key = api_key or os.environ.get("OPENAI_API_KEY")
        self.api_base = api_base.rstrip("/")
        self.model = model
        self._transport = transport
        if not self.api_key:
            raise RuntimeError("OPENAI_API_KEY 环境变量未设置且未显式传参 api_key")

    async def stream(self, prompt: str) -> AsyncIterator[str]:
        """逐段产出正文；HTTP 和协议异常直接交给上层处理。

        初版完成契约：只有收到完整 SSE 帧中的官方 [DONE] 才算成功。
        finish_reason 仅是候选结束信息，不替代整个响应流的终止信号；
        即使已收到正文或 finish_reason，缺少 [DONE] 的 EOF 仍然是失败。
        反之，[DONE] 本身足以完成，允许完全没有正文的合法响应。
        """
        url = f"{self.api_base}/chat/completions"
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
            "Accept": "text/event-stream",
        }
        payload = {
            "model": self.model,
            "messages": [{"role": "user", "content": prompt}],
            "stream": True,
        }
        # 双层上下文覆盖正常完成、解析异常及 CancelledError：取消正在等待网络
        # 的任务时会先关闭响应再关闭客户端。不要捕获取消，也不转换成业务事件。
        # 60 秒是 httpx 网络操作超时，不是整个生成任务的总时限。
        async with httpx.AsyncClient(timeout=60, transport=self._transport) as client:
            async with client.stream("POST", url, headers=headers, json=payload) as resp:
                # 必须先检查状态、再读取响应体，避免 401/429 的 JSON 错误被静默跳过。
                resp.raise_for_status()
                media_type = resp.headers.get("content-type", "").split(";", 1)[0].strip().lower()
                if media_type != "text/event-stream":
                    raise ValueError("上游响应不是 SSE（需要 text/event-stream）")

                data_lines: list[str] = []
                # aiter_lines 负责跨网络分块及 CRLF；空行才结束一帧，不能把每一条
                # data 行当成独立 JSON。多条 data 按 SSE 规则用换行拼接。
                async for line in resp.aiter_lines():
                    if line == "":
                        if not data_lines:
                            continue
                        data = "\n".join(data_lines)
                        data_lines.clear()
                        if data == "[DONE]":
                            return
                        delta = self._parse_delta(data)
                        if delta:
                            yield delta
                        continue
                    if line.startswith(":"):
                        continue  # SSE 注释/心跳，不属于数据。
                    field, separator, value = line.partition(":")
                    if field != "data":
                        continue  # event、id、retry 及未知字段均不属于正文。
                    # SSE 只去掉冒号后的一个可选空格；同时支持 data:{} 与 data: {}。
                    if separator and value.startswith(" "):
                        value = value[1:]
                    data_lines.append(value)

                # 未以空行闭合的残余帧不派发（遵循 SSE 帧边界）；无论是否留有残片，
                # 没有见到完整 [DONE] 都不能把断线误报为完成。
                raise ValueError("上游 SSE 意外结束：缺少 [DONE] 终止信号")

    @staticmethod
    def _parse_delta(data: str) -> str | None:
        """校验完整帧的 JSON，仅返回第一条候选的文本，忽略合法通知。

        错误只给固定描述，不拼入原始响应、密钥或 JSON 解析器的上下文；
        from None 也避免异常链把包含上游数据的 JSONDecodeError 暴露出去。
        """
        try:
            chunk = json.loads(data)
        except (ValueError, RecursionError):
            raise ValueError("上游 SSE 数据不是合法 JSON") from None
        if not isinstance(chunk, dict):
            raise ValueError("上游 SSE 数据结构非法：需要对象")
        if "error" in chunk:
            raise ValueError("上游 SSE 返回错误消息")
        choices = chunk.get("choices")
        if not isinstance(choices, list):
            raise ValueError("上游 SSE 数据结构非法：choices 需要数组")
        # stream_options.include_usage 会产生 choices=[] 的统计帧，不能索引 [0]。
        if not choices:
            return None

        first_content = None
        for index, choice in enumerate(choices):
            # 尽管接口只消费第一候选，也检查其他候选，避免将损坏的载荷当作成功。
            if not isinstance(choice, dict) or not isinstance(choice.get("delta"), dict):
                raise ValueError("上游 SSE 数据结构非法：choice.delta 需要对象")
            delta = choice["delta"]
            if "content" in delta:
                content = delta["content"]
                # 官方角色/结束通知允许 content 缺失或为 null，均表示没有正文；
                # 空字符串同样不会产出。其他非字符串不能被隐式转换为文本。
                if content is not None and not isinstance(content, str):
                    raise ValueError("上游 SSE 数据结构非法：content 需要字符串")
                if index == 0:
                    first_content = content
        return first_content
