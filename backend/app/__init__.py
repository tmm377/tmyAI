"""Streaming Agent 后端包。

本层只保留 main（FastAPI 入口）、__main__（命令行启动）及包说明；
其余业务模块统一放在 core 子包，不改变启动命令 python -m app。
建议阅读顺序：
main → core.auth（身份和权限来源）→
core.run_control（固定执行任务与取消）→
core.run_store（统一状态及历史订阅）→
core.agent_loop（单轮业务编排）→
core.streaming_model / core.openai_adapter（模型）→
core.run_event（业务协议）→
core.sse（传输与 5 秒空闲心跳）。
取消由控制器统一收尾，历史先存储再发送；HTTP 连接不充当模型任务句柄。
__main__ 负责启动服务器；本文件仅标识 Python 包，没有启动逻辑。
"""
