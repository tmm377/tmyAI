"""在 backend 目录执行 python -m app，默认端口 3001。"""

import os

import uvicorn


# 仅 python -m app 时启动服务器；其他模块 import app 不会重复启动服务。
if __name__ == "__main__":
    uvicorn.run(
        "app.main:app",  # 导入 app.main 模块，找到其中名为 app 的 FastAPI 对象。
        host=os.environ.get("HOST", "127.0.0.1"),  # 默认仅监听本机。
        port=int(os.environ.get("PORT", "3001")),  # 环境变量是字符串，需转成整数。
        # 无限 SSE 不能阻止服务退出；宽限期后由 Uvicorn 取消活动请求。
        timeout_graceful_shutdown=5,
    )
