"""在 backend 目录执行 python -m app，默认端口 3001。"""

import os

import uvicorn


if __name__ == "__main__":
    uvicorn.run(
        "app.main:app",
        host=os.environ.get("HOST", "127.0.0.1"),
        port=int(os.environ.get("PORT", "3001")),
        # 无限 SSE 不能阻止服务退出；宽限期后由 Uvicorn 取消活动请求。
        timeout_graceful_shutdown=5,
    )
