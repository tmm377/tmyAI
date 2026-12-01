"""FastAPI 入口：认证 → RunControl → Agent → Store → SSE 订阅。

路由不操作模型 Task，也不自行分配事件 seq。取消返回 202 表示“已接受请求”，
只有执行器关闭模型资源并写入终态后，查询状态才变为 cancelled。
所有业务 API 需要服务端配置的身份；/health 和交互式接口文档保持公开。
"""

import os
from collections.abc import Mapping
from contextlib import asynccontextmanager
from math import isfinite
from typing import Annotated

from anyio import CancelScope
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

from .core.api_models import (
    ActiveRunsView, BatchCancelItem, BatchCancelRequest, BatchCancelView,
    CancelRequest, CancelView, CreateRunRequest, HistoryView, RunView,
)
from .core.auth import (
    Principal, TokenAuthenticator, get_principal, get_run_creator, router as auth_router,
)
from .core.agent_loop import AgentLoop
from .core.openai_adapter import OpenAIStreamingModel
from .core.run_control import CancelResult, RunControl
from .core.run_store import InMemoryRunStore, RunNotFoundError
from .core.sse import stream_with_heartbeats
from .core.streaming_model import MockStreamingModel, StreamingModel

User = Annotated[Principal, Depends(get_principal)]


def get_current_model() -> StreamingModel:
    """仅 USE_OPENAI=1 会调用真实服务；默认 Mock 不消耗外部 API 额度。"""
    if os.environ.get("USE_OPENAI") == "1":
        return OpenAIStreamingModel()
    return MockStreamingModel()


def create_app(
    *, model: StreamingModel | None = None,
    tokens: Mapping[str, Principal] | None = None,
    idle_seconds: float = 5.0,
) -> FastAPI:
    """应用工厂：测试可注入模型和身份，不必修改全局变量或依赖真实 API。

    tokens=None 读取 RUN_API_TOKENS；未配置时受保护路由返回 503，绝不默认匿名管理员。
    每个应用拥有独立 Store/控制器，避免多测试或多应用实例串用任务与权限。
    """
    # 在启动阶段拒绝错误间隔，避免响应头发出后才在无限流内部报错。
    if not isfinite(idle_seconds) or idle_seconds <= 0:
        raise ValueError("idle_seconds must be finite and positive")
    store = InMemoryRunStore()
    control = RunControl(AgentLoop(model if model is not None else get_current_model()), store)

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        try:
            yield
        finally:
            # 应用退出要等待执行器收尾；不能留后台模型请求继续消耗额度。
            with CancelScope(shield=True):
                await control.shutdown()

    app = FastAPI(title="Streaming Agent", version="0.2.0", lifespan=lifespan)
    app.state.store = store
    app.state.run_control = control
    app.state.auth = TokenAuthenticator(tokens)
    app.state.allowed_origins = ["http://localhost:3000"]
    app.include_router(auth_router)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=app.state.allowed_origins,
        allow_credentials=True,  # 浏览器 EventSource 可用 HttpOnly 会话，而非把 token 放 URL。
        allow_methods=["GET", "POST", "DELETE"],
        allow_headers=["Authorization", "Content-Type"],
    )

    @app.exception_handler(RunNotFoundError)
    async def not_found(request: Request, exc: RunNotFoundError) -> JSONResponse:
        # 未知和无权访问统一响应，不暴露 Run 是否属于其他用户。
        return JSONResponse(status_code=404, content={"detail": "Run not found"})

    def sse_response(
        run_id: str, principal: Principal, *, cancel_on_disconnect: bool, after_seq: int = 0,
    ) -> StreamingResponse:
        async def frames():
            # Run 事件与心跳分层：订阅得到 RunEvent；传输层只做编码与 5 秒空闲心跳。
            # 后台执行器持续写 Store，不会因心跳取数任务被取消而意外失去运行句柄。
            transport = stream_with_heartbeats(
                control.subscribe(run_id, after_seq), idle_seconds=idle_seconds,
            )
            try:
                async for frame in transport:
                    yield frame
            finally:
                # AnyIO 会重复投递取消，屏蔽作用域以关闭订阅和登记断开取消信号。
                with CancelScope(shield=True):
                    await transport.aclose()
                    if cancel_on_disconnect:
                        await control.cancel(run_id, principal, "客户端断开连接")

        return StreamingResponse(
            frames(), media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache, no-transform",
                "X-Accel-Buffering": "no",
            },
        )

    @app.get("/health", tags=["system"])
    async def health() -> dict[str, str]:
        """只检查 HTTP 服务存活，不保证密钥、上游网络或数据库可用。"""
        return {"status": "healthy"}

    @app.post("/run", response_model=RunView, status_code=201, tags=["runs"])
    async def create_run(body: CreateRunRequest, principal: User) -> RunView:
        """创建独立后台运行；可随后查询、订阅或取消，不依赖某条 SSE 连接存活。"""
        try:
            run = await control.start(body.prompt, principal)
        except RuntimeError:
            raise HTTPException(503, "Service is shutting down") from None
        return RunView.from_snapshot(run)

    # 固定路径必须在 /run/{run_id} 前登记，避免 active 被当成 run_id。
    @app.get("/run/active", response_model=ActiveRunsView, tags=["runs"])
    async def active_runs(principal: User) -> ActiveRunsView:
        """普通用户仅查看本人；管理员查看所有未结束运行。"""
        return ActiveRunsView(runs=[
            RunView.from_snapshot(run) for run in await control.list_active(principal)
        ])

    @app.post("/run/cancel_batch", response_model=BatchCancelView, tags=["runs"])
    async def cancel_batch(body: BatchCancelRequest, principal: User) -> BatchCancelView:
        """最多 100 项，逐项返回结果；不接受客户端 admin/ownerId 参数。

        批量 HTTP 响应为 200，单项 httpStatus 为 202/200/404；不是事务。
        重复 ID 保留输入顺序，但取消与终态写入本身幂等。
        """
        results = await control.batch_cancel(body.run_ids, principal, body.reason)
        items = []
        for result in results:
            if isinstance(result, str):
                items.append(BatchCancelItem(
                    run_id=result, outcome="not_found", http_status=404,
                ))
            else:
                items.append(BatchCancelItem(
                    run_id=result.run.run_id, status=result.run.status,
                    outcome=result.outcome,
                    http_status=202 if result.outcome == "cancel_requested" else 200,
                ))
        return BatchCancelView(results=items)

    @app.get("/run/{run_id}", response_model=RunView, tags=["runs"])
    async def get_run(run_id: str, principal: User) -> RunView:
        return RunView.from_snapshot(await control.get_run(run_id, principal))

    @app.post(
        "/run/{run_id}/cancel", response_model=CancelView, tags=["runs"],
        responses={202: {"model": CancelView, "description": "取消已接受，正在等待资源清理"}},
    )
    async def cancel_run(
        run_id: str, response: Response, principal: User,
        body: CancelRequest | None = None,
    ) -> CancelView:
        """本人/管理员可取消。202=已请求；200=原本已经结束，终态不被改写。"""
        result: CancelResult = await control.cancel(
            run_id, principal, body.reason if body else "用户主动取消",
        )
        response.status_code = 202 if result.outcome == "cancel_requested" else 200
        return CancelView(
            run_id=run_id, status=result.run.status, outcome=result.outcome,
        )

    @app.get("/run/{run_id}/history", response_model=HistoryView, tags=["runs"])
    async def history(run_id: str, principal: User) -> HistoryView:
        """返回调用时的历史快照；心跳不入库，也不出现在事件历史中。"""
        await control.get_run(run_id, principal)
        return HistoryView(run_id=run_id, events=[
            event async for event in store.get_events(run_id)
        ])

    @app.get("/run/{run_id}/events", tags=["runs"])
    async def subscribe_run(
        run_id: str, principal: User, after_seq: int = Query(default=0, ge=0),
    ) -> StreamingResponse:
        """订阅既有 Run：先回放，再实时等待；断开订阅不会取消后台运行。

        客户端重连应复用此 URL，配合 after_seq，不能重新访问 /sse 创建另一运行。
        after_seq 是业务序号，不是心跳次数；显式查询参数，不假装支持 Last-Event-ID。
        """
        run = await control.get_run(run_id, principal)
        if after_seq > run.last_seq:
            raise HTTPException(422, "after_seq exceeds current history")

        return sse_response(
            run_id, principal, cancel_on_disconnect=False, after_seq=after_seq,
        )

    @app.get("/sse", tags=["runs"])
    async def sse(
        principal: Annotated[Principal, Depends(get_run_creator)],
        prompt: str = Query(default="hello", min_length=1, max_length=32000),
    ) -> StreamingResponse:
        """兼容入口：创建并订阅新 Run，连接断开时请求取消未完成推理。

        此 GET 有创建副作用，cookie 认证额外校验来源，避免跨站偷偷发起模型请求。
        推荐新客户端使用 POST /run + GET /run/{id}/events，明确分开执行与订阅。
        正常结束或手动取消后仍保留心跳，符合既有长连接约定；前端可自行 close。
        """
        if not prompt.strip():
            raise HTTPException(422, "prompt cannot be blank")
        try:
            run = await control.start(prompt, principal)
        except RuntimeError:
            raise HTTPException(503, "Service is shutting down") from None
        return sse_response(run.run_id, principal, cancel_on_disconnect=True)

    return app


# Uvicorn 的 app.main:app 入口。模型/密钥配置在启动时读取，修改后需要重启。
app = create_app()
