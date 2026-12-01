"""独立的、同进程的静态令牌认证；不是生产级用户/登录系统。

集成：在应用启动时设置 ``app.state.auth = TokenAuthenticator()``，再
``app.include_router(router)``；受保护业务路由使用 ``Depends(get_principal)``。
可用 ``app.state.allowed_origins = ["http://localhost:3000"]`` 配置 cookie 写请求
的额外可信源；当前请求同源始终允许。未配置时仅额外允许上述本地开发源。

安全边界：身份和管理员权限只取自服务端配置，绝不相信 X-User、X-Admin、
请求体等客户端自报角色。令牌等同密码，必须由服务端安全分发；生产部署还需要
TLS、可信 Host/代理配置、限流、过期/轮换/撤销机制及真正的用户系统。本模块不
输出明文密钥，不把令牌放进响应 JSON、异常消息或对象 repr；仅创建会话时按协议
通过 Set-Cookie 下发凭证，部署方也必须避免记录 Authorization/Cookie 头。
"""

from collections.abc import Mapping
from dataclasses import dataclass
import hashlib
import json
import os
import re
from types import MappingProxyType
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.security import APIKeyCookie, HTTPAuthorizationCredentials, HTTPBearer


@dataclass(frozen=True)
class Principal:
    """不可变的服务端身份；is_admin 默认关闭，不能从请求输入构造。"""

    user_id: str
    is_admin: bool = False


# RFC 6750 b64token 字符集，也避免 cookie 值包含分隔符、引号或控制字符。
_TOKEN = re.compile(r"[A-Za-z0-9._~+/\-]+=*", re.ASCII)
_CONFIG_ERROR = "Invalid server authentication configuration"
_COOKIE = "run_session"


def _valid_token(value: object) -> bool:
    return isinstance(value, str) and _TOKEN.fullmatch(value) is not None


def _valid_principal(value: object) -> bool:
    return (
        isinstance(value, Principal)
        and isinstance(value.user_id, str)
        and bool(value.user_id.strip())
        and value.user_id == value.user_id.strip()
        and not any(ord(char) < 32 or ord(char) == 127 for char in value.user_id)
        and type(value.is_admin) is bool
    )


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """JSON 重复键不能悄悄覆盖身份/权限（包括顶层重复 token）。"""
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(_CONFIG_ERROR)
        result[key] = value
    return result


class TokenAuthenticator:
    """服务端令牌快照。None 才读取环境；显式空映射禁止环境配置回退。

    RUN_API_TOKENS 示例结构：{"<secret>": {"user_id": "alice", "is_admin": false}}。
    user_id 必填，is_admin 可省略且默认为 False；拒绝额外字段、重复 JSON 键、
    非布尔角色和非法身份。无环境变量/空映射表示未配置，而不是匿名管理员。
    配置有误在启动构造时抛通用 ValueError，调用方不得把原始配置记入日志。
    """

    def __init__(self, tokens: Mapping[str, Principal] | None = None):
        if tokens is None:
            raw = os.environ.get("RUN_API_TOKENS")
            if raw is None:
                tokens = {}
            else:
                try:
                    parsed = json.loads(raw, object_pairs_hook=_unique_object)
                    if not isinstance(parsed, dict):
                        raise ValueError(_CONFIG_ERROR)
                    configured: dict[str, Principal] = {}
                    for token, record in parsed.items():
                        if (
                            not isinstance(record, dict)
                            or "user_id" not in record
                            or not set(record).issubset({"user_id", "is_admin"})
                        ):
                            raise ValueError(_CONFIG_ERROR)
                        configured[token] = Principal(
                            record["user_id"], record.get("is_admin", False)
                        )
                    tokens = configured
                except (ValueError, TypeError, RecursionError):
                    # JSONDecodeError 本身可能包含原始配置；禁止异常链泄漏。
                    raise ValueError(_CONFIG_ERROR) from None
        if not isinstance(tokens, Mapping):
            raise ValueError(_CONFIG_ERROR)
        digests: dict[bytes, Principal] = {}
        for token, principal in tokens.items():
            if not _valid_token(token) or not _valid_principal(principal):
                raise ValueError(_CONFIG_ERROR)
            # 保存摘要，不保留令牌原文；复制输入映射，避免外部修改悄然提升权限。
            digests[hashlib.sha256(token.encode("ascii")).digest()] = principal
        self._principals = MappingProxyType(digests)

    def require_configured(self) -> None:
        if not self._principals:
            raise HTTPException(503, "Authentication is not configured")

    def authenticate(self, token: str | None) -> Principal:
        self.require_configured()
        if _valid_token(token):
            principal = self._principals.get(hashlib.sha256(token.encode("ascii")).digest())
            if principal is not None:
                return principal
        raise _unauthorized()


def _unauthorized() -> HTTPException:
    return HTTPException(401, "Invalid or missing credentials", headers={"WWW-Authenticate": "Bearer"})


def _authenticator(request: Request) -> TokenAuthenticator:
    auth = getattr(request.app.state, "auth", None)
    if not isinstance(auth, TokenAuthenticator):
        raise HTTPException(503, "Authentication is not configured")
    auth.require_configured()
    return auth


def _bearer(request: Request) -> str:
    # 重复 header 或显式错误 header 必须失败，绝不降级到 cookie。
    values = request.headers.getlist("authorization")
    if len(values) != 1:
        raise _unauthorized()
    match = re.fullmatch(r"Bearer +([A-Za-z0-9._~+/\-]+=*)", values[0], re.IGNORECASE)
    if match is None:
        raise _unauthorized()
    return match.group(1)


def _origin(value: str, *, referer: bool = False) -> tuple[str, str, int] | None:
    """比较完整 origin，而非危险的字符串前缀；默认端口按浏览器语义归一化。"""
    try:
        if not value or any(char.isspace() or ord(char) < 32 for char in value):
            return None
        parsed = urlsplit(value)
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or (not referer and (parsed.path or parsed.query or parsed.fragment))
        ):
            return None
        port = parsed.port
        return parsed.scheme, parsed.hostname.lower(), port if port is not None else (443 if parsed.scheme == "https" else 80)
    except ValueError:
        return None


def _check_cookie_csrf(request: Request, *, force: bool = False) -> None:
    # 普通 GET 必须保持无副作用；遗留 GET 创建运行接口须 force=True。
    # 包括 DELETE 在内的写操作不能只依赖 SameSite；同站跨源、浏览器兼容性及
    # 丢失来源头均需考虑。Bearer 不走此分支。
    if request.method == "GET" and not force:
        return
    origins = request.headers.getlist("origin")
    referers = request.headers.getlist("referer")
    if origins:
        source = _origin(origins[0]) if len(origins) == 1 else None
    else:
        source = _origin(referers[0], referer=True) if len(referers) == 1 else None
    # base_url 可能含 ASGI root_path；比较源时必须去掉挂载路径。
    allowed = {_origin(str(request.base_url.replace(path="", query="", fragment="")))}
    configured = getattr(request.app.state, "allowed_origins", ["http://localhost:3000"])
    if isinstance(configured, (list, tuple)):
        allowed.update(_origin(item) for item in configured if isinstance(item, str))
    # 无效/缺失 Origin 不能靠 Referer 回退；两者都没有时严格拒绝，防止 CSRF。
    if source is None or source not in allowed:
        raise HTTPException(403, "Cookie request origin is not allowed")


# 该依赖让 /docs 出现 Bearer Authorize 入口；真正认证仍由下方严格解析完成，
# 不把 HTTPBearer 解析出的文本直接当身份，也不因此放松重复头/坏头的检查。
_bearer_schema = HTTPBearer(auto_error=False, scheme_name="RunBearer")
_cookie_schema = APIKeyCookie(name=_COOKIE, auto_error=False, scheme_name="RunSession")


async def get_principal(
    request: Request,
    _documented_bearer: HTTPAuthorizationCredentials | None = Depends(_bearer_schema),
    _documented_cookie: str | None = Depends(_cookie_schema),
) -> Principal:
    """认证依赖：header 优先；cookie 仅在完全没有 Authorization 时启用。"""
    auth = _authenticator(request)
    if "authorization" in request.headers:
        return auth.authenticate(_bearer(request))
    principal = auth.authenticate(request.cookies.get(_COOKIE))
    _check_cookie_csrf(request)
    return principal


async def get_run_creator(
    request: Request,
    _documented_bearer: HTTPAuthorizationCredentials | None = Depends(_bearer_schema),
    _documented_cookie: str | None = Depends(_cookie_schema),
) -> Principal:
    """创建运行专用依赖：兼容 GET /sse 的写副作用也必须防护 cookie CSRF。

    只读 GET 查询仍使用 get_principal；任何创建运行的兼容 GET 则使用本依赖，
    防止跨站页面通过链接、图片或 EventSource 触发消耗资源的运行。
    """
    principal = await get_principal(request)
    if "authorization" not in request.headers:
        _check_cookie_csrf(request, force=True)
    return principal


router = APIRouter(prefix="/auth", tags=["auth"])


def _identity(principal: Principal) -> dict[str, str | bool]:
    return {"userId": principal.user_id, "isAdmin": principal.is_admin}


@router.post("/session")
async def create_session(
    request: Request, response: Response,
    _documented_bearer: HTTPAuthorizationCredentials | None = Depends(_bearer_schema),
) -> dict[str, str | bool]:
    # 登录只能显式提交 Bearer，避免现有 cookie 被当作登录凭证/会话固定回退。
    auth = _authenticator(request)
    token = _bearer(request)
    principal = auth.authenticate(token)
    response.set_cookie(
        _COOKIE, token, httponly=True, samesite="lax", path="/",
        secure=os.environ.get("RUN_COOKIE_SECURE") == "1",
    )
    response.headers["Cache-Control"] = "no-store"
    return _identity(principal)


@router.delete("/session")
async def delete_session(
    response: Response, principal: Principal = Depends(get_principal)
) -> dict[str, str | bool]:
    # 先校验认证和 cookie CSRF，再清理 cookie；这不是服务端令牌撤销。
    response.delete_cookie(
        _COOKIE, path="/", httponly=True, samesite="lax",
        secure=os.environ.get("RUN_COOKIE_SECURE") == "1",
    )
    response.headers["Cache-Control"] = "no-store"
    return _identity(principal)


@router.get("/me")
async def get_me(
    response: Response, principal: Principal = Depends(get_principal)
) -> dict[str, str | bool]:
    response.headers["Cache-Control"] = "no-store"
    return _identity(principal)
