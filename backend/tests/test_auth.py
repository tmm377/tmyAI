"""仅在内存中挂载认证 router 与测试写接口；不加载业务应用、不访问网络。"""

from dataclasses import FrozenInstanceError
import json
import os
import traceback
import unittest
from unittest.mock import patch

import httpx
from fastapi import Depends, FastAPI

from app.core.auth import Principal, TokenAuthenticator, get_principal, get_run_creator, router


ALICE_TOKEN = "unit-alice-secret"
ADMIN_TOKEN = "unit-admin-secret"
TOKENS = {
    ALICE_TOKEN: Principal("alice"),
    ADMIN_TOKEN: Principal("operator", True),
}


def make_app(tokens=TOKENS, *, attach_auth=True, origins=None):
    app = FastAPI()
    if attach_auth:
        app.state.auth = TokenAuthenticator(tokens)
    if origins is not None:
        app.state.allowed_origins = origins
    app.include_router(router)

    @app.api_route("/write", methods=["POST", "PUT", "PATCH", "DELETE"])
    async def write(principal: Principal = Depends(get_principal)):
        return {"userId": principal.user_id, "isAdmin": principal.is_admin}

    @app.get("/sse-like")
    async def create_run(principal: Principal = Depends(get_run_creator)):
        return {"userId": principal.user_id, "isAdmin": principal.is_admin}

    return app


def client_for(app):
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    )


class ConfigurationTests(unittest.TestCase):
    def test_principal_is_frozen_and_non_admin_by_default(self):
        identity = Principal("alice")
        self.assertFalse(identity.is_admin)
        with self.assertRaises(FrozenInstanceError):
            identity.is_admin = True

    def test_environment_configuration_and_default_role(self):
        value = json.dumps({
            ALICE_TOKEN: {"user_id": "alice"},
            ADMIN_TOKEN: {"user_id": "operator", "is_admin": True},
        })
        with patch.dict(os.environ, {"RUN_API_TOKENS": value}):
            auth = TokenAuthenticator()
        self.assertEqual(auth.authenticate(ALICE_TOKEN), Principal("alice"))
        self.assertEqual(auth.authenticate(ADMIN_TOKEN), Principal("operator", True))
        self.assertNotIn(ALICE_TOKEN, repr(auth))
        self.assertNotIn(ALICE_TOKEN, repr(vars(auth)))

    def test_configuration_is_a_snapshot(self):
        mapping = {ALICE_TOKEN: Principal("alice")}
        auth = TokenAuthenticator(mapping)
        mapping[ALICE_TOKEN] = Principal("forged", True)
        self.assertEqual(auth.authenticate(ALICE_TOKEN), Principal("alice"))

    def test_strict_json_rejects_invalid_configuration_without_secret_output(self):
        bad = [
            "", "not json", "null", "[]", "true", "42",
            '{"unit-alice-secret":',
            json.dumps({ALICE_TOKEN: None}),
            json.dumps({ALICE_TOKEN: []}),
            json.dumps({ALICE_TOKEN: {}}),
            json.dumps({ALICE_TOKEN: {"user_id": ""}}),
            json.dumps({ALICE_TOKEN: {"user_id": " alice "}}),
            json.dumps({ALICE_TOKEN: {"user_id": "alice\n"}}),
            json.dumps({ALICE_TOKEN: {"user_id": 1}}),
            json.dumps({ALICE_TOKEN: {"user_id": "alice", "is_admin": "false"}}),
            json.dumps({ALICE_TOKEN: {"user_id": "alice", "is_admin": 1}}),
            json.dumps({ALICE_TOKEN: {"user_id": "alice", "is_admin": None}}),
            json.dumps({ALICE_TOKEN: {"user_id": "alice", "admin": True}}),
            json.dumps({"": {"user_id": "alice"}}),
            json.dumps({"token with space": {"user_id": "alice"}}),
            json.dumps({"token;cookie": {"user_id": "alice"}}),
            '{"unit-alice-secret":{"user_id":"alice"},"unit-alice-secret":{"user_id":"admin"}}',
            '{"unit-alice-secret":{"user_id":"alice","is_admin":false,"is_admin":true}}',
        ]
        for value in bad:
            with self.subTest(value=value), patch.dict(os.environ, {"RUN_API_TOKENS": value}):
                try:
                    TokenAuthenticator()
                except ValueError as error:
                    rendered = "".join(traceback.format_exception(error))
                    self.assertNotIn(ALICE_TOKEN, rendered)
                    self.assertEqual(str(error), "Invalid server authentication configuration")
                else:
                    self.fail("invalid configuration accepted")

    def test_explicit_mapping_is_strict(self):
        for value in [[], {1: Principal("alice")}, {"": Principal("alice")},
                      {ALICE_TOKEN: {"user_id": "alice"}},
                      {ALICE_TOKEN: Principal("alice", 1)},
                      {ALICE_TOKEN: Principal(12)},
                      {ALICE_TOKEN: Principal(" ")}]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                TokenAuthenticator(value)


class AuthenticationTests(unittest.IsolatedAsyncioTestCase):
    async def test_missing_configuration_and_missing_state_return_503(self):
        with patch.dict(os.environ, {}, clear=True):
            apps = [make_app({}), make_app(None), make_app(attach_auth=False)]
        for app in apps:
            async with client_for(app) as client:
                for path, method in [("/auth/me", "GET"), ("/auth/session", "POST"),
                                     ("/auth/session", "DELETE")]:
                    for headers in [{}, {"Authorization": "Bearer invalid"}]:
                        response = await client.request(method, path, headers=headers)
                        self.assertEqual(response.status_code, 503)

    async def test_explicit_empty_mapping_does_not_fall_back_to_environment(self):
        with patch.dict(os.environ, {"RUN_API_TOKENS": json.dumps({
            ALICE_TOKEN: {"user_id": "alice"}
        })}):
            async with client_for(make_app({})) as client:
                response = await client.get("/auth/me", headers={"Authorization": f"Bearer {ALICE_TOKEN}"})
        self.assertEqual(response.status_code, 503)

    async def test_missing_invalid_and_ambiguous_bearer_are_401(self):
        async with client_for(make_app()) as client:
            for header in [None, "", "Basic abc", "Bearer", "Bearer ", "Bearer unknown",
                           f"Bearer {ALICE_TOKEN} extra", f"Bearer\t{ALICE_TOKEN}"]:
                with self.subTest(header=header):
                    headers = {} if header is None else {"Authorization": header}
                    response = await client.get("/auth/me", headers=headers)
                    self.assertEqual(response.status_code, 401)
                    self.assertEqual(response.headers["www-authenticate"], "Bearer")
                    self.assertNotIn(ALICE_TOKEN, response.text)
            response = await client.get("/auth/me", headers=[
                ("Authorization", f"Bearer {ALICE_TOKEN}"),
                ("Authorization", f"Bearer {ADMIN_TOKEN}"),
            ])
            self.assertEqual(response.status_code, 401)

    async def test_roles_are_server_controlled_not_client_claims(self):
        async with client_for(make_app()) as client:
            response = await client.post(
                "/write?userId=admin&isAdmin=true",
                headers={"Authorization": f"bEaReR {ALICE_TOKEN}", "X-User": "admin", "X-Admin": "true"},
                json={"user_id": "admin", "is_admin": True},
            )
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json(), {"userId": "alice", "isAdmin": False})
            response = await client.get("/auth/me", headers={"X-User": "admin", "X-Admin": "true"})
            self.assertEqual(response.status_code, 401)
            response = await client.get("/auth/me", headers={"Authorization": f"Bearer {ADMIN_TOKEN}"})
            self.assertEqual(response.json(), {"userId": "operator", "isAdmin": True})

    async def test_session_cookie_flags_and_identity(self):
        with patch.dict(os.environ, {"RUN_COOKIE_SECURE": "0"}):
            async with client_for(make_app()) as client:
                response = await client.post("/auth/session", headers={"Authorization": f"Bearer {ALICE_TOKEN}"})
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json(), {"userId": "alice", "isAdmin": False})
                cookie = response.headers["set-cookie"].lower()
                for flag in ["run_session=", "httponly", "samesite=lax", "path=/"]:
                    self.assertIn(flag, cookie)
                self.assertNotIn("secure", cookie)
                self.assertNotIn(ALICE_TOKEN, response.text)
                self.assertEqual(response.headers["cache-control"], "no-store")
                response = await client.get("/auth/me")
                self.assertEqual(response.json(), {"userId": "alice", "isAdmin": False})
                # 现有 cookie 不能用于创建会话，必须提交 header。
                response = await client.post("/auth/session", headers={"Origin": "http://testserver"})
                self.assertEqual(response.status_code, 401)

    async def test_secure_cookie_only_for_exact_environment_one(self):
        for value, secure in [("1", True), ("0", False), ("true", False)]:
            with self.subTest(value=value), patch.dict(os.environ, {"RUN_COOKIE_SECURE": value}):
                async with client_for(make_app()) as client:
                    response = await client.post("/auth/session", headers={"Authorization": f"Bearer {ALICE_TOKEN}"})
                    self.assertEqual("; secure" in response.headers["set-cookie"].lower(), secure)

    async def test_invalid_explicit_header_never_falls_back_to_cookie(self):
        async with client_for(make_app()) as client:
            client.cookies.set("run_session", ALICE_TOKEN)
            for header in ["", "Basic abc", "Bearer invalid"]:
                response = await client.get("/auth/me", headers={"Authorization": header})
                self.assertEqual(response.status_code, 401)
            # 显式 header 的合法身份也优先于 cookie。
            response = await client.get("/auth/me", headers={"Authorization": f"Bearer {ADMIN_TOKEN}"})
            self.assertEqual(response.json()["userId"], "operator")

    async def test_invalid_cookie_is_401(self):
        async with client_for(make_app()) as client:
            client.cookies.set("run_session", "invalid")
            response = await client.get("/auth/me")
            self.assertEqual(response.status_code, 401)

    async def test_cookie_write_csrf_rejects_missing_hostile_and_malformed_origin(self):
        async with client_for(make_app()) as client:
            client.cookies.set("run_session", ALICE_TOKEN)
            for headers in [{}, {"Origin": "http://evil.example"}, {"Origin": "null"},
                            {"Origin": "http://localhost:3000.evil.example"},
                            {"Origin": "http://testserver.evil.example"},
                            {"Origin": "http://testserver/forged"},
                            {"Origin": "http://testserver:bad"},
                            {"Origin": "http://user@testserver"},
                            {"Origin": "https://testserver"},
                            {"Origin": "http://testserver:123"},
                            {"Referer": "http://evil.example/page"},
                            {"Origin": "null", "Referer": "http://testserver/page"}]:
                for method in ["POST", "PUT", "PATCH", "DELETE"]:
                    with self.subTest(headers=headers, method=method):
                        response = await client.request(method, "/write", headers=headers)
                        self.assertEqual(response.status_code, 403)
            response = await client.post("/write", headers=[
                ("Origin", "http://testserver"), ("Origin", "http://evil.example")
            ])
            self.assertEqual(response.status_code, 403)

    async def test_cookie_write_allows_same_origin_development_and_referer(self):
        async with client_for(make_app()) as client:
            client.cookies.set("run_session", ALICE_TOKEN)
            for headers in [{"Origin": "http://testserver"}, {"Origin": "http://testserver:80"},
                            {"Origin": "http://localhost:3000"},
                            {"Referer": "http://testserver/page?foo=1"},
                            {"Referer": "http://localhost:3000/page"}]:
                for method in ["POST", "PUT", "PATCH", "DELETE"]:
                    response = await client.request(method, "/write", headers=headers)
                    self.assertEqual(response.status_code, 200, response.text)

    async def test_same_origin_works_with_asgi_root_path(self):
        app = make_app()
        transport = httpx.ASGITransport(app=app, root_path="/api")
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            client.cookies.set("run_session", ALICE_TOKEN)
            response = await client.post("/write", headers={"Origin": "http://testserver"})
            self.assertEqual(response.status_code, 200)

    async def test_configured_origin_list_replaces_development_default(self):
        for origins in [["https://frontend.example"], []]:
            async with client_for(make_app(origins=origins)) as client:
                client.cookies.set("run_session", ALICE_TOKEN)
                response = await client.post("/write", headers={"Origin": "http://localhost:3000"})
                self.assertEqual(response.status_code, 403)
                response = await client.post("/write", headers={"Origin": "http://testserver"})
                self.assertEqual(response.status_code, 200)
                response = await client.post("/write", headers={"Origin": "https://frontend.example"})
                self.assertEqual(response.status_code, 200 if origins else 403)

    async def test_bearer_write_is_not_subject_to_cookie_csrf(self):
        async with client_for(make_app()) as client:
            client.cookies.set("run_session", "invalid")
            for origin in [None, "http://evil.example", "null"]:
                headers = {"Authorization": f"Bearer {ALICE_TOKEN}"}
                if origin:
                    headers["Origin"] = origin
                response = await client.post("/write", headers=headers)
                self.assertEqual(response.status_code, 200)

    async def test_delete_requires_cookie_csrf_and_clears_cookie(self):
        with patch.dict(os.environ, {"RUN_COOKIE_SECURE": "0"}):
            async with client_for(make_app()) as client:
                await client.post("/auth/session", headers={"Authorization": f"Bearer {ALICE_TOKEN}"})
                response = await client.delete("/auth/session")
                self.assertEqual(response.status_code, 403)
                self.assertNotIn("set-cookie", response.headers)
                response = await client.delete("/auth/session", headers={"Origin": "http://testserver"})
                self.assertEqual(response.status_code, 200)
                self.assertIn("Max-Age=0", response.headers["set-cookie"])
                self.assertIn("Path=/", response.headers["set-cookie"])
                self.assertNotIn(ALICE_TOKEN, response.text)
                response = await client.get("/auth/me")
                self.assertEqual(response.status_code, 401)
                # 清 cookie 不会撤销静态服务端 token。
                response = await client.get("/auth/me", headers={"Authorization": f"Bearer {ALICE_TOKEN}"})
                self.assertEqual(response.status_code, 200)

    async def test_cookie_get_run_creation_requires_trusted_source(self):
        async with client_for(make_app()) as client:
            client.cookies.set("run_session", ALICE_TOKEN)
            for headers in [{}, {"Origin": "http://evil.example"}]:
                response = await client.get("/sse-like", headers=headers)
                self.assertEqual(response.status_code, 403)
            for headers in [{"Origin": "http://testserver"},
                            {"Origin": "http://localhost:3000"},
                            {"Referer": "http://testserver/page"}]:
                response = await client.get("/sse-like", headers=headers)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()["userId"], "alice")
            # 普通只读 GET 不受创建运行专用策略影响。
            response = await client.get("/auth/me")
            self.assertEqual(response.status_code, 200)

    async def test_bearer_get_run_creation_does_not_require_source(self):
        async with client_for(make_app()) as client:
            for extra in [{}, {"Origin": "http://evil.example"}]:
                response = await client.get("/sse-like", headers={
                    "Authorization": f"Bearer {ALICE_TOKEN}", **extra,
                })
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json(), {"userId": "alice", "isAdmin": False})

    async def test_bearer_logout_does_not_require_origin(self):
        async with client_for(make_app()) as client:
            response = await client.delete("/auth/session", headers={"Authorization": f"Bearer {ALICE_TOKEN}"})
            self.assertEqual(response.status_code, 200)
            self.assertIn("Max-Age=0", response.headers["set-cookie"])


if __name__ == "__main__":
    unittest.main()
