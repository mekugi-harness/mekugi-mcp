"""MCP wire contracts, Google authorization and Gemini-compatible discovery."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

import httpx2 as httpx
import pytest
from fastmcp import Client, FastMCP

from mekugi_mcp import auth, server
from mekugi_mcp.auth import build_google_auth_provider, enforce_allowed_email, parse_allowed_emails
from mekugi_mcp.schema_sanitizer import (
    FORBIDDEN_SCHEMA_KEYS,
    GeminiSchemaSanitizerMiddleware,
    sanitize_gemini_schema,
)
from mekugi_mcp.server import create_mcp_server


@pytest.fixture
def bridge(monkeypatch: pytest.MonkeyPatch) -> list[httpx.Request]:
    monkeypatch.setenv("AUTH_DISABLED", "true")
    monkeypatch.setenv("MEKUGI_TURN_BRIDGE_URL", "http://bridge.test")
    monkeypatch.setenv("MEKUGI_TURN_BRIDGE_TOKEN", uuid4().hex)
    return []


def transport(requests: list[httpx.Request], *, status: int = 200) -> httpx.MockTransport:
    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.url.host == "bridge.test"
        assert (
            request.headers["Authorization"] == "Bearer " + os.environ["MEKUGI_TURN_BRIDGE_TOKEN"]
        )
        if request.url.path == "/tool-specs":
            return httpx.Response(
                200,
                json={
                    "tools": [
                        {
                            "name": name,
                            "description": f"From Mekugi: {name}",
                            "inputSchema": {
                                "type": "object",
                                "additionalProperties": False,
                                "properties": {"native": {"type": "string", "const": "example"}},
                            },
                        }
                        for name in ("wait", "exec")
                    ]
                },
            )
        if request.url.path == "/health":
            return httpx.Response(status, json={"status": "ok"})
        assert request.method == "POST"
        assert UUID(request.headers["Idempotency-Key"])
        if status == 410:
            return httpx.Response(status, text="Turn interrupted.")
        if status != 200:
            return httpx.Response(status, text="Private failure")
        return httpx.Response(
            status,
            json={
                "text": f"native{request.url.path}",
                "success": request.url.path != "/wait",
                "yielded": None,
            },
        )

    return httpx.MockTransport(handle)


def test_sanitize_gemini_schema_strips_forbidden_keys() -> None:
    raw = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "additionalProperties": False,
        "$defs": {"Foo": {"type": "string"}},
        "properties": {
            "count": {"type": "integer", "maximum": 10**15, "exclusiveMinimum": 0},
            "opt": {"anyOf": [{"type": "string"}, {"type": "null"}], "const": "x"},
        },
    }
    cleaned = sanitize_gemini_schema(raw)
    for forbidden in FORBIDDEN_SCHEMA_KEYS:
        assert forbidden not in cleaned
    assert cleaned["properties"]["count"]["maximum"] == 2_147_483_647
    assert "exclusiveMinimum" not in cleaned["properties"]["count"]
    assert cleaned["properties"]["opt"]["type"] == "string"
    assert "const" not in cleaned["properties"]["opt"]


@pytest.mark.parametrize("keyword", ["patternProperties", "dependentSchemas", "dependencies"])
def test_sanitize_gemini_schema_only_sanitizes_subschemas_in_named_maps(keyword: str) -> None:
    schema = {keyword: {"const": {"type": "string", "const": "x"}}}

    assert sanitize_gemini_schema(schema) == {keyword: {"const": {"type": "string"}}}


def test_sanitize_gemini_schema_preserves_object_literals() -> None:
    value = {"const": "x", "maximum": 10**15}
    schema = {
        "type": "object",
        "default": value,
        "examples": [value],
        "enum": [value],
        "dependentRequired": {"const": ["maximum"]},
    }

    cleaned = sanitize_gemini_schema(schema)
    assert cleaned["default"] == {"const": "x", "maximum": 10**15}
    assert cleaned["examples"] == cleaned["enum"] == [value]
    assert cleaned["dependentRequired"] == {"const": ["maximum"]}


@pytest.mark.asyncio
async def test_list_tools_preserves_parameter_names_matching_schema_keywords() -> None:
    mcp = FastMCP("test", middleware=[GeminiSchemaSanitizerMiddleware()])

    @mcp.tool()
    def describe(const: str, definitions: int | None) -> str:
        return f"{const} {definitions}"

    async with Client(mcp) as client:
        (tool,) = await client.list_tools()

    schema = tool.input_schema
    assert set(schema["required"]) == {"const", "definitions"}
    assert schema["properties"]["const"]["type"] == "string"
    assert schema["properties"]["definitions"]["type"] == "integer"


async def test_mcp_list_tools_gemini_safe_and_no_gate(bridge) -> None:
    mcp = create_mcp_server(transport=transport(bridge))
    async with Client(mcp) as client:
        tools = await client.list_tools()

    assert {t.name for t in tools} == {"exec", "wait"}
    for tool in tools:
        assert tool.description == f"From Mekugi: {tool.name}"
        assert tool.input_schema == {"type": "object", "properties": {"native": {"type": "string"}}}
        assert tool.annotations.read_only_hint is True
        assert tool.annotations.destructive_hint is False
        assert tool.annotations.open_world_hint is False


def test_google_auth_provider_construction(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AUTH_DISABLED", raising=False)
    monkeypatch.delenv("ALLOWED_EMAILS", raising=False)
    monkeypatch.delenv("ALLOW_ALL_GOOGLE_USERS", raising=False)
    monkeypatch.setenv("GOOGLE_CLIENT_ID", "test-id.apps.googleusercontent.com")
    monkeypatch.setenv("GOOGLE_CLIENT_SECRET", "test-secret")
    monkeypatch.setenv("BASE_URL", "https://mcp.example.com")
    monkeypatch.setenv("JWT_SIGNING_KEY", "super-secret-signing-key-32-bytes")
    monkeypatch.setenv("OAUTH_STORAGE_DIR", str(tmp_path / "oauth"))

    with pytest.raises(RuntimeError, match="ALLOWED_EMAILS"):
        build_google_auth_provider()

    monkeypatch.setenv("ALLOWED_EMAILS", "Alice@Example.com, bob@example.com ")
    provider = build_google_auth_provider()
    assert provider is not None
    assert (tmp_path / "oauth").exists()
    assert parse_allowed_emails("Alice@Example.com, bob@example.com ") == frozenset(
        {"alice@example.com", "bob@example.com"}
    )
    with pytest.raises(PermissionError, match="ALLOWED_EMAILS"):
        enforce_allowed_email(frozenset(), auth_enabled=True)
    assert os.environ["BASE_URL"] == "https://mcp.example.com"


@pytest.mark.asyncio
async def test_mcp_http_oauth_discovery_protection_and_callback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bridge
) -> None:
    monkeypatch.delenv("AUTH_DISABLED", raising=False)
    monkeypatch.delenv("ALLOW_ALL_GOOGLE_USERS", raising=False)
    monkeypatch.setenv("GOOGLE_CLIENT_ID", "test-id.apps.googleusercontent.com")
    monkeypatch.setenv("GOOGLE_CLIENT_SECRET", "test-secret")
    monkeypatch.setenv("BASE_URL", "https://mcp.example.com")
    monkeypatch.setenv("JWT_SIGNING_KEY", "super-secret-signing-key-32-bytes")
    monkeypatch.setenv("ALLOWED_EMAILS", "alice@example.com")
    monkeypatch.setenv("OAUTH_STORAGE_DIR", str(tmp_path / "oauth"))

    mcp = create_mcp_server(transport=transport(bridge, status=503))
    app = mcp.http_app(path="/mcp")
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="https://mcp.example.com",
        ) as client,
    ):
        health = await client.get("/health")
        assert health.status_code == 503
        assert health.json()["status"] == "degraded"

        discovery = await client.get("/.well-known/oauth-authorization-server")
        assert discovery.status_code == 200
        meta = discovery.json()
        assert meta["issuer"].rstrip("/") == "https://mcp.example.com"
        assert "authorization_endpoint" in meta
        assert "token_endpoint" in meta

        unauth_mcp = await client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "ping"})
        assert unauth_mcp.status_code == 401

        callback = await client.get("/auth/callback")
        assert callback.status_code == 400
        assert "missing" in callback.text.lower() or "code" in callback.text.lower()


async def test_invalid_catalog_does_not_register_routes(bridge) -> None:
    def invalid(request: httpx.Request) -> httpx.Response:
        data = transport(bridge).handle_request(request).json()
        data["tools"][0]["name"] = "health"
        return httpx.Response(200, json=data)

    mcp = create_mcp_server(transport=httpx.MockTransport(invalid))
    app = mcp.http_app(path="/mcp")
    with pytest.raises(RuntimeError, match="Unexpected Mekugi"):
        async with app.router.lifespan_context(app):
            pytest.fail("Untrusted route registered")


async def test_turn_actions_are_native_and_preserve_errors(bridge) -> None:
    mcp = create_mcp_server(transport=transport(bridge))
    async with Client(mcp) as client:
        ids = set()
        for name, args in (
            ("exec", {"code": 'text(await tools.wait_for({after:"5m"}))'}),
            ("wait", {"cell_id": "1.signature", "ticket": uuid4().hex}),
        ):
            reply = await client.call_tool(name, args, raise_on_error=False)
            assert reply.content[0].text == f"native/{name}"
            assert reply.is_error == (name == "wait")
            call = bridge[-1]
            assert call.url.path == f"/{name}" and json.loads(call.content) == args
            ids.add(call.headers["Idempotency-Key"])
        assert len(ids) == 2


@pytest.mark.parametrize(
    "status, message", [(410, "Turn interrupted"), (401, "unavailable"), (502, "unavailable")]
)
async def test_bridge_failure_never_retries_or_exposes_internals(bridge, status, message) -> None:
    mcp = create_mcp_server(transport=transport(bridge, status=status))
    async with Client(mcp) as client:
        error = await client.call_tool("exec", {"code": "text(1)"}, raise_on_error=False)
        assert error.is_error and message in error.content[0].text
        assert "Private failure" not in error.content[0].text
    assert [r.url.path for r in bridge] == ["/tool-specs", "/exec"]


async def test_wall_timeout_cancels_pending_hop(bridge, monkeypatch) -> None:
    monkeypatch.setattr(server, "CALL_TIMEOUT", 0.025)
    stub = transport(bridge)
    cancelled = asyncio.Event()

    async def slow(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/exec":
            try:
                await asyncio.sleep(1)
            finally:
                cancelled.set()
        return await stub.handle_async_request(request)

    async with Client(create_mcp_server(transport=httpx.MockTransport(slow))) as client:
        error = await client.call_tool("exec", {"code": "text(1)"}, raise_on_error=False)
        assert error.is_error and "unavailable" in error.content[0].text
        assert cancelled.is_set()


async def test_account_check_precedes_native_call(bridge, monkeypatch) -> None:
    monkeypatch.setenv("ALLOWED_EMAILS", "Alice@example.com")
    monkeypatch.setattr(server, "build_google_auth_provider", lambda: object())
    token = SimpleNamespace(claims={"email": "mallory@example.com"})
    monkeypatch.setattr(auth, "get_access_token", lambda: token)
    async with Client(create_mcp_server(transport=transport(bridge))) as client:
        error = await client.call_tool("exec", {}, raise_on_error=False)
        assert error.is_error and "not authorized" in error.content[0].text
        assert [r.url.path for r in bridge] == ["/tool-specs"]
        token.claims["email"] = "alice@example.com"
        assert not (await client.call_tool("exec", {})).is_error


async def test_streamable_http_retry_identity(bridge) -> None:
    mcp = create_mcp_server(transport=transport(bridge))
    app = mcp.http_app(path="/mcp", transport="streamable-http", json_response=True)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="https://mcp.example.com",
            headers={"Accept": "application/json, text/event-stream"},
        ) as client,
    ):
        health = await client.get("/health")
        assert health.status_code == 200 and health.json() == {"status": "ok"}
        initialized = await client.post(
            "/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 0,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-11-25",
                    "clientInfo": {"name": "smoke", "version": "1"},
                    "capabilities": {},
                },
            },
        )
        client.headers["Mcp-Session-Id"] = initialized.headers["mcp-session-id"]
        client.headers["Mcp-Protocol-Version"] = initialized.json()["result"]["protocolVersion"]
        await client.post("/mcp", json={"jsonrpc": "2.0", "method": "notifications/initialized"})

        async def send(rpc_id, args, meta=None):
            params = {"name": "exec", "arguments": args}
            if meta:
                params["_meta"] = meta
            response = await client.post(
                "/mcp",
                json={"jsonrpc": "2.0", "method": "tools/call", "id": rpc_id, "params": params},
            )
            assert response.json()["result"]["content"][0]["text"] == "native/exec"
            return bridge[-1].headers["Idempotency-Key"], bridge[-1].content

        args = {"code": "text(1)", "yield_time_ms": 1}
        first = await send(1, args)
        assert first == await send(1, dict(reversed(args.items())))
        assert first != await send(2, args)
        for original in (uuid4().hex, 42, 0):
            meta = {"io.mekugi/request-id": original}
            assert await send(3, args, meta) == await send(4, args, meta)


async def test_list_tools_refreshes_catalog_when_bridge_changes(bridge, monkeypatch) -> None:
    monkeypatch.setattr(server, "CATALOG_REFRESH_INTERVAL", 0.0)
    version = {"n": 1}

    def handle(request: httpx.Request) -> httpx.Response:
        bridge.append(request)
        if request.url.path == "/tool-specs":
            n = version["n"]
            return httpx.Response(
                200,
                json={
                    "tools": [
                        {
                            "name": name,
                            "description": f"From Mekugi v{n}: {name}",
                            "inputSchema": {
                                "type": "object",
                                "additionalProperties": False,
                                "properties": {f"v{n}": {"type": "string", "const": "ok"}},
                            },
                        }
                        for name in ("wait", "exec")
                    ]
                },
            )
        return httpx.Response(200, json={"status": "ok"})

    mcp = create_mcp_server(transport=httpx.MockTransport(handle))
    async with Client(mcp) as client:
        first = {t.name: t for t in await client.list_tools()}
        assert first["exec"].description == "From Mekugi v1: exec"
        assert first["exec"].input_schema == {
            "type": "object",
            "properties": {"v1": {"type": "string"}},
        }

        version["n"] = 2
        second = {t.name: t for t in await client.list_tools()}
        assert second["exec"].description == "From Mekugi v2: exec"
        assert second["exec"].input_schema == {
            "type": "object",
            "properties": {"v2": {"type": "string"}},
        }


async def test_list_tools_keeps_last_good_catalog_on_refresh_failure(bridge, monkeypatch) -> None:
    monkeypatch.setattr(server, "CATALOG_REFRESH_INTERVAL", 0.0)
    mode = {"state": "ok"}

    def handle(request: httpx.Request) -> httpx.Response:
        bridge.append(request)
        if request.url.path != "/tool-specs":
            return httpx.Response(200, json={"status": "ok"})
        if mode["state"] == "error":
            return httpx.Response(503, text="restarting")
        if mode["state"] == "invalid":
            return httpx.Response(
                200,
                json={
                    "tools": [
                        {"name": "health", "description": "bad", "inputSchema": {"type": "object"}}
                    ]
                },
            )
        return httpx.Response(
            200,
            json={
                "tools": [
                    {
                        "name": name,
                        "description": f"Stable: {name}",
                        "inputSchema": {"type": "object", "properties": {}},
                    }
                    for name in ("wait", "exec")
                ]
            },
        )

    mcp = create_mcp_server(transport=httpx.MockTransport(handle))
    async with Client(mcp) as client:
        for state in ("error", "invalid"):
            mode["state"] = state
            tools = await client.list_tools()
            assert {t.name for t in tools} == {"exec", "wait"}
            assert all(t.description == f"Stable: {t.name}" for t in tools)


async def test_forward_retries_connect_error_with_same_idempotency_key(bridge, monkeypatch) -> None:
    monkeypatch.setattr(server, "CONNECT_RETRY_DELAYS", (0.0, 0.0, 0.0))
    stub = transport(bridge)
    exec_attempts = 0
    seen_keys: list[str] = []

    def flaky(request: httpx.Request) -> httpx.Response:
        nonlocal exec_attempts
        if request.url.path == "/exec":
            exec_attempts += 1
            seen_keys.append(request.headers["Idempotency-Key"])
            if exec_attempts < 3:
                raise httpx.ConnectError("connection refused", request=request)
        return stub.handle_request(request)

    async with Client(create_mcp_server(transport=httpx.MockTransport(flaky))) as client:
        result = await client.call_tool("exec", {"code": "text(1)"})
        assert not result.is_error
        assert result.content[0].text == "native/exec"
        assert exec_attempts == 3
        assert len(set(seen_keys)) == 1


async def test_forward_does_not_retry_post_connect_errors(bridge, monkeypatch) -> None:
    monkeypatch.setattr(server, "CONNECT_RETRY_DELAYS", (0.0, 0.0))
    stub = transport(bridge)
    exec_attempts = 0

    def fail_after_send(request: httpx.Request) -> httpx.Response:
        nonlocal exec_attempts
        if request.url.path == "/exec":
            exec_attempts += 1
            raise httpx.ReadError("connection reset", request=request)
        return stub.handle_request(request)

    async with Client(create_mcp_server(transport=httpx.MockTransport(fail_after_send))) as client:
        error = await client.call_tool("exec", {"code": "text(1)"}, raise_on_error=False)
        assert error.is_error and "unavailable" in error.content[0].text
        assert exec_attempts == 1


async def test_forward_gives_up_after_connect_retries_exhausted(bridge, monkeypatch) -> None:
    monkeypatch.setattr(server, "CONNECT_RETRY_DELAYS", (0.0, 0.0))
    stub = transport(bridge)
    exec_attempts = 0

    def always_refused(request: httpx.Request) -> httpx.Response:
        nonlocal exec_attempts
        if request.url.path == "/exec":
            exec_attempts += 1
            raise httpx.ConnectError("connection refused", request=request)
        return stub.handle_request(request)

    async with Client(create_mcp_server(transport=httpx.MockTransport(always_refused))) as client:
        error = await client.call_tool("exec", {"code": "text(1)"}, raise_on_error=False)
        assert error.is_error and "unavailable" in error.content[0].text
        assert exec_attempts == 3
