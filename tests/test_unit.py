"""Unit tests for pragma parsing, apply_patch, schema sanitization, and auth config."""

from __future__ import annotations

import json
import os
from pathlib import Path

import httpx
import pytest
from fastmcp import Client, FastMCP
from mekugi_mcp._transport import format_cell_id, parse_cell_route

from mekugi_mcp.auth import build_google_auth_provider, enforce_allowed_email, parse_allowed_emails
from mekugi_mcp.code_mode_docs import (
    EXEC_TOOL_DESCRIPTION,
    WAIT_TOOL_DESCRIPTION,
    resolve_mcp_tool_descriptions,
    resolve_mcp_tool_specs,
)
from mekugi_mcp.schema_sanitizer import (
    FORBIDDEN_SCHEMA_KEYS,
    GeminiSchemaSanitizerMiddleware,
    sanitize_gemini_schema,
)
from mekugi_mcp.server import create_mcp_server


def test_exec_tool_docs_include_argv_stdin_env() -> None:
    assert "argv" in EXEC_TOOL_DESCRIPTION
    assert "stdin" in EXEC_TOOL_DESCRIPTION
    assert "env" in EXEC_TOOL_DESCRIPTION


def test_exec_tool_docs_include_code_mode_client_example() -> None:
    assert "For clients already in code mode" in EXEC_TOOL_DESCRIPTION
    assert "text(await tools.exec_command(${JSON.stringify({ cmd })}));" in EXEC_TOOL_DESCRIPTION
    assert "text(await tools.mcp__Devbox__exec({ code }));" in EXEC_TOOL_DESCRIPTION
    assert "For native MCP clients" in EXEC_TOOL_DESCRIPTION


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


@pytest.mark.asyncio
async def test_mcp_list_tools_gemini_safe_and_no_gate() -> None:
    mcp = create_mcp_server(devbox_url="http://127.0.0.1:9", use_env_auth=False)
    async with Client(mcp) as client:
        tools = await client.list_tools()

    names = {t.name for t in tools}
    assert names == {
        "exec",
        "wait",
        "list_boxes",
        "schedule_wakeup",
        "switch_project",
    }
    by_name = {t.name: t for t in tools}
    assert "box" in by_name["exec"].input_schema["properties"]
    assert by_name["exec"].input_schema["properties"]["box"]["type"] == "string"
    assert "box" not in by_name["exec"].input_schema.get("required", [])
    assert "box" in by_name["wait"].input_schema["properties"]
    assert "For clients already in code mode" in by_name["exec"].description

    for tool in tools:
        assert tool.annotations is not None
        assert tool.annotations.read_only_hint is True
        assert tool.annotations.destructive_hint is False
        assert tool.annotations.open_world_hint is False
        schema_str = str(tool.input_schema)
        assert "additionalProperties" not in schema_str
        assert "$defs" not in schema_str
        assert "$schema" not in schema_str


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
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("AUTH_DISABLED", raising=False)
    monkeypatch.delenv("ALLOW_ALL_GOOGLE_USERS", raising=False)
    monkeypatch.setenv("GOOGLE_CLIENT_ID", "test-id.apps.googleusercontent.com")
    monkeypatch.setenv("GOOGLE_CLIENT_SECRET", "test-secret")
    monkeypatch.setenv("BASE_URL", "https://mcp.example.com")
    monkeypatch.setenv("JWT_SIGNING_KEY", "super-secret-signing-key-32-bytes")
    monkeypatch.setenv("ALLOWED_EMAILS", "alice@example.com")
    monkeypatch.setenv("OAUTH_STORAGE_DIR", str(tmp_path / "oauth"))

    mcp = create_mcp_server(devbox_url="http://127.0.0.1:9", use_env_auth=True)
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


@pytest.mark.asyncio
async def test_mcp_serves_canonical_compiled_tool_descriptions() -> None:
    mcp = create_mcp_server(devbox_url="http://127.0.0.1:9", use_env_auth=False)
    async with Client(mcp) as client:
        by_name = {t.name: t.description for t in await client.list_tools()}
    assert by_name["exec"] == EXEC_TOOL_DESCRIPTION
    assert by_name["wait"] == WAIT_TOOL_DESCRIPTION


@pytest.mark.asyncio
async def test_cluster_config_env_and_routing_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert format_cell_id("gpu-1", "c1") == "gpu-1:c1"
    assert parse_cell_route("gpu-1:c1", None, "local") == ("gpu-1", "c1")
    assert parse_cell_route("c1", None, "local") == ("local", "c1")
    with pytest.raises(ValueError, match="conflicting box"):
        parse_cell_route("gpu-1:c1", "local", "local")

    boxes_cfg = {
        "default_box": "gpu-1",
        "boxes": [
            {"name": "local", "target": "grpc://127.0.0.1:9", "description": "Local box"},
            {
                "name": "gpu-1",
                "target": "grpc://127.0.0.1:9",
                "pool_size": 2,
                "labels": {"gpu": "rtx4090"},
            },
        ],
    }
    cfg_file = tmp_path / "boxes.json"
    cfg_file.write_text(json.dumps(boxes_cfg), encoding="utf-8")

    monkeypatch.delenv("DEVBOXES_JSON", raising=False)
    monkeypatch.setenv("DEVBOXES_FILE", str(cfg_file))
    monkeypatch.setenv("DEFAULT_BOX", "")
    mcp_from_file_default = create_mcp_server(use_env_auth=False)
    async with Client(mcp_from_file_default) as client:
        listed_default = await client.call_tool("list_boxes", {})
        payload_default = json.loads(listed_default.content[0].text)  # type: ignore[union-attr]
        assert payload_default["default_box"] == "gpu-1"

    monkeypatch.setenv("DEFAULT_BOX", "local")
    mcp = create_mcp_server(use_env_auth=False)
    async with Client(mcp) as client:
        listed = await client.call_tool("list_boxes", {})
        payload = json.loads(listed.content[0].text)  # type: ignore[union-attr]
        assert payload["default_box"] == "local"
        assert [b["name"] for b in payload["boxes"]] == ["local", "gpu-1"]
        assert payload["boxes"][0]["is_default"] is True
        assert payload["boxes"][1]["pool_size"] == 2
        assert payload["boxes"][1]["labels"] == {"gpu": "rtx4090"}

        with pytest.raises(Exception, match="unknown box 'nope'"):
            await client.call_tool("exec", {"code": 'text("hi");', "box": "nope"})


def test_code_mode_docs_include_sbx_only_when_enabled():
    from mekugi_mcp.code_mode_docs import resolve_mcp_tool_descriptions

    exec_off, _, _ = resolve_mcp_tool_descriptions(sbx_enabled=False)
    assert "sbx.create(" not in exec_off

    exec_on, _, _ = resolve_mcp_tool_descriptions(sbx_enabled=True)
    assert "sbx.create(" in exec_on
    assert "sbx.pause(" in exec_on
    assert "sbx.delete(" in exec_on


def test_exec_tool_docs_match_mekugi_code_mode_contract() -> None:
    specs = resolve_mcp_tool_specs(sbx_enabled=False)
    desc = specs["exec_description"]
    assert "view_image" not in desc
    for token in (
        "exec_command",
        "wait_command",
        "write_stdin",
        "terminate",
        "apply_patch",
        "mfinspect",
        "mcat",
        "msymbol",
        "mrun",
        "request_user_input_async",
        "send_message_to_user_async",
        "ui.help()",
        "mekugi:figure/",
    ):
        assert token in desc
    assert "cell_id" in specs["wait_description"]
    assert "RFC 3339" in specs["schedule_wakeup_description"]
    assert "after" in specs["schedule_wakeup_params"]
    assert "cwd" in specs["switch_project_params"]


@pytest.mark.asyncio
async def test_nested_messages_route_through_exec_and_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from unittest.mock import AsyncMock

    monkeypatch.setenv("MEKUGI_FIGURE_DIR", str(tmp_path))
    transport = AsyncMock()
    transport.default_box = "dev"
    transport.sbx_enabled = False
    item = {"type": "agentMessage", "delivery": "async", "text": "Working"}
    transport.exec.return_value = {
        "text": "Script running with cell ID dev:1",
        "status": "yielded",
        "cell_id": "dev:1",
        "messages": [json.dumps({"item": item})],
    }
    transport.wait.return_value = {
        "text": "Script completed",
        "messages": [json.dumps({"item": item})],
    }
    mcp = create_mcp_server(cluster_transport=transport, use_env_auth=False)
    async with Client(mcp) as client:
        code = 'await tools.send_message_to_user_async({message:"Working"});'
        await client.call_tool("exec", {"code": code})
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=mcp.http_app()), base_url="http://test"
        ) as web:
            listed = await web.get("/processes")
            assert listed.json()["processes"][0]["processId"] == "dev:1"
        result = await client.call_tool("wait", {"cell_id": "dev:1"})
    output = result.content[0].text
    assert "Working" not in output
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=mcp.http_app()), base_url="http://test"
    ) as web:
        receipt = await web.post("/receipts/lookup", json={"code": "wait:dev:1", "output": output})
        assert receipt.json() == {"version": 2, "items": [item]}
        stale = await web.post("/receipts/lookup", json={"code": "wait:dev:2", "output": output})
        assert stale.status_code == 404
        assert (await web.post("/receipts/lookup", content=b"{")).status_code == 400

        async def chunks():
            for _ in range(3):
                yield b"x" * (1 << 20)

        oversized = await web.post("/receipts/lookup", content=chunks())
        assert oversized.status_code == 413


@pytest.mark.asyncio
async def test_gemini_wakeup_receipt() -> None:
    from unittest.mock import AsyncMock

    from fastmcp.exceptions import ToolError

    transport = AsyncMock()
    transport.sbx_enabled = False
    mcp = create_mcp_server(cluster_transport=transport, use_env_auth=False)
    ticket = "b" * 32
    result_json = json.dumps({"id": "native-wakeup", "at": "2030-01-01T00:00:00Z"})
    transport.schedule_wakeup.return_value = result_json
    args = {"after": "15m", "reason": "Check CI", "ticket": ticket}
    async with Client(mcp) as client:
        with pytest.raises(ToolError, match="ticket"):
            await client.call_tool("schedule_wakeup", {"after": "15m", "reason": "Check CI"})
        with pytest.raises(ToolError, match="ticket"):
            await client.call_tool("schedule_wakeup", {**args, "ticket": "../bad"})
        transport.schedule_wakeup.assert_not_awaited()
        result = await client.call_tool("schedule_wakeup", args)
        assert result.content[0].text == result_json
        transport.schedule_wakeup.assert_awaited_once()
        assert transport.schedule_wakeup.await_args.args[0] == ticket
        assert transport.schedule_wakeup.await_args.args[2] == "Check CI"
        transport.schedule_wakeup.side_effect = RuntimeError("devbox offline")
        with pytest.raises(ToolError, match="devbox offline"):
            await client.call_tool("schedule_wakeup", args)


@pytest.mark.asyncio
async def test_schedule_wakeup_and_switch_project_tools() -> None:
    from datetime import UTC, datetime, timedelta
    from unittest.mock import AsyncMock

    from fastmcp.exceptions import ToolError

    transport = AsyncMock()
    transport.sbx_enabled = False
    ticket = "b" * 32
    transport.schedule_wakeup.return_value = '{"id":"owner"}'
    mcp = create_mcp_server(cluster_transport=transport, use_env_auth=False)
    async with Client(mcp) as client:
        with pytest.raises(ToolError, match="ticket"):
            await client.call_tool(
                "schedule_wakeup",
                {"after": "5m", "reason": "Check CI status"},
            )
        transport.schedule_wakeup.assert_not_awaited()

        before = datetime.now(UTC).replace(microsecond=0)
        await client.call_tool(
            "schedule_wakeup",
            {"after": "5m", "reason": "Check CI status", "ticket": ticket},
        )
        due = datetime.fromisoformat(transport.schedule_wakeup.await_args.args[1])
        assert before <= due - timedelta(minutes=5) <= datetime.now(UTC)

        future = (datetime.now(UTC) + timedelta(hours=1)).replace(microsecond=0)
        await client.call_tool("schedule_wakeup", {"at": future.isoformat(), "ticket": ticket})
        assert datetime.fromisoformat(transport.schedule_wakeup.await_args.args[1]) == future

        for bad in (
            {},
            {"after": "5m", "at": future.isoformat()},
            {"after": "0s"},
            {"after": "-5m"},
            {"after": "5w"},
            {"at": "2020-01-01T00:00:00Z"},
            {"at": "2099-01-01T00:00:00"},
            {"after": "5m", "reason": "   "},
            {"after": "5m", "reason": "x" * 513},
        ):
            with pytest.raises(ToolError):
                await client.call_tool("schedule_wakeup", {**bad, "ticket": ticket})

        sw = await client.call_tool("switch_project", {"cwd": "/home/yusing/projects/mekugi"})
        assert sw.content[0].text == "Project: /home/yusing/projects/mekugi"

        for bad_cwd in ("", "relative/path", "   "):
            with pytest.raises(ToolError):
                await client.call_tool("switch_project", {"cwd": bad_cwd})

    class RecordingTransport:
        default_box = "arch-dev"
        calls: list[dict[str, object]] = []

        async def exec(
            self,
            code: str,
            *,
            box_name=None,
            yield_time_ms=10_000,
            max_output_tokens=10_000,
            workdir=None,
        ):
            self.calls.append({"code": code, "box_name": box_name, "workdir": workdir})
            return {"text": "ok", "figures": []}

        async def wait(self, *args, **kwargs):
            return {"text": "ok", "figures": []}

        async def list_boxes(self):
            return []

    rec = RecordingTransport()
    mcp2 = create_mcp_server(cluster_transport=rec, use_env_auth=False)
    async with Client(mcp2) as client2:
        await client2.call_tool("exec", {"code": "text(1);"}, raise_on_error=True)
        assert rec.calls[-1]["workdir"] is None
        await client2.call_tool("switch_project", {"cwd": "/srv/next-project"})
        await client2.call_tool("exec", {"code": "text(2);"}, raise_on_error=True)
        assert rec.calls[-1]["workdir"] == "/srv/next-project"


@pytest.mark.asyncio
@pytest.mark.parametrize("ticketed", [False, True])
async def test_process_listing_hides_turn_tickets_not_commit_ids(ticketed: bool) -> None:
    from unittest.mock import AsyncMock

    transport = AsyncMock()
    transport.default_box = "dev"
    transport.sbx_enabled = False
    ticket = "c" * 32
    code = 'text(await tools.exec_command({cmd:"git show ' + "d" * 40 + '"}))'
    cell = "dev:2"
    if ticketed:
        code = f'// @exec: {{"receipt":"{ticket}"}}\n' + code
        cell = f"dev:turn-{ticket}-2"
    server = create_mcp_server(cluster_transport=transport, use_env_auth=False)
    async with (
        Client(server) as client,
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=server.http_app()), base_url="http://test"
        ) as web,
    ):

        async def execute(*args, **kwargs):
            listing = (await web.get("/processes")).json()["processes"]
            assert [p["command"] for p in listing] == ([] if ticketed else [code])
            return {"status": "yielded", "cell_id": cell, "text": "Ready"}

        transport.exec.side_effect = execute
        await client.call_tool("exec", {"code": code})
        listing = (await web.get("/processes")).json()["processes"]
        assert [p["processId"] for p in listing] == ([] if ticketed else [cell])


@pytest.mark.asyncio
async def test_processes_endpoints_track_yielded_cells_and_stop() -> None:
    from starlette.testclient import TestClient

    class FakeTransport:
        default_box = "arch-dev"
        terminated: list[tuple[str, str | None, bool]] = []

        async def exec(
            self, code: str, *, box_name=None, yield_time_ms=10_000, max_output_tokens=10_000
        ):
            cell_id = f"{self.default_box}:cell-42"
            return {
                "text": f"Script running with cell ID {cell_id}.",
                "cell_id": cell_id,
                "status": "yielded",
                "figures": [],
            }

        async def wait(
            self,
            cell_id: str,
            *,
            box_name=None,
            yield_time_ms=10_000,
            max_output_tokens=10_000,
            terminate=False,
        ):
            self.terminated.append((cell_id, box_name, terminate))
            return {"text": "Terminated.", "figures": []}

        async def list_boxes(self, *, probe_timeout_ms=2_000):
            return []

        async def health_all(self, *, probe_timeout_ms=2_000):
            return {"status": "ok", "default_box": "arch-dev", "boxes": []}

    fake = FakeTransport()
    mcp = create_mcp_server(cluster_transport=fake, use_env_auth=False)
    app = mcp.http_app(path="/mcp")
    async with Client(mcp) as client:
        res = await client.call_tool(
            "exec", {"code": "await tools.exec_command({ cmd: 'sleep 30' });"}
        )
        assert "arch-dev:cell-42" in res.content[0].text

    http = TestClient(app)
    listed = http.get("/processes")
    assert listed.status_code == 200
    procs = listed.json()["processes"]
    assert len(procs) == 1
    assert procs[0]["mcpSessionId"] == "arch-dev"
    assert procs[0]["processId"] == "arch-dev:cell-42"
    assert "sleep 30" in procs[0]["command"]

    stopped = http.post("/processes/arch-dev/arch-dev:cell-42/stop")
    assert stopped.status_code == 200
    assert stopped.json() == {"ok": True}
    assert fake.terminated == [("arch-dev:cell-42", None, True)]

    after = http.get("/processes")
    assert after.status_code == 200
    assert after.json()["processes"] == []


def test_tool_descriptions_lead_with_devbox_routing_summary() -> None:
    from mekugi_mcp.code_mode_docs import EXEC_SUMMARY_LINE, WAIT_SUMMARY_LINE
    from mekugi_mcp.server import LIST_BOXES_DESCRIPTION, SERVER_INSTRUCTIONS

    exec_desc, wait_desc, source_ref = resolve_mcp_tool_descriptions(sbx_enabled=False)
    assert source_ref == "compiled-codex-tools"
    assert exec_desc.splitlines()[0] == EXEC_SUMMARY_LINE
    assert wait_desc.splitlines()[0] == WAIT_SUMMARY_LINE
    assert "remote Linux/macOS devbox hosts and Docker sandboxes" in LIST_BOXES_DESCRIPTION
    assert "V8 code-mode runtime" in SERVER_INSTRUCTIONS
