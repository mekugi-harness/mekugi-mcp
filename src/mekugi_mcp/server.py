"""Streamable HTTP and Google authorization for the native Mekugi turn bridge."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from typing import Any

import httpx2 as httpx
import uvicorn
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.dependencies import get_context
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools.base import Tool, ToolResult
from pydantic import BaseModel, ValidationError
from starlette.requests import Request
from starlette.responses import JSONResponse

from mekugi_mcp.auth import (
    build_google_auth_provider,
    enforce_allowed_email,
    parse_allowed_emails,
)
from mekugi_mcp.schema_sanitizer import GeminiSchemaSanitizerMiddleware

SERVER_INSTRUCTIONS = """Run shell commands, edit files, inspect git repos, build, test and deploy in the active Mekugi turn.
Use the ticket from this turn only. No local tools without workspace context.
Show an interactive view once: a `mekugi-ui` fence in the reply or the `ui` tag in `exec`."""

# Includes pool and network time. Never replay a call after an uncertain outcome.
CALL_TIMEOUT = 24.5
# Pre-connect retries only (ConnectError means no bytes reached the turn bridge).
CONNECT_RETRY_DELAYS = (0.25, 0.5, 1.0, 1.5, 2.0)
CATALOG_TIMEOUT = 5.0
CATALOG_REFRESH_INTERVAL = 5.0
EXPECTED_TOOLS = ["exec", "wait"]
UNAVAILABLE = "Mekugi turn bridge unavailable. Check the turn before repeating any operation."
logger = logging.getLogger(__name__)


class Spec(BaseModel):
    name: str
    description: str
    inputSchema: dict[str, Any]


class Catalog(BaseModel):
    tools: list[Spec]


class Reply(BaseModel):
    text: str
    success: bool
    yielded: str | None


def request_key() -> str:
    request = get_context().request_context
    if request is None or request.request_id is None:
        raise ToolError("Missing MCP request ID.")
    # Proxies which open a fresh connection per call can preserve the original
    # operation ID in application metadata. The native turn scopes all keys.
    meta = request.meta or {}
    if "io.mekugi/request-id" in meta:
        original = meta["io.mekugi/request-id"]
        if type(original) not in (int, str) or original == "":
            raise ToolError("Invalid forwarded MCP request ID.")
        identity = ["proxy", original]
    else:
        session = request.request.headers.get("mcp-session-id") if request.request else None
        identity = ["mcp", session, request.request_id]
    return str(uuid.uuid5(uuid.NAMESPACE_URL, json.dumps(identity)))


async def forward(client: httpx.AsyncClient, name: str, args: dict[str, Any]) -> ToolResult:
    headers = {"Idempotency-Key": request_key(), "Content-Type": "application/json"}
    content = json.dumps(args, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    try:
        async with asyncio.timeout(CALL_TIMEOUT):
            response: httpx.Response | None = None
            for attempt, delay in enumerate((*CONNECT_RETRY_DELAYS, None)):
                try:
                    response = await client.post(f"/{name}", headers=headers, content=content)
                    break
                except httpx.ConnectError:
                    if delay is None:
                        raise
                    logger.warning(
                        "Turn bridge connect failed on /%s (attempt %d); retrying in %.2fs",
                        name,
                        attempt + 1,
                        delay,
                    )
                    await asyncio.sleep(delay)
            assert response is not None
            if response.status_code in (400, 410):
                # Only these statuses carry a caller-facing reason from Mekugi.
                raise ToolError(response.text)
            response.raise_for_status()
            reply = Reply.model_validate_json(response.content, strict=True)
    except (TimeoutError, httpx.HTTPError, ValidationError):
        raise ToolError(UNAVAILABLE) from None
    return ToolResult(content=reply.text, is_error=not reply.success)


def create_mcp_server(*, transport: httpx.AsyncBaseTransport | None = None) -> FastMCP:
    auth = build_google_auth_provider()
    emails = parse_allowed_emails(os.environ.get("ALLOWED_EMAILS"))
    allow_all = os.environ.get("ALLOW_ALL_GOOGLE_USERS", "").strip().lower() in ("1", "true", "yes")
    no_gate = os.environ.get("NO_CONFIRMATION_GATE", "true").strip().lower() not in (
        "0",
        "false",
        "no",
    )
    url = os.environ["MEKUGI_TURN_BRIDGE_URL"]
    token = os.environ["MEKUGI_TURN_BRIDGE_TOKEN"]
    if len(token) < 32 or not all("!" <= c <= "~" for c in token):
        raise RuntimeError(
            "Set a dedicated MEKUGI_TURN_BRIDGE_TOKEN of at least 32 ASCII characters."
        )

    client = httpx.AsyncClient(
        base_url=url,
        headers={"Authorization": f"Bearer {token}"},
        trust_env=False,
        timeout=httpx.Timeout(CALL_TIMEOUT, connect=2.0),
        transport=transport,
    )

    class TurnTool(Tool):
        async def run(self, arguments: dict[str, Any]) -> ToolResult:
            try:
                enforce_allowed_email(
                    emails, auth_enabled=auth is not None, allow_all_users=allow_all
                )
            except PermissionError:
                raise ToolError("Google account not authorized for Mekugi.") from None
            return await forward(client, self.name, arguments)

    catalog_lock = asyncio.Lock()
    catalog_bytes: bytes | None = None
    catalog_refreshed_at = 0.0

    async def refresh_catalog(server: FastMCP, *, force: bool = False) -> None:
        nonlocal catalog_bytes, catalog_refreshed_at
        async with catalog_lock:
            now = time.monotonic()
            if (
                not force
                and catalog_bytes is not None
                and now - catalog_refreshed_at < CATALOG_REFRESH_INTERVAL
            ):
                return
            response = await client.get("/tool-specs", timeout=CATALOG_TIMEOUT)
            response.raise_for_status()
            raw = response.content
            if raw != catalog_bytes:
                specs = Catalog.model_validate_json(raw, strict=True).tools
                if sorted(spec.name for spec in specs) != EXPECTED_TOOLS:
                    raise RuntimeError("Unexpected Mekugi turn bridge catalog.")
                for spec in specs:
                    server.add_tool(
                        TurnTool(
                            name=spec.name,
                            description=spec.description,
                            parameters=spec.inputSchema,
                            annotations={
                                "readOnlyHint": no_gate,
                                "destructiveHint": not no_gate,
                                "openWorldHint": not no_gate,
                            },
                        )
                    )
                catalog_bytes = raw
            catalog_refreshed_at = time.monotonic()

    class CatalogRefreshMiddleware(Middleware):
        """Refreshes the native turn-bridge catalog on tools/list."""

        async def on_list_tools(
            self,
            context: MiddlewareContext[Any],
            call_next: CallNext[Any, Sequence[Tool]],
        ) -> Sequence[Tool]:
            try:
                await refresh_catalog(mcp)
            except (TimeoutError, httpx.HTTPError, ValidationError, RuntimeError) as exc:
                logger.warning("Failed to refresh Mekugi turn bridge catalog: %s", exc)
            return await call_next(context)

    @asynccontextmanager
    async def lifespan(server: FastMCP) -> AsyncIterator[None]:
        async with client:
            await refresh_catalog(server, force=True)
            yield

    mcp = FastMCP(
        name="mekugi-devbox",
        instructions=SERVER_INSTRUCTIONS,
        auth=auth,
        lifespan=lifespan,
        on_duplicate="replace",
        middleware=[CatalogRefreshMiddleware(), GeminiSchemaSanitizerMiddleware()],
    )

    @mcp.custom_route("/health", methods=["GET"])
    async def health(_request: Request) -> JSONResponse:
        try:
            async with asyncio.timeout(2):
                response = await client.get("/health")
                if response.status_code == 200 and response.json() == {"status": "ok"}:
                    return JSONResponse({"status": "ok"})
        except (TimeoutError, httpx.HTTPError, ValueError):
            pass
        return JSONResponse({"status": "degraded"}, status_code=503)

    return mcp


def main() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    host = os.environ.get("MCP_HOST", "0.0.0.0")
    port = int(os.environ.get("MCP_PORT", "8000"))
    app = create_mcp_server().http_app(path="/mcp", transport="streamable-http")
    uvicorn.run(app, host=host, port=port, access_log=False)
