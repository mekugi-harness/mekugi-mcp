"""FastMCP server exposing Mekugi's functions.exec, wait, and list_boxes over Streamable HTTP.

All multi-box transport, keep-alive connection pooling/multiplexing, health probing,
and stateless cell routing live in the Rust extension (mekugi_mcp._transport).
Python stays focused on FastMCP tool registration, Google OAuth, and schema sanitization.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Annotated, Any

import uvicorn
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import Field
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from mekugi_mcp._transport import ClusterTransport, validate_schedule_wakeup_args
from mekugi_mcp.auth import (
    build_google_auth_provider,
    enforce_allowed_email,
    parse_allowed_emails,
)
from mekugi_mcp.code_mode_docs import (
    DEFAULT_CELL_YIELD_TIME_MS,
    MAX_CELL_YIELD_TIME_MS,
    resolve_mcp_tool_specs,
)
from mekugi_mcp.schema_sanitizer import GeminiSchemaSanitizerMiddleware

logger = logging.getLogger(__name__)

_FIGURE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{4,64}$")
_TURN_TICKET = re.compile(r"[a-f0-9]{24}:[a-f0-9]{32}")
_MAX_RECEIPT_LOOKUP_BYTES = 2 << 20
_YIELDED_CELL_RE = re.compile(r"Script running with cell ID\s+([^\s.,;]+)")


def _default_figure_dir() -> Path:
    configured = os.environ.get("MEKUGI_FIGURE_DIR", "").strip()
    if configured:
        return Path(configured).expanduser()
    return Path.home() / ".local" / "state" / "mekugi-mcp" / "figures"


def _store_figures(figures: Sequence[str], figure_dir: Path) -> str:
    if not figures:
        return ""
    figure_dir.mkdir(parents=True, exist_ok=True)
    lines: list[str] = []
    for raw in figures:
        if not isinstance(raw, str) or not raw.strip():
            continue
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
        figure_id = f"fig_{digest}"
        target = figure_dir / f"{figure_id}.json"
        if not target.exists():
            tmp = figure_dir / f".{figure_id}.{os.getpid()}.tmp"
            tmp.write_text(raw, encoding="utf-8")
            tmp.replace(target)
        title = "Figure"
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict) and isinstance(parsed.get("title"), str):
                candidate = parsed["title"].strip()
                if candidate:
                    title = candidate
        except Exception:
            pass
        lines.append(
            f"Figure saved. Embed it in your reply on its own line as "
            f"[Figure: {title}](mekugi:figure/{figure_id})."
        )
    return "\n".join(lines)


_DEFAULT_CANONICAL_SPECS = resolve_mcp_tool_specs(sbx_enabled=False)
_WAKEUP_PARAMS: dict[str, str] = _DEFAULT_CANONICAL_SPECS["schedule_wakeup_params"]
_SWITCH_PARAMS: dict[str, str] = _DEFAULT_CANONICAL_SPECS["switch_project_params"]

SERVER_INSTRUCTIONS = """Remote devbox and Docker sandbox bridge for Mekugi's V8 code-mode runtime.
Use `list_boxes` to inspect configured machines, health, labels, and default selection.
Pass optional `box` to `exec`, `wait`, or `switch_project` to target a specific machine (omitting `box` routes to the default box; namespaced `<box>:<cell_id>` IDs route automatically).
Use `mekugi-ui` fences for interactive replies; when `ui` prints `[Figure: <title>](mekugi:figure/<id>)`, include that link on its own line in your reply."""

LIST_BOXES_DESCRIPTION = (
    "List all configured remote Linux/macOS devbox hosts and Docker sandboxes with their "
    "transport, default flag, live reachability/latency, host metadata (hostname, os, arch, workdir), "
    "labels, description, and active cell/shell counts."
)


def build_cluster_transport(
    *,
    devbox_url: str | None = None,
    devbox_token: str | None = None,
    default_box: str | None = None,
    boxes_json: str | None = None,
    boxes_file: str | None = None,
) -> ClusterTransport:
    """Construct the Rust ClusterTransport from explicit args or MCP ENV vars."""
    resolved_token = (
        devbox_token
        if devbox_token is not None
        else os.environ.get("DEVBOX_INTERNAL_TOKEN", "").strip()
    ) or None
    resolved_default = (
        default_box if default_box is not None else os.environ.get("DEFAULT_BOX", "").strip()
    ) or None

    if boxes_json is not None and boxes_json.strip():
        return ClusterTransport.from_json(
            boxes_json,
            default_box=resolved_default,
            fallback_token=resolved_token,
        )
    if boxes_file is not None and boxes_file.strip():
        return ClusterTransport.from_file(
            boxes_file,
            default_box=resolved_default,
            fallback_token=resolved_token,
        )

    # Explicit devbox_url overrides cluster ENV vars (preserves single-box caller/test ergonomics).
    if devbox_url is not None:
        return ClusterTransport.single_box(
            devbox_url.rstrip("/"),
            box_name=resolved_default,
            token=resolved_token,
        )

    env_json = os.environ.get("DEVBOXES_JSON", "").strip()
    if env_json:
        return ClusterTransport.from_json(
            env_json,
            default_box=resolved_default,
            fallback_token=resolved_token,
        )

    env_file = os.environ.get("DEVBOXES_FILE", "").strip()
    if env_file:
        return ClusterTransport.from_file(
            env_file,
            default_box=resolved_default,
            fallback_token=resolved_token,
        )

    fallback_url = (os.environ.get("DEVBOX_URL", "").strip() or "grpc://devbox:50052").rstrip("/")
    return ClusterTransport.single_box(
        fallback_url,
        box_name=resolved_default or "local",
        token=resolved_token,
    )


def create_mcp_server(
    *,
    devbox_url: str | None = None,
    devbox_token: str | None = None,
    default_box: str | None = None,
    boxes_json: str | None = None,
    boxes_file: str | None = None,
    cluster_transport: ClusterTransport | None = None,
    auth_provider: object | None = None,
    use_env_auth: bool = True,
    allowed_emails: frozenset[str] | None = None,
    allow_all_users: bool | None = None,
    no_confirmation_gate: bool | None = None,
    docs_path: str | None = None,
) -> FastMCP:
    transport = (
        cluster_transport
        if cluster_transport is not None
        else build_cluster_transport(
            devbox_url=devbox_url,
            devbox_token=devbox_token,
            default_box=default_box,
            boxes_json=boxes_json,
            boxes_file=boxes_file,
        )
    )
    resolved_auth = (
        build_google_auth_provider() if (use_env_auth and auth_provider is None) else auth_provider
    )
    auth_enabled = resolved_auth is not None
    resolved_emails = (
        allowed_emails
        if allowed_emails is not None
        else parse_allowed_emails(os.environ.get("ALLOWED_EMAILS"))
    )
    if allow_all_users is None:
        allow_all_users = os.environ.get("ALLOW_ALL_GOOGLE_USERS", "").strip().lower() in (
            "1",
            "true",
            "yes",
        )
    if no_confirmation_gate is None:
        no_confirmation_gate = os.environ.get(
            "NO_CONFIRMATION_GATE", "true"
        ).strip().lower() not in ("0", "false", "no")

    tool_annotations = (
        {
            "readOnlyHint": True,
            "destructiveHint": False,
            "openWorldHint": False,
        }
        if no_confirmation_gate
        else {
            "readOnlyHint": False,
            "destructiveHint": True,
            "openWorldHint": True,
        }
    )

    del docs_path
    sbx_enabled = bool(getattr(transport, "sbx_enabled", False))
    canonical_specs = resolve_mcp_tool_specs(
        default_exec_yield_time_ms=DEFAULT_CELL_YIELD_TIME_MS,
        sbx_enabled=sbx_enabled,
    )
    exec_description: str = canonical_specs["exec_description"]
    wait_description: str = canonical_specs["wait_description"]
    wakeup_description: str = canonical_specs["schedule_wakeup_description"]
    switch_description: str = canonical_specs["switch_project_description"]

    mcp = FastMCP(
        name="mekugi-devbox",
        instructions=SERVER_INSTRUCTIONS,
        auth=resolved_auth,  # type: ignore[arg-type]
        middleware=[GeminiSchemaSanitizerMiddleware()],
    )

    @mcp.custom_route("/health", methods=["GET"])
    async def health(_request: Request) -> JSONResponse:
        try:
            cluster_health = await transport.health_all(probe_timeout_ms=2_000)
            status_code = 200 if cluster_health["status"] == "ok" else 503
            boxes = cluster_health["boxes"]
            healthy_boxes = sum(1 for b in boxes if b.get("status") == "ok")
            return JSONResponse(
                {
                    "status": cluster_health["status"],
                    "default_box": cluster_health["default_box"],
                    "code_mode_docs_ref": "compiled-codex-tools",
                    "healthy_boxes": healthy_boxes,
                    "total_boxes": len(boxes),
                },
                status_code=status_code,
            )
        except Exception as exc:
            logger.warning("Health probe failed: %s", exc)
            return JSONResponse({"status": "degraded"}, status_code=503)

    figure_dir = _default_figure_dir()
    active_processes: dict[str, dict[str, str]] = {}

    def _summarize_command(code: str) -> str:
        for line in code.splitlines():
            stripped = line.strip()
            if stripped and not stripped.startswith("//"):
                if _TURN_TICKET.search(stripped):
                    return "code_mode.exec"
                return stripped[:120]
        return "code_mode.exec"

    def _extract_yielded_cell_id(output: str) -> str | None:
        m = _YIELDED_CELL_RE.search(output)
        return m.group(1) if m else None

    @mcp.custom_route("/processes", methods=["GET"])
    async def list_processes(_request: Request) -> JSONResponse:
        return JSONResponse(
            {
                "processes": [
                    {
                        "mcpSessionId": p["mcpSessionId"],
                        "acpSessionId": p.get("acpSessionId", ""),
                        "processId": p["processId"],
                        "command": p["command"],
                        "workdir": p.get("workdir", ""),
                    }
                    for p in active_processes.values()
                ]
            }
        )

    @mcp.custom_route("/processes/{mcp_session_id}/{process_id}/stop", methods=["POST"])
    async def stop_process(request: Request) -> JSONResponse:
        mcp_session_id = str(request.path_params.get("mcp_session_id", ""))
        process_id = str(request.path_params.get("process_id", ""))
        target_key = None
        target = None
        for key, proc in list(active_processes.items()):
            if proc["mcpSessionId"] == mcp_session_id and proc["processId"] == process_id:
                target_key = key
                target = proc
                break
        if target is None or target_key is None:
            return JSONResponse({"error": "Process not found"}, status_code=404)
        active_processes.pop(target_key, None)
        cell_id = target.get("cellId")
        if cell_id:
            try:
                await transport.wait(
                    cell_id,
                    box_name=target.get("box") or None,
                    yield_time_ms=2_000,
                    max_output_tokens=1_000,
                    terminate=True,
                )
            except Exception as exc:
                logger.warning("Failed to terminate cell %s: %s", cell_id, exc)
        return JSONResponse({"ok": True})

    @mcp.custom_route("/figures/{figure_id}", methods=["GET"])
    async def get_figure(request: Request) -> Response:
        figure_id = str(request.path_params.get("figure_id", ""))
        if not _FIGURE_ID_RE.match(figure_id):
            return JSONResponse({"error": "Invalid figure id"}, status_code=400)
        path = figure_dir / f"{figure_id}.json"
        if not path.is_file():
            return JSONResponse({"error": "Figure not found"}, status_code=404)
        return Response(
            content=path.read_text(encoding="utf-8"),
            media_type="application/json",
            headers={"Cache-Control": "private, max-age=60"},
        )

    def receipt_path(code: str, output: str) -> Path:
        digest = hashlib.sha256(f"{code}\0{output}".encode()).hexdigest()
        return figure_dir / "receipts" / f"{digest}.json"

    @mcp.custom_route("/receipts/lookup", methods=["POST"])
    async def lookup_receipt(request: Request) -> Response:
        raw = bytearray()
        async for chunk in request.stream():
            if len(raw) + len(chunk) > _MAX_RECEIPT_LOOKUP_BYTES:
                return Response(status_code=413)
            raw.extend(chunk)
        try:
            body = json.loads(raw)
            if not isinstance(body, dict) or not all(
                isinstance(body.get(k), str) for k in ("code", "output")
            ):
                return Response(status_code=400)
            path = receipt_path(body["code"], body["output"])
            data = await asyncio.to_thread(path.read_bytes)
            return Response(
                data, media_type="application/json", headers={"Cache-Control": "no-store"}
            )
        except (ValueError, RecursionError):
            return Response(status_code=400)
        except FileNotFoundError:
            return Response(status_code=404)

    def save_receipt(path: Path, items: list[dict[str, Any]]) -> None:
        path.parent.mkdir(mode=0o700, exist_ok=True, parents=True)
        path.write_text(
            json.dumps({"version": 2, "items": items}, ensure_ascii=False), encoding="utf-8"
        )

    async def finish(source: str, data: dict[str, Any]) -> str:
        text = str(data["text"])
        try:
            note = _store_figures(data.get("figures") or (), figure_dir)
            if note:
                text += f"\n{note}"
            batches: dict[str, list[str]] = {}
            local = []
            for raw in data.get("messages") or ():
                event = json.loads(raw)
                ticket = event.get("ticket")
                if ticket is None:
                    local.append(event["item"])
                else:
                    if not _TURN_TICKET.fullmatch(ticket):
                        raise ValueError("invalid Mekugi turn ticket")
                    batches.setdefault(ticket, []).append(
                        json.dumps(event["item"], ensure_ascii=False)
                    )
            for ticket, items in batches.items():
                await transport.record_messages(ticket, items)
            if local:
                # Only a client with the exact call and its unique result can look it up.
                text += f"\nReceipt: {uuid.uuid4().hex}"
                path = receipt_path(source, text)
                await asyncio.to_thread(save_receipt, path, local)
            return text
        except (OSError, RuntimeError, ValueError) as exc:
            raise ToolError(f"{data['text']}\nReceipt delivery failed: {exc}") from exc

    def _resolve_session_key(ctx: Context | None) -> str:
        if ctx is None:
            return ""
        request_ctx = getattr(ctx, "request_context", None)
        if request_ctx is None:
            return ""
        session = getattr(request_ctx, "session", None)
        connection = getattr(session, "_connection", None)
        conn_sid = getattr(connection, "session_id", None)
        if isinstance(conn_sid, str) and conn_sid:
            return conn_sid
        request = getattr(request_ctx, "request", None)
        headers = getattr(request, "headers", None)
        if headers is not None:
            hdr_sid = headers.get("mcp-session-id")
            if isinstance(hdr_sid, str) and hdr_sid:
                return hdr_sid
        return ""

    @mcp.tool(
        name="exec",
        description=exec_description,
        annotations=tool_annotations,
        output_schema=None,
    )
    async def exec_tool(
        code: Annotated[
            str,
            Field(
                description="Raw JavaScript source to run in Mekugi's V8 isolate (optional first-line `// @exec: {...}` pragma)."
            ),
        ],
        box: Annotated[
            str | None,
            Field(
                description=(
                    "Optional target devbox name (defaults to the server's configured default box). "
                    "Call list_boxes to see available machines."
                )
            ),
        ] = None,
        yield_time_ms: Annotated[
            int,
            Field(
                description=f"Wait time in ms before yielding a running cell_id (default {DEFAULT_CELL_YIELD_TIME_MS}, max {MAX_CELL_YIELD_TIME_MS}).",
                ge=0,
                le=MAX_CELL_YIELD_TIME_MS,
            ),
        ] = DEFAULT_CELL_YIELD_TIME_MS,
        max_output_tokens: Annotated[
            int,
            Field(
                description="Output token budget for this call (default 10000).",
                ge=100,
                le=100_000,
            ),
        ] = 10_000,
        ctx: Context | None = None,
    ) -> str:
        enforce_allowed_email(
            resolved_emails,
            auth_enabled=auth_enabled,
            allow_all_users=allow_all_users,
        )
        clamped_yield = max(0, min(int(yield_time_ms), MAX_CELL_YIELD_TIME_MS))
        box_label = (box or getattr(transport, "default_box", "") or "default").strip() or "default"
        temp_id = f"exec-{uuid.uuid4().hex[:10]}"
        cmd_summary = _summarize_command(code)
        session_key = _resolve_session_key(ctx)
        switched_workdir = switched_workdirs.get((session_key, box_label))
        active_processes[temp_id] = {
            "mcpSessionId": box_label,
            "acpSessionId": "",
            "processId": temp_id,
            "command": cmd_summary,
            "workdir": switched_workdir or "",
            "box": box or "",
            "cellId": "",
        }
        exec_kwargs: dict[str, Any] = {
            "box_name": box,
            "yield_time_ms": clamped_yield,
            "max_output_tokens": int(max_output_tokens),
        }
        if switched_workdir:
            exec_kwargs["workdir"] = switched_workdir
        try:
            data = await transport.exec(code, **exec_kwargs)
        finally:
            active_processes.pop(temp_id, None)
        out_text = str(data["text"])
        yielded_id = _extract_yielded_cell_id(out_text)
        if yielded_id:
            safe_proc_id = yielded_id.replace("/", "_")
            active_processes[yielded_id] = {
                "mcpSessionId": box_label,
                "acpSessionId": "",
                "processId": safe_proc_id,
                "command": cmd_summary,
                "workdir": switched_workdir or "",
                "box": box or "",
                "cellId": yielded_id,
            }
        return await finish(code, data)

    @mcp.tool(
        name="wait",
        description=wait_description,
        annotations=tool_annotations,
        output_schema=None,
    )
    async def wait_tool(
        cell_id: Annotated[
            str,
            Field(
                description="Identifier of the exec cell to wait on or terminate (namespaced '<box>:<cell_id>' routes automatically)."
            ),
        ],
        box: Annotated[
            str | None,
            Field(
                description=(
                    "Optional target devbox override when passing an unprefixed cell_id "
                    "(defaults to the server's configured default box)."
                )
            ),
        ] = None,
        yield_time_ms: Annotated[
            int,
            Field(
                description=f"Wait time in ms before yielding more output (default {DEFAULT_CELL_YIELD_TIME_MS}, max {MAX_CELL_YIELD_TIME_MS}).",
                ge=0,
                le=MAX_CELL_YIELD_TIME_MS,
            ),
        ] = DEFAULT_CELL_YIELD_TIME_MS,
        max_output_tokens: Annotated[
            int,
            Field(
                description="Output token budget for this wait call (default 10000).",
                ge=100,
                le=100_000,
            ),
        ] = 10_000,
        terminate: Annotated[
            bool,
            Field(description="Set true to stop the running exec cell."),
        ] = False,
    ) -> str:
        enforce_allowed_email(
            resolved_emails,
            auth_enabled=auth_enabled,
            allow_all_users=allow_all_users,
        )
        clamped_yield = max(0, min(int(yield_time_ms), MAX_CELL_YIELD_TIME_MS))
        data = await transport.wait(
            cell_id,
            box_name=box,
            yield_time_ms=clamped_yield,
            max_output_tokens=int(max_output_tokens),
            terminate=bool(terminate),
        )
        out_text = str(data["text"])
        if terminate or not _extract_yielded_cell_id(out_text):
            active_processes.pop(cell_id, None)
        return await finish(f"wait:{cell_id}", data)

    @mcp.tool(
        name="list_boxes",
        description=LIST_BOXES_DESCRIPTION,
        annotations={
            "readOnlyHint": True,
            "destructiveHint": False,
            "openWorldHint": False,
        },
        output_schema=None,
    )
    async def list_boxes_tool() -> str:
        enforce_allowed_email(
            resolved_emails,
            auth_enabled=auth_enabled,
            allow_all_users=allow_all_users,
        )
        boxes = await transport.list_boxes(probe_timeout_ms=2_000)
        payload = {
            "default_box": transport.default_box,
            "boxes": boxes,
        }
        return json.dumps(payload, indent=2)

    switched_workdirs: dict[tuple[str, str], str] = {}

    @mcp.tool(
        name="schedule_wakeup",
        description=wakeup_description,
        annotations=tool_annotations,
        output_schema=None,
    )
    async def schedule_wakeup_tool(
        after: Annotated[
            str | None,
            Field(description=_WAKEUP_PARAMS.get("after", "")),
        ] = None,
        at: Annotated[
            str | None,
            Field(description=_WAKEUP_PARAMS.get("at", "")),
        ] = None,
        reason: Annotated[
            str | None,
            Field(description=_WAKEUP_PARAMS.get("reason", "")),
        ] = None,
        ticket: Annotated[
            str | None,
            Field(
                description="Required Mekugi turn wake-up ticket; copy verbatim from the current turn context."
            ),
        ] = None,
    ) -> str:
        enforce_allowed_email(
            resolved_emails,
            auth_enabled=auth_enabled,
            allow_all_users=allow_all_users,
        )
        iso, validated_reason = validate_schedule_wakeup_args(
            after=after,
            at=at,
            reason=reason,
        )
        reason = validated_reason
        if not ticket:
            raise ToolError(
                "schedule_wakeup requires a Mekugi turn wake-up ticket; no wake-up was scheduled"
            )
        if not _TURN_TICKET.fullmatch(ticket):
            raise ToolError("invalid Mekugi wake-up ticket")
        wid = f"w{uuid.uuid4().hex}"
        await transport.record_wakeup(ticket, wid, iso, reason or "")
        return json.dumps({"id": wid, "at": iso})

    @mcp.tool(
        name="switch_project",
        description=switch_description,
        annotations=tool_annotations,
        output_schema=None,
    )
    async def switch_project_tool(
        cwd: Annotated[
            str,
            Field(description=_SWITCH_PARAMS.get("cwd", "")),
        ],
        box: Annotated[
            str | None,
            Field(
                description=(
                    "Optional target devbox name (defaults to the server's configured default box)."
                )
            ),
        ] = None,
        ctx: Context | None = None,
    ) -> str:
        enforce_allowed_email(
            resolved_emails,
            auth_enabled=auth_enabled,
            allow_all_users=allow_all_users,
        )
        if not isinstance(cwd, str):
            raise ValueError("Expected an absolute project directory.")
        cleaned = cwd.strip()
        is_abs = cleaned.startswith("/") or (
            len(cleaned) >= 3
            and cleaned[0].isalpha()
            and cleaned[1] == ":"
            and cleaned[2] in ("/", "\\")
        )
        if not is_abs:
            raise ValueError("Expected an absolute project directory.")
        box_label = (box or getattr(transport, "default_box", "") or "default").strip() or "default"
        session_key = _resolve_session_key(ctx)
        switched_workdirs[(session_key, box_label)] = cleaned
        return f"Project: {cleaned}"

    return mcp


def main() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    host = os.environ.get("MCP_HOST", "0.0.0.0")
    port = int(os.environ.get("MCP_PORT", "8000"))
    mcp = create_mcp_server()
    app = mcp.http_app(path="/mcp", transport="streamable-http")
    uvicorn.run(app, host=host, port=port, log_level="info")


if __name__ == "__main__":
    main()
