"""FastMCP server exposing Mekugi's functions.exec, wait, and list_boxes over Streamable HTTP.

All multi-box transport, keep-alive connection pooling/multiplexing, health probing,
and stateless cell routing live in the Rust extension (mekugi_mcp._transport).
Python stays focused on FastMCP tool registration, Google OAuth, and schema sanitization.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import logging
import os
import re
import time
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any

import uvicorn
from fastmcp import Context, FastMCP
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from fastmcp.tools.base import Tool
from pydantic import Field
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from mekugi_mcp._transport import ClusterTransport
from mekugi_mcp.auth import (
    build_google_auth_provider,
    enforce_allowed_email,
    parse_allowed_emails,
)
from mekugi_mcp.code_mode_docs import (
    DEFAULT_CELL_YIELD_TIME_MS,
    MAX_CELL_YIELD_TIME_MS,
    fetch_devbox_tool_descriptions,
    resolve_mcp_tool_descriptions,
)
from mekugi_mcp.schema_sanitizer import GeminiSchemaSanitizerMiddleware

logger = logging.getLogger(__name__)

_FIGURE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{4,64}$")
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

DOCS_REFRESH_TTL_S = 30.0
DOCS_RETRY_BACKOFF_S = 10.0

SERVER_INSTRUCTIONS = """You are connected to one or more persistent remote Linux/macOS devboxes and Docker sandboxes for running shell commands, reading/editing repository and system files, running git/tests/builds, debugging, and deploying services via Mekugi's V8 code-mode runtime (`codex-code-mode-host`).
Use `list_boxes` to inspect available devboxes, their health, labels, and default selection.
Use `exec` to run JavaScript that uses global `fs`/`utils`, `figure(spec)`, and nested `tools` (`exec_command`, `wait_command`, `write_stdin`, `apply_patch`) in the target box's default working directory (check `list_boxes` for configured `workdir`, or pass `workdir` explicitly).
Pass optional `box` to `exec` to target a specific machine (omitting `box` routes to the server's default box).
Always pass values you want returned to `text(...)`. When `figure(spec)` prints `[Figure: <title>](mekugi:figure/<id>)`, include that link on its own line in your reply.
If a script yields with a `cell_id`, poll or terminate it with `wait` (`cell_id` must be a string; namespaced `<box>:<cell_id>` IDs route automatically).
Use `request_user_input_async` for non-blocking structured questions and `send_message_to_user_async` for concise mid-turn updates or blockers (never questions or final answers).
Use `schedule_wakeup` to wake this thread once when idle (after a delay or at an RFC 3339 timestamp), and `switch_project` to move this thread to another absolute project directory."""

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
        default_box
        if default_box is not None
        else os.environ.get("DEFAULT_BOX", "").strip()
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

    fallback_url = (
        os.environ.get("DEVBOX_URL", "").strip() or "grpc://devbox:50052"
    ).rstrip("/")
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
        build_google_auth_provider()
        if (use_env_auth and auth_provider is None)
        else auth_provider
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
        no_confirmation_gate = (
            os.environ.get("NO_CONFIRMATION_GATE", "true").strip().lower()
            not in ("0", "false", "no")
        )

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

    static_docs_path = docs_path or os.environ.get("CODE_MODE_DOCS_PATH", "").strip() or None
    sbx_enabled = bool(getattr(transport, "sbx_enabled", False))
    exec_description, wait_description, docs_source_ref = resolve_mcp_tool_descriptions(
        docs_path=static_docs_path,
        default_exec_yield_time_ms=DEFAULT_CELL_YIELD_TIME_MS,
        sbx_enabled=sbx_enabled,
    )
    docs_state: dict[str, Any] = {
        "exec": exec_description,
        "wait": wait_description,
        "ref": docs_source_ref,
        "last_attempt_at": time.monotonic() if docs_source_ref is not None else 0.0,
    }

    class _LiveCodeModeDocsMiddleware(Middleware):
        """Refreshes exec/wait descriptions from the default devbox via Rust keep-alive transport."""

        async def on_list_tools(
            self,
            context: MiddlewareContext[Any],
            call_next: CallNext[Any, Sequence[Tool]],
        ) -> Sequence[Tool]:
            now = time.monotonic()
            elapsed = now - float(docs_state["last_attempt_at"])
            retry_interval = DOCS_REFRESH_TTL_S if docs_state["ref"] is not None else DOCS_RETRY_BACKOFF_S
            should_refresh = static_docs_path is None and (
                docs_state["last_attempt_at"] == 0.0 or elapsed >= retry_interval
            )
            if should_refresh:
                refreshed = await fetch_devbox_tool_descriptions(
                    cluster_transport=transport,
                    default_exec_yield_time_ms=DEFAULT_CELL_YIELD_TIME_MS,
                    sbx_enabled=sbx_enabled,
                )
                docs_state["last_attempt_at"] = time.monotonic()
                if refreshed is not None:
                    docs_state["exec"], docs_state["wait"], docs_state["ref"] = refreshed
            tools = await call_next(context)
            updated: list[Tool] = []
            for tool in tools:
                if tool.name == "exec" and docs_state["exec"]:
                    tool = tool.model_copy(update={"description": docs_state["exec"]})
                elif tool.name == "wait" and docs_state["wait"]:
                    tool = tool.model_copy(update={"description": docs_state["wait"]})
                updated.append(tool)
            return updated

    mcp = FastMCP(
        name="mekugi-devbox",
        instructions=SERVER_INSTRUCTIONS,
        auth=resolved_auth,  # type: ignore[arg-type]
        middleware=[_LiveCodeModeDocsMiddleware(), GeminiSchemaSanitizerMiddleware()],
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
                    "code_mode_docs_ref": docs_state["ref"],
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
                description="Wait time in ms before yielding a running cell_id (default 10000, max 45000).",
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
        fig_note = _store_figures(data.get("figures") or (), figure_dir)
        return f"{out_text}\n{fig_note}" if fig_note else out_text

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
                description="Wait time in ms before yielding more output (default 10000, max 45000).",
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
        fig_note = _store_figures(data.get("figures") or (), figure_dir)
        return f"{out_text}\n{fig_note}" if fig_note else out_text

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

    question_counter = itertools.count(1)
    wakeup_counter = itertools.count(1)
    switched_workdirs: dict[tuple[str, str], str] = {}

    @mcp.tool(
        name="request_user_input_async",
        description=(
            "Ask the user one or more structured questions without blocking the turn. "
            "Returns session-unique question IDs; replies arrive in <question_answers>[...]</question_answers>."
        ),
        annotations=tool_annotations,
        output_schema=None,
    )
    async def request_user_input_async_tool(
        questions: Annotated[
            list[dict[str, Any]],
            Field(
                description="One or more questions: { question, header?, options?: [{ label, description?, preview?, preview_figure?, recommended? }] }.",
                min_length=1,
            ),
        ],
    ) -> str:
        enforce_allowed_email(
            resolved_emails,
            auth_enabled=auth_enabled,
            allow_all_users=allow_all_users,
        )
        if not isinstance(questions, list) or not questions:
            raise ValueError("request_user_input_async requires a non-empty questions list")
        ids: list[str] = []
        preview_figures: dict[str, str] = {}
        for idx, q in enumerate(questions):
            if not isinstance(q, dict):
                raise ValueError(f"questions[{idx}] must be an object")
            q_text = q.get("question")
            if not isinstance(q_text, str) or not q_text.strip():
                raise ValueError(f"questions[{idx}].question must be a non-empty string")
            header = q.get("header")
            if header is not None and not isinstance(header, str):
                raise ValueError(f"questions[{idx}].header must be a string")
            options = q.get("options")
            qid = f"q{next(question_counter)}"
            if options is not None:
                if not isinstance(options, list) or not options:
                    raise ValueError(f"questions[{idx}].options must be a non-empty list")
                recommended_count = 0
                for opt_idx, opt in enumerate(options):
                    if not isinstance(opt, dict):
                        raise ValueError(f"questions[{idx}].options[{opt_idx}] must be an object")
                    label = opt.get("label")
                    if not isinstance(label, str) or not label.strip():
                        raise ValueError(
                            f"questions[{idx}].options[{opt_idx}].label must be a non-empty string"
                        )
                    has_preview = opt.get("preview") is not None
                    has_preview_fig = opt.get("preview_figure") is not None
                    if has_preview and has_preview_fig:
                        raise ValueError(
                            f"questions[{idx}].options[{opt_idx}] cannot set both preview and preview_figure"
                        )
                    if has_preview_fig:
                        fig_val = opt["preview_figure"]
                        if not isinstance(fig_val, dict):
                            raise ValueError(
                                f"questions[{idx}].options[{opt_idx}].preview_figure must be an object"
                            )
                        if fig_val.get("type") == "report":
                            raise ValueError(
                                f"questions[{idx}].options[{opt_idx}].preview_figure must be a leaf figure (no report)"
                            )
                        preview_figures[f"{qid}:{opt_idx}"] = json.dumps(fig_val)
                    if opt.get("recommended") is True:
                        recommended_count += 1
                if recommended_count > 1:
                    raise ValueError(
                        f"questions[{idx}] may mark at most one option as recommended"
                    )
            ids.append(qid)
        payload: dict[str, Any] = {"ids": ids}
        if preview_figures:
            payload["preview_figures"] = preview_figures
        return json.dumps(payload)

    @mcp.tool(
        name="send_message_to_user_async",
        description=(
            "Send a concise update, critical blocker, direction-changing finding, or brief answer "
            "to a mid-turn user question or status request without ending the turn. "
            "Do not send questions (use request_user_input_async) or final answers here."
        ),
        annotations=tool_annotations,
        output_schema=None,
    )
    async def send_message_to_user_async_tool(
        message: Annotated[
            str,
            Field(description="The concise update, blocker, or answer to send to the user."),
        ],
    ) -> str:
        enforce_allowed_email(
            resolved_emails,
            auth_enabled=auth_enabled,
            allow_all_users=allow_all_users,
        )
        if not isinstance(message, str) or not message.strip():
            raise ValueError("send_message_to_user_async requires a non-empty message")
        return json.dumps({"accepted": True})

    @mcp.tool(
        name="schedule_wakeup",
        description=(
            "Wake a connected Mekugi thread once when idle. Gemini requires the "
            "current turn’s ticket; standalone Gemini Web cannot resume a thread. "
            "Use after or at for a user-requested follow-up. No new user input."
        ),
        annotations=tool_annotations,
        output_schema=None,
    )
    async def schedule_wakeup_tool(
        after: Annotated[
            str | None,
            Field(description="Delay: e.g. 30s, 5m, 24h, 2d."),
        ] = None,
        at: Annotated[
            str | None,
            Field(description="RFC 3339 timestamp with offset."),
        ] = None,
        reason: Annotated[
            str | None,
            Field(description="Optional reminder label, not a prompt (512 bytes max)."),
        ] = None,
        ticket: Annotated[
            str | None,
            Field(description="Copy this turn's Mekugi wake-up ticket verbatim when supplied."),
        ] = None,
    ) -> str:
        enforce_allowed_email(
            resolved_emails,
            auth_enabled=auth_enabled,
            allow_all_users=allow_all_users,
        )
        if reason is not None and (
            not isinstance(reason, str) or not reason.strip() or len(reason.encode("utf-8")) > 512
        ):
            raise ValueError("reason must be 1-512 bytes of nonblank text")
        has_after = after is not None
        has_at = at is not None
        if has_after == has_at:
            raise ValueError("provide exactly one of after or at")
        now = datetime.now(UTC)
        if has_after:
            if not isinstance(after, str) or len(after) < 2:
                raise ValueError("use a positive integer followed by s, m, h or d")
            unit_map = {"s": 1, "m": 60, "h": 3600, "d": 86400}
            unit = unit_map.get(after[-1])
            num_part = after[:-1]
            if unit is None or not num_part.isdigit():
                raise ValueError("use a positive integer followed by s, m, h or d")
            amount = int(num_part)
            if amount <= 0:
                raise ValueError("use a positive integer followed by s, m, h or d")
            try:
                due = now + timedelta(seconds=amount * unit)
            except OverflowError as exc:
                raise ValueError("use a positive integer followed by s, m, h or d") from exc
        else:
            assert at is not None
            if not isinstance(at, str) or not at.strip():
                raise ValueError("invalid RFC 3339 timestamp")
            raw_at = at.strip()
            if raw_at.endswith(("Z", "z")):
                raw_at = raw_at[:-1] + "+00:00"
            try:
                parsed = datetime.fromisoformat(raw_at)
            except ValueError as exc:
                raise ValueError("invalid RFC 3339 timestamp") from exc
            if parsed.tzinfo is None:
                raise ValueError("RFC 3339 timestamp must include a timezone offset")
            due = parsed.astimezone(UTC)
        if due <= now:
            raise ValueError("wake-up must be in the future")
        iso = due.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        if ticket is not None:
            if not re.fullmatch(r"[a-f0-9]{24}:[a-f0-9]{32}", ticket):
                raise ValueError("invalid Mekugi wake-up ticket")
            wid = f"w{uuid.uuid4().hex}"
            await transport.record_wakeup(ticket, wid, iso, reason or "")
        else:
            wid = f"w{next(wakeup_counter)}"
        return json.dumps({"id": wid, "at": iso})

    @mcp.tool(
        name="switch_project",
        description=(
            "Move this thread to another project from the next step, including resume. "
            "Call alone before any recorded workspace edit, after shells and cells finish. "
            "For one command use workdir."
        ),
        annotations=tool_annotations,
        output_schema=None,
    )
    async def switch_project_tool(
        cwd: Annotated[
            str,
            Field(description="Absolute directory."),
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
