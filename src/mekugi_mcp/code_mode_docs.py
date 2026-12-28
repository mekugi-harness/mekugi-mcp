"""Runtime renderer and fallback tool descriptions for Mekugi's code-mode MCP tools."""

from __future__ import annotations

import json
import logging
import os
import textwrap
from dataclasses import dataclass
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_CELL_YIELD_TIME_MS = 10_000
MAX_CELL_YIELD_TIME_MS = 45_000

NESTED_TOOL_BULLETS = """- `await tools.exec_command({ cmd: string, workdir?: string, env?: Record<string, string>, shell?: string, login?: boolean, stdin?: string, tty?: boolean, background?: boolean, timeout_ms?: number, yield_time_ms?: number, max_output_tokens?: number } | { argv: [string, ...string[]], workdir?: string, env?: Record<string, string>, stdin?: string, tty?: boolean, yield_time_ms?: number, max_output_tokens?: number }): Promise<string>`
  (`cmd` and `argv` are mutually exclusive; `argv` spawns directly without a shell, `stdin` writes raw UTF-8 bytes and closes EOF immediately)
- `await tools.wait_command({ session_ids: number[], wait_mode?: "any" | "all", max_output_tokens?: number }): Promise<string>`
- `await tools.write_stdin({ session_id: number, chars?: string, yield_time_ms?: number, max_output_tokens?: number }): Promise<string>`
- `await tools.view_image({ path: string }): Promise<{ image_url: string }>`
- `await tools.apply_patch(patch: string): Promise<string>` (Codex `*** Begin Patch` ... `*** End Patch` format)"""

NESTED_TOOLS_SECTION = f"Nested tools available on `tools`:\n{NESTED_TOOL_BULLETS}"

SBX_HELPER_SECTION = """Docker Cloud Sandboxes lifecycle helpers available on global `sbx`:
- `await sbx.list()`: list active/stopped Docker Cloud Sandboxes (returns `{ box_name, name, uid, display_name, status, image, kits, cpus, memory_mib, labels, ports }`).
- `await sbx.get(name)`: inspect one sandbox by `box_name`, `display_name`, resource `name`, or `uid`.
- `await sbx.create({ image?, kit?, kits?, name?, size?, cpus?, memory_mib?, env?, labels?, pull_policy?, platform?, wait?, timeout_ms? })`: create a sandbox (supports custom container `image` such as `docker.io/yusing/mekugi-dev:latest`, or `kit` like `"shell"`; `size` accepts `"micro"|"small"|"medium"|"large"|"xl"`; waits until running by default). Newly created sandboxes appear automatically in `list_boxes` and can be targeted with `exec({ box: result.box_name, code })`.
- `await sbx.start(name, { wait?, timeout_ms? }?)`: resume a stopped/paused sandbox.
- `await sbx.stop(name, { wait?, timeout_ms? }?)` / `await sbx.pause(name, { wait?, timeout_ms? }?)`: suspend a sandbox in place (preserving memory and disk).
- `await sbx.delete(name, { force? }?)`: permanently delete a sandbox and remove it from `list_boxes`.
- `await sbx.expose_port(name, port)`: expose a TCP port and return its public preview URL."""

MCP_BRIDGE_NOTES = (
    "MCP bridge notes:\n"
    "- `yield_time_ms` is capped at 45000 ms to stay within Gemini Web's tool timeout; "
    "if still running, continue with `wait` using the returned `cell_id`.\n"
    "- This MCP server returns text-only tool results: use `text(...)` for all output. "
    "`image()`, `audio()`, and `generatedImage()` are returned as truncated text placeholders "
    "rather than binary media blocks.\n"
    "- Figures emitted via `figure(spec)` are saved automatically by the MCP server. "
    "To render a saved figure in Mekugi WebUI, include its returned "
    "`[Figure: <title>](mekugi:figure/<id>)` link on its own line in your reply."
)

CODE_MODE_CLIENT_EXAMPLE = """For clients already in code mode (calling MCP tools from JavaScript), keep the outer client code separate from the inner Devbox script. For example:
```js
const cmd = "pwd";
const code = `text(await tools.exec_command(${JSON.stringify({ cmd })}));`;
text(await tools.mcp__Devbox__exec({ code }));
```
Use the MCP tool name exposed by your client (the name above is an example).
`JSON.stringify` safely serializes dynamic arguments into the inner JavaScript source.
For native MCP clients, call `exec` directly with the inner `code` string."""

WAIT_MCP_ADDENDUM = (
    "- Set `terminate: true` to stop the running cell.\n"
    "- Unread output from exited shell sessions is retained for 10 minutes."
)

SHELL_HELPERS_SECTION = """Session shell helpers on `PATH` (ordinary pipes work; options are per-command; run `<cmd> --help` for usage):
- `mfinspect [--json] PATH ...`: outline source as `START-END KIND NAME` before reading ranges (per-file output/errors).
- `mcat [--number] [-n N] [--tail] PATH [START:END ...] ...`: read UTF-8 files or inclusive line ranges (e.g. `mcat src/main.rs 100:150`; batch up to 16; `-n N` caps rows; `--tail` reads last N, default 10).
- `msymbol [--workspace ROOT] (def|refs) PATH [LINE] SYMBOL [N] ...`: resolve defs/refs (`LINE` for locals/ambiguous, `N` for occurrence; batchable; Rust analysis is offline and may be incomplete).
- `mrun (-n N|--max-tokens N) [--head|--tail] [--] CMD [ARG...]`: keep a bounded foreground window (default tail; discarded output is unrecoverable; use native waits for background/interactive)."""

ASYNC_USER_SECTION = """Async user communication:
- `request_user_input_async({ questions: [{ question, header?, options?: [{ label, description?, preview?, preview_figure?, recommended? }] }] })`: ask structured questions without blocking the turn (returns `{"ids":[...]}`; replies arrive in `<question_answers>[...]</question_answers>`).
- `send_message_to_user_async({ message })`: send a concise non-blocking update, blocker, or mid-turn answer (never questions or final answers).
- `schedule_wakeup({ after?, at?, reason? })`: wake this thread once when idle, even after restart (pass exactly one of `after` like `30s`/`5m`/`24h`/`2d` or RFC 3339 `at`; optional `reason` label).
- `switch_project({ cwd })`: move this thread to another absolute project directory from the next step, including resume."""

FS_HELPER_SECTION = """Global `fs` and `utils` helpers (Node.js `fs/promises` semantics, relative to devbox workdir):
- `await fs.readFile(path, "utf8" | "base64" | { encoding: "utf8" | "base64" })`
- `await fs.writeFile(path, data, "utf8" | "base64" | { encoding?, flag?: "w" | "wx", mode? }?)`
- `await fs.rename(oldPath, newPath)`, `await fs.copyFile(src, dest)`, `await fs.rm(path, { recursive?, force? }?)`, `await fs.mkdir(path, { recursive?, mode? }?)`, `await fs.chmod(path, mode)`
- `await utils.replaceFile(path, transform | oldText, newText, opts?)`, `utils.replaceText(content, oldText, newText, opts?)`, `await utils.updateJson(path, updater)`"""

EXEC_SUMMARY_LINE = (
    "Run shell commands, read/edit code and repository files, run git/tests/builds, "
    "inspect logs, debug apps, and deploy services on persistent remote Linux/macOS "
    "devboxes and Docker sandboxes via JavaScript code mode."
)

WAIT_SUMMARY_LINE = (
    "Wait on a running remote devbox `exec` cell, read its next output page, or terminate it."
)

EXEC_TOOL_DESCRIPTION = (
    f"""{EXEC_SUMMARY_LINE}
- Pass raw JavaScript in `code` (no Markdown fences). Each call runs as an async module in a fresh V8 isolate without Node, network, or console.
- Call nested tools on the global `tools` object:
"""
    + textwrap.indent(NESTED_TOOL_BULLETS, "  ")
    + "\n\n"
    + FS_HELPER_SECTION
    + "\n\n"
    + SHELL_HELPERS_SECTION
    + "\n\n"
    + ASYNC_USER_SECTION
    + """
- Optional first-line pragma: `// @exec: {"yield_time_ms": 10000, "max_output_tokens": 10000}`.
- Global helpers: `text(value)`, `image(dataUrlOrItem)`, `exit()`, `figure(spec)`, `store(key, value)`, `load(key)`, `notify(value)`, `yield_control()`, `setTimeout`, `clearTimeout`, `ALL_TOOLS`.
- `figure(spec)`: diagrams, charts, timelines, tables, cards, status, PRs, reports. Prefer over Mermaid/ASCII/Markdown; call `text(figure.help())` first. When it prints `[Figure: <title>](mekugi:figure/<id>)`, include that link on its own line in your reply.
- Always print results you want returned with `text(...)`.
- If the script is still running after `yield_time_ms` (capped at 45000 ms), the response includes a `cell_id`; continue with `wait` (pass `cell_id` as a string, e.g. `"25"`)."""
    + "\n\n"
    + CODE_MODE_CLIENT_EXAMPLE
)

WAIT_TOOL_DESCRIPTION = """Wait on a running `exec` cell, read its next output page, or terminate it.
- Pass `cell_id` as a string (e.g. `"25"`, not `25`) from a previous `exec` or `wait` response.
- Set `terminate: true` to stop the running cell.
- For a running shell `session_id` inside a completed cell, poll `tools.write_stdin` inside `exec` instead (unread output after process exit is retained for 10 minutes)."""


@dataclass(frozen=True)
class ExtractedCodeModeDocs:
    source_repo: str
    source_ref: str
    exec_description_template: str
    wait_description_template: str
    image_helper_description: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ExtractedCodeModeDocs:
        return cls(
            source_repo=str(data["source_repo"]),
            source_ref=str(data["source_ref"]),
            exec_description_template=str(data["exec_description_template"]),
            wait_description_template=str(data["wait_description_template"]),
            image_helper_description=str(data["image_helper_description"]),
        )


def render_tool_descriptions(
    docs: ExtractedCodeModeDocs,
    *,
    default_exec_yield_time_ms: int = DEFAULT_CELL_YIELD_TIME_MS,
    sbx_enabled: bool = False,
) -> tuple[str, str]:
    """Render Mekugi's extracted templates into MCP exec and wait tool descriptions."""
    exec_body = (
        docs.exec_description_template.replace(
            "{{ default_exec_yield_time_ms }}", str(default_exec_yield_time_ms)
        )
        .replace("{{ image_helper }}", docs.image_helper_description)
        .replace(
            "{{ all_tools }}",
            "- `ALL_TOOLS`: metadata for the enabled nested tools as `{ name, description }` entries.",
        )
        .strip()
    )
    first_line, sep, rest = exec_body.partition("\n")
    if first_line.strip().lower().startswith("run javascript code"):
        exec_body = f"{EXEC_SUMMARY_LINE}{sep}{rest}" if sep else EXEC_SUMMARY_LINE
    elif not first_line.startswith(EXEC_SUMMARY_LINE):
        exec_body = f"{EXEC_SUMMARY_LINE}\n{exec_body}"

    sections = [exec_body]
    if "### `fs`" not in exec_body and "fs.readFile(" not in exec_body:
        sections.append(FS_HELPER_SECTION)
    sections.append(NESTED_TOOLS_SECTION)
    sections.append(SHELL_HELPERS_SECTION)
    sections.append(ASYNC_USER_SECTION)
    if sbx_enabled:
        sections.append(SBX_HELPER_SECTION)
    sections.extend((MCP_BRIDGE_NOTES, CODE_MODE_CLIENT_EXAMPLE))
    exec_description = "\n\n".join(sections)
    wait_body = docs.wait_description_template.strip()
    if wait_body.startswith("- "):
        wait_body = f"{WAIT_SUMMARY_LINE}\n{wait_body}"
    wait_description = f"{wait_body}\n{WAIT_MCP_ADDENDUM}"
    return exec_description, wait_description


def load_extracted_docs_file(path: str | Path) -> ExtractedCodeModeDocs | None:
    p = Path(path)
    if not p.is_file():
        return None
    data = json.loads(p.read_text(encoding="utf-8"))
    return ExtractedCodeModeDocs.from_dict(data)


def resolve_mcp_tool_descriptions(
    *,
    docs_path: str | None = None,
    default_exec_yield_time_ms: int = DEFAULT_CELL_YIELD_TIME_MS,
    sbx_enabled: bool = False,
) -> tuple[str, str, str | None]:
    """Resolve (exec_description, wait_description, source_ref) from static file or fallback."""
    resolved_path = docs_path or os.environ.get("CODE_MODE_DOCS_PATH", "").strip()
    if resolved_path:
        try:
            docs = load_extracted_docs_file(resolved_path)
            if docs is not None:
                exec_desc, wait_desc = render_tool_descriptions(
                    docs,
                    default_exec_yield_time_ms=default_exec_yield_time_ms,
                    sbx_enabled=sbx_enabled,
                )
                return exec_desc, wait_desc, docs.source_ref
        except Exception as exc:
            logger.warning("Failed to load code-mode docs from %s: %s", resolved_path, exc)
    exec_fallback = (
        f"{EXEC_TOOL_DESCRIPTION}\n\n{SBX_HELPER_SECTION}"
        if sbx_enabled
        else EXEC_TOOL_DESCRIPTION
    )
    return exec_fallback, WAIT_TOOL_DESCRIPTION, None


async def fetch_devbox_tool_descriptions(
    *,
    cluster_transport: Any,
    default_exec_yield_time_ms: int = DEFAULT_CELL_YIELD_TIME_MS,
    timeout_s: float = 2.0,
    sbx_enabled: bool = False,
) -> tuple[str, str, str] | None:
    """Asynchronously fetch and render live code-mode docs from the default devbox."""
    try:
        raw = await cluster_transport.fetch_code_mode_docs(
            None, int(max(0.2, timeout_s) * 1000)
        )
        if raw is None:
            return None
        docs = ExtractedCodeModeDocs.from_dict(raw)
        exec_desc, wait_desc = render_tool_descriptions(
            docs,
            default_exec_yield_time_ms=default_exec_yield_time_ms,
            sbx_enabled=sbx_enabled,
        )
        return exec_desc, wait_desc, docs.source_ref
    except Exception as exc:
        logger.debug("Could not refresh code-mode docs via cluster transport: %s", exc)
        return None
