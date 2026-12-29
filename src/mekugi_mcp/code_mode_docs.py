"""Canonical MCP tool specs derived directly from Mekugi's compiled crates."""

from __future__ import annotations

from typing import Any

from mekugi_mcp._transport import canonical_mcp_tool_specs

DEFAULT_CELL_YIELD_TIME_MS = 10_000
MAX_CELL_YIELD_TIME_MS = 25_000

_DEFAULT_SPECS = canonical_mcp_tool_specs(
    default_exec_yield_time_ms=DEFAULT_CELL_YIELD_TIME_MS,
    sbx_enabled=False,
)
EXEC_TOOL_DESCRIPTION: str = _DEFAULT_SPECS["exec_description"]
WAIT_TOOL_DESCRIPTION: str = _DEFAULT_SPECS["wait_description"]
EXEC_SUMMARY_LINE: str = EXEC_TOOL_DESCRIPTION.splitlines()[0]
WAIT_SUMMARY_LINE: str = WAIT_TOOL_DESCRIPTION.splitlines()[0]


def resolve_mcp_tool_specs(
    *,
    default_exec_yield_time_ms: int = DEFAULT_CELL_YIELD_TIME_MS,
    sbx_enabled: bool = False,
) -> dict[str, Any]:
    """Return canonical MCP tool descriptions and parameter docs from Mekugi."""
    return canonical_mcp_tool_specs(
        default_exec_yield_time_ms=default_exec_yield_time_ms,
        sbx_enabled=sbx_enabled,
    )


def resolve_mcp_tool_descriptions(
    *,
    docs_path: str | None = None,
    default_exec_yield_time_ms: int = DEFAULT_CELL_YIELD_TIME_MS,
    sbx_enabled: bool = False,
) -> tuple[str, str, str]:
    """Return (exec_description, wait_description, source_ref) from Mekugi."""
    del docs_path
    specs = resolve_mcp_tool_specs(
        default_exec_yield_time_ms=default_exec_yield_time_ms,
        sbx_enabled=sbx_enabled,
    )
    return specs["exec_description"], specs["wait_description"], "compiled-codex-tools"
