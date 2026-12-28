//! Single-source-of-truth Code Mode MCP tool definitions, descriptions, and
//! argument validators derived directly from Mekugi's `codex-tools` and
//! `codex-code-mode` crates.

use std::collections::BTreeMap;
use std::fmt::Write;

use codex_code_mode::{ToolCatalogFormat, ToolDefinition, render_code_mode_signature};
use codex_tools::code_mode_mcp_contract::{
    ExecCommandSpecOptions, SHELL_HELPERS, build_mcp_exec_tool_description,
    create_exec_command_tool, create_wait_command_tool, create_write_stdin_tool,
    default_request_user_input_async_tool_spec, mcp_shell_guidance, schedule_wakeup_tool_spec,
    send_message_to_user_async_tool_spec, switch_project_tool_spec,
    validate_schedule_wakeup_args as mekugi_validate_schedule_wakeup_args, wait_tool_spec,
};
use codex_tools::{ToolSpec, collect_code_mode_tool_definitions};
use serde_json::{Value, json};

use crate::box_client::CodeModeDocs;
use crate::cells::tool;
use crate::sbx::preamble::SBX_TOOL_NAME;

const EXEC_SUMMARY_LINE: &str = "Run shell commands, read/edit code and repository files, run git/tests/builds, inspect logs, debug apps, and deploy services on persistent remote Linux/macOS devboxes and Docker sandboxes via JavaScript code mode.";

const MCP_BRIDGE_NOTES: &str = "MCP bridge notes:\n\
- `yield_time_ms` is capped at 45000 ms to stay within Gemini Web's tool timeout; if still running, continue with `wait` using the returned `cell_id`.\n\
- This MCP server returns text-only tool results: use `text(...)` for all output. `image()`, `audio()`, and `generatedImage()` are returned as truncated text placeholders rather than binary media blocks.\n\
- Figures emitted via `figure(spec)` are saved automatically by the MCP server. To render a saved figure in Mekugi WebUI, include its returned `[Figure: <title>](mekugi:figure/<id>)` link on its own line in your reply.";

const SBX_HELPER_SECTION: &str = "Docker Cloud Sandboxes lifecycle helpers available on global `sbx`:\n\
- `await sbx.list()`: list active/stopped Docker Cloud Sandboxes (returns `{ box_name, name, uid, display_name, status, image, kits, cpus, memory_mib, labels, ports }`).\n\
- `await sbx.get(name)`: inspect one sandbox by `box_name`, `display_name`, resource `name`, or `uid`.\n\
- `await sbx.create({ image?, kit?, kits?, name?, size?, cpus?, memory_mib?, env?, labels?, pull_policy?, platform?, wait?, timeout_ms? })`: create a sandbox (supports custom container `image` such as `docker.io/yusing/mekugi-dev:latest`, or `kit` like \"shell\"; `size` accepts \"micro\"|\"small\"|\"medium\"|\"large\"|\"xl\"; waits until running by default). Newly created sandboxes appear automatically in `list_boxes` and can be targeted with `exec({ box: result.box_name, code })`.\n\
- `await sbx.start(name, { wait?, timeout_ms? }?)`: resume a stopped/paused sandbox.\n\
- `await sbx.stop(name, { wait?, timeout_ms? }?)` / `await sbx.pause(name, { wait?, timeout_ms? }?)`: suspend a sandbox in place (preserving memory and disk).\n\
- `await sbx.delete(name, { force? }?)`: permanently delete a sandbox and remove it from `list_boxes`.\n\
- `await sbx.expose_port(name, port)`: expose a TCP port and return its public preview URL.";

const CODE_MODE_CLIENT_EXAMPLE: &str = "For clients already in code mode (calling MCP tools from JavaScript), keep the outer client code separate from the inner Devbox script. For example:\n\
```js\n\
const cmd = \"pwd\";\n\
const code = `text(await tools.exec_command(${JSON.stringify({ cmd })}));`;\n\
text(await tools.mcp__Devbox__exec({ code }));\n\
```\n\
Use the MCP tool name exposed by your client (the name above is an example).\n\
`JSON.stringify` safely serializes dynamic arguments into the inner JavaScript source.\n\
For native MCP clients, call `exec` directly with the inner `code` string.";

const WAIT_MCP_ADDENDUM: &str =
    "- Unread output from exited shell sessions is retained for 10 minutes.";

const SCHEDULE_WAKEUP_MCP_ADDENDUM: &str =
    " Gemini requires this turn's ticket (standalone Gemini Web cannot resume). No new user input.";

/// Canonical MCP tool descriptions and parameter docs derived from Mekugi.
#[derive(Debug, Clone)]
pub struct CanonicalMcpToolSpecs {
    pub exec_description: String,
    pub wait_description: String,
    pub schedule_wakeup_description: String,
    pub schedule_wakeup_params: BTreeMap<String, String>,
    pub switch_project_description: String,
    pub switch_project_params: BTreeMap<String, String>,
}

fn spec_to_definition(spec: &ToolSpec) -> ToolDefinition {
    collect_code_mode_tool_definitions([spec], None, ToolCatalogFormat::Structured)
        .into_iter()
        .next()
        .expect("canonical Mekugi ToolSpec must convert to Code Mode ToolDefinition")
}

fn add_schema_property(def: &mut ToolDefinition, key: &str, value: Value) {
    if let Some(props) = def
        .input_schema
        .as_mut()
        .and_then(|s| s.get_mut("properties"))
        .and_then(Value::as_object_mut)
    {
        props.insert(key.to_string(), value);
    }
}

fn remove_required(def: &mut ToolDefinition, key: &str) {
    if let Some(obj) = def.input_schema.as_mut().and_then(Value::as_object_mut) {
        let is_empty = if let Some(req) = obj.get_mut("required").and_then(Value::as_array_mut) {
            req.retain(|v| v.as_str() != Some(key));
            req.is_empty()
        } else {
            false
        };
        if is_empty {
            obj.remove("required");
        }
    }
}

fn shell_helpers_guidance() -> String {
    if let Some(path) = std::env::var_os("PATH") {
        let detected = mcp_shell_guidance(&path);
        if !detected.is_empty() {
            return detected;
        }
    }
    let mut description = String::from(
        "\n\n### Session shell helpers\n\nShell commands on `PATH` (ordinary pipes work; options are per-command; run `<cmd> --help` for usage).",
    );
    for (name, summary) in SHELL_HELPERS {
        if *name != "mchanges" {
            let _ = write!(description, "\n- {summary}");
        }
    }
    description
}

/// Nested tool definitions for devbox cells, derived from Mekugi's canonical
/// specs with only devbox-bridge extensions added (`argv`, `stdin`, `env`,
/// `yield_time_ms` on `exec_command`; `terminate` on `write_stdin`;
/// `apply_patch`).
///
/// `wait_command` and `write_stdin` intentionally keep `pauses_cell_deadline = false`
/// so long shell waits yield a `cell_id` within the 45s MCP timeout cap.
pub fn devbox_nested_tool_definitions() -> Vec<ToolDefinition> {
    let mut exec_spec = create_exec_command_tool(ExecCommandSpecOptions {
        allow_tty: true,
        include_approval_parameters: false,
        exec_permission_approvals_enabled: false,
        include_environment_id: false,
        include_windows_shell_guidance: false,
        has_powershell: false,
    });
    if let ToolSpec::Function(ref mut f) = exec_spec {
        f.description.push_str(&shell_helpers_guidance());
    }
    let mut exec_def = spec_to_definition(&exec_spec);
    exec_def.pauses_cell_deadline = true;
    add_schema_property(
        &mut exec_def,
        "argv",
        json!({
            "type": "array",
            "items": {"type": "string"},
            "minItems": 1,
            "description": "Direct executable and arguments spawned without a shell (mutually exclusive with cmd; argv[0] resolves via PATH)."
        }),
    );
    add_schema_property(
        &mut exec_def,
        "stdin",
        json!({
            "type": "string",
            "description": "Optional raw UTF-8 bytes written to child stdin before closing EOF immediately."
        }),
    );
    add_schema_property(
        &mut exec_def,
        "env",
        json!({
            "type": "object",
            "additionalProperties": {"type": "string"},
            "description": "Optional environment variable overrides for the spawned process."
        }),
    );
    add_schema_property(
        &mut exec_def,
        "yield_time_ms",
        json!({
            "type": "number",
            "description": "Wait time in ms before returning a running session_id."
        }),
    );
    remove_required(&mut exec_def, "cmd");
    if let Some(obj) = exec_def
        .input_schema
        .as_mut()
        .and_then(Value::as_object_mut)
    {
        obj.insert(
            "oneOf".to_string(),
            json!([{"required": ["cmd"]}, {"required": ["argv"]}]),
        );
    }

    let mut wait_def = spec_to_definition(&create_wait_command_tool());
    wait_def.pauses_cell_deadline = false;

    let mut write_def = spec_to_definition(&create_write_stdin_tool());
    write_def.pauses_cell_deadline = false;
    add_schema_property(
        &mut write_def,
        "terminate",
        json!({
            "type": "boolean",
            "description": "Terminate the running shell session and return buffered output (default false)."
        }),
    );
    remove_required(&mut write_def, "chars");

    let apply_patch_def = tool(
        "apply_patch",
        "Applies a Codex patch (*** Begin Patch ... *** End Patch) to files in the devbox.",
        None,
        false,
    );

    vec![exec_def, wait_def, write_def, apply_patch_def]
}

/// Nested tool definitions for Docker Cloud Sandbox cells.
pub fn sandbox_nested_tool_definitions() -> Vec<ToolDefinition> {
    let mut defs = devbox_nested_tool_definitions();
    let sbx_schema = json!({
        "type": "object",
        "properties": {
            "op": {"type": "string"}
        },
        "required": ["op"],
        "additionalProperties": true
    });
    defs.push(tool(
        SBX_TOOL_NAME,
        "Docker Cloud Sandboxes lifecycle API.",
        Some(sbx_schema),
        false,
    ));
    defs
}

/// Async user communication tool definitions derived from Mekugi with the
/// optional MCP `ticket` parameter added.
pub fn async_user_tool_definitions() -> Vec<ToolDefinition> {
    let ticket_schema = json!({
        "type": "string",
        "description": "Copy this turn's Mekugi ticket verbatim when supplied."
    });
    let mut ask = spec_to_definition(&default_request_user_input_async_tool_spec());
    add_schema_property(&mut ask, "ticket", ticket_schema.clone());
    ask.pauses_cell_deadline = false;

    let mut msg = spec_to_definition(&send_message_to_user_async_tool_spec());
    add_schema_property(&mut msg, "ticket", ticket_schema);
    msg.pauses_cell_deadline = false;

    vec![ask, msg]
}

fn extract_param_descriptions(spec: &ToolSpec) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let ToolSpec::Function(f) = spec else {
        return out;
    };
    let Ok(Value::Object(root)) = serde_json::to_value(&f.parameters) else {
        return out;
    };
    let Some(Value::Object(properties)) = root.get("properties") else {
        return out;
    };
    for (name, schema) in properties {
        if let Some(desc) = schema.get("description").and_then(Value::as_str) {
            out.insert(name.clone(), desc.to_string());
        }
    }
    out
}

fn spec_description(spec: &ToolSpec) -> String {
    match spec {
        ToolSpec::Function(f) => f.description.clone(),
        _ => String::new(),
    }
}

/// Renders all top-level MCP tool descriptions and parameter docs directly from
/// Mekugi's `codex-tools` and `codex-code-mode`.
pub fn render_mcp_tool_specs(
    default_exec_yield_time_ms: u64,
    sbx_enabled: bool,
) -> CanonicalMcpToolSpecs {
    let mut nested = devbox_nested_tool_definitions();
    nested.extend(async_user_tool_definitions());
    for def in &mut nested {
        if let Some(obj) = def.input_schema.as_mut().and_then(Value::as_object_mut) {
            obj.remove("oneOf");
        }
        def.signature = Some(render_code_mode_signature(def));
    }

    let canonical_exec = build_mcp_exec_tool_description(&nested, default_exec_yield_time_ms);

    let mut sections = vec![EXEC_SUMMARY_LINE.to_string(), canonical_exec];
    if sbx_enabled {
        sections.push(SBX_HELPER_SECTION.to_string());
    }
    sections.push(MCP_BRIDGE_NOTES.to_string());
    sections.push(CODE_MODE_CLIENT_EXAMPLE.to_string());
    let exec_description = sections.join("\n\n");

    let wait_spec = wait_tool_spec();
    let wait_description = format!(
        "{}\n{WAIT_MCP_ADDENDUM}",
        spec_description(&wait_spec).trim()
    );

    let wakeup_spec = schedule_wakeup_tool_spec();
    let schedule_wakeup_description = format!(
        "{}{SCHEDULE_WAKEUP_MCP_ADDENDUM}",
        spec_description(&wakeup_spec).trim()
    );
    let schedule_wakeup_params = extract_param_descriptions(&wakeup_spec);

    let switch_spec = switch_project_tool_spec();
    let switch_project_description = spec_description(&switch_spec);
    let switch_project_params = extract_param_descriptions(&switch_spec);

    CanonicalMcpToolSpecs {
        exec_description,
        wait_description,
        schedule_wakeup_description,
        schedule_wakeup_params,
        switch_project_description,
        switch_project_params,
    }
}

/// Validates `schedule_wakeup` arguments using Mekugi's canonical validator.
pub fn validate_schedule_wakeup_args(args: Value) -> Result<(String, Option<String>), String> {
    let (due, reason) = mekugi_validate_schedule_wakeup_args(args)?;
    let iso = due.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    Ok((iso, reason))
}

/// Returns canonical Code Mode docs directly from Mekugi's compiled crates
/// (replaces `description.rs` scraping).
pub fn canonical_code_mode_docs(default_exec_yield_time_ms: u64) -> CodeModeDocs {
    let specs = render_mcp_tool_specs(default_exec_yield_time_ms, false);
    CodeModeDocs {
        source_repo: "mekugi-harness/mekugi".to_string(),
        source_ref: "compiled-codex-tools".to_string(),
        exec_description_template: specs.exec_description,
        wait_description_template: specs.wait_description,
        image_helper_description: String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_specs_include_mekugi_wait_command_and_shell_helpers() {
        let specs = render_mcp_tool_specs(10_000, false);
        assert!(specs.exec_description.contains("wait_command"));
        assert!(specs.exec_description.contains("write_stdin"));
        assert!(specs.exec_description.contains("mfinspect"));
        assert!(specs.exec_description.contains("mcat"));
        assert!(specs.exec_description.contains("### `fs`"));
        assert!(!specs.exec_description.contains("await sbx.list()"));
        assert!(specs.wait_description.contains("cell_id"));
        assert!(specs.schedule_wakeup_description.contains("RFC 3339"));
        assert!(specs.switch_project_description.contains("workdir"));
    }

    #[test]
    fn canonical_specs_include_sbx_only_when_enabled() {
        let specs = render_mcp_tool_specs(10_000, true);
        assert!(specs.exec_description.contains("await sbx.list()"));
    }

    #[test]
    fn devbox_nested_tools_keep_wait_command_non_pausing() {
        let defs = devbox_nested_tool_definitions();
        let exec = defs.iter().find(|d| d.name == "exec_command").unwrap();
        let wait = defs.iter().find(|d| d.name == "wait_command").unwrap();
        let write = defs.iter().find(|d| d.name == "write_stdin").unwrap();
        assert!(exec.pauses_cell_deadline);
        assert!(!wait.pauses_cell_deadline);
        assert!(!write.pauses_cell_deadline);
    }
}
