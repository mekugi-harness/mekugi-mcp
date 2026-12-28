use crate::apply_patch::apply_patch;
use crate::pty_manager::{ExecCommandMode, ExecCommandOptions, ProcessManager, WaitMode};
use codex_code_mode::{
    CodeModeNestedToolCall, GrpcCodeModeSessionProvider, ToolDefinition, execute_fs_op,
};
use mekugi_transport::box_client::ExecOutcome;
pub use mekugi_transport::cells::MAX_CELL_YIELD_TIME_MS;
use mekugi_transport::cells::{BoxTools, Cells, tool};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use tracing::info;
pub type DelegatedToolHandler = Arc<
    dyn Fn(
            String,
            String,
            Vec<u8>,
        ) -> Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send>>
        + Send
        + Sync,
>;

fn build_nested_tool_definitions() -> Vec<ToolDefinition> {
    let exec_schema = json!({
        "type": "object",
        "properties": {
            "cmd": {"type": "string", "description": "Shell command to execute inside the devbox (mutually exclusive with argv)."},
            "argv": {
                "type": "array",
                "items": {"type": "string"},
                "minItems": 1,
                "description": "Direct executable and arguments spawned without a shell (mutually exclusive with cmd; argv[0] resolves via PATH)."
            },
            "stdin": {"type": "string", "description": "Optional raw UTF-8 bytes written to child stdin before closing EOF immediately."},
            "env": {
                "type": "object",
                "additionalProperties": {"type": "string"},
                "description": "Optional environment variable overrides for the spawned process."
            },
            "workdir": {"type": "string", "description": "Optional working directory (defaults to the devbox's configured working directory)."},
            "shell": {"type": "string", "description": "Optional shell executable for cmd mode (defaults to /bin/bash)."},
            "login": {"type": "boolean", "description": "Run shell with -l login semantics in cmd mode (default true)."},
            "tty": {"type": "boolean", "description": "Allocate a PTY for interactive sessions (default false)."},
            "background": {"type": "boolean", "description": "Start the command and immediately return its session ID without waiting (default false)."},
            "timeout_ms": {"type": "number", "description": "Optional process timeout in ms; terminates the command if it has not exited."},
            "yield_time_ms": {"type": "number", "description": "How long to wait in ms before returning a running session ID (default 10000)."},
            "max_output_tokens": {"type": "number", "description": "Maximum output tokens to return (default 10000)."}
        },
        "oneOf": [
            {"required": ["cmd"]},
            {"required": ["argv"]}
        ]
    });
    let wait_command_schema = json!({
        "type": "object",
        "properties": {
            "session_ids": {
                "type": "array",
                "items": {"type": "number"},
                "minItems": 1,
                "description": "One or more running shell session IDs to wait for."
            },
            "wait_mode": {
                "type": "string",
                "enum": ["any", "all"],
                "description": "Wait until 'any' (default) or 'all' listed sessions exit."
            },
            "max_output_tokens": {"type": "number", "description": "Maximum output tokens to return (default 10000)."}
        },
        "required": ["session_ids"]
    });
    let write_stdin_schema = json!({
        "type": "object",
        "properties": {
            "session_id": {"type": "number", "description": "Identifier of the running shell session."},
            "chars": {"type": "string", "description": "Bytes/characters to write to stdin (empty string polls output)."},
            "yield_time_ms": {"type": "number", "description": "How long to wait in ms for output (default 250)."},
            "max_output_tokens": {"type": "number", "description": "Maximum output tokens to return (default 10000)."},
            "terminate": {"type": "boolean", "description": "Terminate the running shell session and return any buffered output (default false)."}
        },
        "required": ["session_id"]
    });

    vec![
        tool(
            "exec_command",
            "Runs a command in a shell (cmd) or directly without a shell (argv, with optional stdin and env) inside the devbox, returning output or a session ID.",
            Some(exec_schema),
            true,
        ),
        tool(
            "wait_command",
            "Waits for one or more running exec_command shell sessions to exit and returns their output.",
            Some(wait_command_schema),
            true,
        ),
        tool(
            "write_stdin",
            "Writes characters to an existing exec_command session, polls output, or terminates it.",
            Some(write_stdin_schema),
            true,
        ),
        tool(
            "apply_patch",
            "Applies a Codex patch (*** Begin Patch ... *** End Patch) to files in the devbox.",
            None,
            false,
        ),
    ]
}

pub struct HostSupervisor {
    binary_path: Option<PathBuf>,
    listen_addr: String,
    proc: Mutex<Option<Child>>,
}

impl HostSupervisor {
    pub fn new(binary_path: Option<PathBuf>, listen_addr: String) -> Self {
        Self {
            binary_path,
            listen_addr,
            proc: Mutex::new(None),
        }
    }

    pub async fn is_running(&self) -> bool {
        if self.binary_path.is_none() {
            return true;
        }
        let mut guard = self.proc.lock().await;
        match guard.as_mut() {
            Some(child) => matches!(child.try_wait(), Ok(None)),
            None => false,
        }
    }

    pub async fn ensure_running(&self) -> Result<(), String> {
        let Some(bin) = &self.binary_path else {
            return Ok(());
        };
        let mut guard = self.proc.lock().await;
        if let Some(child) = guard.as_mut()
            && matches!(child.try_wait(), Ok(None))
        {
            return Ok(());
        }
        if !bin.exists() {
            return Err(format!("CODE_MODE_HOST_BIN not found: {}", bin.display()));
        }

        let listen_url = format!("grpc://{}", self.listen_addr);
        info!(
            "Starting codex-code-mode-host: {} --listen {}",
            bin.display(),
            listen_url
        );
        let child = Command::new(bin)
            .arg("--listen")
            .arg(&listen_url)
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| format!("Failed to spawn codex-code-mode-host: {e}"))?;
        *guard = Some(child);

        for _ in 0..100 {
            if let Some(child) = guard.as_mut()
                && let Ok(Some(status)) = child.try_wait()
            {
                *guard = None;
                return Err(format!(
                    "codex-code-mode-host exited early with status {status}"
                ));
            }
            if TcpStream::connect(&self.listen_addr).await.is_ok() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if let Some(mut child) = guard.take() {
            let _ = child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
        }
        Err(format!(
            "codex-code-mode-host did not listen on {} in time",
            self.listen_addr
        ))
    }

    pub async fn stop(&self) {
        let mut guard = self.proc.lock().await;
        if let Some(mut child) = guard.take() {
            let _ = child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(3), child.wait()).await;
        }
    }
}

pub struct CodeModeHostClient {
    provider: GrpcCodeModeSessionProvider,
    workdir: PathBuf,
    supervisor: Arc<HostSupervisor>,
    process_manager: Arc<ProcessManager>,
    max_yield_time_ms: u32,
    session: Mutex<Option<Arc<Cells>>>,
}

impl CodeModeHostClient {
    pub fn new(
        target: String,
        workdir: PathBuf,
        default_shell: String,
        max_yield_time_ms: u32,
        supervisor: Arc<HostSupervisor>,
    ) -> Self {
        let process_manager = Arc::new(ProcessManager::new(workdir.clone(), default_shell));

        let uri = if target.contains("://") {
            target
        } else {
            format!("http://{target}")
        };
        Self {
            provider: GrpcCodeModeSessionProvider::new(uri),
            workdir,
            max_yield_time_ms,
            supervisor,
            process_manager,
            session: Mutex::default(),
        }
    }

    async fn cells(&self) -> Result<Arc<Cells>, String> {
        let mut state = self.session.lock().await;
        self.supervisor.ensure_running().await?;
        if let Some(cells) = state.as_ref() {
            return Ok(cells.clone());
        }
        let cells = Arc::new(Cells::open(&self.provider, self.max_yield_time_ms).await?);
        *state = Some(cells.clone());
        Ok(cells)
    }

    pub async fn start(&self) -> Result<(), String> {
        self.cells().await.map(drop)
    }
    pub async fn session_id(&self) -> Option<String> {
        self.session.lock().await.as_ref().map(|s| s.id.clone())
    }
    pub async fn active_cell_count(&self) -> u32 {
        self.session
            .lock()
            .await
            .as_ref()
            .map_or(0, |s| s.active_count())
    }
    pub fn workdir(&self) -> &Path {
        &self.workdir
    }
    pub async fn active_shell_count(&self) -> u32 {
        self.process_manager.active_session_count().await
    }

    pub async fn is_host_running(&self) -> bool {
        self.supervisor.is_running().await
    }
    pub async fn execute(
        &self,
        code: &str,
        yield_time_ms: Option<u32>,
        max_output_tokens: Option<u32>,
        workdir_override: Option<PathBuf>,
    ) -> Result<ExecOutcome, String> {
        self.execute_with_extra_tools(
            code,
            yield_time_ms,
            max_output_tokens,
            Vec::new(),
            None,
            workdir_override,
        )
        .await
    }

    pub async fn execute_with_extra_tools(
        &self,
        code: &str,
        yield_time_ms: Option<u32>,
        max_output_tokens: Option<u32>,
        extra_tools: Vec<String>,
        delegated_handler: Option<DelegatedToolHandler>,
        workdir_override: Option<PathBuf>,
    ) -> Result<ExecOutcome, String> {
        let mut enabled = build_nested_tool_definitions();
        for name in extra_tools {
            if !enabled.iter().any(|t| t.name == name) {
                enabled.push(tool(
                    &name,
                    "Delegated control-plane tool.",
                    Some(json!({"type":"object","additionalProperties":true})),
                    false,
                ));
            }
        }
        let tools = DevboxTools {
            pm: self.process_manager.clone(),
            workdir: workdir_override.unwrap_or_else(|| self.workdir.clone()),
            delegated_handler,
        };
        self.cells()
            .await?
            .exec(
                "",
                code,
                yield_time_ms,
                max_output_tokens,
                enabled,
                Box::new(tools),
            )
            .await
    }
    pub async fn wait(
        &self,
        cell_id: &str,
        yield_time_ms: Option<u32>,
        max_output_tokens: Option<u32>,
        terminate: bool,
    ) -> Result<ExecOutcome, String> {
        self.cells()
            .await?
            .wait("", cell_id, yield_time_ms, max_output_tokens, terminate)
            .await
    }

    pub async fn close(&self) {
        if let Some(cells) = self.session.lock().await.take() {
            cells.close().await;
        }
        self.process_manager.close_all().await;
    }
}

struct DevboxTools {
    pm: Arc<ProcessManager>,
    workdir: PathBuf,
    delegated_handler: Option<DelegatedToolHandler>,
}

#[async_trait::async_trait]
impl BoxTools for DevboxTools {
    async fn invoke(&self, call: CodeModeNestedToolCall) -> Result<Value, String> {
        let args = call.input.unwrap_or_else(|| json!({}));
        let workdir = self.workdir.clone();
        let pm = &self.pm;
        if call.tool_name.namespace.as_deref() == Some("__mekugi_fs")
            && call.tool_name.name == "call"
        {
            return tokio::task::spawn_blocking(move || execute_fs_op(&args, &workdir))
                .await
                .map_err(|e| e.to_string())?;
        }
        let result = match call.tool_name.name.as_str() {
            "exec_command" => {
                let mut options = parse_exec_command_args(&args)?;
                if options.workdir.is_none() {
                    options.workdir = Some(workdir.to_string_lossy().into_owned());
                }
                pm.exec_command(options).await
            }
            "wait_command" => {
                let ids = args["session_ids"]
                    .as_array()
                    .filter(|a| !a.is_empty())
                    .ok_or("wait_command requires non-empty 'session_ids'")?;
                let session_ids = ids
                    .iter()
                    .map(|id| id.as_i64().ok_or("session_ids must be integers"))
                    .collect::<Result<Vec<_>, _>>()?;
                let wait_mode = match args["wait_mode"].as_str() {
                    None | Some("any") => WaitMode::Any,
                    Some("all") => WaitMode::All,
                    Some(other) => {
                        return Err(format!("wait_mode must be 'any' or 'all', got '{other}'"));
                    }
                };
                pm.wait_command(
                    &session_ids,
                    wait_mode,
                    args["max_output_tokens"].as_u64().map(|v| v as usize),
                )
                .await
            }
            "write_stdin" => {
                let sid = args["session_id"]
                    .as_i64()
                    .ok_or("write_stdin requires 'session_id'")?;
                pm.write_stdin(
                    sid,
                    args.get("chars").and_then(|v| v.as_str()).unwrap_or(""),
                    args.get("yield_time_ms").and_then(|v| v.as_u64()),
                    args.get("max_output_tokens")
                        .and_then(|v| v.as_u64())
                        .map(|v| v as usize),
                    args.get("terminate")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false),
                )
                .await
            }
            "apply_patch" => {
                let patch_str = if let Some(s) = args.as_str() {
                    s.to_owned()
                } else {
                    args.get("patch")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_owned()
                };
                match tokio::task::spawn_blocking(move || apply_patch(&patch_str, &workdir)).await {
                    Ok(Ok(out)) => Ok(out),
                    Ok(Err(e)) => Err(e.to_string()),
                    Err(e) => Err(format!("apply_patch task panicked: {e}")),
                }
            }

            name => {
                let handler = self
                    .delegated_handler
                    .as_ref()
                    .ok_or_else(|| format!("Unknown nested tool: {name}"))?;
                let bytes = handler(
                    call.runtime_tool_call_id,
                    name.to_owned(),
                    serde_json::to_vec(&args).map_err(|e| e.to_string())?,
                )
                .await?;
                return serde_json::from_slice(&bytes).map_err(|e| e.to_string());
            }
        };
        result.map(Value::String)
    }
}
pub(crate) fn parse_exec_command_args(
    args: &serde_json::Value,
) -> Result<ExecCommandOptions, String> {
    let Some(obj) = args.as_object() else {
        return Err("exec_command requires an object with either 'cmd' or 'argv'".into());
    };

    let cmd_val = obj.get("cmd").filter(|v| !v.is_null());
    let argv_val = obj.get("argv").filter(|v| !v.is_null());

    let mode = match (cmd_val, argv_val) {
        (Some(_), Some(_)) => {
            return Err("exec_command accepts either 'cmd' or 'argv', not both".into());
        }
        (None, None) => {
            return Err("exec_command requires either 'cmd' or 'argv'".into());
        }
        (Some(cmd_v), None) => {
            let Some(cmd) = cmd_v.as_str() else {
                return Err("exec_command 'cmd' must be a string".into());
            };
            let shell = match obj.get("shell").filter(|v| !v.is_null()) {
                None => None,
                Some(v) => Some(
                    v.as_str()
                        .ok_or_else(|| "exec_command 'shell' must be a string".to_owned())?
                        .to_owned(),
                ),
            };
            let login = obj.get("login").and_then(|v| v.as_bool()).unwrap_or(true);
            ExecCommandMode::Shell {
                cmd: cmd.to_owned(),
                shell,
                login,
            }
        }
        (None, Some(argv_v)) => {
            let Some(arr) = argv_v.as_array() else {
                return Err("exec_command 'argv' must be a non-empty array of strings".into());
            };
            if arr.is_empty() {
                return Err("exec_command 'argv' must be a non-empty array of strings".into());
            }
            let mut items = Vec::with_capacity(arr.len());
            for item in arr {
                let Some(s) = item.as_str() else {
                    return Err("exec_command 'argv' elements must all be strings".into());
                };
                items.push(s.to_owned());
            }
            let program = items.remove(0);
            if program.is_empty() {
                return Err("exec_command 'argv[0]' must be a non-empty executable name".into());
            }
            ExecCommandMode::Argv {
                program,
                args: items,
            }
        }
    };

    let stdin = match obj.get("stdin").filter(|v| !v.is_null()) {
        None => None,
        Some(v) => Some(
            v.as_str()
                .ok_or_else(|| "exec_command 'stdin' must be a string".to_owned())?
                .to_owned(),
        ),
    };

    let env = match obj.get("env").filter(|v| !v.is_null()) {
        None => None,
        Some(v) => {
            let Some(map) = v.as_object() else {
                return Err(
                    "exec_command 'env' must be an object mapping strings to strings".into(),
                );
            };
            let mut out = HashMap::with_capacity(map.len());
            for (k, val) in map {
                let Some(s) = val.as_str() else {
                    return Err(format!("exec_command 'env.{k}' must be a string"));
                };
                out.insert(k.clone(), s.to_owned());
            }
            Some(out)
        }
    };

    let workdir = match obj.get("workdir").filter(|v| !v.is_null()) {
        None => None,
        Some(v) => Some(
            v.as_str()
                .ok_or_else(|| "exec_command 'workdir' must be a string".to_owned())?
                .to_owned(),
        ),
    };

    let tty = obj.get("tty").and_then(|v| v.as_bool()).unwrap_or(false);
    if tty && stdin.is_some() {
        return Err("exec_command 'stdin' is not supported when 'tty' is true".into());
    }

    let background = obj
        .get("background")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let timeout_ms = obj.get("timeout_ms").and_then(|v| v.as_u64());

    Ok(ExecCommandOptions {
        mode,
        workdir,
        stdin,
        env,
        tty,
        background,
        timeout_ms,
        yield_time_ms: obj.get("yield_time_ms").and_then(|v| v.as_u64()),
        max_output_tokens: obj
            .get("max_output_tokens")
            .and_then(|v| v.as_u64())
            .map(|v| v as usize),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_exec_command_cmd_defaults() {
        let opts = parse_exec_command_args(&json!({"cmd": "echo hi"})).unwrap();
        assert_eq!(
            opts.mode,
            ExecCommandMode::Shell {
                cmd: "echo hi".into(),
                shell: None,
                login: true,
            }
        );
        assert!(!opts.tty);
        assert!(opts.stdin.is_none());
        assert!(opts.env.is_none());
    }

    #[test]
    fn test_parse_exec_command_argv_full() {
        let opts = parse_exec_command_args(&json!({
            "argv": ["python3", "-"],
            "stdin": "print(1)\n",
            "env": {"FOO": "bar"},
            "workdir": "/tmp",
            "yield_time_ms": 2500,
            "max_output_tokens": 500
        }))
        .unwrap();
        assert_eq!(
            opts.mode,
            ExecCommandMode::Argv {
                program: "python3".into(),
                args: vec!["-".into()],
            }
        );
        assert_eq!(opts.stdin.as_deref(), Some("print(1)\n"));
        assert_eq!(
            opts.env,
            Some(HashMap::from([("FOO".into(), "bar".into())]))
        );
        assert_eq!(opts.workdir.as_deref(), Some("/tmp"));
        assert_eq!(opts.yield_time_ms, Some(2500));
        assert_eq!(opts.max_output_tokens, Some(500));
    }

    #[test]
    fn test_parse_exec_command_validation_errors() {
        let err_both = parse_exec_command_args(&json!({
            "cmd": "echo hi",
            "argv": ["echo", "hi"]
        }))
        .unwrap_err();
        assert!(err_both.contains("not both"), "err={err_both}");

        let err_neither = parse_exec_command_args(&json!({})).unwrap_err();
        assert!(err_neither.contains("requires either"), "err={err_neither}");

        let err_empty = parse_exec_command_args(&json!({"argv": []})).unwrap_err();
        assert!(err_empty.contains("non-empty array"), "err={err_empty}");

        let err_non_str = parse_exec_command_args(&json!({"argv": ["echo", 123]})).unwrap_err();
        assert!(err_non_str.contains("all be strings"), "err={err_non_str}");

        let err_empty_prog = parse_exec_command_args(&json!({"argv": [""]})).unwrap_err();
        assert!(err_empty_prog.contains("argv[0]"), "err={err_empty_prog}");

        let err_stdin =
            parse_exec_command_args(&json!({"argv": ["cat"], "stdin": 42})).unwrap_err();
        assert!(err_stdin.contains("'stdin'"), "err={err_stdin}");

        let err_tty_stdin =
            parse_exec_command_args(&json!({"argv": ["cat"], "stdin": "hi", "tty": true}))
                .unwrap_err();
        assert!(err_tty_stdin.contains("tty"), "err={err_tty_stdin}");

        let err_env =
            parse_exec_command_args(&json!({"argv": ["env"], "env": {"A": 1}})).unwrap_err();
        assert!(err_env.contains("env.A"), "err={err_env}");

        let err_non_obj = parse_exec_command_args(&json!("echo hi")).unwrap_err();
        assert!(
            err_non_obj.contains("requires an object"),
            "err={err_non_obj}"
        );
    }

    #[test]
    fn test_nested_exec_command_schema_supports_argv_stdin_env() {
        let defs = build_nested_tool_definitions();
        let exec_def = defs.iter().find(|d| d.name == "exec_command").unwrap();
        let schema = exec_def.input_schema.as_ref().unwrap();
        assert!(schema.get("required").is_none());
        let props = schema["properties"].as_object().unwrap();
        assert!(props.contains_key("cmd"));
        assert!(props.contains_key("argv"));
        assert!(props.contains_key("stdin"));
        assert!(props.contains_key("env"));
        assert_eq!(schema["oneOf"].as_array().unwrap().len(), 2);
    }
}
