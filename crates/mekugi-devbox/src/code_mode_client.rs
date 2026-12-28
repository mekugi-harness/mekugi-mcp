use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, Notify};
use tokio::task::JoinHandle;
use tonic::transport::{Channel, Endpoint};
use tracing::{info, warn};
use uuid::Uuid;

use crate::apply_patch::apply_patch;
use crate::fs_ops::{FsWriteAssembler, WriteFrameAction, handle_fs_tool_call, is_fs_call};
use crate::pragma::parse_exec_source;
use crate::pty_manager::{ExecCommandMode, ExecCommandOptions, ProcessManager, WaitMode};

#[allow(clippy::result_large_err)]
pub mod cm_pb {
    tonic::include_proto!("codex.code_mode.v1");
}

use cm_pb::code_mode_host_client::CodeModeHostClient as GrpcCodeModeClient;

pub const DEFAULT_CELL_YIELD_TIME_MS: u32 = 10_000;
pub const MAX_CELL_YIELD_TIME_MS: u32 = 45_000;
pub const DEFAULT_MAX_OUTPUT_TOKENS: u32 = 10_000;
// Match codex-code-mode-host MAX_FRAME_BYTES (64 MiB) so unchunked frames up to 64 MiB decode cleanly.
const MAX_MESSAGE_BYTES: usize = crate::fs_ops::MAX_FRAME_BYTES;

pub type DelegatedToolHandler = Arc<
    dyn Fn(
            String,
            String,
            Vec<u8>,
        ) -> Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send>>
        + Send
        + Sync,
>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FormattedOutcome {
    pub cell_id: String,
    pub status: String,
    pub text: String,
    pub more_output: bool,
    pub error_text: Option<String>,
    #[serde(default)]
    pub figures: Vec<String>,
}

pub fn format_execution_outcome(
    outcome: &cm_pb::ExecutionOutcome,
    missing: bool,
) -> FormattedOutcome {
    let mut text_parts = Vec::new();
    let mut figures = Vec::new();
    let more_output = false;
    let continuation = false;

    for item in &outcome.content_items {
        match &item.item {
            Some(cm_pb::content_item::Item::Text(t)) => text_parts.push(t.text.clone()),
            Some(cm_pb::content_item::Item::Image(img)) => {
                let prefix: String = img.image_url.chars().take(64).collect();
                text_parts.push(format!("[image: {prefix}...]"));
            }
            Some(cm_pb::content_item::Item::Audio(aud)) => {
                let prefix: String = aud.audio_url.chars().take(64).collect();
                text_parts.push(format!("[audio: {prefix}...]"));
            }
            Some(cm_pb::content_item::Item::Figure(fig)) => {
                figures.push(fig.json.clone());
            }
            None => {}
        }
    }

    let body = text_parts.join("
");
    let elapsed_s = (outcome.code_mode_host_duration_ns as f64) / 1_000_000_000.0;

    let (status, header, error_text) = if missing {
        (
            "missing".to_owned(),
            format!(
                "Cell {} is not running or has already finished.",
                outcome.cell_id
            ),
            None,
        )
    } else {
        match &outcome.outcome {
            Some(cm_pb::execution_outcome::Outcome::Yielded(_)) => (
                "yielded".to_owned(),
                format!(
                    "Wall time: {elapsed_s:.4} seconds
Script running with cell ID {}",
                    outcome.cell_id
                ),
                None,
            ),
            Some(cm_pb::execution_outcome::Outcome::Terminated(_)) => (
                "terminated".to_owned(),
                format!(
                    "Wall time: {elapsed_s:.4} seconds
Script terminated (cell ID {})",
                    outcome.cell_id
                ),
                None,
            ),
            Some(cm_pb::execution_outcome::Outcome::Completed(c)) => {
                if let Some(err) = &c.error_text {
                    (
                        "completed".to_owned(),
                        format!("Wall time: {elapsed_s:.4} seconds
Script failed:
{err}"),
                        Some(err.clone()),
                    )
                } else {
                    (
                        "completed".to_owned(),
                        format!("Wall time: {elapsed_s:.4} seconds
Script completed"),
                        None,
                    )
                }
            }
            None => (
                "completed".to_owned(),
                format!("Wall time: {elapsed_s:.4} seconds
Script completed"),
                None,
            ),
        }
    };

    let mut lines = vec![header];
    if !body.is_empty() {
        let label = if continuation {
            "Output (continued):"
        } else {
            "Output:"
        };
        lines.push(format!("{label}
{body}"));
    }
    if more_output {
        lines.push(format!(
            "More output available. Call wait with cell_id='{}'.",
            outcome.cell_id
        ));
    }

    FormattedOutcome {
        cell_id: outcome.cell_id.clone(),
        status,
        text: lines.join("
"),
        more_output,
        error_text,
        figures,
    }
}

fn build_nested_tool_definitions() -> Vec<cm_pb::ToolDefinition> {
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
        cm_pb::ToolDefinition {
            name: "exec_command".into(),
            tool_name: Some(cm_pb::ToolName {
                name: "exec_command".into(),
                namespace: None,
            }),
            description: "Runs a command in a shell (cmd) or directly without a shell (argv, with optional stdin and env) inside the devbox, returning output or a session ID.".into(),
            kind: cm_pb::ToolKind::Function as i32,
            input_schema_json: Some(serde_json::to_vec(&exec_schema).unwrap_or_default()),
            output_schema_json: None,
            pauses_cell_deadline: true,
            signature: None,
        },
        cm_pb::ToolDefinition {
            name: "wait_command".into(),
            tool_name: Some(cm_pb::ToolName {
                name: "wait_command".into(),
                namespace: None,
            }),
            description: "Waits for one or more running exec_command shell sessions to exit and returns their output.".into(),
            kind: cm_pb::ToolKind::Function as i32,
            input_schema_json: Some(serde_json::to_vec(&wait_command_schema).unwrap_or_default()),
            output_schema_json: None,
            pauses_cell_deadline: true,
            signature: None,
        },
        cm_pb::ToolDefinition {
            name: "write_stdin".into(),
            tool_name: Some(cm_pb::ToolName {
                name: "write_stdin".into(),
                namespace: None,
            }),
            description: "Writes characters to an existing exec_command session, polls output, or terminates it.".into(),
            kind: cm_pb::ToolKind::Function as i32,
            input_schema_json: Some(serde_json::to_vec(&write_stdin_schema).unwrap_or_default()),
            output_schema_json: None,
            pauses_cell_deadline: true,
            signature: None,
        },
        cm_pb::ToolDefinition {
            name: "apply_patch".into(),
            tool_name: Some(cm_pb::ToolName {
                name: "apply_patch".into(),
                namespace: None,
            }),
            description: "Applies a Codex patch (*** Begin Patch ... *** End Patch) to files in the devbox.".into(),
            kind: cm_pb::ToolKind::Freeform as i32,
            input_schema_json: None,
            output_schema_json: None,
            pauses_cell_deadline: false,
            signature: None,
        },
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

struct SessionState {
    channel: Option<Channel>,
    session_id: Option<String>,
    supports_catalog_revision: bool,
    catalog_installed: bool,
    catalog_revision: u64,
    session_task: Option<JoinHandle<()>>,
    subscribe_task: Option<JoinHandle<()>>,
}

type SessionOpenedResult = Result<(String, bool), String>;

pub struct CodeModeHostClient {
    target: String,
    workdir: PathBuf,
    max_yield_time_ms: u32,
    supervisor: Arc<HostSupervisor>,
    process_manager: Arc<ProcessManager>,
    nested_tools: Vec<cm_pb::ToolDefinition>,
    state: Arc<Mutex<SessionState>>,
    active_cells: Arc<Mutex<HashSet<String>>>,
    inflight_calls: Arc<Mutex<HashMap<String, JoinHandle<()>>>>,
    cancelled_invocations: Arc<Mutex<HashSet<String>>>,
    fs_write_assembler: Arc<Mutex<FsWriteAssembler>>,
    delegated_handlers: Arc<Mutex<HashMap<String, DelegatedToolHandler>>>,
    execution_workdirs: Arc<Mutex<HashMap<String, PathBuf>>>,
    cell_execution_ids: Arc<Mutex<HashMap<String, String>>>,
    cell_stream_guards: Arc<Mutex<HashMap<String, JoinHandle<()>>>>,
    session_lock: Mutex<()>,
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
        Self {
            target,
            workdir,
            max_yield_time_ms,
            supervisor,
            process_manager,
            nested_tools: build_nested_tool_definitions(),
            state: Arc::new(Mutex::new(SessionState {
                channel: None,
                session_id: None,
                supports_catalog_revision: false,
                catalog_installed: false,
                catalog_revision: 0,
                session_task: None,
                subscribe_task: None,
            })),
            active_cells: Arc::new(Mutex::new(HashSet::new())),
            inflight_calls: Arc::new(Mutex::new(HashMap::new())),
            cancelled_invocations: Arc::new(Mutex::new(HashSet::new())),
            fs_write_assembler: Arc::new(Mutex::new(FsWriteAssembler::default())),
            delegated_handlers: Arc::new(Mutex::new(HashMap::new())),
            execution_workdirs: Arc::new(Mutex::new(HashMap::new())),
            cell_execution_ids: Arc::new(Mutex::new(HashMap::new())),
            cell_stream_guards: Arc::new(Mutex::new(HashMap::new())),
            session_lock: Mutex::new(()),
        }
    }

    /// Attach a background stream keeper task for a yielded cell so its delegated
    /// tool callback stream stays alive until the cell reaches terminal state.
    pub async fn attach_cell_stream_guard(&self, cell_id: &str, guard: JoinHandle<()>) {
        let still_active = self.active_cells.lock().await.contains(cell_id);
        if !still_active {
            guard.abort();
            return;
        }
        if let Some(prev) = self
            .cell_stream_guards
            .lock()
            .await
            .insert(cell_id.to_owned(), guard)
        {
            prev.abort();
        }
    }

    async fn cleanup_cell_delegation(&self, cell_id: &str) {
        if let Some(exec_id) = self.cell_execution_ids.lock().await.remove(cell_id) {
            self.delegated_handlers.lock().await.remove(&exec_id);
            self.execution_workdirs.lock().await.remove(&exec_id);
        }
        if let Some(guard) = self.cell_stream_guards.lock().await.remove(cell_id) {
            guard.abort();
        }
    }

    pub fn workdir(&self) -> &Path {
        &self.workdir
    }

    pub async fn session_id(&self) -> Option<String> {
        self.state.lock().await.session_id.clone()
    }

    pub async fn active_cell_count(&self) -> u32 {
        self.active_cells.lock().await.len() as u32
    }

    pub async fn active_shell_count(&self) -> u32 {
        self.process_manager.active_session_count().await
    }

    pub async fn is_host_running(&self) -> bool {
        self.supervisor.is_running().await
    }

    pub async fn start(&self) -> Result<(), String> {
        let _guard = self.session_lock.lock().await;
        if self.state.lock().await.session_id.is_some() {
            return Ok(());
        }
        self.open_session_locked().await
    }

    async fn open_session_locked(&self) -> Result<(), String> {
        self.close_streams_locked().await;
        self.supervisor.ensure_running().await?;

        let uri = if self.target.contains("://") {
            self.target.clone()
        } else {
            format!("http://{}", self.target)
        };
        let channel = Endpoint::from_shared(uri)
            .map_err(|e| format!("Invalid code-mode host target '{}': {e}", self.target))?
            .connect_timeout(Duration::from_secs(10))
            .tcp_nodelay(true)
            .connect()
            .await
            .map_err(|e| format!("Failed to connect to codex-code-mode-host: {e}"))?;

        let mut open_client = GrpcCodeModeClient::new(channel.clone())
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);

        let mut stream = open_client
            .open_session(cm_pb::OpenSessionRequest {
                cell_execution_limits: None,
                output_truncation: Some(cm_pb::OutputTruncation::Server as i32),
                max_pending_delegate_calls: None,
                observation_liveness: false,
                heartbeat_interval_s: 15,
                truncated_output_dir: None,
            })
            .await
            .map_err(|e| format!("OpenSession failed: {e}"))?
            .into_inner();

        let opened_notify = Arc::new(Notify::new());
        let opened_result: Arc<Mutex<Option<SessionOpenedResult>>> =
            Arc::new(Mutex::new(None));

        let state_for_session = self.state.clone();
        let cells_for_session = self.active_cells.clone();
        let cell_execs_for_session = self.cell_execution_ids.clone();
        let delegated_for_session = self.delegated_handlers.clone();
        let workdirs_for_session = self.execution_workdirs.clone();
        let guards_for_session = self.cell_stream_guards.clone();
        let inflight_for_session = self.inflight_calls.clone();
        let cancelled_for_session = self.cancelled_invocations.clone();
        let fs_asm_for_session = self.fs_write_assembler.clone();
        let channel_for_ack = channel.clone();
        let notify_clone = opened_notify.clone();
        let res_clone = opened_result.clone();

        let session_task = tokio::spawn(async move {
            let mut current_session_id: Option<String> = None;
            loop {
                match stream.message().await {
                    Ok(Some(event)) => match event.event {
                        Some(cm_pb::session_event::Event::Opened(opened)) => {
                            current_session_id = Some(opened.session_id.clone());
                            *res_clone.lock().await =
                                Some(Ok((opened.session_id, opened.supports_catalog_revision)));
                            notify_clone.notify_one();
                        }
                        Some(cm_pb::session_event::Event::ToolCallCancelled(c)) => {
                            fs_asm_for_session.lock().await.cancel(&c.invocation_id);
                            if let Some(handle) =
                                inflight_for_session.lock().await.remove(&c.invocation_id)
                            {
                                handle.abort();
                            } else {
                                let mut cancelled = cancelled_for_session.lock().await;
                                if cancelled.len() >= 1024 {
                                    cancelled.clear();
                                }
                                cancelled.insert(c.invocation_id);
                            }
                        }
                        Some(cm_pb::session_event::Event::Notification(n)) => {
                            if let Some(sid) = current_session_id.clone() {
                                let ch = channel_for_ack.clone();
                                tokio::spawn(async move {
                                    let mut c = GrpcCodeModeClient::new(ch);
                                    let _ = c
                                        .acknowledge_notification(
                                            cm_pb::AcknowledgeNotificationRequest {
                                                session_id: sid,
                                                notification_id: n.notification_id,
                                            },
                                        )
                                        .await;
                                });
                            }
                        }
                        Some(cm_pb::session_event::Event::CellClosed(closed)) => {
                            cells_for_session.lock().await.remove(&closed.cell_id);
                            if let Some(exec_id) =
                                cell_execs_for_session.lock().await.remove(&closed.cell_id)
                            {
                                delegated_for_session.lock().await.remove(&exec_id);
                                workdirs_for_session.lock().await.remove(&exec_id);
                            }
                            if let Some(guard) =
                                guards_for_session.lock().await.remove(&closed.cell_id)
                            {
                                guard.abort();
                            }
                        }
                        _ => {}
                    },
                    Ok(None) => break,
                    Err(err) => {
                        warn!("codex-code-mode-host session stream ended: {err}");
                        let mut guard = res_clone.lock().await;
                        if guard.is_none() {
                            *guard = Some(Err(err.to_string()));
                            notify_clone.notify_one();
                        }
                        break;
                    }
                }
            }
            {
                let mut guard = res_clone.lock().await;
                if guard.is_none() {
                    *guard = Some(Err(
                        "codex-code-mode-host closed OpenSession before SessionOpened".into(),
                    ));
                    notify_clone.notify_one();
                }
            }
            if let Some(sid) = current_session_id {
                let mut st = state_for_session.lock().await;
                if st.session_id.as_deref() == Some(sid.as_str()) {
                    st.session_id = None;
                    cells_for_session.lock().await.clear();
                    cell_execs_for_session.lock().await.clear();
                    delegated_for_session.lock().await.clear();
                    for (_, g) in guards_for_session.lock().await.drain() {
                        g.abort();
                    }
                }
            }
        });

        if tokio::time::timeout(Duration::from_secs(15), opened_notify.notified())
            .await
            .is_err()
        {
            session_task.abort();
            return Err("Timed out waiting for SessionOpened".to_owned());
        }

        let (session_id, supports_catalog_revision) = match opened_result.lock().await.take() {
            Some(Ok(v)) => v,
            Some(Err(e)) => {
                session_task.abort();
                return Err(e);
            }
            None => {
                session_task.abort();
                return Err("Missing SessionOpened result".to_owned());
            }
        };

        let mut sub_client = GrpcCodeModeClient::new(channel.clone())
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        let mut tool_stream = match sub_client
            .subscribe_to_tool_calls(cm_pb::SubscribeToToolCallsRequest {
                session_id: session_id.clone(),
                tool_names: vec![],
                heartbeat_interval_s: 15,
            })
            .await
        {
            Ok(resp) => resp.into_inner(),
            Err(e) => {
                session_task.abort();
                return Err(format!("SubscribeToToolCalls failed: {e}"));
            }
        };

        let pm = self.process_manager.clone();
        let workdir = self.workdir.clone();
        let ch_for_tools = channel.clone();
        let inflight_map = self.inflight_calls.clone();
        let cancelled_map = self.cancelled_invocations.clone();
        let fs_asm_for_sub = self.fs_write_assembler.clone();
        let delegated_map = self.delegated_handlers.clone();
        let workdirs_map = self.execution_workdirs.clone();
        let state_for_sub = self.state.clone();
        let cells_for_sub = self.active_cells.clone();
        let sub_session_id = session_id.clone();

        let subscribe_task = tokio::spawn(async move {
            loop {
                let call = match tool_stream.message().await {
                    Ok(Some(call)) => call,
                    Ok(None) => break,
                    Err(err) => {
                        warn!("SubscribeToToolCalls stream error for session {sub_session_id}: {err}");
                        break;
                    }
                };
                if call.heartbeat.is_some() {
                    continue;
                }
                let inv_id_pre = call.invocation_id.clone();
                if cancelled_map.lock().await.contains(&inv_id_pre) {
                    fs_asm_for_sub.lock().await.cancel(&inv_id_pre);
                    if call.write_file_input.is_none() {
                        cancelled_map.lock().await.remove(&inv_id_pre);
                    }
                    continue;
                }
                let (call, chunks) = match fs_asm_for_sub.lock().await.process(call) {
                    WriteFrameAction::Dispatch { call, chunks } => (*call, chunks),
                    WriteFrameAction::Buffered => continue,
                    WriteFrameAction::Failed {
                        session_id,
                        invocation_id,
                        message,
                    } => {
                        let ch_c = ch_for_tools.clone();
                        tokio::spawn(async move {
                            complete_failed(ch_c, session_id, invocation_id, message).await;
                        });
                        continue;
                    }
                };
                let inv_id = call.invocation_id.clone();
                if cancelled_map.lock().await.remove(&inv_id) {
                    continue;
                }
                let pm_c = pm.clone();
                let wd_c = workdirs_map
                    .lock()
                    .await
                    .get(&call.execution_id)
                    .cloned()
                    .unwrap_or_else(|| workdir.clone());
                let ch_c = ch_for_tools.clone();
                let inflight_c = inflight_map.clone();
                let delegated_c = delegated_map.clone();
                let inv_id_done = inv_id.clone();
                let mut guard = inflight_map.lock().await;
                let handle = tokio::spawn(async move {
                    if is_fs_call(&call) {
                        handle_fs_tool_call(call, chunks, wd_c, ch_c).await;
                    } else {
                        handle_nested_tool_call(call, pm_c, wd_c, ch_c, delegated_c).await;
                    }
                    inflight_c.lock().await.remove(&inv_id_done);
                });
                guard.insert(inv_id, handle);
            }
            fs_asm_for_sub.lock().await.clear();
            warn!("SubscribeToToolCalls stream ended for session {sub_session_id}");
            let mut st = state_for_sub.lock().await;
            if st.session_id.as_deref() == Some(sub_session_id.as_str()) {
                st.session_id = None;
                cells_for_sub.lock().await.clear();
            }
        });

        tokio::time::sleep(Duration::from_millis(50)).await;

        let mut st = self.state.lock().await;
        st.channel = Some(channel);
        st.session_id = Some(session_id);
        st.supports_catalog_revision = supports_catalog_revision;
        st.catalog_installed = false;
        st.catalog_revision = 0;
        st.session_task = Some(session_task);
        st.subscribe_task = Some(subscribe_task);
        Ok(())
    }

    async fn ensure_session(&self) -> Result<(Channel, String, bool, bool), String> {
        {
            let st = self.state.lock().await;
            if let (Some(ch), Some(sid)) = (&st.channel, &st.session_id) {
                return Ok((
                    ch.clone(),
                    sid.clone(),
                    st.supports_catalog_revision,
                    st.catalog_installed,
                ));
            }
        }
        self.start().await?;
        let st = self.state.lock().await;
        match (&st.channel, &st.session_id) {
            (Some(ch), Some(sid)) => Ok((
                ch.clone(),
                sid.clone(),
                st.supports_catalog_revision,
                st.catalog_installed,
            )),
            _ => Err("Failed to initialize code-mode session".into()),
        }
    }

    pub async fn execute(
        &self,
        code: &str,
        yield_time_ms: Option<u32>,
        max_output_tokens: Option<u32>,
        workdir_override: Option<PathBuf>,
    ) -> Result<FormattedOutcome, String> {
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
    ) -> Result<FormattedOutcome, String> {
        let parsed = parse_exec_source(code).map_err(|e| e.to_string())?;
        let effective_yield_ms = parsed
            .yield_time_ms
            .or(yield_time_ms)
            .unwrap_or(DEFAULT_CELL_YIELD_TIME_MS)
            .min(self.max_yield_time_ms);
        let requested_tokens = parsed
            .max_output_tokens
            .or(max_output_tokens.filter(|&v| v > 0))
            .unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS);
        let effective_max_tokens = requested_tokens.max(100);

        let mut tools_list = self.nested_tools.clone();
        for extra in &extra_tools {
            if !tools_list.iter().any(|t| t.name == *extra) {
                let schema = json!({
                    "type": "object",
                    "additionalProperties": true
                });
                tools_list.push(cm_pb::ToolDefinition {
                    name: extra.clone(),
                    tool_name: Some(cm_pb::ToolName {
                        name: extra.clone(),
                        namespace: None,
                    }),
                    description: format!("Delegated control-plane tool '{extra}'."),
                    kind: cm_pb::ToolKind::Function as i32,
                    input_schema_json: Some(serde_json::to_vec(&schema).unwrap_or_default()),
                    output_schema_json: None,
                    pauses_cell_deadline: false,
                    signature: None,
                });
            }
        }

        for attempt in 0..2 {
            let (channel, session_id, supports_rev, catalog_installed) =
                self.ensure_session().await?;
            let has_extra = !extra_tools.is_empty();
            let reuse_catalog = supports_rev && catalog_installed && !has_extra;
            let catalog_rev = if supports_rev {
                if reuse_catalog {
                    let st = self.state.lock().await;
                    Some(st.catalog_revision.max(1))
                } else {
                    let mut st = self.state.lock().await;
                    st.catalog_revision = st.catalog_revision.saturating_add(1).max(1);
                    Some(st.catalog_revision)
                }
            } else {
                None
            };

            let execution_id = format!("exec-{}", &Uuid::new_v4().simple().to_string()[..12]);
            if let Some(handler) = &delegated_handler {
                self.delegated_handlers
                    .lock()
                    .await
                    .insert(execution_id.clone(), handler.clone());
            }
            if let Some(wd) = &workdir_override {
                self.execution_workdirs
                    .lock()
                    .await
                    .insert(execution_id.clone(), wd.clone());
            }

            let request = cm_pb::ExecuteRequest {
                session_id,
                execution_id: execution_id.clone(),
                tool_call_id: format!("call-{}", &Uuid::new_v4().simple().to_string()[..12]),
                source: parsed.code.clone(),
                enabled_tools: if reuse_catalog {
                    Vec::new()
                } else {
                    tools_list.clone()
                },
                yield_time_ms: Some(u64::from(effective_yield_ms)),
                max_output_tokens: Some(u64::from(effective_max_tokens)),
                catalog_revision: catalog_rev,
            };

            let mut client = GrpcCodeModeClient::new(channel)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES);

            match client.execute(request).await {
                Ok(resp) => {
                    let mut stream = resp.into_inner();
                    let mut outcome: Option<cm_pb::ExecutionOutcome> = None;
                    let mut stream_err: Option<tonic::Status> = None;
                    let mut started_cell_id: Option<String> = None;

                    loop {
                        match stream.message().await {
                            Ok(Some(event)) => match event.event {
                                Some(cm_pb::execute_event::Event::Started(started)) => {
                                    self.state.lock().await.catalog_installed = true;
                                    if !started.cell_id.is_empty() {
                                        started_cell_id = Some(started.cell_id.clone());
                                        self.active_cells
                                            .lock()
                                            .await
                                            .insert(started.cell_id.clone());
                                        if delegated_handler.is_some() {
                                            self.cell_execution_ids
                                                .lock()
                                                .await
                                                .insert(started.cell_id, execution_id.clone());
                                        }
                                    }
                                }
                                Some(cm_pb::execute_event::Event::Outcome(out)) => {
                                    outcome = Some(out);
                                }
                                None => {}
                            },
                            Ok(None) => break,
                            Err(status) => {
                                stream_err = Some(status);
                                break;
                            }
                        }
                    }

                    if let Some(status) = stream_err {
                        self.delegated_handlers.lock().await.remove(&execution_id);
                        self.execution_workdirs.lock().await.remove(&execution_id);
                        if let Some(cid) = started_cell_id {
                            self.cleanup_cell_delegation(&cid).await;
                        }
                        if attempt == 0
                            && matches!(
                                status.code(),
                                tonic::Code::NotFound | tonic::Code::Unavailable
                            )
                        {
                            warn!("Reopening code-mode session after gRPC error: {}", status.code());
                            let _guard = self.session_lock.lock().await;
                            self.state.lock().await.session_id = None;
                            continue;
                        }
                        return Err(format!("Execute failed: {status}"));
                    }

                    let out = outcome.ok_or_else(|| {
                        "codex-code-mode-host ended Execute stream without outcome".to_owned()
                    })?;
                    let formatted = format_execution_outcome(&out, false);
                    let is_terminal = matches!(
                        formatted.status.as_str(),
                        "completed" | "terminated" | "missing"
                    );
                    if is_terminal {
                        self.active_cells.lock().await.remove(&formatted.cell_id);
                        self.delegated_handlers.lock().await.remove(&execution_id);
                        self.execution_workdirs.lock().await.remove(&execution_id);
                        self.cleanup_cell_delegation(&formatted.cell_id).await;
                    } else if (delegated_handler.is_some() || workdir_override.is_some()) && !formatted.cell_id.is_empty() {
                        self.cell_execution_ids
                            .lock()
                            .await
                            .insert(formatted.cell_id.clone(), execution_id.clone());
                    }
                    return Ok(formatted);
                }
                Err(status) => {
                    self.delegated_handlers.lock().await.remove(&execution_id);
                    self.execution_workdirs.lock().await.remove(&execution_id);
                    if attempt == 0
                        && matches!(
                            status.code(),
                            tonic::Code::NotFound | tonic::Code::Unavailable
                        )
                    {
                        warn!("Reopening code-mode session after gRPC error: {}", status.code());
                        let _guard = self.session_lock.lock().await;
                        self.state.lock().await.session_id = None;
                        continue;
                    }
                    return Err(format!("Execute failed: {status}"));
                }
            }
        }

        Err("Failed to execute code after reconnecting".into())
    }

    pub async fn wait(
        &self,
        cell_id: &str,
        yield_time_ms: Option<u32>,
        max_output_tokens: Option<u32>,
        terminate: bool,
    ) -> Result<FormattedOutcome, String> {
        let (channel, session_id, _, _) = self.ensure_session().await?;
        let effective_max_tokens = max_output_tokens
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS)
            .max(100);

        let mut client = GrpcCodeModeClient::new(channel)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);

        let rpc_res = if terminate {
            client
                .terminate(cm_pb::TerminateRequest {
                    session_id,
                    cell_id: cell_id.to_owned(),
                    max_output_tokens: Some(u64::from(effective_max_tokens)),
                })
                .await
        } else {
            let effective_yield_ms = yield_time_ms
                .unwrap_or(DEFAULT_CELL_YIELD_TIME_MS)
                .min(self.max_yield_time_ms);
            client
                .wait(cm_pb::WaitRequest {
                    session_id,
                    cell_id: cell_id.to_owned(),
                    wait_id: format!("wait-{}", &Uuid::new_v4().simple().to_string()[..12]),
                    yield_time_ms: u64::from(effective_yield_ms),
                    max_output_tokens: Some(u64::from(effective_max_tokens)),
                })
                .await
        };

        let resp = match rpc_res {
            Ok(r) => r.into_inner(),
            Err(status) => {
                if matches!(
                    status.code(),
                    tonic::Code::NotFound | tonic::Code::Unavailable
                ) {
                    let _guard = self.session_lock.lock().await;
                    self.state.lock().await.session_id = None;
                    self.active_cells.lock().await.clear();
                }
                return Err(format!("Wait/Terminate failed: {status}"));
            }
        };

        let formatted = match resp.state {
            Some(cm_pb::wait_response::State::MissingCell(out)) => {
                self.active_cells.lock().await.remove(cell_id);
                format_execution_outcome(&out, true)
            }
            Some(cm_pb::wait_response::State::LiveCell(out)) => {
                format_execution_outcome(&out, false)
            }
            None => return Err("WaitResponse contained empty state".into()),
        };

        if matches!(
            formatted.status.as_str(),
            "completed" | "terminated" | "missing"
        ) {
            self.active_cells.lock().await.remove(&formatted.cell_id);
            self.cleanup_cell_delegation(&formatted.cell_id).await;
        }
        Ok(formatted)
    }

    async fn close_streams_locked(&self) {
        for (_, h) in self.inflight_calls.lock().await.drain() {
            h.abort();
        }
        self.cell_execution_ids.lock().await.clear();
        self.delegated_handlers.lock().await.clear();
        self.execution_workdirs.lock().await.clear();
        for (_, g) in self.cell_stream_guards.lock().await.drain() {
            g.abort();
        }
        self.cancelled_invocations.lock().await.clear();
        self.fs_write_assembler.lock().await.clear();
        let mut st = self.state.lock().await;
        if let Some(h) = st.subscribe_task.take() {
            h.abort();
        }
        if let Some(h) = st.session_task.take() {
            h.abort();
        }
        st.channel = None;
        st.session_id = None;
        st.catalog_installed = false;
        self.active_cells.lock().await.clear();
    }

    pub async fn close(&self) {
        let _guard = self.session_lock.lock().await;
        let maybe_close = {
            let st = self.state.lock().await;
            match (&st.channel, &st.session_id) {
                (Some(ch), Some(sid)) => Some((ch.clone(), sid.clone())),
                _ => None,
            }
        };
        if let Some((ch, sid)) = maybe_close {
            let mut client = GrpcCodeModeClient::new(ch);
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                client.close_session(cm_pb::CloseSessionRequest { session_id: sid }),
            )
            .await;
        }
        self.close_streams_locked().await;
        self.process_manager.close_all().await;
    }
}

async fn handle_nested_tool_call(
    call: cm_pb::ToolCall,
    pm: Arc<ProcessManager>,
    workdir: PathBuf,
    channel: Channel,
    delegated_handlers: Arc<Mutex<HashMap<String, DelegatedToolHandler>>>,
) {
    let tool_name = call
        .tool_name
        .as_ref()
        .map(|t| t.name.as_str())
        .unwrap_or("");

    if !matches!(tool_name, "exec_command" | "wait_command" | "write_stdin" | "apply_patch") {
        let maybe_handler = delegated_handlers
            .lock()
            .await
            .get(&call.execution_id)
            .cloned();
        if let Some(handler) = maybe_handler {
            let raw_input = call.input_json.unwrap_or_default();
            let mut client = GrpcCodeModeClient::new(channel)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES);
            match (handler)(call.invocation_id.clone(), tool_name.to_owned(), raw_input).await {
                Ok(output_json) => {
                    let _ = client
                        .complete_tool_call(cm_pb::CompleteToolCallRequest {
                            session_id: call.session_id,
                            invocation_id: call.invocation_id,
                            outcome: Some(
                                cm_pb::complete_tool_call_request::Outcome::Succeeded(
                                    cm_pb::ToolCallSucceeded { output_json, result_format: cm_pb::ToolResultFormat::Json as i32 },
                                ),
                            ),
                        })
                        .await;
                }
                Err(message) => {
                    let _ = client
                        .complete_tool_call(cm_pb::CompleteToolCallRequest {
                            session_id: call.session_id,
                            invocation_id: call.invocation_id,
                            outcome: Some(
                                cm_pb::complete_tool_call_request::Outcome::Failed(
                                    cm_pb::ToolCallFailed { message },
                                ),
                            ),
                        })
                        .await;
                }
            }
            return;
        }
    }
    let args: serde_json::Value = match &call.input_json {
        Some(bytes) if !bytes.is_empty() => match serde_json::from_slice(bytes) {
            Ok(v) => v,
            Err(e) => {
                complete_failed(
                    channel,
                    call.session_id,
                    call.invocation_id,
                    format!("Invalid tool input JSON: {e}"),
                )
                .await;
                return;
            }
        },
        _ => json!({}),
    };

    let result: Result<String, String> = match tool_name {
        "exec_command" => {
            match parse_exec_command_args(&args) {
                Ok(mut options) => {
                    if options.workdir.is_none() {
                        options.workdir = Some(workdir.to_string_lossy().into_owned());
                    }
                    pm.exec_command(options).await
                }
                Err(msg) => {
                    complete_failed(channel, call.session_id, call.invocation_id, msg).await;
                    return;
                }
            }
        }
        "wait_command" => {
            let Some(arr) = args.get("session_ids").and_then(|v| v.as_array()) else {
                complete_failed(
                    channel,
                    call.session_id,
                    call.invocation_id,
                    "wait_command requires an object with non-empty 'session_ids' array".into(),
                )
                .await;
                return;
            };
            let mut session_ids = Vec::with_capacity(arr.len());
            for item in arr {
                let Some(sid) = item.as_i64() else {
                    complete_failed(
                        channel,
                        call.session_id,
                        call.invocation_id,
                        "wait_command 'session_ids' elements must all be integers".into(),
                    )
                    .await;
                    return;
                };
                session_ids.push(sid);
            }
            let wait_mode = match args.get("wait_mode").and_then(|v| v.as_str()) {
                None | Some("any") => WaitMode::Any,
                Some("all") => WaitMode::All,
                Some(other) => {
                    complete_failed(
                        channel,
                        call.session_id,
                        call.invocation_id,
                        format!("wait_command 'wait_mode' must be 'any' or 'all', got '{other}'"),
                    )
                    .await;
                    return;
                }
            };
            pm.wait_command(
                &session_ids,
                wait_mode,
                args.get("max_output_tokens")
                    .and_then(|v| v.as_u64())
                    .map(|v| v as usize),
            )
            .await
        }
        "write_stdin" => {
            let Some(sid) = args.get("session_id").and_then(|v| v.as_i64()) else {
                complete_failed(
                    channel,
                    call.session_id,
                    call.invocation_id,
                    "write_stdin requires an object with 'session_id'".into(),
                )
                .await;
                return;
            };
            pm.write_stdin(
                sid,
                args.get("chars").and_then(|v| v.as_str()).unwrap_or(""),
                args.get("yield_time_ms").and_then(|v| v.as_u64()),
                args.get("max_output_tokens")
                    .and_then(|v| v.as_u64())
                    .map(|v| v as usize),
                args.get("terminate").and_then(|v| v.as_bool()).unwrap_or(false),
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
        other => Err(format!("Unknown nested tool: {other}")),
    };

    let mut client = GrpcCodeModeClient::new(channel)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES);

    match result {
        Ok(output_str) => {
            let output_json = serde_json::to_vec(&output_str).unwrap_or_default();
            let _ = client
                .complete_tool_call(cm_pb::CompleteToolCallRequest {
                    session_id: call.session_id,
                    invocation_id: call.invocation_id,
                    outcome: Some(cm_pb::complete_tool_call_request::Outcome::Succeeded(
                        cm_pb::ToolCallSucceeded { output_json, result_format: cm_pb::ToolResultFormat::Json as i32 },
                    )),
                })
                .await;
        }
        Err(msg) => {
            let _ = client
                .complete_tool_call(cm_pb::CompleteToolCallRequest {
                    session_id: call.session_id,
                    invocation_id: call.invocation_id,
                    outcome: Some(cm_pb::complete_tool_call_request::Outcome::Failed(
                        cm_pb::ToolCallFailed { message: msg },
                    )),
                })
                .await;
        }
    }
}

async fn complete_failed(channel: Channel, session_id: String, invocation_id: String, message: String) {
    let mut client = GrpcCodeModeClient::new(channel);
    let _ = client
        .complete_tool_call(cm_pb::CompleteToolCallRequest {
            session_id,
            invocation_id,
            outcome: Some(cm_pb::complete_tool_call_request::Outcome::Failed(
                cm_pb::ToolCallFailed { message },
            )),
        })
        .await;
}

pub(crate) fn parse_exec_command_args(args: &serde_json::Value) -> Result<ExecCommandOptions, String> {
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

    let background = obj.get("background").and_then(|v| v.as_bool()).unwrap_or(false);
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

        let err_stdin = parse_exec_command_args(&json!({"argv": ["cat"], "stdin": 42})).unwrap_err();
        assert!(err_stdin.contains("'stdin'"), "err={err_stdin}");

        let err_tty_stdin =
            parse_exec_command_args(&json!({"argv": ["cat"], "stdin": "hi", "tty": true}))
                .unwrap_err();
        assert!(err_tty_stdin.contains("tty"), "err={err_tty_stdin}");

        let err_env =
            parse_exec_command_args(&json!({"argv": ["env"], "env": {"A": 1}})).unwrap_err();
        assert!(err_env.contains("env.A"), "err={err_env}");

        let err_non_obj = parse_exec_command_args(&json!("echo hi")).unwrap_err();
        assert!(err_non_obj.contains("requires an object"), "err={err_non_obj}");
    }

    #[test]
    fn test_nested_exec_command_schema_supports_argv_stdin_env() {
        let defs = build_nested_tool_definitions();
        let exec_def = defs.iter().find(|d| d.name == "exec_command").unwrap();
        let schema: serde_json::Value =
            serde_json::from_slice(exec_def.input_schema_json.as_ref().unwrap()).unwrap();
        assert!(schema.get("required").is_none());
        let props = schema["properties"].as_object().unwrap();
        assert!(props.contains_key("cmd"));
        assert!(props.contains_key("argv"));
        assert!(props.contains_key("stdin"));
        assert!(props.contains_key("env"));
        assert_eq!(schema["oneOf"].as_array().unwrap().len(), 2);
    }
}
