use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, Notify};
use tokio::task::JoinHandle;
use tonic::transport::{Channel, Endpoint};
use tracing::{info, warn};
use uuid::Uuid;

use crate::box_client::ExecOutcome;
use crate::cm_pb;
use crate::cm_pb::code_mode_host_client::CodeModeHostClient as GrpcCodeModeClient;
use crate::sbx::client::{SandboxRecord, SbxClient};
use crate::sbx::preamble::{SBX_TOOL_NAME, inject_sbx_preamble};

const MAX_MESSAGE_BYTES: usize = 32 * 1024 * 1024;
const DEFAULT_YIELD_TIME_MS: u32 = 10_000;
const MAX_YIELD_TIME_MS: u32 = 45_000;
const DEFAULT_MAX_OUTPUT_TOKENS: u32 = 10_000;

pub type SbxCallDispatcher = Arc<
    dyn Fn(
            Vec<u8>,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send>,
        > + Send
        + Sync,
>;

type SessionOpenedResult = Result<(String, bool), String>;

/// Lazily-started local `codex-code-mode-host` supervisor shared across all
/// Docker Cloud Sandbox boxes. Never started when no sandbox `exec` is invoked.
pub struct LocalCodeModeHost {
    state: Mutex<Option<HostState>>,
}

struct HostState {
    channel: Channel,
    _child: Option<Child>,
}

impl std::fmt::Debug for LocalCodeModeHost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalCodeModeHost").finish()
    }
}

impl Default for LocalCodeModeHost {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalCodeModeHost {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(None),
        }
    }

    pub async fn channel(&self) -> Result<Channel, String> {
        let mut guard = self.state.lock().await;
        if let Some(st) = guard.as_mut() {
            let alive = match st._child.as_mut() {
                Some(child) => matches!(child.try_wait(), Ok(None)),
                None => true,
            };
            if alive {
                return Ok(st.channel.clone());
            }
            *guard = None;
        }

        if let Ok(target) = std::env::var("CODE_MODE_HOST_TARGET") {
            let target = target.trim().to_owned();
            if !target.is_empty() {
                let uri = if target.contains("://") {
                    target
                } else {
                    format!("http://{target}")
                };
                let ch = Endpoint::from_shared(uri)
                    .map_err(|e| format!("Invalid CODE_MODE_HOST_TARGET: {e}"))?
                    .connect_timeout(Duration::from_secs(10))
                    .tcp_nodelay(true)
                    .connect()
                    .await
                    .map_err(|e| format!("Failed to connect to CODE_MODE_HOST_TARGET: {e}"))?;
                *guard = Some(HostState {
                    channel: ch.clone(),
                    _child: None,
                });
                return Ok(ch);
            }
        }

        let bin = resolve_host_bin().ok_or_else(|| {
            "codex-code-mode-host binary not found (set CODE_MODE_HOST_BIN or CODE_MODE_HOST_TARGET to run code on Docker Cloud Sandboxes)".to_owned()
        })?;

        let listener = std::net::TcpListener::bind("127.0.0.1:0")
            .map_err(|e| format!("Failed to pick local port for codex-code-mode-host: {e}"))?;
        let port = listener
            .local_addr()
            .map_err(|e| format!("Failed to read local port: {e}"))?
            .port();
        drop(listener);

        let listen_addr = format!("127.0.0.1:{port}");
        let listen_url = format!("grpc://{listen_addr}");
        info!(
            "Spawning local codex-code-mode-host ({}) on {listen_url} for Docker Sandboxes",
            bin.display()
        );
        let mut child = Command::new(&bin)
            .arg("--listen")
            .arg(&listen_url)
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| format!("Failed to spawn {}: {e}", bin.display()))?;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            if let Ok(Some(status)) = child.try_wait() {
                return Err(format!(
                    "codex-code-mode-host exited early with status {status}"
                ));
            }
            if TcpStream::connect(&listen_addr).await.is_ok() {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                let _ = child.kill().await;
                return Err(format!(
                    "Timed out waiting for local codex-code-mode-host on {listen_addr}"
                ));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let ch = Endpoint::from_shared(format!("http://{listen_addr}"))
            .map_err(|e| format!("Invalid local endpoint: {e}"))?
            .connect_timeout(Duration::from_secs(10))
            .tcp_nodelay(true)
            .connect()
            .await
            .map_err(|e| format!("Failed to connect to local codex-code-mode-host: {e}"))?;

        *guard = Some(HostState {
            channel: ch.clone(),
            _child: Some(child),
        });
        Ok(ch)
    }
}

fn resolve_host_bin() -> Option<PathBuf> {
    if let Ok(raw) = std::env::var("CODE_MODE_HOST_BIN") {
        let p = PathBuf::from(raw.trim());
        if p.is_file() {
            return Some(p);
        }
    }
    let candidates = [
        PathBuf::from("/usr/local/bin/codex-code-mode-host"),
        std::env::var("HOME")
            .map(|h| PathBuf::from(h).join(".local/bin/codex-code-mode-host"))
            .unwrap_or_default(),
    ];
    for c in candidates {
        if !c.as_os_str().is_empty() && c.is_file() {
            return Some(c);
        }
    }
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let p = dir.join("codex-code-mode-host");
            if p.is_file() {
                return Some(p);
            }
        }
    }
    None
}

struct SessionState {
    channel: Option<Channel>,
    session_id: Option<String>,
    supports_catalog_revision: bool,
    catalog_installed: bool,
    session_task: Option<JoinHandle<()>>,
    subscribe_task: Option<JoinHandle<()>>,
}

/// Per-sandbox V8 code-mode session backed by `SbxClient` endpoint APIs.
pub struct SbxSandboxSession {
    host: Arc<LocalCodeModeHost>,
    client: Arc<SbxClient>,
    sbx_dispatcher: SbxCallDispatcher,
    record: Arc<tokio::sync::RwLock<SandboxRecord>>,
    state: Arc<Mutex<SessionState>>,
    session_lock: Mutex<()>,
    active_cells: Arc<Mutex<HashSet<String>>>,
    process_sessions: Arc<Mutex<HashMap<i64, TrackedProcess>>>,
    execution_workdirs: Arc<Mutex<HashMap<String, String>>>,
    next_proc_id: Arc<AtomicI64>,
    nested_tools: Vec<cm_pb::ToolDefinition>,
}

#[derive(Debug, Clone)]
struct TrackedProcess {
    process_id: String,
    resume_from: Option<String>,
}

impl std::fmt::Debug for SbxSandboxSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SbxSandboxSession").finish()
    }
}

impl SbxSandboxSession {
    pub fn new(
        host: Arc<LocalCodeModeHost>,
        client: Arc<SbxClient>,
        sbx_dispatcher: SbxCallDispatcher,
        record: SandboxRecord,
    ) -> Self {
        Self {
            host,
            client,
            sbx_dispatcher,
            record: Arc::new(tokio::sync::RwLock::new(record)),
            state: Arc::new(Mutex::new(SessionState {
                channel: None,
                session_id: None,
                supports_catalog_revision: false,
                catalog_installed: false,
                session_task: None,
                subscribe_task: None,
            })),
            session_lock: Mutex::new(()),
            active_cells: Arc::new(Mutex::new(HashSet::new())),
            process_sessions: Arc::new(Mutex::new(HashMap::new())),
            execution_workdirs: Arc::new(Mutex::new(HashMap::new())),
            next_proc_id: Arc::new(AtomicI64::new(1)),
            nested_tools: build_sandbox_tool_definitions(),
        }
    }

    pub async fn update_record(&self, rec: SandboxRecord) {
        let endpoint_changed = {
            let mut guard = self.record.write().await;
            let changed = guard.core.endpoint.as_ref().map(|e| e.uri.as_str())
                != rec.core.endpoint.as_ref().map(|e| e.uri.as_str());
            *guard = rec.clone();
            changed
        };
        if endpoint_changed {
            self.client.invalidate_endpoint_token(&rec.uid).await;
        }
    }

    pub async fn active_cell_count(&self) -> u32 {
        self.active_cells.lock().await.len() as u32
    }

    pub async fn active_shell_count(&self) -> u32 {
        self.process_sessions.lock().await.len() as u32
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
        let _guard = self.session_lock.lock().await;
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

        let channel = self.host.channel().await?;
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
        let state_for_sess = self.state.clone();
        let cells_for_sess = self.active_cells.clone();
        let notify_c = opened_notify.clone();
        let res_c = opened_result.clone();

        let session_task = tokio::spawn(async move {
            let mut current_sid: Option<String> = None;
            loop {
                match stream.message().await {
                    Ok(Some(event)) => match event.event {
                        Some(cm_pb::session_event::Event::Opened(opened)) => {
                            current_sid = Some(opened.session_id.clone());
                            *res_c.lock().await =
                                Some(Ok((opened.session_id, opened.supports_catalog_revision)));
                            notify_c.notify_one();
                        }
                        Some(cm_pb::session_event::Event::CellClosed(closed)) => {
                            cells_for_sess.lock().await.remove(&closed.cell_id);
                        }
                        _ => {}
                    },
                    Ok(None) => break,
                    Err(e) => {
                        let mut g = res_c.lock().await;
                        if g.is_none() {
                            *g = Some(Err(e.to_string()));
                            notify_c.notify_one();
                        }
                        break;
                    }
                }
            }
            if let Some(sid) = current_sid {
                let mut st = state_for_sess.lock().await;
                if st.session_id.as_deref() == Some(sid.as_str()) {
                    st.session_id = None;
                    cells_for_sess.lock().await.clear();
                }
            }
        });

        if tokio::time::timeout(Duration::from_secs(15), opened_notify.notified())
            .await
            .is_err()
        {
            session_task.abort();
            return Err("Timed out waiting for SessionOpened".into());
        }

        let (session_id, supports_rev) = match opened_result.lock().await.take() {
            Some(Ok(v)) => v,
            Some(Err(e)) => {
                session_task.abort();
                return Err(e);
            }
            None => {
                session_task.abort();
                return Err("Missing SessionOpened".into());
            }
        };

        let mut sub_client = GrpcCodeModeClient::new(channel.clone())
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        let mut tool_stream = sub_client
            .subscribe_to_tool_calls(cm_pb::SubscribeToToolCallsRequest {
                session_id: session_id.clone(),
                tool_names: vec![],
                heartbeat_interval_s: 15,
            })
            .await
            .map_err(|e| {
                session_task.abort();
                format!("SubscribeToToolCalls failed: {e}")
            })?
            .into_inner();

        let client_c = self.client.clone();
        let disp_c = self.sbx_dispatcher.clone();
        let ch_c = channel.clone();
        let proc_map = self.process_sessions.clone();
        let workdirs_map = self.execution_workdirs.clone();
        let next_pid = self.next_proc_id.clone();
        let rec_lock = self.record.clone();
        let state_for_sub = self.state.clone();
        let cells_for_sub = self.active_cells.clone();
        let sub_sid = session_id.clone();

        let subscribe_task = tokio::spawn(async move {
            while let Ok(Some(call)) = tool_stream.message().await {
                if call.heartbeat.is_some() {
                    continue;
                }
                let client_t = client_c.clone();
                let disp_t = disp_c.clone();
                let ch_t = ch_c.clone();
                let proc_t = proc_map.clone();
                let pid_t = next_pid.clone();
                let rec_t = rec_lock.read().await.clone();
                let wd_t = workdirs_map.lock().await.get(&call.execution_id).cloned();
                tokio::spawn(async move {
                    handle_sandbox_tool_call(call, rec_t, client_t, disp_t, proc_t, pid_t, wd_t, ch_t)
                        .await;
                });
            }
            warn!("Sandbox SubscribeToToolCalls stream ended for session {sub_sid}");
            let mut st = state_for_sub.lock().await;
            if st.session_id.as_deref() == Some(sub_sid.as_str()) {
                st.session_id = None;
                cells_for_sub.lock().await.clear();
            }
        });

        tokio::time::sleep(Duration::from_millis(30)).await;

        let mut st = self.state.lock().await;
        st.channel = Some(channel.clone());
        st.session_id = Some(session_id.clone());
        st.supports_catalog_revision = supports_rev;
        st.catalog_installed = false;
        st.session_task = Some(session_task);
        st.subscribe_task = Some(subscribe_task);
        Ok((channel, session_id, supports_rev, false))
    }

    pub async fn exec(
        &self,
        box_name: &str,
        code: String,
        yield_time_ms: u32,
        max_output_tokens: u32,
        workdir: Option<String>,
    ) -> Result<ExecOutcome, String> {
        let rec = self.record.read().await.clone();
        if rec.core.status != "running" {
            return Err(format!(
                "Docker sandbox '{}' is not running (status: '{}'). Call sbx.start('{}') first.",
                box_name, rec.core.status, box_name
            ));
        }
        let prepared = inject_sbx_preamble(&code);
        let (effective_code, pragma_yield, pragma_tokens) = strip_optional_pragma(&prepared)?;
        let effective_yield = pragma_yield
            .unwrap_or(yield_time_ms)
            .min(MAX_YIELD_TIME_MS);
        let effective_tokens = pragma_tokens
            .or((max_output_tokens > 0).then_some(max_output_tokens))
            .unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS)
            .max(100);

        let (channel, session_id, supports_rev, catalog_installed) = self.ensure_session().await?;
        let reuse_catalog = supports_rev && catalog_installed;

        let mut client = GrpcCodeModeClient::new(channel)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);

        let execution_id = format!("sbx-{}", &Uuid::new_v4().simple().to_string()[..12]);
        if let Some(wd) = workdir.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            self.execution_workdirs
                .lock()
                .await
                .insert(execution_id.clone(), wd.to_owned());
        }
        let mut stream = client
            .execute(cm_pb::ExecuteRequest {
                session_id,
                execution_id: execution_id.clone(),
                tool_call_id: format!("call-{}", &Uuid::new_v4().simple().to_string()[..12]),
                source: effective_code,
                enabled_tools: if reuse_catalog {
                    Vec::new()
                } else {
                    self.nested_tools.clone()
                },
                yield_time_ms: Some(u64::from(effective_yield)),
                max_output_tokens: Some(u64::from(effective_tokens)),
                catalog_revision: supports_rev.then_some(1),
            })
            .await
            .map_err(|e| format!("Sandbox Execute failed: {e}"))?
            .into_inner();

        let mut outcome: Option<cm_pb::ExecutionOutcome> = None;
        while let Some(event) = stream
            .message()
            .await
            .map_err(|e| format!("Sandbox Execute stream error: {e}"))?
        {
            match event.event {
                Some(cm_pb::execute_event::Event::Started(started)) => {
                    self.state.lock().await.catalog_installed = true;
                    if !started.cell_id.is_empty() {
                        self.active_cells.lock().await.insert(started.cell_id);
                    }
                }
                Some(cm_pb::execute_event::Event::Outcome(out)) => {
                    outcome = Some(out);
                }
                None => {}
            }
        }

        let out = outcome.ok_or_else(|| "Sandbox Execute stream ended without outcome".to_owned())?;
        let formatted = format_outcome(box_name, &out, false);
        if matches!(
            formatted.status.as_str(),
            "completed" | "terminated" | "missing"
        ) {
            self.active_cells.lock().await.remove(&formatted.cell_id);
            self.execution_workdirs.lock().await.remove(&execution_id);
        }
        Ok(formatted)
    }

    pub async fn wait(
        &self,
        box_name: &str,
        cell_id: &str,
        yield_time_ms: u32,
        max_output_tokens: u32,
        terminate: bool,
    ) -> Result<ExecOutcome, String> {
        let (channel, session_id, _, _) = self.ensure_session().await?;
        let mut client = GrpcCodeModeClient::new(channel)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);

        let effective_tokens = if max_output_tokens > 0 {
            max_output_tokens
        } else {
            DEFAULT_MAX_OUTPUT_TOKENS
        }
        .max(100);

        let resp = if terminate {
            client
                .terminate(cm_pb::TerminateRequest {
                    session_id,
                    cell_id: cell_id.to_owned(),
                    max_output_tokens: Some(u64::from(effective_tokens)),
                })
                .await
        } else {
            client
                .wait(cm_pb::WaitRequest {
                    session_id,
                    cell_id: cell_id.to_owned(),
                    wait_id: format!("wait-{}", &Uuid::new_v4().simple().to_string()[..12]),
                    yield_time_ms: u64::from(yield_time_ms.min(MAX_YIELD_TIME_MS)),
                    max_output_tokens: Some(u64::from(effective_tokens)),
                })
                .await
        }
        .map_err(|e| format!("Sandbox Wait/Terminate failed: {e}"))?
        .into_inner();

        let formatted = match resp.state {
            Some(cm_pb::wait_response::State::MissingCell(out)) => {
                self.active_cells.lock().await.remove(cell_id);
                format_outcome(box_name, &out, true)
            }
            Some(cm_pb::wait_response::State::LiveCell(out)) => {
                format_outcome(box_name, &out, false)
            }
            None => return Err("Sandbox WaitResponse contained empty state".into()),
        };
        if matches!(
            formatted.status.as_str(),
            "completed" | "terminated" | "missing"
        ) {
            self.active_cells.lock().await.remove(&formatted.cell_id);
        }
        Ok(formatted)
    }

    pub async fn close(&self) {
        let mut st = self.state.lock().await;
        if let Some(h) = st.subscribe_task.take() {
            h.abort();
        }
        if let Some(h) = st.session_task.take() {
            h.abort();
        }
        if let (Some(ch), Some(sid)) = (st.channel.take(), st.session_id.take()) {
            let mut client = GrpcCodeModeClient::new(ch);
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                client.close_session(cm_pb::CloseSessionRequest { session_id: sid }),
            )
            .await;
        }
        self.active_cells.lock().await.clear();
        self.process_sessions.lock().await.clear();
    }
}

fn strip_optional_pragma(raw: &str) -> Result<(String, Option<u32>, Option<u32>), String> {
    let (first_line, rest) = match raw.split_once('\n') {
        Some((f, r)) => (f, r),
        None => (raw, ""),
    };
    let Some(json_part) = first_line.trim_start().strip_prefix("// @exec:") else {
        return Ok((raw.to_owned(), None, None));
    };
    let val: Value = serde_json::from_str(json_part.trim())
        .map_err(|e| format!("Invalid // @exec pragma JSON: {e}"))?;
    let yield_ms = val
        .get("yield_time_ms")
        .and_then(Value::as_u64)
        .map(|v| v.min(u64::from(u32::MAX)) as u32);
    let max_tokens = val
        .get("max_output_tokens")
        .and_then(Value::as_u64)
        .map(|v| v.min(u64::from(u32::MAX)) as u32);
    Ok((rest.to_owned(), yield_ms, max_tokens))
}

fn format_outcome(box_name: &str, outcome: &cm_pb::ExecutionOutcome, missing: bool) -> ExecOutcome {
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
    let body = text_parts.join("\n");
    let elapsed_s = (outcome.code_mode_host_duration_ns as f64) / 1_000_000_000.0;
    let (status, header, error_text) = if missing {
        (
            "missing".to_owned(),
            format!("Cell {} is not running or has already finished.", outcome.cell_id),
            None,
        )
    } else {
        match &outcome.outcome {
            Some(cm_pb::execution_outcome::Outcome::Yielded(_)) => (
                "yielded".to_owned(),
                format!("Wall time: {elapsed_s:.4} seconds\nScript running with cell ID {}", outcome.cell_id),
                None,
            ),
            Some(cm_pb::execution_outcome::Outcome::Terminated(_)) => (
                "terminated".to_owned(),
                format!("Wall time: {elapsed_s:.4} seconds\nScript terminated (cell ID {})", outcome.cell_id),
                None,
            ),
            Some(cm_pb::execution_outcome::Outcome::Completed(c)) => {
                if let Some(err) = &c.error_text {
                    (
                        "completed".to_owned(),
                        format!("Wall time: {elapsed_s:.4} seconds\nScript failed:\n{err}"),
                        Some(err.clone()),
                    )
                } else {
                    (
                        "completed".to_owned(),
                        format!("Wall time: {elapsed_s:.4} seconds\nScript completed"),
                        None,
                    )
                }
            }
            None => (
                "completed".to_owned(),
                format!("Wall time: {elapsed_s:.4} seconds\nScript completed"),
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
        lines.push(format!("{label}\n{body}"));
    }
    if more_output {
        lines.push(format!(
            "More output available. Call wait with cell_id='{}'.",
            outcome.cell_id
        ));
    }

    ExecOutcome {
        box_name: box_name.to_owned(),
        cell_id: outcome.cell_id.clone(),
        status,
        text: lines.join("\n"),
        more_output,
        error_text,
        figures,
    }
}

fn build_sandbox_tool_definitions() -> Vec<cm_pb::ToolDefinition> {
    let exec_schema = json!({
        "type": "object",
        "properties": {
            "cmd": {"type": "string"},
            "argv": {"type": "array", "items": {"type": "string"}, "minItems": 1},
            "stdin": {"type": "string"},
            "env": {"type": "object", "additionalProperties": {"type": "string"}},
            "workdir": {"type": "string"},
            "shell": {"type": "string"},
            "login": {"type": "boolean"},
            "tty": {"type": "boolean"},
            "background": {"type": "boolean"},
            "timeout_ms": {"type": "number"},
            "yield_time_ms": {"type": "number"},
            "max_output_tokens": {"type": "number"}
        }
    });
    let wait_command_schema = json!({
        "type": "object",
        "properties": {
            "session_ids": {"type": "array", "items": {"type": "number"}, "minItems": 1},
            "wait_mode": {"type": "string", "enum": ["any", "all"]},
            "max_output_tokens": {"type": "number"}
        },
        "required": ["session_ids"]
    });
    let write_stdin_schema = json!({
        "type": "object",
        "properties": {
            "session_id": {"type": "number"},
            "chars": {"type": "string"},
            "yield_time_ms": {"type": "number"},
            "max_output_tokens": {"type": "number"},
            "terminate": {"type": "boolean"}
        },
        "required": ["session_id"]
    });
    let sbx_schema = json!({
        "type": "object",
        "properties": {
            "op": {"type": "string"}
        },
        "required": ["op"],
        "additionalProperties": true
    });

    vec![
        cm_pb::ToolDefinition {
            name: "exec_command".into(),
            tool_name: Some(cm_pb::ToolName {
                name: "exec_command".into(),
                namespace: None,
            }),
            description: "Runs a command inside the Docker Cloud Sandbox.".into(),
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
            description: "Waits for one or more running sandbox process sessions to exit.".into(),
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
            description: "Writes stdin to a running sandbox process session and polls output.".into(),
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
            description: "Applies a Codex patch inside the Docker Cloud Sandbox.".into(),
            kind: cm_pb::ToolKind::Freeform as i32,
            input_schema_json: None,
            output_schema_json: None,
            pauses_cell_deadline: false,
            signature: None,
        },
        cm_pb::ToolDefinition {
            name: SBX_TOOL_NAME.into(),
            tool_name: Some(cm_pb::ToolName {
                name: SBX_TOOL_NAME.into(),
                namespace: None,
            }),
            description: "Docker Cloud Sandboxes lifecycle API.".into(),
            kind: cm_pb::ToolKind::Function as i32,
            input_schema_json: Some(serde_json::to_vec(&sbx_schema).unwrap_or_default()),
            output_schema_json: None,
            pauses_cell_deadline: false,
            signature: None,
        },
    ]
}

async fn handle_sandbox_tool_call(
    call: cm_pb::ToolCall,
    rec: SandboxRecord,
    client: Arc<SbxClient>,
    sbx_dispatcher: SbxCallDispatcher,
    process_sessions: Arc<Mutex<HashMap<i64, TrackedProcess>>>,
    next_proc_id: Arc<AtomicI64>,
    default_workdir: Option<String>,
    channel: Channel,
) {
    let tool_name = call
        .tool_name
        .as_ref()
        .map(|t| t.name.as_str())
        .unwrap_or("");
    let raw_input = call.input_json.unwrap_or_default();

    let mut grpc = GrpcCodeModeClient::new(channel)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES);

    if tool_name == SBX_TOOL_NAME {
        match (sbx_dispatcher)(raw_input).await {
            Ok(output_json) => {
                let _ = grpc
                    .complete_tool_call(cm_pb::CompleteToolCallRequest {
                        session_id: call.session_id,
                        invocation_id: call.invocation_id,
                        outcome: Some(cm_pb::complete_tool_call_request::Outcome::Succeeded(
                            cm_pb::ToolCallSucceeded { output_json, result_format: cm_pb::ToolResultFormat::Json as i32 },
                        )),
                    })
                    .await;
            }
            Err(message) => {
                let _ = grpc
                    .complete_tool_call(cm_pb::CompleteToolCallRequest {
                        session_id: call.session_id,
                        invocation_id: call.invocation_id,
                        outcome: Some(cm_pb::complete_tool_call_request::Outcome::Failed(
                            cm_pb::ToolCallFailed { message },
                        )),
                    })
                    .await;
            }
        }
        return;
    }

    let args: Value = if raw_input.is_empty() {
        json!({})
    } else {
        match serde_json::from_slice(&raw_input) {
            Ok(v) => v,
            Err(e) => {
                let _ = grpc
                    .complete_tool_call(cm_pb::CompleteToolCallRequest {
                        session_id: call.session_id,
                        invocation_id: call.invocation_id,
                        outcome: Some(cm_pb::complete_tool_call_request::Outcome::Failed(
                            cm_pb::ToolCallFailed {
                                message: format!("Invalid tool input JSON: {e}"),
                            },
                        )),
                    })
                    .await;
                return;
            }
        }
    };

    let result: Result<String, String> = match tool_name {
        "exec_command" => {
            run_sandbox_exec_command(
                &client,
                &rec,
                &args,
                default_workdir.as_deref(),
                &process_sessions,
                &next_proc_id,
            )
            .await
        }
        "wait_command" => run_sandbox_wait_command(&client, &rec, &args, &process_sessions).await,
        "write_stdin" => run_sandbox_write_stdin(&client, &rec, &args, &process_sessions).await,
        "apply_patch" => run_sandbox_apply_patch(&client, &rec, &args).await,
        other => Err(format!("Unknown nested tool: {other}")),
    };

    match result {
        Ok(text) => {
            let output_json = serde_json::to_vec(&text).unwrap_or_default();
            let _ = grpc
                .complete_tool_call(cm_pb::CompleteToolCallRequest {
                    session_id: call.session_id,
                    invocation_id: call.invocation_id,
                    outcome: Some(cm_pb::complete_tool_call_request::Outcome::Succeeded(
                        cm_pb::ToolCallSucceeded { output_json, result_format: cm_pb::ToolResultFormat::Json as i32 },
                    )),
                })
                .await;
        }
        Err(message) => {
            let _ = grpc
                .complete_tool_call(cm_pb::CompleteToolCallRequest {
                    session_id: call.session_id,
                    invocation_id: call.invocation_id,
                    outcome: Some(cm_pb::complete_tool_call_request::Outcome::Failed(
                        cm_pb::ToolCallFailed { message },
                    )),
                })
                .await;
        }
    }
}

async fn run_sandbox_exec_command(
    client: &SbxClient,
    rec: &SandboxRecord,
    args: &Value,
    default_workdir: Option<&str>,
    process_sessions: &Arc<Mutex<HashMap<i64, TrackedProcess>>>,
    next_proc_id: &Arc<AtomicI64>,
) -> Result<String, String> {
    let workdir = args
        .get("workdir")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or(default_workdir);
    let env: BTreeMap<String, String> = args
        .get("env")
        .and_then(Value::as_object)
        .map(|obj| {
            obj.iter()
                .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_owned())))
                .collect()
        })
        .unwrap_or_default();
    let tty = args.get("tty").and_then(Value::as_bool).unwrap_or(false);
    let stdin_data = args.get("stdin").and_then(Value::as_str);
    let background = args.get("background").and_then(Value::as_bool).unwrap_or(false);
    let yield_ms = if background {
        0
    } else {
        args.get("yield_time_ms")
            .and_then(Value::as_u64)
            .unwrap_or(u64::from(DEFAULT_YIELD_TIME_MS))
    };

    let cmd: Vec<String> = if let Some(argv) = args.get("argv").and_then(Value::as_array) {
        argv.iter()
            .filter_map(|v| v.as_str().map(ToOwned::to_owned))
            .collect()
    } else if let Some(cmd_str) = args.get("cmd").and_then(Value::as_str) {
        let shell = args
            .get("shell")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("/bin/bash");
        let login = args.get("login").and_then(Value::as_bool).unwrap_or(true);
        let flag = if login { "-lc" } else { "-c" };
        vec![shell.to_owned(), flag.to_owned(), cmd_str.to_owned()]
    } else {
        return Err("exec_command requires either 'cmd' or 'argv'".into());
    };

    if cmd.is_empty() {
        return Err("exec_command argv must not be empty".into());
    }

    let env_opt = (!env.is_empty()).then_some(&env);
    let start = Instant::now();

    let proc_id = client
        .create_process(rec, cmd, workdir, env_opt, tty)
        .await
        .map_err(|e| e.to_string())?;
    if let Some(input) = stdin_data {
        client
            .interact_process(rec, &proc_id, Some(input.as_bytes()), true)
            .await
            .map_err(|e| e.to_string())?;
    }

    let deadline = tokio::time::Instant::now() + Duration::from_millis(yield_ms.min(45_000));
    let mut accumulated = String::new();
    let mut resume_from: Option<String> = None;
    loop {
        let page = client
            .read_process_output(rec, &proc_id, resume_from.as_deref())
            .await
            .map_err(|e| e.to_string())?;
        accumulated.push_str(&page.text);
        if page.next_resume_from.is_some() {
            resume_from = page.next_resume_from;
        }
        if let Some(code) = page.exit_code {
            let wall = start.elapsed().as_secs_f64();
            return Ok(format!(
                "Wall time: {wall:.4} seconds\nProcess exited with code {code}\nOutput:\n{accumulated}"
            ));
        }
        if tokio::time::Instant::now() >= deadline {
            let sid = next_proc_id.fetch_add(1, Ordering::SeqCst);
            process_sessions.lock().await.insert(
                sid,
                TrackedProcess {
                    process_id: proc_id,
                    resume_from,
                },
            );
            let wall = start.elapsed().as_secs_f64();
            return Ok(format!(
                "Wall time: {wall:.4} seconds\nProcess running with session ID {sid}\nOutput:\n{accumulated}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

async fn run_sandbox_wait_command(
    client: &SbxClient,
    rec: &SandboxRecord,
    args: &Value,
    process_sessions: &Arc<Mutex<HashMap<i64, TrackedProcess>>>,
) -> Result<String, String> {
    let arr = args
        .get("session_ids")
        .and_then(Value::as_array)
        .ok_or_else(|| "wait_command requires a non-empty 'session_ids' array".to_owned())?;
    let mut unique_ids = Vec::with_capacity(arr.len());
    for item in arr {
        let sid = item
            .as_i64()
            .ok_or_else(|| "wait_command 'session_ids' elements must all be integers".to_owned())?;
        if !unique_ids.contains(&sid) {
            unique_ids.push(sid);
        }
    }
    if unique_ids.is_empty() {
        return Err("wait_command requires a non-empty 'session_ids' array".into());
    }
    let wait_all = match args.get("wait_mode").and_then(Value::as_str) {
        None | Some("any") => false,
        Some("all") => true,
        Some(other) => {
            return Err(format!(
                "wait_command 'wait_mode' must be 'any' or 'all', got '{other}'"
            ));
        }
    };

    let mut tracked: Vec<(i64, TrackedProcess, String, Option<i32>)> = {
        let map = process_sessions.lock().await;
        let mut out = Vec::with_capacity(unique_ids.len());
        for sid in &unique_ids {
            let entry = map
                .get(sid)
                .cloned()
                .ok_or_else(|| format!("Unknown sandbox session ID {sid}"))?;
            out.push((*sid, entry, String::new(), None));
        }
        out
    };

    let start = Instant::now();
    loop {
        let mut exited_count = 0usize;
        for (_, entry, acc, exit_code) in &mut tracked {
            if exit_code.is_some() {
                exited_count += 1;
                continue;
            }
            let page = client
                .read_process_output(rec, &entry.process_id, entry.resume_from.as_deref())
                .await
                .map_err(|e| e.to_string())?;
            acc.push_str(&page.text);
            if page.next_resume_from.is_some() {
                entry.resume_from = page.next_resume_from;
            }
            if let Some(code) = page.exit_code {
                *exit_code = Some(code);
                exited_count += 1;
            }
        }
        let done = if wait_all {
            exited_count == tracked.len()
        } else {
            exited_count > 0
        };
        if done {
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    let wall = start.elapsed().as_secs_f64();
    let mut map = process_sessions.lock().await;
    let mut sections = Vec::with_capacity(tracked.len());
    for (sid, entry, acc, exit_code) in tracked {
        let body = if let Some(code) = exit_code {
            map.remove(&sid);
            format!("Wall time: {wall:.4} seconds
Process exited with code {code}
Output:
{acc}")
        } else {
            if let Some(stored) = map.get_mut(&sid) {
                stored.resume_from = entry.resume_from;
            }
            format!("Wall time: {wall:.4} seconds
Process running with session ID {sid}
Output:
{acc}")
        };
        if unique_ids.len() == 1 {
            return Ok(body);
        }
        sections.push(format!("=== Session {sid} ===
{body}"));
    }
    Ok(sections.join("

"))
}

async fn run_sandbox_write_stdin(
    client: &SbxClient,
    rec: &SandboxRecord,
    args: &Value,
    process_sessions: &Arc<Mutex<HashMap<i64, TrackedProcess>>>,
) -> Result<String, String> {
    let sid = args
        .get("session_id")
        .and_then(Value::as_i64)
        .ok_or_else(|| "write_stdin requires 'session_id'".to_owned())?;
    let tracked = process_sessions
        .lock()
        .await
        .get(&sid)
        .cloned()
        .ok_or_else(|| format!("Unknown sandbox session ID {sid}"))?;
    let proc_id = tracked.process_id;
    let mut resume_from = tracked.resume_from;
    let chars = args.get("chars").and_then(Value::as_str).unwrap_or("");
    let yield_ms = args
        .get("yield_time_ms")
        .and_then(Value::as_u64)
        .unwrap_or(250)
        .min(45_000);

    let start = Instant::now();
    if !chars.is_empty() {
        client
            .interact_process(rec, &proc_id, Some(chars.as_bytes()), false)
            .await
            .map_err(|e| e.to_string())?;
    }
    if yield_ms > 0 {
        tokio::time::sleep(Duration::from_millis(yield_ms.min(500))).await;
    }
    let page = client
        .read_process_output(rec, &proc_id, resume_from.as_deref())
        .await
        .map_err(|e| e.to_string())?;
    if page.next_resume_from.is_some() {
        resume_from = page.next_resume_from;
    }
    let wall = start.elapsed().as_secs_f64();
    if let Some(code) = page.exit_code {
        process_sessions.lock().await.remove(&sid);
        Ok(format!(
            "Wall time: {wall:.4} seconds\nProcess exited with code {code}\nOutput:\n{}",
            page.text
        ))
    } else {
        if let Some(entry) = process_sessions.lock().await.get_mut(&sid) {
            entry.resume_from = resume_from;
        }
        Ok(format!(
            "Wall time: {wall:.4} seconds\nProcess running with session ID {sid}\nOutput:\n{}",
            page.text
        ))
    }
}

async fn run_sandbox_apply_patch(
    client: &SbxClient,
    rec: &SandboxRecord,
    args: &Value,
) -> Result<String, String> {
    let patch_str = if let Some(s) = args.as_str() {
        s
    } else {
        args.get("patch")
            .and_then(Value::as_str)
            .unwrap_or("")
    };
    if patch_str.trim().is_empty() {
        return Err("apply_patch requires a non-empty patch string".into());
    }
    let encoded = BASE64_STD.encode(patch_str.as_bytes());
    let script = r#"
import base64, os, sys
from pathlib import Path

patch = base64.b64decode(sys.argv[1]).decode("utf-8")
lines = patch.splitlines()
if not lines or lines[0].strip() != "*** Begin Patch":
    sys.exit("Invalid patch: missing *** Begin Patch")
i = 1
changed = []
while i < len(lines):
    line = lines[i]
    if line.strip() == "*** End Patch":
        break
    if line.startswith("*** Add File: "):
        path = Path(line[14:].strip())
        i += 1
        buf = []
        while i < len(lines) and not lines[i].startswith("*** "):
            if not lines[i].startswith("+"):
                sys.exit(f"Invalid Add File line: {lines[i]}")
            buf.append(lines[i][1:])
            i += 1
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(buf) + ("\n" if buf else ""), encoding="utf-8")
        changed.append(f"A {path}")
    elif line.startswith("*** Delete File: "):
        path = Path(line[17:].strip())
        path.unlink(missing_ok=True)
        changed.append(f"D {path}")
        i += 1
    elif line.startswith("*** Update File: "):
        path = Path(line[17:].strip())
        i += 1
        move_to = None
        if i < len(lines) and lines[i].startswith("*** Move to: "):
            move_to = Path(lines[i][13:].strip())
            i += 1
        orig = path.read_text(encoding="utf-8").splitlines()
        raw_orig = path.read_text(encoding="utf-8")
        newline = "\r\n" if "\r\n" in raw_orig else "\n"
        had_trailing_nl = raw_orig.endswith("\r\n") or raw_orig.endswith("\n")
        hunks = []
        while i < len(lines) and (lines[i].strip() == "*** End of File" or not lines[i].startswith("*** ")):
            if lines[i].startswith("@@"):
                header = lines[i][2:].strip()
                i += 1
                hunk = []
                end_of_file = False
                while i < len(lines) and not lines[i].startswith("@@"):
                    if lines[i].strip() == "*** End of File":
                        end_of_file = True
                        i += 1
                        break
                    if lines[i].startswith("*** "):
                        break
                    hunk.append(lines[i])
                    i += 1
                hunks.append((header, hunk, end_of_file))
            else:
                i += 1
        cur = list(orig)
        cursor = 0
        for header, h, end_of_file in hunks:
            search_start = cursor
            context_found_at = None
            if header:
                for k in range(cursor, len(cur)):
                    if header in cur[k]:
                        context_found_at = k
                        search_start = k
                        break
                if context_found_at is None:
                    sys.exit(f"Failed to find context header '{header}' in {path}")
            old = [l[1:] for l in h if l.startswith((" ", "-"))]
            new = [l[1:] for l in h if l.startswith((" ", "+"))]
            if not old:
                insert_pos = (context_found_at + 1) if (context_found_at is not None and not end_of_file) else len(cur)
                cur[insert_pos:insert_pos] = new
                cursor = insert_pos + len(new)
                continue
            def find_sub(start_idx, eof):
                if eof:
                    pos = len(cur) - len(old)
                    if pos >= start_idx and cur[pos:pos+len(old)] == old:
                        return pos
                    return -1
                for k in range(start_idx, len(cur) - len(old) + 1):
                    if cur[k:k+len(old)] == old:
                        return k
                return -1
            idx = find_sub(search_start, end_of_file)
            if idx < 0 and not header and not end_of_file and search_start > 0:
                idx = find_sub(0, False)
            if idx < 0:
                sys.exit(f"Failed to match hunk in {path}")
            cur = cur[:idx] + new + cur[idx+len(old):]
            cursor = idx + len(new)
        target = move_to or path
        target.parent.mkdir(parents=True, exist_ok=True)
        rendered = newline.join(cur) + (newline if (cur and (had_trailing_nl or not raw_orig)) else "")
        target.write_text(rendered, encoding="utf-8")
        if move_to and move_to != path:
            path.unlink(missing_ok=True)
        changed.append(f"M {target}")
    else:
        i += 1
print("Success. Updated the following files:\n" + "\n".join(changed))
"#;
    let res = client
        .exec_process(
            rec,
            vec![
                "python3".into(),
                "-c".into(),
                script.into(),
                encoded,
            ],
            None,
            None,
            Duration::from_secs(30),
        )
        .await
        .map_err(|e| e.to_string())?;
    if res.exit_code != 0 {
        return Err(format!(
            "apply_patch failed (exit {}): {}{}",
            res.exit_code, res.stdout, res.stderr
        ));
    }
    Ok(res.stdout)
}
