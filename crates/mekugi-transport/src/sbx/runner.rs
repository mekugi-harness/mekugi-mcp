use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use codex_code_mode::{CodeModeNestedToolCall, GrpcCodeModeSessionProvider, ToolDefinition};
use codex_code_mode::{CodeModeSessionProvider, ProcessOwnedGrpcCodeModeSessionProvider};
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::box_client::ExecOutcome;
use crate::cells::{BoxTools, Cells, MAX_CELL_YIELD_TIME_MS, tool};
use crate::sbx::client::{SandboxRecord, SbxClient};
use crate::sbx::preamble::{SBX_TOOL_NAME, inject_sbx_preamble};

const DEFAULT_YIELD_TIME_MS: u32 = 10_000;

pub type SbxCallDispatcher = Arc<
    dyn Fn(
            Vec<u8>,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send>>
        + Send
        + Sync,
>;

/// Lazily-started local `codex-code-mode-host` supervisor shared across all
/// Docker Cloud Sandbox boxes. Never started when no sandbox `exec` is invoked.
pub type LocalCodeModeHost = tokio::sync::OnceCell<Box<dyn CodeModeSessionProvider>>;

fn sandbox_provider() -> Result<Box<dyn CodeModeSessionProvider>, String> {
    if let Ok(target) = std::env::var("CODE_MODE_HOST_TARGET")
        && !target.trim().is_empty()
    {
        let target = target.trim();
        let uri = if target.contains("://") {
            target.to_owned()
        } else {
            format!("http://{target}")
        };
        return Ok(Box::new(GrpcCodeModeSessionProvider::new(uri)));
    }
    let bin = resolve_host_bin().ok_or_else(|| {
        "codex-code-mode-host binary not found (set CODE_MODE_HOST_BIN or CODE_MODE_HOST_TARGET to run code on Docker Cloud Sandboxes)".to_owned()
    })?;
    Ok(Box::new(
        ProcessOwnedGrpcCodeModeSessionProvider::with_host_program(bin),
    ))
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

/// Per-sandbox V8 code-mode session backed by `SbxClient` endpoint APIs.
pub struct SbxSandboxSession {
    host: Arc<LocalCodeModeHost>,
    client: Arc<SbxClient>,
    sbx_dispatcher: SbxCallDispatcher,
    record: Arc<tokio::sync::RwLock<SandboxRecord>>,

    session: Mutex<Option<Arc<Cells>>>,
    process_sessions: Arc<Mutex<HashMap<i64, TrackedProcess>>>,
    next_proc_id: Arc<AtomicI64>,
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

            session: Mutex::default(),
            process_sessions: Arc::default(),
            next_proc_id: Arc::new(AtomicI64::new(1)),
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

    async fn cells(&self) -> Result<Arc<Cells>, String> {
        let mut state = self.session.lock().await;
        if let Some(cells) = state.as_ref() {
            return Ok(cells.clone());
        }
        let provider = self
            .host
            .get_or_try_init(|| async { sandbox_provider() })
            .await?;
        let cells = Arc::new(Cells::open(provider.as_ref(), MAX_CELL_YIELD_TIME_MS).await?);
        *state = Some(cells.clone());
        Ok(cells)
    }

    pub async fn active_cell_count(&self) -> u32 {
        self.session
            .lock()
            .await
            .as_ref()
            .map_or(0, |s| s.active_count())
    }
    pub async fn active_shell_count(&self) -> u32 {
        self.process_sessions.lock().await.len() as u32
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

        let tools = SandboxTools {
            record: self.record.clone(),
            client: self.client.clone(),
            dispatcher: self.sbx_dispatcher.clone(),
            processes: self.process_sessions.clone(),
            next_proc_id: self.next_proc_id.clone(),
            workdir: workdir.filter(|s| !s.trim().is_empty()),
        };
        self.cells()
            .await?
            .exec(
                box_name,
                &prepared,
                Some(yield_time_ms),
                Some(max_output_tokens),
                build_sandbox_tool_definitions(),
                Box::new(tools),
            )
            .await
    }
    pub async fn wait(
        &self,
        box_name: &str,
        cell_id: &str,
        yield_time_ms: u32,
        max_output_tokens: u32,
        terminate: bool,
    ) -> Result<ExecOutcome, String> {
        self.cells()
            .await?
            .wait(
                box_name,
                cell_id,
                Some(yield_time_ms),
                Some(max_output_tokens),
                terminate,
            )
            .await
    }

    pub async fn close(&self) {
        if let Some(cells) = self.session.lock().await.take() {
            cells.close().await;
        }
        self.process_sessions.lock().await.clear();
    }
}

fn build_sandbox_tool_definitions() -> Vec<ToolDefinition> {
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
            "chars": {"type": "string", "description": "Nonempty input for the terminal."},
            "max_output_tokens": {"type": "number"}
        },
        "required": ["session_id", "chars"]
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
        tool(
            "exec_command",
            "Runs a command inside the Docker Cloud Sandbox to exit or hand off once. Use wait_command to synchronize.",
            Some(exec_schema),
            true,
        ),
        tool(
            "wait_command",
            "Wait for one or more running sandbox process sessions to exit (any or all) and return their output.",
            Some(wait_command_schema),
            false,
        ),
        tool(
            "write_stdin",
            "Writes nonempty characters to a running interactive sandbox process session and returns recent output. Use wait_command to wait for completion.",
            Some(write_stdin_schema),
            false,
        ),
        tool(
            "apply_patch",
            "Applies a Codex patch inside the Docker Cloud Sandbox.",
            None,
            false,
        ),
        tool(
            SBX_TOOL_NAME,
            "Docker Cloud Sandboxes lifecycle API.",
            Some(sbx_schema),
            false,
        ),
    ]
}

struct SandboxTools {
    record: Arc<tokio::sync::RwLock<SandboxRecord>>,
    client: Arc<SbxClient>,
    dispatcher: SbxCallDispatcher,
    processes: Arc<Mutex<HashMap<i64, TrackedProcess>>>,
    next_proc_id: Arc<AtomicI64>,
    workdir: Option<String>,
}

#[async_trait::async_trait]
impl BoxTools for SandboxTools {
    async fn invoke(&self, call: CodeModeNestedToolCall) -> Result<Value, String> {
        let args = call.input.unwrap_or_else(|| json!({}));
        let client = &self.client;
        let rec = self.record.read().await.clone();
        let processes = &self.processes;
        let result = match call.tool_name.name.as_str() {
            SBX_TOOL_NAME => {
                let bytes =
                    (self.dispatcher)(serde_json::to_vec(&args).map_err(|e| e.to_string())?)
                        .await?;
                return serde_json::from_slice(&bytes).map_err(|e| e.to_string());
            }
            "exec_command" => {
                run_sandbox_exec_command(
                    client,
                    &rec,
                    &args,
                    self.workdir.as_deref(),
                    processes,
                    &self.next_proc_id,
                )
                .await
            }
            "wait_command" => run_sandbox_wait_command(client, &rec, &args, processes).await,
            "write_stdin" => run_sandbox_write_stdin(client, &rec, &args, processes).await,
            "apply_patch" => run_sandbox_apply_patch(client, &rec, &args).await,
            other => Err(format!("Unknown nested tool: {other}")),
        };
        result.map(Value::String)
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
    let background = args
        .get("background")
        .and_then(Value::as_bool)
        .unwrap_or(false);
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
            format!(
                "Wall time: {wall:.4} seconds
Process exited with code {code}
Output:
{acc}"
            )
        } else {
            if let Some(stored) = map.get_mut(&sid) {
                stored.resume_from = entry.resume_from;
            }
            format!(
                "Wall time: {wall:.4} seconds
Process running with session ID {sid}
Output:
{acc}"
            )
        };
        if unique_ids.len() == 1 {
            return Ok(body);
        }
        sections.push(format!(
            "=== Session {sid} ===
{body}"
        ));
    }
    Ok(sections.join(
        "

",
    ))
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
    if chars.is_empty() {
        return Err("Send nonempty chars or use wait_command for completion.".into());
    }

    let start = Instant::now();
    client
        .interact_process(rec, &proc_id, Some(chars.as_bytes()), false)
        .await
        .map_err(|e| e.to_string())?;
    tokio::time::sleep(Duration::from_millis(250)).await;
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
        args.get("patch").and_then(Value::as_str).unwrap_or("")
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
            vec!["python3".into(), "-c".into(), script.into(), encoded],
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
