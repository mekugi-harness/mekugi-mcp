use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use crate::local_state::{PendingCellReceipt, finish_chunk};
use codex_shell_command::parse_command::shlex_join;
use codex_utils_pty::{
    ChildFds, ProcessHandle, TerminalSize, spawn_pipe_process, spawn_pty_process,
};
use tokio::sync::{Mutex, Notify, watch};
use tokio::task::JoinHandle;

pub const DEFAULT_SHELL_YIELD_TIME_MS: u64 = 10_000;
pub const MAX_SHELL_YIELD_TIME_MS: u64 = 40_000;
pub const DEFAULT_MAX_OUTPUT_TOKENS: usize = 10_000;
const CHARS_PER_TOKEN: usize = 4;
const MAX_BUFFER_BYTES: usize = 2 * 1024 * 1024;
const EXITED_SESSION_TTL: Duration = Duration::from_secs(600);

/// Daemon-private configuration and systemd runtime variables that must not
/// leak into agent child shells (e.g. to prevent exposing DEVBOX_INTERNAL_TOKEN
/// or shadowing docker compose .env interpolation on the host).
const SCRUBBED_DAEMON_ENV_VARS: &[&str] = &[
    "DEVBOX_INTERNAL_TOKEN",
    "DEVBOX_GRPC_ADDR",
    "DEVBOX_HOST",
    "DEVBOX_PORT",
    "DEVBOX_WORKDIR",
    "DEVBOX_SHELL",
    "CODE_MODE_HOST_BIN",
    "CODE_MODE_HOST_TARGET",
    "CODE_MODE_DOCS_PATH",
    "MAX_CELL_YIELD_TIME_MS",
    "NOTIFY_SOCKET",
    "WATCHDOG_USEC",
    "WATCHDOG_PID",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecCommandMode {
    Shell {
        cmd: String,
        shell: Option<String>,
        login: bool,
    },
    Argv {
        program: String,
        args: Vec<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitMode {
    Any,
    All,
}

#[derive(Debug)]
pub struct ExecCommandOptions {
    pub mode: ExecCommandMode,
    pub workdir: Option<String>,
    pub stdin: Option<String>,
    pub env: Option<HashMap<String, String>>,
    pub tty: bool,
    pub background: bool,
    pub timeout_ms: Option<u64>,
    pub yield_time_ms: Option<u64>,
    pub max_output_tokens: Option<usize>,
}

pub fn truncate_output(text: &str, max_tokens: usize) -> String {
    let max_chars = max_tokens.saturating_mul(CHARS_PER_TOKEN).max(256);
    let total_chars = text.chars().count();
    if total_chars <= max_chars {
        return text.to_owned();
    }
    let head = max_chars / 2;
    let tail = max_chars - head;
    let omitted = total_chars - max_chars;
    let head_str: String = text.chars().take(head).collect();
    let tail_str: String = text
        .chars()
        .skip(total_chars.saturating_sub(tail))
        .collect();
    format!(
        "{head_str}
...[{omitted} chars truncated]...
{tail_str}"
    )
}

const SHELL_HELPER_NAMES: &[&str] = &["mcat", "mfinspect", "msymbol", "mrun"];

fn find_mekugi_app_server() -> Option<PathBuf> {
    if let Ok(host_bin) = std::env::var("CODE_MODE_HOST_BIN")
        && let Some(parent) = Path::new(&host_bin).parent()
    {
        let candidate = parent.join("mekugi-app-server");
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(parent) = exe.parent()
    {
        let candidate = parent.join("mekugi-app-server");
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join("mekugi-app-server");
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

#[cfg(unix)]
fn prepare_shell_helper_bin(session_tmp: &Path) -> Option<PathBuf> {
    use std::os::unix::fs::symlink;
    let target = find_mekugi_app_server()?;
    let bin_dir = session_tmp.join("bin");
    std::fs::create_dir_all(&bin_dir).ok()?;
    for name in SHELL_HELPER_NAMES {
        let link = bin_dir.join(name);
        if let Ok(existing) = std::fs::read_link(&link)
            && existing == target
        {
            continue;
        }
        let _ = std::fs::remove_file(&link);
        let _ = symlink(&target, &link);
    }
    Some(bin_dir)
}

#[cfg(not(unix))]
fn prepare_shell_helper_bin(_session_tmp: &Path) -> Option<PathBuf> {
    None
}

struct CommandReceipt {
    ticket: uuid::Uuid,
    started_ms: i64,
    command: String,
    cwd: String,
}

#[derive(Default)]
struct SessionOutput {
    bytes: VecDeque<u8>,
    unread: usize,
    receipt: Option<CommandReceipt>,
}

impl SessionOutput {
    fn append(&mut self, chunk: &[u8]) {
        self.bytes.extend(chunk);
        let excess = self.bytes.len().saturating_sub(MAX_BUFFER_BYTES);
        if excess > 0 {
            self.bytes.drain(..excess);
            self.unread = self.unread.saturating_sub(excess);
        }
    }

    fn read(&mut self, terminal: bool) -> (String, Option<(CommandReceipt, VecDeque<u8>)>) {
        let output =
            String::from_utf8_lossy(&self.bytes.make_contiguous()[self.unread..]).into_owned();
        let finished = if terminal {
            self.receipt
                .take()
                .map(|run| (run, std::mem::take(&mut self.bytes)))
        } else {
            None
        };
        if self.receipt.is_some() {
            self.unread = self.bytes.len();
        } else {
            self.bytes.clear();
            self.unread = 0;
        }
        (output, finished)
    }
}

struct ManagedSession {
    handle: ProcessHandle,
    started_at: Instant,
    buffer: Arc<Mutex<SessionOutput>>,
    notify: Arc<Notify>,
    exit_rx: watch::Receiver<bool>,
    reader_task: JoinHandle<()>,
    reaper_task: JoinHandle<()>,
    timeout_task: Mutex<Option<JoinHandle<()>>>,
}

impl ManagedSession {
    async fn read_output(
        &self,
        observer: Option<&PendingCellReceipt>,
        code: Option<i32>,
    ) -> String {
        let (output, finished) = self.buffer.lock().await.read(code.is_some());
        if let Some((run, mut bytes)) = finished {
            // A wait can run in a later cell or even another turn. Never
            // attribute a background command to a different turn.
            let owner = observer.filter(|cell| cell.ticket == run.ticket);
            let recorder = owner.map(|cell| cell.recorder.clone()).unwrap_or_default();
            recorder.record_run(
                run.command,
                Some(run.cwd.clone()),
                code,
                Some(&String::from_utf8_lossy(bytes.make_contiguous())),
            );
            if owner.is_none() {
                let mut pending = Some(PendingCellReceipt {
                    ticket: run.ticket,
                    started_ms: run.started_ms,
                    workdir: run.cwd.into(),
                    recorder,
                });
                finish_chunk(&mut pending, vec![], false, None).await;
            }
        }
        output
    }

    async fn abort_background_tasks(&self) {
        self.reader_task.abort();
        self.reaper_task.abort();
        if let Some(task) = self.timeout_task.lock().await.take() {
            task.abort();
        }
    }

    async fn terminate(&self) {
        self.handle.terminate();
        self.abort_background_tasks().await;
    }
}

pub struct ProcessManager {
    default_workdir: PathBuf,
    default_shell: String,
    session_tmp: PathBuf,
    helper_bin_dir: Option<PathBuf>,
    next_id: AtomicI64,
    sessions: Arc<Mutex<HashMap<i64, Arc<ManagedSession>>>>,
}

impl ProcessManager {
    pub fn new(default_workdir: PathBuf, default_shell: String) -> Self {
        let fallback_tmp = std::env::temp_dir().join("mekugi-session");
        let candidate = std::env::var("SESSION_TMP")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| fallback_tmp.clone());
        let session_tmp = if std::fs::create_dir_all(&candidate).is_ok() {
            candidate
        } else {
            let _ = std::fs::create_dir_all(&fallback_tmp);
            fallback_tmp
        };
        let helper_bin_dir = prepare_shell_helper_bin(&session_tmp);
        Self {
            default_workdir,
            default_shell,
            session_tmp,
            helper_bin_dir,
            next_id: AtomicI64::new(1000),
            sessions: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn active_session_count(&self) -> u32 {
        let map = self.sessions.lock().await;
        map.values().filter(|s| !s.handle.has_exited()).count() as u32
    }

    fn resolve_workdir(&self, workdir: Option<&str>) -> PathBuf {
        let path = match workdir.map(str::trim).filter(|s| !s.is_empty()) {
            Some(w) => {
                let p = Path::new(w);
                if p.is_absolute() {
                    p.to_path_buf()
                } else {
                    self.default_workdir.join(p)
                }
            }
            None => self.default_workdir.clone(),
        };
        let _ = std::fs::create_dir_all(&path);
        std::fs::canonicalize(&path).unwrap_or(path)
    }

    fn build_env(&self, extra_env: Option<&HashMap<String, String>>) -> HashMap<String, String> {
        Self::build_env_from(
            std::env::vars(),
            &self.session_tmp,
            self.helper_bin_dir.as_deref(),
            extra_env,
        )
    }

    fn build_env_from<I>(
        base_vars: I,
        session_tmp: &Path,
        helper_bin_dir: Option<&Path>,
        extra_env: Option<&HashMap<String, String>>,
    ) -> HashMap<String, String>
    where
        I: IntoIterator<Item = (String, String)>,
    {
        let mut env: HashMap<String, String> = base_vars.into_iter().collect();
        for key in SCRUBBED_DAEMON_ENV_VARS {
            env.remove(*key);
        }
        env.insert("SESSION_TMP".into(), session_tmp.display().to_string());
        env.entry("TERM".into())
            .or_insert_with(|| "xterm-256color".into());
        if let Some(bin_dir) = helper_bin_dir {
            let bin_str = bin_dir.display().to_string();
            let current = env.get("PATH").cloned().unwrap_or_default();
            let already = std::env::split_paths(&current).any(|p| p == bin_dir);
            if !already {
                let updated = if current.is_empty() {
                    bin_str
                } else {
                    format!("{bin_str}:{current}")
                };
                env.insert("PATH".into(), updated);
            }
        }
        if let Some(extra) = extra_env {
            for (k, v) in extra {
                env.insert(k.clone(), v.clone());
            }
        }
        env
    }

    pub async fn exec_command(
        &self,
        options: ExecCommandOptions,
        recorder: Option<&PendingCellReceipt>,
    ) -> Result<String, String> {
        if options.tty && options.stdin.is_some() {
            return Err("exec_command 'stdin' is not supported when 'tty' is true".into());
        }
        let cwd = self.resolve_workdir(options.workdir.as_deref());
        let (program, args): (String, Vec<String>) = match &options.mode {
            ExecCommandMode::Shell { cmd, shell, login } => {
                let shell_bin = shell
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&self.default_shell);
                let args = if *login {
                    vec!["-lc".to_owned(), cmd.clone()]
                } else {
                    vec!["-c".to_owned(), cmd.clone()]
                };
                (shell_bin.to_owned(), args)
            }
            ExecCommandMode::Argv { program, args } => {
                let resolved = if !Path::new(program).is_absolute()
                    && (program.contains('/') || program.contains(std::path::MAIN_SEPARATOR))
                {
                    cwd.join(program).display().to_string()
                } else {
                    program.clone()
                };
                (resolved, args.clone())
            }
        };
        let env = self.build_env(options.env.as_ref());
        let spawned = if options.tty {
            spawn_pty_process(
                &program,
                &args,
                &cwd,
                &env,
                &None,
                TerminalSize::default(),
                ChildFds::Attached(&[]),
            )
            .await
            .map_err(|e| format!("Failed to spawn PTY command: {e}"))?
        } else {
            spawn_pipe_process(&program, &args, &cwd, &env, &None, &[])
                .await
                .map_err(|e| format!("Failed to spawn command: {e}"))?
        };

        let session_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let receipt = recorder.map(|cell| CommandReceipt {
            ticket: cell.ticket,
            started_ms: cell.started_ms,
            command: match options.mode {
                ExecCommandMode::Shell { cmd, .. } => cmd,
                ExecCommandMode::Argv { program, args } => {
                    shlex_join(&std::iter::once(program).chain(args).collect::<Vec<_>>())
                }
            },
            cwd: cwd.display().to_string(),
        });
        let buffer = Arc::new(Mutex::new(SessionOutput {
            receipt,
            ..Default::default()
        }));
        let notify = Arc::new(Notify::new());
        let (exit_watch_tx, exit_watch_rx) = watch::channel(false);

        // Drain stdout_rx and stderr_rx directly over lossless mpsc channels (no broadcast Lagged drops).
        let mut stdout_rx = spawned.stdout_rx;
        let mut stderr_rx = spawned.stderr_rx;
        let buf_clone = buffer.clone();
        let notify_clone = notify.clone();
        let reader_task = tokio::spawn(async move {
            let mut stdout_open = true;
            let mut stderr_open = true;
            while stdout_open || stderr_open {
                let maybe_chunk = tokio::select! {
                    res = stdout_rx.recv(), if stdout_open => {
                        if res.is_none() {
                            stdout_open = false;
                        }
                        res
                    }
                    res = stderr_rx.recv(), if stderr_open => {
                        if res.is_none() {
                            stderr_open = false;
                        }
                        res
                    }
                };
                if let Some(chunk) = maybe_chunk
                    && !chunk.is_empty()
                {
                    buf_clone.lock().await.append(&chunk);
                    notify_clone.notify_waiters();
                }
            }
            notify_clone.notify_waiters();
        });

        let sessions_clone = self.sessions.clone();
        let notify_exit = notify.clone();
        let exit_rx = spawned.exit_rx;
        let reaper_task = tokio::spawn(async move {
            let _ = exit_rx.await;
            let _ = exit_watch_tx.send(true);
            notify_exit.notify_waiters();
            tokio::time::sleep(EXITED_SESSION_TTL).await;
            let mut map = sessions_clone.lock().await;
            if let Some(entry) = map.remove(&session_id) {
                entry.reader_task.abort();
            }
        });

        let managed = Arc::new(ManagedSession {
            handle: spawned.session,
            started_at: Instant::now(),
            buffer,
            notify,
            exit_rx: exit_watch_rx,
            reader_task,
            reaper_task,
            timeout_task: Mutex::new(None),
        });

        if let Some(timeout_ms) = options.timeout_ms.filter(|&ms| ms > 0) {
            let timed = managed.clone();
            let handle = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(timeout_ms)).await;
                if !timed.handle.has_exited() {
                    timed.handle.terminate();
                }
            });
            *managed.timeout_task.lock().await = Some(handle);
        }

        self.sessions
            .lock()
            .await
            .insert(session_id, managed.clone());

        if let Some(stdin_str) = options.stdin {
            if stdin_str.is_empty() {
                managed.handle.close_stdin();
            } else {
                let tx = managed.handle.writer_sender();
                // Drop ProcessHandle's sender copy first so tx is the sole remaining sender
                // and EOF is delivered immediately after the payload is queued.
                managed.handle.close_stdin();
                let bytes = stdin_str.into_bytes();
                tokio::spawn(async move {
                    let _ = tx.send(bytes).await;
                });
            }
        }

        let wait_ms = if options.background {
            0
        } else {
            options
                .yield_time_ms
                .unwrap_or(DEFAULT_SHELL_YIELD_TIME_MS)
                .min(MAX_SHELL_YIELD_TIME_MS)
        };
        let max_tokens = options
            .max_output_tokens
            .unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS)
            .max(100);

        self.wait_for_session(session_id, managed, wait_ms, max_tokens, recorder)
            .await
    }

    pub async fn write_stdin(
        &self,
        session_id: i64,
        recorder: Option<&PendingCellReceipt>,
        chars: &str,
        yield_time_ms: Option<u64>,
        max_output_tokens: Option<usize>,
        terminate: bool,
    ) -> Result<String, String> {
        let managed = self
            .sessions
            .lock()
            .await
            .get(&session_id)
            .cloned()
            .ok_or_else(|| format!("Unknown or expired shell session ID: {session_id}"))?;

        let max_tokens = max_output_tokens
            .unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS)
            .max(100);

        if terminate {
            let elapsed = managed.started_at.elapsed().as_secs_f64();
            managed.terminate().await;
            self.sessions.lock().await.remove(&session_id);
            let raw_output = managed.read_output(recorder, Some(-1)).await;
            let output = self.format_output_with_spill(session_id, &raw_output, max_tokens);
            return Ok(format!(
                "Wall time: {elapsed:.4} seconds
Process terminated (session ID {session_id})
Output:
{output}"
            ));
        }

        if chars.is_empty() {
            return Err("Send nonempty chars or use wait_command for completion.".into());
        }

        let tx = managed.handle.writer_sender();
        let _ = tx.send(chars.as_bytes().to_vec()).await;

        let wait_ms = yield_time_ms.unwrap_or(250).min(MAX_SHELL_YIELD_TIME_MS);

        self.wait_for_session(session_id, managed, wait_ms, max_tokens, recorder)
            .await
    }

    pub async fn wait_command(
        &self,
        session_ids: &[i64],
        recorder: Option<&PendingCellReceipt>,
        wait_mode: WaitMode,
        max_output_tokens: Option<usize>,
    ) -> Result<String, String> {
        if session_ids.is_empty() {
            return Err("wait_command requires a non-empty 'session_ids' array".into());
        }
        let mut unique_ids = Vec::with_capacity(session_ids.len());
        for &sid in session_ids {
            if !unique_ids.contains(&sid) {
                unique_ids.push(sid);
            }
        }

        let entries: Vec<(i64, Arc<ManagedSession>)> = {
            let map = self.sessions.lock().await;
            let mut out = Vec::with_capacity(unique_ids.len());
            for sid in &unique_ids {
                let managed = map
                    .get(sid)
                    .cloned()
                    .ok_or_else(|| format!("Unknown or expired shell session ID: {sid}"))?;
                out.push((*sid, managed));
            }
            out
        };

        let watches: Vec<watch::Receiver<bool>> =
            entries.iter().map(|(_, m)| m.exit_rx.clone()).collect();

        loop {
            let exited_count = entries
                .iter()
                .zip(watches.iter())
                .filter(|((_, m), rx)| *rx.borrow() || m.handle.has_exited())
                .count();
            let done = match wait_mode {
                WaitMode::Any => exited_count > 0,
                WaitMode::All => exited_count == entries.len(),
            };
            if done {
                tokio::time::sleep(Duration::from_millis(15)).await;
                break;
            }
            let mut waiters = tokio::task::JoinSet::new();
            for (idx, rx) in watches.iter().enumerate() {
                if !(*rx.borrow() || entries[idx].1.handle.has_exited()) {
                    let mut rx_clone = rx.clone();
                    waiters.spawn(async move {
                        let _ = rx_clone.changed().await;
                    });
                }
            }
            if waiters.is_empty() {
                break;
            }
            let _ = waiters.join_next().await;
            waiters.abort_all();
        }

        let max_tokens = max_output_tokens
            .unwrap_or(DEFAULT_MAX_OUTPUT_TOKENS)
            .max(100);
        let per_session_tokens = (max_tokens / entries.len()).max(100);

        let mut sections = Vec::with_capacity(entries.len());
        for (sid, managed) in entries {
            let elapsed = managed.started_at.elapsed().as_secs_f64();
            let exited = *managed.exit_rx.borrow() || managed.handle.has_exited();
            let code = exited.then(|| managed.handle.exit_code().unwrap_or(-1));
            let raw_output = managed.read_output(recorder, code).await;
            let output = self.format_output_with_spill(sid, &raw_output, per_session_tokens);
            let body = if let Some(code) = code {
                let mut map = self.sessions.lock().await;
                if let Some(removed) = map.remove(&sid) {
                    removed.abort_background_tasks().await;
                }
                format!(
                    "Wall time: {elapsed:.4} seconds
Process exited with code {code}
Output:
{output}"
                )
            } else {
                format!(
                    "Wall time: {elapsed:.4} seconds
Process running with session ID {sid}
Output:
{output}"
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

    fn format_output_with_spill(&self, session_id: i64, raw: &str, max_tokens: usize) -> String {
        let max_chars = max_tokens.saturating_mul(CHARS_PER_TOKEN).max(256);
        if raw.chars().count() <= max_chars {
            return raw.to_owned();
        }
        let truncated = truncate_output(raw, max_tokens);
        let total_lines = raw.lines().count();
        let log_path = self.session_tmp.join(format!("cmd-{session_id}.log"));
        if std::fs::write(&log_path, raw.as_bytes()).is_ok() {
            format!(
                "{truncated}
[total_lines={total_lines} log_path={}]",
                log_path.display()
            )
        } else {
            format!(
                "{truncated}
[total_lines={total_lines}]"
            )
        }
    }

    async fn wait_for_session(
        &self,
        session_id: i64,
        managed: Arc<ManagedSession>,
        wait_ms: u64,
        max_tokens: usize,
        recorder: Option<&PendingCellReceipt>,
    ) -> Result<String, String> {
        let deadline = Instant::now() + Duration::from_millis(wait_ms);
        let mut exit_watch = managed.exit_rx.clone();
        loop {
            if *exit_watch.borrow() || managed.handle.has_exited() {
                // Brief drain so reader_task flushes final pipe bytes.
                tokio::time::sleep(Duration::from_millis(15)).await;
                break;
            }
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            let remaining = deadline - now;
            // Wait on either exit watch (no lost wakeups) or new output notification.
            let _ = tokio::time::timeout(remaining, async {
                tokio::select! {
                    _ = exit_watch.changed() => {}
                    _ = managed.notify.notified() => {}
                }
            })
            .await;
        }

        let elapsed = managed.started_at.elapsed().as_secs_f64();
        let code = (*exit_watch.borrow() || managed.handle.has_exited())
            .then(|| managed.handle.exit_code().unwrap_or(-1));
        let raw_output = managed.read_output(recorder, code).await;
        let output = self.format_output_with_spill(session_id, &raw_output, max_tokens);
        if let Some(code) = code {
            if let Some(removed) = self.sessions.lock().await.remove(&session_id) {
                removed.abort_background_tasks().await;
            }
            Ok(format!(
                "Wall time: {elapsed:.4} seconds\nProcess exited with code {code}\nOutput:\n{output}"
            ))
        } else {
            Ok(format!(
                "Wall time: {elapsed:.4} seconds\nProcess running with session ID {session_id}\nOutput:\n{output}"
            ))
        }
    }

    pub async fn close_all(&self) {
        let sessions: Vec<Arc<ManagedSession>> = {
            let mut map = self.sessions.lock().await;
            map.drain().map(|(_, s)| s).collect()
        };
        for session in sessions {
            session.terminate().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn shell_opts(cmd: &str) -> ExecCommandOptions {
        ExecCommandOptions {
            mode: ExecCommandMode::Shell {
                cmd: cmd.to_owned(),
                shell: None,
                login: false,
            },
            workdir: None,
            stdin: None,
            env: None,
            tty: false,
            background: false,
            timeout_ms: None,
            yield_time_ms: Some(5000),
            max_output_tokens: None,
        }
    }

    fn argv_opts(program: &str, args: &[&str]) -> ExecCommandOptions {
        ExecCommandOptions {
            mode: ExecCommandMode::Argv {
                program: program.to_owned(),
                args: args.iter().map(|s| (*s).to_owned()).collect(),
            },
            workdir: None,
            stdin: None,
            env: None,
            tty: false,
            background: false,
            timeout_ms: None,
            yield_time_ms: Some(5000),
            max_output_tokens: None,
        }
    }

    #[tokio::test]
    async fn test_exec_and_write_stdin() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".into());
        let out = mgr
            .exec_command(shell_opts("echo hello-rust-pty"), None)
            .await
            .unwrap();
        assert!(out.contains("Process exited with code 0"));
        assert!(out.contains("hello-rust-pty"));
        assert_eq!(mgr.active_session_count().await, 0);
        mgr.close_all().await;
    }

    #[tokio::test]
    async fn test_exec_argv_special_shell_chars_verbatim() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".into());
        let payload1 = "$(echo PWNED) `uname` $HOME";
        let payload2 = "line1\nline2 'single' \"double\" \\backslash";
        let payload3 = "; echo injected && || | > /dev/null";
        let out = mgr
            .exec_command(
                argv_opts("printf", &["%s|%s|%s", payload1, payload2, payload3]),
                None,
            )
            .await
            .unwrap();
        assert!(out.contains("Process exited with code 0"), "out={out}");
        assert!(
            out.contains(&format!("{payload1}|{payload2}|{payload3}")),
            "expected verbatim payload, got: {out}"
        );
        assert!(!out.contains("PWNED\n"), "shell expansion occurred: {out}");
        mgr.close_all().await;
    }

    #[tokio::test]
    async fn test_exec_argv_stdin_and_eof() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".into());
        let payload = "hello\n$HOME `backticks` 日本語 🚀\n";
        let mut opts = argv_opts("cat", &[]);
        opts.stdin = Some(payload.to_owned());
        let out = mgr.exec_command(opts, None).await.unwrap();
        assert!(out.contains("Process exited with code 0"), "out={out}");
        assert!(
            out.contains(payload),
            "expected stdin echoed verbatim, got: {out}"
        );
        assert_eq!(mgr.active_session_count().await, 0);
        mgr.close_all().await;
    }

    #[tokio::test]
    async fn test_exec_argv_empty_stdin_closes_eof() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".into());
        let mut opts = argv_opts("cat", &[]);
        opts.stdin = Some(String::new());
        let out = mgr.exec_command(opts, None).await.unwrap();
        assert!(out.contains("Process exited with code 0"), "out={out}");
        assert_eq!(mgr.active_session_count().await, 0);
        mgr.close_all().await;
    }

    #[tokio::test]
    async fn test_exec_env_overlay_for_argv_and_cmd() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".into());
        let env = HashMap::from([
            ("MEKUGI_TEST_A".to_owned(), "alpha-123".to_owned()),
            ("MEKUGI_TEST_B".to_owned(), "beta $raw".to_owned()),
        ]);

        let mut argv = argv_opts("printenv", &["MEKUGI_TEST_A"]);
        argv.env = Some(env.clone());
        let out_argv = mgr.exec_command(argv, None).await.unwrap();
        assert!(
            out_argv.contains("Process exited with code 0"),
            "out={out_argv}"
        );
        assert!(out_argv.contains("alpha-123"), "out={out_argv}");

        let mut shell = shell_opts("printf '%s|%s' \"$MEKUGI_TEST_A\" \"$MEKUGI_TEST_B\"");
        shell.env = Some(env);
        let out_shell = mgr.exec_command(shell, None).await.unwrap();
        assert!(
            out_shell.contains("Process exited with code 0"),
            "out={out_shell}"
        );
        assert!(out_shell.contains("alpha-123|beta $raw"), "out={out_shell}");

        mgr.close_all().await;
    }

    #[tokio::test]
    async fn test_exec_argv_nonzero_exit_code() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".into());
        let out = mgr
            .exec_command(argv_opts("false", &[]), None)
            .await
            .unwrap();
        assert!(out.contains("Process exited with code 1"), "out={out}");
        mgr.close_all().await;
    }

    #[tokio::test]
    async fn test_exec_argv_workdir() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".into());
        let mut opts = argv_opts("pwd", &[]);
        opts.workdir = Some("nested/sub".to_owned());
        let out = mgr.exec_command(opts, None).await.unwrap();
        let expected = std::fs::canonicalize(tmp.path().join("nested/sub")).unwrap();
        assert!(out.contains("Process exited with code 0"), "out={out}");
        assert!(
            out.contains(&expected.display().to_string()),
            "expected {} in {out}",
            expected.display()
        );
        mgr.close_all().await;
    }

    #[tokio::test]
    async fn test_exec_argv_running_session_write_stdin() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".into());
        let mut opts = argv_opts("cat", &[]);
        opts.yield_time_ms = Some(100);
        let out = mgr.exec_command(opts, None).await.unwrap();
        assert!(
            out.contains("Process running with session ID "),
            "out={out}"
        );
        let sid_str = out
            .lines()
            .find_map(|l| l.strip_prefix("Process running with session ID "))
            .expect("missing session ID line");
        let sid: i64 = sid_str.trim().parse().unwrap();

        let cont = mgr
            .write_stdin(sid, None, "ping-from-write-stdin\n", Some(500), None, false)
            .await
            .unwrap();
        assert!(cont.contains("ping-from-write-stdin"), "cont={cont}");
        mgr.close_all().await;
    }

    #[tokio::test]
    async fn test_exec_argv_missing_binary_returns_error() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".into());
        let err = mgr
            .exec_command(argv_opts("__mekugi_nonexistent_bin_99999__", &[]), None)
            .await
            .unwrap_err();
        assert!(err.contains("Failed to spawn command"), "err={err}");
        mgr.close_all().await;
    }

    #[tokio::test]
    async fn test_exec_tty_and_stdin_rejected() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".into());
        let mut opts = argv_opts("cat", &[]);
        opts.tty = true;
        opts.stdin = Some("hello\n".into());
        let err = mgr.exec_command(opts, None).await.unwrap_err();
        assert!(err.contains("tty"), "err={err}");
        mgr.close_all().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_exec_argv_relative_path_works_in_pipe_and_tty() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = TempDir::new().unwrap();
        let bin_dir = tmp.path().join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let script = bin_dir.join("hello.sh");
        std::fs::write(&script, "#!/bin/sh\necho rel-tool-ok\n").unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".into());
        let pipe_out = mgr
            .exec_command(argv_opts("bin/hello.sh", &[]), None)
            .await
            .unwrap();
        assert!(
            pipe_out.contains("Process exited with code 0"),
            "out={pipe_out}"
        );
        assert!(pipe_out.contains("rel-tool-ok"), "out={pipe_out}");

        let mut tty_opts = argv_opts("bin/hello.sh", &[]);
        tty_opts.tty = true;
        let tty_out = mgr.exec_command(tty_opts, None).await.unwrap();
        assert!(
            tty_out.contains("Process exited with code 0"),
            "out={tty_out}"
        );
        assert!(tty_out.contains("rel-tool-ok"), "out={tty_out}");
        mgr.close_all().await;
    }

    #[test]
    fn test_build_env_scrubs_daemon_vars_and_allows_explicit_override() {
        let base = vec![
            ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
            (
                "DEVBOX_INTERNAL_TOKEN".to_owned(),
                "super-secret".to_owned(),
            ),
            ("DEVBOX_PORT".to_owned(), "8080".to_owned()),
            ("NOTIFY_SOCKET".to_owned(), "/run/systemd/notify".to_owned()),
            ("WATCHDOG_USEC".to_owned(), "30000000".to_owned()),
        ];
        let mut extra = HashMap::new();
        extra.insert("DEVBOX_PORT".to_owned(), "9090".to_owned());
        extra.insert("CUSTOM_VAR".to_owned(), "ok".to_owned());

        let env =
            ProcessManager::build_env_from(base, Path::new("/tmp/session"), None, Some(&extra));
        assert_eq!(env.get("PATH").map(String::as_str), Some("/usr/bin:/bin"));
        assert_eq!(
            env.get("SESSION_TMP").map(String::as_str),
            Some("/tmp/session")
        );
        assert_eq!(env.get("CUSTOM_VAR").map(String::as_str), Some("ok"));
        assert_eq!(env.get("DEVBOX_PORT").map(String::as_str), Some("9090"));
        assert!(!env.contains_key("DEVBOX_INTERNAL_TOKEN"));
        assert!(!env.contains_key("NOTIFY_SOCKET"));
        assert!(!env.contains_key("WATCHDOG_USEC"));
    }

    #[tokio::test]
    async fn test_exec_argv_large_stdin_fast_exit_does_not_block() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".into());
        let mut payload = String::with_capacity(260 * 1024);
        payload.push_str("first-line-ok\n");
        for _ in 0..4096 {
            payload.push_str("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\n");
        }
        let mut opts = argv_opts("head", &["-n", "1"]);
        opts.stdin = Some(payload);
        opts.yield_time_ms = Some(3_000);

        let out = mgr.exec_command(opts, None).await.unwrap();
        assert!(out.contains("Process exited with code 0"), "out={out}");
        assert!(out.contains("first-line-ok"), "out={out}");
        mgr.close_all().await;
    }

    #[tokio::test]
    async fn test_exec_argv_large_stdin_unconsumed_respects_yield_time() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".into());
        let payload = "x".repeat(256 * 1024);
        let mut opts = argv_opts("sleep", &["5"]);
        opts.stdin = Some(payload);
        opts.yield_time_ms = Some(200);

        let started = Instant::now();
        let out = mgr.exec_command(opts, None).await.unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "exec_command blocked past yield_time_ms: {:?}",
            started.elapsed()
        );
        assert!(out.contains("Process running with session ID"), "out={out}");
        mgr.close_all().await;
    }

    #[tokio::test]
    async fn wait_in_another_turn_delivers_only_to_the_launch_ticket() {
        use codex_code_mode::receipt_delivery::ReceiptInbox;
        use tokio::io::AsyncWriteExt;

        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".to_owned());
        let inbox = ReceiptInbox::bind().await.unwrap();
        let owner = PendingCellReceipt {
            ticket: inbox.ticket(),
            started_ms: 1,
            workdir: tmp.path().to_path_buf(),
            recorder: Arc::default(),
        };
        let observer = PendingCellReceipt {
            ticket: uuid::Uuid::new_v4(),
            recorder: Arc::default(),
            ..owner.clone()
        };
        let mut command = shell_opts("read input; echo done");
        command.background = true;
        mgr.exec_command(command, Some(&owner)).await.unwrap();
        let sid = *mgr.sessions.lock().await.keys().next().unwrap();
        let receive = async {
            let (receipt, mut ack) = inbox.receive().await.unwrap();
            ack.write_u8(1).await.unwrap();
            receipt
        };
        let (result, receipt) = tokio::time::timeout(Duration::from_secs(6), async {
            tokio::join!(
                mgr.write_stdin(sid, Some(&observer), "ok\n", Some(5000), None, false),
                receive
            )
        })
        .await
        .unwrap();
        assert!(result.unwrap().contains("done"));
        assert_eq!(receipt.items.len(), 1);
        assert!(observer.recorder.build_items(tmp.path(), None).is_empty());
        mgr.close_all().await;
    }

    #[tokio::test]
    async fn test_background_wait_command_and_terminate() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".to_owned());

        let recorder = PendingCellReceipt {
            ticket: uuid::Uuid::new_v4(),
            started_ms: 1,
            workdir: tmp.path().to_path_buf(),
            recorder: Arc::default(),
        };
        let mut fast = shell_opts("sleep 0.15 && echo fast-done; exit 7");
        fast.background = true;
        let out_fast = mgr.exec_command(fast, Some(&recorder)).await.unwrap();
        assert!(out_fast.contains("Process running with session ID "));
        let sid_fast: i64 = out_fast
            .lines()
            .find_map(|l| l.strip_prefix("Process running with session ID "))
            .unwrap()
            .trim()
            .parse()
            .unwrap();

        let mut slow = shell_opts("sleep 30");
        slow.background = true;
        let out_slow = mgr.exec_command(slow, None).await.unwrap();
        let sid_slow: i64 = out_slow
            .lines()
            .find_map(|l| l.strip_prefix("Process running with session ID "))
            .unwrap()
            .trim()
            .parse()
            .unwrap();

        // wait_mode = Any returns as soon as fast completes while slow stays running.
        let any_out = mgr
            .wait_command(&[sid_fast, sid_slow], Some(&recorder), WaitMode::Any, None)
            .await
            .unwrap();
        assert!(any_out.contains("fast-done"), "any_out={any_out}");
        let items = recorder.recorder.build_items(tmp.path(), None);
        assert_eq!(items.len(), 1);
        let command = serde_json::to_value(&items[0]).unwrap();
        assert_eq!(command["exitCode"], 7);
        assert_eq!(command["status"], "failed");
        assert!(
            command["aggregatedOutput"]
                .as_str()
                .unwrap()
                .contains("fast-done")
        );
        assert!(
            any_out.contains("Process exited with code 7"),
            "any_out={any_out}"
        );
        assert!(any_out.contains(&format!("Process running with session ID {sid_slow}")));

        // Empty chars without terminate must be rejected in favor of wait_command
        // while keeping the running session intact.
        let poll_err = mgr
            .write_stdin(sid_slow, None, "", Some(100), None, false)
            .await
            .unwrap_err();
        assert!(
            poll_err.contains("wait_command"),
            "expected wait_command hint, got: {poll_err}"
        );
        assert_eq!(mgr.active_session_count().await, 1);

        // Terminate the still-running slow session cleanly via write_stdin(terminate=true).
        let term_out = mgr
            .write_stdin(sid_slow, None, "", None, None, true)
            .await
            .unwrap();
        assert!(
            term_out.contains("Process terminated"),
            "term_out={term_out}"
        );
        assert_eq!(mgr.active_session_count().await, 0);
    }

    #[tokio::test]
    async fn test_exec_command_timeout_ms_terminates_process() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".to_owned());

        let mut opts = shell_opts("sleep 10");
        opts.timeout_ms = Some(150);
        opts.yield_time_ms = Some(2000);
        let out = mgr.exec_command(opts, None).await.unwrap();
        assert!(out.contains("Process exited with code "), "out={out}");
    }

    #[tokio::test]
    async fn test_truncated_output_writes_log_path() {
        let tmp = TempDir::new().unwrap();
        let mgr = ProcessManager::new(tmp.path().to_path_buf(), "/bin/bash".to_owned());
        let mut opts = shell_opts(r#"python3 -c 'print("x" * 5000)'"#);
        opts.max_output_tokens = Some(100);
        let out = mgr.exec_command(opts, None).await.unwrap();
        assert!(out.contains("log_path="), "out={out}");
        assert!(out.contains("total_lines="), "out={out}");
    }
}
