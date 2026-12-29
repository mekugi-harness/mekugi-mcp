pub mod client;
pub mod preamble;
pub mod runner;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::RwLock;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::box_client::{BoxStatus, ExecOutcome, TransportError};
use crate::sbx::client::{CreateSandboxParams, SandboxRecord, SbxClient, SbxConfig, SbxError};
use crate::sbx::runner::{LocalCodeModeHost, SbxCallDispatcher, SbxSandboxSession};

const DEFAULT_WAIT_TIMEOUT_MS: u64 = 120_000;

#[derive(Debug, Clone, Serialize)]
pub struct SandboxSummary {
    pub box_name: String,
    pub name: String,
    pub uid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub kits: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpus: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_mib: Option<u32>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub ports: Vec<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
}

struct SandboxEntry {
    box_name: String,
    record: SandboxRecord,
    session: Arc<SbxSandboxSession>,
}

#[derive(Default)]
struct SbxRegistry {
    order: Vec<String>,
    by_box_name: HashMap<String, SandboxEntry>,
    uid_to_box_name: HashMap<String, String>,
    last_refresh_at: Option<Instant>,
    last_error: Option<String>,
}

/// Manages optional Docker Cloud Sandboxes lifecycle monitoring, dynamic box
/// registration, `sbx.*` tool dispatch, and code-mode execution on sandboxes.
pub struct SbxManager {
    client: Arc<SbxClient>,
    host: Arc<LocalCodeModeHost>,
    static_box_names: HashSet<String>,
    registry: RwLock<SbxRegistry>,
    monitor_handle: std::sync::Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for SbxManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SbxManager")
            .field("base_url", &self.client.config().base_url)
            .finish()
    }
}

impl Drop for SbxManager {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.monitor_handle.lock()
            && let Some(h) = guard.take()
        {
            h.abort();
        }
    }
}

impl SbxManager {
    pub fn new(
        config: SbxConfig,
        static_box_names: impl IntoIterator<Item = String>,
    ) -> Result<Arc<Self>, SbxError> {
        let client = Arc::new(SbxClient::new(config)?);
        let mgr = Arc::new(Self {
            client,
            host: Arc::new(LocalCodeModeHost::new()),
            static_box_names: static_box_names.into_iter().collect(),
            registry: RwLock::new(SbxRegistry::default()),
            monitor_handle: std::sync::Mutex::new(None),
        });
        mgr.start_monitor_if_runtime();
        Ok(mgr)
    }

    fn start_monitor_if_runtime(self: &Arc<Self>) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let weak = Arc::downgrade(self);
        let interval = self.client.config().poll_interval;
        let task = handle.spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let Some(mgr) = weak.upgrade() else {
                    break;
                };
                if let Err(err) = mgr.refresh_now().await {
                    debug!("Docker Sandboxes background poll failed: {err}");
                }
            }
        });
        if let Ok(mut guard) = self.monitor_handle.lock() {
            *guard = Some(task);
        }
    }

    fn make_dispatcher(self: &Arc<Self>) -> SbxCallDispatcher {
        let weak = Arc::downgrade(self);
        Arc::new(move |raw_args: Vec<u8>| {
            let weak_c = weak.clone();
            Box::pin(async move {
                let Some(mgr) = weak_c.upgrade() else {
                    return Err("Docker Sandboxes manager has shut down".into());
                };
                mgr.handle_sbx_call(&raw_args).await
            })
        })
    }

    /// Fetch the latest sandbox list from the Docker Cloud Sandboxes control plane
    /// and reconcile the dynamic box registry without interrupting unaffected boxes.
    pub async fn refresh_now(self: &Arc<Self>) -> Result<(), SbxError> {
        match self.client.list_sandboxes().await {
            Ok(records) => {
                self.reconcile(records).await;
                Ok(())
            }
            Err(err) => {
                self.registry.write().await.last_error = Some(err.to_string());
                Err(err)
            }
        }
    }

    async fn reconcile(self: &Arc<Self>, records: Vec<SandboxRecord>) {
        let mut stale_sessions: Vec<Arc<SbxSandboxSession>> = Vec::new();
        let dispatcher = self.make_dispatcher();

        {
            let mut reg = self.registry.write().await;
            let mut existing_by_uid: HashMap<String, SandboxEntry> = HashMap::new();
            for (_, entry) in reg.by_box_name.drain() {
                existing_by_uid.insert(entry.record.uid.clone(), entry);
            }
            reg.order.clear();
            reg.uid_to_box_name.clear();

            let mut used_names: HashSet<String> = self.static_box_names.clone();
            // Pass 1: reserve existing aliases for all surviving sandbox UIDs so a
            // newly created sandbox listed first cannot steal a live box name.
            let mut assigned_names: Vec<Option<String>> = vec![None; records.len()];
            for (idx, rec) in records.iter().enumerate() {
                if let Some(prev) = existing_by_uid.get(&rec.uid)
                    && !used_names.contains(&prev.box_name)
                {
                    used_names.insert(prev.box_name.clone());
                    assigned_names[idx] = Some(prev.box_name.clone());
                }
            }

            // Pass 2: allocate unique aliases for new UIDs (or surviving UIDs whose
            // prior name collided with a static box).
            let mut new_entries: Vec<(String, SandboxEntry)> = Vec::with_capacity(records.len());
            for (idx, rec) in records.into_iter().enumerate() {
                let box_name = match assigned_names[idx].take() {
                    Some(existing_name) => existing_name,
                    None => {
                        let chosen = choose_box_name(&rec, &used_names);
                        used_names.insert(chosen.clone());
                        chosen
                    }
                };

                let entry = if let Some(mut prev) = existing_by_uid.remove(&rec.uid) {
                    prev.box_name = box_name.clone();
                    prev.record = rec;
                    prev
                } else {
                    let session = Arc::new(SbxSandboxSession::new(
                        self.host.clone(),
                        self.client.clone(),
                        dispatcher.clone(),
                        rec.clone(),
                    ));
                    SandboxEntry {
                        box_name: box_name.clone(),
                        record: rec,
                        session,
                    }
                };
                new_entries.push((box_name, entry));
            }

            // Any remaining previous entries were deleted remotely -> close their sessions.
            for (_, removed) in existing_by_uid {
                stale_sessions.push(removed.session);
            }

            // Update live sessions with the latest SandboxRecord snapshots.
            let mut updates: Vec<(Arc<SbxSandboxSession>, SandboxRecord)> = Vec::new();
            for (box_name, entry) in new_entries {
                updates.push((entry.session.clone(), entry.record.clone()));
                reg.uid_to_box_name
                    .insert(entry.record.uid.clone(), box_name.clone());
                reg.order.push(box_name.clone());
                reg.by_box_name.insert(box_name, entry);
            }
            reg.last_refresh_at = Some(Instant::now());
            reg.last_error = None;
            drop(reg);

            for (sess, rec) in updates {
                sess.update_record(rec).await;
            }
        }

        for sess in stale_sessions {
            sess.close().await;
        }
    }

    pub async fn has_box(&self, name: &str) -> bool {
        self.registry.read().await.by_box_name.contains_key(name)
    }

    pub async fn box_names(&self) -> Vec<String> {
        self.registry.read().await.order.clone()
    }

    /// Return current `BoxStatus` entries for all monitored Docker Cloud Sandboxes.
    /// Triggers a bounded live refresh so `list_boxes` immediately reflects external
    /// creates, stops, pauses, and deletes without stalling static boxes.
    pub async fn list_box_statuses(self: &Arc<Self>, timeout: Duration) -> Vec<BoxStatus> {
        let start = Instant::now();
        let refresh_res = tokio::time::timeout(timeout, self.refresh_now()).await;
        if refresh_res.is_err() {
            warn!(
                "Timed out refreshing Docker Cloud Sandboxes during list_boxes; serving cached snapshot"
            );
        } else if let Ok(Err(err)) = refresh_res {
            warn!("Failed refreshing Docker Cloud Sandboxes during list_boxes: {err}");
        }
        let latency_ms = start.elapsed().as_secs_f64() * 1000.0;

        let snapshot: Vec<(String, SandboxRecord, Arc<SbxSandboxSession>)> = {
            let reg = self.registry.read().await;
            reg.order
                .iter()
                .filter_map(|name| {
                    let e = reg.by_box_name.get(name)?;
                    Some((name.clone(), e.record.clone(), e.session.clone()))
                })
                .collect()
        };

        let mut out = Vec::with_capacity(snapshot.len());
        for (box_name, rec, sess) in snapshot {
            let active_cells = sess.active_cell_count().await;
            let active_shells = sess.active_shell_count().await;
            out.push(record_to_box_status(
                &box_name,
                &rec,
                latency_ms,
                active_cells,
                active_shells,
            ));
        }
        out
    }

    pub async fn exec(
        &self,
        box_name: &str,
        code: String,
        yield_time_ms: u32,
        max_output_tokens: u32,
        workdir: Option<String>,
    ) -> Result<ExecOutcome, TransportError> {
        let session = {
            let reg = self.registry.read().await;
            reg.by_box_name.get(box_name).map(|e| e.session.clone())
        }
        .ok_or_else(|| TransportError::UnknownBox {
            requested: box_name.to_owned(),
            available: String::new(),
        })?;

        session
            .exec(box_name, code, yield_time_ms, max_output_tokens, workdir)
            .await
            .map_err(|message| TransportError::Remote {
                box_name: box_name.to_owned(),
                status: "500".into(),
                message,
            })
    }

    pub async fn wait(
        &self,
        box_name: &str,
        cell_id: &str,
        yield_time_ms: u32,
        max_output_tokens: u32,
        terminate: bool,
    ) -> Result<ExecOutcome, TransportError> {
        let session = {
            let reg = self.registry.read().await;
            reg.by_box_name.get(box_name).map(|e| e.session.clone())
        }
        .ok_or_else(|| TransportError::UnknownBox {
            requested: box_name.to_owned(),
            available: String::new(),
        })?;

        session
            .wait(
                box_name,
                cell_id,
                yield_time_ms,
                max_output_tokens,
                terminate,
            )
            .await
            .map_err(|message| TransportError::Remote {
                box_name: box_name.to_owned(),
                status: "500".into(),
                message,
            })
    }

    async fn resolve_sandbox_resource_id(self: &Arc<Self>, query: &str) -> Result<String, String> {
        let q = query.trim();
        if q.is_empty() {
            return Err("Sandbox name or ID must not be empty".into());
        }
        if let Some(id) = self.lookup_cached_id(q).await {
            return Ok(id);
        }
        let _ = self.refresh_now().await;
        if let Some(id) = self.lookup_cached_id(q).await {
            return Ok(id);
        }
        Ok(q.strip_prefix("sandboxes/").unwrap_or(q).to_owned())
    }

    async fn lookup_cached_id(&self, query: &str) -> Option<String> {
        let reg = self.registry.read().await;
        if let Some(e) = reg.by_box_name.get(query) {
            return Some(e.record.resource_id().to_owned());
        }
        if let Some(bn) = reg.uid_to_box_name.get(query)
            && let Some(e) = reg.by_box_name.get(bn)
        {
            return Some(e.record.resource_id().to_owned());
        }
        for e in reg.by_box_name.values() {
            if e.record.name == query
                || e.record.resource_id() == query
                || e.record.display_name.as_deref() == Some(query)
            {
                return Some(e.record.resource_id().to_owned());
            }
        }
        None
    }

    async fn summary_for_record(&self, rec: &SandboxRecord) -> SandboxSummary {
        let reg = self.registry.read().await;
        let box_name = reg
            .uid_to_box_name
            .get(&rec.uid)
            .cloned()
            .unwrap_or_else(|| choose_box_name(rec, &self.static_box_names));
        record_to_summary(&box_name, rec)
    }

    /// Execute a `sbx.*` lifecycle operation requested from inside code mode
    /// (either via a remote static devbox's `ExecStream` or a local sandbox session).
    pub async fn handle_sbx_call(self: &Arc<Self>, raw_args: &[u8]) -> Result<Vec<u8>, String> {
        let args: Value = if raw_args.is_empty() {
            json!({})
        } else {
            serde_json::from_slice(raw_args)
                .map_err(|e| format!("Invalid sbx arguments JSON: {e}"))?
        };
        let op = args
            .get("op")
            .and_then(Value::as_str)
            .ok_or_else(|| "sbx call missing 'op'".to_owned())?;

        let result_val: Value = match op {
            "list" => {
                self.refresh_now().await.map_err(|e| e.to_string())?;
                let reg = self.registry.read().await;
                let items: Vec<SandboxSummary> = reg
                    .order
                    .iter()
                    .filter_map(|bn| {
                        let e = reg.by_box_name.get(bn)?;
                        Some(record_to_summary(bn, &e.record))
                    })
                    .collect();
                serde_json::to_value(items).map_err(|e| e.to_string())?
            }
            "get" => {
                let target = args
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "sbx.get requires a sandbox name or ID".to_owned())?;
                let id = self.resolve_sandbox_resource_id(target).await?;
                let rec = self
                    .client
                    .get_sandbox(&id)
                    .await
                    .map_err(|e| e.to_string())?;
                let _ = self.refresh_now().await;
                let summary = self.summary_for_record(&rec).await;
                serde_json::to_value(summary).map_err(|e| e.to_string())?
            }
            "create" => {
                let params = parse_create_params(&args)?;
                let wait = args.get("wait").and_then(Value::as_bool).unwrap_or(true);
                let timeout_ms = args
                    .get("timeout_ms")
                    .and_then(Value::as_u64)
                    .unwrap_or(DEFAULT_WAIT_TIMEOUT_MS);

                let created = self
                    .client
                    .create_sandbox(params)
                    .await
                    .map_err(|e| e.to_string())?;
                let _ = self.refresh_now().await;

                let final_rec = if wait && created.core.status != "running" {
                    let settled = self
                        .client
                        .wait_for_status(
                            created.resource_id(),
                            "running",
                            Duration::from_millis(timeout_ms),
                        )
                        .await
                        .map_err(|e| e.to_string())?;
                    let _ = self.refresh_now().await;
                    settled
                } else {
                    created
                };
                let summary = self.summary_for_record(&final_rec).await;
                serde_json::to_value(summary).map_err(|e| e.to_string())?
            }
            "start" => {
                let target = args
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "sbx.start requires a sandbox name or ID".to_owned())?;
                let wait = args.get("wait").and_then(Value::as_bool).unwrap_or(true);
                let timeout_ms = args
                    .get("timeout_ms")
                    .and_then(Value::as_u64)
                    .unwrap_or(DEFAULT_WAIT_TIMEOUT_MS);
                let id = self.resolve_sandbox_resource_id(target).await?;
                let started = self
                    .client
                    .start_sandbox(&id)
                    .await
                    .map_err(|e| e.to_string())?;
                let _ = self.refresh_now().await;
                let final_rec = if wait && started.core.status != "running" {
                    let settled = self
                        .client
                        .wait_for_status(
                            started.resource_id(),
                            "running",
                            Duration::from_millis(timeout_ms),
                        )
                        .await
                        .map_err(|e| e.to_string())?;
                    let _ = self.refresh_now().await;
                    settled
                } else {
                    started
                };
                let summary = self.summary_for_record(&final_rec).await;
                serde_json::to_value(summary).map_err(|e| e.to_string())?
            }
            "stop" | "pause" => {
                let target = args
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| format!("sbx.{op} requires a sandbox name or ID"))?;
                let wait = args.get("wait").and_then(Value::as_bool).unwrap_or(true);
                let timeout_ms = args
                    .get("timeout_ms")
                    .and_then(Value::as_u64)
                    .unwrap_or(DEFAULT_WAIT_TIMEOUT_MS);
                let id = self.resolve_sandbox_resource_id(target).await?;
                let stopped = self
                    .client
                    .stop_sandbox(&id)
                    .await
                    .map_err(|e| e.to_string())?;
                let _ = self.refresh_now().await;
                let final_rec = if wait && stopped.core.status != "stopped" {
                    let settled = self
                        .client
                        .wait_for_status(
                            stopped.resource_id(),
                            "stopped",
                            Duration::from_millis(timeout_ms),
                        )
                        .await
                        .map_err(|e| e.to_string())?;
                    let _ = self.refresh_now().await;
                    settled
                } else {
                    stopped
                };
                let summary = self.summary_for_record(&final_rec).await;
                serde_json::to_value(summary).map_err(|e| e.to_string())?
            }
            "delete" => {
                let target = args
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "sbx.delete requires a sandbox name or ID".to_owned())?;
                let force = args.get("force").and_then(Value::as_bool).unwrap_or(true);
                let id = self.resolve_sandbox_resource_id(target).await?;
                self.client
                    .delete_sandbox(&id, force)
                    .await
                    .map_err(|e| e.to_string())?;
                let _ = self.refresh_now().await;
                json!({ "deleted": target, "id": id })
            }
            "expose_port" => {
                let target = args
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "sbx.expose_port requires a sandbox name or ID".to_owned())?;
                let port = args
                    .get("port")
                    .and_then(Value::as_u64)
                    .and_then(|p| u16::try_from(p).ok())
                    .filter(|&p| p > 0)
                    .ok_or_else(|| {
                        "sbx.expose_port requires a valid TCP port (1-65535)".to_owned()
                    })?;
                let id = self.resolve_sandbox_resource_id(target).await?;
                let exposed = self
                    .client
                    .expose_port(&id, port)
                    .await
                    .map_err(|e| e.to_string())?;
                let _ = self.refresh_now().await;
                serde_json::to_value(exposed).map_err(|e| e.to_string())?
            }
            other => return Err(format!("Unknown sbx operation: '{other}'")),
        };

        serde_json::to_vec(&result_val).map_err(|e| e.to_string())
    }
}

fn parse_create_params(args: &Value) -> Result<CreateSandboxParams, String> {
    let mut params = CreateSandboxParams {
        name: args
            .get("name")
            .or_else(|| args.get("display_name"))
            .or_else(|| args.get("displayName"))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        image: args
            .get("image")
            .or_else(|| args.get("image_ref"))
            .or_else(|| args.get("imageRef"))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        ..Default::default()
    };
    if let Some(kit) = args.get("kit").and_then(Value::as_str)
        && !kit.trim().is_empty()
    {
        params.kits.push(kit.trim().to_owned());
    }
    if let Some(kits) = args.get("kits").and_then(Value::as_array) {
        for item in kits {
            if let Some(s) = item.as_str()
                && !s.trim().is_empty()
            {
                params.kits.push(s.trim().to_owned());
            }
        }
    }
    params.size = args
        .get("size")
        .or_else(|| args.get("resources"))
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    params.cpus = args
        .get("cpus")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok());
    params.memory_mib = args
        .get("memory_mib")
        .or_else(|| args.get("memoryMib"))
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok());
    if let Some(env_obj) = args
        .get("env")
        .or_else(|| args.get("environment"))
        .and_then(Value::as_object)
    {
        for (k, v) in env_obj {
            if let Some(s) = v.as_str() {
                params.env.insert(k.clone(), s.to_owned());
            }
        }
    }
    if let Some(lbl_obj) = args.get("labels").and_then(Value::as_object) {
        for (k, v) in lbl_obj {
            if let Some(s) = v.as_str() {
                params.labels.insert(k.clone(), s.to_owned());
            }
        }
    }
    params.pull_policy = args
        .get("pull_policy")
        .or_else(|| args.get("pullPolicy"))
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    if let Some(plat) = args.get("platform").and_then(Value::as_str) {
        if let Some((os, arch)) = plat.split_once('/') {
            params.platform_os = Some(os.to_owned());
            params.platform_arch = Some(arch.to_owned());
        } else {
            params.platform_arch = Some(plat.to_owned());
        }
    }
    Ok(params)
}

fn sanitize_box_name(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(64));
    for ch in raw.chars() {
        if out.len() >= 64 {
            break;
        }
        if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
            out.push(ch);
        } else if matches!(ch, ' ' | '/' | ':') {
            out.push('-');
        }
    }
    let trimmed = out.trim_matches(['-', '_', '.']);
    if trimmed.is_empty() {
        "sbx".to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn choose_box_name(rec: &SandboxRecord, used: &HashSet<String>) -> String {
    let base_raw = rec
        .display_name
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| rec.resource_id());
    let base = sanitize_box_name(base_raw);
    if !used.contains(&base) {
        return base;
    }
    let prefixed = format!("sbx-{base}");
    let prefixed: String = prefixed.chars().take(64).collect();
    if !used.contains(&prefixed) {
        return prefixed;
    }
    let short_uid: String = rec
        .uid
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(8)
        .collect();
    let suffix = if short_uid.is_empty() {
        "1".to_owned()
    } else {
        short_uid
    };
    let head: String = base
        .chars()
        .take(64usize.saturating_sub(suffix.len() + 1))
        .collect();
    let candidate = format!("{head}-{suffix}");
    if !used.contains(&candidate) {
        return candidate;
    }
    let mut n = 2usize;
    loop {
        let extra = format!("-{n}");
        let trimmed: String = candidate
            .chars()
            .take(64usize.saturating_sub(extra.len()))
            .collect();
        let next = format!("{trimmed}{extra}");
        if !used.contains(&next) {
            return next;
        }
        n += 1;
    }
}

fn record_to_summary(box_name: &str, rec: &SandboxRecord) -> SandboxSummary {
    SandboxSummary {
        box_name: box_name.to_owned(),
        name: rec.name.clone(),
        uid: rec.uid.clone(),
        display_name: rec.display_name.clone(),
        status: rec.core.status.clone(),
        image: rec.image_display(),
        kits: rec.kit_refs(),
        cpus: rec.core.resources.as_ref().and_then(|r| r.cpus),
        memory_mib: rec.core.resources.as_ref().and_then(|r| r.memory_mib),
        labels: rec.core.labels.clone(),
        ports: rec
            .core
            .ports
            .iter()
            .filter_map(|p| serde_json::to_value(p).ok())
            .collect(),
        created_at: rec.core.created_at.clone(),
    }
}

fn record_to_box_status(
    box_name: &str,
    rec: &SandboxRecord,
    latency_ms: f64,
    active_cells: u32,
    active_shells: u32,
) -> BoxStatus {
    let status = if rec.core.status == "running" {
        "ok".to_owned()
    } else {
        rec.core.status.clone()
    };
    let mut labels = rec.core.labels.clone();
    labels.insert("provider".into(), "docker-sandbox".into());
    labels.insert("sbx.uid".into(), rec.uid.clone());
    labels.insert("sbx.name".into(), rec.name.clone());
    labels.insert("sbx.status".into(), rec.core.status.clone());
    if let Some(img) = rec.image_display() {
        labels.insert("sbx.image".into(), img);
    }
    let kits = rec.kit_refs();
    if !kits.is_empty() {
        labels.insert("sbx.kits".into(), kits.join(","));
    }

    let mut desc_parts = vec!["Docker Cloud Sandbox".to_owned()];
    if let Some(img) = rec.image_display() {
        desc_parts.push(format!("image={img}"));
    } else if !kits.is_empty() {
        desc_parts.push(format!("kits={}", kits.join(",")));
    }
    if let Some(res) = &rec.core.resources
        && let (Some(c), Some(m)) = (res.cpus, res.memory_mib)
    {
        desc_parts.push(format!("{c}c/{m}MiB"));
    }

    let target = rec
        .core
        .endpoint
        .as_ref()
        .map(|e| e.uri.clone())
        .unwrap_or_else(|| format!("sbx://{}", rec.resource_id()));

    let error = rec.failure.as_ref().and_then(|f| f.message.clone());

    BoxStatus {
        name: box_name.to_owned(),
        target,
        transport: "docker-sandbox".to_owned(),
        is_default: false,
        status,
        latency_ms: latency_ms.round() as u64,
        description: Some(desc_parts.join(" | ")),
        labels,
        hostname: rec
            .display_name
            .clone()
            .or_else(|| Some(rec.resource_id().to_owned())),
        os: rec
            .core
            .platform
            .as_ref()
            .and_then(|p| p.os.clone())
            .or_else(|| Some("linux".into())),
        arch: rec
            .core
            .platform
            .as_ref()
            .and_then(|p| p.architecture.clone()),
        workdir: None,
        session_id: None,
        active_cells,
        active_shells,
        pool_size: 1,
        error,
    }
}
