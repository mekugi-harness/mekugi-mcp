mod apply_patch;
mod code_mode_client;
#[cfg(test)]
mod fs_ops;
mod local_state;
mod pty_manager;
mod systemd;

use std::collections::HashMap;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use mekugi_transport::grpc_server::{DevboxBackend, RunningGrpcServer};
use mekugi_transport::pb;
use serde::Deserialize;
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use tokio::sync::{Mutex, mpsc, oneshot};
use tonic::{Status, Streaming};
use tracing::{error, info, warn};

use crate::code_mode_client::{CodeModeHostClient, HostSupervisor, MAX_CELL_YIELD_TIME_MS};
use crate::local_state::{
    ActiveCellMeta, PendingCellReceipt, extract_command_summary, now_unix_ms, record_exec_history,
    spawn_local_control_socket, store_local_figures, write_active_cells_snapshot,
};

#[derive(Clone)]
struct AppState {
    client: Arc<CodeModeHostClient>,
    expected_token: Option<String>,
    hostname: String,
    os: String,
    arch: String,
    active_cells_meta: Arc<Mutex<HashMap<String, ActiveCellMeta>>>,
    pending_receipts: Arc<Mutex<HashMap<String, PendingCellReceipt>>>,
}

impl AppState {
    fn authorize_http(&self, headers: &HeaderMap) -> Result<(), (StatusCode, Json<Value>)> {
        let Some(expected) = &self.expected_token else {
            return Ok(());
        };
        let header = headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let Some(provided) = header.strip_prefix("Bearer ") else {
            return Err((
                StatusCode::UNAUTHORIZED,
                Json(json!({"error": "Unauthorized"})),
            ));
        };
        if bool::from(provided.as_bytes().ct_eq(expected.as_bytes())) {
            Ok(())
        } else {
            Err((
                StatusCode::UNAUTHORIZED,
                Json(json!({"error": "Unauthorized"})),
            ))
        }
    }

    async fn handle_exec_receipt(
        &self,
        is_running: bool,
        started_ms: i64,
        code: String,
        cell_workdir: PathBuf,
        recorder: Arc<codex_code_mode::receipts::ReceiptRecorder>,
        outcome: &mekugi_transport::box_client::ExecOutcome,
    ) {
        if is_running {
            let mut pending = PendingCellReceipt {
                started_ms,
                code,
                workdir: cell_workdir,
                recorder,
                output: String::new(),
            };
            let text = outcome.text.clone();
            let figures = outcome.figures.clone();
            let pending = tokio::task::spawn_blocking(move || {
                pending.append_chunk(&text, &figures);
                pending
            })
            .await
            .ok();
            if let Some(pending) = pending {
                self.pending_receipts
                    .lock()
                    .await
                    .insert(outcome.cell_id.clone(), pending);
            }
        } else {
            let finished_ms = now_unix_ms();
            let text = outcome.text.clone();
            let error_text = outcome.error_text.clone().unwrap_or_default();
            let figures = outcome.figures.clone();
            let _ = tokio::task::spawn_blocking(move || {
                record_exec_history(
                    started_ms,
                    finished_ms,
                    &code,
                    &text,
                    &error_text,
                    &figures,
                    recorder.as_ref(),
                    &cell_workdir,
                );
            })
            .await;
        }
    }

    async fn status_payload(&self) -> (bool, Value) {
        let running = self.client.is_host_running().await;
        let session_id = self.client.session_id().await;
        let active_cells = self.client.active_cell_count().await;
        let active_shells = self.client.active_shell_count().await;
        let payload = json!({
            "status": if running { "ok" } else { "degraded" },
            "hostname": self.hostname,
            "os": self.os,
            "arch": self.arch,
            "workdir": self.client.workdir().display().to_string(),
            "session_id": session_id,
            "active_cells": active_cells,
            "active_shells": active_shells,
            "error": if running { Value::Null } else { json!("codex-code-mode-host is not running") },
        });
        (running, payload)
    }
}

#[async_trait]
impl DevboxBackend for AppState {
    async fn exec(&self, req: pb::ExecRequest) -> Result<pb::ExecResponse, Status> {
        if req.code.trim().is_empty() {
            return Err(Status::invalid_argument(
                "'code' must be a non-empty string",
            ));
        }
        let started_ms = now_unix_ms();
        let pending_key = format!("in-flight-{}", uuid::Uuid::new_v4());
        let cmd_summary = extract_command_summary(&req.code);
        let workdir_override = req
            .workdir
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        let workdir_str = workdir_override
            .as_ref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| self.client.workdir().display().to_string());
        self.active_cells_meta.lock().await.insert(
            pending_key.clone(),
            ActiveCellMeta {
                cell_id: pending_key.clone(),
                command: cmd_summary.clone(),
                workdir: workdir_str.clone(),
                started_ms,
                stoppable: false,
            },
        );
        write_active_cells_snapshot(&self.active_cells_meta).await;
        let cell_workdir = workdir_override
            .clone()
            .unwrap_or_else(|| self.client.workdir().to_path_buf());
        let recorder = Arc::new(codex_code_mode::receipts::ReceiptRecorder::new());
        let outcome = match self
            .client
            .execute(
                &req.code,
                Some(req.yield_time_ms),
                (req.max_output_tokens > 0).then_some(req.max_output_tokens),
                workdir_override,
                Some(recorder.clone()),
            )
            .await
        {
            Ok(o) => o,
            Err(e) => {
                self.active_cells_meta.lock().await.remove(&pending_key);
                write_active_cells_snapshot(&self.active_cells_meta).await;
                return Err(Status::internal(e));
            }
        };
        let is_running =
            matches!(outcome.status.as_str(), "running" | "yielded") && !outcome.cell_id.is_empty();
        {
            let mut guard = self.active_cells_meta.lock().await;
            guard.remove(&pending_key);
            if is_running {
                guard.insert(
                    outcome.cell_id.clone(),
                    ActiveCellMeta {
                        cell_id: outcome.cell_id.clone(),
                        command: cmd_summary,
                        workdir: workdir_str,
                        started_ms,
                        stoppable: true,
                    },
                );
            }
        }
        write_active_cells_snapshot(&self.active_cells_meta).await;
        self.handle_exec_receipt(
            is_running,
            started_ms,
            req.code,
            cell_workdir,
            recorder,
            &outcome,
        )
        .await;
        Ok(pb::ExecResponse {
            cell_id: outcome.cell_id,
            status: outcome.status,
            text: outcome.text,
            more_output: outcome.more_output,
            error_text: outcome.error_text,
            figures: outcome.figures,
            messages: outcome.messages,
        })
    }

    async fn exec_stream(
        &self,
        mut inbound: Streaming<pb::ExecStreamClientMsg>,
        outbound: mpsc::Sender<Result<pb::ExecStreamServerMsg, Status>>,
    ) -> Result<(), Status> {
        let first = inbound
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("ExecStream closed before start message"))?;
        let Some(pb::exec_stream_client_msg::Msg::Start(start)) = first.msg else {
            return Err(Status::invalid_argument(
                "First ExecStream message must be ExecStreamStart",
            ));
        };
        if start.code.trim().is_empty() {
            return Err(Status::invalid_argument(
                "'code' must be a non-empty string",
            ));
        }

        let pending: Arc<Mutex<HashMap<String, oneshot::Sender<Result<Vec<u8>, String>>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let pending_reader = pending.clone();
        let reader_task = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
            while let Ok(Some(msg)) = inbound.message().await {
                if let Some(pb::exec_stream_client_msg::Msg::ToolReply(reply)) = msg.msg
                    && let Some(tx) = pending_reader.lock().await.remove(&reply.invocation_id)
                {
                    let res = match reply.error {
                        Some(err) => Err(err),
                        None => Ok(reply.result_json),
                    };
                    let _ = tx.send(res);
                }
            }
            for (_, tx) in pending_reader.lock().await.drain() {
                let _ = tx.send(Err("ExecStream client disconnected".into()));
            }
        }));

        // Native delegates retain the reply reader across yields and drop it at cell close.
        let replies = (outbound.clone(), reader_task);
        let pending_for_cb = pending.clone();
        let handler: code_mode_client::DelegatedToolHandler =
            Arc::new(move |invocation_id, tool_name, arguments_json| {
                let (out, _) = &replies;
                let out_c = out.clone();
                let pend_c = pending_for_cb.clone();
                Box::pin(async move {
                    let (tx, rx) = oneshot::channel();
                    pend_c.lock().await.insert(invocation_id.clone(), tx);
                    if out_c
                        .send(Ok(pb::ExecStreamServerMsg {
                            msg: Some(pb::exec_stream_server_msg::Msg::ToolCall(
                                pb::ToolCallDispatch {
                                    invocation_id: invocation_id.clone(),
                                    tool_name,
                                    arguments_json,
                                },
                            )),
                        }))
                        .await
                        .is_err()
                    {
                        pend_c.lock().await.remove(&invocation_id);
                        return Err("Failed to dispatch delegated tool call to mekugi-mcp".into());
                    }
                    rx.await
                        .unwrap_or_else(|_| Err("Delegated tool call cancelled".into()))
                })
            });

        let workdir_override = start
            .workdir
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        let stream_workdir_str = workdir_override
            .as_ref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| self.client.workdir().display().to_string());
        let cell_workdir = workdir_override
            .clone()
            .unwrap_or_else(|| self.client.workdir().to_path_buf());
        let recorder = Arc::new(codex_code_mode::receipts::ReceiptRecorder::new());
        let started_ms = now_unix_ms();
        let outcome = self
            .client
            .execute_with_extra_tools(
                &start.code,
                Some(start.yield_time_ms),
                (start.max_output_tokens > 0).then_some(start.max_output_tokens),
                start.extra_tools,
                Some(handler),
                workdir_override,
                Some(recorder.clone()),
            )
            .await
            .map_err(Status::internal)?;
        let is_running =
            matches!(outcome.status.as_str(), "running" | "yielded") && !outcome.cell_id.is_empty();
        if is_running {
            self.active_cells_meta.lock().await.insert(
                outcome.cell_id.clone(),
                ActiveCellMeta {
                    cell_id: outcome.cell_id.clone(),
                    command: extract_command_summary(&start.code),
                    workdir: stream_workdir_str,
                    started_ms,
                    stoppable: true,
                },
            );
            write_active_cells_snapshot(&self.active_cells_meta).await;
        }
        self.handle_exec_receipt(
            is_running,
            started_ms,
            start.code,
            cell_workdir,
            recorder,
            &outcome,
        )
        .await;
        let _ = outbound
            .send(Ok(pb::ExecStreamServerMsg {
                msg: Some(pb::exec_stream_server_msg::Msg::FinalResponse(
                    pb::ExecResponse {
                        cell_id: outcome.cell_id,
                        status: outcome.status,
                        text: outcome.text,
                        more_output: outcome.more_output,
                        error_text: outcome.error_text,
                        figures: outcome.figures,
                        messages: outcome.messages,
                    },
                )),
            }))
            .await;
        Ok(())
    }

    async fn wait(&self, req: pb::WaitRequest) -> Result<pb::WaitResponse, Status> {
        if req.cell_id.trim().is_empty() {
            return Err(Status::invalid_argument(
                "'cell_id' must be a non-empty string",
            ));
        }
        let outcome = self
            .client
            .wait(
                &req.cell_id,
                Some(req.yield_time_ms),
                (req.max_output_tokens > 0).then_some(req.max_output_tokens),
                req.terminate,
            )
            .await
            .map_err(Status::internal)?;
        if matches!(outcome.status.as_str(), "running" | "yielded") {
            let pending = self.pending_receipts.lock().await.remove(&req.cell_id);
            if let Some(mut pending) = pending {
                let text = outcome.text.clone();
                let figures = outcome.figures.clone();
                if let Ok(pending) = tokio::task::spawn_blocking(move || {
                    pending.append_chunk(&text, &figures);
                    pending
                })
                .await
                {
                    self.pending_receipts
                        .lock()
                        .await
                        .insert(req.cell_id.clone(), pending);
                }
            } else {
                let _ = store_local_figures(&outcome.figures);
            }
        } else {
            self.active_cells_meta.lock().await.remove(&req.cell_id);
            write_active_cells_snapshot(&self.active_cells_meta).await;
            let pending = self.pending_receipts.lock().await.remove(&req.cell_id);
            if let Some(mut pending) = pending {
                let finished_ms = now_unix_ms();
                let text = outcome.text.clone();
                let error_text = outcome.error_text.clone().unwrap_or_default();
                let figures = outcome.figures.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    pending.append_chunk(&text, &figures);
                    pending.finalize(finished_ms, &error_text);
                })
                .await;
            } else {
                let _ = store_local_figures(&outcome.figures);
            }
        }
        Ok(pb::WaitResponse {
            cell_id: outcome.cell_id,
            status: outcome.status,
            text: outcome.text,
            more_output: outcome.more_output,
            error_text: outcome.error_text,
            figures: outcome.figures,
            messages: outcome.messages,
        })
    }

    async fn get_info(&self) -> Result<pb::GetInfoResponse, Status> {
        let running = self.client.is_host_running().await;
        Ok(pb::GetInfoResponse {
            status: if running { "ok" } else { "degraded" }.into(),
            hostname: self.hostname.clone(),
            os: self.os.clone(),
            arch: self.arch.clone(),
            workdir: self.client.workdir().display().to_string(),
            session_id: self.client.session_id().await,
            active_cells: self.client.active_cell_count().await,
            active_shells: self.client.active_shell_count().await,
            error: (!running).then(|| "codex-code-mode-host is not running".into()),
        })
    }

    async fn record_messages(&self, receipt: pb::UserMessages) -> Result<(), Status> {
        local_state::record_messages(receipt).await
    }

    async fn record_wakeup(&self, receipt: pb::WakeupReceipt) -> Result<(), Status> {
        local_state::record_wakeup(receipt).await
    }

    async fn get_code_mode_docs(&self) -> Result<pb::GetCodeModeDocsResponse, Status> {
        let d = mekugi_transport::mekugi_contract::canonical_code_mode_docs(10_000);
        Ok(pb::GetCodeModeDocsResponse {
            source_repo: d.source_repo,
            source_ref: d.source_ref,
            exec_description_template: d.exec_description_template,
            wait_description_template: d.wait_description_template,
            image_helper_description: d.image_helper_description,
        })
    }
}

#[derive(Deserialize)]
struct HttpExecReq {
    code: String,
    yield_time_ms: Option<u32>,
    max_output_tokens: Option<u32>,
    workdir: Option<String>,
}

#[derive(Deserialize)]
struct HttpWaitReq {
    cell_id: String,
    yield_time_ms: Option<u32>,
    max_output_tokens: Option<u32>,
    #[serde(default)]
    terminate: bool,
}

async fn http_health(State(state): State<Arc<AppState>>) -> (StatusCode, Json<Value>) {
    let (running, payload) = state.status_payload().await;
    let status = if running {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(payload))
}

async fn http_exec(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<HttpExecReq>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.authorize_http(&headers)?;
    if body.code.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "'code' must be a non-empty string"})),
        ));
    }
    let outcome = state
        .client
        .execute(
            &body.code,
            body.yield_time_ms,
            body.max_output_tokens,
            body.workdir
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(PathBuf::from),
            None,
        )
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e}))))?;
    Ok(Json(serde_json::to_value(outcome).unwrap_or_default()))
}

async fn http_messages(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(receipt): Json<pb::UserMessages>,
) -> Result<StatusCode, (StatusCode, Json<Value>)> {
    state.authorize_http(&headers)?;
    state.record_messages(receipt).await.map_err(|err| {
        let status = if err.code() == tonic::Code::InvalidArgument {
            StatusCode::BAD_REQUEST
        } else {
            StatusCode::INTERNAL_SERVER_ERROR
        };
        (status, Json(json!({"error": err.message()})))
    })?;
    Ok(StatusCode::NO_CONTENT)
}

async fn http_wait(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<HttpWaitReq>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.authorize_http(&headers)?;
    if body.cell_id.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "'cell_id' must be a non-empty string"})),
        ));
    }
    let outcome = state
        .client
        .wait(
            &body.cell_id,
            body.yield_time_ms,
            body.max_output_tokens,
            body.terminate,
        )
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": e}))))?;
    Ok(Json(serde_json::to_value(outcome).unwrap_or_default()))
}

async fn http_docs(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    state.authorize_http(&headers)?;
    let docs = mekugi_transport::mekugi_contract::canonical_code_mode_docs(10_000);
    Ok(Json(serde_json::to_value(docs).unwrap_or_default()))
}

fn read_hostname() -> String {
    fs::read_to_string("/etc/hostname")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .or_else(|| env::var("HOSTNAME").ok())
        .unwrap_or_else(|| "unknown".into())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[tokio::main]
async fn main() {
    let filter = env::var("LOG_LEVEL").unwrap_or_else(|_| "info".into());
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(filter))
        .init();

    let grpc_target =
        env::var("CODE_MODE_HOST_TARGET").unwrap_or_else(|_| "127.0.0.1:50051".into());
    let host_bin = env::var("CODE_MODE_HOST_BIN")
        .unwrap_or_else(|_| "/usr/local/bin/codex-code-mode-host".into());
    let binary_path = (!host_bin.trim().is_empty()).then(|| PathBuf::from(host_bin));
    let workdir = PathBuf::from(env::var("DEVBOX_WORKDIR").unwrap_or_else(|_| "/workspace".into()));
    let shell = env::var("DEVBOX_SHELL").unwrap_or_else(|_| "/bin/bash".into());
    let max_yield_ms = env::var("MAX_CELL_YIELD_TIME_MS")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(MAX_CELL_YIELD_TIME_MS);
    let expected_token = env::var("DEVBOX_INTERNAL_TOKEN")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    if expected_token.is_none() {
        warn!(
            "DEVBOX_INTERNAL_TOKEN is unset; HTTP and gRPC endpoints will accept unauthenticated requests"
        );
    }
    let grpc_listen = env::var("DEVBOX_GRPC_ADDR").unwrap_or_else(|_| "0.0.0.0:50052".into());
    let http_host = env::var("DEVBOX_HOST").unwrap_or_else(|_| "0.0.0.0".into());
    let http_port = env::var("DEVBOX_PORT").unwrap_or_else(|_| "8080".into());
    let http_listen = if http_host.trim().is_empty() || http_port.trim().is_empty() {
        None
    } else {
        Some(format!("{}:{}", http_host.trim(), http_port.trim()))
    };

    if let Err(e) = fs::create_dir_all(&workdir) {
        error!("Failed to create workdir {}: {e}", workdir.display());
        std::process::exit(1);
    }

    let supervisor = Arc::new(HostSupervisor::new(binary_path, grpc_target.clone()));
    let client = Arc::new(CodeModeHostClient::new(
        grpc_target,
        workdir,
        shell,
        max_yield_ms,
        supervisor.clone(),
    ));

    if let Err(e) = supervisor.ensure_running().await {
        error!("Failed to start codex-code-mode-host: {e}");
        supervisor.stop().await;
        std::process::exit(1);
    }
    if let Err(e) = client.start().await {
        error!("Failed to open code-mode session: {e}");
        client.close().await;
        supervisor.stop().await;
        std::process::exit(1);
    }

    let active_cells_meta = Arc::new(Mutex::new(HashMap::new()));
    let pending_receipts = Arc::new(Mutex::new(HashMap::new()));
    write_active_cells_snapshot(&active_cells_meta).await;
    let _control_socket = spawn_local_control_socket(
        client.clone(),
        active_cells_meta.clone(),
        pending_receipts.clone(),
    );
    let state = Arc::new(AppState {
        client: client.clone(),
        expected_token: expected_token.clone(),
        hostname: read_hostname(),
        os: env::consts::OS.to_owned(),
        arch: env::consts::ARCH.to_owned(),
        active_cells_meta,
        pending_receipts,
    });

    let grpc_server = if !grpc_listen.trim().is_empty() {
        match RunningGrpcServer::start(&grpc_listen, expected_token.clone(), state.clone()).await {
            Ok(srv) => {
                info!(
                    "Rust DevboxAgent gRPC server listening on {}",
                    srv.local_addr
                );
                Some(srv)
            }
            Err(e) => {
                error!("Failed to start gRPC server on {grpc_listen}: {e}");
                client.close().await;
                supervisor.stop().await;
                std::process::exit(1);
            }
        }
    } else {
        None
    };

    let http_server = if let Some(addr) = http_listen {
        let router = Router::new()
            .route("/health", get(http_health))
            .route("/exec", post(http_exec))
            .route("/wait", post(http_wait))
            .route("/messages", post(http_messages))
            .route("/code-mode-docs", get(http_docs))
            .with_state(state);

        match tokio::net::TcpListener::bind(&addr).await {
            Ok(listener) => {
                let local_addr = listener.local_addr().unwrap();
                info!("Rust devbox HTTP server listening on {local_addr}");
                let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
                let handle = tokio::spawn(async move {
                    let _ = axum::serve(listener, router)
                        .with_graceful_shutdown(async move {
                            let _ = shutdown_rx.await;
                        })
                        .await;
                });
                Some((local_addr, shutdown_tx, handle))
            }
            Err(e) => {
                error!("Failed to bind HTTP server on {addr}: {e}");
                if let Some(srv) = grpc_server {
                    srv.stop().await;
                }
                client.close().await;
                supervisor.stop().await;
                std::process::exit(1);
            }
        }
    } else {
        None
    };

    if grpc_server.is_none() && http_server.is_none() {
        error!("At least one of DEVBOX_GRPC_ADDR or DEVBOX_HOST/DEVBOX_PORT must be enabled");
        client.close().await;
        supervisor.stop().await;
        std::process::exit(1);
    }

    let mut endpoints = Vec::new();
    if let Some(srv) = &grpc_server {
        endpoints.push(format!("gRPC {}", srv.local_addr));
    }
    if let Some((addr, _, _)) = &http_server {
        endpoints.push(format!("HTTP {addr}"));
    }
    systemd::notify(&format!(
        "READY=1\nSTATUS=Listening on {}",
        endpoints.join(", ")
    ));

    let watchdog_handle = systemd::watchdog_interval().map(|interval| {
        let client = client.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                if client.is_host_running().await {
                    systemd::notify("WATCHDOG=1");
                } else {
                    warn!("codex-code-mode-host is not running; skipping systemd watchdog ping");
                }
            }
        })
    });

    shutdown_signal().await;
    if let Some(handle) = watchdog_handle {
        handle.abort();
    }
    systemd::notify("STOPPING=1\nSTATUS=Shutting down");

    let http_drain = async {
        if let Some((_, shutdown_tx, handle)) = http_server {
            let _ = shutdown_tx.send(());
            if tokio::time::timeout(std::time::Duration::from_secs(5), handle)
                .await
                .is_err()
            {
                warn!("HTTP server drain timed out after 5s");
            }
        }
    };
    let grpc_drain = async {
        if let Some(srv) = grpc_server {
            srv.stop().await;
        }
    };
    tokio::join!(http_drain, grpc_drain);

    client.close().await;
    supervisor.stop().await;
}
