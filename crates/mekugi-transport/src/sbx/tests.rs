use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, mpsc};
use tonic::{Status, Streaming};

use crate::cluster::ClusterManager;
use crate::config::{BoxConfig, ClusterConfig};
use crate::grpc_server::{DevboxBackend, RunningGrpcServer};
use crate::pb;
use crate::sbx::client::{SbxAuthConfig, SbxConfig};

#[derive(Default)]
struct MockSbxState {
    auth_calls: AtomicUsize,
    next_id: AtomicUsize,
    sandboxes: Mutex<HashMap<String, Value>>,
}

async fn mock_auth(
    State(st): State<Arc<MockSbxState>>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    st.auth_calls.fetch_add(1, Ordering::SeqCst);
    if body.get("identifier").and_then(Value::as_str) == Some("testuser")
        && body.get("secret").and_then(Value::as_str) == Some("testpat")
    {
        (
            StatusCode::OK,
            Json(json!({ "access_token": "mock-jwt-token" })),
        )
    } else {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "message": "bad credentials" })),
        )
    }
}

fn check_bearer(headers: &HeaderMap) -> bool {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v == "Bearer mock-jwt-token" || v == "Bearer static-token")
}

async fn mock_list(
    State(st): State<Arc<MockSbxState>>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    if !check_bearer(&headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "message": "unauth" })),
        );
    }
    let map = st.sandboxes.lock().await;
    let mut items: Vec<Value> = map.values().cloned().collect();
    items.sort_by(|a, b| {
        a.get("uid")
            .and_then(Value::as_str)
            .cmp(&b.get("uid").and_then(Value::as_str))
    });
    (StatusCode::OK, Json(json!({ "sandboxes": items })))
}

async fn mock_get(
    State(st): State<Arc<MockSbxState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> (StatusCode, Json<Value>) {
    if !check_bearer(&headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "message": "unauth" })),
        );
    }
    let map = st.sandboxes.lock().await;
    match map.get(&id) {
        Some(v) => (StatusCode::OK, Json(v.clone())),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "message": "not found" })),
        ),
    }
}

async fn mock_create(
    State(st): State<Arc<MockSbxState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    if !check_bearer(&headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "message": "unauth" })),
        );
    }
    let n = st.next_id.fetch_add(1, Ordering::SeqCst) + 1;
    let uid = format!("uid-{n:04}");
    let id = format!("sbx-{n:04}");
    let display_name = body.get("displayName").cloned().unwrap_or(Value::Null);
    let image = body.get("image").cloned().unwrap_or(Value::Null);
    let image_ref = body.get("imageRef").cloned().unwrap_or(Value::Null);
    let resources = body
        .get("resources")
        .cloned()
        .unwrap_or_else(|| json!({ "cpus": 2, "memoryMib": 4096 }));
    let labels = body.get("labels").cloned().unwrap_or_else(|| json!({}));
    let applied_kits = body
        .get("kits")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|k| k.pointer("/artifact/ref").and_then(Value::as_str))
                .map(|r| json!({ "ref": r, "kind": "sandbox" }))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let rec = json!({
        "name": format!("sandboxes/{id}"),
        "uid": uid,
        "displayName": display_name,
        "core": {
            "status": "running",
            "resources": resources,
            "platform": { "os": "linux", "architecture": "amd64" },
            "endpoint": { "uri": format!("http://127.0.0.1:9/{id}") },
            "appliedKits": applied_kits,
            "ports": [],
            "labels": labels,
            "etag": format!("etag-{n}-1"),
            "image": image,
            "imageRef": image_ref,
            "createdAt": "2026-12-11T00:00:00Z"
        }
    });
    st.sandboxes.lock().await.insert(id, rec.clone());
    (StatusCode::CREATED, Json(rec))
}

async fn mock_stop(
    State(st): State<Arc<MockSbxState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> (StatusCode, Json<Value>) {
    if !check_bearer(&headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "message": "unauth" })),
        );
    }
    let mut map = st.sandboxes.lock().await;
    let Some(rec) = map.get_mut(&id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "message": "not found" })),
        );
    };
    let expected = rec
        .pointer("/core/etag")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let provided = headers
        .get("if-match")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if provided != expected {
        return (
            StatusCode::PRECONDITION_FAILED,
            Json(json!({ "message": "etag mismatch" })),
        );
    }
    rec["core"]["status"] = json!("stopped");
    rec["core"]["etag"] = json!(format!("{expected}-s"));
    (StatusCode::OK, Json(rec.clone()))
}

async fn mock_start(
    State(st): State<Arc<MockSbxState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> (StatusCode, Json<Value>) {
    if !check_bearer(&headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "message": "unauth" })),
        );
    }
    let mut map = st.sandboxes.lock().await;
    let Some(rec) = map.get_mut(&id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "message": "not found" })),
        );
    };
    let expected = rec
        .pointer("/core/etag")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let provided = headers
        .get("if-match")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if provided != expected {
        return (
            StatusCode::PRECONDITION_FAILED,
            Json(json!({ "message": "etag mismatch" })),
        );
    }
    rec["core"]["status"] = json!("running");
    rec["core"]["etag"] = json!(format!("{expected}-r"));
    (StatusCode::OK, Json(rec.clone()))
}

async fn mock_delete(
    State(st): State<Arc<MockSbxState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(_q): Query<HashMap<String, String>>,
) -> StatusCode {
    if !check_bearer(&headers) {
        return StatusCode::UNAUTHORIZED;
    }
    let mut map = st.sandboxes.lock().await;
    let Some(rec) = map.get(&id) else {
        return StatusCode::NOT_FOUND;
    };
    let expected = rec
        .pointer("/core/etag")
        .and_then(Value::as_str)
        .unwrap_or("");
    let provided = headers
        .get("if-match")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if provided != expected {
        return StatusCode::PRECONDITION_FAILED;
    }
    map.remove(&id);
    StatusCode::NO_CONTENT
}

async fn mock_expose_port(
    State(st): State<Arc<MockSbxState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    if !check_bearer(&headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "message": "unauth" })),
        );
    }
    let port_num = body
        .pointer("/port/number")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let mut map = st.sandboxes.lock().await;
    let Some(rec) = map.get_mut(&id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "message": "not found" })),
        );
    };
    let port_obj = json!({
        "name": format!("sandboxes/{id}/ports/{port_num}"),
        "number": port_num,
        "protocol": "tcp",
        "publicUrl": format!("https://{port_num}-{id}.preview.example.com")
    });
    if let Some(ports) = rec.pointer_mut("/core/ports").and_then(Value::as_array_mut) {
        ports.push(port_obj.clone());
    }
    (StatusCode::CREATED, Json(port_obj))
}

async fn start_mock_sbx_server() -> (String, Arc<MockSbxState>, tokio::task::JoinHandle<()>) {
    let state = Arc::new(MockSbxState::default());
    let app = Router::new()
        .route("/v2/auth/token", post(mock_auth))
        .route("/v1/sandboxes", get(mock_list).post(mock_create))
        .route("/v1/sandboxes/{id}", get(mock_get).delete(mock_delete))
        .route("/v1/sandboxes/{id}/stop", post(mock_stop))
        .route("/v1/sandboxes/{id}/start", post(mock_start))
        .route("/v1/sandboxes/{id}/ports", post(mock_expose_port))
        .with_state(state.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state, handle)
}

/// Fake remote static devbox that exercises `ExecStream` bidirectional `sbx_call` delegation.
struct FakeStreamDevbox;

#[async_trait]
impl DevboxBackend for FakeStreamDevbox {
    async fn exec(&self, _req: pb::ExecRequest) -> Result<pb::ExecResponse, Status> {
        Ok(pb::ExecResponse {
            cell_id: "c1".into(),
            status: "completed".into(),
            text: "unary-ok".into(),
            more_output: false,
            error_text: None,
            figures: vec![],
            messages: vec![],
        })
    }

    async fn exec_stream(
        &self,
        mut inbound: Streaming<pb::ExecStreamClientMsg>,
        outbound: mpsc::Sender<Result<pb::ExecStreamServerMsg, Status>>,
    ) -> Result<(), Status> {
        let first = inbound.message().await?.unwrap();
        let Some(pb::exec_stream_client_msg::Msg::Start(start)) = first.msg else {
            return Err(Status::invalid_argument("missing start"));
        };
        assert!(start.code.contains("const sbx = Object.freeze("));
        assert!(start.extra_tools.iter().any(|t| t == "sbx_call"));

        // Delegate a sbx.create call with custom image back to mekugi-mcp over ExecStream.
        let args_json = serde_json::to_vec(&json!({
            "op": "create",
            "name": "dev-sbx",
            "image": "docker.io/yusing/mekugi-dev:latest",
            "size": "medium"
        }))
        .unwrap();
        outbound
            .send(Ok(pb::ExecStreamServerMsg {
                msg: Some(pb::exec_stream_server_msg::Msg::ToolCall(
                    pb::ToolCallDispatch {
                        invocation_id: "inv-1".into(),
                        tool_name: "sbx_call".into(),
                        arguments_json: args_json,
                    },
                )),
            }))
            .await
            .unwrap();

        let reply_msg = inbound.message().await?.unwrap();
        let Some(pb::exec_stream_client_msg::Msg::ToolReply(reply)) = reply_msg.msg else {
            return Err(Status::internal("missing tool reply"));
        };
        assert_eq!(reply.invocation_id, "inv-1");
        assert!(reply.error.is_none(), "unexpected error: {:?}", reply.error);

        let text = String::from_utf8(reply.result_json).unwrap();
        outbound
            .send(Ok(pb::ExecStreamServerMsg {
                msg: Some(pb::exec_stream_server_msg::Msg::FinalResponse(
                    pb::ExecResponse {
                        cell_id: "c-stream".into(),
                        status: "completed".into(),
                        text,
                        more_output: false,
                        error_text: None,
                        figures: vec![],
                        messages: vec![],
                    },
                )),
            }))
            .await
            .unwrap();
        Ok(())
    }

    async fn wait(&self, req: pb::WaitRequest) -> Result<pb::WaitResponse, Status> {
        Ok(pb::WaitResponse {
            cell_id: req.cell_id,
            status: "completed".into(),
            text: "waited".into(),
            more_output: false,
            error_text: None,
            figures: vec![],
            messages: vec![],
        })
    }

    async fn get_info(&self) -> Result<pb::GetInfoResponse, Status> {
        Ok(pb::GetInfoResponse {
            status: "ok".into(),
            hostname: "alpha-host".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            workdir: "/workspace".into(),
            session_id: Some("sess-a".into()),
            active_cells: 0,
            active_shells: 0,
            error: None,
        })
    }

    async fn get_code_mode_docs(&self) -> Result<pb::GetCodeModeDocsResponse, Status> {
        Ok(pb::GetCodeModeDocsResponse {
            source_repo: "mekugi-harness/mekugi".into(),
            source_ref: "test".into(),
            exec_description_template: "exec".into(),
            wait_description_template: "wait".into(),
            image_helper_description: "img".into(),
        })
    }
}

#[tokio::test]
async fn test_sbx_lifecycle_monitor_and_exec_stream_delegation() {
    let (mock_url, mock_state, mock_handle) = start_mock_sbx_server().await;
    let devbox = RunningGrpcServer::start(
        "127.0.0.1:0",
        Some("devbox-tok".into()),
        Arc::new(FakeStreamDevbox),
    )
    .await
    .unwrap();

    let cluster_cfg = ClusterConfig {
        default_box: Some("alpha".into()),
        boxes: vec![BoxConfig {
            name: "alpha".into(),
            target: format!("grpc://{}", devbox.local_addr),
            token: Some("devbox-tok".into()),
            token_env: None,
            description: Some("Static box".into()),
            labels: BTreeMap::new(),
            pool_size: Some(1),
            max_yield_time_ms: None,
            ca_cert_path: None,
        }],
    }
    .validate(None)
    .unwrap();

    let sbx_cfg = SbxConfig {
        auth: SbxAuthConfig::Pat {
            username: "testuser".into(),
            pat: "testpat".into(),
        },
        base_url: mock_url.clone(),
        auth_url: format!("{mock_url}/v2/auth/token"),
        poll_interval: Duration::from_secs(30),
        default_image: None,
        default_kit: Some("shell".into()),
    };

    let cluster = ClusterManager::new_with_sbx(cluster_cfg, None, Some(sbx_cfg)).unwrap();
    assert!(cluster.sbx_enabled());

    // Initially only static box 'alpha' exists.
    let initial = cluster.list_boxes(2000).await;
    assert_eq!(initial.len(), 1);
    assert_eq!(initial[0].name, "alpha");
    assert_eq!(initial[0].status, "ok");
    // PAT exchange happened once and gets cached.
    assert_eq!(mock_state.auth_calls.load(Ordering::SeqCst), 1);

    // Create a custom-image sandbox via ExecStream from static box 'alpha'.
    let exec_res = cluster
        .exec(
            Some("alpha"),
            "text(await sbx.create({ name: 'dev-sbx', image: 'docker.io/yusing/mekugi-dev:latest', size: 'medium' }));".into(),
            5000,
            2000,
            None,
        )
        .await
        .unwrap();
    let created: Value = serde_json::from_str(&exec_res.text).unwrap();
    assert_eq!(created["box_name"], "dev-sbx");
    assert_eq!(created["image"], "docker.io/yusing/mekugi-dev:latest");
    assert_eq!(created["cpus"], 4);
    assert_eq!(created["memory_mib"], 8192);

    // list_boxes immediately sees the new sandbox without interrupting 'alpha'.
    let after_create = cluster.list_boxes(2000).await;
    assert_eq!(after_create.len(), 2);
    assert_eq!(after_create[0].name, "alpha");
    assert_eq!(after_create[0].status, "ok");
    assert_eq!(after_create[0].workdir.as_deref(), Some("/workspace"));
    assert_eq!(after_create[1].name, "dev-sbx");
    assert_eq!(after_create[1].transport, "docker-sandbox");
    assert_eq!(after_create[1].status, "ok");
    assert_eq!(after_create[1].workdir, None);
    assert_eq!(
        after_create[1].labels.get("sbx.image").map(String::as_str),
        Some("docker.io/yusing/mekugi-dev:latest")
    );

    let sbx = cluster.sbx_manager().unwrap();

    // Pause/stop -> list_boxes reflects 'stopped' immediately without interrupting 'alpha'.
    let pause_bytes = sbx
        .handle_sbx_call(&serde_json::to_vec(&json!({ "op": "pause", "name": "dev-sbx" })).unwrap())
        .await
        .unwrap();
    let paused: Value = serde_json::from_slice(&pause_bytes).unwrap();
    assert_eq!(paused["status"], "stopped");

    let after_pause = cluster.list_boxes(2000).await;
    assert_eq!(after_pause.len(), 2);
    assert_eq!(after_pause[0].status, "ok");
    assert_eq!(after_pause[1].name, "dev-sbx");
    assert_eq!(after_pause[1].status, "stopped");

    // Start -> list_boxes reflects 'ok' again.
    let start_bytes = sbx
        .handle_sbx_call(&serde_json::to_vec(&json!({ "op": "start", "name": "dev-sbx" })).unwrap())
        .await
        .unwrap();
    let started: Value = serde_json::from_slice(&start_bytes).unwrap();
    assert_eq!(started["status"], "running");

    let after_start = cluster.list_boxes(2000).await;
    assert_eq!(after_start[1].status, "ok");

    // Exercise a real V8 session against the fake sandbox API when a host is provisioned.
    if std::env::var_os("CODE_MODE_HOST_BIN").is_some() {
        // Hold the mock list response until the live cell yields.
        let gate = mock_state.sandboxes.lock().await;
        let cell = cluster
            .exec(
                Some("dev-sbx"),
                r#"text(await sbx.list()); await tools.send_message_to_user_async({message:"Sandbox ready"});"#.into(),
                50,
                2000,
                None,
            )
            .await
            .unwrap();
        drop(gate);
        assert_eq!(cell.status, "yielded");
        let result = cluster
            .wait(&cell.cell_id, None, 5000, 2000, false)
            .await
            .unwrap();
        assert!(result.text.contains("dev-sbx"), "{}", result.text);
        assert_eq!(result.messages.len(), 1);
        assert!(result.messages[0].contains("Sandbox ready"));

        let failure = cluster
            .exec(
                Some("dev-sbx"),
                r#"throw new Error("sandbox failure")"#.into(),
                5000,
                2000,
                None,
            )
            .await
            .unwrap();
        assert!(failure.text.contains("sandbox failure"), "{}", failure.text);
    }

    // Expose port -> returns preview URL.
    let port_bytes = sbx
        .handle_sbx_call(
            &serde_json::to_vec(&json!({ "op": "expose_port", "name": "dev-sbx", "port": 3000 }))
                .unwrap(),
        )
        .await
        .unwrap();
    let port_val: Value = serde_json::from_slice(&port_bytes).unwrap();
    assert!(
        port_val["publicUrl"]
            .as_str()
            .unwrap()
            .contains("3000-sbx-0001")
    );

    // Name collision with static box 'alpha' -> sandbox is prefixed 'sbx-alpha', never shadows 'alpha'.
    let coll_bytes = sbx
        .handle_sbx_call(
            &serde_json::to_vec(&json!({ "op": "create", "name": "alpha", "kit": "shell" }))
                .unwrap(),
        )
        .await
        .unwrap();
    let coll: Value = serde_json::from_slice(&coll_bytes).unwrap();
    assert_eq!(coll["box_name"], "sbx-alpha");

    let after_coll = cluster.list_boxes(2000).await;
    assert_eq!(after_coll.len(), 3);
    assert_eq!(after_coll[0].name, "alpha");
    assert_eq!(after_coll[0].transport, "grpc");
    assert!(
        after_coll
            .iter()
            .any(|b| b.name == "sbx-alpha" && b.transport == "docker-sandbox")
    );

    // Delete both sandboxes -> list_boxes returns only 'alpha'.
    sbx.handle_sbx_call(
        &serde_json::to_vec(&json!({ "op": "delete", "name": "dev-sbx" })).unwrap(),
    )
    .await
    .unwrap();
    sbx.handle_sbx_call(
        &serde_json::to_vec(&json!({ "op": "delete", "name": "sbx-alpha" })).unwrap(),
    )
    .await
    .unwrap();

    let after_delete = cluster.list_boxes(2000).await;
    assert_eq!(after_delete.len(), 1);
    assert_eq!(after_delete[0].name, "alpha");
    assert_eq!(after_delete[0].status, "ok");

    // PAT exchange token was reused across all control-plane requests.
    assert_eq!(mock_state.auth_calls.load(Ordering::SeqCst), 1);

    devbox.stop().await;
    mock_handle.abort();
}

#[tokio::test]
async fn test_reconcile_preserves_surviving_alias_when_newcomer_listed_first() {
    use crate::sbx::SbxManager;
    use crate::sbx::client::{SandboxRecord, SbxAuthConfig};
    use std::collections::HashSet;

    let cfg = SbxConfig {
        base_url: "http://127.0.0.1:1".into(),
        auth_url: "http://127.0.0.1:1/v2/auth/token".into(),
        auth: SbxAuthConfig::Bearer("tok".into()),
        poll_interval: Duration::from_secs(3600),
        default_image: None,
        default_kit: None,
    };
    let mut static_names = HashSet::new();
    static_names.insert("api".to_owned());
    let mgr = SbxManager::new(cfg, static_names).unwrap();

    let mk_rec = |uid: &str, display_name: &str| -> SandboxRecord {
        serde_json::from_value(json!({
            "name": format!("sandboxes/{uid}"),
            "uid": uid,
            "displayName": display_name,
            "core": {
                "status": "RUNNING",
                "endpoint": { "uri": format!("http://127.0.0.1:9/{uid}") }
            }
        }))
        .unwrap()
    };

    // First reconcile: static box 'api' forces sandbox uid-1 ("api") to alias 'sbx-api'.
    mgr.reconcile(vec![mk_rec("uid-1", "api")]).await;
    assert!(mgr.has_box("sbx-api").await);

    // Second reconcile: newcomer uid-2 named "sbx-api" appears BEFORE surviving uid-1.
    // Surviving uid-1 MUST keep 'sbx-api', while newcomer gets a disambiguated alias.
    mgr.reconcile(vec![mk_rec("uid-2", "sbx-api"), mk_rec("uid-1", "api")])
        .await;

    let statuses = mgr.list_box_statuses(Duration::from_secs(2)).await;
    assert_eq!(statuses.len(), 2);
    let surviving = statuses
        .iter()
        .find(|b| b.labels.get("sbx.uid").map(String::as_str) == Some("uid-1"))
        .expect("uid-1 present");
    let newcomer = statuses
        .iter()
        .find(|b| b.labels.get("sbx.uid").map(String::as_str) == Some("uid-2"))
        .expect("uid-2 present");
    assert_eq!(surviving.name, "sbx-api");
    assert_ne!(newcomer.name, "sbx-api");
    assert_ne!(newcomer.name, "api");
}

#[test]
fn test_deserialize_live_cloud_sandbox_record_with_string_memory_mib_and_image_ref() {
    use crate::sbx::client::SandboxRecord;

    let payload = json!({
        "name": "sandboxes/sbx_001m9j69n2ye9vfe1pm0q50r0tv",
        "uid": "sbx_001m9j69n2ye9vfe1pm0q50r0tv",
        "displayName": "mekugi-stale-edits",
        "core": {
            "createdAt": "2026-12-11T09:18:07.267332Z",
            "endpoint": {
                "uri": "https://21417-001m9j69n2ye9vfe1pm0q50r0tv.sbx.sandboxes-cloud.docker.com",
                "protocol": "http"
            },
            "etag": "\"a8ef32a6\"",
            "imageRef": "docker.io/yusing/mekugi-dev:latest",
            "platform": { "architecture": "amd64", "os": "linux" },
            "resources": { "cpus": 8, "memoryMib": "16384" },
            "status": "running"
        }
    });
    let rec: SandboxRecord = serde_json::from_value(payload).expect("decode live sandbox");
    assert_eq!(rec.core.resources.as_ref().unwrap().cpus, Some(8));
    assert_eq!(rec.core.resources.as_ref().unwrap().memory_mib, Some(16384));
    assert_eq!(
        rec.image_display().as_deref(),
        Some("docker.io/yusing/mekugi-dev:latest")
    );
}
