use codex_code_mode::devbox::{Call, Reply, TurnSocket};
use mekugi_transport::pb::ScheduleWakeupRequest;
use mekugi_transport::sbx::preamble::inject_sbx_preamble;
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::time::Duration;

use mekugi_transport::cluster::ClusterManager;
use mekugi_transport::config::{BoxConfig, ClusterConfig};
use tempfile::TempDir;
use tokio::process::{Child, Command};

fn find_host_bin() -> Option<PathBuf> {
    for candidate in [
        std::env::var("CODE_MODE_HOST_BIN").ok(),
        Some("/tmp/mekugi-release/codex-code-mode-host".into()),
        Some("/usr/local/bin/codex-code-mode-host".into()),
    ]
    .into_iter()
    .flatten()
    {
        let p = PathBuf::from(candidate);
        if p.exists() {
            return Some(p);
        }
    }
    None
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn start_devbox(
    host_bin: &Path,
    workdir: &Path,
    token: &str,
    docs_path: &str,
) -> (Child, u16, u16) {
    let cm_port = free_port();
    let grpc_port = free_port();
    let http_port = free_port();

    let bin_path = std::env::var("CARGO_BIN_EXE_mekugi-devbox")
        .expect("CARGO_BIN_EXE_mekugi-devbox should be set by cargo test");
    let child = Command::new(bin_path)
        .env("CODE_MODE_HOST_BIN", host_bin)
        .env("CODE_MODE_HOST_TARGET", format!("127.0.0.1:{cm_port}"))
        .env("DEVBOX_WORKDIR", workdir)
        .env("XDG_STATE_HOME", workdir)
        .env("DEVBOX_HOST", "127.0.0.1")
        .env("DEVBOX_PORT", http_port.to_string())
        .env("DEVBOX_GRPC_ADDR", format!("127.0.0.1:{grpc_port}"))
        .env("DEVBOX_INTERNAL_TOKEN", token)
        .env("CODE_MODE_DOCS_PATH", docs_path)
        .env("LOG_LEVEL", "warn")
        .kill_on_drop(true)
        .spawn()
        .expect("failed to spawn mekugi-devbox");

    // Wait until gRPC GetInfo succeeds
    let probe_cfg = ClusterConfig::single_box(
        Some("probe"),
        format!("grpc://127.0.0.1:{grpc_port}"),
        Some(token.to_owned()),
    )
    .validate(None)
    .unwrap();
    let probe = ClusterManager::new(probe_cfg, None).unwrap();

    for _ in 0..80 {
        let boxes = probe.list_boxes(500).await;
        if boxes.first().is_some_and(|b| b.status == "ok") {
            return (child, grpc_port, http_port);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("mekugi-devbox did not become healthy in time");
}

async fn assert_native_routes(
    cluster: &ClusterManager,
    unauthorized: &ClusterManager,
    http_port: u16,
) {
    let owner = TurnSocket::bind().unwrap();
    let ticket = owner.ticket().simple().to_string();
    let request = ScheduleWakeupRequest {
        ticket: ticket.clone(),
        at: "2030-01-01T00:00:00Z".into(),
        reason: Some("Check CI".into()),
    };
    let default = cluster.resolve_box(None).unwrap();
    let other = unauthorized.resolve_box(None).unwrap();
    assert!(other.schedule_wakeup(request.clone()).await.is_err());
    let invalid = ScheduleWakeupRequest {
        ticket: "../unknown".into(),
        ..request.clone()
    };
    assert!(default.schedule_wakeup(invalid).await.is_err());

    let native = async {
        let (call, reply) = owner.accept().await.unwrap();
        assert_eq!(
            call,
            Call::ScheduleWakeup {
                at: request.at.clone(),
                reason: request.reason.clone()
            }
        );
        reply
            .respond(Reply {
                text: r#"{"id":"native-wakeup"}"#.into(),
                success: true,
                yielded: None,
            })
            .await
            .unwrap();

        let (Call::Exec { input }, reply) = owner.accept().await.unwrap() else {
            panic!("missing exec")
        };
        let parsed = codex_code_mode::parse_exec_source(&input).unwrap();
        assert_eq!(parsed.code, "text('local must not run')");
        assert_eq!(parsed.max_output_tokens, Some(333));
        assert_eq!(parsed.yield_time_ms, Some(25_000));
        reply
            .respond(Reply {
                text: "Script running with cell ID 42".into(),
                success: true,
                yielded: Some("42".into()),
            })
            .await
            .unwrap();

        let (wait, reply) = owner.accept().await.unwrap();
        assert_eq!(
            wait,
            Call::Wait {
                cell_id: "42".into(),
                yield_time_ms: 2000,
                max_tokens: Some(555),
                terminate: true,
            }
        );
        reply
            .respond(Reply {
                text: "stopped by owner".into(),
                success: true,
                yielded: None,
            })
            .await
            .unwrap();
    };
    let source = format!(
        "// @exec: {{\"receipt\":\"{ticket}\",\"yield_time_ms\":50000}}\ntext('local must not run')"
    );
    let mcp = async {
        let result = default.schedule_wakeup(request.clone()).await.unwrap();
        assert_eq!(result, r#"{"id":"native-wakeup"}"#);
        let exec = default
            .exec_with_tool_callback(
                inject_sbx_preamble(&source),
                200,
                333,
                Some("/not/the/project".into()),
                vec!["sbx_call".into()],
                |_, _| async { panic!("no local delegation") },
            )
            .await
            .unwrap();
        assert!(exec.text.contains(&exec.cell_id));
        let wait = cluster
            .wait(&exec.cell_id, None, 2000, 555, true)
            .await
            .unwrap();
        assert_eq!(wait.text, "stopped by owner");
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(native, mcp);
    })
    .await
    .unwrap();
    drop(owner);
    assert!(default.schedule_wakeup(request).await.is_err());
    assert!(
        cluster
            .exec(None, source.clone(), 200, 333, None)
            .await
            .is_err()
    );
    let http = ClusterConfig::single_box(
        Some("beta"),
        format!("http://127.0.0.1:{http_port}"),
        Some("tok-b".into()),
    )
    .validate(None)
    .unwrap();
    let http = ClusterManager::new(http, None).unwrap();
    assert!(http.exec(None, source, 200, 333, None).await.is_err());
}

#[tokio::test]
async fn test_rust_devbox_multi_box_cluster_e2e() {
    let Some(host_bin) = find_host_bin() else {
        eprintln!("skipping e2e test: codex-code-mode-host not installed");
        return;
    };

    let tmp = TempDir::new().unwrap();
    let dir_a = tmp.path().join("alpha");
    let dir_b = tmp.path().join("beta");
    std::fs::create_dir_all(&dir_a).unwrap();
    std::fs::create_dir_all(&dir_b).unwrap();

    let docs_file = tmp.path().join("docs.json");
    std::fs::write(
        &docs_file,
        serde_json::json!({
            "source_repo": "mekugi-harness/mekugi",
            "source_ref": "rust-e2e-rev",
            "exec_description_template": "Rust e2e exec {{ default_exec_yield_time_ms }} {{ image_helper }}",
            "wait_description_template": "Rust e2e wait",
            "image_helper_description": "img-helper"
        })
        .to_string(),
    )
    .unwrap();

    let (mut child_a, grpc_a, _http_a) =
        start_devbox(&host_bin, &dir_a, "tok-a", docs_file.to_str().unwrap()).await;
    let (mut child_b, grpc_b, http_b) = start_devbox(&host_bin, &dir_b, "tok-b", "").await;

    // 1. Auth rejection on wrong token
    let bad_cfg = ClusterConfig::single_box(
        Some("alpha"),
        format!("grpc://127.0.0.1:{grpc_a}"),
        Some("wrong-tok".into()),
    )
    .validate(None)
    .unwrap();
    let bad_cluster = ClusterManager::new(bad_cfg, None).unwrap();
    let err = bad_cluster
        .exec(None, "text('nope');".into(), 5000, 1000, None)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("Unauthenticated") || err.to_string().contains("Unauthorized")
    );

    // 2. Multi-box cluster (alpha default, beta worker, offline unreachable)
    let cfg = ClusterConfig {
        default_box: Some("alpha".into()),
        boxes: vec![
            BoxConfig {
                name: "alpha".into(),
                target: format!("grpc://127.0.0.1:{grpc_a}"),
                token: Some("tok-a".into()),
                token_env: None,
                description: Some("Primary Rust devbox".into()),
                labels: BTreeMap::from([("role".into(), "primary".into())]),
                pool_size: Some(1),
                max_yield_time_ms: None,
                ca_cert_path: None,
            },
            BoxConfig {
                name: "beta".into(),
                target: format!("grpc://127.0.0.1:{grpc_b}"),
                token: Some("tok-b".into()),
                token_env: None,
                description: Some("Worker Rust devbox".into()),
                labels: BTreeMap::from([("role".into(), "worker".into())]),
                pool_size: Some(2),
                max_yield_time_ms: None,
                ca_cert_path: None,
            },
            BoxConfig {
                name: "offline".into(),
                target: "grpc://127.0.0.1:9".into(),
                token: None,
                token_env: None,
                description: Some("Offline machine".into()),
                labels: BTreeMap::new(),
                pool_size: None,
                max_yield_time_ms: None,
                ca_cert_path: None,
            },
        ],
    }
    .validate(None)
    .unwrap();

    let cluster = ClusterManager::new(cfg, None).unwrap();

    assert_native_routes(&cluster, &bad_cluster, http_b).await;
    let default = cluster.resolve_box(None).unwrap();

    let interaction = cluster.exec(Some("beta"), r#"
        ui`<Text>Deployment</Text>`;
        text(await tools.request_user_input_async({questions:[{
            question:"Target?", body_ui:"<Heading>Targets</Heading>",
            options:[{label:"A",recommended:true,preview_ui:'<Metric label="Latency" value={12} unit="ms"/>'}]
        }]}));
        try { await tools.send_message_to_user_async({message:" "}); } catch { text("blank rejected"); }
        text(await tools.send_message_to_user_async({message:"Working\n```mekugi-ui\n<Badge>Started</Badge>\n```"}));
    "#.into(),5000,10000,None).await.unwrap();
    assert_eq!(interaction.messages.len(), 2, "{}", interaction.text);
    let first: serde_json::Value = serde_json::from_str(&interaction.messages[0]).unwrap();
    let q = &first["item"]["questions"][0];
    assert!(interaction.text.contains(q["id"].as_str().unwrap()));
    assert_eq!(q["options"][0]["preview"]["kind"], "figure");
    assert!(interaction.text.contains("blank rejected"));
    assert_eq!(interaction.figures.len(), 1);
    assert!(interaction.figures[0].contains("Deployment"));
    let body = first["item"]["text"].as_str().unwrap();
    assert!(body.starts_with("```mekugi-view\n") && body.contains("Targets"));
    assert!(
        q["options"][0]["preview"]["figure"]
            .as_str()
            .unwrap()
            .contains("Latency")
    );
    let second: serde_json::Value = serde_json::from_str(&interaction.messages[1]).unwrap();
    let message = second["item"]["text"].as_str().unwrap();
    assert!(message.starts_with("Working\n```mekugi-view\n") && message.contains("Started"));
    for private in ["Targets", "Latency", "Started", "mekugi-view"] {
        assert!(!interaction.text.contains(private), "{}", interaction.text);
    }
    // 3. list_boxes + GetCodeModeDocs over gRPC
    let boxes = cluster.list_boxes(1500).await;
    assert_eq!(boxes.len(), 3);
    assert_eq!(boxes[0].status, "ok");
    assert!(boxes[0].is_default);
    assert_eq!(boxes[0].workdir.as_deref(), Some(dir_a.to_str().unwrap()));
    assert_eq!(boxes[1].status, "ok");
    assert_eq!(boxes[1].workdir.as_deref(), Some(dir_b.to_str().unwrap()));
    assert_eq!(boxes[2].status, "unreachable");

    let docs = cluster
        .fetch_code_mode_docs(None, 2000)
        .await
        .unwrap()
        .expect("docs should be returned from alpha");
    assert_eq!(docs.source_ref, "compiled-codex-tools");

    // 4. Default box exec + apply_patch + exec_command
    let default_out = cluster
        .exec(
            None,
            r#"const p = await tools.apply_patch("*** Begin Patch\n*** Add File: demo.txt\n+rust-native\n*** End Patch");
const r = await tools.exec_command({ cmd: "pwd && cat demo.txt" });
text(p + "\n" + r);"#
                .into(),
            10_000,
            10_000,
            None,
        )
        .await
        .unwrap();
    assert!(default_out.text.contains("A demo.txt"));
    assert!(default_out.text.contains("rust-native"));
    assert!(default_out.text.contains(dir_a.to_str().unwrap()));

    // 4b. Shell-free argv + stdin + env + mutual-exclusion validation over V8
    let argv_out = cluster
        .exec(
            None,
            r#"
const raw = await tools.exec_command({
  argv: ["printf", "%s|%s", "$(echo PWNED)", "$HOME `uname`"],
});
const piped = await tools.exec_command({
  argv: ["cat"],
  stdin: "hello-from-stdin\n",
});
const envOut = await tools.exec_command({
  argv: ["printenv", "E2E_CUSTOM_ENV"],
  env: { E2E_CUSTOM_ENV: "value-42" },
});
let bothErr = "";
try {
  await tools.exec_command({ cmd: "echo a", argv: ["echo", "a"] });
} catch (e) {
  bothErr = String(e);
}
text([raw, piped, envOut, "ERR:" + bothErr].join("\n---\n"));
"#
            .into(),
            10_000,
            10_000,
            None,
        )
        .await
        .unwrap();
    assert!(
        argv_out.text.contains("$(echo PWNED)|$HOME `uname`"),
        "argv_out={}",
        argv_out.text
    );
    assert!(
        argv_out.text.contains("hello-from-stdin"),
        "argv_out={}",
        argv_out.text
    );
    assert!(
        argv_out.text.contains("value-42"),
        "argv_out={}",
        argv_out.text
    );
    assert!(
        argv_out.text.contains("not both"),
        "argv_out={}",
        argv_out.text
    );

    // 5. Explicit box="beta" yield + stateless wait without passing box
    // exec_command pauses the cell deadline, but wait_command does not.
    // Hold the background command until the test releases it.
    let gated = |dir: &Path, code: &str| {
        std::fs::write(dir.join("hold"), "").unwrap();
        format!(
            r#"const job = await tools.exec_command({{
    cmd: "touch started; while test -f hold; do sleep 0.02; done",
    background: true,
    timeout_ms: 10000,
}});
await tools.wait_command({{session_ids: [Number(job.match(/session ID (\d+)/)[1])]}});
{code}"#
        )
    };
    let yielded = cluster
        .exec(
            Some("beta"),
            gated(
                &dir_b,
                r#"await tools.send_message_to_user_async({message:"After yield"});
text("beta-ok:" + await tools.exec_command({ cmd: "pwd" }));"#,
            ),
            50,
            10_000,
            None,
        )
        .await
        .unwrap();
    assert_eq!(yielded.status, "yielded");
    assert!(yielded.cell_id.starts_with("beta:"));
    assert!(yielded.text.contains(&yielded.cell_id));

    std::fs::remove_file(dir_b.join("hold")).unwrap();
    let waited = cluster
        .wait(&yielded.cell_id, None, 5000, 10_000, false)
        .await
        .unwrap();
    assert_eq!(waited.messages.len(), 1);
    assert!(waited.messages[0].contains("After yield"));
    assert!(waited.text.contains("beta-ok:"));
    assert!(waited.text.contains(dir_b.to_str().unwrap()));

    // Delegated calls can arrive after the initial response on ExecStream.
    let streamed = default
        .exec_with_tool_callback(
            gated(&dir_a, r#"text(await tools.sbx_call({op:"list"}));"#),
            50,
            1000,
            None,
            vec!["sbx_call".into()],
            |name, input| async move {
                assert_eq!(name, "sbx_call");
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&input).unwrap()["op"],
                    "list"
                );
                Ok(br#"["delegated"]"#.to_vec())
            },
        )
        .await
        .unwrap();
    assert_eq!(streamed.status, "yielded");
    std::fs::remove_file(dir_a.join("hold")).unwrap();
    let done = default
        .wait(streamed.cell_id, 5000, 1000, false)
        .await
        .unwrap();
    assert!(done.text.contains("delegated"), "{}", done.text);

    // 6. Concurrent slow + fast command on SAME single HTTP/2 channel (alpha) do not block
    let started = dir_a.join("started");
    std::fs::remove_file(&started).unwrap();
    let slow = cluster.exec(
        Some("alpha"),
        gated(&dir_a, r#"text("slow-ok");"#),
        5000,
        10_000,
        None,
    );
    tokio::pin!(slow);
    let fast = async {
        while !started.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        cluster
            .exec(
                Some("alpha"),
                r#"text("fast-ok");"#.into(),
                5000,
                10_000,
                None,
            )
            .await
    };
    tokio::select! {
        _ = &mut slow => panic!("slow cell finished before fast cell on same HTTP/2 channel"),
        result = fast => assert!(result.unwrap().text.contains("fast-ok")),
    }
    std::fs::remove_file(dir_a.join("hold")).unwrap();
    let slow = slow.await.unwrap();
    assert!(slow.text.contains("slow-ok"));

    let _ = child_a.start_kill();
    let _ = child_b.start_kill();
}

#[cfg(unix)]
#[tokio::test]
async fn test_systemd_sd_notify_lifecycle() {
    use std::os::unix::net::UnixDatagram;

    let Some(host_bin) = find_host_bin() else {
        eprintln!("skipping e2e test: codex-code-mode-host not installed");
        return;
    };

    let tmp = TempDir::new().unwrap();
    let notify_sock = tmp.path().join("notify.sock");
    let sock = UnixDatagram::bind(&notify_sock).unwrap();
    sock.set_nonblocking(true).unwrap();

    let cm_port = free_port();
    let grpc_port = free_port();
    let bin_path = std::env::var("CARGO_BIN_EXE_mekugi-devbox")
        .expect("CARGO_BIN_EXE_mekugi-devbox should be set by cargo test");

    let mut child = Command::new(bin_path)
        .env("CODE_MODE_HOST_BIN", &host_bin)
        .env("CODE_MODE_HOST_TARGET", format!("127.0.0.1:{cm_port}"))
        .env("DEVBOX_WORKDIR", tmp.path())
        .env("DEVBOX_GRPC_ADDR", format!("127.0.0.1:{grpc_port}"))
        .env("DEVBOX_PORT", "")
        .env("DEVBOX_INTERNAL_TOKEN", "systemd-test-token")
        .env("CODE_MODE_DOCS_PATH", "")
        .env("NOTIFY_SOCKET", &notify_sock)
        .env("WATCHDOG_USEC", "400000")
        .env("LOG_LEVEL", "warn")
        .kill_on_drop(true)
        .spawn()
        .expect("failed to spawn mekugi-devbox");

    async fn recv_notify(sock: &UnixDatagram, timeout: Duration) -> Option<String> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut buf = [0u8; 512];
        loop {
            match sock.recv(&mut buf) {
                Ok(n) => return Some(String::from_utf8_lossy(&buf[..n]).into_owned()),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if tokio::time::Instant::now() >= deadline {
                        return None;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(e) => panic!("notify socket recv failed: {e}"),
            }
        }
    }

    let ready = recv_notify(&sock, Duration::from_secs(10))
        .await
        .expect("timed out waiting for READY=1");
    assert!(ready.contains("READY=1"), "unexpected ready msg: {ready}");
    assert!(
        ready.contains(&format!("gRPC 127.0.0.1:{grpc_port}")),
        "expected gRPC addr in STATUS: {ready}"
    );
    assert!(
        !ready.contains("HTTP"),
        "HTTP should be disabled when DEVBOX_PORT is empty: {ready}"
    );

    let watchdog = recv_notify(&sock, Duration::from_secs(2))
        .await
        .expect("timed out waiting for WATCHDOG=1");
    assert_eq!(watchdog, "WATCHDOG=1");

    let pid = child.id().expect("child pid");
    let status = std::process::Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("failed to send SIGTERM");
    assert!(status.success());

    let mut saw_stopping = false;
    for _ in 0..10 {
        if let Some(msg) = recv_notify(&sock, Duration::from_secs(2)).await {
            if msg.contains("STOPPING=1") {
                saw_stopping = true;
                break;
            }
        } else {
            break;
        }
    }
    assert!(saw_stopping, "did not receive STOPPING=1 on SIGTERM");

    let exit = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("timed out waiting for graceful exit")
        .expect("wait failed");
    assert!(exit.success(), "expected clean exit on SIGTERM, got {exit}");
}
