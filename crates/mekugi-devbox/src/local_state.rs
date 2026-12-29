use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;

use serde::Serialize;
#[cfg(test)]
use serde_json::Value;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio::sync::Mutex;
use tracing::warn;

use crate::{AppState, HttpWaitReq};

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ActiveCellMeta {
    pub cell_id: String,
    pub command: String,
    pub workdir: String,
    pub started_ms: i64,
    pub stoppable: bool,
    #[serde(skip)]
    pub receipt: Arc<Mutex<Option<PendingCellReceipt>>>,
}

pub fn mekugi_state_dir() -> Option<PathBuf> {
    let base = std::env::var("XDG_STATE_HOME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var("HOME")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(|h| PathBuf::from(h).join(".local").join("state"))
        })?;
    Some(base.join("mekugi"))
}

pub fn now_unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Pure-Rust SHA-256 returning lowercase hex (matches hashlib.sha256 in mekugi-mcp).
pub fn sha256_hex(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = String::with_capacity(64);
    for word in h {
        use std::fmt::Write;
        let _ = write!(&mut out, "{word:08x}");
    }
    out
}

fn store_local_figures(
    figures: Vec<String>,
    recorder: Option<&codex_code_mode::receipts::ReceiptRecorder>,
) {
    if figures.is_empty() {
        return;
    }
    let Some(state_dir) = mekugi_state_dir() else {
        return;
    };
    let fig_dir = state_dir.join("acp-figures");
    let _ = std::fs::create_dir_all(&fig_dir);

    for raw in figures {
        if raw.trim().is_empty() {
            continue;
        }
        let digest = sha256_hex(raw.as_bytes());
        let figure_id = format!("fig_{}", &digest[..16]);
        let target = fig_dir.join(format!("{figure_id}.json"));
        if !target.exists() {
            let tmp = fig_dir.join(format!(".{figure_id}.{}.tmp", std::process::id()));
            if std::fs::write(&tmp, &raw).is_ok() {
                let _ = std::fs::rename(&tmp, &target);
            }
        }
        if let Some(rec) = recorder {
            rec.record_figure(figure_id, raw);
        }
    }
}

#[derive(Clone)]
pub struct PendingCellReceipt {
    pub started_ms: i64,
    pub ticket: uuid::Uuid,
    pub workdir: PathBuf,
    pub recorder: Arc<codex_code_mode::receipts::ReceiptRecorder>,
}

/// Store figure references independently of transcript delivery. A yielded
/// cell keeps its recorder until wait or local termination completes it.
#[tracing::instrument(skip_all)]
pub async fn finish_chunk(
    pending: &mut Option<PendingCellReceipt>,
    figures: Vec<String>,
    running: bool,
    error: Option<String>,
) {
    if !figures.is_empty() {
        let recorder = pending.as_ref().map(|p| p.recorder.clone());
        if let Err(err) = tokio::task::spawn_blocking(move || {
            store_local_figures(figures, recorder.as_deref());
        })
        .await
        {
            warn!("could not save Devbox figures: {err}");
        }
    }
    if running {
        return;
    }
    let Some(pending) = pending.take() else {
        return;
    };
    let ticket = pending.ticket;
    let receipt =
        tokio::task::spawn_blocking(move || codex_code_mode::receipt_delivery::TurnReceipt {
            started_at_ms: pending.started_ms,
            completed_at_ms: now_unix_ms(),
            items: pending
                .recorder
                .build_turn_items(&pending.workdir, error.as_deref()),
        })
        .await;
    match receipt {
        Ok(receipt) => {
            if let Err(err) = receipt.deliver(ticket).await {
                warn!("could not deliver Devbox turn receipt: {err}");
            }
        }
        Err(err) => warn!("could not build Devbox turn receipt: {err}"),
    }
}

pub async fn record_wakeup(
    receipt: mekugi_transport::pb::WakeupReceipt,
) -> Result<(), tonic::Status> {
    use tonic::Status;
    if receipt.reason.len() > 512 || receipt.id.len() > 64 || receipt.at.len() > 64 {
        return Err(Status::invalid_argument("Invalid wake-up receipt"));
    }
    record_turn(
        &receipt.ticket,
        "devbox-wakeups",
        json!({
            "id": receipt.id, "at": receipt.at, "reason": receipt.reason,
        }),
    )
    .await
}

pub async fn record_messages(
    receipt: mekugi_transport::pb::UserMessages,
) -> Result<(), tonic::Status> {
    let items = receipt
        .items
        .iter()
        .map(|item| {
            let item: serde_json::Value = serde_json::from_str(item)
                .map_err(|_| tonic::Status::invalid_argument("Invalid message"))?;
            if item["type"] != "agentMessage" || item["delivery"] != "async" {
                return Err(tonic::Status::invalid_argument("Expected an async message"));
            }
            Ok(item)
        })
        .collect::<Result<Vec<_>, _>>()?;
    record_turn(&receipt.ticket, "devbox-messages", json!({"items":items})).await
}

async fn record_turn(
    ticket: &str,
    directory: &str,
    mut line: serde_json::Value,
) -> Result<(), tonic::Status> {
    use tonic::Status;
    let (chat, turn) = ticket.split_once(':').unwrap_or_default();
    if chat.len() != 24
        || turn.len() != 32
        || !chat
            .bytes()
            .chain(turn.bytes())
            .all(|c| c.is_ascii_hexdigit())
    {
        return Err(Status::invalid_argument("Invalid turn ticket"));
    }
    line["turn"] = json!(turn);
    line["startedMs"] = json!(now_unix_ms());
    let dir = mekugi_state_dir()
        .ok_or_else(|| Status::failed_precondition("No state directory"))?
        .join(directory);
    let failure = |_: std::io::Error| Status::internal("Could not persist turn receipt");
    tokio::fs::create_dir_all(&dir).await.map_err(failure)?;
    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(dir.join(format!("{chat}.jsonl")))
        .await
        .map_err(failure)?;
    file.write_all(format!("\n{line}\n").as_bytes())
        .await
        .map_err(failure)?;
    file.flush().await.map_err(failure)?;
    file.sync_data().await.map_err(failure)
}

#[derive(Default)]
pub struct ActiveCells {
    pub entries: std::sync::Mutex<HashMap<String, ActiveCellMeta>>,
    snapshot_writer: Mutex<()>,
}

/// An exec future can be cancelled by the transport at any await. Only
/// the temporary key belongs to this guard, never the yielded cell ID.
pub struct InFlight {
    pub cells: Arc<ActiveCells>,
    pub key: String,
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if self
            .cells
            .entries
            .lock()
            .unwrap()
            .remove(&self.key)
            .is_some()
        {
            let cells = self.cells.clone();
            tokio::spawn(async move { write_active_cells_snapshot(&cells).await });
        }
    }
}

pub async fn write_active_cells_snapshot(cells: &ActiveCells) {
    let Some(state_dir) = mekugi_state_dir() else {
        return;
    };
    let _ = tokio::fs::create_dir_all(&state_dir).await;
    // Serialize snapshots through the registry so an older writer cannot
    // overwrite a completed cell's removal.
    let _writer = cells.snapshot_writer.lock().await;
    let mut snapshot: Vec<_> = cells.entries.lock().unwrap().values().cloned().collect();
    snapshot.sort_by_key(|c| c.started_ms);
    let payload = json!({
        "updatedMs": now_unix_ms(),
        "cells": snapshot,
    });
    let target = state_dir.join("devbox-active-cells.json");
    let tmp = state_dir.join(format!(".devbox-active-cells.{}.tmp", std::process::id()));
    if let Ok(text) = serde_json::to_string(&payload)
        && tokio::fs::write(&tmp, text).await.is_ok()
    {
        let _ = tokio::fs::rename(&tmp, &target).await;
    }
}

pub fn spawn_local_control_socket(state: Arc<AppState>) -> Option<tokio::task::JoinHandle<()>> {
    let state_dir = mekugi_state_dir()?;
    let _ = std::fs::create_dir_all(&state_dir);
    let sock_path = state_dir.join("devbox-control.sock");
    let _ = std::fs::remove_file(&sock_path);
    let listener = match UnixListener::bind(&sock_path) {
        Ok(l) => l,
        Err(e) => {
            warn!(
                "Failed to bind local devbox control socket {}: {e}",
                sock_path.display()
            );
            return None;
        }
    };
    let _ = std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o600));
    Some(tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let state = state.clone();
            tokio::spawn(async move {
                let (reader, mut writer) = stream.into_split();
                let mut line = String::new();
                let mut buf = BufReader::new(reader);
                if buf.read_line(&mut line).await.is_err() {
                    return;
                }
                let cell_id = line.trim();
                if cell_id.is_empty() {
                    let _ = writer.write_all(b"ERR empty cell_id\n").await;
                    return;
                }
                let result = state
                    .wait_cell(HttpWaitReq {
                        cell_id: cell_id.to_owned(),
                        yield_time_ms: Some(0),
                        max_output_tokens: None,
                        terminate: true,
                    })
                    .await;
                let reply = match result {
                    Ok(_) => "OK\n".to_owned(),
                    Err(e) => format!("ERR {}\n", e.message()),
                };
                let _ = writer.write_all(reply.as_bytes()).await;
            });
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_matches_standard_vector() {
        assert_eq!(
            sha256_hex(b"hello world"),
            "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9"
        );
    }

    #[tokio::test]
    async fn yielded_cell_delivers_one_native_receipt_on_completion() {
        use codex_code_mode::receipt_delivery::ReceiptInbox;
        use tokio::io::AsyncWriteExt;

        let inbox = ReceiptInbox::bind().await.unwrap();
        let pending = PendingCellReceipt {
            started_ms: now_unix_ms(),
            ticket: inbox.ticket(),
            workdir: std::env::temp_dir(),
            recorder: Arc::default(),
        };
        pending
            .recorder
            .record_run("rg needle src".into(), None, Some(1), None);
        let mut pending = Some(pending);
        finish_chunk(&mut pending, vec![], true, None).await;
        pending.as_ref().unwrap().recorder.record_file_change(
            "demo".into(),
            None,
            Some("new"),
            None,
        );

        let receive = async {
            let (receipt, mut ack) = inbox.receive().await.unwrap();
            ack.write_u8(1).await.unwrap();
            receipt
        };
        let ((), receipt) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(finish_chunk(&mut pending, vec![], false, None), receive)
        })
        .await
        .unwrap();
        assert!(pending.is_none());
        assert_eq!(receipt.items.len(), 2);
        assert_ne!(receipt.items[0].id(), receipt.items[1].id());
    }

    #[test]
    fn receipt_recorder_emits_native_command_and_file_change_items() {
        use codex_code_mode::receipts::{ReceiptRecorder, record_fs_op, snapshot_before_fs_op};

        let dir = std::env::temp_dir().join(format!(
            "mekugi-devbox-receipt-test-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let target = dir.join("sample.rs");
        std::fs::write(&target, "fn main() {\n    let x = 1;\n}\n").expect("write initial");

        let rec = ReceiptRecorder::new();
        let script = "mcat ~/.agents/memories/mekugi.md 1:120 2>/dev/null || true\necho \"---ROLLOUT MATCH---\"\npython3 - << 'EOF'\nprint(\"ok\")\nEOF";
        rec.record_run(
            script.to_string(),
            Some(dir.to_string_lossy().into_owned()),
            Some(0),
            Some("ok"),
        );

        let fs_args = json!({
            "op": "writeFile",
            "path": "sample.rs",
            "data": "fn main() {\n    let x = 2;\n}\n",
        });
        let snap = snapshot_before_fs_op(&fs_args, &dir);
        std::fs::write(&target, "fn main() {\n    let x = 2;\n}\n").expect("write updated");
        record_fs_op(&rec, &fs_args, &json!({}), snap);

        let items = rec.build_items(&dir, None);
        let serialized: Vec<Value> = items
            .iter()
            .map(|item| serde_json::to_value(item).expect("serialize item"))
            .collect();

        let cmd_item = serialized
            .iter()
            .find(|v| v.get("type").and_then(Value::as_str) == Some("commandExecution"))
            .expect("expected commandExecution item");
        let display = cmd_item
            .get("display")
            .expect("expected display on commandExecution");
        let step_kinds = display
            .get("stepKinds")
            .and_then(Value::as_array)
            .expect("expected display.stepKinds");
        assert!(
            step_kinds.iter().any(|k| k.as_str() == Some("read")),
            "expected mcat to be classified as read step, got: {display:?}"
        );
        let segments = display
            .get("segments")
            .and_then(Value::as_array)
            .expect("expected display.segments");
        assert!(
            segments
                .iter()
                .any(|s| s.as_str().is_some_and(|t| t.contains("python3"))),
            "expected python3 heredoc step to be preserved, got: {display:?}"
        );

        let change_item = serialized
            .iter()
            .find(|v| v.get("type").and_then(Value::as_str) == Some("fileChange"))
            .expect("expected fileChange item");
        let changes = change_item
            .get("changes")
            .and_then(Value::as_array)
            .expect("expected changes array");
        assert_eq!(changes.len(), 1);
        let diff = changes[0].get("diff").and_then(Value::as_str).unwrap_or("");
        assert!(
            diff.contains("-    let x = 1;") && diff.contains("+    let x = 2;"),
            "unexpected diff: {diff}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
