use std::collections::HashMap;
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use prost::Message;
use serde_json::{Value, json};
use tonic::transport::Channel;
use tracing::warn;

use crate::code_mode_client::cm_pb;
use crate::code_mode_client::cm_pb::code_mode_host_client::CodeModeHostClient as GrpcCodeModeClient;

const FS_TOOL_NAMESPACE: &str = "__mekugi_fs";
const FS_TOOL_NAME: &str = "call";
const FS_CHUNK_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;

pub fn is_fs_call(call: &cm_pb::ToolCall) -> bool {
    call.tool_kind == cm_pb::ToolKind::Function as i32
        && call.tool_name.as_ref().is_some_and(|t| {
            t.namespace.as_deref() == Some(FS_TOOL_NAMESPACE) && t.name == FS_TOOL_NAME
        })
}

/// Reassembles chunked `fs.writeFile` inputs arriving over `SubscribeToToolCalls`.
#[derive(Default)]
pub struct FsWriteAssembler {
    pending: HashMap<String, PendingWrite>,
}

struct PendingWrite {
    call: cm_pb::ToolCall,
    total: u64,
    received: u64,
    parts: Vec<Vec<u8>>,
}

pub enum WriteFrameAction {
    /// Not a chunked write frame, or final chunk completed; dispatch `call`.
    Dispatch {
        call: Box<cm_pb::ToolCall>,
        chunks: Option<Vec<Vec<u8>>>,
    },
    /// Buffered header or partial chunk; wait for remaining chunks.
    Buffered,
    /// Invalid framing; fail this invocation with an error message.
    Failed {
        session_id: String,
        invocation_id: String,
        message: String,
    },
}

impl FsWriteAssembler {
    pub fn process(&mut self, mut call: cm_pb::ToolCall) -> WriteFrameAction {
        match call.write_file_input.take() {
            None => WriteFrameAction::Dispatch {
                call: Box::new(call),
                chunks: None,
            },
            Some(cm_pb::tool_call::WriteFileInput::JsonSize(size)) => {
                let inv_id = call.invocation_id.clone();
                if !is_fs_call(&call)
                    || call.input_json.is_some()
                    || size == 0
                    || self.pending.contains_key(&inv_id)
                {
                    return WriteFrameAction::Failed {
                        session_id: call.session_id,
                        invocation_id: inv_id,
                        message: "invalid fs.writeFile input header".to_owned(),
                    };
                }
                self.pending.insert(
                    inv_id,
                    PendingWrite {
                        call,
                        total: size,
                        received: 0,
                        parts: Vec::new(),
                    },
                );
                WriteFrameAction::Buffered
            }
            Some(cm_pb::tool_call::WriteFileInput::Chunk(chunk)) => {
                let inv_id = call.invocation_id.clone();
                let Some(entry) = self.pending.get_mut(&inv_id) else {
                    return WriteFrameAction::Failed {
                        session_id: call.session_id,
                        invocation_id: inv_id,
                        message: "unexpected fs.writeFile input chunk".to_owned(),
                    };
                };
                if call.session_id != entry.call.session_id
                    || chunk.data.is_empty()
                    || chunk.data.len() > FS_CHUNK_BYTES
                    || chunk.offset != entry.received
                    || chunk.total != entry.total
                    || chunk.total.saturating_sub(chunk.offset) < chunk.data.len() as u64
                {
                    let removed = self.pending.remove(&inv_id);
                    let sid = removed
                        .map(|p| p.call.session_id)
                        .unwrap_or(call.session_id);
                    return WriteFrameAction::Failed {
                        session_id: sid,
                        invocation_id: inv_id,
                        message: "invalid fs callback chunk length or offset".to_owned(),
                    };
                }
                entry.received += chunk.data.len() as u64;
                entry.parts.push(chunk.data);
                if entry.received == entry.total {
                    let finished = self.pending.remove(&inv_id).unwrap();
                    WriteFrameAction::Dispatch {
                        call: Box::new(finished.call),
                        chunks: Some(finished.parts),
                    }
                } else {
                    WriteFrameAction::Buffered
                }
            }
        }
    }

    pub fn cancel(&mut self, invocation_id: &str) {
        self.pending.remove(invocation_id);
    }

    pub fn clear(&mut self) {
        self.pending.clear();
    }
}

pub async fn handle_fs_tool_call(
    call: cm_pb::ToolCall,
    chunks: Option<Vec<Vec<u8>>>,
    workdir: PathBuf,
    channel: Channel,
) {
    let session_id = call.session_id;
    let invocation_id = call.invocation_id;
    let raw_input = call.input_json;

    // Decode, execute, and re-encode inside spawn_blocking so large payloads
    // never block Tokio async worker threads.
    let exec_result = tokio::task::spawn_blocking(move || {
        let was_chunked = chunks.is_some();
        let bytes = match chunks {
            Some(parts) => parts.concat(),
            None => raw_input.unwrap_or_default(),
        };
        let args: Value = serde_json::from_slice(&bytes)
            .map_err(|e| format!("invalid fs call input JSON: {e}"))?;
        let is_read_file = args.get("op").and_then(Value::as_str) == Some("readFile");
        if was_chunked && args.get("op").and_then(Value::as_str) != Some("writeFile") {
            return Err("chunked input requires fs.writeFile".to_owned());
        }
        let payload = execute_fs_op(&args, &workdir)?;
        let output_json = serde_json::to_vec(&payload)
            .map_err(|e| format!("failed to encode fs result: {e}"))?;
        Ok::<_, String>((is_read_file, output_json))
    })
    .await;

    let (is_read_file, output_json) = match exec_result {
        Ok(Ok(pair)) => pair,
        Ok(Err(msg)) => {
            send_fs_failure(channel, session_id, invocation_id, msg).await;
            return;
        }
        Err(e) => {
            send_fs_failure(
                channel,
                session_id,
                invocation_id,
                format!("fs task panicked: {e}"),
            )
            .await;
            return;
        }
    };

    let mut client = GrpcCodeModeClient::new(channel)
        .max_decoding_message_size(MAX_FRAME_BYTES)
        .max_encoding_message_size(MAX_FRAME_BYTES);

    let single = cm_pb::CompleteToolCallRequest {
        session_id: session_id.clone(),
        invocation_id: invocation_id.clone(),
        outcome: Some(cm_pb::complete_tool_call_request::Outcome::Succeeded(
            cm_pb::ToolCallSucceeded {
                output_json: output_json.clone(),
                result_format: cm_pb::ToolResultFormat::Json as i32,
            },
        )),
    };

    if single.encoded_len() <= MAX_FRAME_BYTES {
        if let Err(err) = client.complete_tool_call(single).await {
            warn!("fs CompleteToolCall failed for {invocation_id}: {err}");
        }
        return;
    }

    if !is_read_file {
        if let Err(err) = client
            .complete_tool_call(cm_pb::CompleteToolCallRequest {
                session_id,
                invocation_id: invocation_id.clone(),
                outcome: Some(cm_pb::complete_tool_call_request::Outcome::Failed(
                    cm_pb::ToolCallFailed {
                        message: format!(
                            "fs tool result of {} bytes exceeds gRPC frame limit",
                            single.encoded_len()
                        ),
                    },
                )),
            })
            .await
        {
            warn!("fs CompleteToolCall size-error report failed for {invocation_id}: {err}");
        }
        return;
    }

    let total = output_json.len() as u64;
    let mut offset = 0usize;
    while offset < output_json.len() {
        let end = output_json.len().min(offset + FS_CHUNK_BYTES);
        let chunk = cm_pb::FsDataChunk {
            offset: offset as u64,
            total,
            data: output_json[offset..end].to_vec(),
        };
        if let Err(err) = client
            .complete_tool_call(cm_pb::CompleteToolCallRequest {
                session_id: session_id.clone(),
                invocation_id: invocation_id.clone(),
                outcome: Some(
                    cm_pb::complete_tool_call_request::Outcome::ReadFileResultChunk(chunk),
                ),
            })
            .await
        {
            warn!("fs ReadFileResultChunk failed for {invocation_id} at offset {offset}: {err}");
            break;
        }
        offset = end;
    }
}

async fn send_fs_failure(
    channel: Channel,
    session_id: String,
    invocation_id: String,
    message: String,
) {
    let mut client = GrpcCodeModeClient::new(channel);
    if let Err(err) = client
        .complete_tool_call(cm_pb::CompleteToolCallRequest {
            session_id,
            invocation_id: invocation_id.clone(),
            outcome: Some(cm_pb::complete_tool_call_request::Outcome::Failed(
                cm_pb::ToolCallFailed { message },
            )),
        })
        .await
    {
        warn!("fs CompleteToolCall failure report failed for {invocation_id}: {err}");
    }
}

fn resolve_path(workdir: &Path, raw: &str) -> PathBuf {
    if raw.is_empty() {
        // Match Node/Codex semantics: empty path fails with ENOENT rather than targeting workdir.
        return PathBuf::new();
    }
    let p = Path::new(raw);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        workdir.join(p)
    }
}

pub fn execute_fs_op(args: &Value, workdir: &Path) -> Result<Value, String> {
    let op = args
        .get("op")
        .and_then(Value::as_str)
        .ok_or_else(|| "missing fs 'op' field".to_owned())?;

    match op {
        "recordUnchanged" => Ok(json!({ "value": Value::Null })),

        "readFile" => {
            let raw_path = req_str(args, "path")?;
            let path = resolve_path(workdir, raw_path);
            let encoding = args.get("encoding").and_then(Value::as_str);
            let strict_utf8 = args
                .get("strictUtf8")
                .and_then(Value::as_bool)
                .unwrap_or(false);

            let bytes = match fs::read(&path) {
                Ok(b) => b,
                Err(err) => {
                    let syscall = if err.kind() == io::ErrorKind::IsADirectory {
                        "read"
                    } else {
                        "open"
                    };
                    return Ok(js_io_error(&err, syscall, Some(raw_path), None));
                }
            };
            if encoding == Some("base64") {
                return Ok(json!({ "value": BASE64.encode(bytes) }));
            }
            if strict_utf8 {
                match String::from_utf8(bytes) {
                    Ok(text) => Ok(json!({ "value": text })),
                    Err(_) => Ok(json!({
                        "error": {
                            "code": "ERR_ENCODING_INVALID_ENCODED_DATA",
                            "message": format!("replaceFile: {raw_path} is not valid UTF-8"),
                            "path": raw_path,
                        }
                    })),
                }
            } else {
                Ok(json!({ "value": String::from_utf8_lossy(&bytes).into_owned() }))
            }
        }

        "writeFile" => {
            let raw_path = req_str(args, "path")?;
            let raw_data = req_str(args, "data")?;
            let encoding = args.get("encoding").and_then(Value::as_str);
            let flag = args.get("flag").and_then(Value::as_str).unwrap_or("w");
            let mode = args.get("mode").and_then(Value::as_u64).map(|m| m as u32);

            let bytes = if encoding == Some("base64") {
                match BASE64.decode(raw_data) {
                    Ok(b) => b,
                    Err(e) => {
                        return Ok(json!({
                            "error": {
                                "code": "EINVAL",
                                "message": format!("invalid base64 data for writeFile '{raw_path}': {e}"),
                                "path": raw_path,
                            }
                        }));
                    }
                }
            } else {
                raw_data.as_bytes().to_vec()
            };

            let path = resolve_path(workdir, raw_path);
            let mut opts = OpenOptions::new();
            opts.write(true);
            match flag {
                "wx" => {
                    opts.create_new(true);
                }
                "w" => {
                    opts.create(true).truncate(true);
                }
                other => return Err(format!("unsupported writeFile flag: {other}")),
            }
            #[cfg(unix)]
            if let Some(m) = mode {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(m);
            }

            let mut file = match opts.open(&path) {
                Ok(f) => f,
                Err(err) => return Ok(js_io_error(&err, "open", Some(raw_path), None)),
            };
            if let Err(err) = file.write_all(&bytes) {
                return Ok(js_io_error(&err, "write", Some(raw_path), None));
            }
            Ok(json!({ "value": Value::Null }))
        }

        "rename" => {
            let raw_old = req_str(args, "oldPath")?;
            let raw_new = req_str(args, "newPath")?;
            let old_path = resolve_path(workdir, raw_old);
            let new_path = resolve_path(workdir, raw_new);
            match fs::rename(&old_path, &new_path) {
                Ok(()) => Ok(json!({ "value": Value::Null })),
                Err(err) => Ok(js_io_error(&err, "rename", Some(raw_old), Some(raw_new))),
            }
        }

        "copyFile" => {
            let raw_src = req_str(args, "src")?;
            let raw_dest = req_str(args, "dest")?;
            let src = resolve_path(workdir, raw_src);
            let dest = resolve_path(workdir, raw_dest);
            match copy_file_safe(&src, &dest) {
                Ok(()) => Ok(json!({ "value": Value::Null })),
                Err(err) => Ok(js_io_error(&err, "copyfile", Some(raw_src), Some(raw_dest))),
            }
        }

        "rm" => {
            let raw_path = req_str(args, "path")?;
            let recursive = args
                .get("recursive")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let force = args.get("force").and_then(Value::as_bool).unwrap_or(false);
            let path = resolve_path(workdir, raw_path);

            let meta = match fs::symlink_metadata(&path) {
                Ok(m) => m,
                Err(err) if err.kind() == io::ErrorKind::NotFound && force => {
                    return Ok(json!({ "value": Value::Null }));
                }
                Err(err) => return Ok(js_io_error(&err, "lstat", Some(raw_path), None)),
            };

            if meta.is_dir() {
                if !recursive {
                    let is_dir_err = io::Error::from(io::ErrorKind::IsADirectory);
                    return Ok(js_io_error(&is_dir_err, "rm", Some(raw_path), None));
                }
                match fs::remove_dir_all(&path) {
                    Ok(()) => Ok(json!({ "value": Value::Null })),
                    Err(err) if err.kind() == io::ErrorKind::NotFound && force => {
                        Ok(json!({ "value": Value::Null }))
                    }
                    Err(err) => Ok(js_io_error(&err, "rm", Some(raw_path), None)),
                }
            } else {
                match fs::remove_file(&path) {
                    Ok(()) => Ok(json!({ "value": Value::Null })),
                    Err(err) if err.kind() == io::ErrorKind::NotFound && force => {
                        Ok(json!({ "value": Value::Null }))
                    }
                    Err(err) => Ok(js_io_error(&err, "rm", Some(raw_path), None)),
                }
            }
        }

        "mkdir" => {
            let raw_path = req_str(args, "path")?;
            let recursive = args
                .get("recursive")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let mode = args.get("mode").and_then(Value::as_u64).map(|m| m as u32);
            let path = resolve_path(workdir, raw_path);

            let mut builder = DirBuilder::new();
            builder.recursive(recursive);
            #[cfg(unix)]
            if let Some(m) = mode {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(m);
            }

            if recursive {
                let first_created = first_missing_dir(&path);
                if let Err(err) = builder.create(&path) {
                    return Ok(js_io_error(&err, "mkdir", Some(raw_path), None));
                }
                Ok(json!({
                    "value": first_created.map(|p| p.display().to_string())
                }))
            } else {
                if let Err(err) = builder.create(&path) {
                    return Ok(js_io_error(&err, "mkdir", Some(raw_path), None));
                }
                Ok(json!({ "value": Value::Null }))
            }
        }

        "chmod" => {
            let raw_path = req_str(args, "path")?;
            let mode = args
                .get("mode")
                .and_then(Value::as_u64)
                .ok_or_else(|| "chmod requires numeric 'mode'".to_owned())?
                as u32;
            let path = resolve_path(workdir, raw_path);
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                match fs::set_permissions(&path, fs::Permissions::from_mode(mode)) {
                    Ok(()) => Ok(json!({ "value": Value::Null })),
                    Err(err) => Ok(js_io_error(&err, "chmod", Some(raw_path), None)),
                }
            }
            #[cfg(not(unix))]
            {
                let _ = (path, mode);
                Ok(json!({ "value": Value::Null }))
            }
        }

        other => Err(format!("Unknown fs operation: {other}")),
    }
}

fn copy_file_safe(src: &Path, dest: &Path) -> io::Result<()> {
    let mut source = fs::File::open(src)?;
    let src_meta = source.metadata()?;
    if src_meta.is_dir() {
        return Err(io::Error::from(io::ErrorKind::IsADirectory));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if let Ok(dest_meta) = fs::metadata(dest)
            && src_meta.dev() == dest_meta.dev()
            && src_meta.ino() == dest_meta.ino()
        {
            // Short-circuit same-inode / hardlink copy so destination truncation cannot wipe source.
            return Ok(());
        }
    }

    // Open without truncating first so we can verify (dev, ino) after open
    // and avoid wiping `source` if `dest` resolves to the same inode.
    let mut dst = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(dest)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let dst_meta = dst.metadata()?;
        if src_meta.dev() == dst_meta.dev() && src_meta.ino() == dst_meta.ino() {
            return Ok(());
        }
    }
    dst.set_len(0)?;
    io::copy(&mut source, &mut dst)?;
    let _ = dst.set_permissions(src_meta.permissions());
    Ok(())
}

fn req_str<'a>(args: &'a Value, field: &str) -> Result<&'a str, String> {
    args.get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("fs operation missing string field '{field}'"))
}

fn first_missing_dir(path: &Path) -> Option<PathBuf> {
    let mut cur = PathBuf::new();
    for comp in path.components() {
        cur.push(comp);
        if matches!(comp, Component::RootDir | Component::Prefix(_)) {
            continue;
        }
        match fs::symlink_metadata(&cur) {
            Ok(_) => continue,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Some(cur),
            Err(_) => return None,
        }
    }
    None
}

fn map_os_error(err: &io::Error) -> (&'static str, &'static str, i32) {
    #[cfg(unix)]
    if let Some(raw) = err.raw_os_error() {
        let mapped = match raw {
            1 => Some(("EPERM", "operation not permitted")),
            2 => Some(("ENOENT", "no such file or directory")),
            5 => Some(("EIO", "i/o error")),
            13 => Some(("EACCES", "permission denied")),
            16 => Some(("EBUSY", "resource busy or locked")),
            17 => Some(("EEXIST", "file already exists")),
            18 => Some(("EXDEV", "cross-device link not permitted")),
            20 => Some(("ENOTDIR", "not a directory")),
            21 => Some(("EISDIR", "illegal operation on a directory")),
            22 => Some(("EINVAL", "invalid argument")),
            28 => Some(("ENOSPC", "no space left on device")),
            30 => Some(("EROFS", "read-only file system")),
            #[cfg(target_os = "linux")]
            36 => Some(("ENAMETOOLONG", "name too long")),
            #[cfg(target_os = "macos")]
            63 => Some(("ENAMETOOLONG", "name too long")),
            #[cfg(target_os = "linux")]
            39 => Some(("ENOTEMPTY", "directory not empty")),
            #[cfg(target_os = "macos")]
            66 => Some(("ENOTEMPTY", "directory not empty")),
            #[cfg(target_os = "linux")]
            40 => Some(("ELOOP", "too many symbolic links encountered")),
            #[cfg(target_os = "macos")]
            62 => Some(("ELOOP", "too many symbolic links encountered")),
            _ => None,
        };
        if let Some((code, desc)) = mapped {
            return (code, desc, -raw);
        }
    }

    match err.kind() {
        io::ErrorKind::NotFound => ("ENOENT", "no such file or directory", -2),
        io::ErrorKind::PermissionDenied => ("EACCES", "permission denied", -13),
        io::ErrorKind::AlreadyExists => ("EEXIST", "file already exists", -17),
        io::ErrorKind::IsADirectory => ("EISDIR", "illegal operation on a directory", -21),
        io::ErrorKind::NotADirectory => ("ENOTDIR", "not a directory", -20),
        io::ErrorKind::DirectoryNotEmpty => ("ENOTEMPTY", "directory not empty", -39),
        io::ErrorKind::InvalidInput => ("EINVAL", "invalid argument", -22),
        io::ErrorKind::CrossesDevices => ("EXDEV", "cross-device link not permitted", -18),
        _ => ("EIO", "i/o error", -5),
    }
}

fn js_io_error(
    err: &io::Error,
    syscall: &'static str,
    path: Option<&str>,
    dest: Option<&str>,
) -> Value {
    let (code, description, default_errno) = map_os_error(err);
    let errno = err.raw_os_error().map(|n| -n).unwrap_or(default_errno);
    let is_rm_dir = syscall == "rm" && err.kind() == io::ErrorKind::IsADirectory;
    let mut message = if is_rm_dir {
        format!(
            "Path is a directory: rm returned EISDIR (is a directory) {}",
            path.unwrap_or_default()
        )
    } else {
        let mut m = format!("{code}: {description}, {syscall}");
        if let Some(p) = path {
            m.push_str(&format!(" '{p}'"));
        }
        if let Some(d) = dest {
            m.push_str(&format!(" -> '{d}'"));
        }
        m
    };
    if syscall == "rename" && code == "EXDEV" {
        message.push_str(" (use fs.copyFile + fs.rm across mounts)");
    }

    let mut obj = serde_json::Map::new();
    obj.insert(
        "code".into(),
        Value::String(if is_rm_dir { "ERR_FS_EISDIR" } else { code }.into()),
    );
    obj.insert("message".into(), Value::String(message));
    obj.insert(
        "errno".into(),
        Value::Number(serde_json::Number::from(if is_rm_dir { -errno } else { errno })),
    );
    obj.insert("syscall".into(), Value::String(syscall.into()));
    if let Some(p) = path {
        obj.insert("path".into(), Value::String(p.into()));
    }
    if let Some(d) = dest {
        obj.insert("dest".into(), Value::String(d.into()));
    }
    json!({ "error": Value::Object(obj) })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fs_read_write_rename_copy_rm_mkdir_chmod() {
        let tmp = tempfile::tempdir().unwrap();
        let wd = tmp.path();

        // mkdir recursive
        let mk = execute_fs_op(&json!({"op": "mkdir", "path": "a/b", "recursive": true}), wd).unwrap();
        assert!(mk["value"].as_str().is_some());

        // writeFile utf8
        let wr = execute_fs_op(
            &json!({"op": "writeFile", "path": "a/b/hello.txt", "data": "hello world", "flag": "w"}),
            wd,
        )
        .unwrap();
        assert!(wr.get("error").is_none());

        // writeFile wx fails when exists
        let wx = execute_fs_op(
            &json!({"op": "writeFile", "path": "a/b/hello.txt", "data": "nope", "flag": "wx"}),
            wd,
        )
        .unwrap();
        assert_eq!(wx["error"]["code"], "EEXIST");

        // readFile utf8 & base64
        let rd = execute_fs_op(&json!({"op": "readFile", "path": "a/b/hello.txt"}), wd).unwrap();
        assert_eq!(rd["value"], "hello world");
        let rdb64 = execute_fs_op(
            &json!({"op": "readFile", "path": "a/b/hello.txt", "encoding": "base64"}),
            wd,
        )
        .unwrap();
        assert_eq!(rdb64["value"], BASE64.encode(b"hello world"));

        // copyFile & rename
        let cp = execute_fs_op(
            &json!({"op": "copyFile", "src": "a/b/hello.txt", "dest": "a/b/copy.txt"}),
            wd,
        )
        .unwrap();
        assert!(cp.get("error").is_none());
        let rn = execute_fs_op(
            &json!({"op": "rename", "oldPath": "a/b/copy.txt", "newPath": "a/b/moved.txt"}),
            wd,
        )
        .unwrap();
        assert!(rn.get("error").is_none());
        assert!(wd.join("a/b/moved.txt").is_file());

        // chmod
        let ch = execute_fs_op(&json!({"op": "chmod", "path": "a/b/moved.txt", "mode": 0o644}), wd).unwrap();
        assert!(ch.get("error").is_none());

        // rm dir without recursive -> ERR_FS_EISDIR
        let rm_dir = execute_fs_op(&json!({"op": "rm", "path": "a/b", "recursive": false, "force": false}), wd).unwrap();
        assert_eq!(rm_dir["error"]["code"], "ERR_FS_EISDIR");

        // rm dir recursive
        let rm_rec = execute_fs_op(&json!({"op": "rm", "path": "a", "recursive": true, "force": false}), wd).unwrap();
        assert!(rm_rec.get("error").is_none());
        assert!(!wd.join("a").exists());

        // rm missing with force=true succeeds, force=false returns ENOENT
        let rm_force = execute_fs_op(&json!({"op": "rm", "path": "missing", "recursive": false, "force": true}), wd).unwrap();
        assert!(rm_force.get("error").is_none());
        let rm_noforce = execute_fs_op(&json!({"op": "rm", "path": "missing", "recursive": false, "force": false}), wd).unwrap();
        assert_eq!(rm_noforce["error"]["code"], "ENOENT");

        // strictUtf8 rejects invalid utf-8
        fs::write(wd.join("bad.bin"), [0xff, 0xfe]).unwrap();
        let strict = execute_fs_op(
            &json!({"op": "readFile", "path": "bad.bin", "strictUtf8": true}),
            wd,
        )
        .unwrap();
        assert_eq!(strict["error"]["code"], "ERR_ENCODING_INVALID_ENCODED_DATA");
        let lossy = execute_fs_op(&json!({"op": "readFile", "path": "bad.bin"}), wd).unwrap();
        assert!(lossy["value"].as_str().unwrap().contains('\u{fffd}'));

        // recordUnchanged
        let unch = execute_fs_op(&json!({"op": "recordUnchanged", "path": "bad.bin"}), wd).unwrap();
        assert!(unch.get("error").is_none());
    }

    #[test]
    fn test_empty_path_rejected_and_does_not_target_workdir() {
        let tmp = tempfile::tempdir().unwrap();
        let wd = tmp.path();
        fs::write(wd.join("keep.txt"), "safe").unwrap();

        let rm_empty = execute_fs_op(
            &json!({"op": "rm", "path": "", "recursive": true, "force": false}),
            wd,
        )
        .unwrap();
        assert_eq!(rm_empty["error"]["code"], "ENOENT");
        assert!(wd.join("keep.txt").is_file());

        let rd_empty = execute_fs_op(&json!({"op": "readFile", "path": ""}), wd).unwrap();
        assert_eq!(rd_empty["error"]["code"], "ENOENT");
    }

    #[test]
    fn test_copy_file_same_inode_preserves_content() {
        let tmp = tempfile::tempdir().unwrap();
        let wd = tmp.path();
        fs::write(wd.join("a.txt"), "hello world").unwrap();
        fs::hard_link(wd.join("a.txt"), wd.join("b.txt")).unwrap();

        let cp = execute_fs_op(
            &json!({"op": "copyFile", "src": "a.txt", "dest": "b.txt"}),
            wd,
        )
        .unwrap();
        assert!(cp.get("error").is_none());
        assert_eq!(fs::read_to_string(wd.join("a.txt")).unwrap(), "hello world");

        let cp_self = execute_fs_op(
            &json!({"op": "copyFile", "src": "a.txt", "dest": "a.txt"}),
            wd,
        )
        .unwrap();
        assert!(cp_self.get("error").is_none());
        assert_eq!(fs::read_to_string(wd.join("a.txt")).unwrap(), "hello world");
    }

    #[test]
    fn test_chunk_assembler_reassembles_and_rejects_duplicate_or_cancel() {
        let mut asm = FsWriteAssembler::default();
        let payload = br#"{"op":"writeFile","path":"x.txt","data":"abcdef","flag":"w"}"#;
        let header = cm_pb::ToolCall {
            session_id: "s1".into(),
            invocation_id: "inv1".into(),
            tool_kind: cm_pb::ToolKind::Function as i32,
            tool_name: Some(cm_pb::ToolName {
                name: "call".into(),
                namespace: Some("__mekugi_fs".into()),
            }),
            write_file_input: Some(cm_pb::tool_call::WriteFileInput::JsonSize(
                payload.len() as u64
            )),
            ..Default::default()
        };
        assert!(matches!(asm.process(header.clone()), WriteFrameAction::Buffered));
        // Duplicate header must fail rather than silently overwriting.
        assert!(matches!(asm.process(header), WriteFrameAction::Failed { .. }));

        let mid = payload.len() / 2;
        let c1 = cm_pb::ToolCall {
            session_id: "s1".into(),
            invocation_id: "inv1".into(),
            write_file_input: Some(cm_pb::tool_call::WriteFileInput::Chunk(cm_pb::FsDataChunk {
                offset: 0,
                total: payload.len() as u64,
                data: payload[..mid].to_vec(),
            })),
            ..Default::default()
        };
        assert!(matches!(asm.process(c1), WriteFrameAction::Buffered));

        let c2 = cm_pb::ToolCall {
            session_id: "s1".into(),
            invocation_id: "inv1".into(),
            write_file_input: Some(cm_pb::tool_call::WriteFileInput::Chunk(cm_pb::FsDataChunk {
                offset: mid as u64,
                total: payload.len() as u64,
                data: payload[mid..].to_vec(),
            })),
            ..Default::default()
        };
        match asm.process(c2) {
            WriteFrameAction::Dispatch { chunks: Some(parts), .. } => {
                assert_eq!(parts.concat(), payload.as_slice());
            }
            _ => panic!("expected Dispatch with chunks on final chunk"),
        }

        // Cancel evicts partial upload cleanly.
        let header2 = cm_pb::ToolCall {
            session_id: "s1".into(),
            invocation_id: "inv2".into(),
            tool_kind: cm_pb::ToolKind::Function as i32,
            tool_name: Some(cm_pb::ToolName {
                name: "call".into(),
                namespace: Some("__mekugi_fs".into()),
            }),
            write_file_input: Some(cm_pb::tool_call::WriteFileInput::JsonSize(10)),
            ..Default::default()
        };
        assert!(matches!(asm.process(header2), WriteFrameAction::Buffered));
        asm.cancel("inv2");
        let orphan = cm_pb::ToolCall {
            session_id: "s1".into(),
            invocation_id: "inv2".into(),
            write_file_input: Some(cm_pb::tool_call::WriteFileInput::Chunk(cm_pb::FsDataChunk {
                offset: 0,
                total: 10,
                data: vec![b'x'; 10],
            })),
            ..Default::default()
        };
        assert!(matches!(asm.process(orphan), WriteFrameAction::Failed { .. }));
    }
}
