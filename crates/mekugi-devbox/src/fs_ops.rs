use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use codex_code_mode::execute_fs_op;
use serde_json::json;
use std::fs;
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fs_read_write_rename_copy_rm_mkdir_chmod() {
        let tmp = tempfile::tempdir().unwrap();
        let wd = tmp.path();

        // mkdir recursive
        let mk = execute_fs_op(
            &json!({"op": "mkdir", "path": "a/b", "recursive": true}),
            wd,
        )
        .unwrap();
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
        let ch = execute_fs_op(
            &json!({"op": "chmod", "path": "a/b/moved.txt", "mode": 0o644}),
            wd,
        )
        .unwrap();
        assert!(ch.get("error").is_none());

        // rm dir without recursive -> ERR_FS_EISDIR
        let rm_dir = execute_fs_op(
            &json!({"op": "rm", "path": "a/b", "recursive": false, "force": false}),
            wd,
        )
        .unwrap();
        assert_eq!(rm_dir["error"]["code"], "ERR_FS_EISDIR");

        // rm dir recursive
        let rm_rec = execute_fs_op(
            &json!({"op": "rm", "path": "a", "recursive": true, "force": false}),
            wd,
        )
        .unwrap();
        assert!(rm_rec.get("error").is_none());
        assert!(!wd.join("a").exists());

        // rm missing with force=true succeeds, force=false returns ENOENT
        let rm_force = execute_fs_op(
            &json!({"op": "rm", "path": "missing", "recursive": false, "force": true}),
            wd,
        )
        .unwrap();
        assert!(rm_force.get("error").is_none());
        let rm_noforce = execute_fs_op(
            &json!({"op": "rm", "path": "missing", "recursive": false, "force": false}),
            wd,
        )
        .unwrap();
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
}
