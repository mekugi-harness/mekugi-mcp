pub const SBX_TOOL_NAME: &str = "sbx_call";

use std::borrow::Cow;

use codex_code_mode::CODE_MODE_PRAGMA_PREFIX;

/// Compact V8 preamble exposing the minimal `sbx.*` lifecycle API on `globalThis`.
pub const SBX_PREAMBLE: &str = r#"const sbx = Object.freeze({
  list: () => tools.sbx_call({ op: "list" }),
  get: (name) => tools.sbx_call({ op: "get", name }),
  create: (opts = {}) => tools.sbx_call({ op: "create", ...opts }),
  start: (name, opts = {}) => tools.sbx_call({ op: "start", name, ...opts }),
  stop: (name, opts = {}) => tools.sbx_call({ op: "stop", name, ...opts }),
  pause: (name, opts = {}) => tools.sbx_call({ op: "pause", name, ...opts }),
  delete: (name, opts = {}) => tools.sbx_call({ op: "delete", name, ...opts }),
  expose_port: (name, port) => tools.sbx_call({ op: "expose_port", name, port }),
});
"#;

/// Inject `SBX_PREAMBLE` while preserving any line-1 `// @exec: {...}` pragma.
pub fn inject_sbx_preamble(raw: &str) -> String {
    let (first_line, rest) = match raw.split_once('\n') {
        Some((first, r)) => (first, Some(r)),
        None => (raw, None),
    };
    if first_line.trim_start().starts_with(CODE_MODE_PRAGMA_PREFIX) {
        match rest {
            Some(body) => format!("{first_line}\n{SBX_PREAMBLE}{body}"),
            None => format!("{first_line}\n{SBX_PREAMBLE}"),
        }
    } else {
        format!("{SBX_PREAMBLE}{raw}")
    }
}

/// Strip an injected `SBX_PREAMBLE`, preserving any line-1 `// @exec: {...}` pragma.
pub fn strip_sbx_preamble(code: &str) -> Cow<'_, str> {
    if let Some(rest) = code.strip_prefix(SBX_PREAMBLE) {
        return Cow::Borrowed(rest);
    }
    if let Some((first_line, rest)) = code.split_once('\n')
        && first_line.trim_start().starts_with(CODE_MODE_PRAGMA_PREFIX)
        && let Some(body) = rest.strip_prefix(SBX_PREAMBLE)
    {
        return if body.is_empty() {
            Cow::Borrowed(first_line)
        } else {
            Cow::Owned(format!("{first_line}\n{body}"))
        };
    }
    Cow::Borrowed(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_line1_pragma() {
        let src = "// @exec: {\"yield_time_ms\": 5000}\nconst x = await sbx.list();";
        let out = inject_sbx_preamble(src);
        assert!(out.starts_with("// @exec: {\"yield_time_ms\": 5000}\nconst sbx = Object.freeze("));
        assert!(out.ends_with("const x = await sbx.list();"));
    }

    #[test]
    fn prepends_without_pragma() {
        let src = "text(await sbx.list());";
        let out = inject_sbx_preamble(src);
        assert!(out.starts_with("const sbx = Object.freeze("));
        assert!(out.ends_with("text(await sbx.list());"));
    }

    #[test]
    fn strip_round_trips_without_pragma() {
        let src = "// mekugi-chat:0123456789abcdef01234567\ntext(await sbx.list());";
        let wrapped = inject_sbx_preamble(src);
        assert_eq!(strip_sbx_preamble(&wrapped), src);
    }

    #[test]
    fn strip_round_trips_with_line1_pragma() {
        let src = "// @exec: {\"yield_time_ms\": 5000}\nconst x = await sbx.list();";
        let wrapped = inject_sbx_preamble(src);
        assert_eq!(strip_sbx_preamble(&wrapped), src);
    }

    #[test]
    fn strip_preserves_user_sbx_code() {
        let src = "const sbx = Object.freeze({ title: \"ok\" });\ntext(sbx.title);";
        assert_eq!(strip_sbx_preamble(src), src);
    }
}
