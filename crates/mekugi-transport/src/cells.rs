//! Devbox and sandbox adapters share the native Code Mode session and callbacks.
use std::sync::{Arc, Mutex};

use codex_code_mode::{
    self as cm, CellId, CodeModeNestedToolCall, CodeModeSessionDelegate, CodeModeSessionProvider,
    CodeModeToolKind, CodeModeToolResult, FunctionCallOutputContentItem as Content, McpSession,
    REQUEST_USER_INPUT_ASYNC_TOOL_NAME as ASK, RuntimeResponse,
    SEND_MESSAGE_TO_USER_ASYNC_TOOL_NAME as MESSAGE, ToolDefinition, WaitOutcome,
};
use codex_protocol::ToolName;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::box_client::ExecOutcome;

pub const MAX_CELL_YIELD_TIME_MS: u32 = 45_000;

pub fn tool(
    name: &str,
    description: &str,
    schema: Option<Value>,
    pauses_cell_deadline: bool,
) -> ToolDefinition {
    ToolDefinition {
        name: name.into(),
        tool_name: ToolName::plain(name),
        description: description.into(),
        kind: if schema.is_some() {
            CodeModeToolKind::Function
        } else {
            CodeModeToolKind::Freeform
        },
        input_schema: schema,
        input_schema_max_bytes: None,
        output_schema: None,
        signature: None,
        pauses_cell_deadline,
    }
}

/// Box-specific callbacks live as long as their cell, including across yields.
#[async_trait::async_trait]
pub trait BoxTools: Send + Sync {
    async fn invoke(&self, call: CodeModeNestedToolCall) -> Result<Value, String>;
}

#[derive(Default)]
struct Messages {
    bytes: usize,
    events: Vec<String>,
}

struct Delegate {
    tools: Box<dyn BoxTools>,
    messages: Mutex<Messages>,
}

impl Delegate {
    fn record(&self, name: &str, mut args: Value) -> Result<Value, String> {
        let ticket = args.as_object_mut().and_then(|o| o.remove("ticket"));
        if let Some(t) = &ticket {
            let (chat, turn) = t
                .as_str()
                .and_then(|s| s.split_once(':'))
                .unwrap_or_default();
            if chat.len() != 24
                || turn.len() != 32
                || !chat
                    .bytes()
                    .chain(turn.bytes())
                    .all(|b| b.is_ascii_hexdigit())
            {
                return Err("Invalid Mekugi turn ticket".into());
            }
        }
        let mut item = json!({"type":"agentMessage","id":Uuid::new_v4().simple().to_string(),"delivery":"async","text":""});
        let result = if name == ASK {
            let questions = cm::async_questions(args)?;
            let ids = json!({"ids":questions.iter().map(|q|&q.id).collect::<Vec<_>>()});
            item["questions"] = json!(questions);
            ids
        } else {
            item["text"] = json!(cm::async_message(args)?);
            json!({"accepted":true})
        };
        let event = json!({"ticket":ticket,"item":item}).to_string();
        let mut messages = self.messages.lock().unwrap();
        if messages.bytes + event.len() > 1024 * 1024 || messages.events.len() >= 256 {
            return Err("cell receipt full".into());
        }
        messages.bytes += event.len();
        messages.events.push(event);
        Ok(result)
    }
}

impl CodeModeSessionDelegate for Delegate {
    fn invoke_tool<'a>(
        &'a self,
        call: CodeModeNestedToolCall,
        cancel: CancellationToken,
    ) -> cm::ToolInvocationFuture<'a> {
        Box::pin(async move {
            let result = match call.tool_name.name.as_str() {
                name @ (ASK | MESSAGE) => self.record(name, call.input.unwrap_or(Value::Null)),
                _ => tokio::select! {
                    _ = cancel.cancelled() => Err("Tool cancelled".into()),
                    res = self.tools.invoke(call) => res,
                },
            };
            result.map(CodeModeToolResult::Json)
        })
    }

    fn notify<'a>(
        &'a self,
        _: String,
        _: CellId,
        _: String,
        _: CancellationToken,
    ) -> cm::NotificationFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn cell_closed(&self, _: &CellId) {}
}

pub struct Cells {
    pub id: String,
    session: McpSession<Delegate>,
    max_yield_ms: u64,
}

impl Cells {
    pub async fn open(
        provider: &dyn CodeModeSessionProvider,
        max_yield_ms: u32,
    ) -> Result<Self, String> {
        let session = McpSession::open(provider).await?;
        Ok(Self {
            id: Uuid::new_v4().to_string(),
            session,
            max_yield_ms: max_yield_ms.into(),
        })
    }

    pub fn active_count(&self) -> u32 {
        self.session.active_count() as u32
    }

    pub async fn close(&self) {
        let _ = self.session.shutdown().await;
    }

    pub async fn exec(
        &self,
        box_name: &str,
        code: &str,
        yield_ms: Option<u32>,
        tokens: Option<u32>,
        mut enabled_tools: Vec<ToolDefinition>,
        tools: Box<dyn BoxTools>,
    ) -> Result<ExecOutcome, String> {
        let parsed = cm::parse_exec_source(code)?;
        for (name, description, field, schema) in [
            (
                ASK,
                "Ask questions mid-turn. Returns {ids:[...]}.",
                "questions",
                json!({"type":"array","minItems":1,"items":{"type":"object"}}),
            ),
            (
                MESSAGE,
                "Message the user mid-turn.",
                "message",
                json!({"type":"string"}),
            ),
        ] {
            let input = json!({
                "type":"object",
                "required":[field],
                "properties":{(field):schema,"ticket":{"type":"string"}}
            });
            enabled_tools.push(tool(name, description, Some(input), false));
        }
        let request = cm::ExecuteRequest {
            tool_call_id: format!("call-{}", Uuid::new_v4().simple()),
            enabled_tools,
            source: parsed.code,
            yield_time_ms: Some(
                parsed
                    .yield_time_ms
                    .or(yield_ms.map(u64::from))
                    .unwrap_or(cm::DEFAULT_EXEC_YIELD_TIME_MS)
                    .min(self.max_yield_ms),
            ),
            max_output_tokens: Some(
                parsed
                    .max_output_tokens
                    .unwrap_or_else(|| budget(tokens))
                    .max(100),
            ),
        };
        let delegate = Arc::new(Delegate {
            tools,
            messages: Mutex::default(),
        });
        let response = self.session.execute(request, delegate.clone()).await?;
        Ok(Self::finish(
            box_name,
            WaitOutcome::LiveCell(response),
            Some(delegate),
        ))
    }

    pub async fn wait(
        &self,
        box_name: &str,
        id: &str,
        yield_ms: Option<u32>,
        tokens: Option<u32>,
        terminate: bool,
    ) -> Result<ExecOutcome, String> {
        let cell_id = CellId::new(id.to_owned());
        let max_output_tokens = Some(budget(tokens));
        let request = cm::WaitRequest {
            cell_id,
            max_output_tokens,
            yield_time_ms: yield_ms
                .map(u64::from)
                .unwrap_or(cm::DEFAULT_WAIT_YIELD_TIME_MS)
                .min(self.max_yield_ms),
        };
        let (outcome, delegate) = self.session.observe(request, terminate).await?;
        Ok(Self::finish(box_name, outcome, delegate))
    }

    fn finish(
        box_name: &str,
        outcome: WaitOutcome,
        delegate: Option<Arc<Delegate>>,
    ) -> ExecOutcome {
        let missing = matches!(outcome, WaitOutcome::MissingCell(_));
        let response = RuntimeResponse::from(outcome);
        let elapsed = response
            .code_mode_host_duration()
            .unwrap_or_default()
            .as_secs_f64();
        let (id, status, header, content, error_text) = match response {
            RuntimeResponse::Yielded {
                cell_id: id,
                content_items,
                ..
            } => (
                id.clone(),
                "yielded",
                format!("Script running with cell ID {id}"),
                content_items,
                None,
            ),
            RuntimeResponse::Terminated {
                cell_id: id,
                content_items,
                ..
            } => (
                id.clone(),
                "terminated",
                format!("Script terminated (cell ID {id})"),
                content_items,
                None,
            ),
            RuntimeResponse::Result {
                cell_id: id,
                content_items,
                error_text,
                ..
            } => (
                id,
                "completed",
                if let Some(err) = &error_text {
                    format!("Script failed:\n{err}")
                } else {
                    "Script completed".into()
                },
                content_items,
                error_text,
            ),
        };
        let mut text = if missing {
            format!("Cell {id} is not running or has already finished.")
        } else {
            format!("Wall time: {elapsed:.4} seconds\n{header}")
        };
        let mut figures = vec![];
        let mut parts = vec![];
        for item in content {
            match item {
                Content::InputText { text } => parts.push(text),
                Content::InputImage { image_url, .. } => {
                    parts.push(format!("[image: {image_url:.64}...]"))
                }
                Content::InputAudio { audio_url } => {
                    parts.push(format!("[audio: {audio_url:.64}...]"))
                }
                Content::InputFigure { json } => figures.push(json),
            }
        }
        if !parts.is_empty() {
            text.push_str("\nOutput:\n");
            text.push_str(&parts.join("\n"));
        }
        let messages = delegate
            .map(|d| std::mem::take(&mut *d.messages.lock().unwrap()).events)
            .unwrap_or_default();
        ExecOutcome {
            box_name: box_name.into(),
            cell_id: id.to_string(),
            status: if missing { "missing" } else { status }.into(),
            text,
            error_text,
            figures,
            messages,
            more_output: false,
        }
    }
}

fn budget(tokens: Option<u32>) -> usize {
    tokens
        .filter(|&n| n > 0)
        .map(|n| n as usize)
        .unwrap_or(cm::DEFAULT_MAX_OUTPUT_TOKENS_PER_EXEC_CALL)
        .max(100)
}
