//! Devbox is only a transport for an already running Mekugi turn. The
//! selected project, tools, permissions, receipts and cells belong to it.
use codex_code_mode::ParsedExecSource;
use codex_code_mode::devbox::{Call, Reply};
use mekugi_transport::box_client::ExecOutcome;
use mekugi_transport::cells::{budget, with_limits};
use mekugi_transport::pb;
use mekugi_transport::routing::rewrite_cell_id_in_text;
use mekugi_transport::sbx::preamble::strip_sbx_preamble;
use tonic::Status;
use uuid::Uuid;

pub const CELL_PREFIX: &str = "turn-";

pub async fn exec(
    ticket: &str,
    source: ParsedExecSource,
    req: &pb::ExecStreamStart,
    max_yield_ms: u32,
) -> Result<ExecOutcome, Status> {
    let mut source = with_limits(
        source,
        Some(req.yield_time_ms),
        Some(req.max_output_tokens),
        max_yield_ms.into(),
    );
    // ExecStream injects sbx.* for delegated tools on standalone agents.
    if !req.extra_tools.is_empty() {
        source.code = strip_sbx_preamble(&source.code).into_owned();
    }
    let input = source.into_tool_input();
    cell(ticket, Call::Exec { input }).await
}

pub async fn wait(
    route: &str,
    req: &pb::WaitRequest,
    max_yield_ms: u32,
) -> Result<ExecOutcome, Status> {
    let (ticket, id) = route
        .split_once('-')
        .filter(|(_, id)| !id.is_empty())
        .ok_or_else(|| Status::invalid_argument("Invalid turn cell"))?;
    cell(
        ticket,
        Call::Wait {
            cell_id: id.into(),
            yield_time_ms: req.yield_time_ms.min(max_yield_ms).into(),
            max_tokens: Some(budget(Some(req.max_output_tokens))),
            terminate: req.terminate,
        },
    )
    .await
}

async fn cell(ticket: &str, call: Call) -> Result<ExecOutcome, Status> {
    let Reply {
        mut text,
        success,
        yielded,
    } = invoke(ticket, call).await?;
    // Keep wait routing stateless and separate from the native cell ID.
    let (cell_id, status) = match yielded {
        Some(raw) => {
            let id = format!("{CELL_PREFIX}{ticket}-{raw}");
            text = rewrite_cell_id_in_text(&text, &raw, &id);
            (id, "running")
        }
        None => (String::new(), "completed"),
    };
    Ok(ExecOutcome {
        box_name: String::new(),
        cell_id,
        status: status.into(),
        error_text: (!success).then(|| text.clone()),
        text,
        more_output: false,
        figures: vec![],
        messages: vec![],
    })
}

pub async fn schedule_wakeup(
    req: pb::ScheduleWakeupRequest,
) -> Result<pb::ScheduleWakeupResponse, Status> {
    let reply = invoke(
        &req.ticket,
        Call::ScheduleWakeup {
            at: req.at,
            reason: req.reason,
        },
    )
    .await?;
    if !reply.success {
        return Err(Status::failed_precondition(reply.text));
    }
    Ok(pb::ScheduleWakeupResponse { result: reply.text })
}

async fn invoke(ticket: &str, call: Call) -> Result<Reply, Status> {
    let ticket = Uuid::try_parse_ascii(ticket.as_bytes())
        .ok()
        .filter(|id| id.simple().to_string() == ticket)
        .ok_or_else(|| Status::invalid_argument("Invalid turn ticket"))?;
    call.invoke(ticket)
        .await
        .map_err(|err| Status::failed_precondition(format!("Mekugi turn unavailable: {err}")))
}
