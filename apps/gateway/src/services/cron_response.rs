//! Response bridge for cron-triggered Agent executions.
//!
//! The message processor runs Agent work in the background. Cron jobs need a
//! small rendezvous point so execution history can store the Agent's ReAct
//! trace and final response instead of only "dispatched".

use std::collections::HashMap;

use beebotos_agents::{ReActTraceEvent, ReActTracePhase};
use once_cell::sync::Lazy;
use tokio::sync::{oneshot, Mutex};

static CRON_RESPONSE_WAITERS: Lazy<Mutex<HashMap<String, oneshot::Sender<String>>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));
static CRON_TRACE_COLLECTORS: Lazy<Mutex<HashMap<String, CronTraceCollector>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));
static CRON_SESSION_RESPONSES: Lazy<Mutex<HashMap<String, Vec<String>>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));

#[derive(Debug, Default)]
struct CronTraceCollector {
    session_id: Option<String>,
    events: Vec<ReActTraceEvent>,
}

pub async fn register_waiter(id: String) -> oneshot::Receiver<String> {
    let (tx, rx) = oneshot::channel();
    CRON_RESPONSE_WAITERS.lock().await.insert(id.clone(), tx);
    CRON_TRACE_COLLECTORS
        .lock()
        .await
        .insert(id, CronTraceCollector::default());
    rx
}

pub async fn bind_session(id: &str, session_id: &str) {
    {
        let mut collectors = CRON_TRACE_COLLECTORS.lock().await;
        if let Some(collector) = collectors.get_mut(id) {
            collector.session_id = Some(session_id.to_string());
        }
    }

    let mut sessions = CRON_SESSION_RESPONSES.lock().await;
    let ids = sessions.entry(session_id.to_string()).or_default();
    if !ids.iter().any(|existing| existing == id) {
        ids.push(id.to_string());
    }
}

pub async fn record_trace(event: &ReActTraceEvent) {
    let response_ids = {
        let sessions = CRON_SESSION_RESPONSES.lock().await;
        sessions.get(&event.session_id).cloned().unwrap_or_default()
    };

    if response_ids.is_empty() {
        return;
    }

    let mut collectors = CRON_TRACE_COLLECTORS.lock().await;
    for response_id in response_ids {
        if let Some(collector) = collectors.get_mut(&response_id) {
            collector.events.push(event.clone());
        }
    }
}

pub async fn complete(id: &str, response: String) -> bool {
    let tx = CRON_RESPONSE_WAITERS.lock().await.remove(id);
    let output = finish_output(id, response).await;
    if let Some(tx) = tx {
        tx.send(output).is_ok()
    } else {
        false
    }
}

pub async fn cancel(id: &str) {
    CRON_RESPONSE_WAITERS.lock().await.remove(id);
    cleanup_collector(id).await;
}

async fn finish_output(id: &str, response: String) -> String {
    let collector = cleanup_collector(id).await;
    let Some(collector) = collector else {
        return response;
    };

    if collector.events.is_empty() {
        return response;
    }

    render_trace_output(&collector.events, &response)
}

async fn cleanup_collector(id: &str) -> Option<CronTraceCollector> {
    let collector = CRON_TRACE_COLLECTORS.lock().await.remove(id);
    if let Some(session_id) = collector.as_ref().and_then(|c| c.session_id.as_ref()) {
        let mut sessions = CRON_SESSION_RESPONSES.lock().await;
        if let Some(ids) = sessions.get_mut(session_id) {
            ids.retain(|existing| existing != id);
            if ids.is_empty() {
                sessions.remove(session_id);
            }
        }
    }
    collector
}

fn render_trace_output(events: &[ReActTraceEvent], final_response: &str) -> String {
    let mut output = String::from("## ReAct Trace\n\n");

    for event in events {
        output.push_str(&format!(
            "- {} round {}/{}: {}",
            event.timestamp.to_rfc3339(),
            event.round,
            event.max_rounds,
            phase_label(event.phase)
        ));
        if let Some(tool_name) = &event.tool_name {
            output.push_str(&format!(" `{}`", tool_name));
        }
        if event.is_error {
            output.push_str(" (recoverable error)");
        }
        output.push('\n');

        if let Some(arguments) = &event.arguments_preview {
            output.push_str(&format!("  args: {}\n", arguments));
        }
        if let Some(content) = &event.content_preview {
            output.push_str(&format!("  output: {}\n", content));
        }
    }

    output.push_str("\n## Final Response\n\n");
    output.push_str(final_response);
    output
}

fn phase_label(phase: ReActTracePhase) -> &'static str {
    match phase {
        ReActTracePhase::LoopStarted => "loop_started",
        ReActTracePhase::AssistantToolCall => "assistant_tool_call",
        ReActTracePhase::ToolStarted => "tool_started",
        ReActTracePhase::ToolResult => "tool_result",
        ReActTracePhase::ToolError => "tool_error",
        ReActTracePhase::FinalAnswer => "final_answer",
        ReActTracePhase::LoopLimitReached => "loop_limit_reached",
    }
}
