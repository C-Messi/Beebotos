use std::sync::Arc;

use async_trait::async_trait;
use gateway::websocket::WebSocketManager;
use serde_json::json;

pub struct WebSocketReActTraceSink {
    ws_manager: Arc<WebSocketManager>,
    channel: String,
}

impl WebSocketReActTraceSink {
    pub fn new(ws_manager: Arc<WebSocketManager>) -> Self {
        Self {
            ws_manager,
            channel: "webchat".to_string(),
        }
    }
}

#[async_trait]
impl beebotos_agents::ReActTraceSink for WebSocketReActTraceSink {
    async fn emit(
        &self,
        event: beebotos_agents::ReActTraceEvent,
    ) -> Result<(), beebotos_agents::AgentError> {
        crate::services::cron_response::record_trace(&event).await;

        let payload = json!({
            "type": "react_trace",
            "session_id": event.session_id,
            "event": event,
        });

        self.ws_manager
            .broadcast_to_channel(&self.channel, payload)
            .await
            .map_err(|e| {
                beebotos_agents::AgentError::Execution(format!(
                    "Failed to broadcast ReAct trace: {}",
                    e
                ))
            })
    }
}
