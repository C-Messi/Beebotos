//! 消息列表组件

use leptos::prelude::*;

use crate::webchat::{ChatMessage, ReactTraceEvent};

/// 消息列表组件
#[component]
pub fn MessageList(
    messages: Signal<Vec<ChatMessage>>,
    #[prop(optional)] react_traces: Option<Signal<Vec<ReactTraceEvent>>>,
    #[prop(optional)] streaming_content: Option<String>,
    #[prop(optional)] is_streaming: Option<bool>,
) -> impl IntoView {
    let is_streaming = is_streaming.unwrap_or(false);
    let react_traces = react_traces.unwrap_or_else(|| Signal::derive(Vec::new));
    let list_ref = NodeRef::<leptos::html::Div>::new();
    let bottom_ref = NodeRef::<leptos::html::Div>::new();

    Effect::new(move |_| {
        let _ = messages.get().len();
        let _ = react_traces.get().len();
        let _ = is_streaming;
        if let Some(bottom) = bottom_ref.get() {
            bottom.scroll_into_view();
        } else if let Some(list) = list_ref.get() {
            list.set_scroll_top(list.scroll_height());
        }
    });

    view! {
        <div class="message-list" node_ref=list_ref>
            <For
                each=move || messages.get()
                key=|msg| msg.id.clone()
                children=move |message| {
                    view! {
                        <MessageItem message=message />
                    }
                }
            />

            {if is_streaming {
                view! {
                    <StreamingMessage content=streaming_content.unwrap_or_default() />
                }.into_any()
            } else {
                view! { <div /> }.into_any()
            }}

            <div class="message-list-bottom" node_ref=bottom_ref />
        </div>
    }
}

/// 消息项组件
#[component]
fn MessageItem(message: ChatMessage) -> impl IntoView {
    let is_user = matches!(message.role, crate::webchat::MessageRole::User);
    let is_tool_call = message.metadata.kind.as_deref() == Some("tool_call");
    let class = if is_tool_call {
        "message tool-call"
    } else if is_user {
        "message user"
    } else {
        "message assistant"
    };
    let tool_name = message
        .metadata
        .tool_name
        .clone()
        .unwrap_or_else(|| "tool".to_string());
    let tool_args = tool_call_arguments(&message.content);
    let message_content = message.content.clone();

    view! {
        <div class=class>
            <div class="message-content">
                {if is_tool_call {
                    view! {
                        <div class="tool-call-content">
                            <div class="tool-call-title">
                                <span class="tool-call-badge">"tool"</span>
                                <span>{tool_name}</span>
                            </div>
                            <pre class="tool-call-args">{tool_args}</pre>
                        </div>
                    }.into_any()
                } else {
                    view! { <span>{message_content}</span> }.into_any()
                }}
            </div>
            <div class="message-meta">
                <span class="message-time">{format_timestamp(&message.timestamp)}</span>
                {if let Some(usage) = &message.token_usage {
                    view! {
                        <span class="token-usage">{usage.format()}</span>
                    }.into_any()
                } else {
                    view! { <div /> }.into_any()
                }}
            </div>
        </div>
    }
}

fn tool_call_arguments(content: &str) -> String {
    content
        .split_once('\n')
        .map(|(_, args)| args.trim().to_string())
        .unwrap_or_default()
}

/// 流式消息组件
#[component]
fn StreamingMessage(content: String) -> impl IntoView {
    view! {
        <div class="message assistant streaming">
            <div class="message-content">
                {content}
            </div>
            <div class="streaming-indicator">
                <span class="cursor">"▋"</span>
            </div>
        </div>
    }
}

fn format_timestamp(timestamp: &str) -> String {
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(timestamp) {
        let local = dt.with_timezone(&chrono::Local);
        local.format("%H:%M").to_string()
    } else {
        timestamp.to_string()
    }
}
