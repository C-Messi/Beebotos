//! Response bridge for cron-triggered Agent executions.
//!
//! The message processor runs Agent work in the background. Cron jobs need a
//! small rendezvous point so execution history can store the Agent's final
//! response instead of only "dispatched".

use std::collections::HashMap;

use once_cell::sync::Lazy;
use tokio::sync::{oneshot, Mutex};

static CRON_RESPONSE_WAITERS: Lazy<Mutex<HashMap<String, oneshot::Sender<String>>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));

pub async fn register_waiter(id: String) -> oneshot::Receiver<String> {
    let (tx, rx) = oneshot::channel();
    CRON_RESPONSE_WAITERS.lock().await.insert(id, tx);
    rx
}

pub async fn complete(id: &str, response: String) -> bool {
    let tx = CRON_RESPONSE_WAITERS.lock().await.remove(id);
    if let Some(tx) = tx {
        tx.send(response).is_ok()
    } else {
        false
    }
}

pub async fn cancel(id: &str) {
    CRON_RESPONSE_WAITERS.lock().await.remove(id);
}
