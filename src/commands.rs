//! Per-session bounded waiting queue with a process-wide execution limit.
//! Started commands own their permits and finish even when a session closes;
//! dropping the queue discards commands that have not started.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::Instant;

use serde_json::{json, Value};
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use tokio_tungstenite::tungstenite::Message;

use crate::singbox::Manager;

pub const MAX_RUNNING: usize = 4;
const MAX_PENDING: usize = 16;

const START_BUDGET: Duration = Duration::from_secs(35);

#[derive(serde::Deserialize)]
pub struct Request {
    pub id: String,
    pub action: String,
    #[serde(default)]
    pub params: Value,
}

struct QueuedCommand {
    request: Request,
    deadline: Instant,
    message_limit: usize,
}

pub fn error(id: &Value, code: &str, message: &str) -> Value {
    json!({"type": "command_result", "id": id, "ok": false,
        "error": {"code": code, "message": message}})
}

pub struct CommandQueue {
    pending: VecDeque<QueuedCommand>,
    slots: Arc<Semaphore>,
    manager: Manager,
    results: mpsc::Sender<Message>,
}

impl CommandQueue {
    pub fn new(slots: Arc<Semaphore>, manager: Manager, results: mpsc::Sender<Message>) -> Self {
        Self { pending: VecDeque::new(), slots, manager, results }
    }

    /// Admission happens before spawning, so waiting commands cannot turn into
    /// unbounded tasks retaining full configuration payloads.
    pub fn submit(&mut self, request: Value, message_limit: usize) -> Result<(), Value> {
        let Some(id) =
            request.get("id").filter(|id| id.as_str().is_some_and(|s| !s.is_empty() && s.len() <= 128))
        else {
            return Ok(());
        };
        let id = id.clone();
        let budget = match request.get("start_before_ms") {
            None => START_BUDGET,
            Some(value) => {
                let Some(deadline) = value.as_u64() else {
                    return Err(error(&id, "INVALID_PARAMS", "start_before_ms must be an unsigned integer"));
                };
                let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
                Duration::from_millis(deadline).saturating_sub(now).min(START_BUDGET)
            }
        };
        if budget.is_zero() {
            return Err(error(&id, "COMMAND_EXPIRED", crate::singbox::COMMAND_EXPIRED));
        }
        if self.pending.len() >= MAX_PENDING {
            return Err(error(&id, "BUSY", "command queue is full"));
        }
        let request = match serde_json::from_value::<Request>(request) {
            Ok(request) => request,
            Err(_) => return Err(error(&id, "INVALID_PARAMS", "command action must be a string")),
        };
        let command = QueuedCommand { request, deadline: Instant::now() + budget, message_limit };
        if self.pending.is_empty() {
            if let Ok(permit) = self.slots.clone().try_acquire_owned() {
                self.start(command, permit);
                return Ok(());
            }
        }
        self.pending.push_back(command);
        Ok(())
    }

    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Cancellation while waiting for a permit leaves the queue untouched.
    pub async fn start_next(&mut self) {
        let permit = self.slots.clone().acquire_owned().await.expect("command slots are never closed");
        if let Some(command) = self.pending.pop_front() {
            self.start(command, permit);
        }
    }

    fn start(&self, command: QueuedCommand, permit: OwnedSemaphorePermit) {
        let manager = self.manager.clone().with_deadline(command.deadline);
        let results = self.results.clone();
        tokio::spawn(async move {
            let id = json!(&command.request.id);
            let response = crate::command_result(&manager, &command.request).await.to_string();
            let response = if response.len() <= command.message_limit {
                response
            } else {
                error(&id, "RESPONSE_TOO_LARGE", "command result exceeds the Hub message limit").to_string()
            };
            // Hold the slot through delivery, bounding completed responses too.
            // A disconnected session drops the receiver, so delivery cannot
            // strand a permit after a configuration transaction finishes.
            let _ = results.send(Message::Text(response.into())).await;
            drop(permit);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn queued_commands_expire_before_execution() {
        let slots = Arc::new(Semaphore::new(1));
        let held = slots.clone().acquire_owned().await.unwrap();
        let (tx, mut rx) = mpsc::channel(1);
        let mut queue = CommandQueue::new(slots, Manager::default(), tx);
        queue.submit(json!({"id": "old", "action": "singbox.restart"}), 65536).unwrap();
        tokio::time::advance(START_BUDGET).await;
        drop(held);
        queue.start_next().await;
        let Message::Text(text) = rx.recv().await.unwrap() else { panic!("expected command result") };
        let result: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(result["id"], "old");
        assert_eq!(result["error"]["code"], "COMMAND_EXPIRED");
    }

    #[tokio::test]
    async fn admission_is_bounded_and_disconnect_discards_the_waiting_queue() {
        let slots = Arc::new(Semaphore::new(MAX_RUNNING));
        let (tx, mut rx) = mpsc::channel(1);
        let mut queue = CommandQueue::new(slots.clone(), Manager::default(), tx);
        for id in 0..MAX_RUNNING {
            queue.submit(json!({"id": id.to_string(), "action": "unknown"}), 65536).unwrap();
        }
        assert_eq!(slots.available_permits(), 0);
        for id in 0..MAX_PENDING {
            queue.submit(json!({"id": (id + 10).to_string(), "action": "unknown"}), 65536).unwrap();
        }
        let busy = queue.submit(json!({"id": "overflow"}), 65536).unwrap_err();
        assert_eq!(busy["id"], "overflow");
        assert_eq!(busy["error"]["code"], "BUSY");
        assert_eq!(queue.pending.len(), MAX_PENDING);

        // Fill the result channel: even completed responses keep the process
        // within four active tasks until the session receiver is dropped.
        tokio::task::yield_now().await;
        assert!(slots.available_permits() <= 1);
        drop(queue);
        let mut seen = Vec::new();
        while let Some(Message::Text(text)) = rx.recv().await {
            seen.push(
                serde_json::from_str::<Value>(&text).unwrap()["id"].as_str().unwrap().parse::<u64>().unwrap(),
            );
        }
        seen.sort_unstable();
        assert_eq!(seen, [0, 1, 2, 3], "queued commands must never start after disconnect");
        assert_eq!(slots.available_permits(), MAX_RUNNING);
    }

    #[tokio::test]
    async fn queued_commands_start_in_order_and_slots_are_shared_between_sessions() {
        let slots = Arc::new(Semaphore::new(MAX_RUNNING));
        let held = slots.clone().acquire_many_owned(MAX_RUNNING as u32).await.unwrap();
        let (tx, mut rx) = mpsc::channel(4);
        let mut queue = CommandQueue::new(slots.clone(), Manager::default(), tx.clone());
        queue.submit(json!({"id": "1", "action": "unknown"}), 65536).unwrap();
        queue.submit(json!({"id": "2", "action": "unknown"}), 65536).unwrap();
        assert!(tokio::time::timeout(std::time::Duration::from_millis(10), queue.start_next())
            .await
            .is_err());
        assert_eq!(queue.pending.len(), 2, "cancelled permit wait must not consume a command");
        let mut next_session = CommandQueue::new(slots.clone(), Manager::default(), tx);
        next_session.submit(json!({"id": "3", "action": "unknown"}), 65536).unwrap();
        assert!(next_session.has_pending(), "reconnect cannot bypass running old commands");
        drop(held);
        queue.start_next().await;
        let Message::Text(text) = rx.recv().await.unwrap() else { panic!("expected command result") };
        assert_eq!(serde_json::from_str::<Value>(&text).unwrap()["id"], "1");
        queue.start_next().await;
        let Message::Text(text) = rx.recv().await.unwrap() else { panic!("expected command result") };
        assert_eq!(serde_json::from_str::<Value>(&text).unwrap()["id"], "2");
    }
}
