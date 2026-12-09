//! Bounded inventory polling, independent of proxy configuration and install intent.
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::mpsc;

use crate::singbox::Manager;

const INTERVAL: Duration = Duration::from_secs(30);
pub struct Worker {
    rx: mpsc::Receiver<Value>,
    task: tokio::task::JoinHandle<()>,
}
impl Worker {
    pub fn new(manager: Manager) -> Self {
        let (tx, rx) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            let mut tick = tokio::time::interval(INTERVAL);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                let reading = tokio::time::timeout(Duration::from_secs(8), manager.observation())
                    .await
                    .unwrap_or_else(|_| json!({"error":"component inventory timed out"}));
                let value = json!({"singbox": reading});
                if tx.send(value).await.is_err() {
                    break;
                }
            }
        });
        Self { rx, task }
    }
    pub async fn recv(&mut self) -> Option<Value> {
        self.rx.recv().await
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.task.abort()
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn inventory_worker_is_cancelled_on_session_drop() {
        let worker = Worker::new(Manager::default());
        let handle = worker.task.abort_handle();
        drop(worker);
        tokio::task::yield_now().await;
        assert!(handle.is_finished());
    }
}
