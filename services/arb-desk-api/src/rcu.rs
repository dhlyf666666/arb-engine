use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::watch;

/// Zero-Lock Read-Copy-Update (RCU) shared JSON frame broadcaster for high-fanout Observation Desk WebSockets.
#[derive(Clone)]
pub struct RcuSnapshotBroadcaster {
    tx: Arc<watch::Sender<Arc<String>>>,
    rx: watch::Receiver<Arc<String>>,
    active_subscribers: Arc<AtomicUsize>,
}

pub struct RcuSubscription {
    pub rx: watch::Receiver<Arc<String>>,
    active_subscribers: Arc<AtomicUsize>,
}

impl Drop for RcuSubscription {
    fn drop(&mut self) {
        self.active_subscribers.fetch_sub(1, Ordering::Relaxed);
    }
}

impl RcuSnapshotBroadcaster {
    pub fn new() -> Self {
        let initial = Arc::new(String::new());
        let (tx, rx) = watch::channel(initial);
        Self {
            tx: Arc::new(tx),
            rx,
            active_subscribers: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// 发布预序列化快照帧；若与上一帧内容一致则跳过广播唤醒，消除无变化时的重复 WebSocket 推送。
    pub fn publish_frame(&self, json_frame: String) {
        if self.rx.borrow().as_str() == json_frame.as_str() {
            return;
        }
        let _ = self.tx.send(Arc::new(json_frame));
    }

    pub fn latest_cached_json(&self) -> Arc<String> {
        Arc::clone(&self.rx.borrow())
    }

    pub fn subscribe(&self) -> RcuSubscription {
        self.active_subscribers.fetch_add(1, Ordering::Relaxed);
        RcuSubscription {
            rx: self.rx.clone(),
            active_subscribers: Arc::clone(&self.active_subscribers),
        }
    }

    pub fn subscriber_count(&self) -> usize {
        self.active_subscribers.load(Ordering::Relaxed)
    }
}

impl Default for RcuSnapshotBroadcaster {
    fn default() -> Self {
        Self::new()
    }
}
