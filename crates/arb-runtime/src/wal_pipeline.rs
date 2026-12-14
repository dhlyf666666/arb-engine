use std::future::Future;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arb_types::{RcuBroadcasterSnapshot, WalWriterSnapshot};
use tokio::sync::{mpsc, watch};

/// 无锁写后（Write-Behind）异步微批落库管线的实时队列遥测计数器。
#[derive(Clone)]
pub struct AsyncWalTelemetry {
    capacity: usize,
    pending_depth: Arc<AtomicUsize>,
    enqueued_total: Arc<AtomicU64>,
    flushed_records_total: Arc<AtomicU64>,
    flushed_batches_total: Arc<AtomicU64>,
    dropped_overflow_total: Arc<AtomicU64>,
    last_batch_flush_us: Arc<AtomicU64>,
}

impl AsyncWalTelemetry {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            pending_depth: Arc::new(AtomicUsize::new(0)),
            enqueued_total: Arc::new(AtomicU64::new(0)),
            flushed_records_total: Arc::new(AtomicU64::new(0)),
            flushed_batches_total: Arc::new(AtomicU64::new(0)),
            dropped_overflow_total: Arc::new(AtomicU64::new(0)),
            last_batch_flush_us: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn snapshot(&self) -> WalWriterSnapshot {
        WalWriterSnapshot {
            queue_capacity: self.capacity,
            pending_queue_depth: self.pending_depth.load(Ordering::Relaxed),
            enqueued_records_total: self.enqueued_total.load(Ordering::Relaxed),
            flushed_records_total: self.flushed_records_total.load(Ordering::Relaxed),
            flushed_batches_total: self.flushed_batches_total.load(Ordering::Relaxed),
            dropped_overflow_total: self.dropped_overflow_total.load(Ordering::Relaxed),
            last_batch_flush_us: self.last_batch_flush_us.load(Ordering::Relaxed),
        }
    }
}

/// 异步微批写后管道：热路径仅执行 `< 100 ns` 有界内存入队，后台支持原生异步落库或阻塞线程落盘。
#[derive(Clone)]
pub struct AsyncBatchWriter<T: Send + 'static> {
    tx: mpsc::Sender<T>,
    telemetry: AsyncWalTelemetry,
}

impl<T: Send + 'static> AsyncBatchWriter<T> {
    /// 启动基于阻塞型回调（如本地 SQLite 事务）的异步微批刷盘协程。
    pub fn spawn<F>(
        capacity: usize,
        max_batch_size: usize,
        flush_interval_ms: u64,
        flush_fn: F,
    ) -> Self
    where
        F: Fn(Vec<T>) + Send + Sync + 'static,
    {
        let flush_arc = Arc::new(flush_fn);
        Self::spawn_async(capacity, max_batch_size, flush_interval_ms, move |batch| {
            let f = Arc::clone(&flush_arc);
            async move {
                let _ = tokio::task::spawn_blocking(move || f(batch)).await;
            }
        })
    }

    /// 启动原生全异步微批刷库协程（直驱单 Tokio Runtime 下的 `sqlx::PgPool`/`MySqlPool`，零 `block_in_place`、零多余线程切换）。
    pub fn spawn_async<F, Fut>(
        capacity: usize,
        max_batch_size: usize,
        flush_interval_ms: u64,
        flush_fn: F,
    ) -> Self
    where
        F: Fn(Vec<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let cap = capacity.max(256);
        let batch_sz = max_batch_size.max(8);
        let (tx, mut rx) = mpsc::channel::<T>(cap);
        let telemetry = AsyncWalTelemetry::new(cap);
        let tel_bg = telemetry.clone();
        let flush_fn = Arc::new(flush_fn);

        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let mut ticker =
                    tokio::time::interval(Duration::from_millis(flush_interval_ms.max(15)));
                let mut buffer: Vec<T> = Vec::with_capacity(batch_sz);

                loop {
                    tokio::select! {
                        maybe_item = rx.recv() => {
                            match maybe_item {
                                Some(item) => {
                                    buffer.push(item);
                                    while buffer.len() < batch_sz {
                                        match rx.try_recv() {
                                            Ok(next) => buffer.push(next),
                                            Err(_) => break,
                                        }
                                    }
                                    if buffer.len() >= batch_sz {
                                        Self::flush_async_buffer(&mut buffer, &tel_bg, &flush_fn).await;
                                    }
                                }
                                None => {
                                    if !buffer.is_empty() {
                                        Self::flush_async_buffer(&mut buffer, &tel_bg, &flush_fn).await;
                                    }
                                    break;
                                }
                            }
                        }
                        _ = ticker.tick() => {
                            if !buffer.is_empty() {
                                Self::flush_async_buffer(&mut buffer, &tel_bg, &flush_fn).await;
                            }
                        }
                    }
                }
            });
        }

        Self { tx, telemetry }
    }

    async fn flush_async_buffer<F, Fut>(
        buffer: &mut Vec<T>,
        tel: &AsyncWalTelemetry,
        flush_fn: &Arc<F>,
    ) where
        F: Fn(Vec<T>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let count = buffer.len();
        if count == 0 {
            return;
        }
        let batch = std::mem::replace(buffer, Vec::with_capacity(count));
        let started = Instant::now();
        flush_fn(batch).await;
        let elapsed_us = started.elapsed().as_micros() as u64;
        tel.pending_depth
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                Some(cur.saturating_sub(count))
            })
            .ok();
        tel.flushed_records_total
            .fetch_add(count as u64, Ordering::Relaxed);
        tel.flushed_batches_total.fetch_add(1, Ordering::Relaxed);
        tel.last_batch_flush_us.store(elapsed_us, Ordering::Relaxed);
    }

    /// 热路径非阻塞入队（`< 100 ns`），绝不等待磁盘或网络 I/O。
    pub fn try_enqueue(&self, item: T) -> Result<(), T> {
        self.telemetry
            .enqueued_total
            .fetch_add(1, Ordering::Relaxed);
        match self.tx.try_send(item) {
            Ok(()) => {
                self.telemetry.pending_depth.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(mpsc::error::TrySendError::Full(item))
            | Err(mpsc::error::TrySendError::Closed(item)) => {
                self.telemetry
                    .dropped_overflow_total
                    .fetch_add(1, Ordering::Relaxed);
                Err(item)
            }
        }
    }

    pub fn telemetry(&self) -> &AsyncWalTelemetry {
        &self.telemetry
    }
}

/// RCU 预序列化快照零锁扇出广播器：所有 WebSocket 订阅者共享同一份 `Arc<String>`，无活跃订阅时支持零序列化休眠。
#[derive(Clone)]
pub struct RcuSnapshotBroadcaster {
    tx: Arc<watch::Sender<Arc<String>>>,
    rx: watch::Receiver<Arc<String>>,
    active_subscribers: Arc<AtomicUsize>,
    frames_published: Arc<AtomicU64>,
    last_payload_bytes: Arc<AtomicUsize>,
    serialized_books_cap: usize,
    total_books_in_store: Arc<AtomicUsize>,
}

impl Default for RcuSnapshotBroadcaster {
    fn default() -> Self {
        Self::new(48)
    }
}

impl RcuSnapshotBroadcaster {
    pub fn new(serialized_books_cap: usize) -> Self {
        let initial = Arc::new(String::new());
        let (tx, rx) = watch::channel(initial);
        Self {
            tx: Arc::new(tx),
            rx,
            active_subscribers: Arc::new(AtomicUsize::new(0)),
            frames_published: Arc::new(AtomicU64::new(0)),
            last_payload_bytes: Arc::new(AtomicUsize::new(0)),
            serialized_books_cap: serialized_books_cap.max(16),
            total_books_in_store: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn serialized_books_cap(&self) -> usize {
        self.serialized_books_cap
    }

    /// 发布预序列化快照帧；若帧内容与上一帧完全一致则跳过广播唤醒，避免无状态变更时的冗余流量。
    pub fn publish_frame(&self, json_frame: String, total_books_count: usize) {
        let bytes = json_frame.len();
        self.last_payload_bytes.store(bytes, Ordering::Relaxed);
        self.total_books_in_store
            .store(total_books_count, Ordering::Relaxed);
        if self.rx.borrow().as_str() == json_frame.as_str() {
            return;
        }
        self.frames_published.fetch_add(1, Ordering::Relaxed);
        let _ = self.tx.send(Arc::new(json_frame));
    }

    /// 返回当前活跃的订阅客户端数量（含浏览器 WebSocket 与观测端常驻增量流），用于零订阅时休眠全量 JSON 序列化。
    pub fn subscriber_count(&self) -> usize {
        self.active_subscribers.load(Ordering::Relaxed)
    }

    pub fn latest_cached_json(&self) -> Arc<String> {
        Arc::clone(&self.rx.borrow())
    }

    pub fn subscribe(&self) -> RcuSubscriberGuard {
        self.active_subscribers.fetch_add(1, Ordering::Relaxed);
        RcuSubscriberGuard {
            rx: self.rx.clone(),
            counter: Arc::clone(&self.active_subscribers),
        }
    }

    pub fn snapshot(&self) -> RcuBroadcasterSnapshot {
        RcuBroadcasterSnapshot {
            active_ws_subscribers: self.active_subscribers.load(Ordering::Relaxed),
            frames_published_total: self.frames_published.load(Ordering::Relaxed),
            last_payload_bytes: self.last_payload_bytes.load(Ordering::Relaxed),
            serialized_books_capped_at: self.serialized_books_cap,
            total_books_in_store: self.total_books_in_store.load(Ordering::Relaxed),
        }
    }
}

pub struct RcuSubscriberGuard {
    pub rx: watch::Receiver<Arc<String>>,
    counter: Arc<AtomicUsize>,
}

impl Drop for RcuSubscriberGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Relaxed);
    }
}
