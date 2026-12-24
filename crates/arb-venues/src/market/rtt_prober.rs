use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use reqwest::Client;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::types::{ExchangeId, VenueLatencyProbe};

const PROBE_INTERVAL_SECS: u64 = 20;
const PROBE_HTTP_TIMEOUT_MS: u64 = 1_800;
const PROBE_POOL_IDLE_SECS: u64 = 90;
/// 交易所数量常量（与 `ExchangeId::ALL` 顺序一一对应）。
const VENUE_COUNT: usize = 6;
/// 未初始化时的保守默认往返延迟（毫秒）。
const DEFAULT_FALLBACK_RTT_MS: u64 = 40;
/// 单次延迟观测的最大合理夹紧上限（毫秒）。
const MAX_CLAMPED_RTT_MS: u64 = 5_000;

const EXCHANGE_TIME_ENDPOINTS: [(ExchangeId, &str); 6] = [
    (
        ExchangeId::Binance,
        "https://fapi.binance.com/fapi/v1/time",
    ),
    (ExchangeId::Okx, "https://www.okx.com/api/v5/public/time"),
    (ExchangeId::Bybit, "https://api.bybit.com/v5/market/time"),
    (ExchangeId::Astralx, "https://www.astralx.com/openapi/time"),
    (
        ExchangeId::Hotcoin,
        "https://api.hotcoinfin.com/v1/common/timestamp",
    ),
    (
        ExchangeId::Hyperliquid,
        "https://api.hyperliquid.xyz/info",
    ),
];

/// 基于持久化 Keep-Alive TLS 连接池与实盘订单回执反馈的无锁交易所实时延迟探测器。
#[derive(Clone)]
pub struct ExchangeRttProber {
    latest: Arc<RwLock<Vec<VenueLatencyProbe>>>,
    atomic_rtt_ms: Arc<[AtomicU64; VENUE_COUNT]>,
}

impl Default for ExchangeRttProber {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl ExchangeRttProber {
    /// 使用初始基线延迟列表构造无锁交易所延迟探测器。
    pub fn new(initial_baselines: Vec<VenueLatencyProbe>) -> Self {
        let slots = std::array::from_fn(|_| AtomicU64::new(DEFAULT_FALLBACK_RTT_MS));
        for probe in &initial_baselines {
            slots[Self::venue_index(probe.exchange)]
                .store(probe.rtt_ms.clamp(1, MAX_CLAMPED_RTT_MS), Ordering::Relaxed);
        }
        Self {
            latest: Arc::new(RwLock::new(initial_baselines)),
            atomic_rtt_ms: Arc::new(slots),
        }
    }

    #[inline]
    fn venue_index(ex: ExchangeId) -> usize {
        match ex {
            ExchangeId::Binance => 0,
            ExchangeId::Okx => 1,
            ExchangeId::Bybit => 2,
            ExchangeId::Astralx => 3,
            ExchangeId::Hotcoin => 4,
            ExchangeId::Hyperliquid => 5,
        }
    }

    /// 在策略与执行热路径 `O(1)` 无锁读取指定交易所最新往返延迟（毫秒）。
    #[inline]
    pub fn venue_rtt_ms(&self, exchange: ExchangeId) -> u64 {
        self.atomic_rtt_ms[Self::venue_index(exchange)].load(Ordering::Relaxed)
    }

    /// 融合实盘订单真实往返耗时（延迟突增时快速上调，恢复时平滑回落），实现亚秒级高延迟自适应。
    pub fn observe_order_rtt(&self, exchange: ExchangeId, sample_rtt_ms: u64) {
        if sample_rtt_ms == 0 {
            return;
        }
        let clamped = sample_rtt_ms.clamp(1, MAX_CLAMPED_RTT_MS);
        let slot = &self.atomic_rtt_ms[Self::venue_index(exchange)];
        let prev = slot.load(Ordering::Relaxed);
        let next = if clamped > prev {
            (prev + clamped * 2) / 3
        } else {
            (prev * 7 + clamped * 3) / 10
        };
        slot.store(next.max(1), Ordering::Relaxed);
    }

    fn sync_atomic_slots(&self, probes: &[VenueLatencyProbe]) {
        for probe in probes {
            self.atomic_rtt_ms[Self::venue_index(probe.exchange)]
                .store(probe.rtt_ms.clamp(1, MAX_CLAMPED_RTT_MS), Ordering::Relaxed);
        }
    }

    /// 获取最近一轮各交易所热连接 HTTPS 源站 RTT 快照。
    pub fn snapshot(&self) -> Vec<VenueLatencyProbe> {
        self.latest.read().clone()
    }

    /// 启动后台周期性热连接 HTTPS 探测任务（每 20 秒先预热复用 TLS 会话，再测量单次源站 API 往返耗时）。
    pub fn spawn_background_probe(&self, mut shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        let state = self.clone();
        tokio::spawn(async move {
            let client = build_keepalive_probe_client();
            let mut ticker = tokio::time::interval(Duration::from_secs(PROBE_INTERVAL_SECS));
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = ticker.tick() => {
                        let refreshed = probe_all_venues(&client, &state.snapshot()).await;
                        if !refreshed.is_empty() {
                            state.sync_atomic_slots(&refreshed);
                            *state.latest.write() = refreshed;
                        }
                    }
                }
            }
        })
    }
}

/// 构建启用 `TCP_NODELAY`、显式 5 秒连接超时与长空闲复用的 Keep-Alive HTTP 客户端。
fn build_keepalive_probe_client() -> Client {
    Client::builder()
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(5))
        .pool_idle_timeout(Duration::from_secs(PROBE_POOL_IDLE_SECS))
        .pool_max_idle_per_host(2)
        .timeout(Duration::from_millis(PROBE_HTTP_TIMEOUT_MS))
        .build()
        .expect("keepalive rtt probe http client")
}

/// 对单个交易所端点执行「1 次预热建连 + 1 次热连接计时」，仅在 HTTP `2xx` 成功响应时记录源站往返毫秒数（拒绝将 `403`/`429`/`5xx` 错误页伪装为低延迟样本）。
async fn probe_single_warm_https_rtt(client: &Client, ex: ExchangeId, url: &str) -> Option<u64> {
    let send_once = || async {
        if ex == ExchangeId::Hyperliquid {
            // 使用仅 15 字节的轻量 userRole 查询替代 17.7KB meta 全量宇宙响应，避免跨洋大包放大 RTT。
            client
                .post(url)
                .json(&serde_json::json!({
                    "type": "userRole",
                    "user": "0x0000000000000000000000000000000000000000"
                }))
                .send()
                .await
        } else {
            client.get(url).send().await
        }
    };
    if let Ok(warm_resp) = send_once().await {
        let _ = warm_resp.bytes().await;
    }
    let started = Instant::now();
    let resp = send_once().await.ok()?;
    let status = resp.status();
    let measured_ms = (started.elapsed().as_millis() as u64).max(1);
    let _ = resp.bytes().await;
    if !status.is_success() {
        return None;
    }
    Some(measured_ms)
}

/// 遍历全部交易所执行热连接 HTTPS 测速；单所瞬时超时时保留上一轮有效值以避免能力列表抖动。
async fn probe_all_venues(
    client: &Client,
    previous: &[VenueLatencyProbe],
) -> Vec<VenueLatencyProbe> {
    let mut updated = Vec::with_capacity(EXCHANGE_TIME_ENDPOINTS.len());
    for (ex, url) in EXCHANGE_TIME_ENDPOINTS {
        match probe_single_warm_https_rtt(client, ex, url).await {
            Some(rtt_ms) => {
                // 对单次偶发抖动尖峰（> 上一轮基线 2 倍）执行平滑阻尼，避免单核瞬时抢占放大为误告警
                let smoothed_ms = previous
                    .iter()
                    .find(|p| p.exchange == ex)
                    .map(|prev| {
                        if prev.rtt_ms > 0 && rtt_ms > prev.rtt_ms.saturating_mul(2) {
                            ((prev.rtt_ms.saturating_mul(3) + rtt_ms.saturating_mul(2)) / 5).max(1)
                        } else {
                            rtt_ms
                        }
                    })
                    .unwrap_or(rtt_ms);
                updated.push(VenueLatencyProbe {
                    exchange: ex,
                    rtt_ms: smoothed_ms,
                });
            }
            None => {
                tracing::warn!(
                    exchange = %ex,
                    endpoint = url,
                    "执行节点到交易所源站热连接 HTTPS 测速超时或失败，保留上一轮延迟基线"
                );
                if let Some(prev) = previous.iter().find(|p| p.exchange == ex) {
                    updated.push(prev.clone());
                }
            }
        }
    }
    updated
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn spawn_status_http_server(status_line: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 512];
                let _ = sock.read(&mut buf).await;
                let reply = format!(
                    "HTTP/1.1 {}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}",
                    status_line
                );
                let _ = sock.write_all(reply.as_bytes()).await;
            }
        });
        format!("http://{}/ping", addr)
    }

    #[tokio::test]
    async fn rtt_prober_rejects_non_2xx_error_pages_and_accepts_200() {
        let client = build_keepalive_probe_client();
        let url_403 = spawn_status_http_server("403 Forbidden").await;
        assert_eq!(
            probe_single_warm_https_rtt(&client, ExchangeId::Binance, &url_403).await,
            None
        );

        let url_429 = spawn_status_http_server("429 Too Many Requests").await;
        assert_eq!(
            probe_single_warm_https_rtt(&client, ExchangeId::Bybit, &url_429).await,
            None
        );

        let url_200 = spawn_status_http_server("200 OK").await;
        assert!(probe_single_warm_https_rtt(&client, ExchangeId::Okx, &url_200)
            .await
            .is_some());
    }
}
