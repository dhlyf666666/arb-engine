//! 公开永续合约 K线与逐小时资金费率拉取及内存/磁盘双层缓存（Binance USDT-M / Hyperliquid）。
//! 严格过滤未闭合 K 线（`close_time < server_now_ms`），另行返回最新实时价供浮动盈亏与 15% 回撤熔断核验。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::Utc;
use parking_lot::RwLock;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use arb_strategy::screening_lab::{HourlyFundingSample, KlineTimeframe, OhlcvCandle};
use crate::types::{to_exchange_symbol, ExchangeId, InstrumentType};

const BINANCE_FAPI_BASE: &str = "https://fapi.binance.com";
const HYPERLIQUID_INFO_URL: &str = "https://api.hyperliquid.xyz/info";
const OKX_API_BASE: &str = "https://www.okx.com";
const BYBIT_API_BASE: &str = "https://api.bybit.com";
const BINANCE_KLINE_PAGE_LIMIT: usize = 1_500;
const BINANCE_FUNDING_PAGE_LIMIT: usize = 1_000;
const MAX_PAGINATION_ROUNDS: usize = 20;
const CACHE_TTL_MS: i64 = 15 * 60 * 1_000;
const HOUR_MS: i64 = 3_600_000;

/// 判断历史 K 线缓存是否仍有效（同 UTC 小时且未超过 TTL，跨整点立即失效以拉取最新闭合 K 线）。
pub fn is_history_cache_fresh(fetched_at_ms: i64, now_ms: i64) -> bool {
    now_ms >= fetched_at_ms
        && now_ms.saturating_sub(fetched_at_ms) <= CACHE_TTL_MS
        && fetched_at_ms.div_euclid(HOUR_MS) == now_ms.div_euclid(HOUR_MS)
}

/// 判断给定交易所是否支持公开永续 K 线信号与资金费率抓取（Binance / Hyperliquid / OKX / Bybit）。
pub const fn is_supported_kline_venue(ex: ExchangeId) -> bool {
    matches!(
        ex,
        ExchangeId::Binance | ExchangeId::Hyperliquid | ExchangeId::Okx | ExchangeId::Bybit
    )
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DiskCacheBundle {
    fetched_at_ms: i64,
    candles: Vec<OhlcvCandle>,
    funding: Vec<HourlyFundingSample>,
}

/// 公开 K 线与资金费率抓取客户端（带内存热缓存与可选磁盘缓存，规避限频）。
#[derive(Clone)]
pub struct PublicKlineFeedClient {
    http: Client,
    cache_dir: Option<PathBuf>,
    mem_cache: Arc<RwLock<HashMap<String, DiskCacheBundle>>>,
}

impl Default for PublicKlineFeedClient {
    fn default() -> Self {
        Self::new(None)
    }
}

impl PublicKlineFeedClient {
    /// 构造公开 K 线抓取客户端（配置 `12s` 超时与可选磁盘缓存目录）。
    pub fn new(cache_dir: Option<PathBuf>) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(12))
            .user_agent("ArbitrageOS-KlineLab/1.0")
            .build()
            .expect("failed to build kline feed HTTP client");
        Self {
            http,
            cache_dir,
            mem_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// 获取指定交易所最新已闭合 K 线与实时价（用于前向模拟与实盘轮询，不走长缓存）。
    pub async fn fetch_recent_closed_candles(
        &self,
        venue: ExchangeId,
        symbol: &str,
        tf: KlineTimeframe,
        limit: usize,
    ) -> Result<(Vec<OhlcvCandle>, Option<Decimal>)> {
        let now_ms = Utc::now().timestamp_millis();
        match venue {
            ExchangeId::Hyperliquid => {
                let start_ms = now_ms - (limit as i64 + 10) * tf.duration_ms();
                let bars = self.fetch_hyperliquid_candles(symbol, tf, start_ms, now_ms).await?;
                let live_px = bars.last().map(|c| c.close);
                let closed: Vec<OhlcvCandle> = bars
                    .into_iter()
                    .filter(|c| c.close_ts_ms < now_ms)
                    .collect();
                Ok((closed, live_px))
            }
            ExchangeId::Okx => self.fetch_okx_recent_closed_candles(symbol, tf, limit, now_ms).await,
            ExchangeId::Bybit => self.fetch_bybit_recent_closed_candles(symbol, tf, limit, now_ms).await,
            _ => {
                let ex_sym = to_exchange_symbol(ExchangeId::Binance, symbol, InstrumentType::Perp);
                let capped = limit.clamp(50, BINANCE_KLINE_PAGE_LIMIT);
                let url = format!(
                    "{BINANCE_FAPI_BASE}/fapi/v1/klines?symbol={ex_sym}&interval={}&limit={capped}",
                    tf.as_str()
                );
                let rows: Vec<Value> = self
                    .http
                    .get(&url)
                    .send()
                    .await
                    .context("binance recent klines request failed")?
                    .json()
                    .await
                    .context("binance recent klines invalid JSON")?;
                let mut closed = Vec::with_capacity(rows.len());
                let mut live_px = None;
                for row in &rows {
                    if let Some(c) = parse_binance_kline_row(row) {
                        live_px = Some(c.close);
                        if c.close_ts_ms < now_ms {
                            closed.push(c);
                        }
                    }
                }
                Ok((closed, live_px))
            }
        }
    }

    /// 批量拉取最近资金费率样本并归一化为每小时费率。
    pub async fn fetch_recent_hourly_funding(
        &self,
        venue: ExchangeId,
        symbol: &str,
        lookback_hours: i64,
    ) -> Result<Vec<HourlyFundingSample>> {
        let now_ms = Utc::now().timestamp_millis();
        let start_ms = now_ms - lookback_hours.max(8) * 3_600_000;
        match venue {
            ExchangeId::Hyperliquid => {
                self.fetch_hyperliquid_funding(symbol, start_ms).await
            }
            ExchangeId::Okx => self.fetch_okx_funding(symbol, start_ms).await,
            ExchangeId::Bybit => self.fetch_bybit_funding(symbol, start_ms, now_ms).await,
            _ => self.fetch_binance_funding(symbol, start_ms, now_ms).await,
        }
    }

    /// 拉取长周期历史 K 线与逐小时资金费率（用于 36 家族研究初筛实验室，带 15 分钟缓存）。
    pub async fn fetch_history_with_cache(
        &self,
        venue: ExchangeId,
        symbol: &str,
        tf: KlineTimeframe,
        lookback_days: u32,
    ) -> Result<(Vec<OhlcvCandle>, Vec<HourlyFundingSample>)> {
        let now_ms = Utc::now().timestamp_millis();
        let days = lookback_days.clamp(30, 365);
        let cache_key = format!(
            "{}_{}_{}_{}d",
            venue.as_str(),
            symbol.replace('/', ""),
            tf.as_str(),
            days
        );
        if let Some(hit) = self.mem_cache.read().get(&cache_key) {
            if is_history_cache_fresh(hit.fetched_at_ms, now_ms) && !hit.candles.is_empty() {
                return Ok((hit.candles.clone(), hit.funding.clone()));
            }
        }
        if let Some(hit) = self.load_disk_cache(&cache_key) {
            if is_history_cache_fresh(hit.fetched_at_ms, now_ms) && !hit.candles.is_empty() {
                self.mem_cache.write().insert(cache_key, hit.clone());
                return Ok((hit.candles, hit.funding));
            }
        }

        let start_ms = now_ms - (days as i64) * 86_400_000;
        let (candles, funding) = match venue {
            ExchangeId::Hyperliquid => {
                let bars = self.fetch_hyperliquid_candles(symbol, tf, start_ms, now_ms).await?;
                let funds = self.fetch_hyperliquid_funding(symbol, start_ms).await.unwrap_or_default();
                let closed: Vec<OhlcvCandle> = bars
                    .into_iter()
                    .filter(|c| c.close_ts_ms < now_ms)
                    .collect();
                (closed, funds)
            }
            _ => {
                let bars = self.fetch_binance_candles_paginated(symbol, tf, start_ms, now_ms).await?;
                let funds = self.fetch_binance_funding(symbol, start_ms, now_ms).await.unwrap_or_default();
                (bars, funds)
            }
        };

        let bundle = DiskCacheBundle {
            fetched_at_ms: now_ms,
            candles: candles.clone(),
            funding: funding.clone(),
        };
        self.mem_cache.write().insert(cache_key.clone(), bundle.clone());
        self.save_disk_cache(&cache_key, &bundle);
        Ok((candles, funding))
    }

    async fn fetch_binance_candles_paginated(
        &self,
        symbol: &str,
        tf: KlineTimeframe,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<OhlcvCandle>> {
        let ex_sym = to_exchange_symbol(ExchangeId::Binance, symbol, InstrumentType::Perp);
        let mut out = Vec::new();
        let mut cursor = start_ms;
        for _ in 0..MAX_PAGINATION_ROUNDS {
            if cursor >= end_ms {
                break;
            }
            let url = format!(
                "{BINANCE_FAPI_BASE}/fapi/v1/klines?symbol={ex_sym}&interval={}&startTime={cursor}&endTime={end_ms}&limit={BINANCE_KLINE_PAGE_LIMIT}",
                tf.as_str()
            );
            let rows: Vec<Value> = self
                .http
                .get(&url)
                .send()
                .await
                .context("binance paginated klines request failed")?
                .json()
                .await
                .context("binance paginated klines invalid JSON")?;
            if rows.is_empty() {
                break;
            }
            let mut last_open = cursor;
            let fetched_len = rows.len();
            for row in &rows {
                if let Some(c) = parse_binance_kline_row(row) {
                    last_open = last_open.max(c.open_ts_ms);
                    if c.close_ts_ms < end_ms {
                        out.push(c);
                    }
                }
            }
            if fetched_len < BINANCE_KLINE_PAGE_LIMIT {
                break;
            }
            cursor = last_open.saturating_add(tf.duration_ms());
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
        out.sort_by_key(|c| c.open_ts_ms);
        out.dedup_by_key(|c| c.open_ts_ms);
        Ok(out)
    }

    async fn fetch_binance_funding(
        &self,
        symbol: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<HourlyFundingSample>> {
        let ex_sym = to_exchange_symbol(ExchangeId::Binance, symbol, InstrumentType::Perp);
        let mut out = Vec::new();
        let mut cursor = start_ms;
        for _ in 0..MAX_PAGINATION_ROUNDS {
            if cursor >= end_ms {
                break;
            }
            let url = format!(
                "{BINANCE_FAPI_BASE}/fapi/v1/fundingRate?symbol={ex_sym}&startTime={cursor}&endTime={end_ms}&limit={BINANCE_FUNDING_PAGE_LIMIT}"
            );
            let rows: Vec<Value> = self
                .http
                .get(&url)
                .send()
                .await?
                .json()
                .await?;
            if rows.is_empty() {
                break;
            }
            let fetched_len = rows.len();
            let mut last_ts = cursor;
            for row in &rows {
                let ts = row.get("fundingTime").and_then(Value::as_i64).unwrap_or(0);
                let rate = parse_dec_value(row.get("fundingRate"));
                if ts > 0 {
                    last_ts = last_ts.max(ts);
                    // Binance 永续默认 8 小时结算一次，归一化为每小时费率
                    out.push(HourlyFundingSample {
                        timestamp_ms: ts,
                        hourly_rate: (rate / dec!(8)).round_dp(10),
                    });
                }
            }
            if fetched_len < BINANCE_FUNDING_PAGE_LIMIT {
                break;
            }
            cursor = last_ts.saturating_add(1);
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
        out.sort_by_key(|s| s.timestamp_ms);
        out.dedup_by_key(|s| s.timestamp_ms);
        Ok(out)
    }

    async fn fetch_hyperliquid_candles(
        &self,
        symbol: &str,
        tf: KlineTimeframe,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<OhlcvCandle>> {
        let coin = symbol.split('/').next().unwrap_or(symbol).trim().to_uppercase();
        let body = json!({
            "type": "candleSnapshot",
            "req": {
                "coin": coin,
                "interval": tf.as_str(),
                "startTime": start_ms,
                "endTime": end_ms
            }
        });
        let rows: Vec<Value> = self
            .http
            .post(HYPERLIQUID_INFO_URL)
            .json(&body)
            .send()
            .await
            .context("hyperliquid candleSnapshot failed")?
            .json()
            .await
            .context("hyperliquid candleSnapshot invalid JSON")?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let open_ts = row.get("t").and_then(Value::as_i64).unwrap_or(0);
            let close_ts = row.get("T").and_then(Value::as_i64).unwrap_or(0);
            let open = parse_dec_value(row.get("o"));
            let high = parse_dec_value(row.get("h"));
            let low = parse_dec_value(row.get("l"));
            let close = parse_dec_value(row.get("c"));
            let vol = parse_dec_value(row.get("v"));
            if open_ts > 0 && close_ts > open_ts && close > Decimal::ZERO {
                out.push(OhlcvCandle {
                    open_ts_ms: open_ts,
                    close_ts_ms: close_ts,
                    open,
                    high,
                    low,
                    close,
                    volume_base: vol,
                    volume_quote: (vol * close).round_dp(4),
                });
            }
        }
        out.sort_by_key(|c| c.open_ts_ms);
        out.dedup_by_key(|c| c.open_ts_ms);
        Ok(out)
    }

    async fn fetch_hyperliquid_funding(
        &self,
        symbol: &str,
        start_ms: i64,
    ) -> Result<Vec<HourlyFundingSample>> {
        let coin = symbol.split('/').next().unwrap_or(symbol).trim().to_uppercase();
        let body = json!({
            "type": "fundingHistory",
            "coin": coin,
            "startTime": start_ms
        });
        let rows: Vec<Value> = self
            .http
            .post(HYPERLIQUID_INFO_URL)
            .json(&body)
            .send()
            .await?
            .json()
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let ts = row.get("time").and_then(Value::as_i64).unwrap_or(0);
            let rate = parse_dec_value(row.get("fundingRate"));
            if ts > 0 {
                out.push(HourlyFundingSample {
                    timestamp_ms: ts,
                    hourly_rate: rate,
                });
            }
        }
        out.sort_by_key(|s| s.timestamp_ms);
        out.dedup_by_key(|s| s.timestamp_ms);
        Ok(out)
    }

    async fn fetch_okx_recent_closed_candles(
        &self,
        symbol: &str,
        tf: KlineTimeframe,
        limit: usize,
        now_ms: i64,
    ) -> Result<(Vec<OhlcvCandle>, Option<Decimal>)> {
        let inst_id = to_exchange_symbol(ExchangeId::Okx, symbol, InstrumentType::Perp);
        let bar = match tf {
            KlineTimeframe::M15 => "15m",
            KlineTimeframe::H1 => "1H",
            KlineTimeframe::H4 => "4H",
        };
        let capped = limit.clamp(50, 300);
        let url = format!("{OKX_API_BASE}/api/v5/market/candles?instId={inst_id}&bar={bar}&limit={capped}");
        let resp: Value = self
            .http
            .get(&url)
            .send()
            .await
            .context("okx recent candles failed")?
            .json()
            .await
            .context("okx recent candles invalid JSON")?;
        let mut closed = Vec::new();
        let mut live_px = None;
        if let Some(rows) = resp.get("data").and_then(Value::as_array) {
            for row in rows {
                let Some(arr) = row.as_array() else { continue; };
                if arr.len() < 9 { continue; }
                let open_ts_ms = arr[0].as_str().and_then(|s| s.parse::<i64>().ok()).unwrap_or(0);
                let close_ts_ms = open_ts_ms.saturating_add(tf.duration_ms()).saturating_sub(1);
                let close = parse_dec_value(Some(&arr[4]));
                if close <= Decimal::ZERO || open_ts_ms <= 0 { continue; }
                if live_px.is_none() {
                    live_px = Some(close);
                }
                let confirmed = arr[8].as_str() == Some("1");
                if confirmed && close_ts_ms < now_ms {
                    closed.push(OhlcvCandle {
                        open_ts_ms,
                        close_ts_ms,
                        open: parse_dec_value(Some(&arr[1])),
                        high: parse_dec_value(Some(&arr[2])),
                        low: parse_dec_value(Some(&arr[3])),
                        close,
                        volume_base: parse_dec_value(Some(&arr[5])),
                        volume_quote: parse_dec_value(Some(&arr[7])),
                    });
                }
            }
        }
        closed.sort_by_key(|c| c.open_ts_ms);
        closed.dedup_by_key(|c| c.open_ts_ms);
        Ok((closed, live_px))
    }

    async fn fetch_okx_funding(&self, symbol: &str, start_ms: i64) -> Result<Vec<HourlyFundingSample>> {
        let inst_id = to_exchange_symbol(ExchangeId::Okx, symbol, InstrumentType::Perp);
        let url = format!("{OKX_API_BASE}/api/v5/public/funding-rate-history?instId={inst_id}&limit=100");
        let resp: Value = self.http.get(&url).send().await?.json().await?;
        let mut out = Vec::new();
        if let Some(rows) = resp.get("data").and_then(Value::as_array) {
            for row in rows {
                let ts = row.get("fundingTime").and_then(Value::as_str).and_then(|s| s.parse::<i64>().ok()).unwrap_or(0);
                let rate = parse_dec_value(row.get("fundingRate"));
                if ts >= start_ms {
                    out.push(HourlyFundingSample {
                        timestamp_ms: ts,
                        hourly_rate: (rate / dec!(8)).round_dp(10),
                    });
                }
            }
        }
        out.sort_by_key(|s| s.timestamp_ms);
        out.dedup_by_key(|s| s.timestamp_ms);
        Ok(out)
    }

    async fn fetch_bybit_recent_closed_candles(
        &self,
        symbol: &str,
        tf: KlineTimeframe,
        limit: usize,
        now_ms: i64,
    ) -> Result<(Vec<OhlcvCandle>, Option<Decimal>)> {
        let ex_sym = to_exchange_symbol(ExchangeId::Bybit, symbol, InstrumentType::Perp);
        let interval = match tf {
            KlineTimeframe::M15 => "15",
            KlineTimeframe::H1 => "60",
            KlineTimeframe::H4 => "240",
        };
        let capped = limit.clamp(50, 1_000);
        let url = format!("{BYBIT_API_BASE}/v5/market/kline?category=linear&symbol={ex_sym}&interval={interval}&limit={capped}");
        let resp: Value = self
            .http
            .get(&url)
            .send()
            .await
            .context("bybit recent klines failed")?
            .json()
            .await
            .context("bybit recent klines invalid JSON")?;
        let mut closed = Vec::new();
        let mut live_px = None;
        if let Some(rows) = resp.pointer("/result/list").and_then(Value::as_array) {
            for row in rows {
                let Some(arr) = row.as_array() else { continue; };
                if arr.len() < 7 { continue; }
                let open_ts_ms = arr[0].as_str().and_then(|s| s.parse::<i64>().ok()).unwrap_or(0);
                let close_ts_ms = open_ts_ms.saturating_add(tf.duration_ms()).saturating_sub(1);
                let close = parse_dec_value(Some(&arr[4]));
                if close <= Decimal::ZERO || open_ts_ms <= 0 { continue; }
                if live_px.is_none() {
                    live_px = Some(close);
                }
                if close_ts_ms < now_ms {
                    closed.push(OhlcvCandle {
                        open_ts_ms,
                        close_ts_ms,
                        open: parse_dec_value(Some(&arr[1])),
                        high: parse_dec_value(Some(&arr[2])),
                        low: parse_dec_value(Some(&arr[3])),
                        close,
                        volume_base: parse_dec_value(Some(&arr[5])),
                        volume_quote: parse_dec_value(Some(&arr[6])),
                    });
                }
            }
        }
        closed.sort_by_key(|c| c.open_ts_ms);
        closed.dedup_by_key(|c| c.open_ts_ms);
        Ok((closed, live_px))
    }

    async fn fetch_bybit_funding(&self, symbol: &str, start_ms: i64, end_ms: i64) -> Result<Vec<HourlyFundingSample>> {
        let ex_sym = to_exchange_symbol(ExchangeId::Bybit, symbol, InstrumentType::Perp);
        let url = format!("{BYBIT_API_BASE}/v5/market/funding/history?category=linear&symbol={ex_sym}&startTime={start_ms}&endTime={end_ms}&limit=200");
        let resp: Value = self.http.get(&url).send().await?.json().await?;
        let mut out = Vec::new();
        if let Some(rows) = resp.pointer("/result/list").and_then(Value::as_array) {
            for row in rows {
                let ts = row.get("fundingRateTimestamp").and_then(Value::as_str).and_then(|s| s.parse::<i64>().ok()).unwrap_or(0);
                let rate = parse_dec_value(row.get("fundingRate"));
                if ts > 0 {
                    out.push(HourlyFundingSample {
                        timestamp_ms: ts,
                        hourly_rate: (rate / dec!(8)).round_dp(10),
                    });
                }
            }
        }
        out.sort_by_key(|s| s.timestamp_ms);
        out.dedup_by_key(|s| s.timestamp_ms);
        Ok(out)
    }

    fn cache_file_path(&self, key: &str) -> Option<PathBuf> {
        let dir = self.cache_dir.as_ref()?;
        Some(dir.join(format!("{key}.json")))
    }

    fn load_disk_cache(&self, key: &str) -> Option<DiskCacheBundle> {
        let path: PathBuf = self.cache_file_path(key)?;
        let raw = std::fs::read_to_string(path).ok()?;
        serde_json::from_str::<DiskCacheBundle>(&raw).ok()
    }

    fn save_disk_cache(&self, key: &str, bundle: &DiskCacheBundle) {
        let Some(path) = self.cache_file_path(key) else {
            return;
        };
        if let Some(parent) = Path::new(&path).parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Ok(json_str) = serde_json::to_string(bundle) {
            let _ = std::fs::write(path, json_str);
        }
    }
}

fn parse_binance_kline_row(row: &Value) -> Option<OhlcvCandle> {
    let arr = row.as_array()?;
    if arr.len() < 8 {
        return None;
    }
    let open_ts_ms = arr[0].as_i64()?;
    let open = parse_dec_value(Some(&arr[1]));
    let high = parse_dec_value(Some(&arr[2]));
    let low = parse_dec_value(Some(&arr[3]));
    let close = parse_dec_value(Some(&arr[4]));
    let volume_base = parse_dec_value(Some(&arr[5]));
    let close_ts_ms = arr[6].as_i64()?;
    let volume_quote = parse_dec_value(Some(&arr[7]));
    if close <= Decimal::ZERO {
        return None;
    }
    Some(OhlcvCandle {
        open_ts_ms,
        close_ts_ms,
        open,
        high,
        low,
        close,
        volume_base,
        volume_quote,
    })
}

fn parse_dec_value(val: Option<&Value>) -> Decimal {
    let Some(v) = val else {
        return Decimal::ZERO;
    };
    match v {
        Value::String(s) => Decimal::from_str(s.trim()).unwrap_or(Decimal::ZERO),
        Value::Number(n) => Decimal::from_str(&n.to_string()).unwrap_or(Decimal::ZERO),
        _ => Decimal::ZERO,
    }
}

#[cfg(test)]
mod tests {
    use super::is_history_cache_fresh;

    #[test]
    fn history_cache_invalidates_across_utc_hour_boundary() {
        let base_hour = 1_760_000_400_000_i64; // aligned UTC hour
        let h17_m58 = base_hour + 58 * 60 * 1_000;
        let h17_m59 = base_hour + 59 * 60 * 1_000;
        let h18_s25 = base_hour + 3_600_000 + 25_000;
        let h18_m20 = base_hour + 3_600_000 + 20 * 60 * 1_000;

        assert!(is_history_cache_fresh(h17_m58, h17_m59));
        assert!(!is_history_cache_fresh(h17_m58, h18_s25));
        assert!(!is_history_cache_fresh(h18_s25, h18_m20));
        assert!(!is_history_cache_fresh(h17_m59, h17_m58));
    }
}
