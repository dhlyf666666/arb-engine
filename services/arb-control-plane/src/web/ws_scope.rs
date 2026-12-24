//! 前端按需视图裁剪 WebSocket 帧构建器、顶层单调水位信封（`boot_epoch_id / snapshot_seq / generated_at_ms`）、
//! 按 `(snapshot_seq, view_id)` 单次预序列化零拷贝共享缓存与 3 秒保活心跳控制。

use std::borrow::Cow;
use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use chrono::Utc;
use parking_lot::RwLock;
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;

/// 客户端在切页时无需重连即可发送的按视图订阅控制帧最大视图标识长度。
const MAX_VIEW_ID_LEN: usize = 64;

/// 视图业务数据未发生变化时的轻量保活心跳时间间隔（3 秒保活，精确匹配前端 10 秒看门狗）。
pub const WS_HEARTBEAT_INTERVAL_MS: i64 = 3_000;

/// 视图业务数据未发生变化时的保活心跳最大跳过拍数（3 拍 × ~1s ≈ 3 秒发送一次轻量 `_heartbeat: true` 帧）。
pub const WS_HEARTBEAT_UNCHANGED_TICKS: u32 = 3;

/// 客户端通过已建立的 WebSocket 上行发送的唯一规范视图订阅切换指令（`{"op":"subscribe","view":"<view_id>"}`）。
#[derive(Debug, Deserialize)]
struct ClientWsControlMessage {
    op: String,
    #[serde(default)]
    view: Option<String>,
}

/// 顶层权威单调水位信封快照（全量帧、`_partial: true` 切片帧与 `_heartbeat: true` 保活帧统一携带）。
#[derive(Debug, Clone)]
pub struct WsEnvelopeWatermark {
    pub boot_epoch_id: String,
    pub snapshot_seq: u64,
    pub generated_at_ms: i64,
}

/// 面向前端 10s 看门狗的轻量级纯保活心跳帧（不携带任何业务切片，零状态冲刷）。
#[derive(Serialize)]
struct RawHeartbeatFrame<'a> {
    #[serde(rename = "_heartbeat")]
    heartbeat: bool,
    boot_epoch_id: &'a str,
    snapshot_seq: u64,
    generated_at_ms: i64,
}

/// 生成携带顶层单调水位信封的轻量 `_heartbeat: true` JSON 保活帧。
pub fn build_ws_heartbeat_frame(
    boot_epoch_id: &str,
    snapshot_seq: u64,
    generated_at_ms: i64,
) -> Arc<str> {
    let epoch = if boot_epoch_id.trim().is_empty() {
        "cp-epoch-0"
    } else {
        boot_epoch_id
    };
    let ts = if generated_at_ms > 0 {
        generated_at_ms
    } else {
        Utc::now().timestamp_millis()
    };
    let frame = RawHeartbeatFrame {
        heartbeat: true,
        boot_epoch_id: epoch,
        snapshot_seq,
        generated_at_ms: ts,
    };
    Arc::from(
        serde_json::to_string(&frame).unwrap_or_else(|_| {
            format!(
                r#"{{"_heartbeat":true,"boot_epoch_id":"{}","snapshot_seq":{},"generated_at_ms":{}}}"#,
                epoch, snapshot_seq, ts
            )
        }),
    )
}

/// 按 `((boot_epoch_id, snapshot_seq), view_id)` 惰性缓存单次裁剪序列化后的 `Arc<str>` 帧与业务指纹，多浏览器连接零拷贝共享。
#[derive(Debug, Default)]
pub struct ScopedSnapshotFrameCache {
    source_raw: Arc<String>,
    /// 当前缓存绑定的权威 `(boot_epoch_id, snapshot_seq)` 复合索引键。
    epoch_seq_key: (String, u64),
    generated_at_ms: i64,
    by_view: HashMap<String, (Arc<str>, u64)>,
}

impl ScopedSnapshotFrameCache {
    /// 在 RCU 发布新一轮大盘全量 JSON 快照时按 `(boot_epoch_id, snapshot_seq)` 原子切换缓存基线；
    /// 同一 `boot_epoch_id` 内严禁旧 `snapshot_seq` 倒退覆盖已发布的新快照缓存。
    pub fn bind_published_frame(
        &mut self,
        source_raw: Arc<String>,
        boot_epoch_id: &str,
        snapshot_seq: u64,
        generated_at_ms: i64,
    ) {
        if !self.epoch_seq_key.0.is_empty()
            && self.epoch_seq_key.0 == boot_epoch_id
            && snapshot_seq < self.epoch_seq_key.1
        {
            return;
        }
        if self.epoch_seq_key.0 == boot_epoch_id
            && self.epoch_seq_key.1 == snapshot_seq
            && !self.source_raw.is_empty()
        {
            return;
        }
        self.source_raw = source_raw;
        self.epoch_seq_key = (boot_epoch_id.to_string(), snapshot_seq);
        self.generated_at_ms = generated_at_ms;
        self.by_view.clear();
    }

    /// 读取当前已绑定 RCU 快照的水位信封。
    pub fn current_watermark(&self) -> WsEnvelopeWatermark {
        WsEnvelopeWatermark {
            boot_epoch_id: self.epoch_seq_key.0.clone(),
            snapshot_seq: self.epoch_seq_key.1,
            generated_at_ms: self.generated_at_ms,
        }
    }
}

/// 从共享缓存读取或单次惰性构建指定 `((boot_epoch_id, snapshot_seq), view)` 的 `Arc<str>` 切片帧与业务哈希。
pub fn get_or_build_cached_scoped_frame(
    cache: &RwLock<ScopedSnapshotFrameCache>,
    full_raw: &Arc<String>,
    view: &str,
) -> Option<(Arc<str>, u64, WsEnvelopeWatermark)> {
    if full_raw.is_empty() {
        return None;
    }
    let incoming_wm = extract_raw_watermark(full_raw);
    {
        let read_guard = cache.read();
        let same_epoch_seq = read_guard.epoch_seq_key.0 == incoming_wm.boot_epoch_id
            && read_guard.epoch_seq_key.1 == incoming_wm.snapshot_seq
            && !read_guard.source_raw.is_empty()
            && (Arc::ptr_eq(&read_guard.source_raw, full_raw)
                || incoming_wm.snapshot_seq > 0
                || read_guard.source_raw.as_str() == full_raw.as_str());
        if same_epoch_seq {
            if let Some((payload, hash)) = read_guard.by_view.get(view) {
                return Some((
                    Arc::clone(payload),
                    *hash,
                    read_guard.current_watermark(),
                ));
            }
        }
    }

    let (built_str, new_hash, wm) = build_scoped_ws_frame_with_watermark(full_raw, view, None, true)?;
    let built_arc: Arc<str> = Arc::from(built_str);

    let mut write_guard = cache.write();
    // 同一纪元内若已有更新序号快照驻留，绝不用慢线程旧序号污染共享缓存。
    if !write_guard.epoch_seq_key.0.is_empty()
        && write_guard.epoch_seq_key.0 == wm.boot_epoch_id
        && wm.snapshot_seq < write_guard.epoch_seq_key.1
    {
        return Some((built_arc, new_hash, wm));
    }
    let same_epoch_seq = write_guard.epoch_seq_key.0 == wm.boot_epoch_id
        && write_guard.epoch_seq_key.1 == wm.snapshot_seq
        && !write_guard.source_raw.is_empty()
        && (Arc::ptr_eq(&write_guard.source_raw, full_raw)
            || wm.snapshot_seq > 0
            || write_guard.source_raw.as_str() == full_raw.as_str());
    if !same_epoch_seq {
        write_guard.source_raw = Arc::clone(full_raw);
        write_guard.epoch_seq_key = (wm.boot_epoch_id.clone(), wm.snapshot_seq);
        write_guard.generated_at_ms = wm.generated_at_ms;
        write_guard.by_view.clear();
    }
    let entry = write_guard
        .by_view
        .entry(view.to_string())
        .or_insert_with(|| (Arc::clone(&built_arc), new_hash));
    Some((Arc::clone(&entry.0), entry.1, wm))
}

/// 单个 WebSocket 连接的按需订阅视图状态、单调水位记录与 3 秒保活心跳游标。
#[derive(Debug, Default)]
pub struct WsScopedCursor {
    active_view: Option<String>,
    last_view_hash: Option<u64>,
    unchanged_ticks: u32,
    last_sent_at_ms: i64,
    last_boot_epoch_id: String,
    last_snapshot_seq: u64,
}

impl WsScopedCursor {
    /// 根据握手查询参数初始化单连接的按需视图游标（为空则退回全量推送兼容模式）。
    pub fn new(initial_view: Option<String>) -> Self {
        Self {
            active_view: initial_view,
            last_view_hash: None,
            unchanged_ticks: 0,
            last_sent_at_ms: 0,
            last_boot_epoch_id: String::new(),
            last_snapshot_seq: 0,
        }
    }

    /// 切换客户端当前展示页面并清空历史哈希，以便立即推送新页面的首帧快照。
    pub fn switch_view(&mut self, next_view: String) {
        self.active_view = Some(next_view);
        self.last_view_hash = None;
        self.unchanged_ticks = 0;
    }

    /// 返回最近一次向该连接成功发出业务帧或心跳帧的时间戳（毫秒）。
    pub fn last_sent_at_ms(&self) -> i64 {
        self.last_sent_at_ms
    }

    /// 检测 `boot_epoch_id` 是否发生跨重启切换：一旦纪元变化立即重置 `last_view_hash = None` 与序列号，确保新纪元首拍绝不被脏哈希抑制。
    fn reset_if_boot_epoch_changed(&mut self, incoming_epoch_id: &str) {
        if !incoming_epoch_id.is_empty()
            && !self.last_boot_epoch_id.is_empty()
            && self.last_boot_epoch_id != incoming_epoch_id
        {
            self.last_view_hash = None;
            self.last_snapshot_seq = 0;
            self.unchanged_ticks = 0;
        }
    }

    fn record_outbound_watermark(&mut self, wm: &WsEnvelopeWatermark, sent_at_ms: i64) {
        if !wm.boot_epoch_id.is_empty() {
            if self.last_boot_epoch_id != wm.boot_epoch_id {
                self.last_snapshot_seq = 0;
            }
            self.last_boot_epoch_id = wm.boot_epoch_id.clone();
        }
        if wm.snapshot_seq > 0 {
            self.last_snapshot_seq = wm.snapshot_seq;
        }
        self.last_sent_at_ms = sent_at_ms;
        self.unchanged_ticks = 0;
    }

    /// 使用按 `((boot_epoch_id, snapshot_seq), view_id)` 共享的预序列化缓存生成首帧或切页后的立即推送帧。
    pub fn build_immediate_frame_cached(
        &mut self,
        full_raw: &Arc<String>,
        cache: &RwLock<ScopedSnapshotFrameCache>,
        now_ms: i64,
    ) -> Option<Arc<str>> {
        if full_raw.is_empty() {
            return None;
        }
        let Some(view_id) = self.active_view.clone() else {
            let wm = extract_raw_watermark(full_raw);
            self.reset_if_boot_epoch_changed(&wm.boot_epoch_id);
            self.record_outbound_watermark(&wm, now_ms);
            return Some(Arc::from(full_raw.as_str()));
        };
        let (scoped, new_hash, wm) = get_or_build_cached_scoped_frame(cache, full_raw, &view_id)?;
        self.reset_if_boot_epoch_changed(&wm.boot_epoch_id);
        self.last_view_hash = Some(new_hash);
        self.record_outbound_watermark(&wm, now_ms);
        Some(scoped)
    }

    /// 使用共享缓存生成周期性推送帧：业务未变时跳过重切片推送，满 3 秒（或 3 拍）发送一次轻量 `_heartbeat: true` 保活帧。
    pub fn build_periodic_frame_cached(
        &mut self,
        full_raw: &Arc<String>,
        cache: &RwLock<ScopedSnapshotFrameCache>,
        now_ms: i64,
    ) -> Option<Arc<str>> {
        if full_raw.is_empty() {
            return None;
        }
        let Some(view_id) = self.active_view.clone() else {
            let wm = extract_raw_watermark(full_raw);
            self.reset_if_boot_epoch_changed(&wm.boot_epoch_id);
            self.record_outbound_watermark(&wm, now_ms);
            return Some(Arc::from(full_raw.as_str()));
        };
        let (scoped, new_hash, wm) = get_or_build_cached_scoped_frame(cache, full_raw, &view_id)?;
        self.reset_if_boot_epoch_changed(&wm.boot_epoch_id);
        if self.last_view_hash != Some(new_hash) {
            self.last_view_hash = Some(new_hash);
            self.record_outbound_watermark(&wm, now_ms);
            return Some(scoped);
        }
        self.unchanged_ticks = self.unchanged_ticks.saturating_add(1);
        let elapsed_ms = if self.last_sent_at_ms > 0 {
            now_ms.saturating_sub(self.last_sent_at_ms)
        } else {
            0
        };
        if self.unchanged_ticks >= WS_HEARTBEAT_UNCHANGED_TICKS
            || elapsed_ms >= WS_HEARTBEAT_INTERVAL_MS
        {
            self.record_outbound_watermark(&wm, now_ms);
            return Some(build_ws_heartbeat_frame(
                &wm.boot_epoch_id,
                wm.snapshot_seq,
                now_ms.max(wm.generated_at_ms),
            ));
        }
        None
    }

    /// 当后台 RCU 广播静默满 3 秒时生成定时轻量保活心跳帧，确保前端 10s 看门狗绝不误断连。
    pub fn build_idle_heartbeat_if_due(
        &mut self,
        fallback_epoch_id: &str,
        fallback_seq: u64,
        now_ms: i64,
    ) -> Option<Arc<str>> {
        self.reset_if_boot_epoch_changed(fallback_epoch_id);
        if self.last_sent_at_ms > 0
            && now_ms.saturating_sub(self.last_sent_at_ms) < WS_HEARTBEAT_INTERVAL_MS
        {
            return None;
        }
        let epoch = if !fallback_epoch_id.is_empty() {
            fallback_epoch_id.to_string()
        } else {
            self.last_boot_epoch_id.clone()
        };
        let seq = self.last_snapshot_seq.max(fallback_seq);
        self.last_boot_epoch_id = epoch.clone();
        self.last_snapshot_seq = seq;
        self.last_sent_at_ms = now_ms;
        self.unchanged_ticks = 0;
        Some(build_ws_heartbeat_frame(&epoch, seq, now_ms))
    }

    /// 生成首帧或切页后的立即推送帧（单连接兼容入口）。
    pub fn build_immediate_frame(&mut self, full_raw: &str) -> Option<String> {
        if full_raw.is_empty() {
            return None;
        }
        let now_ms = Utc::now().timestamp_millis();
        let Some(view_id) = self.active_view.clone() else {
            let wm = extract_raw_watermark(full_raw);
            self.reset_if_boot_epoch_changed(&wm.boot_epoch_id);
            self.record_outbound_watermark(&wm, now_ms);
            return Some(full_raw.to_string());
        };
        let wm_probe = extract_raw_watermark(full_raw);
        self.reset_if_boot_epoch_changed(&wm_probe.boot_epoch_id);
        let (scoped, new_hash, wm) =
            build_scoped_ws_frame_with_watermark(full_raw, &view_id, self.last_view_hash, true)?;
        self.last_view_hash = Some(new_hash);
        self.record_outbound_watermark(&wm, now_ms);
        Some(scoped)
    }

    /// 生成周期性推送帧：当前视图业务字段未变时返回 `None`，满 3 拍或 3 秒发送一次轻量 `_heartbeat: true` 帧。
    pub fn build_periodic_frame(&mut self, full_raw: &str) -> Option<String> {
        if full_raw.is_empty() {
            return None;
        }
        let now_ms = Utc::now().timestamp_millis();
        let Some(view_id) = self.active_view.clone() else {
            let wm = extract_raw_watermark(full_raw);
            self.reset_if_boot_epoch_changed(&wm.boot_epoch_id);
            self.record_outbound_watermark(&wm, now_ms);
            return Some(full_raw.to_string());
        };
        let wm_probe = extract_raw_watermark(full_raw);
        self.reset_if_boot_epoch_changed(&wm_probe.boot_epoch_id);
        let (scoped, new_hash, wm) =
            build_scoped_ws_frame_with_watermark(full_raw, &view_id, self.last_view_hash, true)?;
        if self.last_view_hash != Some(new_hash) {
            self.last_view_hash = Some(new_hash);
            self.record_outbound_watermark(&wm, now_ms);
            return Some(scoped);
        }
        self.unchanged_ticks = self.unchanged_ticks.saturating_add(1);
        let elapsed_ms = if self.last_sent_at_ms > 0 {
            now_ms.saturating_sub(self.last_sent_at_ms)
        } else {
            0
        };
        if self.unchanged_ticks >= WS_HEARTBEAT_UNCHANGED_TICKS
            || elapsed_ms >= WS_HEARTBEAT_INTERVAL_MS
        {
            self.record_outbound_watermark(&wm, now_ms);
            return Some(
                build_ws_heartbeat_frame(
                    &wm.boot_epoch_id,
                    wm.snapshot_seq,
                    now_ms.max(wm.generated_at_ms),
                )
                .to_string(),
            );
        }
        None
    }
}

/// 解析客户端发来的规范 `{"op":"subscribe","view":"<view_id>"}` 控制帧（严格单一契约，拒绝旧版 `subscribe_view` 双轨别名）。
pub fn parse_ws_subscribe_view(raw_text: &str) -> Option<String> {
    let parsed: ClientWsControlMessage = serde_json::from_str(raw_text).ok()?;
    if !parsed.op.eq_ignore_ascii_case("subscribe") {
        return None;
    }
    normalize_view_id(parsed.view.as_deref())
}

/// 规范化查询参数或控制帧中的视图 ID，过滤空白与超长非法输入。
pub fn normalize_view_id(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_VIEW_ID_LEN {
        return None;
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return None;
    }
    Some(trimmed.to_string())
}

/// 返回指定前端二级页面所需的顶层快照数据字段集合（全局轻量状态 `stats` 与 `risk` 始终随帧附带）。
pub fn view_data_keys(view: &str) -> &'static [&'static str] {
    match view {
        "adm-overview" | "adm-global" => &[
            "venue_health",
            "alerts",
            "fleet",
            "treasury",
            "wallets",
            "live_strategies",
            "instances",
            "positions",
            "pool_conflicts",
            "pnl_curve",
            "recent_opportunities",
            "recent_executions",
            "algorithm_stats",
            "books",
            "exchange_ledger",
            "waterfall",
        ],
        "adm-live-monitor" => &[
            "live_strategies",
            "pool_conflicts",
            "exchange_ledger",
            "wallets",
            "positions",
            "recent_executions",
            "venue_health",
            "treasury",
            "accounts",
            "instances",
        ],
        "desk-live-monitor" => &[
            "live_strategies",
            "pool_conflicts",
            "exchange_ledger",
            "wallets",
            "positions",
            "recent_executions",
            "venue_health",
            "treasury",
        ],
        "adm-strategy-records" | "desk-strategy-records" => &[
            "live_strategies",
            "exchange_ledger",
            "wallets",
            "positions",
            "recent_executions",
        ],
        "adm-exchange-ledger" => &[
            "exchange_ledger",
            "wallets",
            "venue_health",
            "instances",
            "live_strategies",
        ],
        "desk-exchange-ledger" => &[
            "exchange_ledger",
            "wallets",
            "venue_health",
        ],
        "adm-instances" => &[
            "instances",
            "live_strategies",
            "pool_conflicts",
            "account_pool_usage",
            "accounts",
            "fleet",
        ],
        "adm-market" => &[
            "books",
            "recent_opportunities",
            "subscriptions",
            "venue_health",
        ],
        "adm-funding" => &[
            "funding",
            "positions",
            "recent_opportunities",
            "books",
            "venue_health",
        ],
        "adm-users" => &["alerts", "venue_health"],
        "adm-system" => &["audit_logs", "risk", "venue_health"],
        "adm-precision" => &["venue_health"],
        "adm-leaderboard" => &["algorithm_stats"],
        "adm-quant-ml" | "desk-quant" => &["quant_feature_store", "data_lake"],
        "adm-accounts" => &["accounts", "account_pool_usage", "venue_health", "fleet"],
        "adm-rules" => &["rules", "accounts"],
        "adm-subscriptions" | "desk-ws" => &["subscriptions"],
        "adm-treasury" | "adm-hedge" => &[
            "treasury",
            "wallets",
            "inventory_skew",
            "positions",
            "exchange_ledger",
            "accounts",
            "dust",
        ],
        "adm-risk" | "adm-ceiling" | "adm-alerts" | "desk-shields" => &["venue_health", "alerts"],
        "adm-wallets" => &["wallets", "treasury", "venue_health", "positions"],
        "adm-catalog" => &["venue_health", "subscriptions"],
        "adm-backtest" => &["alpha_decay", "waterfall"],
        "adm-fleet" | "adm-placement" => &[
            "fleet",
            "cluster",
            "instances",
            "live_strategies",
            "pool_conflicts",
        ],
        "desk-fleet" => &["fleet"],
        "adm-cluster" | "desk-cluster" => &["cluster"],
        "adm-wizard" => &["treasury", "fleet", "venue_health", "accounts"],
        "desk-overview" => &[
            "treasury",
            "pnl_curve",
            "instances",
            "live_strategies",
            "pool_conflicts",
            "venue_health",
            "exchange_ledger",
            "waterfall",
            "fleet",
        ],
        "adm-opportunities" | "desk-opportunities" => &["recent_opportunities"],
        "desk-leaderboard" => &["algorithm_stats", "recent_opportunities"],
        "desk-market" => &["books"],
        "desk-funding" => &["funding"],
        "desk-derivatives" => &["positions", "wallets", "exchange_ledger"],
        "desk-oms" => &[
            "recent_executions",
            "dust",
            "discovered_triangles",
            "exchange_ledger",
        ],
        "desk-waterfall" => &["waterfall", "alpha_decay"],
        "desk-decay" => &["alpha_decay", "live_strategies"],
        _ => &["venue_health"],
    }
}

type BorrowedTopMap<'a> = HashMap<Cow<'a, str>, &'a RawValue>;

/// 从顶层 `&RawValue` 字典零 DOM 提取单调水位信封（缺失时安全回退默认值）。
fn parse_watermark_from_top_map(root: &BorrowedTopMap<'_>) -> WsEnvelopeWatermark {
    let boot_epoch_id = root
        .get("boot_epoch_id")
        .and_then(|v| serde_json::from_str::<String>(v.get()).ok())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "cp-epoch-0".to_string());
    let snapshot_seq = root
        .get("snapshot_seq")
        .and_then(|v| v.get().trim().parse::<u64>().ok())
        .unwrap_or(0);
    let generated_at_ms = root
        .get("generated_at_ms")
        .and_then(|v| v.get().trim().parse::<i64>().ok())
        .filter(|&ts| ts > 0)
        .unwrap_or_else(|| Utc::now().timestamp_millis());
    WsEnvelopeWatermark {
        boot_epoch_id,
        snapshot_seq,
        generated_at_ms,
    }
}

/// 从原始全量快照字符串提取顶层单调水位信封。
pub fn extract_raw_watermark(full_raw: &str) -> WsEnvelopeWatermark {
    serde_json::from_str::<BorrowedTopMap<'_>>(full_raw)
        .map(|root| parse_watermark_from_top_map(&root))
        .unwrap_or_else(|_| WsEnvelopeWatermark {
            boot_epoch_id: "cp-epoch-0".to_string(),
            snapshot_seq: 0,
            generated_at_ms: Utc::now().timestamp_millis(),
        })
}

/// 零重序列化写出按需裁剪后的局部 WebSocket JSON 帧（顶层强制注入 `boot_epoch_id / snapshot_seq / generated_at_ms`）。
struct RawScopedFrame<'a> {
    view: &'a str,
    boot_epoch_id: &'a str,
    snapshot_seq: u64,
    generated_at_ms: i64,
    stats: Option<&'a RawValue>,
    risk: Option<&'a RawValue>,
    entries: Vec<(&'a str, &'a RawValue)>,
}

impl Serialize for RawScopedFrame<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let cap = 5
            + usize::from(self.stats.is_some())
            + usize::from(self.risk.is_some())
            + self.entries.len();
        let mut map = serializer.serialize_map(Some(cap))?;
        map.serialize_entry("_partial", &true)?;
        map.serialize_entry("_view", self.view)?;
        map.serialize_entry("boot_epoch_id", self.boot_epoch_id)?;
        map.serialize_entry("snapshot_seq", &self.snapshot_seq)?;
        map.serialize_entry("generated_at_ms", &self.generated_at_ms)?;
        if let Some(st) = self.stats {
            map.serialize_entry("stats", st)?;
        }
        if let Some(rk) = self.risk {
            map.serialize_entry("risk", rk)?;
        }
        for &(k, raw_v) in &self.entries {
            map.serialize_entry(k, raw_v)?;
        }
        map.end()
    }
}

/// 基于零拷贝 `&RawValue` 字节切片计算当前视图关注数据的业务指纹，消除全量 DOM 解析与 `Value::to_string()` 重复序列化。
fn compute_scoped_business_hash(root: &BorrowedTopMap<'_>, view: &str, keys: &[&str]) -> u64 {
    let mut hasher = DefaultHasher::new();
    view.hash(&mut hasher);
    if let Some(stats_raw) = root.get("stats") {
        if let Ok(st) = serde_json::from_str::<BorrowedTopMap<'_>>(stats_raw.get()) {
            const CORE_STAT_KEYS: &[&str] = &[
                "execution_mode",
                "feed_mode",
                "config_version",
                "engine_paused",
                "trades_filled",
                "trades_rolled_back",
                "cumulative_pnl_usd",
                "cumulative_fees_usd",
                "open_positions_count",
                "unacknowledged_alerts_count",
            ];
            for &k in CORE_STAT_KEYS {
                if let Some(v) = st.get(k) {
                    k.hash(&mut hasher);
                    v.get().hash(&mut hasher);
                }
            }
            if keys.contains(&"recent_opportunities") {
                if let Some(v) = st.get("opportunities_detected") {
                    v.get().hash(&mut hasher);
                }
            }
        }
    }
    if let Some(rk) = root.get("risk") {
        rk.get().hash(&mut hasher);
    }
    for &k in keys {
        k.hash(&mut hasher);
        if let Some(v) = root.get(k) {
            v.get().hash(&mut hasher);
        }
    }
    hasher.finish()
}

fn build_scoped_ws_frame_with_watermark(
    full_raw: &str,
    view: &str,
    prev_hash: Option<u64>,
    force_send: bool,
) -> Option<(String, u64, WsEnvelopeWatermark)> {
    let root: BorrowedTopMap<'_> = serde_json::from_str(full_raw).ok()?;
    let wm = parse_watermark_from_top_map(&root);
    let keys = view_data_keys(view);
    let new_hash = compute_scoped_business_hash(&root, view, keys);
    if !force_send && prev_hash == Some(new_hash) {
        return None;
    }

    let mut entries = Vec::with_capacity(keys.len());
    for &k in keys {
        // `stats` 与 `risk` 已由信封顶层固定字段序列化，跳过重复键以防生成非法双键 JSON。
        if matches!(k, "stats" | "risk") {
            continue;
        }
        if let Some(&v) = root.get(k) {
            entries.push((k, v));
        }
    }
    let frame = RawScopedFrame {
        view,
        boot_epoch_id: &wm.boot_epoch_id,
        snapshot_seq: wm.snapshot_seq,
        generated_at_ms: wm.generated_at_ms,
        stats: root.get("stats").copied(),
        risk: root.get("risk").copied(),
        entries,
    };
    let payload = serde_json::to_string(&frame).ok()?;
    Some((payload, new_hash, wm))
}

/// 按前端当前展示页面零 DOM 切片裁剪全量快照并执行脏哈希去重；业务未变且非强制发送时返回 `None`。
pub fn build_scoped_ws_frame(
    full_raw: &str,
    view: &str,
    prev_hash: Option<u64>,
    force_send: bool,
) -> Option<(String, u64)> {
    build_scoped_ws_frame_with_watermark(full_raw, view, prev_hash, force_send)
        .map(|(payload, hash, _)| (payload, hash))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    /// 两端机会页订阅相同信号，累计次数单独变化也要推送，且每帧均携带顶层单调水位信封。
    #[test]
    fn opportunity_views_receive_signal_and_count_changes() {
        let mut data = serde_json::json!({
            "boot_epoch_id": "cp-epoch-test-1",
            "snapshot_seq": 42,
            "generated_at_ms": 1_710_000_000_000i64,
            "stats": {"opportunities_detected": 1},
            "recent_opportunities": [{"route_key":"maker_taker:OP"}],
            "wallets": [{"balance": 10}]
        });
        let view = "adm-opportunities";
        assert_eq!(view_data_keys(view), view_data_keys("desk-opportunities"));
        let (raw, hash) = build_scoped_ws_frame(&data.to_string(), view, None, true).unwrap();
        let frame: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(frame["boot_epoch_id"], "cp-epoch-test-1");
        assert_eq!(frame["snapshot_seq"], 42);
        assert_eq!(frame["generated_at_ms"], 1_710_000_000_000i64);
        assert_eq!(frame["recent_opportunities"], data["recent_opportunities"]);
        assert!(frame.get("wallets").is_none());
        assert!(build_scoped_ws_frame(&data.to_string(), view, Some(hash), false).is_none());
        data["stats"]["opportunities_detected"] = 2.into();
        let (_, next) = build_scoped_ws_frame(&data.to_string(), view, Some(hash), false).unwrap();
        data["recent_opportunities"] = serde_json::json!([]);
        assert!(build_scoped_ws_frame(&data.to_string(), view, Some(next), false).is_some());
    }

    /// 验证 `adm-overview` / `adm-global` 白名单包含 `exchange_ledger` 与 `waterfall`，且多连接共享单次序列化缓存与 3 拍心跳信封。
    #[test]
    fn overview_whitelist_shared_cache_and_3s_heartbeat_envelope() {
        for view in ["adm-overview", "adm-global"] {
            let keys = view_data_keys(view);
            assert!(keys.contains(&"exchange_ledger"));
            assert!(keys.contains(&"waterfall"));
        }

        let full = Arc::new(
            serde_json::json!({
                "boot_epoch_id": "cp-epoch-99",
                "snapshot_seq": 7,
                "generated_at_ms": 1_710_000_005_000i64,
                "stats": {"execution_mode": "live", "trades_filled": 3},
                "exchange_ledger": {"last_synced_at_ms": 123},
                "waterfall": {"gross_edge_usd": "12.5"}
            })
            .to_string(),
        );
        let cache = RwLock::new(ScopedSnapshotFrameCache::default());
        let mut c1 = WsScopedCursor::new(Some("adm-overview".into()));
        let mut c2 = WsScopedCursor::new(Some("adm-overview".into()));

        let f1 = c1
            .build_immediate_frame_cached(&full, &cache, 1_710_000_005_000)
            .unwrap();
        let f2 = c2
            .build_immediate_frame_cached(&full, &cache, 1_710_000_005_000)
            .unwrap();
        assert!(
            Arc::ptr_eq(&f1, &f2),
            "同视图多浏览器连接必须零拷贝共享同一份预序列化 Arc<str>"
        );
        let parsed: Value = serde_json::from_str(&f1).unwrap();
        assert_eq!(parsed["_partial"], true);
        assert_eq!(parsed["boot_epoch_id"], "cp-epoch-99");
        assert_eq!(parsed["snapshot_seq"], 7);
        assert_eq!(parsed["exchange_ledger"]["last_synced_at_ms"], 123);
        assert_eq!(parsed["waterfall"]["gross_edge_usd"], "12.5");

        assert!(c1
            .build_periodic_frame_cached(&full, &cache, 1_710_000_006_000)
            .is_none());
        assert!(c1
            .build_periodic_frame_cached(&full, &cache, 1_710_000_007_000)
            .is_none());
        let hb = c1
            .build_periodic_frame_cached(&full, &cache, 1_710_000_008_000)
            .expect("第 3 秒/第 3 拍必须发出轻量 _heartbeat 保活帧");
        let hb_val: Value = serde_json::from_str(&hb).unwrap();
        assert_eq!(hb_val["_heartbeat"], true);
        assert_eq!(hb_val["boot_epoch_id"], "cp-epoch-99");
        assert_eq!(hb_val["snapshot_seq"], 7);
        assert!(hb_val["generated_at_ms"].as_i64().unwrap() >= 1_710_000_008_000);
    }
}
