use std::borrow::Cow;
use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use parking_lot::RwLock;
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;

/// 客户端在切页时无需重连即可发送的按视图订阅控制帧最大视图标识长度。
const MAX_VIEW_ID_LEN: usize = 64;

/// 面向浏览器的前端 Desk WS 保活心跳间隔（3 秒，统一由 `telemetry_handlers.rs` 轻量 `_heartbeat: true` 帧承担）。
pub const DESK_BROWSER_WS_HEARTBEAT_INTERVAL_SECS: u64 = 3;

/// 面向浏览器的前端 Desk WS 单帧发送超时上限（5 秒，防慢连接堆积内存）。
pub const DESK_BROWSER_WS_SEND_TIMEOUT_SECS: u64 = 5;

/// 客户端通过已建立的观测端 WebSocket 上行发送的唯一规范视图订阅切换指令（`{"op":"subscribe","view":"<view_id>"}`）。
#[derive(Debug, Deserialize)]
struct ClientWsControlMessage {
    op: String,
    #[serde(default)]
    view: Option<String>,
}

/// 单视图在特定 `(boot_epoch_id, snapshot_seq)` 水位下的零拷贝共享切片缓存项。
#[derive(Debug, Clone)]
pub struct CachedScopedFrame {
    pub payload: Arc<str>,
    pub business_hash: u64,
    pub boot_epoch_id: Option<String>,
}

struct ScopedEpochSeqBucket {
    boot_epoch_id: String,
    snapshot_seq: u64,
    frames_by_view: HashMap<String, CachedScopedFrame>,
}

/// 以 `(boot_epoch_id, snapshot_seq)` 为单调键的多客户端共享按视图切片帧缓存（`Arc<str>` 零拷贝复用）：
/// 当多个浏览器客户端同时订阅同一 `view` 时，每个 `(boot_epoch_id, snapshot_seq, view)` 仅执行 1 次 JSON 切片与哈希序列化，并在推进新 `snapshot_seq` 或切换 `boot_epoch_id` 时自动原地回收旧世代内存。
#[derive(Clone, Default)]
pub struct ScopedSnapshotFrameCache {
    inner: Arc<RwLock<Option<ScopedEpochSeqBucket>>>,
}

impl ScopedSnapshotFrameCache {
    /// 创建空的共享按纪元视图帧缓存。
    pub fn new() -> Self {
        Self::default()
    }

    /// 获取或构建当前快照针对指定 `view` 的共享 `Arc<str>` 帧与业务脏哈希。
    pub fn get_or_build(&self, full_raw: &str, view: &str) -> Option<CachedScopedFrame> {
        let root: BorrowedTopMap<'_> = serde_json::from_str(full_raw).ok()?;
        let watermark = extract_raw_watermark(&root);

        if let Some((ref epoch, seq)) = watermark {
            let guard = self.inner.read();
            if let Some(ref bucket) = *guard {
                if bucket.boot_epoch_id == *epoch && bucket.snapshot_seq == seq {
                    if let Some(hit) = bucket.frames_by_view.get(view) {
                        return Some(hit.clone());
                    }
                }
            }
        }

        let built = build_scoped_frame_from_root(
            root,
            view,
            watermark.as_ref().map(|(e, _)| e.clone()),
        )?;

        if let Some((epoch, seq)) = watermark {
            let mut guard = self.inner.write();
            match *guard {
                Some(ref mut bucket)
                    if bucket.boot_epoch_id == epoch && bucket.snapshot_seq == seq =>
                {
                    let entry = bucket
                        .frames_by_view
                        .entry(view.to_string())
                        .or_insert_with(|| built.clone());
                    return Some(entry.clone());
                }
                Some(ref mut bucket)
                    if bucket.boot_epoch_id != epoch || seq > bucket.snapshot_seq =>
                {
                    let mut map = HashMap::with_capacity(8);
                    map.insert(view.to_string(), built.clone());
                    *bucket = ScopedEpochSeqBucket {
                        boot_epoch_id: epoch,
                        snapshot_seq: seq,
                        frames_by_view: map,
                    };
                }
                None => {
                    let mut map = HashMap::with_capacity(8);
                    map.insert(view.to_string(), built.clone());
                    *guard = Some(ScopedEpochSeqBucket {
                        boot_epoch_id: epoch,
                        snapshot_seq: seq,
                        frames_by_view: map,
                    });
                }
                Some(_) => {
                    // 迟到旧 snapshot_seq 不回滚当前更高水位的共享缓存桶
                }
            }
        }

        Some(built)
    }
}

/// 单个只读观测 WebSocket 连接的按需订阅视图状态、纪元追踪与增量脏哈希游标。
#[derive(Debug, Default)]
pub struct WsScopedCursor {
    active_view: Option<String>,
    last_view_hash: Option<u64>,
    last_boot_epoch_id: Option<String>,
}

impl WsScopedCursor {
    /// 根据握手查询参数初始化单连接的按需视图游标（为空则退回全量推送兼容模式）。
    pub fn new(initial_view: Option<String>) -> Self {
        Self {
            active_view: initial_view,
            last_view_hash: None,
            last_boot_epoch_id: None,
        }
    }

    /// 切换客户端当前展示页面并清空历史哈希，以便立即推送新页面的首帧快照。
    pub fn switch_view(&mut self, next_view: String) {
        self.active_view = Some(next_view);
        self.last_view_hash = None;
    }

    /// 基于多客户端共享 `ScopedSnapshotFrameCache` 生成首帧或切页后的立即推送帧（`Arc<str>` 零拷贝共享）。
    pub fn build_immediate_frame_cached(
        &mut self,
        full_raw: &str,
        cache: &ScopedSnapshotFrameCache,
    ) -> Option<Arc<str>> {
        if full_raw.is_empty() {
            return None;
        }
        let Some(ref view_id) = self.active_view else {
            self.sync_unscoped_epoch(full_raw);
            return Some(Arc::<str>::from(full_raw));
        };
        let cached = cache.get_or_build(full_raw, view_id)?;
        if let Some(ref incoming_epoch) = cached.boot_epoch_id {
            if self.last_boot_epoch_id.as_deref() != Some(incoming_epoch.as_str()) {
                self.last_view_hash = None;
                self.last_boot_epoch_id = Some(incoming_epoch.clone());
            }
        }
        self.last_view_hash = Some(cached.business_hash);
        Some(cached.payload)
    }

    /// 基于多客户端共享 `ScopedSnapshotFrameCache` 生成周期性推送帧：
    /// - 检测到 `boot_epoch_id` 变化时立即清空 `last_view_hash` 并强制推送新纪元首帧，绝不被旧哈希吞帧；
    /// - 同一纪元内当前视图业务字段未变化时返回 `None` 零字节跳过（彻底废除每 2 秒强制重发整包业务切片的冗余逻辑）。
    pub fn build_periodic_frame_cached(
        &mut self,
        full_raw: &str,
        cache: &ScopedSnapshotFrameCache,
    ) -> Option<Arc<str>> {
        if full_raw.is_empty() {
            return None;
        }
        let Some(ref view_id) = self.active_view else {
            self.sync_unscoped_epoch(full_raw);
            return Some(Arc::<str>::from(full_raw));
        };
        let cached = cache.get_or_build(full_raw, view_id)?;
        let epoch_changed = match cached.boot_epoch_id.as_deref() {
            Some(incoming_epoch)
                if self.last_boot_epoch_id.as_deref() != Some(incoming_epoch) =>
            {
                self.last_view_hash = None;
                self.last_boot_epoch_id = Some(incoming_epoch.to_string());
                true
            }
            _ => false,
        };
        if !epoch_changed && self.last_view_hash == Some(cached.business_hash) {
            return None;
        }
        self.last_view_hash = Some(cached.business_hash);
        Some(cached.payload)
    }

    /// 单连接便捷立即帧构造器（供无需跨连接共享缓存的调用方与单测直接使用）。
    pub fn build_immediate_frame(&mut self, full_raw: &str) -> Option<String> {
        let local_cache = ScopedSnapshotFrameCache::new();
        self.build_immediate_frame_cached(full_raw, &local_cache)
            .map(|s| s.to_string())
    }

    /// 单连接便捷周期帧构造器（供无需跨连接共享缓存的调用方与单测直接使用）。
    pub fn build_periodic_frame(&mut self, full_raw: &str) -> Option<String> {
        let local_cache = ScopedSnapshotFrameCache::new();
        self.build_periodic_frame_cached(full_raw, &local_cache)
            .map(|s| s.to_string())
    }

    fn sync_unscoped_epoch(&mut self, full_raw: &str) {
        if let Ok(root) = serde_json::from_str::<BorrowedTopMap<'_>>(full_raw) {
            if let Some(ep) = extract_boot_epoch_id(&root) {
                if self.last_boot_epoch_id.as_deref() != Some(ep.as_str()) {
                    self.last_view_hash = None;
                    self.last_boot_epoch_id = Some(ep);
                }
            }
        }
    }

    /// 生成 3 秒定时轻量保活心跳 JSON 帧，确保每帧始终携带顶层 `boot_epoch_id`、`snapshot_seq` 与 `generated_at_ms`。
    pub fn build_heartbeat_frame(
        &self,
        boot_epoch_id: &str,
        snapshot_seq: u64,
        generated_at_ms: i64,
    ) -> String {
        match self.active_view.as_deref() {
            Some(view_id) => serde_json::json!({
                "_heartbeat": true,
                "_partial": true,
                "_view": view_id,
                "boot_epoch_id": boot_epoch_id,
                "snapshot_seq": snapshot_seq,
                "generated_at_ms": generated_at_ms,
            })
            .to_string(),
            None => serde_json::json!({
                "_heartbeat": true,
                "boot_epoch_id": boot_epoch_id,
                "snapshot_seq": snapshot_seq,
                "generated_at_ms": generated_at_ms,
            })
            .to_string(),
        }
    }
}

/// 解析客户端发来的规范 `{"op":"subscribe","view":"<view_id>"}` 控制帧（严格单一契约，拒绝旧版 `subscribe_view` 别名）。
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

/// 返回指定观测端页面所需的顶层快照数据字段集合（物理隔离只读观测网关仅匹配纯净 `desk-*` 视图，拒绝任何 `adm-*` 管理端视图分支；全局轻量状态 `stats` 与 `risk` 始终随帧附带）。
pub fn view_data_keys(view: &str) -> &'static [&'static str] {
    match view {
        "desk-live-monitor" => &[
            "live_strategies",
            "exchange_ledger",
            "wallets",
            "positions",
            "recent_executions",
            "venue_health",
            "treasury",
        ],
        "desk-strategy-records" => &[
            "live_strategies",
            "exchange_ledger",
            "wallets",
            "positions",
            "recent_executions",
        ],
        "desk-exchange-ledger" => &[
            "exchange_ledger",
            "wallets",
            "venue_health",
        ],
        "desk-overview" => &[
            "treasury",
            "pnl_curve",
            "instances",
            "live_strategies",
            "venue_health",
            "exchange_ledger",
            "waterfall",
            "fleet",
        ],
        "desk-opportunities" => &["recent_opportunities"],
        "desk-leaderboard" => &["algorithm_stats", "recent_opportunities"],
        "desk-quant" => &["quant_feature_store", "data_lake"],
        "desk-market" => &["books"],
        "desk-funding" => &["funding"],
        "desk-ws" => &["subscriptions"],
        "desk-derivatives" => &[
            "positions",
            "wallets",
            "exchange_ledger",
            "strategy_labels",
        ],
        "desk-oms" => &[
            "strategy_labels",
            "recent_executions",
            "dust",
            "discovered_triangles",
            "exchange_ledger",
        ],
        "desk-waterfall" => &["waterfall", "alpha_decay"],
        "desk-decay" => &["alpha_decay", "live_strategies"],
        "desk-shields" => &["venue_health", "alerts"],
        "desk-fleet" => &["fleet"],
        "desk-cluster" => &["cluster"],
        _ => &["venue_health"],
    }
}

type BorrowedTopMap<'a> = HashMap<Cow<'a, str>, &'a RawValue>;

fn extract_boot_epoch_id(root: &BorrowedTopMap<'_>) -> Option<String> {
    let raw = root.get("boot_epoch_id")?;
    serde_json::from_str::<String>(raw.get())
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn extract_raw_watermark(root: &BorrowedTopMap<'_>) -> Option<(String, u64)> {
    let epoch = extract_boot_epoch_id(root)?;
    let seq_raw = root.get("snapshot_seq")?;
    let seq = serde_json::from_str::<u64>(seq_raw.get()).ok()?;
    Some((epoch, seq))
}

#[derive(Deserialize, Serialize)]
struct StrategyLabelSlim<'a> {
    #[serde(borrow, default)]
    instance_id: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    name: Option<Cow<'a, str>>,
}

/// 零重序列化写出观测端局部 WebSocket JSON 帧（直接拼接 `&RawValue` 切片并强制附带顶层单调水位字段）。
struct RawDeskScopedFrame<'a> {
    view: &'a str,
    boot_epoch_id: Option<&'a RawValue>,
    snapshot_seq: Option<&'a RawValue>,
    generated_at_ms: Option<&'a RawValue>,
    stats: Option<&'a RawValue>,
    risk: Option<&'a RawValue>,
    entries: Vec<(&'a str, &'a RawValue)>,
}

impl Serialize for RawDeskScopedFrame<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let cap = 5
            + usize::from(self.stats.is_some())
            + usize::from(self.risk.is_some())
            + self.entries.len();
        let mut map = serializer.serialize_map(Some(cap))?;
        map.serialize_entry("_partial", &true)?;
        map.serialize_entry("_view", self.view)?;
        match self.boot_epoch_id {
            Some(v) => map.serialize_entry("boot_epoch_id", v)?,
            None => map.serialize_entry("boot_epoch_id", "desk-boot-init")?,
        }
        match self.snapshot_seq {
            Some(v) => map.serialize_entry("snapshot_seq", v)?,
            None => map.serialize_entry("snapshot_seq", &0u64)?,
        }
        match self.generated_at_ms {
            Some(v) => map.serialize_entry("generated_at_ms", v)?,
            None => map.serialize_entry(
                "generated_at_ms",
                &chrono::Utc::now().timestamp_millis(),
            )?,
        }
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

/// 提取精简版 `strategy_labels`（仅保留 `instance_id` 与 `name`），避免全量解析整棵快照 DOM。
fn build_slim_strategy_labels_raw(instances_raw: &RawValue) -> Option<Box<RawValue>> {
    let items: Vec<StrategyLabelSlim<'_>> = serde_json::from_str(instances_raw.get()).ok()?;
    let json_str = serde_json::to_string(&items).ok()?;
    RawValue::from_string(json_str).ok()
}

/// 基于零拷贝 `&RawValue` 字节切片计算当前观测视图关注数据的业务指纹，忽略每秒自增的 `uptime_secs` 与 `market_updates_total`。
fn compute_scoped_business_hash(
    root: &BorrowedTopMap<'_>,
    strategy_labels_override: Option<&RawValue>,
    view: &str,
    keys: &[&str],
) -> u64 {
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
            if matches!(view, "desk-opportunities" | "desk-leaderboard") {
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
        let raw_opt = if k == "strategy_labels" {
            strategy_labels_override.or_else(|| root.get(k).copied())
        } else {
            root.get(k).copied()
        };
        if let Some(v) = raw_opt {
            v.get().hash(&mut hasher);
        }
    }
    hasher.finish()
}

fn build_scoped_frame_from_root(
    mut root: BorrowedTopMap<'_>,
    view: &str,
    extracted_epoch: Option<String>,
) -> Option<CachedScopedFrame> {
    let boot_epoch_id = extracted_epoch.or_else(|| extract_boot_epoch_id(&root));
    let owned_labels = if matches!(view, "desk-derivatives" | "desk-oms") {
        root.remove("instances")
            .and_then(build_slim_strategy_labels_raw)
    } else {
        None
    };

    let keys = view_data_keys(view);
    let business_hash =
        compute_scoped_business_hash(&root, owned_labels.as_deref(), view, keys);
    let mut entries = Vec::with_capacity(keys.len());
    for &k in keys {
        let val_opt = if k == "strategy_labels" {
            owned_labels.as_deref().or_else(|| root.get(k).copied())
        } else {
            root.get(k).copied()
        };
        if let Some(v) = val_opt {
            entries.push((k, v));
        }
    }
    let frame = RawDeskScopedFrame {
        view,
        boot_epoch_id: root.get("boot_epoch_id").copied(),
        snapshot_seq: root.get("snapshot_seq").copied(),
        generated_at_ms: root.get("generated_at_ms").copied(),
        stats: root.get("stats").copied(),
        risk: root.get("risk").copied(),
        entries,
    };
    let payload = serde_json::to_string(&frame).ok()?;
    Some(CachedScopedFrame {
        payload: Arc::<str>::from(payload),
        business_hash,
        boot_epoch_id,
    })
}

/// 按观测端当前展示页面零 DOM 切片裁剪快照并执行脏哈希去重；业务内容未变且非强制首帧时返回 `None` 实现零字节发送。
pub fn build_scoped_ws_frame(
    full_raw: &str,
    view: &str,
    prev_hash: Option<u64>,
    force_send: bool,
) -> Option<(String, u64)> {
    let root: BorrowedTopMap<'_> = serde_json::from_str(full_raw).ok()?;
    let built = build_scoped_frame_from_root(root, view, None)?;
    if !force_send && prev_hash == Some(built.business_hash) {
        return None;
    }
    Some((built.payload.to_string(), built.business_hash))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    /// 风险和流水页面只接收实例名称与编号，名称更新触发新帧。
    #[test]
    fn position_and_execution_views_receive_only_strategy_labels() {
        for view in ["desk-derivatives", "desk-oms"] {
            let mut snapshot = json!({"instances":[{"instance_id":"a","name":"套利","account_ids":["x"]}]});
            let (raw, hash) = build_scoped_ws_frame(&snapshot.to_string(), view, None, false).unwrap();
            let frame: Value = serde_json::from_str(&raw).unwrap();
            assert!(frame.get("instances").is_none());
            assert_eq!(frame["strategy_labels"], json!([{"instance_id":"a","name":"套利"}]));
            snapshot["instances"][0]["name"] = json!("新名称");
            assert!(build_scoped_ws_frame(&snapshot.to_string(), view, Some(hash), false).is_some());
        }
    }

    #[test]
    fn scoped_ws_frame_filters_keys_and_never_resends_unchanged_business_slices() {
        let cache = ScopedSnapshotFrameCache::new();
        let raw_t1 = json!({
            "boot_epoch_id": "epoch-1",
            "snapshot_seq": 10,
            "generated_at_ms": 1780000000000i64,
            "stats": {
                "execution_mode": "live",
                "feed_mode": "live",
                "config_version": 2,
                "engine_paused": false,
                "uptime_secs": 100,
                "market_updates_total": 5000,
                "trades_filled": 0,
                "trades_rolled_back": 0,
                "cumulative_pnl_usd": "0",
                "cumulative_fees_usd": "0",
                "open_positions_count": 0,
                "unacknowledged_alerts_count": 0
            },
            "risk": { "circuit_breaker_active": false },
            "books": [{ "symbol": "ETH/USDT" }],
            "funding": [{ "symbol": "ETH/USDT", "rate": "0.0001" }]
        })
        .to_string();

        let mut cursor = WsScopedCursor::new(Some("desk-market".to_string()));
        let first = cursor
            .build_immediate_frame_cached(&raw_t1, &cache)
            .expect("initial frame");
        let v: Value = serde_json::from_str(&first).unwrap();
        assert_eq!(v["_partial"], true);
        assert_eq!(v["_view"], "desk-market");
        assert!(v.get("books").is_some());
        assert!(v.get("funding").is_none());

        // 连续多拍（包括超过旧 2 拍阈值）只要业务数据未变，绝不强制重发整包业务切片！
        for step in 1..=6u64 {
            let next_raw = json!({
                "boot_epoch_id": "epoch-1",
                "snapshot_seq": 10 + step,
                "generated_at_ms": 1780000000000i64 + (step as i64) * 1000,
                "stats": {
                    "execution_mode": "live",
                    "feed_mode": "live",
                    "config_version": 2,
                    "engine_paused": false,
                    "uptime_secs": 100 + step,
                    "market_updates_total": 5000 + step * 10,
                    "trades_filled": 0,
                    "trades_rolled_back": 0,
                    "cumulative_pnl_usd": "0",
                    "cumulative_fees_usd": "0",
                    "open_positions_count": 0,
                    "unacknowledged_alerts_count": 0
                },
                "risk": { "circuit_breaker_active": false },
                "books": [{ "symbol": "ETH/USDT" }],
                "funding": [{ "symbol": "ETH/USDT", "rate": "0.0001" }]
            })
            .to_string();
            assert!(
                cursor.build_periodic_frame_cached(&next_raw, &cache).is_none(),
                "Unchanged business slice at step {step} MUST NOT force-resend full payload"
            );
        }

        // Switching view immediately emits new view's slice
        cursor.switch_view("desk-funding".to_string());
        let switched = cursor
            .build_immediate_frame_cached(&raw_t1, &cache)
            .expect("switched frame");
        let v2: Value = serde_json::from_str(&switched).unwrap();
        assert_eq!(v2["_view"], "desk-funding");
        assert!(v2.get("funding").is_some());
        assert!(v2.get("books").is_none());
    }

    /// 验证：
    /// 1) `desk-overview` 白名单包含 `exchange_ledger`、`waterfall`、`fleet`；`desk-decay` 包含 `live_strategies`；
    /// 2) 多客户端订阅同一 `(boot_epoch_id, snapshot_seq)` 同一视图时零拷贝复用同一 `Arc<str>` 指针；
    /// 3) `boot_epoch_id` 切换后即使业务内容哈希完全相同，也绝不被旧哈希吞帧，立即强制推送新纪元首帧！
    #[test]
    fn desk_overview_and_decay_whitelists_shared_arc_cache_and_boot_epoch_reset() {
        let cache = ScopedSnapshotFrameCache::new();
        let snap_epoch_a = json!({
            "boot_epoch_id": "cp-epoch-alpha",
            "snapshot_seq": 42,
            "generated_at_ms": 1780000010000i64,
            "treasury": { "net_equity_usd": "100000" },
            "pnl_curve": [{ "ts": 1, "v": "0" }],
            "instances": [{ "instance_id": "s1" }],
            "live_strategies": [{ "instance_id": "s1", "stage": "production_live" }],
            "venue_health": [{ "exchange": "binance", "healthy": true }],
            "exchange_ledger": { "orders": [{ "id": "o1" }] },
            "waterfall": { "stages": [] },
            "fleet": { "online_workers_count": 2 },
            "alpha_decay": [{ "horizon_ms": 500 }],
            "books": [{ "symbol": "BTC/USDT" }]
        })
        .to_string();

        let mut c1 = WsScopedCursor::new(Some("desk-overview".to_string()));
        let mut c2 = WsScopedCursor::new(Some("desk-overview".to_string()));
        let f1 = c1
            .build_immediate_frame_cached(&snap_epoch_a, &cache)
            .expect("client 1 overview frame");
        let f2 = c2
            .build_immediate_frame_cached(&snap_epoch_a, &cache)
            .expect("client 2 overview frame");
        assert!(
            Arc::ptr_eq(&f1, &f2),
            "Multiple clients on same (boot_epoch_id, snapshot_seq, view) MUST share identical Arc<str> allocation"
        );

        let parsed_ov: Value = serde_json::from_str(&f1).unwrap();
        assert!(parsed_ov.get("exchange_ledger").is_some());
        assert!(parsed_ov.get("waterfall").is_some());
        assert!(parsed_ov.get("fleet").is_some());
        assert!(parsed_ov.get("books").is_none());

        let mut c_decay = WsScopedCursor::new(Some("desk-decay".to_string()));
        let f_decay = c_decay
            .build_immediate_frame_cached(&snap_epoch_a, &cache)
            .expect("decay frame");
        let parsed_decay: Value = serde_json::from_str(&f_decay).unwrap();
        assert!(parsed_decay.get("alpha_decay").is_some());
        assert!(parsed_decay.get("live_strategies").is_some());

        // 同纪元同业务数据不重发
        let snap_epoch_a_seq43 =
            snap_epoch_a.replace("\"snapshot_seq\":42", "\"snapshot_seq\":43");
        assert!(c1
            .build_periodic_frame_cached(&snap_epoch_a_seq43, &cache)
            .is_none());

        // 管控面重启进入新纪元 cp-epoch-beta（snapshot_seq 回退至 1，且业务切片内容与哈希完全一致）-> 必须清空旧哈希强制推送新纪元首帧！
        let snap_epoch_b_seq1 = snap_epoch_a
            .replace("\"cp-epoch-alpha\"", "\"cp-epoch-beta\"")
            .replace("\"snapshot_seq\":42", "\"snapshot_seq\":1");
        let epoch_b_frame = c1
            .build_periodic_frame_cached(&snap_epoch_b_seq1, &cache)
            .expect("New boot_epoch_id MUST clear last_view_hash and emit first frame immediately");
        let parsed_b: Value = serde_json::from_str(&epoch_b_frame).unwrap();
        assert_eq!(parsed_b["boot_epoch_id"], "cp-epoch-beta");
        assert_eq!(parsed_b["snapshot_seq"], 1);
    }

    /// R3 回归验证：物理清理全部废弃 `adm-*` 视图匹配分支后，任何 `adm-*` 视图请求均退化为最小只读 `venue_health` 兜底且不触发 `strategy_labels` 提取。
    #[test]
    fn r3_legacy_adm_view_branches_removed_from_desk_ws_scope() {
        for legacy_admin_view in [
            "adm-overview",
            "adm-live-monitor",
            "adm-treasury",
            "adm-positions",
            "adm-orders",
            "adm-users",
            "adm-config",
        ] {
            assert_eq!(
                view_data_keys(legacy_admin_view),
                &["venue_health"],
                "Desk gateway MUST NOT match legacy admin view {legacy_admin_view}"
            );
        }
        let snapshot = json!({
            "instances": [{"instance_id": "a", "name": "套利", "account_ids": ["x"]}],
            "treasury": {"net_equity_usd": "100000"},
            "venue_health": [{"exchange": "binance", "healthy": true}]
        })
        .to_string();
        let (raw, _) = build_scoped_ws_frame(&snapshot, "adm-positions", None, false).unwrap();
        let frame: Value = serde_json::from_str(&raw).unwrap();
        assert!(frame.get("strategy_labels").is_none());
        assert!(frame.get("treasury").is_none());
        assert!(frame.get("venue_health").is_some());
    }
}
