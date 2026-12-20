use std::borrow::Cow;
use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};

use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;

/// 客户端在切页时无需重连即可发送的按视图订阅控制帧最大视图标识长度。
const MAX_VIEW_ID_LEN: usize = 64;

/// 视图业务数据未发生变化时的保活心跳间隔帧数（10 帧 × 1.5s ≈ 15 秒发送一次轻量心跳）。
pub const WS_HEARTBEAT_UNCHANGED_TICKS: u32 = 10;

/// 客户端通过已建立的观测端 WebSocket 上行发送的唯一规范视图订阅切换指令（`{"op":"subscribe","view":"<view_id>"}`）。
#[derive(Debug, Deserialize)]
struct ClientWsControlMessage {
    op: String,
    #[serde(default)]
    view: Option<String>,
}

/// 单个只读观测 WebSocket 连接的按需订阅视图状态与增量脏哈希游标。
#[derive(Debug, Default)]
pub struct WsScopedCursor {
    active_view: Option<String>,
    last_view_hash: Option<u64>,
    unchanged_ticks: u32,
}

impl WsScopedCursor {
    /// 根据握手查询参数初始化单连接的按需视图游标（为空则退回全量推送兼容模式）。
    pub fn new(initial_view: Option<String>) -> Self {
        Self {
            active_view: initial_view,
            last_view_hash: None,
            unchanged_ticks: 0,
        }
    }

    /// 切换客户端当前展示页面并清空历史哈希，以便立即推送新页面的首帧快照。
    pub fn switch_view(&mut self, next_view: String) {
        self.active_view = Some(next_view);
        self.last_view_hash = None;
        self.unchanged_ticks = 0;
    }

    /// 生成首帧或切页后的立即推送帧。
    pub fn build_immediate_frame(&mut self, full_raw: &str) -> Option<String> {
        if full_raw.is_empty() {
            return None;
        }
        let Some(ref view_id) = self.active_view else {
            return Some(full_raw.to_string());
        };
        let (scoped, new_hash) =
            build_scoped_ws_frame(full_raw, view_id, self.last_view_hash, true)?;
        self.last_view_hash = Some(new_hash);
        self.unchanged_ticks = 0;
        Some(scoped)
    }

    /// 生成周期性推送帧：当前视图业务字段未变时返回 `None` 跳过推送，满 10 拍发送一次轻量保活帧。
    pub fn build_periodic_frame(&mut self, full_raw: &str) -> Option<String> {
        if full_raw.is_empty() {
            return None;
        }
        let Some(ref view_id) = self.active_view else {
            return Some(full_raw.to_string());
        };
        self.unchanged_ticks = self.unchanged_ticks.saturating_add(1);
        let force_heartbeat = self.unchanged_ticks >= WS_HEARTBEAT_UNCHANGED_TICKS;
        let (scoped, new_hash) =
            build_scoped_ws_frame(full_raw, view_id, self.last_view_hash, force_heartbeat)?;
        self.last_view_hash = Some(new_hash);
        self.unchanged_ticks = 0;
        Some(scoped)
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

/// 返回指定观测端页面所需的顶层快照数据字段集合（全局轻量状态 `stats` 与 `risk` 始终随帧附带）。
pub fn view_data_keys(view: &str) -> &'static [&'static str] {
    match view {
        "desk-live-monitor" | "adm-live-monitor" => &[
            "live_strategies",
            "exchange_ledger",
            "wallets",
            "positions",
            "recent_executions",
            "venue_health",
            "treasury",
        ],
        "desk-strategy-records" | "adm-strategy-records" => &[
            "live_strategies",
            "exchange_ledger",
            "wallets",
            "positions",
            "recent_executions",
        ],
        "desk-exchange-ledger" | "adm-exchange-ledger" => &[
            "exchange_ledger",
            "wallets",
            "venue_health",
        ],
        "desk-overview" | "adm-overview" => &[
            "treasury",
            "pnl_curve",
            "instances",
            "live_strategies",
            "venue_health",
        ],
        "desk-opportunities" | "adm-opportunities" => &["recent_opportunities"],
        "desk-leaderboard" | "adm-leaderboard" => &["algorithm_stats", "recent_opportunities"],
        "desk-quant" | "adm-quant-ml" => &["quant_feature_store", "data_lake"],
        "desk-market" | "adm-market" => &["books"],
        "desk-funding" | "adm-funding" => &["funding"],
        "desk-ws" | "adm-subscriptions" => &["subscriptions"],
        "desk-derivatives" | "adm-positions" => &[
            "positions",
            "wallets",
            "exchange_ledger",
            "strategy_labels",
        ],
        "desk-oms" | "adm-orders" => &[
            "strategy_labels",
            "recent_executions",
            "dust",
            "discovered_triangles",
            "exchange_ledger",
        ],
        "desk-waterfall" => &["waterfall", "alpha_decay"],
        "desk-decay" => &["alpha_decay"],
        "desk-shields" | "adm-risk" | "adm-alerts" => &["venue_health", "alerts"],
        "desk-fleet" | "adm-fleet" => &["fleet"],
        "desk-cluster" | "adm-cluster" => &["cluster"],
        "adm-treasury" => &["treasury", "wallets", "positions", "exchange_ledger"],
        "adm-users" | "adm-config" => &["venue_health", "alerts"],
        _ => &["venue_health"],
    }
}

type BorrowedTopMap<'a> = HashMap<Cow<'a, str>, &'a RawValue>;

#[derive(Deserialize, Serialize)]
struct StrategyLabelSlim<'a> {
    #[serde(borrow, default)]
    instance_id: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    name: Option<Cow<'a, str>>,
}

/// 零重序列化写出观测端局部 WebSocket JSON 帧（直接拼接 `&RawValue` 切片）。
struct RawDeskScopedFrame<'a> {
    view: &'a str,
    stats: Option<&'a RawValue>,
    risk: Option<&'a RawValue>,
    entries: Vec<(&'a str, &'a RawValue)>,
}

impl Serialize for RawDeskScopedFrame<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let cap = 2 + usize::from(self.stats.is_some()) + usize::from(self.risk.is_some()) + self.entries.len();
        let mut map = serializer.serialize_map(Some(cap))?;
        map.serialize_entry("_partial", &true)?;
        map.serialize_entry("_view", self.view)?;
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
        if let Some(v) = root.get(k) {
            v.get().hash(&mut hasher);
        }
    }
    hasher.finish()
}

/// 按观测端当前展示页面零 DOM 切片裁剪快照并执行脏哈希去重；业务内容未变且非强制心跳帧时返回 `None` 实现零字节发送。
pub fn build_scoped_ws_frame(
    full_raw: &str,
    view: &str,
    prev_hash: Option<u64>,
    force_send: bool,
) -> Option<(String, u64)> {
    let mut root: BorrowedTopMap<'_> = serde_json::from_str(full_raw).ok()?;
    let owned_labels = if matches!(view, "desk-derivatives" | "adm-positions" | "desk-oms" | "adm-orders") {
        root.remove("instances")
            .and_then(build_slim_strategy_labels_raw)
    } else {
        None
    };
    if let Some(ref labels_raw) = owned_labels {
        root.insert(Cow::Borrowed("strategy_labels"), labels_raw.as_ref());
    }

    let keys = view_data_keys(view);
    let new_hash = compute_scoped_business_hash(&root, view, keys);
    if !force_send && prev_hash == Some(new_hash) {
        return None;
    }

    let mut entries = Vec::with_capacity(keys.len());
    for &k in keys {
        if let Some(&v) = root.get(k) {
            entries.push((k, v));
        }
    }
    let frame = RawDeskScopedFrame {
        view,
        stats: root.get("stats").copied(),
        risk: root.get("risk").copied(),
        entries,
    };
    let payload = serde_json::to_string(&frame).ok()?;
    Some((payload, new_hash))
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
    fn scoped_ws_frame_filters_keys_and_skips_unchanged_ticks() {
        let raw_t1 = json!({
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
        let first = cursor.build_immediate_frame(&raw_t1).expect("initial frame");
        let v: Value = serde_json::from_str(&first).unwrap();
        assert_eq!(v["_partial"], true);
        assert_eq!(v["_view"], "desk-market");
        assert!(v.get("books").is_some());
        assert!(v.get("funding").is_none());

        // Uptime and market_updates_total change, but books do not -> skipped!
        let raw_t2 = raw_t1.replace("\"uptime_secs\":100", "\"uptime_secs\":101");
        assert!(cursor.build_periodic_frame(&raw_t2).is_none());

        // Switching view immediately emits new view's slice
        cursor.switch_view("desk-funding".to_string());
        let switched = cursor.build_immediate_frame(&raw_t2).expect("switched frame");
        let v2: Value = serde_json::from_str(&switched).unwrap();
        assert_eq!(v2["_view"], "desk-funding");
        assert!(v2.get("funding").is_some());
        assert!(v2.get("books").is_none());
    }
}
