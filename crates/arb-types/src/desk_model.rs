//! 只读观测台（`arb-desk-api` / `desk-web`）编译期白名单视图模型（`DeskPublicExchangeLedger`）：
//! 从类型系统根源物理剥离 `account_id`、`shared_account_id`、加密账户列表与路由规则，彻底消除运行期 `Value::remove` 黑名单漏删隐患。

use std::sync::OnceLock;

use hmac::{Hmac, Mac};
use rand::rngs::OsRng;
use rand::RngCore;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use crate::fleet::{
    FailoverAuditEvent, FleetClusterSnapshot, NodeRiskQuota, PlacementPolicy,
    StrategyAssignmentLease, VenueLatencyProbe, WorkerNodeInfo, WorkerNodeStatus,
};
use crate::market::{ExchangeId, InstrumentType};
use crate::order::{
    ExchangeAccountLedgerStatus, ExchangeClosedPosition, ExchangeLedgerSnapshot,
    ExchangeSyncedOrder, ExchangeSyncedPosition, ExchangeSyncedTrade, ExecutionReport,
    ExecutionRole, ExecutionStatus, LegExecutionMicrostructure, LegExecutionResult,
    OrderDeliveryCertainty, RealizedLedgerPnl, Side,
};
use crate::strategy::StrategyKind;
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

/// 面向只读观测台（`DeskPublicReadModel` / 前端 Desk WS 帧）的顶层单调水位与进程纪元标识。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeskPublicSnapshotWatermark {
    /// 控制面当前进程启动生成的唯一纪元 ID（用于前端检测控制面重启并重置本地增量状态）。
    pub boot_epoch_id: String,
    /// 当前进程纪元内严格单调递增的快照序列号。
    pub snapshot_seq: u64,
    /// 快照或保活帧生成的服务端 UTC 毫秒时间戳。
    pub generated_at_ms: i64,
}

fn desk_uid_hmac_key() -> &'static [u8; 32] {
    static DESK_HMAC_KEY: OnceLock<[u8; 32]> = OnceLock::new();
    DESK_HMAC_KEY.get_or_init(|| {
        if let Ok(salt) = std::env::var("ARB_DESK_UID_SALT")
            .or_else(|_| std::env::var("ARB_CLUSTER_SECRET"))
        {
            let trimmed = salt.trim();
            if trimmed.len() >= 16 {
                let mut mac = <HmacSha256 as Mac>::new_from_slice(b"arb_desk_uid_salt_kdf_v2")
                    .expect("valid HMAC salt");
                mac.update(trimmed.as_bytes());
                let digest = mac.finalize().into_bytes();
                let mut out = [0u8; 32];
                out.copy_from_slice(&digest);
                return out;
            }
        }
        let mut random_key = [0u8; 32];
        OsRng
            .try_fill_bytes(&mut random_key)
            .expect("OS CSPRNG must be available for Desk UID anonymization");
        random_key
    })
}

/// 使用高熵密钥驱动的 `HMAC-SHA256` 将内部含 `account_id`、链上钱包地址或原始订单号的标识单向脱敏为不可逆公开 ID，阻断彩虹表反推。
pub fn anonymize_desk_uid(prefix: &str, raw_uid: &str) -> String {
    let mut mac =
        <HmacSha256 as Mac>::new_from_slice(desk_uid_hmac_key()).expect("valid 32-byte key");
    mac.update(b"arb_desk_public_uid_v2:");
    mac.update(prefix.as_bytes());
    mac.update(b":");
    mac.update(raw_uid.as_bytes());
    let digest = mac.finalize().into_bytes();
    format!("{}-{}", prefix, hex::encode(&digest[..10]))
}

/// 将任意可能包含子账户线索（如 `live::<venue>::<account_id>::...`、`oms-kline-...`、`::` 或链上地址）的策略实例标识单向确定性 HMAC 脱敏。
pub fn scrub_desk_instance_id(instance_id: &str) -> String {
    let trimmed = instance_id.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.starts_with("kl-")
        && trimmed.len() == 23
        && trimmed[3..].bytes().all(|b| b.is_ascii_hexdigit())
    {
        return trimmed.to_string();
    }
    let lc = trimmed.to_ascii_lowercase();
    if trimmed.starts_with("live::")
        || trimmed.starts_with(crate::fleet::KLINE_OMS_INSTANCE_PREFIX)
        || trimmed.contains("::")
        || lc.contains("0x")
        || lc.contains("subacc")
        || lc.contains("acct")
        || lc.contains("account")
    {
        return anonymize_desk_uid("kl", trimmed);
    }
    scrub_desk_text(trimmed)
}

/// 在 `kline_oms:<instance_id>:<tail>` 子串切片（从 `<instance_id>` 首字节起）中定位 `<instance_id>` 结束的单冒号偏移（自动跳过 `live::...::...` 内部双冒号）。
pub fn find_kline_oms_instance_end_colon(after_prefix: &str) -> Option<usize> {
    let tok_end = after_prefix
        .find(|c: char| c.is_whitespace() || matches!(c, ',' | ';' | ')' | ']' | '"' | '\''))
        .unwrap_or(after_prefix.len());
    let token = &after_prefix[..tok_end];
    let bytes = token.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b':' {
            if i + 1 < bytes.len() && bytes[i + 1] == b':' {
                i += 2;
                continue;
            }
            return (i > 0).then_some(i);
        }
        i += 1;
    }
    None
}

/// 将任意自由文本中所有（含句首与句中内嵌）`kline_oms:<instance_id>:` 路由段的 `<instance_id>` 按给定脱敏闭包原地替换。
pub fn scrub_all_kline_oms_routes_in_text(
    raw: &str,
    mut scrub_inst: impl FnMut(&str) -> String,
) -> String {
    if !raw.contains(crate::fleet::KLINE_OMS_ROUTE_PREFIX) {
        return raw.to_string();
    }
    let mut current = raw.to_string();
    let prefix = crate::fleet::KLINE_OMS_ROUTE_PREFIX;
    let mut search_from = 0usize;
    while search_from < current.len() {
        let Some(rel) = current[search_from..].find(prefix) else {
            break;
        };
        let inst_start = search_from + rel + prefix.len();
        if let Some(inst_len) = find_kline_oms_instance_end_colon(&current[inst_start..]) {
            let inst_end = inst_start + inst_len;
            let scrubbed = scrub_inst(&current[inst_start..inst_end]);
            current.replace_range(inst_start..inst_end, &scrubbed);
            search_from = inst_start + scrubbed.len() + 1;
        } else {
            search_from = inst_start;
        }
    }
    current
}

/// 扫描并单向 HMAC 脱敏自由文本中的全部 `0x` 链上钱包/合约/交易哈希（`>= 40` 位十六进制）、`live::...` 内部实例标识及句首/句中全部 `kline_oms:<instance_id>:` 路由段。
pub fn scrub_desk_text(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    let mut current = scrub_all_kline_oms_routes_in_text(raw, scrub_desk_instance_id);
    // 1. 脱敏任何内嵌的 `live::[^\s,;)"]+` 内部实例标识
    while let Some(pos) = current.find("live::") {
        let end = current[pos..]
            .find(|c: char| c.is_whitespace() || matches!(c, ',' | ';' | ')' | ']' | '"' | '\''))
            .map(|rel| pos + rel)
            .unwrap_or(current.len());
        let token = &current[pos..end];
        let replacement = anonymize_desk_uid("kl", token);
        current.replace_range(pos..end, &replacement);
    }
    // 2. 脱敏任何内嵌的 `0x` + 40..=64 位十六进制链上地址/哈希
    let bytes = current.as_bytes();
    let mut out = String::with_capacity(current.len());
    let mut idx = 0usize;
    while idx < bytes.len() {
        if idx + 42 <= bytes.len()
            && bytes[idx] == b'0'
            && (bytes[idx + 1] == b'x' || bytes[idx + 1] == b'X')
        {
            let mut hex_end = idx + 2;
            while hex_end < bytes.len() && bytes[hex_end].is_ascii_hexdigit() {
                hex_end += 1;
            }
            let hex_len = hex_end - (idx + 2);
            if (40..=64).contains(&hex_len) {
                let matched = &current[idx..hex_end];
                out.push_str(&anonymize_desk_uid(
                    "addr",
                    &matched.to_ascii_lowercase(),
                ));
                idx = hex_end;
                continue;
            }
        }
        let ch = current[idx..].chars().next().expect("valid UTF-8 char boundary");
        out.push(ch);
        idx += ch.len_utf8();
    }
    out
}

/// 面向只读观测端的单腿成交回报白名单 DTO（编译期物理不含 `account_id` 字段，订单号经 HMAC 单向脱敏）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeskPublicLegExecutionResult {
    pub leg_index: usize,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub side: Side,
    pub requested_qty: Decimal,
    pub filled_qty: Decimal,
    pub avg_fill_price: Decimal,
    pub fee_usd: Decimal,
    pub authoritative_fee_usd: Option<Decimal>,
    pub fee_in_base_qty: Decimal,
    pub quote_to_usd_fx: Option<Decimal>,
    pub success: bool,
    pub is_rollback: bool,
    pub certainty: OrderDeliveryCertainty,
    #[serde(default)]
    pub client_order_id: String,
    pub exchange_order_id: Option<String>,
    pub error: Option<String>,
    pub latency_us: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_microstructure: Option<LegExecutionMicrostructure>,
}

impl From<&LegExecutionResult> for DeskPublicLegExecutionResult {
    fn from(leg: &LegExecutionResult) -> Self {
        Self {
            leg_index: leg.leg_index,
            exchange: leg.exchange,
            symbol: leg.symbol.clone(),
            instrument: leg.instrument,
            side: leg.side,
            requested_qty: leg.requested_qty,
            filled_qty: leg.filled_qty,
            avg_fill_price: leg.avg_fill_price,
            fee_usd: leg.fee_usd,
            authoritative_fee_usd: leg.authoritative_fee_usd,
            fee_in_base_qty: leg.fee_in_base_qty,
            quote_to_usd_fx: leg.quote_to_usd_fx,
            success: leg.success,
            is_rollback: leg.is_rollback,
            certainty: leg.certainty,
            client_order_id: if leg.client_order_id.trim().is_empty() {
                String::new()
            } else {
                anonymize_desk_uid("cid", &leg.client_order_id)
            },
            exchange_order_id: leg.exchange_order_id.as_deref().map(|oid| {
                if oid.trim().is_empty() {
                    String::new()
                } else {
                    anonymize_desk_uid("oid", oid)
                }
            }),
            error: leg.error.as_deref().map(scrub_desk_text),
            latency_us: leg.latency_us,
            execution_microstructure: leg.execution_microstructure.clone(),
        }
    }
}

/// 面向只读观测端的执行回报白名单 DTO（全腿物理剥离 `account_id`，`execution_instance_id` 与备注均经单向脱敏）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeskPublicExecutionReport {
    pub schema_version: u32,
    pub execution_instance_id: Option<String>,
    pub execution_id: Uuid,
    pub opportunity_id: Uuid,
    pub round_trip_id: Uuid,
    pub execution_role: ExecutionRole,
    pub cost_model_version: Option<String>,
    pub strategy: StrategyKind,
    pub summary: String,
    pub status: ExecutionStatus,
    pub notional_usd: Decimal,
    pub calibrated_ev_usd: Option<Decimal>,
    pub realized_pnl_usd: Decimal,
    pub total_fees_usd: Decimal,
    pub leg_results: Vec<DeskPublicLegExecutionResult>,
    pub rollback_results: Vec<DeskPublicLegExecutionResult>,
    pub total_latency_us: u64,
    pub timestamp_ms: i64,
    pub notes: String,
}

impl From<&ExecutionReport> for DeskPublicExecutionReport {
    fn from(rep: &ExecutionReport) -> Self {
        Self {
            schema_version: rep.schema_version,
            execution_instance_id: rep
                .execution_instance_id
                .as_deref()
                .map(scrub_desk_instance_id),
            execution_id: rep.execution_id,
            opportunity_id: rep.opportunity_id,
            round_trip_id: rep.round_trip_id,
            execution_role: rep.execution_role,
            cost_model_version: rep.cost_model_version.clone(),
            strategy: rep.strategy,
            summary: scrub_desk_text(&rep.summary),
            status: rep.status,
            notional_usd: rep.notional_usd,
            calibrated_ev_usd: rep.calibrated_ev_usd,
            realized_pnl_usd: rep.realized_pnl_usd,
            total_fees_usd: rep.total_fees_usd,
            leg_results: rep
                .leg_results
                .iter()
                .map(DeskPublicLegExecutionResult::from)
                .collect(),
            rollback_results: rep
                .rollback_results
                .iter()
                .map(DeskPublicLegExecutionResult::from)
                .collect(),
            total_latency_us: rep.total_latency_us,
            timestamp_ms: rep.timestamp_ms,
            notes: scrub_desk_text(&rep.notes),
        }
    }
}

/// 面向只读观测端的单笔脱敏委托记录（编译期物理不含 `account_id` 字段）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeskPublicOrder {
    pub uid: String,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub order_id: String,
    pub client_order_id: String,
    pub side: Side,
    pub order_type: String,
    pub status: String,
    pub price: Decimal,
    pub avg_fill_price: Decimal,
    pub orig_qty: Decimal,
    pub executed_qty: Decimal,
    pub notional_usd: Decimal,
    pub reduce_only: bool,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

impl From<&ExchangeSyncedOrder> for DeskPublicOrder {
    fn from(o: &ExchangeSyncedOrder) -> Self {
        Self {
            uid: anonymize_desk_uid("do", &o.uid),
            exchange: o.exchange,
            symbol: o.symbol.clone(),
            instrument: o.instrument,
            order_id: if o.order_id.is_empty() {
                String::new()
            } else {
                anonymize_desk_uid("oid", &o.order_id)
            },
            client_order_id: if o.client_order_id.is_empty() {
                String::new()
            } else {
                anonymize_desk_uid("cid", &o.client_order_id)
            },
            side: o.side,
            order_type: o.order_type.clone(),
            status: o.status.clone(),
            price: o.price,
            avg_fill_price: o.avg_fill_price,
            orig_qty: o.orig_qty,
            executed_qty: o.executed_qty,
            notional_usd: o.notional_usd,
            reduce_only: o.reduce_only,
            created_at_ms: o.created_at_ms,
            updated_at_ms: o.updated_at_ms,
        }
    }
}

/// 面向只读观测端的单笔脱敏成交记录（编译期物理不含 `account_id` 字段）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeskPublicTrade {
    pub uid: String,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub trade_id: String,
    pub order_id: String,
    pub side: Side,
    pub role: String,
    pub price: Decimal,
    pub qty: Decimal,
    pub quote_qty_usd: Decimal,
    pub fee: Decimal,
    pub fee_asset: String,
    pub realized_pnl_usd: Decimal,
    pub timestamp_ms: i64,
}

impl From<&ExchangeSyncedTrade> for DeskPublicTrade {
    fn from(t: &ExchangeSyncedTrade) -> Self {
        Self {
            uid: anonymize_desk_uid("dt", &t.uid),
            exchange: t.exchange,
            symbol: t.symbol.clone(),
            instrument: t.instrument,
            trade_id: if t.trade_id.is_empty() {
                String::new()
            } else {
                anonymize_desk_uid("tid", &t.trade_id)
            },
            order_id: if t.order_id.is_empty() {
                String::new()
            } else {
                anonymize_desk_uid("oid", &t.order_id)
            },
            side: t.side,
            role: t.role.clone(),
            price: t.price,
            qty: t.qty,
            quote_qty_usd: t.quote_qty_usd,
            fee: t.fee,
            fee_asset: t.fee_asset.clone(),
            realized_pnl_usd: t.realized_pnl_usd,
            timestamp_ms: t.timestamp_ms,
        }
    }
}

/// 面向只读观测端的单条脱敏在途合约仓位（编译期物理不含 `account_id` 字段）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeskPublicPosition {
    pub uid: String,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub direction: String,
    pub quantity: Decimal,
    pub notional_usd: Decimal,
    pub entry_price: Decimal,
    pub mark_price: Decimal,
    pub liquidation_price: Option<Decimal>,
    pub unrealized_pnl_usd: Decimal,
    pub cumulative_funding_usd: Decimal,
    pub leverage: Decimal,
    pub margin_mode: String,
    pub margin_used_usd: Decimal,
    pub updated_at_ms: i64,
}

impl From<&ExchangeSyncedPosition> for DeskPublicPosition {
    fn from(p: &ExchangeSyncedPosition) -> Self {
        Self {
            uid: anonymize_desk_uid("dp", &p.uid),
            exchange: p.exchange,
            symbol: p.symbol.clone(),
            instrument: p.instrument,
            direction: p.direction.clone(),
            quantity: p.quantity,
            notional_usd: p.notional_usd,
            entry_price: p.entry_price,
            mark_price: p.mark_price,
            liquidation_price: p.liquidation_price,
            unrealized_pnl_usd: p.unrealized_pnl_usd,
            cumulative_funding_usd: p.cumulative_funding_usd,
            leverage: p.leverage,
            margin_mode: p.margin_mode.clone(),
            margin_used_usd: p.margin_used_usd,
            updated_at_ms: p.updated_at_ms,
        }
    }
}

/// 面向只读观测端的单条脱敏历史平仓归档记录（编译期物理不含 `account_id` 字段）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeskPublicClosedPosition {
    pub uid: String,
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub direction: String,
    pub closed_qty: Decimal,
    pub notional_usd: Decimal,
    pub entry_price: Decimal,
    pub exit_price: Decimal,
    pub realized_pnl_usd: Decimal,
    pub cumulative_funding_usd: Decimal,
    pub close_reason: String,
    pub opened_at_ms: i64,
    pub closed_at_ms: i64,
}

impl From<&ExchangeClosedPosition> for DeskPublicClosedPosition {
    fn from(c: &ExchangeClosedPosition) -> Self {
        Self {
            uid: anonymize_desk_uid("dc", &c.uid),
            exchange: c.exchange,
            symbol: c.symbol.clone(),
            instrument: c.instrument,
            direction: c.direction.clone(),
            closed_qty: c.closed_qty,
            notional_usd: c.notional_usd,
            entry_price: c.entry_price,
            exit_price: c.exit_price,
            realized_pnl_usd: c.realized_pnl_usd,
            cumulative_funding_usd: c.cumulative_funding_usd,
            close_reason: c.close_reason.clone(),
            opened_at_ms: c.opened_at_ms,
            closed_at_ms: c.closed_at_ms,
        }
    }
}

/// 面向只读观测端的交易所级账本同步状态（编译期物理不含 `account_id` 字段）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeskPublicVenueLedgerStatus {
    pub exchange: ExchangeId,
    pub last_synced_at_ms: i64,
    pub sync_ok: bool,
    pub open_orders_count: usize,
    pub synced_orders_count: usize,
    pub synced_trades_count: usize,
    pub open_positions_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_wallet_balance_usd: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_equity_usd: Option<Decimal>,
    pub error_message: Option<String>,
}

impl From<&ExchangeAccountLedgerStatus> for DeskPublicVenueLedgerStatus {
    fn from(s: &ExchangeAccountLedgerStatus) -> Self {
        Self {
            exchange: s.exchange,
            last_synced_at_ms: s.last_synced_at_ms,
            sync_ok: s.sync_ok,
            open_orders_count: s.open_orders_count,
            synced_orders_count: s.synced_orders_count,
            synced_trades_count: s.synced_trades_count,
            open_positions_count: s.open_positions_count,
            perp_wallet_balance_usd: s.perp_wallet_balance_usd,
            perp_equity_usd: s.perp_equity_usd,
            error_message: s.error_message.as_deref().map(scrub_desk_text),
        }
    }
}

/// 面向只读观测端的编译期白名单交易所总账快照。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DeskPublicExchangeLedger {
    pub realized_pnl: Option<RealizedLedgerPnl>,
    pub last_synced_at_ms: i64,
    pub open_orders_count: usize,
    pub total_orders_count: usize,
    pub total_trades_count: usize,
    pub open_positions_count: usize,
    pub total_position_notional_usd: Decimal,
    pub total_unrealized_pnl_usd: Decimal,
    pub total_realized_pnl_usd: Decimal,
    pub total_fees_usd: Decimal,
    pub account_statuses: Vec<DeskPublicVenueLedgerStatus>,
    pub positions: Vec<DeskPublicPosition>,
    pub closed_positions: Vec<DeskPublicClosedPosition>,
    pub orders: Vec<DeskPublicOrder>,
    pub trades: Vec<DeskPublicTrade>,
}

impl From<&ExchangeLedgerSnapshot> for DeskPublicExchangeLedger {
    fn from(src: &ExchangeLedgerSnapshot) -> Self {
        Self {
            realized_pnl: src.realized_pnl.clone(),
            last_synced_at_ms: src.last_synced_at_ms,
            open_orders_count: src.open_orders_count,
            total_orders_count: src.total_orders_count,
            total_trades_count: src.total_trades_count,
            open_positions_count: src.open_positions_count,
            total_position_notional_usd: src.total_position_notional_usd,
            total_unrealized_pnl_usd: src.total_unrealized_pnl_usd,
            total_realized_pnl_usd: src.total_realized_pnl_usd,
            total_fees_usd: src.total_fees_usd,
            account_statuses: src
                .account_statuses
                .iter()
                .map(DeskPublicVenueLedgerStatus::from)
                .collect(),
            positions: src.positions.iter().map(DeskPublicPosition::from).collect(),
            closed_positions: src
                .closed_positions
                .iter()
                .map(DeskPublicClosedPosition::from)
                .collect(),
            orders: src.orders.iter().map(DeskPublicOrder::from).collect(),
            trades: src.trades.iter().map(DeskPublicTrade::from).collect(),
        }
    }
}

/// 脱敏工作节点主机名，清除裸 IP 字面量与云主机私网主机名（如 `ip-10-0-1-8`），仅向只读观测端暴露节点逻辑标识。
pub fn scrub_desk_worker_hostname(hostname: &str, fallback_node_id: &str) -> String {
    let trimmed = hostname.trim();
    if trimmed.is_empty() {
        return fallback_node_id.to_string();
    }
    let host_without_port = trimmed.split(':').next().unwrap_or(trimmed);
    if trimmed.parse::<std::net::IpAddr>().is_ok()
        || host_without_port.parse::<std::net::IpAddr>().is_ok()
    {
        return fallback_node_id.to_string();
    }
    let lc = trimmed.to_ascii_lowercase();
    if lc == "localhost"
        || lc.starts_with("ip-10-")
        || lc.starts_with("ip-172-")
        || lc.starts_with("ip-192-168-")
        || lc.contains(".internal")
        || lc.contains(".local")
    {
        return fallback_node_id.to_string();
    }
    trimmed.to_string()
}

/// 面向只读观测端的对账偏差明细白名单 DTO（编译期物理不含 `account_id` 字段）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeskPublicReconciliationDriftItem {
    pub exchange: ExchangeId,
    pub asset: String,
    pub local_ledger_qty: Decimal,
    pub exchange_reported_qty: Decimal,
    pub drift_qty: Decimal,
    pub drift_usd: Decimal,
}

/// 面向只读观测端的对账报告白名单 DTO（`status` 强制经 `scrub_desk_text` 脱敏，编译期零 `account_id`）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeskPublicReconciliationReport {
    pub checked_at_ms: i64,
    pub status: String,
    pub total_accounts_checked: usize,
    pub max_drift_usd: Decimal,
    pub drifts: Vec<DeskPublicReconciliationDriftItem>,
}

impl DeskPublicReconciliationReport {
    /// 构造经状态文本脱敏与零 `account_id` 偏差裁剪的公开对账报告。
    pub fn new(
        checked_at_ms: i64,
        status: &str,
        total_accounts_checked: usize,
        max_drift_usd: Decimal,
        drifts: Vec<DeskPublicReconciliationDriftItem>,
    ) -> Self {
        Self {
            checked_at_ms,
            status: scrub_desk_text(status),
            total_accounts_checked,
            max_drift_usd,
            drifts,
        }
    }
}

/// 面向只读观测端的节点风险配额白名单 DTO（`global_kill_reason` 强制经 `scrub_desk_text` 脱敏）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeskPublicNodeRiskQuota {
    pub max_order_notional_usd: Decimal,
    pub allocated_exposure_quota_usd: Decimal,
    pub allocated_drawdown_budget_usd: Decimal,
    #[serde(default)]
    pub global_trading_paused: bool,
    pub global_kill_switch: bool,
    pub global_kill_reason: Option<String>,
}

impl From<&NodeRiskQuota> for DeskPublicNodeRiskQuota {
    fn from(q: &NodeRiskQuota) -> Self {
        Self {
            max_order_notional_usd: q.max_order_notional_usd,
            allocated_exposure_quota_usd: q.allocated_exposure_quota_usd,
            allocated_drawdown_budget_usd: q.allocated_drawdown_budget_usd,
            global_trading_paused: q.global_trading_paused,
            global_kill_switch: q.global_kill_switch,
            global_kill_reason: q.global_kill_reason.as_deref().map(scrub_desk_text),
        }
    }
}

/// 面向只读观测端的工作节点运行态白名单 DTO（`assigned_instance_ids` 与 `active_exposure_instance_ids` 强制 `scrub_desk_instance_id`，`risk_quota.global_kill_reason` 强制 `scrub_desk_text`）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeskPublicWorkerNodeInfo {
    pub node_id: String,
    pub hostname: String,
    pub region: String,
    pub zone: String,
    pub listen_addr: String,
    pub status: WorkerNodeStatus,
    pub worker_shards: usize,
    pub cpu_usage_pct: Decimal,
    pub memory_mb: u64,
    pub active_ws_streams: usize,
    pub venue_latencies: Vec<VenueLatencyProbe>,
    pub tags: Vec<String>,
    pub assigned_instance_ids: Vec<String>,
    pub lease_epoch: u64,
    pub lease_expires_at_ms: i64,
    pub last_heartbeat_ms: i64,
    pub registered_at_ms: i64,
    pub risk_quota: DeskPublicNodeRiskQuota,
    pub processed_ticks_total: u64,
    pub opportunities_total: u64,
    pub fills_total: u64,
    pub realized_pnl_usd: Decimal,
    pub current_exposure_usd: Decimal,
    pub outbox_buffered: usize,
    #[serde(default)]
    pub in_flight_legs: usize,
    #[serde(default)]
    pub active_exposure_instance_ids: Vec<String>,
    pub binary_version: String,
}

impl From<&WorkerNodeInfo> for DeskPublicWorkerNodeInfo {
    fn from(n: &WorkerNodeInfo) -> Self {
        Self {
            node_id: n.node_id.clone(),
            hostname: scrub_desk_worker_hostname(&n.hostname, &n.node_id),
            region: n.region.clone(),
            zone: n.zone.clone(),
            listen_addr: "cluster-internal".to_string(),
            status: n.status,
            worker_shards: n.worker_shards,
            cpu_usage_pct: n.cpu_usage_pct,
            memory_mb: n.memory_mb,
            active_ws_streams: n.active_ws_streams,
            venue_latencies: n.venue_latencies.clone(),
            tags: n.tags.iter().map(|t| scrub_desk_text(t)).collect(),
            assigned_instance_ids: n
                .assigned_instance_ids
                .iter()
                .map(|id| scrub_desk_instance_id(id))
                .collect(),
            lease_epoch: n.lease_epoch,
            lease_expires_at_ms: n.lease_expires_at_ms,
            last_heartbeat_ms: n.last_heartbeat_ms,
            registered_at_ms: n.registered_at_ms,
            risk_quota: DeskPublicNodeRiskQuota::from(&n.risk_quota),
            processed_ticks_total: n.processed_ticks_total,
            opportunities_total: n.opportunities_total,
            fills_total: n.fills_total,
            realized_pnl_usd: n.realized_pnl_usd,
            current_exposure_usd: n.current_exposure_usd,
            outbox_buffered: n.outbox_buffered,
            in_flight_legs: n.in_flight_legs,
            active_exposure_instance_ids: n
                .active_exposure_instance_ids
                .iter()
                .map(|id| scrub_desk_instance_id(id))
                .collect(),
            binary_version: n.binary_version.clone(),
        }
    }
}

/// 面向只读观测端的故障切换审计事件白名单 DTO（`instance_id` 强制 `scrub_desk_instance_id`，`strategy_name` 与 `trigger_reason` 强制 `scrub_desk_text`）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeskPublicFailoverAuditEvent {
    pub event_id: Uuid,
    pub timestamp_ms: i64,
    pub instance_id: String,
    pub strategy_name: String,
    pub from_node_id: String,
    pub to_node_id: String,
    pub new_lease_epoch: u64,
    pub trigger_reason: String,
}

impl From<&FailoverAuditEvent> for DeskPublicFailoverAuditEvent {
    fn from(ev: &FailoverAuditEvent) -> Self {
        Self {
            event_id: ev.event_id,
            timestamp_ms: ev.timestamp_ms,
            instance_id: scrub_desk_instance_id(&ev.instance_id),
            strategy_name: scrub_desk_text(&ev.strategy_name),
            from_node_id: ev.from_node_id.clone(),
            to_node_id: ev.to_node_id.clone(),
            new_lease_epoch: ev.new_lease_epoch,
            trigger_reason: scrub_desk_text(&ev.trigger_reason),
        }
    }
}

/// 面向只读观测端的策略租约分配白名单 DTO（编译期物理移除 `account_ids`、`claimed_accounts`、`kline_live_seal`）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeskPublicStrategyAssignmentLease {
    pub instance_id: String,
    pub strategy_name: String,
    pub archetype_key: String,
    pub stage_key: String,
    pub assigned_node_id: Option<String>,
    pub pinned_node_id: Option<String>,
    pub placement_policy: PlacementPolicy,
    pub primary_venue_affinity: ExchangeId,
    pub lease_epoch: u64,
    pub lease_expires_at_ms: i64,
    #[serde(default)]
    pub lease_ttl_remaining_ms: u64,
    pub symbols: Vec<String>,
    #[serde(default)]
    pub primary_exchange: Option<ExchangeId>,
    #[serde(default)]
    pub target_exchanges: Vec<ExchangeId>,
    #[serde(default)]
    pub allowed_exchanges: Vec<ExchangeId>,
    pub depth_tier_key: String,
    pub min_net_spread_bps: Decimal,
    pub order_notional_usd: Decimal,
    #[serde(default)]
    pub allocated_capital_usd: Decimal,
    pub enabled: bool,
    #[serde(default)]
    pub max_loss_usd: Decimal,
    #[serde(default)]
    pub remaining_loss_budget_usd: Option<Decimal>,
    #[serde(default)]
    pub target_leverage: Decimal,
    #[serde(default)]
    pub pause_new_orders: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved_model_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved_cost_model_version: Option<String>,
}

impl From<&StrategyAssignmentLease> for DeskPublicStrategyAssignmentLease {
    fn from(l: &StrategyAssignmentLease) -> Self {
        Self {
            instance_id: scrub_desk_instance_id(&l.instance_id),
            strategy_name: scrub_desk_text(&l.strategy_name),
            archetype_key: l.archetype_key.clone(),
            stage_key: l.stage_key.clone(),
            assigned_node_id: l.assigned_node_id.clone(),
            pinned_node_id: l.pinned_node_id.clone(),
            placement_policy: l.placement_policy,
            primary_venue_affinity: l.primary_venue_affinity,
            lease_epoch: l.lease_epoch,
            lease_expires_at_ms: l.lease_expires_at_ms,
            lease_ttl_remaining_ms: l.lease_ttl_remaining_ms,
            symbols: l.symbols.clone(),
            primary_exchange: l.primary_exchange,
            target_exchanges: l.target_exchanges.clone(),
            allowed_exchanges: l.allowed_exchanges.clone(),
            depth_tier_key: l.depth_tier_key.clone(),
            min_net_spread_bps: l.min_net_spread_bps,
            order_notional_usd: l.order_notional_usd,
            allocated_capital_usd: l.allocated_capital_usd,
            enabled: l.enabled,
            max_loss_usd: l.max_loss_usd,
            remaining_loss_budget_usd: l.remaining_loss_budget_usd,
            target_leverage: l.target_leverage,
            pause_new_orders: l.pause_new_orders,
            approved_model_hash: l.approved_model_hash.clone(),
            approved_cost_model_version: l.approved_cost_model_version.clone(),
        }
    }
}

/// 面向只读观测端的编译期白名单集群舰队快照（封死 `nodes[*].assigned_instance_ids`、`risk_quota.global_kill_reason`、`assignments[*].account_ids/claimed_accounts` 与 `recent_failovers[*]` 穿透）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeskPublicFleetClusterSnapshot {
    pub architecture_mode: String,
    pub separated_frontend_ready: bool,
    pub admin_api_origin: String,
    pub desk_api_origin: String,
    pub online_workers_count: usize,
    pub draining_workers_count: usize,
    pub offline_workers_count: usize,
    pub auto_failover_enabled: bool,
    #[serde(default)]
    pub global_trading_paused: bool,
    pub lease_ttl_ms: i64,
    pub heartbeat_timeout_ms: i64,
    pub cluster_exposure_used_usd: Decimal,
    pub cluster_exposure_limit_usd: Decimal,
    pub cluster_realized_pnl_usd: Decimal,
    pub nodes: Vec<DeskPublicWorkerNodeInfo>,
    pub assignments: Vec<DeskPublicStrategyAssignmentLease>,
    pub recent_failovers: Vec<DeskPublicFailoverAuditEvent>,
}

impl From<&FleetClusterSnapshot> for DeskPublicFleetClusterSnapshot {
    fn from(f: &FleetClusterSnapshot) -> Self {
        Self {
            architecture_mode: f.architecture_mode.clone(),
            separated_frontend_ready: f.separated_frontend_ready,
            admin_api_origin: String::new(),
            desk_api_origin: String::new(),
            online_workers_count: f.online_workers_count,
            draining_workers_count: f.draining_workers_count,
            offline_workers_count: f.offline_workers_count,
            auto_failover_enabled: f.auto_failover_enabled,
            global_trading_paused: f.global_trading_paused,
            lease_ttl_ms: f.lease_ttl_ms,
            heartbeat_timeout_ms: f.heartbeat_timeout_ms,
            cluster_exposure_used_usd: f.cluster_exposure_used_usd,
            cluster_exposure_limit_usd: f.cluster_exposure_limit_usd,
            cluster_realized_pnl_usd: f.cluster_realized_pnl_usd,
            nodes: f.nodes.iter().map(DeskPublicWorkerNodeInfo::from).collect(),
            assignments: f
                .assignments
                .iter()
                .map(DeskPublicStrategyAssignmentLease::from)
                .collect(),
            recent_failovers: f
                .recent_failovers
                .iter()
                .map(DeskPublicFailoverAuditEvent::from)
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn desk_public_execution_and_text_scrubbing_strip_account_id_and_evm_addresses() {
        let wallet = "0xDfC24b077bC1425AD1DEA75bCB6f8158E10dF303";
        let scrubbed = scrub_desk_text(&format!(
            "live::hyperliquid::hl-sub-99::BTC_4h wallet={wallet}"
        ));
        assert!(!scrubbed.contains("hl-sub-99"));
        assert!(!scrubbed.to_ascii_lowercase().contains("0xdfc24b"));
        assert!(scrubbed.contains("kl-") && scrubbed.contains("addr-"));

        let raw_rep = ExecutionReport {
            schema_version: crate::order::CURRENT_SCHEMA_VERSION,
            execution_instance_id: Some("oms-kline-acc-secret-01-BTC".to_string()),
            execution_id: Uuid::new_v4(),
            opportunity_id: Uuid::new_v4(),
            round_trip_id: Uuid::new_v4(),
            execution_role: ExecutionRole::Entry,
            cost_model_version: None,
            strategy: StrategyKind::Spatial,
            summary: format!("HLP sync on {wallet}"),
            status: ExecutionStatus::Filled,
            notional_usd: dec!(1000),
            calibrated_ev_usd: None,
            realized_pnl_usd: dec!(1.25),
            total_fees_usd: dec!(0.50),
            leg_results: vec![LegExecutionResult {
                leg_index: 0,
                exchange: ExchangeId::Hyperliquid,
                account_id: Some("hl-secret-subaccount-01".to_string()),
                symbol: "BTC/USDT".to_string(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                requested_qty: dec!(0.01),
                filled_qty: dec!(0.01),
                avg_fill_price: dec!(95000),
                fee_usd: dec!(0.25),
                authoritative_fee_usd: Some(dec!(0.25)),
                fee_in_base_qty: Decimal::ZERO,
                quote_to_usd_fx: Some(Decimal::ONE),
                success: true,
                is_rollback: false,
                certainty: OrderDeliveryCertainty::Confirmed,
                client_order_id: "raw-cid-secret-01".to_string(),
                exchange_order_id: Some("raw-exch-ord-888".to_string()),
                error: None,
                latency_us: 1200,
                execution_microstructure: None,
            }],
            rollback_results: Vec::new(),
            total_latency_us: 1200,
            timestamp_ms: 1_780_000_000_000,
            notes: format!("owner={wallet}"),
        };
        let pub_rep = DeskPublicExecutionReport::from(&raw_rep);
        let serialized = serde_json::to_string(&pub_rep).unwrap();
        assert!(!serialized.contains("account_id"));
        assert!(!serialized.contains("hl-secret-subaccount-01"));
        assert!(!serialized.contains("acc-secret-01"));
        assert!(!serialized.contains("raw-exch-ord-888"));
        assert!(!serialized.contains("raw-cid-secret-01"));
        assert!(!serialized.to_ascii_lowercase().contains("0xdfc24b"));

        let fleet = FleetClusterSnapshot {
            architecture_mode: "distributed".to_string(),
            separated_frontend_ready: true,
            admin_api_origin: "https://internal-admin:8080".to_string(),
            desk_api_origin: "https://internal-desk:8081".to_string(),
            online_workers_count: 1,
            draining_workers_count: 0,
            offline_workers_count: 0,
            auto_failover_enabled: true,
            global_trading_paused: false,
            lease_ttl_ms: 15_000,
            heartbeat_timeout_ms: 5_000,
            cluster_exposure_used_usd: dec!(500),
            cluster_exposure_limit_usd: dec!(10000),
            cluster_realized_pnl_usd: dec!(12.3),
            nodes: vec![WorkerNodeInfo {
                node_id: "worker-sg-01".to_string(),
                hostname: "ip-10-0-1-9".to_string(),
                region: "ap-southeast-1".to_string(),
                zone: "1a".to_string(),
                listen_addr: "10.0.1.9:9091".to_string(),
                status: WorkerNodeStatus::Online,
                worker_shards: 4,
                cpu_usage_pct: dec!(12.5),
                memory_mb: 256,
                active_ws_streams: 6,
                venue_latencies: Vec::new(),
                tags: Vec::new(),
                assigned_instance_ids: vec!["live::hl-sub-99::BTC_4h".to_string()],
                lease_epoch: 3,
                lease_expires_at_ms: 1_780_000_015_000,
                last_heartbeat_ms: 1_780_000_000_000,
                registered_at_ms: 1_779_999_000_000,
                risk_quota: NodeRiskQuota {
                    global_kill_reason: Some(format!(
                        "drift on live::hl-sub-99::BTC_4h wallet={wallet}"
                    )),
                    ..NodeRiskQuota::default()
                },
                processed_ticks_total: 100,
                opportunities_total: 5,
                fills_total: 2,
                realized_pnl_usd: dec!(12.3),
                current_exposure_usd: dec!(500),
                outbox_buffered: 0,
                in_flight_legs: 1,
                active_exposure_instance_ids: vec!["oms-kline-subacc-77-ETH".to_string()],
                binary_version: "1.0.0".to_string(),
            }],
            assignments: Vec::new(),
            recent_failovers: vec![FailoverAuditEvent {
                event_id: Uuid::new_v4(),
                timestamp_ms: 1_780_000_000_000,
                instance_id: "live::hl-sub-99::BTC_4h".to_string(),
                strategy_name: format!("HLP {wallet}"),
                from_node_id: "worker-sg-01".to_string(),
                to_node_id: "worker-tyo-01".to_string(),
                new_lease_epoch: 4,
                trigger_reason: format!("timeout on live::hl-sub-99::BTC_4h {wallet}"),
            }],
        };
        let pub_fleet = DeskPublicFleetClusterSnapshot::from(&fleet);
        let fleet_json = serde_json::to_string(&pub_fleet).unwrap();
        assert!(!fleet_json.contains("hl-sub-99"));
        assert!(!fleet_json.contains("subacc-77"));
        assert!(!fleet_json.contains("10.0.1.9"));
        assert!(!fleet_json.contains("internal-admin"));
        assert!(!fleet_json.to_ascii_lowercase().contains("0xdfc24b"));

        let pub_recon = DeskPublicReconciliationReport::new(
            1_780_000_000_000,
            &format!("drift on live::hl-sub-99::BTC_4h {wallet}"),
            2,
            dec!(1.5),
            vec![DeskPublicReconciliationDriftItem {
                exchange: ExchangeId::Hyperliquid,
                asset: "USDC".to_string(),
                local_ledger_qty: dec!(1000),
                exchange_reported_qty: dec!(998.5),
                drift_qty: dec!(-1.5),
                drift_usd: dec!(1.5),
            }],
        );
        let recon_json = serde_json::to_string(&pub_recon).unwrap();
        assert!(!recon_json.contains("account_id"));
        assert!(!recon_json.contains("hl-sub-99"));
        assert!(!recon_json.to_ascii_lowercase().contains("0xdfc24b"));
    }
}
