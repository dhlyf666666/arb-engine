//! 只读观测台（`arb-desk-api` / `desk-web`）编译期白名单视图模型（`DeskPublicExchangeLedger`）：
//! 从类型系统根源物理剥离 `account_id`、`shared_account_id`、加密账户列表与路由规则，彻底消除运行期 `Value::remove` 黑名单漏删隐患。

use std::sync::OnceLock;

use hmac::{Hmac, Mac};
use rand::rngs::OsRng;
use rand::RngCore;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use crate::market::{ExchangeId, InstrumentType};
use crate::order::{
    ExchangeAccountLedgerStatus, ExchangeClosedPosition, ExchangeLedgerSnapshot,
    ExchangeSyncedOrder, ExchangeSyncedPosition, ExchangeSyncedTrade, RealizedLedgerPnl, Side,
};

type HmacSha256 = Hmac<Sha256>;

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
            error_message: s.error_message.clone(),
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
