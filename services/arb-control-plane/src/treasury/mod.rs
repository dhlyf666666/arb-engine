pub mod hlp_vault;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use anyhow::Result;
use chrono::Utc;
use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::catalog::InstrumentCatalog;
use crate::execution::portfolio::AccountPortfolio;
use crate::market::store::MarketStore;
use crate::treasury::hlp_vault::{HlpVaultManager, HlpVaultSnapshot};
use crate::types::ExchangeId;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferStatus {
    InFlight,
    Credited,
}

/// 实盘零提币密钥政策下人工跨所提币划转的在途 NAV 保护窗口有效期（默认 2 小时 = 7,200,000 ms）。
pub const EXTERNAL_INFLIGHT_TRANSFER_TTL_MS: i64 = 2 * 3_600_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InFlightTransfer {
    pub transfer_id: Uuid,
    pub asset: String,
    pub amount: Decimal,
    pub chain_fee: Decimal,
    pub net_arrival_amount: Decimal,
    pub usd_value: Decimal,
    pub from_exchange: ExchangeId,
    pub to_exchange: ExchangeId,
    pub chain: String,
    pub status: TransferStatus,
    pub initiated_at_ms: i64,
    pub eta_arrival_ms: i64,
    pub completed_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<i64>,
    #[serde(default)]
    pub is_external_manual_guard: bool,
    /// 源交易所已被对账确认扣减的累计数量（防止单笔人工划转在途期间每轮对账无限重复抵扣新的丢币缺口）。
    #[serde(default)]
    pub source_deducted_amount: Decimal,
    /// 登记时刻源交易所该币种快照余额基线（供受保护在途 NAV 按真实源所扣款严格双式守恒估值）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_source_spot_qty: Option<Decimal>,
    /// 登记时刻目标交易所该币种聚合/子账户现货余额基线（消除未水合新目标子账户首轮水合时的受保护 NAV 双倍加计）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_dest_spot_qty: Option<Decimal>,
}

/// 实盘人工跨所划转在途 NAV 保护记录类型别名。
pub type ExternalInFlightTransfer = InFlightTransfer;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MacroAssetHedgeRow {
    pub asset: String,
    pub total_spot_inventory: Decimal,
    pub macro_perp_short_qty: Decimal,
    pub net_unhedged_qty: Decimal,
    pub unhedged_beta_usd: Decimal,
    pub coverage_pct: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MacroHedgeSnapshot {
    pub auto_sync_enabled: bool,
    pub hedge_exchange: ExchangeId,
    pub total_spot_beta_usd: Decimal,
    pub total_hedged_usd: Decimal,
    pub net_unhedged_beta_usd: Decimal,
    pub overall_coverage_pct: Decimal,
    pub rows: Vec<MacroAssetHedgeRow>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconciliationDriftItem {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    pub exchange: ExchangeId,
    pub asset: String,
    pub local_ledger_qty: Decimal,
    pub exchange_reported_qty: Decimal,
    pub drift_qty: Decimal,
    pub drift_usd: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconciliationReport {
    pub checked_at_ms: i64,
    pub status: String,
    pub total_accounts_checked: usize,
    pub max_drift_usd: Decimal,
    pub drifts: Vec<ReconciliationDriftItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TreasurySnapshot {
    pub wallet_equity_usd: Decimal,
    pub in_flight_usd: Decimal,
    pub total_protected_nav_usd: Decimal,
    pub macro_hedge: MacroHedgeSnapshot,
    pub in_flight_transfers: Vec<InFlightTransfer>,
    pub last_reconciliation: ReconciliationReport,
    #[serde(default)]
    pub hlp_vault: HlpVaultSnapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrossChainRebalanceRecommendation {
    pub asset: String,
    pub amount: Decimal,
    pub from_exchange: ExchangeId,
    pub to_exchange: ExchangeId,
    pub recommended_chain: String,
    pub estimated_chain_fee: Decimal,
    pub estimated_net_arrival: Decimal,
    pub estimated_usd_value: Decimal,
    pub eta_secs: u32,
    pub zero_withdraw_key_enforced: bool,
}

/// 单拍及 24h 滚动累计未解释账实漂移硬熔断阈值（`$10` USD）。
pub const LIVE_RECONCILIATION_DRIFT_TOLERANCE_USD: Decimal = dec!(10);
const CUMULATIVE_UNEXPLAINED_DRIFT_WINDOW_MS: i64 = 24 * 3_600_000;

/// 控制面按 `(account_id, exchange)` 追踪的不含 `uPnL` 的期望永续钱包已实现现金账本：
/// - 永续开仓/同向加仓仅扣减已实现手续费（绝不扣减冻结初始保证金）；
/// - 永续减仓/平仓/反手按保留的真实 `avg_entry_price` 结算已实现价差盈亏并扣减手续费；
/// - 与 `arb-reconciler` 上报的 `perp_wallet_balance_usd`（不含浮盈）同量纲对齐比对。
#[derive(Debug, Clone, Default)]
struct ExpectedPerpWalletLedger {
    hydrated: bool,
    wallet_balance_usd: Decimal,
    last_hydrated_at_ms: i64,
    positions: HashMap<String, (Decimal, Decimal)>,
}

#[derive(Debug, Clone, Default)]
struct RollingAccountDriftWindow {
    /// `(timestamp_ms, signed_unexplained_cash_delta_usd)` 24h 滚动窗口
    samples: VecDeque<(i64, Decimal)>,
    /// 已归因消化的交易所权威成交 ID 集合（用于平滑 worker 预估手续费与权威实扣手续费之间的亚美分/基点残差）
    attributed_trade_uids: VecDeque<String>,
    attributed_trade_set: HashSet<String>,
}

#[derive(Clone)]
pub struct TreasuryEngine {
    transfers: Arc<RwLock<Vec<InFlightTransfer>>>,
    macro_shorts: Arc<RwLock<HashMap<String, Decimal>>>,
    macro_auto_sync: Arc<RwLock<bool>>,
    hedge_exchange: Arc<RwLock<ExchangeId>>,
    attached_ledger: Arc<RwLock<Option<crate::execution::exchange_ledger::ExchangeLedgerStore>>>,
    cached_pre_overwrite_recon: Arc<RwLock<Option<ReconciliationReport>>>,
    expected_perp_wallets: Arc<RwLock<HashMap<(String, ExchangeId), ExpectedPerpWalletLedger>>>,
    rolling_unexplained_drifts: Arc<RwLock<HashMap<(String, ExchangeId), RollingAccountDriftWindow>>>,
    credited_funding_events: Arc<RwLock<HashSet<String>>>,
    pub hlp_vault: HlpVaultManager,
}

impl Default for TreasuryEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl TreasuryEngine {
    pub fn new() -> Self {
        Self {
            transfers: Arc::new(RwLock::new(Vec::new())),
            macro_shorts: Arc::new(RwLock::new(HashMap::new())),
            macro_auto_sync: Arc::new(RwLock::new(false)),
            hedge_exchange: Arc::new(RwLock::new(ExchangeId::Okx)),
            attached_ledger: Arc::new(RwLock::new(None)),
            cached_pre_overwrite_recon: Arc::new(RwLock::new(None)),
            expected_perp_wallets: Arc::new(RwLock::new(HashMap::new())),
            rolling_unexplained_drifts: Arc::new(RwLock::new(HashMap::new())),
            credited_funding_events: Arc::new(RwLock::new(HashSet::new())),
            hlp_vault: HlpVaultManager::new(),
        }
    }

    fn norm_acc_key(account_id: &str) -> String {
        account_id.trim().to_lowercase()
    }

    /// 判断该交易所是否采用现货与永续共享同一统一保证金现金池（OKX / Bybit UTA，委托 `ExchangeId::is_unified_cash_pool` 单一事实源）。
    pub fn is_unified_cash_pool_exchange(exchange: ExchangeId) -> bool {
        exchange.is_unified_cash_pool()
    }

    /// 在覆盖前对账完成后，用 `arb-reconciler` 最新权威 `perp_wallet_balance_usd` 与持仓均价刷新期望永续现金基线。
    pub fn hydrate_expected_perp_wallet(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        perp_wallet_balance_usd: Decimal,
        positions: &HashMap<String, (Decimal, Decimal)>,
        synced_at_ms: i64,
    ) {
        let key = (Self::norm_acc_key(account_id), exchange);
        if key.0.is_empty() {
            return;
        }
        let mut guard = self.expected_perp_wallets.write();
        guard.insert(
            key,
            ExpectedPerpWalletLedger {
                hydrated: true,
                wallet_balance_usd: perp_wallet_balance_usd,
                last_hydrated_at_ms: synced_at_ms,
                positions: positions.clone(),
            },
        );
    }

    /// 查询指定 `(account_id, exchange)` 当前期望的不含浮盈永续钱包现金余额（未水合时返回 `None`）。
    pub fn expected_perp_wallet_balance_usd(
        &self,
        account_id: &str,
        exchange: ExchangeId,
    ) -> Option<Decimal> {
        let key = (Self::norm_acc_key(account_id), exchange);
        self.expected_perp_wallets
            .read()
            .get(&key)
            .filter(|st| st.hydrated)
            .map(|st| st.wallet_balance_usd)
    }

    /// 查询指定 `(account_id, exchange)` 滚动 24h 累计未解释账实残差绝对值（USD）。
    pub fn cumulative_unexplained_drift_usd(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        now_ms: i64,
    ) -> Decimal {
        let key = (Self::norm_acc_key(account_id), exchange);
        let cutoff = now_ms.saturating_sub(CUMULATIVE_UNEXPLAINED_DRIFT_WINDOW_MS);
        self.rolling_unexplained_drifts
            .read()
            .get(&key)
            .map(|w| {
                w.samples
                    .iter()
                    .filter(|(ts, _)| *ts >= cutoff)
                    .map(|(_, d)| *d)
                    .fold(Decimal::ZERO, |a, b| a + b)
                    .abs()
                    .round_dp(2)
            })
            .unwrap_or(Decimal::ZERO)
    }

    /// 在实盘收到已确认永续合约成交回报时更新期望永续钱包现金与均价，返回 `(realized_cash_delta_usd, next_signed_qty, next_avg_entry_price)`：
    /// - 开仓或同向加仓：仅扣减 `fee_usd`（`realized_cash_delta_usd = -fee_usd`，零初始保证金扣减！），按成交量加权更新 `avg_entry_price`；
    /// - 减仓/平仓/反手：按保留的真实 `avg_entry_price` 精确结算平仓部分价差损益并扣减 `fee_usd`。
    #[allow(clippy::too_many_arguments)]
    pub fn apply_confirmed_live_perp_fill(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        symbol: &str,
        side: crate::types::Side,
        filled_qty: Decimal,
        avg_fill_price: Decimal,
        fee_usd: Decimal,
        fallback_prev_qty: Decimal,
        fallback_prev_entry_px: Option<Decimal>,
    ) -> (Decimal, Decimal, Decimal) {
        let key = (Self::norm_acc_key(account_id), exchange);
        let sym_up = symbol.trim().to_uppercase();
        let signed_delta = match side {
            crate::types::Side::Buy => filled_qty.abs(),
            crate::types::Side::Sell => -filled_qty.abs(),
        };
        let mut guard = self.expected_perp_wallets.write();
        let entry = guard.entry(key).or_default();
        let (prev_qty, prev_entry_px) = entry
            .positions
            .get(&sym_up)
            .copied()
            .unwrap_or_else(|| {
                (
                    fallback_prev_qty,
                    fallback_prev_entry_px.unwrap_or(avg_fill_price),
                )
            });
        let eff_prev_entry = if prev_entry_px > Decimal::ZERO {
            prev_entry_px
        } else {
            avg_fill_price
        };

        let same_side = prev_qty.is_zero()
            || (prev_qty > Decimal::ZERO && signed_delta > Decimal::ZERO)
            || (prev_qty < Decimal::ZERO && signed_delta < Decimal::ZERO);

        let (realized_price_pnl_usd, next_qty, next_entry_px) = if same_side {
            let next_q = prev_qty + signed_delta;
            let next_px = if next_q.abs() > dec!(0.0000001) {
                ((prev_qty.abs() * eff_prev_entry) + (filled_qty.abs() * avg_fill_price))
                    / next_q.abs()
            } else {
                Decimal::ZERO
            };
            (Decimal::ZERO, next_q, next_px)
        } else {
            let closed_qty = prev_qty.abs().min(filled_qty.abs());
            let pnl = if prev_qty > Decimal::ZERO {
                closed_qty * (avg_fill_price - eff_prev_entry)
            } else {
                closed_qty * (eff_prev_entry - avg_fill_price)
            };
            let next_q = prev_qty + signed_delta;
            let next_px = if next_q.abs() <= dec!(0.0000001) {
                Decimal::ZERO
            } else if (next_q > Decimal::ZERO) == (prev_qty > Decimal::ZERO) {
                eff_prev_entry
            } else {
                avg_fill_price
            };
            (pnl, next_q, next_px)
        };

        if next_qty.abs() <= dec!(0.0000001) {
            entry.positions.remove(&sym_up);
        } else {
            entry.positions.insert(sym_up, (next_qty, next_entry_px));
        }
        let realized_cash_delta = realized_price_pnl_usd - fee_usd;
        if entry.hydrated {
            entry.wallet_balance_usd += realized_cash_delta;
        }
        (realized_cash_delta, next_qty, next_entry_px)
    }

    /// 在统一保证金（UTA）账户发生现货成交手续费扣减时同步调整期望总钱包现金基线。
    pub fn apply_confirmed_live_uta_spot_cash_delta(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        cash_delta_usd: Decimal,
    ) {
        if !Self::is_unified_cash_pool_exchange(exchange) || cash_delta_usd.is_zero() {
            return;
        }
        let key = (Self::norm_acc_key(account_id), exchange);
        if let Some(entry) = self.expected_perp_wallets.write().get_mut(&key) {
            if entry.hydrated {
                entry.wallet_balance_usd += cash_delta_usd;
            }
        }
    }

    /// 将两轮对账之间结算的权威资金费幂等计入期望永续钱包现金余额。
    pub fn apply_authoritative_funding_to_expected_cash(
        &self,
        account_id: &str,
        exchange: ExchangeId,
        event_id: &str,
        settled_at_ms: i64,
        funding_usd: Decimal,
    ) {
        if funding_usd.is_zero() || event_id.trim().is_empty() {
            return;
        }
        let dedup_key = format!("{}:{}:{}", Self::norm_acc_key(account_id), exchange.as_str(), event_id.trim());
        if !self.credited_funding_events.write().insert(dedup_key) {
            return;
        }
        let key = (Self::norm_acc_key(account_id), exchange);
        if let Some(entry) = self.expected_perp_wallets.write().get_mut(&key) {
            if entry.hydrated && settled_at_ms > entry.last_hydrated_at_ms {
                entry.wallet_balance_usd += funding_usd;
            }
        }
    }

    /// 设置宏观底仓 1x 永续空单对冲的目标合约交易所。
    pub fn set_hedge_exchange(&self, exchange: ExchangeId) {
        *self.hedge_exchange.write() = exchange;
    }

    /// 读取当前选定的宏观底仓 1x 永续空单对冲合约交易所。
    pub fn hedge_exchange(&self) -> ExchangeId {
        *self.hedge_exchange.read()
    }

    /// 绑定权威交易所实仓账本存储，确保所有金库快照与日常对账均基于真实 `ExchangeLedgerStore` 执行交叉核验。
    pub fn attach_exchange_ledger(
        &self,
        ledger: crate::execution::exchange_ledger::ExchangeLedgerStore,
    ) {
        *self.attached_ledger.write() = Some(ledger);
    }

    /// 在用外部权威快照覆盖本地 `AccountPortfolio` 前，对逐子账户 `(account_id, exchange)` 现货余额与永续持仓执行真实交叉对账（扣除有效期内在途外部人工划转 `ExternalInFlightTransfer`）。
    pub fn record_pre_overwrite_subaccount_reconciliation(
        &self,
        portfolio: &AccountPortfolio,
        store: &MarketStore,
        incoming_spot_by_account: &[(String, ExchangeId, HashMap<String, Decimal>)],
        exchange_ledger: &crate::execution::exchange_ledger::ExchangeLedgerStore,
        now_ms: i64,
    ) -> ReconciliationReport {
        let report = self.reconcile_subaccounts_with_exchange_ledger(
            portfolio,
            store,
            incoming_spot_by_account,
            Some(exchange_ledger),
            now_ms,
        );
        *self.cached_pre_overwrite_recon.write() = Some(report.clone());
        report
    }

    /// 在用外部权威账本覆盖本地 `AccountPortfolio` 前执行真实差异对账并缓存本轮报告。
    pub fn record_pre_overwrite_reconciliation(
        &self,
        portfolio: &AccountPortfolio,
        store: &MarketStore,
        exchange_ledger: &crate::execution::exchange_ledger::ExchangeLedgerStore,
    ) -> ReconciliationReport {
        self.record_pre_overwrite_subaccount_reconciliation(
            portfolio,
            store,
            &[],
            exchange_ledger,
            Utc::now().timestamp_millis(),
        )
    }

    /// 在实盘（`Live`）零提币密钥政策下登记一笔带有效期（默认 2 小时 TTL）的外部人工在途划转 `ExternalInFlightTransfer`：
    /// 绝不调用外部提币 API，绝不篡改 `AccountPortfolio` 本地余额；在途期间既保护全局日回撤 NAV 水位，又防止源所人工提币扣款误触发对账漂移熔断，目标所到账后自动核销。
    #[allow(clippy::too_many_arguments)]
    pub fn register_external_inflight_transfer(
        &self,
        portfolio: &AccountPortfolio,
        catalog: &InstrumentCatalog,
        store: &MarketStore,
        from_exchange: ExchangeId,
        to_exchange: ExchangeId,
        asset: &str,
        amount: Decimal,
        chain_override: Option<String>,
        now_ms: i64,
    ) -> Result<ExternalInFlightTransfer> {
        if from_exchange == to_exchange || amount <= Decimal::ZERO {
            anyhow::bail!("Invalid external in-flight transfer parameters");
        }
        let asset_up = asset.trim().to_uppercase();
        if asset_up.is_empty() {
            anyhow::bail!("Asset symbol cannot be empty");
        }
        let (chain, fee_asset, eta_secs) = match catalog.recommend_optimal_chain(
            &asset_up,
            from_exchange,
            to_exchange,
        ) {
            Some(route) if amount > route.withdraw_fee_asset => (
                chain_override
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(route.chain),
                route.withdraw_fee_asset,
                route.eta_secs,
            ),
            _ => (
                chain_override
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| "EXTERNAL_MANUAL".to_string()),
                Decimal::ZERO,
                600,
            ),
        };
        let net_amt = (amount - fee_asset).max(Decimal::ZERO).round_dp(6);
        let px = Self::estimate_asset_usd_price(store, &asset_up);
        let usd_val = (net_amt * px).round_dp(2);
        let expires_at_ms = now_ms + EXTERNAL_INFLIGHT_TRANSFER_TTL_MS;
        let baseline_spot = portfolio.spot_balance(from_exchange, &asset_up);
        let baseline_dest_spot = portfolio.spot_balance(to_exchange, &asset_up);
        let tx = InFlightTransfer {
            transfer_id: Uuid::new_v4(),
            asset: asset_up,
            amount,
            chain_fee: fee_asset,
            net_arrival_amount: net_amt,
            usd_value: usd_val,
            from_exchange,
            to_exchange,
            chain,
            status: TransferStatus::InFlight,
            initiated_at_ms: now_ms,
            eta_arrival_ms: now_ms + (eta_secs as i64 * 1000),
            completed_at_ms: None,
            expires_at_ms: Some(expires_at_ms),
            is_external_manual_guard: true,
            source_deducted_amount: Decimal::ZERO,
            baseline_source_spot_qty: Some(baseline_spot),
            baseline_dest_spot_qty: Some(baseline_dest_spot),
        };
        self.transfers.write().insert(0, tx.clone());
        Ok(tx)
    }

    fn estimate_asset_usd_price(store: &MarketStore, asset: &str) -> Decimal {
        let up = asset.trim().to_uppercase();
        if matches!(up.as_str(), "USDT" | "USDC" | "FDUSD" | "BUSD" | "DAI" | "USD") {
            return Decimal::ONE;
        }
        store.estimate_usd_price(&up).unwrap_or(Decimal::ONE)
    }

    /// 零提币权限红线下的纯只读跨所调仓最优公链建议计算器（绝不触碰外部提币接口，绝不修改内存实盘余额）。
    pub fn recommend_cross_chain_route(
        &self,
        catalog: &InstrumentCatalog,
        store: &MarketStore,
        from_exchange: ExchangeId,
        to_exchange: ExchangeId,
        asset: &str,
        amount: Decimal,
    ) -> Result<CrossChainRebalanceRecommendation> {
        if from_exchange == to_exchange || amount <= Decimal::ZERO {
            anyhow::bail!("Invalid transfer parameters");
        }
        let asset_up = asset.trim().to_uppercase();
        if !catalog.is_asset_withdraw_enabled(from_exchange, &asset_up) {
            anyhow::bail!(
                "{} withdrawal is currently suspended on {}",
                asset_up,
                from_exchange
            );
        }
        if !catalog.is_asset_deposit_enabled(to_exchange, &asset_up) {
            anyhow::bail!(
                "{} deposit is currently suspended on {}",
                asset_up,
                to_exchange
            );
        }
        let route = catalog
            .recommend_optimal_chain(&asset_up, from_exchange, to_exchange)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "No open common deposit/withdrawal chain between {} and {} for {}",
                    from_exchange,
                    to_exchange,
                    asset_up
                )
            })?;
        if amount <= route.withdraw_fee_asset {
            anyhow::bail!(
                "Transfer amount {} must exceed chain withdrawal fee {} {}",
                amount,
                route.withdraw_fee_asset,
                asset_up
            );
        }
        let net_amt = (amount - route.withdraw_fee_asset).round_dp(6);
        let px = store.estimate_usd_price(&asset_up).unwrap_or(dec!(1));
        Ok(CrossChainRebalanceRecommendation {
            asset: asset_up,
            amount,
            from_exchange,
            to_exchange,
            recommended_chain: route.chain,
            estimated_chain_fee: route.withdraw_fee_asset,
            estimated_net_arrival: net_amt,
            estimated_usd_value: (net_amt * px).round_dp(2),
            eta_secs: route.eta_secs,
            zero_withdraw_key_enforced: true,
        })
    }

    /// Initiates a cross-exchange transfer using the optimal open chain from `InstrumentCatalog`.
    /// Deducts `amount` from `from_exchange` immediately while recording `InFlightTransfer` so
    /// total protected NAV does NOT drop and NEVER triggers a false Daily Drawdown Kill-Switch!
    #[allow(clippy::too_many_arguments)]
    pub fn initiate_cross_chain_transfer(
        &self,
        portfolio: &AccountPortfolio,
        catalog: &InstrumentCatalog,
        store: &MarketStore,
        from_exchange: ExchangeId,
        to_exchange: ExchangeId,
        asset: &str,
        amount: Decimal,
    ) -> Result<InFlightTransfer> {
        if from_exchange == to_exchange || amount <= Decimal::ZERO {
            anyhow::bail!("Invalid transfer parameters");
        }
        let asset_up = asset.trim().to_uppercase();
        if !catalog.is_asset_withdraw_enabled(from_exchange, &asset_up) {
            anyhow::bail!(
                "{} withdrawal is currently suspended on {}",
                asset_up,
                from_exchange
            );
        }
        if !catalog.is_asset_deposit_enabled(to_exchange, &asset_up) {
            anyhow::bail!(
                "{} deposit is currently suspended on {}",
                asset_up,
                to_exchange
            );
        }
        let avail = portfolio.spot_balance(from_exchange, &asset_up);
        if avail < amount {
            anyhow::bail!(
                "Insufficient {} on {} (available: {}, requested: {})",
                asset_up,
                from_exchange,
                avail,
                amount
            );
        }

        let route = catalog
            .recommend_optimal_chain(&asset_up, from_exchange, to_exchange)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "No open common deposit/withdrawal chain between {} and {} for {}",
                    from_exchange,
                    to_exchange,
                    asset_up
                )
            })?;

        if amount <= route.withdraw_fee_asset {
            anyhow::bail!(
                "Transfer amount {} must exceed chain withdrawal fee {} {}",
                amount,
                route.withdraw_fee_asset,
                asset_up
            );
        }

        portfolio.set_spot_balance(from_exchange, &asset_up, avail - amount);

        let net_amt = (amount - route.withdraw_fee_asset).round_dp(6);
        let px = store.estimate_usd_price(&asset_up).unwrap_or(dec!(1));
        let usd_val = (net_amt * px).round_dp(2);
        let now_ms = Utc::now().timestamp_millis();

        let tx = InFlightTransfer {
            transfer_id: Uuid::new_v4(),
            asset: asset_up,
            amount,
            chain_fee: route.withdraw_fee_asset,
            net_arrival_amount: net_amt,
            usd_value: usd_val,
            from_exchange,
            to_exchange,
            chain: route.chain,
            status: TransferStatus::InFlight,
            initiated_at_ms: now_ms,
            eta_arrival_ms: now_ms + (route.eta_secs as i64 * 1000),
            completed_at_ms: None,
            expires_at_ms: None,
            is_external_manual_guard: false,
            source_deducted_amount: amount,
            baseline_source_spot_qty: None,
            baseline_dest_spot_qty: None,
        };

        self.transfers.write().insert(0, tx.clone());
        Ok(tx)
    }

    /// Credits an in-flight transfer to the destination exchange wallet.
    pub fn settle_transfer(
        &self,
        transfer_id: Uuid,
        portfolio: &AccountPortfolio,
    ) -> Result<InFlightTransfer> {
        let mut guard = self.transfers.write();
        let Some(tx) = guard.iter_mut().find(|t| t.transfer_id == transfer_id) else {
            anyhow::bail!("Transfer {} not found", transfer_id);
        };
        if tx.status == TransferStatus::Credited {
            return Ok(tx.clone());
        }

        if !tx.is_external_manual_guard {
            let cur = portfolio.spot_balance(tx.to_exchange, &tx.asset);
            portfolio.set_spot_balance(tx.to_exchange, &tx.asset, cur + tx.net_arrival_amount);
        }
        tx.status = TransferStatus::Credited;
        tx.completed_at_ms = Some(Utc::now().timestamp_millis());
        Ok(tx.clone())
    }

    pub fn in_flight_usd_with_portfolio_at(
        &self,
        portfolio: Option<&AccountPortfolio>,
        store: &MarketStore,
        now_ms: i64,
    ) -> Decimal {
        self.transfers
            .read()
            .iter()
            .filter(|t| {
                t.status == TransferStatus::InFlight
                    && t.expires_at_ms.is_none_or(|exp| now_ms < exp)
            })
            .map(|t| {
                let px = Self::estimate_asset_usd_price(store, &t.asset);
                if t.is_external_manual_guard {
                    let observed_drop = match (portfolio, t.baseline_source_spot_qty) {
                        (Some(pf), Some(base_q)) => {
                            (base_q - pf.spot_balance(t.from_exchange, &t.asset)).max(Decimal::ZERO)
                        }
                        _ => Decimal::ZERO,
                    };
                    let deducted = t
                        .source_deducted_amount
                        .max(observed_drop)
                        .min(t.amount);
                    let net_protected = if deducted > Decimal::ZERO {
                        (deducted - t.chain_fee)
                            .max(Decimal::ZERO)
                            .min(t.net_arrival_amount)
                    } else {
                        Decimal::ZERO
                    };
                    net_protected * px
                } else {
                    t.net_arrival_amount * px
                }
            })
            .fold(Decimal::ZERO, |a, b| a + b)
            .round_dp(2)
    }

    pub fn in_flight_usd_at(&self, store: &MarketStore, now_ms: i64) -> Decimal {
        self.in_flight_usd_with_portfolio_at(None, store, now_ms)
    }

    pub fn in_flight_usd(&self, store: &MarketStore) -> Decimal {
        self.in_flight_usd_at(store, Utc::now().timestamp_millis())
    }

    /// Synchronizes Macro Base-Inventory Perpetual Shorts in Paper/Simulation mode.
    /// In Live mode, use `try_sync_macro_base_inventory_hedge` which strictly refuses unbacked in-memory fake hedging.
    pub fn sync_macro_base_inventory_hedge(
        &self,
        portfolio: &AccountPortfolio,
        store: &MarketStore,
    ) -> MacroHedgeSnapshot {
        let mut shorts = self.macro_shorts.write();
        for asset in ["BTC", "ETH", "SOL"] {
            let total_spot: Decimal = ExchangeId::ALL
                .into_iter()
                .map(|ex| portfolio.spot_balance(ex, asset))
                .fold(Decimal::ZERO, |a, b| a + b);
            shorts.insert(asset.to_string(), total_spot.round_dp(6));
        }
        *self.macro_auto_sync.write() = true;
        drop(shorts);
        self.macro_hedge_snapshot(portfolio, store)
    }

    /// 实盘门禁版宏观底仓永续对冲同步：Live 模式下严禁不发真实交易所订单仅篡改内存 `HashMap` 伪造 `100%` 对冲率。
    pub fn try_sync_macro_base_inventory_hedge(
        &self,
        is_live_mode: bool,
        portfolio: &AccountPortfolio,
        store: &MarketStore,
    ) -> Result<MacroHedgeSnapshot> {
        if is_live_mode {
            anyhow::bail!(
                "Live Mode Safety Gate: refusing unbacked in-memory macro hedge simulation. Deploy a dedicated Canary/Production Spot-Perp Hedge StrategyInstance bound to an isolated perp subaccount for real exchange execution."
            );
        }
        Ok(self.sync_macro_base_inventory_hedge(portfolio, store))
    }

    pub fn clear_macro_hedge(&self) {
        self.macro_shorts.write().clear();
        *self.macro_auto_sync.write() = false;
    }

    pub fn macro_hedge_snapshot(
        &self,
        portfolio: &AccountPortfolio,
        store: &MarketStore,
    ) -> MacroHedgeSnapshot {
        let shorts = self.macro_shorts.read();
        let mut rows = Vec::new();
        let mut total_spot_usd = Decimal::ZERO;
        let mut total_hedged_usd = Decimal::ZERO;

        let auto_sim = *self.macro_auto_sync.read();
        for asset in ["BTC", "ETH", "SOL"] {
            let spot_qty: Decimal = ExchangeId::ALL
                .into_iter()
                .map(|ex| portfolio.spot_balance(ex, asset))
                .fold(Decimal::ZERO, |a, b| a + b);
            let pair = format!("{}/USDT", asset);
            let real_perp_short_qty: Decimal = ExchangeId::ALL
                .into_iter()
                .map(|ex| (-portfolio.perp_position(ex, &pair)).max(Decimal::ZERO))
                .fold(Decimal::ZERO, |a, b| a + b);
            let short_qty = if auto_sim {
                shorts
                    .get(asset)
                    .copied()
                    .unwrap_or(Decimal::ZERO)
                    .max(real_perp_short_qty)
            } else {
                real_perp_short_qty
            };
            let px = store.estimate_usd_price(asset).unwrap_or(Decimal::ZERO);

            let spot_usd = spot_qty * px;
            let hedged_usd = short_qty.min(spot_qty) * px;
            let unhedged_qty = (spot_qty - short_qty).round_dp(6);
            let unhedged_usd = (unhedged_qty * px).round_dp(2);
            let cov = if spot_qty > Decimal::ZERO {
                ((short_qty / spot_qty) * dec!(100))
                    .min(dec!(100))
                    .round_dp(1)
            } else {
                dec!(100)
            };

            total_spot_usd += spot_usd;
            total_hedged_usd += hedged_usd;

            rows.push(MacroAssetHedgeRow {
                asset: asset.to_string(),
                total_spot_inventory: spot_qty.round_dp(4),
                macro_perp_short_qty: short_qty.round_dp(4),
                net_unhedged_qty: unhedged_qty,
                unhedged_beta_usd: unhedged_usd,
                coverage_pct: cov,
            });
        }

        let overall_cov = if total_spot_usd > Decimal::ZERO {
            ((total_hedged_usd / total_spot_usd) * dec!(100)).round_dp(1)
        } else {
            dec!(100)
        };

        MacroHedgeSnapshot {
            auto_sync_enabled: *self.macro_auto_sync.read(),
            hedge_exchange: self.hedge_exchange(),
            total_spot_beta_usd: total_spot_usd.round_dp(2),
            total_hedged_usd: total_hedged_usd.round_dp(2),
            net_unhedged_beta_usd: (total_spot_usd - total_hedged_usd).round_dp(2),
            overall_coverage_pct: overall_cov,
            rows,
        }
    }

    /// 使用已绑定的权威交易所账本（优先返回覆盖前捕获的真实差异报告）执行金库对账。
    pub fn reconcile_ledger(
        &self,
        portfolio: &AccountPortfolio,
        store: &MarketStore,
    ) -> ReconciliationReport {
        let attached = self.attached_ledger.read().clone();
        let live_report =
            self.reconcile_ledger_with_exchange_ledger(portfolio, store, attached.as_ref());
        if !live_report.drifts.is_empty() {
            return live_report;
        }
        if let Some(cached) = self.cached_pre_overwrite_recon.read().clone() {
            if !cached.drifts.is_empty() {
                return cached;
            }
        }
        live_report
    }

    /// 将本地期望账本（`AccountPortfolio`）与独立对账进程同步的权威交易所实仓账本（`ExchangeLedgerStore` + 逐子账户现货余额）执行真实 `(account_id, exchange)` 交叉对账。
    pub fn reconcile_ledger_with_exchange_ledger(
        &self,
        portfolio: &AccountPortfolio,
        store: &MarketStore,
        exchange_ledger: Option<&crate::execution::exchange_ledger::ExchangeLedgerStore>,
    ) -> ReconciliationReport {
        self.reconcile_subaccounts_with_exchange_ledger(
            portfolio,
            store,
            &[],
            exchange_ledger,
            Utc::now().timestamp_millis(),
        )
    }

    fn reconcile_subaccounts_with_exchange_ledger(
        &self,
        portfolio: &AccountPortfolio,
        store: &MarketStore,
        incoming_spot_by_account: &[(String, ExchangeId, HashMap<String, Decimal>)],
        exchange_ledger: Option<&crate::execution::exchange_ledger::ExchangeLedgerStore>,
        now_ms: i64,
    ) -> ReconciliationReport {
        let wallet_views = portfolio.snapshot_wallets(store);
        let mut drifts = Vec::new();
        let mut max_drift = Decimal::ZERO;
        let mut unverified_accounts = 0usize;

        // 采集本轮各子账户可由交易所权威成交手续费解释的亚美分/基点残差平滑上限
        let mut fee_smoothing_allowance_by_acc: HashMap<(String, ExchangeId), Decimal> =
            HashMap::new();
        if !incoming_spot_by_account.is_empty() {
            if let Some(ledger_store) = exchange_ledger {
                let mut roll_guard = self.rolling_unexplained_drifts.write();
                for (acc_id, ex, _) in incoming_spot_by_account {
                    let key = (Self::norm_acc_key(acc_id), *ex);
                    let win = roll_guard.entry(key.clone()).or_default();
                    let mut explained_fee_allowance = Decimal::ZERO;
                    for tr in ledger_store.account_synced_trades(acc_id) {
                        if win.attributed_trade_set.insert(tr.uid.clone()) {
                            win.attributed_trade_uids.push_back(tr.uid.clone());
                            if win.attributed_trade_uids.len() > 4_096 {
                                if let Some(old_uid) = win.attributed_trade_uids.pop_front() {
                                    win.attributed_trade_set.remove(&old_uid);
                                }
                            }
                            let px = Self::estimate_asset_usd_price(store, &tr.fee_asset);
                            let fee_usd = (tr.fee.abs() * px).round_dp(4);
                            // 允许每笔新同步权威成交平滑最高 max($0.05, 50% 权威实扣费) 的本地预估费率亚美分/VIP档位微小误差
                            explained_fee_allowance += fee_usd.max(dec!(0.05));
                        }
                    }
                    if explained_fee_allowance > Decimal::ZERO {
                        fee_smoothing_allowance_by_acc
                            .insert(key, explained_fee_allowance.min(dec!(2.50)));
                    }
                }
            }
        }

        // 1. 先扫描本拍源所真实扣款增量，确保三阶段单调推进（Registered -> SourceDeducted -> Credited）：
        //    唯有 `tx.source_deducted_amount > 0` 或同拍检测到源所对应扣款后，才允许匹配目标所到账并授予本拍一次性 `just_credited_incoming_guard`！
        let mut observed_source_drops: HashMap<(ExchangeId, String), Decimal> = HashMap::new();
        for (acc_id, ex, remote_spot) in incoming_spot_by_account {
            if !portfolio.is_subaccount_hydrated(acc_id, *ex) {
                continue;
            }
            for tx in self.transfers.read().iter() {
                if tx.is_external_manual_guard
                    && tx.status == TransferStatus::InFlight
                    && tx.expires_at_ms.is_none_or(|exp| now_ms < exp)
                    && tx.from_exchange == *ex
                {
                    let local_q = portfolio.spot_balance_for_account(acc_id, *ex, &tx.asset);
                    let remote_q = remote_spot
                        .get(&tx.asset)
                        .or_else(|| remote_spot.get(&tx.asset.to_lowercase()))
                        .copied()
                        .unwrap_or(Decimal::ZERO);
                    if remote_q < local_q {
                        *observed_source_drops
                            .entry((*ex, tx.asset.clone()))
                            .or_insert(Decimal::ZERO) += local_q - remote_q;
                    }
                }
            }
        }

        // 识别本拍满足三阶段单调条件的到账划转：先不改写为 Credited，而是赋予一次性 `just_credited_incoming_guard` 豁免当拍正向增量，
        // 待本拍比对完成后再统一推进至 `TransferStatus::Credited`（同时消除未水合新目标子账户首轮水合时的受保护 NAV 双倍加计）！
        let mut transfers_to_credit_post_check: HashSet<Uuid> = HashSet::new();
        let mut just_credited_incoming_guards: HashMap<(ExchangeId, String), Decimal> =
            HashMap::new();
        if !incoming_spot_by_account.is_empty() {
            let mut rem_same_tick_drops = observed_source_drops.clone();
            let mut rem_dest_deltas: HashMap<(ExchangeId, String), Decimal> = HashMap::new();
            let mut unhydrated_dest_totals: HashMap<(ExchangeId, String), Decimal> = HashMap::new();
            for (acc_id, ex, remote_spot) in incoming_spot_by_account {
                for (raw_asset, &remote_q) in remote_spot {
                    let asset_up = raw_asset.trim().to_uppercase();
                    if portfolio.is_subaccount_hydrated(acc_id, *ex) {
                        let local_q = portfolio.spot_balance_for_account(acc_id, *ex, &asset_up);
                        if remote_q > local_q {
                            *rem_dest_deltas
                                .entry((*ex, asset_up))
                                .or_insert(Decimal::ZERO) += remote_q - local_q;
                        }
                    } else if remote_q > Decimal::ZERO {
                        *unhydrated_dest_totals
                            .entry((*ex, asset_up))
                            .or_insert(Decimal::ZERO) += remote_q;
                    }
                }
            }
            for tx in self.transfers.read().iter() {
                if !tx.is_external_manual_guard
                    || tx.status != TransferStatus::InFlight
                    || !tx.expires_at_ms.is_none_or(|exp| now_ms < exp)
                    || tx.net_arrival_amount <= Decimal::ZERO
                {
                    continue;
                }
                let prior_deducted = tx.source_deducted_amount > Decimal::ZERO;
                let same_tick_deducted = rem_same_tick_drops
                    .get_mut(&(tx.from_exchange, tx.asset.clone()))
                    .is_some_and(|avail| {
                        let req_min = tx.amount * dec!(0.50);
                        if *avail >= req_min.min(tx.amount) && *avail > Decimal::ZERO {
                            let consume = (*avail).min(tx.amount);
                            *avail -= consume;
                            true
                        } else {
                            false
                        }
                    });
                if !prior_deducted && !same_tick_deducted {
                    // 源所尚未发生任何提币扣款：严禁目标所一笔普通现货卖单提前核销人工划转保护单！
                    continue;
                }
                let threshold = tx.net_arrival_amount * dec!(0.95);
                let matched_hydrated = rem_dest_deltas
                    .get_mut(&(tx.to_exchange, tx.asset.clone()))
                    .is_some_and(|delta| {
                        if *delta >= threshold {
                            let guard_amt = (*delta).min(tx.net_arrival_amount.max(tx.amount));
                            *delta -= guard_amt;
                            *just_credited_incoming_guards
                                .entry((tx.to_exchange, tx.asset.clone()))
                                .or_insert(Decimal::ZERO) += guard_amt;
                            true
                        } else {
                            false
                        }
                    });
                let matched_first_hydration = !matched_hydrated
                    && unhydrated_dest_totals
                        .get_mut(&(tx.to_exchange, tx.asset.clone()))
                        .is_some_and(|tot| {
                            let base_dest = tx.baseline_dest_spot_qty.unwrap_or(Decimal::ZERO);
                            let net_gain = (*tot - base_dest).max(Decimal::ZERO);
                            if net_gain >= threshold {
                                *tot = (*tot - tx.net_arrival_amount).max(Decimal::ZERO);
                                true
                            } else {
                                false
                            }
                        });
                if matched_hydrated || matched_first_hydration {
                    transfers_to_credit_post_check.insert(tx.transfer_id);
                }
            }
        }

        let mut outgoing_guards: HashMap<(ExchangeId, String), Decimal> = HashMap::new();
        let mut incoming_guards: HashMap<(ExchangeId, String), Decimal> =
            just_credited_incoming_guards;
        for tx in self.transfers.read().iter() {
            if tx.status == TransferStatus::InFlight
                && tx.expires_at_ms.is_none_or(|exp| now_ms < exp)
            {
                let rem_source = (tx.amount - tx.source_deducted_amount).max(Decimal::ZERO);
                if rem_source > Decimal::ZERO {
                    *outgoing_guards
                        .entry((tx.from_exchange, tx.asset.clone()))
                        .or_insert(Decimal::ZERO) += rem_source;
                }
                // 唯有源所已确认扣款（或同拍已识别到账）才向目标所开放正向到账豁免，杜绝源所扣款前掩盖目标所异常进账
                if !transfers_to_credit_post_check.contains(&tx.transfer_id)
                    && (tx.source_deducted_amount > Decimal::ZERO || !tx.is_external_manual_guard)
                {
                    *incoming_guards
                        .entry((tx.to_exchange, tx.asset.clone()))
                        .or_insert(Decimal::ZERO) += tx.net_arrival_amount.max(tx.amount);
                }
            }
        }
        let mut consumed_outgoing: HashMap<(ExchangeId, String), Decimal> = HashMap::new();
        let mut tick_unexplained_by_acc: BTreeMap<(String, ExchangeId), (String, Decimal)> =
            BTreeMap::new();

        // 2. 逐子账户 `(account_id, exchange)` 纯现货余额覆盖前交叉对账
        for (acc_id, ex, remote_spot) in incoming_spot_by_account {
            if !portfolio.is_subaccount_hydrated(acc_id, *ex) {
                continue;
            }
            let acc_key = (Self::norm_acc_key(acc_id), *ex);
            let mut assets: std::collections::BTreeSet<String> = remote_spot
                .keys()
                .map(|a| a.trim().to_uppercase())
                .collect();
            for w in &wallet_views {
                if w.exchange == *ex {
                    for a in w.spot_balances.keys() {
                        assets.insert(a.trim().to_uppercase());
                    }
                }
            }
            for asset in assets {
                if asset.is_empty() {
                    continue;
                }
                let local_q = portfolio.spot_balance_for_account(acc_id, *ex, &asset);
                let remote_q = remote_spot
                    .get(&asset)
                    .or_else(|| remote_spot.get(&asset.to_lowercase()))
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                let raw_diff = remote_q - local_q;
                if raw_diff.abs() <= dec!(0.0001) {
                    continue;
                }
                let unattributed_abs = if raw_diff < Decimal::ZERO {
                    let rem_guard = outgoing_guards
                        .get_mut(&(*ex, asset.clone()))
                        .map(|g| {
                            let used = (*g).min(raw_diff.abs());
                            *g -= used;
                            used
                        })
                        .unwrap_or(Decimal::ZERO);
                    if rem_guard > Decimal::ZERO {
                        *consumed_outgoing
                            .entry((*ex, asset.clone()))
                            .or_insert(Decimal::ZERO) += rem_guard;
                    }
                    (raw_diff.abs() - rem_guard).max(Decimal::ZERO)
                } else {
                    let rem_guard = incoming_guards
                        .get_mut(&(*ex, asset.clone()))
                        .map(|g| {
                            let used = (*g).min(raw_diff);
                            *g -= used;
                            used
                        })
                        .unwrap_or(Decimal::ZERO);
                    (raw_diff - rem_guard).max(Decimal::ZERO)
                };
                if unattributed_abs <= dec!(0.0001) {
                    continue;
                }
                let px = Self::estimate_asset_usd_price(store, &asset);
                let mut d_usd = (unattributed_abs * px).round_dp(4);
                if let Some(allow) = fee_smoothing_allowance_by_acc.get_mut(&acc_key) {
                    if *allow > Decimal::ZERO && d_usd <= dec!(2.50) {
                        let smoothed = (*allow).min(d_usd);
                        *allow -= smoothed;
                        d_usd = (d_usd - smoothed).max(Decimal::ZERO);
                    }
                }
                let d_usd_rounded = d_usd.round_dp(2);
                if d_usd_rounded < dec!(0.01) {
                    continue;
                }
                let signed_unexplained = if raw_diff < Decimal::ZERO {
                    -d_usd_rounded
                } else {
                    d_usd_rounded
                };
                let entry = tick_unexplained_by_acc
                    .entry(acc_key.clone())
                    .or_insert_with(|| (acc_id.clone(), Decimal::ZERO));
                entry.1 += signed_unexplained;

                if d_usd_rounded > max_drift {
                    max_drift = d_usd_rounded;
                }
                drifts.push(ReconciliationDriftItem {
                    account_id: Some(acc_id.clone()),
                    exchange: *ex,
                    asset,
                    local_ledger_qty: local_q.round_dp(4),
                    exchange_reported_qty: remote_q.round_dp(4),
                    drift_qty: raw_diff.round_dp(4),
                    drift_usd: d_usd_rounded,
                });
            }
        }

        if (!consumed_outgoing.is_empty() || !transfers_to_credit_post_check.is_empty())
            && !incoming_spot_by_account.is_empty()
        {
            let mut tx_guard = self.transfers.write();
            for ((ex, asset), mut rem_to_mark) in consumed_outgoing {
                for tx in tx_guard.iter_mut() {
                    if rem_to_mark <= Decimal::ZERO {
                        break;
                    }
                    if tx.is_external_manual_guard
                        && tx.status == TransferStatus::InFlight
                        && tx.expires_at_ms.is_none_or(|exp| now_ms < exp)
                        && tx.from_exchange == ex
                        && tx.asset == asset
                    {
                        let avail = (tx.amount - tx.source_deducted_amount).max(Decimal::ZERO);
                        let take = avail.min(rem_to_mark);
                        if take > Decimal::ZERO {
                            tx.source_deducted_amount += take;
                            rem_to_mark -= take;
                        }
                    }
                }
            }
            for tx in tx_guard.iter_mut() {
                if transfers_to_credit_post_check.contains(&tx.transfer_id)
                    && tx.status == TransferStatus::InFlight
                {
                    tx.status = TransferStatus::Credited;
                    tx.completed_at_ms = Some(now_ms);
                }
            }
        }

        // 3. 逐子账户不含 `uPnL` 的合约钱包已实现现金（`perp_wallet_balance_usd`）+ 永续净持仓交叉对账
        if let Some(ledger_store) = exchange_ledger {
            let evidence = ledger_store.position_evidence();
            let mut checked_perp_exchanges = std::collections::HashSet::new();
            for status in evidence.account_statuses.iter().filter(|s| s.sync_ok) {
                let acc_key = (Self::norm_acc_key(&status.account_id), status.exchange);
                // 3a. 独立合约钱包现金对账（物理隔离现货的 Binance / Hyperliquid 等；UTA 已在步骤 2 通过 cashBal/walletBalance 完成现金比对，此处同样对显式上报的 perp_wallet_balance_usd 做同量纲校验）
                if !incoming_spot_by_account.is_empty()
                    && !Self::is_unified_cash_pool_exchange(status.exchange)
                {
                    if let (Some(expected_perp_cash), Some(remote_perp_cash)) = (
                        self.expected_perp_wallet_balance_usd(&status.account_id, status.exchange),
                        status.perp_wallet_balance_usd,
                    ) {
                        let raw_cash_diff = remote_perp_cash - expected_perp_cash;
                        let mut abs_diff = raw_cash_diff.abs().round_dp(4);
                        if let Some(allow) = fee_smoothing_allowance_by_acc.get_mut(&acc_key) {
                            if *allow > Decimal::ZERO && abs_diff <= dec!(2.50) {
                                let smoothed = (*allow).min(abs_diff);
                                *allow -= smoothed;
                                abs_diff = (abs_diff - smoothed).max(Decimal::ZERO);
                            }
                        }
                        let d_usd_rounded = abs_diff.round_dp(2);
                        if d_usd_rounded >= dec!(0.01) {
                            let signed_unexplained = if raw_cash_diff < Decimal::ZERO {
                                -d_usd_rounded
                            } else {
                                d_usd_rounded
                            };
                            let entry = tick_unexplained_by_acc
                                .entry(acc_key.clone())
                                .or_insert_with(|| (status.account_id.clone(), Decimal::ZERO));
                            entry.1 += signed_unexplained;

                            if d_usd_rounded > max_drift {
                                max_drift = d_usd_rounded;
                            }
                            drifts.push(ReconciliationDriftItem {
                                account_id: Some(status.account_id.clone()),
                                exchange: status.exchange,
                                asset: "USD:PERP_WALLET".to_string(),
                                local_ledger_qty: expected_perp_cash.round_dp(4),
                                exchange_reported_qty: remote_perp_cash.round_dp(4),
                                drift_qty: raw_cash_diff.round_dp(4),
                                drift_usd: d_usd_rounded,
                            });
                        }
                    }
                }

                let mut remote_acc_perp: HashMap<String, Decimal> = HashMap::new();
                for p in evidence
                    .positions
                    .iter()
                    .filter(|p| p.account_id == status.account_id)
                {
                    let signed = if p.direction.eq_ignore_ascii_case("SHORT") {
                        -p.quantity.abs()
                    } else {
                        p.quantity.abs()
                    };
                    if !signed.is_zero() {
                        *remote_acc_perp
                            .entry(p.symbol.trim().to_uppercase())
                            .or_insert(Decimal::ZERO) += signed;
                    }
                }
                if portfolio.is_subaccount_hydrated(&status.account_id, status.exchange) {
                    checked_perp_exchanges.insert(status.exchange);
                    let mut all_syms: std::collections::BTreeSet<String> =
                        remote_acc_perp.keys().cloned().collect();
                    for w in &wallet_views {
                        if w.exchange == status.exchange {
                            for sym in w.perp_positions.keys() {
                                all_syms.insert(sym.trim().to_uppercase());
                            }
                        }
                    }
                    for sym in all_syms {
                        let local_perp = portfolio.perp_position_for_account(
                            &status.account_id,
                            status.exchange,
                            &sym,
                        );
                        let remote_perp =
                            remote_acc_perp.get(&sym).copied().unwrap_or(Decimal::ZERO);
                        let diff = remote_perp - local_perp;
                        if diff.abs() > dec!(0.0001) {
                            let base = sym.split('/').next().unwrap_or(&sym);
                            let px = Self::estimate_asset_usd_price(store, base);
                            let d_usd = (diff.abs() * px).round_dp(2);
                            if d_usd > max_drift {
                                max_drift = d_usd;
                            }
                            drifts.push(ReconciliationDriftItem {
                                account_id: Some(status.account_id.clone()),
                                exchange: status.exchange,
                                asset: format!("{sym}:PERP"),
                                local_ledger_qty: local_perp.round_dp(4),
                                exchange_reported_qty: remote_perp.round_dp(4),
                                drift_qty: diff.round_dp(4),
                                drift_usd: d_usd,
                            });
                        }
                    }
                }
            }

            for ex in ExchangeId::ALL {
                if checked_perp_exchanges.contains(&ex) {
                    continue;
                }
                let authoritative_perp = ledger_store.signed_perp_positions_by_exchange(ex);
                let mut all_syms: std::collections::BTreeSet<String> =
                    authoritative_perp.keys().cloned().collect();
                for w in &wallet_views {
                    if w.exchange == ex {
                        for sym in w.perp_positions.keys() {
                            all_syms.insert(sym.clone());
                        }
                    }
                }
                for sym in all_syms {
                    let local_perp = portfolio.perp_position(ex, &sym);
                    let remote_perp = authoritative_perp.get(&sym).copied().unwrap_or(Decimal::ZERO);
                    let diff = remote_perp - local_perp;
                    if diff.abs() > dec!(0.0001) {
                        let base = sym.split('/').next().unwrap_or(&sym);
                        let px = Self::estimate_asset_usd_price(store, base);
                        let d_usd = (diff.abs() * px).round_dp(2);
                        if d_usd > max_drift {
                            max_drift = d_usd;
                        }
                        let single_acc_id = evidence
                            .account_statuses
                            .iter()
                            .find(|s| s.exchange == ex && s.sync_ok)
                            .map(|s| s.account_id.clone());
                        drifts.push(ReconciliationDriftItem {
                            account_id: single_acc_id,
                            exchange: ex,
                            asset: format!("{sym}:PERP"),
                            local_ledger_qty: local_perp.round_dp(4),
                            exchange_reported_qty: remote_perp.round_dp(4),
                            drift_qty: diff.round_dp(4),
                            drift_usd: d_usd,
                        });
                    }
                }
            }
        }

        // 4. 维护滚动 24h 累计未解释残差 `cumulative_unexplained_drift_usd`：慢速漏币累计超 `$10` 同样触发硬熔断
        if !incoming_spot_by_account.is_empty() && !tick_unexplained_by_acc.is_empty() {
            let cutoff = now_ms.saturating_sub(CUMULATIVE_UNEXPLAINED_DRIFT_WINDOW_MS);
            let mut roll_guard = self.rolling_unexplained_drifts.write();
            for ((acc_norm, ex), (orig_acc_id, signed_delta)) in tick_unexplained_by_acc {
                let win = roll_guard.entry((acc_norm, ex)).or_default();
                while win.samples.front().is_some_and(|(ts, _)| *ts < cutoff) {
                    win.samples.pop_front();
                }
                if signed_delta.abs() >= dec!(0.01) {
                    win.samples.push_back((now_ms, signed_delta));
                }
                let cumulative_signed: Decimal = win.samples.iter().map(|(_, d)| *d).sum();
                let cumulative_abs = cumulative_signed.abs().round_dp(2);
                if cumulative_abs > LIVE_RECONCILIATION_DRIFT_TOLERANCE_USD
                    && cumulative_abs > max_drift
                {
                    max_drift = cumulative_abs;
                    drifts.push(ReconciliationDriftItem {
                        account_id: Some(orig_acc_id),
                        exchange: ex,
                        asset: "CUMULATIVE_24H_DRIFT".to_string(),
                        local_ledger_qty: Decimal::ZERO,
                        exchange_reported_qty: cumulative_signed.round_dp(4),
                        drift_qty: cumulative_signed.round_dp(4),
                        drift_usd: cumulative_abs,
                    });
                }
            }
        }

        if let Some(ledger_store) = exchange_ledger {
            let snap = ledger_store.snapshot(0, 0);
            unverified_accounts = snap
                .account_statuses
                .iter()
                .filter(|a| !a.sync_ok)
                .count();
        }

        let status = if !drifts.is_empty() {
            "DRIFT_DETECTED".to_string()
        } else if unverified_accounts > 0 {
            "LEDGER_SYNC_DEGRADED".to_string()
        } else {
            "RECONCILED_OK".to_string()
        };

        let checked_accounts = wallet_views.len();
        ReconciliationReport {
            checked_at_ms: now_ms,
            status,
            total_accounts_checked: checked_accounts,
            max_drift_usd: max_drift,
            drifts,
        }
    }

    pub fn snapshot(&self, portfolio: &AccountPortfolio, store: &MarketStore) -> TreasurySnapshot {
        let wallets = portfolio.snapshot_wallets(store);
        let mut wallet_eq: Decimal = wallets.iter().map(|w| w.estimated_equity_usd).sum();
        if let Some(ref ledger_store) = *self.attached_ledger.read() {
            let evidence = ledger_store.position_evidence();
            for st in evidence.account_statuses.iter().filter(|s| s.sync_ok) {
                if Self::is_unified_cash_pool_exchange(st.exchange) {
                    // UTA 账户的 spot_balances 已包含全币种已实现钱包现金，此处仅叠加合约未实现浮盈 uPnL = perp_equity_usd - perp_wallet_balance_usd
                    if let (Some(eq), Some(cash)) = (st.perp_equity_usd, st.perp_wallet_balance_usd)
                    {
                        wallet_eq += eq - cash;
                    }
                } else if let Some(perp_eq) = st.perp_equity_usd.or(st.perp_wallet_balance_usd) {
                    wallet_eq += perp_eq;
                }
            }
        }
        let last_reconciliation = self.reconcile_ledger(portfolio, store);
        let inflight =
            self.in_flight_usd_with_portfolio_at(Some(portfolio), store, Utc::now().timestamp_millis());
        let in_flight_transfers = { self.transfers.read().clone() };
        let macro_hedge = self.macro_hedge_snapshot(portfolio, store);
        let hlp_snap = self.hlp_vault.snapshot();
        TreasurySnapshot {
            wallet_equity_usd: wallet_eq.round_dp(2),
            in_flight_usd: inflight,
            total_protected_nav_usd: (wallet_eq + inflight + hlp_snap.deposited_equity_usdc)
                .round_dp(2),
            macro_hedge,
            in_flight_transfers,
            last_reconciliation,
            hlp_vault: hlp_snap,
        }
    }
}
