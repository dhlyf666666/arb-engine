//! K线信号策略实盘执行器（绑定真实 `ExchangeAccount`，通过 `LiveRestExecutor` 路由永续合约真实下单、只减仓平仓与三态不确定性对账隔离）。

use std::collections::HashMap;
use std::time::Duration;

use anyhow::{bail, Result};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tracing::warn;
use uuid::Uuid;

use arb_strategy::screening_lab::{
    ForwardTrialMarketContext, KlineExecutionMode, KlineLiveOrderRecord, KlineScreeningEngine,
    KlineStrategyCandidate, KlineTimeframe, KlineTrialLedgerState, LabStrategyFamily,
    TrialTradeRecord, TrialVirtualPosition,
};
use arb_venues::execution::{next_neutral_client_order_id, ExchangeExecutor};

use crate::accounts::{AccountEnvironment, AccountRegistry, ExchangeAccount};
use crate::catalog::InstrumentCatalog;
use crate::execution::live::{CredentialVault, LiveRestExecutor};
use crate::persistence::AuditStore;
use crate::risk::RiskEngine;
use crate::types::{
    ExchangeId, InstrumentType, OrderDeliveryCertainty, OrderRequest, OrderType, Side,
};

use super::feed_client::is_supported_kline_venue;

const BPS_DIVISOR: Decimal = dec!(10_000);
const MIN_LIVE_CAPITAL_USD: Decimal = dec!(20);
const MIN_LIVE_NOTIONAL_USD: Decimal = dec!(10);
const MAX_RECENT_LIVE_ORDERS: usize = 80;
const MAX_RECENT_TRADES: usize = 80;

/// 实盘 K 线信号执行器外部依赖集合（由控制面 `ArbitrageEngine` 启动时注入）。
#[derive(Clone)]
pub struct KlineLiveExecutionDeps {
    pub live_executor: LiveRestExecutor,
    pub credential_vault: CredentialVault,
    pub account_registry: AccountRegistry,
    pub risk_engine: RiskEngine,
    pub catalog: InstrumentCatalog,
    pub audit_store: AuditStore,
}

/// 实盘部署请求载荷。
#[derive(Debug, Clone, Deserialize)]
pub struct DeployKlineLiveInput {
    pub candidate: KlineStrategyCandidate,
    pub account_id: String,
    pub allocated_capital_usd: Decimal,
    #[serde(default = "default_live_cb_pct")]
    pub max_drawdown_circuit_breaker_pct: Decimal,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

fn default_live_cb_pct() -> Decimal {
    dec!(15.0)
}

fn default_true() -> bool {
    true
}

/// 实盘 K 线信号策略组合汇总指标快照。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct KlineLivePortfolioSummary {
    pub total_strategies: usize,
    pub active_count: usize,
    pub open_positions_count: usize,
    pub circuit_broken_count: usize,
    pub quarantined_count: usize,
    pub total_initial_usd: Decimal,
    pub total_equity_usd: Decimal,
    pub total_net_pnl_usd: Decimal,
    pub total_fees_usd: Decimal,
    pub total_funding_net_usd: Decimal,
}

/// 可用于挂载 K 线信号策略实盘的交易所账户视图（含不可用原因说明）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KlineEligibleAccountView {
    pub account_id: String,
    pub label: String,
    pub exchange: ExchangeId,
    pub environment: String,
    pub enabled: bool,
    pub has_credentials: bool,
    pub withdraw_permission_warning: bool,
    pub perp_taker_bps: Decimal,
    pub eligible: bool,
    pub ineligible_reason: Option<String>,
}

/// 将 `AccountRegistry` 中的全部账户评估为可挂载 K 线实盘的下拉视图。
pub fn list_eligible_accounts(registry: &AccountRegistry) -> Vec<KlineEligibleAccountView> {
    let mut out = Vec::new();
    for acc in registry.list() {
        let has_creds = acc.has_api_credentials();
        let reason = account_ineligible_reason(&acc, has_creds);
        out.push(KlineEligibleAccountView {
            account_id: acc.account_id,
            label: acc.label,
            exchange: acc.exchange,
            environment: format!("{:?}", acc.environment).to_lowercase(),
            enabled: acc.enabled,
            has_credentials: has_creds,
            withdraw_permission_warning: acc.withdraw_permission_warning,
            perp_taker_bps: acc.perp_taker_bps,
            eligible: reason.is_none(),
            ineligible_reason: reason,
        });
    }
    out.sort_by(|a, b| b.eligible.cmp(&a.eligible).then_with(|| a.account_id.cmp(&b.account_id)));
    out
}

fn account_ineligible_reason(acc: &ExchangeAccount, has_creds: bool) -> Option<String> {
    if !is_supported_kline_venue(acc.exchange) {
        return Some(format!("暂不支持 {} 公开 K 线源（支持 Binance / Hyperliquid / OKX / Bybit）", acc.exchange));
    }
    if acc.environment == AccountEnvironment::LocalPaper {
        return Some("本地模拟账户不支持实盘发单，请选择主网或测试网 API 账户".to_string());
    }
    if !acc.enabled {
        return Some("账户已停用".to_string());
    }
    if !has_creds {
        return Some("未配置 API 密钥".to_string());
    }
    if acc.withdraw_permission_warning && acc.environment == AccountEnvironment::Mainnet {
        return Some("检测到提现权限风险，主网实盘已拦截".to_string());
    }
    None
}

/// 校验目标账户资格与同账户同币种永续合约独占性，防止两个实盘策略共享同一物理仓位导致互平/翻倍敞口。
pub fn validate_live_account_and_exclusivity(
    registry: &AccountRegistry,
    existing_ledgers: &HashMap<String, KlineTrialLedgerState>,
    account_id: &str,
    symbols: &[String],
    self_strategy_id: Option<&str>,
    allocated_capital_usd: Decimal,
) -> Result<ExchangeAccount> {
    if allocated_capital_usd < MIN_LIVE_CAPITAL_USD {
        bail!("实盘分配本金至少需 {MIN_LIVE_CAPITAL_USD} USDT");
    }
    let acc = registry
        .get(account_id)
        .ok_or_else(|| anyhow::anyhow!("账户 '{}' 不存在", account_id))?;
    if let Some(reason) = account_ineligible_reason(&acc, acc.has_api_credentials()) {
        bail!("账户 '{}' 不可用于实盘：{reason}", acc.label);
    }
    for other in existing_ledgers.values() {
        if other.execution_mode != KlineExecutionMode::Live {
            continue;
        }
        if self_strategy_id == Some(other.strategy_id.as_str()) {
            continue;
        }
        if other.account_id.as_deref() != Some(acc.account_id.as_str()) {
            continue;
        }
        if !other.enabled && other.positions.is_empty() {
            continue;
        }
        for sym in symbols {
            if other.symbols.iter().any(|s| s == sym) {
                bail!(
                    "同账户同币种独占拦截：账户 '{}' 已有实盘策略 '{}' 占用 {}（请先停用并平仓）",
                    acc.label,
                    other.strategy_id,
                    sym
                );
            }
        }
    }
    Ok(acc)
}

/// 推进单个实盘 K 线策略账本：计提资金费率 -> 刷新浮动盈亏 -> 回撤熔断与盘中 SL/TP `reduceOnly` 平仓 -> 收盘信号执行。
pub async fn step_live_ledger_on_tick(
    ledger: &mut KlineTrialLedgerState,
    deps: &KlineLiveExecutionDeps,
    ctx: &ForwardTrialMarketContext<'_>,
) -> bool {
    if ledger.ambiguous_quarantined || ledger.circuit_broken {
        ledger.last_synced_at_ms = ctx.now_ms;
        return false;
    }
    let mut dirty = accrue_and_mark_live_mtm(ledger, ctx.funding_by_symbol, ctx.live_prices, ctx.now_ms);

    // 1. 回撤硬熔断：立即向交易所发起 reduceOnly 全平并永久冻结（需人工重置）
    if ledger.enabled
        && !ledger.positions.is_empty()
        && ledger.current_drawdown_pct >= ledger.max_drawdown_circuit_breaker_pct
    {
        let reason = format!(
            "实盘回撤达 {:.2}% >= {:.2}% 自动强平熔断",
            ledger.current_drawdown_pct, ledger.max_drawdown_circuit_breaker_pct
        );
        flatten_all_live_positions(ledger, deps, ctx.live_prices, ctx.now_ms, &reason).await;
        if !ledger.ambiguous_quarantined {
            ledger.circuit_broken = true;
            ledger.enabled = false;
            ledger.circuit_break_reason = Some(reason);
            ledger.circuit_broken_at_ms = Some(ctx.now_ms);
        }
        return true;
    }

    // 2. 盘中实时价检查硬止损 / 移动止损 / 止盈（真实 reduceOnly 平仓）
    if !ledger.positions.is_empty() {
        let closed_any = check_and_execute_live_sltp(ledger, deps, ctx.live_prices, ctx.now_ms).await;
        dirty |= closed_any;
        if ledger.ambiguous_quarantined {
            return true;
        }
    }

    // 3. 按策略类型推进最新已闭合 K 线信号
    if ledger.family == LabStrategyFamily::CrossSectionalPair
        || ledger.family == LabStrategyFamily::MultiAssetRotation
    {
        ledger.latest_indicator_summary = "组合轮动/配对家族暂建议模拟试跑，实盘优先启用单币种信号策略".to_string();
        return dirty;
    }
    let Some(sym) = ledger.symbols.first().cloned() else { return dirty; };
    let Some(bars) = ctx.candles_by_key.get(&(sym.clone(), ledger.timeframe)) else { return dirty; };
    let htf_4h = ctx.candles_by_key.get(&(sym.clone(), KlineTimeframe::H4)).map(Vec::as_slice);
    let funding = ctx.funding_by_symbol.get(&sym).map(Vec::as_slice).unwrap_or(&[]);
    let cur_dir = ledger.positions.first().map(|p| p.direction).unwrap_or(0);
    let (close_ts, close_px, summary, dec_opt) =
        KlineScreeningEngine::evaluate_latest_single_signal(&ledger.candidate, bars, funding, htf_4h, cur_dir);
    ledger.latest_indicator_summary = summary;
    ledger.last_synced_at_ms = ctx.now_ms;

    // 首次部署仅锚定最新已闭合 K 线，绝不在刚上线瞬间追溯开仓
    if ledger.last_evaluated_bar_close_ms == 0 {
        ledger.last_evaluated_bar_close_ms = close_ts;
        return true;
    }
    if !ledger.enabled || close_ts <= ledger.last_evaluated_bar_close_ms {
        return dirty;
    }
    ledger.last_evaluated_bar_close_ms = close_ts;
    let Some(decision) = dec_opt else { return true; };

    let exec_px = ctx.live_prices.get(&sym).copied().filter(|p| *p > Decimal::ZERO).unwrap_or(close_px);
    if decision.force_exit && cur_dir != 0 {
        flatten_all_live_positions(ledger, deps, ctx.live_prices, ctx.now_ms, "策略收盘信号平仓").await;
        if ledger.ambiguous_quarantined {
            return true;
        }
    }
    let cur_dir_after = ledger.positions.first().map(|p| p.direction).unwrap_or(0);
    if decision.entry_dir != 0 && decision.entry_dir != cur_dir_after {
        let rk_snap = deps.risk_engine.status_snapshot();
        if rk_snap.circuit_breaker_active || rk_snap.isolated_venues.contains(&ledger.venue) {
            ledger.last_live_error = Some("全局风控熔断或交易所已隔离，拦截实盘开仓".to_string());
            return true;
        }
        if cur_dir_after != 0 {
            flatten_all_live_positions(ledger, deps, ctx.live_prices, ctx.now_ms, "策略信号反手平仓").await;
            if ledger.ambiguous_quarantined || !ledger.positions.is_empty() {
                return true;
            }
        }
        if ledger.pause_new_orders {
            ledger.recompute_equity_and_drawdown();
            return true;
        }
        let side = if decision.entry_dir > 0 { Side::Buy } else { Side::Sell };
        let notional = (ledger.equity_usd * decision.leverage_frac).max(Decimal::ZERO);
        let raw_qty = if exec_px > Decimal::ZERO { notional / exec_px } else { Decimal::ZERO };
        match execute_live_perp_order(
            ledger,
            deps,
            LiveOrderSpec {
                symbol: &sym,
                side,
                raw_qty,
                ref_px: exec_px,
                reduce_only: false,
                reason: "策略收盘信号开仓",
                now_ms: ctx.now_ms,
            },
        )
        .await
        {
            LiveOrderOutcome::Filled { qty, avg_px, fee_usd, .. } => {
                ledger.fees_paid_usd += fee_usd.round_dp(6);
                ledger.last_live_error = None;
                ledger.positions.push(TrialVirtualPosition {
                    symbol: sym,
                    direction: decision.entry_dir,
                    quantity: qty,
                    entry_price: avg_px,
                    last_price: avg_px,
                    notional_usd: (qty * avg_px).round_dp(4),
                    stop_price: decision.stop_price.map(|p| p.round_dp(6)),
                    take_profit_price: decision.take_profit_price.map(|p| p.round_dp(6)),
                    trailing_atr_mult: decision.trailing_atr_mult,
                    entry_atr: decision.atr_val.round_dp(8),
                    peak_fav_price: avg_px,
                    opened_at_ms: ctx.now_ms,
                    opened_bar_close_ms: close_ts,
                    ladder_filled_rungs: 1,
                    unrealized_pnl_usd: Decimal::ZERO,
                });
            }
            LiveOrderOutcome::Rejected(err) => {
                ledger.last_live_error = Some(err);
            }
            LiveOrderOutcome::Quarantined(err) => {
                ledger.ambiguous_quarantined = true;
                ledger.enabled = false;
                ledger.last_live_error = Some(err);
            }
        }
    }
    ledger.recompute_equity_and_drawdown();
    true
}

/// 立即向交易所发送 `reduceOnly` 市价平仓指令清掉实盘账本全部持仓。
pub async fn flatten_all_live_positions(
    ledger: &mut KlineTrialLedgerState,
    deps: &KlineLiveExecutionDeps,
    live_prices: &HashMap<String, Decimal>,
    now_ms: i64,
    reason: &str,
) -> usize {
    flatten_live_positions_scoped(ledger, deps, live_prices, None, now_ms, reason).await
}

/// 按可选币对范围向交易所发送 `reduceOnly` 市价平仓指令（`symbol_filter = None` 表示全平）。
pub async fn flatten_live_positions_scoped(
    ledger: &mut KlineTrialLedgerState,
    deps: &KlineLiveExecutionDeps,
    live_prices: &HashMap<String, Decimal>,
    symbol_filter: Option<&str>,
    now_ms: i64,
    reason: &str,
) -> usize {
    let mut keep = Vec::new();
    let mut closed = 0usize;
    let target_upper = symbol_filter.map(|s| s.trim().to_uppercase());
    for pos in std::mem::take(&mut ledger.positions) {
        if let Some(ref target) = target_upper {
            if pos.symbol.trim().to_uppercase() != *target {
                keep.push(pos);
                continue;
            }
        }
        let ref_px = live_prices.get(&pos.symbol).copied().filter(|p| *p > Decimal::ZERO).unwrap_or(pos.last_price);
        let close_side = if pos.direction > 0 { Side::Sell } else { Side::Buy };
        match execute_live_perp_order(
            ledger,
            deps,
            LiveOrderSpec {
                symbol: &pos.symbol,
                side: close_side,
                raw_qty: pos.quantity,
                ref_px,
                reduce_only: true,
                reason,
                now_ms,
            },
        )
        .await
        {
            LiveOrderOutcome::Filled { qty, avg_px, fee_usd, exchange_order_id } => {
                closed += 1;
                record_live_closed_trade(ledger, pos, qty, avg_px, fee_usd, exchange_order_id, now_ms, reason);
            }
            LiveOrderOutcome::Rejected(err) => {
                ledger.last_live_error = Some(format!("实盘平仓被拒：{err}"));
                keep.push(pos);
            }
            LiveOrderOutcome::Quarantined(err) => {
                ledger.ambiguous_quarantined = true;
                ledger.enabled = false;
                ledger.last_live_error = Some(err);
                keep.push(pos);
            }
        }
    }
    ledger.positions = keep;
    ledger.recompute_equity_and_drawdown();
    closed
}

async fn check_and_execute_live_sltp(
    ledger: &mut KlineTrialLedgerState,
    deps: &KlineLiveExecutionDeps,
    live_prices: &HashMap<String, Decimal>,
    now_ms: i64,
) -> bool {
    let mut keep = Vec::with_capacity(ledger.positions.len());
    let mut changed = false;
    for mut pos in std::mem::take(&mut ledger.positions) {
        let px = live_prices.get(&pos.symbol).copied().filter(|p| *p > Decimal::ZERO).unwrap_or(pos.last_price);
        pos.last_price = px;
        if let Some(trail_mult) = pos.trailing_atr_mult {
            let unit_atr = if pos.entry_atr > Decimal::ZERO { pos.entry_atr } else { pos.entry_price * dec!(0.01) };
            let dist = unit_atr * trail_mult;
            if pos.direction > 0 && px > pos.peak_fav_price {
                pos.peak_fav_price = px;
                let next = (px - dist).max(dec!(0.00000001)).round_dp(6);
                pos.stop_price = Some(pos.stop_price.map_or(next, |o| o.max(next)));
                changed = true;
            } else if pos.direction < 0 && px < pos.peak_fav_price {
                pos.peak_fav_price = px;
                let next = (px + dist).round_dp(6);
                pos.stop_price = Some(pos.stop_price.map_or(next, |o| o.min(next)));
                changed = true;
            }
        }
        let trigger_reason = if pos.stop_price.is_some_and(|sl| (pos.direction > 0 && px <= sl) || (pos.direction < 0 && px >= sl)) {
            Some("硬止损实盘平仓")
        } else if pos.take_profit_price.is_some_and(|tp| (pos.direction > 0 && px >= tp) || (pos.direction < 0 && px <= tp)) {
            Some("限价止盈实盘平仓")
        } else {
            None
        };
        if let Some(reason) = trigger_reason {
            let close_side = if pos.direction > 0 { Side::Sell } else { Side::Buy };
            changed = true;
            match execute_live_perp_order(
                ledger,
                deps,
                LiveOrderSpec { symbol: &pos.symbol, side: close_side, raw_qty: pos.quantity, ref_px: px, reduce_only: true, reason, now_ms },
            )
            .await
            {
                LiveOrderOutcome::Filled { qty, avg_px, fee_usd, exchange_order_id } => {
                    record_live_closed_trade(ledger, pos, qty, avg_px, fee_usd, exchange_order_id, now_ms, reason);
                }
                LiveOrderOutcome::Rejected(err) => {
                    ledger.last_live_error = Some(err);
                    keep.push(pos);
                }
                LiveOrderOutcome::Quarantined(err) => {
                    ledger.ambiguous_quarantined = true;
                    ledger.enabled = false;
                    ledger.last_live_error = Some(err);
                    keep.push(pos);
                }
            }
        } else {
            keep.push(pos);
        }
    }
    ledger.positions = keep;
    ledger.recompute_equity_and_drawdown();
    changed
}

struct LiveOrderSpec<'a> {
    symbol: &'a str,
    side: Side,
    raw_qty: Decimal,
    ref_px: Decimal,
    reduce_only: bool,
    reason: &'a str,
    now_ms: i64,
}

enum LiveOrderOutcome {
    Filled { qty: Decimal, avg_px: Decimal, fee_usd: Decimal, exchange_order_id: Option<String> },
    Rejected(String),
    Quarantined(String),
}

async fn execute_live_perp_order(
    ledger: &mut KlineTrialLedgerState,
    deps: &KlineLiveExecutionDeps,
    spec: LiveOrderSpec<'_>,
) -> LiveOrderOutcome {
    let Some(account_id) = ledger.account_id.clone() else {
        return LiveOrderOutcome::Rejected("实盘策略未绑定交易账户".to_string());
    };
    let cat_spec = deps.catalog.get(ledger.venue, spec.symbol, InstrumentType::Perp);
    let qty = match &cat_spec {
        Some(cs) => cs.floor_base_qty(spec.raw_qty),
        None if spec.reduce_only => spec.raw_qty,
        None => return LiveOrderOutcome::Rejected(format!("{} {} 合约精度未同步，请先在币对上架目录同步", ledger.venue, spec.symbol)),
    };
    if !spec.reduce_only {
        let min_qty = cat_spec.as_ref().map(|c| c.effective_min_base_qty()).unwrap_or(Decimal::ZERO);
        let min_notional = cat_spec.as_ref().map(|c| c.min_notional_usd).unwrap_or(MIN_LIVE_NOTIONAL_USD).max(MIN_LIVE_NOTIONAL_USD);
        if qty <= Decimal::ZERO || qty < min_qty || (qty * spec.ref_px) < min_notional {
            return LiveOrderOutcome::Rejected(format!(
                "下单量 {qty}（名义 {:.2} USDT）低于最小限制 ({min_qty} / {min_notional} USDT)",
                qty * spec.ref_px
            ));
        }
    }
    let client_order_id = next_neutral_client_order_id(if spec.reduce_only { 'x' } else { 'n' });
    let req = OrderRequest {
        client_order_id: client_order_id.clone(),
        exchange: ledger.venue,
        symbol: spec.symbol.to_string(),
        instrument: InstrumentType::Perp,
        side: spec.side,
        order_type: OrderType::Market,
        quantity: qty,
        limit_price: (spec.ref_px > Decimal::ZERO).then_some(spec.ref_px),
        decision_expected_price: (spec.ref_px > Decimal::ZERO).then_some(spec.ref_px),
        is_rollback: false,
        reduce_only: spec.reduce_only,
    };
    let scoped = HashMap::from([(ledger.venue, account_id.clone())]);
    let res = deps
        .credential_vault
        .with_scoped_accounts(scoped.clone(), deps.live_executor.execute_order(0, req.clone()))
        .await;

    let (mut certainty, mut filled_qty, mut avg_px, mut fee_usd, mut ex_oid, mut err_opt) = (
        res.certainty,
        res.filled_qty,
        res.avg_fill_price,
        res.authoritative_fee_usd.unwrap_or(res.fee_usd),
        res.exchange_order_id.clone(),
        res.error.clone(),
    );

    if certainty == OrderDeliveryCertainty::AmbiguousTimeout {
        tokio::time::sleep(Duration::from_millis(600)).await;
        match deps
            .credential_vault
            .with_scoped_accounts(scoped, deps.live_executor.reconcile_ambiguous_order(&req, spec.now_ms))
            .await
        {
            Some(prog) if prog.filled_qty > Decimal::ZERO => {
                certainty = OrderDeliveryCertainty::Confirmed;
                filled_qty = prog.filled_qty;
                avg_px = if prog.avg_fill_price > Decimal::ZERO { prog.avg_fill_price } else { spec.ref_px };
                ex_oid = Some(prog.exchange_order_id);
                if fee_usd <= Decimal::ZERO {
                    fee_usd = (filled_qty * avg_px * ledger.taker_fee_bps / BPS_DIVISOR).round_dp(6);
                }
                err_opt = None;
            }
            Some(prog) if prog.is_terminal => {
                certainty = OrderDeliveryCertainty::RejectedZeroExposure;
                err_opt = Some("超时反查确认零成交（已安全取消）".to_string());
            }
            _ => {
                warn!(strategy_id = %ledger.strategy_id, client_order_id = %client_order_id, "实盘委托超时且反查未决，隔离冻结");
            }
        }
    }

    ledger.recent_live_orders.insert(
        0,
        KlineLiveOrderRecord {
            timestamp_ms: spec.now_ms,
            client_order_id: client_order_id.clone(),
            exchange_order_id: ex_oid.clone(),
            symbol: spec.symbol.to_string(),
            side: spec.side.as_upper().to_string(),
            reduce_only: spec.reduce_only,
            requested_qty: qty,
            filled_qty,
            avg_fill_price: avg_px,
            fee_usd,
            certainty: format!("{certainty:?}"),
            reason: spec.reason.to_string(),
            error: err_opt.clone(),
        },
    );
    ledger.recent_live_orders.truncate(MAX_RECENT_LIVE_ORDERS);
    deps.audit_store.record(
        "kline-live-runner".to_string(),
        "kline_live",
        if spec.reduce_only { "close_order" } else { "open_order" },
        format!(
            "{} {} {} {} qty={filled_qty}/{qty} px={avg_px} certainty={certainty:?} ({})",
            ledger.strategy_id, ledger.venue, spec.symbol, spec.side.as_upper(), spec.reason
        ),
        0,
    );

    match certainty {
        OrderDeliveryCertainty::Confirmed if filled_qty > Decimal::ZERO => LiveOrderOutcome::Filled {
            qty: filled_qty,
            avg_px: if avg_px > Decimal::ZERO { avg_px } else { spec.ref_px },
            fee_usd,
            exchange_order_id: ex_oid,
        },
        OrderDeliveryCertainty::AmbiguousTimeout => LiveOrderOutcome::Quarantined(
            err_opt.unwrap_or_else(|| format!("委托 {client_order_id} 状态未知，已自动隔离暂停，请核对交易所持仓后手动解除")),
        ),
        _ => LiveOrderOutcome::Rejected(err_opt.unwrap_or_else(|| "交易所拒单零成交".to_string())),
    }
}

fn accrue_and_mark_live_mtm(
    ledger: &mut KlineTrialLedgerState,
    funding_by_symbol: &HashMap<String, Vec<arb_strategy::screening_lab::HourlyFundingSample>>,
    live_prices: &HashMap<String, Decimal>,
    now_ms: i64,
) -> bool {
    let mut dirty = false;
    if ledger.positions.is_empty() {
        ledger.last_funding_accrued_ms = now_ms;
    } else {
        let since_ms = ledger.last_funding_accrued_ms;
        for pos in &ledger.positions {
            if let Some(samples) = funding_by_symbol.get(&pos.symbol) {
                for s in samples {
                    if s.timestamp_ms > since_ms && s.timestamp_ms <= now_ms {
                        let cf = -(pos.quantity * pos.last_price * s.hourly_rate * Decimal::from(pos.direction));
                        ledger.funding_net_usd += cf.round_dp(6);
                        dirty = true;
                    }
                }
            }
        }
        ledger.last_funding_accrued_ms = now_ms;
    }
    for pos in &mut ledger.positions {
        if let Some(&px) = live_prices.get(&pos.symbol).filter(|p| **p > Decimal::ZERO) {
            pos.last_price = px;
            pos.unrealized_pnl_usd = ((px - pos.entry_price) * pos.quantity * Decimal::from(pos.direction)).round_dp(6);
            dirty = true;
        }
    }
    ledger.last_synced_at_ms = now_ms;
    ledger.recompute_equity_and_drawdown();
    dirty
}

fn record_live_closed_trade(
    ledger: &mut KlineTrialLedgerState,
    pos: TrialVirtualPosition,
    filled_qty: Decimal,
    exit_px: Decimal,
    fee_usd: Decimal,
    exchange_order_id: Option<String>,
    now_ms: i64,
    reason: &str,
) {
    let gross = ((exit_px - pos.entry_price) * filled_qty * Decimal::from(pos.direction)).round_dp(6);
    let fee = fee_usd.round_dp(6);
    let net = gross - fee;
    ledger.realized_pnl_usd += gross;
    ledger.fees_paid_usd += fee;
    ledger.trades_count += 1;
    if net > Decimal::ZERO {
        ledger.winning_trades_count += 1;
    }
    ledger.recent_trades.insert(
        0,
        TrialTradeRecord {
            trade_id: Uuid::new_v4().simple().to_string(),
            symbol: pos.symbol,
            direction: pos.direction,
            entry_price: pos.entry_price,
            exit_price: exit_px,
            quantity: filled_qty,
            notional_usd: (filled_qty * exit_px).round_dp(4),
            gross_pnl_usd: gross,
            fee_usd: fee,
            net_pnl_usd: net,
            opened_at_ms: pos.opened_at_ms,
            closed_at_ms: now_ms,
            exit_reason: reason.to_string(),
            exchange_order_id,
        },
    );
    ledger.recent_trades.truncate(MAX_RECENT_TRADES);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::accounts::{AccountMarginMode, UpsertAccountPayload};
    use crate::security::SecretCipher;
    use arb_strategy::screening_lab::verified_24_paper_trial_specs;

    #[test]
    fn validates_withdrawal_key_and_same_account_symbol_exclusivity() {
        let reg = AccountRegistry::new_with_db_and_seed(SecretCipher::from_env(), None, false);
        let acc = reg
            .upsert(UpsertAccountPayload {
                account_id: "bn-live-test".to_string(),
                label: "Binance Live Test".to_string(),
                exchange: ExchangeId::Binance,
                enabled: true,
                environment: AccountEnvironment::Mainnet,
                margin_mode: AccountMarginMode::ClassicSplit,
                vip_tier: "VIP0".to_string(),
                spot_maker_bps: dec!(10),
                spot_taker_bps: dec!(10),
                perp_maker_bps: dec!(2),
                perp_taker_bps: dec!(5),
                platform_token_fee_discount: false,
                max_orders_per_sec: 10,
                rest_weight_per_min: 1200,
                raw_api_key: Some("test-api-key-123456".to_string()),
                raw_api_secret: Some("test-api-secret-123456".to_string()),
                raw_passphrase: None,
                clear_credentials: false,
            })
            .expect("account upsert should succeed");

        let cand = verified_24_paper_trial_specs().into_iter().next().unwrap().0;
        let mut ledgers = HashMap::new();
        assert!(validate_live_account_and_exclusivity(&reg, &ledgers, &acc.account_id, &cand.symbols, None, dec!(100)).is_ok());

        let live = KlineTrialLedgerState::new_live_ledger(
            cand.clone(),
            ExchangeId::Binance,
            acc.account_id.clone(),
            acc.label.clone(),
            dec!(100),
            dec!(15),
            dec!(5),
            true,
            1_000,
        );
        ledgers.insert(live.strategy_id.clone(), live);
        let err = validate_live_account_and_exclusivity(&reg, &ledgers, &acc.account_id, &cand.symbols, None, dec!(100)).unwrap_err();
        assert!(err.to_string().contains("独占拦截"));
    }
}
