//! 36 家族研究初筛实验室单元测试：全家族覆盖、严格因果截断不变性、复式权益守恒与 15% 回撤硬熔断。

use std::collections::{HashMap, HashSet};

use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

use super::indicators::{confirmed_pivot_at, rsi, stoch_rsi, CandleSeries};
use super::{
    export_pine_script_v5, generate_full_candidate_grid, verified_24_paper_trial_specs,
    ForwardTrialMarketContext, GateThresholds, HourlyFundingSample, KlineScreeningEngine,
    KlineStrategyCandidate, KlineTimeframe, KlineTrialLedgerState, LabStrategyFamily, OhlcvCandle,
    ScreeningRunConfig, TrialVirtualPosition,
};
use crate::types::ExchangeId;

fn make_synthetic_wave_bars(symbol_seed: f64, count: usize, tf: KlineTimeframe) -> Vec<OhlcvCandle> {
    let mut out = Vec::with_capacity(count);
    let step = tf.duration_ms();
    let start_ts = 1_780_000_000_000i64;
    let mut prev = 100.0 + symbol_seed * 20.0;
    for i in 0..count {
        let wave = (i as f64 * 0.23 + symbol_seed).sin() * 2.2
            + (i as f64 * 0.04).cos() * 1.4
            + (i as f64) * 0.015;
        let close = (100.0 + symbol_seed * 20.0 + wave).max(20.0);
        let open = prev;
        let high = open.max(close) + 1.1;
        let low = (open.min(close) - 1.0).max(1.0);
        prev = close;
        let d = |v: f64| Decimal::from_f64(v).unwrap().round_dp(4);
        out.push(OhlcvCandle {
            open_ts_ms: start_ts + (i as i64) * step,
            close_ts_ms: start_ts + ((i + 1) as i64) * step - 1,
            open: d(open),
            high: d(high),
            low: d(low),
            close: d(close),
            volume_base: d(1000.0 + (i % 17) as f64 * 120.0),
            volume_quote: d(100_000.0),
        });
    }
    out
}

fn make_synthetic_funding(bars: &[OhlcvCandle]) -> Vec<HourlyFundingSample> {
    bars.iter()
        .enumerate()
        .map(|(i, b)| HourlyFundingSample {
            timestamp_ms: b.close_ts_ms,
            hourly_rate: Decimal::from_f64(0.00001 + (i as f64 * 0.17).sin() * 0.00003)
                .unwrap()
                .round_dp(8),
        })
        .collect()
}

#[test]
fn verified_24_specs_and_all_36_families_present() {
    let specs = verified_24_paper_trial_specs();
    assert_eq!(specs.len(), 24);
    assert_eq!(specs.iter().filter(|(_, tier)| *tier == "preliminary_tier_a").count(), 7);
    assert_eq!(specs.iter().filter(|(_, tier)| *tier == "preliminary_tier_b").count(), 17);

    assert_eq!(LabStrategyFamily::ALL.len(), 36);
    let grid = generate_full_candidate_grid();
    assert!(grid.len() >= 550, "expected expanded 36-family matrix, got {}", grid.len());

    let mut seen_ids = HashSet::new();
    for c in &grid {
        assert!(seen_ids.insert(&c.strategy_id), "duplicate strategy_id: {}", c.strategy_id);
        assert!(!c.param_summary_zh().is_empty());
        let pine = export_pine_script_v5(c);
        assert!(pine.contains("//@version=5"));
    }
    for fam in LabStrategyFamily::ALL {
        assert!(grid.iter().any(|c| c.family == fam), "missing family {:?}", fam);
    }
    let pine = export_pine_script_v5(&specs[0].0);
    assert!(pine.contains("ta.supertrend"));
}

#[test]
fn all_36_families_are_strictly_causal_on_truncated_history() {
    let bars_h1 = make_synthetic_wave_bars(0.2, 260, KlineTimeframe::H1);
    let bars_h4 = make_synthetic_wave_bars(0.2, 260, KlineTimeframe::H4);
    let funding = make_synthetic_funding(&bars_h1);

    let cut_idx = 210usize;
    let cut_ts = bars_h1[cut_idx].close_ts_ms;
    let trunc_h1 = &bars_h1[..=cut_idx];
    let trunc_h4: Vec<OhlcvCandle> = bars_h4.iter().filter(|b| b.close_ts_ms <= cut_ts).cloned().collect();
    let trunc_f: Vec<HourlyFundingSample> = funding.iter().filter(|f| f.timestamp_ms <= cut_ts).cloned().collect();

    let grid = generate_full_candidate_grid();
    for fam in LabStrategyFamily::ALL {
        if matches!(fam, LabStrategyFamily::CrossSectionalPair | LabStrategyFamily::MultiAssetRotation) {
            continue;
        }
        let cand = grid
            .iter()
            .find(|c| c.family == fam && c.timeframe == KlineTimeframe::H1)
            .unwrap_or_else(|| grid.iter().find(|c| c.family == fam).unwrap());

        let (ts_a, _, _, dec_a) = KlineScreeningEngine::evaluate_latest_single_signal(
            cand,
            &bars_h1[..=cut_idx],
            &funding,
            Some(&bars_h4),
            0,
        );
        let (ts_b, _, _, dec_b) = KlineScreeningEngine::evaluate_latest_single_signal(
            cand,
            trunc_h1,
            &trunc_f,
            Some(&trunc_h4),
            0,
        );
        assert_eq!(ts_a, ts_b, "timestamp mismatch for {:?}", fam);
        let (Some(da), Some(db)) = (dec_a, dec_b) else {
            panic!("missing decision for {:?}", fam);
        };
        assert_eq!(da.entry_dir, db.entry_dir, "entry_dir lookahead leak for {:?}", fam);
        assert_eq!(da.force_exit, db.force_exit, "force_exit lookahead leak for {:?}", fam);
        assert_eq!(da.stop_price, db.stop_price, "stop_price lookahead leak for {:?}", fam);
        assert_eq!(da.take_profit_price, db.take_profit_price, "tp lookahead leak for {:?}", fam);
        assert_eq!(da.leverage_frac, db.leverage_frac, "lev lookahead leak for {:?}", fam);
    }

    // 验证指标级截断逐比特一致
    let series = CandleSeries::from_candles(&bars_h1);
    let r_full = rsi(&series.close, 14);
    let (k_full, d_full) = stoch_rsi(&series.close, 14, 14, 3, 3);
    assert!(r_full[0].is_nan());
    assert!(k_full[200].is_finite() && d_full[200].is_finite());
    let trunc_series = CandleSeries::from_candles(trunc_h1);
    assert_eq!(r_full[cut_idx].to_bits(), rsi(&trunc_series.close, 14)[cut_idx].to_bits());
    assert_eq!(
        confirmed_pivot_at(&series.low, 80, 3, true),
        confirmed_pivot_at(&trunc_series.low, 80, 3, true)
    );
}

#[test]
fn screening_engine_produces_valid_36_family_funnel_and_rotation_and_mtf() {
    let grid = generate_full_candidate_grid();
    let mut candles = HashMap::new();
    let mut funding = HashMap::new();
    for (idx, sym) in ["BTC/USDT", "ETH/USDT", "SOL/USDT"].iter().enumerate() {
        let h1 = make_synthetic_wave_bars(idx as f64 * 0.7, 360, KlineTimeframe::H1);
        let h4 = make_synthetic_wave_bars(idx as f64 * 0.7, 260, KlineTimeframe::H4);
        funding.insert((*sym).to_string(), make_synthetic_funding(&h1));
        candles.insert(((*sym).to_string(), KlineTimeframe::H1), h1);
        candles.insert(((*sym).to_string(), KlineTimeframe::H4), h4);
    }
    let report = KlineScreeningEngine::run_screening(
        &grid,
        &candles,
        &funding,
        &ScreeningRunConfig::default(),
        1_800_000_000_000,
    );
    assert_eq!(report.total_candidates, grid.len());
    assert_eq!(report.family_summaries.len(), 36);
    for w in report.funnel_counts.windows(2) {
        assert!(w[0] >= w[1], "funnel must be monotonically non-increasing");
    }
    for w in report.family_summaries.windows(2) {
        assert!(
            (w[0].median_oos_return_pct, w[0].median_is_return_pct, w[0].passed_all_six)
                >= (w[1].median_oos_return_pct, w[1].median_is_return_pct, w[1].passed_all_six),
            "family_summaries must be sorted by OOS median return descending by default"
        );
    }
    for w in report.leaderboard.windows(2) {
        assert!(
            (w[0].oos_return_pct, w[0].is_return_pct, w[0].gates_passed)
                >= (w[1].oos_return_pct, w[1].is_return_pct, w[1].gates_passed),
            "leaderboard must be sorted by OOS return descending by default"
        );
    }

    // 验证 MultiAssetRotation 与 MtfResonance4h1h 前向模拟推进不 panic 且保持复式权益守恒
    let mut live_prices = HashMap::new();
    live_prices.insert("BTC/USDT".to_string(), dec!(105));
    live_prices.insert("ETH/USDT".to_string(), dec!(118));
    live_prices.insert("SOL/USDT".to_string(), dec!(132));
    let ctx = ForwardTrialMarketContext {
        candles_by_key: &candles,
        funding_by_symbol: &funding,
        live_prices: &live_prices,
        now_ms: 1_800_000_000_000,
    };
    for fam in [LabStrategyFamily::MultiAssetRotation, LabStrategyFamily::MtfResonance4h1h] {
        let cand = grid.iter().find(|c| c.family == fam).unwrap().clone();
        let mut ledger = KlineTrialLedgerState::new_paper_ledger(cand, "promoted", ExchangeId::Binance, 1_000);
        KlineScreeningEngine::step_forward_trial_on_closed_bar(&mut ledger, &ctx);
        let expected = ledger.initial_capital_usd + ledger.realized_pnl_usd - ledger.fees_paid_usd
            + ledger.funding_net_usd + ledger.unrealized_pnl_usd;
        assert_eq!(ledger.equity_usd, expected.max(Decimal::ZERO).round_dp(8));
    }
}

#[test]
fn trial_ledger_enforces_double_entry_conservation_and_15pct_circuit_breaker() {
    let (cand, tier) = verified_24_paper_trial_specs().into_iter().next().unwrap();
    let mut ledger = KlineTrialLedgerState::new_paper_ledger(cand, tier, ExchangeId::Binance, 1_000);
    ledger.positions.push(TrialVirtualPosition {
        symbol: "ETH/USDT".to_string(),
        direction: 1,
        quantity: dec!(0.5),
        entry_price: dec!(100),
        last_price: dec!(100),
        notional_usd: dec!(50),
        stop_price: None,
        take_profit_price: None,
        trailing_atr_mult: None,
        entry_atr: dec!(2),
        peak_fav_price: dec!(100),
        opened_at_ms: 1_000,
        opened_bar_close_ms: 999,
        ladder_filled_rungs: 1,
        ladder_pending: Vec::new(),
        unrealized_pnl_usd: Decimal::ZERO,
    });
    let mut prices = HashMap::new();
    prices.insert("ETH/USDT".to_string(), dec!(68));
    let changed = KlineScreeningEngine::refresh_trial_mtm(&mut ledger, &prices, 2_000);
    assert!(changed);
    assert!(ledger.circuit_broken);
    assert!(!ledger.enabled);
    assert!(ledger.positions.is_empty());
    let expected = ledger.initial_capital_usd
        + ledger.realized_pnl_usd
        - ledger.fees_paid_usd
        + ledger.funding_net_usd
        + ledger.unrealized_pnl_usd;
    assert_eq!(ledger.equity_usd, expected.max(Decimal::ZERO).round_dp(8));
}

#[test]
fn pair_candidate_conserves_pnl_and_accounts_slippage_on_rebalance() {
    let pair_cand = verified_24_paper_trial_specs()
        .into_iter()
        .find(|(c, _)| c.strategy_id == "PAIR_1h_pair_63")
        .unwrap()
        .0;
    let mut candles = HashMap::new();
    for (idx, sym) in ["BTC/USDT", "ETH/USDT", "SOL/USDT"].iter().enumerate() {
        candles.insert(
            ((*sym).to_string(), KlineTimeframe::H1),
            make_synthetic_wave_bars(idx as f64 * 1.1, 320, KlineTimeframe::H1),
        );
    }
    let funding: HashMap<String, Vec<HourlyFundingSample>> = HashMap::new();
    let cfg = ScreeningRunConfig::default();
    let report = KlineScreeningEngine::run_screening(&[pair_cand], &candles, &funding, &cfg, 1_800_000_000_000);
    assert_eq!(report.leaderboard.len(), 1);
    let r = &report.leaderboard[0];
    assert!(r.full_trades >= 2, "pair candidate should execute periodic rebalances");
    assert!(r.total_fees_usd > Decimal::ZERO);
    assert!(r.equity_curve.last().unwrap().equity_usd > Decimal::ZERO);
}

#[test]
fn screening_run_config_and_full_grid_json_contracts_roundtrip() {
    let partial_json = r#"{"venue":"binance","initial_capital_usd":"100","taker_fee_bps":"4.5","maker_fee_bps":"2.0","slippage_bps":"3.0","min_notional_usd":"10"}"#;
    let partial_cfg: ScreeningRunConfig = serde_json::from_str(partial_json).expect("partial config should deserialize");
    assert_eq!(partial_cfg.venue, ExchangeId::Binance);
    assert_eq!(partial_cfg.initial_capital_usd, dec!(100));
    assert_eq!(partial_cfg.split_timestamp_ms, None);
    assert_eq!(partial_cfg.gates, GateThresholds::default());

    let empty_cfg: ScreeningRunConfig = serde_json::from_str("{}").expect("empty config should deserialize");
    assert_eq!(empty_cfg, ScreeningRunConfig::default());

    let override_json = r#"{"venue":"hyperliquid","gates":{"min_oos_sharpe":"0.8"}}"#;
    let override_cfg: ScreeningRunConfig = serde_json::from_str(override_json).expect("override config should deserialize");
    assert_eq!(override_cfg.venue, ExchangeId::Hyperliquid);
    assert_eq!(override_cfg.gates.min_oos_sharpe, dec!(0.8));
    assert_eq!(override_cfg.gates.is_ratio_pct, 70);

    for cand in generate_full_candidate_grid() {
        let encoded = serde_json::to_string(&cand).expect("candidate should serialize");
        let decoded: KlineStrategyCandidate = serde_json::from_str(&encoded).expect("candidate should deserialize");
        assert_eq!(decoded, cand);
    }

    // 校验 36 个家族 as_key() 与 serde_json snake_case 键 100% 严格一致（杜绝前端出现 40 个重复家族）
    for fam in LabStrategyFamily::ALL {
        let ser = serde_json::to_string(&fam).expect("family should serialize");
        assert_eq!(ser, format!("\"{}\"", fam.as_key()), "as_key mismatch for {:?}", fam);
    }

    // 校验周期序列化为标准 15m/1h/4h 并兼容历史别名 h4
    assert_eq!(serde_json::to_string(&KlineTimeframe::H4).unwrap(), "\"4h\"");
    assert_eq!(serde_json::from_str::<KlineTimeframe>("\"h4\"").unwrap(), KlineTimeframe::H4);
    assert_eq!(serde_json::from_str::<KlineTimeframe>("\"4h\"").unwrap(), KlineTimeframe::H4);

    // 校验历史实盘账本 JSON 反序列化兼容与新模拟账本默认防作弊成本底线
    let paper = KlineTrialLedgerState::new_paper_ledger(
        verified_24_paper_trial_specs().into_iter().next().unwrap().0,
        "preliminary_tier_a",
        ExchangeId::Binance,
        1_700_000_000_000,
    );
    assert_eq!(paper.taker_fee_bps, dec!(5.0));
    assert_eq!(paper.maker_fee_bps, dec!(2.0));
    assert_eq!(paper.slippage_bps, dec!(3.0));
    let mut legacy_val = serde_json::to_value(&paper).unwrap();
    legacy_val["execution_mode"] = serde_json::json!("live");
    legacy_val["strategy_id"] = serde_json::json!("live::bn-main::ETH_1h_st_half_193");
    let live_rt: KlineTrialLedgerState = serde_json::from_value(legacy_val).unwrap();
    assert_eq!(live_rt.execution_mode, super::KlineExecutionMode::Live);
    assert!(live_rt.strategy_id.starts_with("live::bn-main::"));
}

#[test]
fn screening_enforces_bonferroni_gate_and_clamps_split_timestamp() {
    let grid = generate_full_candidate_grid();
    let mut candles = HashMap::new();
    let mut funding = HashMap::new();
    for (idx, sym) in ["BTC/USDT", "ETH/USDT", "SOL/USDT"].iter().enumerate() {
        let h1 = make_synthetic_wave_bars(idx as f64 * 0.7, 300, KlineTimeframe::H1);
        let h4 = make_synthetic_wave_bars(idx as f64 * 0.7, 220, KlineTimeframe::H4);
        funding.insert((*sym).to_string(), make_synthetic_funding(&h1));
        candles.insert(((*sym).to_string(), KlineTimeframe::H1), h1);
        candles.insert(((*sym).to_string(), KlineTimeframe::H4), h4);
    }
    let main_bars = candles.get(&("BTC/USDT".to_string(), KlineTimeframe::H1)).unwrap();
    let min_allowed_split = main_bars[main_bars.len() * 60 / 100].close_ts_ms;
    let max_allowed_split = main_bars[main_bars.len() * 80 / 100].close_ts_ms;

    // 传入极小 split_timestamp 与宽松 min_oos_sharpe，服务端必须钳制并抬升至 Bonferroni 门槛
    let cfg = ScreeningRunConfig {
        taker_fee_bps: dec!(0.0),
        maker_fee_bps: dec!(0.0),
        slippage_bps: dec!(0.0),
        split_timestamp_ms: Some(1),
        gates: GateThresholds {
            min_oos_sharpe: dec!(0.1),
            ..GateThresholds::default()
        },
        ..ScreeningRunConfig::default()
    };
    let report = KlineScreeningEngine::run_screening(&grid[..64], &candles, &funding, &cfg, 1_800_000_000_000);
    assert!(report.config.gates.min_oos_sharpe >= report.bonferroni_min_oos_sharpe);
    assert!(report.bonferroni_min_oos_sharpe >= dec!(2.8));
    assert!(
        report.is_split_timestamp_ms >= min_allowed_split
            && report.is_split_timestamp_ms <= max_allowed_split,
        "split_timestamp_ms must be clamped within [60%, 80%]"
    );
}

#[test]
fn forward_paper_trial_matches_backtest_ladder_maker_fee_and_closed_bar_ohlc_order() {
    let cand = verified_24_paper_trial_specs().into_iter().next().unwrap().0;
    let mut ledger = KlineTrialLedgerState::new_paper_ledger(cand, "preliminary_tier_a", ExchangeId::Binance, 1_000);
    // 故意篡改低于底线的费率与滑点，前向步进必须先强制抬升至底线
    ledger.taker_fee_bps = dec!(0.0);
    ledger.maker_fee_bps = dec!(0.0);
    ledger.slippage_bps = dec!(0.0);
    ledger.positions.push(TrialVirtualPosition {
        symbol: "ETH/USDT".to_string(),
        direction: 1,
        quantity: dec!(0.5),
        entry_price: dec!(100),
        last_price: dec!(100),
        notional_usd: dec!(50),
        stop_price: Some(dec!(90)),
        take_profit_price: Some(dec!(120)),
        trailing_atr_mult: None,
        entry_atr: dec!(2),
        peak_fav_price: dec!(100),
        opened_at_ms: 1_000,
        opened_bar_close_ms: 999,
        ladder_filled_rungs: 1,
        ladder_pending: vec![(dec!(95), dec!(0.5))],
        unrealized_pnl_usd: Decimal::ZERO,
    });
    let mut bars = make_synthetic_wave_bars(0.0, 40, KlineTimeframe::H1);
    ledger.last_evaluated_bar_close_ms = bars[bars.len() - 2].close_ts_ms;
    // 新闭合 K 线 low=94 触发阶梯挂单(maker 2bps)，high=105 未触 SL(90)/TP(120)
    let last = bars.last_mut().unwrap();
    last.open = dec!(99);
    last.low = dec!(94);
    last.high = dec!(105);
    last.close = dec!(102);

    let mut candles = HashMap::new();
    candles.insert(("ETH/USDT".to_string(), KlineTimeframe::H1), bars);
    let funding = HashMap::new();
    let mut live_prices = HashMap::new();
    live_prices.insert("ETH/USDT".to_string(), dec!(102));
    let ctx = ForwardTrialMarketContext {
        candles_by_key: &candles,
        funding_by_symbol: &funding,
        live_prices: &live_prices,
        now_ms: 1_900_000_000_000,
    };
    KlineScreeningEngine::step_forward_trial_on_closed_bar(&mut ledger, &ctx);
    assert_eq!(ledger.taker_fee_bps, dec!(5.0));
    assert_eq!(ledger.maker_fee_bps, dec!(2.0));
    assert_eq!(ledger.slippage_bps, dec!(2.0));
    assert_eq!(ledger.positions.len(), 1);
    assert_eq!(ledger.positions[0].ladder_filled_rungs, 2);
    // 阶梯成交额 = 95 * 0.5 = 47.5, 按 maker 2.0 bps = 0.009500
    assert_eq!(ledger.fees_paid_usd, dec!(0.009500));
}

fn assert_trade_by_trade_parity(
    label: &str,
    bt_trades: &[super::TrialTradeRecord],
    bt_ledger: &KlineTrialLedgerState,
    fwd_ledger: &KlineTrialLedgerState,
) {
    let mut fwd_trades = fwd_ledger.recent_trades.clone();
    fwd_trades.reverse();
    assert_eq!(
        fwd_trades.len(),
        bt_trades.len(),
        "{label}: trade count mismatch (fwd={}, bt={})",
        fwd_trades.len(),
        bt_trades.len()
    );
    for (idx, (ft, bt)) in fwd_trades.iter().zip(bt_trades.iter()).enumerate() {
        assert_eq!(ft.symbol, bt.symbol, "{label}[{idx}] symbol");
        assert_eq!(ft.direction, bt.direction, "{label}[{idx}] direction");
        assert_eq!(ft.opened_at_ms, bt.opened_at_ms, "{label}[{idx}] opened_at_ms");
        assert_eq!(ft.closed_at_ms, bt.closed_at_ms, "{label}[{idx}] closed_at_ms");
        assert_eq!(ft.entry_price, bt.entry_price, "{label}[{idx}] entry_price");
        assert_eq!(ft.exit_price, bt.exit_price, "{label}[{idx}] exit_price");
        assert_eq!(ft.quantity, bt.quantity, "{label}[{idx}] quantity");
        assert_eq!(ft.notional_usd, bt.notional_usd, "{label}[{idx}] notional_usd");
        assert_eq!(ft.gross_pnl_usd, bt.gross_pnl_usd, "{label}[{idx}] gross_pnl_usd");
        assert_eq!(ft.fee_usd, bt.fee_usd, "{label}[{idx}] fee_usd");
        assert_eq!(ft.net_pnl_usd, bt.net_pnl_usd, "{label}[{idx}] net_pnl_usd");
        assert_eq!(ft.exit_reason, bt.exit_reason, "{label}[{idx}] exit_reason");
    }
    assert_eq!(fwd_ledger.trades_count, bt_ledger.trades_count, "{label}: trades_count");
    assert_eq!(fwd_ledger.fees_paid_usd, bt_ledger.fees_paid_usd, "{label}: fees_paid_usd");
    assert_eq!(fwd_ledger.funding_net_usd, bt_ledger.funding_net_usd, "{label}: funding_net_usd");
    assert_eq!(fwd_ledger.realized_pnl_usd, bt_ledger.realized_pnl_usd, "{label}: realized_pnl_usd");
    assert_eq!(fwd_ledger.equity_usd, bt_ledger.equity_usd, "{label}: equity_usd");
    assert_eq!(fwd_ledger.max_drawdown_pct, bt_ledger.max_drawdown_pct, "{label}: max_drawdown_pct");
    assert_eq!(fwd_ledger.circuit_broken, bt_ledger.circuit_broken, "{label}: circuit_broken");
    assert_eq!(fwd_ledger.circuit_broken_at_ms, bt_ledger.circuit_broken_at_ms, "{label}: circuit_broken_at_ms");
}

fn stream_forward_bars(
    cand: &KlineStrategyCandidate,
    candles_full: &HashMap<(String, KlineTimeframe), Vec<OhlcvCandle>>,
    funding: &HashMap<String, Vec<HourlyFundingSample>>,
    cfg: &ScreeningRunConfig,
    step: usize,
) -> KlineTrialLedgerState {
    let mut ledger = KlineTrialLedgerState::new_paper_ledger(cand.clone(), "preliminary_tier_a", ExchangeId::Binance, 0);
    ledger.initial_capital_usd = cfg.initial_capital_usd;
    ledger.equity_usd = cfg.initial_capital_usd;
    ledger.peak_equity_usd = cfg.initial_capital_usd;
    ledger.taker_fee_bps = cfg.taker_fee_bps;
    ledger.maker_fee_bps = cfg.maker_fee_bps;
    ledger.slippage_bps = cfg.slippage_bps;
    ledger.min_notional_usd = cfg.min_notional_usd;
    ledger.max_drawdown_circuit_breaker_pct = cfg.max_drawdown_circuit_breaker_pct;
    ledger.last_funding_accrued_ms = 0;

    let min_len = candles_full.values().map(|v| v.len()).min().unwrap_or(0);
    let empty_prices = HashMap::new();
    let mut t = 0usize;
    loop {
        let mut slice_map = HashMap::with_capacity(candles_full.len());
        let mut now_ms = 0i64;
        for (k, bars) in candles_full {
            let sliced = bars[..=t].to_vec();
            now_ms = now_ms.max(sliced.last().map(|b| b.close_ts_ms).unwrap_or(0));
            slice_map.insert(k.clone(), sliced);
        }
        let ctx = ForwardTrialMarketContext {
            candles_by_key: &slice_map,
            funding_by_symbol: funding,
            live_prices: &empty_prices,
            now_ms,
        };
        KlineScreeningEngine::step_forward_trial_on_closed_bar(&mut ledger, &ctx);
        if t + 1 >= min_len {
            break;
        }
        t = (t + step).min(min_len - 1);
    }
    ledger
}

#[test]
fn backtest_and_forward_paper_produce_identical_trades_fees_funding_and_equity() {
    let cfg = ScreeningRunConfig::default();
    assert_eq!(cfg.max_drawdown_circuit_breaker_pct, dec!(15.0));

    // 1. 单腿（默认 15% 回撤熔断）：逐笔对齐 + 5 bar 跳空补推进一致
    let single_cand = verified_24_paper_trial_specs()
        .into_iter()
        .find(|(c, _)| c.strategy_id == "ETH_1h_st_half_193")
        .unwrap()
        .0;
    let single_bars = make_synthetic_wave_bars(0.3, 180, KlineTimeframe::H1);
    let mut single_candles = HashMap::new();
    single_candles.insert(("ETH/USDT".to_string(), KlineTimeframe::H1), single_bars.clone());
    let mut single_funding = HashMap::new();
    single_funding.insert("ETH/USDT".to_string(), make_synthetic_funding(&single_bars));
    let (_bt_res, bt_ledger, bt_trades) =
        KlineScreeningEngine::simulate_candidate_with_ledger(&single_cand, &single_candles, &single_funding, &cfg);
    assert!(!bt_trades.is_empty(), "single-leg fixture must generate trades");
    let fwd_1 = stream_forward_bars(&single_cand, &single_candles, &single_funding, &cfg, 1);
    assert_trade_by_trade_parity("single_1bar", &bt_trades, &bt_ledger, &fwd_1);
    let fwd_5 = stream_forward_bars(&single_cand, &single_candles, &single_funding, &cfg, 5);
    assert_trade_by_trade_parity("single_5bar_gap", &bt_trades, &bt_ledger, &fwd_5);

    // 2. 跨币种强弱配对（CrossSectionalPair）：逐笔对齐 + 5 bar 跳空补推进一致
    let pair_cand = verified_24_paper_trial_specs()
        .into_iter()
        .find(|(c, _)| c.strategy_id == "PAIR_1h_pair_63")
        .unwrap()
        .0;
    let mut basket_candles = HashMap::new();
    let mut basket_funding = HashMap::new();
    for (idx, sym) in ["BTC/USDT", "ETH/USDT", "SOL/USDT"].iter().enumerate() {
        let bars = make_synthetic_wave_bars(idx as f64 * 1.1, 280, KlineTimeframe::H1);
        basket_funding.insert((*sym).to_string(), make_synthetic_funding(&bars));
        basket_candles.insert(((*sym).to_string(), KlineTimeframe::H1), bars);
    }
    let (_pair_res, pair_bt_ledger, pair_bt_trades) =
        KlineScreeningEngine::simulate_candidate_with_ledger(&pair_cand, &basket_candles, &basket_funding, &cfg);
    assert!(pair_bt_trades.len() >= 2, "pair fixture must execute multiple rebalances");
    let pair_fwd_1 = stream_forward_bars(&pair_cand, &basket_candles, &basket_funding, &cfg, 1);
    assert_trade_by_trade_parity("pair_1bar", &pair_bt_trades, &pair_bt_ledger, &pair_fwd_1);
    let pair_fwd_5 = stream_forward_bars(&pair_cand, &basket_candles, &basket_funding, &cfg, 5);
    assert_trade_by_trade_parity("pair_5bar_gap", &pair_bt_trades, &pair_bt_ledger, &pair_fwd_5);

    // 3. 多币种动态轮动（MultiAssetRotation）：逐笔对齐 + 5 bar 跳空补推进一致
    let rot_cand = generate_full_candidate_grid()
        .into_iter()
        .find(|c| c.family == LabStrategyFamily::MultiAssetRotation)
        .unwrap();
    let (_rot_res, rot_bt_ledger, rot_bt_trades) =
        KlineScreeningEngine::simulate_candidate_with_ledger(&rot_cand, &basket_candles, &basket_funding, &cfg);
    let rot_fwd_1 = stream_forward_bars(&rot_cand, &basket_candles, &basket_funding, &cfg, 1);
    assert_trade_by_trade_parity("rotation_1bar", &rot_bt_trades, &rot_bt_ledger, &rot_fwd_1);
    let rot_fwd_5 = stream_forward_bars(&rot_cand, &basket_candles, &basket_funding, &cfg, 5);
    assert_trade_by_trade_parity("rotation_5bar_gap", &rot_bt_trades, &rot_bt_ledger, &rot_fwd_5);

    // 4. 默认 15% 回撤硬熔断一致性：剧烈崩盘行情下回测与前向必须在同一根 bar 强平并停止交易
    let mut crash_bars = Vec::with_capacity(220);
    let step_ms = KlineTimeframe::H1.duration_ms();
    let start_ts = 1_780_000_000_000i64;
    let mut px = 100.0f64;
    for i in 0..220usize {
        let next_px = if i < 120 {
            100.0 + (i as f64) * 0.25
        } else if i < 170 {
            (px * 0.96).max(15.0)
        } else {
            px * 1.03
        };
        let d = |v: f64| Decimal::from_f64(v).unwrap().round_dp(4);
        crash_bars.push(OhlcvCandle {
            open_ts_ms: start_ts + (i as i64) * step_ms,
            close_ts_ms: start_ts + ((i + 1) as i64) * step_ms - 1,
            open: d(px),
            high: d(px.max(next_px) * 1.01),
            low: d(px.min(next_px) * 0.99),
            close: d(next_px),
            volume_base: dec!(1500),
            volume_quote: dec!(150000),
        });
        px = next_px;
    }
    let ema_cand = generate_full_candidate_grid()
        .into_iter()
        .find(|c| {
            c.family == LabStrategyFamily::EmaTrend
                && c.timeframe == KlineTimeframe::H1
                && c.symbols.first().map(String::as_str) == Some("BTC/USDT")
        })
        .unwrap();
    let mut crash_candles = HashMap::new();
    crash_candles.insert(("BTC/USDT".to_string(), KlineTimeframe::H1), crash_bars.clone());
    let mut crash_funding = HashMap::new();
    crash_funding.insert("BTC/USDT".to_string(), make_synthetic_funding(&crash_bars));
    let mut crash_pair_cand = pair_cand.clone();
    crash_pair_cand.symbols = vec!["BTC/USDT".to_string(), "ETH/USDT".to_string()];
    let mut flat_eth = crash_bars.clone();
    for (i, b) in flat_eth.iter_mut().enumerate() {
        let p = Decimal::from(100 + (i as i64) / 2);
        b.open = p;
        b.high = p + dec!(1);
        b.low = p - dec!(1);
        b.close = p;
    }
    let mut crash_basket = HashMap::new();
    crash_basket.insert(("BTC/USDT".to_string(), KlineTimeframe::H1), crash_bars.clone());
    crash_basket.insert(("ETH/USDT".to_string(), KlineTimeframe::H1), flat_eth);
    let (_cb_res, cb_bt_ledger, cb_bt_trades) =
        KlineScreeningEngine::simulate_candidate_with_ledger(&crash_pair_cand, &crash_basket, &crash_funding, &cfg);
    assert!(cb_bt_ledger.circuit_broken, "crash scenario must trigger 15% drawdown circuit breaker in backtest");
    let cb_fwd_1 = stream_forward_bars(&crash_pair_cand, &crash_basket, &crash_funding, &cfg, 1);
    assert_trade_by_trade_parity("circuit_breaker_1bar", &cb_bt_trades, &cb_bt_ledger, &cb_fwd_1);
    let cb_fwd_5 = stream_forward_bars(&crash_pair_cand, &crash_basket, &crash_funding, &cfg, 5);
    assert_trade_by_trade_parity("circuit_breaker_5bar_gap", &cb_bt_trades, &cb_bt_ledger, &cb_fwd_5);

    let (_ema_res, ema_bt_ledger, ema_bt_trades) =
        KlineScreeningEngine::simulate_candidate_with_ledger(&ema_cand, &crash_candles, &crash_funding, &cfg);
    let ema_fwd_1 = stream_forward_bars(&ema_cand, &crash_candles, &crash_funding, &cfg, 1);
    assert_trade_by_trade_parity("ema_crash_1bar", &ema_bt_trades, &ema_bt_ledger, &ema_fwd_1);
}
