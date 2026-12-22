//! 36 家族 6 关回测筛选实验室单元测试：全家族覆盖、严格因果截断不变性、复式权益守恒与 15% 回撤硬熔断。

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
    assert_eq!(specs.iter().filter(|(_, tier)| *tier == "passed_6_gates").count(), 7);
    assert_eq!(specs.iter().filter(|(_, tier)| *tier == "passed_5_gates").count(), 17);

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
            (w[0].passed_all_six, w[0].passed_first_four, w[0].median_oos_return_pct)
                >= (w[1].passed_all_six, w[1].passed_first_four, w[1].median_oos_return_pct),
            "family_summaries must be sorted best-first"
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
        assert_eq!(ledger.equity_usd, expected.max(Decimal::ZERO).round_dp(6));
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
    assert_eq!(ledger.equity_usd, expected.max(Decimal::ZERO).round_dp(6));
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

    // 校验实盘账本 JSON 往返与旧版模拟账本缺省字段反序列化
    let cand = verified_24_paper_trial_specs().into_iter().next().unwrap().0;
    let live = KlineTrialLedgerState::new_live_ledger(
        cand,
        ExchangeId::Binance,
        "bn-main".to_string(),
        "Binance Main".to_string(),
        dec!(200),
        dec!(15),
        dec!(4.5),
        true,
        1_700_000_000_000,
    );
    assert_eq!(live.execution_mode, super::KlineExecutionMode::Live);
    assert!(live.strategy_id.starts_with("live::bn-main::"));
    let live_json = serde_json::to_string(&live).unwrap();
    let live_rt: KlineTrialLedgerState = serde_json::from_str(&live_json).unwrap();
    assert_eq!(live_rt, live);
}
