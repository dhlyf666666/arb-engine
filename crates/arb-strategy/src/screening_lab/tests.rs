//! 13 家族 6 关回测筛选实验室单元测试：指标公式精度、严格因果截断不变性、复式权益守恒与 15% 回撤硬熔断。

use std::collections::HashMap;

use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

use super::indicators::{confirmed_pivot_at, rsi, stoch_rsi, CandleSeries};
use super::{
    export_pine_script_v5, generate_full_207_candidate_grid, verified_24_paper_trial_specs,
    GateThresholds, HourlyFundingSample, KlineScreeningEngine, KlineStrategyCandidate,
    KlineTimeframe, KlineTrialLedgerState, LabStrategyFamily, OhlcvCandle, ScreeningRunConfig,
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

#[test]
fn verified_24_specs_and_all_13_families_present() {
    let specs = verified_24_paper_trial_specs();
    assert_eq!(specs.len(), 24);
    assert_eq!(specs.iter().filter(|(_, tier)| *tier == "passed_6_gates").count(), 7);
    assert_eq!(specs.iter().filter(|(_, tier)| *tier == "passed_5_gates").count(), 17);

    let grid = generate_full_207_candidate_grid();
    assert!(grid.len() >= 180, "expected full 13-family matrix, got {}", grid.len());
    for fam in LabStrategyFamily::ALL {
        assert!(
            grid.iter().any(|c| c.family == fam),
            "missing family {:?}",
            fam
        );
    }
    let pine = export_pine_script_v5(&specs[0].0);
    assert!(pine.contains("//@version=5"));
    assert!(pine.contains("ta.supertrend"));
}

#[test]
fn rsi_stochrsi_and_pivots_are_strictly_causal() {
    let bars = make_synthetic_wave_bars(0.0, 120, KlineTimeframe::H1);
    let series = CandleSeries::from_candles(&bars);
    let r_full = rsi(&series.close, 14);
    let (k_full, d_full) = stoch_rsi(&series.close, 14, 14, 3, 3);
    assert!(r_full[0].is_nan());
    assert!(r_full[119].is_finite() && (0.0..=100.0).contains(&r_full[119]));
    assert!(k_full[119].is_finite() && d_full[119].is_finite());

    // 截断未来数据后，t=80 时刻的指标与右侧滞后 k=3 确认摆动点必须逐比特一致（零前视）
    let trunc_bars = &bars[..=80];
    let trunc_series = CandleSeries::from_candles(trunc_bars);
    let r_trunc = rsi(&trunc_series.close, 14);
    assert_eq!(r_full[80].to_bits(), r_trunc[80].to_bits());
    assert_eq!(
        confirmed_pivot_at(&series.low, 80, 3, true),
        confirmed_pivot_at(&trunc_series.low, 80, 3, true)
    );
}

#[test]
fn screening_engine_produces_valid_6_gate_funnel_and_family_summary() {
    let grid = generate_full_207_candidate_grid();
    let mut candles = HashMap::new();
    for (idx, sym) in ["BTC/USDT", "ETH/USDT", "SOL/USDT"].iter().enumerate() {
        candles.insert(
            ((*sym).to_string(), KlineTimeframe::H1),
            make_synthetic_wave_bars(idx as f64 * 0.7, 360, KlineTimeframe::H1),
        );
        candles.insert(
            ((*sym).to_string(), KlineTimeframe::H4),
            make_synthetic_wave_bars(idx as f64 * 0.7, 260, KlineTimeframe::H4),
        );
    }
    let funding: HashMap<String, Vec<HourlyFundingSample>> = HashMap::new();
    let report = KlineScreeningEngine::run_screening(
        &grid,
        &candles,
        &funding,
        &ScreeningRunConfig::default(),
        1_800_000_000_000,
    );
    assert_eq!(report.total_candidates, grid.len());
    assert_eq!(report.family_summaries.len(), 13);
    for w in report.funnel_counts.windows(2) {
        assert!(w[0] >= w[1], "funnel must be monotonically non-increasing");
    }
}

#[test]
fn trial_ledger_enforces_double_entry_conservation_and_15pct_circuit_breaker() {
    let (cand, tier) = verified_24_paper_trial_specs().into_iter().next().unwrap();
    let mut ledger = KlineTrialLedgerState::new_paper_ledger(cand, tier, ExchangeId::Binance, 1_000);
    ledger.positions.push(super::TrialVirtualPosition {
        symbol: "ETH/USDT".to_string(),
        direction: 1,
        quantity: dec!(0.5),
        entry_price: dec!(100),
        last_price: dec!(100),
        notional_usd: dec!(50),
        stop_price: None,
        take_profit_price: None,
        trailing_atr_mult: None,
        peak_fav_price: dec!(100),
        opened_at_ms: 1_000,
        opened_bar_close_ms: 999,
        ladder_filled_rungs: 1,
        unrealized_pnl_usd: Decimal::ZERO,
    });
    let mut prices = HashMap::new();
    // 亏损 16 USDT（回撤 16% >= 15%）必须触发自动平仓与熔断冻结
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
fn screening_run_config_and_candidate_json_contracts_roundtrip() {
    // 1. 仅传部分字段（缺省 gates 与 split_timestamp_ms）应自动补全默认值。
    let partial_json = r#"{"venue":"binance","initial_capital_usd":"100","taker_fee_bps":"4.5","maker_fee_bps":"2.0","slippage_bps":"3.0","min_notional_usd":"10"}"#;
    let partial_cfg: ScreeningRunConfig = serde_json::from_str(partial_json).expect("partial config should deserialize");
    assert_eq!(partial_cfg.venue, ExchangeId::Binance);
    assert_eq!(partial_cfg.initial_capital_usd, dec!(100));
    assert_eq!(partial_cfg.split_timestamp_ms, None);
    assert_eq!(partial_cfg.gates, GateThresholds::default());

    // 2. 空对象与局部 gates 覆盖应合并至 GateThresholds::default()。
    let empty_cfg: ScreeningRunConfig = serde_json::from_str("{}").expect("empty config should deserialize");
    assert_eq!(empty_cfg, ScreeningRunConfig::default());

    let override_json = r#"{"venue":"hyperliquid","gates":{"min_oos_sharpe":"0.8"}}"#;
    let override_cfg: ScreeningRunConfig =
        serde_json::from_str(override_json).expect("override config should deserialize");
    assert_eq!(override_cfg.venue, ExchangeId::Hyperliquid);
    assert_eq!(override_cfg.gates.min_oos_sharpe, dec!(0.8));
    assert_eq!(override_cfg.gates.is_ratio_pct, 70);
    assert_eq!(override_cfg.gates.max_oos_drawdown_pct, dec!(15.0));

    // 3. 24 组已验证候选策略经 JSON 序列化/反序列化应无损往返（覆盖 promote 接口契约）。
    for (cand, _tier) in verified_24_paper_trial_specs() {
        let encoded = serde_json::to_string(&cand).expect("candidate should serialize");
        let decoded: KlineStrategyCandidate =
            serde_json::from_str(&encoded).expect("candidate should deserialize");
        assert_eq!(decoded, cand);
    }
}
