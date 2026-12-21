-- =============================================================================
-- ArbitrageOS v7.6: 13-Family 6-Gate Kline Screening Lab & Forward Paper Trials
-- Stores independent 100 USDT forward-trial ledgers and immutable screening runs.
-- =============================================================================

CREATE TABLE IF NOT EXISTS arb_v7_kline_trial_ledgers (
    strategy_id VARCHAR(128) PRIMARY KEY,
    family VARCHAR(64) NOT NULL,
    venue VARCHAR(32) NOT NULL DEFAULT 'binance',
    timeframe VARCHAR(16) NOT NULL,
    gate_tier VARCHAR(32) NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    circuit_broken BOOLEAN NOT NULL DEFAULT FALSE,
    equity_usd NUMERIC(38, 18) NOT NULL DEFAULT 100,
    max_drawdown_pct NUMERIC(38, 18) NOT NULL DEFAULT 0,
    trades_count BIGINT NOT NULL DEFAULT 0,
    last_evaluated_bar_close_ms BIGINT NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 1,
    updated_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_v7_kline_trials_venue_enabled
    ON arb_v7_kline_trial_ledgers (venue, enabled);

CREATE TABLE IF NOT EXISTS arb_v7_kline_lab_runs (
    run_id VARCHAR(128) PRIMARY KEY,
    venue VARCHAR(32) NOT NULL,
    lookback_days INTEGER NOT NULL,
    candidates_count INTEGER NOT NULL,
    passed_all_count INTEGER NOT NULL,
    created_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_v7_kline_lab_runs_created
    ON arb_v7_kline_lab_runs (created_at_ms DESC);
