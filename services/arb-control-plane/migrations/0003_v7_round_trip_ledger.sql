-- =============================================================================
-- ArbitrageOS v7.2 Canonical Round-Trip Ledger SSOT (T1) & T0 Entry Admission Cutover
-- 1. Creates canonical round-trip projection tables:
--      - arb_v7_round_trips
--      - arb_v7_round_trip_executions (1 execution -> at most 1 round_trip)
--      - arb_v7_round_trip_funding_events (idempotent by exchange_event_id)
-- 2. Pauses existing uncalibrated canary_live / production_live instances
--    (pause_new_orders = true) without altering stage or open-position unwind.
-- 3. Renames partitioned arb_v7_opportunities columns:
--      - net_edge_bps -> factor_score_bps
--      - expected_profit_usd -> calibrated_ev_usd (nullable, NULL when uncalibrated)
-- =============================================================================

CREATE TABLE IF NOT EXISTS arb_v7_round_trips (
    round_trip_id UUID PRIMARY KEY,
    instance_id VARCHAR(128) NOT NULL,
    algorithm VARCHAR(64) NOT NULL,
    symbol VARCHAR(64) NOT NULL,
    side VARCHAR(16),
    status VARCHAR(32) NOT NULL,
    opened_at_ms BIGINT,
    closed_at_ms BIGINT,
    entry_notional_usd NUMERIC(38, 18) NOT NULL DEFAULT 0,
    exit_notional_usd NUMERIC(38, 18) NOT NULL DEFAULT 0,
    price_pnl_usd NUMERIC(38, 18) NOT NULL DEFAULT 0,
    fee_usd NUMERIC(38, 18) NOT NULL DEFAULT 0,
    funding_usd NUMERIC(38, 18) NOT NULL DEFAULT 0,
    fx_pnl_usd NUMERIC(38, 18) NOT NULL DEFAULT 0,
    net_pnl_usd NUMERIC(38, 18) NOT NULL DEFAULT 0,
    funding_settlements_count BIGINT NOT NULL DEFAULT 0,
    close_reason TEXT,
    cost_model_version VARCHAR(64),
    ambiguity_reason TEXT,
    payload JSONB NOT NULL,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_v7_rt_instance_updated
    ON arb_v7_round_trips(instance_id, updated_at_ms DESC);
CREATE INDEX IF NOT EXISTS idx_v7_rt_status_closed
    ON arb_v7_round_trips(status, closed_at_ms DESC);

CREATE TABLE IF NOT EXISTS arb_v7_round_trip_executions (
    execution_id UUID PRIMARY KEY,
    round_trip_id UUID NOT NULL REFERENCES arb_v7_round_trips(round_trip_id) ON DELETE CASCADE,
    role VARCHAR(32) NOT NULL,
    created_at_ms BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_v7_rt_exec_rt
    ON arb_v7_round_trip_executions(round_trip_id);

CREATE TABLE IF NOT EXISTS arb_v7_round_trip_funding_events (
    exchange_event_id VARCHAR(256) PRIMARY KEY,
    round_trip_id UUID NOT NULL,
    instance_id VARCHAR(128) NOT NULL,
    account_id VARCHAR(128),
    exchange VARCHAR(32) NOT NULL,
    symbol VARCHAR(64) NOT NULL,
    funding_usd NUMERIC(38, 18) NOT NULL,
    settled_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_v7_rt_fund_rt
    ON arb_v7_round_trip_funding_events(round_trip_id);
CREATE INDEX IF NOT EXISTS idx_v7_rt_fund_inst_ts
    ON arb_v7_round_trip_funding_events(instance_id, settled_at_ms DESC);

-- T0: Pause all uncalibrated live instances so no uncalibrated new entries can be dispatched
-- while preserving open-position lifecycle management and ReduceOnlyExit unwinds.
UPDATE arb_v7_strategy_instances
   SET payload = jsonb_set(payload, '{pause_new_orders}', 'true'::jsonb, true),
       version = version + 1
 WHERE stage IN ('canary_live', 'production_live')
   AND COALESCE(NULLIF(BTRIM(payload->>'approved_model_hash'), ''), NULL) IS NULL;

-- T0: Replace misleading net_edge_bps / expected_profit_usd columns with factor_score_bps / nullable calibrated_ev_usd.
ALTER TABLE arb_v7_opportunities RENAME COLUMN net_edge_bps TO factor_score_bps;
ALTER TABLE arb_v7_opportunities RENAME COLUMN expected_profit_usd TO calibrated_ev_usd;
ALTER TABLE arb_v7_opportunities ALTER COLUMN calibrated_ev_usd DROP NOT NULL;
ALTER TABLE arb_v7_opportunities ALTER COLUMN calibrated_ev_usd SET DEFAULT NULL;

-- P0-E: Clear all historical formula-derived expected_profit_usd values across parent + partitions
-- so legacy uncalibrated scores are never misread as calibrated OOS expected value.
UPDATE arb_v7_opportunities SET calibrated_ev_usd = NULL WHERE calibrated_ev_usd IS NOT NULL;
