-- =============================================================================
-- ArbitrageOS v7.1 Governance State Persistence & High-Precision Numeric Schema
-- 1. Persists MasterRiskCeiling, isolated_venues, circuit_breaker & cluster_paused
--    so Control-Plane restarts never clear an active kill-switch or un-isolate a venue.
-- 2. Widens NUMERIC(28, 10) -> NUMERIC(38, 18) to prevent batch WAL overflow on
--    micro-priced assets and high-precision cross-currency settlements.
-- =============================================================================

CREATE TABLE IF NOT EXISTS arb_v7_governance_state (
    state_key VARCHAR(128) PRIMARY KEY,
    version BIGINT NOT NULL DEFAULT 1,
    updated_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);

ALTER TABLE arb_v7_routing_rules
    ALTER COLUMN min_net_spread_bps TYPE NUMERIC(38, 18),
    ALTER COLUMN max_order_usd TYPE NUMERIC(38, 18);

ALTER TABLE arb_v7_strategy_instances
    ALTER COLUMN allocated_capital_usd TYPE NUMERIC(38, 18),
    ALTER COLUMN order_notional_usd TYPE NUMERIC(38, 18);

ALTER TABLE arb_v7_hedged_positions
    ALTER COLUMN notional_usd TYPE NUMERIC(38, 18),
    ALTER COLUMN accrued_funding_usd TYPE NUMERIC(38, 18);

ALTER TABLE arb_v7_executions
    ALTER COLUMN notional_usd TYPE NUMERIC(38, 18),
    ALTER COLUMN realized_pnl_usd TYPE NUMERIC(38, 18),
    ALTER COLUMN total_fees_usd TYPE NUMERIC(38, 18);

ALTER TABLE arb_v7_opportunities
    ALTER COLUMN net_edge_bps TYPE NUMERIC(38, 18),
    ALTER COLUMN expected_profit_usd TYPE NUMERIC(38, 18);
