-- =============================================================================
-- ArbitrageOS v7.0 Institutional Normalized PostgreSQL Schema
-- Pure typed columns (NUMERIC(28,10), BOOLEAN, JSONB) + Optimistic Lock CAS (`version BIGINT`)
-- Coexists peacefully alongside legacy v4/v5 tables for zero-risk rollback & one-click import.
-- =============================================================================

CREATE TABLE IF NOT EXISTS arb_v7_rbac_users (
    username VARCHAR(128) PRIMARY KEY,
    role VARCHAR(32) NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    version BIGINT NOT NULL DEFAULT 1,
    updated_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS arb_v7_rbac_sessions (
    hmac_key VARCHAR(128) PRIMARY KEY,
    username VARCHAR(128) NOT NULL,
    expires_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_v7_rbac_sess_exp ON arb_v7_rbac_sessions(expires_at_ms);
CREATE INDEX IF NOT EXISTS idx_v7_rbac_sess_user ON arb_v7_rbac_sessions(username);

CREATE TABLE IF NOT EXISTS arb_v7_exchange_accounts (
    account_id VARCHAR(128) PRIMARY KEY,
    exchange VARCHAR(32) NOT NULL,
    environment VARCHAR(32) NOT NULL DEFAULT 'mainnet',
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    version BIGINT NOT NULL DEFAULT 1,
    updated_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_v7_acc_exchange ON arb_v7_exchange_accounts(exchange, enabled);

CREATE TABLE IF NOT EXISTS arb_v7_routing_rules (
    symbol VARCHAR(64) PRIMARY KEY,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    min_net_spread_bps NUMERIC(28, 10),
    max_order_usd NUMERIC(28, 10),
    version BIGINT NOT NULL DEFAULT 1,
    updated_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS arb_v7_strategy_instances (
    instance_id VARCHAR(128) PRIMARY KEY,
    archetype VARCHAR(64) NOT NULL,
    stage VARCHAR(32) NOT NULL DEFAULT 'shadow_paper',
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    allocated_capital_usd NUMERIC(28, 10) NOT NULL DEFAULT 0,
    order_notional_usd NUMERIC(28, 10) NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 1,
    updated_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_v7_inst_arch_enabled ON arb_v7_strategy_instances(archetype, enabled);

CREATE TABLE IF NOT EXISTS arb_v7_catalog_snapshots (
    exchange VARCHAR(32) PRIMARY KEY,
    updated_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS arb_v7_exchange_ledgers (
    account_id VARCHAR(128) PRIMARY KEY,
    exchange VARCHAR(32) NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS arb_v7_hedged_positions (
    position_id VARCHAR(128) PRIMARY KEY,
    symbol VARCHAR(64) NOT NULL DEFAULT '',
    status VARCHAR(32) NOT NULL,
    notional_usd NUMERIC(28, 10) NOT NULL DEFAULT 0,
    accrued_funding_usd NUMERIC(28, 10) NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 1,
    opened_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_v7_pos_status ON arb_v7_hedged_positions(status, opened_at_ms DESC);

CREATE TABLE IF NOT EXISTS arb_v7_executions (
    execution_id VARCHAR(128) PRIMARY KEY,
    instance_id VARCHAR(128),
    timestamp_ms BIGINT NOT NULL,
    strategy VARCHAR(64) NOT NULL,
    status VARCHAR(64) NOT NULL,
    notional_usd NUMERIC(28, 10) NOT NULL DEFAULT 0,
    realized_pnl_usd NUMERIC(28, 10) NOT NULL DEFAULT 0,
    total_fees_usd NUMERIC(28, 10) NOT NULL DEFAULT 0,
    payload JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_v7_exec_ts ON arb_v7_executions(timestamp_ms DESC);
CREATE INDEX IF NOT EXISTS idx_v7_exec_inst ON arb_v7_executions(instance_id, timestamp_ms DESC);

CREATE TABLE IF NOT EXISTS arb_v7_system_alerts (
    alert_id VARCHAR(128) PRIMARY KEY,
    timestamp_ms BIGINT NOT NULL,
    severity VARCHAR(32) NOT NULL,
    acknowledged BOOLEAN NOT NULL DEFAULT FALSE,
    payload JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_v7_alerts_ts ON arb_v7_system_alerts(timestamp_ms DESC);

CREATE TABLE IF NOT EXISTS arb_v7_audit_logs (
    id VARCHAR(128) PRIMARY KEY,
    timestamp_ms BIGINT NOT NULL,
    actor VARCHAR(128) NOT NULL DEFAULT 'system',
    category VARCHAR(64) NOT NULL,
    config_version BIGINT NOT NULL,
    payload JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_v7_audit_ts ON arb_v7_audit_logs(timestamp_ms DESC);

CREATE TABLE IF NOT EXISTS arb_v7_config_versions (
    version BIGINT PRIMARY KEY,
    timestamp_ms BIGINT NOT NULL,
    actor VARCHAR(128) NOT NULL,
    note TEXT NOT NULL,
    toml_snapshot TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS arb_v7_opportunities (
    opportunity_id VARCHAR(128) NOT NULL,
    detected_at_ms BIGINT NOT NULL,
    strategy VARCHAR(64) NOT NULL,
    route_key VARCHAR(256) NOT NULL,
    net_edge_bps NUMERIC(28, 10) NOT NULL DEFAULT 0,
    expected_profit_usd NUMERIC(28, 10) NOT NULL DEFAULT 0,
    payload JSONB NOT NULL,
    PRIMARY KEY (detected_at_ms, opportunity_id)
) PARTITION BY RANGE (detected_at_ms);

CREATE TABLE IF NOT EXISTS arb_v7_opportunities_default
    PARTITION OF arb_v7_opportunities DEFAULT;

CREATE INDEX IF NOT EXISTS idx_v7_opp_detected_brin
    ON arb_v7_opportunities USING BRIN (detected_at_ms);
