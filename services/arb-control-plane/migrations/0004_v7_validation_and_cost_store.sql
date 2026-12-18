-- T4: Persisted ValidationStore & Empirical CostTable registry (PostgreSQL SSOT).
-- Zero fabricated records by default; every entry requires explicit RBAC-audited registration.

CREATE TABLE IF NOT EXISTS arb_v7_validation_models (
    model_hash TEXT PRIMARY KEY,
    model_id TEXT NOT NULL,
    algorithm TEXT NOT NULL,
    cost_model_version TEXT NOT NULL,
    data_fidelity TEXT NOT NULL,
    valid_until_ms BIGINT NOT NULL,
    revoked BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_arb_v7_validation_models_algo
    ON arb_v7_validation_models (algorithm, revoked, valid_until_ms DESC);

CREATE TABLE IF NOT EXISTS arb_v7_cost_models (
    version TEXT PRIMARY KEY,
    valid_until_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_arb_v7_cost_models_valid
    ON arb_v7_cost_models (valid_until_ms DESC);
