-- T3/T4: Immutable server-verified Walk-Forward Validation Reports (PostgreSQL SSOT).
-- Every ApprovedModelRecord MUST bind to a persisted report whose SHA-256 & promotion gates
-- were recomputed server-side; zero operator self-reporting.

CREATE TABLE IF NOT EXISTS arb_v7_validation_reports (
    report_id TEXT PRIMARY KEY,
    report_sha256 TEXT NOT NULL UNIQUE,
    algorithm TEXT NOT NULL,
    data_fidelity TEXT NOT NULL,
    is_promotable BOOLEAN NOT NULL DEFAULT FALSE,
    created_at_ms BIGINT NOT NULL,
    payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_arb_v7_validation_reports_algo
    ON arb_v7_validation_reports (algorithm, is_promotable, created_at_ms DESC);
