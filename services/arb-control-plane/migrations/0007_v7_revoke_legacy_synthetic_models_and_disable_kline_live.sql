-- 一次性撤销历史非 RawL2（合成归档）或缺失链式采集证明的先验成本表、
-- 缺失任意四类指纹（code/params/config/runtime_cfg）或依赖已撤销成本表的验证报告与模型，
-- 并永久冻结历史上遗留的 K 线实盘旁路账本（仅保留只读历史记录供人工核对）。

UPDATE arb_v7_cost_models
SET
    valid_until_ms = 0,
    payload = jsonb_set(payload, '{revoked}', 'true'::jsonb, TRUE)
WHERE
    LOWER(COALESCE(payload->'provenance'->>'origin', '')) = 'conservative_public_prior'
    AND (
        LOWER(REPLACE(COALESCE(payload->'provenance'->>'source_dataset_fidelity', ''), '_', '')) <> 'rawl2'
        OR COALESCE(payload->'provenance'->>'dataset_capture_chain_hmac', '') = ''
    );

UPDATE arb_v7_validation_reports
SET
    is_promotable = FALSE,
    payload = jsonb_set(payload, '{revoked}', 'true'::jsonb, TRUE)
WHERE
    LOWER(REPLACE(data_fidelity, '_', '')) <> 'rawl2'
    OR LOWER(REPLACE(COALESCE(payload->>'data_fidelity', ''), '_', '')) <> 'rawl2'
    OR COALESCE(payload->'provenance'->>'strategy_code_sha256', '') = ''
    OR COALESCE(payload->'provenance'->>'strategy_params_hash', '') = ''
    OR COALESCE(payload->'provenance'->>'strategy_config_hash', '') = ''
    OR COALESCE(payload->'provenance'->>'runtime_strategy_cfg_sha256', '') = ''
    OR COALESCE(payload->>'cost_model_version', '') IN (
        SELECT version
        FROM arb_v7_cost_models
        WHERE valid_until_ms <= 0
           OR COALESCE((payload->>'revoked')::boolean, FALSE) = TRUE
    );

UPDATE arb_v7_validation_models
SET
    revoked = TRUE,
    payload = jsonb_set(payload, '{revoked}', 'true'::jsonb, TRUE)
WHERE
    LOWER(REPLACE(data_fidelity, '_', '')) <> 'rawl2'
    OR LOWER(REPLACE(COALESCE(payload->>'data_fidelity', ''), '_', '')) <> 'rawl2'
    OR COALESCE(payload->>'strategy_code_sha256', '') = ''
    OR COALESCE(payload->>'strategy_params_hash', '') = ''
    OR COALESCE(payload->>'strategy_config_hash', '') = ''
    OR COALESCE(payload->>'runtime_strategy_cfg_sha256', '') = ''
    OR cost_model_version IN (
        SELECT version
        FROM arb_v7_cost_models
        WHERE valid_until_ms <= 0
           OR COALESCE((payload->>'revoked')::boolean, FALSE) = TRUE
    );

UPDATE arb_v7_kline_trial_ledgers
SET
    enabled = FALSE,
    payload = jsonb_set(
        jsonb_set(payload, '{enabled}', 'false'::jsonb, TRUE),
        '{pause_new_orders}',
        'true'::jsonb,
        TRUE
    )
WHERE
    LOWER(COALESCE(payload->>'execution_mode', '')) = 'live';
