//! 策略源码编译期全目录树指纹（`sha256:<64-hex>`）：
//! 由 `build.rs` 自动递归收集 `src/*.rs`、`src/strategy/**/*.rs`、`src/quant/**/*.rs` 与 `src/screening_lab/**/*.rs`，
//! 零手工维护清单，确保任意决策源码、扩展指标或共享辅助模块变更均自动使旧验证报告/准入封条/模型失效。

use arb_types::{compute_sha256_digest, AlgorithmId};

include!(concat!(env!("OUT_DIR"), "/strategy_sources_gen.rs"));

/// 计算 K 线研究初筛与前向试跑引擎全目录源码树 SHA-256 指纹（自动覆盖 `indicators_ext.rs` 等全部参与计算模块）。
pub(crate) fn compute_kline_screening_code_fingerprint() -> String {
    let mut parts: Vec<&[u8]> = Vec::with_capacity(KLINE_SCREENING_LAB_SOURCES.len() * 4);
    for (rel, bytes) in KLINE_SCREENING_LAB_SOURCES {
        parts.push(b"\0FILE:");
        parts.push(rel.as_bytes());
        parts.push(b"\0");
        parts.push(bytes);
    }
    compute_sha256_digest(b"arb_kline_code_v2:", &parts)
}

fn hash_source_groups(algo: AlgorithmId, tree: &[(&str, &[u8])]) -> String {
    let algo_key = algo.archetype_key().as_bytes();
    let mut parts: Vec<&[u8]> = Vec::with_capacity(1 + (CORE_SHARED_SOURCES.len() + tree.len()) * 3);
    parts.push(algo_key);
    for (rel, bytes) in CORE_SHARED_SOURCES.iter().chain(tree.iter()) {
        parts.push(b"\0FILE:");
        parts.push(rel.as_bytes());
        parts.push(b"\0");
        parts.push(bytes);
    }
    compute_sha256_digest(b"arb_strategy_code_v2:", &parts)
}

/// 计算指定 `AlgorithmId` 对应的编译期策略源码树 SHA-256 指纹（格式 `sha256:<64-hex>`）。
pub fn strategy_code_fingerprint(algo: AlgorithmId) -> String {
    match algo {
        AlgorithmId::SpatialTakerTaker
        | AlgorithmId::SpatialMakerTaker
        | AlgorithmId::PerpSpatialTaker
        | AlgorithmId::PerpBasisMeanReversion
        | AlgorithmId::LeadLagMakerBasisMr
        | AlgorithmId::VipVolumeRebalanceAssist
        | AlgorithmId::AutoGraphTriangular
        | AlgorithmId::StablecoinBridgeFx
        | AlgorithmId::DerivativesFundingLifecycle
        | AlgorithmId::CrossPerpFundingArb
        | AlgorithmId::DislocationWickSniper => hash_source_groups(algo, ARB_STRATEGY_TREE_SOURCES),
        AlgorithmId::QuantMlGbdt
        | AlgorithmId::QuantMtfTrendTrailing
        | AlgorithmId::QuantOiFundingSqueeze
        | AlgorithmId::QuantCvdAbsorptionDivergence
        | AlgorithmId::QuantVolBreakout
        | AlgorithmId::QuantXsMomentum
        | AlgorithmId::QuantHlCascade
        | AlgorithmId::QuantFundingSnapback
        | AlgorithmId::QuantObiReversal
        | AlgorithmId::QuantOfiLeadLag
        | AlgorithmId::QuantAdaptiveGrid
        | AlgorithmId::QuantPairMeanReversion
        | AlgorithmId::QuantBollingerLimitFade
        | AlgorithmId::QuantAsMarketMaker => hash_source_groups(algo, QUANT_STRATEGY_TREE_SOURCES),
    }
}
