//! T2 真实成交经验成本模型（`EmpiricalCostTable` / `CostEstimate`）：
//! 按 `(exchange, symbol, instrument, side, order_type, NotionalBucket)` 维度统计真实成交的
//! 手续费、半点差、L2 深度冲击、成交滑点与汇兑损耗的 P50 / P90 / P99 分位数；
//! 样本不足或版本过期一律 Fail-Closed 返回 `None`，严禁退回魔数常数或最低名义费率选所。

use std::collections::BTreeMap;

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::lifecycle::PositionLifecycle;
use crate::market::{ExchangeId, InstrumentType};
use crate::order::{LegExecutionResult, OrderDeliveryCertainty, OrderType, Side};
use crate::strategy::ArbitrageOpportunity;

/// 默认单桶最少有效真实成交样本数（低于此值 Fail-Closed 拒绝入场）。
pub const DEFAULT_COST_BUCKET_MIN_SAMPLES: u32 = 20;
/// 冷启动保守先验成本表的最长允许有效期（7 天，单位：毫秒）。
pub const MAX_PUBLIC_PRIOR_TTL_MS: i64 = 7 * 86_400_000;
/// 冷启动保守先验成本表的最低安全摩擦乘数（>= 1.50x）。
pub const MIN_PUBLIC_PRIOR_MULTIPLIER: Decimal = dec!(1.5);
/// 冷启动保守先验成本表仅允许覆盖并准入的 `CanaryLive` 最大单笔名义金额上限（$250 USD）。
pub const MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD: Decimal = dec!(250);

/// 返回六大交易所 VIP0 公开无折扣费率下限（单位：bps，零平台币抵扣、零负返佣假设）。
pub fn vip0_public_fee_floor_bps(
    exchange: ExchangeId,
    instrument: InstrumentType,
    order_type: OrderType,
) -> Decimal {
    let is_maker = matches!(order_type, OrderType::PostOnly);
    match (exchange, instrument, is_maker) {
        (ExchangeId::Binance, InstrumentType::Spot, _) => dec!(10.0),
        (ExchangeId::Binance, InstrumentType::Perp, true) => dec!(2.0),
        (ExchangeId::Binance, InstrumentType::Perp, false) => dec!(5.0),
        (ExchangeId::Okx, InstrumentType::Spot, true) => dec!(8.0),
        (ExchangeId::Okx, InstrumentType::Spot, false) => dec!(10.0),
        (ExchangeId::Okx, InstrumentType::Perp, true) => dec!(2.0),
        (ExchangeId::Okx, InstrumentType::Perp, false) => dec!(5.0),
        (ExchangeId::Bybit, InstrumentType::Spot, _) => dec!(10.0),
        (ExchangeId::Bybit, InstrumentType::Perp, true) => dec!(2.0),
        (ExchangeId::Bybit, InstrumentType::Perp, false) => dec!(5.5),
        (ExchangeId::Hyperliquid, InstrumentType::Spot, true) => dec!(4.0),
        (ExchangeId::Hyperliquid, InstrumentType::Spot, false) => dec!(7.0),
        (ExchangeId::Hyperliquid, InstrumentType::Perp, true) => dec!(1.5),
        (ExchangeId::Hyperliquid, InstrumentType::Perp, false) => dec!(4.5),
        (ExchangeId::Astralx, InstrumentType::Spot, _) => dec!(10.0),
        (ExchangeId::Astralx, InstrumentType::Perp, true) => dec!(2.0),
        (ExchangeId::Astralx, InstrumentType::Perp, false) => dec!(5.0),
        (ExchangeId::Hotcoin, InstrumentType::Spot, _) => dec!(20.0),
        (ExchangeId::Hotcoin, InstrumentType::Perp, true) => dec!(2.0),
        (ExchangeId::Hotcoin, InstrumentType::Perp, false) => dec!(6.0),
    }
}

/// 经验成本表权威来源分级：
/// - `LiveExecutionHarvest`：源自已确认真实成交（`authoritative_fee_usd` + `execution_microstructure`），可用于 `CanaryLive` 与 `ProductionLive`；
/// - `ConservativePublicPrior`：冷启动专用保守先验，由服务端直接在受控原始 L2 数据集上按显式 VIP0 公开费率下限 + 实测多档盘口冲击 × 保守乘数（>= 1.5x）自动生成并签封，
///   有效期 <= 7 天、规模桶 <= $250，且硬性限制仅允许 `CanaryLive` 阶段（严禁进入 `ProductionLive`）。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CostTableOrigin {
    #[default]
    LiveExecutionHarvest,
    ConservativePublicPrior,
}

fn default_one_decimal() -> Decimal {
    Decimal::ONE
}

/// 离散名义金额规模桶（隔离不同体量下的非线性冲击与固定手续费差异）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotionalBucket {
    Micro25,
    Small100,
    Medium500,
    Standard2000,
    Large10000,
}

impl NotionalBucket {
    /// 按给定下单名义金额（USD）映射到唯一规模桶；小于 `$10` 或超过 `$25,000` 返回 `None`（Fail-Closed）。
    pub fn classify(notional_usd: Decimal) -> Option<Self> {
        if notional_usd < dec!(10) || notional_usd > dec!(25000) {
            return None;
        }
        if notional_usd <= dec!(50) {
            Some(Self::Micro25)
        } else if notional_usd <= dec!(250) {
            Some(Self::Small100)
        } else if notional_usd <= dec!(1000) {
            Some(Self::Medium500)
        } else if notional_usd <= dec!(5000) {
            Some(Self::Standard2000)
        } else {
            Some(Self::Large10000)
        }
    }

    /// 返回该规模桶的合法闭区间 `[min_notional_usd, max_notional_usd]`。
    pub fn bounds_usd(self) -> (Decimal, Decimal) {
        match self {
            Self::Micro25 => (dec!(10), dec!(50)),
            Self::Small100 => (dec!(50.01), dec!(250)),
            Self::Medium500 => (dec!(250.01), dec!(1000)),
            Self::Standard2000 => (dec!(1000.01), dec!(5000)),
            Self::Large10000 => (dec!(5000.01), dec!(25000)),
        }
    }
}

/// 经验成本分桶唯一索引键。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CostBucketKey {
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub side: Side,
    pub order_type: OrderType,
    pub bucket: NotionalBucket,
}

impl CostBucketKey {
    /// 构造规范化大写币对的成本桶索引键。
    pub fn new(
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        side: Side,
        order_type: OrderType,
        bucket: NotionalBucket,
    ) -> Self {
        Self {
            exchange,
            symbol: symbol.trim().to_ascii_uppercase(),
            instrument,
            side,
            order_type,
            bucket,
        }
    }
}

/// 单笔真实成交采集得到的全摩擦单边成本观测（单位：bps，全部为非负损耗或负返佣）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostObservation {
    pub key: CostBucketKey,
    pub timestamp_ms: i64,
    pub explicit_fee_bps: Decimal,
    pub half_spread_bps: Decimal,
    pub vwap_impact_bps: Decimal,
    pub realization_slippage_bps: Decimal,
    pub fx_drag_bps: Decimal,
}

impl CostObservation {
    /// 从真实已确认单腿成交回报构建全摩擦经验成本观测样本（严格 Fail-Closed）：
    /// 1. 强制要求交易所权威手续费 `authoritative_fee_usd`（严禁退回配置估算费 `leg.fee_usd`）；
    /// 2. 强制要求有效计价汇率 `quote_to_usd_fx` 与完整发单/成交微观结构上下文 `execution_microstructure`（缺失即丢弃，严禁填 0）；
    /// 3. 按真实 `micro.order_type` 严格隔离 `PostOnly` Maker 与 `IocLimit`/`Market` Taker 成本桶。
    pub fn from_leg_execution(leg: &LegExecutionResult, timestamp_ms: i64) -> Option<Self> {
        if !leg.success
            || leg.is_rollback
            || leg.certainty != OrderDeliveryCertainty::Confirmed
            || leg.filled_qty <= Decimal::ZERO
            || leg.avg_fill_price <= Decimal::ZERO
        {
            return None;
        }
        let auth_fee_usd = leg.authoritative_fee_usd?;
        let fx = leg.quote_to_usd_fx.filter(|v| *v > Decimal::ZERO)?;
        let leg_notional_usd = leg.filled_qty * leg.avg_fill_price * fx;
        if leg_notional_usd <= Decimal::ZERO {
            return None;
        }
        let bucket = NotionalBucket::classify(leg_notional_usd)?;
        let micro = leg.execution_microstructure.as_ref()?;
        if micro.decision_best_bid <= Decimal::ZERO
            || micro.decision_best_ask < micro.decision_best_bid
            || micro.decision_expected_price <= Decimal::ZERO
            || micro.book_vwap_price <= Decimal::ZERO
        {
            return None;
        }
        let decision_mid = (micro.decision_best_bid + micro.decision_best_ask) / dec!(2);
        if decision_mid <= Decimal::ZERO {
            return None;
        }
        let explicit_fee_bps = ((auth_fee_usd / leg_notional_usd) * dec!(10000)).round_dp(4);
        let fx_drag_bps = ((fx - Decimal::ONE).abs() * dec!(10000))
            .min(dec!(100))
            .round_dp(4);

        let (half_spread_bps, vwap_impact_bps, realization_slippage_bps) = match micro.order_type {
            OrderType::IocLimit | OrderType::Market => {
                let vwap_valid = match leg.side {
                    Side::Buy => micro.book_vwap_price >= micro.decision_best_ask,
                    Side::Sell => micro.book_vwap_price <= micro.decision_best_bid,
                };
                if !vwap_valid {
                    return None;
                }
                let half_spread = ((micro.decision_best_ask - micro.decision_best_bid)
                    / (dec!(2) * decision_mid)
                    * dec!(10000))
                .round_dp(4);
                let vwap_impact = match leg.side {
                    Side::Buy => {
                        (micro.book_vwap_price - micro.decision_best_ask) / decision_mid * dec!(10000)
                    }
                    Side::Sell => {
                        (micro.decision_best_bid - micro.book_vwap_price) / decision_mid * dec!(10000)
                    }
                }
                .round_dp(4);
                let realization_slip = match leg.side {
                    Side::Buy => {
                        (leg.avg_fill_price - micro.book_vwap_price) / decision_mid * dec!(10000)
                    }
                    Side::Sell => {
                        (micro.book_vwap_price - leg.avg_fill_price) / decision_mid * dec!(10000)
                    }
                }
                .round_dp(4);
                (half_spread, vwap_impact, realization_slip)
            }
            OrderType::PostOnly => {
                let fill_bid = micro.fill_best_bid.filter(|p| *p > Decimal::ZERO)?;
                let fill_ask = micro.fill_best_ask.filter(|p| *p >= fill_bid)?;
                let fill_mid = (fill_bid + fill_ask) / dec!(2);
                if fill_mid <= Decimal::ZERO {
                    return None;
                }
                // 被动挂单不主动跨越入场点差；逆向选择（成交瞬时盘口扫穿）记入 vwap_impact，成交价相对挂单价偏差记入 realization_slippage
                let adverse_sweep = match leg.side {
                    Side::Buy => {
                        (micro.decision_expected_price - fill_mid) / decision_mid * dec!(10000)
                    }
                    Side::Sell => {
                        (fill_mid - micro.decision_expected_price) / decision_mid * dec!(10000)
                    }
                }
                .round_dp(4);
                let limit_slip = match leg.side {
                    Side::Buy => {
                        (leg.avg_fill_price - micro.decision_expected_price) / decision_mid
                            * dec!(10000)
                    }
                    Side::Sell => {
                        (micro.decision_expected_price - leg.avg_fill_price) / decision_mid
                            * dec!(10000)
                    }
                }
                .round_dp(4);
                (Decimal::ZERO, adverse_sweep, limit_slip)
            }
        };

        Some(Self {
            key: CostBucketKey::new(
                leg.exchange,
                &leg.symbol,
                leg.instrument,
                leg.side,
                micro.order_type,
                bucket,
            ),
            timestamp_ms,
            explicit_fee_bps,
            half_spread_bps,
            vwap_impact_bps,
            realization_slippage_bps,
            fx_drag_bps,
        })
    }

    /// 返回该单边观测的总实现成本（bps）。
    pub fn total_one_way_bps(&self) -> Decimal {
        (self.explicit_fee_bps
            + self.half_spread_bps
            + self.vwap_impact_bps
            + self.realization_slippage_bps
            + self.fx_drag_bps)
            .round_dp(4)
    }
}

/// 单桶聚合后的经验成本分位数快照。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostBucketStats {
    pub sample_n: u32,
    pub p50_bps: Decimal,
    pub p90_bps: Decimal,
    pub p99_bps: Decimal,
    pub fee_p90_bps: Decimal,
    pub spread_impact_p90_bps: Decimal,
    pub slippage_p90_bps: Decimal,
    pub fx_p90_bps: Decimal,
}

/// 可审计的往返全摩擦成本估计产物（入场与晋级统一使用 `p90_bps`）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostEstimate {
    pub version: String,
    pub valid_until_ms: i64,
    pub sample_n: u32,
    pub p50_bps: Decimal,
    pub p90_bps: Decimal,
    pub p99_bps: Decimal,
    pub fee_p90_bps: Decimal,
    pub spread_impact_p90_bps: Decimal,
    pub slippage_p90_bps: Decimal,
    pub fx_p90_bps: Decimal,
}

/// 往返成本查询单腿描述符（携带组合成本聚合权重 `leg_weight` 与单腿规模桶查询金额 `leg_notional_usd`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CostLegQuery {
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub entry_side: Side,
    pub entry_order_type: OrderType,
    pub exit_order_type: OrderType,
    pub round_trip: bool,
    /// 该腿在组合总成本 `bps` 中的聚合权重（`PositionLifecycle::Pair` 按 $w_i = N_i / \sum_j N_j$ 且 $\sum w_i = 1$；其余生命周期为 `1`）。
    pub leg_weight: Decimal,
    /// 该腿单独用于 `NotionalBucket::classify` 的美元名义规模（为 `0` 时按 `estimate_round_trip` 传入的基准名义额 $\times$ `leg_weight` 计算）。
    pub leg_notional_usd: Decimal,
}

impl CostLegQuery {
    /// 构造单边名义权重为 `1` 的标准成本查询腿（单腿规模桶由调用方传入或与机会名义金额一致）。
    pub fn unweighted(
        exchange: ExchangeId,
        symbol: impl Into<String>,
        instrument: InstrumentType,
        entry_side: Side,
        entry_order_type: OrderType,
        exit_order_type: OrderType,
        round_trip: bool,
    ) -> Self {
        Self {
            exchange,
            symbol: symbol.into(),
            instrument,
            entry_side,
            entry_order_type,
            exit_order_type,
            round_trip,
            leg_weight: Decimal::ONE,
            leg_notional_usd: Decimal::ZERO,
        }
    }
}

/// 为候选机会构建跨模块统一的成本桶查询描述符列表（全局唯一 SSOT，供 `EmpiricalCostTable`、`CalibratedEdgeProducer` 与确定性回测共享）：
/// - 对 `PositionLifecycle::Pair`：按各腿真实名义额计算归一化权重 $w_i = N_i / \sum_j N_j$（保证 $\sum_i w_i = 1$）与单腿桶查询金额 `leg_notional_usd = opp.notional_usd * w_i`；
/// - 对 `Hedged / Directional / None`：`leg_weight = 1`、`leg_notional_usd = opp.notional_usd`（单边经济名义本金分母下多腿摩擦累加）。
pub fn build_opportunity_cost_leg_queries(opp: &ArbitrageOpportunity) -> Vec<CostLegQuery> {
    if opp.legs.is_empty() {
        return Vec::new();
    }
    let algo = opp.resolved_algorithm();
    let lifecycle = opp.effective_position_lifecycle();
    let is_round_trip = lifecycle != PositionLifecycle::None;
    let is_pair = lifecycle == PositionLifecycle::Pair;

    let leg_raw_notionals: Vec<Decimal> = if is_pair {
        opp.legs
            .iter()
            .map(|l| (l.expected_price * l.quantity).max(Decimal::ZERO))
            .collect()
    } else {
        Vec::new()
    };
    let total_pair_notional: Decimal = leg_raw_notionals.iter().copied().sum();
    if is_pair && (total_pair_notional <= Decimal::ZERO || leg_raw_notionals.contains(&Decimal::ZERO))
    {
        // Pair 策略任一腿名义额非法或缺失时返回空切片，触发下游 estimate_round_trip Fail-Closed 返回 None
        return Vec::new();
    }

    let mut running_weight_sum = Decimal::ZERO;
    let last_idx = opp.legs.len().saturating_sub(1);

    opp.legs
        .iter()
        .enumerate()
        .map(|(idx, leg)| {
            let entry_order_type = if algo.is_single_leg_passive_maker()
                || (algo.is_maker_first_hedge() && idx == 0)
            {
                OrderType::PostOnly
            } else {
                OrderType::IocLimit
            };
            let leg_weight = if is_pair {
                if idx == last_idx {
                    (Decimal::ONE - running_weight_sum).max(Decimal::ZERO)
                } else {
                    let w = leg_raw_notionals[idx] / total_pair_notional;
                    running_weight_sum += w;
                    w
                }
            } else {
                Decimal::ONE
            };
            let leg_notional_usd = opp.notional_usd * leg_weight;
            CostLegQuery {
                exchange: leg.exchange,
                symbol: leg.symbol.clone(),
                instrument: leg.instrument,
                entry_side: leg.side,
                entry_order_type,
                exit_order_type: OrderType::IocLimit,
                round_trip: is_round_trip,
                leg_weight,
                leg_notional_usd,
            }
        })
        .collect()
}

mod buckets_as_vec {
    use super::*;
    use serde::{Deserializer, Serializer};

    #[derive(Serialize, Deserialize)]
    struct BucketEntry {
        key: CostBucketKey,
        stats: CostBucketStats,
    }

    pub fn serialize<S>(
        map: &BTreeMap<CostBucketKey, CostBucketStats>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let entries: Vec<BucketEntry> = map
            .iter()
            .map(|(k, v)| BucketEntry {
                key: k.clone(),
                stats: v.clone(),
            })
            .collect();
        entries.serialize(serializer)
    }

    pub fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<BTreeMap<CostBucketKey, CostBucketStats>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let entries = Vec::<BucketEntry>::deserialize(deserializer)?;
        Ok(entries.into_iter().map(|e| (e.key, e.stats)).collect())
    }
}

/// T2/P0-4 不可伪造的服务端经验成本表采集溯源凭证：
/// 仅可由控制面服务端经 `harvest_cost_table_from_executions`（真实成交）或
/// `bootstrap_public_prior_cost_table`（冷启动保守先验）构建并用服务端 CSPRNG 私钥签封，
/// 彻底杜绝手工注册低 P90 成本表驱动服务端验证报告通过。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CostTableProvenance {
    #[serde(default)]
    pub origin: CostTableOrigin,
    pub harvest_run_id: Uuid,
    /// `LiveExecutionHarvest` 为去重真实成交回报数；`ConservativePublicPrior` 为参与采样的受控原始 L2 帧数。
    pub source_execution_count: u64,
    /// `LiveExecutionHarvest` 为成交 ID 集合摘要；`ConservativePublicPrior` 为受控原始 L2 数据集清单摘要。
    pub source_execution_ids_sha256: String,
    pub harvested_at_ms: i64,
    /// `ConservativePublicPrior` 使用的保守安全乘数（要求 >= 1.50，`LiveExecutionHarvest` 为 `1`）。
    #[serde(default = "default_one_decimal")]
    pub conservative_multiplier: Decimal,
    /// 来源受控数据集的数据保真度（`ConservativePublicPrior` 必须为 `RawL2`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_dataset_fidelity: Option<crate::admission::DataFidelity>,
    /// 来源受控 `RawL2` 数据集的末帧链式 HMAC 摘要（绑定逐 Tick 真实 WebSocket 采集证明）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataset_capture_chain_hmac: Option<String>,
    pub server_seal_hmac: String,
}

/// 按真实成交观测构建的经验成本表（支持版本化持久化、分位数查询与按净 EV 选所）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmpiricalCostTable {
    pub version: String,
    pub valid_until_ms: i64,
    pub min_samples_required: u32,
    pub total_observations: u64,
    #[serde(with = "buckets_as_vec")]
    pub buckets: BTreeMap<CostBucketKey, CostBucketStats>,
    /// 服务端真实成交采集溯源封条（无有效服务端 HMAC 封条的成本表严禁参与 T3 验证运行或实盘绑定）。
    #[serde(default)]
    pub provenance: Option<CostTableProvenance>,
    /// 显式撤销标记（为 `false` 时跳过 JSON 序列化，确保 `HEAD` 既有封签成本表的 canonical SHA-256 与 v2/v3 HMAC 字节级零漂移）。
    #[serde(default, skip_serializing_if = "is_false")]
    pub revoked: bool,
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// 将 `Decimal`（bps，保留 4 位小数）转换为定点数 `i64`（单位：`1e-4 bps`）。
fn to_e4(val: Decimal) -> i64 {
    (val.round_dp(4) * dec!(10000))
        .round_dp(0)
        .to_i64()
        .unwrap_or(0)
}

/// 紧凑型 4 位定点数序列：全值相同时仅保存标量与计数（零堆分配），否则优先压缩为 `Vec<i32>`。
enum CompactSeriesE4 {
    Uniform { val_e4: i64, count: usize },
    Varied32(Vec<i32>),
    Varied64(Vec<i64>),
}

impl CompactSeriesE4 {
    fn new(first_e4: i64) -> Self {
        Self::Uniform {
            val_e4: first_e4,
            count: 1,
        }
    }

    fn push(&mut self, val_e4: i64) {
        match self {
            Self::Uniform { val_e4: u, count } => {
                if *u == val_e4 {
                    *count += 1;
                    return;
                }
                let prev_u = *u;
                let prev_n = *count;
                if let (Ok(pu32), Ok(nv32)) = (i32::try_from(prev_u), i32::try_from(val_e4)) {
                    let mut v = Vec::with_capacity(prev_n + 1);
                    v.resize(prev_n, pu32);
                    v.push(nv32);
                    *self = Self::Varied32(v);
                } else {
                    let mut v = Vec::with_capacity(prev_n + 1);
                    v.resize(prev_n, prev_u);
                    v.push(val_e4);
                    *self = Self::Varied64(v);
                }
            }
            Self::Varied32(v) => {
                if let Ok(nv32) = i32::try_from(val_e4) {
                    v.push(nv32);
                } else {
                    let mut v64 = Vec::with_capacity(v.len() + 1);
                    v64.extend(v.iter().map(|&x| i64::from(x)));
                    v64.push(val_e4);
                    *self = Self::Varied64(v64);
                }
            }
            Self::Varied64(v) => v.push(val_e4),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Uniform { count, .. } => *count,
            Self::Varied32(v) => v.len(),
            Self::Varied64(v) => v.len(),
        }
    }

    fn sort_and_quantiles(&mut self, qs: &[(usize, usize)]) -> Vec<Decimal> {
        match self {
            Self::Uniform { val_e4, count } => {
                let d = if *count == 0 {
                    Decimal::ZERO
                } else {
                    Decimal::new(*val_e4, 4)
                };
                vec![d; qs.len()]
            }
            Self::Varied32(v) => {
                v.sort_unstable();
                let n = v.len();
                qs.iter()
                    .map(|&(qn, qd)| {
                        if n == 0 {
                            return Decimal::ZERO;
                        }
                        let rank = (n.saturating_mul(qn)).div_ceil(qd).max(1);
                        let idx = rank.saturating_sub(1).min(n - 1);
                        Decimal::new(i64::from(v[idx]), 4)
                    })
                    .collect()
            }
            Self::Varied64(v) => {
                v.sort_unstable();
                let n = v.len();
                qs.iter()
                    .map(|&(qn, qd)| {
                        if n == 0 {
                            return Decimal::ZERO;
                        }
                        let rank = (n.saturating_mul(qn)).div_ceil(qd).max(1);
                        let idx = rank.saturating_sub(1).min(n - 1);
                        Decimal::new(v[idx], 4)
                    })
                    .collect()
            }
        }
    }
}

/// 单个成本分桶的紧凑流式分位数累积器。
pub struct BucketSeriesAccumulator {
    totals: CompactSeriesE4,
    fees: CompactSeriesE4,
    spr_imp: CompactSeriesE4,
    slips: CompactSeriesE4,
    fxs: CompactSeriesE4,
}

impl BucketSeriesAccumulator {
    fn from_first(obs: &CostObservation) -> Self {
        Self {
            totals: CompactSeriesE4::new(to_e4(obs.total_one_way_bps())),
            fees: CompactSeriesE4::new(to_e4(obs.explicit_fee_bps)),
            spr_imp: CompactSeriesE4::new(to_e4(obs.half_spread_bps + obs.vwap_impact_bps)),
            slips: CompactSeriesE4::new(to_e4(obs.realization_slippage_bps)),
            fxs: CompactSeriesE4::new(to_e4(obs.fx_drag_bps)),
        }
    }

    fn push(&mut self, obs: &CostObservation) {
        self.totals.push(to_e4(obs.total_one_way_bps()));
        self.fees.push(to_e4(obs.explicit_fee_bps));
        self.spr_imp.push(to_e4(obs.half_spread_bps + obs.vwap_impact_bps));
        self.slips.push(to_e4(obs.realization_slippage_bps));
        self.fxs.push(to_e4(obs.fx_drag_bps));
    }

    fn finalize(mut self) -> CostBucketStats {
        let sample_n = self.totals.len().min(u32::MAX as usize) as u32;
        let t_qs = self
            .totals
            .sort_and_quantiles(&[(50, 100), (90, 100), (99, 100)]);
        let fee_p90 = self.fees.sort_and_quantiles(&[(90, 100)])[0];
        let spr_p90 = self.spr_imp.sort_and_quantiles(&[(90, 100)])[0];
        let slip_p90 = self.slips.sort_and_quantiles(&[(90, 100)])[0];
        let fx_p90 = self.fxs.sort_and_quantiles(&[(90, 100)])[0];
        CostBucketStats {
            sample_n,
            p50_bps: t_qs[0],
            p90_bps: t_qs[1],
            p99_bps: t_qs[2],
            fee_p90_bps: fee_p90,
            spread_impact_p90_bps: spr_p90,
            slippage_p90_bps: slip_p90,
            fx_p90_bps: fx_p90,
        }
    }
}

/// 供流式磁盘扫描直接逐条累积并生成 `EmpiricalCostTable` 的低内存构建器。
pub struct EmpiricalCostTableBuilder {
    grouped: BTreeMap<CostBucketKey, BucketSeriesAccumulator>,
    total_observations: u64,
}

impl Default for EmpiricalCostTableBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl EmpiricalCostTableBuilder {
    /// 创建空成本表流式累积器。
    pub fn new() -> Self {
        Self {
            grouped: BTreeMap::new(),
            total_observations: 0,
        }
    }

    /// 推入单条成本观测并即时压缩存储。
    pub fn push(&mut self, obs: &CostObservation) {
        self.total_observations = self.total_observations.saturating_add(1);
        if let Some(acc) = self.grouped.get_mut(&obs.key) {
            acc.push(obs);
        } else {
            self.grouped
                .insert(obs.key.clone(), BucketSeriesAccumulator::from_first(obs));
        }
    }

    /// 收敛全部分桶为最终确定性 `EmpiricalCostTable`。
    pub fn finalize(
        self,
        version: impl Into<String>,
        valid_until_ms: i64,
        min_samples_required: u32,
    ) -> EmpiricalCostTable {
        let mut buckets = BTreeMap::new();
        for (key, acc) in self.grouped {
            buckets.insert(key, acc.finalize());
        }
        EmpiricalCostTable {
            version: version.into(),
            valid_until_ms,
            min_samples_required: min_samples_required.max(1),
            total_observations: self.total_observations,
            buckets,
            provenance: None,
            revoked: false,
        }
    }
}

impl EmpiricalCostTable {
    /// 计算除 `provenance.server_seal_hmac` 外全部字段的确定性内容 SHA-256 摘要（格式 `sha256:<64-hex>`）。
    pub fn canonical_sha256(&self) -> String {
        let mut clone = self.clone();
        clone.revoked = false;
        if let Some(ref mut p) = clone.provenance {
            p.server_seal_hmac.clear();
        }
        let bytes = serde_json::to_vec(&clone).unwrap_or_default();
        let mut hasher = Sha256::new();
        hasher.update(b"arb_cost_table_v3:");
        hasher.update(&bytes);
        format!("sha256:{}", hex::encode(hasher.finalize()))
    }

    /// 返回该成本表的权威来源分级（未附带溯源凭证时默认返回 `LiveExecutionHarvest`，实际验签仍会拒绝无溯源表）。
    pub fn origin(&self) -> CostTableOrigin {
        self.provenance
            .as_ref()
            .map_or(CostTableOrigin::LiveExecutionHarvest, |p| p.origin)
    }

    /// 供服务端 CSPRNG HMAC-SHA256 签封与常时间验签的确定性负载（覆盖表内容、来源分级与溯源元数据，排除封条自身与撤销标志）。
    pub fn seal_signing_payload(&self) -> String {
        let prov = self.provenance.as_ref();
        let origin_tag = match prov.map(|p| p.origin) {
            Some(CostTableOrigin::LiveExecutionHarvest) => "live_execution_harvest",
            Some(CostTableOrigin::ConservativePublicPrior) => "conservative_public_prior",
            None => "none",
        };
        let fidelity_tag = match prov.and_then(|p| p.source_dataset_fidelity) {
            Some(crate::admission::DataFidelity::RawL2) => "raw_l2",
            Some(crate::admission::DataFidelity::VerifiedExchangeArchive) => "verified_exchange_archive",
            Some(crate::admission::DataFidelity::FeatureOnly) => "feature_only",
            Some(crate::admission::DataFidelity::Synthetic) => "synthetic",
            None => "none",
        };
        let chain_hmac = prov
            .and_then(|p| p.dataset_capture_chain_hmac.as_deref())
            .unwrap_or("");
        format!(
            "arb_cost_seal_v3|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
            self.version,
            self.canonical_sha256(),
            origin_tag,
            prov.map_or_else(String::new, |p| p.harvest_run_id.to_string()),
            prov.map_or(0, |p| p.source_execution_count),
            prov.map_or("", |p| p.source_execution_ids_sha256.as_str()),
            prov.map_or(0, |p| p.harvested_at_ms),
            prov.map_or(Decimal::ONE, |p| p.conservative_multiplier.normalize()),
            fidelity_tag,
            chain_hmac,
        )
    }

    /// 从观测迭代器流式构建确定性经验成本表（内部使用定点数紧凑序列大幅降低峰值内存）。
    pub fn from_observation_stream<I: IntoIterator<Item = CostObservation>>(
        version: impl Into<String>,
        valid_until_ms: i64,
        min_samples_required: u32,
        observations: I,
    ) -> Self {
        let mut builder = EmpiricalCostTableBuilder::new();
        for obs in observations {
            builder.push(&obs);
        }
        builder.finalize(version, valid_until_ms, min_samples_required)
    }

    /// 从真实成交观测切片构建确定性经验成本表。
    pub fn from_observations(
        version: impl Into<String>,
        valid_until_ms: i64,
        min_samples_required: u32,
        observations: &[CostObservation],
    ) -> Self {
        Self::from_observation_stream(
            version,
            valid_until_ms,
            min_samples_required,
            observations.iter().cloned(),
        )
    }

    /// 查询多腿组合在给定规模下的往返成本估计（按每腿各自的 `leg_notional_usd` 查桶并按 `leg_weight` 加权汇总；任意腿缺失、样本不足或表已过期即 Fail-Closed 返回 `None`）。
    pub fn estimate_round_trip(
        &self,
        legs: &[CostLegQuery],
        notional_usd: Decimal,
        now_ms: i64,
    ) -> Option<CostEstimate> {
        if self.revoked
            || legs.is_empty()
            || self.version.trim().is_empty()
            || self.valid_until_ms <= now_ms
        {
            return None;
        }
        let min_req = self.min_samples_required.max(1);
        let mut min_n = u32::MAX;
        let mut p50 = Decimal::ZERO;
        let mut p90 = Decimal::ZERO;
        let mut p99 = Decimal::ZERO;
        let mut fee_p90 = Decimal::ZERO;
        let mut spr_p90 = Decimal::ZERO;
        let mut slip_p90 = Decimal::ZERO;
        let mut fx_p90 = Decimal::ZERO;

        for leg in legs {
            if leg.leg_weight <= Decimal::ZERO {
                return None;
            }
            let eff_leg_notional = if leg.leg_notional_usd > Decimal::ZERO {
                leg.leg_notional_usd
            } else {
                notional_usd * leg.leg_weight
            };
            let bucket = NotionalBucket::classify(eff_leg_notional)?;
            let w = leg.leg_weight;

            let entry_key = CostBucketKey::new(
                leg.exchange,
                &leg.symbol,
                leg.instrument,
                leg.entry_side,
                leg.entry_order_type,
                bucket,
            );
            let entry_stats = self.buckets.get(&entry_key)?;
            if entry_stats.sample_n < min_req {
                return None;
            }
            min_n = min_n.min(entry_stats.sample_n);
            p50 += entry_stats.p50_bps * w;
            p90 += entry_stats.p90_bps * w;
            p99 += entry_stats.p99_bps * w;
            fee_p90 += entry_stats.fee_p90_bps * w;
            spr_p90 += entry_stats.spread_impact_p90_bps * w;
            slip_p90 += entry_stats.slippage_p90_bps * w;
            fx_p90 += entry_stats.fx_p90_bps * w;

            if leg.round_trip {
                let exit_key = CostBucketKey::new(
                    leg.exchange,
                    &leg.symbol,
                    leg.instrument,
                    leg.entry_side.opposite(),
                    leg.exit_order_type,
                    bucket,
                );
                let exit_stats = self.buckets.get(&exit_key)?;
                if exit_stats.sample_n < min_req {
                    return None;
                }
                min_n = min_n.min(exit_stats.sample_n);
                p50 += exit_stats.p50_bps * w;
                p90 += exit_stats.p90_bps * w;
                p99 += exit_stats.p99_bps * w;
                fee_p90 += exit_stats.fee_p90_bps * w;
                spr_p90 += exit_stats.spread_impact_p90_bps * w;
                slip_p90 += exit_stats.slippage_p90_bps * w;
                fx_p90 += exit_stats.fx_p90_bps * w;
            }
        }

        Some(CostEstimate {
            version: self.version.clone(),
            valid_until_ms: self.valid_until_ms,
            sample_n: min_n,
            p50_bps: p50.round_dp(4),
            p90_bps: p90.round_dp(4),
            p99_bps: p99.round_dp(4),
            fee_p90_bps: fee_p90.round_dp(4),
            spread_impact_p90_bps: spr_p90.round_dp(4),
            slippage_p90_bps: slip_p90.round_dp(4),
            fx_p90_bps: fx_p90.round_dp(4),
        })
    }

    /// 校验经验成本表的完整性与单调性约束（拒绝空表、过期表、样本阈值低于下限或分位数倒挂的伪造成本表）。
    pub fn validate_integrity(&self, now_ms: i64) -> Result<(), String> {
        if self.revoked {
            return Err("cost table is revoked".to_string());
        }
        if self.version.trim().is_empty() {
            return Err("cost table version must be non-empty".to_string());
        }
        if self.valid_until_ms <= now_ms {
            return Err("cost table valid_until_ms must be strictly in the future".to_string());
        }
        if self.min_samples_required < DEFAULT_COST_BUCKET_MIN_SAMPLES {
            return Err(format!(
                "min_samples_required ({}) must be >= {}",
                self.min_samples_required, DEFAULT_COST_BUCKET_MIN_SAMPLES
            ));
        }
        if self.buckets.is_empty() {
            return Err("cost table must contain at least one empirical bucket".to_string());
        }
        let mut qualified_buckets = 0usize;
        for (key, stats) in &self.buckets {
            if stats.p50_bps > stats.p90_bps || stats.p90_bps > stats.p99_bps {
                return Err(format!(
                    "non-monotonic quantiles in bucket {:?}: p50={} p90={} p99={}",
                    key, stats.p50_bps, stats.p90_bps, stats.p99_bps
                ));
            }
            if stats.p50_bps < dec!(-50) || stats.p99_bps > dec!(2500) {
                return Err(format!(
                    "out-of-range quantiles in bucket {:?}: p50={} p99={}",
                    key, stats.p50_bps, stats.p99_bps
                ));
            }
            if stats.sample_n >= self.min_samples_required {
                qualified_buckets += 1;
            }
        }
        if qualified_buckets == 0 {
            return Err(format!(
                "cost table has zero buckets meeting min_samples_required ({})",
                self.min_samples_required
            ));
        }
        if let Some(ref prov) = self.provenance {
            if prov.origin == CostTableOrigin::ConservativePublicPrior {
                if prov.conservative_multiplier < MIN_PUBLIC_PRIOR_MULTIPLIER {
                    return Err(format!(
                        "ConservativePublicPrior conservative_multiplier ({}) must be >= {}",
                        prov.conservative_multiplier, MIN_PUBLIC_PRIOR_MULTIPLIER
                    ));
                }
                if self.valid_until_ms.saturating_sub(prov.harvested_at_ms) > MAX_PUBLIC_PRIOR_TTL_MS
                {
                    return Err(format!(
                        "ConservativePublicPrior TTL exceeds maximum {} ms",
                        MAX_PUBLIC_PRIOR_TTL_MS
                    ));
                }
                for key in self.buckets.keys() {
                    if key.bucket.bounds_usd().1 > MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD {
                        return Err(format!(
                            "ConservativePublicPrior bucket {:?} exceeds Canary notional cap ${}",
                            key.bucket, MAX_PUBLIC_PRIOR_CANARY_NOTIONAL_USD
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// 按经验成本表为候选机会原地绑定 `cost_estimate` 并同步重算 `estimated_cost_bps` 与 `factor_score_bps`；
    /// 任一腿缺失或样本不足时返回 `None`（Fail-Closed）。
    pub fn apply_to_opportunity(
        &self,
        opp: &mut ArbitrageOpportunity,
        now_ms: i64,
    ) -> Option<CostEstimate> {
        let queries = build_opportunity_cost_leg_queries(opp);
        let est = self.estimate_round_trip(&queries, opp.notional_usd, now_ms)?;
        opp.cost_estimate = Some(est.clone());
        opp.estimated_cost_bps = est.p90_bps;
        opp.factor_score_bps = (opp.raw_spread_bps - est.p90_bps).round_dp(4);
        Some(est)
    }

    /// 按扣除真实 P90 往返成本后的净期望值 `gross_ev_bps - p90_bps` 选出最优执行交易所（严禁按最低名义费率选所）。
    pub fn select_best_venue_by_net_ev(
        &self,
        candidates: &[(ExchangeId, Decimal, CostLegQuery)],
        notional_usd: Decimal,
        now_ms: i64,
    ) -> Option<(ExchangeId, Decimal, CostEstimate)> {
        let mut best: Option<(ExchangeId, Decimal, CostEstimate)> = None;
        for (ex, gross_ev_bps, query) in candidates {
            let Some(est) = self.estimate_round_trip(std::slice::from_ref(query), notional_usd, now_ms)
            else {
                continue;
            };
            let net_ev_bps = (*gross_ev_bps - est.p90_bps).round_dp(4);
            if best
                .as_ref()
                .is_none_or(|(_, prev_net, _)| net_ev_bps > *prev_net)
            {
                best = Some((*ex, net_ev_bps, est));
            }
        }
        best
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_obs(
        ex: ExchangeId,
        side: Side,
        bucket: NotionalBucket,
        fee: Decimal,
        spread: Decimal,
        impact: Decimal,
        slip: Decimal,
    ) -> CostObservation {
        CostObservation {
            key: CostBucketKey::new(ex, "SOL/USDT", InstrumentType::Perp, side, OrderType::IocLimit, bucket),
            timestamp_ms: 1_780_000_000_000,
            explicit_fee_bps: fee,
            half_spread_bps: spread,
            vwap_impact_bps: impact,
            realization_slippage_bps: slip,
            fx_drag_bps: Decimal::ZERO,
        }
    }

    #[test]
    fn t2_quantiles_fail_closed_and_net_ev_venue_choice() {
        let now_ms = 1_780_000_000_000i64;
        let mut obs = Vec::new();
        // Binance: 稍高名义费率(5 bps)，但滑点/冲击极低(总单边 ~6.5 bps -> 往返 P90 ~13 bps)
        for i in 0..25 {
            let slip = Decimal::new(i % 5, 1); // 0.0 .. 0.4 bps
            obs.push(mk_obs(ExchangeId::Binance, Side::Buy, NotionalBucket::Small100, dec!(5.0), dec!(0.8), dec!(0.4), slip));
            obs.push(mk_obs(ExchangeId::Binance, Side::Sell, NotionalBucket::Small100, dec!(5.0), dec!(0.8), dec!(0.4), slip));
            // Hyperliquid: 较低名义费率(4.5 bps)，但滑点与冲击高(总单边 ~11 bps -> 往返 P90 ~22 bps)
            obs.push(mk_obs(ExchangeId::Hyperliquid, Side::Buy, NotionalBucket::Small100, dec!(4.5), dec!(2.5), dec!(2.0), dec!(2.0) + slip));
            obs.push(mk_obs(ExchangeId::Hyperliquid, Side::Sell, NotionalBucket::Small100, dec!(4.5), dec!(2.5), dec!(2.0), dec!(2.0) + slip));
        }
        // 大规模桶样本不足(仅 5 条 < 20) -> 必须 Fail-Closed
        for _ in 0..5 {
            obs.push(mk_obs(ExchangeId::Binance, Side::Buy, NotionalBucket::Standard2000, dec!(5.0), dec!(1.0), dec!(4.0), dec!(2.0)));
            obs.push(mk_obs(ExchangeId::Binance, Side::Sell, NotionalBucket::Standard2000, dec!(5.0), dec!(1.0), dec!(4.0), dec!(2.0)));
        }

        let table = EmpiricalCostTable::from_observations("emp_cost_v1", now_ms + 3_600_000, 20, &obs);
        let bn_q = CostLegQuery::unweighted(
            ExchangeId::Binance,
            "SOL/USDT",
            InstrumentType::Perp,
            Side::Buy,
            OrderType::IocLimit,
            OrderType::IocLimit,
            true,
        );
        let hl_q = CostLegQuery {
            exchange: ExchangeId::Hyperliquid,
            ..bn_q.clone()
        };

        // 1. P50 <= P90 <= P99 单调成立
        let bn_est = table
            .estimate_round_trip(std::slice::from_ref(&bn_q), dec!(100), now_ms)
            .expect("bn est");
        assert!(bn_est.p50_bps <= bn_est.p90_bps && bn_est.p90_bps <= bn_est.p99_bps);
        assert_eq!(bn_est.sample_n, 25);

        // 2. 样本不足的大桶 -> Fail-Closed None
        assert!(table
            .estimate_round_trip(std::slice::from_ref(&bn_q), dec!(2000), now_ms)
            .is_none());

        // 3. 过期成本表 -> Fail-Closed None
        assert!(table
            .estimate_round_trip(std::slice::from_ref(&bn_q), dec!(100), now_ms + 3_600_000)
            .is_none());

        // 4. 选所按净 EV：即使 HL 名义费率更低，Binance 因总 P90 成本更低胜出
        let (best_ex, best_net, _) = table
            .select_best_venue_by_net_ev(
                &[
                    (ExchangeId::Binance, dec!(20.0), bn_q),
                    (ExchangeId::Hyperliquid, dec!(20.0), hl_q),
                ],
                dec!(100),
                now_ms,
            )
            .expect("best venue");
        assert_eq!(best_ex, ExchangeId::Binance);
        assert!(best_net > dec!(5.0));
    }

    #[test]
    fn p0_1_from_leg_execution_fails_closed_without_auth_fee_or_microstructure_and_isolates_maker_taker() {
        use crate::order::LegExecutionMicrostructure;

        let base_taker_leg = LegExecutionResult {
            leg_index: 0,
            exchange: ExchangeId::Binance,
            account_id: Some("bn-1".into()),
            symbol: "SOL/USDT".into(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            requested_qty: dec!(10),
            filled_qty: dec!(10),
            avg_fill_price: dec!(100.09), // +4 bps over vwap 100.05
            fee_usd: dec!(0.50),
            authoritative_fee_usd: Some(dec!(0.50)), // ~5.0 bps
            fee_in_base_qty: Decimal::ZERO,
            quote_to_usd_fx: Some(Decimal::ONE),
            success: true,
            is_rollback: false,
            certainty: OrderDeliveryCertainty::Confirmed,
            client_order_id: "coid-cost-1".into(),
            exchange_order_id: Some("ord-1".into()),
            error: None,
            latency_us: 1200,
            execution_microstructure: Some(LegExecutionMicrostructure {
                order_type: OrderType::IocLimit,
                decision_expected_price: dec!(100.05),
                decision_best_bid: dec!(99.98),
                decision_best_ask: dec!(100.02), // mid=100.00 -> half_spread=2 bps
                book_vwap_price: dec!(100.05),   // vwap_impact = 3 bps
                fill_best_bid: Some(dec!(99.99)),
                fill_best_ask: Some(dec!(100.03)),
            }),
        };

        // 1. 缺失 authoritative_fee_usd -> Fail-Closed None（绝不退回 leg.fee_usd）
        let mut no_auth_fee = base_taker_leg.clone();
        no_auth_fee.authoritative_fee_usd = None;
        assert!(CostObservation::from_leg_execution(&no_auth_fee, 1_780_000_000_000).is_none());

        // 2. 缺失 execution_microstructure -> Fail-Closed None（绝不填 0）
        let mut no_micro = base_taker_leg.clone();
        no_micro.execution_microstructure = None;
        assert!(CostObservation::from_leg_execution(&no_micro, 1_780_000_000_000).is_none());

        // 3. 完整 Taker 观测：half_spread=2, vwap_impact=3, realization_slippage=4 -> 非 fee-only！
        let taker_obs = CostObservation::from_leg_execution(&base_taker_leg, 1_780_000_000_000)
            .expect("valid taker obs");
        assert_eq!(taker_obs.key.order_type, OrderType::IocLimit);
        assert_eq!(taker_obs.half_spread_bps, dec!(2.0));
        assert_eq!(taker_obs.vwap_impact_bps, dec!(3.0));
        assert_eq!(taker_obs.realization_slippage_bps, dec!(4.0));
        assert!(taker_obs.total_one_way_bps() > dec!(13.0));

        // 4. 完整 PostOnly Maker 观测进入独立 PostOnly 桶，不污染 IocLimit 桶
        let maker_leg = LegExecutionResult {
            avg_fill_price: dec!(99.98),
            authoritative_fee_usd: Some(dec!(0.20)),
            execution_microstructure: Some(LegExecutionMicrostructure {
                order_type: OrderType::PostOnly,
                decision_expected_price: dec!(99.98),
                decision_best_bid: dec!(99.98),
                decision_best_ask: dec!(100.02),
                book_vwap_price: dec!(99.98),
                fill_best_bid: Some(dec!(99.94)),
                fill_best_ask: Some(dec!(99.98)), // fill_mid=99.96 -> 2 bps adverse markout
            }),
            ..base_taker_leg
        };
        let maker_obs = CostObservation::from_leg_execution(&maker_leg, 1_780_000_000_000)
            .expect("valid maker obs");
        assert_eq!(maker_obs.key.order_type, OrderType::PostOnly);
        assert_eq!(maker_obs.half_spread_bps, Decimal::ZERO);
        assert_eq!(maker_obs.vwap_impact_bps, dec!(2.0));
        assert_ne!(maker_obs.key, taker_obs.key);
    }

    #[test]
    fn r2_pair_stat_arb_cost_ssot_uses_per_leg_notional_bucket_and_beta_weights() {
        use crate::lifecycle::OpportunityIntentKind;
        use crate::order::CURRENT_SCHEMA_VERSION;
        use crate::strategy::{AlgorithmId, PlannedLeg, StrategyKind};

        let now_ms = 1_780_000_000_000i64;
        let mut obs = Vec::new();
        // 仅填充 Medium500 ($250.01..=$1000) 与 Small100 ($50.01..=$250)，故意不填 Standard2000 ($1000.01..=$5000)！
        // BTC/USDT Medium500 单边 6.0 bps -> 往返 12.0 bps；ETH/USDT Small100 单边 9.0 bps -> 往返 18.0 bps；ETH/USDT Medium500 单边 7.0 bps -> 往返 14.0 bps。
        for _ in 0..25 {
            for side in [Side::Buy, Side::Sell] {
                obs.push(CostObservation {
                    key: CostBucketKey::new(
                        ExchangeId::Binance,
                        "BTC/USDT",
                        InstrumentType::Perp,
                        side,
                        OrderType::IocLimit,
                        NotionalBucket::Medium500,
                    ),
                    timestamp_ms: now_ms,
                    explicit_fee_bps: dec!(5.0),
                    half_spread_bps: dec!(0.6),
                    vwap_impact_bps: dec!(0.4),
                    realization_slippage_bps: Decimal::ZERO,
                    fx_drag_bps: Decimal::ZERO,
                });
                obs.push(CostObservation {
                    key: CostBucketKey::new(
                        ExchangeId::Binance,
                        "ETH/USDT",
                        InstrumentType::Perp,
                        side,
                        OrderType::IocLimit,
                        NotionalBucket::Medium500,
                    ),
                    timestamp_ms: now_ms,
                    explicit_fee_bps: dec!(5.0),
                    half_spread_bps: dec!(1.2),
                    vwap_impact_bps: dec!(0.8),
                    realization_slippage_bps: Decimal::ZERO,
                    fx_drag_bps: Decimal::ZERO,
                });
                obs.push(CostObservation {
                    key: CostBucketKey::new(
                        ExchangeId::Binance,
                        "ETH/USDT",
                        InstrumentType::Perp,
                        side,
                        OrderType::IocLimit,
                        NotionalBucket::Small100,
                    ),
                    timestamp_ms: now_ms,
                    explicit_fee_bps: dec!(5.0),
                    half_spread_bps: dec!(2.5),
                    vwap_impact_bps: dec!(1.5),
                    realization_slippage_bps: Decimal::ZERO,
                    fx_drag_bps: Decimal::ZERO,
                });
            }
        }
        let table =
            EmpiricalCostTable::from_observations("pair_cost_v1", now_ms + 3_600_000, 20, &obs);

        // 1. 等权配对：总名义 $1,200 = $600 BTC + $600 ETH（若误按 $1,200 查 Standard2000 会返回 None，若无权重相加会虚增为 26 bps）
        let mut equal_pair = ArbitrageOpportunity {
            schema_version: CURRENT_SCHEMA_VERSION,
            id: Uuid::new_v4(),
            strategy: StrategyKind::Spatial,
            algorithm: AlgorithmId::QuantPairMeanReversion,
            route_key: "pair:BTC-ETH".into(),
            summary: "Pair MR".into(),
            raw_spread_bps: dec!(30.0),
            estimated_cost_bps: Decimal::ZERO,
            factor_score_bps: Decimal::ZERO,
            notional_usd: dec!(1200),
            edge_estimate: None,
            annualized_yield_pct: None,
            legs: vec![
                PlannedLeg {
                    leg_index: 0,
                    exchange: ExchangeId::Binance,
                    symbol: "BTC/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Buy,
                    expected_price: dec!(60000),
                    quantity: dec!(0.01), // $600
                    client_order_id: None,
                    reduce_only: false,
                },
                PlannedLeg {
                    leg_index: 1,
                    exchange: ExchangeId::Binance,
                    symbol: "ETH/USDT".into(),
                    instrument: InstrumentType::Perp,
                    side: Side::Sell,
                    expected_price: dec!(3000),
                    quantity: dec!(0.20), // $600
                    client_order_id: None,
                    reduce_only: false,
                },
            ],
            detected_at_ms: now_ms,
            intent_kind: OpportunityIntentKind::Entry,
            exit_plan: None,
            cost_breakdown: None,
            cost_estimate: None,
        };
        let queries = build_opportunity_cost_leg_queries(&equal_pair);
        assert_eq!(queries.len(), 2);
        assert_eq!(queries[0].leg_weight + queries[1].leg_weight, Decimal::ONE);
        assert_eq!(queries[0].leg_notional_usd, dec!(600));
        assert_eq!(queries[1].leg_notional_usd, dec!(600));
        let est = table
            .apply_to_opportunity(&mut equal_pair, now_ms)
            .expect("Pair $600+$600 must hit Medium500 buckets");
        // 0.5 * 12.0 + 0.5 * 14.0 = 13.0 bps -> $1,200 * 13 bps = $1.56 == $600*12bps ($0.72) + $600*14bps ($0.84)
        assert_eq!(est.p90_bps, dec!(13.0));

        // 2. 非对称 Beta 权重配对：总名义 $1,000 = $800 BTC (Medium500: 12 bps) + $200 ETH (Small100: 18 bps)
        let mut beta_pair = equal_pair.clone();
        beta_pair.notional_usd = dec!(1000);
        beta_pair.legs[0].expected_price = dec!(80000);
        beta_pair.legs[0].quantity = dec!(0.01); // $800 (w=0.8)
        beta_pair.legs[1].expected_price = dec!(2000);
        beta_pair.legs[1].quantity = dec!(0.10); // $200 (w=0.2)
        let beta_est = table
            .apply_to_opportunity(&mut beta_pair, now_ms)
            .expect("Asymmetric beta pair must classify $800->Medium500 and $200->Small100");
        // 0.8 * 12.0 + 0.2 * 18.0 = 9.6 + 3.6 = 13.2 bps -> $1,000 * 13.2 bps = $1.32 == $800*12bps ($0.96) + $200*18bps ($0.36)
        assert_eq!(beta_est.p90_bps, dec!(13.2));
    }
}
