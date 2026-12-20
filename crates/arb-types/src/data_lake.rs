//! 专职数据湖采集节点 (`arb-data-node`) 与 OSS 归档引擎共享的领域契约与遥测 DTO（零 I/O、零密钥）。

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::fleet::WorkerNodeStatus;
use crate::market::ExchangeId;

/// 数据湖逻辑数据集分类（与 OSS Hive 分区路径 `dataset=<name>` 严格一一对应）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LakeDatasetKind {
    OrderbookL2,
    MarketAux,
    FeatureStore,
    Models,
    TradeOutcomes,
}

impl LakeDatasetKind {
    /// 返回数据集在本地 Spool 与 OSS Hive 分区中的规范名称。
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OrderbookL2 => "orderbook_l2",
            Self::MarketAux => "market_aux",
            Self::FeatureStore => "feature_store",
            Self::Models => "models",
            Self::TradeOutcomes => "trade_outcomes",
        }
    }
}

/// 本地磁盘三级水位熔断状态（`< 70%` 正常、`70%..85%` 提前回收已验签分片、`>= 85%` 暂停盘口写盘保护主机）。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiskWatermarkState {
    #[default]
    Normal,
    ElevatedEvictVerified,
    CriticalPauseTape,
}

impl DiskWatermarkState {
    /// 根据当前磁盘占用百分比计算水位状态。
    pub fn from_used_pct(used_pct: Decimal) -> Self {
        let elevated = Decimal::from(70u32);
        let critical = Decimal::from(85u32);
        if used_pct >= critical {
            Self::CriticalPauseTape
        } else if used_pct >= elevated {
            Self::ElevatedEvictVerified
        } else {
            Self::Normal
        }
    }

    /// 判断当前水位是否需要暂停接收高频盘口写盘。
    pub const fn pauses_orderbook_tape(self) -> bool {
        matches!(self, Self::CriticalPauseTape)
    }

    /// 返回用于日志与前端展示的规范状态标签。
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::ElevatedEvictVerified => "elevated_evict_verified",
            Self::CriticalPauseTape => "critical_pause_tape",
        }
    }
}

/// 由管控面签发的单节点公共行情采集分片主采租约（保证任意时刻每家交易所最多 1 个活跃主采节点）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestionShardLease {
    pub node_id: String,
    pub lease_epoch: u64,
    pub assigned_exchanges: Vec<ExchangeId>,
    pub lease_ttl_ms: u64,
    pub issued_at_ms: i64,
}

impl IngestionShardLease {
    /// 判断指定时间戳下该采集租约是否仍在有效期内。
    pub fn is_active_at(&self, now_ms: i64) -> bool {
        now_ms.saturating_sub(self.issued_at_ms) <= self.lease_ttl_ms as i64
    }

    /// 判断该租约当前是否拥有指定交易所的主采与上传权限。
    pub fn covers_exchange(&self, exchange: ExchangeId, now_ms: i64) -> bool {
        self.is_active_at(now_ms) && self.assigned_exchanges.contains(&exchange)
    }
}

/// 已封口并完成（或待完成）OSS 上传与 CRC64 验签的单条数据湖对象摘要。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LakeArchivedObjectEntry {
    pub object_key: String,
    pub file_name: String,
    pub dataset: LakeDatasetKind,
    pub region: String,
    pub node_id: String,
    pub rows_count: u64,
    pub size_bytes: u64,
    pub crc64_ecma: String,
    pub sha256_hex: String,
    pub verified_on_oss: bool,
    pub created_at_ms: i64,
}

/// 单个专职 `arb-data-node` 采集与归档节点的实时健康遥测快照。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataNodeInfo {
    pub node_id: String,
    pub region: String,
    pub zone: String,
    pub status: WorkerNodeStatus,
    pub lease_epoch: u64,
    pub assigned_exchanges: Vec<ExchangeId>,
    pub active_ws_streams: usize,
    pub recorded_book_frames_total: u64,
    pub dropped_tape_frames_total: u64,
    pub spool_pending_bytes: u64,
    pub uploaded_objects_total: u64,
    pub uploaded_bytes_total: u64,
    pub crc64_verified_total: u64,
    pub upload_errors_total: u64,
    pub disk_used_pct: Decimal,
    pub watermark_state: DiskWatermarkState,
    pub active_gbdt_generation: u64,
    pub last_heartbeat_ms: i64,
    pub last_upload_at_ms: Option<i64>,
}

/// 集群级数据湖与 OSS 归档汇总状态快照（供管控面与只读观测端共享）。
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataLakeStatusSnapshot {
    pub oss_enabled: bool,
    pub oss_bucket_masked: String,
    pub online_data_nodes: usize,
    pub total_uploaded_objects: u64,
    pub total_uploaded_bytes: u64,
    pub total_spool_pending_bytes: u64,
    pub active_gbdt_generation: u64,
    pub watermark_state: DiskWatermarkState,
    pub data_nodes: Vec<DataNodeInfo>,
    pub ingestion_leases: Vec<IngestionShardLease>,
    pub recent_objects: Vec<LakeArchivedObjectEntry>,
}

/// `arb-data-node` 向管控面上报心跳、水位指标与最近归档对象清单的请求体。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataNodeHeartbeatRequest {
    pub node_id: String,
    pub region: String,
    pub zone: String,
    pub active_ws_streams: usize,
    pub recorded_book_frames_total: u64,
    pub dropped_tape_frames_total: u64,
    pub spool_pending_bytes: u64,
    pub uploaded_objects_total: u64,
    pub uploaded_bytes_total: u64,
    pub crc64_verified_total: u64,
    pub upload_errors_total: u64,
    pub disk_used_pct: Decimal,
    pub watermark_state: DiskWatermarkState,
    pub active_gbdt_generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feature_store_status_json: Option<String>,
    #[serde(default)]
    pub recent_objects: Vec<LakeArchivedObjectEntry>,
    #[serde(default)]
    pub last_upload_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reference_books: Vec<crate::market::OrderBookSnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reference_funding: Vec<crate::market::FundingRateTick>,
}

/// 管控面回应 `arb-data-node` 心跳的同步指令（含主采分片租约与全量采集币对清单）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataNodeSyncResponse {
    pub ok: bool,
    pub node_id: String,
    pub assigned_lease: Option<IngestionShardLease>,
    pub trigger_manual_retrain: bool,
    pub symbols: Vec<String>,
    pub server_time_ms: i64,
}

/// `arb-data-node` 完成四段式 Purged OOS + Final Holdout 门禁晋升后向管控面推送新一代 GBDT 模型的请求体。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PromotedGbdtModelPushRequest {
    pub node_id: String,
    pub lease_epoch: u64,
    pub generation: u64,
    pub model_json: String,
    pub oss_model_key: String,
    pub dataset_sha256: String,
    pub trained_at_ms: i64,
}
