//! 管控面数据湖采集分片亲和调度与全局模型广播协调器（`DataLakeCoordinator`）：
//! 1. 按地域亲和分配采集租约：东京 `ap-northeast-1` 优先主采 `Binance / OKX / Bybit`，
//!    新加坡 `ap-southeast-1` 优先主采 `Hyperliquid / Hotcoin / AstralX`；
//! 2. 严格遵守围栏单调不变量 `DATA_NODE_HEARTBEAT_TIMEOUT_MS >= DATA_NODE_LEASE_TTL_MS + 7_000`：
//!    确保旧采集节点本机租约（`15s` TTL）先自围栏停采，控制面在 `22s` 超时后才递增 `lease_epoch` 改选新主节点，物理根除双主采集窗口；
//! 3. 复核 `arb-data-node` 推送的 GBDT 模型 OOS 显著性门禁，持久化最新权重并广播给全部 `N` 个无状态 `arb-worker`；
//! 4. 可选汇聚全集群 `ExecutionReport` 写入管控面 `MarketTapeSpooler` 打包上传 `trade_outcomes` Parquet 至 OSS。

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::{bail, Result};
use parking_lot::RwLock;

use arb_lake::{MarketTapeSpooler, OssClient, OssConfig, SpoolerConfig};
use arb_strategy::quant::ml_trainer::QuantGbdtModel;
use arb_types::{
    DataLakeStatusSnapshot, DataNodeHeartbeatRequest, DataNodeInfo, DataNodeSyncResponse,
    DiskWatermarkState, ExchangeId, ExecutionReport, IngestionShardLease, LakeArchivedObjectEntry,
    PromotedGbdtModelPushRequest, WorkerNodeStatus,
};

/// 数据湖采集节点本机租约有效期（毫秒）：到期后旧主节点必须立即停止采集上传。
pub const DATA_NODE_LEASE_TTL_MS: u64 = 15_000;
/// 控制面判定采集节点失联并触发跨地域改选的心跳超时阈值（毫秒，强制 `>= DATA_NODE_LEASE_TTL_MS + 7_000`）。
pub const DATA_NODE_HEARTBEAT_TIMEOUT_MS: i64 = 22_000;
const _: () = assert!(
    DATA_NODE_HEARTBEAT_TIMEOUT_MS as u64 >= DATA_NODE_LEASE_TTL_MS + 7_000,
    "DATA_NODE_HEARTBEAT_TIMEOUT_MS must be >= DATA_NODE_LEASE_TTL_MS + 7_000 to prevent dual-primary ingestion"
);
const MAX_RECENT_OBJECTS_KEEP: usize = 64;

const TYO_AFFINITY_EXCHANGES: [ExchangeId; 3] = [
    ExchangeId::Binance,
    ExchangeId::Okx,
    ExchangeId::Bybit,
];
const SG_AFFINITY_EXCHANGES: [ExchangeId; 3] = [
    ExchangeId::Hyperliquid,
    ExchangeId::Hotcoin,
    ExchangeId::Astralx,
];

#[derive(Debug, Clone)]
struct PromotedModelSlot {
    generation: u64,
    model_json: String,
    #[allow(dead_code)]
    oss_model_key: String,
    #[allow(dead_code)]
    dataset_sha256: String,
    #[allow(dead_code)]
    trained_at_ms: i64,
}

#[derive(Default)]
struct LakeState {
    nodes: HashMap<String, DataNodeInfo>,
    leases: HashMap<String, IngestionShardLease>,
    recent_objects: Vec<LakeArchivedObjectEntry>,
    promoted_model: Option<PromotedModelSlot>,
}

/// 管控面数据湖与采集租约协调器。
#[derive(Clone)]
pub struct DataLakeCoordinator {
    state: Arc<RwLock<LakeState>>,
    lease_epoch: Arc<AtomicU64>,
    manual_retrain_pending: Arc<AtomicBool>,
    oss: OssClient,
    outcome_spooler: Option<MarketTapeSpooler>,
}

impl Default for DataLakeCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl DataLakeCoordinator {
    /// 从环境变量初始化 OSS 预签名客户端与可选的全集群成交汇聚封片器。
    pub fn new() -> Self {
        let oss = OssClient::new(OssConfig::from_env()).unwrap_or_else(|_| {
            OssClient::new(OssConfig {
                enabled: false,
                endpoint: String::new(),
                region: "ap-southeast-1".to_string(),
                bucket: String::new(),
                prefix: "v1".to_string(),
                ram_role: None,
                metadata_url: String::new(),
                access_key_id: None,
                access_key_secret: None,
                security_token: None,
                max_upload_mbps: 16,
            })
            .expect("disabled fallback OssClient must build")
        });
        let outcome_spooler = std::env::var("ARB_CONTROL_OUTCOME_SPOOL_DIR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .and_then(|dir| {
                MarketTapeSpooler::start(SpoolerConfig::production(
                    std::path::PathBuf::from(dir),
                    "control-plane".to_string(),
                    oss.config().region.clone(),
                ))
                .ok()
            });
        Self {
            state: Arc::new(RwLock::new(LakeState::default())),
            lease_epoch: Arc::new(AtomicU64::new(1)),
            manual_retrain_pending: Arc::new(AtomicBool::new(false)),
            oss,
            outcome_spooler,
        }
    }

    /// 供测试或启动装配注入指定 `OssClient`（便于对接本地 Mock OSS 验证预签名链接）。
    pub fn with_oss_client(mut self, oss: OssClient) -> Self {
        self.oss = oss;
        self
    }

    /// 返回当前管控面持有的 OSS 客户端引用。
    pub fn oss_client(&self) -> &OssClient {
        &self.oss
    }

    /// 标记一次面向在线 `arb-data-node` 的手动重训请求；返回当前在线采集节点数。
    pub fn request_manual_retrain(&self, now_ms: i64) -> usize {
        let online = self.count_online_nodes(now_ms);
        if online > 0 {
            self.manual_retrain_pending.store(true, Ordering::Release);
        }
        online
    }

    /// 处理 `arb-data-node` 心跳并重新计算无重叠的交易所主采租约（支持地域亲和与超时自动 Failover）。
    pub fn ingest_heartbeat(
        &self,
        req: DataNodeHeartbeatRequest,
        symbols: Vec<String>,
        now_ms: i64,
    ) -> DataNodeSyncResponse {
        let node_id = req.node_id.clone();
        let mut guard = self.state.write();

        let info = DataNodeInfo {
            node_id: req.node_id.clone(),
            region: req.region,
            zone: req.zone,
            status: WorkerNodeStatus::Online,
            lease_epoch: 0,
            assigned_exchanges: Vec::new(),
            active_ws_streams: req.active_ws_streams,
            recorded_book_frames_total: req.recorded_book_frames_total,
            dropped_tape_frames_total: req.dropped_tape_frames_total,
            spool_pending_bytes: req.spool_pending_bytes,
            uploaded_objects_total: req.uploaded_objects_total,
            uploaded_bytes_total: req.uploaded_bytes_total,
            crc64_verified_total: req.crc64_verified_total,
            upload_errors_total: req.upload_errors_total,
            disk_used_pct: req.disk_used_pct,
            watermark_state: req.watermark_state,
            active_gbdt_generation: req.active_gbdt_generation,
            last_heartbeat_ms: now_ms,
            last_upload_at_ms: req.last_upload_at_ms,
        };
        guard.nodes.insert(node_id.clone(), info);

        for obj in req.recent_objects {
            if !guard.recent_objects.iter().any(|e| e.object_key == obj.object_key) {
                guard.recent_objects.push(obj);
            }
        }
        guard
            .recent_objects
            .sort_by_key(|a| std::cmp::Reverse(a.created_at_ms));
        guard.recent_objects.truncate(MAX_RECENT_OBJECTS_KEEP);

        self.recompute_leases_locked(&mut guard, now_ms);
        let assigned_lease = guard.leases.get(&node_id).cloned();
        let trigger_manual_retrain = self.manual_retrain_pending.swap(false, Ordering::AcqRel);

        DataNodeSyncResponse {
            ok: true,
            node_id,
            assigned_lease,
            trigger_manual_retrain,
            symbols,
            server_time_ms: now_ms,
        }
    }

    /// 复核并接纳 `arb-data-node` 推送的晋升 GBDT 模型（严格校验 OOS 门禁与代数单调递增，Fail-Closed）。
    pub fn accept_promoted_model(&self, req: PromotedGbdtModelPushRequest) -> Result<u64> {
        let model = QuantGbdtModel::from_json_str(&req.model_json)?;
        model.validate_for_activation()?;

        let mut guard = self.state.write();
        if let Some(ref cur) = guard.promoted_model {
            if model.generation <= cur.generation {
                bail!(
                    "rejected stale or duplicate GBDT generation {} (current={})",
                    model.generation,
                    cur.generation
                );
            }
        }
        let gen = model.generation;
        guard.promoted_model = Some(PromotedModelSlot {
            generation: gen,
            model_json: req.model_json,
            oss_model_key: req.oss_model_key,
            dataset_sha256: req.dataset_sha256,
            trained_at_ms: req.trained_at_ms,
        });
        Ok(gen)
    }

    /// 读取当前待广播给全部 `N` 个无状态 `arb-worker` 的最新晋升 GBDT 模型 `(generation, model_json)`。
    pub fn current_promoted_model(&self) -> Option<(u64, String)> {
        self.state
            .read()
            .promoted_model
            .as_ref()
            .map(|m| (m.generation, m.model_json.clone()))
    }

    /// 非阻塞汇聚全集群 `arb-worker` 上报的成交回报进入管控面统一归档封片器。
    pub fn record_cluster_execution_outcome(&self, node_id: &str, report: &ExecutionReport) {
        if let Some(ref sp) = self.outcome_spooler {
            let _ = sp.try_record_execution_outcome(node_id, report);
        }
    }

    /// 按对象名或完整 Key 在近期已归档清单中解析受控 OSS `object_key`（拦截任意未登记路径遍历）。
    pub fn resolve_verified_object_key(&self, key_or_name: &str) -> Option<String> {
        let target = key_or_name.trim();
        if target.is_empty() || target.contains("..") || target.contains('\\') {
            return None;
        }
        let guard = self.state.read();
        guard
            .recent_objects
            .iter()
            .find(|e| e.verified_on_oss && (e.object_key == target || e.file_name == target))
            .map(|e| e.object_key.clone())
    }

    /// 生成供管理后台与只读观测端使用的全局数据湖汇总状态快照。
    pub fn status_snapshot(&self, now_ms: i64) -> DataLakeStatusSnapshot {
        let mut guard = self.state.write();
        self.recompute_leases_locked(&mut guard, now_ms);

        let mut nodes: Vec<DataNodeInfo> = guard.nodes.values().cloned().collect();
        nodes.sort_by(|a, b| a.node_id.cmp(&b.node_id));

        let online_data_nodes = nodes
            .iter()
            .filter(|n| n.status == WorkerNodeStatus::Online)
            .count();
        let total_uploaded_objects = nodes.iter().map(|n| n.uploaded_objects_total).sum();
        let total_uploaded_bytes = nodes.iter().map(|n| n.uploaded_bytes_total).sum();
        let total_spool_pending_bytes = nodes.iter().map(|n| n.spool_pending_bytes).sum();
        let watermark_state = nodes
            .iter()
            .filter(|n| n.status == WorkerNodeStatus::Online)
            .map(|n| n.watermark_state)
            .max_by_key(|w| match w {
                DiskWatermarkState::Normal => 0,
                DiskWatermarkState::ElevatedEvictVerified => 1,
                DiskWatermarkState::CriticalPauseTape => 2,
            })
            .unwrap_or(DiskWatermarkState::Normal);
        let active_gbdt_generation = guard
            .promoted_model
            .as_ref()
            .map_or(0, |m| m.generation);
        let mut leases: Vec<IngestionShardLease> = guard.leases.values().cloned().collect();
        leases.sort_by(|a, b| a.node_id.cmp(&b.node_id));

        DataLakeStatusSnapshot {
            oss_enabled: self.oss.is_enabled(),
            oss_bucket_masked: self.oss.masked_bucket_label(),
            online_data_nodes,
            total_uploaded_objects,
            total_uploaded_bytes,
            total_spool_pending_bytes,
            active_gbdt_generation,
            watermark_state,
            data_nodes: nodes,
            ingestion_leases: leases,
            recent_objects: guard.recent_objects.clone(),
        }
    }

    /// 判断当前是否存在心跳正常且持有指定交易所主采租约的在线 `arb-data-node`。
    pub fn has_online_data_node_for_exchange(&self, ex: ExchangeId, now_ms: i64) -> bool {
        let guard = self.state.read();
        guard.nodes.values().any(|n| {
            now_ms.saturating_sub(n.last_heartbeat_ms) <= DATA_NODE_HEARTBEAT_TIMEOUT_MS
                && n.assigned_exchanges.contains(&ex)
        })
    }

    fn count_online_nodes(&self, now_ms: i64) -> usize {
        self.state
            .read()
            .nodes
            .values()
            .filter(|n| now_ms.saturating_sub(n.last_heartbeat_ms) <= DATA_NODE_HEARTBEAT_TIMEOUT_MS)
            .count()
    }

    fn recompute_leases_locked(&self, guard: &mut LakeState, now_ms: i64) {
        for node in guard.nodes.values_mut() {
            let alive =
                now_ms.saturating_sub(node.last_heartbeat_ms) <= DATA_NODE_HEARTBEAT_TIMEOUT_MS;
            node.status = if alive {
                WorkerNodeStatus::Online
            } else {
                WorkerNodeStatus::Offline
            };
        }
        let mut online_ids: Vec<(String, String)> = guard
            .nodes
            .values()
            .filter(|n| n.status == WorkerNodeStatus::Online)
            .map(|n| (n.node_id.clone(), n.region.clone()))
            .collect();
        online_ids.sort_by(|a, b| a.0.cmp(&b.0));

        if online_ids.is_empty() {
            guard.leases.clear();
            for node in guard.nodes.values_mut() {
                node.assigned_exchanges.clear();
            }
            return;
        }

        let tyo_node = online_ids
            .iter()
            .find(|(_, r)| r.contains("ap-northeast-1") || r.contains("tyo"))
            .map(|(id, _)| id.clone());
        let sg_node = online_ids
            .iter()
            .find(|(_, r)| r.contains("ap-southeast-1") || r.contains("sg"))
            .map(|(id, _)| id.clone());
        let fallback_id = online_ids[0].0.clone();

        let mut desired: HashMap<String, Vec<ExchangeId>> = HashMap::new();
        for ex in TYO_AFFINITY_EXCHANGES {
            let owner = tyo_node
                .clone()
                .or_else(|| sg_node.clone())
                .unwrap_or_else(|| fallback_id.clone());
            desired.entry(owner).or_default().push(ex);
        }
        for ex in SG_AFFINITY_EXCHANGES {
            let owner = sg_node
                .clone()
                .or_else(|| tyo_node.clone())
                .unwrap_or_else(|| fallback_id.clone());
            desired.entry(owner).or_default().push(ex);
        }

        // 检查归属集合是否变更；仅在变更时递增全局 `lease_epoch` 防止抖动。
        let old_keys: HashSet<String> = guard.leases.keys().cloned().collect();
        let new_keys: HashSet<String> = desired.keys().cloned().collect();
        let changed = old_keys != new_keys
            || desired.iter().any(|(id, exs)| {
                guard
                    .leases
                    .get(id)
                    .is_none_or(|old| &old.assigned_exchanges != exs)
            });
        let epoch = if changed {
            self.lease_epoch.fetch_add(1, Ordering::AcqRel) + 1
        } else {
            self.lease_epoch.load(Ordering::Acquire)
        };

        let mut next_leases = HashMap::with_capacity(desired.len());
        for (id, exs) in desired {
            next_leases.insert(
                id.clone(),
                IngestionShardLease {
                    node_id: id,
                    lease_epoch: epoch,
                    assigned_exchanges: exs,
                    lease_ttl_ms: DATA_NODE_LEASE_TTL_MS,
                    issued_at_ms: now_ms,
                },
            );
        }
        guard.leases = next_leases;
        for node in guard.nodes.values_mut() {
            if let Some(lease) = guard.leases.get(&node.node_id) {
                node.lease_epoch = lease.lease_epoch;
                node.assigned_exchanges = lease.assigned_exchanges.clone();
            } else {
                node.assigned_exchanges.clear();
            }
        }
    }
}
