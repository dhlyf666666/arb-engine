//! 延迟亲和力（RTT-Affinity）策略调度编排、租约世代递增分配、按节点最小权限裁剪凭证同步与故障演练引擎。

use super::*;

/// 单腿方向型量化实盘策略（状态保存在本地 `redb` 三屏障表）的故障转移宽限窗（90 秒），
/// 避免跨洋心跳短时抖动（5~15s）触发策略漂移至另一节点引发双节点持仓割裂。
const STATEFUL_DIRECTIONAL_FAILOVER_GRACE_MS: i64 = 90_000;

/// 下发给工作节点的子账户余额、交易所现货余额与独立费率覆盖水合三元组。
type WorkerHydrationBundle = (
    Vec<HydratedAccountBalance>,
    BTreeMap<ExchangeId, BTreeMap<String, Decimal>>,
    Vec<AccountFeeOverride>,
);

impl ClusterFleetCoordinator {
    pub fn determine_primary_affinity(archetype: StrategyArchetype) -> ExchangeId {
        match archetype {
            StrategyArchetype::AutoGraphTriangular | StrategyArchetype::StablecoinBridgeFx => {
                ExchangeId::Binance
            }
            StrategyArchetype::DerivativesFundingLifecycle
            | StrategyArchetype::CrossPerpFundingArb => ExchangeId::Okx,
            StrategyArchetype::DislocationWickSniper | StrategyArchetype::SpatialMakerTaker => {
                ExchangeId::Bybit
            }
            StrategyArchetype::SpatialTakerTaker
            | StrategyArchetype::PerpSpatialTaker
            | StrategyArchetype::PerpBasisMeanReversion
            | StrategyArchetype::LeadLagMakerBasisMr
            | StrategyArchetype::VipVolumeRebalanceAssist
            | StrategyArchetype::QuantCrossSectionalMomentum
            | StrategyArchetype::QuantMicroObiReversal
            | StrategyArchetype::QuantVolatilityBreakout
            | StrategyArchetype::QuantFundingSnapback
            | StrategyArchetype::QuantOfiLeadLag
            | StrategyArchetype::QuantAdaptiveGrid
            | StrategyArchetype::QuantPairMeanReversion
            | StrategyArchetype::QuantBollingerLimitFade
            | StrategyArchetype::QuantAsMarketMaker
            | StrategyArchetype::QuantMtfTrendTrailing
            | StrategyArchetype::QuantOiFundingSqueeze
            | StrategyArchetype::QuantCvdAbsorptionDivergence
            | StrategyArchetype::QuantSelfEvolvingMl => ExchangeId::Binance,
            StrategyArchetype::QuantOnchainLiquidationCascade => ExchangeId::Hyperliquid,
        }
    }

    pub fn determine_primary_affinity_for_instance(
        archetype: StrategyArchetype,
        allowed_exchanges: &[ExchangeId],
    ) -> ExchangeId {
        let default_ex = Self::determine_primary_affinity(archetype);
        if !allowed_exchanges.is_empty() && !allowed_exchanges.contains(&default_ex) {
            allowed_exchanges[0]
        } else {
            default_ex
        }
    }

    pub(super) fn archetype_key(arch: StrategyArchetype) -> String {
        serde_json::to_value(arch)
            .ok()
            .and_then(|v| v.as_str().map(String::from))
            .unwrap_or_else(|| format!("{:?}", arch).to_lowercase())
    }

    pub(super) fn record_failover_event(&self, ev: FailoverAuditEvent) {
        let mut guard = self.failover_events.write();
        if guard.len() >= 50 {
            guard.pop_back();
        }
        guard.push_front(ev);
    }

    /// 查询指定策略实例当前在集群调度表中的权威归属工作节点 ID。
    pub fn assigned_node_id(&self, instance_id: &str) -> Option<String> {
        self.assignments
            .read()
            .get(instance_id)
            .and_then(|l| l.assigned_node_id.clone())
    }

    /// 计算 `LatencyAffinity` 调度策略下单个在线工作节点对目标亲和交易所的综合负载延迟得分（越低越优）。
    pub(super) fn latency_affinity_node_score(
        node: &WorkerNodeInfo,
        affinity_ex: ExchangeId,
        assigned_count: usize,
    ) -> i64 {
        let rtt = node
            .venue_latencies
            .iter()
            .find(|p| p.exchange == affinity_ex)
            .map(|p| p.rtt_ms as i64)
            .unwrap_or(50);
        let cpu = node
            .cpu_usage_pct
            .round()
            .to_string()
            .parse::<i64>()
            .unwrap_or(10);
        rtt * 12 + (assigned_count as i64) * 18 + cpu
    }

    /// 从预拍摄的节点快照表按调度策略、实测延迟与负载选出最优在线工作节点（无锁纯计算）。
    pub(super) fn pick_best_online_node_from_map(
        &self,
        nodes_map: &HashMap<String, WorkerNodeInfo>,
        policy: PlacementPolicy,
        pinned: Option<&str>,
        affinity_ex: ExchangeId,
        load_counts: &HashMap<String, usize>,
    ) -> Option<String> {
        let online_nodes: Vec<&WorkerNodeInfo> = nodes_map
            .values()
            .filter(|n| n.status == WorkerNodeStatus::Online)
            .collect();

        if online_nodes.is_empty() {
            return None;
        }

        if policy == PlacementPolicy::ManualPin {
            if let Some(pin_id) = pinned {
                if online_nodes.iter().any(|n| n.node_id == pin_id) {
                    return Some(pin_id.to_string());
                }
                if !self.auto_failover_enabled.load(Ordering::Relaxed) {
                    return None;
                }
            }
        }

        match policy {
            PlacementPolicy::LeastLoaded => online_nodes
                .into_iter()
                .min_by_key(|n| {
                    let assigned = *load_counts.get(&n.node_id).unwrap_or(&0) as i64;
                    let cpu = n
                        .cpu_usage_pct
                        .round()
                        .to_string()
                        .parse::<i64>()
                        .unwrap_or(10);
                    assigned * 35 + cpu
                })
                .map(|n| n.node_id.clone()),
            PlacementPolicy::LatencyAffinity | PlacementPolicy::ManualPin => online_nodes
                .into_iter()
                .min_by_key(|n| {
                    let assigned = *load_counts.get(&n.node_id).unwrap_or(&0);
                    Self::latency_affinity_node_score(n, affinity_ex, assigned)
                })
                .map(|n| n.node_id.clone()),
        }
    }

    /// 清理已确认源节点彻底离线（`Offline` 且其本机单调租约 TTL + 500ms 偏斜已归零）或源节点已排空（`Drained`/注销）的挂起迁移锁：
    /// 关键防脑裂铁律：只要源节点 `from_node_id` 仍处于 `Online / Draining` 且未确认 `ack.success == true`，
    /// 即使超过 `fence_deadline_ms` 也严禁删除 `PendingLeaseHandoff` 盲目放行 `to_node_id` 双主并发！
    pub(super) fn prune_expired_handoffs(&self, now_ms: i64) -> bool {
        let before = self.pending_handoffs.len();
        self.pending_handoffs.retain(|_, handoff| {
            match self.nodes.get(&handoff.from_node_id) {
                None => false,
                Some(from_node) => match from_node.status {
                    WorkerNodeStatus::Drained => false,
                    WorkerNodeStatus::Offline => {
                        let safe_offline_unlock_ms = handoff
                            .fence_deadline_ms
                            .max(from_node.lease_expires_at_ms.saturating_add(500));
                        now_ms <= safe_offline_unlock_ms
                    }
                    WorkerNodeStatus::Online | WorkerNodeStatus::Draining => {
                        // 源节点仍在线/排空但未回传 ack.success == true：严禁按超时解锁新节点！
                        true
                    }
                },
            }
        });
        self.pending_handoffs.len() != before
    }

    /// 对超过 `fence_deadline_ms` 仍未收到在线源节点 `ack.success == true` 的挂起迁移，自动将对应实例锁定为「暂停开新单」告警态并安排 2s 退避催收。
    pub(super) fn enforce_handoff_fencing_timeouts(
        &self,
        engine: Option<&ArbitrageEngine>,
        now_ms: i64,
    ) {
        self.prune_expired_handoffs(now_ms);
        let mut timed_out_instances: Vec<(String, String, String)> = Vec::new();
        for mut entry in self.pending_handoffs.iter_mut() {
            let handoff = entry.value_mut();
            if now_ms <= handoff.fence_deadline_ms {
                continue;
            }
            let source_online = self.nodes.get(&handoff.from_node_id).is_some_and(|n| {
                matches!(
                    n.status,
                    WorkerNodeStatus::Online | WorkerNodeStatus::Draining
                )
            });
            if !source_online {
                continue;
            }
            if handoff.retry_dispatched
                && now_ms.saturating_sub(handoff.next_retry_not_before_ms) >= 2_000
            {
                handoff.retry_count = handoff.retry_count.saturating_add(1);
                handoff.command_id = Uuid::new_v4();
                handoff.next_retry_not_before_ms = now_ms;
                handoff.retry_dispatched = false;
            }
            if !handoff.timed_out_quarantined {
                handoff.timed_out_quarantined = true;
                timed_out_instances.push((
                    handoff.instance_id.clone(),
                    handoff.from_node_id.clone(),
                    handoff.to_node_id.clone(),
                ));
            }
        }
        self.flush_due_handoff_retries(now_ms);
        for (inst_id, from_nid, to_nid) in timed_out_instances {
            if let Some(lease) = self.assignments.write().get_mut(&inst_id) {
                lease.pause_new_orders = true;
            }
            if let Some(eng) = engine {
                let _ = eng.rule_engine.set_instance_pause_new_orders_with_cause(
                    &inst_id,
                    true,
                    Some(crate::rules::PauseNewOrdersCause::LeaseHandoffTimeout),
                );
                eng.alert_mgr.emit_deduped(
                    &format!("fencing_handoff_timeout:{inst_id}"),
                    60_000,
                    crate::alerts::AlertSeverity::Critical,
                    "fleet_fencing",
                    format!("Lease Handoff Revocation Timeout ({inst_id})"),
                    format!(
                        "Source worker '{}' remains Online/Draining past fence_deadline_ms without RevokeStrategyLease ACK; keeping target '{}' blocked and pausing new orders on '{}'",
                        from_nid, to_nid, inst_id
                    ),
                );
            }
        }
    }

    /// Reconciles all `StrategyInstance` assignments against currently `Online` worker nodes,
    /// bumping `lease_epoch` on migrations and slicing cluster-wide `NodeRiskQuota` budgets.
    pub fn reconcile_assignments(
        &self,
        instances: &[StrategyInstance],
        risk_cfg: &RiskConfig,
        circuit_breaker_active: bool,
        cb_reason: Option<String>,
        trigger_note: Option<&str>,
    ) -> Vec<FailoverAuditEvent> {
        self.reconcile_assignments_with_registry(
            instances,
            None,
            risk_cfg,
            circuit_breaker_active,
            cb_reason,
            trigger_note,
        )
    }

    pub fn reconcile_assignments_with_registry(
        &self,
        instances: &[StrategyInstance],
        registry: Option<&crate::accounts::AccountRegistry>,
        risk_cfg: &RiskConfig,
        circuit_breaker_active: bool,
        cb_reason: Option<String>,
        trigger_note: Option<&str>,
    ) -> Vec<FailoverAuditEvent> {
        self.reconcile_assignments_inner(
            instances,
            registry,
            risk_cfg,
            circuit_breaker_active,
            cb_reason,
            trigger_note,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn reconcile_assignments_inner(
        &self,
        instances: &[StrategyInstance],
        registry: Option<&crate::accounts::AccountRegistry>,
        risk_cfg: &RiskConfig,
        circuit_breaker_active: bool,
        cb_reason: Option<String>,
        trigger_note: Option<&str>,
        force_reevaluate_id: Option<&str>,
    ) -> Vec<FailoverAuditEvent> {
        let now_ms = Utc::now().timestamp_millis();
        let ttl = self.lease_ttl_ms.load(Ordering::Relaxed);
        let auto_fo = self.auto_failover_enabled.load(Ordering::Relaxed);
        self.prune_expired_handoffs(now_ms);
        let mut generated_events = Vec::new();
        let mut revocation_commands: Vec<(String, WorkerControlCommand)> = Vec::new();
        let mut handoffs_to_remove: Vec<String> = Vec::new();
        let mut handoffs_to_insert: Vec<(String, PendingLeaseHandoff)> = Vec::new();
        let mut recent_leases_to_insert: Vec<((String, String), i64)> = Vec::new();
        let mut assignment_mutated = false;

        let nodes_map: HashMap<String, WorkerNodeInfo> = self
            .nodes
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let online_set: HashSet<String> = nodes_map
            .values()
            .filter(|n| n.status == WorkerNodeStatus::Online)
            .map(|n| n.node_id.clone())
            .collect();

        if self.recent_instance_leases.len() > 512 {
            self.recent_instance_leases
                .retain(|_, ts| now_ms.saturating_sub(*ts) <= 120_000);
        }

        let valid_ids: HashSet<String> = instances.iter().map(|i| i.instance_id.clone()).collect();
        self.pending_handoffs.retain(|k, _| valid_ids.contains(k));

        let mut assign_guard = self.assignments.write();
        assign_guard.retain(|k, _| valid_ids.contains(k));

        let mut load_counts: HashMap<String, usize> = HashMap::new();
        for nid in &online_set {
            load_counts.insert(nid.clone(), 0);
        }
        let mut active_perp_node_bindings: Vec<(String, Vec<String>, Vec<String>, String)> =
            Vec::new();
        for lease in assign_guard.values() {
            if lease.enabled {
                if let Some(ref cur_node) = lease.assigned_node_id {
                    if online_set.contains(cur_node) {
                        *load_counts.entry(cur_node.clone()).or_insert(0) += 1;
                        if matches!(lease.stage_key.as_str(), "canary_live" | "production_live")
                            && !lease.account_ids.is_empty()
                            && !lease.symbols.is_empty()
                        {
                            active_perp_node_bindings.push((
                                lease.instance_id.clone(),
                                lease.account_ids.clone(),
                                lease.symbols.clone(),
                                cur_node.clone(),
                            ));
                        }
                    }
                }
            }
        }

        for inst in instances {
            let allowed_ex = inst.allowed_exchanges(registry);
            let primary_ex = inst.primary_exchange(registry);
            let target_exs = inst.target_exchanges(registry);
            let affinity = match inst.archetype {
                StrategyArchetype::SpatialMakerTaker | StrategyArchetype::DislocationWickSniper
                    if !target_exs.is_empty() =>
                {
                    Self::determine_primary_affinity_for_instance(inst.archetype, &target_exs)
                }
                _ if inst.archetype.is_cross_exchange() && primary_ex.is_some() => {
                    primary_ex.unwrap()
                }
                _ => Self::determine_primary_affinity_for_instance(inst.archetype, &allowed_ex),
            };
            let arch_str = Self::archetype_key(inst.archetype);
            let stage_str = serde_json::to_value(inst.stage)
                .ok()
                .and_then(|v| v.as_str().map(String::from))
                .unwrap_or_else(|| "production_live".to_string());
            let depth_str = serde_json::to_value(inst.depth_tier)
                .ok()
                .and_then(|v| v.as_str().map(String::from))
                .unwrap_or_else(|| "l2_top5".to_string());

            let rem_loss_budget = inst.remaining_loss_budget_usd(Decimal::ZERO);
            let drift_frozen = inst.pause_new_orders_cause
                == Some(crate::rules::PauseNewOrdersCause::ReconciliationDriftFreeze);
            let effective_enabled = inst.enabled
                && !drift_frozen
                && rem_loss_budget.is_none_or(|rem| rem > Decimal::ZERO);

            let entry = assign_guard
                .entry(inst.instance_id.clone())
                .or_insert_with(|| StrategyAssignmentLease {
                    instance_id: inst.instance_id.clone(),
                    strategy_name: inst.name.clone(),
                    archetype_key: arch_str.clone(),
                    stage_key: stage_str.clone(),
                    assigned_node_id: None,
                    pinned_node_id: None,
                    placement_policy: PlacementPolicy::LatencyAffinity,
                    primary_venue_affinity: affinity,
                    lease_epoch: self.next_monotonic_epoch(),
                    lease_expires_at_ms: now_ms + ttl,
                    lease_ttl_remaining_ms: ttl.max(0) as u64,
                    symbols: inst.symbols.clone(),
                    account_ids: inst.account_ids.clone(),
                    primary_exchange: primary_ex,
                    target_exchanges: target_exs.clone(),
                    allowed_exchanges: allowed_ex.clone(),
                    depth_tier_key: depth_str.clone(),
                    min_net_spread_bps: inst.min_net_spread_bps,
                    order_notional_usd: inst.order_notional_usd,
                    allocated_capital_usd: inst.allocated_capital_usd,
                    enabled: effective_enabled,
                    max_loss_usd: inst.max_loss_usd,
                    remaining_loss_budget_usd: rem_loss_budget,
                    target_leverage: inst.effective_target_leverage(),
                    pause_new_orders: inst.pause_new_orders,
                    approved_model_hash: inst.approved_model_hash.clone(),
                    approved_cost_model_version: inst.approved_cost_model_version.clone(),
                    kline_live_seal: inst.kline_live_seal.clone(),
                    claimed_accounts: std::collections::BTreeMap::new(),
                    symbol_routing_rules: Vec::new(),
                });

            let was_enabled = entry.enabled;
            let was_paused_new = entry.pause_new_orders;
            entry.strategy_name = inst.name.clone();
            entry.approved_model_hash = inst.approved_model_hash.clone();
            entry.approved_cost_model_version = inst.approved_cost_model_version.clone();
            entry.kline_live_seal = inst.kline_live_seal.clone();
            entry.archetype_key = arch_str;
            entry.stage_key = stage_str;
            entry.primary_venue_affinity = affinity;
            entry.symbols = inst.symbols.clone();
            entry.account_ids = inst.account_ids.clone();
            entry.primary_exchange = primary_ex;
            entry.target_exchanges = target_exs;
            entry.allowed_exchanges = allowed_ex;
            entry.depth_tier_key = depth_str;
            entry.min_net_spread_bps = inst.min_net_spread_bps;
            entry.order_notional_usd = inst.order_notional_usd;
            entry.allocated_capital_usd = inst.allocated_capital_usd;
            entry.enabled = effective_enabled;
            entry.max_loss_usd = inst.max_loss_usd;
            entry.remaining_loss_budget_usd = rem_loss_budget;
            entry.target_leverage = inst.effective_target_leverage();
            entry.pause_new_orders = inst.pause_new_orders;
            if was_enabled != entry.enabled || was_paused_new != entry.pause_new_orders {
                assignment_mutated = true;
            }

            if !effective_enabled || online_set.is_empty() {
                if was_enabled && !effective_enabled {
                    if let Some(ref old_id) = entry.assigned_node_id {
                        let old_alive = nodes_map.get(old_id).is_some_and(|n| {
                            matches!(
                                n.status,
                                WorkerNodeStatus::Online | WorkerNodeStatus::Draining
                            )
                        });
                        if old_alive {
                            revocation_commands.push((
                                old_id.clone(),
                                WorkerControlCommand::RevokeStrategyLease {
                                    command_id: Uuid::new_v4(),
                                    instance_id: entry.instance_id.clone(),
                                    revoked_lease_epoch: entry.lease_epoch,
                                    cancel_resting_orders: true,
                                    reason: trigger_note
                                        .unwrap_or("Strategy disabled on Control-Plane")
                                        .to_string(),
                                },
                            ));
                        }
                    }
                }
                if online_set.is_empty() || drift_frozen {
                    entry.assigned_node_id = None;
                }
                entry.lease_ttl_remaining_ms = (entry.lease_expires_at_ms - now_ms).max(0) as u64;
                continue;
            }

            let prev_node = entry.assigned_node_id.clone();
            let forced = force_reevaluate_id == Some(inst.instance_id.as_str());
            let is_stateful_directional_live = matches!(
                inst.stage,
                crate::rules::InstanceLifecycleStage::ProductionLive
                    | crate::rules::InstanceLifecycleStage::CanaryLive
            ) && (inst.archetype.is_intentional_unhedged_perp_strategy()
                || inst.kline_live_seal.is_some());
            // 全量带仓策略（涵盖全部双腿对冲策略与单腿方向策略）在仓节点粘性：
            // 取控制面活跃敞口仓位与 Worker 心跳实时上报 `active_exposure_instance_ids` / `in_flight_legs > 0` 的并集锁定节点粘性！
            let worker_reported_sticky = prev_node
                .as_deref()
                .and_then(|nid| nodes_map.get(nid))
                .is_some_and(|n| {
                    n.in_flight_legs > 0
                        || n.active_exposure_instance_ids
                            .iter()
                            .any(|id| id == &inst.instance_id)
                });
            let has_active_position_or_inflight = self
                .is_instance_in_position_sticky(&inst.instance_id)
                || worker_reported_sticky
                || (is_stateful_directional_live && inst.trades_count > 0);
            let needs_reassignment = forced
                || match &prev_node {
                    Some(nid) => {
                        if !online_set.contains(nid) {
                            let node_opt = nodes_map.get(nid);
                            if node_opt.is_some_and(|n| n.status == WorkerNodeStatus::Draining) {
                                true
                            } else if !auto_fo {
                                false
                            } else if is_stateful_directional_live || has_active_position_or_inflight {
                                node_opt.is_none_or(|n| {
                                    now_ms.saturating_sub(n.last_heartbeat_ms)
                                        >= STATEFUL_DIRECTIONAL_FAILOVER_GRACE_MS
                                })
                            } else {
                                true
                            }
                        } else if entry.placement_policy == PlacementPolicy::ManualPin {
                            entry
                                .pinned_node_id
                                .as_deref()
                                .is_some_and(|p| p != nid && online_set.contains(p))
                        } else if has_active_position_or_inflight
                            || nodes_map
                                .get(nid)
                                .is_some_and(|n| n.outbox_buffered > 0)
                        {
                            false
                        } else if is_stateful_directional_live
                            && entry.placement_policy == PlacementPolicy::LatencyAffinity
                        {
                            // 零成交冷启动策略仅在延迟差 >40ms 且目标节点综合得分显著优于当前节点（滞回余量 120）时迁移，防止双核 CPU 抖动导致来回漂移
                            let cur_node_opt = nodes_map.get(nid);
                            let cur_rtt = cur_node_opt
                                .and_then(|n| {
                                    n.venue_latencies
                                        .iter()
                                        .find(|p| p.exchange == affinity)
                                        .map(|p| p.rtt_ms)
                                })
                                .unwrap_or(50);
                            let min_online_rtt = nodes_map
                                .values()
                                .filter(|n| n.status == WorkerNodeStatus::Online)
                                .filter_map(|n| {
                                    n.venue_latencies
                                        .iter()
                                        .find(|p| p.exchange == affinity)
                                        .map(|p| p.rtt_ms)
                                })
                                .min()
                                .unwrap_or(cur_rtt);
                            let cur_score = cur_node_opt
                                .map(|n| {
                                    let assigned = load_counts
                                        .get(nid)
                                        .copied()
                                        .unwrap_or(1)
                                        .saturating_sub(1);
                                    Self::latency_affinity_node_score(n, affinity, assigned)
                                })
                                .unwrap_or(i64::MAX / 2);
                            let best_other_score = nodes_map
                                .values()
                                .filter(|n| n.status == WorkerNodeStatus::Online && n.node_id != *nid)
                                .map(|n| {
                                    let assigned = load_counts.get(&n.node_id).copied().unwrap_or(0);
                                    Self::latency_affinity_node_score(n, affinity, assigned)
                                })
                                .min()
                                .unwrap_or(i64::MAX / 2);
                            cur_rtt > min_online_rtt.saturating_add(40)
                                && best_other_score.saturating_add(120) < cur_score
                        } else if is_stateful_directional_live {
                            false
                        } else if entry.placement_policy == PlacementPolicy::LatencyAffinity {
                            // 稳态跨洋节点防抖滞回（15ms / 120 综合分），过滤微小 RTT 抖动同时保留显著延迟优势节点自动收敛。
                            let cur_node_opt = nodes_map.get(nid);
                            let cur_rtt = cur_node_opt
                                .and_then(|n| {
                                    n.venue_latencies
                                        .iter()
                                        .find(|p| p.exchange == affinity)
                                        .map(|p| p.rtt_ms)
                                })
                                .unwrap_or(50);
                            let min_online_rtt = nodes_map
                                .values()
                                .filter(|n| n.status == WorkerNodeStatus::Online)
                                .filter_map(|n| {
                                    n.venue_latencies
                                        .iter()
                                        .find(|p| p.exchange == affinity)
                                        .map(|p| p.rtt_ms)
                                })
                                .min()
                                .unwrap_or(cur_rtt);
                            let cur_score = cur_node_opt
                                .map(|n| {
                                    let assigned = load_counts
                                        .get(nid)
                                        .copied()
                                        .unwrap_or(1)
                                        .saturating_sub(1);
                                    Self::latency_affinity_node_score(n, affinity, assigned)
                                })
                                .unwrap_or(i64::MAX / 2);
                            let best_other_score = nodes_map
                                .values()
                                .filter(|n| n.status == WorkerNodeStatus::Online && n.node_id != *nid)
                                .map(|n| {
                                    let assigned = load_counts.get(&n.node_id).copied().unwrap_or(0);
                                    Self::latency_affinity_node_score(n, affinity, assigned)
                                })
                                .min()
                                .unwrap_or(i64::MAX / 2);
                            cur_rtt > min_online_rtt.saturating_add(15)
                                && best_other_score.saturating_add(120) < cur_score
                        } else {
                            false
                        }
                    }
                    None => true,
                };

            if needs_reassignment {
                if let Some(ref old_id) = prev_node {
                    if let Some(c) = load_counts.get_mut(old_id) {
                        *c = c.saturating_sub(1);
                    }
                }
                // 多节点集群下，共享同一显式永续 `(account_id, symbol)` 的活跃实盘策略优先亲和至同一在线工作节点，确保运行期动态持仓互斥锁在同一进程内生效。
                let shared_perp_peer_node = if entry.placement_policy != PlacementPolicy::ManualPin
                    && inst.archetype.uses_perp()
                    && matches!(
                        inst.stage,
                        crate::rules::InstanceLifecycleStage::CanaryLive
                            | crate::rules::InstanceLifecycleStage::ProductionLive
                    )
                    && !inst.account_ids.is_empty()
                    && !inst.symbols.is_empty()
                {
                    active_perp_node_bindings
                        .iter()
                        .find(|(other_id, other_accs, other_syms, _)| {
                            other_id != &entry.instance_id
                                && other_accs.iter().any(|aid| inst.account_ids.contains(aid))
                                && other_syms.iter().any(|sym| {
                                    inst.symbols
                                        .iter()
                                        .any(|s| s.eq_ignore_ascii_case(sym))
                                })
                        })
                        .map(|(_, _, _, nid)| nid.clone())
                } else {
                    None
                };
                let chosen = shared_perp_peer_node.or_else(|| {
                    self.pick_best_online_node_from_map(
                        &nodes_map,
                        entry.placement_policy,
                        entry.pinned_node_id.as_deref(),
                        affinity,
                        &load_counts,
                    )
                });
                if let Some(ref new_id) = chosen {
                    if inst.archetype.uses_perp()
                        && matches!(
                            inst.stage,
                            crate::rules::InstanceLifecycleStage::CanaryLive
                                | crate::rules::InstanceLifecycleStage::ProductionLive
                        )
                        && !inst.account_ids.is_empty()
                        && !inst.symbols.is_empty()
                    {
                        active_perp_node_bindings.retain(|(id, _, _, _)| id != &entry.instance_id);
                        active_perp_node_bindings.push((
                            entry.instance_id.clone(),
                            inst.account_ids.clone(),
                            inst.symbols.clone(),
                            new_id.clone(),
                        ));
                    }
                }
                if chosen != prev_node {
                    assignment_mutated = true;
                    let old_lease_epoch = entry.lease_epoch;
                    let old_lease_expires = entry.lease_expires_at_ms;
                    if let Some(ref new_id) = chosen {
                        *load_counts.entry(new_id.clone()).or_insert(0) += 1;
                        entry.lease_epoch = self.next_monotonic_epoch();
                        entry.lease_expires_at_ms = now_ms + ttl;
                        entry.lease_ttl_remaining_ms = ttl.max(0) as u64;

                        if let Some(old_id) = prev_node {
                            let is_live_stage = matches!(
                                inst.stage,
                                crate::rules::InstanceLifecycleStage::CanaryLive
                                    | crate::rules::InstanceLifecycleStage::ProductionLive
                            );
                            Self::collect_two_phase_handoff(
                                &nodes_map,
                                &entry.instance_id,
                                &old_id,
                                new_id,
                                old_lease_epoch,
                                old_lease_expires,
                                now_ms,
                                is_live_stage,
                                trigger_note,
                                &mut handoffs_to_remove,
                                &mut handoffs_to_insert,
                                &mut revocation_commands,
                            );
                            let ev = FailoverAuditEvent {
                                event_id: Uuid::new_v4(),
                                timestamp_ms: now_ms,
                                instance_id: entry.instance_id.clone(),
                                strategy_name: entry.strategy_name.clone(),
                                from_node_id: old_id,
                                to_node_id: new_id.clone(),
                                new_lease_epoch: entry.lease_epoch,
                                trigger_reason: trigger_note
                                    .unwrap_or("Automated affinity/failover lease migration")
                                    .to_string(),
                            };
                            generated_events.push(ev);
                        }
                    }
                    entry.assigned_node_id = chosen;
                } else {
                    if let Some(ref cur_id) = prev_node {
                        if online_set.contains(cur_id) {
                            *load_counts.entry(cur_id.clone()).or_insert(0) += 1;
                        }
                    }
                    entry.lease_expires_at_ms = now_ms + ttl;
                    entry.lease_ttl_remaining_ms = ttl.max(0) as u64;
                }
            } else {
                entry.lease_expires_at_ms = now_ms + ttl;
                entry.lease_ttl_remaining_ms = ttl.max(0) as u64;
            }
            if let Some(ref cur_node) = entry.assigned_node_id {
                recent_leases_to_insert.push(((cur_node.clone(), entry.instance_id.clone()), now_ms));
            }
        }

        let mut per_node_insts: HashMap<String, Vec<String>> = HashMap::new();
        for lease in assign_guard.values() {
            if lease.enabled {
                if let Some(ref nid) = lease.assigned_node_id {
                    per_node_insts
                        .entry(nid.clone())
                        .or_default()
                        .push(lease.instance_id.clone());
                }
            }
        }
        drop(assign_guard);

        for inst_id in handoffs_to_remove {
            self.pending_handoffs.remove(&inst_id);
        }
        for (inst_id, handoff) in handoffs_to_insert {
            self.pending_handoffs.insert(inst_id, handoff);
        }
        for (key, ts) in recent_leases_to_insert {
            self.recent_instance_leases.insert(key, ts);
        }
        for ev in &generated_events {
            self.record_failover_event(ev.clone());
        }

        let online_count_dec = Decimal::from(online_set.len().max(1) as u64);
        let sliced_exposure = (risk_cfg.max_total_exposure_usd / online_count_dec).round_dp(2);
        let sliced_drawdown = (risk_cfg.max_daily_drawdown_usd / online_count_dec).round_dp(2);

        for mut node_ref in self.nodes.iter_mut() {
            let mut my_insts = per_node_insts
                .remove(node_ref.node_id.as_str())
                .unwrap_or_default();
            my_insts.sort();
            node_ref.assigned_instance_ids = my_insts;
            node_ref.risk_quota = NodeRiskQuota {
                max_order_notional_usd: risk_cfg.max_order_notional_usd,
                allocated_exposure_quota_usd: sliced_exposure,
                allocated_drawdown_budget_usd: sliced_drawdown,
                global_trading_paused: self.cluster_paused.load(Ordering::Relaxed),
                global_kill_switch: circuit_breaker_active,
                global_kill_reason: cb_reason.clone(),
            };
            if node_ref.status == WorkerNodeStatus::Draining
                && node_ref.assigned_instance_ids.is_empty()
            {
                node_ref.status = WorkerNodeStatus::Drained;
            }
        }

        for (target_node, cmd) in revocation_commands {
            self.enqueue_worker_command(&target_node, cmd);
        }
        if assignment_mutated {
            self.notify_control_change();
        }

        generated_events
    }

    #[allow(clippy::too_many_arguments)]
    fn collect_two_phase_handoff(
        nodes_map: &HashMap<String, WorkerNodeInfo>,
        instance_id: &str,
        old_id: &str,
        new_id: &str,
        old_lease_epoch: u64,
        old_lease_expires: i64,
        now_ms: i64,
        is_live_stage: bool,
        trigger_note: Option<&str>,
        handoffs_to_remove: &mut Vec<String>,
        handoffs_to_insert: &mut Vec<(String, PendingLeaseHandoff)>,
        revocation_commands: &mut Vec<(String, WorkerControlCommand)>,
    ) {
        if !is_live_stage {
            // 观察/模拟盘不发真实挂单：跳过阻塞式两阶段围栏，仅下发非阻塞清理指令释放旧节点租约。
            handoffs_to_remove.push(instance_id.to_string());
            if nodes_map.get(old_id).is_some_and(|n| {
                matches!(n.status, WorkerNodeStatus::Online | WorkerNodeStatus::Draining)
            }) {
                revocation_commands.push((
                    old_id.to_string(),
                    WorkerControlCommand::RevokeStrategyLease {
                        command_id: Uuid::new_v4(),
                        instance_id: instance_id.to_string(),
                        revoked_lease_epoch: old_lease_epoch,
                        cancel_resting_orders: false,
                        reason: trigger_note
                            .unwrap_or("Non-blocking shadow_paper lease migration")
                            .to_string(),
                    },
                ));
            }
            return;
        }
        let old_node_state = nodes_map
            .get(old_id)
            .map(|n| (n.status, n.lease_expires_at_ms));
        let (requires_two_phase, effective_old_exp) = match old_node_state {
            Some((WorkerNodeStatus::Offline, exp_ms)) => {
                (now_ms <= exp_ms.saturating_add(500), exp_ms)
            }
            Some((WorkerNodeStatus::Drained, _)) => (false, 0),
            Some((WorkerNodeStatus::Online | WorkerNodeStatus::Draining, exp_ms)) => {
                let max_exp = old_lease_expires.max(exp_ms).max(now_ms);
                (true, max_exp)
            }
            None => (false, 0),
        };
        if !requires_two_phase {
            handoffs_to_remove.push(instance_id.to_string());
            return;
        }
        let fence_deadline_ms = effective_old_exp
            .max(now_ms.saturating_add(8_000))
            .saturating_add(500);
        let cmd_id = Uuid::new_v4();
        let reason_str = trigger_note
            .unwrap_or("Two-phase strategy lease migration")
            .to_string();
        handoffs_to_insert.push((
            instance_id.to_string(),
            PendingLeaseHandoff {
                instance_id: instance_id.to_string(),
                from_node_id: old_id.to_string(),
                to_node_id: new_id.to_string(),
                revoked_lease_epoch: old_lease_epoch,
                command_id: cmd_id,
                fence_deadline_ms,
                retry_count: 0,
                next_retry_not_before_ms: now_ms,
                retry_dispatched: true,
                timed_out_quarantined: false,
            },
        ));
        revocation_commands.push((
            old_id.to_string(),
            WorkerControlCommand::RevokeStrategyLease {
                command_id: cmd_id,
                instance_id: instance_id.to_string(),
                revoked_lease_epoch: old_lease_epoch,
                cancel_resting_orders: true,
                reason: reason_str,
            },
        ));
    }

    pub(super) fn resolve_exchange_creds(
        &self,
        ex: ExchangeId,
        engine: &ArbitrageEngine,
    ) -> (Option<String>, Option<String>, Option<String>) {
        let is_live = engine.config_mgr.get().execution_mode == ExecutionMode::Live;
        // 1. Prefer AES-256-GCM AccountRegistry primary enabled subaccount passing credential verification
        if let Some(acc) = engine
            .account_registry
            .primary_for_exchange(ex)
            .filter(|a| {
                a.enabled
                    && (!is_live || a.is_admitted_for_execution())
                    && a.has_api_credentials()
            })
        {
            if let Ok((k, s, p)) = engine.account_registry.decrypt_credentials(&acc.account_id) {
                let clean = |v: String| {
                    let t = v.trim().to_string();
                    if t.is_empty() {
                        None
                    } else {
                        Some(t)
                    }
                };
                return (clean(k), clean(s), clean(p));
            }
        }
        if is_live
            && engine
                .account_registry
                .list()
                .iter()
                .any(|a| {
                    a.exchange == ex
                        && a.enabled
                        && !a.is_admitted_for_execution()
                })
        {
            return (None, None, None);
        }

        // 2. Fallback to runtime CredentialVault
        let v = engine.credential_vault.get();
        match ex {
            ExchangeId::Binance => (v.binance_key, v.binance_secret, None),
            ExchangeId::Okx => (v.okx_key, v.okx_secret, v.okx_passphrase),
            ExchangeId::Bybit => (v.bybit_key, v.bybit_secret, None),
            ExchangeId::Astralx => (v.astralx_key, v.astralx_secret, None),
            ExchangeId::Hotcoin => (v.hotcoin_key, v.hotcoin_secret, None),
            ExchangeId::Hyperliquid => (v.hyperliquid_key, v.hyperliquid_secret, None),
        }
    }

    /// 判断指定工作节点是否已编译支持给定的扩展交易所（基础三所默认全版本兼容，扩展所按节点上报的 RTT 探测列表识别）。
    pub(super) fn worker_supports_exchange(node: &WorkerNodeInfo, ex: ExchangeId) -> bool {
        match ex {
            ExchangeId::Binance | ExchangeId::Okx | ExchangeId::Bybit => true,
            ExchangeId::Astralx | ExchangeId::Hotcoin | ExchangeId::Hyperliquid => {
                node.venue_latencies.iter().any(|p| p.exchange == ex)
            }
        }
    }

    /// 按目标工作节点的交易所枚举兼容能力裁剪下发租约中的交易所字段，保障滚动升级期间旧版 `arb-worker` 反序列化零报错。
    pub(super) fn sanitize_lease_for_worker(
        mut lease: StrategyAssignmentLease,
        node: &WorkerNodeInfo,
    ) -> StrategyAssignmentLease {
        lease
            .allowed_exchanges
            .retain(|ex| Self::worker_supports_exchange(node, *ex));
        lease
            .target_exchanges
            .retain(|ex| Self::worker_supports_exchange(node, *ex));
        for rule in &mut lease.symbol_routing_rules {
            rule.allowed_exchanges
                .retain(|ex| Self::worker_supports_exchange(node, *ex));
        }
        if let Some(pex) = lease.primary_exchange {
            if !Self::worker_supports_exchange(node, pex) {
                lease.primary_exchange = lease.allowed_exchanges.first().copied();
            }
        }
        if !Self::worker_supports_exchange(node, lease.primary_venue_affinity) {
            lease.primary_venue_affinity = lease
                .allowed_exchanges
                .first()
                .copied()
                .unwrap_or(ExchangeId::Binance);
        }
        lease
    }

    pub(super) fn build_sync_response(
        &self,
        node_id: &str,
        engine: &ArbitrageEngine,
    ) -> Result<WorkerCommandSyncResponse> {
        use rust_decimal_macros::dec;

        let now_ms = Utc::now().timestamp_millis();
        self.enforce_handoff_fencing_timeouts(Some(engine), now_ms);

        let mut node = self
            .nodes
            .get(node_id)
            .ok_or_else(|| anyhow!("Worker node '{}' is not registered", node_id))?
            .clone();
        let ceiling = engine.risk_engine.master_ceiling();
        node.risk_quota.global_trading_paused = self.cluster_paused.load(Ordering::Relaxed);
        if ceiling.ceiling_max_order_usd > Decimal::ZERO {
            node.risk_quota.max_order_notional_usd = node
                .risk_quota
                .max_order_notional_usd
                .min(ceiling.ceiling_max_order_usd);
        }
        if ceiling.ceiling_max_exposure_usd > Decimal::ZERO {
            node.risk_quota.allocated_exposure_quota_usd = node
                .risk_quota
                .allocated_exposure_quota_usd
                .min(ceiling.ceiling_max_exposure_usd);
        }
        if ceiling.ceiling_max_daily_drawdown_usd > Decimal::ZERO {
            node.risk_quota.allocated_drawdown_budget_usd = node
                .risk_quota
                .allocated_drawdown_budget_usd
                .min(ceiling.ceiling_max_daily_drawdown_usd);
        }

        let mut assigned_leases: Vec<StrategyAssignmentLease> = self
            .assignments
            .read()
            .values()
            .filter(|l| l.enabled && l.assigned_node_id.as_deref() == Some(node_id))
            .filter(|l| {
                // 只要 PendingLeaseHandoff 尚未由源节点 ACK 解锁或确认源节点 Offline 过 TTL，无论是否超过 fence_deadline_ms 均严禁向 to_node_id 激活租约！
                !self
                    .pending_handoffs
                    .get(&l.instance_id)
                    .is_some_and(|h| h.to_node_id == node_id)
            })
            .filter_map(|l| {
                let mut filtered = engine
                    .rule_engine
                    .filter_lease_by_rules(l, &engine.account_registry)?;
                if !self.pending_handoffs.contains_key(&filtered.instance_id)
                    && engine
                        .rule_engine
                        .get_instance(&filtered.instance_id)
                        .is_some_and(|inst| {
                            inst.pause_new_orders
                                && inst.pause_new_orders_cause
                                    == Some(crate::rules::PauseNewOrdersCause::LeaseHandoffTimeout)
                        })
                {
                    let _ = engine.rule_engine.set_instance_pause_new_orders_with_cause(
                        &filtered.instance_id,
                        false,
                        None,
                    );
                    filtered.pause_new_orders = false;
                }
                Some(filtered)
            })
            .map(|mut l| {
                l.lease_ttl_remaining_ms = (l.lease_expires_at_ms - now_ms).max(0) as u64;
                if l.stage_key == "canary_live" {
                    l.order_notional_usd = if l.order_notional_usd > Decimal::ZERO {
                        l.order_notional_usd.min(dec!(250))
                    } else {
                        dec!(250)
                    };
                }
                if ceiling.ceiling_max_order_usd > Decimal::ZERO
                    && (l.order_notional_usd <= Decimal::ZERO
                        || l.order_notional_usd > ceiling.ceiling_max_order_usd)
                {
                    l.order_notional_usd = ceiling.ceiling_max_order_usd;
                }
                if ceiling.ceiling_max_exposure_usd > Decimal::ZERO
                    && l.allocated_capital_usd > ceiling.ceiling_max_exposure_usd
                {
                    l.allocated_capital_usd = ceiling.ceiling_max_exposure_usd;
                }
                Self::sanitize_lease_for_worker(l, &node)
            })
            .collect();
        assigned_leases.sort_by(|a, b| a.instance_id.cmp(&b.instance_id));

        // 将暂存的按策略平仓指令派发给当前已获配该策略租约的工作节点
        {
            let active_inst_set: HashSet<&str> = assigned_leases
                .iter()
                .map(|l| l.instance_id.as_str())
                .collect();
            if !active_inst_set.is_empty() && !self.deferred_strategy_commands.read().is_empty() {
                let mut deferred = self.deferred_strategy_commands.write();
                let mut claimed_cmds = Vec::new();
                deferred.retain(|(inst_id, cmd)| {
                    if active_inst_set.contains(inst_id.as_str()) {
                        claimed_cmds.push(cmd.clone());
                        false
                    } else {
                        true
                    }
                });
                drop(deferred);
                if !claimed_cmds.is_empty() {
                    let mut entry = self
                        .pending_commands
                        .entry(node_id.to_string())
                        .or_default();
                    for cmd in claimed_cmds {
                        let cmd_id = Self::control_command_id(&cmd);
                        if !entry.iter().any(|c| Self::control_command_id(c) == cmd_id) {
                            entry.push(cmd);
                        }
                    }
                }
            }
        }

        let control_commands = self
            .pending_commands
            .get(node_id)
            .map(|e| e.value().clone())
            .unwrap_or_default();
        let pending_sim_scenarios = self
            .pending_scenarios
            .remove(node_id)
            .map(|(_, v)| v)
            .unwrap_or_default();

        let cfg = engine.config_mgr.get();
        let rk_snap = engine.risk_engine.status_snapshot();
        let mut isolated_venues: Vec<ExchangeId> = rk_snap
            .isolated_venues
            .into_iter()
            .filter(|ex| Self::worker_supports_exchange(&node, *ex))
            .collect();
        isolated_venues.sort_by_key(|ex| ex.as_str());
        let drain_requested = matches!(
            node.status,
            WorkerNodeStatus::Draining | WorkerNodeStatus::Drained
        );

        // 关键顺序不变量：必须先执行 `verified_perp_bundle` 与账户池独占抢占裁决，再调用 `collect_worker_leased_exchanges` 与 `resolve_scoped_creds`！
        // 彻底封死纯现货池耗尽时默认池策略提前将主账户 API Key/Secret 注入顶层 `runtime_config` 及 `pause_new_orders` 未校验 `fallback_ids` 两条泄漏路径！
        let perp_bundle = if cfg.execution_mode == ExecutionMode::Live && !drain_requested {
            let checks_legs = node.tags.iter().any(|tag| tag == "perp-leverage-v1");
            self.verified_perp_bundle(engine, &mut assigned_leases, checks_legs)
        } else {
            for lease in &mut assigned_leases {
                if let Some(inst) = engine.rule_engine.get_instance(&lease.instance_id) {
                    lease.target_leverage = inst.effective_target_leverage();
                    lease.pause_new_orders = inst.pause_new_orders;
                }
            }
            leverage::VerifiedPerpBundle::default()
        };

        let (leased_feed_exchanges, leased_live_exchanges, shared_pool_live_exchanges) =
            Self::collect_worker_leased_exchanges(
                &assigned_leases,
                cfg.execution_mode,
                drain_requested,
            );
        let (binance_key, binance_secret, _) = self.resolve_scoped_creds(
            ExchangeId::Binance,
            &leased_feed_exchanges,
            &shared_pool_live_exchanges,
            engine,
        );
        let (okx_key, okx_secret, okx_passphrase) = self.resolve_scoped_creds(
            ExchangeId::Okx,
            &leased_feed_exchanges,
            &shared_pool_live_exchanges,
            engine,
        );
        let (bybit_key, bybit_secret, _) = self.resolve_scoped_creds(
            ExchangeId::Bybit,
            &leased_feed_exchanges,
            &shared_pool_live_exchanges,
            engine,
        );
        let (astralx_key, astralx_secret, _) = self.resolve_scoped_creds(
            ExchangeId::Astralx,
            &leased_feed_exchanges,
            &shared_pool_live_exchanges,
            engine,
        );
        let (hotcoin_key, hotcoin_secret, _) = self.resolve_scoped_creds(
            ExchangeId::Hotcoin,
            &leased_feed_exchanges,
            &shared_pool_live_exchanges,
            engine,
        );
        let (hyperliquid_key, hyperliquid_secret, _) = self.resolve_scoped_creds(
            ExchangeId::Hyperliquid,
            &leased_feed_exchanges,
            &shared_pool_live_exchanges,
            engine,
        );

        let all_insts = engine.rule_engine.list_instances();
        let enable_maker_taker = all_insts.iter().any(|i| {
            i.enabled
                && matches!(
                    i.archetype,
                    StrategyArchetype::SpatialMakerTaker | StrategyArchetype::LeadLagMakerBasisMr
                )
        });
        let enable_perp_basis = all_insts.iter().any(|i| {
            i.enabled
                && matches!(
                    i.archetype,
                    StrategyArchetype::SpatialTakerTaker
                        | StrategyArchetype::PerpSpatialTaker
                        | StrategyArchetype::PerpBasisMeanReversion
                        | StrategyArchetype::LeadLagMakerBasisMr
                        | StrategyArchetype::DerivativesFundingLifecycle
                        | StrategyArchetype::CrossPerpFundingArb
                        | StrategyArchetype::QuantCrossSectionalMomentum
                        | StrategyArchetype::QuantMicroObiReversal
                        | StrategyArchetype::QuantVolatilityBreakout
                        | StrategyArchetype::QuantFundingSnapback
                        | StrategyArchetype::QuantOfiLeadLag
                        | StrategyArchetype::QuantAdaptiveGrid
                        | StrategyArchetype::QuantPairMeanReversion
                        | StrategyArchetype::QuantBollingerLimitFade
                        | StrategyArchetype::QuantAsMarketMaker
                        | StrategyArchetype::QuantMtfTrendTrailing
                        | StrategyArchetype::QuantOiFundingSqueeze
                        | StrategyArchetype::QuantCvdAbsorptionDivergence
                        | StrategyArchetype::QuantSelfEvolvingMl
                )
        });

        let live_perp_positions = if cfg.execution_mode == ExecutionMode::Live {
            let mut list = Vec::new();
            for w in engine.portfolio.snapshot_wallets(&engine.store) {
                for (sym, qty) in w.perp_positions {
                    if !qty.is_zero() {
                        list.push((w.exchange, sym, qty));
                    }
                }
            }
            list.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()).then_with(|| a.1.cmp(&b.1)));
            list
        } else {
            Vec::new()
        };
        let (hydrated_accounts, exchange_spot_balances, account_fee_overrides) = self
            .build_worker_hydration_bundle(
                engine,
                &assigned_leases,
                &leased_feed_exchanges,
                &leased_live_exchanges,
                cfg.execution_mode,
                now_ms,
            );
        let promoted_model = engine.data_lake.current_promoted_model();
        let (promoted_gbdt_generation, promoted_gbdt_model_json) = match promoted_model {
            Some((gen, json)) => (gen, Some(json)),
            None => (0, None),
        };
        let mut instance_params = std::collections::BTreeMap::new();
        for inst in engine.rule_engine.list_instances() {
            if inst.enabled && !inst.params.is_null() {
                instance_params.insert(inst.instance_id, inst.params);
            }
        }
        let sub_snap = engine.sub_governor.snapshot();
        let subscription_governor = Some(
            self.subscription_governor_sync().unwrap_or_else(|| {
                arb_types::SubscriptionGovernorSync {
                    default_depth_tier: serde_json::to_value(sub_snap.config.default_depth_tier)
                        .ok()
                        .and_then(|v| v.as_str().map(str::to_string))
                        .unwrap_or_else(|| "bbo".to_string()),
                    default_push_speed: serde_json::to_value(sub_snap.config.default_push_speed)
                        .ok()
                        .and_then(|v| v.as_str().map(str::to_string))
                        .unwrap_or_else(|| "realtime".to_string()),
                    max_streams_per_ws_shard: sub_snap.config.max_streams_per_ws_shard,
                    subscribe_batch_size: sub_snap.config.subscribe_batch_size,
                    subscribe_batch_interval_ms: sub_snap.config.subscribe_batch_interval_ms,
                    auto_prune_unused_topics: sub_snap.config.auto_prune_unused_topics,
                }
            }),
        );
        let mut runtime_config = WorkerRuntimeConfigSync {
            verified_perps: perp_bundle.verified_perps,
            verified_perp_accounts: perp_bundle.verified_perp_accounts,
            account_credentials: perp_bundle.account_credentials,
            execution_mode: match cfg.execution_mode {
                ExecutionMode::Live => "live".to_string(),
                ExecutionMode::Paper => "paper".to_string(),
            },
            feed_mode: match cfg.feed_mode {
                FeedMode::Simulated => "simulated".to_string(),
                FeedMode::Live => "live".to_string(),
                FeedMode::HybridAuto => "hybrid_auto".to_string(),
            },
            spatial_min_net_spread_bps: cfg.strategies.spatial.min_net_spread_bps,
            spatial_target_notional_usd: cfg.strategies.spatial.target_notional_usd,
            spatial_slippage_buffer_bps: cfg.strategies.spatial.slippage_buffer_bps,
            enable_maker_taker,
            enable_perp_basis,
            funding_min_rate_bps: cfg.strategies.funding.min_funding_rate_bps,
            funding_min_apr_pct: cfg.strategies.funding.min_annualized_yield_pct,
            funding_target_notional_usd: cfg.strategies.funding.target_notional_usd,
            triangular_min_net_profit_bps: cfg.strategies.triangular.min_net_profit_bps,
            triangular_target_notional_usd: cfg.strategies.triangular.target_notional_usd,
            dislocation_min_bps: cfg.strategies.dislocation.min_dislocation_bps,
            dislocation_target_notional_usd: cfg.strategies.dislocation.target_notional_usd,
            venue_fees: ExchangeId::ALL
                .iter()
                .map(|&ex| {
                    if let Some(acc) = engine.account_registry.primary_for_exchange(ex) {
                        crate::types::VenueFeeSchedule {
                            exchange: ex,
                            spot_maker_bps: acc.spot_maker_bps,
                            spot_taker_bps: acc.spot_taker_bps,
                            perp_maker_bps: acc.perp_maker_bps,
                            perp_taker_bps: acc.perp_taker_bps,
                            symbol_overrides: acc.symbol_fee_overrides,
                        }
                    } else {
                        crate::types::VenueFeeSchedule {
                            exchange: ex,
                            spot_maker_bps: cfg.exchanges.fee_bps(ex, crate::types::InstrumentType::Spot, true),
                            spot_taker_bps: cfg.exchanges.fee_bps(ex, crate::types::InstrumentType::Spot, false),
                            perp_maker_bps: cfg.exchanges.fee_bps(ex, crate::types::InstrumentType::Perp, true),
                            perp_taker_bps: cfg.exchanges.fee_bps(ex, crate::types::InstrumentType::Perp, false),
                            symbol_overrides: Vec::new(),
                        }
                    }
                })
                .collect(),
            isolated_venues,
            wallet_overrides: engine.catalog.list_non_default_wallets(),
            binance_key,
            binance_secret,
            okx_key,
            okx_secret,
            okx_passphrase,
            bybit_key,
            bybit_secret,
            astralx_key,
            astralx_secret,
            hotcoin_key,
            hotcoin_secret,
            hyperliquid_key,
            hyperliquid_secret,
            funding_perp_pairs: engine.position_mgr.funding_perp_pairs(),
            live_perp_positions,
            hydrated_accounts,
            exchange_spot_balances,
            account_fee_overrides,
            validation_store: engine.rule_engine.validation_store_snapshot(),
            promoted_gbdt_generation,
            promoted_gbdt_model_json,
            instance_params,
            subscription_governor,
            catalog_spec_overrides: self.catalog_spec_overrides(),
            target_worker_shards: self.target_worker_shards(),
        };
        if let Err(err) = runtime_config.enforce_worker_trading_only_keys() {
            tracing::warn!(
                node_id = %node.node_id,
                error = %err,
                "Enforced worker KeyPrivilegeScope::TradingOnlyAgent gate on WorkerRuntimeConfigSync"
            );
        }

        let lease_ttl_remaining_ms = (node.lease_expires_at_ms - now_ms).max(0) as u64;
        Ok(WorkerCommandSyncResponse {
            ok: true,
            node_id: node.node_id,
            status: node.status,
            config_version: engine.config_mgr.version(),
            node_lease_epoch: node.lease_epoch,
            lease_expires_at_ms: node.lease_expires_at_ms,
            lease_ttl_remaining_ms,
            drain_requested,
            risk_quota: node.risk_quota,
            assigned_leases,
            pending_sim_scenarios,
            control_commands,
            runtime_config: Some(runtime_config),
        })
    }

    /// 组装下发给目标工作节点的子账户水合余额、交易所现货余额与账户独立 VIP 费率覆盖表（来自 `AccountRegistry` + `AccountPortfolio` + `ExchangeLedgerStore`）。
    fn build_worker_hydration_bundle(
        &self,
        engine: &ArbitrageEngine,
        assigned_leases: &[StrategyAssignmentLease],
        leased_feed: &HashSet<ExchangeId>,
        leased_live: &HashSet<ExchangeId>,
        exec_mode: ExecutionMode,
        _now_ms: i64,
    ) -> WorkerHydrationBundle {
        let wallets = engine.portfolio.snapshot_wallets(&engine.store);
        let ledger_snap = engine.exchange_ledger.position_evidence();
        let mut tracked_assets: HashSet<String> = HashSet::from([
            "USDT".to_string(),
            "USDC".to_string(),
            "FDUSD".to_string(),
            "BTC".to_string(),
            "ETH".to_string(),
            "SOL".to_string(),
        ]);
        for w in &wallets {
            for asset in w.spot_balances.keys() {
                tracked_assets.insert(asset.to_uppercase());
            }
        }
        for lease in assigned_leases {
            for sym in &lease.symbols {
                if let Some((base, quote)) = crate::types::split_symbol(&sym.to_uppercase()) {
                    tracked_assets.insert(base.to_string());
                    tracked_assets.insert(quote.to_string());
                }
            }
        }

        let mut exchange_spot_balances: BTreeMap<ExchangeId, BTreeMap<String, Decimal>> =
            BTreeMap::new();
        for w in &wallets {
            if !leased_feed.contains(&w.exchange) && !leased_live.contains(&w.exchange) {
                continue;
            }
            let mut map = BTreeMap::new();
            for asset in w.spot_balances.keys() {
                let qty = engine.portfolio.spot_balance(w.exchange, asset);
                if qty > Decimal::ZERO {
                    map.insert(asset.to_uppercase(), qty);
                }
            }
            if !map.is_empty() {
                exchange_spot_balances.insert(w.exchange, map);
            }
        }

        let mut leased_acc_ids: HashSet<String> = HashSet::new();
        for lease in assigned_leases {
            for id in &lease.account_ids {
                leased_acc_ids.insert(id.clone());
            }
            for id in lease.claimed_accounts.values() {
                leased_acc_ids.insert(id.clone());
            }
        }

        let mut hydrated_accounts = Vec::new();
        let mut account_fee_overrides = Vec::new();
        let mut pos_margin_by_acc: HashMap<(ExchangeId, String), Decimal> = HashMap::new();
        for p in &ledger_snap.positions {
            let m = p.margin_used_usd.max(Decimal::ZERO);
            if m > Decimal::ZERO {
                *pos_margin_by_acc
                    .entry((p.exchange, p.account_id.clone()))
                    .or_insert(Decimal::ZERO) += m;
            }
        }
        for st in &ledger_snap.account_statuses {
            if let Some(im) = st.perp_initial_margin_usd.filter(|&v| v > Decimal::ZERO) {
                let entry = pos_margin_by_acc
                    .entry((st.exchange, st.account_id.clone()))
                    .or_insert(Decimal::ZERO);
                *entry = (*entry).max(im);
            }
        }
        let mut ex_margin_by_venue: HashMap<ExchangeId, Decimal> = HashMap::new();
        for ((ex, _), eff_m) in pos_margin_by_acc {
            if eff_m > Decimal::ZERO {
                *ex_margin_by_venue.entry(ex).or_insert(Decimal::ZERO) += eff_m;
            }
        }
        for acc in engine.account_registry.list() {
            if !acc.enabled {
                continue;
            }
            if (exec_mode == ExecutionMode::Live
                || acc.environment == crate::accounts::AccountEnvironment::Mainnet)
                && !acc.is_admitted_for_execution()
            {
                continue;
            }
            let relevant = leased_acc_ids.contains(&acc.account_id)
                || leased_feed.contains(&acc.exchange)
                || leased_live.contains(&acc.exchange);
            if !relevant {
                continue;
            }
            account_fee_overrides.push(AccountFeeOverride {
                account_id: acc.account_id.clone(),
                exchange: acc.exchange,
                spot_maker_bps: Some(acc.spot_maker_bps),
                spot_taker_bps: Some(acc.spot_taker_bps),
                perp_maker_bps: Some(acc.perp_maker_bps),
                perp_taker_bps: Some(acc.perp_taker_bps),
                symbol_overrides: acc.symbol_fee_overrides.clone(),
                platform_token_fee_discount: acc.platform_token_fee_discount,
            });

            let mut spot_map = BTreeMap::new();
            if engine
                .portfolio
                .is_subaccount_hydrated(&acc.account_id, acc.exchange)
            {
                for asset in &tracked_assets {
                    let qty = engine.portfolio.spot_balance_for_account(
                        &acc.account_id,
                        acc.exchange,
                        asset,
                    );
                    if qty > Decimal::ZERO {
                        spot_map.insert(asset.clone(), qty);
                    }
                }
            } else if engine
                .account_registry
                .primary_for_exchange(acc.exchange)
                .is_some_and(|p| p.account_id == acc.account_id)
            {
                if let Some(ex_map) = exchange_spot_balances.get(&acc.exchange) {
                    spot_map = ex_map.clone();
                }
            }

            let mut perp_map = BTreeMap::new();
            let mut perp_entry_prices = BTreeMap::new();
            let mut perp_used_margins_usd = BTreeMap::new();
            let mut margin_sum = Decimal::ZERO;
            for p in &ledger_snap.positions {
                if p.account_id == acc.account_id {
                    let signed = if p.direction.eq_ignore_ascii_case("SHORT") {
                        -p.quantity.abs()
                    } else {
                        p.quantity.abs()
                    };
                    let pos_margin = p.margin_used_usd.max(Decimal::ZERO);
                    if !signed.is_zero() {
                        let sym_up = p.symbol.to_uppercase();
                        *perp_map.entry(sym_up.clone()).or_insert(Decimal::ZERO) += signed;
                        if p.entry_price > Decimal::ZERO {
                            perp_entry_prices.insert(sym_up.clone(), p.entry_price);
                        }
                        if pos_margin > Decimal::ZERO {
                            *perp_used_margins_usd
                                .entry(sym_up)
                                .or_insert(Decimal::ZERO) += pos_margin;
                        }
                    }
                    margin_sum += pos_margin;
                }
            }
            for sym_up in perp_map.keys() {
                if !perp_entry_prices.contains_key(sym_up) {
                    if let Some(ep) = engine.portfolio.perp_position_entry_price_for_account(
                        &acc.account_id,
                        acc.exchange,
                        sym_up,
                    ) {
                        perp_entry_prices.insert(sym_up.clone(), ep);
                    }
                }
            }
            let status_opt = ledger_snap
                .account_statuses
                .iter()
                .find(|s| s.account_id == acc.account_id);
            let effective_margin_sum = margin_sum.max(
                status_opt
                    .and_then(|s| s.perp_initial_margin_usd)
                    .unwrap_or(Decimal::ZERO),
            );
            if effective_margin_sum > margin_sum && !perp_map.is_empty() {
                // Bybit UTA 组合保证金（Portfolio Margin）下逐仓 `positionIM` 可能为 0 而账户级 `totalPositionIM > 0`，
                // 按持仓名义权重将剩余账户级占用保证金补齐至各活跃币对，确保工作节点按对应结算币种（USDC/USDT）精确扣减！
                let residual = effective_margin_sum - margin_sum;
                let weights: Vec<(String, Decimal)> = perp_map
                    .iter()
                    .map(|(sym, qty)| {
                        let px = perp_entry_prices
                            .get(sym)
                            .copied()
                            .filter(|&p| p > Decimal::ZERO)
                            .unwrap_or(Decimal::ONE);
                        (sym.clone(), (qty.abs() * px).max(Decimal::new(1, 4)))
                    })
                    .collect();
                let total_weight: Decimal = weights.iter().map(|(_, w)| *w).sum();
                if total_weight > Decimal::ZERO {
                    let mut allocated = Decimal::ZERO;
                    let last_idx = weights.len() - 1;
                    for (idx, (sym, w)) in weights.into_iter().enumerate() {
                        let add = if idx == last_idx {
                            (residual - allocated).max(Decimal::ZERO)
                        } else {
                            ((residual * w) / total_weight).round_dp(4)
                        };
                        allocated += add;
                        if add > Decimal::ZERO {
                            *perp_used_margins_usd.entry(sym).or_insert(Decimal::ZERO) += add;
                        }
                    }
                }
            }
            let perp_wallet_balance_usd = status_opt
                .and_then(|s| s.perp_wallet_balance_usd)
                .or_else(|| {
                    engine
                        .treasury
                        .expected_perp_wallet_balance_usd(&acc.account_id, acc.exchange)
                });
            let perp_equity_usd = status_opt.and_then(|s| s.perp_equity_usd);
            let quote_spot = spot_map.get("USDT").copied().unwrap_or(Decimal::ZERO)
                + spot_map.get("USDC").copied().unwrap_or(Decimal::ZERO);
            // 严格区分物理隔离合约钱包（Binance / Hyperliquid / AstralX / Hotcoin）与统一保证金现金池（OKX / Bybit UTA）：
            // 物理隔离合约钱包绝不允许向现货 USDT/USDC 借用充当合约保证金，缺失合约钱包余额时一律 Fail-Closed 为 `Decimal::ZERO`！
            let perp_collateral_usd = if acc.exchange.is_unified_cash_pool() {
                let total_cash_quote = if quote_spot > Decimal::ZERO {
                    quote_spot
                } else {
                    perp_wallet_balance_usd.unwrap_or(Decimal::ZERO)
                };
                (total_cash_quote - effective_margin_sum).max(Decimal::ZERO)
            } else {
                debug_assert!(acc.exchange.has_physically_isolated_perp_wallet());
                engine
                    .portfolio
                    .perp_collateral_for_account(&acc.account_id, acc.exchange)
                    .or_else(|| {
                        perp_wallet_balance_usd
                            .map(|wb| (wb - effective_margin_sum).max(Decimal::ZERO))
                    })
                    .unwrap_or(Decimal::ZERO)
            };
            // 仅当当前账户自身的同步状态满足 `sync_ok && last_synced_at_ms > 0` 时采信同步水位与同拍订单级成交量，
            // 严禁借用全局快照中其他账户的时间戳或 `now_ms`（防启动期 Crash-WAL 误判未同步账户为已入快照）。
            let synced_at_ms = status_opt
                .filter(|s| s.sync_ok && s.last_synced_at_ms > 0)
                .map(|s| s.last_synced_at_ms)
                .unwrap_or(0);
            let synced_order_filled_qty = if synced_at_ms > 0 {
                engine
                    .exchange_ledger
                    .account_synced_order_filled_qty(&acc.account_id)
            } else {
                BTreeMap::new()
            };

            if !spot_map.is_empty()
                || !perp_map.is_empty()
                || perp_collateral_usd > Decimal::ZERO
                || perp_wallet_balance_usd.is_some()
                || !synced_order_filled_qty.is_empty()
                || engine
                    .portfolio
                    .is_subaccount_hydrated(&acc.account_id, acc.exchange)
            {
                hydrated_accounts.push(HydratedAccountBalance {
                    account_id: acc.account_id,
                    exchange: acc.exchange,
                    spot_balances: spot_map,
                    perp_collateral_usd,
                    perp_wallet_balance_usd,
                    perp_equity_usd,
                    perp_positions: perp_map,
                    perp_entry_prices,
                    perp_used_margins_usd,
                    synced_order_filled_qty,
                    synced_at_ms,
                });
            }
        }

        // 对统一保证金现金池交易所（OKX / Bybit UTA），交易所级默认现货池同步扣除存量永续占用保证金，保障共享单池自由现金 1:1 一致。
        for (&ex, ex_spot_map) in &mut exchange_spot_balances {
            if !ex.is_unified_cash_pool() {
                continue;
            }
            let mut rem_margin = ex_margin_by_venue
                .get(&ex)
                .copied()
                .unwrap_or(Decimal::ZERO);
            if rem_margin <= Decimal::ZERO {
                continue;
            }
            for quote_key in ["USDT", "USDC"] {
                if rem_margin <= Decimal::ZERO {
                    break;
                }
                if let Some(bal) = ex_spot_map.get_mut(quote_key) {
                    let deduct = (*bal).min(rem_margin);
                    *bal -= deduct;
                    rem_margin -= deduct;
                }
            }
            ex_spot_map.retain(|_, &mut v| v > Decimal::ZERO);
        }

        (
            hydrated_accounts,
            exchange_spot_balances,
            account_fee_overrides,
        )
    }

    /// 汇总目标工作节点当前活跃租约所涉及的行情订阅交易所集合、实盘授权交易所集合及未绑定子账户的共享主池交易所集合（严格最小权限原则）。
    pub(super) fn collect_worker_leased_exchanges(
        leases: &[StrategyAssignmentLease],
        exec_mode: ExecutionMode,
        drain_requested: bool,
    ) -> (
        HashSet<ExchangeId>,
        HashSet<ExchangeId>,
        HashSet<ExchangeId>,
    ) {
        let mut feed_set = HashSet::new();
        let mut live_set = HashSet::new();
        let mut shared_pool_live_set = HashSet::new();
        if drain_requested {
            return (feed_set, live_set, shared_pool_live_set);
        }
        for lease in leases.iter().filter(|l| l.enabled) {
            let is_live_lease = exec_mode == ExecutionMode::Live
                && matches!(lease.stage_key.as_str(), "canary_live" | "production_live");
            // 经过 verified_perp_bundle 独占账户池裁决后：
            // 1. 凡是未抢到任何账户且无存量敞口（symbols 与 claimed_accounts 均为空）的实盘租约，严禁将其场所计入 live_set 或 shared_pool_live_set！
            // 2. 已通过 claimed_accounts 精确下发子账户凭据的实盘租约走 account_credentials 最小权限通道，绝不通过顶层主账户密钥池泄漏！
            let has_live_grant =
                !lease.symbols.is_empty() || !lease.claimed_accounts.is_empty();
            let uses_shared_default_pool =
                has_live_grant && lease.claimed_accounts.is_empty() && lease.account_ids.is_empty();
            for ex in lease
                .allowed_exchanges
                .iter()
                .chain(lease.target_exchanges.iter())
                .chain(lease.primary_exchange.iter())
            {
                feed_set.insert(*ex);
                if is_live_lease && has_live_grant {
                    live_set.insert(*ex);
                    if uses_shared_default_pool {
                        shared_pool_live_set.insert(*ex);
                    }
                }
            }
        }
        (feed_set, live_set, shared_pool_live_set)
    }

    /// 按工作节点活跃租约最小权限裁剪交易所密钥：仅向持有实盘租约的交易所下发私钥（AstralX 行情鉴权在持有该所租约时仅下发只读/单 Key）。
    pub(super) fn resolve_scoped_creds(
        &self,
        ex: ExchangeId,
        leased_feed: &HashSet<ExchangeId>,
        leased_live: &HashSet<ExchangeId>,
        engine: &ArbitrageEngine,
    ) -> (Option<String>, Option<String>, Option<String>) {
        if leased_live.contains(&ex) {
            return self.resolve_exchange_creds(ex, engine);
        }
        if ex == ExchangeId::Astralx && leased_feed.contains(&ExchangeId::Astralx) {
            let (key, _, _) = self.resolve_exchange_creds(ExchangeId::Astralx, engine);
            return (key, None, None);
        }
        (None, None, None)
    }


    pub fn assign_strategy(
        &self,
        req: AssignStrategyNodeRequest,
        engine: &ArbitrageEngine,
    ) -> Result<StrategyAssignmentLease> {
        if req.placement_policy == PlacementPolicy::ManualPin {
            let target = req
                .target_node_id
                .as_deref()
                .ok_or_else(|| anyhow!("target_node_id is required for ManualPin policy"))?;
            let node = self
                .nodes
                .get(target)
                .ok_or_else(|| anyhow!("Target worker node '{}' not found", target))?;
            if node.status != WorkerNodeStatus::Online {
                return Err(anyhow!(
                    "Target worker node '{}' is {:?} — cannot pin strategy to non-Online node",
                    target,
                    node.status
                ));
            }
        }

        // Ensure baseline assignments exist
        let cfg = engine.config_mgr.get();
        let rk_snap = engine.risk_engine.status_snapshot();
        let _ = self.reconcile_assignments_with_registry(
            &engine.rule_engine.list_instances(),
            Some(&engine.account_registry),
            &cfg.risk,
            rk_snap.circuit_breaker_active,
            rk_snap.circuit_breaker_reason.clone(),
            None,
        );

        {
            let mut guard = self.assignments.write();
            let lease = guard
                .get_mut(&req.instance_id)
                .ok_or_else(|| anyhow!("Strategy instance '{}' not found", req.instance_id))?;

            lease.placement_policy = req.placement_policy;
            if req.placement_policy == PlacementPolicy::ManualPin {
                lease.pinned_node_id = req.target_node_id.clone();
            } else {
                lease.pinned_node_id = None;
            }
        }

        let trigger = if req.placement_policy == PlacementPolicy::ManualPin {
            "Operator live strategy migration (ManualPin)"
        } else {
            "Placement policy updated"
        };
        let _ = self.reconcile_assignments_inner(
            &engine.rule_engine.list_instances(),
            Some(&engine.account_registry),
            &cfg.risk,
            rk_snap.circuit_breaker_active,
            rk_snap.circuit_breaker_reason,
            Some(trigger),
            Some(&req.instance_id),
        );

        self.assignments
            .read()
            .get(&req.instance_id)
            .cloned()
            .ok_or_else(|| anyhow!("Assignment lookup failed"))
    }

    /// Graceful Maintenance Drain (`drain = true`) or Resume (`drain = false`).
    pub fn set_node_drain(
        &self,
        node_id: &str,
        drain: bool,
        engine: &ArbitrageEngine,
    ) -> Result<Vec<FailoverAuditEvent>> {
        {
            let mut node = self
                .nodes
                .get_mut(node_id)
                .ok_or_else(|| anyhow!("Worker node '{}' not found", node_id))?;
            if drain {
                node.status = WorkerNodeStatus::Draining;
                node.lease_epoch = self.next_monotonic_epoch();
            } else {
                node.status = WorkerNodeStatus::Online;
                node.last_heartbeat_ms = Utc::now().timestamp_millis();
                node.lease_epoch = self.next_monotonic_epoch();
            }
        }
        self.notify_control_change();

        let cfg = engine.config_mgr.get();
        let rk_snap = engine.risk_engine.status_snapshot();
        let events = self.reconcile_assignments_with_registry(
            &engine.rule_engine.list_instances(),
            Some(&engine.account_registry),
            &cfg.risk,
            rk_snap.circuit_breaker_active,
            rk_snap.circuit_breaker_reason,
            Some(if drain {
                "Graceful maintenance drain evacuation"
            } else {
                "Node returned to active service"
            }),
        );
        Ok(events)
    }

    /// Simulates a sudden dead-node hardware/network outage on `node_id` to verify fencing lease bump & automatic failover!
    pub fn simulate_node_outage_drill(
        &self,
        node_id: &str,
        engine: &ArbitrageEngine,
    ) -> Result<Vec<FailoverAuditEvent>> {
        {
            let mut node = self
                .nodes
                .get_mut(node_id)
                .ok_or_else(|| anyhow!("Worker node '{}' not found", node_id))?;
            node.status = WorkerNodeStatus::Offline;
            // Revoke & bump lease epoch so if the dead node ever sends late packets it is fenced immediately!
            node.lease_epoch = self.next_monotonic_epoch();
            node.lease_expires_at_ms = 0;
        }
        self.prune_expired_handoffs(Utc::now().timestamp_millis());
        self.notify_control_change();

        let cfg = engine.config_mgr.get();
        let rk_snap = engine.risk_engine.status_snapshot();
        let events = self.reconcile_assignments_with_registry(
            &engine.rule_engine.list_instances(),
            Some(&engine.account_registry),
            &cfg.risk,
            rk_snap.circuit_breaker_active,
            rk_snap.circuit_breaker_reason,
            Some("Dead-node heartbeat timeout -> automatic fencing lease failover"),
        );
        Ok(events)
    }
}

#[cfg(test)]
mod stateful_directional_stickiness_tests {
    use super::*;
    use crate::rules::{InstanceLifecycleStage, StrategyArchetype, StrategyInstance};
    use arb_types::{NodeRiskQuota, VenueLatencyProbe};
    use rust_decimal_macros::dec;

    fn make_test_worker(
        node_id: &str,
        hostname: &str,
        region: &str,
        listen_addr: &str,
        now_ms: i64,
        cpu_usage_pct: Decimal,
        rtt_ms: u64,
    ) -> WorkerNodeInfo {
        WorkerNodeInfo {
            node_id: node_id.to_string(),
            hostname: hostname.to_string(),
            region: region.to_string(),
            zone: format!("{region}a"),
            listen_addr: listen_addr.to_string(),
            status: WorkerNodeStatus::Online,
            worker_shards: 4,
            cpu_usage_pct,
            memory_mb: 80,
            active_ws_streams: 20,
            venue_latencies: vec![VenueLatencyProbe {
                exchange: ExchangeId::Binance,
                rtt_ms,
            }],
            tags: vec![],
            assigned_instance_ids: vec![],
            lease_epoch: 1,
            lease_expires_at_ms: now_ms + 10_000,
            last_heartbeat_ms: now_ms,
            registered_at_ms: now_ms - 60_000,
            risk_quota: NodeRiskQuota::default(),
            processed_ticks_total: 100,
            opportunities_total: 1,
            fills_total: 1,
            realized_pnl_usd: Decimal::ZERO,
            current_exposure_usd: Decimal::ZERO,
            outbox_buffered: 0,
            in_flight_legs: 0,
            active_exposure_instance_ids: vec![],
            binary_version: "1.0.0".to_string(),
        }
    }

    #[test]
    fn directional_live_strategy_resists_brief_offline_and_rtt_jitter_but_migrates_after_grace() {
        let fleet = ClusterFleetCoordinator::new();
        let now_ms = Utc::now().timestamp_millis();
        fleet.nodes.insert(
            "worker-tyo".to_string(),
            make_test_worker(
                "worker-tyo",
                "tyo",
                "ap-northeast-1",
                "127.0.0.1:9091",
                now_ms,
                dec!(40),
                15,
            ),
        );
        fleet.nodes.insert(
            "worker-sg".to_string(),
            make_test_worker(
                "worker-sg",
                "sg",
                "ap-southeast-1",
                "127.0.0.1:9092",
                now_ms,
                dec!(20),
                4,
            ),
        );

        let inst = StrategyInstance {
            instance_id: "live-swing".to_string(),
            name: "Swing".to_string(),
            archetype: StrategyArchetype::QuantMtfTrendTrailing,
            stage: InstanceLifecycleStage::ProductionLive,
            enabled: true,
            allocated_capital_usd: dec!(50),
            order_notional_usd: dec!(25),
            ..StrategyInstance::default()
        };
        let risk_cfg = crate::config::SystemConfig::default().risk;
        // 首次分配后固定到 worker-tyo
        fleet.reconcile_assignments(std::slice::from_ref(&inst), &risk_cfg, false, None, None);
        fleet
            .assignments
            .write()
            .get_mut("live-swing")
            .unwrap()
            .assigned_node_id = Some("worker-tyo".to_string());

        // 1. RTT 波动（tyo 15ms vs sg 4ms）绝不触发有状态单腿策略漂移
        let ev1 =
            fleet.reconcile_assignments(std::slice::from_ref(&inst), &risk_cfg, false, None, None);
        assert!(ev1.is_empty());
        assert_eq!(
            fleet.assignments.read()["live-swing"].assigned_node_id.as_deref(),
            Some("worker-tyo")
        );

        // 2. 短暂断连（12s < 90s 宽限窗）绝不漂移到新加坡
        {
            let mut n = fleet.nodes.get_mut("worker-tyo").unwrap();
            n.status = WorkerNodeStatus::Offline;
            n.last_heartbeat_ms = now_ms - 12_000;
        }
        let ev2 =
            fleet.reconcile_assignments(std::slice::from_ref(&inst), &risk_cfg, false, None, None);
        assert!(ev2.is_empty());
        assert_eq!(
            fleet.assignments.read()["live-swing"].assigned_node_id.as_deref(),
            Some("worker-tyo")
        );

        // 3. 持续失联 >= 90s 后允许安全接管至 worker-sg
        {
            let mut n = fleet.nodes.get_mut("worker-tyo").unwrap();
            n.last_heartbeat_ms = now_ms - STATEFUL_DIRECTIONAL_FAILOVER_GRACE_MS - 1_000;
        }
        let ev3 =
            fleet.reconcile_assignments(std::slice::from_ref(&inst), &risk_cfg, false, None, None);
        assert_eq!(ev3.len(), 1);
        assert_eq!(
            fleet.assignments.read()["live-swing"].assigned_node_id.as_deref(),
            Some("worker-sg")
        );
    }

    #[test]
    fn shadow_paper_migration_is_nonblocking_while_live_requires_two_phase_handoff() {
        let now_ms = Utc::now().timestamp_millis();
        let mut nodes = HashMap::new();
        nodes.insert(
            "worker-tyo".to_string(),
            make_test_worker(
                "worker-tyo",
                "tyo",
                "ap-northeast-1",
                "127.0.0.1:9091",
                now_ms,
                dec!(10),
                10,
            ),
        );
        let mut rem_paper = Vec::new();
        let mut ins_paper = Vec::new();
        let mut cmds_paper = Vec::new();
        ClusterFleetCoordinator::collect_two_phase_handoff(
            &nodes,
            "obs-spot-funding",
            "worker-tyo",
            "worker-sg",
            1,
            now_ms + 10_000,
            now_ms,
            false,
            Some("test"),
            &mut rem_paper,
            &mut ins_paper,
            &mut cmds_paper,
        );
        assert!(ins_paper.is_empty(), "ShadowPaper must not block on PendingLeaseHandoff");
        assert_eq!(rem_paper, vec!["obs-spot-funding"]);
        assert!(matches!(
            cmds_paper.first(),
            Some((_, WorkerControlCommand::RevokeStrategyLease { cancel_resting_orders: false, .. }))
        ));

        let mut rem_live = Vec::new();
        let mut ins_live = Vec::new();
        let mut cmds_live = Vec::new();
        ClusterFleetCoordinator::collect_two_phase_handoff(
            &nodes,
            "oms-kline-BTC_4h_sig1_144",
            "worker-tyo",
            "worker-sg",
            1,
            now_ms + 10_000,
            now_ms,
            true,
            Some("test"),
            &mut rem_live,
            &mut ins_live,
            &mut cmds_live,
        );
        assert_eq!(ins_live.len(), 1, "Live strategy must enforce two-phase PendingLeaseHandoff");
        assert!(matches!(
            cmds_live.first(),
            Some((_, WorkerControlCommand::RevokeStrategyLease { cancel_resting_orders: true, .. }))
        ));
    }
}
