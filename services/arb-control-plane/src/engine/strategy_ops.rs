//! 策略实例交易所决议、实仓明细组装、按策略范围平仓/卖币、独立亏损保护巡检与演示数据清理服务。

use super::*;

impl ArbitrageEngine {
    /// 决议策略实例实际生效的交易所范围（未显式绑定账户时回退至当前已启用的交易所集合）。
    pub fn resolve_instance_exchanges(&self, inst: &StrategyInstance) -> Vec<ExchangeId> {
        let bound = inst.allowed_exchanges(Some(&self.account_registry));
        if !bound.is_empty() {
            return bound;
        }
        let mut out = Vec::new();
        for acc in self.account_registry.list() {
            if acc.enabled && !out.contains(&acc.exchange) {
                out.push(acc.exchange);
            }
        }
        if out.is_empty() {
            self.config_mgr.get().exchanges.enabled_exchanges()
        } else {
            out
        }
    }

    /// 解析单套策略实例的账户隔离边界：返回 `(策略自有及获配子账户集合, 被其他在跑策略独占的子账户集合)`。
    fn resolve_instance_account_boundaries(
        &self,
        inst: &StrategyInstance,
    ) -> (
        std::collections::HashSet<String>,
        std::collections::HashSet<String>,
    ) {
        let mut scoped_accounts: std::collections::HashSet<String> = inst
            .account_ids
            .iter()
            .map(|a| a.trim().to_lowercase())
            .filter(|a| !a.is_empty())
            .collect();
        for leased_acc in self.fleet.leased_accounts_for_instance(&inst.instance_id) {
            let norm = leased_acc.trim().to_lowercase();
            if !norm.is_empty() {
                scoped_accounts.insert(norm);
            }
        }
        let exclusively_owned_by_others: std::collections::HashSet<String> =
            if scoped_accounts.is_empty() {
                self.rule_engine
                    .list_instances()
                    .into_iter()
                    .filter(|other| other.instance_id != inst.instance_id && other.enabled)
                    .flat_map(|other| other.account_ids)
                    .map(|a| a.trim().to_lowercase())
                    .collect()
            } else {
                std::collections::HashSet::new()
            };
        (scoped_accounts, exclusively_owned_by_others)
    }

    /// 汇总当前策略实例的全部已归因成交回报（合并规范闭环账本与全局近期回报环形缓冲，按执行编号去重）。
    fn collect_instance_executions(&self, instance_id: &str) -> Vec<ExecutionReport> {
        let mut by_id: std::collections::HashMap<Uuid, ExecutionReport> =
            std::collections::HashMap::new();
        for exec in self.rule_engine.round_trip_ledger().list_executions() {
            if exec.execution_instance_id.as_deref() == Some(instance_id) {
                by_id.insert(exec.execution_id, exec);
            }
        }
        for exec in self.telemetry.read().recent_executions.iter() {
            if exec.execution_instance_id.as_deref() == Some(instance_id) {
                by_id.entry(exec.execution_id).or_insert_with(|| exec.clone());
            }
        }
        let mut list: Vec<ExecutionReport> = by_id.into_values().collect();
        list.sort_by(|a, b| {
            b.timestamp_ms
                .cmp(&a.timestamp_ms)
                .then_with(|| a.execution_id.cmp(&b.execution_id))
        });
        list
    }

    /// 按单套策略的严格正向归属（`owner == Some(instance_id)`）与品种（现货/永续）隔离构建策略详情账本快照，
    /// 彻底剔除未归属或归属其他/已删除策略的交易所记录与账户底仓。
    pub fn build_strategy_detail_ledger(&self, inst: &StrategyInstance) -> serde_json::Value {
        let uses_spot = inst.archetype.uses_spot();
        let uses_perp = inst.archetype.uses_perp();
        let exchanges = self.resolve_instance_exchanges(inst);
        let scope = strategy_records::StrategyScope::new(inst, exchanges.clone());
        let (scoped_accounts, exclusively_owned_by_others) =
            self.resolve_instance_account_boundaries(inst);
        let match_scope = |ex, sym: &str| scope.matches(ex, sym);
        let match_instrument = |instrument: InstrumentType| match instrument {
            InstrumentType::Spot => uses_spot,
            InstrumentType::Perp => uses_perp,
        };
        let match_account = |acc_id: &str| {
            let norm = acc_id.trim().to_lowercase();
            if norm.is_empty() {
                return true;
            }
            if !scoped_accounts.is_empty() {
                scoped_accounts.contains(&norm)
            } else {
                !exclusively_owned_by_others.contains(&norm)
            }
        };
        let ledger = self.exchange_ledger.snapshot(
            crate::execution::exchange_ledger::REST_LEDGER_ORDERS_CAP,
            crate::execution::exchange_ledger::REST_LEDGER_TRADES_CAP,
        );
        let views = self.rule_engine.build_live_monitor_views(
            &self.account_registry,
            &self.fleet.snapshot(self),
            false,
        );
        let (disambiguated_owners, market_fills) =
            self.build_attributed_owners_and_fills(&ledger, &views);
        let is_owned_by_instance = |owner: Option<&String>| {
            owner.is_some_and(|oid| oid == &inst.instance_id)
        };

        let venue_sync = strategy_records::venue_sync(&ledger, &exchanges);
        let (open_perp, open_hedged, position_history) = if uses_perp {
            let perp: Vec<_> = ledger
                .positions
                .iter()
                .filter(|p| {
                    if !match_scope(p.exchange, &p.symbol) || !match_account(&p.account_id) {
                        return false;
                    }
                    let owner = strategy_records::resolve_open_position_owner(
                        &p.account_id,
                        p.exchange,
                        p.instrument,
                        &p.symbol,
                        &market_fills,
                    );
                    is_owned_by_instance(owner.as_ref())
                })
                .cloned()
                .collect();
            let all_hedged = self.position_mgr.all_positions();
            let match_hedged_owner = |hp: &HedgedPosition| {
                hp.opening_strategy_ids
                    .iter()
                    .any(|sid| sid == &inst.instance_id)
            };
            let hedged: Vec<_> = all_hedged
                .iter()
                .filter(|p| {
                    p.status == crate::positions::PositionStatus::Open
                        && match_scope(p.exchange, &p.symbol)
                        && match_hedged_owner(p)
                })
                .cloned()
                .collect();
            let filtered_closed_perps: Vec<_> = ledger
                .closed_positions
                .iter()
                .filter(|cp| {
                    if !match_scope(cp.exchange, &cp.symbol) || !match_account(&cp.account_id) {
                        return false;
                    }
                    let owner = strategy_records::resolve_closed_position_owner(
                        &cp.account_id,
                        cp.exchange,
                        cp.instrument,
                        &cp.symbol,
                        cp.opened_at_ms,
                        cp.closed_at_ms,
                        &market_fills,
                    );
                    is_owned_by_instance(owner.as_ref())
                })
                .cloned()
                .collect();
            let filtered_hedged: Vec<_> = all_hedged
                .iter()
                .filter(|hp| match_hedged_owner(hp))
                .cloned()
                .collect();
            let history = self.collect_unified_position_history(
                &filtered_closed_perps,
                &filtered_hedged,
                &match_scope,
            );
            (perp, hedged, history)
        } else {
            (Vec::new(), Vec::new(), Vec::new())
        };
        let order_history: Vec<_> = ledger
            .orders
            .iter()
            .filter(|o| {
                if !match_instrument(o.instrument)
                    || !match_scope(o.exchange, &o.symbol)
                    || !match_account(&o.account_id)
                {
                    return false;
                }
                let key = (o.exchange, o.instrument, o.symbol.clone(), o.order_id.clone());
                let owner = disambiguated_owners.get(&key).and_then(Option::as_ref);
                is_owned_by_instance(owner)
            })
            .cloned()
            .collect();
        let trade_history: Vec<_> = ledger
            .trades
            .iter()
            .filter(|t| {
                if !match_instrument(t.instrument)
                    || !match_scope(t.exchange, &t.symbol)
                    || !match_account(&t.account_id)
                {
                    return false;
                }
                let key = (t.exchange, t.instrument, t.symbol.clone(), t.order_id.clone());
                let owner = disambiguated_owners.get(&key).and_then(Option::as_ref);
                is_owned_by_instance(owner)
            })
            .cloned()
            .collect();
        let executions: Vec<_> = views
            .into_iter()
            .find(|v| v.instance_id == inst.instance_id)
            .map(|v| {
                v.recent_executions
                    .into_iter()
                    .filter(|r| r.execution_instance_id.as_deref() == Some(inst.instance_id.as_str()))
                    .collect()
            })
            .unwrap_or_default();
        // 策略详情页现货库存仅面向涉及现货的策略，并严格按该策略自身净买入成交上限裁剪，不展示账户个人底仓（如 BNB 手续费币）。
        let spot_balances: Vec<_> = if uses_spot {
            self.collect_strategy_spot_balances(&exchanges, &inst.symbols)
                .into_iter()
                .filter_map(|mut row| {
                    if row["is_quote_currency"].as_bool().unwrap_or(false) {
                        return None;
                    }
                    let ex_str = row["exchange"].as_str()?;
                    let ex: ExchangeId = serde_json::from_value(serde_json::Value::String(ex_str.to_string())).ok()?;
                    let asset = row["asset"].as_str()?;
                    let (_, owned_qty) = self.compute_strategy_owned_spot_cap(inst, ex, asset)?;
                    if owned_qty <= Decimal::ZERO {
                        return None;
                    }
                    let px = row["usd_price"]
                        .as_str()
                        .and_then(|s| s.parse::<Decimal>().ok())
                        .unwrap_or(Decimal::ZERO);
                    let usd_val = (owned_qty * px).round_dp(2);
                    row["amount"] = serde_json::json!(owned_qty.round_dp(6));
                    row["usd_value"] = serde_json::json!(usd_val);
                    row["can_market_sell"] = serde_json::json!(usd_val >= dec!(1.0) || px.is_zero());
                    Some(row)
                })
                .collect()
        } else {
            Vec::new()
        };

        serde_json::json!({
            "uses_spot": uses_spot,
            "uses_perp": uses_perp,
            "bound_exchanges": exchanges,
            "symbols": inst.symbols,
            "account_statuses": venue_sync,
            "last_synced_at_ms": ledger.last_synced_at_ms,
            "open_perp_positions": open_perp,
            "open_hedged_positions": open_hedged,
            "position_history": position_history,
            "order_history": order_history,
            "trade_history": trade_history,
            "executions": executions,
            "spot_balances": spot_balances,
        })
    }

    fn collect_unified_position_history<F>(
        &self,
        closed_perps: &[crate::types::ExchangeClosedPosition],
        all_hedged: &[HedgedPosition],
        match_scope: &F,
    ) -> Vec<serde_json::Value>
    where
        F: Fn(ExchangeId, &str) -> bool,
    {
        let mut rows: Vec<(i64, serde_json::Value)> = Vec::new();
        for cp in closed_perps {
            if !match_scope(cp.exchange, &cp.symbol) {
                continue;
            }
            rows.push((
                cp.closed_at_ms,
                serde_json::json!({
                    "kind": "perp",
                    "exchange": cp.exchange,
                    "symbol": cp.symbol,
                    "direction": cp.direction,
                    "closed_qty": cp.closed_qty,
                    "notional_usd": cp.notional_usd,
                    "entry_price": cp.entry_price,
                    "exit_price": cp.exit_price,
                    "realized_pnl_usd": cp.realized_pnl_usd,
                    "funding_usd": cp.cumulative_funding_usd,
                    "close_reason": cp.close_reason,
                    "opened_at_ms": cp.opened_at_ms,
                    "closed_at_ms": cp.closed_at_ms,
                }),
            ));
        }
        for hp in all_hedged {
            if hp.status != crate::positions::PositionStatus::Closed
                || !match_scope(hp.exchange, &hp.symbol)
            {
                continue;
            }
            let closed_ms = hp.closed_at_ms.unwrap_or(hp.opened_at_ms);
            rows.push((
                closed_ms,
                serde_json::json!({
                    "kind": "hedged_spot_perp",
                    "exchange": hp.exchange,
                    "symbol": hp.symbol,
                    "direction": if hp.long_instrument == InstrumentType::Perp { "LONG_PERP+SHORT_PERP" } else { "SPOT+SHORT_PERP" },
                    "closed_qty": hp.base_qty,
                    "notional_usd": hp.notional_usd,
                    "entry_price": hp.entry_perp_price,
                    "exit_price": hp.current_perp_price,
                    "realized_pnl_usd": hp.net_pnl_usd,
                    "funding_usd": hp.accrued_funding_usd,
                    "close_reason": hp.close_reason.clone().unwrap_or_else(|| "对冲双腿平仓".to_string()),
                    "opened_at_ms": hp.opened_at_ms,
                    "closed_at_ms": closed_ms,
                }),
            ));
        }
        rows.sort_by_key(|(ts, _)| std::cmp::Reverse(*ts));
        rows.into_iter().take(100).map(|(_, v)| v).collect()
    }

    /// 采集非零现货余额：指定 `symbols` 时仅返回对应非稳定币基础资产，空切片时返回全部非零钱包余额。
    pub(super) fn collect_strategy_spot_balances(
        &self,
        exchanges: &[ExchangeId],
        symbols: &[String],
    ) -> Vec<serde_json::Value> {
        const STABLE_QUOTES: &[&str] = &["USDT", "USDC", "FDUSD", "BUSD"];
        let mut base_assets: Vec<String> = Vec::new();
        for sym in symbols {
            if let Some((base, _)) = crate::types::split_symbol(&sym.to_uppercase()) {
                if !STABLE_QUOTES.contains(&base) && !base_assets.iter().any(|a| a == base) {
                    base_assets.push(base.to_string());
                }
            }
        }
        let wallets = self.portfolio.snapshot_wallets(&self.store);
        let mut rows = Vec::new();
        for &ex in exchanges {
            if !base_assets.is_empty() {
                for base in &base_assets {
                    let amt = self.portfolio.spot_balance(ex, base);
                    if amt <= Decimal::ZERO {
                        continue;
                    }
                    let px = self.store.estimate_usd_price(base).unwrap_or(Decimal::ZERO);
                    let usd_val = (amt * px).round_dp(2);
                    rows.push(serde_json::json!({
                        "exchange": ex,
                        "asset": base,
                        "amount": amt.round_dp(6),
                        "usd_price": px.round_dp(6),
                        "usd_value": usd_val,
                        "is_quote_currency": false,
                        "sell_symbol": format!("{}/USDT", base),
                        "can_market_sell": usd_val >= dec!(1.0) || px.is_zero(),
                    }));
                }
                continue;
            }
            if let Some(w) = wallets.iter().find(|w| w.exchange == ex) {
                for (asset, &amt) in &w.spot_balances {
                    if amt <= Decimal::ZERO {
                        continue;
                    }
                    let up = asset.to_uppercase();
                    let is_quote = STABLE_QUOTES.contains(&up.as_str());
                    let px = if is_quote {
                        Decimal::ONE
                    } else {
                        self.store.estimate_usd_price(&up).unwrap_or(Decimal::ZERO)
                    };
                    let usd_val = (amt * px).round_dp(2);
                    rows.push(serde_json::json!({
                        "exchange": ex,
                        "asset": up,
                        "amount": amt.round_dp(6),
                        "usd_price": px.round_dp(6),
                        "usd_value": usd_val,
                        "is_quote_currency": is_quote,
                        "sell_symbol": (!is_quote).then(|| format!("{}/USDT", up)),
                        "can_market_sell": !is_quote && (usd_val >= dec!(1.0) || px.is_zero()),
                    }));
                }
            }
        }
        rows.sort_by(|a, b| {
            let qa = a["is_quote_currency"].as_bool().unwrap_or(false);
            let qb = b["is_quote_currency"].as_bool().unwrap_or(false);
            qa.cmp(&qb).then_with(|| {
                let va = a["usd_value"]
                    .as_str()
                    .and_then(|s| s.parse::<Decimal>().ok())
                    .unwrap_or(Decimal::ZERO);
                let vb = b["usd_value"]
                    .as_str()
                    .and_then(|s| s.parse::<Decimal>().ok())
                    .unwrap_or(Decimal::ZERO);
                vb.cmp(&va)
            })
        });
        rows
    }

    async fn close_matching_hedged_positions(
        &self,
        instance_id: &str,
        exchanges: &[ExchangeId],
        sym_filter: &[String],
        hedged_id: Option<Uuid>,
        reason: &str,
    ) -> (
        usize,
        Vec<String>,
        Vec<String>,
        std::collections::HashSet<(ExchangeId, String)>,
    ) {
        let mut hedged_closed = 0usize;
        let mut closed_orders = Vec::new();
        let mut errors = Vec::new();
        let mut covered_perp_legs = std::collections::HashSet::new();
        for hp in self.position_mgr.all_positions() {
            if hp.status != crate::positions::PositionStatus::Open {
                continue;
            }
            let match_id = hedged_id.is_none_or(|id| hp.id == id);
            let match_owner = hedged_id.is_some()
                || hp.opening_strategy_ids.iter().any(|sid| sid == instance_id);
            let match_ex_sym = exchanges.contains(&hp.exchange)
                && (sym_filter.is_empty()
                    || sym_filter.iter().any(|s| s.eq_ignore_ascii_case(&hp.symbol)));
            if match_id && match_owner && (hedged_id.is_some() || match_ex_sym) {
                match self.close_hedged_position(hp.id, reason).await {
                    Ok(c) => {
                        hedged_closed += 1;
                        covered_perp_legs.insert((c.short_venue(), c.symbol.to_uppercase()));
                        if c.long_instrument == InstrumentType::Perp {
                            covered_perp_legs.insert((c.exchange, c.symbol.to_uppercase()));
                        }
                        closed_orders.push(format!("{} {} 期现双腿平仓", c.exchange, c.symbol));
                    }
                    Err(e) => errors.push(format!("{} {} 期现平仓失败: {}", hp.exchange, hp.symbol, e)),
                }
            }
        }
        (hedged_closed, closed_orders, errors, covered_perp_legs)
    }

    fn archive_and_refresh_perp_ledger(
        &self,
        exchanges: &[ExchangeId],
        sym_filter: &[String],
        excluded_perp_legs: &std::collections::HashSet<(ExchangeId, String)>,
        reason: &str,
        is_live: bool,
    ) -> (usize, Vec<String>) {
        let mut archived_count = 0usize;
        let mut notes = Vec::new();
        for &ex in exchanges {
            let archived = if sym_filter.is_empty() {
                self.exchange_ledger
                    .archive_manual_closed_positions(ex, None, reason)
            } else {
                sym_filter
                    .iter()
                    .filter(|s| !excluded_perp_legs.contains(&(ex, s.to_uppercase())))
                    .flat_map(|s| {
                        self.exchange_ledger
                            .archive_manual_closed_positions(ex, Some(s), reason)
                    })
                    .collect()
            };
            if !is_live {
                for a in &archived {
                    if excluded_perp_legs.contains(&(a.exchange, a.symbol.to_uppercase())) {
                        continue;
                    }
                    archived_count += 1;
                    notes.push(format!(
                        "{} {} {} {}",
                        a.exchange.as_str().to_uppercase(),
                        a.symbol,
                        a.direction,
                        a.closed_qty
                    ));
                }
            }
            let signed = self.exchange_ledger.signed_perp_positions_by_exchange(ex);
            self.portfolio.replace_exchange_perp_positions(ex, signed);
        }
        (archived_count, notes)
    }

    /// 按策略实例范围平掉单笔或全部在途合约/对冲仓位：
    /// 实盘模式或外部工作节点持有租约时，管控面严格遵守「零直接下单」铁律——立即冻结新单并向工作节点下推 `< 5ms` `UnwindPositions` 平仓指令；
    /// 仅在纯本地无工作节点的模拟盘模式下执行本地纸面归档。
    pub async fn close_strategy_positions(
        &self,
        inst: &StrategyInstance,
        target_ex: Option<ExchangeId>,
        target_sym: Option<&str>,
        hedged_id: Option<Uuid>,
        reason: &str,
    ) -> serde_json::Value {
        if self.should_delegate_instance_orders_to_worker(&inst.instance_id) {
            return self
                .delegate_strategy_unwind_to_worker(
                    inst,
                    target_ex,
                    target_sym.map(str::to_uppercase),
                    true,
                    false,
                    reason,
                )
                .await;
        }

        let exchanges: Vec<ExchangeId> = match target_ex {
            Some(ex) => vec![ex],
            None => self.resolve_instance_exchanges(inst),
        };
        let sym_filter: Vec<String> = match target_sym.map(str::trim).filter(|s| !s.is_empty()) {
            Some(s) => vec![s.to_uppercase()],
            None => inst.symbols.iter().map(|s| s.to_uppercase()).collect(),
        };
        let (hedged_closed, mut closed_orders, errors, covered_perp_legs) = self
            .close_matching_hedged_positions(
                &inst.instance_id,
                &exchanges,
                &sym_filter,
                hedged_id,
                reason,
            )
            .await;

        let mut perp_closed = 0usize;
        if hedged_id.is_none() {
            let scoped_sym_filter: Vec<String> = if target_sym.is_some() {
                sym_filter
            } else {
                let mut owned_syms: Vec<String> = self
                    .build_strategy_detail_ledger(inst)["open_perp_positions"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|p| p["symbol"].as_str().map(|s| s.to_uppercase()))
                    .collect();
                owned_syms.sort();
                owned_syms.dedup();
                owned_syms
            };
            if !scoped_sym_filter.is_empty() {
                let (paper_cnt, paper_notes) = self.archive_and_refresh_perp_ledger(
                    &exchanges,
                    &scoped_sym_filter,
                    &covered_perp_legs,
                    reason,
                    false,
                );
                perp_closed += paper_cnt;
                closed_orders.extend(paper_notes);
            }
        }
        self.publish_rcu_snapshot();
        let (remaining_open_positions, remaining_open_orders) =
            self.count_scoped_open_positions_and_orders(inst, target_ex, target_sym, true);
        let verified_flat =
            errors.is_empty() && remaining_open_positions == 0 && remaining_open_orders == 0;
        serde_json::json!({
            "perp_closed": perp_closed,
            "hedged_closed": hedged_closed,
            "total_closed": perp_closed + hedged_closed,
            "closed_orders": closed_orders,
            "errors": errors,
            "delegated_to_worker": false,
            "verified_flat": verified_flat,
            "strategy_stopped": false,
            "remaining_open_positions": remaining_open_positions,
            "remaining_open_orders": remaining_open_orders,
        })
    }

    pub(super) fn should_delegate_instance_orders_to_worker(&self, _instance_id: &str) -> bool {
        self.should_delegate_live_orders_to_worker()
    }

    /// 统计策略实例在可选 `(交易所, 币对)` 过滤范围内的剩余在途实仓/对冲仓数量与交易所未结挂单数量。
    fn count_scoped_open_positions_and_orders(
        &self,
        inst: &StrategyInstance,
        target_ex: Option<ExchangeId>,
        target_sym: Option<&str>,
        check_perp: bool,
    ) -> (usize, usize) {
        let detail_ledger = self.build_strategy_detail_ledger(inst);
        let matches_filter = |item: &serde_json::Value| -> bool {
            let ex_ok = target_ex.is_none_or(|ex| {
                item.get("exchange")
                    .and_then(|v| v.as_str())
                    .is_some_and(|s| s.eq_ignore_ascii_case(ex.as_str()))
            });
            let sym_ok = target_sym
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .is_none_or(|sym| {
                    item.get("symbol")
                        .and_then(|v| v.as_str())
                        .is_some_and(|s| s.eq_ignore_ascii_case(sym))
                });
            ex_ok && sym_ok
        };
        let open_positions = if check_perp {
            let perps = detail_ledger["open_perp_positions"]
                .as_array()
                .map(|arr| arr.iter().filter(|item| matches_filter(item)).count())
                .unwrap_or(0);
            let hedges = detail_ledger["open_hedged_positions"]
                .as_array()
                .map(|arr| arr.iter().filter(|item| matches_filter(item)).count())
                .unwrap_or(0);
            perps + hedges
        } else {
            0
        };
        let open_orders = detail_ledger["order_history"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter(|item| {
                        if !matches_filter(item) {
                            return false;
                        }
                        let st = item
                            .get("status")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_ascii_uppercase();
                        matches!(
                            st.as_str(),
                            "NEW"
                                | "OPEN"
                                | "PARTIALLY_FILLED"
                                | "LIVE"
                                | "RESTING"
                                | "ACCEPTED"
                                | "PENDING"
                        )
                    })
                    .count()
            })
            .unwrap_or(0);
        (open_positions, open_orders)
    }

    /// 立即向策略绑定的实盘交易所账户拉取权威仓位与未结挂单状态，验证策略范围内持仓与挂单均已归零（存在短时最终一致性延迟时自动重试一次）。
    async fn sync_scoped_instance_ledger_and_verify_flat(
        &self,
        inst: &StrategyInstance,
        target_ex: Option<ExchangeId>,
        target_sym: Option<&str>,
        check_perp: bool,
    ) -> (bool, usize, usize, Vec<String>) {
        let (scoped_accounts, exclusively_owned_by_others) =
            self.resolve_instance_account_boundaries(inst);
        let exchanges = match target_ex {
            Some(ex) => vec![ex],
            None => self.resolve_instance_exchanges(inst),
        };
        let live_accs: Vec<crate::accounts::ExchangeAccount> = self
            .account_registry
            .list()
            .into_iter()
            .filter(|a| {
                if !a.enabled
                    || a.environment == crate::accounts::AccountEnvironment::LocalPaper
                    || !a.has_api_credentials()
                    || !exchanges.contains(&a.exchange)
                {
                    return false;
                }
                let norm = a.account_id.trim().to_lowercase();
                if !scoped_accounts.is_empty() {
                    scoped_accounts.contains(&norm)
                } else {
                    !exclusively_owned_by_others.contains(&norm)
                }
            })
            .collect();

        if live_accs.is_empty() {
            let (open_pos, open_ord) =
                self.count_scoped_open_positions_and_orders(inst, target_ex, target_sym, check_perp);
            return (open_pos == 0 && open_ord == 0, open_pos, open_ord, Vec::new());
        }

        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_millis(4500))
            .build()
            .unwrap_or_default();
        let exec_hint_syms = self.collect_recent_execution_symbols();
        let wallet_views = self.portfolio.snapshot_wallets(&self.store);
        let mut last_sync_errors = Vec::new();
        let mut last_open_pos = 0usize;
        let mut last_open_ord = 0usize;

        for attempt in 0..2 {
            if attempt > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(600)).await;
            }
            let had_prior_sync = self.exchange_ledger.snapshot(0, 0).last_synced_at_ms > 0;
            let settlement = self.exchange_ledger.settlement_scope(&live_accs);
            let mut sync_errors = Vec::new();
            let mut synced_exchanges = std::collections::HashSet::new();
            for acc in &live_accs {
                let Ok((key, sec, pass)) =
                    self.account_registry.decrypt_credentials(&acc.account_id)
                else {
                    sync_errors.push(format!("账户 {} 凭据解密失败，无法向交易所确认空仓", acc.account_id));
                    continue;
                };
                let mut hints = self.exchange_ledger.known_symbols_for_account(&acc.account_id);
                for sym in inst.symbols.iter().chain(exec_hint_syms.iter()) {
                    if !hints.contains(sym) {
                        hints.push(sym.clone());
                    }
                }
                let spot_assets: Vec<String> = wallet_views
                    .iter()
                    .find(|w| w.exchange == acc.exchange)
                    .map(|w| w.spot_balances.keys().cloned().collect())
                    .unwrap_or_default();
                let query = crate::execution::exchange_ledger::ExchangeLedgerQuery {
                    account_id: &acc.account_id,
                    wallet: crate::execution::live::WalletBalanceQuery {
                        exchange: acc.exchange,
                        is_testnet: acc.environment
                            == crate::accounts::AccountEnvironment::ExchangeTestnet,
                        api_key: &key,
                        api_secret: &sec,
                        passphrase: &pass,
                        clock_offset_ms: acc.clock_offset_ms,
                    },
                    hint_symbols: &hints,
                    spot_assets: &spot_assets,
                };
                self.exchange_ledger
                    .sync_account(&client, &query, &settlement)
                    .await;
            }
            self.exchange_ledger.publish_settlement(settlement);
            let snap = self.exchange_ledger.snapshot(0, 0);
            for acc in &live_accs {
                match snap
                    .account_statuses
                    .iter()
                    .find(|s| s.account_id == acc.account_id)
                {
                    Some(st) if st.sync_ok => {
                        synced_exchanges.insert(acc.exchange);
                    }
                    Some(st) => {
                        sync_errors.push(format!(
                            "交易所账本确认失败 ({} / {}): {}",
                            acc.exchange.as_str().to_uppercase(),
                            acc.account_id,
                            st.error_message.as_deref().unwrap_or("sync_ok=false")
                        ));
                    }
                    None => {
                        sync_errors.push(format!(
                            "交易所账本无状态回执 ({} / {})",
                            acc.exchange.as_str().to_uppercase(),
                            acc.account_id
                        ));
                    }
                }
            }
            if !synced_exchanges.is_empty() {
                self.reconcile_portfolio_and_positions_from_ledger(
                    &synced_exchanges,
                    &[],
                    had_prior_sync,
                    chrono::Utc::now().timestamp_millis(),
                );
            }
            self.publish_rcu_snapshot();
            let (open_pos, open_ord) =
                self.count_scoped_open_positions_and_orders(inst, target_ex, target_sym, check_perp);
            last_open_pos = open_pos;
            last_open_ord = open_ord;
            last_sync_errors = sync_errors;
            if last_sync_errors.is_empty() && open_pos == 0 && open_ord == 0 {
                return (true, 0, 0, Vec::new());
            }
            if !last_sync_errors.is_empty() {
                break;
            }
        }
        (false, last_open_pos, last_open_ord, last_sync_errors)
    }

    pub(super) async fn delegate_strategy_unwind_to_worker(
        &self,
        inst: &StrategyInstance,
        target_ex: Option<ExchangeId>,
        target_sym: Option<String>,
        close_perp: bool,
        liquidate_spot: bool,
        reason: &str,
    ) -> serde_json::Value {
        let _ = self
            .rule_engine
            .set_instance_pause_new_orders_with_cause(
                &inst.instance_id,
                true,
                Some(crate::rules::PauseNewOrdersCause::ManualPositionUnwind),
            );
        let _ = self.reconcile_subscriptions();

        let scoped_account_id = target_ex.and_then(|ex| {
            let leased = self.fleet.leased_accounts_for_instance(&inst.instance_id);
            inst.account_ids
                .iter()
                .chain(leased.iter())
                .find(|aid| {
                    self.account_registry
                        .get(aid)
                        .is_some_and(|a| a.exchange == ex && a.enabled)
                })
                .cloned()
        });
        let (target_node, cmd_id) = self.fleet.enqueue_strategy_unwind(
            &inst.instance_id,
            scoped_account_id,
            target_ex,
            target_sym.clone(),
            close_perp,
            liquidate_spot,
            dec!(50),
            reason,
        );
        self.publish_rcu_snapshot();

        let ack_opt = if target_node.is_some() {
            self.fleet
                .await_command_ack(cmd_id, std::time::Duration::from_secs(10))
                .await
        } else {
            None
        };
        let (exchange_flat, remaining_open_positions, remaining_open_orders, mut errors) = self
            .sync_scoped_instance_ledger_and_verify_flat(
                inst,
                target_ex,
                target_sym.as_deref(),
                close_perp,
            )
            .await;

        let worker_ack_received = ack_opt.is_some();
        let worker_ack_success = ack_opt.as_ref().is_some_and(|a| a.success);
        let closed_legs = ack_opt.as_ref().map(|a| a.closed_legs_count).unwrap_or(0);
        let canceled_orders = ack_opt
            .as_ref()
            .map(|a| a.canceled_orders_count)
            .unwrap_or(0);

        let verified_flat = match &target_node {
            Some(nid) => {
                if !worker_ack_received {
                    errors.push(format!(
                        "等待工作节点 {} 平仓执行回执超时 ({})",
                        nid, cmd_id
                    ));
                } else if !worker_ack_success {
                    let msg = ack_opt
                        .as_ref()
                        .map(|a| a.message.as_str())
                        .unwrap_or("worker reported failure");
                    errors.push(format!("工作节点 {} 平仓未完全成功: {}", nid, msg));
                }
                worker_ack_success && exchange_flat
            }
            None => {
                if inst.enabled || !exchange_flat {
                    errors.push(format!(
                        "当前无在线执行节点持有该策略租约，已冻结新开仓并挂起平仓指令 ({})",
                        cmd_id
                    ));
                }
                !inst.enabled && exchange_flat
            }
        };
        if remaining_open_positions > 0 || remaining_open_orders > 0 {
            errors.push(format!(
                "交易所账本核验仍有未清空头寸或挂单（剩余实仓 {} 笔 / 活跃挂单 {} 笔）",
                remaining_open_positions, remaining_open_orders
            ));
        }

        let note = if verified_flat {
            format!(
                "交易所已确认策略范围内持仓与挂单归零（节点平仓腿 {}，撤单 {}）",
                closed_legs, canceled_orders
            )
        } else {
            match &target_node {
                Some(nid) => format!(
                    "已冻结新单并向工作节点 {} 下发 UnwindPositions 指令 ({})，但尚未确认完全空仓",
                    nid, cmd_id
                ),
                None => format!(
                    "已冻结新单并挂起 UnwindPositions 指令 ({})，待工作节点重连即刻执行",
                    cmd_id
                ),
            }
        };
        serde_json::json!({
            "delegated_to_worker": true,
            "target_worker_node_id": target_node,
            "command_id": cmd_id,
            "worker_ack_received": worker_ack_received,
            "worker_ack_success": worker_ack_success,
            "verified_flat": verified_flat,
            "strategy_stopped": false,
            "remaining_open_positions": remaining_open_positions,
            "remaining_open_orders": remaining_open_orders,
            "canceled_orders_count": canceled_orders,
            "perp_closed": closed_legs,
            "hedged_closed": 0,
            "total_closed": closed_legs,
            "sold_count": 0,
            "total_sold_usd": Decimal::ZERO,
            "closed_orders": [note.clone()],
            "sold_items": [],
            "skipped_notes": [note],
            "errors": errors,
        })
    }

    /// 计算指定策略实例在某交易所、某币种上经成交归因确认的自有净买入现货库存上限（杜绝单策略止损清仓越界抛售或误显账户底仓）。
    fn compute_strategy_owned_spot_cap(
        &self,
        inst: &StrategyInstance,
        ex: ExchangeId,
        asset: &str,
    ) -> Option<(Option<String>, Decimal)> {
        let dedicated_acc = inst
            .account_ids
            .iter()
            .filter_map(|aid| self.account_registry.get(aid))
            .find(|acc| acc.exchange == ex && acc.enabled);

        let mut tracked_net_spot = Decimal::ZERO;
        for exec in self.collect_instance_executions(&inst.instance_id) {
            for leg in exec.leg_results.iter().chain(exec.rollback_results.iter()) {
                if !leg.success
                    || leg.exchange != ex
                    || leg.instrument != InstrumentType::Spot
                    || leg.filled_qty <= Decimal::ZERO
                {
                    continue;
                }
                if let Some((base, _)) = crate::types::split_symbol(&leg.symbol.to_uppercase()) {
                    if base == asset {
                        match leg.side {
                            crate::types::Side::Buy => {
                                tracked_net_spot +=
                                    (leg.filled_qty - leg.fee_in_base_qty).max(Decimal::ZERO);
                            }
                            crate::types::Side::Sell => {
                                tracked_net_spot -= leg.filled_qty;
                            }
                        }
                    }
                }
            }
        }
        tracked_net_spot = tracked_net_spot.max(Decimal::ZERO);
        if tracked_net_spot <= Decimal::ZERO {
            return None;
        }

        if let Some(acc) = dedicated_acc {
            let sub_hydrated = self.portfolio.is_subaccount_hydrated(&acc.account_id, ex);
            let avail_bal = if sub_hydrated {
                self.portfolio
                    .spot_balance_for_account(&acc.account_id, ex, asset)
            } else {
                self.portfolio.spot_balance(ex, asset)
            };
            let capped = avail_bal.min(tracked_net_spot);
            return (capped > Decimal::ZERO).then_some((Some(acc.account_id), capped));
        }

        // 未绑定独占子账户（共享主账户池）：仅允许卖出或展示该策略自身成交记录确认累积的净现货数量。
        let shared_bal = self.portfolio.spot_balance(ex, asset);
        let capped = shared_bal.min(tracked_net_spot);
        (capped > Decimal::ZERO).then_some((None, capped))
    }

    async fn liquidate_single_spot_balance_paper(
        &self,
        inst: &StrategyInstance,
        ex: ExchangeId,
        asset: &str,
    ) -> Option<Result<(Decimal, String), (bool, String)>> {
        use crate::execution::ExchangeExecutor;
        use crate::types::{OrderRequest, OrderType, Side};

        let Some((_scoped_acc_opt, raw_bal)) = self.compute_strategy_owned_spot_cap(inst, ex, asset)
        else {
            return Some(Err((
                false,
                format!(
                    "{} {} 处于共享账户池且当前策略无独立归因净现货库存，已安全跳过（保护同所其他策略底仓）",
                    ex.as_str().to_uppercase(),
                    asset
                ),
            )));
        };
        if raw_bal <= Decimal::ZERO {
            return None;
        }
        let pair = format!("{}/USDT", asset);
        let qty = match self.catalog.get(ex, &pair, InstrumentType::Spot) {
            Some(spec) if spec.qty_step > Decimal::ZERO => {
                (raw_bal / spec.qty_step).floor() * spec.qty_step
            }
            _ => raw_bal.round_dp(6),
        };
        let est_px = self.store.estimate_usd_price(asset).unwrap_or(Decimal::ZERO);
        if qty <= Decimal::ZERO || (!est_px.is_zero() && qty * est_px < dec!(1.0)) {
            return Some(Err((
                false,
                format!(
                    "{} {} 策略归属余额 {} 低于最小可卖门槛，已跳过",
                    ex.as_str().to_uppercase(),
                    asset,
                    raw_bal.round_dp(6)
                ),
            )));
        }
        let req = OrderRequest {
            client_order_id: format!(
                "sell-{}-{}",
                asset.to_lowercase(),
                Utc::now().timestamp_millis() % 1_000_000
            ),
            exchange: ex,
            symbol: pair,
            instrument: InstrumentType::Spot,
            side: Side::Sell,
            order_type: OrderType::Market,
            quantity: qty,
            limit_price: (est_px > Decimal::ZERO).then_some(est_px),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: Decimal::ONE,
        };
        let res = self.paper_executor.execute_order(0, req).await;
        if res.success {
            let proceeds = (res.filled_qty * res.avg_fill_price).round_dp(2);
            Some(Ok((
                proceeds,
                format!(
                    "{} 卖出 {} {} @ ${:.4} (约 ${:.2})",
                    ex.as_str().to_uppercase(),
                    res.filled_qty.normalize(),
                    asset,
                    res.avg_fill_price,
                    proceeds
                ),
            )))
        } else {
            Some(Err((
                true,
                format!(
                    "{} 卖出 {} 失败: {}",
                    ex.as_str().to_uppercase(),
                    asset,
                    res.error.unwrap_or_else(|| "unknown error".to_string())
                ),
            )))
        }
    }

    /// 按策略实例范围执行单币种或全部非稳定币现货余额卖出：
    /// 实盘模式或存在租约工作节点时严禁管控面依据 60 条环形队列越界抛售账户全量底仓，而是立即冻结新单并向工作节点下发 `UnwindPositions`；
    /// 仅在纯离线模拟盘（`ExecutionMode::Paper` 且无工作节点）执行本地纸面市价卖出。
    pub async fn sell_strategy_spot_inventory(
        &self,
        inst: &StrategyInstance,
        target_ex: Option<ExchangeId>,
        target_asset: Option<&str>,
    ) -> serde_json::Value {
        const STABLE_QUOTES: &[&str; 4] = &["USDT", "USDC", "FDUSD", "BUSD"];
        if self.should_delegate_instance_orders_to_worker(&inst.instance_id) {
            let sym_opt = target_asset
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_uppercase)
                .filter(|up| !STABLE_QUOTES.contains(&up.as_str()))
                .map(|up| format!("{up}/USDT"));
            return self
                .delegate_strategy_unwind_to_worker(
                    inst,
                    target_ex,
                    sym_opt,
                    false,
                    true,
                    "Manual operator spot inventory unwind via Admin Console",
                )
                .await;
        }

        let exchanges: Vec<ExchangeId> = match target_ex {
            Some(ex) => vec![ex],
            None => self.resolve_instance_exchanges(inst),
        };
        let mut target_assets: Vec<String> = Vec::new();
        if let Some(a) = target_asset.map(str::trim).filter(|s| !s.is_empty()) {
            let up = a.to_uppercase();
            if !STABLE_QUOTES.contains(&up.as_str()) {
                target_assets.push(up);
            }
        } else {
            for sym in &inst.symbols {
                if let Some((b, _)) = crate::types::split_symbol(&sym.to_uppercase()) {
                    if !STABLE_QUOTES.contains(&b) && !target_assets.iter().any(|x| x == b) {
                        target_assets.push(b.to_string());
                    }
                }
            }
        }

        let mut sold_items = Vec::new();
        let mut skipped_notes = Vec::new();
        let mut errors = Vec::new();
        let mut total_sold_usd = Decimal::ZERO;

        for &ex in &exchanges {
            for asset in &target_assets {
                match self
                    .liquidate_single_spot_balance_paper(inst, ex, asset)
                    .await
                {
                    Some(Ok((proceeds, msg))) => {
                        total_sold_usd += proceeds;
                        sold_items.push(msg);
                    }
                    Some(Err((true, err_msg))) => errors.push(err_msg),
                    Some(Err((false, skip_msg))) => skipped_notes.push(skip_msg),
                    None => {}
                }
            }
        }
        self.publish_rcu_snapshot();
        serde_json::json!({
            "sold_count": sold_items.len(),
            "total_sold_usd": total_sold_usd.round_dp(2),
            "sold_items": sold_items,
            "skipped_notes": skipped_notes,
            "errors": errors,
            "delegated_to_worker": false,
        })
    }

    /// 计算单个实盘策略实例当前关联在途仓位的数量与合计浮动净盈亏 `(open_positions_count, open_unrealized_pnl_usd)`：
    /// 1. 严格按策略绑定/获配的 `account_id` + `symbols` + `exchanges` 隔离边界过滤，绝不串入同所其他子账户盈亏；
    /// 2. 对冲头寸同时计量「多头现货/合约腿浮盈亏 + 空头永续腿浮盈亏」，并将已纳入 `HedgedPosition` 估值的永续腿从 `exchange_ledger.positions` 中剔除防双倍重复累加。
    pub fn compute_instance_open_position_metrics(&self, inst: &StrategyInstance) -> (usize, Decimal) {
        if !matches!(
            inst.stage,
            InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
        ) {
            return (0, Decimal::ZERO);
        }
        let exchanges = self.resolve_instance_exchanges(inst);
        let sym_set: std::collections::HashSet<String> = inst
            .symbols
            .iter()
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty())
            .collect();
        let (scoped_accounts, exclusively_owned_by_others) =
            self.resolve_instance_account_boundaries(inst);

        let match_ex_sym = |ex: ExchangeId, sym: &str| {
            exchanges.contains(&ex) && (sym_set.is_empty() || sym_set.contains(&sym.to_uppercase()))
        };
        let match_account = |acc_id: &str| {
            let norm = acc_id.trim().to_lowercase();
            if !scoped_accounts.is_empty() {
                scoped_accounts.contains(&norm)
            } else {
                !exclusively_owned_by_others.contains(&norm)
            }
        };

        let mut covered_perp_qty: std::collections::HashMap<(ExchangeId, String), Decimal> =
            std::collections::HashMap::new();
        let mut hedged_upnl = Decimal::ZERO;
        let mut open_count = 0usize;
        for hp in self.position_mgr.all_positions() {
            if hp.status != crate::positions::PositionStatus::Open {
                continue;
            }
            let owner_ok = hp
                .opening_strategy_ids
                .iter()
                .any(|id| id == &inst.instance_id);
            if !owner_ok || !match_ex_sym(hp.exchange, &hp.symbol) {
                continue;
            }
            open_count += 1;
            hedged_upnl += self.value_dual_leg_hedged_position(&hp);
            let sym_up = hp.symbol.to_uppercase();
            *covered_perp_qty
                .entry((hp.short_venue(), sym_up.clone()))
                .or_insert(Decimal::ZERO) += hp.base_qty.abs();
            if hp.long_instrument == InstrumentType::Perp {
                *covered_perp_qty
                    .entry((hp.exchange, sym_up))
                    .or_insert(Decimal::ZERO) += hp.base_qty.abs();
            }
        }

        // 无候选永续在途持仓时直接返回，避免高频快照路径重复克隆订单/成交并重建全量归因索引。
        let pos_only = self.exchange_ledger.snapshot(0, 0);
        let has_candidate_perp = pos_only.positions.iter().any(|p| {
            p.quantity.abs() > Decimal::ZERO
                && match_ex_sym(p.exchange, &p.symbol)
                && match_account(&p.account_id)
        });
        if !has_candidate_perp {
            return (open_count, hedged_upnl.round_dp(4));
        }

        let market_fills = self.cached_attributed_market_fills();
        let mut residual_upnl = Decimal::ZERO;
        for p in &pos_only.positions {
            if !match_ex_sym(p.exchange, &p.symbol) || !match_account(&p.account_id) {
                continue;
            }
            let owner = strategy_records::resolve_open_position_owner(
                &p.account_id,
                p.exchange,
                p.instrument,
                &p.symbol,
                &market_fills,
            );
            if owner.as_deref() != Some(inst.instance_id.as_str()) {
                continue;
            }
            let sym_up = p.symbol.to_uppercase();
            let pos_qty = p.quantity.abs();
            if pos_qty <= Decimal::ZERO {
                continue;
            }
            let covered = covered_perp_qty
                .get_mut(&(p.exchange, sym_up.clone()))
                .map(|rem| {
                    let used = (*rem).min(pos_qty);
                    *rem = (*rem - used).max(Decimal::ZERO);
                    used
                })
                .unwrap_or(Decimal::ZERO);
            let uncovered_qty = (pos_qty - covered).max(Decimal::ZERO);
            if uncovered_qty <= dec!(0.0000001) {
                continue;
            }
            open_count += 1;
            let ratio = uncovered_qty / pos_qty;
            residual_upnl += p.unrealized_pnl_usd * ratio;

            // 若当前策略属于期现双腿模型（Spot + Short Perp），而远端工作节点开出的对冲仓位尚未录入本地 PositionManager，
            // 同步估值同子账户下对应的多头现货腿浮盈亏，防止只计空头合约腿单边浮亏！
            if inst.archetype.uses_spot()
                && inst.archetype.uses_perp()
                && p.direction.eq_ignore_ascii_case("SHORT")
                && p.entry_price > Decimal::ZERO
            {
                residual_upnl += self.estimate_paired_spot_hedge_upnl(inst, p, uncovered_qty);
            }
        }

        (open_count, (hedged_upnl + residual_upnl).round_dp(4))
    }

    /// 计算单个实盘策略实例当前关联在途仓位的合计浮动净盈亏（委托 `compute_instance_open_position_metrics`）。
    pub fn compute_instance_open_unrealized_pnl(&self, inst: &StrategyInstance) -> Decimal {
        self.compute_instance_open_position_metrics(inst).1
    }

    /// 统一填充单策略运行实况视图的在途持仓数、实时浮盈亏、亏损保护水位与规范化状态码。
    pub fn enrich_instance_monitor_view(
        &self,
        inst: &StrategyInstance,
        lv: &mut crate::rules::InstanceLiveMonitorView,
        pool_conflicts: &[crate::fleet::StrategyPoolConflict],
    ) {
        let (open_cnt, open_upnl) = self.compute_instance_open_position_metrics(inst);
        lv.open_positions_count = open_cnt;
        lv.unrealized_pnl_usd = open_upnl;
        lv.current_tracked_loss_usd = inst.current_tracked_loss_usd(open_upnl);
        if lv.kline_profile.is_none() {
            lv.kline_profile = self.build_oms_live_kline_profile(inst);
        }
        self.enrich_instance_live_status(lv, pool_conflicts);
    }

    fn value_dual_leg_hedged_position(&self, hp: &HedgedPosition) -> Decimal {
        if hp.base_qty <= Decimal::ZERO
            || hp.entry_spot_price <= Decimal::ZERO
            || hp.entry_perp_price <= Decimal::ZERO
        {
            return hp.net_pnl_usd;
        }
        let cur_long_px = self
            .store
            .get_book(hp.exchange, &hp.symbol, hp.long_instrument)
            .and_then(|b| b.mid_price())
            .filter(|px| *px > Decimal::ZERO)
            .unwrap_or(hp.current_spot_price);
        let cur_short_px = self
            .store
            .get_book(hp.short_venue(), &hp.symbol, InstrumentType::Perp)
            .and_then(|b| b.mid_price())
            .filter(|px| *px > Decimal::ZERO)
            .unwrap_or(hp.current_perp_price);
        if cur_long_px <= Decimal::ZERO || cur_short_px <= Decimal::ZERO {
            return hp.net_pnl_usd;
        }
        let long_upnl = (cur_long_px - hp.entry_spot_price) * hp.base_qty;
        let short_upnl = (hp.entry_perp_price - cur_short_px) * hp.base_qty;
        long_upnl + short_upnl + hp.accrued_funding_usd - hp.total_fees_usd
    }

    fn estimate_paired_spot_hedge_upnl(
        &self,
        inst: &StrategyInstance,
        perp_pos: &crate::types::ExchangeSyncedPosition,
        uncovered_perp_qty: Decimal,
    ) -> Decimal {
        let upper_sym = perp_pos.symbol.to_uppercase();
        let Some((base, _)) = crate::types::split_symbol(&upper_sym) else {
            return Decimal::ZERO;
        };
        let spot_qty = if self
            .portfolio
            .is_subaccount_hydrated(&perp_pos.account_id, perp_pos.exchange)
        {
            self.portfolio
                .spot_balance_for_account(&perp_pos.account_id, perp_pos.exchange, base)
        } else {
            self.portfolio.spot_balance(perp_pos.exchange, base)
        };
        let hedged_spot_qty = spot_qty.min(uncovered_perp_qty);
        if hedged_spot_qty <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let spot_mark = self
            .store
            .get_book(perp_pos.exchange, &perp_pos.symbol, InstrumentType::Spot)
            .and_then(|b| b.mid_price())
            .or_else(|| self.store.estimate_usd_price(base))
            .filter(|px| *px > Decimal::ZERO)
            .unwrap_or(perp_pos.mark_price);
        if spot_mark <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let entry_px = self
            .resolve_attributed_spot_entry_price(&inst.instance_id, perp_pos.exchange, base)
            .unwrap_or(perp_pos.entry_price);
        (spot_mark - entry_px) * hedged_spot_qty
    }

    fn resolve_attributed_spot_entry_price(
        &self,
        instance_id: &str,
        ex: ExchangeId,
        base_asset: &str,
    ) -> Option<Decimal> {
        let mut total_qty = Decimal::ZERO;
        let mut total_cost = Decimal::ZERO;
        for exec in self.collect_instance_executions(instance_id) {
            for leg in &exec.leg_results {
                if leg.success
                    && leg.exchange == ex
                    && leg.instrument == InstrumentType::Spot
                    && leg.side == crate::types::Side::Buy
                    && leg.filled_qty > Decimal::ZERO
                    && leg.avg_fill_price > Decimal::ZERO
                    && crate::types::split_symbol(&leg.symbol.to_uppercase())
                        .is_some_and(|(b, _)| b == base_asset)
                {
                    total_qty += leg.filled_qty;
                    total_cost += leg.filled_qty * leg.avg_fill_price;
                }
            }
        }
        (total_qty > Decimal::ZERO).then(|| total_cost / total_qty)
    }

    /// 逐一巡检全部已启用且配置了独立亏损保护（`max_loss_usd > 0`）的策略实例；超限时仅自动停止该策略并按配置平仓/卖出现货，不影响其他策略。
    pub async fn evaluate_all_strategies_loss_protection(&self) -> Vec<String> {
        let now_ms = Utc::now().timestamp_millis();
        let mut tripped_ids = Vec::new();
        for inst in self.rule_engine.list_instances() {
            if !inst.enabled || inst.max_loss_usd <= Decimal::ZERO {
                continue;
            }
            let open_upnl = self.compute_instance_open_unrealized_pnl(&inst);
            let cur_loss = inst.current_tracked_loss_usd(open_upnl);
            if cur_loss < inst.max_loss_usd {
                continue;
            }
            let realized_cycle =
                (inst.realized_pnl_usd - inst.loss_guard_baseline_pnl_usd).round_dp(4);
            let is_live_stage = matches!(
                inst.stage,
                InstanceLifecycleStage::CanaryLive | InstanceLifecycleStage::ProductionLive
            );
            let do_unwind = is_live_stage
                && inst.loss_protection_action == crate::rules::LossProtectionAction::StopAndUnwind;
            let action_note = if do_unwind {
                "已自动停止该策略并执行平仓止损"
            } else {
                "已自动停止该策略（保留在途持仓）"
            };
            let reason = format!(
                "触发单策略亏损保护：本周期净亏损 -${:.4}（已实现 ${:.4} + 在途浮盈亏 ${:.4}）达到保护阈值 ${:.2}，{}",
                cur_loss, realized_cycle, open_upnl, inst.max_loss_usd, action_note
            );
            if do_unwind && self.should_delegate_instance_orders_to_worker(&inst.instance_id) {
                let _ = self
                    .delegate_strategy_unwind_to_worker(
                        &inst,
                        None,
                        None,
                        inst.archetype.uses_perp(),
                        inst.archetype.uses_spot(),
                        "触发单策略亏损保护自动平仓",
                    )
                    .await;
            }
            let Some(tripped_inst) =
                self.rule_engine
                    .trip_instance_loss_guard(&inst.instance_id, reason.clone(), now_ms)
            else {
                continue;
            };
            let _ = self.reconcile_subscriptions();
            if do_unwind && !self.should_delegate_instance_orders_to_worker(&tripped_inst.instance_id) {
                let _ = self
                    .close_strategy_positions(
                        &tripped_inst,
                        None,
                        None,
                        None,
                        "触发单策略亏损保护自动平仓",
                    )
                    .await;
                if tripped_inst.archetype.uses_spot() {
                    let _ = self
                        .sell_strategy_spot_inventory(&tripped_inst, None, None)
                        .await;
                }
            }
            self.fleet.notify_control_change();
            self.audit_store.record(
                "system_risk_guard",
                "risk",
                "strategy_loss_protection_tripped",
                format!("Strategy '{}' ({}) — {}", tripped_inst.name, tripped_inst.instance_id, reason),
                self.config_mgr.version(),
            );
            self.alert_mgr.emit(
                AlertSeverity::Critical,
                "strategy_loss_guard",
                format!("单策略亏损保护触发：{}", tripped_inst.name),
                reason,
            );
            tripped_ids.push(tripped_inst.instance_id);
        }
        if !tripped_ids.is_empty() {
            self.publish_rcu_snapshot();
        }
        tripped_ids
    }

    /// 同步单个交易所或并发全量同步 5 家交易所的活跃币对、下单精度及单币种充提状态，并立即重算行情订阅集合。
    pub async fn sync_exchange_catalog(
        &self,
        target: Option<ExchangeId>,
    ) -> Vec<crate::catalog::VenueCatalogSyncStatus> {
        let targets: Vec<ExchangeId> = match target {
            Some(ex) => vec![ex],
            None => ExchangeId::ALL.to_vec(),
        };
        let futs = targets.into_iter().map(|ex| {
            let creds = self.resolve_venue_sync_credentials(ex);
            let cat = self.catalog.clone();
            let st = self.store.clone();
            async move { cat.sync_single_venue(ex, creds.as_ref(), Some(&st)).await }
        });
        let statuses = futures_util::future::join_all(futs).await;
        let _ = self.reconcile_subscriptions();
        self.publish_rcu_snapshot();
        statuses
    }

    /// 提取当前所有套利规则涉及的交易对与基础/计价币种集合，用于目录检索置顶排序。
    pub fn active_rule_symbols_and_assets(
        &self,
    ) -> (
        std::collections::HashSet<String>,
        std::collections::HashSet<String>,
    ) {
        let mut syms = std::collections::HashSet::new();
        let mut assets = std::collections::HashSet::new();
        for r in self.rule_engine.list_rules() {
            let s = r.symbol.to_uppercase();
            if let Some((b, q)) = crate::types::split_symbol(&s) {
                assets.insert(b.to_string());
                assets.insert(q.to_string());
            }
            syms.insert(s);
        }
        (syms, assets)
    }

    /// Evaluates total portfolio NAV drawdown using `total_protected_nav_usd` (`wallet_equity + in_flight_usd`)
    /// so cross-chain rebalance withdrawals NEVER trigger a false Daily Drawdown Kill-Switch.
    pub fn evaluate_protected_nav_drawdown_usd(&self) -> Decimal {
        let snap = self.treasury.snapshot(&self.portfolio, &self.store);
        if snap.total_protected_nav_usd <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let mut guard = self.telemetry.write();
        if snap.total_protected_nav_usd > guard.peak_protected_nav_usd {
            guard.peak_protected_nav_usd = snap.total_protected_nav_usd;
        }
        (guard.peak_protected_nav_usd - snap.total_protected_nav_usd)
            .max(Decimal::ZERO)
            .round_dp(2)
    }

    /// 综合启停标志、独立亏损保护、全局熔断、交易所隔离、账户杠杆冲突、节点在线态与工作节点门禁诊断，填充单策略规范化状态码与原因说明。
    pub fn enrich_instance_live_status(
        &self,
        lv: &mut crate::rules::InstanceLiveMonitorView,
        pool_conflicts: &[crate::fleet::StrategyPoolConflict],
    ) {
        const RISK_SUSPEND_NOTICE_TTL_MS: i64 = 180_000;
        const GUARDED_NOTICE_TTL_MS: i64 = 300_000;

        let now_ms = chrono::Utc::now().timestamp_millis();
        let risk_snap = self.risk_engine.status_snapshot();
        lv.isolated_bound_exchanges = lv
            .bound_exchanges
            .iter()
            .copied()
            .filter(|ex| risk_snap.isolated_venues.contains(ex))
            .collect();

        if lv.loss_guard_tripped {
            let fallback_zh = format!(
                "累计跟踪亏损已达该策略设定的保护阈值 ${}，已自动停机拦截新单",
                lv.max_loss_usd.round_dp(2)
            );
            let fallback_en = format!(
                "Tracked loss reached per-strategy limit ${}; auto-stopped",
                lv.max_loss_usd.round_dp(2)
            );
            Self::assign_live_status(
                lv,
                "loss_guard_tripped",
                ("亏损保护熔断", "Loss Guard Tripped"),
                Some((
                    lv.loss_guard_reason.clone().unwrap_or(fallback_zh),
                    lv.loss_guard_reason.clone().unwrap_or(fallback_en),
                )),
                Some((
                    "请先核对「已平仓历史」确认亏损原因；确认无异常并要恢复运行时，点击顶部「启用策略」（将自动重置本轮止损基线）".to_string(),
                    "Review Closed History to verify the loss; click 'Start Strategy' to re-enable (resets loss-guard baseline)".to_string(),
                )),
            );
            return;
        }
        if !lv.enabled {
            Self::assign_live_status(
                lv,
                "manually_stopped",
                ("已终止 · 手动停机", "Stopped"),
                Some((
                    "管理员已停止该策略，不再下发新订单；若有存量持仓可随时平仓处理".to_string(),
                    "Manually stopped by operator; no new orders will be placed".to_string(),
                )),
                Some((
                    "需要恢复运行请点击顶部「启用策略」；不再使用可在策略列表中点击「删除」".to_string(),
                    "Click 'Start Strategy' to resume, or delete it from the Strategies list if unused".to_string(),
                )),
            );
            return;
        }
        if let Some((reasons, resolutions)) =
            self.detect_risk_suspension_reason(lv, &risk_snap, pool_conflicts, now_ms, RISK_SUSPEND_NOTICE_TTL_MS)
        {
            Self::assign_live_status(
                lv,
                "risk_suspended",
                ("风控挂起 · 暂停开仓", "Risk Suspended"),
                Some(reasons),
                Some(resolutions),
            );
            return;
        }
        let is_live_env = self.config_mgr.get().execution_mode == ExecutionMode::Live
            || crate::config::is_live_execution_env();
        if lv.pause_new_orders {
            let (reasons, resolutions) = self.describe_paused_new_orders(lv, now_ms);
            Self::assign_live_status(
                lv,
                "paused_new_orders",
                ("已暂停新单 · 仅维护存量", "New Orders Paused"),
                Some(reasons),
                Some(resolutions),
            );
            return;
        }
        if is_live_env {
            if let Some((reasons, resolutions)) =
                self.rule_engine.diagnose_live_model_admission(&lv.instance_id, now_ms)
            {
                Self::assign_live_status(
                    lv,
                    "risk_suspended",
                    ("模型准入阻断 · 暂停开仓", "Model Gate Blocked"),
                    Some(reasons),
                    Some(resolutions),
                );
                return;
            }
        }
        if let Some((reasons, resolutions)) =
            Self::detect_running_guarded_reason(lv, pool_conflicts, now_ms, GUARDED_NOTICE_TTL_MS)
        {
            Self::assign_live_status(
                lv,
                "running_guarded",
                ("运行中 · 受风控/配额约束", "Running (Guarded)"),
                Some(reasons),
                Some(resolutions),
            );
            return;
        }
        let running_reason = if lv.candidates_scanned_count == 0
            && lv.trades_count == 0
            && lv.archetype == crate::rules::StrategyArchetype::QuantMtfTrendTrailing
        {
            Some((
                "1h 内置中频三通道波段策略：支持大盘温和多头突破（BTC 30d > 0, z72 ≥ 0.85, z168 ≥ 0.30）、个币独立多周期突破（BTC z72 ≥ 0.25 且个币 30d > 0, z72 ≥ 1.35, z168 ≥ 0.80）以及熊市负费率轧空反弹（BTC 30d < 0, z72 ≤ -0.55, 个币 z12 ∈ [-3.5, -2.0], 8h 资金费 ≤ -2.5bps），其余噪声期自动空仓等待".to_string(),
                "1h medium-frequency 3-channel CTA: enters on macro bull breakout (BTC 30d > 0, z72 >= 0.85, z168 >= 0.30, coin z12 in [2.0, 2.55]), independent coin bull breakout (BTC z72 >= 0.25, coin 30d > 0, z72 >= 1.35, z168 >= 0.80, z12 in [2.0, 2.55]), or bear negative-funding squeeze (BTC 30d < 0, z72 <= -0.55, coin z12 in [-3.5, -2.0], 8h funding <= -2.5bps); waits flat otherwise".to_string(),
            ))
        } else {
            None
        };
        Self::assign_live_status(
            lv,
            "running",
            ("正常运行中", "Running"),
            running_reason,
            None,
        );
    }

    /// 结合实时模型准入门禁与 `pause_new_orders_cause` 生成「暂停新单」的精确原因与可执行解决办法。
    fn describe_paused_new_orders(
        &self,
        lv: &crate::rules::InstanceLiveMonitorView,
        now_ms: i64,
    ) -> ((String, String), (String, String)) {
        if let Some(admission_diag) = self
            .rule_engine
            .diagnose_live_model_admission(&lv.instance_id, now_ms)
        {
            return admission_diag;
        }
        match lv.pause_new_orders_cause {
            Some(crate::rules::PauseNewOrdersCause::ManualPositionUnwind) => (
                (
                    "此前执行过「手动平仓 / 卖出现货库存」，系统为防止边平边开已自动切入只平不开模式".to_string(),
                    "Switched to close-only automatically during manual position/spot unwind to prevent re-entry".to_string(),
                ),
                (
                    "确认下方持仓已清空后：继续运行请点击顶部蓝色「恢复开新单」；不再运行请点击「仅停用策略」".to_string(),
                    "Once flat, click 'Resume New Orders' to continue trading or 'Stop Only' to shut down".to_string(),
                ),
            ),
            Some(crate::rules::PauseNewOrdersCause::ReconciliationDriftFreeze) => (
                (
                    "后台对账检测到关联交易所真实余额或持仓与本地账本存在未归因偏差（如手动下单或划转），已自动冻结新开仓".to_string(),
                    "Auto-frozen due to unattributed balance/position drift between venue ledger and local state".to_string(),
                ),
                (
                    "前往「交易所账本」点击「立即同步实仓账本」核对仓位无误后，返回本页点击「恢复开新单」".to_string(),
                    "Click 'Sync Live Ledger' on Exchange Ledger page to verify flat/aligned positions, then click 'Resume New Orders'".to_string(),
                ),
            ),
            Some(crate::rules::PauseNewOrdersCause::ModelAdmissionQuarantine) => (
                (
                    "该实盘实例未通过模型或成本封条准入校验，系统已强制锁定只平不开".to_string(),
                    "Locked in close-only mode by live model/cost admission gate".to_string(),
                ),
                (
                    "请完成样本外校准绑定有效模型封条；若为废弃旧实例，确认空仓后点击「仅停用策略」并删除".to_string(),
                    "Complete OOS calibration to bind an approved model, or stop and delete this legacy instance once flat".to_string(),
                ),
            ),
            Some(crate::rules::PauseNewOrdersCause::LeaseHandoffTimeout) => (
                (
                    "跨节点两阶段租约移交期间源节点未按期返回撤单确认（ACK），系统已临时暂停新开仓防双主并发".to_string(),
                    "Temporarily paused during two-phase lease handoff awaiting source worker revocation ACK".to_string(),
                ),
                (
                    "源节点恢复响应或确认围栏解锁后系统将自动恢复开新单；亦可检查节点在线状态后手动恢复".to_string(),
                    "Will auto-resume once the handoff ACK completes; inspect worker connectivity if delayed".to_string(),
                ),
            ),
            Some(crate::rules::PauseNewOrdersCause::OperatorManual) | None => (
                (
                    "已开启「暂停新单」收敛模式：拒绝一切新开仓信号，已有持仓照常盯市与自动/手动平仓".to_string(),
                    "Manual close-only draining mode active: new entry signals rejected while existing positions remain managed".to_string(),
                ),
                (
                    "需要恢复开仓时直接点击顶部蓝色「恢复开新单」；准备下线时待持仓归零后点击「仅停用策略」".to_string(),
                    "Click 'Resume New Orders' to resume entries, or 'Stop Only' after positions are flat".to_string(),
                ),
            ),
        }
    }

    fn assign_live_status(
        lv: &mut crate::rules::InstanceLiveMonitorView,
        code: &str,
        labels: (&str, &str),
        reasons: Option<(String, String)>,
        resolutions: Option<(String, String)>,
    ) {
        lv.status_code = code.to_string();
        lv.status_label_zh = labels.0.to_string();
        lv.status_label_en = labels.1.to_string();
        match reasons {
            Some((zh, en)) => {
                lv.status_reason_zh = Some(zh);
                lv.status_reason_en = Some(en);
            }
            None => {
                lv.status_reason_zh = None;
                lv.status_reason_en = None;
            }
        }
        match resolutions {
            Some((zh, en)) => {
                lv.status_resolution_zh = Some(zh);
                lv.status_resolution_en = Some(en);
            }
            None => {
                lv.status_resolution_zh = None;
                lv.status_resolution_en = None;
            }
        }
    }

    fn detect_risk_suspension_reason(
        &self,
        lv: &crate::rules::InstanceLiveMonitorView,
        risk_snap: &crate::risk::RiskStatusSnapshot,
        pool_conflicts: &[crate::fleet::StrategyPoolConflict],
        now_ms: i64,
        ttl_ms: i64,
    ) -> Option<((String, String), (String, String))> {
        if risk_snap.circuit_breaker_active {
            let msg = risk_snap
                .circuit_breaker_reason
                .clone()
                .unwrap_or_else(|| "手动紧急停机".to_string());
            return Some((
                (
                    format!("全局紧急风控熔断已开启：{}", msg),
                    format!("Global emergency circuit breaker active: {}", msg),
                ),
                (
                    "确认风险已解除后，前往「全局状态与风控」页面解除紧急熔断开关".to_string(),
                    "Verify the issue is resolved, then reset the Kill-Switch on the Global Status page".to_string(),
                ),
            ));
        }
        let effective_paused = if self.is_worker_lease_mode() || self.fleet.online_worker_count() > 0 {
            self.fleet.is_cluster_paused()
        } else {
            self.is_paused()
        };
        if effective_paused {
            return Some((
                (
                    "系统全局已暂停自动下单（安全挂起模式）".to_string(),
                    "Global auto-trading is paused on control plane".to_string(),
                ),
                (
                    "前往「全局状态与风控」页面点击「恢复全局自动交易」".to_string(),
                    "Resume global auto-trading on the Global Status page".to_string(),
                ),
            ));
        }
        if !lv.isolated_bound_exchanges.is_empty() {
            let names: Vec<String> = lv
                .isolated_bound_exchanges
                .iter()
                .map(|e| e.to_string().to_uppercase())
                .collect();
            let joined = names.join(" / ");
            return Some((
                (
                    format!("关联交易所 {} 处于风控隔离中，该策略已自动暂停开仓", joined),
                    format!("Bound exchange {} is isolated by Risk Shield", joined),
                ),
                (
                    format!("检查 {} 接口连通性与密钥状态，待风控盾解除隔离后自动恢复", joined),
                    format!("Check {} connectivity and API keys; resumes automatically once un-isolated", joined),
                ),
            ));
        }
        let my_conflicts: Vec<_> = pool_conflicts
            .iter()
            .filter(|c| c.instance_id == lv.instance_id)
            .collect();
        if my_conflicts.iter().any(|c| c.fully_blocked) {
            return Some((
                (
                    "账户与目标杠杆冲突且池内无空闲子账户，整条策略已自动挂起避让（方案 A）".to_string(),
                    "Account/leverage conflict with no free subaccount; strategy suspended (Scheme A)".to_string(),
                ),
                (
                    "停用或删除占用同一子账户币对的重复旧策略，或为本策略绑定独立子账户".to_string(),
                    "Stop/delete the conflicting legacy strategy on the same account, or bind a dedicated subaccount".to_string(),
                ),
            ));
        }
        let is_live_stage = matches!(
            lv.stage,
            crate::rules::InstanceLifecycleStage::CanaryLive
                | crate::rules::InstanceLifecycleStage::ProductionLive
        );
        if is_live_stage && !lv.node_online {
            return Some(if lv.assigned_node_id.is_some() {
                (
                    (
                        "承载执行节点离线，防脑裂租约保护挂起中".to_string(),
                        "Assigned execution worker is offline; lease fenced".to_string(),
                    ),
                    (
                        "前往「集群节点」检查对应 Worker 服务状态并等待在线节点自动接管租约".to_string(),
                        "Inspect the worker node on Fleet Nodes page and wait for lease failover".to_string(),
                    ),
                )
            } else {
                (
                    (
                        "当前无可用在线执行节点，等待节点接入分配租约".to_string(),
                        "Waiting for an online execution worker to claim lease".to_string(),
                    ),
                    (
                        "检查新加坡/东京 `arb-worker` 服务是否正常运行并接入控制面".to_string(),
                        "Ensure at least one arb-worker node is running and registered with control plane".to_string(),
                    ),
                )
            });
        }
        if let Some(ref notice) = lv.last_gate_notice {
            let fresh = now_ms.saturating_sub(notice.updated_at_ms) <= ttl_ms;
            let severe = matches!(
                notice.code.as_str(),
                "anti_ban_shield" | "venue_isolated" | "circuit_breaker" | "loss_budget_exhausted"
            );
            if fresh && severe {
                return Some((
                    (notice.message.clone(), notice.message.clone()),
                    (
                        "请排查该门禁告警原因（限频保护、交易所隔离或亏损预算耗尽），恢复后自动放行".to_string(),
                        "Resolve the gate condition (rate shield, venue isolation, or loss budget); resumes automatically once cleared".to_string(),
                    ),
                ));
            }
        }
        None
    }

    fn detect_running_guarded_reason(
        lv: &crate::rules::InstanceLiveMonitorView,
        pool_conflicts: &[crate::fleet::StrategyPoolConflict],
        now_ms: i64,
        ttl_ms: i64,
    ) -> Option<((String, String), (String, String))> {
        if let Some(ref notice) = lv.last_gate_notice {
            if now_ms.saturating_sub(notice.updated_at_ms) <= ttl_ms {
                if notice.code == "shared_symbol_busy" {
                    return Some((
                        (notice.message.clone(), notice.message.clone()),
                        (
                            "同账户同币对当前由其他共享策略持仓/在途占用；待其平仓归零后本策略自动恢复公平竞争".to_string(),
                            "Another shared strategy holds the account/symbol slot; resumes competing automatically once flat".to_string(),
                        ),
                    ));
                }
                return Some((
                    (notice.message.clone(), notice.message.clone()),
                    (
                        "请核对提示涉及的流动性、延迟或杠杆对齐状态；连续 5 分钟无新拦截后自动恢复绿灯".to_string(),
                        "Check liquidity, RTT, or leverage alignment; clears automatically after 5 minutes without blocks".to_string(),
                    ),
                ));
            }
        }
        let skipped_syms: std::collections::BTreeSet<&str> = pool_conflicts
            .iter()
            .filter(|c| c.instance_id == lv.instance_id && !c.fully_blocked)
            .flat_map(|c| c.conflicted_symbols.iter().map(String::as_str))
            .collect();
        if !skipped_syms.is_empty() {
            let count = skipped_syms.len();
            return Some((
                (
                    format!("账户杠杆冲突自动降级（方案 A）：已避让 {} 个重叠币对，其余币对正常交易", count),
                    format!("Scheme A active: {} overlapping pairs skipped; remaining pairs running", count),
                ),
                (
                    "停用或删除重复占用同一子账户币对的旧策略，即可释放重叠币对恢复全量运行".to_string(),
                    "Stop or delete the overlapping legacy strategy on the same account to restore full pair coverage".to_string(),
                ),
            ));
        }
        None
    }

    /// 清理所有未通过实盘模型准入门禁且确认空仓/无活跃挂单的历史实盘实例，保留已校准金丝雀及影子观测策略。
    pub fn prune_uncalibrated_flat_live_instances(&self) -> serde_json::Value {
        let now_ms = chrono::Utc::now().timestamp_millis();
        let mut pruned_ids = Vec::new();
        let mut skipped_non_flat = Vec::new();
        let mut remaining_live = Vec::new();

        for inst in self.rule_engine.list_instances() {
            let is_live_stage = matches!(
                inst.stage,
                crate::rules::InstanceLifecycleStage::CanaryLive
                    | crate::rules::InstanceLifecycleStage::ProductionLive
            );
            if !is_live_stage {
                continue;
            }
            if self
                .rule_engine
                .diagnose_live_model_admission(&inst.instance_id, now_ms)
                .is_none()
            {
                remaining_live.push(inst.instance_id);
                continue;
            }
            let (open_pos, open_ord) =
                self.count_scoped_open_positions_and_orders(&inst, None, None, true);
            if open_pos > 0 || open_ord > 0 {
                skipped_non_flat.push(serde_json::json!({
                    "instance_id": inst.instance_id,
                    "open_positions": open_pos,
                    "open_orders": open_ord,
                }));
                remaining_live.push(inst.instance_id);
                continue;
            }
            if self.rule_engine.delete_instance(&inst.instance_id) {
                pruned_ids.push(inst.instance_id);
            }
        }
        if !pruned_ids.is_empty() {
            let _ = self.reconcile_subscriptions();
            self.publish_rcu_snapshot();
            self.fleet.notify_control_change();
        }
        serde_json::json!({
            "ok": true,
            "pruned_instance_ids": pruned_ids,
            "skipped_non_flat": skipped_non_flat,
            "remaining_live_instance_ids": remaining_live,
        })
    }

    pub(super) fn collect_recent_execution_symbols(&self) -> Vec<String> {
        let guard = self.telemetry.read();
        let mut out = Vec::new();
        for ex in guard.recent_executions.iter().take(20) {
            for leg in &ex.leg_results {
                if !out.contains(&leg.symbol) {
                    out.push(leg.symbol.clone());
                }
            }
        }
        out
    }

    /// 解密单个账户凭证并拉取该账户在对应交易所的真实纯现货钱包余额（与永续保证金/浮盈物理分离）。
    pub(super) async fn query_single_account_balances(
        &self,
        client: &reqwest::Client,
        acc: &crate::accounts::ExchangeAccount,
    ) -> Option<std::collections::HashMap<String, Decimal>> {
        let (key, sec, pass) = self
            .account_registry
            .decrypt_credentials(&acc.account_id)
            .ok()?;
        let query = crate::execution::live::WalletBalanceQuery {
            exchange: acc.exchange,
            is_testnet: acc.environment == crate::accounts::AccountEnvironment::ExchangeTestnet,
            api_key: &key,
            api_secret: &sec,
            passphrase: &pass,
            clock_offset_ms: acc.clock_offset_ms,
        };
        match crate::execution::live::fetch_exchange_wallet_balance_breakdown(client, &query).await
        {
            Ok(bd) => Some(bd.spot_wallet_balances),
            Err(err) => {
                tracing::warn!(
                    account_id = %acc.account_id,
                    exchange = %acc.exchange,
                    error = %err,
                    "真实交易所现货钱包余额同步失败"
                );
                None
            }
        }
    }

    /// 清理持久化数据库与内存中的所有本地模拟盘演示账户、演示规则、演示策略及历史模拟成交/告警记录，仅保留已配置密钥的实盘/测试网账户与登录用户。
    pub fn purge_demo_and_simulated_data(&self) -> anyhow::Result<(usize, usize, usize)> {
        let mut removed_accounts = 0usize;
        for acc in self.account_registry.list() {
            let is_demo = acc.environment == crate::accounts::AccountEnvironment::LocalPaper
                || !acc.has_api_credentials();
            if is_demo && self.account_registry.delete(&acc.account_id) {
                removed_accounts += 1;
            }
        }
        let valid_ids: std::collections::HashSet<String> = self
            .account_registry
            .list()
            .into_iter()
            .map(|a| a.account_id)
            .collect();
        let (removed_rules, removed_instances) =
            self.prune_orphaned_rules_and_instances(&valid_ids)?;

        self.db.clear_runtime_history()?;
        self.position_mgr.clear_all();
        self.exchange_ledger.clear_all();
        for ex in ExchangeId::ALL {
            self.portfolio
                .replace_exchange_spot_balances(ex, std::collections::HashMap::new());
            self.portfolio
                .replace_exchange_perp_positions(ex, std::collections::HashMap::new());
        }
        if let Some(rt_path) = self.config_mgr.runtime_file_path() {
            let _ = std::fs::remove_file(rt_path);
        }
        let _ = self.reconcile_subscriptions();
        Ok((removed_accounts, removed_rules, removed_instances))
    }

    /// 移除引用了已清理演示账户的内置演示策略与空路由规则，保留绑定到有效实盘账户的规则与策略（Write-Through CAS 传播错误）。
    fn prune_orphaned_rules_and_instances(
        &self,
        valid_ids: &std::collections::HashSet<String>,
    ) -> anyhow::Result<(usize, usize)> {
        const DEMO_INSTANCE_IDS: [&str; 5] = [
            "inst-majors-bbo",
            "inst-alt-maker-taker",
            "inst-uta-funding-carry",
            "inst-bn-graph-tri",
            "inst-astralx-wick-sniper",
        ];
        let mut removed_instances = 0usize;
        for mut inst in self.rule_engine.list_instances() {
            let expected_ver = inst.version.max(1);
            inst.account_ids.retain(|id| valid_ids.contains(id));
            inst.target_account_ids.retain(|id| valid_ids.contains(id));
            if inst
                .primary_account_id
                .as_ref()
                .is_some_and(|id| !valid_ids.contains(id))
            {
                inst.primary_account_id = None;
            }
            let is_seeded_demo = DEMO_INSTANCE_IDS.contains(&inst.instance_id.as_str());
            let has_any_valid = !inst.account_ids.is_empty()
                || inst.primary_account_id.is_some()
                || !inst.target_account_ids.is_empty();
            if is_seeded_demo || !has_any_valid {
                if self.rule_engine.delete_instance(&inst.instance_id) {
                    removed_instances += 1;
                }
            } else {
                self.rule_engine
                    .upsert_instance_cas(inst, Some(expected_ver))?;
            }
        }

        let mut removed_rules = 0usize;
        for mut rule in self.rule_engine.list_rules() {
            let expected_ver = rule.version.max(1);
            rule.spot_account_ids.retain(|id| valid_ids.contains(id));
            rule.perp_account_ids.retain(|id| valid_ids.contains(id));
            if rule.spot_account_ids.is_empty() && rule.perp_account_ids.is_empty() {
                if self.rule_engine.delete_rule(&rule.symbol) {
                    removed_rules += 1;
                }
            } else {
                self.rule_engine
                    .upsert_rule_cas(rule, Some(expected_ver))?;
            }
        }
        Ok((removed_rules, removed_instances))
    }
}
