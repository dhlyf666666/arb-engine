//! 订单执行抽象层：定义统一交易所执行器契约（含未知超时单幂等对账接口）、动态实盘/模拟盘路由器与无特征客户端订单号生成器。

pub mod live;
pub mod paper;
pub mod portfolio;
pub mod venues;
pub mod ws_trade;

#[cfg(test)]
mod adversarial_tests;

pub use venues::hyperliquid_signer;

use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::Decimal;
use tokio::sync::Notify;
use uuid::Uuid;

use crate::config::ExecutionMode;
use crate::execution::live::LiveRestExecutor;
use crate::execution::paper::PaperExecutor;
use crate::persistence::ConfigManager;
use crate::types::{ExchangeId, LegExecutionResult, MakerOrderProgress, OrderRequest};

pub use ExchangeExecutor as OrderExecutor;

/// 生成无策略特征前缀的 16 位纯小写字母数字客户端订单号，避免暴露高频套利机器人单号指纹。
///
/// 参数 `tag` 为内部单字符订单类别标识（`'n'` 普通吃单、`'p'` 被动挂单、`'r'` 应急回滚/配平、`'x'` 持仓平仓），返回全平台兼容的无连字符唯一单号。
pub fn next_neutral_client_order_id(tag: char) -> String {
    let prefix = if tag.is_ascii_alphanumeric() {
        tag.to_ascii_lowercase()
    } else {
        'n'
    };
    let raw = Uuid::new_v4().simple().to_string();
    format!("{}{}", prefix, &raw[..15])
}

/// 统一交易所委托执行与订单生命周期对账契约。
#[async_trait]
pub trait ExchangeExecutor: Send + Sync {
    /// 执行单腿委托并返回包含成交确定性（`Confirmed` / `RejectedZeroExposure` / `AmbiguousTimeout`）的腿执行回执。
    async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult;

    /// 查询被动做市挂单在交易所撮合引擎中的最新累计成交量与终态标记。
    async fn query_maker_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        Some(MakerOrderProgress {
            exchange_order_id: exchange_order_id.to_string(),
            filled_qty: req.quantity,
            avg_fill_price: req.limit_price.unwrap_or_default(),
            is_terminal: true,
            reported_fee: None,
            reported_fee_asset: None,
            trade_ids: Vec::new(),
            venue_updated_at_ms: None,
        })
    }

    /// 撤销仍在盘口驻留的被动做市限价单，并返回撤单完成时刻的最终累计成交进度。
    async fn cancel_maker_order(
        &self,
        _req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        Some(MakerOrderProgress {
            exchange_order_id: exchange_order_id.to_string(),
            filled_qty: Decimal::ZERO,
            avg_fill_price: Decimal::ZERO,
            is_terminal: true,
            reported_fee: None,
            reported_fee_asset: None,
            trade_ids: Vec::new(),
            venue_updated_at_ms: None,
        })
    }

    /// 凭幂等 `client_order_id`（或时间窗成交记录）向交易所反查网络超时/5xx 未知状态订单的真实成交进度。
    ///
    /// 返回 `Some(progress)` 表示已成功从交易所获取订单状态（其中 `filled_qty == 0 && is_terminal` 代表确认未成交零敞口）；
    /// 返回 `None` 表示对账请求本身失败，状态仍不明确。
    async fn reconcile_ambiguous_order(
        &self,
        _req: &OrderRequest,
        _sent_at_ms: i64,
    ) -> Option<MakerOrderProgress> {
        None
    }

    /// 纯只读向交易所反查历史订单真实成交进度（严禁修改本地 `AccountPortfolio` 资产账本；供进程冷启动 Crash-WAL 对账使用，防止在 `FullSync` 已水合快照上二次叠加仓位）。
    async fn probe_order_progress(
        &self,
        req: &OrderRequest,
        sent_at_ms: i64,
    ) -> Option<MakerOrderProgress> {
        self.reconcile_ambiguous_order(req, sent_at_ms).await
    }

    /// 纯只读撤销未终态历史挂单并返回最终成交进度（严禁修改本地 `AccountPortfolio`；供进程冷启动 Crash-WAL 清理遗留挂单使用）。
    async fn cancel_order_progress_readonly(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        self.cancel_maker_order(req, exchange_order_id).await
    }

    /// 返回底层私有 WebSocket 成交通知唤醒句柄（若支持），使被动挂单驻留期零轮询延迟触发对冲。
    fn fill_notifier(&self) -> Option<Arc<Notify>> {
        None
    }

    /// 紧急熔断（Kill-Switch）或租约撤销时并发撤销指定交易所/币对范围内的全部开放挂单，返回成功发起撤单的挂单或批次数。
    async fn cancel_all_open_orders(
        &self,
        _exchange_filter: Option<ExchangeId>,
        _symbol_filter: Option<&str>,
    ) -> usize {
        0
    }
}

/// 按 `ConfigManager` 当前运行态 `execution_mode` 动态路由至模拟盘或实盘执行器。
#[derive(Clone)]
pub struct DynamicModeExecutor {
    config_mgr: ConfigManager,
    paper: PaperExecutor,
    live: LiveRestExecutor,
}

impl DynamicModeExecutor {
    /// 构造动态模式执行器。
    pub fn new(config_mgr: ConfigManager, paper: PaperExecutor, live: LiveRestExecutor) -> Self {
        Self {
            config_mgr,
            paper,
            live,
        }
    }
}

#[async_trait]
impl ExchangeExecutor for DynamicModeExecutor {
    async fn execute_order(&self, leg_index: usize, req: OrderRequest) -> LegExecutionResult {
        match self.config_mgr.get_arc().execution_mode {
            ExecutionMode::Paper => self.paper.execute_order(leg_index, req).await,
            ExecutionMode::Live => self.live.execute_order(leg_index, req).await,
        }
    }

    async fn query_maker_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        match self.config_mgr.get_arc().execution_mode {
            ExecutionMode::Paper => self.paper.query_maker_order(req, exchange_order_id).await,
            ExecutionMode::Live => self.live.query_maker_order(req, exchange_order_id).await,
        }
    }

    async fn cancel_maker_order(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        match self.config_mgr.get_arc().execution_mode {
            ExecutionMode::Paper => self.paper.cancel_maker_order(req, exchange_order_id).await,
            ExecutionMode::Live => self.live.cancel_maker_order(req, exchange_order_id).await,
        }
    }

    async fn reconcile_ambiguous_order(
        &self,
        req: &OrderRequest,
        sent_at_ms: i64,
    ) -> Option<MakerOrderProgress> {
        match self.config_mgr.get_arc().execution_mode {
            ExecutionMode::Paper => {
                self.paper
                    .reconcile_ambiguous_order(req, sent_at_ms)
                    .await
            }
            ExecutionMode::Live => {
                self.live
                    .reconcile_ambiguous_order(req, sent_at_ms)
                    .await
            }
        }
    }

    async fn probe_order_progress(
        &self,
        req: &OrderRequest,
        sent_at_ms: i64,
    ) -> Option<MakerOrderProgress> {
        match self.config_mgr.get_arc().execution_mode {
            ExecutionMode::Paper => self.paper.probe_order_progress(req, sent_at_ms).await,
            ExecutionMode::Live => self.live.probe_order_progress(req, sent_at_ms).await,
        }
    }

    async fn cancel_order_progress_readonly(
        &self,
        req: &OrderRequest,
        exchange_order_id: &str,
    ) -> Option<MakerOrderProgress> {
        match self.config_mgr.get_arc().execution_mode {
            ExecutionMode::Paper => {
                self.paper
                    .cancel_order_progress_readonly(req, exchange_order_id)
                    .await
            }
            ExecutionMode::Live => {
                self.live
                    .cancel_order_progress_readonly(req, exchange_order_id)
                    .await
            }
        }
    }

    fn fill_notifier(&self) -> Option<Arc<Notify>> {
        match self.config_mgr.get_arc().execution_mode {
            ExecutionMode::Paper => None,
            ExecutionMode::Live => Some(self.live.ws_fill_notifier()),
        }
    }

    async fn cancel_all_open_orders(
        &self,
        exchange_filter: Option<ExchangeId>,
        symbol_filter: Option<&str>,
    ) -> usize {
        match self.config_mgr.get_arc().execution_mode {
            ExecutionMode::Paper => {
                self.paper
                    .cancel_all_open_orders(exchange_filter, symbol_filter)
                    .await
            }
            ExecutionMode::Live => {
                self.live
                    .cancel_all_open_orders(exchange_filter, symbol_filter)
                    .await
            }
        }
    }
}
