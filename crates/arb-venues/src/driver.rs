//! 开闭原则（Open-Closed）多交易所插件化驱动契约（`VenueDriver`）与动态注册表（`VenueRegistry`）：
//! 统一封装 6 大存量交易所（Binance、OKX、Bybit、Hyperliquid、Hotcoin、AstralX）的委托下单、挂单查询/撤单、
//! `client_order_id` 超时未知状态幂等反查、步长约束决议，以及**零提币权限红线下**的同账户现货 <-> 合约真实内部划转 API。

use std::sync::Arc;

use anyhow::{anyhow, bail, Result};
use async_trait::async_trait;
use chrono::{SecondsFormat, Utc};
use dashmap::DashMap;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::catalog::InstrumentCatalog;
use crate::config::SystemConfig;
use crate::execution::live::{
    extract_exchange_api_error, resolve_hyperliquid_asset_meta, sign_binance_query,
    sign_bybit_v5_request, sign_okx_request, CredentialVault, SubAccountCredential,
};
use crate::execution::venues::astralx::{
    astralx_order_lifecycle_with_catalog, place_astralx_order_with_catalog,
    reconcile_astralx_by_client_id_with_catalog_at,
};
use crate::execution::venues::binance::{
    binance_order_lifecycle, place_binance_order, reconcile_binance_by_client_id_at,
    resolve_binance_symbol_filter,
};
use crate::execution::venues::bybit::{
    bybit_order_lifecycle, place_bybit_order, reconcile_bybit_by_client_id_at,
};
use crate::execution::venues::hotcoin::{
    hotcoin_order_lifecycle_with_catalog, place_hotcoin_order_with_catalog,
    reconcile_hotcoin_by_client_id_with_catalog_at,
};
use crate::execution::venues::hyperliquid::{
    hyperliquid_order_lifecycle, place_hyperliquid_order, reconcile_hyperliquid_recent_order,
};
use crate::execution::venues::okx::{
    okx_order_lifecycle, place_okx_order, reconcile_okx_by_client_id_with_catalog_at,
};
use crate::execution::venues::VenueOrderResult;
use crate::execution::ws_trade::WsTradeMultiplexer;
use crate::market::store::MarketStore;
use crate::types::{
    to_exchange_symbol, ExchangeId, InstrumentType, MakerOrderProgress, OrderRequest,
};

/// 单个交易所驱动能力矩阵声明。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct VenueCapabilities {
    pub supports_spot: bool,
    pub supports_perp: bool,
    pub supports_ws_order_entry: bool,
    pub supports_private_user_ws: bool,
    pub supports_internal_wallet_transfer: bool,
}

/// 零提币权限红线下的同账户内部钱包划转方向（仅限同一交易账户内的现货钱包与永续合约保证金钱包互转）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InternalWalletTransferDirection {
    SpotToPerp,
    PerpToSpot,
}

/// 同账户现货 <-> 合约真实内部资金划转成功回执。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InternalWalletTransferReceipt {
    pub exchange: ExchangeId,
    pub account_id: String,
    pub asset: String,
    pub amount: Decimal,
    pub direction: InternalWalletTransferDirection,
    pub venue_transfer_id: String,
    pub timestamp_ms: i64,
}

/// 交易所驱动调用共享运行时依赖上下文。
pub struct VenueDriverContext<'a> {
    pub client: &'a Client,
    pub vault: &'a CredentialVault,
    pub sys_cfg: &'a SystemConfig,
    pub store: &'a MarketStore,
    pub ws_trade: &'a WsTradeMultiplexer,
    pub catalog: Option<&'a InstrumentCatalog>,
}

/// 开闭原则统一交易所驱动插件契约：OMS、风控与财资模块仅面向此 Trait 编程，扩展第 7 家交易所零核心改动。
#[async_trait]
pub trait VenueDriver: Send + Sync {
    fn venue_id(&self) -> ExchangeId;

    fn capabilities(&self) -> VenueCapabilities;

    async fn resolve_lot_constraints(
        &self,
        ctx: &VenueDriverContext<'_>,
        instrument: InstrumentType,
        symbol: &str,
    ) -> (Decimal, Decimal, Decimal) {
        if let Some(spec) = ctx
            .catalog
            .and_then(|c| c.get(self.venue_id(), symbol, instrument))
        {
            return (
                spec.effective_base_step(),
                spec.effective_min_base_qty(),
                spec.min_notional_usd,
            );
        }
        (dec!(0.0001), Decimal::ZERO, dec!(5))
    }

    async fn place_order(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
    ) -> VenueOrderResult;

    async fn order_lifecycle(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress>;

    async fn reconcile_by_client_id(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
        sent_at_ms: i64,
    ) -> Result<MakerOrderProgress>;

    /// 执行同账户现货钱包 <-> 永续合约钱包内部资金划转（无需任何区块链外部提币权限）。
    async fn transfer_internal_wallet(
        &self,
        client: &Client,
        sys_cfg: &SystemConfig,
        cred: &SubAccountCredential,
        direction: InternalWalletTransferDirection,
        asset: &str,
        amount: Decimal,
    ) -> Result<InternalWalletTransferReceipt>;
}

/// 动态可插拔交易所驱动注册表（默认预装 6 大存量交易所驱动，支持运行期 `register` 注入新所插件）。
#[derive(Clone)]
pub struct VenueRegistry {
    drivers: Arc<DashMap<ExchangeId, Arc<dyn VenueDriver>>>,
}

impl Default for VenueRegistry {
    fn default() -> Self {
        Self::with_builtin_six_venues()
    }
}

impl VenueRegistry {
    /// 初始化包含 Binance、OKX、Bybit、Hyperliquid、Hotcoin、AstralX 六大驱动的标准注册表。
    pub fn with_builtin_six_venues() -> Self {
        let reg = Self {
            drivers: Arc::new(DashMap::with_capacity(8)),
        };
        reg.register(Arc::new(BinanceVenueDriver));
        reg.register(Arc::new(OkxVenueDriver));
        reg.register(Arc::new(BybitVenueDriver));
        reg.register(Arc::new(HyperliquidVenueDriver));
        reg.register(Arc::new(HotcoinVenueDriver));
        reg.register(Arc::new(AstralxVenueDriver));
        reg
    }

    /// 注册或热替换指定交易所协议驱动。
    pub fn register(&self, driver: Arc<dyn VenueDriver>) {
        self.drivers.insert(driver.venue_id(), driver);
    }

    /// 按 `ExchangeId` O(1) 无锁检索驱动插件。
    pub fn driver(&self, exchange: ExchangeId) -> Result<Arc<dyn VenueDriver>> {
        self.drivers
            .get(&exchange)
            .map(|e| Arc::clone(e.value()))
            .ok_or_else(|| anyhow!("No VenueDriver registered for exchange {}", exchange))
    }

    /// 列出已注册交易所及其能力矩阵。
    pub fn list_capabilities(&self) -> Vec<(ExchangeId, VenueCapabilities)> {
        let mut out: Vec<_> = self
            .drivers
            .iter()
            .map(|e| (*e.key(), e.value().capabilities()))
            .collect();
        out.sort_by_key(|(ex, _)| ex.as_str());
        out
    }
}

// ======================= 1. Binance VenueDriver =======================

pub struct BinanceVenueDriver;

#[async_trait]
impl VenueDriver for BinanceVenueDriver {
    fn venue_id(&self) -> ExchangeId {
        ExchangeId::Binance
    }

    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities {
            supports_spot: true,
            supports_perp: true,
            supports_ws_order_entry: true,
            supports_private_user_ws: true,
            supports_internal_wallet_transfer: true,
        }
    }

    async fn resolve_lot_constraints(
        &self,
        ctx: &VenueDriverContext<'_>,
        instrument: InstrumentType,
        symbol: &str,
    ) -> (Decimal, Decimal, Decimal) {
        if let Some(spec) = ctx
            .catalog
            .and_then(|c| c.get(ExchangeId::Binance, symbol, instrument))
        {
            return (
                spec.effective_base_step(),
                spec.effective_min_base_qty(),
                spec.min_notional_usd,
            );
        }
        let base_url = match instrument {
            InstrumentType::Spot => ctx.sys_cfg.exchanges.binance.spot_rest_url.as_str(),
            InstrumentType::Perp => ctx.sys_cfg.exchanges.binance.perp_rest_url.as_str(),
        };
        let ex_sym = to_exchange_symbol(ExchangeId::Binance, symbol, instrument);
        if let Some(f) =
            resolve_binance_symbol_filter(ctx.client, base_url, instrument, &ex_sym).await
        {
            return (f.step_size, f.min_qty, f.min_notional);
        }
        (dec!(0.001), Decimal::ZERO, dec!(5))
    }

    async fn place_order(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
    ) -> VenueOrderResult {
        place_binance_order(
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.binance,
            ctx.ws_trade,
            req,
        )
        .await
    }

    async fn order_lifecycle(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress> {
        binance_order_lifecycle(
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.binance,
            ctx.ws_trade,
            req,
            order_id,
            is_cancel,
        )
        .await
    }

    async fn reconcile_by_client_id(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
        sent_at_ms: i64,
    ) -> Result<MakerOrderProgress> {
        reconcile_binance_by_client_id_at(
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.binance,
            req,
            sent_at_ms,
        )
        .await
    }

    async fn transfer_internal_wallet(
        &self,
        client: &Client,
        sys_cfg: &SystemConfig,
        cred: &SubAccountCredential,
        direction: InternalWalletTransferDirection,
        asset: &str,
        amount: Decimal,
    ) -> Result<InternalWalletTransferReceipt> {
        if cred.api_key.is_empty() || cred.api_secret.is_empty() {
            bail!("Binance credentials missing for internal Spot<->Perp transfer");
        }
        if amount <= Decimal::ZERO {
            bail!("Transfer amount must be positive");
        }
        let transfer_type = match direction {
            InternalWalletTransferDirection::SpotToPerp => "MAIN_UMFUTURE",
            InternalWalletTransferDirection::PerpToSpot => "UMFUTURE_MAIN",
        };
        let now_ms = Utc::now().timestamp_millis() + cred.clock_offset_ms;
        let query = format!(
            "type={}&asset={}&amount={}&recvWindow=5000&timestamp={}",
            transfer_type,
            asset.trim().to_uppercase(),
            amount.normalize(),
            now_ms
        );
        let sig = sign_binance_query(&cred.api_secret, &query);
        let base = if cred.is_testnet {
            "https://testnet.binance.vision"
        } else {
            let cfg_base = sys_cfg.exchanges.binance.spot_rest_url.trim_end_matches('/');
            if cfg_base.contains("data-api.binance.vision") {
                "https://api.binance.com"
            } else {
                cfg_base
            }
        };
        let url = format!("{}/sapi/v1/asset/transfer?{}&signature={}", base, query, sig);
        let resp = client
            .post(&url)
            .header("X-MBX-APIKEY", &cred.api_key)
            .send()
            .await?;
        let status = resp.status();
        let body_text = resp.text().await.unwrap_or_default();
        let body: Value = serde_json::from_str(&body_text).unwrap_or_else(|_| json!({}));
        if !status.is_success() {
            let (_, msg) = extract_exchange_api_error(status, &body_text);
            bail!("Binance internal transfer HTTP {}: {}", status, msg);
        }
        let tran_id = body["tranId"]
            .as_i64()
            .map(|id| id.to_string())
            .or_else(|| body["tranId"].as_str().map(str::to_string))
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        Ok(InternalWalletTransferReceipt {
            exchange: ExchangeId::Binance,
            account_id: cred.account_id.clone(),
            asset: asset.trim().to_uppercase(),
            amount,
            direction,
            venue_transfer_id: tran_id,
            timestamp_ms: Utc::now().timestamp_millis(),
        })
    }
}

// ======================= 2. OKX VenueDriver =======================

pub struct OkxVenueDriver;

#[async_trait]
impl VenueDriver for OkxVenueDriver {
    fn venue_id(&self) -> ExchangeId {
        ExchangeId::Okx
    }

    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities {
            supports_spot: true,
            supports_perp: true,
            supports_ws_order_entry: true,
            supports_private_user_ws: true,
            supports_internal_wallet_transfer: true,
        }
    }

    async fn place_order(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
    ) -> VenueOrderResult {
        place_okx_order(
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.okx,
            ctx.ws_trade,
            req,
        )
        .await
    }

    async fn order_lifecycle(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress> {
        okx_order_lifecycle(
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.okx,
            ctx.ws_trade,
            req,
            order_id,
            is_cancel,
        )
        .await
    }

    async fn reconcile_by_client_id(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
        sent_at_ms: i64,
    ) -> Result<MakerOrderProgress> {
        reconcile_okx_by_client_id_with_catalog_at(
            ctx.catalog,
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.okx,
            req,
            sent_at_ms,
        )
        .await
    }

    async fn transfer_internal_wallet(
        &self,
        client: &Client,
        sys_cfg: &SystemConfig,
        cred: &SubAccountCredential,
        direction: InternalWalletTransferDirection,
        asset: &str,
        amount: Decimal,
    ) -> Result<InternalWalletTransferReceipt> {
        if cred.api_key.is_empty() || cred.api_secret.is_empty() || cred.passphrase.is_empty() {
            bail!("OKX API key/secret/passphrase required for internal asset transfer");
        }
        if amount <= Decimal::ZERO {
            bail!("Transfer amount must be positive");
        }
        // OKX V5 统一交易账户（18）天然共享现货与永续保证金池；严禁借 PerpToSpot 将资金抽离至非交易资金账户（6）导致持仓强平！
        let (from_acct, to_acct) = match direction {
            InternalWalletTransferDirection::SpotToPerp => ("6", "18"),
            InternalWalletTransferDirection::PerpToSpot => {
                bail!(
                    "OKX Unified Trading Account (18) already shares Spot and Perp collateral; draining funds from Trading (18) into non-trading Funding (6) via PerpToSpot is blocked for margin safety"
                );
            }
        };
        let path = "/api/v5/asset/transfer";
        let payload = json!({
            "ccy": asset.trim().to_uppercase(),
            "amt": amount.normalize().to_string(),
            "from": from_acct,
            "to": to_acct,
            "type": "0"
        });
        let body_str = payload.to_string();
        let ts_iso = (Utc::now() + chrono::Duration::milliseconds(cred.clock_offset_ms))
            .to_rfc3339_opts(SecondsFormat::Millis, true);
        let sig = sign_okx_request(&cred.api_secret, &ts_iso, "POST", path, &body_str);
        let base = sys_cfg.exchanges.okx.spot_rest_url.trim_end_matches('/');
        let mut req_b = client
            .post(format!("{}{}", base, path))
            .header("OK-ACCESS-KEY", &cred.api_key)
            .header("OK-ACCESS-SIGN", sig)
            .header("OK-ACCESS-TIMESTAMP", ts_iso)
            .header("OK-ACCESS-PASSPHRASE", &cred.passphrase)
            .header("Content-Type", "application/json");
        if cred.is_testnet {
            req_b = req_b.header("x-simulated-trading", "1");
        }
        let resp = req_b.body(body_str).send().await?;
        let status = resp.status();
        let body_text = resp.text().await.unwrap_or_default();
        let body: Value = serde_json::from_str(&body_text).unwrap_or_else(|_| json!({}));
        if body["code"].as_str() != Some("0") {
            let (_, msg) = extract_exchange_api_error(status, &body_text);
            bail!("OKX internal transfer failed: {}", msg);
        }
        let trans_id = body["data"][0]["transId"]
            .as_str()
            .unwrap_or("okx-internal")
            .to_string();
        Ok(InternalWalletTransferReceipt {
            exchange: ExchangeId::Okx,
            account_id: cred.account_id.clone(),
            asset: asset.trim().to_uppercase(),
            amount,
            direction,
            venue_transfer_id: trans_id,
            timestamp_ms: Utc::now().timestamp_millis(),
        })
    }
}

// ======================= 3. Bybit VenueDriver =======================

pub struct BybitVenueDriver;

#[async_trait]
impl VenueDriver for BybitVenueDriver {
    fn venue_id(&self) -> ExchangeId {
        ExchangeId::Bybit
    }

    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities {
            supports_spot: true,
            supports_perp: true,
            supports_ws_order_entry: true,
            supports_private_user_ws: true,
            supports_internal_wallet_transfer: true,
        }
    }

    async fn place_order(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
    ) -> VenueOrderResult {
        place_bybit_order(
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.bybit,
            ctx.ws_trade,
            req,
        )
        .await
    }

    async fn order_lifecycle(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress> {
        bybit_order_lifecycle(
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.bybit,
            ctx.ws_trade,
            req,
            order_id,
            is_cancel,
        )
        .await
    }

    async fn reconcile_by_client_id(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
        sent_at_ms: i64,
    ) -> Result<MakerOrderProgress> {
        reconcile_bybit_by_client_id_at(
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.bybit,
            req,
            sent_at_ms,
        )
        .await
    }

    async fn transfer_internal_wallet(
        &self,
        client: &Client,
        sys_cfg: &SystemConfig,
        cred: &SubAccountCredential,
        direction: InternalWalletTransferDirection,
        asset: &str,
        amount: Decimal,
    ) -> Result<InternalWalletTransferReceipt> {
        if cred.api_key.is_empty() || cred.api_secret.is_empty() {
            bail!("Bybit API key/secret required for internal inter-transfer");
        }
        if amount <= Decimal::ZERO {
            bail!("Transfer amount must be positive");
        }
        // Bybit V5 UNIFIED 统一交易账户天然共享现货与永续保证金池；严禁将资金从 UNIFIED 抽离至非交易 FUND 账户诱发强平！
        let (from_acct, to_acct) = match direction {
            InternalWalletTransferDirection::SpotToPerp => ("FUND", "UNIFIED"),
            InternalWalletTransferDirection::PerpToSpot => {
                bail!(
                    "Bybit Unified Trading Account (UNIFIED) already shares Spot and Perp collateral; draining funds from UNIFIED into non-trading FUND via PerpToSpot is blocked for margin safety"
                );
            }
        };
        let transfer_id = Uuid::new_v4().to_string();
        let payload = json!({
            "transferId": transfer_id,
            "coin": asset.trim().to_uppercase(),
            "amount": amount.normalize().to_string(),
            "fromAccountType": from_acct,
            "toAccountType": to_acct
        });
        let body_str = payload.to_string();
        let ts_ms = Utc::now().timestamp_millis() + cred.clock_offset_ms;
        let ts_str = ts_ms.to_string();
        let recv_win = 5000u64;
        let sig = sign_bybit_v5_request(
            &cred.api_secret,
            ts_ms,
            &cred.api_key,
            recv_win,
            &body_str,
        );
        let base = if cred.is_testnet {
            "https://api-testnet.bybit.com"
        } else {
            sys_cfg.exchanges.bybit.spot_rest_url.trim_end_matches('/')
        };
        let resp = client
            .post(format!("{}/v5/asset/transfer/inter-transfer", base))
            .header("X-BAPI-API-KEY", &cred.api_key)
            .header("X-BAPI-SIGN", sig)
            .header("X-BAPI-TIMESTAMP", ts_str)
            .header("X-BAPI-RECV-WINDOW", recv_win.to_string())
            .header("Content-Type", "application/json")
            .body(body_str)
            .send()
            .await?;
        let status = resp.status();
        let body_text = resp.text().await.unwrap_or_default();
        let body: Value = serde_json::from_str(&body_text).unwrap_or_else(|_| json!({}));
        if body["retCode"].as_i64() != Some(0) {
            let (_, msg) = extract_exchange_api_error(status, &body_text);
            bail!("Bybit internal inter-transfer failed: {}", msg);
        }
        Ok(InternalWalletTransferReceipt {
            exchange: ExchangeId::Bybit,
            account_id: cred.account_id.clone(),
            asset: asset.trim().to_uppercase(),
            amount,
            direction,
            venue_transfer_id: transfer_id,
            timestamp_ms: Utc::now().timestamp_millis(),
        })
    }
}

// ======================= 4. Hyperliquid VenueDriver =======================

pub struct HyperliquidVenueDriver;

#[async_trait]
impl VenueDriver for HyperliquidVenueDriver {
    fn venue_id(&self) -> ExchangeId {
        ExchangeId::Hyperliquid
    }

    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities {
            supports_spot: true,
            supports_perp: true,
            supports_ws_order_entry: false,
            supports_private_user_ws: true,
            supports_internal_wallet_transfer: false,
        }
    }

    async fn resolve_lot_constraints(
        &self,
        ctx: &VenueDriverContext<'_>,
        instrument: InstrumentType,
        symbol: &str,
    ) -> (Decimal, Decimal, Decimal) {
        if let Some(spec) = ctx
            .catalog
            .and_then(|c| c.get(ExchangeId::Hyperliquid, symbol, instrument))
        {
            return (
                spec.effective_base_step(),
                spec.effective_min_base_qty(),
                spec.min_notional_usd.max(dec!(10.5)),
            );
        }
        let raw_url = ctx
            .sys_cfg
            .exchanges
            .hyperliquid
            .perp_rest_url
            .trim_end_matches('/');
        let is_local_mock = raw_url.contains("127.0.0.1") || raw_url.contains("localhost");
        let is_testnet = ctx.vault.active_is_testnet(ExchangeId::Hyperliquid)
            || raw_url.to_lowercase().contains("testnet");
        let base_url = if is_testnet && !is_local_mock {
            "https://api.hyperliquid-testnet.xyz"
        } else {
            raw_url
        };
        let is_mainnet = !is_testnet;
        if let Ok((_, sz_dec)) =
            resolve_hyperliquid_asset_meta(ctx.client, base_url, is_mainnet, instrument, symbol)
                .await
        {
            let step = Decimal::new(1, sz_dec);
            return (step, step, dec!(10.5));
        }
        (dec!(0.01), Decimal::ZERO, dec!(10.5))
    }

    async fn place_order(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
    ) -> VenueOrderResult {
        place_hyperliquid_order(
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.hyperliquid,
            ctx.store,
            req,
        )
        .await
    }

    async fn order_lifecycle(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress> {
        hyperliquid_order_lifecycle(
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.hyperliquid,
            req,
            order_id,
            is_cancel,
        )
        .await
    }

    async fn reconcile_by_client_id(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
        sent_at_ms: i64,
    ) -> Result<MakerOrderProgress> {
        reconcile_hyperliquid_recent_order(
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.hyperliquid,
            req,
            sent_at_ms,
        )
        .await
    }

    async fn transfer_internal_wallet(
        &self,
        _client: &Client,
        _sys_cfg: &SystemConfig,
        cred: &SubAccountCredential,
        direction: InternalWalletTransferDirection,
        asset: &str,
        amount: Decimal,
    ) -> Result<InternalWalletTransferReceipt> {
        if !asset.trim().eq_ignore_ascii_case("USDC") {
            bail!("Hyperliquid L1 Spot<->Perp class transfer only supports USDC collateral");
        }
        if cred.api_secret.is_empty() {
            bail!("Hyperliquid private key required for Spot<->Perp usdClassTransfer");
        }
        if amount <= Decimal::ZERO {
            bail!("Transfer amount must be positive");
        }
        // 安全边界声明：Hyperliquid API Agent 子钱包天然禁止发起任何跨链提现，仅主钱包签名可执行 usdClassTransfer
        bail!(
            "Hyperliquid Agent trading key enforces zero-transfer/zero-withdraw privilege isolation (account '{}', dir={:?}); execute usdClassTransfer from master wallet UI",
            cred.account_id,
            direction
        )
    }
}

// ======================= 5. Hotcoin VenueDriver =======================

pub struct HotcoinVenueDriver;

#[async_trait]
impl VenueDriver for HotcoinVenueDriver {
    fn venue_id(&self) -> ExchangeId {
        ExchangeId::Hotcoin
    }

    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities {
            supports_spot: true,
            supports_perp: true,
            supports_ws_order_entry: false,
            supports_private_user_ws: true,
            supports_internal_wallet_transfer: false,
        }
    }

    async fn place_order(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
    ) -> VenueOrderResult {
        place_hotcoin_order_with_catalog(
            ctx.catalog,
            (ctx.client, ctx.vault),
            (&ctx.sys_cfg.exchanges.hotcoin, ctx.store),
            req,
        )
        .await
    }

    async fn order_lifecycle(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress> {
        hotcoin_order_lifecycle_with_catalog(
            ctx.catalog,
            (ctx.client, ctx.vault),
            &ctx.sys_cfg.exchanges.hotcoin,
            (req, order_id, is_cancel),
        )
        .await
    }

    async fn reconcile_by_client_id(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
        sent_at_ms: i64,
    ) -> Result<MakerOrderProgress> {
        reconcile_hotcoin_by_client_id_with_catalog_at(
            ctx.catalog,
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.hotcoin,
            req,
            sent_at_ms,
        )
        .await
    }

    async fn transfer_internal_wallet(
        &self,
        _client: &Client,
        _sys_cfg: &SystemConfig,
        _cred: &SubAccountCredential,
        _direction: InternalWalletTransferDirection,
        _asset: &str,
        _amount: Decimal,
    ) -> Result<InternalWalletTransferReceipt> {
        bail!("Hotcoin OpenAPI does not expose a zero-withdrawal-permission Spot<->Perp transfer endpoint")
    }
}

// ======================= 6. AstralX VenueDriver =======================

pub struct AstralxVenueDriver;

#[async_trait]
impl VenueDriver for AstralxVenueDriver {
    fn venue_id(&self) -> ExchangeId {
        ExchangeId::Astralx
    }

    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities {
            supports_spot: true,
            supports_perp: true,
            supports_ws_order_entry: false,
            supports_private_user_ws: true,
            supports_internal_wallet_transfer: false,
        }
    }

    async fn place_order(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
    ) -> VenueOrderResult {
        place_astralx_order_with_catalog(
            ctx.catalog,
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.astralx,
            req,
        )
        .await
    }

    async fn order_lifecycle(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
        order_id: &str,
        is_cancel: bool,
    ) -> Result<MakerOrderProgress> {
        astralx_order_lifecycle_with_catalog(
            ctx.catalog,
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.astralx,
            (req, order_id, is_cancel),
        )
        .await
    }

    async fn reconcile_by_client_id(
        &self,
        ctx: &VenueDriverContext<'_>,
        req: &OrderRequest,
        sent_at_ms: i64,
    ) -> Result<MakerOrderProgress> {
        reconcile_astralx_by_client_id_with_catalog_at(
            ctx.catalog,
            ctx.client,
            ctx.vault,
            &ctx.sys_cfg.exchanges.astralx,
            req,
            sent_at_ms,
        )
        .await
    }

    async fn transfer_internal_wallet(
        &self,
        _client: &Client,
        _sys_cfg: &SystemConfig,
        _cred: &SubAccountCredential,
        _direction: InternalWalletTransferDirection,
        _asset: &str,
        _amount: Decimal,
    ) -> Result<InternalWalletTransferReceipt> {
        bail!("AstralX OpenAPI does not expose a zero-withdrawal-permission Spot<->Perp transfer endpoint")
    }
}
