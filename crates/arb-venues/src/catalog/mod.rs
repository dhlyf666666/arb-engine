pub mod sync;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use arc_swap::ArcSwap;
use chrono::Utc;
use parking_lot::Mutex;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::catalog::sync::{fetch_venue_live_catalog, VenueSyncCredentials};
use crate::market::store::MarketStore;
use crate::types::{split_symbol, AssetWalletStatus, ExchangeId, InstrumentType};

/// 交易所全量目录快照持久化钩子接口，将内存目录核心与具体数据库驱动彻底解耦。
pub trait CatalogPersistHook: Send + Sync {
    fn load_catalog_snapshots_json(&self) -> Result<Vec<String>>;
    fn upsert_catalog_snapshot_json(
        &self,
        exchange: &str,
        updated_at_ms: i64,
        payload_json: &str,
    ) -> Result<()>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstrumentSpec {
    pub exchange: ExchangeId,
    pub symbol: String,
    pub instrument: InstrumentType,
    pub base_asset: String,
    pub quote_asset: String,
    pub price_tick: Decimal,
    pub qty_step: Decimal,
    pub min_qty: Decimal,
    pub min_notional_usd: Decimal,
    /// Base asset units per 1 contract (1.0 for Spot/Linear base-denominated; 0.01 BTC on OKX BTC-USDT-SWAP)
    pub contract_multiplier: Decimal,
    /// Dynamic funding settlement cycle (1h, 4h, or 8h)
    pub funding_interval_hours: u32,
    /// Base-asset deposit status on `exchange` (e.g. `BTC` on `BTC/USDT`)
    pub deposit_enabled: bool,
    /// Base-asset withdrawal status on `exchange` (e.g. `BTC` on `BTC/USDT`)
    pub withdraw_enabled: bool,
    /// Quote-asset deposit status on `exchange` (e.g. `USDT` on `BTC/USDT`, or `BTC` on `ETH/BTC`)
    #[serde(default = "default_chain_open")]
    pub quote_deposit_enabled: bool,
    /// Quote-asset withdrawal status on `exchange` (e.g. `USDT` on `BTC/USDT`, or `BTC` on `ETH/BTC`)
    #[serde(default = "default_chain_open")]
    pub quote_withdraw_enabled: bool,
}

impl InstrumentSpec {
    /// Effective minimum base-asset increment per order step (`qty_step * contract_multiplier`).
    pub fn effective_base_step(&self) -> Decimal {
        (self.qty_step * self.contract_multiplier).normalize()
    }

    /// Effective minimum order size expressed in base-asset units (`min_qty * contract_multiplier`).
    pub fn effective_min_base_qty(&self) -> Decimal {
        (self.min_qty * self.contract_multiplier).normalize()
    }

    /// Floors a base quantity to an exact valid multiple of `effective_base_step()`.
    pub fn floor_base_qty(&self, raw_base_qty: Decimal) -> Decimal {
        let step = self.effective_base_step();
        if step <= Decimal::ZERO || raw_base_qty <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        let steps = (raw_base_qty / step).floor();
        (steps * step).normalize()
    }

    /// Rounds a limit price cleanly to `price_tick` (and enforces Hyperliquid L1 5-significant-figure + `max_decimals - szDecimals` tick rules).
    pub fn round_price_to_tick(&self, raw_price: Decimal, round_up: bool) -> Decimal {
        if raw_price <= Decimal::ZERO {
            return raw_price;
        }
        let eff_tick = if self.exchange == ExchangeId::Hyperliquid {
            let sz_dec = self.qty_step.normalize().scale().min(8);
            let hl_tick = hyperliquid_sigfig_tick(
                raw_price,
                sz_dec,
                self.instrument == InstrumentType::Perp,
            );
            self.price_tick.max(hl_tick)
        } else {
            self.price_tick
        };
        if eff_tick <= Decimal::ZERO {
            return raw_price;
        }
        let ratio = raw_price / eff_tick;
        let ticks = if round_up {
            ratio.ceil()
        } else {
            ratio.floor()
        };
        (ticks * eff_tick).normalize()
    }
}

/// 计算 Hyperliquid L1 在给定价格量级与 `szDecimals` 下的最小合法跳动步长（同时满足 `<= 5` 位有效数字与永续 `6 - szDecimals` / 现货 `8 - szDecimals` 小数位上限）。
pub fn hyperliquid_sigfig_tick(raw_px: Decimal, sz_decimals: u32, is_perp: bool) -> Decimal {
    if raw_px <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let max_dec = if is_perp {
        6u32.saturating_sub(sz_decimals)
    } else {
        8u32.saturating_sub(sz_decimals)
    };
    if raw_px >= dec!(100_000) {
        return Decimal::ONE;
    }
    let int_part = raw_px.trunc();
    let digits_before: i32 = if int_part.is_zero() {
        let mut probe = raw_px;
        let mut neg_exp = 0i32;
        while probe < Decimal::ONE && neg_exp > -18 {
            probe *= dec!(10);
            neg_exp -= 1;
        }
        neg_exp + 1
    } else {
        int_part.to_string().len() as i32
    };
    let sig_dec = (5 - digits_before).max(0) as u32;
    Decimal::new(1, sig_dec.min(max_dec)).normalize()
}

/// 识别 `1000PEPE`（Binance/Bybit）与 `kPEPE`（Hyperliquid）等千倍缩放合约前缀，返回 `(底层基础币种大写, 缩放乘数 1000 或 1)`。
pub fn parse_scaled_base_asset(raw_base: &str) -> (String, Decimal) {
    let trimmed = raw_base.trim();
    if let Some(rest) = trimmed.strip_prefix("1000") {
        if !rest.is_empty() && rest.chars().all(|c| c.is_ascii_alphanumeric()) {
            return (rest.to_ascii_uppercase(), dec!(1000));
        }
    }
    if let Some(rest) = trimmed.strip_prefix('k') {
        if rest.len() >= 3 && rest.chars().all(|c| c.is_ascii_uppercase()) {
            return (rest.to_string(), dec!(1000));
        }
    }
    let upper = trimmed.to_ascii_uppercase();
    if matches!(
        upper.as_str(),
        "KPEPE" | "KSHIB" | "KBONK" | "KFLOKI" | "KLUNC" | "KNEIRO" | "KDOGS"
    ) {
        return (upper[1..].to_string(), dec!(1000));
    }
    (upper, Decimal::ONE)
}

/// 解析交易对中的千倍缩放前缀，返回 `(底层标准交易对, 单张价格/数量千倍缩放系数)`。
pub fn resolve_symbol_unit_scale(symbol: &str) -> (String, Decimal) {
    if let Some((base, quote)) = split_symbol(symbol) {
        let (canon_base, scale) = parse_scaled_base_asset(base);
        return (
            format!("{}/{}", canon_base, quote.trim().to_ascii_uppercase()),
            scale,
        );
    }
    let (canon_base, scale) = parse_scaled_base_asset(symbol);
    (canon_base, scale)
}

fn default_chain_open() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChainNetworkRoute {
    pub asset: String,
    pub chain: String,
    pub binance_open: bool,
    pub okx_open: bool,
    pub bybit_open: bool,
    #[serde(default = "default_chain_open")]
    pub astralx_open: bool,
    #[serde(default = "default_chain_open")]
    pub hotcoin_open: bool,
    #[serde(default = "default_chain_open")]
    pub hyperliquid_open: bool,
    /// 开闭动态交易所充提网络连通表（新增交易所无需增加结构体硬编码布尔字段）。
    #[serde(default)]
    pub venue_open: std::collections::BTreeMap<ExchangeId, bool>,
    pub withdraw_fee_asset: Decimal,
    pub withdraw_fee_usd: Decimal,
    pub confirmations: u32,
    pub eta_secs: u32,
}

impl ChainNetworkRoute {
    pub fn is_open_on(&self, ex: ExchangeId) -> bool {
        if let Some(&open) = self.venue_open.get(&ex) {
            return open;
        }
        match ex {
            ExchangeId::Binance => self.binance_open,
            ExchangeId::Okx => self.okx_open,
            ExchangeId::Bybit => self.bybit_open,
            ExchangeId::Astralx => self.astralx_open,
            ExchangeId::Hotcoin => self.hotcoin_open,
            ExchangeId::Hyperliquid => self.hyperliquid_open,
        }
    }
}

/// 计算两个十进制步长的粗粒度公倍数步长（采用 `u128` 饱和防溢出运算，彻底消除 `scale >= 20` 时的幂溢出 Panic）。
pub fn common_base_step(step_a: Decimal, step_b: Decimal) -> Decimal {
    let a = step_a.abs().normalize();
    let b = step_b.abs().normalize();
    if a.is_zero() {
        return b;
    }
    if b.is_zero() {
        return a;
    }
    let larger = a.max(b);
    let smaller = a.min(b);
    if (larger % smaller).is_zero() {
        return larger;
    }
    let scale = a.scale().max(b.scale());
    let Some(pow10) = 10u128.checked_pow(scale) else {
        return larger;
    };
    let Some(factor) = Decimal::from_i128_with_scale(pow10 as i128, 0)
        .checked_mul(Decimal::ONE)
        .filter(|f| *f > Decimal::ZERO)
    else {
        return larger;
    };
    let Some(ia_dec) = a.checked_mul(factor) else {
        return larger;
    };
    let Some(ib_dec) = b.checked_mul(factor) else {
        return larger;
    };
    let ia = ia_dec.trunc().to_string().parse::<u128>().unwrap_or(1).max(1);
    let ib = ib_dec.trunc().to_string().parse::<u128>().unwrap_or(1).max(1);
    let gcd = gcd_u128(ia, ib);
    let Some(lcm) = (ia / gcd).checked_mul(ib) else {
        return larger;
    };
    if lcm > (i128::MAX as u128) {
        return larger;
    }
    let lcm_dec = Decimal::from_i128_with_scale(lcm as i128, 0);
    (lcm_dec / factor).normalize()
}

fn gcd_u128(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        let t = b;
        b = a % b;
        a = t;
    }
    a.max(1)
}

fn extract_okx_base_coin(symbol: &str) -> String {
    split_symbol(symbol)
        .map(|(b, _)| b)
        .unwrap_or_else(|| symbol.split(['-', '_']).next().unwrap_or(symbol))
        .trim()
        .to_ascii_uppercase()
}

/// 查询已验证的 OKX `USDT-SWAP` 内置权威单张面值（`ctVal`）；未知未收录币种返回 `None` 供上层故障闭合（Fail-Closed）。
pub fn known_okx_swap_ct_val(base_upper: &str) -> Option<Decimal> {
    let ct = match base_upper.trim() {
        "BTC" | "BNB" | "PAXG" | "MKR" => dec!(0.01),
        "ETH" | "BCH" | "AAVE" | "ORDI" | "HYPE" | "COMP" | "TAO" => dec!(0.1),
        "SOL" | "LTC" | "AVAX" | "LINK" | "DOT" | "UNI" | "APT" | "NEAR" | "ETC" | "FIL"
        | "ATOM" | "OP" | "SUI" | "TON" | "INJ" | "TIA" | "RENDER" | "WLD" | "WIF" | "FET"
        | "RUNE" | "PENDLE" | "TRUMP" => dec!(1),
        "ARB" | "JUP" | "SEI" | "ENA" | "ONDO" | "STX" | "FTM" | "PYTH" | "STRK" => dec!(10),
        "XRP" | "ADA" | "ALGO" | "XLM" | "POL" | "MATIC" | "HBAR" | "DOGS" => dec!(100),
        "DOGE" | "TRX" | "GALA" | "JASMY" | "NOT" | "MEME" | "PEOPLE" => dec!(1000),
        "BONK" | "FLOKI" | "SATS" => dec!(100000),
        "SHIB" | "LUNC" => dec!(1000000),
        "PEPE" | "BOME" => dec!(10000000),
        _ => return None,
    };
    Some(ct)
}

/// OKX U 本位永续合约（`USDT-SWAP`）单张面值（`ctVal`）全局唯一权威查询入口（SSOT）：
/// 优先查询实时同步的 `InstrumentCatalog`，其次匹配经核实的内置表；未知未收录币种严格故障闭合（Fail-Closed `Err`），严禁静默猜测 `1.0`！
pub fn okx_swap_contract_ct_val_ssot(
    catalog: Option<&InstrumentCatalog>,
    symbol: &str,
) -> Result<Decimal> {
    let base = extract_okx_base_coin(symbol);
    let norm_sym = if symbol.contains('/') {
        symbol.trim().to_ascii_uppercase()
    } else {
        format!("{}/USDT", base)
    };
    if let Some(cat) = catalog {
        if let Some(spec) = cat.get(ExchangeId::Okx, &norm_sym, InstrumentType::Perp) {
            if spec.contract_multiplier > Decimal::ZERO {
                return Ok(spec.contract_multiplier);
            }
        }
    }
    known_okx_swap_ct_val(&base).ok_or_else(|| {
        anyhow::anyhow!(
            "OKX SWAP ctVal unknown for unlisted symbol '{}' (base '{}'); refusing to guess 1.0",
            symbol,
            base
        )
    })
}

/// OKX U 本位永续合约（`USDT-SWAP`）单张面值（`ctVal`）内置兜底映射表（优先使用 `okx_swap_contract_ct_val_ssot`）。
pub fn default_okx_swap_contract_multiplier(symbol: &str) -> Decimal {
    let base = extract_okx_base_coin(symbol);
    known_okx_swap_ct_val(&base).unwrap_or(dec!(1))
}

/// AstralX U 本位永续合约单张面值（`contract_size`）全局唯一权威兜底映射表（行情、目录与执行三端严格同源）。
pub fn default_astralx_perp_contract_multiplier(symbol: &str) -> Decimal {
    let base_raw = split_symbol(symbol)
        .map(|(b, _)| b)
        .unwrap_or_else(|| symbol.split(['-', '_']).next().unwrap_or(symbol));
    match base_raw.trim().to_ascii_uppercase().as_str() {
        "BTC" => dec!(0.001),
        "ETH" | "BNB" | "PAXG" => dec!(0.01),
        "HYPE" => dec!(0.1),
        "SOL" | "AVAX" | "LINK" | "DOT" | "LTC" | "UNI" | "APT" | "NEAR" | "ETC" | "OP"
        | "FIL" | "ATOM" => dec!(1),
        "XRP" | "ARB" | "SUI" | "ADA" | "TRX" | "TON" | "WIF" => dec!(10),
        "DOGE" => dec!(1000),
        "BONK" | "FLOKI" => dec!(100000),
        "PEPE" | "SHIB" => dec!(1000000),
        _ => dec!(1),
    }
}

/// 返回指定交易所与品种在未挂载实时目录时的内置兜底单张合约乘数（Hotcoin、Binance、Bybit、Hyperliquid 均为 `1.0` 基础资产计价）。
pub fn default_venue_contract_multiplier(
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
) -> Decimal {
    if instrument == InstrumentType::Spot {
        return dec!(1);
    }
    match exchange {
        ExchangeId::Okx => default_okx_swap_contract_multiplier(symbol),
        ExchangeId::Astralx => default_astralx_perp_contract_multiplier(symbol),
        ExchangeId::Binance
        | ExchangeId::Bybit
        | ExchangeId::Hotcoin
        | ExchangeId::Hyperliquid => dec!(1),
    }
}

/// 统一合约面值乘数查询入口：优先读取已同步的 `InstrumentCatalog`，未挂载或未收录时回退至同源权威兜底表。
pub fn resolve_contract_multiplier(
    catalog: Option<&InstrumentCatalog>,
    exchange: ExchangeId,
    symbol: &str,
    instrument: InstrumentType,
) -> Decimal {
    if instrument == InstrumentType::Spot {
        return dec!(1);
    }
    if let Some(cat) = catalog {
        if let Some(spec) = cat.get(exchange, symbol, instrument) {
            if spec.contract_multiplier > Decimal::ZERO {
                return spec.contract_multiplier;
            }
        }
    }
    default_venue_contract_multiplier(exchange, symbol, instrument)
}

/// 判断计价资产是否为美元锚定稳定币或 USD（非美元交叉盘如 `ETH/BTC` 必须显式提供 `quote_to_usd_fx` 汇率，严禁将 BTC 报价当 USD 除算数量）。
pub fn is_usd_pegged_quote_asset(quote_asset: &str) -> bool {
    matches!(
        quote_asset.trim().to_ascii_uppercase().as_str(),
        "USDT" | "USDC" | "FDUSD" | "USD" | "USDE" | "DAI" | "BUSD"
    )
}

type SpecKey = (ExchangeId, String, InstrumentType);
type WalletKey = (ExchangeId, String);

fn asset_priority_rank(asset: &str) -> u8 {
    match asset {
        "USDT" => 0,
        "BTC" => 1,
        "ETH" => 2,
        "SOL" => 3,
        "BNB" => 4,
        "ARB" => 5,
        "XRP" => 6,
        "DOGE" => 7,
        "USDC" => 8,
        "FDUSD" => 9,
        _ => 50,
    }
}

/// 单个交易所的币对与币种目录同步状态摘要。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VenueCatalogSyncStatus {
    pub exchange: ExchangeId,
    pub synced: bool,
    pub last_sync_ms: i64,
    pub spot_pairs_count: usize,
    pub perp_pairs_count: usize,
    pub coins_count: usize,
    pub wallet_auth_synced: bool,
    pub sync_source: String,
    pub last_error: Option<String>,
}

/// 持久化至数据库 `exchange_catalog_snapshots` 表的单交易所完整目录快照。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedVenueCatalog {
    pub exchange: ExchangeId,
    pub status: VenueCatalogSyncStatus,
    pub specs: Vec<InstrumentSpec>,
    pub wallets: Vec<AssetWalletStatus>,
    #[serde(default)]
    pub unlisted_symbols: Vec<(String, InstrumentType)>,
}

/// 跨交易所聚合后的单一交易对上架矩阵项（用于后台选币搜索与跨所可套利矩阵展示）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggregatedPairListing {
    pub symbol: String,
    pub base_asset: String,
    pub quote_asset: String,
    pub spot_exchanges: Vec<ExchangeId>,
    pub perp_exchanges: Vec<ExchangeId>,
}

/// 目录分页筛选查询参数。
#[derive(Debug, Default, Clone)]
pub struct CatalogFilterQuery {
    pub keyword: Option<String>,
    pub exchange: Option<ExchangeId>,
    pub quote_asset: Option<String>,
    pub instrument: Option<InstrumentType>,
    pub abnormal_only: bool,
    pub min_venues: usize,
    pub limit: usize,
}

/// 不可变交易对目录快照，供 `ArcSwap` 实现无锁并发读取（RCU）与原子整表切换，彻底消除重入读写锁死锁。
#[derive(Clone, Default)]
struct CatalogSnapshot {
    specs: HashMap<SpecKey, InstrumentSpec>,
    wallets: HashMap<WalletKey, (bool, bool)>,
    wallet_chains: HashMap<WalletKey, Vec<String>>,
    chains: Vec<ChainNetworkRoute>,
    venue_sync: HashMap<ExchangeId, VenueCatalogSyncStatus>,
    unlisted_overrides: HashSet<SpecKey>,
}

#[derive(Clone)]
pub struct InstrumentCatalog {
    snapshot: Arc<ArcSwap<CatalogSnapshot>>,
    write_gate: Arc<Mutex<()>>,
    catalog_epoch: Arc<AtomicU64>,
    db: Option<Arc<dyn CatalogPersistHook>>,
    http: Client,
}

impl Default for InstrumentCatalog {
    fn default() -> Self {
        Self::new()
    }
}

impl InstrumentCatalog {
    pub fn new() -> Self {
        Self::new_with_hook(None)
    }

    /// 泛型持久化后端便捷构造器。
    pub fn new_with_db<H: CatalogPersistHook + 'static>(db: Option<H>) -> Self {
        Self::new_with_hook(db.map(|h| Arc::new(h) as Arc<dyn CatalogPersistHook>))
    }

    /// 初始化交易对与币种目录：先写入内置兜底规格，再从持久化钩子加载各交易所最新同步快照。
    pub fn new_with_hook(db: Option<Arc<dyn CatalogPersistHook>>) -> Self {
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(12))
            .build()
            .expect("http client");
        let cat = Self {
            snapshot: Arc::new(ArcSwap::from_pointee(CatalogSnapshot::default())),
            write_gate: Arc::new(Mutex::new(())),
            catalog_epoch: Arc::new(AtomicU64::new(1)),
            db,
            http,
        };
        cat.seed_builtin_catalog();
        cat.load_persisted_snapshots();
        cat
    }

    /// 在写串行锁内克隆当前目录快照、执行原子变更并无锁发布新快照（读路径全程零锁）。
    fn mutate_snapshot<R>(&self, f: impl FnOnce(&mut CatalogSnapshot) -> R) -> R {
        let _guard = self.write_gate.lock();
        let mut next = (**self.snapshot.load()).clone();
        let out = f(&mut next);
        self.snapshot.store(Arc::new(next));
        out
    }

    /// 在单份不可变快照上判断交易对是否已上架，避免任何跨字段或重入读取竞态。
    fn is_pair_listed_in_snapshot(
        snap: &CatalogSnapshot,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> bool {
        let sym = symbol.trim().to_uppercase();
        if exchange == ExchangeId::Astralx && !sym.ends_with("/USDT") {
            return false;
        }
        if snap
            .unlisted_overrides
            .contains(&(exchange, sym.clone(), instrument))
        {
            return false;
        }
        if let Some(st) = snap.venue_sync.get(&exchange) {
            if st.synced {
                let market_synced = match instrument {
                    InstrumentType::Spot => st.spot_pairs_count > 0,
                    InstrumentType::Perp => st.perp_pairs_count > 0,
                };
                if market_synced {
                    return snap.specs.contains_key(&(exchange, sym, instrument));
                }
            }
        }
        true
    }

    /// 返回目录修订版本号（每次同步完成或记录未上架币对时自增，供行情守护线程实时感知订阅变更）。
    pub fn epoch(&self) -> u64 {
        self.catalog_epoch.load(Ordering::Relaxed)
    }

    /// 从持久化后端热重载目录快照并推进目录版本号。
    pub fn reload_from_db(&self) {
        self.load_persisted_snapshots();
        self.catalog_epoch.fetch_add(1, Ordering::Relaxed);
    }

    /// 从持久化数据库恢复各交易所上次同步的全量币对与币种目录快照。
    fn load_persisted_snapshots(&self) {
        let Some(ref store) = self.db else {
            return;
        };
        let Ok(rows) = store.load_catalog_snapshots_json() else {
            return;
        };
        for raw in rows {
            let Ok(snap) = serde_json::from_str::<PersistedVenueCatalog>(&raw) else {
                continue;
            };
            self.mutate_snapshot(|state| {
                for (sym, inst) in snap.unlisted_symbols {
                    state.unlisted_overrides.insert((snap.exchange, sym, inst));
                }
            });
            self.apply_venue_snapshot(snap.exchange, snap.specs, snap.wallets, snap.status, false);
        }
    }

    fn seed_builtin_catalog(&self) {
        let pairs: Vec<(&str, Decimal, Decimal, Decimal)> = vec![
            // (symbol, price_tick, spot_qty_step, min_notional)
            ("BTC/USDT", dec!(0.01), dec!(0.00001), dec!(10)),
            ("ETH/USDT", dec!(0.01), dec!(0.0001), dec!(10)),
            ("SOL/USDT", dec!(0.01), dec!(0.01), dec!(5)),
            ("BNB/USDT", dec!(0.01), dec!(0.001), dec!(5)),
            ("XRP/USDT", dec!(0.0001), dec!(0.1), dec!(5)),
            ("DOGE/USDT", dec!(0.00001), dec!(1.0), dec!(5)),
            ("ARB/USDT", dec!(0.0001), dec!(0.1), dec!(5)),
            ("SUI/USDT", dec!(0.0001), dec!(0.1), dec!(5)),
            ("ADA/USDT", dec!(0.0001), dec!(1.0), dec!(5)),
            ("TRX/USDT", dec!(0.00001), dec!(1.0), dec!(5)),
            ("TON/USDT", dec!(0.001), dec!(0.1), dec!(5)),
            ("AVAX/USDT", dec!(0.01), dec!(0.01), dec!(5)),
            ("LINK/USDT", dec!(0.001), dec!(0.01), dec!(5)),
            ("OP/USDT", dec!(0.0001), dec!(0.1), dec!(5)),
            ("ETH/BTC", dec!(0.00001), dec!(0.0001), dec!(5)),
            ("SOL/BTC", dec!(0.000001), dec!(0.01), dec!(5)),
            ("SOL/ETH", dec!(0.00001), dec!(0.01), dec!(5)),
            ("USDC/USDT", dec!(0.0001), dec!(1.0), dec!(5)),
            ("FDUSD/USDT", dec!(0.0001), dec!(1.0), dec!(5)),
        ];

        self.mutate_snapshot(|state| {
            let map = &mut state.specs;
            let wallet_map = &mut state.wallets;
            for (sym, tick, step, min_not) in pairs {
            let (base, quote) = split_symbol(sym).unwrap_or(("BTC", "USDT"));
            for ex in ExchangeId::ALL {
                wallet_map
                    .entry((ex, base.to_string()))
                    .or_insert((true, true));
                wallet_map
                    .entry((ex, quote.to_string()))
                    .or_insert((true, true));

                // Spot spec
                map.insert(
                    (ex, sym.to_string(), InstrumentType::Spot),
                    InstrumentSpec {
                        exchange: ex,
                        symbol: sym.to_string(),
                        instrument: InstrumentType::Spot,
                        base_asset: base.to_string(),
                        quote_asset: quote.to_string(),
                        price_tick: tick,
                        qty_step: step,
                        min_qty: step,
                        min_notional_usd: min_not,
                        contract_multiplier: dec!(1),
                        funding_interval_hours: 8,
                        deposit_enabled: true,
                        withdraw_enabled: true,
                        quote_deposit_enabled: true,
                        quote_withdraw_enabled: true,
                    },
                );

                // Perp spec for USDT linear pairs (except stable-to-stable)
                if quote == "USDT" && base != "USDC" && base != "FDUSD" {
                    let okx_ct = default_okx_swap_contract_multiplier(base);
                    let astralx_ct = default_astralx_perp_contract_multiplier(base);
                    let (p_step, ct_mult, f_hours) = match ex {
                        ExchangeId::Okx => (dec!(1), okx_ct, if base == "ARB" { 4 } else { 8 }),
                        ExchangeId::Binance => (step * dec!(10), dec!(1), 8),
                        ExchangeId::Bybit => (
                            step * dec!(10),
                            dec!(1),
                            if base == "DOGE" || base == "ARB" {
                                4
                            } else {
                                8
                            },
                        ),
                        ExchangeId::Astralx => (dec!(1), astralx_ct, 8),
                        ExchangeId::Hotcoin => (step * dec!(10), dec!(1), 8),
                        ExchangeId::Hyperliquid => (step, dec!(1), 1),
                    };
                    map.insert(
                        (ex, sym.to_string(), InstrumentType::Perp),
                        InstrumentSpec {
                            exchange: ex,
                            symbol: sym.to_string(),
                            instrument: InstrumentType::Perp,
                            base_asset: base.to_string(),
                            quote_asset: quote.to_string(),
                            price_tick: tick,
                            qty_step: p_step,
                            min_qty: p_step,
                            min_notional_usd: min_not,
                            contract_multiplier: ct_mult,
                            funding_interval_hours: f_hours,
                            deposit_enabled: true,
                            withdraw_enabled: true,
                            quote_deposit_enabled: true,
                            quote_withdraw_enabled: true,
                        },
                    );
                }
            }
            }
            state.chains = vec![
            ChainNetworkRoute {
                asset: "USDC".to_string(),
                chain: "Arbitrum One".to_string(),
                binance_open: true,
                okx_open: true,
                bybit_open: true,
                astralx_open: false,
                hotcoin_open: false,
                hyperliquid_open: true,
                venue_open: Default::default(),
                withdraw_fee_asset: dec!(0.10),
                withdraw_fee_usd: dec!(0.10),
                confirmations: 12,
                eta_secs: 35,
            },
            ChainNetworkRoute {
                asset: "USDT".to_string(),
                chain: "Arbitrum One".to_string(),
                binance_open: true,
                okx_open: true,
                bybit_open: true,
                astralx_open: true,
                hotcoin_open: true,
                hyperliquid_open: false,
                venue_open: Default::default(),
                withdraw_fee_asset: dec!(0.10),
                withdraw_fee_usd: dec!(0.10),
                confirmations: 12,
                eta_secs: 45,
            },
            ChainNetworkRoute {
                asset: "USDT".to_string(),
                chain: "TRC20".to_string(),
                binance_open: true,
                okx_open: true,
                bybit_open: true,
                astralx_open: true,
                hotcoin_open: true,
                hyperliquid_open: false,
                venue_open: Default::default(),
                withdraw_fee_asset: dec!(1.00),
                withdraw_fee_usd: dec!(1.00),
                confirmations: 20,
                eta_secs: 75,
            },
            ChainNetworkRoute {
                asset: "USDT".to_string(),
                chain: "Solana".to_string(),
                binance_open: true,
                okx_open: true,
                bybit_open: false, // Example realistic chain maintenance on one venue!
                astralx_open: true,
                hotcoin_open: true,
                hyperliquid_open: false,
                venue_open: Default::default(),
                withdraw_fee_asset: dec!(0.20),
                withdraw_fee_usd: dec!(0.20),
                confirmations: 32,
                eta_secs: 30,
            },
            ChainNetworkRoute {
                asset: "ETH".to_string(),
                chain: "Arbitrum One".to_string(),
                binance_open: true,
                okx_open: true,
                bybit_open: true,
                astralx_open: true,
                hotcoin_open: true,
                hyperliquid_open: false,
                venue_open: Default::default(),
                withdraw_fee_asset: dec!(0.0001),
                withdraw_fee_usd: dec!(0.26),
                confirmations: 12,
                eta_secs: 50,
            },
            ChainNetworkRoute {
                asset: "BTC".to_string(),
                chain: "Bitcoin Native".to_string(),
                binance_open: true,
                okx_open: true,
                bybit_open: true,
                astralx_open: true,
                hotcoin_open: true,
                hyperliquid_open: true,
                venue_open: Default::default(),
                withdraw_fee_asset: dec!(0.0001),
                withdraw_fee_usd: dec!(4.80),
                confirmations: 2,
                eta_secs: 1200,
            },
            ChainNetworkRoute {
                asset: "SOL".to_string(),
                chain: "Solana".to_string(),
                binance_open: true,
                okx_open: true,
                bybit_open: true,
                astralx_open: true,
                hotcoin_open: true,
                hyperliquid_open: true,
                venue_open: Default::default(),
                withdraw_fee_asset: dec!(0.008),
                withdraw_fee_usd: dec!(0.50),
                confirmations: 32,
                eta_secs: 25,
            },
        ];
        });
    }

    pub fn get(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<InstrumentSpec> {
        self.snapshot
            .load()
            .specs
            .get(&(exchange, symbol.to_uppercase(), instrument))
            .cloned()
    }

    /// 查询已同步规格，若目标所尚未同步该长尾微价币种（如 `PEPE/USDT`、`SHIB/USDT`、`BONK/USDT`）则按需返回精确步长兜底规格（不污染上架聚合矩阵）。
    pub fn get_or_micro_fallback(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<InstrumentSpec> {
        let up = symbol.trim().to_uppercase();
        let snap = self.snapshot.load();
        if snap
            .unlisted_overrides
            .contains(&(exchange, up.clone(), instrument))
        {
            return None;
        }
        if let Some(found) = snap.specs.get(&(exchange, up.clone(), instrument)) {
            return Some(found.clone());
        }
        let (base, quote) = split_symbol(&up)?;
        let (canon_base, unit_scale) = parse_scaled_base_asset(base);
        let (raw_tick, raw_spot_step, min_not) = match canon_base.as_str() {
            "PEPE" | "SHIB" | "BONK" | "BOME" | "SATS" => (dec!(0.00000001), dec!(1000.0), dec!(5)),
            "FLOKI" => (dec!(0.0000001), dec!(100.0), dec!(5)),
            "PAXG" => (dec!(0.1), dec!(0.001), dec!(10)),
            "HYPE" | "ORDI" => (dec!(0.001), dec!(0.01), dec!(10)),
            _ => return None,
        };
        let tick = (raw_tick * unit_scale).normalize();
        let spot_step = (raw_spot_step / unit_scale).max(Decimal::ONE).normalize();
        let (qty_step, ct_mult, f_hours) = match instrument {
            InstrumentType::Spot => (spot_step, dec!(1), 8),
            InstrumentType::Perp => match exchange {
                ExchangeId::Okx => (dec!(1), default_okx_swap_contract_multiplier(&canon_base), 8),
                ExchangeId::Astralx => {
                    (dec!(1), default_astralx_perp_contract_multiplier(&canon_base), 8)
                }
                ExchangeId::Hyperliquid => (Decimal::ONE, dec!(1), 1),
                ExchangeId::Binance | ExchangeId::Bybit | ExchangeId::Hotcoin => {
                    ((spot_step * dec!(10)).max(Decimal::ONE), dec!(1), 8)
                }
            },
        };
        let base_asset = base.to_string();
        let quote_asset = quote.to_string();
        Some(InstrumentSpec {
            exchange,
            symbol: up,
            instrument,
            base_asset,
            quote_asset,
            price_tick: tick,
            qty_step,
            min_qty: qty_step,
            min_notional_usd: min_not,
            contract_multiplier: ct_mult,
            funding_interval_hours: f_hours,
            deposit_enabled: true,
            withdraw_enabled: true,
            quote_deposit_enabled: true,
            quote_withdraw_enabled: true,
        })
    }

    /// 查询指定交易所标的的单张合约面值乘数（已同步目录优先，未命中时回退至同源权威兜底表）。
    pub fn contract_multiplier(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Decimal {
        resolve_contract_multiplier(Some(self), exchange, symbol, instrument)
    }

    pub fn upsert_spec(&self, mut spec: InstrumentSpec) {
        spec.symbol = spec.symbol.trim().to_uppercase();
        spec.base_asset = spec.base_asset.trim().to_uppercase();
        spec.quote_asset = spec.quote_asset.trim().to_uppercase();
        self.mutate_snapshot(|state| {
            let base_flags = *state
                .wallets
                .entry((spec.exchange, spec.base_asset.clone()))
                .or_insert((true, true));
            let quote_flags = *state
                .wallets
                .entry((spec.exchange, spec.quote_asset.clone()))
                .or_insert((true, true));
            spec.deposit_enabled = base_flags.0;
            spec.withdraw_enabled = base_flags.1;
            spec.quote_deposit_enabled = quote_flags.0;
            spec.quote_withdraw_enabled = quote_flags.1;
            state
                .specs
                .insert((spec.exchange, spec.symbol.clone(), spec.instrument), spec);
        });
    }

    /// Updates the single-coin (`asset`, e.g. `BTC` or `USDT`) deposit & withdrawal health on `exchange`,
    /// and synchronizes every trading pair where `asset` serves as `base_asset` OR `quote_asset`.
    /// Passing a trading pair like `"BTC/USDT"` resolves to its `base_asset` (`"BTC"`) for backward compatibility.
    pub fn set_wallet_transfer_status(
        &self,
        exchange: ExchangeId,
        symbol_or_asset: &str,
        deposit_enabled: bool,
        withdraw_enabled: bool,
    ) {
        let raw = symbol_or_asset.trim().to_uppercase();
        let asset = split_symbol(&raw)
            .map(|(base, _)| base.to_string())
            .unwrap_or(raw);
        if asset.is_empty() {
            return;
        }
        self.mutate_snapshot(|state| {
            Self::set_wallet_status_in_snapshot(
                state,
                exchange,
                &asset,
                deposit_enabled,
                withdraw_enabled,
            );
        });
        self.persist_venue_snapshot(exchange);
    }

    fn set_wallet_status_in_snapshot(
        state: &mut CatalogSnapshot,
        exchange: ExchangeId,
        asset: &str,
        deposit_enabled: bool,
        withdraw_enabled: bool,
    ) {
        state.wallets.insert(
            (exchange, asset.to_string()),
            (deposit_enabled, withdraw_enabled),
        );
        for ((ex, _, _), spec) in state.specs.iter_mut() {
            if *ex == exchange {
                if spec.base_asset == asset {
                    spec.deposit_enabled = deposit_enabled;
                    spec.withdraw_enabled = withdraw_enabled;
                }
                if spec.quote_asset == asset {
                    spec.quote_deposit_enabled = deposit_enabled;
                    spec.quote_withdraw_enabled = withdraw_enabled;
                }
            }
        }
    }

    /// Replaces all per-coin wallet deposit/withdrawal overrides (used by `arb-worker` heartbeat sync).
    pub fn apply_wallet_overrides(&self, overrides: &[AssetWalletStatus]) {
        let affected_exchanges = self.mutate_snapshot(|state| {
            for val in state.wallets.values_mut() {
                *val = (true, true);
            }
            for spec in state.specs.values_mut() {
                spec.deposit_enabled = true;
                spec.withdraw_enabled = true;
                spec.quote_deposit_enabled = true;
                spec.quote_withdraw_enabled = true;
            }
            let mut touched: HashSet<ExchangeId> = HashSet::new();
            for ov in overrides {
                let raw = ov.asset.trim().to_uppercase();
                let asset = split_symbol(&raw)
                    .map(|(base, _)| base.to_string())
                    .unwrap_or(raw);
                if asset.is_empty() {
                    continue;
                }
                Self::set_wallet_status_in_snapshot(
                    state,
                    ov.exchange,
                    &asset,
                    ov.deposit_enabled,
                    ov.withdraw_enabled,
                );
                touched.insert(ov.exchange);
            }
            touched
        });
        for ex in affected_exchanges {
            self.persist_venue_snapshot(ex);
        }
    }

    pub fn asset_wallet_flags(&self, exchange: ExchangeId, asset: &str) -> (bool, bool) {
        let key = (exchange, asset.trim().to_uppercase());
        self.snapshot
            .load()
            .wallets
            .get(&key)
            .copied()
            .unwrap_or((true, true))
    }

    pub fn is_asset_deposit_enabled(&self, exchange: ExchangeId, asset: &str) -> bool {
        self.asset_wallet_flags(exchange, asset).0
    }

    pub fn is_asset_withdraw_enabled(&self, exchange: ExchangeId, asset: &str) -> bool {
        self.asset_wallet_flags(exchange, asset).1
    }

    pub fn is_asset_wallet_healthy(&self, exchange: ExchangeId, asset: &str) -> bool {
        let (dep, wd) = self.asset_wallet_flags(exchange, asset);
        dep && wd
    }

    pub fn asset_wallet_diagnosis(&self, exchange: ExchangeId, asset: &str) -> Option<String> {
        let asset_up = asset.trim().to_uppercase();
        let (dep, wd) = self.asset_wallet_flags(exchange, &asset_up);
        match (dep, wd) {
            (true, true) => None,
            (false, false) => Some(format!("{} deposit & withdrawal suspended", asset_up)),
            (false, true) => Some(format!("{} deposit suspended", asset_up)),
            (true, false) => Some(format!("{} withdrawal suspended", asset_up)),
        }
    }

    /// Checks BOTH `base_asset` and `quote_asset` wallets for a Spot trading pair (e.g. `BTC` AND `USDT` on `BTC/USDT`).
    pub fn pair_wallet_diagnosis(&self, exchange: ExchangeId, symbol: &str) -> Option<String> {
        let sym_up = symbol.trim().to_uppercase();
        let (base, quote) = if let Some((b, q)) = split_symbol(&sym_up) {
            (b.to_string(), q.to_string())
        } else if let Some(spec) = self.get(exchange, &sym_up, InstrumentType::Spot) {
            (spec.base_asset, spec.quote_asset)
        } else {
            return self.asset_wallet_diagnosis(exchange, &sym_up);
        };

        let mut issues = Vec::new();
        if let Some(b_diag) = self.asset_wallet_diagnosis(exchange, &base) {
            issues.push(b_diag);
        }
        if quote != base {
            if let Some(q_diag) = self.asset_wallet_diagnosis(exchange, &quote) {
                issues.push(q_diag);
            }
        }
        if issues.is_empty() {
            None
        } else {
            Some(issues.join("; "))
        }
    }

    /// Instrument-aware wallet validation:
    /// - `Spot` leg requires BOTH `base_asset` AND `quote_asset` wallets open on `exchange`.
    /// - `Perp` leg is margin-settled in `quote_asset` (e.g. `USDT`) with no base-coin chain transfer,
    ///   so it validates only the `quote_asset` margin wallet on `exchange`.
    pub fn leg_wallet_diagnosis(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Option<String> {
        match instrument {
            InstrumentType::Spot => self.pair_wallet_diagnosis(exchange, symbol),
            InstrumentType::Perp => {
                let sym_up = symbol.trim().to_uppercase();
                let quote = split_symbol(&sym_up)
                    .map(|(_, q)| q.to_string())
                    .or_else(|| {
                        self.get(exchange, &sym_up, InstrumentType::Perp)
                            .map(|s| s.quote_asset)
                    })
                    .unwrap_or_else(|| "USDT".to_string());
                self.asset_wallet_diagnosis(exchange, &quote)
            }
        }
    }

    pub fn is_wallet_healthy(&self, exchange: ExchangeId, symbol: &str) -> bool {
        self.pair_wallet_diagnosis(exchange, symbol).is_none()
    }

    pub fn list_asset_wallets(&self) -> Vec<AssetWalletStatus> {
        let snap = self.snapshot.load();
        Self::list_asset_wallets_from_snapshot(&snap)
    }

    fn list_asset_wallets_from_snapshot(snap: &CatalogSnapshot) -> Vec<AssetWalletStatus> {
        let mut list: Vec<AssetWalletStatus> = snap
            .wallets
            .iter()
            .map(|((ex, asset), (dep, wd))| {
                let mut open_chains = snap
                    .wallet_chains
                    .get(&(*ex, asset.clone()))
                    .cloned()
                    .unwrap_or_default();
                if open_chains.is_empty() {
                    open_chains = snap
                        .chains
                        .iter()
                        .filter(|c| c.asset.eq_ignore_ascii_case(asset) && c.is_open_on(*ex))
                        .map(|c| c.chain.clone())
                        .collect();
                }
                AssetWalletStatus {
                    exchange: *ex,
                    asset: asset.clone(),
                    deposit_enabled: *dep,
                    withdraw_enabled: *wd,
                    open_chains,
                }
            })
            .collect();
        list.sort_by(|a, b| {
            asset_priority_rank(&a.asset)
                .cmp(&asset_priority_rank(&b.asset))
                .then_with(|| a.asset.cmp(&b.asset))
                .then_with(|| a.exchange.cmp(&b.exchange))
        });
        list
    }

    pub fn list_non_default_wallets(&self) -> Vec<AssetWalletStatus> {
        self.list_asset_wallets()
            .into_iter()
            .filter(|w| !w.deposit_enabled || !w.withdraw_enabled)
            .collect()
    }

    pub fn list_specs(&self) -> Vec<InstrumentSpec> {
        let mut list: Vec<InstrumentSpec> = self.snapshot.load().specs.values().cloned().collect();
        list.sort_by(|a, b| {
            a.symbol
                .cmp(&b.symbol)
                .then_with(|| a.exchange.cmp(&b.exchange))
                .then_with(|| (a.instrument as u8).cmp(&(b.instrument as u8)))
        });
        list
    }

    pub fn list_chains(&self) -> Vec<ChainNetworkRoute> {
        self.snapshot.load().chains.clone()
    }

    /// Selects the lowest-fee blockchain currently open for both withdrawal on `from_ex` and deposit on `to_ex`,
    /// enforcing per-coin `withdraw_enabled` on `from_ex` and `deposit_enabled` on `to_ex`.
    pub fn recommend_optimal_chain(
        &self,
        asset: &str,
        from_ex: ExchangeId,
        to_ex: ExchangeId,
    ) -> Option<ChainNetworkRoute> {
        if !self.is_asset_withdraw_enabled(from_ex, asset)
            || !self.is_asset_deposit_enabled(to_ex, asset)
        {
            return None;
        }
        let snap = self.snapshot.load();
        snap.chains
            .iter()
            .filter(|c| {
                c.asset.eq_ignore_ascii_case(asset) && c.is_open_on(from_ex) && c.is_open_on(to_ex)
            })
            .min_by_key(|c| (c.withdraw_fee_usd, c.eta_secs))
            .cloned()
    }

    /// 判断某个交易对在指定交易所的现货或永续市场是否真实已上架（AstralX 仅开放 USDT 计价盘口，未执行过同步的其余交易所默认放行以兼容离线测试）。
    pub fn is_pair_listed(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> bool {
        let snap = self.snapshot.load();
        Self::is_pair_listed_in_snapshot(&snap, exchange, symbol, instrument)
    }

    /// 过滤并返回指定交易所已真实上架的交易对列表，供行情订阅与策略分片路由调用。
    pub fn filter_listed_symbols(
        &self,
        exchange: ExchangeId,
        symbols: &[String],
        instrument: InstrumentType,
    ) -> Vec<String> {
        let snap = self.snapshot.load();
        symbols
            .iter()
            .filter(|s| Self::is_pair_listed_in_snapshot(&snap, exchange, s, instrument))
            .cloned()
            .collect()
    }

    /// 记录运行期发现的某交易所未上架币对（如 AstralX `500015`），从目录移除并持久化避免重启后重复报错。
    pub fn mark_pair_unlisted(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) {
        let sym = symbol.trim().to_uppercase();
        let changed = self.mutate_snapshot(|state| {
            let inserted = state
                .unlisted_overrides
                .insert((exchange, sym.clone(), instrument));
            let removed = state
                .specs
                .remove(&(exchange, sym, instrument))
                .is_some();
            inserted || removed
        });
        if changed {
            self.catalog_epoch.fetch_add(1, Ordering::Relaxed);
            self.persist_venue_snapshot(exchange);
        }
    }

    /// 返回全部 5 家交易所的最新目录同步状态摘要。
    pub fn list_venue_sync_statuses(&self) -> Vec<VenueCatalogSyncStatus> {
        let snap = self.snapshot.load();
        ExchangeId::ALL
            .into_iter()
            .map(|ex| {
                if let Some(st) = snap.venue_sync.get(&ex) {
                    st.clone()
                } else {
                    let spot_n = snap
                        .specs
                        .keys()
                        .filter(|(e, _, i)| *e == ex && *i == InstrumentType::Spot)
                        .count();
                    let perp_n = snap
                        .specs
                        .keys()
                        .filter(|(e, _, i)| *e == ex && *i == InstrumentType::Perp)
                        .count();
                    let coin_n = snap.wallets.keys().filter(|(e, _)| *e == ex).count();
                    VenueCatalogSyncStatus {
                        exchange: ex,
                        synced: false,
                        last_sync_ms: 0,
                        spot_pairs_count: spot_n,
                        perp_pairs_count: perp_n,
                        coins_count: coin_n,
                        wallet_auth_synced: false,
                        sync_source: "builtin_seed".to_string(),
                        last_error: None,
                    }
                }
            })
            .collect()
    }

    /// 将单个交易所同步回来的规格与币种按市场子集（`Spot`/`Perp`）安全更新入内存：当某一子市场拉取失败或返回空集时，绝不删除存量 `Spot`/`Perp` 规格！
    fn apply_venue_snapshot(
        &self,
        exchange: ExchangeId,
        mut new_specs: Vec<InstrumentSpec>,
        new_wallets: Vec<AssetWalletStatus>,
        mut status: VenueCatalogSyncStatus,
        persist: bool,
    ) {
        let preserve_manual = !status.wallet_auth_synced;
        self.mutate_snapshot(|state| {
            if !new_wallets.is_empty() {
                let existing_paused: HashMap<String, (bool, bool)> = if preserve_manual {
                    state
                        .wallets
                        .iter()
                        .filter(|((ex, _), (d, w))| *ex == exchange && (!*d || !*w))
                        .map(|((_, a), flags)| (a.clone(), *flags))
                        .collect()
                } else {
                    HashMap::new()
                };
                state.wallets.retain(|(ex, _), _| *ex != exchange);
                state.wallet_chains.retain(|(ex, _), _| *ex != exchange);
                for w in new_wallets {
                    let flags = existing_paused
                        .get(&w.asset)
                        .copied()
                        .unwrap_or((w.deposit_enabled, w.withdraw_enabled));
                    state.wallets.insert((exchange, w.asset.clone()), flags);
                    if !w.open_chains.is_empty() {
                        state.wallet_chains.insert((exchange, w.asset), w.open_chains);
                    }
                }
            }
            for sp in &mut new_specs {
                if let Some((bd, bw)) = state.wallets.get(&(exchange, sp.base_asset.clone())) {
                    sp.deposit_enabled = *bd;
                    sp.withdraw_enabled = *bw;
                }
                if let Some((qd, qw)) = state.wallets.get(&(exchange, sp.quote_asset.clone())) {
                    sp.quote_deposit_enabled = *qd;
                    sp.quote_withdraw_enabled = *qw;
                }
            }
            let has_new_spot = new_specs.iter().any(|s| s.instrument == InstrumentType::Spot);
            let has_new_perp = new_specs.iter().any(|s| s.instrument == InstrumentType::Perp);
            state.specs.retain(|(ex, _, inst), _| {
                if *ex != exchange {
                    return true;
                }
                match inst {
                    InstrumentType::Spot => !has_new_spot,
                    InstrumentType::Perp => !has_new_perp,
                }
            });
            for sp in new_specs {
                if !state
                    .unlisted_overrides
                    .contains(&(exchange, sp.symbol.clone(), sp.instrument))
                {
                    state
                        .specs
                        .insert((exchange, sp.symbol.clone(), sp.instrument), sp);
                }
            }
            status.spot_pairs_count = state
                .specs
                .keys()
                .filter(|(e, _, i)| *e == exchange && *i == InstrumentType::Spot)
                .count();
            status.perp_pairs_count = state
                .specs
                .keys()
                .filter(|(e, _, i)| *e == exchange && *i == InstrumentType::Perp)
                .count();
            state.venue_sync.insert(exchange, status);
        });
        self.catalog_epoch.fetch_add(1, Ordering::Relaxed);
        if persist {
            self.persist_venue_snapshot(exchange);
        }
    }

    /// 将指定交易所当前内存中的币对、币种与同步状态序列化写入持久化数据库。
    fn persist_venue_snapshot(&self, exchange: ExchangeId) {
        let Some(ref store) = self.db else {
            return;
        };
        let snap_ref = self.snapshot.load();
        let specs: Vec<InstrumentSpec> = snap_ref
            .specs
            .values()
            .filter(|s| s.exchange == exchange)
            .cloned()
            .collect();
        let wallets: Vec<AssetWalletStatus> = Self::list_asset_wallets_from_snapshot(&snap_ref)
            .into_iter()
            .filter(|w| w.exchange == exchange)
            .collect();
        let unlisted_symbols: Vec<(String, InstrumentType)> = snap_ref
            .unlisted_overrides
            .iter()
            .filter(|(ex, _, _)| *ex == exchange)
            .map(|(_, s, i)| (s.clone(), *i))
            .collect();
        let status = snap_ref
            .venue_sync
            .get(&exchange)
            .cloned()
            .unwrap_or_else(|| VenueCatalogSyncStatus {
                exchange,
                synced: false,
                last_sync_ms: Utc::now().timestamp_millis(),
                spot_pairs_count: specs
                    .iter()
                    .filter(|s| s.instrument == InstrumentType::Spot)
                    .count(),
                perp_pairs_count: specs
                    .iter()
                    .filter(|s| s.instrument == InstrumentType::Perp)
                    .count(),
                coins_count: wallets.len(),
                wallet_auth_synced: false,
                sync_source: "manual_override".to_string(),
                last_error: None,
            });
        let snap = PersistedVenueCatalog {
            exchange,
            status,
            specs,
            wallets,
            unlisted_symbols,
        };
        if let Ok(raw_json) = serde_json::to_string(&snap) {
            let _ = store.upsert_catalog_snapshot_json(
                exchange.as_str(),
                Utc::now().timestamp_millis(),
                &raw_json,
            );
        }
    }

    /// 同步单个交易所的全量现货+永续币对与币种充提状态，并更新同步状态与数据库快照。
    pub async fn sync_single_venue(
        &self,
        exchange: ExchangeId,
        creds: Option<&VenueSyncCredentials>,
        store: Option<&MarketStore>,
    ) -> VenueCatalogSyncStatus {
        let snap = self.snapshot.load();
        let existing_specs: Vec<InstrumentSpec> = snap
            .specs
            .values()
            .filter(|s| s.exchange == exchange)
            .cloned()
            .collect();
        let unlisted_snapshot = snap.unlisted_overrides.clone();

        match fetch_venue_live_catalog(
            &self.http,
            exchange,
            creds,
            store,
            &existing_specs,
            &unlisted_snapshot,
        )
        .await
        {
            Ok(fetched) => {
                let spot_n = fetched
                    .specs
                    .iter()
                    .filter(|s| s.instrument == InstrumentType::Spot)
                    .count();
                let perp_n = fetched
                    .specs
                    .iter()
                    .filter(|s| s.instrument == InstrumentType::Perp)
                    .count();
                let st = VenueCatalogSyncStatus {
                    exchange,
                    synced: true,
                    last_sync_ms: Utc::now().timestamp_millis(),
                    spot_pairs_count: spot_n,
                    perp_pairs_count: perp_n,
                    coins_count: fetched.wallets.len(),
                    wallet_auth_synced: fetched.wallet_auth_synced,
                    sync_source: fetched.sync_source,
                    last_error: None,
                };
                self.apply_venue_snapshot(
                    exchange,
                    fetched.specs,
                    fetched.wallets,
                    st.clone(),
                    false,
                );
                let cat_bg = self.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    cat_bg.persist_venue_snapshot(exchange);
                })
                .await;
                st
            }
            Err(err) => {
                let mut prev = self
                    .list_venue_sync_statuses()
                    .into_iter()
                    .find(|s| s.exchange == exchange)
                    .expect("exchange status");
                prev.last_error = Some(err.to_string());
                self.mutate_snapshot(|state| {
                    state.venue_sync.insert(exchange, prev.clone());
                });
                prev
            }
        }
    }

    /// 兼容旧接口：并发同步所有无需私密凭证即可拉取的公开交易所目录，返回本次同步的规格总条数。
    pub async fn sync_live_exchange_specs(&self) -> Result<usize> {
        let mut total = 0usize;
        for ex in [
            ExchangeId::Binance,
            ExchangeId::Okx,
            ExchangeId::Bybit,
            ExchangeId::Hotcoin,
            ExchangeId::Hyperliquid,
        ] {
            let st = self.sync_single_venue(ex, None, None).await;
            if st.last_error.is_none() {
                total += st.spot_pairs_count + st.perp_pairs_count;
            }
        }
        Ok(total)
    }

    /// 按关键字、交易所、计价币与市场类型检索币对精度表（优先置顶已配置套利规则币对与主流币种）。
    pub fn query_specs(
        &self,
        query: &CatalogFilterQuery,
        priority_symbols: &HashSet<String>,
    ) -> (usize, Vec<InstrumentSpec>) {
        let kw = query
            .keyword
            .as_deref()
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty());
        let quote_f = query
            .quote_asset
            .as_deref()
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty() && s != "ALL");
        let cap = query.limit.clamp(1, 1500);

        let mut matched: Vec<InstrumentSpec> = self
            .snapshot
            .load()
            .specs
            .values()
            .filter(|s| {
                if let Some(ex) = query.exchange {
                    if s.exchange != ex {
                        return false;
                    }
                }
                if let Some(inst) = query.instrument {
                    if s.instrument != inst {
                        return false;
                    }
                }
                if let Some(ref qf) = quote_f {
                    if s.quote_asset != *qf {
                        return false;
                    }
                }
                if let Some(ref k) = kw {
                    if !s.symbol.contains(k)
                        && !s.base_asset.contains(k)
                        && !s.exchange.as_str().to_uppercase().contains(k)
                    {
                        return false;
                    }
                }
                true
            })
            .cloned()
            .collect();

        let total = matched.len();
        matched.sort_by(|a, b| {
            let pa = !priority_symbols.contains(&a.symbol);
            let pb = !priority_symbols.contains(&b.symbol);
            pa.cmp(&pb)
                .then_with(|| {
                    asset_priority_rank(&a.base_asset).cmp(&asset_priority_rank(&b.base_asset))
                })
                .then_with(|| a.symbol.cmp(&b.symbol))
                .then_with(|| a.exchange.cmp(&b.exchange))
                .then_with(|| (a.instrument as u8).cmp(&(b.instrument as u8)))
        });
        matched.truncate(cap);
        (total, matched)
    }

    /// 按关键字、交易所与异常状态检索单币种钱包充提表（优先置顶充提异常币种、活跃规则关联币种与主流币）。
    pub fn query_asset_wallets(
        &self,
        query: &CatalogFilterQuery,
        priority_assets: &HashSet<String>,
    ) -> (usize, Vec<AssetWalletStatus>) {
        let kw = query
            .keyword
            .as_deref()
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty());
        let cap = query.limit.clamp(1, 1500);

        let mut matched: Vec<AssetWalletStatus> = self
            .list_asset_wallets()
            .into_iter()
            .filter(|w| {
                if let Some(ex) = query.exchange {
                    if w.exchange != ex {
                        return false;
                    }
                }
                if query.abnormal_only && w.deposit_enabled && w.withdraw_enabled {
                    return false;
                }
                if let Some(ref k) = kw {
                    if !w.asset.contains(k) && !w.exchange.as_str().to_uppercase().contains(k) {
                        return false;
                    }
                }
                true
            })
            .collect();

        let total = matched.len();
        matched.sort_by(|a, b| {
            let abn_a = a.deposit_enabled && a.withdraw_enabled;
            let abn_b = b.deposit_enabled && b.withdraw_enabled;
            let pri_a = !priority_assets.contains(&a.asset);
            let pri_b = !priority_assets.contains(&b.asset);
            abn_a
                .cmp(&abn_b)
                .then_with(|| pri_a.cmp(&pri_b))
                .then_with(|| asset_priority_rank(&a.asset).cmp(&asset_priority_rank(&b.asset)))
                .then_with(|| a.asset.cmp(&b.asset))
                .then_with(|| a.exchange.cmp(&b.exchange))
        });
        matched.truncate(cap);
        (total, matched)
    }

    /// 聚合并检索跨交易所交易对上架矩阵（支持按关键字、计价币及最少共同上架交易所家数过滤）。
    pub fn query_aggregated_pairs(
        &self,
        query: &CatalogFilterQuery,
        priority_symbols: &HashSet<String>,
    ) -> (usize, Vec<AggregatedPairListing>) {
        let kw = query
            .keyword
            .as_deref()
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty());
        let quote_f = query
            .quote_asset
            .as_deref()
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty() && s != "ALL");
        let min_v = query.min_venues.max(1);
        let cap = query.limit.clamp(1, 1000);

        let mut agg: BTreeMap<String, AggregatedPairListing> = BTreeMap::new();
        let snap = self.snapshot.load();
        for sp in snap.specs.values() {
            if !Self::is_pair_listed_in_snapshot(&snap, sp.exchange, &sp.symbol, sp.instrument) {
                continue;
            }
            if let Some(ref qf) = quote_f {
                if sp.quote_asset != *qf {
                    continue;
                }
            }
            if let Some(ref k) = kw {
                if !sp.symbol.contains(k) && !sp.base_asset.contains(k) {
                    continue;
                }
            }
            let entry = agg
                .entry(sp.symbol.clone())
                .or_insert_with(|| AggregatedPairListing {
                    symbol: sp.symbol.clone(),
                    base_asset: sp.base_asset.clone(),
                    quote_asset: sp.quote_asset.clone(),
                    spot_exchanges: Vec::new(),
                    perp_exchanges: Vec::new(),
                });
            match sp.instrument {
                InstrumentType::Spot => {
                    if !entry.spot_exchanges.contains(&sp.exchange) {
                        entry.spot_exchanges.push(sp.exchange);
                    }
                }
                InstrumentType::Perp => {
                    if !entry.perp_exchanges.contains(&sp.exchange) {
                        entry.perp_exchanges.push(sp.exchange);
                    }
                }
            }
        }

        let mut rows: Vec<AggregatedPairListing> = agg
            .into_values()
            .filter(|item| {
                let mut uniq = item.spot_exchanges.clone();
                for p in &item.perp_exchanges {
                    if !uniq.contains(p) {
                        uniq.push(*p);
                    }
                }
                uniq.len() >= min_v
            })
            .map(|mut item| {
                item.spot_exchanges.sort();
                item.perp_exchanges.sort();
                item
            })
            .collect();

        let total = rows.len();
        rows.sort_by(|a, b| {
            let pa = !priority_symbols.contains(&a.symbol);
            let pb = !priority_symbols.contains(&b.symbol);
            let va = a.spot_exchanges.len() + a.perp_exchanges.len();
            let vb = b.spot_exchanges.len() + b.perp_exchanges.len();
            pa.cmp(&pb)
                .then_with(|| vb.cmp(&va))
                .then_with(|| {
                    asset_priority_rank(&a.base_asset).cmp(&asset_priority_rank(&b.base_asset))
                })
                .then_with(|| a.symbol.cmp(&b.symbol))
        });
        rows.truncate(cap);
        (total, rows)
    }

    /// 基于已同步的多交易所上架目录自动筛选高覆盖度、高活跃度多所共同上架 USDT 交易对（优先同时覆盖主流锚定所与二线目标所的活跃币种）。
    pub fn recommend_multi_venue_active_pairs(
        &self,
        min_venues: usize,
        max_pairs: usize,
    ) -> Vec<AggregatedPairListing> {
        const ACTIVE_BASES: &[&str] = &[
            "BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "SUI", "ARB", "AVAX", "LINK", "ADA", "LTC",
            "DOT", "NEAR", "APT", "OP", "TRX", "TON", "FIL", "ATOM", "UNI", "BCH", "PEPE", "WIF",
            "ETC", "AAVE",
        ];
        const STABLE_BASES: &[&str] = &["USDC", "FDUSD", "DAI", "TUSD", "USDP", "BUSD", "USDE"];

        let priority_set: HashSet<String> =
            ACTIVE_BASES.iter().map(|b| format!("{}/USDT", b)).collect();
        let (_, mut candidates) = self.query_aggregated_pairs(
            &CatalogFilterQuery {
                exchange: None,
                instrument: None,
                quote_asset: Some("USDT".to_string()),
                keyword: None,
                abnormal_only: false,
                min_venues: min_venues.max(2),
                limit: 600,
            },
            &priority_set,
        );

        candidates.retain(|item| !STABLE_BASES.contains(&item.base_asset.as_str()));
        candidates.sort_by(|a, b| {
            let score = |row: &AggregatedPairListing| -> (bool, bool, usize, usize) {
                let has_tier1 = row
                    .spot_exchanges
                    .iter()
                    .chain(&row.perp_exchanges)
                    .any(|e| {
                        matches!(e, ExchangeId::Binance | ExchangeId::Okx | ExchangeId::Bybit)
                    });
                let has_tier2 = row
                    .spot_exchanges
                    .iter()
                    .chain(&row.perp_exchanges)
                    .any(|e| {
                        matches!(
                            e,
                            ExchangeId::Hotcoin | ExchangeId::Astralx | ExchangeId::Hyperliquid
                        )
                    });
                let active_idx = ACTIVE_BASES
                    .iter()
                    .position(|x| *x == row.base_asset)
                    .unwrap_or(999);
                let coverage = row.spot_exchanges.len() + row.perp_exchanges.len();
                (
                    has_tier1 && (has_tier2 || coverage >= 4),
                    active_idx < 999,
                    coverage,
                    999usize.saturating_sub(active_idx),
                )
            };
            score(b)
                .cmp(&score(a))
                .then_with(|| a.symbol.cmp(&b.symbol))
        });
        candidates.truncate(max_pairs.clamp(4, 60));
        candidates
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn okx_ct_val_ssot_fixes_known_multipliers_and_fails_closed_on_unknown() {
        let cat = InstrumentCatalog::new();
        assert_eq!(okx_swap_contract_ct_val_ssot(Some(&cat), "AAVE/USDT").unwrap(), dec!(0.1));
        assert_eq!(okx_swap_contract_ct_val_ssot(Some(&cat), "ORDI/USDT").unwrap(), dec!(0.1));
        assert_eq!(okx_swap_contract_ct_val_ssot(Some(&cat), "HYPE/USDT").unwrap(), dec!(0.1));
        assert_eq!(okx_swap_contract_ct_val_ssot(Some(&cat), "OP/USDT").unwrap(), dec!(1));
        assert_eq!(okx_swap_contract_ct_val_ssot(Some(&cat), "WLD/USDT").unwrap(), dec!(1));
        assert_eq!(okx_swap_contract_ct_val_ssot(Some(&cat), "WIF/USDT").unwrap(), dec!(1));
        assert_eq!(okx_swap_contract_ct_val_ssot(Some(&cat), "BONK/USDT").unwrap(), dec!(100000));
        assert_eq!(okx_swap_contract_ct_val_ssot(Some(&cat), "FLOKI/USDT").unwrap(), dec!(100000));
        assert_eq!(okx_swap_contract_ct_val_ssot(Some(&cat), "SHIB/USDT").unwrap(), dec!(1000000));
        assert_eq!(okx_swap_contract_ct_val_ssot(Some(&cat), "PEPE/USDT").unwrap(), dec!(10000000));

        // 未知未收录币种绝不静默猜测 1.0，必须 Fail-Closed 返回 Err
        assert!(okx_swap_contract_ct_val_ssot(Some(&cat), "UNLISTEDXYZ999/USDT").is_err());

        // 若目录已通过实时 REST 拉取收录了该新币真实 ctVal，则优先返回目录权威值
        cat.upsert_spec(InstrumentSpec {
            exchange: ExchangeId::Okx,
            symbol: "UNLISTEDXYZ999/USDT".to_string(),
            instrument: InstrumentType::Perp,
            base_asset: "UNLISTEDXYZ999".to_string(),
            quote_asset: "USDT".to_string(),
            price_tick: dec!(0.001),
            qty_step: dec!(1),
            min_qty: dec!(1),
            min_notional_usd: dec!(5),
            contract_multiplier: dec!(50),
            funding_interval_hours: 8,
            deposit_enabled: true,
            withdraw_enabled: true,
            quote_deposit_enabled: true,
            quote_withdraw_enabled: true,
        });
        assert_eq!(
            okx_swap_contract_ct_val_ssot(Some(&cat), "UNLISTEDXYZ999-USDT-SWAP").unwrap(),
            dec!(50)
        );
    }

    #[test]
    fn ssot_dual_leg_realign_fails_closed_without_fx_and_supports_explicit_fx() {
        let cat = InstrumentCatalog::new();
        let eth_btc_bn = cat
            .get(ExchangeId::Binance, "ETH/BTC", InstrumentType::Spot)
            .unwrap();
        let eth_btc_okx = cat
            .get(ExchangeId::Okx, "ETH/BTC", InstrumentType::Spot)
            .unwrap();
        assert!(!is_usd_pegged_quote_asset(&eth_btc_bn.quote_asset));

        let buy_spec = crate::types::StrategyMarketSpec::new(
            eth_btc_bn.price_tick,
            eth_btc_bn.qty_step,
            eth_btc_bn.min_qty,
            eth_btc_bn.min_notional_usd,
            eth_btc_bn.contract_multiplier,
        );
        let sell_spec = crate::types::StrategyMarketSpec::new(
            eth_btc_okx.price_tick,
            eth_btc_okx.qty_step,
            eth_btc_okx.min_qty,
            eth_btc_okx.min_notional_usd,
            eth_btc_okx.contract_multiplier,
        );
        // 显式提供 BTC/USD = $95,000 时，$100 / (0.035 * 95,000) ≈ 0.0300 ETH
        let raw_qty = dec!(100) / (dec!(0.035) * dec!(95_000));
        let plan = crate::types::realign_same_symbol_dual_leg_sizing(
            crate::types::DualLegRealignInput {
                buy_qty: raw_qty,
                sell_qty: raw_qty,
                buy_instrument: InstrumentType::Spot,
                spot_buy_fee_rate: Decimal::ZERO,
                buy_price_usd: dec!(0.035) * dec!(95_000),
                sell_price_usd: dec!(0.0351) * dec!(95_000),
                buy_spec,
                sell_spec,
            },
        )
        .expect("valid ETH/BTC plan with BTC->USD fx");
        assert!(plan.sell_order_qty > dec!(0.029) && plan.sell_order_qty < dec!(0.031));
    }

    #[test]
    fn apply_venue_snapshot_preserves_existing_submarket_on_partial_or_empty_sync() {
        let cat = InstrumentCatalog::new();
        assert!(cat
            .get(ExchangeId::Binance, "BTC/USDT", InstrumentType::Spot)
            .is_some());
        assert!(cat
            .get(ExchangeId::Binance, "BTC/USDT", InstrumentType::Perp)
            .is_some());

        // 仅同步回 Spot 规格（Perp 子市场拉取失败为空）时，存量 Perp 规格必须完好保留
        let only_spot = vec![cat
            .get(ExchangeId::Binance, "BTC/USDT", InstrumentType::Spot)
            .unwrap()];
        cat.apply_venue_snapshot(
            ExchangeId::Binance,
            only_spot,
            Vec::new(),
            VenueCatalogSyncStatus {
                exchange: ExchangeId::Binance,
                synced: true,
                last_sync_ms: 1_765_000_000_000,
                spot_pairs_count: 1,
                perp_pairs_count: 0,
                coins_count: 0,
                wallet_auth_synced: false,
                sync_source: "partial_spot_only".to_string(),
                last_error: Some("perp endpoint timeout".to_string()),
            },
            false,
        );
        assert!(
            cat.get(ExchangeId::Binance, "BTC/USDT", InstrumentType::Perp)
                .is_some(),
            "existing Perp specs must not be wiped when Perp fetch returns empty"
        );
    }

    #[test]
    fn hyperliquid_5sigfig_tick_and_1000x_scaled_prefixes_work() {
        assert_eq!(parse_scaled_base_asset("1000PEPE"), ("PEPE".to_string(), dec!(1000)));
        assert_eq!(parse_scaled_base_asset("kPEPE"), ("PEPE".to_string(), dec!(1000)));
        assert_eq!(parse_scaled_base_asset("BTC"), ("BTC".to_string(), dec!(1)));

        let hl_btc_perp = InstrumentSpec {
            exchange: ExchangeId::Hyperliquid,
            symbol: "BTC/USDT".to_string(),
            instrument: InstrumentType::Perp,
            base_asset: "BTC".to_string(),
            quote_asset: "USDT".to_string(),
            price_tick: dec!(0.1), // 6 - szDecimals(5) = 1 decimal
            qty_step: dec!(0.00001),
            min_qty: dec!(0.00001),
            min_notional_usd: dec!(10),
            contract_multiplier: dec!(1),
            funding_interval_hours: 1,
            deposit_enabled: true,
            withdraw_enabled: true,
            quote_deposit_enabled: true,
            quote_withdraw_enabled: true,
        };
        // 95,123.4 超过 5 位有效数字，必须自动退化为整数 tick = 1
        assert_eq!(hl_btc_perp.round_price_to_tick(dec!(95123.4), false), dec!(95123));
        assert_eq!(hl_btc_perp.round_price_to_tick(dec!(95123.4), true), dec!(95124));
    }

    #[test]
    fn concurrent_catalog_readers_and_writers_never_deadlock() {
        let cat = InstrumentCatalog::new();
        let mut handles = Vec::new();
        for r_idx in 0..4 {
            let reader_cat = cat.clone();
            handles.push(std::thread::spawn(move || {
                let query = CatalogFilterQuery {
                    limit: 200,
                    min_venues: 1,
                    ..Default::default()
                };
                let priority = HashSet::new();
                for iter in 0..250 {
                    let (total, rows) = reader_cat.query_aggregated_pairs(&query, &priority);
                    assert!(total > 0 && !rows.is_empty());
                    let _ = reader_cat.is_pair_listed(
                        ExchangeId::Binance,
                        "BTC/USDT",
                        InstrumentType::Spot,
                    );
                    let _ = reader_cat.list_venue_sync_statuses();
                    if (r_idx + iter) % 5 == 0 {
                        let _ = reader_cat.get(
                            ExchangeId::Okx,
                            "ETH/USDT",
                            InstrumentType::Perp,
                        );
                    }
                }
            }));
        }
        let writer_cat = cat.clone();
        handles.push(std::thread::spawn(move || {
            let base_spot = writer_cat
                .get(ExchangeId::Binance, "BTC/USDT", InstrumentType::Spot)
                .expect("BTC/USDT spot seed");
            for i in 0..120 {
                writer_cat.apply_venue_snapshot(
                    ExchangeId::Binance,
                    vec![base_spot.clone()],
                    Vec::new(),
                    VenueCatalogSyncStatus {
                        exchange: ExchangeId::Binance,
                        synced: true,
                        last_sync_ms: 1_765_000_000_000 + i,
                        spot_pairs_count: 1,
                        perp_pairs_count: 0,
                        coins_count: 2,
                        wallet_auth_synced: false,
                        sync_source: "stress_test".to_string(),
                        last_error: None,
                    },
                    false,
                );
                if i % 3 == 0 {
                    writer_cat.set_wallet_transfer_status(
                        ExchangeId::Binance,
                        "BTC",
                        i % 2 == 0,
                        true,
                    );
                } else if i % 3 == 1 {
                    writer_cat.mark_pair_unlisted(
                        ExchangeId::Hotcoin,
                        "TESTUNLISTED/USDT",
                        InstrumentType::Spot,
                    );
                }
            }
        }));
        for h in handles {
            h.join().expect("reader/writer thread must finish without deadlock");
        }
    }
}
