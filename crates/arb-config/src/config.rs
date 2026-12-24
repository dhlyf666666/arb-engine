use std::collections::HashMap;
use std::env;
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::types::{ExchangeId, InstrumentType};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    Paper,
    Live,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedMode {
    Simulated,
    HybridAuto,
    Live,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DatabaseDriver {
    /// Cloud or self-hosted PostgreSQL (Aiven, Supabase, Neon, AWS/Alibaba RDS)
    #[serde(alias = "pg", alias = "postgresql")]
    Postgres,
    /// Cloud or self-hosted MySQL 8.x / TiDB Cloud Serverless / MariaDB
    #[serde(alias = "mariadb", alias = "tidb")]
    Mysql,
    /// Embedded local SQLite WAL file (`data/arbitrage.db`, default when no DB env vars are set)
    #[default]
    Sqlite,
}

impl DatabaseDriver {
    pub fn as_str(&self) -> &'static str {
        match self {
            DatabaseDriver::Postgres => "postgres",
            DatabaseDriver::Mysql => "mysql",
            DatabaseDriver::Sqlite => "sqlite",
        }
    }

    pub fn parse_flexible(raw: &str) -> Option<Self> {
        match raw.trim().to_lowercase().as_str() {
            "postgres" | "postgresql" | "pg" => Some(DatabaseDriver::Postgres),
            "mysql" | "tidb" | "mariadb" => Some(DatabaseDriver::Mysql),
            "sqlite" | "sqlite3" => Some(DatabaseDriver::Sqlite),
            _ => None,
        }
    }
}

fn default_db_max_conns() -> u32 {
    10
}
fn default_db_min_conns() -> u32 {
    1
}
fn default_db_connect_timeout_ms() -> u64 {
    15_000
}
fn default_db_fallback_sqlite() -> bool {
    false
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseConfig {
    #[serde(default)]
    pub driver: DatabaseDriver,
    #[serde(default)]
    pub url: String,
    #[serde(default = "default_db_max_conns")]
    pub max_connections: u32,
    #[serde(default = "default_db_min_conns")]
    pub min_connections: u32,
    #[serde(default = "default_db_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    #[serde(default = "default_db_fallback_sqlite")]
    pub fallback_to_sqlite: bool,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            driver: DatabaseDriver::Sqlite,
            url: String::new(),
            max_connections: 10,
            min_connections: 1,
            connect_timeout_ms: 15_000,
            fallback_to_sqlite: false,
        }
    }
}

/// 按候选环境变量名顺序读取第一个非空值。
fn first_non_empty_var<F>(get_var: &F, keys: &[&str]) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    for key in keys {
        if let Some(val) = get_var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

/// 根据独立环境变量（驱动类型、主机、端口、账号、密码、库名、SSL 模式）安全拼装数据库 DSN，自动对账号密码做 URL 编码。
fn assemble_dsn_from_discrete_vars<F>(driver: DatabaseDriver, host: &str, get_var: &F) -> String
where
    F: Fn(&str) -> Option<String>,
{
    let (scheme, default_port, default_db, ssl_param_key) = match driver {
        DatabaseDriver::Mysql => ("mysql", 3306u16, "arbitrage", "ssl-mode"),
        _ => ("postgres", 5432u16, "postgres", "sslmode"),
    };
    let port = first_non_empty_var(get_var, &["ARB_DB_PORT", "DB_PORT"])
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(default_port);
    let db_name = first_non_empty_var(
        get_var,
        &["ARB_DB_NAME", "ARB_DB_DATABASE", "DB_NAME", "DB_DATABASE"],
    )
    .unwrap_or_else(|| default_db.to_string());
    let user = first_non_empty_var(
        get_var,
        &["ARB_DB_USER", "ARB_DB_USERNAME", "DB_USER", "DB_USERNAME"],
    );
    let password = first_non_empty_var(
        get_var,
        &["ARB_DB_PASSWORD", "ARB_DB_PASS", "DB_PASSWORD", "DB_PASS"],
    );
    let ssl_mode = first_non_empty_var(get_var, &["ARB_DB_SSL_MODE", "DB_SSL_MODE"]);

    let base_raw = format!(
        "{}://{}:{}/{}",
        scheme,
        host.trim(),
        port,
        db_name.trim_start_matches('/')
    );
    let Ok(mut parsed) = url::Url::parse(&base_raw) else {
        return base_raw;
    };
    if let Some(ref u) = user {
        let _ = parsed.set_username(u);
    }
    if let Some(ref p) = password {
        let _ = parsed.set_password(Some(p));
    }
    if let Some(ref mode) = ssl_mode {
        parsed.query_pairs_mut().append_pair(ssl_param_key, mode);
    }
    parsed.to_string()
}

impl DatabaseConfig {
    /// 从进程环境变量解析数据库配置：支持分离字段（类型/主机/端口/账号/密码/库名/SSL）或完整 URL；未指定任何数据库环境变量时自动退化为本地 SQLite。
    pub fn from_env() -> Self {
        Self::from_env_vars(|k| env::var(k).ok())
    }

    /// 基于给定变量读取闭包解析数据库配置，便于单测无全局副作用地验证各类环境变量组合。
    pub fn from_env_vars<F>(get_var: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let mut cfg = Self::default();
        if let Some(max_s) =
            first_non_empty_var(&get_var, &["ARB_DB_MAX_CONNECTIONS", "DB_MAX_CONNECTIONS"])
        {
            if let Ok(n) = max_s.parse::<u32>() {
                cfg.max_connections = n.clamp(1, 64);
            }
        }
        if let Some(min_s) =
            first_non_empty_var(&get_var, &["ARB_DB_MIN_CONNECTIONS", "DB_MIN_CONNECTIONS"])
        {
            if let Ok(n) = min_s.parse::<u32>() {
                cfg.min_connections = n.clamp(1, cfg.max_connections);
            }
        }
        if let Some(to_s) = first_non_empty_var(
            &get_var,
            &["ARB_DB_CONNECT_TIMEOUT_MS", "DB_CONNECT_TIMEOUT_MS"],
        ) {
            if let Ok(ms) = to_s.parse::<u64>() {
                cfg.connect_timeout_ms = ms.clamp(500, 60_000);
            }
        }
        if let Some(fb_s) = first_non_empty_var(
            &get_var,
            &["ARB_DATABASE_FALLBACK_SQLITE", "ARB_DB_FALLBACK_SQLITE"],
        ) {
            match fb_s.to_lowercase().as_str() {
                "false" | "0" | "no" => cfg.fallback_to_sqlite = false,
                "true" | "1" | "yes" => cfg.fallback_to_sqlite = true,
                _ => {}
            }
        }

        let explicit_drv = first_non_empty_var(
            &get_var,
            &["ARB_DB_DRIVER", "ARB_DATABASE_DRIVER", "DB_DRIVER"],
        )
        .and_then(|s| DatabaseDriver::parse_flexible(&s));

        if let Some(full_url) = first_non_empty_var(&get_var, &["ARB_DATABASE_URL", "DATABASE_URL"])
        {
            cfg.url = full_url;
            cfg.driver = explicit_drv.unwrap_or_default();
            cfg.driver = cfg.effective_driver();
            return cfg;
        }

        if explicit_drv == Some(DatabaseDriver::Sqlite) {
            cfg.driver = DatabaseDriver::Sqlite;
            return cfg;
        }

        if let Some(host) = first_non_empty_var(&get_var, &["ARB_DB_HOST", "DB_HOST"]) {
            let inferred_drv = explicit_drv.unwrap_or_else(|| {
                let is_mysql_port = first_non_empty_var(&get_var, &["ARB_DB_PORT", "DB_PORT"])
                    .as_deref()
                    == Some("3306");
                if is_mysql_port {
                    DatabaseDriver::Mysql
                } else {
                    DatabaseDriver::Postgres
                }
            });
            cfg.driver = inferred_drv;
            cfg.url = assemble_dsn_from_discrete_vars(inferred_drv, &host, &get_var);
            return cfg;
        }

        // 未提供 URL 且未提供主机地址：若显式要求非兜底(fallback_to_sqlite=false)且指定了云驱动则保留以便启动报错，否则直接退化为本地 SQLite
        if let Some(drv) = explicit_drv {
            if !cfg.fallback_to_sqlite {
                cfg.driver = drv;
                return cfg;
            }
        }
        cfg.driver = DatabaseDriver::Sqlite;
        cfg.url.clear();
        cfg
    }

    /// Resolves effective SQL driver from explicit `driver` setting and URL scheme.
    pub fn effective_driver(&self) -> DatabaseDriver {
        let trimmed = self.url.trim().to_lowercase();
        if trimmed.starts_with("mysql://") || trimmed.starts_with("mariadb://") {
            DatabaseDriver::Mysql
        } else if trimmed.starts_with("postgres://") || trimmed.starts_with("postgresql://") {
            DatabaseDriver::Postgres
        } else if trimmed.starts_with("sqlite:") {
            DatabaseDriver::Sqlite
        } else {
            self.driver
        }
    }

    pub fn masked_url(&self) -> String {
        mask_database_url(&self.url)
    }
}

/// Extracts a raw password from a database URL if present so error formatters can scrub it.
fn extract_raw_password(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if let Ok(parsed) = url::Url::parse(trimmed) {
        if let Some(pwd) = parsed.password() {
            if !pwd.is_empty() && pwd != "****" {
                return Some(pwd.to_string());
            }
        }
    }
    if let (Some(scheme_sep), Some(at_pos)) = (trimmed.find("://"), trimmed.rfind('@')) {
        let auth_part = &trimmed[scheme_sep + 3..at_pos];
        if let Some(colon_pos) = auth_part.find(':') {
            let pwd = &auth_part[colon_pos + 1..];
            if !pwd.is_empty() && pwd != "****" {
                return Some(pwd.to_string());
            }
        }
    }
    None
}

/// Formats the full `anyhow::Error` causal chain (`{:#}`) so inner `sqlx` / TLS / DNS / auth diagnostics
/// are never swallowed, while scrubbing any password from `raw_url` and appending actionable hints.
pub fn format_database_error(err: &anyhow::Error, raw_url: &str) -> String {
    let mut full = format!("{:#}", err);
    if let Some(pwd) = extract_raw_password(raw_url) {
        full = full.replace(&pwd, "****");
        if let Ok(decoded) = url::Url::parse(&format!("http://u:{}@localhost", pwd)) {
            if let Some(dp) = decoded.password() {
                if !dp.is_empty() && dp != "****" {
                    full = full.replace(dp, "****");
                }
            }
        }
    }

    let lower = full.to_lowercase();
    let hint = if lower.contains("click_to") || lower.contains("reveal_password") {
        Some("排查建议: 连接串仍包含 Aiven 占位符 CLICK_TO:REVEAL_PASSWORD，请先在 Aiven 控制台显示真实密码后再复制 (Replace CLICK_TO:REVEAL_PASSWORD with real password)")
    } else if lower.contains("password authentication failed")
        || lower.contains("access denied for user")
    {
        Some("排查建议: 数据库账号或密码认证失败，请核对 Aiven Service URI 中的最新密码并确保无多余空格 (Verify database username & latest password)")
    } else if lower.contains("lookup address")
        || lower.contains("nodename nor servname")
        || lower.contains("name or service not known")
        || lower.contains("no such host")
    {
        Some("排查建议: DNS 尚未生效或被本地代理拦截 — 若刚创建 Aiven 实例，请等待左上角状态从 Rebuilding 变为绿色 Running（约 2~4 分钟）；若使用代理软件请开启 TUN 模式 (Wait for Aiven status 'Running' or check DNS/TUN proxy)")
    } else if lower.contains("unknownissuer") || lower.contains("invalidcertificate") {
        Some("排查建议: 云数据库使用私有自签 CA 证书，请确保连接串末尾带有 ?sslmode=require (Append ?sslmode=require for self-signed cloud CA)")
    } else if lower.contains("timed out")
        || lower.contains("connection refused")
        || lower.contains("connection reset")
    {
        Some("排查建议: TCP/TLS 握手超时或端口不可达 — ① 请确认 Aiven 左上角状态已变为绿色 Running；② 跨洋连接北美/欧洲节点建议将超时设为 15000~20000 ms；③ 若本机开有系统代理（仅代理网页 443 端口），非标数据库端口（如 10470）需开启 TUN 模式或确认网络可直连 (Ensure service is 'Running', timeout >= 15000ms, and custom DB TCP port is reachable)")
    } else {
        None
    };

    if let Some(h) = hint {
        format!("{} | {}", full, h)
    } else {
        full
    }
}

/// Masks any password inside a database connection URL (`postgres://user:****@host:5432/db`).
pub fn mask_database_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if let Ok(mut parsed) = url::Url::parse(trimmed) {
        if parsed.password().is_some() {
            let _ = parsed.set_password(Some("****"));
        }
        return parsed.to_string();
    }
    if let (Some(scheme_sep), Some(at_pos)) = (trimmed.find("://"), trimmed.rfind('@')) {
        let auth_part = &trimmed[scheme_sep + 3..at_pos];
        if let Some(colon_pos) = auth_part.find(':') {
            let user = &auth_part[..colon_pos];
            return format!(
                "{}://{}:****@{}",
                &trimmed[..scheme_sep],
                user,
                &trimmed[at_pos + 1..]
            );
        }
    }
    trimmed.to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemConfig {
    pub execution_mode: ExecutionMode,
    pub feed_mode: FeedMode,
    /// 是否在空库启动时自动注入本地演示账户、演示路由规则与模拟资产余额（生产默认关闭）。
    #[serde(default)]
    pub seed_demo_data: bool,
    pub symbols: Vec<String>,
    pub server: ServerConfig,
    #[serde(default)]
    pub database: DatabaseConfig,
    #[serde(default)]
    pub cluster: ClusterRuntimeConfig,
    pub exchanges: ExchangesConfig,
    pub strategies: StrategiesConfig,
    pub risk: RiskConfig,
    #[serde(default)]
    pub alerts: AlertsConfig,
    pub paper: PaperConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterRuntimeConfig {
    #[serde(default)]
    pub node_role: crate::types::NodeRole,
    pub worker_shards: usize,
    pub wal_queue_capacity: usize,
    pub wal_batch_size: usize,
    pub wal_flush_interval_ms: u64,
    pub strategy_sla_budget_us: u64,
    pub rcu_books_cap: usize,
}

impl Default for ClusterRuntimeConfig {
    fn default() -> Self {
        Self {
            node_role: crate::types::NodeRole::AllInOne,
            worker_shards: 4,
            wal_queue_capacity: 8192,
            wal_batch_size: 64,
            wal_flush_interval_ms: 40,
            strategy_sla_budget_us: 8000,
            rcu_books_cap: 32,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub ws_push_interval_ms: u64,
}

fn default_astralx_endpoint() -> ExchangeEndpointConfig {
    ExchangeEndpointConfig {
        enabled: true,
        spot_ws_url: "wss://ws.astralx.com/market/openapi/spot/websocket".to_string(),
        perp_ws_url: "wss://ws.astralx.com/market/openapi/future/websocket".to_string(),
        spot_rest_url: "https://www.astralx.com".to_string(),
        perp_rest_url: "https://www.astralx.com".to_string(),
        maker_fee_bps: dec!(10.0),
        perp_maker_fee_bps: Some(dec!(2.0)),
        taker_fee_bps: dec!(10.0),
        perp_taker_fee_bps: dec!(5.0),
        spot_symbol_fees: HashMap::new(),
        perp_symbol_fees: HashMap::new(),
    }
}

/// 返回 Hotcoin Global 默认网关端点与费率配置（现货 REST `api.hotcoinfin.com` / WS `wss.hotcoinfin.com`，永续 `api-ct.hotcoin.fit` / `wss-ct.hotcoin.fit`）。
fn default_hotcoin_endpoint() -> ExchangeEndpointConfig {
    ExchangeEndpointConfig {
        enabled: true,
        spot_ws_url: "wss://wss.hotcoinfin.com/trade/multiple".to_string(),
        perp_ws_url: "wss://wss-ct.hotcoin.fit".to_string(),
        spot_rest_url: "https://api.hotcoinfin.com".to_string(),
        perp_rest_url: "https://api-ct.hotcoin.fit".to_string(),
        maker_fee_bps: dec!(20.0),
        perp_maker_fee_bps: Some(dec!(2.0)),
        taker_fee_bps: dec!(20.0),
        perp_taker_fee_bps: dec!(6.0),
        spot_symbol_fees: HashMap::new(),
        perp_symbol_fees: HashMap::new(),
    }
}

/// 返回 Hyperliquid L1 原生链上订单簿默认网关端点与 Tier 0 基础费率配置（现货 Maker `4.0 bps` / Taker `7.0 bps`，永续 Maker `1.5 bps` / Taker `4.5 bps`）。
pub fn default_hyperliquid_endpoint() -> ExchangeEndpointConfig {
    ExchangeEndpointConfig {
        enabled: true,
        spot_ws_url: "wss://api.hyperliquid.xyz/ws".to_string(),
        perp_ws_url: "wss://api.hyperliquid.xyz/ws".to_string(),
        spot_rest_url: "https://api.hyperliquid.xyz".to_string(),
        perp_rest_url: "https://api.hyperliquid.xyz".to_string(),
        maker_fee_bps: dec!(4.0),
        perp_maker_fee_bps: Some(dec!(1.5)),
        taker_fee_bps: dec!(7.0),
        perp_taker_fee_bps: dec!(4.5),
        spot_symbol_fees: HashMap::new(),
        perp_symbol_fees: HashMap::new(),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangesConfig {
    pub binance: ExchangeEndpointConfig,
    pub okx: ExchangeEndpointConfig,
    pub bybit: ExchangeEndpointConfig,
    #[serde(default = "default_astralx_endpoint")]
    pub astralx: ExchangeEndpointConfig,
    #[serde(default = "default_hotcoin_endpoint")]
    pub hotcoin: ExchangeEndpointConfig,
    #[serde(default = "default_hyperliquid_endpoint")]
    pub hyperliquid: ExchangeEndpointConfig,
}

impl ExchangesConfig {
    pub fn get(&self, exchange: ExchangeId) -> &ExchangeEndpointConfig {
        match exchange {
            ExchangeId::Binance => &self.binance,
            ExchangeId::Okx => &self.okx,
            ExchangeId::Bybit => &self.bybit,
            ExchangeId::Astralx => &self.astralx,
            ExchangeId::Hotcoin => &self.hotcoin,
            ExchangeId::Hyperliquid => &self.hyperliquid,
        }
    }

    pub fn enabled_exchanges(&self) -> Vec<ExchangeId> {
        let mut out = Vec::with_capacity(6);
        if self.binance.enabled {
            out.push(ExchangeId::Binance);
        }
        if self.okx.enabled {
            out.push(ExchangeId::Okx);
        }
        if self.bybit.enabled {
            out.push(ExchangeId::Bybit);
        }
        if self.astralx.enabled {
            out.push(ExchangeId::Astralx);
        }
        if self.hotcoin.enabled {
            out.push(ExchangeId::Hotcoin);
        }
        if self.hyperliquid.enabled {
            out.push(ExchangeId::Hyperliquid);
        }
        out
    }

    /// 全系统唯一单腿手续费基点（bps）查询事实源（按交易所、市场类型与 Maker/Taker 角色解析；未配置独立永续 Maker 费率时保守不低于永续 Taker 下限）。
    pub fn fee_bps(
        &self,
        exchange: ExchangeId,
        instrument: InstrumentType,
        is_maker: bool,
    ) -> Decimal {
        let cfg = self.get(exchange);
        match (instrument, is_maker) {
            (InstrumentType::Spot, false) => cfg.taker_fee_bps,
            (InstrumentType::Spot, true) => cfg.maker_fee_bps,
            (InstrumentType::Perp, false) => cfg.perp_taker_fee_bps,
            (InstrumentType::Perp, true) => cfg
                .perp_maker_fee_bps
                .unwrap_or_else(|| cfg.maker_fee_bps.min(cfg.perp_taker_fee_bps)),
        }
    }

    /// 零堆分配单币对精准手续费基点（bps）查询：优先匹配 `spot_symbol_fees` / `perp_symbol_fees`，未命中回退 `fee_bps` 基准。
    pub fn fee_bps_for(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
        is_maker: bool,
    ) -> Decimal {
        let cfg = self.get(exchange);
        let map = match instrument {
            InstrumentType::Spot => &cfg.spot_symbol_fees,
            InstrumentType::Perp => &cfg.perp_symbol_fees,
        };
        if !map.is_empty() {
            let entry = if symbol.bytes().any(|b| b.is_ascii_lowercase()) {
                map.get(&symbol.to_ascii_uppercase())
            } else {
                map.get(symbol)
            };
            if let Some(&(maker_bps, taker_bps)) = entry {
                return if is_maker { maker_bps } else { taker_bps };
            }
        }
        self.fee_bps(exchange, instrument, is_maker)
    }

    pub fn taker_fee_rate(&self, exchange: ExchangeId, instrument: InstrumentType) -> Decimal {
        self.fee_bps(exchange, instrument, false) / dec!(10000)
    }

    /// 计算指定交易所与市场类型的被动做市（Post-Only Maker）手续费率（复用 `fee_bps` 单一事实源）。
    pub fn maker_fee_rate(&self, exchange: ExchangeId, instrument: InstrumentType) -> Decimal {
        self.fee_bps(exchange, instrument, true) / dec!(10000)
    }

    /// 计算指定交易所、交易对与市场类型的吃单（Taker）手续费率（复用 `fee_bps_for` 单一事实源）。
    pub fn taker_fee_rate_for(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Decimal {
        self.fee_bps_for(exchange, symbol, instrument, false) / dec!(10000)
    }

    /// 计算指定交易所、交易对与市场类型的挂单（Post-Only Maker）手续费率（复用 `fee_bps_for` 单一事实源）。
    pub fn maker_fee_rate_for(
        &self,
        exchange: ExchangeId,
        symbol: &str,
        instrument: InstrumentType,
    ) -> Decimal {
        self.fee_bps_for(exchange, symbol, instrument, true) / dec!(10000)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeEndpointConfig {
    pub enabled: bool,
    pub spot_ws_url: String,
    pub perp_ws_url: String,
    pub spot_rest_url: String,
    pub perp_rest_url: String,
    pub maker_fee_bps: Decimal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perp_maker_fee_bps: Option<Decimal>,
    pub taker_fee_bps: Decimal,
    pub perp_taker_fee_bps: Decimal,
    /// 运行期现货单币对精准/成交校准费率映射（大写 `"BASE/QUOTE" -> (maker_bps, taker_bps)`）。
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub spot_symbol_fees: HashMap<String, (Decimal, Decimal)>,
    /// 运行期永续单币对精准/成交校准费率映射（大写 `"BASE/QUOTE" -> (maker_bps, taker_bps)`）。
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub perp_symbol_fees: HashMap<String, (Decimal, Decimal)>,
}

impl ExchangeEndpointConfig {
    /// 全量替换当前交易所的运行期币对级精准费率映射表（统一规范化为大写 `"BASE/QUOTE"`）。
    pub fn set_symbol_overrides(&mut self, overrides: &[crate::types::SymbolFeeOverride]) {
        self.spot_symbol_fees.clear();
        self.perp_symbol_fees.clear();
        for item in overrides {
            let key = item.symbol.trim().to_ascii_uppercase();
            if key.is_empty() {
                continue;
            }
            let pair = (item.maker_bps, item.taker_bps);
            match item.instrument {
                InstrumentType::Spot => {
                    self.spot_symbol_fees.insert(key, pair);
                }
                InstrumentType::Perp => {
                    self.perp_symbol_fees.insert(key, pair);
                }
            }
        }
    }

    /// 判断当前运行期币对级费率映射表是否与传入覆盖切片完全一致。
    pub fn matches_symbol_overrides(&self, overrides: &[crate::types::SymbolFeeOverride]) -> bool {
        let mut spot_cnt = 0usize;
        let mut perp_cnt = 0usize;
        for item in overrides {
            let key = item.symbol.trim().to_ascii_uppercase();
            if key.is_empty() {
                continue;
            }
            let pair = (item.maker_bps, item.taker_bps);
            match item.instrument {
                InstrumentType::Spot => {
                    spot_cnt += 1;
                    if self.spot_symbol_fees.get(&key) != Some(&pair) {
                        return false;
                    }
                }
                InstrumentType::Perp => {
                    perp_cnt += 1;
                    if self.perp_symbol_fees.get(&key) != Some(&pair) {
                        return false;
                    }
                }
            }
        }
        self.spot_symbol_fees.len() == spot_cnt && self.perp_symbol_fees.len() == perp_cnt
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategiesConfig {
    pub spatial: SpatialStrategyConfig,
    pub funding: FundingStrategyConfig,
    pub triangular: TriangularStrategyConfig,
    #[serde(default)]
    pub dislocation: DislocationStrategyConfig,
}

impl StrategiesConfig {
    /// 计算指定 `AlgorithmId` 对应的运行期策略决策配置 SHA-256 指纹（`sha256:<64-hex>`）：
    /// 任一影响机会筛选/触发/规模的阈值变更均自动使旧验证报告与模型失效。
    pub fn runtime_decision_fingerprint(&self, algo: arb_types::AlgorithmId) -> String {
        use arb_types::{compute_sha256_digest, AlgorithmId};
        let norm_dec = |d: Decimal| d.normalize().to_string();
        let canon_syms = |syms: &[String]| -> String {
            let mut list: Vec<String> = syms
                .iter()
                .map(|s| s.trim().to_ascii_uppercase())
                .filter(|s| !s.is_empty())
                .collect();
            list.sort();
            list.dedup();
            list.join(",")
        };
        match algo {
            AlgorithmId::SpatialTakerTaker
            | AlgorithmId::SpatialMakerTaker
            | AlgorithmId::PerpSpatialTaker
            | AlgorithmId::PerpBasisMeanReversion
            | AlgorithmId::LeadLagMakerBasisMr
            | AlgorithmId::VipVolumeRebalanceAssist => {
                let s = &self.spatial;
                let payload = format!(
                    "spatial|en={}|min={}|n={}|slip={}|depth={}|skew={}|syms={}",
                    s.enabled,
                    norm_dec(s.min_net_spread_bps),
                    norm_dec(s.target_notional_usd),
                    norm_dec(s.slippage_buffer_bps),
                    norm_dec(s.min_depth_coverage_ratio),
                    norm_dec(s.inventory_skew_bias_bps),
                    canon_syms(&s.symbols),
                );
                compute_sha256_digest(b"arb_runtime_strategy_cfg_v2:", &[payload.as_bytes()])
            }
            AlgorithmId::DerivativesFundingLifecycle | AlgorithmId::CrossPerpFundingArb => {
                let f = &self.funding;
                let payload = format!(
                    "funding|en={}|min_fr={}|min_apr={}|exit_apr={}|basis={}|n={}|max_pos={}|syms={}",
                    f.enabled,
                    norm_dec(f.min_funding_rate_bps),
                    norm_dec(f.min_annualized_yield_pct),
                    norm_dec(f.auto_exit_annualized_yield_pct),
                    norm_dec(f.max_adverse_basis_bps),
                    norm_dec(f.target_notional_usd),
                    f.max_open_positions,
                    canon_syms(&f.symbols),
                );
                compute_sha256_digest(b"arb_runtime_strategy_cfg_v2:", &[payload.as_bytes()])
            }
            AlgorithmId::AutoGraphTriangular | AlgorithmId::StablecoinBridgeFx => {
                let t = &self.triangular;
                let mut cycles: Vec<String> = t
                    .cycles
                    .iter()
                    .map(|c| {
                        format!(
                            "{}:{}>{}>{}:{}/{}/{}",
                            c.name.trim(),
                            c.quote_asset.trim().to_ascii_uppercase(),
                            c.intermediate_a.trim().to_ascii_uppercase(),
                            c.intermediate_b.trim().to_ascii_uppercase(),
                            c.leg1_symbol.trim().to_ascii_uppercase(),
                            c.leg2_symbol.trim().to_ascii_uppercase(),
                            c.leg3_symbol.trim().to_ascii_uppercase(),
                        )
                    })
                    .collect();
                cycles.sort();
                let payload = format!(
                    "triangular|en={}|min={}|n={}|cycles={}",
                    t.enabled,
                    norm_dec(t.min_net_profit_bps),
                    norm_dec(t.target_notional_usd),
                    cycles.join(";"),
                );
                compute_sha256_digest(b"arb_runtime_strategy_cfg_v2:", &[payload.as_bytes()])
            }
            AlgorithmId::DislocationWickSniper => {
                let d = &self.dislocation;
                let payload = format!(
                    "dislocation|en={}|anchor={}|min={}|max={}|n={}|hedge={}|syms={}",
                    d.enabled,
                    norm_dec(d.max_anchor_divergence_bps),
                    norm_dec(d.min_dislocation_bps),
                    norm_dec(d.max_dislocation_bps),
                    norm_dec(d.target_notional_usd),
                    d.hedge_with_anchor_perp,
                    canon_syms(&d.symbols),
                );
                compute_sha256_digest(b"arb_runtime_strategy_cfg_v2:", &[payload.as_bytes()])
            }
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
            | AlgorithmId::QuantAsMarketMaker => compute_sha256_digest(
                b"arb_runtime_strategy_cfg_v2:",
                &[b"quant_code_governed_v1:", algo.archetype_key().as_bytes()],
            ),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DislocationStrategyConfig {
    pub enabled: bool,
    /// Max allowed divergence (bps) between the two healthy anchor exchanges (e.g. Binance & OKX)
    pub max_anchor_divergence_bps: Decimal,
    /// Minimum flash-wick / stale-quote divergence (bps) from dual-anchor consensus to trigger sniping
    pub min_dislocation_bps: Decimal,
    /// Maximum rational dislocation ceiling (bps); larger drops are blocked as likely token exploits / insolvencies
    pub max_dislocation_bps: Decimal,
    /// Isolated per-order capital cap (USD) when sniping illiquid/lagging venues
    pub target_notional_usd: Decimal,
    /// Immediately lock directional Beta with 1x Perp hedge on primary anchor venue
    pub hedge_with_anchor_perp: bool,
    pub symbols: Vec<String>,
}

impl Default for DislocationStrategyConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_anchor_divergence_bps: dec!(25.0),
            min_dislocation_bps: dec!(160.0),
            max_dislocation_bps: dec!(1200.0),
            target_notional_usd: dec!(800.0),
            hedge_with_anchor_perp: true,
            symbols: vec![
                "BTC/USDT".to_string(),
                "ETH/USDT".to_string(),
                "SOL/USDT".to_string(),
                "ARB/USDT".to_string(),
            ],
        }
    }
}

fn default_depth_ratio() -> Decimal {
    dec!(1.5)
}
fn default_skew_bias() -> Decimal {
    dec!(1.8)
}
fn default_auto_exit_apr() -> Decimal {
    dec!(5.0)
}
fn default_max_open_pos() -> usize {
    6
}
fn default_daily_dd() -> Decimal {
    dec!(500)
}
fn default_max_skew_pct() -> Decimal {
    dec!(78.0)
}
fn default_max_single_symbol_exposure_usd() -> Decimal {
    dec!(18000)
}
fn default_max_single_venue_exposure_usd() -> Decimal {
    dec!(25000)
}
fn default_max_venue_symbol_strategy_exposure_usd() -> Decimal {
    dec!(18000)
}
fn default_max_net_directional_exposure_usd() -> Decimal {
    dec!(10000)
}
fn default_max_per_trade_risk_pct() -> Decimal {
    dec!(0.50)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpatialStrategyConfig {
    pub enabled: bool,
    pub min_net_spread_bps: Decimal,
    pub target_notional_usd: Decimal,
    pub slippage_buffer_bps: Decimal,
    #[serde(default = "default_depth_ratio")]
    pub min_depth_coverage_ratio: Decimal,
    #[serde(default = "default_skew_bias")]
    pub inventory_skew_bias_bps: Decimal,
    pub symbols: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FundingStrategyConfig {
    pub enabled: bool,
    pub min_funding_rate_bps: Decimal,
    pub min_annualized_yield_pct: Decimal,
    #[serde(default = "default_auto_exit_apr")]
    pub auto_exit_annualized_yield_pct: Decimal,
    pub max_adverse_basis_bps: Decimal,
    pub target_notional_usd: Decimal,
    #[serde(default = "default_max_open_pos")]
    pub max_open_positions: usize,
    pub symbols: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriangularStrategyConfig {
    pub enabled: bool,
    pub min_net_profit_bps: Decimal,
    pub target_notional_usd: Decimal,
    pub cycles: Vec<TriangularCycleConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriangularCycleConfig {
    pub name: String,
    pub quote_asset: String,
    pub intermediate_a: String,
    pub intermediate_b: String,
    pub leg1_symbol: String,
    pub leg2_symbol: String,
    pub leg3_symbol: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskConfig {
    pub max_order_notional_usd: Decimal,
    pub max_total_exposure_usd: Decimal,
    #[serde(default = "default_daily_dd")]
    pub max_daily_drawdown_usd: Decimal,
    #[serde(default = "default_max_skew_pct")]
    pub max_inventory_skew_pct: Decimal,
    pub max_book_staleness_ms: i64,
    pub max_consecutive_failures: u32,
    pub cooldown_ms_per_route: i64,
    pub simulated_leg_failure_rate: f64,
    /// 组合级单币种最大毛敞口上限（USD，覆盖现货与永续）。
    #[serde(default = "default_max_single_symbol_exposure_usd")]
    pub max_single_symbol_exposure_usd: Decimal,
    /// 组合级单交易所最大毛敞口上限（USD，分散交易所对手方风险）。
    #[serde(default = "default_max_single_venue_exposure_usd")]
    pub max_single_venue_exposure_usd: Decimal,
    /// 三维集中度 `(venue, symbol, strategy)` 最大毛敞口上限（USD，含未决在途预扣）。
    #[serde(default = "default_max_venue_symbol_strategy_exposure_usd")]
    pub max_venue_symbol_strategy_exposure_usd: Decimal,
    /// 组合级全账户净多空方向敞口绝对值上限（USD）。
    #[serde(default = "default_max_net_directional_exposure_usd")]
    pub max_net_directional_exposure_usd: Decimal,
    /// 单笔交易允许承担的最大止损风险占总限额/权益比例上限（%，默认 `0.50%`）。
    #[serde(default = "default_max_per_trade_risk_pct")]
    pub max_per_trade_risk_pct: Decimal,
}

fn default_alert_switch_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertsConfig {
    pub enabled: bool,
    pub feishu_webhook_url: String,
    pub slack_webhook_url: String,
    pub telegram_bot_token: String,
    pub telegram_chat_id: String,
    pub notify_on_rollback: bool,
    pub notify_on_circuit_breaker: bool,
    pub notify_on_skew: bool,
    /// K线模拟试跑出现虚拟开/平仓或 15% 回撤熔断时推送。
    #[serde(default = "default_alert_switch_true")]
    pub notify_on_kline_trial: bool,
    /// 每小时 36 家族研究初筛完成时推送汇总摘要。
    #[serde(default = "default_alert_switch_true")]
    pub notify_on_kline_screening: bool,
}

impl Default for AlertsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            feishu_webhook_url: String::new(),
            slack_webhook_url: String::new(),
            telegram_bot_token: String::new(),
            telegram_chat_id: String::new(),
            notify_on_rollback: true,
            notify_on_circuit_breaker: true,
            notify_on_skew: true,
            notify_on_kline_trial: true,
            notify_on_kline_screening: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaperConfig {
    pub initial_usdt: Decimal,
    pub initial_btc: Decimal,
    pub initial_eth: Decimal,
    pub initial_sol: Decimal,
}

impl PaperConfig {
    /// 返回全零初始模拟盘资金配置，确保生产环境未接入实盘账户时总净值严格为 0。
    pub fn zero() -> Self {
        Self {
            initial_usdt: Decimal::ZERO,
            initial_btc: Decimal::ZERO,
            initial_eth: Decimal::ZERO,
            initial_sol: Decimal::ZERO,
        }
    }

    /// 返回离线单元测试与沙盒演练专用的非零模拟资金配置。
    pub fn sandbox_default() -> Self {
        Self {
            initial_usdt: dec!(50000),
            initial_btc: dec!(0.50),
            initial_eth: dec!(8.0),
            initial_sol: dec!(120.0),
        }
    }

    pub fn initial_balances(&self) -> HashMap<String, Decimal> {
        let mut map = HashMap::new();
        map.insert("USDT".to_string(), self.initial_usdt);
        map.insert("BTC".to_string(), self.initial_btc);
        map.insert("ETH".to_string(), self.initial_eth);
        map.insert("SOL".to_string(), self.initial_sol);
        map
    }
}

impl Default for SystemConfig {
    fn default() -> Self {
        toml::from_str(include_str!("../config/default.toml"))
            .expect("embedded config/default.toml must be valid")
    }
}

impl SystemConfig {
    /// 构建工作节点无状态默认配置（默认加载 `config/worker.default.toml`）。
    pub fn worker_default() -> Self {
        toml::from_str(include_str!("../config/worker.default.toml"))
            .expect("embedded config/worker.default.toml must be valid")
    }

    /// 构建显式开启演示种子数据与沙盒模拟资金的配置实例（供离线单元测试与本地沙盒使用）。
    pub fn paper_sandbox_default() -> Self {
        Self {
            feed_mode: FeedMode::HybridAuto,
            seed_demo_data: true,
            paper: PaperConfig::sandbox_default(),
            ..Self::default()
        }
    }

    pub fn load(config_path: Option<&Path>) -> Result<Self> {
        Self::load_with_fallback(config_path, Self::default)
    }

    /// 加载工作节点配置（无外部配置文件时回退至无状态 `worker.default.toml` 默认值）。
    pub fn load_worker(config_path: Option<&Path>) -> Result<Self> {
        Self::load_with_fallback(config_path, Self::worker_default)
    }

    fn load_with_fallback(
        config_path: Option<&Path>,
        fallback: impl FnOnce() -> Self,
    ) -> Result<Self> {
        let _ = dotenvy::dotenv();

        let mut cfg = if let Some(path) = config_path {
            if path.exists() {
                let raw = fs::read_to_string(path)
                    .with_context(|| format!("failed to read config file {}", path.display()))?;
                toml::from_str(&raw)
                    .with_context(|| format!("failed to parse TOML in {}", path.display()))?
            } else {
                fallback()
            }
        } else {
            let default_path = Path::new("config/default.toml");
            if default_path.exists() {
                let raw = fs::read_to_string(default_path)?;
                toml::from_str(&raw)?
            } else {
                fallback()
            }
        };

        if let Some(mode) =
            first_non_empty_var(&|k| env::var(k).ok(), &["ARB_EXECUTION_MODE", "EXECUTION_MODE"])
        {
            match mode.to_lowercase().as_str() {
                "paper" => cfg.execution_mode = ExecutionMode::Paper,
                "live" => cfg.execution_mode = ExecutionMode::Live,
                _ => {}
            }
        }

        if let Some(feed) =
            first_non_empty_var(&|k| env::var(k).ok(), &["ARB_FEED_MODE", "FEED_MODE"])
        {
            match feed.to_lowercase().as_str() {
                "simulated" | "sim" => cfg.feed_mode = FeedMode::Simulated,
                "hybrid_auto" | "hybrid" | "auto" => cfg.feed_mode = FeedMode::HybridAuto,
                "live" => cfg.feed_mode = FeedMode::Live,
                _ => {}
            }
        }

        if let Ok(host) = env::var("ARB_SERVER_HOST") {
            if !host.trim().is_empty() {
                cfg.server.host = host;
            }
        }

        if let Ok(port_str) = env::var("ARB_SERVER_PORT") {
            if let Ok(port) = port_str.parse::<u16>() {
                cfg.server.port = port;
            }
        }

        if let Ok(seed_raw) = env::var("ARB_SEED_DEMO_DATA") {
            match seed_raw.trim().to_lowercase().as_str() {
                "true" | "1" | "yes" => cfg.seed_demo_data = true,
                "false" | "0" | "no" => cfg.seed_demo_data = false,
                _ => {}
            }
        }

        if cfg.execution_mode == ExecutionMode::Live {
            cfg.seed_demo_data = false;
            cfg.paper = PaperConfig::zero();
        }

        if let Ok(clean_prod) = env::var("ARB_CLEAN_PRODUCTION") {
            if matches!(
                clean_prod.trim().to_lowercase().as_str(),
                "true" | "1" | "yes"
            ) {
                cfg.feed_mode = FeedMode::Live;
                cfg.seed_demo_data = false;
                cfg.paper = PaperConfig::zero();
            }
        }

        const MIN_WS_PUSH_INTERVAL_MS: u64 = 100;
        cfg.server.ws_push_interval_ms = cfg.server.ws_push_interval_ms.max(MIN_WS_PUSH_INTERVAL_MS);
        cfg.cluster.rcu_books_cap = cfg.cluster.rcu_books_cap.clamp(8, 256);

        // 数据库连接完全由环境变量决定，忽略 TOML 快照中的残留字段
        cfg.database = DatabaseConfig::from_env();

        Ok(cfg)
    }
}

/// 统一判断当前进程环境变量是否处于 `Live` 实盘执行模式（同时识别 `ARB_EXECUTION_MODE` 与 `EXECUTION_MODE`）。
pub fn is_live_execution_env() -> bool {
    first_non_empty_var(&|k| env::var(k).ok(), &["ARB_EXECUTION_MODE", "EXECUTION_MODE"])
        .is_some_and(|v| v.eq_ignore_ascii_case("live"))
}
