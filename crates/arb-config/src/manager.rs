use std::collections::VecDeque;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use chrono::Utc;
use parking_lot::{Mutex, RwLock};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::config::{mask_database_url, SystemConfig};

const MASKED_SECRET_SENTINEL: &str = "****";

/// 单次配置变更生成的脱敏 TOML 历史快照记录（供版本审计与一键回滚共用）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigVersionRecord {
    pub version: u64,
    pub timestamp_ms: i64,
    pub actor: String,
    pub note: String,
    pub toml_snapshot: String,
}

/// 配置版本历史持久化钩子接口，将运行时配置容器与具体关系型数据库驱动解耦。
pub trait ConfigVersionPersistHook: Send + Sync {
    fn load_config_versions(&self, limit: usize) -> Result<Vec<ConfigVersionRecord>>;
    fn insert_config_version(&self, record: &ConfigVersionRecord) -> Result<()>;
}

/// 外部端点安全校验钩子函数签名（管控面注入 SSRF / HTTPS 校验器，节点本地沙盒测试可按需豁免）。
pub type ConfigValidatorFn = Arc<dyn Fn(&SystemConfig) -> Result<()> + Send + Sync>;

/// 将 `SystemConfig` 中的数据库凭据及告警机器人密钥做不可逆掩码脱敏，安全用于 API 响应与快照落盘。
pub fn sanitize_system_config(mut cfg: SystemConfig) -> SystemConfig {
    if !cfg.database.url.trim().is_empty() {
        cfg.database.url = mask_database_url(&cfg.database.url);
    }
    cfg.alerts.feishu_webhook_url = mask_webhook_secret(&cfg.alerts.feishu_webhook_url);
    cfg.alerts.slack_webhook_url = mask_webhook_secret(&cfg.alerts.slack_webhook_url);
    cfg.alerts.telegram_bot_token = mask_short_token(&cfg.alerts.telegram_bot_token);
    cfg
}

fn mask_short_token(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let chars: Vec<char> = trimmed.chars().collect();
    if chars.len() <= 6 {
        "******".to_string()
    } else {
        let pre: String = chars[..3].iter().collect();
        let suf: String = chars[chars.len() - 3..].iter().collect();
        format!("{}{}{}", pre, MASKED_SECRET_SENTINEL, suf)
    }
}

fn mask_webhook_secret(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if let Some((prefix, tail)) = trimmed.rsplit_once('/') {
        if prefix.starts_with("http://") || prefix.starts_with("https://") {
            return format!("{}/{}", prefix, mask_short_token(tail));
        }
    }
    mask_short_token(trimmed)
}

fn is_masked_value(val: &str) -> bool {
    val.contains(MASKED_SECRET_SENTINEL)
}

fn preserve_masked_alert_secrets(candidate: &mut SystemConfig, current: &SystemConfig) {
    if is_masked_value(&candidate.alerts.feishu_webhook_url) {
        candidate.alerts.feishu_webhook_url = current.alerts.feishu_webhook_url.clone();
    }
    if is_masked_value(&candidate.alerts.slack_webhook_url) {
        candidate.alerts.slack_webhook_url = current.alerts.slack_webhook_url.clone();
    }
    if is_masked_value(&candidate.alerts.telegram_bot_token) {
        candidate.alerts.telegram_bot_token = current.alerts.telegram_bot_token.clone();
    }
}

fn sanitized_toml_snapshot(cfg: &SystemConfig) -> String {
    toml::to_string_pretty(&sanitize_system_config(cfg.clone())).unwrap_or_default()
}

/// 跨管控面与高频工作节点共用的无锁读 RCU 运行时配置管理器：
/// 热路径调用 `get_arc()` 通过 `ArcSwap::load_full()` 实现 100% 无锁读取；写路径使用独立互斥锁与可选 CAS 版本校验串行化提交。
#[derive(Clone)]
pub struct ConfigManager {
    current: Arc<ArcSwap<SystemConfig>>,
    update_lock: Arc<Mutex<()>>,
    version: Arc<AtomicU64>,
    runtime_file: Option<PathBuf>,
    history: Arc<RwLock<VecDeque<ConfigVersionRecord>>>,
    persist_hook: Arc<RwLock<Option<Arc<dyn ConfigVersionPersistHook>>>>,
    validator: Arc<RwLock<Option<ConfigValidatorFn>>>,
}

impl ConfigManager {
    /// 初始化配置管理器（`data_dir` 非空时启用 `runtime_config.toml` 文件落盘）。
    pub fn new(initial: SystemConfig, data_dir: Option<&Path>) -> Self {
        let runtime_file = data_dir.map(|dir| dir.join("runtime_config.toml"));
        let toml_snap = sanitized_toml_snapshot(&initial);
        let mut hist = VecDeque::with_capacity(64);
        hist.push_front(ConfigVersionRecord {
            version: 1,
            timestamp_ms: Utc::now().timestamp_millis(),
            actor: "system".to_string(),
            note: "Initial system configuration loaded".to_string(),
            toml_snapshot: toml_snap,
        });
        Self {
            current: Arc::new(ArcSwap::from_pointee(initial)),
            update_lock: Arc::new(Mutex::new(())),
            version: Arc::new(AtomicU64::new(1)),
            runtime_file,
            history: Arc::new(RwLock::new(hist)),
            persist_hook: Arc::new(RwLock::new(None)),
            validator: Arc::new(RwLock::new(None)),
        }
    }

    /// 构造纯内存无磁盘 I/O 的配置管理器（供高频 `arb-worker` 节点与离线单测使用）。
    pub fn new_in_memory(initial: SystemConfig) -> Self {
        Self::new(initial, None)
    }

    pub fn from_default_in_memory() -> Self {
        Self::new_in_memory(SystemConfig::default())
    }

    /// 绑定外部安全校验器（如管控面出站 HTTPS / SSRF 防护校验）。
    pub fn attach_validator(&self, validator: ConfigValidatorFn) {
        *self.validator.write() = Some(validator);
    }

    /// 泛型配置版本存储绑定入口。
    pub fn attach_store<H: ConfigVersionPersistHook + 'static>(&self, hook: H) {
        self.attach_version_hook(Arc::new(hook));
    }

    /// 绑定配置版本持久化钩子并同步历史最大版本号。
    pub fn attach_version_hook(&self, hook: Arc<dyn ConfigVersionPersistHook>) {
        if let Ok(loaded) = hook.load_config_versions(64) {
            if !loaded.is_empty() {
                let max_v = loaded.iter().map(|r| r.version).max().unwrap_or(1);
                self.version.store(max_v, Ordering::SeqCst);
                let mut h = self.history.write();
                h.clear();
                for rec in loaded {
                    h.push_back(rec);
                }
            } else if let Some(first) = self.history.read().front() {
                let _ = hook.insert_config_version(first);
            }
        }
        *self.persist_hook.write() = Some(hook);
    }

    /// 从显式 TOML 路径或优先 `explicit_data_dir` / `ARB_DATA_DIR` 下的 `runtime_config.toml` 加载管控面配置。
    pub fn load_with_runtime_persistence(
        explicit_config: Option<&Path>,
        explicit_data_dir: Option<&Path>,
    ) -> Result<(Self, PathBuf)> {
        let _ = dotenvy::dotenv();
        let data_dir = explicit_data_dir
            .map(Path::to_path_buf)
            .or_else(|| env::var("ARB_DATA_DIR").ok().map(PathBuf::from))
            .unwrap_or_else(|| PathBuf::from("data"));
        let _ = fs::create_dir_all(&data_dir);

        let runtime_toml = data_dir.join("runtime_config.toml");
        let cfg = if explicit_config.is_some() {
            SystemConfig::load(explicit_config)?
        } else if runtime_toml.exists() {
            SystemConfig::load(Some(&runtime_toml))?
        } else {
            SystemConfig::load(None)?
        };

        Ok((Self::new(cfg, Some(&data_dir)), data_dir))
    }

    /// 克隆返回当前配置值副本。
    pub fn get(&self) -> SystemConfig {
        (**self.current.load()).clone()
    }

    /// 零锁、零堆拷贝返回当前不可变配置 `Arc` 指针（供高频分片热路径读取）。
    #[inline]
    pub fn get_arc(&self) -> Arc<SystemConfig> {
        self.current.load_full()
    }

    /// 返回脱敏后的配置副本，安全暴露于管理端 HTTP/WS 响应。
    pub fn get_sanitized(&self) -> SystemConfig {
        sanitize_system_config(self.get())
    }

    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Relaxed)
    }

    pub fn runtime_file_path(&self) -> Option<String> {
        self.runtime_file
            .as_ref()
            .map(|p| p.to_string_lossy().to_string())
    }

    pub fn list_versions(&self) -> Vec<ConfigVersionRecord> {
        self.history.read().iter().cloned().collect()
    }

    /// 校验风控与策略核心数值边界，并在挂载了外部安全钩子时执行 URL/SSRF 校验。
    pub fn validate(&self, cfg: &SystemConfig) -> Result<()> {
        Self::validate_numeric_bounds(cfg)?;
        if let Some(ref ext) = *self.validator.read() {
            ext(cfg)?;
        }
        Ok(())
    }

    /// 静态校验风控红线与策略目标金额合法性。
    pub fn validate_numeric_bounds(cfg: &SystemConfig) -> Result<()> {
        if cfg.risk.max_order_notional_usd <= Decimal::ZERO {
            anyhow::bail!("risk.max_order_notional_usd must be > 0");
        }
        if cfg.risk.max_total_exposure_usd < cfg.risk.max_order_notional_usd {
            anyhow::bail!("risk.max_total_exposure_usd must be >= risk.max_order_notional_usd");
        }
        if cfg.risk.max_daily_drawdown_usd <= Decimal::ZERO {
            anyhow::bail!("risk.max_daily_drawdown_usd must be > 0");
        }
        if cfg.risk.max_book_staleness_ms < 200 {
            anyhow::bail!("risk.max_book_staleness_ms must be >= 200 ms");
        }
        if cfg.risk.max_consecutive_failures == 0 {
            anyhow::bail!("risk.max_consecutive_failures must be >= 1");
        }
        if !(0.0..=1.0).contains(&cfg.risk.simulated_leg_failure_rate) {
            anyhow::bail!("risk.simulated_leg_failure_rate must be between 0.0 and 1.0");
        }
        if cfg.strategies.spatial.target_notional_usd <= Decimal::ZERO
            || cfg.strategies.funding.target_notional_usd <= Decimal::ZERO
            || cfg.strategies.triangular.target_notional_usd <= Decimal::ZERO
        {
            anyhow::bail!("strategy target_notional_usd values must be > 0");
        }
        Ok(())
    }

    /// 先执行持久化钩子与可选磁盘落盘（任一失败直接返回 `Err` 且不触碰内存状态），成功后原子推进内存 `ArcSwap`、版本号与回滚历史。
    fn commit_candidate_config(
        &self,
        cur_ver: u64,
        candidate: SystemConfig,
        persist: bool,
        actor: &str,
        note: &str,
    ) -> Result<(u64, SystemConfig)> {
        let next_ver = cur_ver + 1;
        let rec = ConfigVersionRecord {
            version: next_ver,
            timestamp_ms: Utc::now().timestamp_millis(),
            actor: actor.to_string(),
            note: note.to_string(),
            toml_snapshot: sanitized_toml_snapshot(&candidate),
        };
        let hook_opt = self.persist_hook.read().clone();
        let has_hook = hook_opt.is_some();
        if let Some(hook) = hook_opt {
            hook.insert_config_version(&rec)
                .context("failed to persist configuration version snapshot before memory commit")?;
        }
        if persist {
            self.persist_to_disk(&candidate)?;
        }

        if persist || has_hook {
            let mut h = self.history.write();
            if h.len() >= 64 {
                h.pop_back();
            }
            h.push_front(rec);
        }
        self.current.store(Arc::new(candidate.clone()));
        self.version.store(next_ver, Ordering::SeqCst);

        Ok((next_ver, sanitize_system_config(candidate)))
    }

    /// 执行带操作人、备注说明、校验器与可选乐观锁 `expected_version` 的串行化原子配置热更新。
    pub fn update_with_note_cas<F>(
        &self,
        persist: bool,
        actor: &str,
        note: &str,
        expected_version: Option<u64>,
        mutator: F,
    ) -> Result<(u64, SystemConfig)>
    where
        F: FnOnce(&mut SystemConfig) -> Result<()>,
    {
        let _writer_guard = self.update_lock.lock();
        let cur_ver = self.version.load(Ordering::SeqCst);
        if let Some(exp) = expected_version {
            if exp != cur_ver {
                anyhow::bail!(
                    "CAS_VERSION_CONFLICT: configuration expected version {}, actual version {}",
                    exp,
                    cur_ver
                );
            }
        }
        let cur_arc = self.current.load_full();
        let mut candidate = (*cur_arc).clone();
        mutator(&mut candidate)?;
        preserve_masked_alert_secrets(&mut candidate, &cur_arc);
        if persist || self.validator.read().is_some() {
            self.validate(&candidate)?;
        }
        self.commit_candidate_config(cur_ver, candidate, persist, actor, note)
    }

    /// 执行带操作人、备注说明与校验器的原子配置热更新。
    pub fn update_with_note<F>(
        &self,
        persist: bool,
        actor: &str,
        note: &str,
        mutator: F,
    ) -> Result<(u64, SystemConfig)>
    where
        F: FnOnce(&mut SystemConfig) -> Result<()>,
    {
        self.update_with_note_cas(persist, actor, note, None, mutator)
    }

    pub fn update_with<F>(&self, persist: bool, mutator: F) -> Result<(u64, SystemConfig)>
    where
        F: FnOnce(&mut SystemConfig) -> Result<()>,
    {
        self.update_with_note(persist, "operator", "Runtime parameter hot-update", mutator)
    }

    pub fn reset_to_factory_default(&self, persist: bool) -> Result<(u64, SystemConfig)> {
        let _writer_guard = self.update_lock.lock();
        let cur_ver = self.version.load(Ordering::SeqCst);
        let factory = SystemConfig {
            database: self.current.load().database.clone(),
            ..SystemConfig::default()
        };
        let next_ver = cur_ver + 1;
        let rec = ConfigVersionRecord {
            version: next_ver,
            timestamp_ms: Utc::now().timestamp_millis(),
            actor: "operator".to_string(),
            note: "Restored factory defaults".to_string(),
            toml_snapshot: sanitized_toml_snapshot(&factory),
        };
        if let Some(hook) = self.persist_hook.read().clone() {
            hook.insert_config_version(&rec)
                .context("failed to persist factory default version snapshot")?;
        }
        if persist {
            self.persist_to_disk(&factory)?;
        }
        {
            let mut h = self.history.write();
            if h.len() >= 64 {
                h.pop_back();
            }
            h.push_front(rec);
        }
        self.current.store(Arc::new(factory.clone()));
        self.version.store(next_ver, Ordering::SeqCst);
        Ok((next_ver, sanitize_system_config(factory)))
    }

    pub fn rollback_to_version(
        &self,
        target_version: u64,
        actor: &str,
        persist: bool,
    ) -> Result<(u64, SystemConfig)> {
        let _writer_guard = self.update_lock.lock();
        let cur_ver = self.version.load(Ordering::SeqCst);
        let target_toml = self
            .history
            .read()
            .iter()
            .find(|r| r.version == target_version)
            .map(|r| r.toml_snapshot.clone())
            .ok_or_else(|| {
                anyhow::anyhow!("Configuration version v{} not found", target_version)
            })?;

        let mut parsed: SystemConfig =
            toml::from_str(&target_toml).context("failed to parse historical TOML snapshot")?;
        {
            let cur = self.current.load_full();
            parsed.database = cur.database.clone();
            preserve_masked_alert_secrets(&mut parsed, &cur);
        }
        self.validate(&parsed)?;
        let next_ver = cur_ver + 1;
        let note = format!("Rolled back configuration to v{}", target_version);
        let rec = ConfigVersionRecord {
            version: next_ver,
            timestamp_ms: Utc::now().timestamp_millis(),
            actor: actor.to_string(),
            note,
            toml_snapshot: sanitized_toml_snapshot(&parsed),
        };
        if let Some(hook) = self.persist_hook.read().clone() {
            hook.insert_config_version(&rec)
                .context("failed to persist rollback configuration snapshot")?;
        }
        if persist {
            self.persist_to_disk(&parsed)?;
        }
        {
            let mut h = self.history.write();
            if h.len() >= 64 {
                h.pop_back();
            }
            h.push_front(rec);
        }
        self.current.store(Arc::new(parsed.clone()));
        self.version.store(next_ver, Ordering::SeqCst);
        Ok((next_ver, sanitize_system_config(parsed)))
    }

    pub fn export_toml(&self) -> Result<String> {
        let snap = self.get_sanitized();
        toml::to_string_pretty(&snap).context("failed to serialize config to TOML")
    }

    pub fn import_toml(&self, raw_toml: &str, persist: bool) -> Result<(u64, SystemConfig)> {
        let _writer_guard = self.update_lock.lock();
        let cur_ver = self.version.load(Ordering::SeqCst);
        let mut parsed: SystemConfig =
            toml::from_str(raw_toml).context("invalid TOML configuration syntax")?;
        {
            let cur = self.current.load_full();
            parsed.database = cur.database.clone();
            preserve_masked_alert_secrets(&mut parsed, &cur);
        }
        self.validate(&parsed)?;
        let next_ver = cur_ver + 1;
        let rec = ConfigVersionRecord {
            version: next_ver,
            timestamp_ms: Utc::now().timestamp_millis(),
            actor: "operator".to_string(),
            note: "Imported full TOML snapshot".to_string(),
            toml_snapshot: sanitized_toml_snapshot(&parsed),
        };
        if let Some(hook) = self.persist_hook.read().clone() {
            hook.insert_config_version(&rec)
                .context("failed to persist imported configuration snapshot")?;
        }
        if persist {
            self.persist_to_disk(&parsed)?;
        }
        {
            let mut h = self.history.write();
            if h.len() >= 64 {
                h.pop_back();
            }
            h.push_front(rec);
        }
        self.current.store(Arc::new(parsed.clone()));
        self.version.store(next_ver, Ordering::SeqCst);
        Ok((next_ver, sanitize_system_config(parsed)))
    }

    fn persist_to_disk(&self, cfg: &SystemConfig) -> Result<()> {
        let Some(ref path) = self.runtime_file else {
            return Ok(());
        };
        if let Some(parent) = path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let mut to_save = cfg.clone();
        to_save.database = Default::default();
        let raw = toml::to_string_pretty(&to_save)?;
        fs::write(path, raw)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_update_with_note_preserves_masked_webhook_secret() {
        let mut init = SystemConfig::default();
        init.alerts.feishu_webhook_url = "https://open.feishu.cn/open-apis/bot/v2/hook/real-secret-token-999".to_string();
        let mgr = ConfigManager::new_in_memory(init);
        let sanitized_incoming = mgr.get_sanitized();
        assert!(sanitized_incoming.alerts.feishu_webhook_url.contains("****"));

        mgr.update_with_note(false, "admin", "save UI form with masked webhook", |cfg| {
            *cfg = sanitized_incoming;
            Ok(())
        })
        .expect("update succeeds");

        assert_eq!(
            mgr.get().alerts.feishu_webhook_url,
            "https://open.feishu.cn/open-apis/bot/v2/hook/real-secret-token-999"
        );
    }

    #[test]
    fn test_load_with_runtime_persistence_prefers_explicit_data_dir() {
        let dir = std::env::temp_dir().join(format!(
            "arb_cfg_explicit_dir_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let (mgr, resolved) =
            ConfigManager::load_with_runtime_persistence(None, Some(&dir)).unwrap();
        assert_eq!(resolved, dir);
        assert_eq!(
            mgr.runtime_file_path().as_deref(),
            Some(dir.join("runtime_config.toml").to_string_lossy().as_ref())
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_persist_hook_failure_aborts_before_memory_commit() {
        struct FailingHook;
        impl ConfigVersionPersistHook for FailingHook {
            fn load_config_versions(&self, _limit: usize) -> Result<Vec<ConfigVersionRecord>> {
                Ok(Vec::new())
            }
            fn insert_config_version(&self, _record: &ConfigVersionRecord) -> Result<()> {
                anyhow::bail!("simulated DB outage")
            }
        }

        let mgr = ConfigManager::from_default_in_memory();
        mgr.attach_store(FailingHook);
        let orig_ver = mgr.version();
        let orig_max_order = mgr.get().risk.max_order_notional_usd;

        let res = mgr.update_with_note_cas(
            false,
            "admin",
            "attempt update during DB outage",
            Some(orig_ver),
            |cfg| {
                cfg.risk.max_order_notional_usd = orig_max_order + Decimal::from(100);
                Ok(())
            },
        );
        assert!(res.is_err());
        assert_eq!(mgr.version(), orig_ver);
        assert_eq!(mgr.get().risk.max_order_notional_usd, orig_max_order);
    }
}
