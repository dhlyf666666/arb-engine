//! ArbitrageOS 零数据库耦合安全与身份认证内核（`arb-security`）。

pub use arb_types as types;

pub mod cipher;
pub mod models;
pub mod passkey;
pub mod totp;
pub mod url_guard;

pub use cipher::{constant_time_eq_str, mask_api_key, mask_webhook_or_token, SecretCipher};
pub use models::{
    ActiveSessionPublic, AdminLoginOutcome, RbacUser, RbacUserPublic, UserRole, UserSession,
};
pub use passkey::{PasskeyCredential, PasskeyCredentialPublic};
pub use url_guard::{
    hash_password, is_forbidden_internal_host, is_forbidden_ip_addr, is_forbidden_ipv4,
    is_forbidden_ipv6, validate_outbound_exchange_url, validate_outbound_url_resolved,
    validate_webhook_url, validate_webhook_url_resolved, verify_password,
};

use std::collections::{HashMap, HashSet};
use std::env;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::{anyhow, Result};
use chrono::Utc;
use hmac::{Hmac, Mac};
use parking_lot::{Mutex, RwLock};
use sha2::Sha256;
use tokio::sync::{broadcast, Semaphore};
use uuid::Uuid;

use crate::cipher::fill_csprng_bytes;
use crate::models::PendingTotpChallenge;
use crate::types::DeskControlStreamFrame;

type HmacSha256 = Hmac<Sha256>;

const MIN_PASSWORD_LEN: usize = 10;
const LOGIN_MAX_FAILED_ATTEMPTS: u32 = 5;
const LOGIN_MAX_SCOPE_FAILED_ATTEMPTS: u32 = 15;
const LOGIN_LOCKOUT_MS: i64 = 60_000;
const SESSION_TTL_MS: i64 = 86_400_000;
const EPHEMERAL_WS_TICKET_TTL_MS: i64 = 30_000;
const TOTP_CHALLENGE_TTL_MS: i64 = 300_000;
const TOTP_CHALLENGES_CAP: usize = 2_048;
const MAX_ACTIVE_RBAC_SESSIONS: usize = 4_096;
const MAX_ACTIVE_WS_TICKETS: usize = 4_096;
const TOTP_ISSUER_NAME: &str = "ArbitrageOS";
const MAX_CONCURRENT_PASSWORD_HASH_JOBS: usize = 8;
const DESK_EVENT_BROADCAST_CAP: usize = 256;

/// 进程内实时会话吊销广播事件（供管控面与观察台长连接 `/ws` 在管理员禁用账号、改密或踢出会话时毫秒级主动断连）。
#[derive(Debug, Clone)]
pub enum SessionRevocationEvent {
    SessionId(String),
    TokenHmac(String),
    Username(String),
}

fn is_live_execution_env_active() -> bool {
    env::var("ARB_EXECUTION_MODE")
        .or_else(|_| env::var("EXECUTION_MODE"))
        .map(|v| v.trim().eq_ignore_ascii_case("live"))
        .unwrap_or(false)
}

/// RBAC 账号、已删除员工持久化墓碑与在线会话持久化后端抽象契约（解耦安全内核与具体关系型数据库驱动）。
pub trait RbacStorageBackend: Send + Sync {
    fn load_rbac_users_json(&self) -> Result<Vec<String>>;
    fn upsert_rbac_user_json(&self, username: &str, payload_json: &str) -> Result<()>;
    fn delete_rbac_user(&self, username: &str) -> Result<()>;
    fn load_deleted_rbac_usernames(&self) -> Result<Vec<String>>;
    fn insert_deleted_rbac_username(&self, username: &str, deleted_at_ms: i64) -> Result<()>;
    fn remove_deleted_rbac_username(&self, username: &str) -> Result<()>;
    fn load_active_rbac_sessions_json(&self, now_ms: i64) -> Result<Vec<(String, String)>>;
    fn upsert_rbac_session_json(
        &self,
        token_hmac: &str,
        username: &str,
        expires_at_ms: i64,
        payload_json: &str,
    ) -> Result<()>;
    fn delete_rbac_session(&self, token_hmac: &str) -> Result<()>;
    fn delete_rbac_sessions_by_username(&self, username: &str) -> Result<()>;
}

type FailedAttemptSlot = (u32, i64, i64);

#[derive(Clone)]
pub struct RbacManager {
    mutation_lock: Arc<Mutex<()>>,
    users: Arc<RwLock<HashMap<String, RbacUser>>>,
    sessions: Arc<RwLock<HashMap<String, UserSession>>>,
    ws_tickets: Arc<RwLock<HashMap<String, (UserSession, i64)>>>,
    totp_challenges: Arc<RwLock<HashMap<String, PendingTotpChallenge>>>,
    passkey_challenges: Arc<RwLock<HashMap<String, passkey::PendingPasskeyChallenge>>>,
    failed_attempts: Arc<RwLock<HashMap<String, FailedAttemptSlot>>>,
    deleted_usernames: Arc<RwLock<HashSet<String>>>,
    revoked_session_epoch: Arc<AtomicU64>,
    db_hydration_failed: Arc<AtomicBool>,
    desk_events_tx: broadcast::Sender<DeskControlStreamFrame>,
    session_revocations_tx: broadcast::Sender<SessionRevocationEvent>,
    login_hash_semaphore: Arc<Semaphore>,
    session_hmac_key: [u8; 32],
    cipher: SecretCipher,
    db: Option<Arc<dyn RbacStorageBackend>>,
}

impl Default for RbacManager {
    fn default() -> Self {
        Self::new_from_env()
    }
}

impl RbacManager {
    pub fn new_from_env() -> Self {
        Self::build_internal(None)
    }

    pub fn new_with_db<S: RbacStorageBackend + 'static>(db: S) -> Self {
        Self::build_internal(Some(Arc::new(db)))
    }

    /// 从持久化后端重新水合 RBAC 用户、已删除员工墓碑与在线有效会话（读库恢复成功后自动解除 `db_hydration_failed` 故障闭合锁）。
    pub fn reload_from_db(&self) {
        let Some(ref store) = self.db else {
            return;
        };
        let (Ok(rows), Ok(tombstones)) = (
            store.load_rbac_users_json(),
            store.load_deleted_rbac_usernames(),
        ) else {
            self.db_hydration_failed.store(true, Ordering::SeqCst);
            return;
        };
        self.db_hydration_failed.store(false, Ordering::SeqCst);
        let mut next_users = HashMap::new();
        for raw in rows {
            if let Ok(u) = serde_json::from_str::<RbacUser>(&raw) {
                next_users.insert(u.username.clone(), u);
            }
        }
        let next_deleted: HashSet<String> = tombstones
            .into_iter()
            .map(|u| u.trim().to_lowercase())
            .filter(|u| !u.is_empty() && !next_users.get(u).is_some_and(|usr| usr.enabled))
            .collect();
        *self.deleted_usernames.write() = next_deleted.clone();
        if !next_users.is_empty() {
            let next_sessions =
                Self::hydrate_persisted_sessions(self.db.as_ref(), &next_users, &next_deleted);
            *self.users.write() = next_users;
            *self.sessions.write() = next_sessions;
        }
    }

    fn build_internal(db: Option<Arc<dyn RbacStorageBackend>>) -> Self {
        let mut users = HashMap::new();
        let mut hydrated_tombstones = HashSet::new();
        let mut db_load_failed = false;

        // 1. Load persisted RBAC accounts and deleted employee tombstones; on DB read failure MUST fail-closed and NEVER seed/overwrite weak defaults!
        if let Some(ref store) = db {
            match store.load_rbac_users_json() {
                Ok(rows) => {
                    for raw in rows {
                        if let Ok(u) = serde_json::from_str::<RbacUser>(&raw) {
                            users.insert(u.username.clone(), u);
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to hydrate RBAC users from storage (fail-closed)");
                    db_load_failed = true;
                }
            }
            match store.load_deleted_rbac_usernames() {
                Ok(list) => {
                    for uname in list {
                        let norm = uname.trim().to_lowercase();
                        if !norm.is_empty() && !users.get(&norm).is_some_and(|u| u.enabled) {
                            hydrated_tombstones.insert(norm);
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to hydrate RBAC deleted_usernames tombstones (fail-closed)");
                    db_load_failed = true;
                }
            }
        }

        // 2. Seed initial enterprise accounts ONLY when DB explicitly confirmed 0 rows (never on transient DB error!)
        if users.is_empty() && !db_load_failed {
            let is_live_env = is_live_execution_env_active();
            let custom_admin_pwd = env::var("ARB_ADMIN_PASSWORD")
                .ok()
                .filter(|s| s.chars().count() >= MIN_PASSWORD_LEN && !s.trim().is_empty());
            let admin_pwd = custom_admin_pwd
                .clone()
                .unwrap_or_else(|| "admin123".to_string());
            let admin_enabled = !is_live_env || custom_admin_pwd.is_some();

            let custom_risk = env::var("ARB_RISK_PASSWORD")
                .ok()
                .filter(|s| s.chars().count() >= MIN_PASSWORD_LEN && !s.trim().is_empty());
            let custom_trader = env::var("ARB_TRADER_PASSWORD")
                .ok()
                .filter(|s| s.chars().count() >= MIN_PASSWORD_LEN && !s.trim().is_empty());
            let custom_auditor = env::var("ARB_AUDITOR_PASSWORD")
                .ok()
                .filter(|s| s.chars().count() >= MIN_PASSWORD_LEN && !s.trim().is_empty());
            let now = Utc::now().timestamp_millis();

            let initial = vec![
                RbacUser {
                    username: "admin".to_string(),
                    display_name: "System SuperAdmin".to_string(),
                    role: UserRole::SuperAdmin,
                    password_hash: hash_password("admin", &admin_pwd),
                    enabled: admin_enabled,
                    created_at_ms: now,
                    last_login_ms: None,
                    totp_secret_enc: String::new(),
                    totp_enabled: false,
                    totp_last_used_step: None,
                    passkeys: Vec::new(),
                },
                RbacUser {
                    username: "risk".to_string(),
                    display_name: "Chief Risk Officer".to_string(),
                    role: UserRole::RiskOfficer,
                    password_hash: hash_password(
                        "risk",
                        custom_risk.as_deref().unwrap_or("risk123"),
                    ),
                    enabled: !is_live_env || custom_risk.is_some(),
                    created_at_ms: now,
                    last_login_ms: None,
                    totp_secret_enc: String::new(),
                    totp_enabled: false,
                    totp_last_used_step: None,
                    passkeys: Vec::new(),
                },
                RbacUser {
                    username: "trader".to_string(),
                    display_name: "Quant Desk Operator".to_string(),
                    role: UserRole::QuantOperator,
                    password_hash: hash_password(
                        "trader",
                        custom_trader.as_deref().unwrap_or("trader123"),
                    ),
                    enabled: !is_live_env || custom_trader.is_some(),
                    created_at_ms: now,
                    last_login_ms: None,
                    totp_secret_enc: String::new(),
                    totp_enabled: false,
                    totp_last_used_step: None,
                    passkeys: Vec::new(),
                },
                RbacUser {
                    username: "auditor".to_string(),
                    display_name: "Observation Desk Viewer".to_string(),
                    role: UserRole::Viewer,
                    password_hash: hash_password(
                        "auditor",
                        custom_auditor.as_deref().unwrap_or("auditor123"),
                    ),
                    enabled: !is_live_env || custom_auditor.is_some(),
                    created_at_ms: now,
                    last_login_ms: None,
                    totp_secret_enc: String::new(),
                    totp_enabled: false,
                    totp_last_used_step: None,
                    passkeys: Vec::new(),
                },
            ];

            for u in initial {
                if let Some(ref store) = db {
                    if let Ok(json_str) = serde_json::to_string(&u) {
                        if let Err(err) = store.upsert_rbac_user_json(&u.username, &json_str) {
                            tracing::warn!(username = %u.username, error = %err, "Failed to seed initial RBAC user");
                        }
                    }
                }
                users.insert(u.username.clone(), u);
            }
        }

        let cipher = SecretCipher::from_env();
        let session_hmac_key = cipher.derive_subkey(b"arb_rbac_session_hmac_v2");
        let hydrated_sessions = if db_load_failed {
            HashMap::new()
        } else {
            Self::hydrate_persisted_sessions(db.as_ref(), &users, &hydrated_tombstones)
        };
        let (desk_events_tx, _) = broadcast::channel(DESK_EVENT_BROADCAST_CAP);
        let (session_revocations_tx, _) = broadcast::channel(DESK_EVENT_BROADCAST_CAP);

        Self {
            mutation_lock: Arc::new(Mutex::new(())),
            users: Arc::new(RwLock::new(users)),
            sessions: Arc::new(RwLock::new(hydrated_sessions)),
            ws_tickets: Arc::new(RwLock::new(HashMap::new())),
            totp_challenges: Arc::new(RwLock::new(HashMap::new())),
            passkey_challenges: Arc::new(RwLock::new(HashMap::new())),
            failed_attempts: Arc::new(RwLock::new(HashMap::new())),
            deleted_usernames: Arc::new(RwLock::new(hydrated_tombstones)),
            revoked_session_epoch: Arc::new(AtomicU64::new(1)),
            db_hydration_failed: Arc::new(AtomicBool::new(db_load_failed)),
            desk_events_tx,
            session_revocations_tx,
            login_hash_semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_PASSWORD_HASH_JOBS)),
            session_hmac_key,
            cipher,
            db,
        }
    }

    /// 从持久化存储恢复未过期且所属账号仍处于启用状态且不在已删除墓碑集中的会话索引（强制擦除任何明文令牌字段）。
    fn hydrate_persisted_sessions(
        db: Option<&Arc<dyn RbacStorageBackend>>,
        users: &HashMap<String, RbacUser>,
        deleted_usernames: &HashSet<String>,
    ) -> HashMap<String, UserSession> {
        let mut hydrated = HashMap::new();
        let Some(store) = db else {
            return hydrated;
        };
        let now_ms = Utc::now().timestamp_millis();
        let Ok(rows) = store.load_active_rbac_sessions_json(now_ms) else {
            return hydrated;
        };
        for (hmac_key, raw_json) in rows {
            if !hmac_key.starts_with("shmac:") {
                continue;
            }
            let Ok(mut sess) = serde_json::from_str::<UserSession>(&raw_json) else {
                continue;
            };
            sess.token.clear();
            sess.token_hmac_sha256 = hmac_key.clone();
            let uname_norm = sess.username.trim().to_lowercase();
            if sess.expires_at_ms <= now_ms || deleted_usernames.contains(&uname_norm) {
                if let Err(err) = store.delete_rbac_session(&hmac_key) {
                    tracing::warn!(hmac_key = %hmac_key, error = %err, "Failed to purge expired/tombstoned RBAC session during hydration");
                }
                continue;
            }
            let Some(user) = users.get(&sess.username) else {
                if let Err(err) = store.delete_rbac_session(&hmac_key) {
                    tracing::warn!(hmac_key = %hmac_key, error = %err, "Failed to purge orphaned RBAC session during hydration");
                }
                continue;
            };
            let admin_disallowed = sess.portal == "admin"
                && (!user.role.can_access_admin_portal()
                    || (user.role.requires_admin_totp() && !sess.totp_verified));
            if !user.enabled || admin_disallowed {
                if let Err(err) = store.delete_rbac_session(&hmac_key) {
                    tracing::warn!(hmac_key = %hmac_key, error = %err, "Failed to purge disabled/unauthorized RBAC session during hydration");
                }
                continue;
            }
            sess.role = user.role;
            sess.display_name = user.display_name.clone();
            hydrated.insert(hmac_key, sess);
        }
        hydrated
    }

    /// 订阅面向只读观测端 `arb-desk-api` 的实时账号禁用、会话吊销与恢复广播流。
    pub fn subscribe_desk_events(&self) -> broadcast::Receiver<DeskControlStreamFrame> {
        self.desk_events_tx.subscribe()
    }

    /// 订阅进程内实时会话吊销事件（用于活跃 `/ws` WebSocket 会话毫秒级强制断开）。
    pub fn subscribe_session_revocations(&self) -> broadcast::Receiver<SessionRevocationEvent> {
        self.session_revocations_tx.subscribe()
    }

    /// 实盘启动安全门禁：强制拒绝默认弱口令管理员、默认金库密钥及 RBAC 数据库水合失败状态启动实盘。
    pub fn ensure_production_ready(&self) -> Result<()> {
        self.cipher.ensure_production_ready()?;
        if self.db_hydration_failed.load(Ordering::SeqCst) {
            anyhow::bail!("Security Gate: RBAC storage hydration failed; refusing live startup");
        }
        if self.is_default_admin_password_active() {
            anyhow::bail!(
                "Security Gate: default SuperAdmin password ('admin123') is active; configure ARB_ADMIN_PASSWORD (>= 10 chars) or change admin password before running in Live mode"
            );
        }
        let has_enabled_admin = self
            .users
            .read()
            .values()
            .any(|u| u.enabled && u.role == UserRole::SuperAdmin);
        if !has_enabled_admin {
            anyhow::bail!(
                "Security Gate: no enabled SuperAdmin account exists for Live mode; set ARB_ADMIN_PASSWORD (>= 10 chars)"
            );
        }
        Ok(())
    }

    /// 返回单调递增的会话吊销代次编号。
    pub fn revoked_session_epoch(&self) -> u64 {
        self.revoked_session_epoch.load(Ordering::Relaxed)
    }

    /// 返回当前处于禁用状态或已被管理员删除的全部用户名列表，供观测端快照帧同步对账。
    pub fn disabled_or_deleted_usernames(&self) -> Vec<String> {
        let mut set: HashSet<String> = self.deleted_usernames.read().clone();
        for u in self.users.read().values() {
            if !u.enabled {
                set.insert(u.username.clone());
            }
        }
        let mut out: Vec<String> = set.into_iter().collect();
        out.sort();
        out
    }

    fn emit_desk_revocation(&self, username: &str, account_disabled: bool) {
        let epoch = self
            .revoked_session_epoch
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        let _ = self.desk_events_tx.send(DeskControlStreamFrame::UserRevoked {
            username: username.to_string(),
            account_disabled,
            revoked_session_epoch: epoch,
        });
    }

    fn emit_desk_restoration(&self, username: &str) {
        let epoch = self.revoked_session_epoch();
        let _ = self.desk_events_tx.send(DeskControlStreamFrame::UserRestored {
            username: username.to_string(),
            revoked_session_epoch: epoch,
        });
    }

    fn persist_session(&self, hmac_key: &str, stored_session: &UserSession) -> Result<()> {
        if let Some(ref store) = self.db {
            let json_str = serde_json::to_string(stored_session)?;
            store.upsert_rbac_session_json(
                hmac_key,
                &stored_session.username,
                stored_session.expires_at_ms,
                &json_str,
            )?;
        }
        Ok(())
    }

    fn delete_persisted_session(&self, hmac_key: &str) -> Result<()> {
        if let Some(ref store) = self.db {
            store.delete_rbac_session(hmac_key)?;
        }
        Ok(())
    }

    fn delete_persisted_session_best_effort(&self, hmac_key: &str) {
        if let Err(err) = self.delete_persisted_session(hmac_key) {
            tracing::warn!(hmac_key = %hmac_key, error = %err, "Failed to delete persisted RBAC session");
        }
    }

    /// 清理已过期的内存会话、一次性 WS 票据并同步删除持久化过期记录，返回 `(evicted_sessions, evicted_tickets)`。
    pub fn prune_expired_sessions_and_tickets(&self, now_ms: i64) -> (usize, usize) {
        let expired_sess_keys: Vec<String> = {
            let mut guard = self.sessions.write();
            let keys: Vec<String> = guard
                .iter()
                .filter(|(_, s)| s.expires_at_ms <= now_ms)
                .map(|(k, _)| k.clone())
                .collect();
            guard.retain(|_, s| s.expires_at_ms > now_ms);
            keys
        };
        for k in &expired_sess_keys {
            self.delete_persisted_session_best_effort(k);
        }
        let evicted_tickets = {
            let mut guard = self.ws_tickets.write();
            let before = guard.len();
            guard.retain(|_, (_, exp)| *exp > now_ms);
            before.saturating_sub(guard.len())
        };
        (expired_sess_keys.len(), evicted_tickets)
    }

    /// 使用服务端内存独立密钥计算会话或临时票据的不可逆 `HMAC-SHA-256` 缓存摘要键，严禁以原始 Token 作为存储 Key。
    fn hash_session_key(&self, raw_token: &str) -> String {
        let mut mac = <HmacSha256 as Mac>::new_from_slice(&self.session_hmac_key)
            .expect("HMAC accepts 32-byte key");
        mac.update(b"arb_session_token:");
        mac.update(raw_token.trim().as_bytes());
        format!("shmac:{}", hex::encode(mac.finalize().into_bytes()))
    }

    /// 计算 Google Authenticator 二步验证挑战令牌的域隔离不可逆 `HMAC-SHA-256` 存储键。
    fn hash_totp_challenge_key(&self, raw_challenge: &str) -> String {
        let mut mac = <HmacSha256 as Mac>::new_from_slice(&self.session_hmac_key)
            .expect("HMAC accepts 32-byte key");
        mac.update(b"arb_totp_challenge:");
        mac.update(raw_challenge.trim().as_bytes());
        format!("gahmac:{}", hex::encode(mac.finalize().into_bytes()))
    }

    /// 生产启动加固：自动禁用仍保留出厂默认弱口令的演示子账号（`risk`、`trader`、`auditor`），先落库确认成功再改内存状态。
    pub fn disable_unmodified_demo_subaccounts(&self) -> usize {
        const DEMO_DEFAULTS: [(&str, &str); 3] = [
            ("risk", "risk123"),
            ("trader", "trader123"),
            ("auditor", "auditor123"),
        ];
        let _mut_guard = self.mutation_lock.lock();
        let mut disabled_count = 0usize;
        let candidates: Vec<RbacUser> = {
            let guard = self.users.read();
            DEMO_DEFAULTS
                .iter()
                .filter_map(|(uname, weak_pwd)| {
                    let u = guard.get(*uname)?;
                    if u.enabled && verify_password(uname, weak_pwd, &u.password_hash) {
                        let mut next = u.clone();
                        next.enabled = false;
                        Some(next)
                    } else {
                        None
                    }
                })
                .collect()
        };
        for u in candidates {
            if let Err(err) = self.persist_user(&u) {
                tracing::warn!(username = %u.username, error = %err, "Failed to persist demo subaccount disable; skipping memory commit");
                continue;
            }
            self.users.write().insert(u.username.clone(), u.clone());
            let _ = self.revoke_all_sessions_for_user_persist_first(&u.username);
            disabled_count += 1;
        }
        disabled_count
    }

    /// 检测超级管理员账号是否仍处于初始默认弱口令 `admin123`。
    pub fn is_default_admin_password_active(&self) -> bool {
        self.users
            .read()
            .get("admin")
            .is_some_and(|u| u.enabled && verify_password("admin", "admin123", &u.password_hash))
    }

    fn persist_user(&self, user: &RbacUser) -> Result<()> {
        if let Some(ref store) = self.db {
            let json_str = serde_json::to_string(user)?;
            store.upsert_rbac_user_json(&user.username, &json_str)?;
        }
        Ok(())
    }

    fn generate_session_token() -> Result<String> {
        let mut entropy = [0u8; 16];
        fill_csprng_bytes(&mut entropy)?;
        Ok(format!("sess-{}-{}", Uuid::new_v4(), hex::encode(entropy)))
    }

    fn normalize_client_scope(client_scope: &str) -> &str {
        let trimmed = client_scope.trim();
        if trimmed.is_empty() {
            "local"
        } else {
            trimmed
        }
    }

    /// 检查 `(客户端来源作用域, 用户名)` 及独立来源 IP 作用域是否处于连续输错防爆破锁定期。
    fn check_lockout(&self, attempt_key: &str, now_ms: i64) -> Result<()> {
        let attempts = self.failed_attempts.read();
        if let Some((count, _, locked_until_ms)) = attempts.get(attempt_key) {
            if *count >= LOGIN_MAX_FAILED_ATTEMPTS && now_ms < *locked_until_ms {
                let remain_sec = ((*locked_until_ms - now_ms) / 1000).max(1);
                anyhow::bail!(
                    "Account temporarily locked after {} failed login attempts; retry in {}s",
                    count,
                    remain_sec
                );
            }
        }
        if let Some((scope, _)) = attempt_key.split_once('|') {
            if scope != "totp-acct" && scope != "scope-ip" {
                let ip_key = format!("scope-ip|{}", scope);
                if let Some((count, _, locked_until_ms)) = attempts.get(&ip_key) {
                    if *count >= LOGIN_MAX_SCOPE_FAILED_ATTEMPTS && now_ms < *locked_until_ms {
                        let remain_sec = ((*locked_until_ms - now_ms) / 1000).max(1);
                        anyhow::bail!(
                            "Client IP temporarily rate-limited after {} failed authentication attempts; retry in {}s",
                            count,
                            remain_sec
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// 校验账号启用状态、PBKDF 加盐密码哈希与目标门户访问权限，失败时记录防爆破计数。
    fn verify_password_and_portal(
        &self,
        username: &str,
        password: &str,
        portal: &str,
        client_scope: &str,
        now_ms: i64,
    ) -> Result<(String, String, RbacUser)> {
        if self.db_hydration_failed.load(Ordering::SeqCst) {
            self.reload_from_db();
            if self.db_hydration_failed.load(Ordering::SeqCst) {
                anyhow::bail!("Authentication temporarily unavailable: RBAC storage unreachable (fail-closed)");
            }
        }
        let key = username.trim().to_lowercase();
        if key.is_empty() {
            anyhow::bail!("Username is required");
        }
        let scope = Self::normalize_client_scope(client_scope);
        let attempt_key = format!("{}|{}", scope, key);
        self.check_lockout(&attempt_key, now_ms)?;

        let Some(user) = self.users.read().get(&key).cloned() else {
            self.record_failed_attempt(&attempt_key, now_ms);
            anyhow::bail!("Invalid username or password");
        };
        if !user.enabled {
            anyhow::bail!(
                "Account '{}' has been disabled by administrator",
                user.username
            );
        }
        if !verify_password(&key, password, &user.password_hash) {
            self.record_failed_attempt(&attempt_key, now_ms);
            anyhow::bail!("Invalid username or password");
        }
        if portal == "admin" && !user.role.can_access_admin_portal() {
            anyhow::bail!(
                "Access Denied: Account '{}' holds Viewer (Observation-Only) permission and cannot sign into the Admin Console",
                user.username
            );
        }
        Ok((key, attempt_key, user))
    }

    /// 为已通过认证的账号签发服务端 `HMAC-SHA-256` 摘要索引会话，执行容量硬上限保护并彻底禁止明文 Token 落库。
    fn create_and_store_session(
        &self,
        user: &RbacUser,
        portal: &str,
        totp_verified: bool,
        now_ms: i64,
    ) -> Result<UserSession> {
        let raw_token = Self::generate_session_token()?;
        let hmac_key = self.hash_session_key(&raw_token);
        let client_session = UserSession {
            session_id: format!("sid-{}", &Uuid::new_v4().to_string()[..12]),
            token: raw_token,
            token_hmac_sha256: hmac_key.clone(),
            username: user.username.clone(),
            display_name: user.display_name.clone(),
            role: user.role,
            portal: portal.to_string(),
            created_at_ms: now_ms,
            expires_at_ms: now_ms + SESSION_TTL_MS,
            totp_verified,
        };
        let mut stored_session = client_session.clone();
        stored_session.token = String::new();
        self.persist_session(&hmac_key, &stored_session)?;
        let evicted_oldest = {
            let mut guard = self.sessions.write();
            if guard.len() >= MAX_ACTIVE_RBAC_SESSIONS {
                guard.retain(|_, s| s.expires_at_ms > now_ms);
            }
            let oldest = if guard.len() >= MAX_ACTIVE_RBAC_SESSIONS {
                guard
                    .iter()
                    .min_by_key(|(_, s)| s.expires_at_ms)
                    .map(|(k, _)| k.clone())
            } else {
                None
            };
            if let Some(ref k) = oldest {
                guard.remove(k);
            }
            guard.insert(hmac_key, stored_session);
            oldest
        };
        if let Some(old_k) = evicted_oldest {
            self.delete_persisted_session_best_effort(&old_k);
        }
        Ok(client_session)
    }

    /// 读取或初始化尚未确认绑定的 TOTP Base32 种子（先加密落盘成功后再更新内存 `users` 表）。
    fn ensure_unconfirmed_totp_secret(&self, user: &mut RbacUser) -> Result<String> {
        if !user.totp_secret_enc.is_empty() {
            if let Ok(existing) = self.cipher.decrypt(&user.totp_secret_enc) {
                if !existing.trim().is_empty() {
                    return Ok(existing);
                }
            }
        }
        let secret_base32 = totp::generate_totp_secret_base32()?;
        let mut candidate = user.clone();
        candidate.totp_secret_enc = self.cipher.encrypt(&secret_base32)?;
        candidate.totp_enabled = false;
        candidate.totp_last_used_step = None;
        self.persist_user(&candidate)?;
        *user = candidate.clone();
        self.users
            .write()
            .insert(candidate.username.clone(), candidate);
        Ok(secret_base32)
    }

    /// 签发有效期 5 分钟的 Google Authenticator 二步验证挑战令牌（仅以 `HMAC-SHA-256` 摘要键入缓存）。
    fn issue_totp_challenge(&self, username: &str, client_scope: &str, now_ms: i64) -> Result<String> {
        let mut entropy = [0u8; 24];
        fill_csprng_bytes(&mut entropy)?;
        let raw_challenge = format!("ga-chg-{}-{}", Uuid::new_v4(), hex::encode(entropy));
        let hmac_key = self.hash_totp_challenge_key(&raw_challenge);
        let mut guard = self.totp_challenges.write();
        if guard.len() >= TOTP_CHALLENGES_CAP {
            guard.retain(|_, c| c.expires_at_ms > now_ms);
        }
        guard.insert(
            hmac_key,
            PendingTotpChallenge {
                username: username.to_string(),
                client_scope: client_scope.to_string(),
                expires_at_ms: now_ms + TOTP_CHALLENGE_TTL_MS,
            },
        );
        Ok(raw_challenge)
    }

    /// 校验用户提交的 6 位 Google Authenticator 动态码、推进防重放时间步并正式激活绑定与签发指定门户会话。
    fn verify_and_commit_portal_totp(
        &self,
        username_key: &str,
        attempt_key: &str,
        totp_code: &str,
        portal: &str,
        now_ms: i64,
    ) -> Result<UserSession> {
        let norm_portal = if portal.eq_ignore_ascii_case("desk") {
            "desk"
        } else {
            "admin"
        };
        let acct_totp_key = format!("totp-acct|{}", username_key);
        self.check_lockout(&acct_totp_key, now_ms)?;
        let Some(mut user) = self.users.read().get(username_key).cloned() else {
            self.record_failed_attempt(attempt_key, now_ms);
            anyhow::bail!("Account not found");
        };
        let portal_allowed = if norm_portal == "desk" {
            user.role.can_access_desk_portal()
        } else {
            user.role.can_access_admin_portal()
        };
        if !user.enabled || !portal_allowed {
            anyhow::bail!("Account is disabled or unauthorized for requested portal");
        }
        if user.totp_secret_enc.is_empty() {
            anyhow::bail!("Google Authenticator secret is not initialized; please sign in again");
        }
        let secret_base32 = self.cipher.decrypt(&user.totp_secret_enc)?;
        let unix_secs = now_ms.div_euclid(1_000);
        let Some(matched_step) =
            totp::verify_totp_code(&secret_base32, totp_code, unix_secs, user.totp_last_used_step)?
        else {
            self.record_failed_attempt(attempt_key, now_ms);
            self.record_failed_attempt(&acct_totp_key, now_ms);
            anyhow::bail!("Invalid or expired 6-digit Google Authenticator code");
        };

        user.totp_enabled = true;
        user.totp_last_used_step = Some(matched_step);
        user.last_login_ms = Some(now_ms);
        self.persist_user(&user)?;
        let sess = self.create_and_store_session(&user, norm_portal, true, now_ms)?;
        self.users.write().insert(username_key.to_string(), user);
        {
            let mut fa = self.failed_attempts.write();
            fa.remove(attempt_key);
            fa.remove(&acct_totp_key);
        }
        Ok(sess)
    }

    /// 管理台登录首步认证：校验密码与角色隔离后，对除观测员外的所有账号强制执行 Google Authenticator 首次绑定或动态口令验证。
    pub fn authenticate_admin_login(
        &self,
        username: &str,
        password: &str,
        totp_code: Option<&str>,
        client_scope: &str,
    ) -> Result<AdminLoginOutcome> {
        let now_ms = Utc::now().timestamp_millis();
        let scope = Self::normalize_client_scope(client_scope);
        let (key, attempt_key, user) =
            self.verify_password_and_portal(username, password, "admin", scope, now_ms)?;
        self.finalize_admin_step1(key, attempt_key, user, totp_code, scope, now_ms)
    }

    /// 受限并发信号量（8 路）保护的非阻塞管理台登录认证：将 210,000 轮 PBKDF2 计算卸载至阻塞线程池，杜绝异步事件循环饥饿。
    pub async fn authenticate_admin_login_async(
        &self,
        username: String,
        password: String,
        totp_code: Option<String>,
        client_scope: String,
    ) -> Result<AdminLoginOutcome> {
        let _permit = self
            .login_hash_semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| anyhow!("Authentication worker semaphore closed"))?;
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            this.authenticate_admin_login(
                &username,
                &password,
                totp_code.as_deref(),
                &client_scope,
            )
        })
        .await
        .map_err(|e| anyhow!("Authentication blocking worker panicked: {}", e))?
    }

    /// 观测台（Desk）登录首步认证：普通 `Viewer` 校验密码后直接放行，特权角色（`SuperAdmin` / `RiskOfficer` / `QuantOperator`）同样强制要求 TOTP 2FA 验证。
    pub fn authenticate_desk_login(
        &self,
        username: &str,
        password: &str,
        totp_code: Option<&str>,
        client_scope: &str,
    ) -> Result<AdminLoginOutcome> {
        let now_ms = Utc::now().timestamp_millis();
        let scope = Self::normalize_client_scope(client_scope);
        let (key, attempt_key, user) =
            self.verify_password_and_portal(username, password, "desk", scope, now_ms)?;
        self.finalize_portal_step1(key, attempt_key, user, totp_code, scope, "desk", now_ms)
    }

    /// 受限并发信号量（8 路）保护的非阻塞观测台登录认证。
    pub async fn authenticate_desk_login_async(
        &self,
        username: String,
        password: String,
        totp_code: Option<String>,
        client_scope: String,
    ) -> Result<AdminLoginOutcome> {
        let _permit = self
            .login_hash_semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| anyhow!("Authentication worker semaphore closed"))?;
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            this.authenticate_desk_login(
                &username,
                &password,
                totp_code.as_deref(),
                &client_scope,
            )
        })
        .await
        .map_err(|e| anyhow!("Authentication blocking worker panicked: {}", e))?
    }

    /// 首步身份验真通过后（账号密码或 Passkey），按目标门户统一衔接 Google Authenticator 二步验证逻辑（特权账号无论登录管理台还是观测台均须通过 2FA）。
    #[allow(clippy::too_many_arguments)]
    fn finalize_portal_step1(
        &self,
        key: String,
        attempt_key: String,
        mut user: RbacUser,
        totp_code: Option<&str>,
        scope: &str,
        portal: &str,
        now_ms: i64,
    ) -> Result<AdminLoginOutcome> {
        let norm_portal = if portal.eq_ignore_ascii_case("desk") {
            "desk"
        } else {
            "admin"
        };
        if !user.role.requires_admin_totp() {
            user.last_login_ms = Some(now_ms);
            self.persist_user(&user)?;
            let sess = self.create_and_store_session(&user, norm_portal, true, now_ms)?;
            self.failed_attempts.write().remove(&attempt_key);
            self.users.write().insert(key, user);
            return Ok(AdminLoginOutcome::Authenticated(sess));
        }

        if !user.totp_enabled {
            let secret_base32 = self.ensure_unconfirmed_totp_secret(&mut user)?;
            let challenge_token = self.issue_totp_challenge(&key, scope, now_ms)?;
            let otpauth_uri =
                totp::build_otpauth_uri(TOTP_ISSUER_NAME, &user.username, &secret_base32);
            return Ok(AdminLoginOutcome::TotpSetupRequired {
                challenge_token,
                username: user.username,
                display_name: user.display_name,
                role: user.role,
                secret_base32,
                otpauth_uri,
            });
        }

        if let Some(inline_code) = totp_code.map(str::trim).filter(|c| !c.is_empty()) {
            let sess = self.verify_and_commit_portal_totp(
                &key,
                &attempt_key,
                inline_code,
                norm_portal,
                now_ms,
            )?;
            return Ok(AdminLoginOutcome::Authenticated(sess));
        }

        let challenge_token = self.issue_totp_challenge(&key, scope, now_ms)?;
        Ok(AdminLoginOutcome::TotpVerifyRequired {
            challenge_token,
            username: user.username,
            display_name: user.display_name,
            role: user.role,
        })
    }

    fn finalize_admin_step1(
        &self,
        key: String,
        attempt_key: String,
        user: RbacUser,
        totp_code: Option<&str>,
        scope: &str,
        now_ms: i64,
    ) -> Result<AdminLoginOutcome> {
        self.finalize_portal_step1(key, attempt_key, user, totp_code, scope, "admin", now_ms)
    }

    /// 计算 Passkey 挑战 ID 的不可逆 HMAC-SHA-256 缓存键。
    fn hash_passkey_challenge_key(&self, raw_id: &str) -> String {
        let mut mac = <HmacSha256 as Mac>::new_from_slice(&self.session_hmac_key)
            .expect("HMAC accepts 32-byte key");
        mac.update(b"passkey-challenge:");
        mac.update(raw_id.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    /// 签发一次性 CSPRNG Passkey 挑战（32 字节），并在容量受限的内存表中记录上下文。
    fn issue_passkey_challenge(
        &self,
        username: Option<String>,
        rp_id: String,
        kind: passkey::PasskeyChallengeKind,
        scope: &str,
        now_ms: i64,
    ) -> Result<(String, String)> {
        let mut id_bytes = [0u8; 24];
        let mut chg_bytes = [0u8; 32];
        fill_csprng_bytes(&mut id_bytes)?;
        fill_csprng_bytes(&mut chg_bytes)?;
        let challenge_id = format!("pkc_{}", hex::encode(id_bytes));
        let challenge_b64 = passkey::encode_b64url(&chg_bytes);
        let hmac_key = self.hash_passkey_challenge_key(&challenge_id);

        let mut guard = self.passkey_challenges.write();
        guard.retain(|_, v| now_ms < v.expires_at_ms);
        if guard.len() >= passkey::PASSKEY_CHALLENGES_CAP {
            anyhow::bail!("Too many pending Passkey challenges; please retry shortly");
        }
        guard.insert(
            hmac_key,
            passkey::PendingPasskeyChallenge {
                challenge_b64: challenge_b64.clone(),
                username,
                rp_id,
                kind,
                client_scope: scope.to_string(),
                expires_at_ms: now_ms + passkey::PASSKEY_CHALLENGE_TTL_MS,
            },
        );
        Ok((challenge_id, challenge_b64))
    }

    /// 原子消费并校验一次性 Passkey 挑战（校验过期、用途与客户端 IP 作用域）。
    fn consume_passkey_challenge(
        &self,
        challenge_id: &str,
        expected_kind: passkey::PasskeyChallengeKind,
        scope: &str,
        now_ms: i64,
    ) -> Result<passkey::PendingPasskeyChallenge> {
        let trimmed = challenge_id.trim();
        if trimmed.is_empty() {
            anyhow::bail!("Missing Passkey challenge_id");
        }
        let hmac_key = self.hash_passkey_challenge_key(trimmed);
        let pending = self
            .passkey_challenges
            .write()
            .remove(&hmac_key)
            .ok_or_else(|| anyhow!("Passkey challenge expired or invalid; please retry"))?;
        if now_ms >= pending.expires_at_ms {
            anyhow::bail!("Passkey challenge expired; please retry");
        }
        if pending.kind != expected_kind {
            anyhow::bail!("Passkey challenge purpose mismatch");
        }
        if pending.client_scope != scope {
            anyhow::bail!("Passkey client IP changed; please retry");
        }
        Ok(pending)
    }

    /// 为已登录用户生成 Passkey 注册挑战及需排除的既有凭据 ID 列表。
    pub fn begin_passkey_registration(
        &self,
        username: &str,
        raw_rp_id: &str,
        client_scope: &str,
    ) -> Result<(String, String, String, Vec<String>)> {
        let key = username.trim().to_lowercase();
        let rp_id = passkey::normalize_rp_id(raw_rp_id)?;
        let now_ms = Utc::now().timestamp_millis();
        let scope = Self::normalize_client_scope(client_scope);

        let exclude_ids = {
            let guard = self.users.read();
            let user = guard
                .get(&key)
                .ok_or_else(|| anyhow!("Account '{}' not found", key))?;
            if user.passkeys.len() >= passkey::MAX_PASSKEYS_PER_USER {
                anyhow::bail!(
                    "Maximum {} Passkeys per account reached; remove an old device first",
                    passkey::MAX_PASSKEYS_PER_USER
                );
            }
            user.passkeys
                .iter()
                .map(|c| c.credential_id_b64.clone())
                .collect::<Vec<_>>()
        };
        let (challenge_id, challenge_b64) = self.issue_passkey_challenge(
            Some(key),
            rp_id.clone(),
            passkey::PasskeyChallengeKind::Register,
            scope,
            now_ms,
        )?;
        Ok((challenge_id, challenge_b64, rp_id, exclude_ids))
    }

    /// 校验浏览器创建的 Passkey 注册凭据（Origin / RP ID / UP+UV / Attested COSE 公钥绑定）并按门户隔离持久化至账号。
    #[allow(clippy::too_many_arguments)]
    pub fn complete_passkey_registration(
        &self,
        username: &str,
        challenge_id: &str,
        label: &str,
        credential_id_b64: &str,
        public_key_spki_b64: &str,
        client_data_b64: &str,
        auth_data_b64: &str,
        client_scope: &str,
    ) -> Result<PasskeyCredentialPublic> {
        self.complete_passkey_registration_for_portal(
            username,
            challenge_id,
            label,
            credential_id_b64,
            public_key_spki_b64,
            client_data_b64,
            auth_data_b64,
            client_scope,
            "admin",
        )
    }

    /// 按显式门户作用域（`"admin"` 或 `"desk"`）完成 Passkey 注册：观测台会话（未通过 TOTP 2FA）严禁为特权账号注册或覆盖管理台 Passkey。
    #[allow(clippy::too_many_arguments)]
    pub fn complete_passkey_registration_for_portal(
        &self,
        username: &str,
        challenge_id: &str,
        label: &str,
        credential_id_b64: &str,
        public_key_spki_b64: &str,
        client_data_b64: &str,
        auth_data_b64: &str,
        client_scope: &str,
        portal: &str,
    ) -> Result<PasskeyCredentialPublic> {
        let key = username.trim().to_lowercase();
        let norm_portal = if portal.eq_ignore_ascii_case("desk") {
            "desk"
        } else {
            "admin"
        };
        let now_ms = Utc::now().timestamp_millis();
        let scope = Self::normalize_client_scope(client_scope);
        let chg = self.consume_passkey_challenge(
            challenge_id,
            passkey::PasskeyChallengeKind::Register,
            scope,
            now_ms,
        )?;
        if chg.username.as_deref() != Some(key.as_str()) {
            anyhow::bail!("Passkey registration challenge does not belong to current user");
        }
        let cred_id = credential_id_b64.trim();
        if cred_id.is_empty() || cred_id.len() > 512 {
            anyhow::bail!("Invalid Passkey credential_id");
        }
        passkey::verify_client_data(
            client_data_b64,
            "webauthn.create",
            &chg.challenge_b64,
            &chg.rp_id,
        )?;
        let (auth_data_bytes, sign_count) =
            passkey::verify_authenticator_data(auth_data_b64, &chg.rp_id)?;
        passkey::verify_registration_attestation_binding(
            &auth_data_bytes,
            cred_id,
            public_key_spki_b64,
        )?;

        let clean_label = {
            let trimmed = label.trim();
            if trimmed.is_empty() {
                "Passkey 设备".to_string()
            } else {
                trimmed.chars().take(48).collect()
            }
        };
        let record = PasskeyCredential {
            credential_id_b64: cred_id.to_string(),
            public_key_spki_b64: public_key_spki_b64.trim().to_string(),
            rp_id: chg.rp_id,
            bound_portal: norm_portal.to_string(),
            label: clean_label,
            sign_count,
            created_at_ms: now_ms,
            last_used_ms: None,
        };

        {
            let _mut_guard = self.mutation_lock.lock();
            let candidate_user = {
                let guard = self.users.read();
                let already_bound = guard.values().any(|u| {
                    u.passkeys
                        .iter()
                        .any(|p| p.credential_id_b64 == record.credential_id_b64)
                });
                if already_bound {
                    anyhow::bail!("This Passkey is already registered");
                }
                let mut user = guard
                    .get(&key)
                    .cloned()
                    .ok_or_else(|| anyhow!("Account '{}' not found", key))?;
                if norm_portal == "desk" && user.role.requires_admin_totp() {
                    anyhow::bail!(
                        "Security Policy: privileged accounts must register Passkeys from the 2FA-authenticated Admin Console"
                    );
                }
                if user.passkeys.len() >= passkey::MAX_PASSKEYS_PER_USER {
                    anyhow::bail!("Passkey limit reached");
                }
                user.passkeys.push(record.clone());
                user
            };
            self.persist_user(&candidate_user)?;
            self.users.write().insert(key, candidate_user);
        }
        Ok(PasskeyCredentialPublic::from(&record))
    }

    /// 查询当前账号已绑定的全部 Passkey 列表（脱敏视图）。
    pub fn list_user_passkeys(&self, username: &str) -> Vec<PasskeyCredentialPublic> {
        let key = username.trim().to_lowercase();
        self.users
            .read()
            .get(&key)
            .map(|u| u.passkeys.iter().map(PasskeyCredentialPublic::from).collect())
            .unwrap_or_default()
    }

    /// 解绑当前账号下的指定 Passkey 凭据并持久化。
    pub fn delete_user_passkey(&self, username: &str, credential_id: &str) -> Result<()> {
        self.delete_user_passkey_for_portal(username, credential_id, "admin")
    }

    /// 按门户权限解绑 Passkey：观测台会话严禁删除管理台注册的 Passkey 或特权账号凭据。
    pub fn delete_user_passkey_for_portal(
        &self,
        username: &str,
        credential_id: &str,
        portal: &str,
    ) -> Result<()> {
        let key = username.trim().to_lowercase();
        let target = credential_id.trim();
        let is_desk = portal.eq_ignore_ascii_case("desk");
        let _mut_guard = self.mutation_lock.lock();
        let candidate_user = {
            let guard = self.users.read();
            let mut user = guard
                .get(&key)
                .cloned()
                .ok_or_else(|| anyhow!("Account '{}' not found", key))?;
            if is_desk && user.role.requires_admin_totp() {
                anyhow::bail!(
                    "Security Policy: privileged accounts must manage Passkeys from the 2FA-authenticated Admin Console"
                );
            }
            let before = user.passkeys.len();
            user.passkeys.retain(|p| {
                if p.credential_id_b64 != target {
                    return true;
                }
                is_desk && p.bound_portal == "admin"
            });
            if user.passkeys.len() == before {
                anyhow::bail!("Passkey credential not found or unauthorized for current portal");
            }
            user
        };
        self.persist_user(&candidate_user)?;
        self.users.write().insert(key, candidate_user);
        Ok(())
    }

    /// 签发 Passkey 登录挑战（支持无用户名免输入一键登录，按 `portal` 过滤允许访问该端点的账号）。
    pub fn begin_passkey_login(
        &self,
        username_opt: Option<&str>,
        raw_rp_id: &str,
        portal: &str,
        client_scope: &str,
    ) -> Result<(String, String, String, Vec<String>)> {
        let rp_id = passkey::normalize_rp_id(raw_rp_id)?;
        let now_ms = Utc::now().timestamp_millis();
        let scope = Self::normalize_client_scope(client_scope);
        let normalized_user = username_opt
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty());
        let is_desk = portal.eq_ignore_ascii_case("desk");

        let allow_ids = {
            let guard = self.users.read();
            if let Some(ref uname) = normalized_user {
                let user = guard
                    .get(uname)
                    .ok_or_else(|| anyhow!("Account '{}' not found", uname))?;
                let ids: Vec<String> = user
                    .passkeys
                    .iter()
                    .filter(|p| p.rp_id == rp_id)
                    .map(|p| p.credential_id_b64.clone())
                    .collect();
                if ids.is_empty() {
                    anyhow::bail!(
                        "Account '{}' has no Passkey bound for domain '{}'",
                        uname,
                        rp_id
                    );
                }
                ids
            } else {
                guard
                    .values()
                    .filter(|u| {
                        u.enabled
                            && if is_desk {
                                u.role.can_access_desk_portal()
                            } else {
                                u.role.can_access_admin_portal()
                            }
                    })
                    .flat_map(|u| u.passkeys.iter())
                    .filter(|p| p.rp_id == rp_id)
                    .map(|p| p.credential_id_b64.clone())
                    .collect()
            }
        };

        let (challenge_id, challenge_b64) = self.issue_passkey_challenge(
            normalized_user,
            rp_id.clone(),
            passkey::PasskeyChallengeKind::Login,
            scope,
            now_ms,
        )?;
        Ok((challenge_id, challenge_b64, rp_id, allow_ids))
    }

    /// 校验 Passkey 登录断言签名与端点权限，返回通过验签的账号记录（供管理台与只读观测端共用）。
    #[allow(clippy::too_many_arguments)]
    fn verify_passkey_assertion_for_portal(
        &self,
        challenge_id: &str,
        credential_id_b64: &str,
        client_data_b64: &str,
        auth_data_b64: &str,
        signature_b64: &str,
        portal: &str,
        scope: &str,
        now_ms: i64,
    ) -> Result<(String, String, RbacUser)> {
        let chg = self.consume_passkey_challenge(
            challenge_id,
            passkey::PasskeyChallengeKind::Login,
            scope,
            now_ms,
        )?;
        let cred_id = credential_id_b64.trim();
        let is_desk = portal.eq_ignore_ascii_case("desk");

        let (matched_key, matched_cred, user_snapshot) = {
            let guard = self.users.read();
            let mut found = None;
            for (uname, u) in guard.iter() {
                if let Some(ref expected_u) = chg.username {
                    if uname != expected_u {
                        continue;
                    }
                }
                if let Some(c) = u.passkeys.iter().find(|p| {
                    p.credential_id_b64 == cred_id
                        && p.rp_id == chg.rp_id
                        && (is_desk || p.bound_portal != "desk")
                }) {
                    found = Some((uname.clone(), c.clone(), u.clone()));
                    break;
                }
            }
            found.ok_or_else(|| anyhow!("Unrecognized Passkey credential for this domain"))?
        };

        if !user_snapshot.enabled {
            anyhow::bail!("Account '{}' has been disabled", matched_key);
        }
        let portal_ok = if is_desk {
            user_snapshot.role.can_access_desk_portal()
        } else {
            user_snapshot.role.can_access_admin_portal()
        };
        if !portal_ok {
            anyhow::bail!(
                "Access Denied: Role '{:?}' is not permitted on {} portal",
                user_snapshot.role,
                portal
            );
        }

        let attempt_key = format!("{}|{}", scope, matched_key);
        self.check_lockout(&attempt_key, now_ms)?;

        let client_hash = passkey::verify_client_data(
            client_data_b64,
            "webauthn.get",
            &chg.challenge_b64,
            &chg.rp_id,
        )?;
        let (auth_data, new_sign_count) =
            passkey::verify_authenticator_data(auth_data_b64, &chg.rp_id)?;
        if matched_cred.sign_count > 0
            && new_sign_count > 0
            && new_sign_count <= matched_cred.sign_count
        {
            anyhow::bail!("Passkey signature counter anomaly detected (possible cloned authenticator)");
        }
        if let Err(err) = passkey::verify_es256_assertion(
            &matched_cred.public_key_spki_b64,
            &auth_data,
            &client_hash,
            signature_b64,
        ) {
            self.record_failed_attempt(&attempt_key, now_ms);
            return Err(err);
        }

        let updated_user = {
            let _mut_guard = self.mutation_lock.lock();
            let mut candidate = self
                .users
                .read()
                .get(&matched_key)
                .cloned()
                .ok_or_else(|| anyhow!("Account '{}' not found", matched_key))?;
            if let Some(slot) = candidate
                .passkeys
                .iter_mut()
                .find(|p| p.credential_id_b64 == cred_id)
            {
                if new_sign_count > slot.sign_count {
                    slot.sign_count = new_sign_count;
                }
                slot.last_used_ms = Some(now_ms);
            }
            if is_desk {
                candidate.last_login_ms = Some(now_ms);
            }
            self.persist_user(&candidate)?;
            self.users
                .write()
                .insert(matched_key.clone(), candidate.clone());
            candidate
        };
        Ok((matched_key, attempt_key, updated_user))
    }

    /// 校验管理台 Passkey 登录断言签名，验签通过后原样衔接 Google Authenticator 二步认证流程。
    #[allow(clippy::too_many_arguments)]
    pub fn complete_passkey_login(
        &self,
        challenge_id: &str,
        credential_id_b64: &str,
        client_data_b64: &str,
        auth_data_b64: &str,
        signature_b64: &str,
        totp_code: Option<&str>,
        client_scope: &str,
    ) -> Result<AdminLoginOutcome> {
        let now_ms = Utc::now().timestamp_millis();
        let scope = Self::normalize_client_scope(client_scope);
        let (matched_key, attempt_key, updated_user) = self.verify_passkey_assertion_for_portal(
            challenge_id,
            credential_id_b64,
            client_data_b64,
            auth_data_b64,
            signature_b64,
            "admin",
            scope,
            now_ms,
        )?;
        self.finalize_admin_step1(matched_key, attempt_key, updated_user, totp_code, scope, now_ms)
    }

    /// 校验只读观测端（Desk）Passkey 登录断言签名，并与密码登录一致对特权角色强制衔接 Google Authenticator 2FA。
    #[allow(clippy::too_many_arguments)]
    pub fn complete_desk_passkey_login_outcome(
        &self,
        challenge_id: &str,
        credential_id_b64: &str,
        client_data_b64: &str,
        auth_data_b64: &str,
        signature_b64: &str,
        totp_code: Option<&str>,
        client_scope: &str,
    ) -> Result<AdminLoginOutcome> {
        let now_ms = Utc::now().timestamp_millis();
        let scope = Self::normalize_client_scope(client_scope);
        let (matched_key, attempt_key, updated_user) = self.verify_passkey_assertion_for_portal(
            challenge_id,
            credential_id_b64,
            client_data_b64,
            auth_data_b64,
            signature_b64,
            "desk",
            scope,
            now_ms,
        )?;
        self.finalize_portal_step1(
            matched_key,
            attempt_key,
            updated_user,
            totp_code,
            scope,
            "desk",
            now_ms,
        )
    }

    /// 校验只读观测端（Desk）Passkey 登录断言签名（仅当无需 2FA 的观测员角色直接通过时返回用户资料，特权角色未附带 2FA 时报错拒绝直通）。
    #[allow(clippy::too_many_arguments)]
    pub fn complete_desk_passkey_login(
        &self,
        challenge_id: &str,
        credential_id_b64: &str,
        client_data_b64: &str,
        auth_data_b64: &str,
        signature_b64: &str,
        client_scope: &str,
    ) -> Result<RbacUserPublic> {
        match self.complete_desk_passkey_login_outcome(
            challenge_id,
            credential_id_b64,
            client_data_b64,
            auth_data_b64,
            signature_b64,
            None,
            client_scope,
        )? {
            AdminLoginOutcome::Authenticated(sess) => {
                let uname = sess.username.clone();
                self.logout_token(&sess.token);
                self.get_user_public(&uname)
                    .ok_or_else(|| anyhow!("Desk user record missing"))
            }
            AdminLoginOutcome::TotpSetupRequired { .. }
            | AdminLoginOutcome::TotpVerifyRequired { .. } => {
                anyhow::bail!("2FA Google Authenticator verification is required for privileged account on Desk portal")
            }
        }
    }

    /// 原子消费（写锁下 `remove` CAS）一次性 TOTP 挑战令牌并校验 6 位动态码，彻底封死同一挑战令牌并发重放。
    pub fn complete_portal_totp_challenge(
        &self,
        raw_challenge_token: &str,
        totp_code: &str,
        portal: &str,
        client_scope: &str,
    ) -> Result<UserSession> {
        let trimmed = raw_challenge_token.trim();
        if trimmed.is_empty() {
            anyhow::bail!("Missing 2FA challenge token");
        }
        let now_ms = Utc::now().timestamp_millis();
        let scope = Self::normalize_client_scope(client_scope);
        let hmac_key = self.hash_totp_challenge_key(trimmed);

        let Some(chg) = self.totp_challenges.write().remove(&hmac_key) else {
            anyhow::bail!("2FA verification session expired or invalid; please sign in again");
        };
        if now_ms >= chg.expires_at_ms {
            anyhow::bail!("2FA verification session expired; please sign in again");
        }
        if chg.client_scope != scope {
            anyhow::bail!("2FA verification client IP changed; please sign in again");
        }

        let attempt_key = format!("{}|{}", scope, chg.username);
        self.check_lockout(&attempt_key, now_ms)?;

        match self.verify_and_commit_portal_totp(
            &chg.username,
            &attempt_key,
            totp_code,
            portal,
            now_ms,
        ) {
            Ok(session) => Ok(session),
            Err(err) => {
                // 仅在未触发防爆破锁定且挑战尚未过期时放回原挑战供用户纠正输错的一位数字；并发请求在窗口期内绝不可同时持有同一挑战
                if now_ms < chg.expires_at_ms && self.check_lockout(&attempt_key, now_ms).is_ok() {
                    self.totp_challenges.write().entry(hmac_key).or_insert(chg);
                }
                Err(err)
            }
        }
    }

    /// 管理台登录第二步认证：凭首步签发的挑战令牌与 6 位 Google Authenticator 动态码完成首次绑定或二次校验并签发会话。
    pub fn complete_admin_totp_challenge(
        &self,
        raw_challenge_token: &str,
        totp_code: &str,
        client_scope: &str,
    ) -> Result<UserSession> {
        self.complete_portal_totp_challenge(raw_challenge_token, totp_code, "admin", client_scope)
    }

    /// 观测台（Desk）登录第二步认证：校验特权角色 6 位 Google Authenticator 动态码并返回脱敏用户资料。
    pub fn complete_desk_totp_challenge(
        &self,
        raw_challenge_token: &str,
        totp_code: &str,
        client_scope: &str,
    ) -> Result<RbacUserPublic> {
        let sess = self.complete_portal_totp_challenge(
            raw_challenge_token,
            totp_code,
            "desk",
            client_scope,
        )?;
        self.logout_token(&sess.token);
        self.get_user_public(&sess.username)
            .ok_or_else(|| anyhow!("Verified Desk user record missing"))
    }

    /// 超级管理员重置指定账号的 Google Authenticator 绑定状态并立即吊销该账号全部在线会话，先落库确认成功再改内存状态。
    pub fn admin_reset_user_totp(&self, target_username: &str) -> Result<RbacUserPublic> {
        let key = target_username.trim().to_lowercase();
        let _mut_guard = self.mutation_lock.lock();
        let mut candidate = self
            .users
            .read()
            .get(&key)
            .cloned()
            .ok_or_else(|| anyhow!("Target user '{}' not found", target_username))?;
        candidate.totp_secret_enc.clear();
        candidate.totp_enabled = false;
        candidate.totp_last_used_step = None;

        self.persist_user(&candidate)?;
        if let Some(ref store) = self.db {
            store.delete_rbac_sessions_by_username(&key)?;
        }
        self.users.write().insert(key.clone(), candidate.clone());
        self.totp_challenges
            .write()
            .retain(|_, c| c.username != key);
        self.evict_memory_sessions_and_broadcast_revocation(&key);
        Ok(RbacUserPublic::from(&candidate))
    }

    pub fn login(&self, username: &str, password: &str) -> Result<UserSession> {
        self.login_for_portal(username, password, "admin")
    }

    /// Authenticates credentials with brute-force rate limiting and enforces portal access scope:
    /// - `portal == "admin"` requires `user.role.can_access_admin_portal()` (`Viewer` accounts are rejected!)
    /// - `portal == "desk"` permits any active `RbacUser` (`Viewer`, `QuantOperator`, `RiskOfficer`, `SuperAdmin`)
    pub fn login_for_portal(
        &self,
        username: &str,
        password: &str,
        portal: &str,
    ) -> Result<UserSession> {
        self.login_for_portal_with_client(username, password, portal, "local")
    }

    /// 按 `(客户端来源作用域, 用户名)` 组合维度执行防爆破限流、校验门户权限，并以 HMAC-SHA256 摘要入库会话：
    /// 在 `Live` 实盘环境或已绑定 TOTP 的特权账号上严格禁止绕过 2FA 直签会话！
    pub fn login_for_portal_with_client(
        &self,
        username: &str,
        password: &str,
        portal: &str,
        client_scope: &str,
    ) -> Result<UserSession> {
        let now = Utc::now().timestamp_millis();
        let (key, attempt_key, mut user) =
            self.verify_password_and_portal(username, password, portal, client_scope, now)?;
        if user.role.requires_admin_totp() && (is_live_execution_env_active() || user.totp_enabled)
        {
            anyhow::bail!(
                "Security Policy: privileged role '{:?}' requires 2FA TOTP verification and cannot bypass 2FA",
                user.role
            );
        }
        user.last_login_ms = Some(now);
        self.persist_user(&user)?;
        let sess =
            self.create_and_store_session(&user, portal, !user.role.requires_admin_totp(), now)?;
        self.failed_attempts.write().remove(&attempt_key);
        self.users.write().insert(key, user);
        Ok(sess)
    }

    /// 校验指定门户账号凭据并返回脱敏用户资料（不创建本地会话，供独立观测端 `arb-desk-api` 内部认证 RPC 调用）。
    pub fn verify_credentials_for_portal(
        &self,
        username: &str,
        password: &str,
        portal: &str,
    ) -> Result<RbacUserPublic> {
        self.verify_credentials_for_portal_with_client(username, password, portal, "desk-rpc")
    }

    /// 按客户端来源 IP 作用域隔离核验指定门户密码（先持久化确认再提交内存登录时间）。
    pub fn verify_credentials_for_portal_with_client(
        &self,
        username: &str,
        password: &str,
        portal: &str,
        client_scope: &str,
    ) -> Result<RbacUserPublic> {
        let now = Utc::now().timestamp_millis();
        let scope = Self::normalize_client_scope(client_scope);
        let (key, attempt_key, mut user) =
            self.verify_password_and_portal(username, password, portal, scope, now)?;
        user.last_login_ms = Some(now);
        self.persist_user(&user)?;
        self.failed_attempts.write().remove(&attempt_key);
        let public_view = RbacUserPublic::from(&user);
        self.users.write().insert(key, user);
        Ok(public_view)
    }

    /// 受限并发信号量（8 路）保护的非阻塞门户凭据核验，避免观测端登录洪峰阻塞控制面 Tokio 工作线程。
    pub async fn verify_credentials_for_portal_async(
        &self,
        username: String,
        password: String,
        portal: String,
    ) -> Result<RbacUserPublic> {
        self.verify_credentials_for_portal_with_client_async(
            username,
            password,
            portal,
            "desk-rpc".to_string(),
        )
        .await
    }

    /// 受限并发信号量（8 路）保护的带客户端 IP 作用域门户凭据核验。
    pub async fn verify_credentials_for_portal_with_client_async(
        &self,
        username: String,
        password: String,
        portal: String,
        client_scope: String,
    ) -> Result<RbacUserPublic> {
        let _permit = self
            .login_hash_semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| anyhow!("Portal auth semaphore closed"))?;
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            this.verify_credentials_for_portal_with_client(
                &username,
                &password,
                &portal,
                &client_scope,
            )
        })
        .await
        .map_err(|e| anyhow!("Portal auth blocking worker panicked: {}", e))?
    }

    fn bump_attempt_slot(
        guard: &mut HashMap<String, (u32, i64, i64)>,
        key: String,
        threshold: u32,
        now_ms: i64,
    ) {
        let entry = guard.entry(key).or_insert((0, now_ms, 0));
        if (entry.0 >= threshold && now_ms >= entry.2)
            || (entry.2 == 0 && now_ms.saturating_sub(entry.1) > LOGIN_LOCKOUT_MS)
        {
            *entry = (1, now_ms, 0);
        } else {
            entry.0 += 1;
            entry.1 = now_ms;
            if entry.0 >= threshold {
                entry.2 = now_ms + LOGIN_LOCKOUT_MS;
            }
        }
    }

    fn record_failed_attempt(&self, attempt_key: &str, now_ms: i64) {
        let mut guard = self.failed_attempts.write();
        if guard.len() >= 4_096 {
            // 仅驱逐早已超过完整 60s 锁定期的历史闲置记录，严禁提前清空尚未达到 5 次阈值的活跃爆破计数
            guard.retain(|_, (_, last_ms, until_ms)| {
                *until_ms > now_ms || now_ms.saturating_sub(*last_ms) <= LOGIN_LOCKOUT_MS
            });
        }
        Self::bump_attempt_slot(
            &mut guard,
            attempt_key.to_string(),
            LOGIN_MAX_FAILED_ATTEMPTS,
            now_ms,
        );
        if let Some((scope, _)) = attempt_key.split_once('|') {
            if scope != "totp-acct" && scope != "scope-ip" {
                Self::bump_attempt_slot(
                    &mut guard,
                    format!("scope-ip|{}", scope),
                    LOGIN_MAX_SCOPE_FAILED_ATTEMPTS,
                    now_ms,
                );
            }
        }
    }

    /// 签发有效期 30 秒、单次消费即销毁的 WebSocket / 文件导出临时票据，避免在 URL 查询串暴露长效会话 Token。
    pub fn issue_ephemeral_ticket(&self, session: &UserSession) -> String {
        let mut entropy = [0u8; 16];
        fill_csprng_bytes(&mut entropy).expect("OS CSPRNG must be available for WS ticket");
        let raw_ticket = format!("ws-tkt-{}-{}", Uuid::new_v4(), hex::encode(entropy));
        let hmac_key = self.hash_session_key(&raw_ticket);
        let now = Utc::now().timestamp_millis();
        let mut clean_sess = session.clone();
        clean_sess.token = String::new();
        let mut guard = self.ws_tickets.write();
        guard.retain(|_, (_, exp)| *exp > now);
        if guard.len() >= MAX_ACTIVE_WS_TICKETS {
            if let Some(oldest_key) = guard
                .iter()
                .min_by_key(|(_, (_, exp))| *exp)
                .map(|(k, _)| k.clone())
            {
                guard.remove(&oldest_key);
            }
        }
        guard.insert(hmac_key, (clean_sess, now + EPHEMERAL_WS_TICKET_TTL_MS));
        raw_ticket
    }

    /// 原子核销一次性临时票据（核销后立即从内存字典移除，且同步校验所属用户实时启用状态）。
    pub fn redeem_ephemeral_ticket(&self, raw_ticket: &str) -> Option<UserSession> {
        let trimmed = raw_ticket.trim();
        if trimmed.is_empty() {
            return None;
        }
        let now = Utc::now().timestamp_millis();
        let hmac_key = self.hash_session_key(trimmed);
        let (mut sess, exp_ms) = self.ws_tickets.write().remove(&hmac_key)?;
        if exp_ms <= now {
            return None;
        }
        let user = self.users.read().get(&sess.username).cloned()?;
        if !user.enabled {
            return None;
        }
        if sess.portal == "admin"
            && (!user.role.can_access_admin_portal()
                || (user.role.requires_admin_totp() && !sess.totp_verified))
        {
            return None;
        }
        sess.role = user.role;
        sess.display_name = user.display_name;
        Some(sess)
    }

    /// 通过 `HMAC-SHA-256` 摘要键解析并实时复核会话状态（禁用或降权用户立即返回 `None`）。
    pub fn resolve_session(&self, token_opt: Option<&str>) -> Option<UserSession> {
        let tok = token_opt?.trim();
        if tok.is_empty() {
            return None;
        }
        if tok.starts_with("ws-tkt-") {
            return self.redeem_ephemeral_ticket(tok);
        }
        let now = Utc::now().timestamp_millis();
        let hmac_key = self.hash_session_key(tok);
        let mut sess = self.sessions.read().get(&hmac_key).cloned()?;
        if sess.expires_at_ms <= now {
            self.sessions.write().remove(&hmac_key);
            self.delete_persisted_session_best_effort(&hmac_key);
            return None;
        }

        // Cross-check live user state so disabling an account or changing role takes effect immediately!
        let user = self.users.read().get(&sess.username).cloned()?;
        if !user.enabled {
            self.sessions.write().remove(&hmac_key);
            self.delete_persisted_session_best_effort(&hmac_key);
            return None;
        }
        if sess.portal == "admin"
            && (!user.role.can_access_admin_portal()
                || (user.role.requires_admin_totp() && !sess.totp_verified))
        {
            self.sessions.write().remove(&hmac_key);
            self.delete_persisted_session_best_effort(&hmac_key);
            return None;
        }
        sess.role = user.role;
        sess.display_name = user.display_name;
        Some(sess)
    }

    pub fn logout_token(&self, token: &str) -> bool {
        let hmac_key = self.hash_session_key(token);
        if self.delete_persisted_session(&hmac_key).is_err() {
            return false;
        }
        let removed_opt = self.sessions.write().remove(&hmac_key);
        if let Some(sess) = removed_opt {
            let _ = self
                .session_revocations_tx
                .send(SessionRevocationEvent::SessionId(sess.session_id));
            let _ = self
                .session_revocations_tx
                .send(SessionRevocationEvent::TokenHmac(hmac_key));
            true
        } else {
            false
        }
    }

    pub fn revoke_session_by_id(&self, session_id: &str) -> bool {
        let found = {
            let guard = self.sessions.read();
            guard
                .iter()
                .find(|(_, s)| s.session_id == session_id)
                .map(|(k, s)| (k.clone(), s.clone()))
        };
        let Some((hmac_key, sess)) = found else {
            return false;
        };
        if self.delete_persisted_session(&hmac_key).is_err() {
            return false;
        }
        self.sessions.write().remove(&hmac_key);
        let _ = self
            .session_revocations_tx
            .send(SessionRevocationEvent::SessionId(sess.session_id.clone()));
        let _ = self
            .session_revocations_tx
            .send(SessionRevocationEvent::TokenHmac(hmac_key));
        if sess.portal == "desk" {
            self.emit_desk_revocation(&sess.username, false);
        }
        true
    }

    fn evict_memory_sessions_and_broadcast_revocation(&self, key: &str) -> usize {
        let removed = {
            let mut guard = self.sessions.write();
            let before = guard.len();
            guard.retain(|_, s| s.username != key);
            before.saturating_sub(guard.len())
        };
        let account_disabled = self
            .users
            .read()
            .get(key)
            .map(|u| !u.enabled)
            .unwrap_or(true);
        let _ = self
            .session_revocations_tx
            .send(SessionRevocationEvent::Username(key.to_string()));
        self.emit_desk_revocation(key, account_disabled);
        removed
    }

    fn revoke_all_sessions_for_user_persist_first(&self, username: &str) -> Result<usize> {
        let key = username.trim().to_lowercase();
        if let Some(ref store) = self.db {
            store.delete_rbac_sessions_by_username(&key)?;
        }
        Ok(self.evict_memory_sessions_and_broadcast_revocation(&key))
    }

    pub fn revoke_all_sessions_for_user(&self, username: &str) -> usize {
        self.revoke_all_sessions_for_user_persist_first(username)
            .unwrap_or(0)
    }

    pub fn list_active_sessions(&self) -> Vec<ActiveSessionPublic> {
        let now = Utc::now().timestamp_millis();
        let expired_keys: Vec<String>;
        let mut list: Vec<ActiveSessionPublic>;
        {
            let mut guard = self.sessions.write();
            expired_keys = guard
                .iter()
                .filter(|(_, s)| s.expires_at_ms <= now)
                .map(|(k, _)| k.clone())
                .collect();
            guard.retain(|_, s| s.expires_at_ms > now);
            list = guard.values().map(ActiveSessionPublic::from).collect();
        }
        for k in expired_keys {
            self.delete_persisted_session_best_effort(&k);
        }
        list.sort_by_key(|a| std::cmp::Reverse(a.created_at_ms));
        list
    }

    pub fn upsert_user(
        &self,
        username: String,
        display_name: String,
        role: UserRole,
        password: Option<String>,
        enabled: bool,
    ) -> Result<RbacUserPublic> {
        let key = username.trim().to_lowercase();
        if key.is_empty()
            || key.len() > 32
            || !key
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            anyhow::bail!("Username must be 1..32 characters (letters, digits, '_', '-')");
        }
        if let Some(ref p) = password {
            if !p.is_empty() && (p.chars().count() < MIN_PASSWORD_LEN || p.trim().is_empty()) {
                anyhow::bail!("Password must be at least {} non-whitespace characters", MIN_PASSWORD_LEN);
            }
        }

        // 原样按用户提交的精确字节计算密码哈希（绝不静默 `.trim()` 篡改首尾字符导致验证不一致）
        let precomputed_pwd_hash = password
            .as_deref()
            .filter(|p| !p.is_empty())
            .map(|p| hash_password(&key, p));

        let _mut_guard = self.mutation_lock.lock();
        let existing_user = {
            let guard = self.users.read();
            if let Some(existing) = guard.get(&key) {
                if existing.role == UserRole::SuperAdmin && (!enabled || role != UserRole::SuperAdmin) {
                    let other_active_admins = guard
                        .values()
                        .filter(|u| u.username != key && u.enabled && u.role == UserRole::SuperAdmin)
                        .count();
                    if other_active_admins == 0 {
                        anyhow::bail!(
                            "Safety Guard: Cannot disable or demote '{}' because it is the sole active SuperAdmin account",
                            key
                        );
                    }
                }
            } else if precomputed_pwd_hash.is_none() {
                anyhow::bail!(
                    "Initial password (min {} characters) is required when creating a new account",
                    MIN_PASSWORD_LEN
                );
            }
            guard.get(&key).cloned()
        };

        let created_at_ms = existing_user
            .as_ref()
            .map(|u| u.created_at_ms)
            .unwrap_or_else(|| Utc::now().timestamp_millis());
        let last_login_ms = existing_user.as_ref().and_then(|u| u.last_login_ms);
        let totp_secret_enc = existing_user
            .as_ref()
            .map(|u| u.totp_secret_enc.clone())
            .unwrap_or_default();
        let totp_enabled = existing_user.as_ref().is_some_and(|u| u.totp_enabled);
        let totp_last_used_step = existing_user.as_ref().and_then(|u| u.totp_last_used_step);

        let pwd_hash = match precomputed_pwd_hash {
            Some(h) => h,
            None => existing_user
                .as_ref()
                .map(|u| u.password_hash.clone())
                .ok_or_else(|| anyhow!("Password required"))?,
        };

        let passkeys = existing_user
            .as_ref()
            .map(|u| u.passkeys.clone())
            .unwrap_or_default();
        let user = RbacUser {
            username: key.clone(),
            display_name: if display_name.trim().is_empty() {
                key.clone()
            } else {
                display_name.trim().to_string()
            },
            role,
            password_hash: pwd_hash,
            enabled,
            created_at_ms,
            last_login_ms,
            totp_secret_enc,
            totp_enabled,
            totp_last_used_step,
            passkeys,
        };
        let was_disabled = existing_user.as_ref().is_some_and(|u| !u.enabled);

        // 先执行全部持久化操作并校验 Ok(())，任何失败直接返回 Err 且不推进内存状态
        self.persist_user(&user)?;
        if enabled {
            if let Some(ref store) = self.db {
                store.remove_deleted_rbac_username(&key)?;
            }
            if !role.can_access_admin_portal() {
                let admin_sess_keys: Vec<String> = self
                    .sessions
                    .read()
                    .iter()
                    .filter(|(_, s)| s.username == key && s.portal == "admin")
                    .map(|(k, _)| k.clone())
                    .collect();
                for k in &admin_sess_keys {
                    self.delete_persisted_session(k)?;
                }
            }
        } else if let Some(ref store) = self.db {
            store.delete_rbac_sessions_by_username(&key)?;
        }

        // 持久化全部成功后提交内存状态
        self.users.write().insert(key.clone(), user.clone());
        self.deleted_usernames.write().remove(&key);
        if !enabled {
            self.evict_memory_sessions_and_broadcast_revocation(&key);
        } else {
            if was_disabled {
                self.emit_desk_restoration(&key);
            }
            if !role.can_access_admin_portal() {
                self.sessions
                    .write()
                    .retain(|_, s| !(s.username == key && s.portal == "admin"));
            }
        }
        Ok(RbacUserPublic::from(&user))
    }

    pub fn delete_user(&self, actor_username: &str, target_username: &str) -> Result<bool> {
        let target = target_username.trim().to_lowercase();
        if target == actor_username.trim().to_lowercase() {
            anyhow::bail!("Cannot delete your own currently logged-in account");
        }
        let _mut_guard = self.mutation_lock.lock();
        {
            let guard = self.users.read();
            let Some(existing) = guard.get(&target) else {
                return Ok(false);
            };
            if existing.role == UserRole::SuperAdmin {
                let other_active_admins = guard
                    .values()
                    .filter(|u| u.username != target && u.enabled && u.role == UserRole::SuperAdmin)
                    .count();
                if other_active_admins == 0 {
                    anyhow::bail!("Cannot delete the last active SuperAdmin account");
                }
            }
        }

        let now_ms = Utc::now().timestamp_millis();
        if let Some(ref store) = self.db {
            store.insert_deleted_rbac_username(&target, now_ms)?;
            store.delete_rbac_user(&target)?;
            store.delete_rbac_sessions_by_username(&target)?;
        }

        self.users.write().remove(&target);
        self.deleted_usernames.write().insert(target.clone());
        self.evict_memory_sessions_and_broadcast_revocation(&target);
        Ok(true)
    }

    pub fn change_own_password(
        &self,
        username: &str,
        current_password: &str,
        new_password: &str,
    ) -> Result<()> {
        self.change_own_password_preserving_token(username, current_password, new_password, None)
    }

    /// 修改当前用户密码并立即吊销该账号除当前会话外的全部历史会话（先落库确认成功再提交内存密码与会话驱逐）。
    pub fn change_own_password_preserving_token(
        &self,
        username: &str,
        current_password: &str,
        new_password: &str,
        keep_raw_token: Option<&str>,
    ) -> Result<()> {
        let key = username.trim().to_lowercase();
        if new_password.chars().count() < MIN_PASSWORD_LEN || new_password.trim().is_empty() {
            anyhow::bail!(
                "New password must be at least {} characters",
                MIN_PASSWORD_LEN
            );
        }
        let existing_hash = self
            .users
            .read()
            .get(&key)
            .map(|u| u.password_hash.clone())
            .ok_or_else(|| anyhow!("Account not found"))?;
        if !verify_password(&key, current_password, &existing_hash) {
            anyhow::bail!("Current password is incorrect");
        }
        let next_hash = hash_password(&key, new_password);

        let _mut_guard = self.mutation_lock.lock();
        let mut candidate = self
            .users
            .read()
            .get(&key)
            .cloned()
            .ok_or_else(|| anyhow!("Account not found"))?;
        candidate.password_hash = next_hash;

        let keep_hmac = keep_raw_token.map(|t| self.hash_session_key(t));
        let to_evict: Vec<(String, String)> = self
            .sessions
            .read()
            .iter()
            .filter(|(k, s)| s.username == key && keep_hmac.as_deref() != Some(k.as_str()))
            .map(|(k, s)| (k.clone(), s.session_id.clone()))
            .collect();

        self.persist_user(&candidate)?;
        for (k, _) in &to_evict {
            self.delete_persisted_session(k)?;
        }

        self.users.write().insert(key.clone(), candidate);
        {
            let mut sess_guard = self.sessions.write();
            sess_guard.retain(|k, s| s.username != key || keep_hmac.as_deref() == Some(k.as_str()));
        }
        for (k, sid) in to_evict {
            let _ = self
                .session_revocations_tx
                .send(SessionRevocationEvent::SessionId(sid));
            let _ = self
                .session_revocations_tx
                .send(SessionRevocationEvent::TokenHmac(k));
        }
        self.emit_desk_revocation(&key, false);
        Ok(())
    }

    pub fn admin_reset_password(&self, target_username: &str, new_password: &str) -> Result<()> {
        let key = target_username.trim().to_lowercase();
        if new_password.chars().count() < MIN_PASSWORD_LEN || new_password.trim().is_empty() {
            anyhow::bail!(
                "New password must be at least {} characters",
                MIN_PASSWORD_LEN
            );
        }
        if !self.users.read().contains_key(&key) {
            anyhow::bail!("Target user '{}' not found", target_username);
        }
        let next_hash = hash_password(&key, new_password);

        let _mut_guard = self.mutation_lock.lock();
        let mut candidate = self
            .users
            .read()
            .get(&key)
            .cloned()
            .ok_or_else(|| anyhow!("Target user '{}' not found", target_username))?;
        candidate.password_hash = next_hash;

        self.persist_user(&candidate)?;
        if let Some(ref store) = self.db {
            store.delete_rbac_sessions_by_username(&key)?;
        }
        self.users.write().insert(key.clone(), candidate);
        self.evict_memory_sessions_and_broadcast_revocation(&key);
        Ok(())
    }

    pub fn list_users(&self) -> Vec<RbacUserPublic> {
        let mut list: Vec<RbacUserPublic> = self
            .users
            .read()
            .values()
            .map(RbacUserPublic::from)
            .collect();
        list.sort_by(|a, b| a.username.cmp(&b.username));
        list
    }

    pub fn get_user_public(&self, username: &str) -> Option<RbacUserPublic> {
        let key = username.trim().to_lowercase();
        self.users.read().get(&key).map(RbacUserPublic::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type MockSessionRecord = (String, i64, String);

    #[derive(Clone, Default)]
    struct MockRbacDb {
        users: Arc<RwLock<HashMap<String, String>>>,
        sessions: Arc<RwLock<HashMap<String, MockSessionRecord>>>,
        tombstones: Arc<RwLock<HashMap<String, i64>>>,
    }

    impl RbacStorageBackend for MockRbacDb {
        fn load_rbac_users_json(&self) -> Result<Vec<String>> {
            Ok(self.users.read().values().cloned().collect())
        }

        fn upsert_rbac_user_json(&self, username: &str, payload_json: &str) -> Result<()> {
            self.users
                .write()
                .insert(username.to_string(), payload_json.to_string());
            Ok(())
        }

        fn delete_rbac_user(&self, username: &str) -> Result<()> {
            self.users.write().remove(username);
            Ok(())
        }

        fn load_deleted_rbac_usernames(&self) -> Result<Vec<String>> {
            Ok(self.tombstones.read().keys().cloned().collect())
        }

        fn insert_deleted_rbac_username(&self, username: &str, deleted_at_ms: i64) -> Result<()> {
            self.tombstones
                .write()
                .insert(username.to_string(), deleted_at_ms);
            Ok(())
        }

        fn remove_deleted_rbac_username(&self, username: &str) -> Result<()> {
            self.tombstones.write().remove(username);
            Ok(())
        }

        fn load_active_rbac_sessions_json(&self, now_ms: i64) -> Result<Vec<(String, String)>> {
            Ok(self
                .sessions
                .read()
                .iter()
                .filter(|(_, (_, exp, _))| *exp > now_ms)
                .map(|(k, (_, _, payload))| (k.clone(), payload.clone()))
                .collect())
        }

        fn upsert_rbac_session_json(
            &self,
            token_hmac: &str,
            username: &str,
            expires_at_ms: i64,
            payload_json: &str,
        ) -> Result<()> {
            self.sessions.write().insert(
                token_hmac.to_string(),
                (
                    username.to_string(),
                    expires_at_ms,
                    payload_json.to_string(),
                ),
            );
            Ok(())
        }

        fn delete_rbac_session(&self, token_hmac: &str) -> Result<()> {
            self.sessions.write().remove(token_hmac);
            Ok(())
        }

        fn delete_rbac_sessions_by_username(&self, username: &str) -> Result<()> {
            self.sessions.write().retain(|_, (u, _, _)| u != username);
            Ok(())
        }
    }

    #[test]
    fn session_serialization_never_emits_cleartext_token_and_deleted_tombstone_survives_restart() {
        let db = MockRbacDb::default();
        let rbac1 = RbacManager::new_with_db(db.clone());
        rbac1
            .upsert_user(
                "ex_staff".to_string(),
                "Former Operator".to_string(),
                UserRole::Viewer,
                Some("StrongPass#2026".to_string()),
                true,
            )
            .unwrap();

        let issued = rbac1
            .login_for_portal("auditor", "auditor123", "desk")
            .expect("auditor desk login");
        let raw_token = issued.token.clone();
        assert!(raw_token.starts_with("sess-"));
        assert!(issued.token_hmac_sha256.starts_with("shmac:"));

        // 1. 直接序列化 UserSession（哪怕内存中仍持有 raw_token）也绝不允许输出明文 token 字段！
        let serialized_client_struct = serde_json::to_string(&issued).unwrap();
        assert!(!serialized_client_struct.contains(&raw_token));
        assert!(!serialized_client_struct.contains("\"token\""));

        // 2. 落库 JSON 与存储 Key 必须 100% 仅含 HMAC 摘要，零明文 Token
        for (stored_key, (_, _, stored_payload)) in db.sessions.read().iter() {
            assert!(stored_key.starts_with("shmac:"));
            assert!(!stored_key.contains(&raw_token));
            assert!(!stored_payload.contains(&raw_token));
            assert!(!stored_payload.contains("\"token\""));
        }

        // 3. 删除员工 ex_staff 后，墓碑必须落库
        assert!(rbac1.delete_user("admin", "ex_staff").unwrap());
        assert!(rbac1
            .disabled_or_deleted_usernames()
            .contains(&"ex_staff".to_string()));

        // 4. 模拟控制面重启：新建 RbacManager 水合后，旧 Bearer Token 经 HMAC 无缝鉴权，且已删员工仍在吊销列表！
        drop(rbac1);
        let rbac2 = RbacManager::new_with_db(db.clone());
        let resolved = rbac2
            .resolve_session(Some(&raw_token))
            .expect("HMAC session seamlessly authenticates after restart hydration");
        assert_eq!(resolved.username, "auditor");
        assert!(
            rbac2
                .disabled_or_deleted_usernames()
                .contains(&"ex_staff".to_string()),
            "deleted employee tombstone must survive control-plane restart to prevent 24h Desk session resurrection"
        );
    }

    #[test]
    fn rbac_persist_failure_aborts_before_memory_mutation() {
        #[derive(Clone, Default)]
        struct FailingWriteRbacDb {
            inner: MockRbacDb,
            fail_writes: Arc<AtomicBool>,
        }

        impl RbacStorageBackend for FailingWriteRbacDb {
            fn load_rbac_users_json(&self) -> Result<Vec<String>> {
                self.inner.load_rbac_users_json()
            }
            fn upsert_rbac_user_json(&self, username: &str, payload_json: &str) -> Result<()> {
                if self.fail_writes.load(Ordering::SeqCst) {
                    anyhow::bail!("simulated DB write failure");
                }
                self.inner.upsert_rbac_user_json(username, payload_json)
            }
            fn delete_rbac_user(&self, username: &str) -> Result<()> {
                if self.fail_writes.load(Ordering::SeqCst) {
                    anyhow::bail!("simulated DB delete failure");
                }
                self.inner.delete_rbac_user(username)
            }
            fn load_deleted_rbac_usernames(&self) -> Result<Vec<String>> {
                self.inner.load_deleted_rbac_usernames()
            }
            fn insert_deleted_rbac_username(
                &self,
                username: &str,
                deleted_at_ms: i64,
            ) -> Result<()> {
                if self.fail_writes.load(Ordering::SeqCst) {
                    anyhow::bail!("simulated tombstone write failure");
                }
                self.inner
                    .insert_deleted_rbac_username(username, deleted_at_ms)
            }
            fn remove_deleted_rbac_username(&self, username: &str) -> Result<()> {
                if self.fail_writes.load(Ordering::SeqCst) {
                    anyhow::bail!("simulated tombstone remove failure");
                }
                self.inner.remove_deleted_rbac_username(username)
            }
            fn load_active_rbac_sessions_json(&self, now_ms: i64) -> Result<Vec<(String, String)>> {
                self.inner.load_active_rbac_sessions_json(now_ms)
            }
            fn upsert_rbac_session_json(
                &self,
                token_hmac: &str,
                username: &str,
                expires_at_ms: i64,
                payload_json: &str,
            ) -> Result<()> {
                if self.fail_writes.load(Ordering::SeqCst) {
                    anyhow::bail!("simulated session persist failure");
                }
                self.inner
                    .upsert_rbac_session_json(token_hmac, username, expires_at_ms, payload_json)
            }
            fn delete_rbac_session(&self, token_hmac: &str) -> Result<()> {
                if self.fail_writes.load(Ordering::SeqCst) {
                    anyhow::bail!("simulated session delete failure");
                }
                self.inner.delete_rbac_session(token_hmac)
            }
            fn delete_rbac_sessions_by_username(&self, username: &str) -> Result<()> {
                if self.fail_writes.load(Ordering::SeqCst) {
                    anyhow::bail!("simulated user sessions delete failure");
                }
                self.inner.delete_rbac_sessions_by_username(username)
            }
        }

        let db = FailingWriteRbacDb::default();
        let rbac = RbacManager::new_with_db(db.clone());
        db.fail_writes.store(true, Ordering::SeqCst);

        // DB 故障时新增用户必须返回 Err 且绝不污染内存用户表
        assert!(rbac
            .upsert_user(
                "ghost_op".to_string(),
                "Ghost".to_string(),
                UserRole::Viewer,
                Some("StrongPass#2026".to_string()),
                true,
            )
            .is_err());
        assert!(rbac.get_user_public("ghost_op").is_none());

        // DB 故障时删除既有用户必须返回 Err 且绝不从内存移除账号
        assert!(rbac.delete_user("admin", "auditor").is_err());
        assert!(rbac.get_user_public("auditor").is_some());
    }
}
