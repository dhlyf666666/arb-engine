use dashmap::DashMap;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use crate::rcu::RcuSnapshotBroadcaster;

/// 控制面实时推送流允许免除每请求回源查用户状态的最大保活新鲜度窗口（12 秒）。
pub const DESK_STREAM_FRESH_TTL_MS: i64 = 12_000;

/// 控制面脱敏业务快照最大允许静止时间（20 秒）；若保活心跳仍到达但业务快照超过该窗口未刷新，自动触发 HTTP 回退拉取与陈旧告警。
pub const DESK_SNAPSHOT_STALE_TTL_MS: i64 = 20_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UserRole {
    SuperAdmin,
    RiskOfficer,
    QuantOperator,
    Viewer,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RbacUserPublic {
    pub username: String,
    pub display_name: String,
    pub role: UserRole,
    pub enabled: bool,
    #[serde(default)]
    pub created_at_ms: i64,
    #[serde(default)]
    pub last_login_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeskSession {
    pub session_id: String,
    pub token: String,
    pub username: String,
    pub display_name: String,
    pub role: UserRole,
    pub portal: String,
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
}

#[derive(Debug, Deserialize)]
pub struct DeskLoginPayload {
    pub username: String,
    pub password: String,
    #[serde(default)]
    pub totp_code: Option<String>,
}

/// 观测端特权账号 Google Authenticator 二步认证确认载荷。
#[derive(Debug, Deserialize)]
pub struct DeskTotpVerifyPayload {
    pub challenge_token: String,
    pub totp_code: String,
}

/// 观测端进程内实时会话吊销广播事件（用于在用户登出、被踢出或被禁用时毫秒级关闭活跃 `/ws` 长连接）。
#[derive(Debug, Clone)]
pub enum DeskRevocationSignal {
    SessionId(String),
    Username(String),
}

/// `/api/desk/strategy-records` 1.5s RCU 缓存槽位，防止高频轮询触发上游深拷贝内存放大。
#[derive(Debug, Clone)]
pub struct StrategyRecordsCacheEntry {
    pub cached_at_ms: i64,
    pub upstream_revision_ms: i64,
    pub limit: usize,
    pub payload: Arc<Value>,
}

#[derive(Debug, Default, Deserialize)]
pub struct WsTokenQuery {
    pub token: Option<String>,
    pub ticket: Option<String>,
    #[serde(default)]
    pub view: Option<String>,
}

#[derive(Clone)]
pub struct DeskAppState {
    pub upstream_base: String,
    pub cluster_secret: String,
    pub http_client: reqwest::Client,
    pub sessions: Arc<DashMap<String, DeskSession>>,
    pub disabled_users: Arc<DashMap<String, i64>>,
    pub last_upstream_ok_ms: Arc<AtomicI64>,
    pub last_snapshot_ok_ms: Arc<AtomicI64>,
    pub latest_snapshot: Arc<RwLock<Value>>,
    pub rcu_broadcaster: RcuSnapshotBroadcaster,
    pub revocation_tx: tokio::sync::broadcast::Sender<DeskRevocationSignal>,
    pub strategy_records_cache: Arc<RwLock<Option<StrategyRecordsCacheEntry>>>,
}

impl DeskAppState {
    /// 构造观测端全局共享状态容器（包含会话表、实时吊销广播通道、策略明细有界缓存与 RCU 广播器）。
    pub fn new(
        upstream_base: String,
        cluster_secret: String,
        http_client: reqwest::Client,
        mut initial_snapshot: Value,
    ) -> Self {
        Self::scrub_desk_snapshot_topology(&mut initial_snapshot);
        let (revocation_tx, _) = tokio::sync::broadcast::channel(256);
        Self {
            upstream_base,
            cluster_secret,
            http_client,
            sessions: Arc::new(DashMap::new()),
            disabled_users: Arc::new(DashMap::new()),
            last_upstream_ok_ms: Arc::new(AtomicI64::new(0)),
            last_snapshot_ok_ms: Arc::new(AtomicI64::new(0)),
            latest_snapshot: Arc::new(RwLock::new(initial_snapshot)),
            rcu_broadcaster: RcuSnapshotBroadcaster::new(),
            revocation_tx,
            strategy_records_cache: Arc::new(RwLock::new(None)),
        }
    }

    /// 订阅观测端会话与账号吊销事件流。
    pub fn subscribe_revocations(&self) -> tokio::sync::broadcast::Receiver<DeskRevocationSignal> {
        self.revocation_tx.subscribe()
    }

    /// 防御性清洗快照中的工作节点内部监听地址、私网 IP 主机名与管控面内网源地址，返回是否发生了字段改写。
    pub fn scrub_desk_snapshot_topology(val: &mut Value) -> bool {
        let Some(fleet) = val.get_mut("fleet").and_then(Value::as_object_mut) else {
            return false;
        };
        let mut mutated = false;
        for origin_key in ["admin_api_origin", "desk_api_origin"] {
            if let Some(slot) = fleet.get_mut(origin_key) {
                if slot.as_str().is_some_and(|s| !s.is_empty()) {
                    *slot = Value::String(String::new());
                    mutated = true;
                }
            }
        }
        if let Some(nodes) = fleet.get_mut("nodes").and_then(Value::as_array_mut) {
            for node in nodes {
                let Some(obj) = node.as_object_mut() else {
                    continue;
                };
                let fallback_id = obj
                    .get("node_id")
                    .and_then(Value::as_str)
                    .unwrap_or("arb-worker")
                    .to_string();
                if let Some(addr) = obj.get_mut("listen_addr") {
                    if addr.as_str() != Some("cluster-internal") {
                        *addr = Value::String("cluster-internal".to_string());
                        mutated = true;
                    }
                }
                if let Some(host_val) = obj.get_mut("hostname") {
                    if let Some(raw_h) = host_val.as_str() {
                        let cleaned = scrub_host_identifier(raw_h, &fallback_id);
                        if cleaned != raw_h {
                            *host_val = Value::String(cleaned);
                            mutated = true;
                        }
                    }
                }
            }
        }
        mutated
    }

    /// 计算观测端会话令牌或一次性临时票据的不可逆 `HMAC-SHA-256` 存储键。
    pub fn hash_token_key(&self, raw_token: &str) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(self.cluster_secret.as_bytes())
            .expect("HMAC accepts arbitrary key length");
        mac.update(b"desk_session_hmac_v1:");
        mac.update(raw_token.trim().as_bytes());
        format!("dhmac:{}", hex::encode(mac.finalize().into_bytes()))
    }

    /// 以 `HMAC-SHA-256` 摘要键保存会话，并擦除服务端结构体内原始 `token` 字段。
    pub fn store_session(&self, raw_token: &str, mut sess: DeskSession) {
        let key = self.hash_token_key(raw_token);
        sess.token = String::new();
        self.sessions.insert(key, sess);
    }

    /// 按原始令牌计算 `HMAC-SHA-256` 摘要键并移除会话，同时广播会话吊销信号关闭其活跃 `/ws`。
    pub fn remove_session_by_token(&self, raw_token: &str) {
        let key = self.hash_token_key(raw_token);
        if let Some((_, sess)) = self.sessions.remove(&key) {
            let _ = self
                .revocation_tx
                .send(DeskRevocationSignal::SessionId(sess.session_id));
        }
    }

    /// 立即驱逐指定用户名在观测端持有的全部在线会话与一次性票据，并广播断连信号。
    pub fn evict_user_sessions(&self, username: &str) {
        let target = username.trim().to_lowercase();
        self.sessions
            .retain(|_, sess| sess.username.trim().to_lowercase() != target);
        if !target.is_empty() {
            let _ = self
                .revocation_tx
                .send(DeskRevocationSignal::Username(target));
        }
    }

    /// 处理管控面实时推送的账号吊销事件：毫秒级清空该用户全部会话，若账号被禁用/删除则写入本地封禁表。
    pub fn mark_user_revoked(&self, username: &str, account_disabled: bool, now_ms: i64) {
        let key = username.trim().to_lowercase();
        self.evict_user_sessions(&key);
        if account_disabled && !key.is_empty() {
            self.disabled_users.insert(key, now_ms);
        }
    }

    /// 处理管控面账号恢复启用事件：从观测端封禁名单移除。
    pub fn mark_user_restored(&self, username: &str) {
        let key = username.trim().to_lowercase();
        self.disabled_users.remove(&key);
    }

    /// 将管控面快照帧携带的全量已禁用/已删除用户名单与本地状态对账并立即驱逐违规会话。
    pub fn sync_disabled_users(&self, disabled_usernames: &[String], now_ms: i64) {
        let latest_set: HashSet<String> = disabled_usernames
            .iter()
            .map(|u| u.trim().to_lowercase())
            .filter(|u| !u.is_empty())
            .collect();
        self.disabled_users
            .retain(|uname, _| latest_set.contains(uname));
        for uname in &latest_set {
            self.disabled_users.insert(uname.clone(), now_ms);
            self.evict_user_sessions(uname);
        }
    }

    /// 判断指定用户名是否处于管控面已禁用或已删除状态。
    pub fn is_user_disabled(&self, username: &str) -> bool {
        let key = username.trim().to_lowercase();
        self.disabled_users.contains_key(&key)
    }

    /// 更新最近一次收到管控面有效常驻流帧的时间戳。
    pub fn mark_upstream_stream_healthy(&self, now_ms: i64) {
        self.last_upstream_ok_ms.store(now_ms, Ordering::Relaxed);
    }

    /// 判断与管控面的常驻实时吊销推送流是否处于健康保活窗口内。
    pub fn is_upstream_stream_fresh(&self, now_ms: i64) -> bool {
        let last = self.last_upstream_ok_ms.load(Ordering::Relaxed);
        last > 0 && now_ms.saturating_sub(last) <= DESK_STREAM_FRESH_TTL_MS
    }

    /// 记录最近一次成功接收并解析脱敏业务快照帧的时间戳（独立于 `KeepAlive` 空心跳，防止大快照静默丢帧假活）。
    pub fn mark_snapshot_received(&self, now_ms: i64) {
        self.last_snapshot_ok_ms.store(now_ms, Ordering::Relaxed);
    }

    /// 判断脱敏业务快照是否处于新鲜窗口内。
    pub fn is_snapshot_fresh(&self, now_ms: i64) -> bool {
        let last = self.last_snapshot_ok_ms.load(Ordering::Relaxed);
        last > 0 && now_ms.saturating_sub(last) <= DESK_SNAPSHOT_STALE_TTL_MS
    }
}

fn scrub_host_identifier(hostname: &str, fallback_node_id: &str) -> String {
    let trimmed = hostname.trim();
    if trimmed.is_empty() {
        return fallback_node_id.to_string();
    }
    let host_without_port = trimmed.split(':').next().unwrap_or(trimmed);
    if trimmed.parse::<std::net::IpAddr>().is_ok()
        || host_without_port.parse::<std::net::IpAddr>().is_ok()
    {
        return fallback_node_id.to_string();
    }
    let lc = trimmed.to_ascii_lowercase();
    if lc == "localhost"
        || lc.starts_with("ip-10-")
        || lc.starts_with("ip-172-")
        || lc.starts_with("ip-192-168-")
        || lc.contains(".internal")
        || lc.contains(".local")
    {
        return fallback_node_id.to_string();
    }
    trimmed.to_string()
}
