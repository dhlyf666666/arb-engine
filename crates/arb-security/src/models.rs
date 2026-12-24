//! RBAC 角色权限矩阵、用户脱敏视图、登录二步验证状态机与在线会话契约。

use serde::{Deserialize, Serialize};

use crate::passkey::PasskeyCredential;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UserRole {
    Viewer,
    QuantOperator,
    RiskOfficer,
    SuperAdmin,
}

impl UserRole {
    /// Strict separation of portals: `Viewer` accounts are restricted exclusively to the
    /// standalone Observation Desk (`desk-web` / `arb-desk-api`) and CANNOT log into `admin-web`!
    pub fn can_access_admin_portal(&self) -> bool {
        !matches!(self, UserRole::Viewer)
    }

    pub fn can_access_desk_portal(&self) -> bool {
        true
    }

    pub fn can_trade_or_edit_strategies(&self) -> bool {
        matches!(self, UserRole::QuantOperator | UserRole::SuperAdmin)
    }

    pub fn can_edit_risk_ceilings(&self) -> bool {
        matches!(self, UserRole::RiskOfficer | UserRole::SuperAdmin)
    }

    pub fn can_manage_accounts_and_users(&self) -> bool {
        matches!(self, UserRole::SuperAdmin)
    }

    pub fn can_mutate_anything(&self) -> bool {
        !matches!(self, UserRole::Viewer)
    }

    /// 判断登录管理台时是否强制要求通过 Google Authenticator (TOTP) 认证：除只读观测员外，其余角色一律强制开启。
    pub fn requires_admin_totp(&self) -> bool {
        !matches!(self, UserRole::Viewer)
    }
}

/// 持久化于关系型数据库 `rbac_users` 表的内部账号记录（TOTP 种子经 AES-256-GCM 静态加密存储）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RbacUser {
    pub username: String,
    pub display_name: String,
    pub role: UserRole,
    pub password_hash: String,
    pub enabled: bool,
    pub created_at_ms: i64,
    #[serde(default)]
    pub last_login_ms: Option<i64>,
    #[serde(default)]
    pub totp_secret_enc: String,
    #[serde(default)]
    pub totp_enabled: bool,
    #[serde(default)]
    pub totp_last_used_step: Option<i64>,
    #[serde(default)]
    pub passkeys: Vec<PasskeyCredential>,
}

/// 对外 REST 接口返回的脱敏账号视图（绝不包含密码哈希或 TOTP 密钥密文/明文）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RbacUserPublic {
    pub username: String,
    pub display_name: String,
    pub role: UserRole,
    pub can_access_admin: bool,
    pub can_access_desk: bool,
    pub enabled: bool,
    pub created_at_ms: i64,
    pub last_login_ms: Option<i64>,
    #[serde(default)]
    pub totp_required: bool,
    #[serde(default)]
    pub totp_enabled: bool,
    #[serde(default)]
    pub passkey_count: usize,
}

impl From<&RbacUser> for RbacUserPublic {
    fn from(u: &RbacUser) -> Self {
        Self {
            username: u.username.clone(),
            display_name: u.display_name.clone(),
            role: u.role,
            can_access_admin: u.role.can_access_admin_portal(),
            can_access_desk: u.role.can_access_desk_portal(),
            enabled: u.enabled,
            created_at_ms: u.created_at_ms,
            last_login_ms: u.last_login_ms,
            totp_required: u.role.requires_admin_totp(),
            totp_enabled: u.totp_enabled,
            passkey_count: u.passkeys.len(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserSession {
    pub session_id: String,
    /// 原始 Bearer Token 仅在登录签发当次存在于内存供一次性响应客户端，物理禁止序列化进任何数据库、缓存或日志 JSON。
    #[serde(skip_serializing, default)]
    pub token: String,
    /// 服务端高熵独立子密钥对原始 Bearer Token 计算的不可逆 `HMAC-SHA-256` 摘要（内存索引与持久化唯一标识）。
    #[serde(default)]
    pub token_hmac_sha256: String,
    pub username: String,
    pub display_name: String,
    pub role: UserRole,
    pub portal: String,
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
    #[serde(default)]
    pub totp_verified: bool,
}

impl UserSession {
    /// 仅在登录认证成功签发会话的当次 HTTP 响应中构造返回给客户端的一次性载荷（绝不包含内部 `token_hmac_sha256`）。
    pub fn to_client_issue_payload(&self) -> serde_json::Value {
        serde_json::json!({
            "session_id": self.session_id,
            "token": self.token,
            "username": self.username,
            "display_name": self.display_name,
            "role": self.role,
            "portal": self.portal,
            "created_at_ms": self.created_at_ms,
            "expires_at_ms": self.expires_at_ms,
            "totp_verified": self.totp_verified,
        })
    }
}

/// 内存中暂存的待完成 Google Authenticator 二步验证挑战上下文（仅存最少定位字段，绝不保存原始令牌或密钥）。
#[derive(Debug, Clone)]
pub(crate) struct PendingTotpChallenge {
    pub(crate) username: String,
    pub(crate) client_scope: String,
    pub(crate) expires_at_ms: i64,
}

/// 管理台账号密码首步校验结果：已启用或需首次绑定 Google Authenticator 时绝不提前签发正式会话。
#[derive(Debug, Clone)]
pub enum AdminLoginOutcome {
    Authenticated(UserSession),
    TotpSetupRequired {
        challenge_token: String,
        username: String,
        display_name: String,
        role: UserRole,
        secret_base32: String,
        otpauth_uri: String,
    },
    TotpVerifyRequired {
        challenge_token: String,
        username: String,
        display_name: String,
        role: UserRole,
    },
}

/// Sanitized active session summary for `SuperAdmin` session audit & forced revocation (never exposes raw Bearer token).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActiveSessionPublic {
    pub session_id: String,
    pub username: String,
    pub display_name: String,
    pub role: UserRole,
    pub portal: String,
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
}

impl From<&UserSession> for ActiveSessionPublic {
    fn from(s: &UserSession) -> Self {
        Self {
            session_id: s.session_id.clone(),
            username: s.username.clone(),
            display_name: s.display_name.clone(),
            role: s.role,
            portal: s.portal.clone(),
            created_at_ms: s.created_at_ms,
            expires_at_ms: s.expires_at_ms,
        }
    }
}

