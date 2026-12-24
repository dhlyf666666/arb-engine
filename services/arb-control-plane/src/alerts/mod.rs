use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use parking_lot::Mutex;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::warn;
use uuid::Uuid;

use crate::config::AlertsConfig;
use crate::persistence::{ConfigManager, RelationalStore};

const WEBHOOK_HTTP_TIMEOUT_SECS: u64 = 6;
const MAX_RECENT_ALERTS: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AlertSeverity {
    Info,
    Warning,
    Critical,
}

impl AlertSeverity {
    pub fn as_str(&self) -> &'static str {
        match self {
            AlertSeverity::Info => "info",
            AlertSeverity::Warning => "warning",
            AlertSeverity::Critical => "critical",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemAlert {
    pub id: Uuid,
    pub timestamp_ms: i64,
    pub severity: AlertSeverity,
    pub category: String,
    pub title: String,
    pub message: String,
    pub acknowledged: bool,
}

/// 负责系统告警持久化、去重限流以及飞书 / Slack / Telegram 实时推送与连通性校验。
#[derive(Clone)]
pub struct AlertManager {
    config_mgr: ConfigManager,
    db: RelationalStore,
    recent: Arc<Mutex<VecDeque<SystemAlert>>>,
    dedup_last_ms: Arc<Mutex<HashMap<String, i64>>>,
    http: Client,
}

impl AlertManager {
    pub fn new(config_mgr: ConfigManager, db: RelationalStore) -> Self {
        let initial = db.load_recent_alerts(MAX_RECENT_ALERTS).unwrap_or_default();
        let mut deque = VecDeque::with_capacity(MAX_RECENT_ALERTS + 20);
        for a in initial {
            deque.push_back(a);
        }
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(WEBHOOK_HTTP_TIMEOUT_SECS))
            .build()
            .expect("failed to build webhook http client");

        Self {
            config_mgr,
            db,
            recent: Arc::new(Mutex::new(deque)),
            dedup_last_ms: Arc::new(Mutex::new(HashMap::new())),
            http,
        }
    }

    /// 从持久化存储热重载近期告警列表（供存量旧表一键导入 `arb_v7_*` 后刷新内存缓存）。
    pub fn reload_from_db(&self) {
        if let Ok(rows) = self.db.load_recent_alerts(MAX_RECENT_ALERTS) {
            let mut guard = self.recent.lock();
            guard.clear();
            for item in rows {
                guard.push_back(item);
            }
        }
    }

    /// 按去重键与冷却窗口发射系统告警，避免运行期巡检对同一异常重复刷屏。
    #[allow(clippy::too_many_arguments)]
    pub fn emit_deduped(
        &self,
        dedup_key: &str,
        cooldown_ms: i64,
        severity: AlertSeverity,
        category: impl Into<String>,
        title: impl Into<String>,
        message: impl Into<String>,
    ) -> Option<SystemAlert> {
        let now_ms = Utc::now().timestamp_millis();
        {
            let mut guard = self.dedup_last_ms.lock();
            if let Some(&prev_ms) = guard.get(dedup_key) {
                if now_ms.saturating_sub(prev_ms) < cooldown_ms {
                    return None;
                }
            }
            guard.insert(dedup_key.to_string(), now_ms);
        }
        Some(self.emit(severity, category, title, message))
    }

    pub fn emit(
        &self,
        severity: AlertSeverity,
        category: impl Into<String>,
        title: impl Into<String>,
        message: impl Into<String>,
    ) -> SystemAlert {
        let alert = self.record_alert_locally(severity, category, title, message);
        let alerts_cfg = self.config_mgr.get().alerts;
        if alerts_cfg.enabled {
            self.dispatch_webhooks_async(alerts_cfg, alert.clone());
        }
        alert
    }

    /// 同步校验并发送一条人工测试告警到所有已配置渠道，任一渠道失败或未配置任何渠道时返回明确错误原因。
    pub async fn verify_channels_and_emit_test(
        &self,
        cfg: &AlertsConfig,
    ) -> Result<Vec<&'static str>, String> {
        let has_feishu = !cfg.feishu_webhook_url.trim().is_empty();
        let has_slack = !cfg.slack_webhook_url.trim().is_empty();
        let has_tg_tok = !cfg.telegram_bot_token.trim().is_empty();
        let has_tg_chat = !cfg.telegram_chat_id.trim().is_empty();

        if has_tg_tok != has_tg_chat {
            return Err(
                "Telegram 配置不完整：必须同时填写「机器人 Token」与「接收消息 Chat ID」"
                    .to_string(),
            );
        }
        let has_tg = has_tg_tok && has_tg_chat;
        if !has_feishu && !has_slack && !has_tg {
            return Err(
                "尚未填写任何通知渠道（请填写飞书 Webhook、Slack Webhook 或 Telegram Token + Chat ID）"
                    .to_string(),
            );
        }

        let alert = self.record_alert_locally(
            AlertSeverity::Info,
            "test",
            "ArbitrageOS 告警通知连通性测试",
            "管理后台手动触发的实时告警推送验证消息。",
        );
        let formatted = format_alert_message(&alert);

        let mut delivered = Vec::new();
        let mut errors = Vec::new();

        if has_feishu {
            match deliver_feishu_webhook(&self.http, cfg.feishu_webhook_url.trim(), &formatted)
                .await
            {
                Ok(()) => delivered.push("飞书"),
                Err(e) => errors.push(e),
            }
        }
        if has_slack {
            match deliver_slack_webhook(&self.http, cfg.slack_webhook_url.trim(), &formatted).await
            {
                Ok(()) => delivered.push("Slack"),
                Err(e) => errors.push(e),
            }
        }
        if has_tg {
            match deliver_telegram_message(
                &self.http,
                cfg.telegram_bot_token.trim(),
                cfg.telegram_chat_id.trim(),
                &formatted,
            )
            .await
            {
                Ok(()) => delivered.push("Telegram"),
                Err(e) => errors.push(e),
            }
        }

        if !errors.is_empty() {
            return Err(errors.join("；"));
        }
        Ok(delivered)
    }

    fn record_alert_locally(
        &self,
        severity: AlertSeverity,
        category: impl Into<String>,
        title: impl Into<String>,
        message: impl Into<String>,
    ) -> SystemAlert {
        let alert = SystemAlert {
            id: Uuid::new_v4(),
            timestamp_ms: Utc::now().timestamp_millis(),
            severity,
            category: category.into(),
            title: title.into(),
            message: message.into(),
            acknowledged: false,
        };
        {
            let mut guard = self.recent.lock();
            if guard.len() >= MAX_RECENT_ALERTS {
                guard.pop_back();
            }
            guard.push_front(alert.clone());
        }
        let _ = self.db.insert_alert(&alert);
        alert
    }

    pub fn acknowledge_all(&self) {
        {
            let mut guard = self.recent.lock();
            for item in guard.iter_mut() {
                item.acknowledged = true;
            }
        }
        let _ = self.db.acknowledge_all_alerts();
    }

    pub fn unacknowledged_count(&self) -> usize {
        self.recent
            .lock()
            .iter()
            .filter(|a| !a.acknowledged)
            .count()
    }

    pub fn recent_alerts(&self) -> Vec<SystemAlert> {
        self.recent.lock().iter().cloned().collect()
    }

    fn dispatch_webhooks_async(&self, cfg: AlertsConfig, alert: SystemAlert) {
        let has_feishu = !cfg.feishu_webhook_url.trim().is_empty();
        let has_slack = !cfg.slack_webhook_url.trim().is_empty();
        let has_tg =
            !cfg.telegram_bot_token.trim().is_empty() && !cfg.telegram_chat_id.trim().is_empty();

        if !has_feishu && !has_slack && !has_tg {
            return;
        }

        let client = self.http.clone();
        let formatted = format_alert_message(&alert);

        tokio::spawn(async move {
            if has_feishu {
                if let Err(err) =
                    deliver_feishu_webhook(&client, cfg.feishu_webhook_url.trim(), &formatted).await
                {
                    warn!(channel = "feishu", error = %err, "告警消息推送失败");
                }
            }
            if has_slack {
                if let Err(err) =
                    deliver_slack_webhook(&client, cfg.slack_webhook_url.trim(), &formatted).await
                {
                    warn!(channel = "slack", error = %err, "告警消息推送失败");
                }
            }
            if has_tg {
                if let Err(err) = deliver_telegram_message(
                    &client,
                    cfg.telegram_bot_token.trim(),
                    cfg.telegram_chat_id.trim(),
                    &formatted,
                )
                .await
                {
                    warn!(channel = "telegram", error = %err, "告警消息推送失败");
                }
            }
        });
    }
}

fn format_alert_message(alert: &SystemAlert) -> String {
    format!(
        "[CEX-ARB {}] {} — {}",
        alert.severity.as_str().to_uppercase(),
        alert.title,
        alert.message
    )
}

/// 剥离 `reqwest::Error` 中嵌入的完整请求 URL 并遮蔽任何敏感令牌子串，杜绝 Telegram Bot Token 或 Webhook 密钥在日志/错误响应中裸奔。
pub fn sanitize_outbound_http_error(err: reqwest::Error, secret_token: Option<&str>) -> String {
    let stripped = err.without_url().to_string();
    sanitize_secret_substring(&stripped, secret_token)
}

/// 从任意告警或错误文本中抹除给定的敏感令牌子串。
pub fn sanitize_secret_substring(raw: &str, secret_token: Option<&str>) -> String {
    let Some(tok) = secret_token.map(str::trim).filter(|t| !t.is_empty()) else {
        return raw.to_string();
    };
    let mut cleaned = raw.replace(tok, "[REDACTED_TOKEN]");
    if let Some(stripped_bot) = tok.strip_prefix("bot") {
        if !stripped_bot.is_empty() {
            cleaned = cleaned.replace(stripped_bot, "[REDACTED_TOKEN]");
        }
    }
    cleaned
}

async fn deliver_feishu_webhook(client: &Client, url: &str, text: &str) -> Result<(), String> {
    crate::security::validate_webhook_url_resolved(url, "feishu")
        .await
        .map_err(|e| format!("飞书 Webhook 安全校验未通过: {}", e))?;
    let resp = client
        .post(url)
        .json(&json!({
            "msg_type": "text",
            "content": { "text": text }
        }))
        .send()
        .await
        .map_err(|e| format!("飞书请求网络错误: {}", sanitize_outbound_http_error(e, Some(url))))?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(format!("飞书返回 HTTP {}: {}", status.as_u16(), body));
    }
    if let Ok(val) = serde_json::from_str::<Value>(&body) {
        let code = val
            .get("code")
            .or_else(|| val.get("StatusCode"))
            .and_then(Value::as_i64)
            .unwrap_or(0);
        if code != 0 {
            let msg = val.get("msg").and_then(Value::as_str).unwrap_or(&body);
            return Err(format!(
                "飞书机器人拒收 (code={}): {}（请检查飞书群机器人自定义关键词或签名校验设置）",
                code, msg
            ));
        }
    }
    Ok(())
}

async fn deliver_slack_webhook(client: &Client, url: &str, text: &str) -> Result<(), String> {
    crate::security::validate_webhook_url_resolved(url, "slack")
        .await
        .map_err(|e| format!("Slack Webhook 安全校验未通过: {}", e))?;
    let resp = client
        .post(url)
        .json(&json!({ "text": text }))
        .send()
        .await
        .map_err(|e| format!("Slack 请求网络错误: {}", sanitize_outbound_http_error(e, Some(url))))?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(format!("Slack 返回 HTTP {}: {}", status.as_u16(), body));
    }
    Ok(())
}

async fn deliver_telegram_message(
    client: &Client,
    raw_token: &str,
    chat_id: &str,
    text: &str,
) -> Result<(), String> {
    let token = raw_token.strip_prefix("bot").unwrap_or(raw_token).trim();
    let tg_url = format!("https://api.telegram.org/bot{}/sendMessage", token);
    let resp = client
        .post(&tg_url)
        .json(&json!({
            "chat_id": chat_id,
            "text": text
        }))
        .send()
        .await
        .map_err(|e| {
            format!(
                "Telegram 请求网络错误: {}",
                sanitize_outbound_http_error(e, Some(token))
            )
        })?;

    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    let val = serde_json::from_str::<Value>(&body).unwrap_or_default();
    if !status.is_success() || val.get("ok").and_then(Value::as_bool) == Some(false) {
        let desc = val
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or(&body);
        let safe_desc = sanitize_secret_substring(desc, Some(token));
        if safe_desc.contains("chat not found") {
            return Err(
                "Telegram 发送失败 (chat not found)：请先在 Telegram 中搜索打开你的机器人点击「Start / 开始」发送一条 /start 激活私聊（若是发群组，请先将机器人拉入群并填写 -100 开头的群 Chat ID）"
                    .to_string(),
            );
        }
        return Err(format!(
            "Telegram 发送失败 (HTTP {}): {}",
            status.as_u16(),
            safe_desc
        ));
    }
    Ok(())
}
