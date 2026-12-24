//! 集群内部 v2 HKDF 角色隔离（`Worker` / `Desk` / `Reconciler`）零明文密钥签名核验守卫。

use super::*;

/// 旧版已废弃的集群明文令牌请求头常量（仅用于检测并拒绝违规携带明文密钥的请求）。
pub const CLUSTER_TOKEN_HEADER: &str = crate::types::LEGACY_CLUSTER_TOKEN_HEADER;
pub const CLUSTER_TIMESTAMP_HEADER: &str = crate::types::CLUSTER_TIMESTAMP_HEADER;
pub const CLUSTER_SIGNATURE_HEADER: &str = crate::types::CLUSTER_SIGNATURE_HEADER;
pub(super) const DEFAULT_DEV_CLUSTER_SECRET: &str = "arb-cluster-hmac-v3-default";

impl ClusterFleetCoordinator {
    pub fn cluster_secret(&self) -> &str {
        &self.cluster_secret
    }

    /// 检测当前集群密钥是否仍处于本地开发默认回退值或长度不足。
    pub fn is_using_default_cluster_secret(&self) -> bool {
        self.cluster_secret == DEFAULT_DEV_CLUSTER_SECRET || self.cluster_secret.trim().len() < 16
    }

    /// 生产实盘门禁：强制要求配置至少 16 字符的非默认 `ARB_CLUSTER_SECRET`。
    pub fn ensure_production_ready(&self) -> anyhow::Result<()> {
        if self.is_using_default_cluster_secret() {
            anyhow::bail!(
                "Security Gate: ARB_CLUSTER_SECRET must be explicitly configured (>= 16 chars, non-default) when running in Live mode"
            );
        }
        Ok(())
    }

    /// 为指定对账守护进程身份（`ClusterPrincipalRole::Reconciler` + `reconciler_id`）执行节点绑定 AES-256-GCM 凭据信封加密（严格故障闭合：加密失败返回 `Err`，绝不回退明文）。
    pub fn seal_secret_for_reconciler_checked(
        &self,
        reconciler_id: &str,
        plaintext: &str,
    ) -> anyhow::Result<String> {
        if plaintext.trim().is_empty() {
            return Ok(String::new());
        }
        if reconciler_id.trim().is_empty() || self.cluster_secret.trim().is_empty() {
            anyhow::bail!("Fail-closed: empty reconciler_id or cluster_secret during v2 credential sealing");
        }
        crate::types::seal_cluster_secret_v2(
            &self.cluster_secret,
            ClusterPrincipalRole::Reconciler,
            reconciler_id,
            plaintext,
        )
        .map_err(|err| anyhow::anyhow!("Fail-closed: reconciler secret seal v2 failed: {err}"))
    }

    /// 为对账守护进程封装敏感字段；失败时记录错误并返回空串，绝不回退明文。
    pub fn seal_secret_for_reconciler(&self, reconciler_id: &str, plaintext: &str) -> String {
        match self.seal_secret_for_reconciler_checked(reconciler_id, plaintext) {
            Ok(sealed) => sealed,
            Err(err) => {
                tracing::error!(
                    reconciler_id = %reconciler_id,
                    error = %err,
                    "Fail-closed: refused to emit unsealed reconciler secret"
                );
                String::new()
            }
        }
    }

    /// 在下发 `WorkerCommandSyncResponse` 前，对全部私钥与口令字段按目标工作节点身份（`Worker` + `node_id`）执行 AES-256-GCM 密文封装；
    /// 任一字段加密失败时严格故障闭合（Fail-Closed）：立即清空 `runtime_config` 与敏感凭据并记录严重错误，绝不下发半字节明文私钥。
    pub fn seal_sync_response_for_worker(
        &self,
        node_id: &str,
        mut sync: WorkerCommandSyncResponse,
    ) -> WorkerCommandSyncResponse {
        let Some(ref mut rt) = sync.runtime_config else {
            return sync;
        };
        let mut seal_failed = node_id.trim().is_empty() || self.cluster_secret.trim().is_empty();
        if let Err(err) = rt.enforce_worker_trading_only_keys() {
            tracing::error!(
                node_id = %node_id,
                error = %err,
                "Fail-closed: blocked non-TradingOnlyAgent or Hyperliquid L1 master wallet key from worker sealing"
            );
            seal_failed = true;
        }
        let mut seal_opt = |opt: &mut Option<String>| {
            if let Some(ref raw) = *opt {
                if !raw.trim().is_empty() && !raw.starts_with("cseal:v2:") {
                    match crate::types::seal_cluster_secret_v2(
                        &self.cluster_secret,
                        ClusterPrincipalRole::Worker,
                        node_id,
                        raw,
                    ) {
                        Ok(sealed) => *opt = Some(sealed),
                        Err(_) => {
                            *opt = None;
                            seal_failed = true;
                        }
                    }
                }
            }
        };
        seal_opt(&mut rt.binance_secret);
        seal_opt(&mut rt.okx_secret);
        seal_opt(&mut rt.okx_passphrase);
        seal_opt(&mut rt.bybit_secret);
        seal_opt(&mut rt.astralx_secret);
        seal_opt(&mut rt.hotcoin_secret);
        seal_opt(&mut rt.hyperliquid_secret);

        for cred in rt.account_credentials.values_mut() {
            if !cred.api_secret.trim().is_empty() && !cred.api_secret.starts_with("cseal:v2:") {
                match crate::types::seal_cluster_secret_v2(
                    &self.cluster_secret,
                    ClusterPrincipalRole::Worker,
                    node_id,
                    &cred.api_secret,
                ) {
                    Ok(sealed) => cred.api_secret = sealed,
                    Err(_) => {
                        cred.api_secret.clear();
                        seal_failed = true;
                    }
                }
            }
            if !cred.passphrase.trim().is_empty() && !cred.passphrase.starts_with("cseal:v2:") {
                match crate::types::seal_cluster_secret_v2(
                    &self.cluster_secret,
                    ClusterPrincipalRole::Worker,
                    node_id,
                    &cred.passphrase,
                ) {
                    Ok(sealed) => cred.passphrase = sealed,
                    Err(_) => {
                        cred.passphrase.clear();
                        seal_failed = true;
                    }
                }
            }
        }
        if seal_failed {
            tracing::error!(
                node_id = %node_id,
                "Fail-closed: failed to seal worker credentials with v2 HKDF-AES256GCM; stripping runtime_config to prevent cleartext transmission"
            );
            sync.runtime_config = None;
            sync.assigned_leases.clear();
        }
        sync
    }

    /// 校验集群内部 v2 零明文密钥请求签名（强制核对 HKDF 角色隔离派生子密钥、请求体 SHA-256、30 秒时间窗与 CSPRNG Nonce 防重放，严禁携带明文密钥头）。
    pub fn verify_v2_rpc(
        &self,
        expected_role: ClusterPrincipalRole,
        headers: ClusterInboundHeaderView<'_>,
        method: &str,
        path: &str,
        actual_body: Option<&[u8]>,
    ) -> Result<String, &'static str> {
        let now_ms = Utc::now().timestamp_millis();
        let mut tracker = self.nonce_tracker.lock();
        crate::types::verify_cluster_request_v2(
            &self.cluster_secret,
            expected_role,
            headers,
            method,
            path,
            actual_body,
            now_ms,
            Some(&mut *tracker),
        )
    }

}
