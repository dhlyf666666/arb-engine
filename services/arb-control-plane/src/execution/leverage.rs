//! 实盘永续合约杠杆配置。读取币对配置，保留交易所当前保证金模式，只提交降杠杆请求。

use std::collections::BTreeMap;
use anyhow::{bail, ensure, Context, Result};
use chrono::{SecondsFormat, Utc};
use reqwest::{Client, RequestBuilder};
use rust_decimal::Decimal;
use serde_json::{json, Value};

use super::exchange_ledger::{binance_get_json, bybit_get_json, okx_get_json, post_hl_info, LEDGER_RECV_WINDOW_MS};
use super::hyperliquid_signer::{normalize_eth_address, HyperliquidEip712Signer};
use super::live::{
    hotcoin_percent_encode, next_hyperliquid_nonce_ms, parse_json_decimal,
    resolve_hyperliquid_asset_meta, resolve_hyperliquid_perp_max_leverage, sign_binance_query,
    sign_bybit_v5_request, sign_hotcoin_v2, sign_okx_request,
    verify_hyperliquid_agent_authorization_cached, WalletBalanceQuery,
};
use crate::types::{split_symbol, to_exchange_symbol, ExchangeId, InstrumentType};

const BINANCE_CONFIG: &str = "/fapi/v1/symbolConfig";
const BINANCE_LEVERAGE: &str = "/fapi/v1/leverage";
const BYBIT_LEVERAGE: &str = "/v5/position/set-leverage";
const OKX_LEVERAGE: &str = "/api/v5/account/set-leverage";
/// 后台多币对杠杆巡检复用同一 Hyperliquid 账户 `extraAgents` 链上授权核验结果的内存有效期（毫秒）。
const HL_AGENT_AUTH_CACHE_TTL_MS: i64 = 180_000;

/// 将网络或交易所接口错误脱敏归类为固定诊断语义，严禁向外拼接任何签名串、请求 URL 或原始回包。
fn classify_safe_leverage_error(err: &anyhow::Error) -> &'static str {
    if let Some(req_err) = err.downcast_ref::<reqwest::Error>() {
        if req_err.is_timeout() {
            return "请求超时";
        }
        if req_err.is_connect() {
            return "网络连接失败";
        }
        if let Some(st) = req_err.status() {
            return match st.as_u16() {
                429 => "HTTP 429 接口限频",
                401 | 403 => "HTTP 鉴权或访问受限",
                500..=599 => "交易所网关 5xx 异常",
                _ => "HTTP 状态异常",
            };
        }
    }
    let msg = format!("{err:#}");
    let lower = msg.to_ascii_lowercase();
    if msg.contains("429") || lower.contains("rate limit") || lower.contains("too many") {
        "HTTP 429 接口限频"
    } else if lower.contains("timed out") || lower.contains("timeout") || msg.contains("超时") {
        "请求超时"
    } else if msg.contains("未在主钱包") {
        "API 子钱包未在主钱包链上授权"
    } else if msg.contains("授权已过期") {
        "API 子钱包链上授权已过期"
    } else if msg.contains("not found in L1 universe") {
        "合约未在 Hyperliquid 列表中"
    } else {
        "接口请求异常"
    }
}

fn is_definite_agent_auth_rejection(err: &anyhow::Error) -> bool {
    let msg = format!("{err:#}");
    msg.contains("未在主钱包") || msg.contains("授权已过期")
}

/// 一次读取的多空方向杠杆、可选币对上限、在途持仓标记及需要随更新原样回传的保证金模式。
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Leverage {
    pub long: Decimal,
    pub short: Decimal,
    pub max_leverage: Option<Decimal>,
    pub has_open_position: bool,
    cross: Option<bool>,
}

impl Leverage {
    /// 验证单档或分方向配置，拒绝缺失、无效或低于一倍的返回值。
    pub(crate) fn checked(long: Decimal, short: Decimal, cross: Option<bool>) -> Result<Self> {
        Self::checked_full(long, short, cross, None, false)
    }

    /// 构造带可选交易所单币最高杠杆与在途持仓标记的读取快照。
    pub(crate) fn checked_full(
        long: Decimal,
        short: Decimal,
        cross: Option<bool>,
        max_leverage: Option<Decimal>,
        has_open_position: bool,
    ) -> Result<Self> {
        ensure!(long >= Decimal::ONE && short >= Decimal::ONE, "交易所未返回有效的双向杠杆");
        Ok(Self {
            long,
            short,
            max_leverage: max_leverage.filter(|m| *m >= Decimal::ONE),
            has_open_position,
            cross,
        })
    }

    /// 判断两个方向是否都已达到目标。
    pub fn aligned(self, target: Decimal) -> bool {
        self.long == target && self.short == target
    }

    /// 比较账户级可变杠杆与持仓/保证金模式状态是否一致（忽略静态合约元数据 `max_leverage`，防止补充上限后重读误判为并发变更）。
    pub fn same_position_config(self, other: Self) -> bool {
        self.long == other.long
            && self.short == other.short
            && self.has_open_position == other.has_open_position
            && self.cross == other.cross
    }

    /// 解析指定合约配置，禁止从其他币对、阶梯上限或持仓保证金推测倍数。
    fn parse(exchange: ExchangeId, code: &str, body: &Value) -> Result<Self> {
        let (value, cross) = match exchange {
            ExchangeId::Binance => {
                let row = body.as_array().and_then(|rows| rows.iter().find(|r| r["symbol"] == code)).context("未找到币对配置")?;
                (parse_json_decimal(row.get("leverage")), None)
            }
            ExchangeId::Hyperliquid => {
                ensure!(body["coin"] == code, "返回的合约不匹配");
                let mode = match body["leverage"]["type"].as_str() {
                    Some("cross") => true,
                    Some("isolated") => false,
                    _ => bail!("无法确认保证金模式"),
                };
                let max_lev = body
                    .get("maxLeverage")
                    .map(|v| parse_json_decimal(Some(v)))
                    .filter(|v| *v >= Decimal::ONE);
                let szi = parse_json_decimal(body.get("szi"));
                return Self::checked_full(
                    parse_json_decimal(body["leverage"].get("value")),
                    parse_json_decimal(body["leverage"].get("value")),
                    Some(mode),
                    max_lev,
                    !szi.is_zero(),
                );
            }
            ExchangeId::Okx => {
                let rows = body["data"].as_array().context("缺少合约配置")?;
                let row = rows.iter().find(|r| r["instId"] == code && r["mgnMode"] == "cross").context("缺少全仓配置")?;
                (parse_json_decimal(row.get("lever")), Some(true))
            }
            ExchangeId::Bybit => return Self::bybit(code, &body["result"]["list"]),
            ExchangeId::Hotcoin => {
                let data = body.get("data").unwrap_or(body);
                ensure!(data["contractCode"] == code, "返回的合约不匹配");
                let mode = data["type"].as_u64().filter(|v| *v <= 1).context("缺少保证金模式")?;
                let long = parse_json_decimal(data["longPositionConfigDetails"].get("lever"));
                let short = parse_json_decimal(data["shortPositionConfigDetails"].get("lever"));
                return Self::checked(long, short, Some(mode == 0));
            }
            ExchangeId::Astralx => bail!("缺少可核验的合约杠杆接口"),
        };
        Self::checked(value, value, cross)
    }

    /// 按持仓索引区分单向和双向模式，双向模式必须读到两侧配置。
    fn bybit(code: &str, list: &Value) -> Result<Self> {
        let mut long = Decimal::ZERO;
        let mut short = Decimal::ZERO;
        let mut has_pos = false;
        for row in list.as_array().context("缺少持仓配置")?.iter().filter(|row| row["symbol"] == code) {
            let value = parse_json_decimal(row.get("leverage"));
            let sz = parse_json_decimal(row.get("size"));
            if !sz.is_zero() {
                has_pos = true;
            }
            match row["positionIdx"].as_u64() {
                Some(0) => return Self::checked_full(value, value, None, None, has_pos),
                Some(1) => long = value,
                Some(2) => short = value,
                _ => bail!("未知持仓方向"),
            }
        }
        Self::checked_full(long, short, None, None, has_pos)
    }
}

/// 绑定一个交易账户和一个合约的签名请求上下文。仅在当次核对期间借用明文凭据。
pub(crate) struct PerpConfig<'a> {
    pub client: &'a Client,
    pub wallet: WalletBalanceQuery<'a>,
    pub base: &'a str,
    pub symbol: &'a str,
}

impl PerpConfig<'_> {
    /// 查询实际币对配置，未开仓时同样要求可验证。仅返回不含签名和原始回包的错误。
    pub async fn read(&self) -> Result<Leverage> {
        let (coin, quote) = split_symbol(self.symbol).context("无效币对")?;
        let valid = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric());
        ensure!(valid(coin) && valid(quote), "无效币对");
        let ex = self.wallet.exchange;
        let code = to_exchange_symbol(ex, self.symbol, InstrumentType::Perp);
        let body = self
            .fetch(&code)
            .await
            .map_err(|e| anyhow::anyhow!("查询杠杆失败 ({})", classify_safe_leverage_error(&e)))?;
        Leverage::parse(ex, &code, &body)
    }

    /// 当 `activeAssetData` 未携带单币最高杠杆字段时，从 Hyperliquid `meta.universe` 补充读取币对最高杠杆上限。
    pub async fn enrich_max_leverage(&self, reading: &mut Leverage) {
        if self.wallet.exchange != ExchangeId::Hyperliquid || reading.max_leverage.is_some() {
            return;
        }
        if let Ok(Some(max_lev)) = resolve_hyperliquid_perp_max_leverage(
            self.client,
            self.base,
            !self.wallet.is_testnet,
            self.symbol,
        )
        .await
        {
            reading.max_leverage = Some(max_lev);
        }
    }

    /// 使用交易所币对配置接口获取多空档位，保留空仓币对。
    async fn fetch(&self, code: &str) -> Result<Value> {
        let q = &self.wallet;
        match q.exchange {
            ExchangeId::Binance => binance_get_json(self.client, self.base, BINANCE_CONFIG, &format!("symbol={code}"), q).await,
            ExchangeId::Hyperliquid => {
                let user = normalize_eth_address(q.api_key)?;
                let body = json!({"type":"activeAssetData", "user":user, "coin":code});
                let reply = post_hl_info(self.client, &format!("{}/info", self.base), body).await?;
                ensure!(reply["user"].as_str().is_some_and(|addr| addr.eq_ignore_ascii_case(&user)), "返回账户不匹配");
                Ok(reply)
            }
            ExchangeId::Okx => {
                let path = format!("/api/v5/account/leverage-info?instId={code}&mgnMode=cross");
                okx_get_json(self.client, &path, q).await
            }
            ExchangeId::Bybit => {
                let params = format!("category=linear&symbol={code}");
                bybit_get_json(self.client, self.base, "/v5/position/list", &params, q).await
            }
            ExchangeId::Hotcoin => self.hotcoin(code, None).await,
            ExchangeId::Astralx => bail!("仅有随单杠杆参数，缺少独立查询接口"),
        }
    }

    /// 写入前重读配置，仅在空仓且无活跃挂单时将合约杠杆双向对齐（可升可降）至策略目标值。
    pub async fn align(
        &self,
        observed: Leverage,
        target: Decimal,
        flat_and_active: impl Fn() -> bool,
    ) -> Result<()> {
        ensure!(
            target >= Decimal::ONE && target <= Decimal::from(20u32),
            "目标杠杆超出 1x~20x 允许范围"
        );
        if observed.aligned(target) {
            return Ok(());
        }
        ensure!(
            !observed.has_open_position,
            "交易所该币对存在在途持仓，禁止中途修改杠杆"
        );
        if self.wallet.exchange == ExchangeId::Hyperliquid {
            self.verify_signer().await.map_err(|e| {
                let reason = classify_safe_leverage_error(&e);
                if is_definite_agent_auth_rejection(&e) {
                    anyhow::anyhow!("无法确认主钱包与签名钱包的授权关系 ({reason})")
                } else {
                    anyhow::anyhow!("核验签名钱包与合约元数据时接口异常 ({reason})")
                }
            })?;
        }
        let refreshed = self.read().await?;
        ensure!(
            refreshed.same_position_config(observed),
            "配置已变化，等待重新核对"
        );
        ensure!(
            !refreshed.has_open_position && flat_and_active(),
            "策略已暂停、范围已变更或存在在途持仓/挂单"
        );
        let code = to_exchange_symbol(self.wallet.exchange, self.symbol, InstrumentType::Perp);
        self.update(&code, observed, target)
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "调整杠杆失败 ({})，请检查币对上限、可用保证金及交易权限",
                    classify_safe_leverage_error(&e)
                )
            })
    }

    /// 确认签名钱包确实操作被查询的主账户（按账户维度缓存链上 `extraAgents` 结果），同时预取合约编号。
    async fn verify_signer(&self) -> Result<()> {
        let signer = HyperliquidEip712Signer::from_private_key_hex(self.wallet.api_secret)?;
        let user = normalize_eth_address(self.wallet.api_key)?;
        let info = format!("{}/info", self.base);
        verify_hyperliquid_agent_authorization_cached(
            self.client,
            &info,
            &user,
            signer.address_hex(),
            HL_AGENT_AUTH_CACHE_TTL_MS,
        )
        .await?;
        resolve_hyperliquid_asset_meta(
            self.client,
            self.base,
            !self.wallet.is_testnet,
            InstrumentType::Perp,
            self.symbol,
        )
        .await?;
        Ok(())
    }

    /// 发送签名请求并校验业务状态，回读确认由整组账户统一执行。
    async fn update(&self, code: &str, observed: Leverage, target: Decimal) -> Result<()> {
        let q = &self.wallet;
        let ts = Utc::now().timestamp_millis() + q.clock_offset_ms;
        let lever = target.normalize().to_string();
        match q.exchange {
            ExchangeId::Binance => {
                let params = format!("symbol={code}&leverage={lever}&recvWindow={LEDGER_RECV_WINDOW_MS}&timestamp={ts}");
                let signature = sign_binance_query(q.api_secret, &params);
                let url = format!("{}{BINANCE_LEVERAGE}?{params}&signature={signature}", self.base);
                let reply = Self::send(self.client.post(url).header("X-MBX-APIKEY", q.api_key)).await?;
                ensure!(reply["symbol"] == code && parse_json_decimal(reply.get("leverage")) == target, "杠杆更新被拒绝");
            }
            ExchangeId::Hyperliquid => {
                let cross = observed.cross.context("缺少保证金模式")?;
                self.update_hyperliquid(cross, lever.parse()?).await?;
            }
            ExchangeId::Okx => self.update_okx(code, &lever, ts).await?,
            ExchangeId::Bybit => self.update_bybit(code, &lever, ts).await?,
            ExchangeId::Hotcoin => self.update_hotcoin(code, observed, target).await?,
            ExchangeId::Astralx => bail!("无独立调杠杆接口"),
        }
        Ok(())
    }

    /// 仅接受成功状态的 JSON 响应。
    async fn send(request: RequestBuilder) -> Result<Value> {
        let response = request.send().await?.error_for_status()?;
        Ok(response.json().await?)
    }

    /// 按原保证金模式对永续合约资产编号签名（复用按签名钱包单调递增的 L1 Nonce 发生器），保持账户全仓或逐仓设置。
    async fn update_hyperliquid(&self, cross: bool, leverage: u32) -> Result<()> {
        let mainnet = !self.wallet.is_testnet;
        let (asset, _) = resolve_hyperliquid_asset_meta(self.client, self.base, mainnet, InstrumentType::Perp, self.symbol).await?;
        let signer = HyperliquidEip712Signer::from_private_key_hex(self.wallet.api_secret)?;
        let nonce = next_hyperliquid_nonce_ms(signer.address_hex(), self.wallet.clock_offset_ms);
        let action = signer.sign_leverage_action(asset, cross, leverage, nonce, mainnet)?;
        let reply = Self::send(self.client.post(format!("{}/exchange", self.base)).json(&action)).await?;
        ensure!(reply["status"] == "ok", "杠杆更新被拒绝");
        Ok(())
    }

    /// 调整 OKX 永续合约下单使用的全仓档位。
    async fn update_okx(&self, code: &str, lever: &str, ts: i64) -> Result<()> {
        let q = &self.wallet;
        let iso = chrono::DateTime::from_timestamp_millis(ts).context("无效时间戳")?.to_rfc3339_opts(SecondsFormat::Millis, true);
        let body = json!({"instId":code, "mgnMode":"cross", "lever":lever}).to_string();
        let signature = sign_okx_request(q.api_secret, &iso, "POST", OKX_LEVERAGE, &body);
        let req = self.client.post(format!("{}{OKX_LEVERAGE}", self.base))
            .header("OK-ACCESS-KEY", q.api_key)
            .header("OK-ACCESS-TIMESTAMP", iso)
            .header("OK-ACCESS-PASSPHRASE", q.passphrase)
            .header("OK-ACCESS-SIGN", signature)
            .header("Content-Type", "application/json")
            .body(body);
        ensure!(Self::send(req).await?["code"] == "0", "杠杆更新被拒绝");
        Ok(())
    }

    /// 同时下调 Bybit 线性合约的多空杠杆。
    async fn update_bybit(&self, code: &str, lever: &str, ts: i64) -> Result<()> {
        let q = &self.wallet;
        let body = json!({"category":"linear", "symbol":code, "buyLeverage":lever, "sellLeverage":lever}).to_string();
        let signature = sign_bybit_v5_request(q.api_secret, ts, q.api_key, LEDGER_RECV_WINDOW_MS, &body);
        let req = self.client.post(format!("{}{BYBIT_LEVERAGE}", self.base))
            .header("X-BAPI-API-KEY", q.api_key)
            .header("X-BAPI-SIGN", signature)
            .header("X-BAPI-TIMESTAMP", ts)
            .header("X-BAPI-RECV-WINDOW", LEDGER_RECV_WINDOW_MS)
            .header("Content-Type", "application/json")
            .body(body);
        ensure!(Self::send(req).await?["retCode"] == 0, "杠杆更新被拒绝");
        Ok(())
    }

    /// 按方向设置 Hotcoin 杠杆，跳过已对齐方向。
    async fn update_hotcoin(&self, code: &str, observed: Leverage, target: Decimal) -> Result<()> {
        let mode = u8::from(!observed.cross.context("缺少保证金模式")?);
        for (side, current) in [("long", observed.long), ("short", observed.short)] {
            if current != target {
                if side == "short" && observed.long != target {
                    let refreshed = self.read().await?;
                    ensure!(refreshed.cross == observed.cross, "空头保证金模式已变化");
                    if refreshed.short == target {
                        continue;
                    }
                }
                let body = json!({"type":mode, "side":side, "lever":target.normalize().to_string().parse::<u32>()?});
                self.hotcoin(code, Some(body)).await?;
            }
        }
        Ok(())
    }

    /// 按 Hotcoin 合约路径签名查询或更新请求，校验接口业务状态。
    async fn hotcoin(&self, code: &str, update: Option<Value>) -> Result<Value> {
        let q = &self.wallet;
        let (method, action) = if update.is_some() { ("POST", "lever") } else { ("GET", "configs") };
        let path = format!("/api/v1/perpetual/position/{code}/{action}");
        let time = Utc::now() + chrono::Duration::milliseconds(q.clock_offset_ms);
        let params = BTreeMap::from([
            ("AccessKeyId".into(), q.api_key.to_owned()),
            ("SignatureMethod".into(), "HmacSHA256".into()),
            ("SignatureVersion".into(), "2".into()),
            ("Timestamp".into(), time.to_rfc3339_opts(SecondsFormat::Millis, true)),
        ]);
        let host = url::Url::parse(self.base)?;
        let (query, sig) = sign_hotcoin_v2(method, host.host_str().context("缺少域名")?, &path, &params, q.api_secret);
        let url = format!("{}{path}?{query}&Signature={}", self.base, hotcoin_percent_encode(&sig));
        let req = match update {
            Some(body) => self.client.post(url).json(&body),
            None => self.client.get(url),
        };
        let reply = Self::send(req).await?;
        if let Some(status) = reply.get("code") {
            ensure!(status == 200, "杠杆请求被拒绝");
        }
        Ok(reply)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// 模式和币对必须精确匹配，空配置和缺失方向不能默认为一倍。
    #[test]
    fn rejects_missing_or_unrelated_values() {
        let bn = json!([{"symbol":"ETCUSDT","leverage":3}]);
        assert!(Leverage::parse(ExchangeId::Binance, "ATOMUSDT", &bn).is_err());
        let hl = json!({"coin":"ATOM","leverage":{"type":"unknown","value":5}});
        assert!(Leverage::parse(ExchangeId::Hyperliquid, "ATOM", &hl).is_err());
        let bybit = json!({"result":{"list":[{"symbol":"ATOMUSDT","positionIdx":1,"leverage":"5"}]}});
        assert!(Leverage::parse(ExchangeId::Bybit, "ATOMUSDT", &bybit).is_err());
        assert!(Leverage::parse(ExchangeId::Astralx, "ATOMUSDT_PERP", &json!({})).is_err());
    }

    /// 各交易所只读取对应合约的有效配置，保留不同方向的杠杆差异。
    #[test]
    fn reads_side_specific_leverage() {
        let okx = json!({"data":[{"instId":"ATOM-USDT-SWAP","mgnMode":"cross","lever":"5"}]});
        assert!(Leverage::parse(ExchangeId::Okx, "ATOM-USDT-SWAP", &okx).unwrap().aligned(dec!(5)));
        let bybit = json!({"result":{"list":[
            {"symbol":"ATOMUSDT","positionIdx":1,"leverage":"5"},
            {"symbol":"ATOMUSDT","positionIdx":2,"leverage":"2.5"}
        ]}});
        let both = Leverage::parse(ExchangeId::Bybit, "ATOMUSDT", &bybit).unwrap();
        assert_eq!((both.long, both.short), (dec!(5), dec!(2.5)));
        let hot = json!({"data":{"contractCode":"atomusdt","type":1,
            "longPositionConfigDetails":{"lever":"10"},"shortPositionConfigDetails":{"lever":"2"}}});
        let checked = Leverage::parse(ExchangeId::Hotcoin, "atomusdt", &hot).unwrap();
        assert_eq!((checked.long, checked.short, checked.cross), (dec!(10), dec!(2), Some(false)));
    }
}
