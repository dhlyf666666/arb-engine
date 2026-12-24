//! 永续合约双向杠杆与单币上限只读解析值模型（控制面已物理剥离直写 6 所的杠杆修改网络客户端，
//! 实际交易所杠杆读取与对齐唯一归口持有有效 `lease_epoch` 租约的 `arb-worker` 执行节点）。

#[cfg(test)]
use anyhow::{bail, ensure, Context, Result};
use rust_decimal::Decimal;
#[cfg(test)]
use serde_json::Value;

#[cfg(test)]
use super::live::parse_json_decimal;
#[cfg(test)]
use crate::types::ExchangeId;

/// 一次读取的多空方向杠杆、可选币对上限、在途持仓标记及保证金模式值快照。
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Leverage {
    pub long: Decimal,
    pub short: Decimal,
    pub max_leverage: Option<Decimal>,
    pub has_open_position: bool,
    #[cfg_attr(not(test), allow(dead_code))]
    cross: Option<bool>,
}

#[cfg(test)]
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
        ensure!(
            long >= Decimal::ONE && short >= Decimal::ONE,
            "交易所未返回有效的双向杠杆"
        );
        Ok(Self {
            long,
            short,
            max_leverage: max_leverage.filter(|m| *m >= Decimal::ONE),
            has_open_position,
            cross,
        })
    }

    /// 判断两个方向是否都已达到目标。
    #[cfg(test)]
    pub(crate) fn aligned(self, target: Decimal) -> bool {
        self.long == target && self.short == target
    }

    /// 解析指定合约配置，禁止从其他币对、阶梯上限或持仓保证金推测倍数。
    #[cfg(test)]
    fn parse(exchange: ExchangeId, code: &str, body: &Value) -> Result<Self> {
        let (value, cross) = match exchange {
            ExchangeId::Binance => {
                let row = body
                    .as_array()
                    .and_then(|rows| rows.iter().find(|r| r["symbol"] == code))
                    .context("未找到币对配置")?;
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
                let row = rows
                    .iter()
                    .find(|r| r["instId"] == code && r["mgnMode"] == "cross")
                    .context("缺少全仓配置")?;
                (parse_json_decimal(row.get("lever")), Some(true))
            }
            ExchangeId::Bybit => return Self::bybit(code, &body["result"]["list"]),
            ExchangeId::Hotcoin => {
                let data = body.get("data").unwrap_or(body);
                ensure!(data["contractCode"] == code, "返回的合约不匹配");
                let mode = data["type"]
                    .as_u64()
                    .filter(|v| *v <= 1)
                    .context("缺少保证金模式")?;
                let long = parse_json_decimal(data["longPositionConfigDetails"].get("lever"));
                let short = parse_json_decimal(data["shortPositionConfigDetails"].get("lever"));
                return Self::checked(long, short, Some(mode == 0));
            }
            ExchangeId::Astralx => bail!("缺少可核验的合约杠杆接口"),
        };
        Self::checked(value, value, cross)
    }

    /// 按持仓索引区分单向和双向模式，双向模式必须读到两侧配置。
    #[cfg(test)]
    fn bybit(code: &str, list: &Value) -> Result<Self> {
        let mut long = Decimal::ZERO;
        let mut short = Decimal::ZERO;
        let mut has_pos = false;
        for row in list
            .as_array()
            .context("缺少持仓配置")?
            .iter()
            .filter(|row| row["symbol"] == code)
        {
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

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use serde_json::json;

    /// 模式和币对必须精确匹配，空配置和缺失方向不能默认为一倍。
    #[test]
    fn rejects_missing_or_unrelated_values() {
        let bn = json!([{"symbol":"ETCUSDT","leverage":3}]);
        assert!(Leverage::parse(ExchangeId::Binance, "ATOMUSDT", &bn).is_err());
        let hl = json!({"coin":"ATOM","leverage":{"type":"unknown","value":5}});
        assert!(Leverage::parse(ExchangeId::Hyperliquid, "ATOM", &hl).is_err());
        let bybit =
            json!({"result":{"list":[{"symbol":"ATOMUSDT","positionIdx":1,"leverage":"5"}]}});
        assert!(Leverage::parse(ExchangeId::Bybit, "ATOMUSDT", &bybit).is_err());
        assert!(Leverage::parse(ExchangeId::Astralx, "ATOMUSDT_PERP", &json!({})).is_err());
    }

    /// 各交易所只读取对应合约的有效配置，保留不同方向的杠杆差异。
    #[test]
    fn reads_side_specific_leverage() {
        let okx = json!({"data":[{"instId":"ATOM-USDT-SWAP","mgnMode":"cross","lever":"5"}]});
        assert!(Leverage::parse(ExchangeId::Okx, "ATOM-USDT-SWAP", &okx)
            .unwrap()
            .aligned(dec!(5)));
        let bybit = json!({"result":{"list":[
            {"symbol":"ATOMUSDT","positionIdx":1,"leverage":"5"},
            {"symbol":"ATOMUSDT","positionIdx":2,"leverage":"2.5"}
        ]}});
        let both = Leverage::parse(ExchangeId::Bybit, "ATOMUSDT", &bybit).unwrap();
        assert_eq!((both.long, both.short), (dec!(5), dec!(2.5)));
        let hot = json!({"data":{"contractCode":"atomusdt","type":1,
            "longPositionConfigDetails":{"lever":"10"},"shortPositionConfigDetails":{"lever":"2"}}});
        let checked = Leverage::parse(ExchangeId::Hotcoin, "atomusdt", &hot).unwrap();
        assert_eq!(
            (checked.long, checked.short, checked.cross),
            (dec!(10), dec!(2), Some(false))
        );
    }
}
