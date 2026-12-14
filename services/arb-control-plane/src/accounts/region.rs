//! 交易所撮合核心机房拓扑与边缘节点（IATA PoP / 云可用区）时区自动识别器。

use super::*;

/// 返回各交易所撮合引擎核心机房所在的标准云区域代码、IANA 时区与 UTC 偏移量。
pub fn default_exchange_region_profile(
    exchange: ExchangeId,
) -> (&'static str, &'static str, &'static str) {
    match exchange {
        ExchangeId::Binance => ("ap-northeast-1", "Asia/Tokyo", "UTC+9"),
        ExchangeId::Okx => ("ap-east-1", "Asia/Hong_Kong", "UTC+8"),
        ExchangeId::Bybit => ("ap-southeast-1", "Asia/Singapore", "UTC+8"),
        ExchangeId::Astralx => ("ap-east-1", "Asia/Hong_Kong", "UTC+8"),
        ExchangeId::Hotcoin => ("ap-southeast-1", "Asia/Singapore", "UTC+8"),
        ExchangeId::Hyperliquid => ("ap-northeast-1", "Asia/Tokyo", "UTC+9"),
    }
}

/// 将云厂商标准区域代码映射为 `(云区域代码, IANA 时区, UTC 偏移)`。
pub fn region_timezone_from_cloud_region(
    region: &str,
) -> Option<(&'static str, &'static str, &'static str)> {
    match region.trim().to_lowercase().as_str() {
        "ap-northeast-1" | "ap-northeast-3" => Some(("ap-northeast-1", "Asia/Tokyo", "UTC+9")),
        "ap-northeast-2" => Some(("ap-northeast-2", "Asia/Seoul", "UTC+9")),
        "ap-east-1" => Some(("ap-east-1", "Asia/Hong_Kong", "UTC+8")),
        "ap-east-2" => Some(("ap-east-2", "Asia/Taipei", "UTC+8")),
        "ap-southeast-1" => Some(("ap-southeast-1", "Asia/Singapore", "UTC+8")),
        "eu-central-1" => Some(("eu-central-1", "Europe/Berlin", "UTC+1")),
        "eu-west-1" | "eu-west-2" => Some(("eu-west-2", "Europe/London", "UTC+0")),
        "us-east-1" | "us-east-2" => Some(("us-east-1", "America/New_York", "UTC-5")),
        "us-west-1" | "us-west-2" => Some(("us-west-1", "America/Los_Angeles", "UTC-8")),
        _ => None,
    }
}

/// 将 HTTP 响应头（CloudFront / Cloudflare / Fastly）中的 3 位 IATA 机场 POP 代码映射为云区域与标准时区。
pub fn region_timezone_from_iata_pop(
    pop: &str,
) -> Option<(&'static str, &'static str, &'static str)> {
    match pop.trim().to_uppercase().as_str() {
        "NRT" | "HND" | "KIX" => Some(("ap-northeast-1", "Asia/Tokyo", "UTC+9")),
        "ICN" | "GMP" => Some(("ap-northeast-2", "Asia/Seoul", "UTC+9")),
        "HKG" => Some(("ap-east-1", "Asia/Hong_Kong", "UTC+8")),
        "TPE" => Some(("ap-east-2", "Asia/Taipei", "UTC+8")),
        "SIN" | "KUL" => Some(("ap-southeast-1", "Asia/Singapore", "UTC+8")),
        "FRA" | "MUC" | "AMS" => Some(("eu-central-1", "Europe/Berlin", "UTC+1")),
        "LHR" | "DUB" => Some(("eu-west-2", "Europe/London", "UTC+0")),
        "IAD" | "EWR" | "JFK" | "BOS" | "ORD" | "ATL" => {
            Some(("us-east-1", "America/New_York", "UTC-5"))
        }
        "SJC" | "SFO" | "LAX" | "SEA" | "PDX" => {
            Some(("us-west-1", "America/Los_Angeles", "UTC-8"))
        }
        _ => None,
    }
}

/// 从交易所 HTTP 响应头提取 3 位大写 IATA 接入机房代码（支持 `x-amz-cf-pop`、`cf-ray` 与 `x-served-by`）。
pub fn extract_edge_pop_from_headers(headers: &reqwest::header::HeaderMap) -> Option<String> {
    if let Some(cf_pop) = headers.get("x-amz-cf-pop").and_then(|v| v.to_str().ok()) {
        let prefix: String = cf_pop
            .trim()
            .chars()
            .take(3)
            .filter(|c| c.is_ascii_alphabetic())
            .collect();
        if prefix.len() == 3 {
            return Some(prefix.to_uppercase());
        }
    }
    for key in ["cf-ray", "x-served-by"] {
        if let Some(val) = headers.get(key).and_then(|v| v.to_str().ok()) {
            if let Some(tail) = val.trim().rsplit('-').next() {
                let code: String = tail
                    .chars()
                    .take(3)
                    .filter(|c| c.is_ascii_alphabetic())
                    .collect();
                if code.len() == 3 {
                    return Some(code.to_uppercase());
                }
            }
        }
    }
    None
}

/// 综合多区域节点实测最低 RTT、HTTP 机房 POP 响应头与交易所撮合核心拓扑，计算推荐部署地区与服务器时区。
pub(super) fn resolve_detected_region(
    exchange: ExchangeId,
    fleet_hint: Option<(&str, &str, u64)>,
    edge_pop: Option<&str>,
    rtt_ms: Option<u64>,
) -> (String, String, String, String, String) {
    if let Some((worker_region, worker_id, worker_rtt)) = fleet_hint {
        if let Some((reg, tz, off)) = region_timezone_from_cloud_region(worker_region) {
            return (
                reg.to_string(),
                tz.to_string(),
                off.to_string(),
                format!("{} ({}ms)", worker_id, worker_rtt),
                "fleet_rtt".to_string(),
            );
        }
    }
    if let Some(pop) = edge_pop {
        let is_colocated_or_dynamic = rtt_ms.is_some_and(|ms| ms <= 12)
            || matches!(exchange, ExchangeId::Astralx | ExchangeId::Hotcoin);
        let (reg, tz, off) = if is_colocated_or_dynamic {
            region_timezone_from_iata_pop(pop)
                .unwrap_or_else(|| default_exchange_region_profile(exchange))
        } else {
            default_exchange_region_profile(exchange)
        };
        return (
            reg.to_string(),
            tz.to_string(),
            off.to_string(),
            format!("POP:{}", pop),
            "http_probe".to_string(),
        );
    }
    let (reg, tz, off) = default_exchange_region_profile(exchange);
    (
        reg.to_string(),
        tz.to_string(),
        off.to_string(),
        String::new(),
        "topology_auto".to_string(),
    )
}
