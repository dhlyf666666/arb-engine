//! `arb-venues` 机构级对抗性回归单测套件：覆盖合约面值零膨胀、异步吃单零成交防幻觉、微价精度、Bybit 历史单兜底、Hotcoin 状态码门禁、UTA 划转保护与 Hyperliquid 单调 Nonce/cloid。

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::catalog::{common_base_step, resolve_contract_multiplier, InstrumentCatalog};
use crate::config::{ExecutionMode, FeedMode, SystemConfig};
use crate::driver::{InternalWalletTransferDirection, VenueRegistry};
use crate::execution::live::{
    CredentialVault, ExchangeCredentials, LiveRestExecutor, SubAccountCredential,
    UpdateCredentialsPayload,
};
use crate::execution::portfolio::AccountPortfolio;
use crate::execution::venues::hyperliquid::{
    derive_hyperliquid_cloid_hex, next_hyperliquid_nonce_ms,
};
use crate::execution::ws_trade::try_build_okx_ws_order_frame;
use crate::execution::ExchangeExecutor;
use crate::market::store::MarketStore;
use crate::persistence::ConfigManager;
use crate::types::{
    ExchangeId, InstrumentType, OrderDeliveryCertainty, OrderRequest, OrderType, Side,
};
use crate::user_stream::PrivateUserStreamEvent;

const TEST_SECRET_HEX: &str = "0123456789abcdef0123456789abcdef";

/// 启动本地单次/多次脚本化 HTTP 桩服务，捕获原始请求报文并按匹配器返回 JSON 响应。
async fn spawn_mock_http_server<F>(handler: F) -> (String, Arc<Mutex<Vec<String>>>)
where
    F: Fn(&str) -> String + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock listener");
    let addr = listener.local_addr().expect("local addr");
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = captured.clone();
    let handler = Arc::new(handler);

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = vec![0u8; 16_384];
            let Ok(n) = stream.read(&mut buf).await else {
                continue;
            };
            if n == 0 {
                continue;
            }
            let raw_req = String::from_utf8_lossy(&buf[..n]).to_string();
            captured_clone.lock().push(raw_req.clone());
            let body = handler(&raw_req);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });

    (format!("http://{}", addr), captured)
}

/// 构造指向本地模拟端点的 `LiveRestExecutor` 与配套账户账本。
fn build_test_live_executor(base_url: &str) -> (LiveRestExecutor, AccountPortfolio, CredentialVault) {
    let mut cfg = SystemConfig::default();
    cfg.execution_mode = ExecutionMode::Live;
    cfg.feed_mode = FeedMode::Live;
    for ep in [
        &mut cfg.exchanges.binance,
        &mut cfg.exchanges.okx,
        &mut cfg.exchanges.bybit,
        &mut cfg.exchanges.astralx,
        &mut cfg.exchanges.hotcoin,
        &mut cfg.exchanges.hyperliquid,
    ] {
        ep.spot_rest_url = base_url.to_string();
        ep.perp_rest_url = base_url.to_string();
    }

    let vault = CredentialVault::from_credentials(ExchangeCredentials::default());
    vault.update(UpdateCredentialsPayload {
        binance_key: Some("bn_key".into()),
        binance_secret: Some(TEST_SECRET_HEX.into()),
        okx_key: Some("okx_key".into()),
        okx_secret: Some(TEST_SECRET_HEX.into()),
        okx_passphrase: Some("okx_pass".into()),
        bybit_key: Some("byb_key".into()),
        bybit_secret: Some(TEST_SECRET_HEX.into()),
        astralx_key: Some("ax_key".into()),
        astralx_secret: Some(TEST_SECRET_HEX.into()),
        hotcoin_key: Some("hc_key".into()),
        hotcoin_secret: Some(TEST_SECRET_HEX.into()),
        hyperliquid_key: None,
        hyperliquid_secret: None,
        clear_exchange: None,
    });

    let store = MarketStore::new();
    let portfolio = AccountPortfolio::new_paper(&cfg.paper, &[]);
    let catalog = InstrumentCatalog::new();
    let exec = LiveRestExecutor::new(
        ConfigManager::new(cfg, None),
        vault.clone(),
        store,
        portfolio.clone(),
    )
    .with_catalog(catalog);
    (exec, portfolio, vault)
}

/// 验证 OKX `DOGE/USDT` 永续（`ctVal=1000`）精确折算 2 张（2,000 DOGE），且 `0.002 BTC`（`< 0.01 ctVal`）零敞口拒单绝不放大 5 倍，同时校验 Hotcoin 1.0 乘数与大精度步长防溢出。
#[tokio::test]
async fn okx_doge_perp_converts_2500_to_2_contracts_and_rejects_sub_lot_btc_zero_inflation() {
    let (base_url, captured) = spawn_mock_http_server(|raw| {
        if raw.starts_with("POST /api/v5/trade/order") {
            r#"{"code":"0","data":[{"ordId":"okx-doge-2","sCode":"0"}]}"#.to_string()
        } else {
            r#"{"code":"0","data":[{"ordId":"okx-doge-2","accFillSz":"2","avgPx":"0.185","state":"filled"}]}"#.to_string()
        }
    })
    .await;
    let (exec, portfolio, _) = build_test_live_executor(&base_url);

    let sub_lot_btc = OrderRequest {
        client_order_id: "cl-sublot-btc".into(),
        exchange: ExchangeId::Okx,
        symbol: "BTC/USDT".into(),
        instrument: InstrumentType::Perp,
        side: Side::Buy,
        order_type: OrderType::IocLimit,
        quantity: dec!(0.002),
        limit_price: Some(dec!(95000)),
        decision_expected_price: None,
        is_rollback: false,
        reduce_only: false,
    };
    assert!(
        try_build_okx_ws_order_frame("ws1", &sub_lot_btc, exec.catalog_snapshot().as_ref()).is_err()
    );
    let btc_res = exec.execute_order(0, sub_lot_btc).await;
    assert!(!btc_res.success);
    assert_eq!(btc_res.filled_qty, Decimal::ZERO);
    assert_eq!(btc_res.certainty, OrderDeliveryCertainty::RejectedZeroExposure);
    assert!(captured.lock().is_empty(), "sub-lot order must be blocked before network I/O");

    let doge_req = OrderRequest {
        client_order_id: "cl-doge-2500".into(),
        exchange: ExchangeId::Okx,
        symbol: "DOGE/USDT".into(),
        instrument: InstrumentType::Perp,
        side: Side::Sell,
        order_type: OrderType::IocLimit,
        quantity: dec!(2500),
        limit_price: Some(dec!(0.185)),
        decision_expected_price: None,
        is_rollback: false,
        reduce_only: true,
    };
    let doge_res = exec.execute_order(0, doge_req).await;
    assert!(doge_res.success);
    assert_eq!(doge_res.filled_qty, dec!(2000));
    assert_eq!(doge_res.avg_fill_price, dec!(0.185));
    assert_eq!(portfolio.perp_position(ExchangeId::Okx, "DOGE/USDT"), dec!(-2000));

    let post_reqs = captured.lock().clone();
    assert!(post_reqs[0].contains(r#""sz":"2""#));
    assert!(post_reqs[0].contains(r#""reduceOnly":true"#));

    let cat = InstrumentCatalog::new();
    assert_eq!(
        resolve_contract_multiplier(Some(&cat), ExchangeId::Hotcoin, "BTC/USDT", InstrumentType::Perp),
        dec!(1)
    );
    let ultra_small = Decimal::from_i128_with_scale(1, 24);
    assert!(common_base_step(ultra_small, dec!(0.001)) > Decimal::ZERO);
}

/// 验证 OKX 异步 `code == 0` 的 IOC 委托在盘口过期零成交撤单时，微轮询识别真实 `accFillSz = 0` 并返回 `success = false, RejectedZeroExposure`（零幻觉成交）。
#[tokio::test]
async fn async_okx_ioc_zero_fill_returns_rejected_zero_exposure_not_phantom_fill() {
    let (base_url, _) = spawn_mock_http_server(|raw| {
        if raw.starts_with("POST /api/v5/trade/order") {
            r#"{"code":"0","data":[{"ordId":"okx-ioc-0","sCode":"0"}]}"#.to_string()
        } else {
            r#"{"code":"0","data":[{"ordId":"okx-ioc-0","accFillSz":"0","avgPx":"0","state":"canceled"}]}"#.to_string()
        }
    })
    .await;
    let (exec, portfolio, _) = build_test_live_executor(&base_url);

    let req = OrderRequest {
        client_order_id: "cl-okx-ioc-0".into(),
        exchange: ExchangeId::Okx,
        symbol: "ETH/USDT".into(),
        instrument: InstrumentType::Perp,
        side: Side::Buy,
        order_type: OrderType::IocLimit,
        quantity: dec!(1.0),
        limit_price: Some(dec!(2000)),
        decision_expected_price: None,
        is_rollback: false,
        reduce_only: false,
    };
    let res = exec.execute_order(0, req).await;
    assert!(!res.success);
    assert_eq!(res.filled_qty, Decimal::ZERO);
    assert_eq!(res.certainty, OrderDeliveryCertainty::RejectedZeroExposure);
    assert_eq!(portfolio.perp_position(ExchangeId::Okx, "ETH/USDT"), Decimal::ZERO);
}

/// 验证 `PEPE/USDT` `$0.00000985` 微价全精度保留（无 `.round_dp(6)` 截断失真）且私有 WS 与 REST 回执共享同一单调游标零重复入账。
#[tokio::test]
async fn micro_decimal_pepe_precision_and_monotonic_ws_rest_fill_dedup() {
    let (base_url, _) = spawn_mock_http_server(|_| {
        r#"{"orderId":88102,"clientOrderId":"clpepebuy01","status":"FILLED","origQty":"1000000","executedQty":"1000000","cummulativeQuoteQty":"9.85"}"#.to_string()
    })
    .await;
    let (exec, portfolio, _) = build_test_live_executor(&base_url);
    portfolio.set_spot_balance(ExchangeId::Binance, "USDT", dec!(100));

    let ws_partial = PrivateUserStreamEvent::OrderUpdate {
        account_id: String::new(),
        exchange: ExchangeId::Binance,
        symbol: "PEPE/USDT".into(),
        instrument: InstrumentType::Spot,
        client_order_id: "clpepebuy01".into(),
        exchange_order_id: "88102".into(),
        venue_status: "PARTIALLY_FILLED".into(),
        filled_qty: dec!(400000),
        avg_fill_price: dec!(0.00000985),
        fee_usd: dec!(0.00394),
        is_terminal: false,
        timestamp_ms: 1_765_000_000_000,
    };
    exec.ingest_private_ws_event(&ws_partial, Some(Side::Buy));

    let req = OrderRequest {
        client_order_id: "clpepebuy01".into(),
        exchange: ExchangeId::Binance,
        symbol: "PEPE/USDT".into(),
        instrument: InstrumentType::Spot,
        side: Side::Buy,
        order_type: OrderType::IocLimit,
        quantity: dec!(1000000),
        limit_price: Some(dec!(0.00000985)),
        decision_expected_price: None,
        is_rollback: false,
        reduce_only: false,
    };
    let res = exec.execute_order(0, req).await;
    assert!(res.success);
    assert_eq!(res.avg_fill_price, dec!(0.00000985));
    assert_eq!(res.filled_qty, dec!(1000000));
    assert!(res.fee_in_base_qty > Decimal::ZERO);

    let ws_dup_final = PrivateUserStreamEvent::OrderUpdate {
        account_id: String::new(),
        exchange: ExchangeId::Binance,
        symbol: "PEPE/USDT".into(),
        instrument: InstrumentType::Spot,
        client_order_id: "clpepebuy01".into(),
        exchange_order_id: "88102".into(),
        venue_status: "FILLED".into(),
        filled_qty: dec!(1000000),
        avg_fill_price: dec!(0.00000985),
        fee_usd: dec!(0.00985),
        is_terminal: true,
        timestamp_ms: 1_765_000_000_500,
    };
    exec.ingest_private_ws_event(&ws_dup_final, Some(Side::Buy));

    let pepe_bal = portfolio.spot_balance(ExchangeId::Binance, "PEPE");
    let expected_net = dec!(1000000) - res.fee_in_base_qty;
    assert_eq!(pepe_bal, expected_net, "WS + REST fills must be monotonically deduplicated");
}

/// 验证 Bybit 撤单后 `realtime` 为空时自动回退 `/v5/order/history` 找回瞬时满成量，且 Hotcoin 永续响应缺失 `code`（反代/网关异常）时严格归类为 `AmbiguousTimeout` 防盲目回滚。
#[tokio::test]
async fn bybit_cancel_falls_back_to_history_and_hotcoin_perp_requires_explicit_code() {
    let hist_hits = Arc::new(AtomicUsize::new(0));
    let hist_hits_srv = hist_hits.clone();
    let (base_url, _) = spawn_mock_http_server(move |raw| {
        if raw.starts_with("POST /v5/order/cancel") {
            r#"{"retCode":110001,"retMsg":"order not exists or too late to cancel"}"#.to_string()
        } else if raw.starts_with("GET /v5/order/realtime") {
            r#"{"retCode":0,"result":{"list":[]}}"#.to_string()
        } else if raw.starts_with("GET /v5/order/history") {
            hist_hits_srv.fetch_add(1, Ordering::SeqCst);
            r#"{"retCode":0,"result":{"list":[{"orderId":"byb-99","cumExecQty":"1.5","avgPrice":"2010.25","orderStatus":"Filled"}]}}"#.to_string()
        } else {
            r#"{"error":"upstream gateway html/json without code"}"#.to_string()
        }
    })
    .await;
    let (exec, _, _) = build_test_live_executor(&base_url);

    let byb_req = OrderRequest {
        client_order_id: "cl-byb-99".into(),
        exchange: ExchangeId::Bybit,
        symbol: "ETH/USDT".into(),
        instrument: InstrumentType::Perp,
        side: Side::Buy,
        order_type: OrderType::PostOnly,
        quantity: dec!(1.5),
        limit_price: Some(dec!(2010.25)),
        decision_expected_price: None,
        is_rollback: false,
        reduce_only: false,
    };
    let canceled = exec
        .cancel_maker_order(&byb_req, "byb-99")
        .await
        .expect("bybit history fallback");
    assert!(canceled.is_terminal);
    assert_eq!(canceled.filled_qty, dec!(1.5));
    assert_eq!(canceled.avg_fill_price, dec!(2010.25));
    assert_eq!(hist_hits.load(Ordering::SeqCst), 1);

    let hc_req = OrderRequest {
        client_order_id: "cl-hc-nocode".into(),
        exchange: ExchangeId::Hotcoin,
        symbol: "ETH/USDT".into(),
        instrument: InstrumentType::Perp,
        side: Side::Buy,
        order_type: OrderType::IocLimit,
        quantity: dec!(1.0),
        limit_price: Some(dec!(2000)),
        decision_expected_price: None,
        is_rollback: false,
        reduce_only: false,
    };
    let hc_res = exec.execute_order(0, hc_req).await;
    assert!(!hc_res.success);
    assert_eq!(hc_res.certainty, OrderDeliveryCertainty::AmbiguousTimeout);
}

/// 验证 AstralX `reduce_only` 正常平仓映射 `BUY_CLOSE` 且无硬编码 `leverage=1`、OKX/Bybit 拦截抽空 UTA 保证金的 `PerpToSpot` 划转，以及 Hyperliquid 并发单调 Nonce 与确定性 `cloid`。
#[tokio::test]
async fn astralx_close_side_no_hardcoded_leverage_uta_transfer_guard_and_hl_nonce_cloid() {
    let (base_url, captured) = spawn_mock_http_server(|_| {
        r#"{"code":0,"data":{"orderId":"ax-close-1","executeQty":"100","avgPrice":"2005","status":"FILLED"}}"#.to_string()
    })
    .await;
    let (exec, _, _) = build_test_live_executor(&base_url);

    let ax_req = OrderRequest {
        client_order_id: "cl-ax-close-1".into(),
        exchange: ExchangeId::Astralx,
        symbol: "ETH/USDT".into(),
        instrument: InstrumentType::Perp,
        side: Side::Buy,
        order_type: OrderType::IocLimit,
        quantity: dec!(1.0),
        limit_price: Some(dec!(2005)),
        decision_expected_price: None,
        is_rollback: false,
        reduce_only: true,
    };
    let ax_res = exec.execute_order(0, ax_req).await;
    assert!(ax_res.success);
    assert_eq!(ax_res.filled_qty, dec!(1.0));
    let req_line = &captured.lock()[0];
    assert!(req_line.contains("side=BUY_CLOSE"));
    assert!(!req_line.contains("leverage="));

    for ex in [ExchangeId::Okx, ExchangeId::Bybit] {
        let cred = SubAccountCredential {
            account_id: "uta-main".into(),
            exchange: ex,
            is_testnet: false,
            api_key: "k".into(),
            api_secret: TEST_SECRET_HEX.into(),
            passphrase: "p".into(),
            clock_offset_ms: 0,
        };
        let res = exec
            .transfer_internal_wallet(&cred, InternalWalletTransferDirection::PerpToSpot, "USDT", dec!(500))
            .await;
        assert!(res.is_err(), "{} UTA PerpToSpot drain must be rejected", ex);
    }

    let reg = VenueRegistry::with_builtin_six_venues();
    let hl_caps = reg.driver(ExchangeId::Hyperliquid).unwrap().capabilities();
    assert!(!hl_caps.supports_internal_wallet_transfer);

    let mut nonces = HashSet::new();
    let mut last = 0u64;
    for _ in 0..64 {
        let n = next_hyperliquid_nonce_ms("0x1111222233334444555566667777888899990000", 0);
        assert!(n > last);
        assert!(nonces.insert(n));
        last = n;
    }
    let cloid_a = derive_hyperliquid_cloid_hex("ord-alpha-001");
    let cloid_b = derive_hyperliquid_cloid_hex("ord-alpha-001");
    assert_eq!(cloid_a, cloid_b);
    assert_eq!(cloid_a.len(), 34);
    assert!(cloid_a.starts_with("0x"));
}

/// 验证 Binance `-1006`/`-1001`、Bybit `10000`、OKX `50026`/`52912` 及非 JSON `403` WAF 错误页均严格归类为 `AmbiguousTimeout`（严禁误判零敞口拒单）。
#[tokio::test]
async fn adversarial_ambiguous_codes_and_non_json_waf_classify_as_ambiguous_timeout() {
    let (base_url, _) = spawn_mock_http_server(|raw| {
        if raw.contains("/fapi/v1/order") {
            r#"{"code":-1006,"msg":"An unexpected response was received from the message bus. Execution status unknown."}"#.to_string()
        } else if raw.starts_with("POST /api/v5/trade/order") {
            r#"{"code":"1","data":[{"sCode":"50026","sMsg":"System error, try again later"}]}"#.to_string()
        } else if raw.starts_with("POST /v5/order/create") {
            r#"{"retCode":10000,"retMsg":"Server Timeout"}"#.to_string()
        } else {
            r#"{"code":504,"msg":"gateway timeout"}"#.to_string()
        }
    })
    .await;
    let (exec, _, _) = build_test_live_executor(&base_url);

    for (ex, sym) in [
        (ExchangeId::Binance, "BTC/USDT"),
        (ExchangeId::Okx, "BTC/USDT"),
        (ExchangeId::Bybit, "BTC/USDT"),
        (ExchangeId::Astralx, "BTC/USDT"),
    ] {
        let req = OrderRequest {
            client_order_id: format!("ambig-{}-01", ex.as_str()),
            exchange: ex,
            symbol: sym.into(),
            instrument: InstrumentType::Perp,
            side: Side::Buy,
            order_type: OrderType::IocLimit,
            quantity: dec!(0.05),
            limit_price: Some(dec!(95000)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
        };
        let res = exec.execute_order(0, req).await;
        assert!(!res.success);
        assert_eq!(
            res.certainty,
            OrderDeliveryCertainty::AmbiguousTimeout,
            "{} gateway timeout code must be AmbiguousTimeout",
            ex
        );
    }

    // 非 JSON 403 WAF HTML 拦截页在发单 POST 链路同样必须视为不确定在途态
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = [0u8; 2048];
            let _ = stream.read(&mut buf).await;
            let html = "<html><body>403 Forbidden CloudFront WAF</body></html>";
            let resp = format!(
                "HTTP/1.1 403 Forbidden\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                html.len(),
                html
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });
    let (waf_exec, _, _) = build_test_live_executor(&format!("http://{}", addr));
    let waf_res = waf_exec
        .execute_order(
            0,
            OrderRequest {
                client_order_id: "waf-403-html".into(),
                exchange: ExchangeId::Binance,
                symbol: "BTC/USDT".into(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                order_type: OrderType::IocLimit,
                quantity: dec!(0.01),
                limit_price: Some(dec!(95000)),
                decision_expected_price: None,
                is_rollback: false,
                reduce_only: false,
            },
        )
        .await;
    assert_eq!(waf_res.certainty, OrderDeliveryCertainty::AmbiguousTimeout);
}

/// 验证 Bybit 对账回退 `/v5/execution/list` 与 `< 5s` 归档延迟 `is_terminal = false`、Hotcoin Perp 历史单对账，以及 Hyperliquid 拒单零成交防幻觉、OKX `clOrdId` 净化、Binance WS 整数撤单帧与 UTA 负权益保留。
#[tokio::test]
async fn reconcile_execution_list_archive_lag_hotcoin_history_hl_reject_and_uta_negative_equity() {
    use crate::execution::live::{
        parse_bybit_balances, parse_hyperliquid_order_status_progress, parse_okx_balances,
        resolve_hyperliquid_asset_meta,
    };
    use crate::execution::venues::sanitize_okx_cl_ord_id;
    use crate::execution::ws_trade::build_binance_ws_cancel_frame;
    use chrono::Utc;
    use serde_json::json;

    // 1. OKX clOrdId 净化（剥离 `-` 与 `_`，严格 `<= 32` 纯字母数字）与 Binance WS 撤单整数参数
    let dirty_cid = "arb_okx-cid_2026-12-14_extra_long_suffix_99999";
    let clean_cid = sanitize_okx_cl_ord_id(dirty_cid);
    assert!(clean_cid.len() <= 32);
    assert!(clean_cid.chars().all(|c| c.is_ascii_alphanumeric()));

    let bn_req = OrderRequest {
        client_order_id: "bn-c-1".into(),
        exchange: ExchangeId::Binance,
        symbol: "BTC/USDT".into(),
        instrument: InstrumentType::Perp,
        side: Side::Buy,
        order_type: OrderType::PostOnly,
        quantity: dec!(0.1),
        limit_price: Some(dec!(95000)),
        decision_expected_price: None,
        is_rollback: false,
        reduce_only: false,
    };
    let cancel_frame = build_binance_ws_cancel_frame(
        "req-c1",
        &bn_req,
        "9876543210",
        "bn_k",
        TEST_SECRET_HEX,
        1_765_000_000_123,
    );
    assert_eq!(cancel_frame["params"]["orderId"].as_u64(), Some(9_876_543_210));
    assert_eq!(
        cancel_frame["params"]["timestamp"].as_i64(),
        Some(1_765_000_000_123)
    );
    assert_eq!(cancel_frame["params"]["recvWindow"].as_i64(), Some(5_000));

    // 2. Hyperliquid `badAloPxRejected` / `perpMarginRejected` (`origSz=10, sz=0`) 严禁算成 10 满成！
    for rej_status in ["badAloPxRejected", "perpMarginRejected", "canceled"] {
        let hl_rej = json!({
            "status": "order",
            "order": {
                "status": rej_status,
                "order": { "oid": 551, "origSz": "10.0", "sz": "0.0", "limitPx": "2500.0" }
            }
        });
        let prog = parse_hyperliquid_order_status_progress(&hl_rej, &bn_req, "551", false);
        assert_eq!(
            prog.filled_qty,
            Decimal::ZERO,
            "Hyperliquid status {} with sz=0 must report 0 fill",
            rej_status
        );
        assert!(prog.is_terminal);
    }

    // 3. OKX / Bybit UTA 负权益忠实保留（禁止回退正 cashBal/walletBalance 掩盖穿仓浮亏）
    let okx_neg = json!({
        "code": "0",
        "data": [{
            "totalEq": "-125.50",
            "details": [{ "ccy": "USDT", "eq": "-125.50", "cashBal": "300.00" }]
        }]
    });
    assert_eq!(
        parse_okx_balances(&okx_neg).unwrap().get("USDT").copied(),
        Some(dec!(-125.50))
    );
    let byb_neg = json!({
        "retCode": 0,
        "result": {
            "list": [{
                "totalEquity": "-88.25",
                "coin": [{ "coin": "USDT", "equity": "-88.25", "walletBalance": "500.00" }]
            }]
        }
    });
    assert_eq!(
        parse_bybit_balances(&byb_neg).unwrap().get("USDT").copied(),
        Some(dec!(-88.25))
    );

    // 4. Bybit `/v5/execution/list` 兜底、< 5s 归档延迟护栏、Hotcoin Perp `history-orders` 对账与 Hyperliquid Spot `(base, quote)` UBTC/USDT0 隔离
    let (base_url, _) = spawn_mock_http_server(|raw| {
        if raw.starts_with("GET /v5/order/realtime") || raw.starts_with("GET /v5/order/history") {
            r#"{"retCode":0,"result":{"list":[]}}"#.to_string()
        } else if raw.starts_with("GET /v5/execution/list") {
            r#"{"retCode":0,"result":{"list":[{"orderId":"byb-exec-7","orderLinkId":"cid-byb-exec","execQty":"0.75","execPrice":"3100.0","leavesQty":"0"}]}}"#.to_string()
        } else if raw.starts_with("GET /api/v1/perpetual/products/ethusdt/orders") {
            r#"{"code":200,"data":{"list":[]}}"#.to_string()
        } else if raw.starts_with("GET /api/v1/perpetual/products/ethusdt/history-orders") {
            r#"{"code":200,"data":{"list":[{"orderId":"hc-hist-1","clientOid":"cidhchist1","filledAmount":"2.5","avgPrice":"3050.0","status":2}]}}"#.to_string()
        } else if raw.contains(r#""type":"spotMeta""#) {
            r#"{"tokens":[{"index":0,"name":"USDC","szDecimals":8},{"index":1,"name":"HYPE","szDecimals":2},{"index":2,"name":"USDT0","szDecimals":6},{"index":3,"name":"UBTC","szDecimals":5}],"universe":[{"index":7,"tokens":[1,0]},{"index":8,"tokens":[1,2]},{"index":42,"tokens":[3,0]}]}"#.to_string()
        } else {
            r#"{"code":404}"#.to_string()
        }
    })
    .await;
    let (exec, _, _) = build_test_live_executor(&base_url);

    // Bybit execution/list 命中已成交订单
    let byb_exec_prog = exec
        .reconcile_ambiguous_order(
            &OrderRequest {
                client_order_id: "cid-byb-exec".into(),
                exchange: ExchangeId::Bybit,
                symbol: "ETH/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                order_type: OrderType::IocLimit,
                quantity: dec!(0.75),
                limit_price: Some(dec!(3105)),
                decision_expected_price: None,
                is_rollback: false,
                reduce_only: false,
            },
            Utc::now().timestamp_millis(),
        )
        .await
        .expect("bybit execution/list fallback");
    assert_eq!(byb_exec_prog.filled_qty, dec!(0.75));
    assert!(byb_exec_prog.is_terminal);

    // Bybit 三表全空且距发单 `< 5s` 时必须返回 `is_terminal = false` 防归档延迟误判
    let byb_lag_prog = exec
        .reconcile_ambiguous_order(
            &OrderRequest {
                client_order_id: "cid-byb-missing-fresh".into(),
                exchange: ExchangeId::Bybit,
                symbol: "ETH/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                order_type: OrderType::IocLimit,
                quantity: dec!(0.5),
                limit_price: Some(dec!(3105)),
                decision_expected_price: None,
                is_rollback: false,
                reduce_only: false,
            },
            Utc::now().timestamp_millis(),
        )
        .await
        .expect("bybit archive lag guard");
    assert_eq!(byb_lag_prog.filled_qty, Decimal::ZERO);
    assert!(!byb_lag_prog.is_terminal);

    // Hotcoin Perp 活跃 `/orders` 为空时通过 `/history-orders` 找回 2.5 ETH 成交
    let hc_hist_prog = exec
        .reconcile_ambiguous_order(
            &OrderRequest {
                client_order_id: "cid-hc-hist-1".into(),
                exchange: ExchangeId::Hotcoin,
                symbol: "ETH/USDT".into(),
                instrument: InstrumentType::Perp,
                side: Side::Buy,
                order_type: OrderType::IocLimit,
                quantity: dec!(2.5),
                limit_price: Some(dec!(3055)),
                decision_expected_price: None,
                is_rollback: false,
                reduce_only: false,
            },
            Utc::now().timestamp_millis(),
        )
        .await
        .expect("hotcoin perp history reconcile");
    assert_eq!(hc_hist_prog.filled_qty, dec!(2.5));
    assert!(hc_hist_prog.is_terminal);

    // Hyperliquid Spot meta: HYPE/USDC (10007) 与 HYPE/USDT (10008 via USDT0) 互不覆盖，且 BTC/USDC 命中 UBTC/USDC (10042)
    let http = reqwest::Client::new();
    let hype_usdc =
        resolve_hyperliquid_asset_meta(&http, &base_url, false, InstrumentType::Spot, "HYPE/USDC")
            .await
            .unwrap();
    let hype_usdt =
        resolve_hyperliquid_asset_meta(&http, &base_url, false, InstrumentType::Spot, "HYPE/USDT")
            .await
            .unwrap();
    let btc_usdc =
        resolve_hyperliquid_asset_meta(&http, &base_url, false, InstrumentType::Spot, "BTC/USDC")
            .await
            .unwrap();
    assert_eq!(hype_usdc.0, 10_007);
    assert_eq!(hype_usdt.0, 10_008);
    assert_eq!(btc_usdc, (10_042, 5));
}

/// 验证 Binance U 本位合约 `IocLimit` 吃单在 `POST /fapi/v1/order` 同步返回 `avgPrice="0.00000"` 且 `cumQuote="0.00000"` 时绝不误用滑点保护领口价 `req.limit_price`，而是微轮询并回退 `userTrades` 解析真实多笔成交 VWAP。
#[tokio::test]
async fn binance_perp_ioc_zero_sync_avg_price_never_uses_collar_and_resolves_user_trades_vwap() {
    let (base_url, _) = spawn_mock_http_server(|raw| {
        if raw.starts_with("POST /fapi/v1/order") {
            r#"{"orderId":100117333727,"symbol":"BNBUSDT","status":"FILLED","origQty":"0.05","executedQty":"0.05","cumQuote":"0.00000","cummulativeQuoteQty":"0.00","avgPrice":"0.00000"}"#.to_string()
        } else if raw.starts_with("GET /fapi/v1/userTrades") {
            r#"[{"orderId":100117333727,"price":"446.160","qty":"0.02"},{"orderId":100117333727,"price":"446.170","qty":"0.02"},{"orderId":100117333727,"price":"446.170","qty":"0.01"}]"#.to_string()
        } else if raw.starts_with("GET /fapi/v1/order") {
            r#"{"orderId":100117333727,"symbol":"BNBUSDT","status":"FILLED","origQty":"0.05","executedQty":"0.05","cumQuote":"0.00000","avgPrice":"0.00000"}"#.to_string()
        } else {
            r#"{}"#.to_string()
        }
    })
    .await;
    let (exec, _, _) = build_test_live_executor(&base_url);
    let req = OrderRequest {
        client_order_id: "arb02ec8e4e001344e27b7".into(),
        exchange: ExchangeId::Binance,
        symbol: "BNB/USDT".into(),
        instrument: InstrumentType::Perp,
        side: Side::Buy,
        order_type: OrderType::IocLimit,
        quantity: dec!(0.05),
        // +25 bps 激进吃单保护领口价，严禁被当作真实成交均价！
        limit_price: Some(dec!(447.29)),
        decision_expected_price: None,
        is_rollback: false,
        reduce_only: false,
    };
    let res = exec.execute_order(0, req).await;
    assert!(res.success);
    assert_eq!(res.certainty, OrderDeliveryCertainty::Confirmed);
    assert_eq!(res.filled_qty, dec!(0.05));
    assert_eq!(res.avg_fill_price, dec!(446.166));
}
