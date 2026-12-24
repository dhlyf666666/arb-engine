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
    let mut cfg = SystemConfig {
        execution_mode: ExecutionMode::Live,
        feed_mode: FeedMode::Live,
        ..Default::default()
    };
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
        effective_leverage: Decimal::ONE,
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
        effective_leverage: Decimal::ONE,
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
        effective_leverage: Decimal::ONE,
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
        effective_leverage: Decimal::ONE,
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
        effective_leverage: Decimal::ONE,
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
        effective_leverage: Decimal::ONE,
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
        effective_leverage: Decimal::ONE,
    };
    let ax_res = exec.execute_order(0, ax_req).await;
    assert!(ax_res.success);
    assert_eq!(ax_res.filled_qty, dec!(1.0));
    let req_line = captured.lock()[0].clone();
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
            effective_leverage: Decimal::ONE,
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
                effective_leverage: Decimal::ONE,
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
        effective_leverage: Decimal::ONE,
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
                effective_leverage: Decimal::ONE,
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
                effective_leverage: Decimal::ONE,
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
                effective_leverage: Decimal::ONE,
            },
            Utc::now().timestamp_millis(),
        )
        .await
        .expect("hotcoin perp history reconcile");
    assert_eq!(hc_hist_prog.filled_qty, dec!(2.5));
    assert!(hc_hist_prog.is_terminal);

    // Hyperliquid Spot meta: HYPE/USDC (10007) 与 HYPE/USDT (10008 via USDT0) 互不覆盖，且 BTC/USDC 命中 UBTC/USDC (10042)
    let http = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(5))
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .expect("build test client with explicit timeouts");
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
        effective_leverage: Decimal::ONE,
    };
    let res = exec.execute_order(0, req).await;
    assert!(res.success);
    assert_eq!(res.certainty, OrderDeliveryCertainty::Confirmed);
    assert_eq!(res.filled_qty, dec!(0.05));
    assert_eq!(res.avg_fill_price, dec!(446.166));
}

/// 对抗性回归 1：Bybit 现货买 BTC 缺失 `feeCurrency` 时严格按基础币 `BTC` 标记价折算 `$95`（严禁当 `"USDT"` 漏记为 `$0.001`）；
/// Binance 开启 `BNB` 平台币抵扣时现货买单实际入账全额 `executed_qty`（`fee_in_base_qty == 0`），且 `BNB` 手续费按实时行情折算 USD。
#[tokio::test]
async fn bybit_spot_buy_btc_base_fee_converts_to_95_usd_and_bnb_discount_credits_full_qty() {
    use crate::types::{FeedSource, OrderBookSnapshot, PriceLevel};
    use chrono::Utc;

    let now_ms = Utc::now().timestamp_millis();
    let (base_url, _) = spawn_mock_http_server(|raw| {
        if raw.starts_with("POST /v5/order/create") {
            r#"{"retCode":0,"result":{"orderId":"byb-spot-btc-1","orderLinkId":"cid-byb-btc"}}"#
                .to_string()
        } else if raw.starts_with("GET /v5/order/realtime") {
            // 模拟 Bybit 现货买单返回 cumExecFee="0.001" 且 feeCurrency=""（空串）
            r#"{"retCode":0,"result":{"list":[{"orderId":"byb-spot-btc-1","orderLinkId":"cid-byb-btc","cumExecQty":"1.0","avgPrice":"95000.0","cumExecFee":"0.001","feeCurrency":"","orderStatus":"Filled"}]}}"#
                .to_string()
        } else if raw.starts_with("POST /api/v3/order") {
            // 模拟 Binance 开启 BNB 抵扣的现货买单同步返回 fills
            r#"{"orderId":55001,"clientOrderId":"cid-bn-bnb","status":"FILLED","origQty":"10.0","executedQty":"10.0","cummulativeQuoteQty":"1500.0","fills":[{"price":"150.0","qty":"10.0","commission":"0.002","commissionAsset":"BNB","tradeId":77001}]}"#
                .to_string()
        } else {
            r#"{}"#.to_string()
        }
    })
    .await;

    let (exec, portfolio, _) = build_test_live_executor(&base_url);
    portfolio.set_spot_balance(ExchangeId::Bybit, "USDT", dec!(120_000));
    portfolio.set_spot_balance(ExchangeId::Binance, "USDT", dec!(5_000));

    // 水合实时行情：BTC/USDT = $95,000，BNB/USDT = $650
    exec.store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Bybit,
        symbol: "BTC/USDT".to_string(),
        instrument: InstrumentType::Spot,
        bids: vec![PriceLevel { price: dec!(94995), quantity: dec!(2) }],
        asks: vec![PriceLevel { price: dec!(95005), quantity: dec!(2) }],
        timestamp_ms: now_ms,
        source: FeedSource::LiveWs,
        sequence: 1,
    });
    exec.store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Binance,
        symbol: "BNB/USDT".to_string(),
        instrument: InstrumentType::Spot,
        bids: vec![PriceLevel { price: dec!(649.5), quantity: dec!(20) }],
        asks: vec![PriceLevel { price: dec!(650.5), quantity: dec!(20) }],
        timestamp_ms: now_ms,
        source: FeedSource::LiveWs,
        sequence: 1,
    });

    // 1. Bybit 现货买 1.0 BTC @ $95,000，扣 0.001 BTC -> 必须精确折算 $95.00（绝非 $0.001），到账净 BTC = 0.999
    let byb_res = exec
        .execute_order(
            0,
            OrderRequest {
                client_order_id: "cid-byb-btc".into(),
                exchange: ExchangeId::Bybit,
                symbol: "BTC/USDT".into(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                order_type: OrderType::IocLimit,
                quantity: dec!(1.0),
                limit_price: Some(dec!(95000)),
                decision_expected_price: None,
                is_rollback: false,
                reduce_only: false,
                effective_leverage: Decimal::ONE,
            },
        )
        .await;
    assert!(byb_res.success);
    assert_eq!(byb_res.authoritative_fee_usd, Some(dec!(95)));
    assert_eq!(byb_res.fee_usd, dec!(95));
    assert_eq!(byb_res.fee_in_base_qty, dec!(0.001));
    assert_eq!(portfolio.spot_balance(ExchangeId::Bybit, "BTC"), dec!(0.999));

    // 2. Binance 开启 BNB 抵扣买 10.0 SOL @ $150，扣 0.002 BNB (@ $650 = $1.30) -> SOL 必须全额到账 10.0！
    let bn_res = exec
        .execute_order(
            0,
            OrderRequest {
                client_order_id: "cid-bn-bnb".into(),
                exchange: ExchangeId::Binance,
                symbol: "SOL/USDT".into(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                order_type: OrderType::IocLimit,
                quantity: dec!(10.0),
                limit_price: Some(dec!(150)),
                decision_expected_price: None,
                is_rollback: false,
                reduce_only: false,
                effective_leverage: Decimal::ONE,
            },
        )
        .await;
    assert!(bn_res.success);
    assert_eq!(bn_res.filled_qty, dec!(10.0));
    assert_eq!(
        bn_res.fee_in_base_qty,
        Decimal::ZERO,
        "BNB-discounted Spot Buy MUST NOT deduct base asset"
    );
    assert_eq!(bn_res.authoritative_fee_usd, Some(dec!(1.3)));
    assert_eq!(
        portfolio.spot_balance(ExchangeId::Binance, "SOL"),
        dec!(10.0),
        "Full executed_qty must arrive in spot wallet when fee is paid in BNB"
    );
}

/// 对抗性回归 2：Hyperliquid `userFills` 三帧 `0.4 -> 0.4 -> 0.2` 精确累计入账 `1.0` 且不受 `orderUpdates` 50bps `limitPx` 污染；
/// OKX `orders` / Bybit `order` 累计手续费分笔推送按差额扣费不重复累加；相同 `(exchange, trade_id)` 跨私有流与 REST 补洞幂等只记 1 次；
/// Hotcoin 私有流数字/字符串混合报文 100% 解析成功。
#[tokio::test]
async fn hl_3frame_fills_no_limitpx_pollution_okx_bybit_cum_fee_delta_trade_id_dedup_and_hotcoin_ws()
{
    use crate::types::{FeedSource, OrderBookSnapshot, PriceLevel};
    use chrono::Utc;

    let parse_via_hub = |ex: ExchangeId, acct: &str, raw: &str, exec_ref: &LiveRestExecutor| -> Vec<PrivateUserStreamEvent> {
        let mut rx = exec_ref.user_stream_hub().subscribe();
        let n = exec_ref.user_stream_hub().ingest_raw_ws_frame(ex, acct, raw);
        let mut out = Vec::with_capacity(n);
        while let Ok(ev) = rx.try_recv() {
            out.push(ev);
        }
        out
    };

    let now_ms = Utc::now().timestamp_millis();
    let (base_url, _) = spawn_mock_http_server(|raw| {
        if raw.contains(r#""type":"openOrders""#) {
            r#"[]"#.to_string()
        } else if raw.contains(r#""type":"userFillsByTime""#) {
            // REST 补洞返回相同的 3 笔 tid=9101,9102,9103
            r#"[{"coin":"BTC","px":"95000.0","sz":"0.4","side":"B","time":1765000000100,"oid":8801,"tid":9101,"fee":"13.3","feeToken":"USDC"},{"coin":"BTC","px":"95010.0","sz":"0.4","side":"B","time":1765000000200,"oid":8801,"tid":9102,"fee":"13.3","feeToken":"USDC"},{"coin":"BTC","px":"95020.0","sz":"0.2","side":"B","time":1765000000300,"oid":8801,"tid":9103,"fee":"6.65","feeToken":"USDC"}]"#
                .to_string()
        } else {
            r#"{}"#.to_string()
        }
    })
    .await;

    let (exec, portfolio, vault) = build_test_live_executor(&base_url);
    vault.update(UpdateCredentialsPayload {
        hyperliquid_key: Some("0x1111222233334444555566667777888899990000".into()),
        hyperliquid_secret: Some(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
        ),
        ..Default::default()
    });
    exec.store.update_book(OrderBookSnapshot {
        exchange: ExchangeId::Binance,
        symbol: "USDC/USDT".to_string(),
        instrument: InstrumentType::Spot,
        bids: vec![PriceLevel { price: dec!(0.9999), quantity: dec!(100_000) }],
        asks: vec![PriceLevel { price: dec!(1.0001), quantity: dec!(100_000) }],
        timestamp_ms: now_ms,
        source: FeedSource::LiveWs,
        sequence: 1,
    });

    let cid = "hl-ioc-3frames-01";
    let cloid = exec.register_hyperliquid_cloid(cid, now_ms);

    // 1. 先到达 Hyperliquid `orderUpdates`（携带 +50bps 滑点保护限价 limitPx="95475.0"）-> 绝不能污染均价或抢占累计成交游标！
    let hl_ord_upd_raw = format!(
        r#"{{"channel":"orderUpdates","data":[{{"order":{{"coin":"BTC","side":"B","limitPx":"95475.0","sz":"0.0","oid":8801,"timestamp":{now_ms},"origSz":"1.0","cloid":"{cloid}"}},"status":"filled","statusTimestamp":{now_ms}}}]}}"#
    );
    let ord_evts = parse_via_hub(ExchangeId::Hyperliquid, "", &hl_ord_upd_raw, &exec);
    assert_eq!(ord_evts.len(), 1);
    if let PrivateUserStreamEvent::OrderUpdate { avg_fill_price, .. } = &ord_evts[0] {
        assert_eq!(
            *avg_fill_price,
            Decimal::ZERO,
            "Hyperliquid orderUpdates 50bps limitPx must NEVER leak as avg_fill_price"
        );
    }
    exec.ingest_private_ws_event(&ord_evts[0], Some(Side::Buy));
    assert_eq!(
        portfolio.perp_position(ExchangeId::Hyperliquid, "BTC/USDT"),
        Decimal::ZERO
    );

    // 2. Hyperliquid `userFills` 分 3 帧推送 `0.4 -> 0.4 -> 0.2`
    for (tid, sz, px, fee) in [
        (9101, "0.4", "95000.0", "13.3"),
        (9102, "0.4", "95010.0", "13.3"),
        (9103, "0.2", "95020.0", "6.65"),
    ] {
        let fill_raw = format!(
            r#"{{"channel":"userFills","data":{{"isSnapshot":false,"user":"0x1111222233334444555566667777888899990000","fills":[{{"coin":"BTC","px":"{px}","sz":"{sz}","side":"B","time":{now_ms},"oid":8801,"cloid":"{cloid}","tid":{tid},"fee":"{fee}","feeToken":"USDC"}}]}}}}"#
        );
        let fill_evts = parse_via_hub(ExchangeId::Hyperliquid, "", &fill_raw, &exec);
        assert_eq!(fill_evts.len(), 1);
        exec.ingest_private_ws_event(&fill_evts[0], None);
        // 重复推送同一 `(exchange, trade_id)` 必须幂等忽略
        exec.ingest_private_ws_event(&fill_evts[0], None);
    }
    assert_eq!(
        portfolio.perp_position(ExchangeId::Hyperliquid, "BTC/USDT"),
        dec!(1.0),
        "Hyperliquid 3-frame userFills 0.4+0.4+0.2 must accumulate to exact 1.0 BTC"
    );

    // 3. 触发断流/Lagged REST 补洞重放相同 3 笔成交 -> `(exchange, trade_id)` 去重保证绝不双倍入账
    let heal_rep = exec
        .heal_private_stream_gap(Some(ExchangeId::Hyperliquid), None, None)
        .await;
    assert_eq!(heal_rep.trades_replayed, 3);
    assert_eq!(
        portfolio.perp_position(ExchangeId::Hyperliquid, "BTC/USDT"),
        dec!(1.0),
        "REST gap-heal replay of already-settled trade_ids must remain exact 1.0 BTC"
    );

    // 4. OKX `orders` 与 Bybit `order` 累计手续费分笔推送：只扣差额（总扣费严格 $10.0 而非 $14.0/$20.0）
    portfolio.set_spot_balance(ExchangeId::Okx, "USDT", dec!(100_000));
    let okx_f1 = r#"{"arg":{"channel":"orders","instType":"SWAP"},"data":[{"instType":"SWAP","instId":"ETH-USDT-SWAP","ordId":"okx-cum-1","clOrdId":"okxcum1","side":"buy","accFillSz":"10","avgPx":"3000","accFillFee":"-4.0","feeCcy":"USDT","state":"partially_filled","uTime":"1765000001000"}]}"#;
    let okx_f2 = r#"{"arg":{"channel":"orders","instType":"SWAP"},"data":[{"instType":"SWAP","instId":"ETH-USDT-SWAP","ordId":"okx-cum-1","clOrdId":"okxcum1","side":"buy","accFillSz":"25","avgPx":"3000","accFillFee":"-10.0","feeCcy":"USDT","state":"filled","uTime":"1765000002000"}]}"#;
    let usdt_before_okx = portfolio.spot_balance(ExchangeId::Okx, "USDT");
    for raw in [okx_f1, okx_f2] {
        for ev in parse_via_hub(ExchangeId::Okx, "", raw, &exec) {
            exec.ingest_private_ws_event(&ev, Some(Side::Buy));
        }
    }
    // 25 张 ETH-USDT-SWAP * ctVal(0.1) = 2.5 ETH * $3000 = $7500 保证金占用 + 累计 $10.0 手续费 = $7510.0（若重复累加会扣 $7514.0）
    let okx_usdt_spent = usdt_before_okx - portfolio.spot_balance(ExchangeId::Okx, "USDT");
    assert_eq!(okx_usdt_spent, dec!(7510.0));

    portfolio.set_spot_balance(ExchangeId::Bybit, "USDT", dec!(100_000));
    let byb_f1 = r#"{"topic":"order","data":[{"category":"linear","symbol":"ETHUSDT","orderId":"byb-cum-1","orderLinkId":"bybcum1","side":"Buy","cumExecQty":"0.4","avgPrice":"3000","cumExecFee":"4.0","feeCurrency":"USDT","orderStatus":"PartiallyFilled","updatedTime":"1765000001000"}]}"#;
    let byb_f2 = r#"{"topic":"order","data":[{"category":"linear","symbol":"ETHUSDT","orderId":"byb-cum-1","orderLinkId":"bybcum1","side":"Buy","cumExecQty":"1.0","avgPrice":"3000","cumExecFee":"10.0","feeCurrency":"USDT","orderStatus":"Filled","updatedTime":"1765000002000"}]}"#;
    let usdt_before_byb = portfolio.spot_balance(ExchangeId::Bybit, "USDT");
    for raw in [byb_f1, byb_f2] {
        for ev in parse_via_hub(ExchangeId::Bybit, "", raw, &exec) {
            exec.ingest_private_ws_event(&ev, Some(Side::Buy));
        }
    }
    let byb_usdt_spent = usdt_before_byb - portfolio.spot_balance(ExchangeId::Bybit, "USDT");
    assert_eq!(byb_usdt_spent, dec!(3010.0));

    // 5. Hotcoin 私有流解析：兼容数字/字符串混合字段、Spot 状态码 3 (FILLED) 与逐笔成交帧
    let hc_ws_raw = r#"{"ch":"spot.order.update","ts":1765000003000,"data":{"id":998877,"clientOrderId":"hccid01","symbol":"btc_usdt","type":"buy-limit","status":3,"filledAmount":0.5,"filledPrice":"95000.0","fees":0.0005,"tradeId":445566,"lastFilledQty":"0.5","lastFilledPrice":95000}}"#;
    let hc_evts = parse_via_hub(ExchangeId::Hotcoin, "hc-sub-1", hc_ws_raw, &exec);
    assert!(
        hc_evts
            .iter()
            .any(|e| matches!(e, PrivateUserStreamEvent::TradeFill { trade_id, fill_qty, fee_asset, .. } if trade_id == "445566" && *fill_qty == dec!(0.5) && fee_asset.as_deref() == Some("BTC"))),
        "Hotcoin private WS frame must emit TradeFill with base fee_asset=BTC on Spot Buy: {:?}",
        hc_evts
    );
}

/// 对抗性回归 3：全部 6 家交易所 `reconcile_ambiguous_order` 在 `sent_at_ms` 3 秒内遭遇 `-2013` / `51603` / `unknownOid` / 空列表时，
/// 100% 返回 `is_terminal == false`（`Ambiguous`）而非终态零成交；且 Hotcoin 现货仅知 `clientOrderId` 时绝不调用漏传 `id` 的 `/v1/order/detailById`。
#[tokio::test]
async fn all_six_venues_enforce_10s_sent_at_ms_archive_lag_guard_and_hotcoin_spot_cid_reconcile() {
    use chrono::Utc;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let cap_srv = captured.clone();

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = vec![0u8; 16_384];
            let Ok(n) = stream.read(&mut buf).await else {
                continue;
            };
            if n == 0 {
                continue;
            }
            let raw = String::from_utf8_lossy(&buf[..n]).to_string();
            cap_srv.lock().push(raw.clone());
            let (status_line, body) = if raw.starts_with("GET /api/v3/order")
                || raw.starts_with("GET /fapi/v1/order")
            {
                (
                    "HTTP/1.1 400 Bad Request",
                    r#"{"code":-2013,"msg":"Order does not exist."}"#,
                )
            } else if raw.starts_with("GET /api/v5/trade/order") {
                (
                    "HTTP/1.1 200 OK",
                    r#"{"code":"1","msg":"Order does not exist","data":[{"sCode":"51603","sMsg":"Order does not exist"}]}"#,
                )
            } else if raw.starts_with("GET /v5/order/realtime")
                || raw.starts_with("GET /v5/order/history")
                || raw.starts_with("GET /v5/execution/list")
            {
                ("HTTP/1.1 200 OK", r#"{"retCode":0,"result":{"list":[]}}"#)
            } else if raw.starts_with("POST /info") {
                if raw.contains("orderStatus") {
                    ("HTTP/1.1 200 OK", r#"{"status":"unknownOid"}"#)
                } else {
                    ("HTTP/1.1 200 OK", r#"[]"#)
                }
            } else if raw.starts_with("GET /openapi/") {
                ("HTTP/1.1 200 OK", r#"{"code":-2013,"msg":"Order does not exist"}"#)
            } else if raw.starts_with("GET /v1/order/entrust") {
                ("HTTP/1.1 200 OK", r#"{"code":200,"data":{"entrutsCur":[]}}"#)
            } else if raw.starts_with("GET /v1/order/matchresults") {
                if raw.contains("eth_usdt") {
                    (
                        "HTTP/1.1 200 OK",
                        r#"{"code":200,"data":{"matchResults":[{"id":301,"orderId":88009,"clientOrderId":"hccidfilled","filledAmount":"1.25","filledPrice":"3100.0","fees":"0.00125"}]}}"#,
                    )
                } else {
                    ("HTTP/1.1 200 OK", r#"{"code":200,"data":{"matchResults":[]}}"#)
                }
            } else if raw.starts_with("GET /api/v1/perpetual/") {
                ("HTTP/1.1 200 OK", r#"{"code":200,"data":{"list":[]}}"#)
            } else {
                ("HTTP/1.1 404 Not Found", r#"{"code":404}"#)
            };
            let resp = format!(
                "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });

    let base_url = format!("http://{}", addr);
    let (exec, _, vault) = build_test_live_executor(&base_url);
    vault.update(UpdateCredentialsPayload {
        hyperliquid_key: Some("0x1111222233334444555566667777888899990000".into()),
        hyperliquid_secret: Some(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
        ),
        ..Default::default()
    });

    let sent_3s_ago = Utc::now().timestamp_millis() - 3_000;
    for (ex, inst) in [
        (ExchangeId::Binance, InstrumentType::Spot),
        (ExchangeId::Okx, InstrumentType::Perp),
        (ExchangeId::Bybit, InstrumentType::Spot),
        (ExchangeId::Hyperliquid, InstrumentType::Perp),
        (ExchangeId::Astralx, InstrumentType::Spot),
        (ExchangeId::Hotcoin, InstrumentType::Spot),
        (ExchangeId::Hotcoin, InstrumentType::Perp),
    ] {
        let req = OrderRequest {
            client_order_id: format!("lag3s{}01", ex.as_str()),
            exchange: ex,
            symbol: "BTC/USDT".into(),
            instrument: inst,
            side: Side::Buy,
            order_type: OrderType::IocLimit,
            quantity: dec!(0.1),
            limit_price: Some(dec!(95000)),
            decision_expected_price: None,
            is_rollback: false,
            reduce_only: false,
            effective_leverage: Decimal::ONE,
        };
        let prog = exec
            .reconcile_ambiguous_order(&req, sent_3s_ago)
            .await
            .unwrap_or_else(|| panic!("{ex} {:?} must return progress within 3s lag window", inst));
        assert_eq!(prog.filled_qty, Decimal::ZERO);
        assert!(
            !prog.is_terminal,
            "{} {:?} MUST remain Ambiguous (is_terminal=false) within 3s of sent_at_ms",
            ex, inst
        );
    }

    // Hotcoin Spot 仅凭 clientOrderId 从 matchresults 找回真实成交，且全程零调用漏传 id 的 `/v1/order/detailById`
    let hc_filled = exec
        .reconcile_ambiguous_order(
            &OrderRequest {
                client_order_id: "hccidfilled".into(),
                exchange: ExchangeId::Hotcoin,
                symbol: "ETH/USDT".into(),
                instrument: InstrumentType::Spot,
                side: Side::Buy,
                order_type: OrderType::IocLimit,
                quantity: dec!(1.25),
                limit_price: Some(dec!(3100)),
                decision_expected_price: None,
                is_rollback: false,
                reduce_only: false,
                effective_leverage: Decimal::ONE,
            },
            sent_3s_ago,
        )
        .await
        .expect("hotcoin spot matchresults recovery");
    assert_eq!(hc_filled.filled_qty, dec!(1.25));
    assert_eq!(hc_filled.avg_fill_price, dec!(3100));
    assert_eq!(hc_filled.reported_fee_asset.as_deref(), Some("ETH"));
    assert!(
        !captured
            .lock()
            .iter()
            .any(|r| r.contains("/v1/order/detailById")),
        "Hotcoin reconcile without order_id MUST NEVER call /v1/order/detailById"
    );
}

/// 对抗性回归 4：Kill-Switch 全量撤单（AstralX 现货+永续、Hotcoin 配置外币对现货+永续、OKX >100 单分页 + `sCode != "0"` 报错）
/// 与六所提币权限探测 Fail-Closed 校验。
#[tokio::test]
async fn kill_switch_cancel_all_spot_perp_okx_125_pagination_scode_and_withdraw_probe_fail_closed()
{
    use crate::execution::live::{
        verify_exchange_credentials_with_endpoints, VenueVerifyEndpoints, WalletBalanceQuery,
    };
    use crate::execution::venues::hyperliquid_signer::HyperliquidEip712Signer;

    let okx_page_calls = Arc::new(AtomicUsize::new(0));
    let okx_page_srv = okx_page_calls.clone();
    let (base_url, captured) = spawn_mock_http_server(move |raw| {
        if raw.starts_with("GET /openapi/openOrders") {
            r#"{"code":0,"data":[{"symbol":"BTCUSDT","orderId":"ax-sp-1"}]}"#.to_string()
        } else if raw.starts_with("GET /openapi/contract/openOrders") {
            r#"{"code":0,"data":[{"symbol":"ETHUSDT","orderId":"ax-pp-2"}]}"#.to_string()
        } else if raw.starts_with("POST /openapi/spot/order/cancel")
            || raw.starts_with("POST /openapi/contract/cancelOrder")
        {
            r#"{"code":0,"msg":"ok"}"#.to_string()
        } else if raw.starts_with("GET /v1/balance") {
            // 冻结了未在 cfg.symbols 配置的 DOGE 现货！
            r#"{"code":200,"data":{"wallet":[{"shortName":"DOGE","free":"10","frozen":"500"}]}}"#
                .to_string()
        } else if raw.starts_with("GET /v1/common/symbols") {
            r#"{"code":200,"data":[{"symbol":"doge_usdt"}]}"#.to_string()
        } else if raw.starts_with("GET /v1/order/entrust") {
            if raw.contains("symbol=doge_usdt") {
                r#"{"code":200,"data":{"entrutsCur":[{"id":701,"symbol":"doge_usdt"}]}}"#.to_string()
            } else {
                r#"{"code":200,"data":{"entrutsCur":[]}}"#.to_string()
            }
        } else if raw.starts_with("POST /v1/order/cancel") {
            r#"{"code":200,"msg":"success"}"#.to_string()
        } else if raw.starts_with("GET /api/v1/perpetual/orders") {
            r#"{"code":200,"data":{"list":[]}}"#.to_string()
        } else if raw.starts_with("GET /api/v1/perpetual/products?")
            || raw.starts_with("GET /api/v1/perpetual/products ")
        {
            // 未在 cfg.symbols 配置的 xrpusdt 永续合约
            r#"{"code":200,"data":[{"code":"xrpusdt"}]}"#.to_string()
        } else if raw.starts_with("GET /api/v1/perpetual/products/xrpusdt/orders") {
            r#"{"code":200,"data":{"list":[{"orderId":"hc-perp-808","contractCode":"xrpusdt"}]}}"#
                .to_string()
        } else if raw.starts_with("POST /api/v1/perpetual/products/xrpusdt/cancel-order") {
            r#"{"code":200}"#.to_string()
        } else if raw.starts_with("GET /api/v5/trade/orders-pending") {
            let n = okx_page_srv.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                let items: Vec<String> = (1..=100)
                    .map(|i| format!(r#"{{"instId":"BTC-USDT-SWAP","ordId":"okx-ord-{i}"}}"#))
                    .collect();
                format!(r#"{{"code":"0","data":[{}]}}"#, items.join(","))
            } else if n == 1 {
                let items: Vec<String> = (101..=125)
                    .map(|i| format!(r#"{{"instId":"ETH-USDT","ordId":"okx-ord-{i}"}}"#))
                    .collect();
                format!(r#"{{"code":"0","data":[{}]}}"#, items.join(","))
            } else {
                r#"{"code":"0","data":[]}"#.to_string()
            }
        } else if raw.starts_with("POST /api/v5/trade/cancel-batch-orders") {
            let body_part = raw.split("\r\n\r\n").nth(1).unwrap_or("[]");
            let arr: serde_json::Value = serde_json::from_str(body_part).unwrap_or_default();
            let mut out = Vec::new();
            if let Some(list) = arr.as_array() {
                for it in list {
                    let oid = it["ordId"].as_str().unwrap_or_default();
                    if oid == "okx-ord-113" {
                        out.push(format!(
                            r#"{{"ordId":"{oid}","sCode":"51400","sMsg":"Order already canceled or rejected"}}"#
                        ));
                    } else {
                        out.push(format!(r#"{{"ordId":"{oid}","sCode":"0","sMsg":""}}"#));
                    }
                }
            }
            format!(r#"{{"code":"0","data":[{}]}}"#, out.join(","))
        } else if raw.starts_with("GET /api/v3/account") {
            r#"{"balances":[{"asset":"USDT","free":"1000","locked":"0"}]}"#.to_string()
        } else if raw.starts_with("GET /fapi/v2/balance") {
            r#"[{"asset":"USDT","balance":"500"}]"#.to_string()
        } else if raw.starts_with("GET /sapi/v1/account/apiRestrictions") {
            // 故意返回缺少 enableWithdrawals 的空 JSON 验证 Fail-Closed！
            r#"{}"#.to_string()
        } else if raw.starts_with("GET /api/v5/account/balance") {
            r#"{"code":"0","data":[{"totalEq":"1000","details":[{"ccy":"USDT","eq":"1000"}]}]}"#
                .to_string()
        } else if raw.starts_with("GET /api/v5/account/config") {
            r#"{"code":"0","data":[{"perm":"read_only,trade,withdraw"}]}"#.to_string()
        } else if raw.starts_with("GET /v5/account/wallet-balance") {
            r#"{"retCode":0,"result":{"list":[{"totalEquity":"1000","coin":[{"coin":"USDT","equity":"1000"}]}]}}"#
                .to_string()
        } else if raw.starts_with("GET /v5/user/query-api") {
            r#"{"retCode":0,"result":{"permissions":{"ContractTrade":["Order"],"Wallet":["AccountTransfer","Withdraw"]}}}"#
                .to_string()
        } else if raw.starts_with("POST /info") {
            if raw.contains("extraAgents") {
                let master_signer = HyperliquidEip712Signer::from_private_key_hex(
                    "1111111111111111111111111111111111111111111111111111111111111111",
                )
                .unwrap();
                format!(
                    r#"[{{"name":"bot","address":"{}","validUntil":4102444800000}}]"#,
                    master_signer.address_hex()
                )
            } else if raw.contains("spotClearinghouseState") {
                r#"{"balances":[]}"#.to_string()
            } else {
                r#"{"marginSummary":{"accountValue":"1000"},"assetPositions":[]}"#.to_string()
            }
        } else {
            r#"{"code":0,"data":[]}"#.to_string()
        }
    })
    .await;

    let (exec, _, _) = build_test_live_executor(&base_url);

    // 1. AstralX 同时撤除 Spot + Perp
    let ax_rep = exec
        .cancel_all_open_orders_checked(Some(ExchangeId::Astralx), None)
        .await
        .expect("astralx spot+perp cancel");
    assert_eq!(ax_rep.canceled, 2);
    assert!(captured
        .lock()
        .iter()
        .any(|r| r.starts_with("POST /openapi/spot/order/cancel")));
    assert!(captured
        .lock()
        .iter()
        .any(|r| r.starts_with("POST /openapi/contract/cancelOrder")));

    // 2. Hotcoin 同时撤除配置列表外的 Spot (`doge_usdt`) + Perp (`xrpusdt`)
    let hc_rep = exec
        .cancel_all_open_orders_checked(Some(ExchangeId::Hotcoin), None)
        .await
        .expect("hotcoin spot+perp cancel");
    assert_eq!(hc_rep.canceled, 2);
    assert!(captured
        .lock()
        .iter()
        .any(|r| r.starts_with("POST /v1/order/cancel") && r.contains("id=701")));
    assert!(captured
        .lock()
        .iter()
        .any(|r| r.starts_with("POST /api/v1/perpetual/products/xrpusdt/cancel-order")));

    // 3. OKX >100 单循环分页（125 单）且逐笔校验 `sCode == "0"`（第 113 单 `sCode=51400` 必须显式计入失败并返回 Err）
    let okx_err = exec
        .cancel_all_open_orders_checked(Some(ExchangeId::Okx), None)
        .await
        .expect_err("OKX sCode != 0 must surface explicit Err(CancelAllOrdersReport)");
    assert_eq!(okx_err.canceled, 124);
    assert_eq!(okx_err.failed, 1);
    assert!(okx_err.errors[0].contains("okx-ord-113") && okx_err.errors[0].contains("51400"));

    // 4. 提币权限 Fail-Closed 核验（Binance 缺失字段 Fail-Closed、OKX perm 含 withdraw、Bybit Wallet 含 Withdraw、Hyperliquid L1 主钥）
    let eps = VenueVerifyEndpoints::all_pointing_to(&base_url);
    let bn_verify = verify_exchange_credentials_with_endpoints(
        &exec.client,
        &WalletBalanceQuery {
            exchange: ExchangeId::Binance,
            is_testnet: false,
            api_key: "bn_k",
            api_secret: TEST_SECRET_HEX,
            passphrase: "",
            clock_offset_ms: 0,
        },
        &eps,
    )
    .await;
    assert!(bn_verify.authenticated);
    assert!(
        bn_verify.withdraw_enabled_warning,
        "Missing enableWithdrawals field on Binance MUST fail closed as withdraw_enabled_warning=true"
    );

    let okx_verify = verify_exchange_credentials_with_endpoints(
        &exec.client,
        &WalletBalanceQuery {
            exchange: ExchangeId::Okx,
            is_testnet: false,
            api_key: "okx_k",
            api_secret: TEST_SECRET_HEX,
            passphrase: "p",
            clock_offset_ms: 0,
        },
        &eps,
    )
    .await;
    assert!(okx_verify.authenticated && okx_verify.withdraw_enabled_warning);

    let byb_verify = verify_exchange_credentials_with_endpoints(
        &exec.client,
        &WalletBalanceQuery {
            exchange: ExchangeId::Bybit,
            is_testnet: false,
            api_key: "byb_k",
            api_secret: TEST_SECRET_HEX,
            passphrase: "",
            clock_offset_ms: 0,
        },
        &eps,
    )
    .await;
    assert!(byb_verify.authenticated && byb_verify.withdraw_enabled_warning);

    let master_priv = "1111111111111111111111111111111111111111111111111111111111111111";
    let master_addr = HyperliquidEip712Signer::from_private_key_hex(master_priv)
        .unwrap()
        .address_hex()
        .to_string();
    let hl_master_verify = verify_exchange_credentials_with_endpoints(
        &exec.client,
        &WalletBalanceQuery {
            exchange: ExchangeId::Hyperliquid,
            is_testnet: false,
            api_key: &master_addr,
            api_secret: master_priv,
            passphrase: "",
            clock_offset_ms: 0,
        },
        &eps,
    )
    .await;
    assert!(hl_master_verify.authenticated);
    assert!(
        hl_master_verify.withdraw_enabled_warning,
        "Hyperliquid L1 master private key (derived addr == master addr) MUST trigger withdraw_enabled_warning"
    );
}
