//! `arb-lake` 广域性质测试与确定性故障注入集成测试：
//! 1. 定点 `orderbook_l2` 精确无损往返守恒 + 交叉盘/非正价格 Fail-Closed + BBO 50ms 节流/价变放行；
//! 2. `feature_store` 碎文件合并总行数 100% 守恒；
//! 3. 本地 Mock OSS HTTP 服务全链路：SigV4 签名头 + `If-None-Match: "*"` + ECS RAM Role STS 动态拉取 +
//!    CRC64 匹配验签 + Pre-Signed GET 直链 + CRC64 篡改故障注入 Fail-Closed + 三级磁盘水位熔断。

use std::collections::HashMap;
use std::fs::{self, File};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, put};
use axum::{Json, Router};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::net::TcpListener;

use arb_lake::{
    compute_crc64_ecma_decimal, inspect_parquet_rows, scaled_i64_to_decimal,
    write_parquet_atomically, LakeArchiver, MarketTapeSpooler, OssClient, OssConfig, SpoolerConfig,
};
use arb_types::{DiskWatermarkState, ExchangeId, FeedSource, InstrumentType, OrderBookSnapshot, PriceLevel};

fn make_book(
    symbol: &str,
    bid: Decimal,
    ask: Decimal,
    levels: usize,
    ts_ms: i64,
) -> OrderBookSnapshot {
    let bids = (0..levels)
        .map(|i| PriceLevel::new(bid - Decimal::from(i as i64) * dec!(0.01), dec!(1.5)))
        .collect();
    let asks = (0..levels)
        .map(|i| PriceLevel::new(ask + Decimal::from(i as i64) * dec!(0.01), dec!(2.25)))
        .collect();
    OrderBookSnapshot {
        exchange: ExchangeId::Binance,
        symbol: symbol.to_string(),
        instrument: InstrumentType::Perp,
        bids,
        asks,
        timestamp_ms: ts_ms,
        sequence: 101,
        source: FeedSource::LiveWs,
    }
}

#[test]
fn fixed_point_orderbook_l2_roundtrip_and_bbo_throttle_invariants() {
    let tmp = std::env::temp_dir().join(format!("arb_lake_rt_{}", uuid::Uuid::new_v4()));
    let cfg = SpoolerConfig::production(tmp.clone(), "dn-test".to_string(), "ap-northeast-1".to_string());
    let spooler = MarketTapeSpooler::start(cfg).unwrap();

    // 1. 极小价格币对 (PEPE 级别 8 位小数) 与极高价格 (BTC 级别) 精确往返
    assert!(spooler.try_record_orderbook(
        &make_book("PEPE/USDT", dec!(0.00001234), dec!(0.00001235), 1, 1_780_000_000_000),
        1_780_000_000_000_000,
    ));
    // 同价位 10ms 后重复 BBO 必须被 50ms 节流器抑制
    assert!(!spooler.try_record_orderbook(
        &make_book("PEPE/USDT", dec!(0.00001234), dec!(0.00001235), 1, 1_780_000_000_010),
        1_780_000_000_010_000,
    ));
    // 仅 12ms 后价格跳变必须立即 0ms 放行
    assert!(spooler.try_record_orderbook(
        &make_book("PEPE/USDT", dec!(0.00001236), dec!(0.00001237), 1, 1_780_000_000_022),
        1_780_000_000_022_000,
    ));
    // 交叉盘 (bid >= ask) 必须 Fail-Closed 拒收
    assert!(!spooler.try_record_orderbook(
        &make_book("BTC/USDT", dec!(95000.50), dec!(95000.10), 1, 1_780_000_000_030),
        1_780_000_000_030_000,
    ));
    // 多档深度 (50 档输入 -> Top-20 离散列 + 原始档位数 50 + 单调基点累计流动性剖面)
    assert!(spooler.try_record_orderbook(
        &make_book("BTC/USDT", dec!(105000.50), dec!(105000.75), 50, 1_780_000_000_040),
        1_780_000_000_040_000,
    ));

    let sealed_cnt = spooler.flush_and_seal_all().unwrap();
    assert_eq!(sealed_cnt, 1);
    assert_eq!(spooler.recorded_book_frames_total(), 3);
    assert_eq!(spooler.dropped_tape_frames_total(), 1);

    let ob_dir = tmp.join("orderbook_l2");
    let file_path = fs::read_dir(&ob_dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|ext| ext == "parquet"))
        .expect("sealed parquet exists");

    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&file_path).unwrap())
        .unwrap()
        .build()
        .unwrap();
    let batch = reader.into_iter().next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 3);
    assert_eq!(batch.num_columns(), 97);

    let bid0 = batch.column_by_name("bid_px_0_e8").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(scaled_i64_to_decimal(bid0.value(0), 8), dec!(0.00001234));
    assert_eq!(scaled_i64_to_decimal(bid0.value(2), 8), dec!(105000.50));
    let raw_bids = batch
        .column_by_name("raw_bid_levels")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::Int32Array>()
        .unwrap();
    assert_eq!(raw_bids.value(2), 50);
    let b10 = batch.column_by_name("bid_notional_10bps_e8").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(2);
    let b25 = batch.column_by_name("bid_notional_25bps_e8").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(2);
    let b50 = batch.column_by_name("bid_notional_50bps_e8").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(2);
    let b100 = batch.column_by_name("bid_notional_100bps_e8").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(2);
    assert!(b10 > 0 && b10 <= b25 && b25 <= b50 && b50 <= b100);

    // 验证 decode_orderbook_snapshots_from_parquet 无损解码 Top-20 订单簿与文件 SHA-256
    let (file_sha, decoded) = arb_lake::decode_orderbook_snapshots_from_parquet(&file_path).unwrap();
    assert_eq!(file_sha.len(), 64);
    assert_eq!(decoded.len(), 3);
    assert_eq!(decoded[0].symbol, "PEPE/USDT");
    assert_eq!(decoded[0].best_bid().unwrap().price, dec!(0.00001234));
    assert_eq!(decoded[2].bids.len(), 20);
    assert_eq!(decoded[2].asks.len(), 20);
    assert_eq!(decoded[2].best_bid().unwrap().price, dec!(105000.50));

    let _ = fs::remove_dir_all(&tmp);
}

#[derive(Clone)]
struct MockOssState {
    corrupt_crc: Arc<AtomicBool>,
    put_hits: Arc<AtomicUsize>,
    head_hits: Arc<AtomicUsize>,
    sts_hits: Arc<AtomicUsize>,
    saw_if_none_match: Arc<AtomicBool>,
    saw_sigv4: Arc<AtomicBool>,
    objects: Arc<Mutex<HashMap<String, (u64, String)>>>,
}

async fn mock_sts(State(st): State<MockOssState>) -> impl IntoResponse {
    st.sts_hits.fetch_add(1, Ordering::Relaxed);
    Json(serde_json::json!({
        "AccessKeyId": "STS.MOCK_KEY_ID",
        "AccessKeySecret": "MOCK_KEY_SECRET",
        "SecurityToken": "MOCK_SECURITY_TOKEN",
        "Expiration": "2099-01-01T00:00:00Z"
    }))
}

async fn mock_oss_head(
    State(st): State<MockOssState>,
    axum::extract::Path((_bucket, key)): axum::extract::Path<(String, String)>,
) -> impl IntoResponse {
    st.head_hits.fetch_add(1, Ordering::Relaxed);
    let stored = st.objects.lock().unwrap().get(&key).cloned();
    match stored {
        Some((size, crc)) => (
            StatusCode::OK,
            [
                ("content-length", size.to_string()),
                ("x-oss-hash-crc64ecma", crc),
            ],
            "",
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn mock_oss_put(
    State(st): State<MockOssState>,
    axum::extract::Path((_bucket, key)): axum::extract::Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    st.put_hits.fetch_add(1, Ordering::Relaxed);
    if headers.get("if-none-match").is_some() {
        st.saw_if_none_match.store(true, Ordering::Relaxed);
    }
    if headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|a| a.starts_with("AWS4-HMAC-SHA256 "))
    {
        st.saw_sigv4.store(true, Ordering::Relaxed);
    }
    let crc = if st.corrupt_crc.load(Ordering::Relaxed) {
        "99999999999999".to_string()
    } else {
        let valid_crc = compute_crc64_ecma_decimal(&body);
        st.objects
            .lock()
            .unwrap()
            .insert(key, (body.len() as u64, valid_crc.clone()));
        valid_crc
    };
    (StatusCode::OK, [("x-oss-hash-crc64ecma", crc)], "")
}

#[tokio::test]
async fn archiver_compaction_oss_crc64_fail_closed_and_three_tier_watermark() {
    let st = MockOssState {
        corrupt_crc: Arc::new(AtomicBool::new(false)),
        put_hits: Arc::new(AtomicUsize::new(0)),
        head_hits: Arc::new(AtomicUsize::new(0)),
        sts_hits: Arc::new(AtomicUsize::new(0)),
        saw_if_none_match: Arc::new(AtomicBool::new(false)),
        saw_sigv4: Arc::new(AtomicBool::new(false)),
        objects: Arc::new(Mutex::new(HashMap::new())),
    };
    let app = Router::new()
        .route("/ram/:role", get(mock_sts))
        .route("/:bucket/*key", put(mock_oss_put).head(mock_oss_head))
        .with_state(st.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let tmp = std::env::temp_dir().join(format!("arb_lake_oss_{}", uuid::Uuid::new_v4()));
    let fs_dir = tmp.join("feature_store");
    fs::create_dir_all(&fs_dir).unwrap();

    // 生成 2 个碎文件，验证合并后行数严格守恒 (3 + 4 = 7)
    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Int64, false),
        Field::new("sym", DataType::Utf8, false),
    ]));
    for (idx, cnt) in [(1, 3usize), (2, 4usize)] {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values((0..cnt).map(|i| 1_780_000_000 + i as i64))),
                Arc::new(StringArray::from_iter_values(vec!["BTC/USDT"; cnt])),
            ],
        )
        .unwrap();
        let p = fs_dir.join(format!("features_2026-12-19_part_{idx:06}.parquet"));
        write_parquet_atomically(&p, &schema, &batch).unwrap();
    }

    let spooler = MarketTapeSpooler::start(SpoolerConfig::production(
        tmp.clone(),
        "dn-tyo-01".to_string(),
        "ap-northeast-1".to_string(),
    ))
    .unwrap();
    assert!(spooler.try_record_orderbook(
        &make_book("ETH/USDT", dec!(3400.00), dec!(3400.10), 5, 1_780_000_001_000),
        1_780_000_001_000_000,
    ));
    spooler.flush_and_seal_all().unwrap();

    let oss = OssClient::new(OssConfig {
        enabled: true,
        endpoint: format!("http://{addr}"),
        region: "ap-northeast-1".to_string(),
        bucket: "arb-test-lake".to_string(),
        prefix: "v1".to_string(),
        ram_role: Some("ArbDataNodeRole".to_string()),
        metadata_url: format!("http://{addr}/ram"),
        access_key_id: None,
        access_key_secret: None,
        security_token: None,
        max_upload_mbps: 128,
    })
    .unwrap();
    let archiver = LakeArchiver::new(
        tmp.clone(),
        "ap-northeast-1".to_string(),
        "dn-tyo-01".to_string(),
        oss.clone(),
        Some(spooler.clone()),
    )
    .unwrap();

    // 1. 注入 CRC64 篡改故障：必须 Fail-Closed 且保留本地文件不淘汰
    st.corrupt_crc.store(true, Ordering::Relaxed);
    archiver.set_disk_used_pct_override(Some(dec!(78.0)));
    let bad_rep = archiver.run_cycle(1_780_000_010_000).await;
    assert_eq!(bad_rep.compacted_groups, 1);
    assert_eq!(bad_rep.uploaded_objects, 0);
    assert!(bad_rep.upload_errors >= 2);
    assert_eq!(bad_rep.evicted_files, 0, "未验签文件严禁被水位淘汰删除");

    // 验证碎文件合并总行数严格守恒 = 7
    let merged_path = fs_dir.join("features_2026-12-19_compacted_ap-northeast-1_dn-tyo-01.parquet");
    assert_eq!(inspect_parquet_rows(&merged_path).unwrap().0, 7);

    // 2. 恢复 CRC64 正常：应上传成功、STS 动态拉取生效、78% 水位自动提前回收已验签 orderbook_l2 但保留 feature_store
    st.corrupt_crc.store(false, Ordering::Relaxed);
    let ok_rep = archiver.run_cycle(1_780_000_020_000).await;
    assert_eq!(ok_rep.upload_errors, 0, "unexpected errors: {ok_rep:?}");
    assert_eq!(ok_rep.uploaded_objects, 2);
    assert_eq!(ok_rep.evicted_files, 1, "78% 水位必须提前淘汰已验签 orderbook_l2");
    assert!(merged_path.exists(), "feature_store 14 天热滑窗不得在 78% 水位被提前删除");
    assert!(!st.saw_if_none_match.load(Ordering::Relaxed), "Aliyun OSS rejects If-None-Match header");
    assert!(st.head_hits.load(Ordering::Relaxed) >= 2, "pre-flight HEAD must guard immutable PUT");
    assert!(st.saw_sigv4.load(Ordering::Relaxed));
    assert_eq!(st.sts_hits.load(Ordering::Relaxed), 1, "STS Token 应缓存在内存中避免每次请求重复拉取");

    // 3. 注入 88% 高水位：必须立刻触发 CriticalPauseTape 并拒绝新盘口帧
    archiver.set_disk_used_pct_override(Some(dec!(88.0)));
    let crit_rep = archiver.run_cycle(1_780_000_030_000).await;
    assert_eq!(crit_rep.watermark_state, DiskWatermarkState::CriticalPauseTape);
    assert!(spooler.is_orderbook_tape_paused());
    assert!(!spooler.try_record_orderbook(
        &make_book("SOL/USDT", dec!(180.0), dec!(180.1), 5, 1_780_000_031_000),
        1_780_000_031_000_000,
    ));

    // 4. Pre-Signed GET URL 与阿里云 CRC-64/XZ 官方标准测试向量校验
    assert_eq!(
        compute_crc64_ecma_decimal(b"123456789"),
        "11051210869376104954",
        "Aliyun OSS x-oss-hash-crc64ecma must match CRC-64/XZ (0x995DC9BBDF1939FA)"
    );
    let presigned = oss
        .presign_get_url("v1/dataset=feature_store/region=ap-northeast-1/dt=2026-12-19/sample.parquet", 60)
        .await
        .unwrap();
    assert!(presigned.contains("X-Amz-Algorithm=AWS4-HMAC-SHA256"));
    assert!(presigned.contains("X-Amz-Expires=60"));
    assert!(presigned.contains("X-Amz-Signature="));

    srv.abort();
    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn aliyun_oss_virtual_hosted_presign_url_format() {
    let oss = OssClient::new(OssConfig {
        enabled: true,
        endpoint: "https://s3.oss-ap-northeast-1.aliyuncs.com".to_string(),
        region: "ap-northeast-1".to_string(),
        bucket: "arb-market".to_string(),
        prefix: "v1".to_string(),
        ram_role: None,
        metadata_url: String::new(),
        access_key_id: Some("TEST_AK".to_string()),
        access_key_secret: Some("TEST_SK".to_string()),
        security_token: None,
        max_upload_mbps: 16,
    })
    .unwrap();
    let url = oss
        .presign_get_url(
            "v1/dataset=orderbook_l2/region=ap-northeast-1/dt=2026-12-19/sample.parquet",
            60,
        )
        .await
        .unwrap();
    assert!(
        url.starts_with("https://arb-market.s3.oss-ap-northeast-1.aliyuncs.com/v1/dataset%3Dorderbook_l2/"),
        "unexpected virtual-hosted URL: {url}"
    );
    assert!(!url.contains(".aliyuncs.com/arb-market/"));
}

#[tokio::test]
async fn real_local_disk_statvfs_returns_valid_percentage_without_override() {
    use arb_lake::probe_filesystem_used_pct;

    let tmp = std::env::temp_dir().join(format!("arb_lake_statvfs_{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(&tmp).unwrap();

    let direct_pct = probe_filesystem_used_pct(&tmp).expect("real libc::statvfs must succeed on local disk");
    assert!(
        direct_pct > Decimal::ZERO && direct_pct < dec!(100),
        "real statvfs disk used pct must satisfy 0% < pct < 100%, got {direct_pct}"
    );

    let oss = OssClient::new(OssConfig {
        enabled: false,
        endpoint: String::new(),
        region: "ap-southeast-1".to_string(),
        bucket: String::new(),
        prefix: "v1".to_string(),
        ram_role: None,
        metadata_url: String::new(),
        access_key_id: None,
        access_key_secret: None,
        security_token: None,
        max_upload_mbps: 16,
    })
    .unwrap();
    let archiver = LakeArchiver::new(
        tmp.clone(),
        "ap-southeast-1".to_string(),
        "dn-sg-01".to_string(),
        oss,
        None,
    )
    .unwrap();
    // 绝不调用 set_disk_used_pct_override，直接走真实系统调用
    let rep = archiver.run_cycle(1_780_000_000_000).await;
    assert!(
        rep.disk_used_pct > Decimal::ZERO && rep.disk_used_pct < dec!(100),
        "archiver real statvfs cycle reported invalid pct: {}",
        rep.disk_used_pct
    );

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn secondary_compaction_preserves_existing_compacted_rows_without_overwrite() {
    let tmp = std::env::temp_dir().join(format!("arb_lake_recompact_{}", uuid::Uuid::new_v4()));
    let fs_dir = tmp.join("feature_store");
    fs::create_dir_all(&fs_dir).unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Int64, false),
        Field::new("sym", DataType::Utf8, false),
    ]));
    let write_part = |idx: usize, rows: usize| {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|i| 1_780_000_000 + (idx as i64) * 100 + i as i64),
                )),
                Arc::new(StringArray::from_iter_values(vec!["BTC/USDT"; rows])),
            ],
        )
        .unwrap();
        let p = fs_dir.join(format!("features_2026-12-19_part_{idx:06}.parquet"));
        write_parquet_atomically(&p, &schema, &batch).unwrap();
    };

    // 第 1 批：3 + 4 = 7 行
    write_part(1, 3);
    write_part(2, 4);

    let oss = OssClient::new(OssConfig {
        enabled: false,
        endpoint: String::new(),
        region: "ap-northeast-1".to_string(),
        bucket: String::new(),
        prefix: "v1".to_string(),
        ram_role: None,
        metadata_url: String::new(),
        access_key_id: None,
        access_key_secret: None,
        security_token: None,
        max_upload_mbps: 16,
    })
    .unwrap();
    let archiver = LakeArchiver::new(
        tmp.clone(),
        "ap-northeast-1".to_string(),
        "dn-tyo-01".to_string(),
        oss,
        None,
    )
    .unwrap();

    let next_day_ms = 1_797_724_800_000; // 2026-12-20 UTC
    assert_eq!(archiver.compact_feature_store_fragments(next_day_ms).unwrap(), 1);
    let merged_path = fs_dir.join("features_2026-12-19_compacted_ap-northeast-1_dn-tyo-01.parquet");
    assert_eq!(inspect_parquet_rows(&merged_path).unwrap().0, 7);

    // 第 2 批迟到碎文件：5 + 6 = 11 行 -> 二次合并必须连同既有 7 行无损归并为 18 行，绝不允许覆盖丢弃前 7 行！
    write_part(3, 5);
    write_part(4, 6);
    assert_eq!(archiver.compact_feature_store_fragments(next_day_ms).unwrap(), 1);
    assert_eq!(inspect_parquet_rows(&merged_path).unwrap().0, 18);

    // 第 3 批单个迟到碎文件：2 行 -> 与既有合并主文件归并为 20 行！
    write_part(5, 2);
    assert_eq!(archiver.compact_feature_store_fragments(next_day_ms).unwrap(), 1);
    assert_eq!(inspect_parquet_rows(&merged_path).unwrap().0, 20);

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn spooler_retains_buffered_batch_on_write_failure_until_flush_succeeds() {
    let tmp = std::env::temp_dir().join(format!("arb_lake_spool_retain_{}", uuid::Uuid::new_v4()));
    let cfg = SpoolerConfig::production(tmp.clone(), "dn-retain".to_string(), "ap-southeast-1".to_string());
    let spooler = MarketTapeSpooler::start(cfg).unwrap();

    for i in 0..4 {
        assert!(spooler.try_record_orderbook(
            &make_book(
                "BTC/USDT",
                dec!(96000) + Decimal::from(i),
                dec!(96001) + Decimal::from(i),
                5,
                1_780_000_000_000 + i * 100,
            ),
            (1_780_000_000_000 + i * 100) * 1_000,
        ));
    }

    // 注入写盘故障：将 orderbook_l2 目录替换为同名普通文件，令封片写盘必然报错
    let ob_dir = tmp.join("orderbook_l2");
    fs::remove_dir_all(&ob_dir).unwrap();
    fs::write(&ob_dir, b"blocked_dir_fault_injection").unwrap();

    assert!(
        spooler.flush_and_seal_all().is_err(),
        "disk write fault must surface error"
    );
    assert_eq!(spooler.sealed_files_total(), 0);

    // 恢复目录后再次调用 flush_and_seal_all：早先 4 行缓冲必须一字不落成功落盘！
    fs::remove_file(&ob_dir).unwrap();
    fs::create_dir_all(&ob_dir).unwrap();
    assert_eq!(spooler.flush_and_seal_all().unwrap(), 1);
    assert_eq!(spooler.sealed_files_total(), 1);

    let sealed_file = fs::read_dir(&ob_dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|ext| ext == "parquet"))
        .expect("recovered parquet file exists");
    assert_eq!(inspect_parquet_rows(&sealed_file).unwrap().0, 4);

    let _ = fs::remove_dir_all(&tmp);
}
