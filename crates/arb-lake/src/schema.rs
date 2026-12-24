//! 列式数据湖（`arb-lake`）精确金融定点 Schema SSOT。
//! 统一定义 `orderbook_l2`、`market_aux` 与 `trade_outcomes` 三类 Arrow/Parquet 强类型表结构，
//! 价格与数量全部使用 `1e8` 定点 `Int64` 编码，空档位显式保留 Arrow Null 位图，杜绝二进制浮点误差与 0 值伪造。

use std::sync::Arc;

use anyhow::{bail, Context, Result};
use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use rust_decimal::Decimal;

use arb_types::{
    ExchangeId, ExecutionReport, FundingRateTick, InstrumentType, OnchainPerpTelemetry,
    OrderBookSnapshot,
};

/// 价格与数量通用定点缩放因子（`1e8`，精确支持 8 位小数）。
pub const FIXED_SCALE_1E8: i64 = 100_000_000;
/// 基点字段缩放因子（`1e4`，精确支持 0.0001 bps）。
pub const BPS_SCALE_1E4: i64 = 10_000;
/// `orderbook_l2` 扁平化保存的单边离散深度档位数（面向 DeepLOB / Transformer LOB 建模）。
pub const L2_BOOK_LEVELS: usize = 20;
/// 连续基点带宽累计流动性剖面档位（单位：bps）。
pub const LIQUIDITY_BAND_BPS: [i64; 4] = [10, 25, 50, 100];

/// 将精确十进制 `Decimal` 按指定缩放因子无损转为 `Int64`（越界立即报错 Fail-Closed）。
pub fn decimal_to_scaled_i64(value: Decimal, scale: i64) -> Result<i64> {
    let scaled = value
        .checked_mul(Decimal::from(scale))
        .context("Decimal fixed-point multiplication overflow")?
        .trunc();
    let raw: i128 = scaled
        .mantissa()
        .checked_div(10i128.pow(scaled.scale()))
        .context("Decimal fixed-point rescaling overflow")?;
    i64::try_from(raw).context("Fixed-point value exceeds Int64 range")
}

/// 将 `1e8` 定点 `Int64` 精确还原为 `Decimal`（零浮点近似）。
pub fn scaled_i64_to_decimal(raw: i64, scale_dp: u32) -> Decimal {
    Decimal::new(raw, scale_dp)
}

/// 单帧经过正值与非交叉校验的 97 列定点 L2 盘口记录（Top-20 离散档位 + `±10/25/50/100 bps` 全书累计深度剖面）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderBookTapeRow {
    pub recv_ts_us: i64,
    pub exch_ts_ms: i64,
    pub seq_id: i64,
    pub exchange: String,
    pub instrument: String,
    pub symbol: String,
    pub depth_levels: i32,
    pub raw_bid_levels: i32,
    pub raw_ask_levels: i32,
    pub bid_notional_bands_e8: [i64; 4],
    pub ask_notional_bands_e8: [i64; 4],
    pub bid_px_e8: [Option<i64>; L2_BOOK_LEVELS],
    pub bid_qty_e8: [Option<i64>; L2_BOOK_LEVELS],
    pub ask_px_e8: [Option<i64>; L2_BOOK_LEVELS],
    pub ask_qty_e8: [Option<i64>; L2_BOOK_LEVELS],
}

fn compute_liquidity_bands_e8(
    bids: &[arb_types::PriceLevel],
    asks: &[arb_types::PriceLevel],
    mid: Decimal,
) -> Result<([i64; 4], [i64; 4])> {
    let mut bid_sum = [Decimal::ZERO; 4];
    let mut ask_sum = [Decimal::ZERO; 4];
    let bps_denom = Decimal::from(10_000);
    for lvl in bids {
        if lvl.price <= Decimal::ZERO || lvl.quantity <= Decimal::ZERO {
            continue;
        }
        let dist_bps = ((mid - lvl.price) / mid) * bps_denom;
        let notional = lvl.price * lvl.quantity;
        for (i, &band) in LIQUIDITY_BAND_BPS.iter().enumerate() {
            if dist_bps <= Decimal::from(band) {
                bid_sum[i] += notional;
            }
        }
    }
    for lvl in asks {
        if lvl.price <= Decimal::ZERO || lvl.quantity <= Decimal::ZERO {
            continue;
        }
        let dist_bps = ((lvl.price - mid) / mid) * bps_denom;
        let notional = lvl.price * lvl.quantity;
        for (i, &band) in LIQUIDITY_BAND_BPS.iter().enumerate() {
            if dist_bps <= Decimal::from(band) {
                ask_sum[i] += notional;
            }
        }
    }
    let mut bid_out = [0i64; 4];
    let mut ask_out = [0i64; 4];
    for i in 0..4 {
        bid_out[i] = decimal_to_scaled_i64(bid_sum[i], FIXED_SCALE_1E8)?;
        ask_out[i] = decimal_to_scaled_i64(ask_sum[i], FIXED_SCALE_1E8)?;
    }
    Ok((bid_out, ask_out))
}

impl OrderBookTapeRow {
    /// 从内存 `OrderBookSnapshot` 构造定点盘口行；若遇空盘口、非正价格/数量或买卖倒挂交叉盘立即拒收。
    pub fn from_snapshot(book: &OrderBookSnapshot, recv_ts_us: i64) -> Result<Self> {
        let (Some(best_bid), Some(best_ask)) = (book.bids.first(), book.asks.first()) else {
            bail!("empty orderbook rejected for L2 tape");
        };
        if best_bid.price <= Decimal::ZERO
            || best_ask.price <= Decimal::ZERO
            || best_bid.quantity <= Decimal::ZERO
            || best_ask.quantity <= Decimal::ZERO
            || best_bid.price >= best_ask.price
        {
            bail!("crossed or non-positive orderbook rejected for L2 tape");
        }
        let mid = (best_bid.price + best_ask.price) / Decimal::from(2);
        let (bid_notional_bands_e8, ask_notional_bands_e8) =
            compute_liquidity_bands_e8(&book.bids, &book.asks, mid)?;

        let mut bid_px_e8 = [None; L2_BOOK_LEVELS];
        let mut bid_qty_e8 = [None; L2_BOOK_LEVELS];
        let mut ask_px_e8 = [None; L2_BOOK_LEVELS];
        let mut ask_qty_e8 = [None; L2_BOOK_LEVELS];

        let b_cnt = book.bids.len().min(L2_BOOK_LEVELS);
        for (i, lvl) in book.bids.iter().take(b_cnt).enumerate() {
            bid_px_e8[i] = Some(decimal_to_scaled_i64(lvl.price, FIXED_SCALE_1E8)?);
            bid_qty_e8[i] = Some(decimal_to_scaled_i64(lvl.quantity, FIXED_SCALE_1E8)?);
        }
        let a_cnt = book.asks.len().min(L2_BOOK_LEVELS);
        for (i, lvl) in book.asks.iter().take(a_cnt).enumerate() {
            ask_px_e8[i] = Some(decimal_to_scaled_i64(lvl.price, FIXED_SCALE_1E8)?);
            ask_qty_e8[i] = Some(decimal_to_scaled_i64(lvl.quantity, FIXED_SCALE_1E8)?);
        }

        Ok(Self {
            recv_ts_us,
            exch_ts_ms: book.timestamp_ms,
            seq_id: book.sequence.min(i64::MAX as u64) as i64,
            exchange: book.exchange.as_str().to_string(),
            instrument: book.instrument.as_str().to_string(),
            symbol: book.symbol.clone(),
            depth_levels: b_cnt.min(a_cnt) as i32,
            raw_bid_levels: book.bids.len().min(i32::MAX as usize) as i32,
            raw_ask_levels: book.asks.len().min(i32::MAX as usize) as i32,
            bid_notional_bands_e8,
            ask_notional_bands_e8,
            bid_px_e8,
            bid_qty_e8,
            ask_px_e8,
            ask_qty_e8,
        })
    }
}

/// 市场辅助微观数据行（统一覆盖资金费率与 Hyperliquid 链上 OI/预言机遥测）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketAuxTapeRow {
    pub kind: &'static str,
    pub recv_ts_ms: i64,
    pub exch_ts_ms: i64,
    pub exchange: String,
    pub symbol: String,
    pub funding_rate_e8: Option<i64>,
    pub next_funding_ts_ms: Option<i64>,
    pub open_interest_e8: Option<i64>,
    pub oracle_premium_bps_e4: Option<i64>,
    pub impact_spread_bps_e4: Option<i64>,
}

impl MarketAuxTapeRow {
    /// 从资金费率快照构造辅助数据行。
    pub fn from_funding(tick: &FundingRateTick, recv_ts_ms: i64) -> Result<Self> {
        Ok(Self {
            kind: "funding",
            recv_ts_ms,
            exch_ts_ms: tick.timestamp_ms,
            exchange: tick.exchange.as_str().to_string(),
            symbol: tick.symbol.clone(),
            funding_rate_e8: Some(decimal_to_scaled_i64(tick.funding_rate, FIXED_SCALE_1E8)?),
            next_funding_ts_ms: Some(tick.next_funding_time_ms),
            open_interest_e8: None,
            oracle_premium_bps_e4: None,
            impact_spread_bps_e4: None,
        })
    }

    /// 从 Hyperliquid 链上永续遥测快照构造辅助数据行。
    pub fn from_onchain(tel: &OnchainPerpTelemetry, recv_ts_ms: i64) -> Result<Self> {
        let mid = ((tel.impact_bid_price + tel.impact_ask_price) / Decimal::from(2))
            .max(tel.mark_price);
        let impact_spread_bps_e4 = if mid > Decimal::ZERO && tel.impact_ask_price >= tel.impact_bid_price
        {
            let impact_bps =
                ((tel.impact_ask_price - tel.impact_bid_price) / mid) * Decimal::from(10_000);
            Some(decimal_to_scaled_i64(impact_bps, BPS_SCALE_1E4)?)
        } else {
            None
        };
        Ok(Self {
            kind: "hl_onchain",
            recv_ts_ms,
            exch_ts_ms: tel.timestamp_ms,
            exchange: tel.exchange.as_str().to_string(),
            symbol: tel.symbol.clone(),
            funding_rate_e8: Some(decimal_to_scaled_i64(tel.hourly_funding_bps, BPS_SCALE_1E4)?),
            next_funding_ts_ms: None,
            open_interest_e8: Some(decimal_to_scaled_i64(tel.open_interest_base, FIXED_SCALE_1E8)?),
            oracle_premium_bps_e4: Some(decimal_to_scaled_i64(tel.oracle_premium_bps, BPS_SCALE_1E4)?),
            impact_spread_bps_e4,
        })
    }
}

/// 汇聚自全集群 `N` 个无状态 `arb-worker` 的单笔强类型执行归档行。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TradeOutcomeTapeRow {
    pub execution_id: String,
    pub round_trip_id: String,
    pub timestamp_ms: i64,
    pub node_id: String,
    pub instance_id: String,
    pub strategy: String,
    pub execution_role: String,
    pub status: String,
    pub notional_e8: i64,
    pub realized_pnl_e8: i64,
    pub total_fees_e8: i64,
    pub total_latency_us: i64,
    pub legs_microstructure_json: String,
}

impl TradeOutcomeTapeRow {
    /// 从标准 `ExecutionReport` 构造定点化执行归档行。
    pub fn from_report(node_id: &str, report: &ExecutionReport) -> Result<Self> {
        let status = serde_json::to_value(report.status)
            .ok()
            .and_then(|v| v.as_str().map(str::to_string))
            .unwrap_or_else(|| "unknown".to_string());
        let strategy = serde_json::to_value(report.strategy)
            .ok()
            .and_then(|v| v.as_str().map(str::to_string))
            .unwrap_or_else(|| "unknown".to_string());
        let legs_microstructure_json =
            serde_json::to_string(&report.leg_results).unwrap_or_else(|_| "[]".to_string());
        Ok(Self {
            execution_id: report.execution_id.to_string(),
            round_trip_id: report.round_trip_id.to_string(),
            timestamp_ms: report.timestamp_ms,
            node_id: node_id.to_string(),
            instance_id: report
                .execution_instance_id
                .clone()
                .unwrap_or_default(),
            strategy,
            execution_role: report.execution_role.as_str().to_string(),
            status,
            notional_e8: decimal_to_scaled_i64(report.notional_usd, FIXED_SCALE_1E8)?,
            realized_pnl_e8: decimal_to_scaled_i64(report.realized_pnl_usd, FIXED_SCALE_1E8)?,
            total_fees_e8: decimal_to_scaled_i64(report.total_fees_usd, FIXED_SCALE_1E8)?,
            total_latency_us: report.total_latency_us.min(i64::MAX as u64) as i64,
            legs_microstructure_json,
        })
    }
}

/// 构建 97 列扁平定点 `orderbook_l2` Apache Arrow `Schema`（9 列基础/形态 + 8 列基点深度剖面 + 80 列 Top-20）。
pub fn build_orderbook_l2_schema() -> Arc<Schema> {
    let mut fields = Vec::with_capacity(17 + L2_BOOK_LEVELS * 4);
    fields.push(Field::new("recv_ts_us", DataType::Int64, false));
    fields.push(Field::new("exch_ts_ms", DataType::Int64, false));
    fields.push(Field::new("seq_id", DataType::Int64, false));
    fields.push(Field::new("exchange", DataType::Utf8, false));
    fields.push(Field::new("instrument", DataType::Utf8, false));
    fields.push(Field::new("symbol", DataType::Utf8, false));
    fields.push(Field::new("depth_levels", DataType::Int32, false));
    fields.push(Field::new("raw_bid_levels", DataType::Int32, false));
    fields.push(Field::new("raw_ask_levels", DataType::Int32, false));
    for &band in &LIQUIDITY_BAND_BPS {
        fields.push(Field::new(format!("bid_notional_{band}bps_e8"), DataType::Int64, false));
        fields.push(Field::new(format!("ask_notional_{band}bps_e8"), DataType::Int64, false));
    }
    for i in 0..L2_BOOK_LEVELS {
        fields.push(Field::new(format!("bid_px_{i}_e8"), DataType::Int64, true));
        fields.push(Field::new(format!("bid_qty_{i}_e8"), DataType::Int64, true));
    }
    for i in 0..L2_BOOK_LEVELS {
        fields.push(Field::new(format!("ask_px_{i}_e8"), DataType::Int64, true));
        fields.push(Field::new(format!("ask_qty_{i}_e8"), DataType::Int64, true));
    }
    Arc::new(Schema::new(fields))
}

/// 将 `orderbook_l2` 行切片编码为 Arrow `RecordBatch`。
pub fn encode_orderbook_batch(schema: &Arc<Schema>, rows: &[OrderBookTapeRow]) -> Result<RecordBatch> {
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(17 + L2_BOOK_LEVELS * 4);
    cols.push(Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.recv_ts_us))));
    cols.push(Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.exch_ts_ms))));
    cols.push(Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.seq_id))));
    cols.push(Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.exchange.as_str()))));
    cols.push(Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.instrument.as_str()))));
    cols.push(Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.symbol.as_str()))));
    cols.push(Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.depth_levels))));
    cols.push(Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.raw_bid_levels))));
    cols.push(Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.raw_ask_levels))));
    for i in 0..LIQUIDITY_BAND_BPS.len() {
        cols.push(Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.bid_notional_bands_e8[i]))));
        cols.push(Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.ask_notional_bands_e8[i]))));
    }
    for i in 0..L2_BOOK_LEVELS {
        cols.push(Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.bid_px_e8[i]))));
        cols.push(Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.bid_qty_e8[i]))));
    }
    for i in 0..L2_BOOK_LEVELS {
        cols.push(Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.ask_px_e8[i]))));
        cols.push(Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.ask_qty_e8[i]))));
    }
    RecordBatch::try_new(schema.clone(), cols).context("build orderbook_l2 RecordBatch")
}

/// 构建 10 列 `market_aux` Apache Arrow `Schema`。
pub fn build_market_aux_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("kind", DataType::Utf8, false),
        Field::new("recv_ts_ms", DataType::Int64, false),
        Field::new("exch_ts_ms", DataType::Int64, false),
        Field::new("exchange", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("funding_rate_e8", DataType::Int64, true),
        Field::new("next_funding_ts_ms", DataType::Int64, true),
        Field::new("open_interest_e8", DataType::Int64, true),
        Field::new("oracle_premium_bps_e4", DataType::Int64, true),
        Field::new("impact_spread_bps_e4", DataType::Int64, true),
    ]))
}

/// 将 `market_aux` 行切片编码为 Arrow `RecordBatch`。
pub fn encode_market_aux_batch(schema: &Arc<Schema>, rows: &[MarketAuxTapeRow]) -> Result<RecordBatch> {
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.kind))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.recv_ts_ms))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.exch_ts_ms))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.exchange.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.symbol.as_str()))),
        Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.funding_rate_e8))),
        Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.next_funding_ts_ms))),
        Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.open_interest_e8))),
        Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.oracle_premium_bps_e4))),
        Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.impact_spread_bps_e4))),
    ];
    RecordBatch::try_new(schema.clone(), cols).context("build market_aux RecordBatch")
}

/// 构建 13 列 `trade_outcomes` Apache Arrow `Schema`。
pub fn build_trade_outcomes_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("execution_id", DataType::Utf8, false),
        Field::new("round_trip_id", DataType::Utf8, false),
        Field::new("timestamp_ms", DataType::Int64, false),
        Field::new("node_id", DataType::Utf8, false),
        Field::new("instance_id", DataType::Utf8, false),
        Field::new("strategy", DataType::Utf8, false),
        Field::new("execution_role", DataType::Utf8, false),
        Field::new("status", DataType::Utf8, false),
        Field::new("notional_e8", DataType::Int64, false),
        Field::new("realized_pnl_e8", DataType::Int64, false),
        Field::new("total_fees_e8", DataType::Int64, false),
        Field::new("total_latency_us", DataType::Int64, false),
        Field::new("legs_microstructure_json", DataType::Utf8, false),
    ]))
}

/// 将 `trade_outcomes` 行切片编码为 Arrow `RecordBatch`。
pub fn encode_trade_outcomes_batch(
    schema: &Arc<Schema>,
    rows: &[TradeOutcomeTapeRow],
) -> Result<RecordBatch> {
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.execution_id.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.round_trip_id.as_str()))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.timestamp_ms))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.node_id.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.instance_id.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.strategy.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.execution_role.as_str()))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.status.as_str()))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.notional_e8))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.realized_pnl_e8))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.total_fees_e8))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.total_latency_us))),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.legs_microstructure_json.as_str()),
        )),
    ];
    RecordBatch::try_new(schema.clone(), cols).context("build trade_outcomes RecordBatch")
}

/// 辅助函数：构造 `(exchange, instrument, symbol)` 字符串键用于节流器与分区统计。
pub fn market_stream_key(exchange: ExchangeId, instrument: InstrumentType, symbol: &str) -> String {
    format!("{}:{}:{}", exchange.as_str(), instrument.as_str(), symbol)
}

fn parse_lake_exchange(raw: &str) -> Option<ExchangeId> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "binance" => Some(ExchangeId::Binance),
        "okx" => Some(ExchangeId::Okx),
        "bybit" => Some(ExchangeId::Bybit),
        "astralx" => Some(ExchangeId::Astralx),
        "hotcoin" => Some(ExchangeId::Hotcoin),
        "hyperliquid" => Some(ExchangeId::Hyperliquid),
        _ => None,
    }
}

fn parse_lake_instrument(raw: &str) -> Option<InstrumentType> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "spot" => Some(InstrumentType::Spot),
        "perp" | "swap" | "futures" => Some(InstrumentType::Perp),
        _ => None,
    }
}

/// 从已封口的 `orderbook_l2` Parquet 分片解码真实 Top-20 订单簿快照并返回 `(file_sha256_hex, snapshots)`。
/// 仅用于冷启动先验成本表签封与离线研究；遇交叉盘或空盘口自动跳过。
pub fn decode_orderbook_snapshots_from_parquet(
    path: &std::path::Path,
) -> Result<(String, Vec<OrderBookSnapshot>)> {
    use arrow_array::Array;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use sha2::{Digest, Sha256};

    let raw_bytes = std::fs::read(path)
        .with_context(|| format!("read orderbook_l2 parquet '{}'", path.display()))?;
    let file_sha256 = hex::encode(Sha256::digest(&raw_bytes));
    let file = std::fs::File::open(path)
        .with_context(|| format!("open orderbook_l2 parquet '{}'", path.display()))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .with_context(|| format!("parse parquet metadata '{}'", path.display()))?
        .build()
        .with_context(|| format!("build parquet reader '{}'", path.display()))?;

    let mut out = Vec::new();
    for batch_res in reader {
        let batch = batch_res?;
        let exch_ts = batch
            .column_by_name("exch_ts_ms")
            .context("missing exch_ts_ms")?
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("exch_ts_ms must be Int64")?;
        let seq_col = batch
            .column_by_name("seq_id")
            .context("missing seq_id")?
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("seq_id must be Int64")?;
        let ex_col = batch
            .column_by_name("exchange")
            .context("missing exchange")?
            .as_any()
            .downcast_ref::<StringArray>()
            .context("exchange must be Utf8")?;
        let inst_col = batch
            .column_by_name("instrument")
            .context("missing instrument")?
            .as_any()
            .downcast_ref::<StringArray>()
            .context("instrument must be Utf8")?;
        let sym_col = batch
            .column_by_name("symbol")
            .context("missing symbol")?
            .as_any()
            .downcast_ref::<StringArray>()
            .context("symbol must be Utf8")?;

        let mut bid_px_cols = Vec::with_capacity(L2_BOOK_LEVELS);
        let mut bid_qty_cols = Vec::with_capacity(L2_BOOK_LEVELS);
        let mut ask_px_cols = Vec::with_capacity(L2_BOOK_LEVELS);
        let mut ask_qty_cols = Vec::with_capacity(L2_BOOK_LEVELS);
        for i in 0..L2_BOOK_LEVELS {
            bid_px_cols.push(
                batch
                    .column_by_name(&format!("bid_px_{i}_e8"))
                    .and_then(|c| c.as_any().downcast_ref::<Int64Array>()),
            );
            bid_qty_cols.push(
                batch
                    .column_by_name(&format!("bid_qty_{i}_e8"))
                    .and_then(|c| c.as_any().downcast_ref::<Int64Array>()),
            );
            ask_px_cols.push(
                batch
                    .column_by_name(&format!("ask_px_{i}_e8"))
                    .and_then(|c| c.as_any().downcast_ref::<Int64Array>()),
            );
            ask_qty_cols.push(
                batch
                    .column_by_name(&format!("ask_qty_{i}_e8"))
                    .and_then(|c| c.as_any().downcast_ref::<Int64Array>()),
            );
        }

        for row in 0..batch.num_rows() {
            let Some(exchange) = parse_lake_exchange(ex_col.value(row)) else {
                continue;
            };
            let Some(instrument) = parse_lake_instrument(inst_col.value(row)) else {
                continue;
            };
            let symbol = sym_col.value(row).trim().to_ascii_uppercase();
            if symbol.is_empty() {
                continue;
            }
            let mut bids = Vec::with_capacity(L2_BOOK_LEVELS);
            let mut asks = Vec::with_capacity(L2_BOOK_LEVELS);
            for i in 0..L2_BOOK_LEVELS {
                if let (Some(px_arr), Some(qty_arr)) = (bid_px_cols[i], bid_qty_cols[i]) {
                    if !px_arr.is_null(row) && !qty_arr.is_null(row) {
                        let px = px_arr.value(row);
                        let qty = qty_arr.value(row);
                        if px > 0 && qty > 0 {
                            bids.push(arb_types::PriceLevel {
                                price: scaled_i64_to_decimal(px, 8),
                                quantity: scaled_i64_to_decimal(qty, 8),
                            });
                        }
                    }
                }
                if let (Some(px_arr), Some(qty_arr)) = (ask_px_cols[i], ask_qty_cols[i]) {
                    if !px_arr.is_null(row) && !qty_arr.is_null(row) {
                        let px = px_arr.value(row);
                        let qty = qty_arr.value(row);
                        if px > 0 && qty > 0 {
                            asks.push(arb_types::PriceLevel {
                                price: scaled_i64_to_decimal(px, 8),
                                quantity: scaled_i64_to_decimal(qty, 8),
                            });
                        }
                    }
                }
            }
            bids.sort_by_key(|l| std::cmp::Reverse(l.price));
            asks.sort_by_key(|l| l.price);
            let (Some(b0), Some(a0)) = (bids.first(), asks.first()) else {
                continue;
            };
            if b0.price <= Decimal::ZERO || a0.price <= b0.price {
                continue;
            }
            out.push(OrderBookSnapshot {
                exchange,
                symbol,
                instrument,
                bids,
                asks,
                timestamp_ms: exch_ts.value(row),
                sequence: seq_col.value(row).max(0) as u64,
                source: arb_types::FeedSource::LiveWs,
            });
        }
    }
    Ok((file_sha256, out))
}
