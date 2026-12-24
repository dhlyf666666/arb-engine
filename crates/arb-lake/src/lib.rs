//! `arb-lake`：列式盘口录制、精确金融定点 Arrow/Parquet 编码、碎文件合并与纯 Rust 阿里云 OSS 归档引擎。
//! 物理隔离红线：零 SQL 驱动、零 `arb-oms`、零 `arb-security` 交易密钥库依赖。

pub mod archiver;
pub mod oss_client;
pub mod public_history;
pub mod schema;
pub mod spooler;

pub use archiver::{
    inspect_parquet_rows, probe_filesystem_used_pct, ArchiverCycleReport, LakeArchiver,
};
pub use oss_client::{compute_crc64_ecma_decimal, sha256_hex_bytes, OssClient, OssConfig, OssUploadReceipt};
pub use public_history::{
    HistoryHarvestConfig, HistoryHarvestReport, PublicHistoryHarvester, DEFAULT_HARVEST_COINS,
};
pub use schema::{
    build_market_aux_schema, build_orderbook_l2_schema, build_trade_outcomes_schema,
    decimal_to_scaled_i64, decode_orderbook_snapshots_from_parquet, encode_market_aux_batch,
    encode_orderbook_batch, encode_trade_outcomes_batch, scaled_i64_to_decimal,
    MarketAuxTapeRow, OrderBookTapeRow, TradeOutcomeTapeRow, BPS_SCALE_1E4, FIXED_SCALE_1E8,
    L2_BOOK_LEVELS,
};
pub use spooler::{write_parquet_atomically, MarketTapeSpooler, SpoolerConfig};
