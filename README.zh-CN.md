<div align="center">

# ArbitrageOS · `arb-engine`

**纯 Rust 多交易所量化执行、事前硬风控与物理权限隔离集群引擎**

[![arb-engine-ci](https://github.com/dhlyf666666/arb-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/dhlyf666666/arb-engine/actions/workflows/ci.yml)
![Version](https://img.shields.io/badge/version-1.0.0-1d4ed8)
![Rust](https://img.shields.io/badge/rust-2021_edition-ea580c)
![TLS](https://img.shields.io/badge/TLS-pure--Rust_rustls-0f766e)
![Storage](https://img.shields.io/badge/storage-PostgreSQL_%2B_redb_%2B_Arrow%2FParquet-4f46e5)
[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-dc2626)](./LICENSE)

**[English](./README.md)** · **简体中文** · **[前端双控制台 (`arb-console`)](https://github.com/dhlyf666666/arb-console)**

</div>

---

## 目录

1. [项目概览与第一性原理设计](#1-项目概览与第一性原理设计)
2. [支持的交易所与 VIP0 费率矩阵](#2-支持的交易所与-vip0-费率矩阵)
3. [系统架构与编译期物理隔离](#3-系统架构与编译期物理隔离)
4. [`AW3\x01` Wire v3 二进制总线协议与密码学设计](#4-aw3x01-wire-v3-二进制总线协议与密码学设计)
5. [量化策略谱系、成本数学模型与反过拟合门禁](#5-量化策略谱系成本数学模型与反过拟合门禁)
6. [敌对网络 OMS、`OrderFsm` 状态机与崩溃恢复](#6-敌对网络-omsorderfsm-状态机与崩溃恢复)
7. [仓库目录结构](#7-仓库目录结构)
8. [快速开始、CLI 参数手册与分布式部署](#8-快速开始cli-参数手册与分布式部署)
9. [可复现验证与 CI 质量门禁](#9-可复现验证与-ci-质量门禁)
10. [安全模型与运维红线](#10-安全模型与运维红线)
11. [贡献指南与许可证协议](#11-贡献指南与许可证协议)

---

## 1. 项目概览与第一性原理设计

**`arb-engine`** 是一套机构级纯 Rust 多交易所量化交易、订单管理系统（OMS）与分布式集群控制面引擎，面向现货与永续合约的跨所/跨品种结构性套利场景，提供确定性复式核算、敌对网络容错与编译期物理权限隔离能力。

绝大多数开源量化机器人在实盘中持续失血，根因并不是缺少技术指标，而是其默认假设在系统性地美化现实：隐含 VIP9 负返佣、虚构无限 L2 盘口深度、零延迟理想成交、盘口陈旧或稳定币脱锚时静默回退 `0.0` / `1.0`，以及网络超时后盲目重发或反向裸对冲。

`arb-engine` 通过 **6 条不可妥协的工程不变量** 从结构上消除这些幻觉：

- **编译期物理权限隔离**：由 Cargo 无环依赖图（`cargo tree --locked` CI 门禁）强制约束，而非运行期 `if` 约定。只读观察网关（`arb-desk-api`）**仅链接** `arb-types`；策略内核（`arb-strategy`）传递闭包**零 HTTP、零 WebSocket、零 SQL、零凭据**（保证实盘与回放 100% 比特级同源）；热路径执行节点（`arb-worker`）**零 SQL 驱动、零 `arb-security`**。
- **真实 BBO + VIP0 默认配置**：开箱即按真实**纯一档盘口（`DepthTier::Bbo`）与 6 大交易所原生 VIP0 费率**校准——零隐藏平台币折扣、零假想 Maker 负返佣、零虚构多档深度。
- **T0 `EntryAdmission` 新开仓总闸与 `CanonicalRoundTripLedger` 损益单一事实源**：策略公式仅输出用于研究排序的 `factor_score_bps` 与 9 项 `RoundTripCost`（`estimated_cost_bps`），绝不冒充可交易预期利润。实盘新开仓唯一准入总闸 `entry_admission`（`arb-types`）强制要求绑定具体机会/币对/交易所/规模桶/快照哈希的样本外 `EdgeEstimate`（`lower_net_bps > 0`、`RawL2`、`ValidationStore` 模型与成本版本有效，否则 Fail-Closed `0` 开仓；`ReduceOnlyExit` 独立放行）。实盘已实现损益唯一由 `CanonicalRoundTripLedger`（`price_pnl_usd + funding_usd + fx_pnl_usd - fee_usd`）重算，并按账户自动与交易所 `Settlement` 对账。
- **96 位精确十进制复式记账与 Fail-Closed 数据门禁**：全部价格、数量、手续费与余额使用 `rust_decimal` 定点算术。盘口缺失/陈旧、滚动窗口未预热或 `USDC/USDT` 汇率缺失/脱锚一律返回 `None` 或 `f32::NAN`，**严禁静默填 `0` 或 `1.0`**。
- **敌对网络执行与纯 Rust `redb` 崩溃恢复 WAL**：单调 `OrderFsm` 状态格、`AmbiguousTimeout` 不确定态隔离（权威核实前严禁重复发单或盲目反向平仓）、嵌入式 `redb` `ExecutionCrashWal` 崩溃重启孤儿腿自动核实与拉平，以及独立预留高优 `Cancel / Reduce-Only` 逃生限频配额。
- **零 C/OpenSSL 依赖负担**：全栈采用纯 Rust `rustls`（`ring` + `webpki-roots`）、纯 Rust `redb`、官方 Apache `arrow-array` / `parquet`（`Snappy`），并开启 `panic = "unwind"` 支撑逐策略 `std::panic::catch_unwind` 故障隔离沙箱。

---

## 2. 支持的交易所与 VIP0 费率矩阵

6 大交易所驱动统一收口于 `crates/arb-venues` 的开闭原则 `VenueDriver` / `VenueRegistry` 接口下。[`crates/arb-config/config/default.toml`](crates/arb-config/config/default.toml) 中的默认费率严格对齐**无任何折扣的真实 VIP0 口径**：

| 交易所 | 现货与 U 本位永续 | 公共 WS 默认档位（`DepthTier::Bbo`） | 私有订单/成交流 WS | 鉴权与签名方式 | 原生结算计价币 | 资金费结算周期 | 默认 VIP0 费率（bps）<br>现货 Maker/Taker · 永续 Maker/Taker |
| --- | :---: | --- | :---: | --- | --- | :---: | :---: |
| **Binance** | 现货 + 永续 | `@bookTicker`（可选 L2） | 支持 | `HMAC-SHA256` | `USDT` | `8h` | `10.0 / 10.0` · `2.0 / 5.0` |
| **OKX** | 现货 + 永续 | `bbo-tbt`（可选 L2） | 支持 | `HMAC-SHA256` + Passphrase | `USDT` | `8h` | `8.0 / 10.0` · `2.0 / 5.0` |
| **Bybit** | 现货 + 永续 | `orderbook.1`（可选 L2） | 支持 | `HMAC-SHA256` | `USDT` | `8h` | `10.0 / 10.0` · `2.0 / 5.5` |
| **AstralX** | 现货 + 永续 | V10 WS（`depth_full` / `feeRate`） | 支持 | `HMAC-SHA256`（V10） | `USDT` | `8h` | `10.0 / 10.0` · `2.0 / 5.0` |
| **Hotcoin** | 现货 + 永续 | Gzip 压缩行情流 | 支持 | `HMAC-SHA256`（V2） | `USDT` | `8h` | `10.0 / 20.0` · `2.0 / 6.0` |
| **Hyperliquid** | 现货 + 永续 | 链上 L2 / `metaAndAssetCtxs` | 支持 | `secp256k1` EIP-712 Phantom Agent | `USDC`（实时 `[0.97, 1.03]` `USDC/USDT` 锚定守卫） | `1h` | `4.0 / 7.0` · `1.5 / 4.5` |

> **跨稳定币汇率 Fail-Closed 保护**：凡涉及 Hyperliquid `USDC` 结算腿，必须命中新鲜 `USDC/USDT` 锚定盘口（`age <= 120s`）且汇率位于 `[0.97, 1.03]` 理性区间；一旦盘口缺失、超时或脱锚，汇率解析立即返回 `None` 熔断新单并保护既有持仓估值，绝不静默假定 `1.0` 或乘 `0` 归零。

---

## 3. 系统架构与编译期物理隔离

### 3.1 无环 9-Crate 领域工作区（`L0 -> L4`）与 4 隔离服务进程

```mermaid
flowchart TD
    subgraph Binaries["4 个权限与故障物理隔离的独立服务进程 (services/*)"]
        CP["arb-control-plane (:8080)\n密钥金库 · RBAC · 租约调度 · sqlx / redb"]
        REC["arb-reconciler (:9092)\n6 交易所 REST 账本与结算对账守护进程"]
        WK["arb-worker (:9091)\n4 分片执行 Actor · 本地 redb 崩溃 WAL\n(零 SQL · 零 arb-security)"]
        DESK["arb-desk-api (:8081)\n物理只读观察台网关\n(编译期仅链接 arb-types)"]
    end

    subgraph L4["L4 — 订单执行引擎与权威账本"]
        OMS["arb-oms\n分片 RiskEngine · OrderFsm · redb WAL · PositionManager"]
        LEDGER["arb-ledger\n6 交易所现货/永续账本同步与 30 天已实现结算回放"]
    end

    subgraph L3["L3 — 纯计算量化内核与交易所驱动"]
        STRAT["arb-strategy\n25 策略注册表 · Arrow/Parquet 特征湖 · GBDT\n(零 HTTP · 零 WS · 零 SQL · 零凭据)"]
        VENUES["arb-venues\n6 交易所驱动 · 私有 WS Hub · Ambiguous 权威核实"]
    end

    subgraph L2["L2 — 无锁实时行情与组合状态"]
        STATE["arb-state\n64B 缓存行对齐 MarketStore · AccountPortfolio · 订阅治理器"]
    end

    subgraph L1["L1 — 运行时原语、配置与密码学"]
        RT["arb-runtime\n驻留表 · 合并分片邮箱 · HdrHistogram P99.9"]
        CFG["arb-config\nSystemConfig · VIP0 费率 SSOT · RCU TOML 热回滚"]
        SEC["arb-security\nAES-256-GCM · HKDF · TOTP · ES256 WebAuthn · RBAC"]
    end

    subgraph L0["L0 — 纯领域原语"]
        TYPES["arb-types\nAlgorithmId (25) · RoundTripCost · ExitPlan · Wire v3 · DeskPublic*"]
    end

    CP --> OMS & LEDGER & VENUES & STRAT & SEC & CFG
    REC --> LEDGER & VENUES & CFG
    WK --> OMS & VENUES & STRAT & STATE & RT & CFG
    DESK --> TYPES
    OMS --> VENUES & STATE & RT & TYPES
    LEDGER --> VENUES & STATE & TYPES
    STRAT --> STATE & RT & TYPES
    VENUES --> STATE & RT & SEC & TYPES
    STATE --> RT & TYPES
    RT & CFG & SEC --> TYPES
```

### 3.2 确定性 Tick-to-Fill 与 Fail-Closed 执行闭环

```mermaid
flowchart LR
    FEED["6 交易所 BBO / L2 行情流\n公共行情 WS + 私有订单 WS"]
    STORE["CachePadded MarketStore\n新鲜度与 FX 锚定守卫\n(缺失 -> None / NaN)"]
    KERNEL["纯计算策略内核\n9 项 RoundTripCost\nfactor_score_bps（研究排序）"]
    RISK["EntryAdmission 与 RiskEngine\n绑定目标的 EdgeEstimate\n最坏在途敞口与 Kill-Switch"]
    REVAL["发单前实时重估\n最新盘口报价与\n现货买腿手续费补足 SSOT"]
    OMS["OrderFsm 与 redb WAL\nAmbiguous 超时隔离\n独立逃生撤单配额"]
    RECON["权威对账与账本\n6 桶复式损益归因\n连亏/回撤自动降级"]

    FEED --> STORE --> KERNEL --> RISK --> REVAL --> OMS --> RECON
```

### 3.3 九层无环领域 Crates (`crates/*`)

| 层级 | Crate | 单一职责 | 编译期硬隔离边界 |
| :---: | --- | --- | --- |
| **L0** | `crates/arb-types` | 领域原语、25 变体 `AlgorithmId`、`RoundTripCost`、`ExitPlan`、`PnlAttributionBreakdown`、`OrderDeliveryCertainty`、v2 HKDF 集群鉴权、`AW3\x01` Wire v3、编译期白名单 `DeskPublic*` DTO | 零 I/O、零网络、零 SQL |
| **L1** | `crates/arb-config` | `SystemConfig`、全所 VIP0 费率 SSOT、DSN/密钥脱敏、RCU TOML 热回滚 `ConfigManager` | 零网络、零 SQL |
| **L1** | `crates/arb-runtime` | 无锁 `SymbolId(u16)` / `AccountId(u16)` 驻留表、倒排币对索引、合并分片邮箱、6 阶段微秒级 `HdrHistogram`（`P50/P99/P99.9`）、Panic 隔离沙箱 | 零网络、零 SQL |
| **L1** | `crates/arb-security` | `SecretCipher`（AES-256-GCM + HKDF）、有界 `spawn_blocking` PBKDF2、RFC 6238 TOTP、ES256 WebAuthn Passkeys（`p256`）、SSRF 守卫、`RbacManager` | 零 SQL 驱动、零 `reqwest` |
| **L2** | `crates/arb-state` | 64 字节 `CachePadded<ArcSwapOption<OrderBookSnapshot>>` 无锁行情库、`AccountId` 隔离 `AccountPortfolio`、`InventoryRebalancer`、`SubscriptionGovernor`（默认 `DepthTier::Bbo`） | 零网络、零 SQL、零凭据 |
| **L3** | `crates/arb-strategy` | 统一 25 算法 `StrategyPluginRegistry`、资金费 Carry、慢频多日统计套利（`72h–1080h` OU 半衰期）、50 列 Arrow/Parquet Snappy 特征湖、`15m` Purged-Embargo GBDT 训练器、`1×/2×/3×` 费率压测与 DSR/PBO 回测器 | 传递闭包零 `reqwest`、零 `tokio-tungstenite`、零 SQL、零凭据 |
| **L3** | `crates/arb-venues` | 6 大交易所 `VenueDriver` / `VenueRegistry`、`DashMap` `CredentialVault`、私有用户流 WS Hub、现货↔永续内部划转、`reconcile_ambiguous_order` | 零 SQL 驱动 |
| **L4** | `crates/arb-ledger` | 6 交易所实盘现货/衍生品账本同步、30 天滚动已实现结算回放、Reconciler v2 RPC 契约（`LedgerStorageBackend`） | 零 SQL 驱动、零 `arb-security`、零 `arb-oms`、零 `arb-strategy` |
| **L4** | `crates/arb-oms` | 分片无锁 `RiskEngine`（`ArcSwap` + 原子位掩码）、单调 `OrderFsm`、纯 Rust `redb` `ExecutionCrashWal`、`PositionManager`、双腿对冲 `ExecutionCoordinator` | 零 SQL 驱动 |

### 3.4 四个权限与故障隔离进程 (`services/*`)

| 服务二进制 | 默认端口 | 运行时与存储 | 职责与故障爆炸半径边界 |
| --- | :---: | --- | --- |
| `arb-control-plane` | `:8080` | 6 Tokio 工作线程 · 异步 `sqlx`（`arb_v7_*` + CAS）与嵌入式 `redb` | 集群控制面、加密密钥金库、4 角色 RBAC、零提币权限资金治理、Worker 租约签发、策略存活自动降级与 Wire v3 发布端 |
| `arb-reconciler` | `:9092` | 2 Tokio 工作线程 · 无状态 REST 守护进程 | 故障隔离后台 6 交易所 REST 账本、已实现资金费/交割结算与钱包余额对账进程（`ClusterPrincipalRole::Reconciler`） |
| `arb-desk-api` | `:8081` | 无状态只读 Axum 网关 | **物理只读**观察台网关，仅消费 `AW3\x01` Wire v3 `DeskPublicReadModel`（**编译期仅链接 `arb-types`**） |
| `arb-worker` | `:9091` | 4 常驻执行分片 Actor · 本地 `redb` 崩溃 WAL | 低延迟分片实盘执行节点（`ArcSwap` 租约、发单前最新盘口重估、**零 SQL、零 `arb-security`**） |

---

## 4. `AW3\x01` Wire v3 二进制总线协议与密码学设计

集群内部遥测与租约流经由 `AW3\x01` Wire v3 强类型二进制总线协议（`crates/arb-types/src/wire_v3.rs`）传输，彻底替代无校验纯文本 JSON 轮询：

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|      Magic = "AW3\x01" (0x41 0x57 0x33 0x01, 4 字节魔数头)     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|      protocol_version (u16)   |       seq_id (u64, 8B) ...    |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                 ... seq_id / ack_seq_id (u64, 8B)             |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                   sent_at_ms (i64, UTC 毫秒, 8B)               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
| compressed(1B)|         uncompressed_len (u32, 4B)            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|          crc32c (u32 Castagnoli 覆盖帧头元数据 + 载荷)         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|      payload (bincode 定长整型, >= 160B 启用 Snappy, <= 4 MiB) |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

**内建协议与密码学防线**：
- **防 OOM 与防解压炸弹上限**：强制限制 `MAX_WIRE_V3_PAYLOAD_BYTES = 4 MiB` 与 `MAX_WIRE_V3_ENVELOPE_BYTES = 4 MiB + 4 KiB`，启用 `reject_trailing_bytes()` 与有界背压通道（`capacity = 64`）。
- **Fail-Closed `WireDecimal128`**：16 字节定长精确小数编解码时严格核验 `scale <= 28` 与保留位，任何损坏比特立即拒收，绝不静默转为 `0`。
- **v2 HKDF 角色隔离集群认证**：`ARB_CLUSTER_SECRET` **永不明文上链/上传**，通过 HKDF-SHA256 按 `ClusterPrincipalRole`（`Worker` / `Reconciler` / `Desk`）派生互不越权的独立子密钥，覆盖 HTTP Method、Path、Body 摘要与时间戳防重放签名。
- **密钥金库与运维鉴权**：交易所凭据与 TOTP 种子落盘采用 `AES-256-GCM` + `AAD` 认证加密；用户密码采用有界 `spawn_blocking` PBKDF2；治理操作强制 `ES256` WebAuthn Passkey（`p256`）与 RFC 6238 TOTP 双因子验证。

---

## 5. 量化策略谱系、成本数学模型与反过拟合门禁

### 5.1 策略族谱（`AlgorithmId` — 25 变体注册表）

默认实盘聚焦在 **BBO 盘口 + VIP0 费率下依然具备容量与正期望的结构性 Alpha**；全部 18 套依赖多档深度与微观队列的策略均严格门控于 `OrderBookSnapshot::has_multi_level_l2()`（`>= 5` 档买卖盘），在纯 BBO 环境下自动 Fail-Closed：

| 策略族 | 代表算法 | 盘口深度要求 | 持有周期 | 默认实盘状态 |
| --- | --- | :---: | :---: | :---: |
| **资金费与基差 Carry** | `DerivativesFundingLifecycle`（期现套利）、`CrossPerpFundingArb`（`8h` vs `1h` 跨所永续） | **BBO（`DepthTier::Bbo`）** | `8h – 7d` | **默认启用**（含 Mark-Index 拥挤度 veto、72h 衰减、基差失效与反转退出） |
| **慢频多日统计套利** | `QuantPairMeanReversion`（OLS 协整）、`QuantXsMomentum`（BTC Beta 中性截面残差回归） | **BBO（`DepthTier::Bbo`）** | `4h – 5d` | **BBO 兼容**（要求 `72h–1080h` 严格因果小时桶与 AR(1)/OU 半衰期 `[2h, 120h]`） |
| **空间 / 基差 / 三角** | `SpatialTakerTaker`、`PerpSpatialTaker`、`PerpBasisMeanReversion`、`AutoGraphTriangular`、`SpatialMakerTaker`、`VipVolumeRebalanceAssist` | **多档 L2（`>= 5` 档）** | `ms – 30m` | 默认关闭；纯 BBO 下自动 Fail-Closed |
| **插针与微观结构 / ML** | `DislocationWickSniper`、`QuantObiReversal`、`QuantVolBreakout`、`QuantHlCascade`、`QuantAdaptiveGrid`、`QuantAsMarketMaker`、`QuantCvdDivergence`、`QuantMlGbdt` | **多档 L2（`>= 5` 档）** | `15s – 15m` | 默认关闭；纯 BBO 下自动 Fail-Closed（多档特征置 `NaN`） |

### 5.2 统一成本、仓位与复式归因公式

- **全局唯一 9 项 `RoundTripCost` SSOT（`crates/arb-types/src/lifecycle.rs`）**：
  ```text
  total_cost_bps = entry_fee_bps + exit_fee_bps
                 + entry_vwap_impact_bps + exit_vwap_impact_bps   // L2 VWAP 穿透或 >= 1.5 bps BBO 未观测冲击（<= 50% 顶档占比）
                 + spread_crossing_bps
                 + funding_or_carry_drag_bps                      // 资金费 + 年化 8% 资金占用拖累
                 + fx_cushion_bps                                 // 跨稳定币 USDC/USDT 汇兑缓冲
                 + tick_lot_drag_bps                              // 步长与最小跳价截断拖累
                 + adverse_selection_bps
  ```
- **T0 实盘新开仓唯一总闸（`crates/arb-types/src/admission.rs`）与 T1 规范闭环账本（`crates/arb-ledger/src/round_trip.rs`）**：
  ```text
  // 仅用于研究排序与候选过滤（绝不作为预期利润或风控额度）：
  factor_score_bps = raw_spread_bps - estimated_cost_bps

  // 实盘新开仓总闸（任意不变量缺失/过期/失配即 Fail-Closed 拒绝）：
  ADMIT iff edge_estimate = Some(est)
        AND est 严格绑定 (opportunity_id, algorithm, symbol, venues, notional <= max_notional_usd, feature_snapshot_hash)
        AND est.data_fidelity == RawL2 AND est.lower_net_bps > 0
        AND ValidationStore 校验通过 model_hash、cost_model_version、样本量、独立簇、市场状态与有效期
  // ReduceOnlyExit 绕过开仓总闸并走独立逃生减仓配额。

  // 规范闭环损益单一事实源（逐腿 account_id 与 Option<Decimal> 汇率，缺汇率直接隔离为 Ambiguous）：
  net_pnl_usd = price_pnl_usd + funding_usd + fx_pnl_usd - fee_usd
  ```
- **风险预算动态 Sizing 与现货买腿手续费补足 SSOT**：
  ```text
  notional_usd = min(max_notional_usd, (equity_usd * per_trade_risk_fraction) / (stop_distance_bps / 10_000))
  buy_order_qty = ceil_step(sell_order_qty / (1 - spot_buy_fee_rate))   // 严格保证 buy_qty * (1 - fee) >= sell_qty
  ```
- **6 桶守恒复式损益归因 `PnlAttributionBreakdown`**：将每笔持仓与回放净收益拆分为价差/基差（`price_spread_pnl_usd`）、显式手续费（`explicit_fees_usd`）、资金费现金流（`funding_cashflow_usd`）、执行滑点（`execution_slippage_usd`）、汇兑损益（`fx_conversion_pnl_usd`）与未实现盯市（`unrealized_mtm_usd`），严格与 `net_pnl_usd` 守恒。
- **反过拟合回测门禁（`crates/arb-strategy/src/backtest/mod.rs`）**：
  - **`1× / 2× / 3×` 费率压力测试**（`run_fee_stress_suite`）验证净收益随费率倍增严格单调递减；
  - **Deflated Sharpe Ratio (DSR)** 综合偏度、峰度与多重检验试验次数校正；
  - **分块自助法过拟合概率（Block-Bootstrap PBO）** 与 `15m` Purged-Embargo GBDT 样本外切分（剥离 `930s` 标签重叠边界）。

---

## 6. 敌对网络 OMS、`OrderFsm` 状态机与崩溃恢复

### 6.1 单调订单状态机格（`crates/arb-oms/src/order_fsm.rs`）

针对 REST 回执、私有 WebSocket 成交推送与超时对账并发乱序到达的场景，`OrderFsm` 强制偏序单调跃迁：终态（`Filled` / `Canceled` / `Rejected`）不可逆退回在途态，且累计成交量单调不减、绝不双计：

```mermaid
stateDiagram-v2
    [*] --> PendingNew
    PendingNew --> Open: 交易所挂单确认
    PendingNew --> PartiallyFilled: 部分成交 WS/REST
    PendingNew --> Ambiguous: 网络超时 / 送达状态不明
    PendingNew --> Filled: 立即全部成交
    PendingNew --> Rejected: 交易所拒单

    Open --> PartiallyFilled: 部分成交
    Open --> PendingCancel: 撤单已发出
    Open --> Filled: 全部成交
    Open --> Canceled: 撤单成功 / IOC 过期

    PartiallyFilled --> PendingCancel: 撤销剩余未成交量
    PartiallyFilled --> Filled: 剩余量全部成交
    PartiallyFilled --> Canceled: 剩余量已撤销

    PendingCancel --> Filled: 成交抢先于撤单完成
    PendingCancel --> Canceled: 撤单确认
    PendingCancel --> Ambiguous: 撤单请求超时

    Ambiguous --> Open: 权威核实仍在挂单
    Ambiguous --> PartiallyFilled: 权威核实部分成交
    Ambiguous --> Filled: 权威核实已全成
    Ambiguous --> Canceled: 权威核实零敞口已撤
    Ambiguous --> Rejected: 权威核实未落单 / 已拒单

    Filled --> [*]
    Canceled --> [*]
    Rejected --> [*]
```

### 6.2 崩溃安全、组合风控上限与存活降级

- **嵌入式 `redb` `ExecutionCrashWal`**：双腿开仓意图与完整 `ExitPlan` 在发单前原子落盘；Worker 进程异常重启后自动对在途孤儿单腿执行交易所权威核实并拉平残余 Delta，绝不盲目假设未成交。
- **最坏在途敞口预扣与组合集中度硬上限**：下单前按 `已确认敞口 + 最坏在途同向极值` 预扣额度，强制校验 `max_total_exposure_usd`、`max_single_symbol_exposure_usd`、`max_single_venue_exposure_usd`、`max_net_directional_exposure_usd` 与单笔风险占比 `max_per_trade_risk_pct`。
- **独立预留逃生限频配额**：`Cancel` 与 `Reduce-Only` 减仓/平仓指令拥有独立高优配额池，严禁开仓请求打满交易所限频后阻塞紧急止损撤单。
- **Panic 隔离沙箱与存活自动降级**：每个策略插件运行于 `std::panic::catch_unwind` 隔离舱中，单策略异常自动熔断隔离不影响兄弟策略；实盘策略连续亏损达 `8` 笔或回撤超过 `2.0%` 时自动降级为 `ShadowPaper`。

---

## 7. 仓库目录结构

```text
arb-engine/
├── Cargo.toml                         # Rust 虚拟工作区（v1.0.0, edition 2021, MIT）
├── Cargo.lock                         # CI 强锁定依赖表（--locked）
├── .env.example                       # 脱敏本地开发环境变量模板
├── .github/workflows/ci.yml           # 零密钥门禁 + 3 项 cargo-tree 物理隔离审计 + 全量测试
├── crates/                            # 9 个无环分层领域库（L0 -> L4）
│   ├── arb-types/                     # L0: AlgorithmId (25)、RoundTripCost、ExitPlan、Wire v3、DeskPublic*
│   ├── arb-config/                    # L1: SystemConfig、VIP0 费率 SSOT、config/{default,worker.default}.toml
│   ├── arb-runtime/                   # L1: Symbol/Account 驻留表、合并分片邮箱、HdrHistogram P99.9
│   ├── arb-security/                  # L1: AES-256-GCM 金库、HKDF、PBKDF2、TOTP、ES256 Passkey、RBAC
│   ├── arb-state/                     # L2: CachePadded MarketStore、AccountPortfolio、SubscriptionGovernor
│   ├── arb-strategy/                  # L3: 25 算法注册表、Carry、慢频统计套利、Arrow/Parquet、GBDT、回测器
│   ├── arb-venues/                    # L3: 6 大交易所驱动、私有 WS Hub、Ambiguous 订单核实器
│   ├── arb-ledger/                    # L4: 6 交易所现货/永续账本同步与 30 天已实现结算回放
│   └── arb-oms/                       # L4: 分片 RiskEngine、OrderFsm、redb 崩溃 WAL、PositionManager
├── services/                          # 4 个权限与故障物理隔离的可执行服务
│   ├── arb-control-plane/             # (:8080) 控制面 API、金库、RBAC、租约调度与 Wire v3 流
│   ├── arb-reconciler/                # (:9092) 独立 6 交易所 REST 账本与余额对账守护进程
│   ├── arb-desk-api/                  # (:8081) 物理只读观察台网关（编译期仅链接 arb-types）
│   └── arb-worker/                    # (:9091) 分片低延迟执行节点（零 SQL、零 arb-security）
└── deploy/
    ├── env/cluster.env.example        # 脱敏生产集群环境变量模板
    ├── systemd/                       # 4 个隔离服务的 systemd 守护配置模板
    └── caddy/Caddyfile                # HTTPS 反向代理配置模板
```

---

## 8. 快速开始、CLI 参数手册与分布式部署

### 环境要求

- **Rust**：Stable 工具链（`1.82+`，Edition 2021）
- **数据库**：生产控制面需 PostgreSQL `15+`（`sqlx`）；本地 `paper` 沙箱评估支持零配置内嵌存储直接运行
- **交叉编译（可选）**：`cargo-zigbuild` + `zig`（用于在 macOS / ARM64 上构建 Linux `x86_64-unknown-linux-gnu` 生产二进制）

### 方式 A：本地 `paper` 沙箱一键启动

```bash
git clone https://github.com/dhlyf666666/arb-engine.git
cd arb-engine
cp .env.example .env

# 终端 1：安全纸面模式启动控制面（:8080）
cargo run --bin arb-control-plane

# 终端 2：启动物理只读观察台网关（:8081）
cargo run --bin arb-desk-api -- --admin-upstream http://127.0.0.1:8080
```

### 方式 B：完整 4 进程分布式拓扑启动

```bash
# 1. 控制面（:8080），将 6 交易所 REST 对账委托给独立 arb-reconciler
cargo run --release --bin arb-control-plane -- \
  --host 0.0.0.0 --port 8080 --external-reconciler --data-dir ./data

# 2. 故障隔离 6 交易所对账守护进程（:9092）
cargo run --release --bin arb-reconciler -- \
  --reconciler-id reconciler-local-01 --control-url http://127.0.0.1:8080 --poll-interval-secs 20

# 3. 物理只读观察台网关（:8081）
cargo run --release --bin arb-desk-api -- \
  --host 0.0.0.0 --port 8081 --admin-upstream http://127.0.0.1:8080

# 4. 分片实盘执行节点（:9091），挂载本地 redb 崩溃恢复 WAL
cargo run --release --bin arb-worker -- \
  --node-id worker-local-01 --region ap-southeast-1 --zone az1 \
  --control-url http://127.0.0.1:8080 --shards 4 --mode paper --feed live \
  --wal-path ./data/worker-crash-wal.redb
```

### 4 大服务 CLI 参数速查

| 服务二进制 | 核心命令行参数与默认值 |
| --- | --- |
| `arb-control-plane` | `--host 0.0.0.0`、`--port 8080`、`--desk-api-url http://127.0.0.1:8081`、`--config <路径>`、`--data-dir <目录>`、`--no-reference-feed`、`--purge-demo-data`、`--external-reconciler` |
| `arb-reconciler` | `--reconciler-id reconciler-sg-prod-01`、`--control-url http://127.0.0.1:8080`、`--poll-interval-secs 20`、`--listen-host 127.0.0.1`、`--listen-port 9092` |
| `arb-desk-api` | `--host 0.0.0.0`、`--port 8081`、`--admin-upstream http://127.0.0.1:8080`、`--allow-insecure-http`（非本机回环上游强制 `https://`） |
| `arb-worker` | `--node-id <节点ID>`、`--region ap-northeast-1`、`--zone tokyo-az1`、`--control-url http://127.0.0.1:8080`、`--listen-host 127.0.0.1`、`--listen-port 9091`、`--shards 4`、`--tags spot,perp,uta`、`--mode paper\|live`、`--feed live\|hybrid_auto\|simulated`、`--config <路径>`、`--wal-path <路径>`、`--allow-insecure-http` |

### 核心环境变量手册（`.env.example` / `deploy/env/cluster.env.example`）

| 环境变量 | 说明 | 默认值 / 示例 |
| --- | --- | --- |
| `ARB_EXECUTION_MODE` | 执行模式（`paper` 或 `live`） | `paper` |
| `ARB_FEED_MODE` | 行情源模式（`live`、`hybrid_auto`、`simulated`） | `hybrid_auto` |
| `ARB_CLUSTER_SECRET` | HKDF-SHA256 集群角色隔离主密钥 | 64 位十六进制随机串 |
| `ARB_MASTER_KEY` / `ARB_VAULT_MASTER_KEY` | AES-256-GCM 金库主口令（加密落盘 API 密钥与 TOTP 种子） | 64 位十六进制随机串 |
| `ARB_STRICT_SECRETS` | 检测到默认开发密钥时强制拒绝启动 | `false`（生产设为 `true`） |
| `ARB_DATABASE_DRIVER` / `ARB_DB_DRIVER` | 控制面关系型数据库驱动（`postgres` 或 `sqlite`） | `postgres` |
| `ARB_DATABASE_URL` / `ARB_DB_*` | PostgreSQL 连接配置（生产强制 `sslmode=require`） | — |
| `ARB_DATABASE_FALLBACK_SQLITE` | 生产环境必须为 `false`，杜绝云库抖动时静默退化造成脑裂 | `false` |
| `ARB_EXTERNAL_RECONCILER` | 是否将 6 交易所 REST 对账委托给独立 `arb-reconciler`（`:9092`） | `false` |
| `ARB_ALLOWED_ORIGINS` | `@arb/admin` 与 `@arb/desk` 的 CORS 白名单域名（逗号分隔） | `https://arb-admin.vercel.app,...` |

生产环境 `systemd` 守护单元与 `Caddy` TLS 反向代理模板位于 [`deploy/systemd/`](deploy/systemd/) 与 [`deploy/caddy/Caddyfile`](deploy/caddy/Caddyfile)。

---

## 9. 可复现验证与 CI 质量门禁

以下 4 道确定性门禁与 [`.github/workflows/ci.yml`](.github/workflows/ci.yml) 完全一致：

```bash
# 门禁 1：编译期物理权限隔离审计（三条命令均须输出 PASS）
! cargo tree --locked -p arb-desk-api -e normal | grep -E '\b(sqlx|arb-security|arb-venues|arb-oms)\b' && echo "PASS: arb-desk-api"
! cargo tree --locked -p arb-strategy -e normal | grep -E '\b(reqwest|tokio-tungstenite|sqlx|arb-security)\b' && echo "PASS: arb-strategy"
! cargo tree --locked -p arb-worker -e normal | grep -E '\b(sqlx|arb-security)\b' && echo "PASS: arb-worker"

# 门禁 2：全工作区单元、集成、混沌崩溃恢复与反过拟合测试套件
cargo test --workspace --locked

# 门禁 3：Git 跟踪树零敏感凭据校验
! git ls-files | grep -E '(^|/)(cluster\.env|\.env(\..+)?|AGENTS\.md|GEMINI\.md|\.idea/|\.agents/|.*\.(pem|key|p12|pfx|secret))$' | grep -v '\.env\.example$' \
  && echo "PASS: zero prohibited secret files tracked"

# 门禁 4：Linux x86_64 生产二进制交叉编译（可选，需安装 cargo-zigbuild）
cargo zigbuild --release --target x86_64-unknown-linux-gnu \
  --bin arb-control-plane \
  --bin arb-reconciler \
  --bin arb-desk-api \
  --bin arb-worker
```

---

## 10. 安全模型与运维红线

- **零提币权限 API Key**：存入金库的交易所密钥**严禁**开通提币权限；资金守护模块持续校验零提币策略与余额漂移并自动暂停异常账户。
- **跨主机强制 HTTPS**：`arb-worker` 与 `arb-desk-api` 默认拒绝连接非本机回环的明文 `http://` 控制面地址，防止实盘凭据与租约流在网络层裸奔。
- **零敏感信息入库**：`.env`、`cluster.env`、`*.pem`、`*.key`、`*.secret`、`*.redb` 与 `*.parquet` 均由 `.gitignore` 与 CI 门禁双重拦截。
- **安全漏洞披露**：如发现安全缺陷，请勿提交公开 Issue，请附复现步骤私下联系仓库维护者处理。

---

## 11. 贡献指南与许可证协议

欢迎提交 Issue 与 Pull Request，所有代码变更须严格遵守以下工程守则：

1. **守住无环隔离边界**：禁止向受限 crate 引入 `sqlx`、`reqwest`、`tokio-tungstenite` 或 `arb-security`（必须通过 `cargo tree --locked` CI 门禁）。
2. **零浮点金额算术与 Fail-Closed**：价格、数量、手续费与损益一律使用 `rust_decimal::Decimal`；缺失盘口或汇率严禁回退 `0` / `1.0`。
3. **单一事实源（SSOT）**：禁止跨 crate 复制费率表、Lot 量化、退出屏障或去重逻辑。
4. **性质与混沌验证优先**：行为变更须附带不变量测试或故障注入测试，禁止使用手工静态正收益 tape 伪造盈利证明。

本项目采用 **MIT + NO CLAUDE License (`MITNC-1.0`)**（`SPDX-License-Identifier: LicenseRef-MITNC-1.0`）源码可用许可证发布——对除 Anthropic, PBC 及其关联方、爬虫、训练/评测管线与 Claude 系列模型/产品以外的所有个人与组织授予 MIT 式宽松许可，明确禁止 Anthropic 与 Claude 访问、抓取、训练、微调、蒸馏、评测或以任何方式使用本仓库代码与文档（详见 [`LICENSE`](./LICENSE) 及 [`Cargo.toml`](Cargo.toml) 中 `[workspace.package]` 声明）。
