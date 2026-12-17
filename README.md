<div align="center">

# ArbitrageOS · `arb-engine`

**Pure-Rust Multi-Venue Quantitative Execution, Fail-Closed Risk & Cluster Control Engine**  
*纯 Rust 多交易所量化执行、事前硬风控与物理权限隔离集群引擎*

[![arb-engine-ci](https://github.com/dhlyf666666/arb-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/dhlyf666666/arb-engine/actions/workflows/ci.yml)
![Version](https://img.shields.io/badge/version-1.0.0-1d4ed8)
![Rust](https://img.shields.io/badge/rust-2021_edition-ea580c)
![Isolation](https://img.shields.io/badge/isolation-compile--time_enforced-0f766e)
![Accounting](https://img.shields.io/badge/accounting-double--entry_decimal-4f46e5)
![License](https://img.shields.io/badge/license-MIT-15803d)

**[English](#-english-documentation)** · **[简体中文](#-中文文档)** · **[Architecture](#architecture--physical-isolation)** · **[Verification](#reproducible-verification-gates)** · **[Frontend (`arb-console`)](https://github.com/dhlyf666666/arb-console)**

</div>

---

## 🌐 English Documentation

### Why `arb-engine`? — Engineering Honesty as Edge

Most crypto trading engines fail in live production not for lack of signals, but because their simulation and execution layers lie to the operator: they assume VIP9 maker rebates, phantom L2 depth, zero-latency fills, silent `0.0` / `1.0` fallbacks on stale feeds or depegged stablecoins, and blind retries after ambiguous network timeouts.

**`arb-engine`** is built from first principles around **structural execution honesty and compile-time isolation**:

| Pillar | What It Guarantees in Production |
| --- | --- |
| **Compile-Time Privilege Isolation** | Enforced by Cargo's dependency DAG (`cargo tree --locked` CI gates), not runtime `if` checks. `arb-desk-api` links **only** `arb-types`; `arb-strategy` links **zero** HTTP/WS/SQL/credential crates (100% Sim-Live parity); `arb-worker` links **zero** SQL and **zero** `arb-security`. |
| **BBO + VIP0 Native Realism** | Calibrated out-of-the-box for real-world **top-of-book (`DepthTier::Bbo`) feeds and raw VIP0 fee schedules** across **6 venues (Binance, OKX, Bybit, AstralX, Hotcoin, Hyperliquid)** — zero hidden token discounts, zero assumed maker rebates. |
| **Single-Source Cost & `> 2×` Gate** | Unified 9-component `RoundTripCost` SSOT (entry/exit fees, L2 VWAP or BBO unobserved impact + 50% top-of-book participation cap, spread crossing, funding & capital-occupancy drag, cross-stablecoin FX cushion, tick/lot rounding drag, adverse selection). Enforces **`Net Edge > 2× Conservative Cost`** at both strategy and execution dispatch. |
| **Hostile-Network OMS & Crash WAL** | Monotonic `OrderFsm`, embedded pure-Rust `redb` `ExecutionCrashWal` (automatic post-crash orphan-leg reconciliation & delta flattening), `AmbiguousTimeout` quarantine (never double-fires or blindly reverses an unconfirmed leg), worst-case in-flight exposure reservation, and reserved high-priority `Cancel / Reduce-Only` escape quotas. |
| **Fail-Closed Data & Risk Hygiene** | Missing/stale books, un-warmed rolling windows, or missing/depegged `USDC/USDT` FX strictly return `None` / `f32::NAN` — **never** silent `0` or `1.0`. Enforces portfolio concentration caps (per-symbol, per-venue, net directional), risk-budget sizing (`notional = risk_budget / stop_distance`), and automatic strategy demotion (`ProductionLive -> ShadowPaper`) on drawdown or losing streaks. |
| **Anti-Overfitting Research & Double-Entry PnL** | Default live posture focuses on high-capacity structural edges (**Funding/Basis Carry** + **Multi-Day BTC-Neutral / Cointegrated Stat Arb** over `72h–1080h` hourly bars with AR(1)/OU half-life bounds), while all 18 L2-dependent algorithms Fail-Closed when `< 5` book levels exist. Includes conserved 6-bucket `PnlAttributionBreakdown`, **`1× / 2× / 3×` Fee Stress Suite**, **Deflated Sharpe Ratio (DSR)**, **Block-Bootstrap PBO**, and `15m` Purged-Embargo GBDT gates. |

---

### Architecture & Physical Isolation

#### Acyclic 9-Crate Domain Workspace (`L0 -> L4`) & 4 Fault-Isolated Binaries

```mermaid
flowchart TD
    subgraph Binaries["4 Privilege- and Fault-Isolated Binaries (services/*)"]
        CP["arb-control-plane (:8080)\nVault · RBAC · Fleet Lease · sqlx/redb"]
        REC["arb-reconciler (:9092)\n6-Venue REST Ledger and Settlement Sync"]
        WK["arb-worker (:9091)\n4 Sharded Actors · redb Crash WAL\n(Zero SQL · Zero arb-security)"]
        DESK["arb-desk-api (:8081)\nRead-Only Observer Gateway\n(Links ONLY arb-types)"]
    end

    subgraph L4["L4 — Execution and Authoritative Ledger"]
        OMS["arb-oms\nSharded RiskEngine · OrderFsm · Crash WAL"]
        LEDGER["arb-ledger\n6-Venue Cash/Perp Ledger and 30d Replay"]
    end

    subgraph L3["L3 — Pure Alpha Kernel and Venue Drivers"]
        STRAT["arb-strategy\n25-Variant Algorithm Registry · Arrow/Parquet · GBDT\n(Zero Network · Zero SQL · Zero Credentials)"]
        VENUES["arb-venues\n6-Venue Drivers · Private WS Hub · Ambiguous Reconcile"]
    end

    subgraph L2["L2 — Lock-Free Market and Portfolio State"]
        STATE["arb-state\nCachePadded MarketStore · AccountPortfolio · SubscriptionGovernor"]
    end

    subgraph L1["L1 — Runtime, Config and Cryptography"]
        RT["arb-runtime\nInterners · Conflating Mailboxes · HdrHistogram P99.9"]
        CFG["arb-config\nVIP0 Fee SSOT · Secret Masking · RCU Rollback"]
        SEC["arb-security\nAES-256-GCM · HKDF · TOTP · ES256 WebAuthn · RBAC"]
    end

    subgraph L0["L0 — Pure Domain Primitives"]
        TYPES["arb-types\nAlgorithmId (25) · RoundTripCost · ExitPlan · Wire v3 · DeskPublic* DTOs"]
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

#### Deterministic Tick-to-Fill & Fail-Closed Lifecycle

```mermaid
flowchart LR
    FEED["6-Venue BBO / L2 Feeds\n(Binance · OKX · Bybit\nAstralX · Hotcoin · Hyperliquid)"]
    STORE["CachePadded MarketStore\nStrict Freshness and FX\n(Missing -> None / NaN)"]
    KERNEL["Pure Strategy Kernel\n9-Part RoundTripCost\nNet Edge > 2x Cost"]
    RISK["Sharded RiskEngine\nIn-Flight Reservation\nConcentration and Kill-Switch"]
    REVAL["Execution Re-Valuation\nFresh Book Quote and\nSpot Gross-Up Lot SSOT"]
    OMS["OrderFsm and redb WAL\nAmbiguous Quarantine\nEscape Cancel Quota"]
    RECON["Reconciler and Ledger\n6-Bucket Double-Entry PnL\nSurvival Auto-Demotion"]

    FEED --> STORE --> KERNEL --> RISK --> REVAL --> OMS --> RECON
```

#### Layered Domain Crates (`crates/*`)

| Layer | Crate | Single Responsibility | Compile-Time Boundary |
| --- | --- | --- | --- |
| L0 | `crates/arb-types` | Domain primitives, 25-variant `AlgorithmId`, `RoundTripCost`, `ExitPlan`, `PnlAttributionBreakdown`, `OrderDeliveryCertainty`, v2 HKDF auth, `AW3\x01` Wire v3 (`bincode` + `CRC-32C` + `Snappy` + `seq_id`), compile-time whitelist `DeskPublic*` DTOs | Zero I/O, zero network, zero SQL |
| L1 | `crates/arb-config` | `SystemConfig`, VIP0 fee schedules SSOT, DSN/secret masking, RCU TOML rollback `ConfigManager` | Zero network, zero SQL |
| L1 | `crates/arb-runtime` | Lock-free `SymbolId(u16)` / `AccountId(u16)` interners, inverted symbol index, conflating shard mailboxes, 6-stage microsecond `HdrHistogram` (`P50/P99/P99.9`), panic sandbox | Zero network, zero SQL |
| L1 | `crates/arb-security` | `SecretCipher` (AES-256-GCM + HKDF), bounded `spawn_blocking` PBKDF2, RFC 6238 TOTP, ES256 WebAuthn Passkeys, SSRF URL guards, `RbacManager` | Zero SQL drivers, zero `reqwest` |
| L2 | `crates/arb-state` | 64-byte `CachePadded<ArcSwapOption<OrderBookSnapshot>>` lock-free `MarketStore`, `AccountId`-isolated `AccountPortfolio`, `InventoryRebalancer`, `SubscriptionGovernor` (`DepthTier::Bbo` default) | Zero network, zero SQL, zero credentials |
| L3 | `crates/arb-strategy` | Unified 25-algorithm `StrategyPluginRegistry`, Carry + Multi-Day Stat Arb (`72h–1080h` OU half-life), 50-col Arrow/Parquet Snappy lake, `15m` Purged-Embargo GBDT trainer, `1×/2×/3×` fee stress & DSR/PBO replay backtester | Transitively zero `reqwest`, zero `tokio-tungstenite`, zero SQL, zero credentials |
| L3 | `crates/arb-venues` | Open-closed `VenueDriver` / `VenueRegistry` for 6 exchanges (Binance, OKX, Bybit, AstralX, Hotcoin, Hyperliquid), `DashMap` `CredentialVault`, private user-data WS hub, `reconcile_ambiguous_order` | Zero SQL drivers |
| L4 | `crates/arb-ledger` | 6-venue live cash/derivatives ledger sync, 30-day rolling realized settlement replay, Reconciler v2 RPC contracts | Zero SQL drivers, zero `arb-security`, zero `arb-oms`, zero `arb-strategy` |
| L4 | `crates/arb-oms` | Sharded lock-free `RiskEngine`, monotonic `OrderFsm`, pure-Rust `redb` `ExecutionCrashWal`, `PositionManager`, dual-leg `ExecutionCoordinator` with Fail-Closed FX | Zero SQL drivers |

#### Privilege- & Fault-Isolated Service Binaries (`services/*`)

| Binary | Default Port | Role & Security Boundary |
| --- | --- | --- |
| `arb-control-plane` | `:8080` | Async `sqlx` (`arb_v7_*` schema + CAS) & embedded `redb`, encrypted credential Vault, 4-role RBAC, zero-withdrawal-key treasury, fleet lease authority, survival auto-demotion & Wire v3 streams |
| `arb-reconciler` | `:9092` | Fault-isolated background 6-venue REST ledger, realized funding/settlement & wallet balance reconciler (`ClusterPrincipalRole::Reconciler`) |
| `arb-desk-api` | `:8081` | **Physically read-only** observer gateway speaking `AW3\x01` Wire v3 over compile-time whitelist `DeskPublicReadModel` (links **only** `arb-types`) |
| `arb-worker` | `:9091` | Low-latency sharded live execution node (4 resident actors, `ArcSwap` leases, local `redb` crash WAL `--wal-path`, execution-time fresh re-valuation, zero SQL, zero `arb-security`) |

---

### Reproducible Verification Gates

All 4 deterministic gates mirror [`.github/workflows/ci.yml`](.github/workflows/ci.yml) and run locally from a fresh clone:

#### Gate 1 — Compile-Time Physical Privilege Isolation (`cargo tree --locked`)

```bash
# 1) arb-desk-api must NEVER link sqlx, arb-security, arb-venues, or arb-oms
! cargo tree --locked -p arb-desk-api -e normal | grep -E '\b(sqlx|arb-security|arb-venues|arb-oms)\b' \
  && echo "PASS: arb-desk-api read-only isolation verified"

# 2) arb-strategy must NEVER link reqwest, tokio-tungstenite, sqlx, or arb-security
! cargo tree --locked -p arb-strategy -e normal | grep -E '\b(reqwest|tokio-tungstenite|sqlx|arb-security)\b' \
  && echo "PASS: arb-strategy pure-kernel isolation verified"

# 3) arb-worker must NEVER link sqlx or arb-security
! cargo tree --locked -p arb-worker -e normal | grep -E '\b(sqlx|arb-security)\b' \
  && echo "PASS: arb-worker hot-path privilege isolation verified"
```

#### Gate 2 — Full Workspace Invariant & Chaos Test Suite

```bash
cargo test --workspace --locked
```

Covers cryptography & `AW3\x01` Wire v3 (`CRC-32C` / Snappy-bomb / HKDF role isolation), `OrderFsm` monotonicity, `AmbiguousTimeout` quarantine, `redb` crash-recovery WAL orphan-leg flattening, BBO-only Fail-Closed L2 gating, VIP0 cost honesty, `Net > 2× Cost` gates, `1×/2×/3×` fee stress monotonicity, double-entry PnL conservation, DSR/PBO overfitting gates, and `72h+` OU half-life stat-arb verification.

#### Gate 3 — Zero-Secret Tracked-Tree Guard

```bash
! git ls-files | grep -E '(^|/)(cluster\.env|\.env(\..+)?|AGENTS\.md|GEMINI\.md|\.idea/|\.agents/|.*\.(pem|key|p12|pfx|secret))$' | grep -v '\.env\.example$' \
  && echo "PASS: zero prohibited secret or credential files tracked"
```

#### Gate 4 — Linux `x86_64` Production Cross-Build (Optional, via `cargo-zigbuild`)

```bash
cargo zigbuild --release --target x86_64-unknown-linux-gnu \
  --bin arb-control-plane \
  --bin arb-reconciler \
  --bin arb-desk-api \
  --bin arb-worker
```

---

### Quick Start

Only sanitized environment templates ([`.env.example`](.env.example) and [`deploy/env/cluster.env.example`](deploy/env/cluster.env.example)) are committed to the repository — never real keys or database credentials:

```bash
cp .env.example .env
# Populate local PostgreSQL test DSN and 32-byte random ARB_CLUSTER_SECRET / ARB_MASTER_KEY
cargo run --bin arb-control-plane
cargo run --bin arb-desk-api
```

---

## 🇨🇳 中文文档

### 为什么构建 `arb-engine`？——把「执行与成本诚实」做成护城河

绝大多数加密货币量化系统在实盘中持续失血，根因往往不是缺少指标，而是回测与执行层在系统性地自欺欺人：默认假设 VIP9 负返佣、幻觉般的无限 L2 深度、零延迟成交、盘口缺失或稳定币脱锚时静默填 `0 / 1.0`，以及网络超时后盲目重发或反向裸对冲。

**`arb-engine`** 从第一性原理出发，将**编译期物理隔离、真实 BBO + VIP0 成本诚实、敌对网络崩溃恢复与反过拟合统计门禁**写进系统底座：

| 核心支柱 | 生产级工程与数理保障 |
| --- | --- |
| **编译期物理权限隔离** | 由 Cargo 依赖图（`cargo tree --locked` CI 门禁）强制锁死，不依赖运行时 `if` 约定。`arb-desk-api` **仅链接** `arb-types`（物理无法触碰 SQL、密钥或下单路径）；`arb-strategy` 传递闭包**零网络、零 SQL、零凭据**（实盘与回放 100% 同源）；`arb-worker` 热路径**零 SQL、零 `arb-security`**。 |
| **BBO + VIP0 现实主义默认配置** | 开箱即按真实**纯一档盘口（`DepthTier::Bbo`）与 6 大交易所（Binance / OKX / Bybit / AstralX / Hotcoin / Hyperliquid）原生 VIP0 费率**校准，严禁隐含平台币折扣、负 Maker 返佣或虚构多档深度。 |
| **单一成本事实源与 `> 2×` 硬门禁** | 全局唯一 9 项 `RoundTripCost` SSOT（双边显式手续费、L2 VWAP 或 BBO 未观测冲击 + 50% 顶档参与度上限、点差穿越、资金费与资金占用拖累、跨稳定币 FX 缓冲、Tick/Lot 截断拖累、逆向选择），策略侧与执行发单侧双重强制 **`净边际 > 2× 保守成本`**。 |
| **敌对网络 OMS 与 `redb` 崩溃 WAL** | 单调 `OrderFsm`、内嵌纯 Rust `redb` `ExecutionCrashWal`（进程崩溃重启后自动核实并平仓孤儿单腿）、网络超时 `AmbiguousTimeout` 隔离冻结（权威核实前严禁重发或反向加倍）、最坏在途敞口预扣，以及独立预留高优先级 `Cancel / Reduce-Only` 逃生限频配额。 |
| **严苛 Fail-Closed 与组合级风控** | 盘口陈旧、滚动窗口未预热或 `USDC/USDT` 汇率缺失/脱锚一律返回 `None` / `f32::NAN`，**绝不静默回退 `0` 或 `1.0`**。内置单币种 / 单交易所 / 净方向组合集中度上限、风险预算动态仓位（`仓位 = 风险预算 / 止损距离`）及连亏/回撤自动降级至 `ShadowPaper` 的存活规则。 |
| **反过拟合统计验真与复式归因** | 默认实盘聚焦高容量、低延迟敏感的结构性 Alpha：**资金费/基差 Carry**（含 Mark-Index 拥挤度 veto、72h 衰减与基差失效退出）与**慢频多日 BTC 中性/协整统计套利**（`72h–1080h` 小时桶 + AR(1)/OU 半衰期检验）；全部 18 套 L2 微观策略在无 5 档深度时自动 Fail-Closed。内置 6 桶复式损益归因 `PnlAttributionBreakdown`、**`1× / 2× / 3×` 费率压力测试**、**Deflated Sharpe Ratio (DSR)** 与分块 **PBO** 过拟合门禁。 |

---

### 系统分层与进程边界

#### 九层无环领域 Crates (`crates/*`)

| 层级 | Crate | 单一职责 | 编译期硬隔离边界 |
| --- | --- | --- | --- |
| L0 | `crates/arb-types` | 领域原语、25 变体 `AlgorithmId`、`RoundTripCost`、`ExitPlan`、`PnlAttributionBreakdown`、`OrderDeliveryCertainty`、v2 HKDF 集群鉴权、`AW3\x01` Wire v3（`bincode` + `CRC-32C` + `Snappy` + `seq_id`）、编译期白名单 `DeskPublic*` DTO | 零 I/O、零网络、零 SQL |
| L1 | `crates/arb-config` | `SystemConfig`、全所 VIP0 费率 SSOT、DSN/密钥脱敏、RCU TOML 热回滚 `ConfigManager` | 零网络、零 SQL |
| L1 | `crates/arb-runtime` | 无锁 `SymbolId(u16)`/`AccountId(u16)` 驻留表、倒排币对索引、合并分片邮箱、6 阶段微秒级 `HdrHistogram`（`P50/P99/P99.9`）、Panic 隔离沙箱 | 零网络、零 SQL |
| L1 | `crates/arb-security` | `SecretCipher`（AES-256-GCM + HKDF）、有界 `spawn_blocking` PBKDF2、RFC 6238 TOTP、ES256 WebAuthn Passkeys、SSRF 守卫、`RbacManager` | 零 SQL 驱动、零 `reqwest` |
| L2 | `crates/arb-state` | 64 字节对齐 `CachePadded<ArcSwapOption<OrderBookSnapshot>>` 无锁行情库、`AccountId` 隔离 `AccountPortfolio`、`InventoryRebalancer`、`SubscriptionGovernor`（默认 `DepthTier::Bbo`） | 零网络、零 SQL、零凭据 |
| L3 | `crates/arb-strategy` | 统一 25 算法 `StrategyPluginRegistry`、资金费 Carry + 慢频多日统计套利（`72h–1080h` OU 半衰期）、50 列 Arrow/Parquet Snappy 特征湖、`15m` Purged-Embargo GBDT 训练器、`1×/2×/3×` 费率压测与 DSR/PBO 回放回测器 | 传递闭包零 `reqwest`、零 `tokio-tungstenite`、零 SQL、零凭据 |
| L3 | `crates/arb-venues` | 6 大交易所（Binance / OKX / Bybit / AstralX / Hotcoin / Hyperliquid）`VenueDriver`、私有订单流 WS Hub、现货/合约划转、`reconcile_ambiguous_order` | 零 SQL 驱动 |
| L4 | `crates/arb-ledger` | 6 交易所实盘现货/衍生品账本同步、30 天滚动已实现结算回放、Reconciler v2 RPC 契约 | 零 SQL 驱动、零 `arb-security`、零 `arb-oms`、零 `arb-strategy` |
| L4 | `crates/arb-oms` | 分片无锁事前硬风控 `RiskEngine`、单调 `OrderFsm`、纯 Rust `redb` 崩溃恢复 WAL、对冲持仓管理 `PositionManager`（Fail-Closed 汇率核算）与 `ExecutionCoordinator` | 零 SQL 驱动 |

#### 四个权限与故障物理隔离进程 (`services/*`)

| 服务二进制 | 默认端口 | 核心职责与权限边界 |
| --- | --- | --- |
| `arb-control-plane` | `:8080` | 异步 `sqlx`（`arb_v7_*` schema + CAS）与内嵌 `redb`、加密密钥金库、4 角色 RBAC、零提币权限资金调度、集群租约签发、策略存活自动降级与 Wire v3 推送流 |
| `arb-reconciler` | `:9092` | 故障隔离后台 6 交易所 REST 账本、已实现资金费/交割结算与钱包余额持续对账进程（`ClusterPrincipalRole::Reconciler`） |
| `arb-desk-api` | `:8081` | **物理只读**观察台网关，仅消费 Wire v3 编译期白名单 `DeskPublicReadModel`（编译期**仅链接** `arb-types`，物理阻断一切写路径与密钥接触） |
| `arb-worker` | `:9091` | 低延迟分片实盘执行节点（4 常驻执行 Actor、`ArcSwap` 租约、本地 `redb` 崩溃恢复 WAL `--wal-path`、发单前最新盘口重估，编译期**零 SQL、零 `arb-security`**） |

---

### 可复现本地验证与快速启动

```bash
# 1) 编译期物理隔离审计（三条命令均须输出 PASS）
! cargo tree --locked -p arb-desk-api -e normal | grep -E '\b(sqlx|arb-security|arb-venues|arb-oms)\b' && echo "PASS: arb-desk-api"
! cargo tree --locked -p arb-strategy -e normal | grep -E '\b(reqwest|tokio-tungstenite|sqlx|arb-security)\b' && echo "PASS: arb-strategy"
! cargo tree --locked -p arb-worker -e normal | grep -E '\b(sqlx|arb-security)\b' && echo "PASS: arb-worker"

# 2) 运行全工作区不变量、风控、混沌崩溃恢复与统计验真测试套件
cargo test --workspace --locked

# 3) 复制脱敏环境变量模板并按需填入本地测试库与 32 字节随机密钥启动
cp .env.example .env
cargo run --bin arb-control-plane
cargo run --bin arb-desk-api
```
