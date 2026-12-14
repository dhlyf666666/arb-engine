# `arb-engine` — ArbitrageOS Core Trading & Control Engine

[![arb-engine-ci](https://github.com/dhlyf666666/arb-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/dhlyf666666/arb-engine/actions/workflows/ci.yml)
![Version](https://img.shields.io/badge/version-1.0.0-blue)
![Rust](https://img.shields.io/badge/rust-2021_edition-orange)
![License](https://img.shields.io/badge/license-MIT-green)

纯 Rust 机构级多交易所量化套利、低延迟执行与集群控制面引擎，采用**无环分层领域工作区（`L0 -> L4` 共 9 个领域 Crate）+ 4 个权限与故障物理隔离的独立服务进程**架构。前端双控制台仓库见 [`dhlyf666666/arb-console`](https://github.com/dhlyf666666/arb-console)。

---

## 1. 系统架构与物理隔离拓扑

```mermaid
flowchart TD
    subgraph Binaries["4 Privilege- & Fault-Isolated Binaries (services/*)"]
        CP["arb-control-plane (:8080)<br/>Vault · RBAC · Fleet Lease · sqlx/redb"]
        REC["arb-reconciler (:9092)<br/>6-Venue REST Ledger & Settlement Sync"]
        WK["arb-worker (:9091)<br/>4 Sharded Execution Actors · redb Crash WAL<br/>(Zero SQL · Zero arb-security)"]
        DESK["arb-desk-api (:8081)<br/>Read-Only Observer Gateway<br/>(Links ONLY arb-types)"]
    end

    subgraph L4["L4 — Execution & Ledger"]
        OMS["arb-oms<br/>Sharded RiskEngine · OrderFsm · Crash WAL"]
        LEDGER["arb-ledger<br/>6-Venue Cash/Perp Ledger & 30d Settlement Replay"]
    end

    subgraph L3["L3 — Quantitative Alpha & Venue Drivers"]
        STRAT["arb-strategy<br/>18-Strategy Registry · Arrow/Parquet Lake · GBDT<br/>(Zero Network · Zero SQL · Zero Credentials)"]
        VENUES["arb-venues<br/>6-Exchange Drivers · Private WS Hub · Ambiguous Reconcile"]
    end

    subgraph L2["L2 — Lock-Free Market & Portfolio State"]
        STATE["arb-state<br/>CachePadded OrderBook Store · AccountPortfolio"]
    end

    subgraph L1["L1 — Runtime, Config & Security"]
        RT["arb-runtime<br/>Interners · Conflating Mailboxes · HdrHistogram P99.9"]
        CFG["arb-config<br/>SystemConfig · Secret Masking · RCU Rollback"]
        SEC["arb-security<br/>AES-256-GCM · HKDF · TOTP · ES256 WebAuthn · RBAC"]
    end

    subgraph L0["L0 — Pure Domain Primitives"]
        TYPES["arb-types<br/>AlgorithmId (18) · Wire v3 (AW3\\x01) · DeskPublic* Whitelist DTOs"]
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

### 1.1 九层无环领域 Crates (`crates/*`)

| 层级 | Crate | 单一职责 | 编译期硬隔离边界 |
| --- | --- | --- | --- |
| L0 | `crates/arb-types` | 领域原语、18 策略 `AlgorithmId`、`OrderDeliveryCertainty`、v2 HKDF 集群鉴权、`AW3\x01` Wire v3（`bincode` + `CRC-32C` + `Snappy` + `seq_id`）、编译期白名单 `DeskPublic*` DTO | 零 I/O、零网络、零 SQL |
| L1 | `crates/arb-config` | `SystemConfig`、DSN/密钥脱敏、RCU TOML 热回滚 `ConfigManager` | 零网络、零 SQL |
| L1 | `crates/arb-runtime` | 无锁 `SymbolId(u16)`/`AccountId(u16)` 驻留表、合并分片邮箱、`hdrhistogram` 6 阶段微秒级 P50/P99/P99.9 延迟追踪、故障沙箱 | 零网络、零 SQL |
| L1 | `crates/arb-security` | `SecretCipher`（AES-256-GCM + HKDF）、有界 `spawn_blocking` PBKDF2、RFC 6238 TOTP、ES256 WebAuthn Passkeys、SSRF 守卫、`RbacManager` | 零 SQL 驱动、零 `reqwest` |
| L2 | `crates/arb-state` | 64 字节对齐 `CachePadded<ArcSwapOption<OrderBookSnapshot>>` 无锁行情库、`AccountId` 隔离 `AccountPortfolio`、`InventoryRebalancer` | 零网络、零 SQL、零凭据 |
| L3 | `crates/arb-strategy` | 统一 18 策略 `StrategyPluginRegistry`、50 列 Apache Arrow/Parquet Snappy 特征湖、`15m` Purged-Embargo GBDT 训练器、真实逐笔回放回测器 | 传递闭包零 `reqwest`、零 `tokio-tungstenite`、零 SQL、零凭据 |
| L3 | `crates/arb-venues` | 6 大交易所（Binance / OKX / Bybit / Bitget / Gate / Hyperliquid）`VenueDriver`、私有订单流 WS Hub、现货/合约内部划转、`Ambiguous` 订单权威核实 | 零 SQL 驱动 |
| L4 | `crates/arb-ledger` | 6 交易所实盘现货/衍生品账本同步、30 天滚动已实现结算回放、Reconciler v2 RPC 契约 | 零 SQL 驱动、零 `arb-security`、零 `arb-oms`、零 `arb-strategy` |
| L4 | `crates/arb-oms` | 分片无锁事前硬风控 `RiskEngine`、单调 `OrderFsm`、纯 Rust `redb` 崩溃恢复 WAL（孤儿腿自动平仓）、双腿对冲 `ExecutionCoordinator` | 零 SQL 驱动 |

### 1.2 四个权限与故障物理隔离进程 (`services/*`)

| 服务二进制 | 默认端口 | 核心职责与权限边界 |
| --- | --- | --- |
| `arb-control-plane` | `:8080` | 异步 `sqlx`（`arb_v7_*` schema + CAS）与内嵌 `redb` 存储、密钥金库、RBAC、零提币权限资金调度、集群租约签发与 Wire v3 推送流 |
| `arb-reconciler` | `:9092` | 故障隔离后台 6 交易所 REST 账本、已实现资金费/交割结算与钱包余额持续对账进程（`ClusterPrincipalRole::Reconciler`） |
| `arb-desk-api` | `:8081` | **物理只读**观察台网关，仅解析 Wire v3 编译期白名单 `DeskPublicReadModel`（编译期**仅链接** `arb-types`，物理阻断一切写路径与密钥接触） |
| `arb-worker` | `:9091` | 低延迟分片实盘执行节点（4 常驻执行 Actor、`ArcSwap` 租约、本地 `redb` 崩溃恢复 WAL `--wal-path`，编译期**零 SQL、零 `arb-security`**） |

---

## 2. 工程与安全边界验证指南（Reproducible Verification）

克隆仓库后，可在本地逐项执行以下 **4 道确定性门禁**（与 [`.github/workflows/ci.yml`](.github/workflows/ci.yml) 完全同源），验证编译期架构隔离、量化风控不变量、零敏感信息泄漏与交叉编译产物：

### 验证 1：编译期物理权限隔离审计（`cargo tree` 零越权链接验证）

验证只读网关、策略纯计算内核与热路径执行节点在编译期依赖图上物理隔绝越权模块（输出均应为 `PASS`）：

```bash
# 1) 验证 arb-desk-api 零数据库、零安全密钥库、零交易所驱动、零 OMS 下单模块链接
! cargo tree -p arb-desk-api -e normal | grep -E '\b(sqlx|arb-security|arb-venues|arb-oms)\b' && echo "PASS: arb-desk-api read-only isolation verified"

# 2) 验证 arb-strategy 量化策略内核零 HTTP、零 WebSocket、零数据库、零密钥模块链接（实盘/回测 100% 同源无副作用）
! cargo tree -p arb-strategy -e normal | grep -E '\b(reqwest|tokio-tungstenite|sqlx|arb-security)\b' && echo "PASS: arb-strategy pure-kernel isolation verified"

# 3) 验证 arb-worker 热路径执行节点零 SQL 驱动、零密钥治理模块链接
! cargo tree -p arb-worker -e normal | grep -E '\b(sqlx|arb-security)\b' && echo "PASS: arb-worker hot-path privilege isolation verified"
```

### 验证 2：全工作区单元与集成测试套件（236 项确定性验证）

```bash
cargo test --workspace --locked
```

测试套件覆盖的核心不变量包括：
- **通信与密码学边界**：`AW3\x01` Wire v3 帧 `CRC-32C` 损坏拦截、Snappy 解压炸弹拦截、v2 HKDF 集群角色越权拦截、AES-256-GCM 密文篡改拦截、ES256 WebAuthn Passkey 与 RFC 6238 TOTP 校验。
- **执行与崩溃恢复（OMS / WAL）**：`OrderFsm` 单调状态跃迁、网络超时 `Ambiguous` 不确定态冻结隔离、`redb` 崩溃恢复 WAL 重启后孤儿单腿自动对冲平仓。
- **事前硬风控与微观摩擦（Risk / Microstructure）**：在途最坏敞口预扣、稳定币汇率锚定新鲜度（`MAX_FRESH_FX_PEG_AGE_MS`）与真实脱锚 Fail-Closed 熔断、Hyperliquid L2 深度 VWAP 冲击探测与目标杠杆收敛防死锁回归验证。
- **量化回放一致性**：50 列 Arrow/Parquet 特征湖读写守恒与 18 策略历史逐笔无前视偏差回放验证。

### 验证 3：Git 跟踪树零敏感凭据门禁验证

```bash
! git ls-files | grep -E '(^|/)(cluster\.env|\.env(\..+)?|AGENTS\.md|GEMINI\.md|\.idea/|\.agents/|.*\.(pem|key|p12|pfx|secret))$' | grep -v '\.env\.example$' \
  && echo "PASS: zero prohibited secret or credential files tracked"
```

### 验证 4：Linux `x86_64` 生产二进制交叉编译验证（可选，需安装 `cargo-zigbuild`）

```bash
cargo zigbuild --release --target x86_64-unknown-linux-gnu \
  --bin arb-control-plane \
  --bin arb-reconciler \
  --bin arb-desk-api \
  --bin arb-worker
```

---

## 3. 配置模板与本地启动参考

仓库仅提供脱敏环境变量模板（[`.env.example`](.env.example) 与 [`deploy/env/cluster.env.example`](deploy/env/cluster.env.example)），不包含任何真实密钥或生产连接串：

```bash
cp .env.example .env
# 按需填入本地 PostgreSQL 测试库与 32 字节随机 ARB_CLUSTER_SECRET / ARB_MASTER_KEY 后启动：
cargo run --bin arb-control-plane
cargo run --bin arb-desk-api
```
