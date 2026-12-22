<div align="center">

# ArbitrageOS · `arb-engine`

**Pure-Rust Multi-Venue Quantitative Execution, Fail-Closed Risk & Cluster Control Engine**

[![arb-engine-ci](https://github.com/dhlyf666666/arb-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/dhlyf666666/arb-engine/actions/workflows/ci.yml)
![Version](https://img.shields.io/badge/version-1.0.0-1d4ed8)
![Rust](https://img.shields.io/badge/rust-2021_edition-ea580c)
![TLS](https://img.shields.io/badge/TLS-pure--Rust_rustls-0f766e)
![Storage](https://img.shields.io/badge/storage-PostgreSQL_%2B_redb_%2B_Arrow%2FParquet-4f46e5)
[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-dc2626)](./LICENSE)

**English** · **[简体中文](./README.zh-CN.md)** · **[Frontend Console (`arb-console`)](https://github.com/dhlyf666666/arb-console)**

</div>

---

## Table of Contents

1. [Overview & First-Principles Design](#1-overview--first-principles-design)
2. [Supported Venues & VIP0 Fee Matrix](#2-supported-venues--vip0-fee-matrix)
3. [System Architecture & Compile-Time Isolation](#3-system-architecture--compile-time-isolation)
4. [`AW3\x01` Wire v3 Binary Protocol & Cryptography](#4-aw3x01-wire-v3-binary-protocol--cryptography)
5. [Quantitative Strategy Taxonomy, Cost Math & Anti-Overfitting Gates](#5-quantitative-strategy-taxonomy-cost-math--anti-overfitting-gates)
6. [Hostile-Network OMS, `OrderFsm` & Crash Recovery](#6-hostile-network-oms-orderfsm--crash-recovery)
7. [Repository Directory Structure](#7-repository-directory-structure)
8. [Getting Started, CLI Reference & Deployment Topologies](#8-getting-started-cli-reference--deployment-topologies)
9. [Reproducible Verification & CI Quality Gates](#9-reproducible-verification--ci-quality-gates)
10. [Security Model & Operational Red Lines](#10-security-model--operational-red-lines)
11. [Contributing & License](#11-contributing--license)

---

## 1. Overview & First-Principles Design

**`arb-engine`** is an institutional-grade, pure-Rust quantitative trading, order management (OMS), and distributed fleet control workspace. It is designed to run multi-exchange spot and perpetual-futures strategies with deterministic accounting, hostile-network fault tolerance, and compile-time privilege boundaries.

Most open-source trading bots diverge catastrophically between backtest and live production because they bake optimistic illusions into their defaults: assumed VIP9 maker rebates, infinite L2 orderbook liquidity, zero-latency fills, silent `0.0` or `1.0` fallbacks when a feed stalls or a stablecoin depegs, and blind order retries after ambiguous network timeouts.

`arb-engine` eliminates these failure modes structurally through **six non-negotiable invariants**:

- **Compile-Time Physical Privilege Isolation**: Enforced by Cargo's acyclic dependency DAG (`cargo tree --locked` CI gates), never by runtime `if` checks. The read-only observer gateway (`arb-desk-api`) links **only** `arb-types`; the alpha kernel (`arb-strategy`) has **zero** HTTP, WebSocket, SQL, or credential crates in its transitive closure (guaranteeing bit-identical Sim-Live parity); the hot-path execution node (`arb-worker`) links **zero** SQL drivers and **zero** `arb-security`.
- **Real-World BBO + VIP0 Defaults**: Calibrated out-of-the-box for **top-of-book feeds (`DepthTier::Bbo`) and raw VIP0 fee tiers** across all 6 venues — zero hidden platform-token discounts, zero assumed maker rebates, and zero phantom multi-level liquidity.
- **T0 `EntryAdmission` Gate & `CanonicalRoundTripLedger` PnL SSOT**: Strategy formulas emit only research/ranking `factor_score_bps` alongside the 9-component `RoundTripCost` (`estimated_cost_bps`), never tradable expected profit. Live new entries are gated exclusively by `entry_admission` (`arb-types`), which requires an auditable, opportunity/symbol/venue/size/snapshot-bound `EdgeEstimate` (`lower_net_bps > 0`, `RawL2`, valid `ValidationStore` model & cost version; otherwise Fail-Closed `0` entry while `ReduceOnlyExit` remains active). Realized PnL is recomputed solely by `CanonicalRoundTripLedger` (`price_pnl_usd + funding_usd + fx_pnl_usd - fee_usd`) and reconciled per account against exchange `Settlement`.
- **96-Bit Decimal Double-Entry Accounting & Fail-Closed Data Hygiene**: All prices, quantities, fees, and balances use `rust_decimal` (96-bit fixed-point). Missing/stale orderbooks, un-warmed rolling windows, or missing/depegged `USDC/USDT` FX rates strictly return `None` or `f32::NAN` — **never** silent `0` or `1.0`.
- **Hostile-Network Execution & Crash-Safe `redb` WAL**: Monotonic `OrderFsm` state lattice, `AmbiguousTimeout` quarantine (never double-fires or blindly reverses an unconfirmed leg), embedded pure-Rust `redb` `ExecutionCrashWal` for post-crash orphan-leg reconciliation and delta flattening, and reserved high-priority `Cancel / Reduce-Only` escape rate-limit quotas.
- **Zero C/OpenSSL Runtime Bloat**: Uses pure-Rust `rustls` (`ring` + `webpki-roots`), pure-Rust `redb`, official Apache `arrow-array` / `parquet` (`Snappy`), and `panic = "unwind"` for per-strategy `std::panic::catch_unwind` fault sandboxes.

---

## 2. Supported Venues & VIP0 Fee Matrix

All 6 venue drivers live under `crates/arb-venues` behind the open-closed `VenueDriver` / `VenueRegistry` traits. Default fee schedules in [`crates/arb-config/config/default.toml`](crates/arb-config/config/default.toml) reflect **raw VIP0 tiers with zero hidden discounts**:

| Venue | Spot & Linear Perp | Public WS Default (`DepthTier::Bbo`) | Private Order/Fill WS | Auth / Signing | Native Settlement Quote | Funding Cadence | Default VIP0 Fees (bps)<br>Spot M/T · Perp M/T |
| --- | :---: | --- | :---: | --- | --- | :---: | :---: |
| **Binance** | Spot + Perp | `@bookTicker` (optional L2) | Supported | `HMAC-SHA256` | `USDT` | `8h` | `10.0 / 10.0` · `2.0 / 5.0` |
| **OKX** | Spot + Perp | `bbo-tbt` (optional L2) | Supported | `HMAC-SHA256` + Passphrase | `USDT` | `8h` | `8.0 / 10.0` · `2.0 / 5.0` |
| **Bybit** | Spot + Perp | `orderbook.1` (optional L2) | Supported | `HMAC-SHA256` | `USDT` | `8h` | `10.0 / 10.0` · `2.0 / 5.5` |
| **AstralX** | Spot + Perp | V10 WS (`depth_full` / `feeRate`) | Supported | `HMAC-SHA256` (V10) | `USDT` | `8h` | `10.0 / 10.0` · `2.0 / 5.0` |
| **Hotcoin** | Spot + Perp | Gzip WS Market Streams | Supported | `HMAC-SHA256` (V2) | `USDT` | `8h` | `10.0 / 20.0` · `2.0 / 6.0` |
| **Hyperliquid** | Spot + Perp | On-Chain L2 / `metaAndAssetCtxs` | Supported | `secp256k1` EIP-712 Phantom Agent | `USDC` (live `[0.97, 1.03]` `USDC/USDT` FX guard) | `1h` | `4.0 / 7.0` · `1.5 / 4.5` |

> **Fail-Closed Cross-Stablecoin FX**: Any Hyperliquid `USDC`-settled leg requires a fresh `USDC/USDT` anchor orderbook (`age <= 120s`) within `[0.97, 1.03]`. If the anchor feed is missing, stale, or depegged, FX resolution returns `None` and halts entry/revaluation rather than assuming `1.0` or zeroing PnL.

---

## 3. System Architecture & Compile-Time Isolation

### 3.1 Acyclic 9-Crate Workspace (`L0 -> L4`) & 4 Fault-Isolated Binaries

```mermaid
flowchart TD
    subgraph Binaries["4 Privilege- and Fault-Isolated Service Binaries (services/*)"]
        CP["arb-control-plane (:8080)\nVault · RBAC · Fleet Lease · sqlx / redb"]
        REC["arb-reconciler (:9092)\n6-Venue REST Ledger and Settlement Sync"]
        WK["arb-worker (:9091)\n4 Sharded Actors · redb Crash WAL\n(Zero SQL · Zero arb-security)"]
        DESK["arb-desk-api (:8081)\nRead-Only Observer Gateway\n(Links ONLY arb-types)"]
    end

    subgraph L4["L4 — Execution Engine and Authoritative Ledger"]
        OMS["arb-oms\nSharded RiskEngine · OrderFsm · redb WAL · PositionManager"]
        LEDGER["arb-ledger\n6-Venue Cash/Perp Sync and 30d Realized Replay"]
    end

    subgraph L3["L3 — Pure Alpha Kernel and Venue Drivers"]
        STRAT["arb-strategy\n25-Variant Registry · Arrow/Parquet Lake · GBDT\n(Zero HTTP · Zero WS · Zero SQL · Zero Credentials)"]
        VENUES["arb-venues\n6-Venue Drivers · Private WS Hub · Ambiguous Reconcile"]
    end

    subgraph L2["L2 — Lock-Free Market and Portfolio State"]
        STATE["arb-state\n64B CachePadded MarketStore · AccountPortfolio · Governor"]
    end

    subgraph L1["L1 — Runtime Primitives, Config and Cryptography"]
        RT["arb-runtime\nInterners · Conflating Mailboxes · HdrHistogram P99.9"]
        CFG["arb-config\nSystemConfig · VIP0 Fee SSOT · RCU TOML Rollback"]
        SEC["arb-security\nAES-256-GCM · HKDF · TOTP · ES256 WebAuthn · RBAC"]
    end

    subgraph L0["L0 — Pure Domain Primitives"]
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

### 3.2 Deterministic Tick-to-Fill & Fail-Closed Lifecycle

```mermaid
flowchart LR
    FEED["6-Venue BBO / L2 Feeds\nPublic WS + Private Order WS"]
    STORE["CachePadded MarketStore\nFreshness and FX Peg Guard\n(Missing -> None / NaN)"]
    KERNEL["Pure Strategy Kernel\n9-Part RoundTripCost\nfactor_score_bps (Research)"]
    RISK["EntryAdmission & RiskEngine\nTarget-Bound EdgeEstimate\nIn-Flight Exposure & Kill-Switch"]
    REVAL["Execution Re-Valuation\nFresh Book Quote and\nSpot Gross-Up Lot SSOT"]
    OMS["OrderFsm and redb WAL\nAmbiguous Quarantine\nEscape Cancel Quota"]
    RECON["Reconciler and Ledger\n6-Bucket Double-Entry PnL\nSurvival Auto-Demotion"]

    FEED --> STORE --> KERNEL --> RISK --> REVAL --> OMS --> RECON
```

### 3.3 Layered Domain Crates (`crates/*`)

| Layer | Crate | Single Responsibility | Compile-Time Isolation Boundary |
| :---: | --- | --- | --- |
| **L0** | `crates/arb-types` | Domain primitives, 25-variant `AlgorithmId`, `RoundTripCost`, `ExitPlan`, `PnlAttributionBreakdown`, `OrderDeliveryCertainty`, v2 HKDF auth, `AW3\x01` Wire v3, compile-time whitelist `DeskPublic*` DTOs | Zero I/O, zero network, zero SQL |
| **L1** | `crates/arb-config` | `SystemConfig`, VIP0 exchange fee SSOT, DSN/secret masking, RCU TOML rollback `ConfigManager` | Zero network, zero SQL |
| **L1** | `crates/arb-runtime` | Lock-free `SymbolId(u16)` / `AccountId(u16)` interners, inverted symbol index, conflating shard mailboxes, 6-stage microsecond `HdrHistogram` (`P50/P99/P99.9`), panic sandbox | Zero network, zero SQL |
| **L1** | `crates/arb-security` | `SecretCipher` (AES-256-GCM + HKDF), bounded `spawn_blocking` PBKDF2, RFC 6238 TOTP, ES256 WebAuthn Passkeys (`p256`), SSRF URL guards, `RbacManager` | Zero SQL drivers, zero `reqwest` |
| **L2** | `crates/arb-state` | 64-byte `CachePadded<ArcSwapOption<OrderBookSnapshot>>` lock-free `MarketStore`, `AccountId`-isolated `AccountPortfolio`, `InventoryRebalancer`, `SubscriptionGovernor` (`DepthTier::Bbo` default) | Zero network, zero SQL, zero credentials |
| **L3** | `crates/arb-strategy` | Unified 25-algorithm `StrategyPluginRegistry`, Funding/Basis Carry, Slow Multi-Day Stat Arb (`72h–1080h` OU half-life), 50-col Arrow/Parquet Snappy lake, `15m` Purged-Embargo GBDT trainer, `1×/2×/3×` fee stress & DSR/PBO backtester | Transitively zero `reqwest`, zero `tokio-tungstenite`, zero SQL, zero credentials |
| **L3** | `crates/arb-venues` | 6-exchange `VenueDriver` / `VenueRegistry`, `DashMap` `CredentialVault`, private user-data WS hub, Spot↔Perp internal transfer API, `reconcile_ambiguous_order` | Zero SQL drivers |
| **L4** | `crates/arb-ledger` | 6-venue live cash/derivatives ledger sync, 30-day rolling realized settlement replay, Reconciler v2 RPC contracts (`LedgerStorageBackend`) | Zero SQL drivers, zero `arb-security`, zero `arb-oms`, zero `arb-strategy` |
| **L4** | `crates/arb-oms` | Sharded lock-free `RiskEngine` (`ArcSwap` + atomic bitmask), monotonic `OrderFsm`, pure-Rust `redb` `ExecutionCrashWal`, `PositionManager`, dual-leg `ExecutionCoordinator` | Zero SQL drivers |

### 3.4 Privilege- & Fault-Isolated Service Binaries (`services/*`)

| Binary | Default Port | Runtime / Storage | Role & Blast-Radius Boundary |
| --- | :---: | --- | --- |
| `arb-control-plane` | `:8080` | 6 Tokio worker threads · async `sqlx` (`arb_v7_*` + CAS) & embedded `redb` | Control plane, encrypted API Vault, 4-role RBAC, zero-withdrawal treasury, fleet lease authority, survival auto-demotion & Wire v3 publisher |
| `arb-reconciler` | `:9092` | 2 Tokio worker threads · stateless REST daemon | Fault-isolated 6-venue REST ledger, realized funding/settlement & wallet balance reconciler (`ClusterPrincipalRole::Reconciler`) |
| `arb-desk-api` | `:8081` | Stateless read-only Axum gateway | **Physically read-only** observer gateway consuming `AW3\x01` Wire v3 `DeskPublicReadModel` (**links ONLY `arb-types`**) |
| `arb-worker` | `:9091` | 4 resident execution shard actors · local `redb` Crash WAL | Low-latency sharded live execution node (`ArcSwap` leases, execution-time fresh re-valuation, **zero SQL, zero `arb-security`**) |

---

## 4. `AW3\x01` Wire v3 Binary Protocol & Cryptography

Internal cluster telemetry and lease streams travel over `AW3\x01` Wire v3 (`crates/arb-types/src/wire_v3.rs`), replacing unverified text JSON polling with bounded, checksummed, Snappy-compressed binary frames:

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|      Magic = "AW3\x01" (0x41 0x57 0x33 0x01, 4 Bytes)         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|      protocol_version (u16)   |       seq_id (u64, 8B) ...    |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                 ... seq_id / ack_seq_id (u64, 8B)             |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                   sent_at_ms (i64, UTC ms, 8B)                |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
| compressed(1B)|         uncompressed_len (u32, 4B)            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|          crc32c (u32 Castagnoli over Header + Payload)        |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|      payload (bincode fixint, Snappy if >= 160 B, <= 4 MiB)   |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

**Built-in Wire & Cryptographic Defenses**:
- **Anti-OOM & Anti-Zip-Bomb Limits**: Hard caps of `MAX_WIRE_V3_PAYLOAD_BYTES = 4 MiB` and `MAX_WIRE_V3_ENVELOPE_BYTES = 4 MiB + 4 KiB` with `reject_trailing_bytes()` and bounded channel backpressure (`capacity = 64`).
- **Fail-Closed `WireDecimal128`**: Fixed 16-byte decimal encoding validates `scale <= 28` and reserved bits on decode; any corrupted bit pattern fails closed instead of silently decoding as `0`.
- **v2 HKDF Role-Scoped Cluster Auth**: `ARB_CLUSTER_SECRET` is **never** sent in cleartext. HKDF-SHA256 derives cryptographically isolated subkeys per `ClusterPrincipalRole` (`Worker`, `Reconciler`, `Desk`) with request-method, path, body-hash, and timestamp anti-replay signing.
- **Vault & Operator Auth**: Exchange credentials and TOTP seeds are encrypted at rest with `AES-256-GCM` + `AAD` (`aes-gcm`), operator passwords use bounded `spawn_blocking` PBKDF2, and interactive governance enforces `ES256` WebAuthn Passkeys (`p256`) + RFC 6238 TOTP.

---

## 5. Quantitative Strategy Taxonomy, Cost Math & Anti-Overfitting Gates

### 5.1 Strategy Families (`AlgorithmId` — 25 Variants)

Default live posture concentrates on **high-capacity, latency-tolerant structural edges** viable under BBO feeds and VIP0 fees. All L2-dependent microstructure strategies are strictly gated on `OrderBookSnapshot::has_multi_level_l2()` (`>= 5` bid and ask levels) and **Fail-Closed** under BBO feeds:

| Strategy Family | Representative Algorithms | Market Data Required | Horizon | Default Live Posture |
| --- | --- | :---: | :---: | :---: |
| **Funding & Basis Carry** | `DerivativesFundingLifecycle` (Spot-Perp), `CrossPerpFundingArb` (`8h` vs `1h`) | **BBO (`DepthTier::Bbo`)** | `8h – 7d` | **Enabled by default** (mark-index crowding veto, 72h carry decay, basis & flip invalidation exits) |
| **Slow Multi-Day Stat Arb** | `QuantPairMeanReversion` (OLS Cointegration), `QuantXsMomentum` (BTC-Neutral Cross-Sectional Residual) | **BBO (`DepthTier::Bbo`)** | `4h – 5d` | **BBO-Compatible** (requires `72h–1080h` causal hourly bars & AR(1)/OU half-life in `[2h, 120h]`) |
| **Spatial / Basis / Triangular** | `SpatialTakerTaker`, `PerpSpatialTaker`, `PerpBasisMeanReversion`, `AutoGraphTriangular`, `SpatialMakerTaker`, `VipVolumeRebalanceAssist` | **Multi-Level L2 (`>= 5` levels)** | `ms – 30m` | Disabled by default; Fail-Closed under BBO |
| **Dislocation & Microstructure** | `DislocationWickSniper`, `QuantObiReversal`, `QuantVolBreakout`, `QuantHlCascade`, `QuantAdaptiveGrid`, `QuantAsMarketMaker`, `QuantCvdDivergence`, `QuantMlGbdt` | **Multi-Level L2 (`>= 5` levels)** | `15s – 15m` | Disabled by default; Fail-Closed under BBO (`NaN` L2 features) |

### 5.2 Unified Cost, Sizing & Double-Entry Attribution Formulas

- **9-Component `RoundTripCost` SSOT (`crates/arb-types/src/lifecycle.rs`)**:
  ```text
  total_cost_bps = entry_fee_bps + exit_fee_bps
                 + entry_vwap_impact_bps + exit_vwap_impact_bps   // L2 VWAP sweep or >= 1.5 bps BBO unobserved impact (<= 50% top-1 cap)
                 + spread_crossing_bps
                 + funding_or_carry_drag_bps                      // funding + 8% APR capital-occupancy drag
                 + fx_cushion_bps                                 // cross-stablecoin USDC/USDT buffer
                 + tick_lot_drag_bps                              // step/tick quantization drag
                 + adverse_selection_bps
  ```
- **T0 Live Entry Admission (`entry_admission`, `crates/arb-types/src/admission.rs`) & T1 Canonical PnL SSOT (`crates/arb-ledger/src/round_trip.rs`)**:
  ```text
  // Research/ranking only (never treated as tradable expected profit):
  factor_score_bps = raw_spread_bps - estimated_cost_bps

  // Live new-entry admission (Fail-Closed unless all invariants hold):
  ADMIT iff edge_estimate is Some(est)
        AND est binds (opportunity_id, algorithm, symbol, venues, notional <= max_notional_usd, feature_snapshot_hash)
        AND est.data_fidelity == RawL2 AND est.lower_net_bps > 0
        AND ValidationStore verifies model_hash, cost_model_version, sample_n, clusters, regime, and expiry
  // ReduceOnlyExit bypasses entry_admission and uses dedicated escape risk quotas.

  // Realized PnL SSOT (per-leg account_id & Option<Decimal> FX, Fail-Closed -> Ambiguous):
  net_pnl_usd = price_pnl_usd + funding_usd + fx_pnl_usd - fee_usd
  ```
- **Risk-Budget Position Sizing & Spot-Buy Gross-Up SSOT**:
  ```text
  notional_usd = min(max_notional_usd, (equity_usd * per_trade_risk_fraction) / (stop_distance_bps / 10_000))
  buy_order_qty = ceil_step(sell_order_qty / (1 - spot_buy_fee_rate))   // guarantees buy_qty * (1 - fee) >= sell_qty
  ```
- **Conserved 6-Bucket Double-Entry `PnlAttributionBreakdown`**: Every position and replay result separates `price_spread_pnl_usd`, `explicit_fees_usd`, `funding_cashflow_usd`, `execution_slippage_usd`, `fx_conversion_pnl_usd`, and `unrealized_mtm_usd` with strict conservation against `net_pnl_usd`.
- **Anti-Overfitting Backtest Gates (`crates/arb-strategy/src/backtest/mod.rs`)**:
  - **`1× / 2× / 3×` Fee Stress Suite** (`run_fee_stress_suite`) verifying monotonic net-PnL degradation under fee multipliers.
  - **Deflated Sharpe Ratio (DSR)** adjusted for skewness, kurtosis, and multiple-testing trial count.
  - **Block-Bootstrap Probability of Backtest Overfitting (PBO)** and `15m` Purged-Embargo GBDT walk-forward splits (stripping `930s` label-overlap boundaries).

---

## 6. Hostile-Network OMS, `OrderFsm` & Crash Recovery

### 6.1 Monotonic `OrderLifecycleState` Lattice (`crates/arb-oms/src/order_fsm.rs`)

Out-of-order REST acknowledgments, private WebSocket fills, and timeout probes are reconciled through a strict partial-order FSM where terminal states (`Filled`, `Canceled`, `Rejected`) are irreversible and cumulative `filled_qty` is monotonically non-decreasing:

```mermaid
stateDiagram-v2
    [*] --> PendingNew
    PendingNew --> Open: Venue Ack
    PendingNew --> PartiallyFilled: Partial Fill WS/REST
    PendingNew --> Ambiguous: Network Timeout / Unknown Delivery
    PendingNew --> Filled: Immediate Fill
    PendingNew --> Rejected: Venue Reject

    Open --> PartiallyFilled: Partial Fill
    Open --> PendingCancel: Cancel Dispatched
    Open --> Filled: Full Fill
    Open --> Canceled: Venue Cancel / IOC Expire

    PartiallyFilled --> PendingCancel: Cancel Remainder
    PartiallyFilled --> Filled: Remaining Qty Filled
    PartiallyFilled --> Canceled: Remainder Canceled

    PendingCancel --> Filled: Fill Raced Cancel
    PendingCancel --> Canceled: Cancel Confirmed
    PendingCancel --> Ambiguous: Cancel Timeout

    Ambiguous --> Open: Authoritative Reconcile (Resting)
    Ambiguous --> PartiallyFilled: Authoritative Reconcile (Partial)
    Ambiguous --> Filled: Authoritative Reconcile (Filled)
    Ambiguous --> Canceled: Authoritative Reconcile (Zero Exposure)
    Ambiguous --> Rejected: Authoritative Reconcile (Not Found / Rejected)

    Filled --> [*]
    Canceled --> [*]
    Rejected --> [*]
```

### 6.2 Crash Safety, Risk Ceilings & Survival Rules

- **Embedded `redb` `ExecutionCrashWal`**: Dual-leg intents and exit plans are persisted atomically before venue dispatch. On worker restart, any in-flight orphaned leg is reconciled against the exchange before flattening residual delta — never assuming `0` fill.
- **Pre-Trade Worst-Case Exposure & Concentration Caps**: Reserves `confirmed_exposure + worst_case_inflight_exposure` before firing orders, enforcing `max_total_exposure_usd`, `max_single_symbol_exposure_usd`, `max_single_venue_exposure_usd`, `max_net_directional_exposure_usd`, and `max_per_trade_risk_pct`.
- **Reserved Escape Rate-Limit Quotas**: `Cancel` and `Reduce-Only` unwind orders draw from dedicated high-priority rate-limit buckets so entry bursts can never starve emergency exits.
- **Fault Sandboxes & Survival Auto-Demotion**: Every strategy plugin executes inside `std::panic::catch_unwind` (quarantining a panicking strategy without impacting sibling strategies). Live strategy instances automatically demote to `ShadowPaper` upon exceeding `max_consecutive_losing_trades` (default `8`) or `max_drawdown_demotion_pct` (default `2.0%`).

---

## 7. Repository Directory Structure

```text
arb-engine/
├── Cargo.toml                         # Virtual Rust workspace (v1.0.0, edition 2021, MIT)
├── Cargo.lock                         # Pinned lockfile enforced by CI (--locked)
├── .env.example                       # Sanitized local development environment template
├── .github/workflows/ci.yml           # Secret guard + 3 cargo-tree isolation gates + full workspace tests
├── crates/                            # 9 acyclic layered domain libraries (L0 -> L4)
│   ├── arb-types/                     # L0: AlgorithmId (25), RoundTripCost, ExitPlan, Wire v3, DeskPublic*
│   ├── arb-config/                    # L1: SystemConfig, VIP0 fee schedules, config/{default,worker.default}.toml
│   ├── arb-runtime/                   # L1: Symbol/Account interners, shard mailboxes, HdrHistogram P99.9
│   ├── arb-security/                  # L1: AES-256-GCM Vault, HKDF, PBKDF2, TOTP, ES256 Passkeys, RBAC
│   ├── arb-state/                     # L2: CachePadded MarketStore, AccountPortfolio, SubscriptionGovernor
│   ├── arb-strategy/                  # L3: 25-algo registry, Carry, Slow Stat Arb, Arrow/Parquet, GBDT, Backtester
│   ├── arb-venues/                    # L3: 6-exchange drivers, Private WS Hub, Ambiguous order reconciler
│   ├── arb-ledger/                    # L4: 6-venue cash/perp ledger sync & 30d realized settlement replay
│   └── arb-oms/                       # L4: Sharded RiskEngine, OrderFsm, redb Crash WAL, PositionManager
├── services/                          # 4 privilege- and fault-isolated executable binaries
│   ├── arb-control-plane/             # (:8080) Control-Plane API, Vault, RBAC, Fleet Lease & Wire v3 streams
│   ├── arb-reconciler/                # (:9092) Standalone 6-venue REST ledger & balance reconciler daemon
│   ├── arb-desk-api/                  # (:8081) Physically read-only Desk observer gateway (links ONLY arb-types)
│   └── arb-worker/                    # (:9091) Sharded low-latency execution worker (zero SQL, zero arb-security)
└── deploy/
    ├── env/cluster.env.example        # Sanitized production cluster environment template
    ├── systemd/                       # systemd unit files for all 4 isolated binaries
    └── caddy/Caddyfile                # Reverse-proxy TLS template
```

---

## 8. Getting Started, CLI Reference & Deployment Topologies

### Prerequisites

- **Rust**: Stable toolchain (`1.82+`, Edition 2021) via `rustup`
- **Database**: PostgreSQL `15+` for production Control-Plane (`sqlx`), or zero-config local embedded storage for `paper` sandbox evaluation
- **Cross-Compilation (optional)**: `cargo-zigbuild` + `zig` for building Linux `x86_64-unknown-linux-gnu` release binaries from macOS/ARM64

### Mode A — Local `paper` Sandbox Quick Start

```bash
git clone https://github.com/dhlyf666666/arb-engine.git
cd arb-engine
cp .env.example .env

# Terminal 1: Launch Control-Plane (:8080) in safe paper mode
cargo run --bin arb-control-plane

# Terminal 2: Launch Physically Read-Only Desk Gateway (:8081)
cargo run --bin arb-desk-api -- --admin-upstream http://127.0.0.1:8080
```

### Mode B — Full 4-Process Distributed Cluster Topology

```bash
# 1. Control-Plane (:8080) delegating 6-venue REST ledger sync to arb-reconciler
cargo run --release --bin arb-control-plane -- \
  --host 0.0.0.0 --port 8080 --external-reconciler --data-dir ./data

# 2. Fault-Isolated 6-Venue Reconciler Daemon (:9092)
cargo run --release --bin arb-reconciler -- \
  --reconciler-id reconciler-local-01 --control-url http://127.0.0.1:8080 --poll-interval-secs 20

# 3. Physically Read-Only Observation Desk Gateway (:8081)
cargo run --release --bin arb-desk-api -- \
  --host 0.0.0.0 --port 8081 --admin-upstream http://127.0.0.1:8080

# 4. Sharded Execution Worker (:9091) with persistent redb Crash-Recovery WAL
cargo run --release --bin arb-worker -- \
  --node-id worker-local-01 --region ap-southeast-1 --zone az1 \
  --control-url http://127.0.0.1:8080 --shards 4 --mode paper --feed live \
  --wal-path ./data/worker-crash-wal.redb
```

### Service CLI Reference

| Binary | Key Flags & Defaults |
| --- | --- |
| `arb-control-plane` | `--host 0.0.0.0`, `--port 8080`, `--desk-api-url http://127.0.0.1:8081`, `--config <path>`, `--data-dir <path>`, `--no-reference-feed`, `--purge-demo-data`, `--external-reconciler` |
| `arb-reconciler` | `--reconciler-id reconciler-sg-prod-01`, `--control-url http://127.0.0.1:8080`, `--poll-interval-secs 20`, `--listen-host 127.0.0.1`, `--listen-port 9092` |
| `arb-desk-api` | `--host 0.0.0.0`, `--port 8081`, `--admin-upstream http://127.0.0.1:8080`, `--allow-insecure-http` (non-loopback upstreams require `https://`) |
| `arb-worker` | `--node-id <id>`, `--region ap-northeast-1`, `--zone tokyo-az1`, `--control-url http://127.0.0.1:8080`, `--listen-host 127.0.0.1`, `--listen-port 9091`, `--shards 4`, `--tags spot,perp,uta`, `--mode paper\|live`, `--feed live\|hybrid_auto\|simulated`, `--config <path>`, `--wal-path <path>`, `--allow-insecure-http` |

### Key Environment Variables (`.env.example` / `deploy/env/cluster.env.example`)

| Variable | Description | Default / Example |
| --- | --- | --- |
| `ARB_EXECUTION_MODE` | Execution mode (`paper` or `live`) | `paper` |
| `ARB_FEED_MODE` | Market feed mode (`live`, `hybrid_auto`, `simulated`) | `hybrid_auto` |
| `ARB_CLUSTER_SECRET` | Master secret for HKDF-SHA256 role-isolated cluster subkeys | 64-hex random string |
| `ARB_MASTER_KEY` / `ARB_VAULT_MASTER_KEY` | AES-256-GCM master passphrase encrypting API keys & TOTP seeds at rest | 64-hex random string |
| `ARB_STRICT_SECRETS` | Refuse startup if default dev secrets are detected | `false` (`true` in prod) |
| `ARB_DATABASE_DRIVER` / `ARB_DB_DRIVER` | Control-Plane relational backend (`postgres` or `sqlite`) | `postgres` |
| `ARB_DATABASE_URL` / `ARB_DB_*` | PostgreSQL connection parameters (`sslmode=require` in prod) | — |
| `ARB_DATABASE_FALLBACK_SQLITE` | Must be `false` in production to prevent silent SQLite split-brain | `false` |
| `ARB_EXTERNAL_RECONCILER` | Delegate 6-venue REST ledger polling to `arb-reconciler` (`:9092`) | `false` |
| `ARB_ALLOWED_ORIGINS` | Comma-separated CORS origins for `@arb/admin` and `@arb/desk` | `https://arb-admin.vercel.app,...` |

Production `systemd` unit files and a TLS reverse-proxy `Caddyfile` are provided under [`deploy/systemd/`](deploy/systemd/) and [`deploy/caddy/Caddyfile`](deploy/caddy/Caddyfile).

---

## 9. Reproducible Verification & CI Quality Gates

All 4 gates match [`.github/workflows/ci.yml`](.github/workflows/ci.yml) verbatim:

```bash
# Gate 1: Compile-time physical privilege isolation (all 3 must print PASS)
! cargo tree --locked -p arb-desk-api -e normal | grep -E '\b(sqlx|arb-security|arb-venues|arb-oms)\b' && echo "PASS: arb-desk-api"
! cargo tree --locked -p arb-strategy -e normal | grep -E '\b(reqwest|tokio-tungstenite|sqlx|arb-security)\b' && echo "PASS: arb-strategy"
! cargo tree --locked -p arb-worker -e normal | grep -E '\b(sqlx|arb-security)\b' && echo "PASS: arb-worker"

# Gate 2: Full workspace unit, integration, chaos & anti-overfitting test suite
cargo test --workspace --locked

# Gate 3: Zero-secret tracked-tree verification
! git ls-files | grep -E '(^|/)(cluster\.env|\.env(\..+)?|AGENTS\.md|GEMINI\.md|\.idea/|\.agents/|.*\.(pem|key|p12|pfx|secret))$' | grep -v '\.env\.example$' \
  && echo "PASS: zero prohibited secret files tracked"

# Gate 4: Linux x86_64 release cross-compilation (optional, requires cargo-zigbuild)
cargo zigbuild --release --target x86_64-unknown-linux-gnu \
  --bin arb-control-plane \
  --bin arb-reconciler \
  --bin arb-desk-api \
  --bin arb-worker
```

---

## 10. Security Model & Operational Red Lines

- **Zero-Withdrawal API Keys**: Exchange API keys stored in the encrypted Vault must **never** hold withdrawal permissions; treasury monitoring enforces zero-withdrawal-key policies and pauses on drift.
- **Mandatory TLS Across Hosts**: Both `arb-worker` and `arb-desk-api` refuse non-loopback `http://` Control-Plane URLs by default unless explicitly overridden for isolated local testing.
- **Zero Secrets in Git**: `.env`, `cluster.env`, `*.pem`, `*.key`, `*.secret`, `*.redb`, and `*.parquet` are ignored and actively blocked by CI.
- **Responsible Disclosure**: Do not open public issues for security vulnerabilities; report them privately to the repository maintainers with reproduction steps.

---

## 11. Contributing & License

Contributions are welcome, subject to strict adherence to the workspace's architectural and quantitative invariants:

1. **Preserve Acyclic Isolation**: Never introduce `sqlx`, `reqwest`, `tokio-tungstenite`, or `arb-security` into forbidden crates (`cargo tree --locked` CI gates must pass).
2. **Zero Float Money Math & Fail-Closed Boundaries**: Use `rust_decimal::Decimal` for all prices, quantities, fees, and PnL; never substitute `0` or `1.0` for missing market data or FX rates.
3. **Single Source of Truth**: Never duplicate fee tables, lot quantization, exit barriers, or deduplication logic across crates.
4. **Property & Chaos Verification**: Accompany behavioral changes with invariant or fault-injection tests (never static hand-crafted positive-PnL tapes).

Licensed under the **MIT + NO CLAUDE License (`MITNC-1.0`)** (`SPDX-License-Identifier: LicenseRef-MITNC-1.0`) — permissive MIT-style terms for everyone except Anthropic, PBC, its affiliates, crawlers, training/evaluation pipelines, and Claude models/products (see [`LICENSE`](./LICENSE) and `[workspace.package]` in [`Cargo.toml`](Cargo.toml)).
