# `arb-engine` — ArbitrageOS Core Trading & Control Engine

Pure-Rust institutional multi-venue quantitative arbitrage & execution engine organized as a zero-cycle layered Cargo Workspace (`L0 -> L4` domain crates + 4 privilege-isolated binaries).

## Workspace Architecture

### 1. Layered Domain Crates (`crates/*`)

| Layer | Crate | Single Responsibility | Compile-Time Boundary |
| --- | --- | --- | --- |
| L0 | `crates/arb-types` | Domain primitives, 18-variant `AlgorithmId`, v2 HKDF Cluster Auth, `AW3\x01` Wire v3 (`bincode` + `CRC-32C` + `Snappy`), `DeskPublic*` whitelist DTOs | Zero I/O, zero network, zero SQL |
| L1 | `crates/arb-config` | `SystemConfig`, DSN/secret masking, RCU TOML rollback `ConfigManager` | Zero network, zero SQL |
| L1 | `crates/arb-runtime` | `SymbolId(u16)`/`AccountId(u16)` interners, conflating shard mailboxes, `hdrhistogram` 6-stage microsecond P50/P99/P99.9 latency histograms, fault sandbox | Zero network, zero SQL |
| L1 | `crates/arb-security` | `SecretCipher` (AES-256-GCM + HKDF), bounded PBKDF2, RFC 6238 TOTP, ES256 WebAuthn Passkeys, SSRF guards, `RbacManager` | Zero SQL drivers, zero `reqwest` |
| L2 | `crates/arb-state` | 64-byte `CachePadded<ArcSwapOption<OrderBookSnapshot>>` lock-free `MarketStore`, `AccountId`-isolated `AccountPortfolio` | Zero network, zero SQL, zero credentials |
| L3 | `crates/arb-strategy` | Unified 18-strategy `StrategyPluginRegistry`, official Apache Arrow/Parquet 50-col Snappy lake, `15m` Purged-Embargo GBDT, real historical tick-replay backtester | Transitively zero `reqwest`, zero `tokio-tungstenite`, zero SQL, zero credentials |
| L3 | `crates/arb-venues` | Open-Closed `VenueDriver`/`VenueRegistry` (6 exchanges), `DashMap` `CredentialVault`, 6-venue Private User Data WS Hub, internal Spot<->Perp transfer API | Zero SQL drivers |
| L4 | `crates/arb-ledger` | Six-venue live cash/derivatives ledger sync, 30-day rolling realized settlement replay, Reconciler v2 RPC contracts | Zero SQL drivers, zero `arb-security`, zero `arb-oms`, zero `arb-strategy` |
| L4 | `crates/arb-oms` | Sharded lock-free `RiskEngine`, monotonic `OrderFsm`, pure-Rust `redb` `ExecutionCrashWal` (orphaned-leg auto-flatten), hedged `PositionManager`, `ExecutionCoordinator` | Zero SQL drivers |

### 2. Four Privilege-Isolated Binaries (`services/*`)

| Service & Binary | Default Port | Responsibility |
| --- | --- | --- |
| `arb-control-plane` | `:8080` | Native async `sqlx` (`arb_v7_*` schema + CAS + `--import-legacy-tables`) & embedded `redb`, Vault, RBAC, Zero-Withdrawal-Key Treasury, Fleet Lease Authority & Wire v3 Streams |
| `arb-reconciler` | `:9092` | Fault-isolated background 6-venue REST ledger, realized settlement & wallet balance reconciler (`ClusterPrincipalRole::Reconciler`) |
| `arb-desk-api` | `:8081` | Physically isolated read-only observer gateway speaking Wire v3 over compile-time whitelist `DeskPublicReadModel` (links **only** `arb-types`) |
| `arb-worker` | `:9091` | Low-latency sharded live execution worker node (4 resident execution actors, `ArcSwap` leases, local `redb` crash-recovery WAL `--wal-path`, zero SQL, zero `arb-security`) |

## Build & Verification

```bash
# Run full workspace unit & integration tests
cargo test --workspace

# Cross-compile Linux x86_64 production binaries
cargo zigbuild --release --target x86_64-unknown-linux-gnu \
  --bin arb-control-plane \
  --bin arb-reconciler \
  --bin arb-desk-api \
  --bin arb-worker
```
