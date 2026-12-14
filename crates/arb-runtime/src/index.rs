use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arb_types::split_symbol;
use arc_swap::ArcSwap;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

/// 确定性 64 位 FNV-1a 哈希函数，确保分布式多节点对同一币对的分片映射完全一致。
pub fn fnv1a_hash64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// 按基础资产亲和性（如 `"ETH/BTC"` 与 `"ETH/USDT"` 共享 `"ETH"`）将交易对映射至分片 `[0..num_shards)`。
pub fn consistent_shard_for_symbol(symbol: &str, num_shards: usize) -> usize {
    let shards = num_shards.max(1);
    let partition_key = split_symbol(symbol).map(|(base, _)| base).unwrap_or(symbol);
    (fnv1a_hash64(partition_key.as_bytes()) as usize) % shards
}

/// 单个交易对的零拷贝路由分发表项：使用 `Arc` 切片与驻留字符串，使热路径查询仅产生原子引用计数增减。
#[derive(Debug, Clone)]
pub struct SymbolDispatchEntry {
    pub interned_symbol: Arc<str>,
    pub shard_id: usize,
    pub strategy_ids: Arc<[String]>,
    pub triangle_indices: Arc<[usize]>,
}

#[derive(Debug, Clone)]
struct DispatchTableInner {
    num_shards: usize,
    entries: HashMap<String, SymbolDispatchEntry>,
    total_strategies: usize,
    total_bindings: usize,
    pruned_pct: Decimal,
}

/// 无锁读 RCU 风格 `O(1)` 币对到策略实例与三角环路的倒排路由索引，消除逐帧全表扫描与读写锁争用。
#[derive(Clone)]
pub struct InvertedSymbolIndex {
    inner: Arc<ArcSwap<DispatchTableInner>>,
}

impl Default for InvertedSymbolIndex {
    fn default() -> Self {
        Self::new(4)
    }
}

impl InvertedSymbolIndex {
    pub fn new(num_shards: usize) -> Self {
        let shards = num_shards.clamp(1, 64);
        Self {
            inner: Arc::new(ArcSwap::from_pointee(DispatchTableInner {
                num_shards: shards,
                entries: HashMap::new(),
                total_strategies: 0,
                total_bindings: 0,
                pruned_pct: dec!(0),
            })),
        }
    }

    /// 当路由规则、策略租约或分片数变更时，在后台构建新表并原子替换 RCU 指针。
    pub fn rebuild(
        &self,
        enabled_symbols: &[String],
        strategy_bindings: &[(String, Vec<String>)],
        triangles: &[(String, String, String)],
        num_shards: usize,
    ) {
        let shards = num_shards.clamp(1, 64);
        let all_syms = collect_all_indexed_symbols(enabled_symbols, strategy_bindings, triangles);
        let (entries, total_bindings) =
            build_dispatch_entries(&all_syms, strategy_bindings, triangles, shards);
        let pruned_pct = compute_pruned_pct(entries.len(), strategy_bindings.len(), total_bindings);

        let next = Arc::new(DispatchTableInner {
            num_shards: shards,
            entries,
            total_strategies: strategy_bindings.len(),
            total_bindings,
            pruned_pct,
        });
        self.inner.store(next);
    }

    pub fn lookup(&self, symbol: &str) -> Option<SymbolDispatchEntry> {
        let snap = self.inner.load();
        snap.entries.get(symbol).cloned()
    }

    pub fn shard_for(&self, symbol: &str) -> usize {
        self.resolve_shard_and_symbol(symbol).0
    }

    /// 同时在一次无锁原子快照中解析目标分片编号与预驻留的 `Arc<str>` 符号，实现热路径零锁零堆分配入队。
    #[inline]
    pub fn resolve_shard_and_symbol(&self, symbol: &str) -> (usize, Option<Arc<str>>) {
        let snap = self.inner.load();
        match snap.entries.get(symbol) {
            Some(entry) => (entry.shard_id, Some(Arc::clone(&entry.interned_symbol))),
            None => (consistent_shard_for_symbol(symbol, snap.num_shards), None),
        }
    }

    pub fn symbols_for_shard(&self, shard_id: usize) -> Vec<String> {
        let snap = self.inner.load();
        let mut out: Vec<String> = snap
            .entries
            .iter()
            .filter(|(_, v)| v.shard_id == shard_id)
            .map(|(k, _)| k.clone())
            .collect();
        out.sort();
        out
    }

    pub fn stats(&self) -> (usize, usize, usize, Decimal) {
        let snap = self.inner.load();
        (
            snap.num_shards,
            snap.entries.len(),
            snap.total_bindings,
            snap.pruned_pct,
        )
    }

    pub fn total_strategies(&self) -> usize {
        self.inner.load().total_strategies
    }
}

fn collect_all_indexed_symbols(
    enabled_symbols: &[String],
    strategy_bindings: &[(String, Vec<String>)],
    triangles: &[(String, String, String)],
) -> HashSet<String> {
    let mut all_syms: HashSet<String> = enabled_symbols.iter().cloned().collect();
    for (_, syms) in strategy_bindings {
        for sym in syms {
            all_syms.insert(sym.clone());
        }
    }
    for (l1, l2, l3) in triangles {
        all_syms.insert(l1.clone());
        all_syms.insert(l2.clone());
        all_syms.insert(l3.clone());
    }
    all_syms
}

fn build_dispatch_entries(
    all_syms: &HashSet<String>,
    strategy_bindings: &[(String, Vec<String>)],
    triangles: &[(String, String, String)],
    shards: usize,
) -> (HashMap<String, SymbolDispatchEntry>, usize) {
    let mut strat_map: HashMap<String, Vec<String>> = HashMap::with_capacity(all_syms.len());
    let mut tri_map: HashMap<String, Vec<usize>> = HashMap::with_capacity(all_syms.len());

    let mut total_bindings = 0usize;
    for (inst_id, syms) in strategy_bindings {
        for sym in syms {
            if all_syms.contains(sym) {
                let list = strat_map.entry(sym.clone()).or_default();
                if !list.contains(inst_id) {
                    list.push(inst_id.clone());
                    total_bindings += 1;
                }
            }
        }
    }

    for (idx, (l1, l2, l3)) in triangles.iter().enumerate() {
        for leg_sym in [l1, l2, l3] {
            if all_syms.contains(leg_sym) {
                let list = tri_map.entry(leg_sym.clone()).or_default();
                if !list.contains(&idx) {
                    list.push(idx);
                }
            }
        }
    }

    let mut entries = HashMap::with_capacity(all_syms.len());
    for sym in all_syms {
        let strats = strat_map.remove(sym).unwrap_or_default();
        let tris = tri_map.remove(sym).unwrap_or_default();
        entries.insert(
            sym.clone(),
            SymbolDispatchEntry {
                interned_symbol: Arc::from(sym.as_str()),
                shard_id: consistent_shard_for_symbol(sym, shards),
                strategy_ids: Arc::from(strats),
                triangle_indices: Arc::from(tris),
            },
        );
    }
    (entries, total_bindings)
}

/// 纯定点数计算倒排索引相对朴素全表扫描的剪枝比例百分比（全程零 `f64`）。
fn compute_pruned_pct(n_entries: usize, m_strategies: usize, total_bindings: usize) -> Decimal {
    let n_pairs = Decimal::from(n_entries.max(1) as u64);
    let m_strats = Decimal::from(m_strategies.max(1) as u64);
    let naive_per_tick = n_pairs * m_strats;
    let avg_targeted = (Decimal::from(total_bindings as u64) / n_pairs).max(Decimal::ONE);
    let raw_ratio = (Decimal::ONE - (avg_targeted / naive_per_tick)).clamp(Decimal::ZERO, dec!(0.9999));
    (raw_ratio * dec!(100)).round_dp(2)
}
