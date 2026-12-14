//! 高频热路径零分配标识符驻留池（`SymbolInterner` / `AccountInterner`）：
//! 将交易对字符串（`"BTC/USDT"`）与子账户字符串（`"bn-sub-01"`）在冷路径一次性映射为紧凑的 `SymbolId(u16)` 与 `AccountId(u16)`，
//! 供预分配 `CachePadded` 无锁行情槽位与子账户分片账本执行 `O(1)` 数组下标直接寻址。

use std::borrow::Cow;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::Arc;

use arc_swap::ArcSwap;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};

/// 单节点预分配 `CachePadded` 无锁行情数组支持的最大驻留交易对槽位数。
pub const MAX_HOT_INTERNED_SYMBOLS: usize = 1024;
/// 单节点支持的最大驻留实盘子账户槽位数。
pub const MAX_HOT_INTERNED_ACCOUNTS: usize = 512;

/// 紧凑 2 字节交易对驻留 ID（可直接嵌入寄存器与 64 字节缓存行结构体，零堆分配拷贝）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SymbolId(pub u16);

impl SymbolId {
    #[inline]
    pub const fn index(self) -> usize {
        self.0 as usize
    }
}

/// 紧凑 2 字节子账户驻留 ID（`AccountId(0)` 保留为未指定子账户时的交易所默认主池）。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct AccountId(pub u16);

impl AccountId {
    pub const VENUE_DEFAULT: Self = Self(0);

    #[inline]
    pub const fn index(self) -> usize {
        self.0 as usize
    }
}

#[inline]
fn to_ascii_upper_cow(raw: &str) -> Cow<'_, str> {
    let trimmed = raw.trim();
    if trimmed.bytes().all(|b| !b.is_ascii_lowercase()) {
        Cow::Borrowed(trimmed)
    } else {
        Cow::Owned(trimmed.to_ascii_uppercase())
    }
}

/// 线程安全无锁读交易对驻留器：写少读多场景下通过 `DashMap` 查下标、`ArcSwap<Vec<Arc<str>>>` 零锁反查名称。
#[derive(Clone)]
pub struct SymbolInterner {
    by_name: Arc<DashMap<Arc<str>, SymbolId>>,
    by_id: Arc<ArcSwap<Vec<Arc<str>>>>,
    next_id: Arc<AtomicU16>,
}

impl Default for SymbolInterner {
    fn default() -> Self {
        Self::new()
    }
}

fn try_alloc_bounded_u16(counter: &AtomicU16, limit: usize) -> Option<u16> {
    let mut cur = counter.load(Ordering::Acquire);
    loop {
        if (cur as usize) >= limit {
            return None;
        }
        match counter.compare_exchange_weak(cur, cur + 1, Ordering::SeqCst, Ordering::Acquire) {
            Ok(_) => return Some(cur),
            Err(actual) => cur = actual,
        }
    }
}

impl SymbolInterner {
    pub fn new() -> Self {
        Self {
            by_name: Arc::new(DashMap::with_capacity(256)),
            by_id: Arc::new(ArcSwap::from_pointee(Vec::with_capacity(256))),
            next_id: Arc::new(AtomicU16::new(0)),
        }
    }

    /// 返回当前已驻留的热交易对总数（上限 `MAX_HOT_INTERNED_SYMBOLS`）。
    #[inline]
    pub fn len(&self) -> usize {
        (self.next_id.load(Ordering::Acquire) as usize).min(MAX_HOT_INTERNED_SYMBOLS)
    }

    /// 判断驻留池是否为空。
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 零堆分配快查已驻留的交易对 ID（若输入已是大写 ASCII，全程不分配任何 `String`）。
    #[inline]
    pub fn lookup(&self, symbol: &str) -> Option<SymbolId> {
        let norm = to_ascii_upper_cow(symbol);
        self.by_name.get(norm.as_ref()).map(|e| *e.value())
    }

    /// 获取或分配交易对的紧凑 `SymbolId(u16)`；使用有界 CAS 严格封死 `u16` 溢出回绕至 `0` 串槽风险，满容时安全返回 `None`。
    pub fn intern(&self, symbol: &str) -> Option<SymbolId> {
        let norm = to_ascii_upper_cow(symbol);
        if norm.is_empty() {
            return None;
        }
        if let Some(existing) = self.by_name.get(norm.as_ref()) {
            return Some(*existing.value());
        }
        let arc_sym: Arc<str> = Arc::from(norm.as_ref());
        let sid = match self.by_name.entry(Arc::clone(&arc_sym)) {
            dashmap::mapref::entry::Entry::Occupied(occ) => return Some(*occ.get()),
            dashmap::mapref::entry::Entry::Vacant(vac) => {
                let raw_id = try_alloc_bounded_u16(&self.next_id, MAX_HOT_INTERNED_SYMBOLS)?;
                let sid = SymbolId(raw_id);
                vac.insert(sid);
                sid
            }
        };
        self.by_id.rcu(|old| {
            let mut next = (**old).clone();
            if next.len() <= sid.index() {
                next.resize_with(sid.index() + 1, || Arc::from(""));
            }
            next[sid.index()] = Arc::clone(&arc_sym);
            next
        });
        Some(sid)
    }

    /// `O(1)` 零锁反查 `SymbolId` 对应的标准交易对 `Arc<str>`。
    #[inline]
    pub fn resolve(&self, id: SymbolId) -> Option<Arc<str>> {
        let table = self.by_id.load();
        table
            .get(id.index())
            .filter(|s| !s.is_empty())
            .cloned()
    }
}

/// 线程安全子账户驻留器（`AccountId(0)` 恒为 `"venue-default"`）。
#[derive(Clone)]
pub struct AccountInterner {
    by_name: Arc<DashMap<Arc<str>, AccountId>>,
    by_id: Arc<ArcSwap<Vec<Arc<str>>>>,
    next_id: Arc<AtomicU16>,
}

impl Default for AccountInterner {
    fn default() -> Self {
        Self::new()
    }
}

impl AccountInterner {
    pub fn new() -> Self {
        let default_name: Arc<str> = Arc::from("venue-default");
        let map = DashMap::with_capacity(64);
        map.insert(Arc::clone(&default_name), AccountId::VENUE_DEFAULT);
        Self {
            by_name: Arc::new(map),
            by_id: Arc::new(ArcSwap::from_pointee(vec![default_name])),
            next_id: Arc::new(AtomicU16::new(1)),
        }
    }

    /// 获取或注册子账户 `AccountId(u16)`（空字符串或满容溢出安全回退 `AccountId::VENUE_DEFAULT`，严格封死 `u16` 回绕覆盖 `0` 槽）。
    pub fn intern(&self, account_id: &str) -> Option<AccountId> {
        let trimmed = account_id.trim();
        if trimmed.is_empty() {
            return Some(AccountId::VENUE_DEFAULT);
        }
        let lower = if trimmed.bytes().all(|b| !b.is_ascii_uppercase()) {
            Cow::Borrowed(trimmed)
        } else {
            Cow::Owned(trimmed.to_ascii_lowercase())
        };
        if let Some(existing) = self.by_name.get(lower.as_ref()) {
            return Some(*existing.value());
        }
        let arc_acc: Arc<str> = Arc::from(lower.as_ref());
        let aid = match self.by_name.entry(Arc::clone(&arc_acc)) {
            dashmap::mapref::entry::Entry::Occupied(occ) => return Some(*occ.get()),
            dashmap::mapref::entry::Entry::Vacant(vac) => {
                let raw = try_alloc_bounded_u16(&self.next_id, MAX_HOT_INTERNED_ACCOUNTS)?;
                let aid = AccountId(raw);
                vac.insert(aid);
                aid
            }
        };
        self.by_id.rcu(|old| {
            let mut next = (**old).clone();
            if next.len() <= aid.index() {
                next.resize_with(aid.index() + 1, || Arc::from(""));
            }
            next[aid.index()] = Arc::clone(&arc_acc);
            next
        });
        Some(aid)
    }

    #[inline]
    pub fn resolve(&self, id: AccountId) -> Option<Arc<str>> {
        let table = self.by_id.load();
        table.get(id.index()).filter(|s| !s.is_empty()).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn symbol_and_account_interners_deduplicate_case_insensitively_and_resolve_wait_free() {
        let syms = SymbolInterner::new();
        let btc1 = syms.intern("btc/usdt").unwrap();
        let btc2 = syms.intern("BTC/USDT").unwrap();
        let eth = syms.intern("ETH/USDT").unwrap();
        assert_eq!(btc1, btc2);
        assert_ne!(btc1, eth);
        assert_eq!(syms.lookup("BTC/USDT"), Some(btc1));
        assert_eq!(syms.resolve(btc1).as_deref(), Some("BTC/USDT"));

        let accs = AccountInterner::new();
        assert_eq!(accs.intern(""), Some(AccountId::VENUE_DEFAULT));
        let a1 = accs.intern("BN-Sub-01").unwrap();
        let a2 = accs.intern("bn-sub-01").unwrap();
        assert_eq!(a1, a2);
        assert_ne!(a1, AccountId::VENUE_DEFAULT);
        assert_eq!(accs.resolve(a1).as_deref(), Some("bn-sub-01"));

        // 注入 70,000 个长尾随机符号，验证绝不会触发 u16 溢出回绕至 0 污染 BTC/USDT 槽位！
        for i in 0..70_000u32 {
            let _ = syms.intern(&format!("SYM_{}/USDT", i));
        }
        assert_eq!(syms.lookup("BTC/USDT"), Some(btc1));
        assert_eq!(syms.resolve(SymbolId(0)).as_deref(), Some("BTC/USDT"));
        assert_eq!(syms.len(), MAX_HOT_INTERNED_SYMBOLS);
    }
}
