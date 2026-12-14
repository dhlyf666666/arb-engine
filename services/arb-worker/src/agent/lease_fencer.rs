//! 单调时钟防脑裂租约围栏守卫（`LeaseFencer`）：
//! 基于本机单调递增 `std::time::Instant` 与相对剩余有效毫秒数 `lease_ttl_remaining_ms` 实施本地 TTL 倒计时，
//! 彻底免疫跨国宿主机 NTP 墙钟跳变/漂移；强制要求 `epoch > 0 && epoch >= active_epoch && epoch >= min_required_epoch`，
//! 确保任何乱序旧报文绝不能解除 `fence_immediately()` 或 `fence_below_epoch()` 安全停机围栏！

use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

/// 旧版测试夹具未显式填入 `lease_ttl_remaining_ms`（为 `0`）时回退的有界单调默认 TTL（`6,000ms`）。
pub const DEFAULT_FALLBACK_LEASE_TTL_MS: u64 = 6_000;
/// 单次心跳允许续期的单调 TTL 安全硬上限（`60,000ms`），杜绝异常超大 TTL 锁死本地自主安全停机。
pub const MAX_BOUNDED_LEASE_TTL_MS: u64 = 60_000;

struct LeaseFencerState {
    active_epoch: u64,
    min_required_epoch: u64,
    last_ttl_ms: u64,
    deadline_instant: Option<Instant>,
    /// 仅在合成时间戳离线单测调用 `acquire_or_renew(epoch, synthetic_expires_at_ms)` 时写入的辅助墙钟上限。
    synthetic_expires_at_ms: Option<i64>,
    fenced_safe_hold: bool,
}

/// 单调代次与本机单调时钟驱动的防脑裂租约围栏。
#[derive(Clone)]
pub struct LeaseFencer {
    state: Arc<Mutex<LeaseFencerState>>,
}

impl Default for LeaseFencer {
    fn default() -> Self {
        Self::new()
    }
}

impl LeaseFencer {
    /// 创建初始处于安全围栏锁定态（`fenced_safe_hold = true`）的租约守卫，首次控制面注册续租前禁止一切发单。
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(LeaseFencerState {
                active_epoch: 0,
                min_required_epoch: 1,
                last_ttl_ms: DEFAULT_FALLBACK_LEASE_TTL_MS,
                deadline_instant: None,
                synthetic_expires_at_ms: None,
                fenced_safe_hold: true,
            })),
        }
    }

    /// 使用本机当前单调时钟 `Instant::now()` 与相对剩余有效毫秒数 `lease_ttl_remaining_ms` 原子获取或续期租约。
    ///
    /// 若 `epoch` 低于当前 `active_epoch` 或已被 `fence_immediately()` / `fence_below_epoch()` 围栏淘汰，严格返回 `false` 拒绝解封！
    pub fn acquire_or_renew_monotonic(&self, epoch: u64, lease_ttl_remaining_ms: u64) -> bool {
        self.acquire_or_renew_at(epoch, lease_ttl_remaining_ms, Instant::now())
    }

    /// 按显式传入的单调时间点 `now_instant` 原子获取或续期租约（支持毫秒级确定性单测注入，零墙钟依赖）。
    pub fn acquire_or_renew_at(
        &self,
        epoch: u64,
        lease_ttl_remaining_ms: u64,
        now_instant: Instant,
    ) -> bool {
        let mut guard = self.state.lock();
        if epoch == 0 || epoch < guard.active_epoch || epoch < guard.min_required_epoch {
            return false;
        }
        let eff_ttl_ms = if lease_ttl_remaining_ms > 0 {
            lease_ttl_remaining_ms.min(MAX_BOUNDED_LEASE_TTL_MS)
        } else {
            guard.last_ttl_ms.clamp(1, MAX_BOUNDED_LEASE_TTL_MS)
        };
        guard.active_epoch = epoch;
        guard.min_required_epoch = epoch;
        guard.last_ttl_ms = eff_ttl_ms;
        guard.deadline_instant = Some(now_instant + Duration::from_millis(eff_ttl_ms));
        guard.synthetic_expires_at_ms = None;
        guard.fenced_safe_hold = false;
        true
    }

    /// 兼容合成时间戳离线单测夹具的续租接口：底层仍强制绑定有界单调 `Instant` + 单调 `epoch` 校验。
    pub fn acquire_or_renew(&self, epoch: u64, expires_at_ms: i64) {
        if expires_at_ms <= 0 {
            self.fence_immediately();
            return;
        }
        if self.acquire_or_renew_at(epoch, DEFAULT_FALLBACK_LEASE_TTL_MS, Instant::now()) {
            self.state.lock().synthetic_expires_at_ms = Some(expires_at_ms);
        }
    }

    /// 立即进入防脑裂安全围栏锁定态，并将最低准入代次推进至 `active_epoch + 1`，彻底免疫任何滞后同代/旧代心跳假解封！
    pub fn fence_immediately(&self) {
        let mut guard = self.state.lock();
        guard.fenced_safe_hold = true;
        guard.deadline_instant = None;
        let next_min = guard.active_epoch.saturating_add(1);
        if next_min > guard.min_required_epoch {
            guard.min_required_epoch = next_min;
        }
    }

    /// 在收到管控面 `HTTP 409 / stale_lease_fenced` 时立即围栏锁定，并将最低准入代次提升至 `max(expected_epoch, active_epoch + 1)`。
    pub fn fence_below_epoch(&self, expected_epoch: u64) {
        let mut guard = self.state.lock();
        guard.fenced_safe_hold = true;
        guard.deadline_instant = None;
        let floor = expected_epoch.max(guard.active_epoch.saturating_add(1));
        if floor > guard.min_required_epoch {
            guard.min_required_epoch = floor;
        }
    }

    /// 返回当前已获取的单调租约代次。
    pub fn current_epoch(&self) -> u64 {
        self.state.lock().active_epoch
    }

    /// 返回当前生效的最低准入代次水位。
    pub fn min_required_epoch(&self) -> u64 {
        self.state.lock().min_required_epoch
    }

    /// 返回合成测试提示过期时间戳（生产代码严禁依赖此字段做有效性判定）。
    pub fn expires_at_ms(&self) -> i64 {
        self.state.lock().synthetic_expires_at_ms.unwrap_or(0)
    }

    /// 基于本机单调时钟 `Instant::now()` 判定当前租约是否处于未围栏且未过期的有效状态。
    pub fn is_lease_valid_now(&self) -> bool {
        self.is_lease_valid_at(Instant::now())
    }

    /// 基于显式单调时间点 `now_instant` 判定当前租约是否有效；一旦超时立即单向锁入 `fenced_safe_hold`。
    pub fn is_lease_valid_at(&self, now_instant: Instant) -> bool {
        let mut guard = self.state.lock();
        if guard.fenced_safe_hold {
            return false;
        }
        let Some(deadline) = guard.deadline_instant else {
            guard.fenced_safe_hold = true;
            return false;
        };
        if now_instant > deadline {
            guard.fenced_safe_hold = true;
            return false;
        }
        true
    }

    /// 兼容传入合成毫秒时间戳的校验入口：同时执行本机单调 `Instant` 截止校验与合成单测上限校验。
    pub fn is_lease_valid(&self, synthetic_now_ms: i64) -> bool {
        let now_instant = Instant::now();
        let mut guard = self.state.lock();
        if guard.fenced_safe_hold {
            return false;
        }
        let Some(deadline) = guard.deadline_instant else {
            guard.fenced_safe_hold = true;
            return false;
        };
        if now_instant > deadline {
            guard.fenced_safe_hold = true;
            return false;
        }
        if let Some(exp_ms) = guard.synthetic_expires_at_ms {
            if exp_ms <= 0 || synthetic_now_ms > exp_ms {
                guard.fenced_safe_hold = true;
                return false;
            }
        }
        true
    }
}
