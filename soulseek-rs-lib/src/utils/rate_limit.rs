use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

const TICK: Duration = Duration::from_millis(100);
const TICKS_PER_SECOND: u64 = 1000 / TICK.as_millis() as u64;

#[derive(Default)]
pub struct RateLimit {
    bytes_per_second: AtomicU64,
    bucket: Mutex<Bucket>,
    /// A limit this one sits under: what passes here also draws from it, so
    /// a group's cap and the total cap both hold.
    parent: Option<Arc<Self>>,
}

#[derive(Default)]
struct Bucket {
    tokens: u64,
    refilled: Option<Instant>,
}

impl RateLimit {
    /// A limiter, unlimited until [`RateLimit::set`], whose traffic also
    /// counts against `parent`.
    pub fn child_of(parent: Arc<Self>) -> Self {
        Self {
            parent: Some(parent),
            ..Self::default()
        }
    }

    pub fn set(&self, bytes_per_second: u64) {
        self.bytes_per_second
            .store(bytes_per_second, Ordering::Relaxed);
    }

    pub fn take(&self, want: usize) -> usize {
        let granted = self.take_own(want);
        let Some(parent) = &self.parent else {
            return granted;
        };
        let passed = parent.take(granted);
        self.give_back_own(granted - passed);
        passed
    }

    fn take_own(&self, want: usize) -> usize {
        loop {
            let rate = self.bytes_per_second.load(Ordering::Relaxed);
            if rate == 0 {
                return want;
            }
            let mut bucket =
                self.bucket.lock().unwrap_or_else(PoisonError::into_inner);
            let now = Instant::now();
            let since = bucket.refilled.map_or(TICK, |at| now - at);
            if since >= TICK {
                bucket.tokens = (rate / TICKS_PER_SECOND).max(1);
                bucket.refilled = Some(now);
            }
            if bucket.tokens > 0 {
                let grant = bucket.tokens.min(want as u64);
                bucket.tokens -= grant;
                return grant as usize;
            }
            drop(bucket);
            std::thread::sleep(TICK.saturating_sub(since));
        }
    }

    pub fn give_back(&self, unused: usize) {
        self.give_back_own(unused);
        if let Some(parent) = &self.parent {
            parent.give_back(unused);
        }
    }

    fn give_back_own(&self, unused: usize) {
        if unused == 0 || self.bytes_per_second.load(Ordering::Relaxed) == 0 {
            return;
        }
        self.bucket
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .tokens += unused as u64;
    }
}

/// The cap on what uploads (or downloads) move, with a second figure to swap
/// in at will.
///
/// One limiter serves every transfer at once, so the cap is on the total. The
/// primary and alternative limits are the two settings a "turtle mode"
/// switches between; `None` means unlimited.
#[derive(Default)]
pub struct SpeedLimit {
    limiter: Arc<RateLimit>,
    primary: Option<u64>,
    alternative: Option<u64>,
    use_alternative: bool,
}

impl SpeedLimit {
    /// The limiter the running uploads draw from.
    pub fn limiter(&self) -> Arc<RateLimit> {
        self.limiter.clone()
    }

    pub fn set_primary(&mut self, bytes_per_second: Option<u64>) {
        self.primary = bytes_per_second;
        self.apply();
    }

    pub fn set_alternative(&mut self, bytes_per_second: Option<u64>) {
        self.alternative = bytes_per_second;
        self.apply();
    }

    pub fn use_alternative(&mut self, on: bool) {
        self.use_alternative = on;
        self.apply();
    }

    /// The limit in force, in bytes per second.
    pub const fn active(&self) -> Option<u64> {
        if self.use_alternative {
            self.alternative
        } else {
            self.primary
        }
    }

    fn apply(&self) {
        // The limiter reads zero as "no limit"; a cap of zero is a trickle.
        self.limiter
            .set(self.active().map_or(0, |limit| limit.max(1)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_limit_grants_everything_at_once() {
        let limit = RateLimit::default();
        let started = Instant::now();
        assert_eq!(limit.take(1 << 20), 1 << 20);
        assert!(started.elapsed() < TICK);
    }

    #[test]
    fn a_limit_paces_what_is_taken() {
        let limit = RateLimit::default();
        limit.set(20_000);
        let started = Instant::now();
        let mut taken = 0;
        while taken < 6_000 {
            let grant = limit.take(4096);
            assert!((1..=4096).contains(&grant), "granted {grant}");
            taken += grant;
        }
        let elapsed = started.elapsed();
        assert!(
            (2 * TICK..10 * TICK).contains(&elapsed),
            "{taken} bytes at 20 kB/s took {elapsed:?}"
        );
    }

    #[test]
    fn concurrent_takers_share_one_budget() {
        let limit = RateLimit::default();
        limit.set(20_000);
        let started = Instant::now();
        std::thread::scope(|s| {
            for _ in 0..3 {
                s.spawn(|| {
                    let mut taken = 0;
                    while taken < 2_000 {
                        taken += limit.take(4096);
                    }
                });
            }
        });
        assert!(
            started.elapsed() >= 2 * TICK,
            "6 kB at 20 kB/s across three takers took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn a_child_is_held_to_its_own_cap_and_to_its_parents() {
        let parent = Arc::new(RateLimit::default());
        let child = RateLimit::child_of(parent.clone());
        child.set(20_000);
        // Only the child's cap: unlimited parent.
        let started = Instant::now();
        let mut taken = 0;
        while taken < 6_000 {
            taken += child.take(4096);
        }
        assert!(started.elapsed() >= 2 * TICK);

        // The parent's cap is tighter than the child's.
        child.set(1_000_000);
        parent.set(20_000);
        let started = Instant::now();
        let mut taken = 0;
        while taken < 6_000 {
            taken += child.take(4096);
        }
        assert!(
            started.elapsed() >= 2 * TICK,
            "the parent's 20 kB/s must bind the child: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn the_active_upload_limit_is_the_one_selected() {
        let mut speed = SpeedLimit::default();
        assert_eq!(speed.active(), None);
        speed.set_primary(Some(1_000));
        speed.set_alternative(Some(50));
        assert_eq!(speed.active(), Some(1_000));
        speed.use_alternative(true);
        assert_eq!(speed.active(), Some(50));
        speed.set_alternative(None);
        assert_eq!(speed.active(), None, "an unset alternative is unlimited");
        speed.use_alternative(false);
        assert_eq!(speed.active(), Some(1_000));
    }

    #[test]
    fn switching_limits_changes_the_pace_of_the_shared_limiter() {
        let mut speed = SpeedLimit::default();
        let limiter = speed.limiter();
        speed.set_primary(Some(20_000));
        let started = Instant::now();
        let mut taken = 0;
        while taken < 6_000 {
            taken += limiter.take(4096);
        }
        assert!(started.elapsed() >= 2 * TICK, "the primary limit paces");

        speed.set_primary(None);
        let started = Instant::now();
        assert_eq!(limiter.take(1 << 20), 1 << 20);
        assert!(
            started.elapsed() < TICK,
            "removing the cap frees the limiter"
        );
    }

    #[test]
    fn unused_allowance_goes_back_to_the_budget() {
        let limit = RateLimit::default();
        limit.set(20_000);
        let started = Instant::now();
        let grant = limit.take(4096);
        limit.give_back(grant);
        assert_eq!(limit.take(4096), grant);
        assert!(started.elapsed() < TICK);
    }

    #[test]
    fn lifting_a_limit_frees_a_take_that_is_waiting() {
        let limit = RateLimit::default();
        limit.set(100);
        assert_eq!(limit.take(1000), 10);
        std::thread::scope(|s| {
            let waiting = s.spawn(|| limit.take(1000));
            std::thread::sleep(Duration::from_millis(10));
            limit.set(0);
            assert_eq!(waiting.join().unwrap(), 1000);
        });
    }
}
