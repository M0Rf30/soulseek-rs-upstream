use std::sync::atomic::{AtomicUsize, Ordering};

/// How many items wait for a worker, with a cap beyond which new ones are
/// turned away: slskd's circuit breaker on incoming searches.
#[derive(Debug)]
pub struct Backlog {
    waiting: AtomicUsize,
    max: AtomicUsize,
}

impl Default for Backlog {
    fn default() -> Self {
        Self {
            waiting: AtomicUsize::new(0),
            max: AtomicUsize::new(usize::MAX),
        }
    }
}

impl Backlog {
    /// Change the cap; `usize::MAX` removes it.
    pub fn set_max(&self, max: usize) {
        self.max.store(max, Ordering::Relaxed);
    }

    /// Take a place in the backlog, unless it is full.
    pub fn try_enter(&self) -> bool {
        let max = self.max.load(Ordering::Relaxed);
        let mut waiting = self.waiting.load(Ordering::Acquire);
        loop {
            if waiting >= max {
                return false;
            }
            match self.waiting.compare_exchange_weak(
                waiting,
                waiting + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(now) => waiting = now,
            }
        }
    }

    /// Give a place back: the item is being worked on, or was never sent.
    pub fn leave(&self) {
        let mut waiting = self.waiting.load(Ordering::Acquire);
        while waiting > 0 {
            match self.waiting.compare_exchange_weak(
                waiting,
                waiting - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(now) => waiting = now,
            }
        }
    }

    #[cfg(test)]
    pub fn waiting(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_backlog_turns_new_items_away_until_one_leaves() {
        let backlog = Backlog::default();
        backlog.set_max(2);
        assert!(backlog.try_enter());
        assert!(backlog.try_enter());
        assert!(!backlog.try_enter());
        backlog.leave();
        assert!(backlog.try_enter());
        assert_eq!(backlog.waiting(), 2);
    }

    #[test]
    fn leaving_an_empty_backlog_does_not_underflow() {
        let backlog = Backlog::default();
        backlog.leave();
        assert_eq!(backlog.waiting(), 0);
        assert!(backlog.try_enter());
    }
}
