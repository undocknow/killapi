use crate::config::EsiConfig;
use std::sync::Mutex;

const REQUEST_TOKENS: f64 = 2.0;
const ERROR_TOKENS: f64 = 5.0;

#[derive(Clone, Copy, Debug)]
struct Bucket {
    capacity: f64,
    tokens: f64,
    refill_per_ms: f64,
    updated_ms: i64,
}

impl Bucket {
    fn new(capacity: f64, window_secs: u64, now_ms: i64) -> Self {
        Self {
            capacity,
            tokens: capacity,
            refill_per_ms: capacity / (window_secs as f64 * 1_000.0),
            updated_ms: now_ms,
        }
    }

    fn refill(&mut self, now_ms: i64) {
        if now_ms <= self.updated_ms {
            return;
        }
        self.tokens = (self.tokens + (now_ms - self.updated_ms) as f64 * self.refill_per_ms)
            .min(self.capacity);
        self.updated_ms = now_ms;
    }

    fn take(&mut self, amount: f64) {
        self.tokens -= amount;
    }
}

#[derive(Clone, Copy, Debug)]
struct State {
    total: Bucket,
    untrusted: Bucket,
    peer: Bucket,
}

#[derive(Clone, Copy, Debug)]
pub struct BucketSnapshot {
    pub remaining: f64,
    pub capacity: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct BudgetSnapshot {
    pub total: BucketSnapshot,
    pub untrusted: BucketSnapshot,
    pub peer: BucketSnapshot,
}

/// Shared ESI budget. Lane 1 and lane 3 each draw from both the total bucket and
/// their own sub-bucket, so together they cannot consume lane 0's reserve.
pub struct TokenBuckets {
    state: Mutex<State>,
}

impl TokenBuckets {
    pub fn new(config: &EsiConfig, now_ms: i64) -> Self {
        let total = config.tokens_per_window as f64;
        Self {
            state: Mutex::new(State {
                total: Bucket::new(total, config.window_secs, now_ms),
                untrusted: Bucket::new(total * config.untrusted_share, config.window_secs, now_ms),
                peer: Bucket::new(total * config.peer_share, config.window_secs, now_ms),
            }),
        }
    }

    pub fn lane_available(&self, lane: i64, now_ms: i64) -> bool {
        let mut state = self.state.lock().expect("token bucket lock");
        refill(&mut state, now_ms);
        let required = reservation(lane);
        match lane {
            1 => state.total.tokens >= required && state.untrusted.tokens >= required,
            3 => state.total.tokens >= required && state.peer.tokens >= required,
            _ => state.total.tokens >= required,
        }
    }

    pub fn acquire(&self, lane: i64, now_ms: i64) -> bool {
        let mut state = self.state.lock().expect("token bucket lock");
        refill(&mut state, now_ms);
        let required = reservation(lane);
        let sub_available = match lane {
            1 => state.untrusted.tokens >= required,
            3 => state.peer.tokens >= required,
            _ => true,
        };
        if state.total.tokens < required || !sub_available {
            return false;
        }
        state.total.take(required);
        match lane {
            1 => state.untrusted.take(required),
            3 => state.peer.take(required),
            _ => {}
        }
        true
    }

    /// Fenced lanes hold five tokens until the status is known and are refunded
    /// three on 2xx. Other lanes reserve two and settle three more on non-2xx.
    pub fn settle(&self, lane: i64, success: bool, now_ms: i64) {
        let mut state = self.state.lock().expect("token bucket lock");
        refill(&mut state, now_ms);
        let extra = ERROR_TOKENS - REQUEST_TOKENS;
        match lane {
            1 | 3 if success => {
                state.total.take(-extra);
                if lane == 1 {
                    state.untrusted.take(-extra);
                } else {
                    state.peer.take(-extra);
                }
            }
            1 | 3 => {}
            _ if !success => state.total.take(extra),
            _ => {}
        }
    }

    pub fn zero_total(&self, now_ms: i64) {
        let mut state = self.state.lock().expect("token bucket lock");
        refill(&mut state, now_ms);
        state.total.tokens = 0.0;
    }

    pub fn snapshot(&self, now_ms: i64) -> BudgetSnapshot {
        let mut state = self.state.lock().expect("token bucket lock");
        refill(&mut state, now_ms);
        BudgetSnapshot {
            total: BucketSnapshot {
                remaining: state.total.tokens,
                capacity: state.total.capacity,
            },
            untrusted: BucketSnapshot {
                remaining: state.untrusted.tokens,
                capacity: state.untrusted.capacity,
            },
            peer: BucketSnapshot {
                remaining: state.peer.tokens,
                capacity: state.peer.capacity,
            },
        }
    }

    pub fn available(&self, lane: i64, now_ms: i64) -> f64 {
        let mut state = self.state.lock().expect("token bucket lock");
        refill(&mut state, now_ms);
        match lane {
            1 => state.untrusted.tokens,
            3 => state.peer.tokens,
            _ => state.total.tokens,
        }
    }
}

fn reservation(lane: i64) -> f64 {
    if lane == 1 || lane == 3 {
        ERROR_TOKENS
    } else {
        REQUEST_TOKENS
    }
}

fn refill(state: &mut State, now_ms: i64) {
    state.total.refill(now_ms);
    state.untrusted.refill(now_ms);
    state.peer.refill(now_ms);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> EsiConfig {
        EsiConfig {
            tokens_per_window: 100,
            window_secs: 900,
            untrusted_share: 0.2,
            peer_share: 0.2,
            ..EsiConfig::default()
        }
    }

    #[test]
    fn bad_untrusted_pairs_leave_lane_zero_reserve_and_peer_is_independent() {
        let budget = TokenBuckets::new(&config(), 0);
        for _ in 0..4 {
            assert!(budget.acquire(1, 0));
        }
        assert!(!budget.acquire(1, 0));
        for _ in 0..4 {
            budget.settle(1, false, 0);
        }
        assert!(!budget.acquire(1, 0));
        assert_eq!(budget.available(1, 0), 0.0);
        assert!(budget.available(0, 0) >= 60.0);
        assert!(budget.acquire(3, 0));
        budget.settle(3, false, 0);
        assert!(budget.acquire(0, 0));
    }
}
