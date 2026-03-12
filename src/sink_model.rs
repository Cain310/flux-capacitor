use std::collections::{HashSet, VecDeque};

const HISTORY_CAP: usize = 10_000;

/// Exact local mirror of the Sink + PointsManager scoring state.
///
/// Tracks the same data structures the real sink uses so that Processing
/// can predict scores and make optimal scheduling decisions.
pub struct SinkModel {
    seen: HashSet<Vec<u8>>,
    recent_sigs: VecDeque<Vec<u8>>,
    recent_sig_set: HashSet<Vec<u8>>,
    recent_types: VecDeque<u8>,
    dep_len: u64,
}

impl SinkModel {
    pub fn new() -> Self {
        Self {
            seen: HashSet::with_capacity(1024),
            recent_sigs: VecDeque::with_capacity(1024),
            recent_sig_set: HashSet::with_capacity(1024),
            recent_types: VecDeque::with_capacity(1024),
            dep_len: 0,
        }
    }

    pub fn is_seen(&self, sig: &[u8]) -> bool {
        self.seen.contains(sig)
    }

    pub fn is_parent_known(&self, parent: &[u8]) -> bool {
        self.recent_sig_set.contains(parent)
    }

    /// Predict what score a message would receive if accepted right now,
    /// without mutating any state.
    pub fn predict_score(
        &self,
        msg_type: u8,
        points: u16,
        parent: Option<&[u8]>,
        sig: &[u8],
    ) -> u64 {
        if self.seen.contains(sig) {
            return 0;
        }
        let dep = match parent {
            Some(p) if self.recent_sig_set.contains(p) => self.dep_len + 1,
            Some(_) => return 0,
            None => 0,
        };
        let mult = self.predict_multiplier(msg_type);
        points as u64 * mult + dep
    }

    /// Accept a message: update all local state exactly as the real sink would.
    /// Returns the predicted score (0 for orphans).
    pub fn accept(
        &mut self,
        msg_type: u8,
        points: u16,
        parent: Option<&[u8]>,
        sig: Vec<u8>,
    ) -> u64 {
        self.seen.insert(sig.clone());

        match parent {
            Some(p) if self.recent_sig_set.contains(p) => {
                self.dep_len += 1;
            }
            Some(_) => {
                self.dep_len = 0;
                return 0;
            }
            None => {
                self.dep_len = 0;
            }
        }

        if self.recent_sigs.len() >= HISTORY_CAP {
            if let Some(old) = self.recent_sigs.pop_front() {
                self.recent_sig_set.remove(&old);
            }
        }
        self.recent_sig_set.insert(sig.clone());
        self.recent_sigs.push_back(sig);

        if self.recent_types.len() >= HISTORY_CAP {
            self.recent_types.pop_front();
        }
        self.recent_types.push_back(msg_type);

        let mult = self.current_multiplier();
        points as u64 * mult + self.dep_len
    }

    pub fn last_two_types(&self) -> (Option<u8>, Option<u8>) {
        let n = self.recent_types.len();
        (
            if n >= 2 { Some(self.recent_types[n - 2]) } else { None },
            if n >= 1 { Some(self.recent_types[n - 1]) } else { None },
        )
    }

    /// Hypothetical multiplier if msg_type were appended next.
    fn predict_multiplier(&self, t: u8) -> u64 {
        let n = self.recent_types.len();
        if n < 2 {
            return 4;
        }
        let a = self.recent_types[n - 1];
        let b = self.recent_types[n - 2];
        let mut m: u64 = 4;
        if t == a && a == b {
            m /= 2;
        }
        if t != a && t != b && a != b {
            m *= 2;
        }
        m
    }

    /// Actual multiplier from the last 3 entries already in history.
    fn current_multiplier(&self) -> u64 {
        let n = self.recent_types.len();
        if n < 3 {
            return 4;
        }
        let a = self.recent_types[n - 1];
        let b = self.recent_types[n - 2];
        let c = self.recent_types[n - 3];
        let mut m: u64 = 4;
        if a == b && b == c {
            m /= 2;
        }
        if a != b && a != c && b != c {
            m *= 2;
        }
        m
    }
}
