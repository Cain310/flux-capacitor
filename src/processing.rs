use crate::sink_model::SinkModel;
use crate::{MessageEnum, MessageTrait};
use crossbeam::channel::{Receiver, Sender};
use std::collections::HashMap;

const MAX_ROOTS: usize = 64;
const MAX_READY: usize = 256;
const MAX_WAITING: usize = 16_384;

pub struct Processing {
    rx: Receiver<MessageEnum>,
    tx: Sender<MessageEnum>,
}

impl Processing {
    pub fn new(rx: Receiver<MessageEnum>, tx: Sender<MessageEnum>) -> Self {
        Self { rx, tx }
    }

    pub async fn start(&mut self) {
        let mut model = SinkModel::new();
        let mut roots: [Vec<MessageEnum>; 3] = [Vec::new(), Vec::new(), Vec::new()];
        let mut ready: [Vec<MessageEnum>; 3] = [Vec::new(), Vec::new(), Vec::new()];
        let mut waiting: HashMap<Vec<u8>, Vec<MessageEnum>> = HashMap::new();
        let mut wait_count: usize = 0;

        loop {
            while let Ok(msg) = self.rx.try_recv() {
                ingest(
                    msg, &model, &mut roots, &mut ready, &mut waiting, &mut wait_count,
                );
            }

            // Send the next message only once the transmitter has consumed the
            // previous one.  This naturally paces to one message per transmitter
            // tick (~10 ms) without requiring a separate timer.
            if self.tx.is_empty() {
                for i in 0..3 {
                    evict_low(&mut roots[i], MAX_ROOTS);
                    evict_low(&mut ready[i], MAX_READY);
                }

                if let Some(chosen) = pick_best(&model, &mut roots, &mut ready) {
                    let sig = chosen.get_signature().clone();
                    model.accept(
                        chosen.get_type(),
                        chosen.get_points_value(),
                        chosen.get_parent_signature().map(|v| v.as_slice()),
                        sig.clone(),
                    );

                    if let Some(kids) = waiting.remove(&sig) {
                        wait_count = wait_count.saturating_sub(kids.len());
                        for kid in kids {
                            let i = kid.get_type() as usize;
                            if i <= 2 {
                                ready[i].push(kid);
                            }
                        }
                    }

                    let _ = self.tx.send(chosen);
                }
            }

            tokio::task::yield_now().await;
        }
    }
}

fn ingest(
    msg: MessageEnum,
    model: &SinkModel,
    roots: &mut [Vec<MessageEnum>; 3],
    ready: &mut [Vec<MessageEnum>; 3],
    waiting: &mut HashMap<Vec<u8>, Vec<MessageEnum>>,
    wait_count: &mut usize,
) {
    let i = msg.get_type() as usize;
    if i > 2 || model.is_seen(msg.get_signature()) {
        return;
    }
    match msg.get_parent_signature() {
        None => roots[i].push(msg),
        Some(p) if model.is_parent_known(p) => ready[i].push(msg),
        Some(p) => {
            if *wait_count < MAX_WAITING {
                waiting.entry(p.clone()).or_default().push(msg);
                *wait_count += 1;
            }
        }
    }
}

fn evict_low(q: &mut Vec<MessageEnum>, cap: usize) {
    if q.len() > cap * 2 {
        q.sort_unstable_by(|a, b| b.get_points_value().cmp(&a.get_points_value()));
        q.truncate(cap);
    }
}

/// Pick the type that would yield the best multiplier given current history.
/// For warm-up: waste the 4x ticks on low-value types so that the 8x tick
/// lands on the highest-value type (blue).
fn desired_type(model: &SinkModel) -> u8 {
    match model.last_two_types() {
        (Some(a), Some(b)) if a != b => (0..=2u8).find(|&t| t != a && t != b).unwrap(),
        (Some(_), Some(b)) | (None, Some(b)) => {
            if b != 0 { 0 } else { 1 }
        }
        _ => 0,
    }
}

fn would_cause_penalty(model: &SinkModel, msg_type: u8) -> bool {
    match model.last_two_types() {
        (Some(a), Some(b)) => a == b && b == msg_type,
        _ => false,
    }
}

fn pick_best(
    model: &SinkModel,
    roots: &mut [Vec<MessageEnum>; 3],
    ready: &mut [Vec<MessageEnum>; 3],
) -> Option<MessageEnum> {
    let target = desired_type(model) as usize;

    if let Some(msg) = best_of_type(model, &mut ready[target], &mut roots[target]) {
        return Some(msg);
    }

    // Fallback: high value first, skip types that would cause 2x penalty
    for &t in &[2usize, 1, 0] {
        if t == target || would_cause_penalty(model, t as u8) {
            continue;
        }
        if let Some(msg) = best_of_type(model, &mut ready[t], &mut roots[t]) {
            return Some(msg);
        }
    }

    // Last resort: accept even 2x penalty over skipping
    for &t in &[2usize, 1, 0] {
        if t == target {
            continue;
        }
        if let Some(msg) = best_of_type(model, &mut ready[t], &mut roots[t]) {
            return Some(msg);
        }
    }

    None
}

fn best_of_type(
    model: &SinkModel,
    ready_q: &mut Vec<MessageEnum>,
    root_q: &mut Vec<MessageEnum>,
) -> Option<MessageEnum> {
    let child = find_best(model, ready_q);
    let root = find_best(model, root_q);

    match (child, root) {
        (Some((ci, cs)), Some((_, rs))) if cs >= rs => Some(ready_q.swap_remove(ci)),
        (Some(_), Some((ri, _))) => Some(root_q.swap_remove(ri)),
        (Some((ci, _)), None) => Some(ready_q.swap_remove(ci)),
        (None, Some((ri, _))) => Some(root_q.swap_remove(ri)),
        _ => None,
    }
}

fn find_best(model: &SinkModel, q: &[MessageEnum]) -> Option<(usize, u64)> {
    let mut best: Option<(usize, u64)> = None;
    for (i, m) in q.iter().enumerate() {
        let s = model.predict_score(
            m.get_type(),
            m.get_points_value(),
            m.get_parent_signature().map(|v| v.as_slice()),
            m.get_signature(),
        );
        if s > 0 && best.map_or(true, |(_, bs)| s > bs) {
            best = Some((i, s));
        }
    }
    best
}
