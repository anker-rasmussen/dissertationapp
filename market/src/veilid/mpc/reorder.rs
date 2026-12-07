//! Per-stream reorder buffer for incoming Data chunks, with gap timing.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// One Data payload on its way from Veilid into the local MP-SPDZ socket.
#[derive(Debug)]
pub(super) struct InboundChunk {
    pub seq: u64,
    /// When the chunk arrived at this node (top of the Data handler).
    pub arrived: Instant,
    pub payload: Vec<u8>,
}

impl InboundChunk {
    /// A chunk that arrived just now.
    pub(super) fn new(seq: u64, payload: Vec<u8>) -> Self {
        Self {
            seq,
            arrived: Instant::now(),
            payload,
        }
    }
}

/// Reorder state for one stream.
///
/// A *gap* is open while at least one chunk is buffered waiting for a lower
/// seq; its duration runs from the arrival of the first chunk that had to
/// wait until the arrival of the seq that releases it.
#[derive(Debug, Default)]
pub(super) struct ReorderBuffer {
    next_seq: u64,
    buffer: BTreeMap<u64, InboundChunk>,
    gap_opened: Option<Instant>,
}

/// A reorder gap that has just been filled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ClosedGap {
    /// How long the oldest waiting chunk sat in the buffer.
    pub wait: Duration,
    /// Highest seq that was buffered behind the gap.
    pub highest_buffered: u64,
}

/// Result of [`ReorderBuffer::push`].
#[derive(Debug)]
pub(super) enum Reorder {
    /// The chunk was the next expected seq: it and any consecutive buffered
    /// chunks are ready, in order.  `closed_gap` is set if it filled a hole.
    Ready {
        chunks: Vec<InboundChunk>,
        closed_gap: Option<ClosedGap>,
    },
    /// Out of order: buffered behind `missing_seq`.
    Buffered {
        missing_seq: u64,
        depth: usize,
        opened_gap: bool,
    },
    /// More than `max_depth` chunks are waiting on `missing_seq`: treat it
    /// as permanently lost.
    Overflow {
        missing_seq: u64,
        lowest_buffered: Option<u64>,
        depth: usize,
    },
    /// Already delivered (seq below the next expected one).
    Duplicate,
}

impl ReorderBuffer {
    /// Feed one chunk.  Gap timing uses the chunks' arrival times, so the
    /// result is deterministic for a given input.
    pub(super) fn push(&mut self, chunk: InboundChunk, max_depth: usize) -> Reorder {
        match chunk.seq.cmp(&self.next_seq) {
            std::cmp::Ordering::Equal => {
                let closed_gap = self.gap_opened.take().map(|opened| ClosedGap {
                    wait: chunk.arrived.saturating_duration_since(opened),
                    highest_buffered: self.buffer.last_key_value().map_or(chunk.seq, |(k, _)| *k),
                });
                let mut chunks = vec![chunk];
                self.next_seq += 1;
                while let Some(c) = self.buffer.remove(&self.next_seq) {
                    chunks.push(c);
                    self.next_seq += 1;
                }
                // Anything still buffered is behind a further hole, which has
                // been open since the earliest of those arrivals.
                self.gap_opened = self.buffer.values().map(|c| c.arrived).min();
                Reorder::Ready { chunks, closed_gap }
            }
            std::cmp::Ordering::Greater => {
                let opened_gap = self.gap_opened.is_none();
                if opened_gap {
                    self.gap_opened = Some(chunk.arrived);
                }
                self.buffer.insert(chunk.seq, chunk);
                let depth = self.buffer.len();
                if depth > max_depth {
                    Reorder::Overflow {
                        missing_seq: self.next_seq,
                        lowest_buffered: self.buffer.keys().next().copied(),
                        depth,
                    }
                } else {
                    Reorder::Buffered {
                        missing_seq: self.next_seq,
                        depth,
                        opened_gap,
                    }
                }
            }
            std::cmp::Ordering::Less => Reorder::Duplicate,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(t0: Instant, ms: u64, seq: u64) -> InboundChunk {
        InboundChunk {
            seq,
            arrived: t0 + Duration::from_millis(ms),
            payload: vec![u8::try_from(seq % 256).unwrap_or_default()],
        }
    }

    fn ready_seqs(r: &Reorder) -> Vec<u64> {
        match r {
            Reorder::Ready { chunks, .. } => chunks.iter().map(|c| c.seq).collect(),
            _ => Vec::new(),
        }
    }

    #[test]
    fn in_order_chunks_pass_straight_through() {
        let t0 = Instant::now();
        let mut b = ReorderBuffer::default();
        for seq in 0..3 {
            let r = b.push(at(t0, seq, seq), 32);
            assert_eq!(ready_seqs(&r), vec![seq]);
            assert!(matches!(
                r,
                Reorder::Ready {
                    closed_gap: None,
                    ..
                }
            ));
        }
    }

    #[test]
    fn gap_wait_runs_from_first_buffered_arrival_to_fill() {
        let t0 = Instant::now();
        let mut b = ReorderBuffer::default();
        assert_eq!(ready_seqs(&b.push(at(t0, 0, 0), 32)), vec![0]);
        assert!(matches!(
            b.push(at(t0, 10, 2), 32),
            Reorder::Buffered {
                missing_seq: 1,
                depth: 1,
                opened_gap: true
            }
        ));
        assert!(matches!(
            b.push(at(t0, 20, 3), 32),
            Reorder::Buffered {
                missing_seq: 1,
                depth: 2,
                opened_gap: false
            }
        ));
        let r = b.push(at(t0, 5_010, 1), 32);
        assert_eq!(ready_seqs(&r), vec![1, 2, 3]);
        let Reorder::Ready {
            closed_gap: Some(gap),
            ..
        } = r
        else {
            panic!("expected a closed gap, got {r:?}");
        };
        assert_eq!(gap.wait, Duration::from_secs(5));
        assert_eq!(gap.highest_buffered, 3);
    }

    #[test]
    fn partial_fill_keeps_a_gap_open_from_remaining_arrivals() {
        let t0 = Instant::now();
        let mut b = ReorderBuffer::default();
        b.push(at(t0, 100, 3), 32); // waits on 0, 1, 2
        b.push(at(t0, 200, 1), 32);
        let r = b.push(at(t0, 300, 0), 32);
        assert_eq!(ready_seqs(&r), vec![0, 1]);
        assert!(matches!(
            r,
            Reorder::Ready {
                closed_gap: Some(ClosedGap {
                    highest_buffered: 3,
                    ..
                }),
                ..
            }
        ));
        // seq 3 has waited since t0+100 for seq 2.
        let r = b.push(at(t0, 1_100, 2), 32);
        assert_eq!(ready_seqs(&r), vec![2, 3]);
        let Reorder::Ready {
            closed_gap: Some(gap),
            ..
        } = r
        else {
            panic!("expected a closed gap, got {r:?}");
        };
        assert_eq!(gap.wait, Duration::from_secs(1));
    }

    #[test]
    fn duplicates_and_overflow() {
        let t0 = Instant::now();
        let mut b = ReorderBuffer::default();
        b.push(at(t0, 0, 0), 2);
        assert!(matches!(b.push(at(t0, 1, 0), 2), Reorder::Duplicate));
        b.push(at(t0, 2, 2), 2);
        b.push(at(t0, 3, 3), 2);
        assert!(matches!(
            b.push(at(t0, 4, 4), 2),
            Reorder::Overflow {
                missing_seq: 1,
                lowest_buffered: Some(2),
                depth: 3
            }
        ));
    }
}
