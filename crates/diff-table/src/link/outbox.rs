//! The outbox of a row link: the messages that wait for a slow view server.

use std::collections::VecDeque;

use rustc_hash::FxHashMap;

use crate::link::batch::{BatchBuilder, FlatBatch};
use crate::link::ids::{ExportId, Time};
use crate::link::rows::RowMessage;

/// The limits of an outbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct OutboxConfig {
    /// The most bytes that can wait. Past this limit, the worker group closes the row link.
    pub limit: usize,
    /// The bytes of one export that start a merge of its batches.
    pub compact_at: usize,
    /// The size of the batches that a merge makes.
    pub batch_bytes: usize,
}

impl Default for OutboxConfig {
    fn default() -> Self {
        Self {
            limit: 256 << 20,
            compact_at: 4 << 20,
            batch_bytes: 1 << 20,
        }
    }
}

/// The messages of a row link that wait to go to the view server.
///
/// A worker group pushes each message into the outbox, and its transport pops them as fast as
/// the view server reads them. While the view server keeps up, a message goes out as it came
/// in, with no work. While it lags, the outbox merges what waits:
///
/// - It merges the waiting batches of an export into new batches. It sums the diffs of the
///   same key, row, and time, and it drops a change whose diffs sum to zero.
/// - It keeps only the latest progress of each export.
///
/// So the outbox holds about one entry for each row of the subscriptions, not one entry for
/// each change.
///
/// The outbox gives messages in an order that a view server can apply. Strings come first. The
/// batches of an export come in the order that they came in, and the progress of the export comes
/// after them. A merge never moves a change across the waiting progress of its export: the
/// changes before that progress take one time below it, and the later changes keep their
/// times. So a view server sees the same rows at each progress as it would with no merge.
#[derive(Debug)]
pub struct Outbox {
    config: OutboxConfig,
    strings: VecDeque<RowMessage>,
    exports: FxHashMap<ExportId, Pending>,
    /// The exports with waiting messages, each once, in the order to serve them.
    order: VecDeque<ExportId>,
    bytes: usize,
    builder: BatchBuilder,
}

/// The waiting messages of one export.
#[derive(Debug, Default)]
struct Pending {
    batches: VecDeque<FlatBatch>,
    bytes: usize,
    progress: Option<Time>,
    /// The bytes that start the next merge. They grow after each merge, so the merges of a
    /// export that has many distinct rows cost little in total.
    compact_at: usize,
}

impl Pending {
    fn is_empty(&self) -> bool {
        self.batches.is_empty() && self.progress.is_none()
    }
}

/// The outbox grew past its limit, so the worker group must close the row link.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the outbox holds {bytes} bytes, which is more than its limit of {limit} bytes")]
pub struct OverLimit {
    /// The bytes that wait.
    pub bytes: usize,
    /// The limit.
    pub limit: usize,
}

impl Outbox {
    /// Creates an empty outbox.
    #[must_use]
    pub fn new(config: OutboxConfig) -> Self {
        Self {
            config,
            strings: VecDeque::new(),
            exports: FxHashMap::default(),
            order: VecDeque::new(),
            bytes: 0,
            builder: BatchBuilder::new(),
        }
    }

    /// Returns the bytes that wait.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Returns true if no messages wait.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.strings.is_empty() && self.order.is_empty()
    }

    /// Adds a message.
    ///
    /// The progress of an export must not go back, and a batch of an export must not have changes
    /// before the latest progress of the export. A worker group that follows the frontiers of its
    /// workers keeps these rules.
    ///
    /// # Errors
    ///
    /// Returns an error if the outbox holds more than its limit after the message, and after a
    /// merge. The message stays in the outbox.
    pub fn push(&mut self, message: RowMessage) -> Result<(), OverLimit> {
        let len = message.byte_len();
        match message {
            RowMessage::Strings { .. } => {
                self.strings.push_back(message);
                self.bytes += len;
            }
            RowMessage::Rows { export, batch } => {
                if batch.is_empty() {
                    return Ok(());
                }
                let compact_at = self.config.compact_at;
                let pending = self.pending(export);
                pending.batches.push_back(batch);
                pending.bytes += len;
                self.bytes += len;
                let p = &self.exports[&export];
                if p.batches.len() > 1 && p.bytes >= p.compact_at.max(compact_at) {
                    self.compact(export);
                }
            }
            RowMessage::Progress { export, upto } => {
                let pending = self.pending(export);
                let first = pending.progress.is_none();
                pending.progress = Some(pending.progress.map_or(upto, |p| p.max(upto)));
                if first {
                    self.bytes += len;
                }
            }
        }
        if self.bytes > self.config.limit {
            return Err(OverLimit {
                bytes: self.bytes,
                limit: self.config.limit,
            });
        }
        Ok(())
    }

    /// Removes and returns the next message to send.
    pub fn pop(&mut self) -> Option<RowMessage> {
        if let Some(message) = self.strings.pop_front() {
            self.bytes -= message.byte_len();
            return Some(message);
        }
        let export = self.order.pop_front()?;
        let pending = self
            .exports
            .get_mut(&export)
            .expect("an export in the order waits");
        let message = if let Some(batch) = pending.batches.pop_front() {
            let len = batch.as_bytes().len();
            pending.bytes -= len;
            self.bytes -= len;
            RowMessage::Rows { export, batch }
        } else {
            let upto = pending
                .progress
                .take()
                .expect("an export in the order waits");
            self.bytes -= RowMessage::Progress { export, upto }.byte_len();
            RowMessage::Progress { export, upto }
        };
        if pending.is_empty() {
            self.exports.remove(&export);
        } else {
            // Serve the other exports before the next message of this export.
            self.order.push_back(export);
        }
        Some(message)
    }

    /// Returns the waiting messages of `export`, and puts the export in the order if it was not
    /// there.
    fn pending(&mut self, export: ExportId) -> &mut Pending {
        let pending = self.exports.entry(export).or_default();
        if pending.is_empty() {
            self.order.push_back(export);
        }
        pending
    }

    /// Merges the waiting batches of `export`.
    fn compact(&mut self, export: ExportId) {
        let pending = self.exports.get_mut(&export).expect("the export waits");
        let batches = std::mem::take(&mut pending.batches);
        let bound = pending.progress;
        // Changes before the waiting progress all apply at that progress, so they take one
        // time below it. Later changes keep their times.
        let time = |t: Time| match bound {
            Some(p) if t < p => p - 1,
            _ => t,
        };
        let mut index: Vec<(usize, usize, Time)> = batches
            .iter()
            .enumerate()
            .flat_map(|(b, batch)| (0..batch.len()).map(move |i| (b, i, time(batch.time(i)))))
            .collect();
        index.sort_unstable_by(|&(xb, xi, xt), &(yb, yi, yt)| {
            let (x, y) = (&batches[xb], &batches[yb]);
            x.key(xi)
                .cmp(y.key(yi))
                .then_with(|| x.row(xi).cmp(y.row(yi)))
                .then(xt.cmp(&yt))
        });

        let mut merged = VecDeque::new();
        let mut bytes = 0;
        let mut at = 0;
        while at < index.len() {
            let (b, i, t) = index[at];
            let (key, row) = (batches[b].key(i), batches[b].row(i));
            let mut diff: i64 = 0;
            while at < index.len() {
                let (b2, i2, t2) = index[at];
                let same = t2 == t && batches[b2].key(i2) == key && batches[b2].row(i2) == row;
                if !same {
                    break;
                }
                diff = diff.saturating_add(batches[b2].diff(i2));
                at += 1;
            }
            if diff != 0 {
                self.builder.push(key, row, t, diff);
                if self.builder.byte_len() >= self.config.batch_bytes {
                    let batch = self.builder.finish();
                    bytes += batch.as_bytes().len();
                    merged.push_back(batch);
                }
            }
        }
        if !self.builder.is_empty() {
            let batch = self.builder.finish();
            bytes += batch.as_bytes().len();
            merged.push_back(batch);
        }

        self.bytes = self.bytes - pending.bytes + bytes;
        pending.batches = merged;
        pending.bytes = bytes;
        pending.compact_at = 2 * bytes;
        if pending.is_empty() {
            self.exports.remove(&export);
            self.order.retain(|n| *n != export);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use crate::data::DictionaryId;
    use proptest::prelude::*;

    use super::*;

    fn rows(export: u64, changes: &[(u8, u8, Time, i64)]) -> RowMessage {
        let mut b = BatchBuilder::new();
        for &(k, r, t, d) in changes {
            b.push(&[k], &[r], t, d);
        }
        RowMessage::Rows {
            export: ExportId::new(export),
            batch: b.finish(),
        }
    }

    fn progress(export: u64, upto: Time) -> RowMessage {
        RowMessage::Progress {
            export: ExportId::new(export),
            upto,
        }
    }

    fn drain(outbox: &mut Outbox) -> Vec<RowMessage> {
        std::iter::from_fn(|| outbox.pop()).collect()
    }

    #[test]
    fn messages_pass_through_while_the_reader_keeps_up() {
        let mut outbox = Outbox::new(OutboxConfig::default());
        let m = rows(1, &[(1, 1, 0, 1)]);
        outbox.push(m.clone()).expect("small");
        assert_eq!(outbox.pop(), Some(m));
        assert!(outbox.is_empty());
        assert_eq!(outbox.bytes(), 0);
    }

    #[test]
    fn strings_come_first_and_progress_comes_last() {
        let mut outbox = Outbox::new(OutboxConfig::default());
        outbox.push(progress(1, 3)).expect("small");
        outbox.push(rows(1, &[(1, 1, 3, 1)])).expect("small");
        let strings = RowMessage::Strings {
            dictionary: DictionaryId::new(0),
            entries: vec![(0, Arc::from(&b"x"[..]))],
        };
        outbox.push(strings.clone()).expect("small");
        outbox.push(progress(1, 5)).expect("small");
        assert_eq!(
            drain(&mut outbox),
            [strings, rows(1, &[(1, 1, 3, 1)]), progress(1, 5)]
        );
        assert_eq!(outbox.bytes(), 0);
    }

    #[test]
    fn a_merge_adds_diffs_and_keeps_the_waiting_progress() {
        let config = OutboxConfig {
            compact_at: 0,
            ..OutboxConfig::default()
        };
        let mut outbox = Outbox::new(config);
        outbox
            .push(rows(1, &[(1, 1, 0, 1), (2, 2, 0, 1)]))
            .expect("small");
        outbox.push(progress(1, 2)).expect("small");
        outbox
            .push(rows(1, &[(1, 1, 1, -1), (3, 3, 2, 1)]))
            .expect("small");
        // Key 1 cancels below the progress. Key 2 takes time 1, one below the progress.
        // Key 3 is at the progress, so it keeps its time.
        assert_eq!(
            drain(&mut outbox),
            [rows(1, &[(2, 2, 1, 1), (3, 3, 2, 1)]), progress(1, 2)]
        );
    }

    #[test]
    fn an_outbox_past_its_limit_is_an_error() {
        let mut outbox = Outbox::new(OutboxConfig {
            limit: 100,
            ..OutboxConfig::default()
        });
        let big: Vec<_> = (0..20).map(|k| (k, k, 0, 1)).collect();
        assert!(matches!(
            outbox.push(rows(1, &big)),
            Err(OverLimit { limit: 100, .. })
        ));
    }

    /// One step of a worker group or of its transport.
    #[derive(Debug, Clone)]
    enum Step {
        Rows(u64, Vec<(u8, u8, Time, i64)>),
        Progress(u64, Time),
        Pop(usize),
    }

    fn steps() -> impl Strategy<Value = Vec<Step>> {
        let change = (0u8..4, 0u8..3, 0u64..3, -2i64..3);
        let step = prop_oneof![
            4 => (0u64..3, proptest::collection::vec(change, 1..6)).prop_map(|(n, c)| Step::Rows(n, c)),
            2 => (0u64..3, 0u64..3).prop_map(|(n, t)| Step::Progress(n, t)),
            2 => (0usize..4).prop_map(Step::Pop),
        ];
        proptest::collection::vec(step, 0..60)
    }

    /// A view server: it applies the changes of an export before each progress of the export.
    #[derive(Default)]
    struct Reader {
        applied: BTreeMap<(u64, u8, u8), i64>,
        waiting: Vec<(u64, u8, u8, Time, i64)>,
    }

    impl Reader {
        /// Takes a message. On progress, it returns the export and the time.
        fn take(&mut self, m: RowMessage) -> Option<(u64, Time)> {
            match m {
                RowMessage::Rows { export, batch } => {
                    for (k, r, t, d) in batch.iter() {
                        self.waiting.push((export.get(), k[0], r[0], t, d));
                    }
                    None
                }
                RowMessage::Progress { export, upto } => {
                    let export = export.get();
                    let applied = &mut self.applied;
                    self.waiting.retain(|&(n, k, r, t, d)| {
                        let apply = n == export && t < upto;
                        if apply {
                            *applied.entry((n, k, r)).or_default() += d;
                        }
                        !apply
                    });
                    Some((export, upto))
                }
                RowMessage::Strings { .. } => None,
            }
        }

        fn rows_of(&self, export: u64) -> BTreeMap<(u8, u8), i64> {
            self.applied
                .iter()
                .filter(|&(&(n, _, _), &d)| n == export && d != 0)
                .map(|(&(_, k, r), &d)| ((k, r), d))
                .collect()
        }
    }

    fn check(config: OutboxConfig, steps: Vec<Step>) -> Result<(), TestCaseError> {
        let mut outbox = Outbox::new(config);
        let mut reader = Reader::default();
        // What the worker group sent: every change, and the frontier of each export.
        let mut sent: Vec<(u64, u8, u8, Time, i64)> = Vec::new();
        let mut frontier = [0u64; 3];
        let truth = |sent: &[(u64, u8, u8, Time, i64)], export: u64, upto: Time| {
            let mut m = BTreeMap::new();
            for &(n, k, r, t, d) in sent {
                if n == export && t < upto {
                    *m.entry((k, r)).or_insert(0) += d;
                }
            }
            m.retain(|_, d| *d != 0);
            m
        };
        let deliver = |m: RowMessage,
                       sent: &[(u64, u8, u8, Time, i64)],
                       reader: &mut Reader|
         -> Result<(), TestCaseError> {
            if let Some((export, upto)) = reader.take(m) {
                prop_assert_eq!(reader.rows_of(export), truth(sent, export, upto));
            }
            Ok(())
        };
        for step in steps {
            match step {
                Step::Rows(export, changes) => {
                    let f = frontier[usize::try_from(export).expect("small")];
                    let changes: Vec<_> = changes
                        .into_iter()
                        .map(|(k, r, t, d)| (k, r, f + t, d))
                        .collect();
                    sent.extend(changes.iter().map(|&(k, r, t, d)| (export, k, r, t, d)));
                    outbox.push(rows(export, &changes)).expect("no limit");
                }
                Step::Progress(export, by) => {
                    let f = &mut frontier[usize::try_from(export).expect("small")];
                    *f += by;
                    outbox.push(progress(export, *f)).expect("no limit");
                }
                Step::Pop(n) => {
                    for _ in 0..n {
                        if let Some(m) = outbox.pop() {
                            deliver(m, &sent, &mut reader)?;
                        }
                    }
                }
            }
        }
        while let Some(m) = outbox.pop() {
            deliver(m, &sent, &mut reader)?;
        }
        prop_assert_eq!(outbox.bytes(), 0);
        Ok(())
    }

    proptest! {
        /// At each progress, a view server has the same rows as the changes that the worker
        /// group sent before it, with merges or without them.
        #[test]
        fn a_reader_sees_the_true_rows_at_each_progress(steps in steps(), merge in any::<bool>()) {
            let config = OutboxConfig {
                limit: usize::MAX,
                compact_at: if merge { 0 } else { usize::MAX },
                batch_bytes: 64,
            };
            check(config, steps)?;
        }
    }
}
