//! The part of an export on one worker: it reads the batches of a node's arrangement, and it
//! sends them to the row sender of the worker group.
//!
//! An export imports the trace of its node. The first batches of the import hold the rows of
//! the node now, and the later batches hold the changes of each tick. The export copies the
//! keys and rows of each batch into flat batches, which are the format of the row link. It
//! also finds the dictionary IDs in the rows that it has not sent before, so that the row
//! sender can send their strings first.
//!
//! An export with the scope [`ExportScope::Bindings`] sends only the rows of the bindings of
//! its session. A cluster binding ID has the session in its high 32 bits, so the keys of a
//! session start with the 4 bytes of the session. They are next to each other in key order,
//! so the export seeks to them, and it copies or changes no key.

use diff_table_data::{DictionaryId, Layout};
use diff_table_link::{BatchBuilder, ExportId, ExportScope, NodeId, SessionId};
use differential_dataflow::operators::arrange::arrangement::Arranged;
use differential_dataflow::trace::{Cursor, Navigable};
use rustc_hash::FxHashSet;
use timely::dataflow::ProbeHandle;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::Probe;
use timely::dataflow::operators::generic::operator::Operator;

use crate::sender::ToSender;
use crate::trace::{RowTrace, Time};

/// The bytes of a flat batch that make the export send it. A batch of the arrangement can
/// hold a whole node, so the export splits it. This limits the size of a message on the row
/// link.
const BATCH_BYTES: usize = 1 << 20;

/// What an export sends, and where.
#[derive(Debug)]
pub(crate) struct ExportSpec {
    pub(crate) export: ExportId,
    pub(crate) session: SessionId,
    pub(crate) node: NodeId,
    pub(crate) scope: ExportScope,
    /// The layout of the rows of the node.
    pub(crate) layout: Layout,
    /// The index of this worker.
    pub(crate) worker: usize,
}

/// The output of the part of an export on one worker: the batch that it builds, and its
/// channel to the row sender.
struct Out {
    sender: flume::Sender<ToSender>,
    export: ExportId,
    worker: usize,
    builder: BatchBuilder,
    /// The dictionary IDs that this part has sent.
    seen: FxHashSet<(DictionaryId, u32)>,
    /// The new dictionary IDs of the batch that it builds.
    ids: Vec<(DictionaryId, u32)>,
    /// The time that this part passed.
    upto: Time,
}

impl Out {
    /// Sends the batch, if it has changes.
    fn flush(&mut self) {
        if !self.builder.is_empty() {
            let message = ToSender::Rows {
                export: self.export,
                batch: self.builder.finish(),
                ids: std::mem::take(&mut self.ids),
            };
            self.send(message);
        }
    }

    /// Tells the row sender that this part passed `now`. When the input ends, the part has
    /// sent its last changes, so it closes.
    fn pass(&mut self, now: Time) {
        if now == self.upto {
            return;
        }
        self.upto = now;
        self.send(ToSender::Upto {
            export: self.export,
            worker: self.worker,
            upto: now,
        });
        if now == Time::MAX {
            self.send(ToSender::Close {
                export: self.export,
            });
        }
    }

    fn send(&self, message: ToSender) {
        // The row sender stops only after every worker is gone, so a send does not fail
        // while the export runs.
        let _ = self.sender.send(message);
    }
}

/// Builds the part of an export on this worker, which reads `arranged` and sends to `sender`.
/// `probe` follows the progress of the export.
pub(crate) fn export(
    arranged: Arranged<'_, RowTrace>,
    spec: ExportSpec,
    sender: flume::Sender<ToSender>,
    probe: &ProbeHandle<Time>,
) {
    let ExportSpec {
        export,
        session,
        node,
        scope,
        layout,
        worker,
    } = spec;
    let mut out = Out {
        sender,
        export,
        worker,
        builder: BatchBuilder::new(),
        seen: FxHashSet::default(),
        ids: Vec::new(),
        upto: 0,
    };
    out.send(ToSender::Open {
        export,
        session,
        node,
    });
    let prefix = match scope {
        ExportScope::All => None,
        ExportScope::Bindings => Some(session.get().to_be_bytes()),
    };
    arranged
        .stream
        .probe_with(probe)
        .sink(Pipeline, "Export", move |(input, frontier)| {
            input.for_each(|_, data| {
                for span in data.drain(..) {
                    let Some(batch) = span.inner else {
                        continue;
                    };
                    let batch = &*batch;
                    let mut cursor = batch.cursor();
                    if let Some(p) = &prefix {
                        cursor.seek_key(batch, &p[..]);
                    }
                    while let Some(key) = cursor.get_key(batch) {
                        if prefix.as_ref().is_some_and(|p| !key.starts_with(p)) {
                            break;
                        }
                        while let Some(row) = cursor.get_val(batch) {
                            let before = out.builder.len();
                            cursor.map_times(batch, |&t, &d| out.builder.push(key, row, t, d));
                            if out.builder.len() > before && layout.has_dictionaries() {
                                let Out { seen, ids, .. } = &mut out;
                                layout.dict_ids(row, |d, id| {
                                    if seen.insert((d, id)) {
                                        ids.push((d, id));
                                    }
                                });
                            }
                            if out.builder.byte_len() >= BATCH_BYTES {
                                out.flush();
                            }
                            cursor.step_val(batch);
                        }
                        cursor.step_key(batch);
                    }
                }
            });
            out.flush();
            let now = frontier
                .frontier()
                .iter()
                .copied()
                .min()
                .unwrap_or(Time::MAX);
            out.pass(now);
        });
}
