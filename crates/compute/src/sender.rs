//! The row sender of a worker group: it takes the rows that the workers export, and it sends
//! them on the row link of each compute session.
//!
//! A worker must never wait for a view server, because one slow view server would then slow
//! the whole cluster. So each worker sends its batches to the row sender on a channel with no
//! limit, and goes on. The row sender has one thread, which does these jobs for each session:
//!
//! - It sends the string of each dictionary ID before the first row that uses it, once.
//! - It sends the progress of a node when every worker of the group passes a time. Each worker
//!   sends its rows before its progress on one channel, so the rows of every worker are in the
//!   outbox before the progress.
//! - It puts every message in the outbox of the session (see [`Outbox`]).
//!
//! A writer thread for each session takes the messages from its outbox and sends them on the
//! row link. The row link has a limit, so a send waits while the view server reads slowly, and
//! the messages wait in the outbox, which merges them. Each thread waits only for its real
//! events: the row sender waits for messages, and a writer waits for its outbox, its link, or
//! the end of its session.

use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use diff_table_data::{Dictionaries, DictionaryId};
use diff_table_link::channel::RowServer;
use diff_table_link::{
    ExportId, FlatBatch, Generation, NodeId, Outbox, OutboxConfig, RowHello, RowMessage, SessionId,
};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::trace::Time;

/// What a worker tells the row sender.
#[derive(Debug)]
pub(crate) enum ToSender {
    /// A worker built its part of an export.
    Open {
        export: ExportId,
        session: SessionId,
        node: NodeId,
    },
    /// A batch of changes of an export, with the dictionary IDs in its rows that this worker
    /// has not sent for the export yet.
    Rows {
        export: ExportId,
        batch: FlatBatch,
        ids: Vec<(DictionaryId, u32)>,
    },
    /// The worker sent all the changes of an export before `upto`.
    Upto {
        export: ExportId,
        worker: usize,
        upto: Time,
    },
    /// A worker dropped its part of an export.
    Close { export: ExportId },
    /// The coordinator ended a session.
    EndSession(SessionId),
    /// A view server opened a row link.
    Attach(RowHello, RowServer),
}

/// The IDs of one dictionary with their strings, as a strings message holds them.
type Entries = Vec<(u32, Arc<[u8]>)>;

/// The settings of a row sender.
#[derive(Debug, Clone)]
pub struct RowSenderConfig {
    /// The generation of the cluster. A row link of another generation closes at once.
    pub generation: Generation,
    /// The indexes of the timely workers of this worker group.
    pub workers: Range<usize>,
    /// The limits of the outbox of each session.
    pub outbox: OutboxConfig,
}

/// The row sender of a worker group (see the [module docs](self)).
///
/// The thread of the row sender stops when the row sender and every [`NodeHost`] that uses it
/// are gone. Call [`RowSender::join`] to wait for it.
///
/// [`NodeHost`]: crate::NodeHost
#[derive(Debug)]
pub struct RowSender {
    tx: flume::Sender<ToSender>,
    thread: JoinHandle<()>,
}

impl RowSender {
    /// Starts the thread of a row sender. It reads the strings of dictionary IDs from
    /// `dictionaries`.
    ///
    /// # Errors
    ///
    /// Returns an error if the thread cannot start.
    pub fn spawn(
        config: RowSenderConfig,
        dictionaries: Arc<Dictionaries>,
    ) -> std::io::Result<Self> {
        let (tx, rx) = flume::unbounded();
        let mut hub = Hub::new(config, dictionaries);
        let thread = std::thread::Builder::new()
            .name("row-sender".into())
            .spawn(move || {
                for message in rx.iter() {
                    hub.apply(message);
                }
            })?;
        Ok(Self { tx, thread })
    }

    /// Gives the row sender a row link that a view server opened, with the first message of
    /// the view server on it.
    pub fn attach(&self, hello: RowHello, link: RowServer) {
        // The thread stops only when every sender is gone, and this is one of them.
        let _ = self.tx.send(ToSender::Attach(hello, link));
    }

    /// Returns the channel of the workers to the row sender.
    pub(crate) fn channel(&self) -> flume::Sender<ToSender> {
        self.tx.clone()
    }

    /// Waits for the thread of the row sender to stop. It stops when every [`NodeHost`] that
    /// uses it is gone.
    ///
    /// [`NodeHost`]: crate::NodeHost
    ///
    /// # Panics
    ///
    /// Panics if the thread panicked.
    pub fn join(self) {
        drop(self.tx);
        self.thread.join().expect("the row sender does not panic");
    }
}

/// The state of the row sender, which its thread owns.
struct Hub {
    config: RowSenderConfig,
    dictionaries: Arc<Dictionaries>,
    sessions: FxHashMap<SessionId, Session>,
    /// The sessions that ended. Their late messages go nowhere.
    ended: FxHashSet<SessionId>,
    exports: FxHashMap<ExportId, Export>,
}

/// A session, and the writer of its row link.
struct Session {
    outbox: Arc<Mutex<Outbox>>,
    /// The dictionary IDs whose strings went into the outbox.
    sent: FxHashSet<(DictionaryId, u32)>,
    /// Wakes the writer when its outbox has new messages.
    wake: flume::Sender<()>,
    /// Nothing sends on this channel. When the session ends, the hub drops it, and the writer
    /// sees the end of the channel and stops.
    _end: flume::Sender<()>,
    wake_rx: flume::Receiver<()>,
    end_rx: flume::Receiver<()>,
    /// True when a writer runs.
    writing: bool,
}

/// An export of one node to one session.
struct Export {
    session: SessionId,
    node: NodeId,
    /// The workers that hold a part of the export.
    open: usize,
    /// The time that each worker of the group passed.
    upto: Vec<Time>,
    /// The progress that went into the outbox.
    sent: Time,
}

impl Hub {
    fn new(config: RowSenderConfig, dictionaries: Arc<Dictionaries>) -> Self {
        Self {
            config,
            dictionaries,
            sessions: FxHashMap::default(),
            ended: FxHashSet::default(),
            exports: FxHashMap::default(),
        }
    }

    fn apply(&mut self, message: ToSender) {
        match message {
            ToSender::Open {
                export,
                session,
                node,
            } => self.open(export, session, node),
            ToSender::Rows { export, batch, ids } => self.rows(export, batch, &ids),
            ToSender::Upto {
                export,
                worker,
                upto,
            } => self.upto(export, worker, upto),
            ToSender::Close { export } => {
                if let Some(e) = self.exports.get_mut(&export) {
                    e.open -= 1;
                    if e.open == 0 {
                        self.exports.remove(&export);
                    }
                }
            }
            ToSender::EndSession(session) => self.end(session),
            ToSender::Attach(hello, link) => self.attach(hello, link),
        }
    }

    fn open(&mut self, export: ExportId, session: SessionId, node: NodeId) {
        if self.ended.contains(&session) {
            return;
        }
        self.session(session);
        let workers = self.config.workers.len();
        self.exports
            .entry(export)
            .or_insert_with(|| Export {
                session,
                node,
                open: 0,
                upto: vec![0; workers],
                sent: 0,
            })
            .open += 1;
    }

    /// Returns the session `id`, and makes it if it does not exist.
    fn session(&mut self, id: SessionId) -> &mut Session {
        let outbox = self.config.outbox;
        self.sessions.entry(id).or_insert_with(|| {
            let (wake, wake_rx) = flume::bounded(1);
            let (end, end_rx) = flume::bounded(0);
            Session {
                outbox: Arc::new(Mutex::new(Outbox::new(outbox))),
                sent: FxHashSet::default(),
                wake,
                _end: end,
                wake_rx,
                end_rx,
                writing: false,
            }
        })
    }

    fn attach(&mut self, hello: RowHello, link: RowServer) {
        if hello.generation != self.config.generation {
            tracing::info!(
                session = %hello.session,
                generation = %hello.generation,
                "a row link of another generation closes"
            );
            return;
        }
        if self.ended.contains(&hello.session) {
            return;
        }
        let session = self.session(hello.session);
        if session.writing {
            tracing::warn!(session = %hello.session, "a second row link of a session closes");
            return;
        }
        session.writing = true;
        let outbox = Arc::clone(&session.outbox);
        let (wake, end) = (session.wake_rx.clone(), session.end_rx.clone());
        let id = hello.session;
        let spawned = std::thread::Builder::new()
            .name(format!("row-writer-{id}"))
            .spawn(move || write(&outbox, &link, &wake, &end));
        if let Err(e) = spawned {
            tracing::error!(session = %id, error = %e, "the writer of a row link does not start");
            self.end(id);
        }
    }

    fn rows(&mut self, export: ExportId, batch: FlatBatch, ids: &[(DictionaryId, u32)]) {
        let Some(e) = self.exports.get(&export) else {
            return;
        };
        let (id, node) = (e.session, e.node);
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let mut strings: FxHashMap<DictionaryId, Entries> = FxHashMap::default();
        for &(dictionary, text_id) in ids {
            if !session.sent.insert((dictionary, text_id)) {
                continue;
            }
            let text = self
                .dictionaries
                .get(dictionary)
                .ok_or_else(|| format!("the dictionary {dictionary} is not in this process"))
                .and_then(|d| match d.text(text_id) {
                    Ok(Some(text)) => Ok(text),
                    Ok(None) => Err(format!("the dictionary {dictionary} has no ID {text_id}")),
                    Err(e) => Err(e.to_string()),
                });
            match text {
                Ok(text) => strings.entry(dictionary).or_default().push((text_id, text)),
                Err(reason) => {
                    tracing::error!(session = %id, %reason, "a row link closes");
                    self.end(id);
                    return;
                }
            }
        }
        let mut messages: Vec<RowMessage> = strings
            .into_iter()
            .map(|(dictionary, entries)| RowMessage::Strings {
                dictionary,
                entries,
            })
            .collect();
        messages.push(RowMessage::Rows { node, batch });
        self.push(id, messages);
    }

    fn upto(&mut self, export: ExportId, worker: usize, upto: Time) {
        let Some(e) = self.exports.get_mut(&export) else {
            return;
        };
        let Some(slot) = worker
            .checked_sub(self.config.workers.start)
            .and_then(|i| e.upto.get_mut(i))
        else {
            debug_assert!(false, "worker {worker} is not in this worker group");
            return;
        };
        *slot = (*slot).max(upto);
        let least = e.upto.iter().copied().min().unwrap_or(0);
        if least > e.sent {
            e.sent = least;
            let (id, node) = (e.session, e.node);
            self.push(id, vec![RowMessage::Progress { node, upto: least }]);
        }
    }

    /// Puts `messages` in the outbox of the session `id`, in order, and wakes its writer. If
    /// the outbox grows past its limit, the session ends.
    fn push(&mut self, id: SessionId, messages: Vec<RowMessage>) {
        let Some(session) = self.sessions.get(&id) else {
            return;
        };
        let result = {
            let mut outbox = session
                .outbox
                .lock()
                .expect("no writer panics with the lock");
            messages.into_iter().try_for_each(|m| outbox.push(m))
        };
        match result {
            Ok(()) => {
                // A full wake channel already holds a wake, so the writer sees the new
                // messages.
                let _ = session.wake.try_send(());
            }
            Err(e) => {
                tracing::warn!(session = %id, error = %e, "a row link closes");
                self.end(id);
            }
        }
    }

    /// Ends the session `id`. Its writer stops, and the row link closes.
    fn end(&mut self, id: SessionId) {
        self.ended.insert(id);
        // Dropping the session drops its end sender, so the writer stops.
        self.sessions.remove(&id);
        self.exports.retain(|_, e| e.session != id);
    }
}

/// The loop of the writer of one row link. It sends the messages of `outbox` on `link`. It
/// stops when the session ends or the view server closes the link.
fn write(
    outbox: &Mutex<Outbox>,
    link: &RowServer,
    wake: &flume::Receiver<()>,
    end: &flume::Receiver<()>,
) {
    loop {
        let next = outbox
            .lock()
            .expect("the hub does not panic with the lock")
            .pop();
        let go_on = match next {
            // Wait for new messages, or for the end of the session.
            None => flume::Selector::new()
                .recv(wake, |r| r.is_ok())
                .recv(end, |_| false)
                .wait(),
            // Wait for room on the link, or for the end of the session.
            Some(message) => flume::Selector::new()
                .send(link.sender(), message, |r| r.is_ok())
                .recv(end, |_| false)
                .wait(),
        };
        if !go_on {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use diff_table_data::Dictionary;
    use diff_table_link::{BatchBuilder, channel};

    use super::*;

    const D: DictionaryId = DictionaryId::new(3);

    fn hub(workers: Range<usize>) -> (Hub, Arc<Dictionaries>) {
        let dicts = Arc::new(Dictionaries::new());
        dicts.get_or_insert_with(D, || Dictionary::new(D));
        let config = RowSenderConfig {
            generation: Generation::new(1),
            workers,
            outbox: OutboxConfig::default(),
        };
        (Hub::new(config, Arc::clone(&dicts)), dicts)
    }

    fn batch(key: &[u8], time: Time) -> FlatBatch {
        let mut b = BatchBuilder::new();
        b.push(key, b"row", time, 1);
        b.finish()
    }

    #[test]
    fn strings_come_once_and_progress_waits_for_every_worker() {
        let (mut hub, dicts) = hub(4..6);
        let id = dicts
            .get(D)
            .expect("the test adds it")
            .intern(b"east")
            .expect("a local dictionary interns");
        let (session, export, node) = (SessionId::new(7), ExportId::new(1), NodeId::new(2));
        let (view_server, worker_group) = channel::bounded::<RowHello, RowMessage>(16);
        let hello = RowHello {
            session,
            generation: Generation::new(1),
        };
        hub.apply(ToSender::Attach(hello, worker_group));
        for _ in 0..2 {
            hub.apply(ToSender::Open {
                export,
                session,
                node,
            });
        }
        hub.apply(ToSender::Rows {
            export,
            batch: batch(b"a", 0),
            ids: vec![(D, id)],
        });
        hub.apply(ToSender::Upto {
            export,
            worker: 4,
            upto: 1,
        });
        hub.apply(ToSender::Rows {
            export,
            batch: batch(b"b", 0),
            ids: vec![(D, id)],
        });
        hub.apply(ToSender::Upto {
            export,
            worker: 5,
            upto: 3,
        });
        let got: Vec<RowMessage> = (0..4)
            .map(|_| view_server.recv().expect("the writer sends"))
            .collect();
        assert!(matches!(
            &got[0],
            RowMessage::Strings { dictionary, entries }
                if *dictionary == D && entries.len() == 1 && &*entries[0].1 == b"east"
        ));
        assert!(matches!(&got[1], RowMessage::Rows { batch, .. } if batch.key(0) == b"a"));
        assert!(matches!(&got[2], RowMessage::Rows { batch, .. } if batch.key(0) == b"b"));
        // Worker 4 passed 1 and worker 5 passed 3, so the group passed 1.
        assert_eq!(got[3], RowMessage::Progress { node, upto: 1 });
        hub.apply(ToSender::EndSession(session));
        // The writer stops and drops its end of the link.
        assert!(view_server.recv().is_err());
    }

    #[test]
    fn a_link_of_another_generation_closes() {
        let (mut hub, _) = hub(0..1);
        let (view_server, worker_group) = channel::bounded::<RowHello, RowMessage>(1);
        let hello = RowHello {
            session: SessionId::new(1),
            generation: Generation::new(9),
        };
        hub.apply(ToSender::Attach(hello, worker_group));
        assert!(view_server.recv().is_err());
    }
}
