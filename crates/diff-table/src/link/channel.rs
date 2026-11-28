//! Links in one process: pairs of typed flume channels.

use flume::{Receiver, Sender};

use crate::link::cluster::{FromGroup, ToGroup};
use crate::link::control::{ControlEvent, ControlRequest};
use crate::link::rows::{RowHello, RowMessage};

/// One end of a link: it sends messages of type `S` and receives messages of type `R`.
///
/// The code of a role uses a link end in the same way when the other end is in the same
/// process and when a transport connects it to another process.
///
/// # Examples
///
/// ```
/// use diff_table::link::{ControlEvent, ControlRequest, channel};
///
/// let (view_server, coordinator) = channel::unbounded::<ControlRequest, ControlEvent>();
/// view_server
///     .send(ControlRequest::Open { view_server: "vs-1".into() })
///     .expect("the coordinator end is open");
/// assert!(matches!(coordinator.recv(), Ok(ControlRequest::Open { .. })));
/// ```
#[derive(Debug)]
pub struct LinkEnd<S, R> {
    tx: Sender<S>,
    rx: Receiver<R>,
}

impl<S, R> LinkEnd<S, R> {
    /// Sends a message to the other end. It waits only if the link is bounded and full.
    ///
    /// # Errors
    ///
    /// Returns the message if the other end is gone.
    pub fn send(&self, message: S) -> Result<(), flume::SendError<S>> {
        self.tx.send(message)
    }

    /// Waits for the next message from the other end.
    ///
    /// # Errors
    ///
    /// Returns an error if the other end is gone and no messages wait.
    pub fn recv(&self) -> Result<R, flume::RecvError> {
        self.rx.recv()
    }

    /// Returns the next message from the other end, if one waits.
    ///
    /// # Errors
    ///
    /// Returns an error if no message waits, or if the other end is gone.
    pub fn try_recv(&self) -> Result<R, flume::TryRecvError> {
        self.rx.try_recv()
    }

    /// Returns the sender, for example to send from async code or from many threads.
    #[must_use]
    pub fn sender(&self) -> &Sender<S> {
        &self.tx
    }

    /// Returns the receiver, for example to receive in async code.
    #[must_use]
    pub fn receiver(&self) -> &Receiver<R> {
        &self.rx
    }

    /// Returns the sender and the receiver.
    #[must_use]
    pub fn into_parts(self) -> (Sender<S>, Receiver<R>) {
        (self.tx, self.rx)
    }
}

/// Creates a link with no limit on the messages that wait. Use it for links with few
/// messages, such as the control link and the cluster link.
#[must_use]
pub fn unbounded<A, B>() -> (LinkEnd<A, B>, LinkEnd<B, A>) {
    let (a_tx, a_rx) = flume::unbounded();
    let (b_tx, b_rx) = flume::unbounded();
    (
        LinkEnd { tx: a_tx, rx: b_rx },
        LinkEnd { tx: b_tx, rx: a_rx },
    )
}

/// Creates a link where at most `capacity` messages wait in each direction. A send to a full
/// link waits. A row link is bounded, so a slow view server delays its outbox.
#[must_use]
pub fn bounded<A, B>(capacity: usize) -> (LinkEnd<A, B>, LinkEnd<B, A>) {
    let (a_tx, a_rx) = flume::bounded(capacity);
    let (b_tx, b_rx) = flume::bounded(capacity);
    (
        LinkEnd { tx: a_tx, rx: b_rx },
        LinkEnd { tx: b_tx, rx: a_rx },
    )
}

/// The view server end of a control link.
pub type ControlClient = LinkEnd<ControlRequest, ControlEvent>;
/// The coordinator end of a control link.
pub type ControlServer = LinkEnd<ControlEvent, ControlRequest>;
/// The worker group end of a cluster link.
pub type ClusterClient = LinkEnd<FromGroup, ToGroup>;
/// The coordinator end of a cluster link.
pub type ClusterServer = LinkEnd<ToGroup, FromGroup>;
/// The view server end of a row link.
pub type RowClient = LinkEnd<RowHello, RowMessage>;
/// The worker group end of a row link.
pub type RowServer = LinkEnd<RowMessage, RowHello>;
