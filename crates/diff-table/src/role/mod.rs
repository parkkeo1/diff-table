//! The threads that run the roles of a cluster on their links.
//!
//! Each role is a state machine in its own crate. A thread here drives one role: it waits on
//! all the links that the role holds with one [`flume::Selector`], gives each message to the
//! role, and sends the messages that the role wants to send. A link is a
//! [`LinkEnd`](diff_table_link::channel::LinkEnd), so the code is the same whether the other
//! end is in this process or behind a transport.
//!
//! A thread reads its links itself, and not through a thread for each link. So a role that
//! reads slowly holds back a bounded link, such as a row link, and only the links that the
//! role holds can wake it.

pub(crate) mod coordinator;
pub(crate) mod group;
pub(crate) mod listen;
pub(crate) mod mesh;
pub(crate) mod view;

use std::io;

/// The number of row messages that wait on a row link before the worker group's outbox holds
/// them.
pub(crate) const ROW_LINK_CAPACITY: usize = 64;

use diff_table_link::RowHello;
use diff_table_link::channel::{ControlClient, RowClient};

/// Opens the links of a view server: the control link to the coordinator, and a row link to
/// each worker group. In one process it makes channels. Between processes, a transport opens
/// connections.
pub(crate) trait Connect: Send + 'static {
    /// Opens a control link to the coordinator.
    fn control(&self) -> io::Result<ControlClient>;

    /// Opens a row link to the worker group at `address`. The worker group gets `hello` as
    /// the first message of the view server.
    fn rows(&self, address: &str, hello: RowHello) -> io::Result<RowClient>;
}
