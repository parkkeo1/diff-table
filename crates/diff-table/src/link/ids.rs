//! The IDs and times that the links carry.

use std::fmt;

use serde::{Deserialize, Serialize};

/// A logical time of the cluster: the number of a tick.
pub type Time = u64;

macro_rules! id {
    ($(#[$doc:meta])* $name:ident($inner:ty)) => {
        $(#[$doc])*
        #[derive(
            Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name($inner);

        impl $name {
            /// Creates the ID with the number `n`.
            #[must_use]
            pub const fn new(n: $inner) -> Self {
                Self(n)
            }

            /// Returns the number of the ID.
            #[must_use]
            pub const fn get(self) -> $inner {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }
    };
}

id!(
    /// A node of the cluster. The coordinator gives these IDs, and they last for one
    /// generation.
    NodeId(u64)
);

id!(
    /// An export: the dataflow that sends the rows of one node to one compute session.
    ///
    /// The view server picks its own ID for each subscription, below 2^32. The coordinator
    /// puts the session in the high 32 bits, so that the ID is unique in the cluster. Row
    /// messages carry this cluster ID. So a view server knows the export of each row message,
    /// and it drops the messages of an export that it no longer has.
    ExportId(u64)
);

id!(
    /// A compute session between a view server and the coordinator.
    SessionId(u32)
);

id!(
    /// A generation of the cluster: one timely computation of all its worker groups.
    Generation(u64)
);

id!(
    /// The index of a worker group in its cluster, from 0. Worker group 0 holds timely
    /// worker 0.
    GroupId(u32)
);

id!(
    /// The number of a request on a link. The answer has the same number, so answers can come
    /// in any order.
    RequestId(u64)
);
