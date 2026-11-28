//! The row link, between a worker group and a view server.
//!
//! The view server sends one [`RowHello`], and then the worker group sends [`RowMessage`]s.

use std::sync::Arc;

use crate::data::DictionaryId;
use serde::{Deserialize, Serialize};

use crate::link::batch::FlatBatch;
use crate::link::ids::{ExportId, Generation, SessionId, Time};

/// The first and only message of a view server on a row link.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowHello {
    /// The compute session of the view server.
    pub session: SessionId,
    /// The generation that the view server expects. A worker group in another generation
    /// closes the link.
    pub generation: Generation,
}

/// A message from a worker group to a view server.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RowMessage {
    /// The strings of dictionary IDs that the view server has not seen. They come before the
    /// first row that uses them.
    Strings {
        /// The dictionary.
        dictionary: DictionaryId,
        /// Each ID with its string.
        entries: Vec<(u32, Arc<[u8]>)>,
    },
    /// Changes to the rows of the node of an export.
    Rows {
        /// The export, with its cluster ID.
        export: ExportId,
        /// The changes.
        batch: FlatBatch,
    },
    /// The worker group sent all the changes of an export before a time.
    Progress {
        /// The export, with its cluster ID.
        export: ExportId,
        /// The time. All the changes before it are sent.
        upto: Time,
    },
}

impl RowMessage {
    /// Returns the size of the message in an outbox: the bytes of its strings or of its batch.
    #[must_use]
    pub fn byte_len(&self) -> usize {
        match self {
            Self::Strings { entries, .. } => entries.iter().map(|(_, s)| 4 + s.len()).sum(),
            Self::Rows { batch, .. } => batch.as_bytes().len(),
            Self::Progress { .. } => 16,
        }
    }
}
