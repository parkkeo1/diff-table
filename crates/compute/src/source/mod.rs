//! Source nodes: the nodes that get their rows from outside the graph.
//!
//! A source node gets its rows from outside, for example from a Kafka topic, a file, or an
//! application that pushes rows into a [`Feed`]. Each worker holds one part of each source, a
//! [`Source`]. The part writes its rows into an arrangement of rows by key, which the other
//! nodes of the graph read.
//!
//! The graph owns the clock. At each tick with time `t`, a worker:
//!
//! 1. calls [`Source::poll`] on each source, to read the records that are ready,
//! 2. calls [`Source::commit`] with `t`, to send the changes of those records at time `t`,
//! 3. runs its dataflows until they pass `t`,
//! 4. calls [`Source::compact`] with `t`.
//!
//! When the worker stops, it calls [`Source::close`].
//!
//! A source kind implements [`SourceFactory`]. The factory builds the part of each worker in
//! a timely scope, and it gives the [`Schema`] of the rows. Most source kinds keep their rows
//! with an [`Upserter`], which they build in [`SourceFactory::build`].
//!
//! # The source contract
//!
//! Each source kind must keep these rules, so that the graph gives correct results:
//!
//! 1. A record is a key and a row, which replaces the row of the key, or a key with no row,
//!    which deletes the key. A row is in the row format of the data crate, with the
//!    encodings of [`SourceFactory::schema`].
//! 2. All the records of one key go to the same worker, in the order that they were made. The
//!    arrangement of a source does not move rows between workers. For example, a Kafka source
//!    can keep this rule with one worker for each partition. The feed keeps it with a hash of
//!    the key.
//! 3. [`Source::poll`] takes the records that are ready, and returns. It must not wait for more
//!    records. A tick ends only when every worker commits, so a wait on one worker holds back
//!    the data of all the workers.
//!
//! # Example
//!
//! A source part that never has records:
//!
//! ```
//! use diff_table_compute::source::{Source, SourceError};
//!
//! struct Empty;
//!
//! impl Source for Empty {
//!     fn poll(&mut self) -> Result<(), SourceError> {
//!         Ok(())
//!     }
//!     fn commit(&mut self, _time: u64) {}
//!     fn compact(&mut self, _time: u64) {}
//!     fn close(&mut self) {}
//! }
//!
//! let mut part: Box<dyn Source> = Box::new(Empty);
//! part.poll()?;
//! assert_eq!(part.stats().records, 0);
//! # Ok::<(), SourceError>(())
//! ```

use std::error::Error;
use std::fmt;

use diff_table_data::Schema;
use differential_dataflow::operators::arrange::arrangement::Arranged;
use timely::dataflow::Scope;

use crate::base::BuildContext;
use crate::trace::{RowTrace, Time};

mod feed;
mod records;
mod upsert;

pub use feed::{Feed, FeedConfig, FeedSource};
pub use records::Records;
pub use upsert::Upserter;

/// One worker's part of a source node.
///
/// A worker calls these methods once for each tick, not once for each record, so it holds
/// the parts of all kinds as `Box<dyn Source>`.
pub trait Source {
    /// Takes the records that arrived since the last tick, and keeps them for the next
    /// [`commit`](Source::commit). It must not wait for more records.
    ///
    /// # Errors
    ///
    /// Returns the error of the source. The worker then stops.
    fn poll(&mut self) -> Result<(), SourceError>;

    /// Sends the changes of the records from the last polls at `time`. The worker calls it once
    /// for each tick, with the times 0, 1, 2, and so on.
    fn commit(&mut self, time: Time);

    /// Lets the arrangement forget the history before `time`. The worker calls it after all its
    /// dataflows pass `time`.
    fn compact(&mut self, time: Time);

    /// Closes the input of the part. The arrangement stays readable.
    fn close(&mut self);

    /// Returns the counts of this part since it started. The default has no counts.
    fn stats(&self) -> SourceStats {
        SourceStats::default()
    }
}

impl<S: Source + ?Sized> Source for Box<S> {
    fn poll(&mut self) -> Result<(), SourceError> {
        (**self).poll()
    }

    fn commit(&mut self, time: Time) {
        (**self).commit(time);
    }

    fn compact(&mut self, time: Time) {
        (**self).compact(time);
    }

    fn close(&mut self) {
        (**self).close();
    }

    fn stats(&self) -> SourceStats {
        (**self).stats()
    }
}

/// The counts of one worker's part of a source, since it started.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SourceStats {
    /// The records that the part read, including deletes.
    pub records: u64,
    /// True if the part read all the records that were in the source when it started.
    pub caught_up: bool,
}

impl SourceStats {
    /// Creates counts with `records` records read, and `caught_up`.
    #[must_use]
    pub const fn new(records: u64, caught_up: bool) -> Self {
        Self { records, caught_up }
    }
}

/// Makes the parts of one source node, one [`Source`] for each worker. All the workers of a
/// process share one factory.
pub trait SourceFactory: Send + Sync {
    /// Returns the published name of the source node.
    fn name(&self) -> &str;

    /// Returns the schema of the rows.
    fn schema(&self) -> &Schema;

    /// Builds the part of one worker in `scope`. `context` gives the index of the worker, the
    /// number of workers, and the dictionaries of the process.
    ///
    /// Every worker must build the same dataflow, so this method does not fail. A part that
    /// cannot start returns its error from its first [`Source::poll`].
    fn build<'scope>(
        &self,
        scope: Scope<'scope, Time>,
        context: &BuildContext<'_>,
    ) -> Built<'scope>;
}

/// One worker's part of a source node, built: the part, and its arrangement of rows by key.
pub struct Built<'scope> {
    /// The part, which the worker ticks.
    pub source: Box<dyn Source>,
    /// The arrangement that the other nodes read.
    pub arranged: Arranged<'scope, RowTrace>,
}

impl fmt::Debug for Built<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Built").finish_non_exhaustive()
    }
}

/// The error of a source of any kind. Its message and its source are those of the error that
/// it wraps.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct SourceError(Box<dyn Error + Send + Sync>);

impl SourceError {
    /// Wraps the error of a source kind.
    pub fn new(error: impl Into<Box<dyn Error + Send + Sync>>) -> Self {
        Self(error.into())
    }
}
