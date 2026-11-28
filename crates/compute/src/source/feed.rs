//! The feed: a source node that an application pushes records into.
//!
//! [`FeedSource`] is the [`SourceFactory`], and a [`Feed`] is a handle that pushes records to
//! it from any thread. For example, an application can read a Kafka topic with its own
//! consumer, decode each message to a row, and push it into a feed. So an application can
//! ingest data without a source kind of its own. Tests and benchmarks use a feed too.
//!
//! A feed keeps the [source contract](super). It has a fixed number of partitions, and a key
//! always goes to the same partition, by a hash of the key. Worker `index` of `peers` reads
//! the partitions `p` with `p % peers == index`. So all the records of a key reach one worker,
//! in the order of the pushes.
//!
//! Each partition holds at most [`FeedConfig::capacity`] records. When a partition is full, a
//! push waits until its worker reads. So a producer that is faster than the graph slows down,
//! and the memory does not grow without a limit.
//!
//! A worker takes all the records of a partition at once, by a swap of buffers under the
//! lock of the partition. So it takes one lock for each partition and tick, not one for each
//! record, and the records reach the upserter with no copy.
//!
//! A feed does not keep a record after a worker reads it. So it cannot replay its records: a
//! new generation starts with no rows, and only the records that come after it reach it.
//!
//! # Example
//!
//! ```
//! use diff_table_compute::source::{FeedSource, SourceFactory};
//! use diff_table_data::{Column, DataType, Field, RowWriter, Schema};
//!
//! let schema = Schema::new(vec![Column::new(Field::new("size", DataType::Float64, false))])?;
//! let source = FeedSource::new("orders", schema);
//! let feed = source.feed();
//!
//! let mut row = RowWriter::new(1);
//! row.float(2.5);
//! feed.push(b"o1", Some(row.finish()));
//! assert_eq!(feed.pending(), 1);
//! // Give `source` to the workers, and keep `feed` to push more records.
//! # Ok::<(), diff_table_data::SchemaError>(())
//! ```

use std::hash::Hasher;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use diff_table_data::Schema;
use rustc_hash::FxHasher;
use timely::dataflow::Scope;

use super::{Built, Records, Source, SourceError, SourceFactory, SourceStats, Upserter};
use crate::base::BuildContext;
use crate::trace::{Row, Time};

/// The settings of a feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct FeedConfig {
    /// The number of partitions. With one partition, one worker reads every record.
    pub partitions: NonZeroUsize,
    /// The most records that one partition holds before a push waits.
    pub capacity: NonZeroUsize,
}

impl Default for FeedConfig {
    /// 16 partitions of up to 65,536 records each.
    fn default() -> Self {
        Self {
            partitions: NonZeroUsize::new(16).expect("16 is not zero"),
            capacity: NonZeroUsize::new(65_536).expect("65,536 is not zero"),
        }
    }
}

impl FeedConfig {
    /// Returns these settings with `partitions` partitions.
    #[must_use]
    pub const fn with_partitions(mut self, partitions: NonZeroUsize) -> Self {
        self.partitions = partitions;
        self
    }

    /// Returns these settings with partitions of up to `capacity` records.
    #[must_use]
    pub const fn with_capacity(mut self, capacity: NonZeroUsize) -> Self {
        self.capacity = capacity;
        self
    }
}

/// A source node that an application pushes records into. See the [module docs](self).
#[derive(Debug)]
pub struct FeedSource {
    name: String,
    schema: Schema,
    shared: Arc<Shared>,
}

impl FeedSource {
    /// Creates a source node with the name `name`, rows of `schema`, and the default settings.
    #[must_use]
    pub fn new(name: impl Into<String>, schema: Schema) -> Self {
        Self::with_config(name, schema, FeedConfig::default())
    }

    /// Creates a source node with the name `name`, rows of `schema`, and the settings `config`.
    #[must_use]
    pub fn with_config(name: impl Into<String>, schema: Schema, config: FeedConfig) -> Self {
        let partitions = (0..config.partitions.get())
            .map(|_| Partition::default())
            .collect();
        Self {
            name: name.into(),
            schema,
            shared: Arc::new(Shared {
                config,
                partitions,
                pushed: AtomicU64::new(0),
            }),
        }
    }

    /// Returns a handle that pushes records to this source. All the handles of a source share
    /// its partitions.
    #[must_use]
    pub fn feed(&self) -> Feed {
        Feed {
            shared: Arc::clone(&self.shared),
        }
    }

    /// Returns the settings.
    #[must_use]
    pub fn config(&self) -> &FeedConfig {
        &self.shared.config
    }
}

impl SourceFactory for FeedSource {
    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn build<'scope>(
        &self,
        scope: Scope<'scope, Time>,
        context: &BuildContext<'_>,
    ) -> Built<'scope> {
        let (index, peers) = (context.index, context.peers);
        let (upserter, arranged) = Upserter::build(scope, &format!("Feed:{}", self.name));
        let partitions = (0..self.shared.partitions.len())
            .filter(|p| p % peers == index)
            .map(|p| Owned {
                index: p,
                // The records in the partition now are the ones that it had at the start.
                end: self.shared.partitions[p].lock().pushed,
                read: 0,
            })
            .collect();
        Built {
            source: Box::new(Part {
                shared: Arc::clone(&self.shared),
                partitions,
                upserter,
                scratch: Records::new(),
                records: 0,
            }),
            arranged,
        }
    }
}

/// A handle that pushes records to a [`FeedSource`]. Its clones push to the same source.
#[derive(Debug, Clone)]
pub struct Feed {
    shared: Arc<Shared>,
}

impl Feed {
    /// Pushes one record: a new row for `key`, or `None` to delete the key. It waits while the
    /// partition of the key is full.
    ///
    /// Each push takes the lock of a partition. To push many records, use
    /// [`append`](Self::append), which takes each lock once.
    ///
    /// The worker that reads the partition must run, or a push to a full partition waits
    /// forever.
    pub fn push(&self, key: &[u8], row: Option<&[u8]>) {
        // Make the row before the lock, so the lock is short.
        let row = row.map(Row::from);
        let p = self.shared.partition_of(key);
        let mut q = self.shared.partitions[p].wait_for_room(&self.shared.config, 1);
        q.records.push_row(key, row);
        q.pushed += 1;
        drop(q);
        self.shared.pushed.fetch_add(1, Ordering::Relaxed);
    }

    /// Pushes all of `records`, in order, and leaves `records` empty. The records of one key
    /// keep their order. The records of one partition go in together, when the partition has
    /// room. It waits while a partition is full. A batch that is larger than the capacity goes
    /// into an empty partition.
    pub fn append(&self, records: &mut Records) {
        let shared = &self.shared;
        let mut by_partition: Vec<Records> = vec![Records::new(); shared.partitions.len()];
        for i in 0..records.len() {
            let row = records.take_row(i);
            let key = records.key(i);
            by_partition[shared.partition_of(key)].push_row(key, row);
        }
        records.clear();
        let mut pushed = 0;
        for (p, mut part) in by_partition.into_iter().enumerate() {
            let n = part.len();
            if n > 0 {
                let mut q = shared.partitions[p].wait_for_room(&shared.config, n);
                q.records.append(&mut part);
                q.pushed += n as u64;
                pushed += n as u64;
            }
        }
        shared.pushed.fetch_add(pushed, Ordering::Relaxed);
    }

    /// Returns the records that the source has not read yet.
    #[must_use]
    pub fn pending(&self) -> usize {
        self.shared
            .partitions
            .iter()
            .map(|p| p.lock().records.len())
            .sum()
    }

    /// Returns the number of records pushed since the source was made.
    #[must_use]
    pub fn pushed(&self) -> u64 {
        self.shared.pushed.load(Ordering::Relaxed)
    }

    /// Returns the partition of `key`.
    #[must_use]
    pub fn partition_of(&self, key: &[u8]) -> usize {
        self.shared.partition_of(key)
    }
}

/// What a source, its feeds, and its parts share.
#[derive(Debug)]
struct Shared {
    config: FeedConfig,
    partitions: Box<[Partition]>,
    /// The records pushed to all the partitions.
    pushed: AtomicU64,
}

impl Shared {
    fn partition_of(&self, key: &[u8]) -> usize {
        let mut h = FxHasher::default();
        h.write(key);
        // The remainder is less than the number of partitions, so it fits in a `usize`.
        #[allow(clippy::cast_possible_truncation)]
        let p = (h.finish() % self.partitions.len() as u64) as usize;
        p
    }
}

/// One partition: the records that wait for the worker, and a signal for pushes that wait
/// for room.
#[derive(Debug, Default)]
struct Partition {
    queue: Mutex<Queue>,
    room: Condvar,
}

#[derive(Debug, Default)]
struct Queue {
    records: Records,
    /// The records pushed to this partition since it was made.
    pushed: u64,
}

impl Partition {
    fn lock(&self) -> MutexGuard<'_, Queue> {
        self.queue
            .lock()
            .expect("no thread panics while it holds the lock of a partition")
    }

    /// Waits until the partition has room for `n` more records, or is empty, and returns the
    /// locked queue.
    fn wait_for_room(&self, config: &FeedConfig, n: usize) -> MutexGuard<'_, Queue> {
        let capacity = config.capacity.get();
        self.room
            .wait_while(self.lock(), |q| {
                !q.records.is_empty() && q.records.len() + n > capacity
            })
            .expect("no thread panics while it holds the lock of a partition")
    }
}

/// A partition that a part reads.
#[derive(Debug)]
struct Owned {
    index: usize,
    /// The records that the partition had when the part was built.
    end: u64,
    /// The records that the part read from it.
    read: u64,
}

/// One worker's part of a feed.
struct Part {
    shared: Arc<Shared>,
    partitions: Vec<Owned>,
    upserter: Upserter,
    /// An empty buffer to swap with the buffer of a partition.
    scratch: Records,
    records: u64,
}

impl Source for Part {
    fn poll(&mut self) -> Result<(), SourceError> {
        for owned in &mut self.partitions {
            let partition = &self.shared.partitions[owned.index];
            let mut q = partition.lock();
            if q.records.is_empty() {
                continue;
            }
            std::mem::swap(&mut q.records, &mut self.scratch);
            drop(q);
            partition.room.notify_all();
            let n = self.scratch.len() as u64;
            owned.read += n;
            self.records += n;
            // When the tick has no records yet, the upserter takes the buffer with no copy,
            // and `scratch` gets its empty buffer.
            self.upserter.append(&mut self.scratch);
        }
        Ok(())
    }

    fn commit(&mut self, time: Time) {
        assert_eq!(
            self.upserter.time(),
            time,
            "the worker commits every tick in order"
        );
        self.upserter.commit();
    }

    fn compact(&mut self, time: Time) {
        self.upserter.compact(time);
    }

    fn close(&mut self) {
        self.upserter.close();
    }

    fn stats(&self) -> SourceStats {
        SourceStats::new(
            self.records,
            self.partitions.iter().all(|p| p.read >= p.end),
        )
    }
}

#[cfg(test)]
mod tests;
