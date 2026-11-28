//! The flat batch: the changes of one message on a row link, in one buffer.

use std::fmt;

use bytes::Bytes;

use crate::link::ids::Time;

/// A batch of changes to one node: for each change, a key, a row, a time, and a diff.
///
/// The batch keeps everything in one buffer, in the form that it has on the wire:
///
/// | Part | Size |
/// |---|---|
/// | The number of changes, `n` | 4 bytes |
/// | The time of each change | `8 * n` bytes |
/// | The diff of each change | `8 * n` bytes |
/// | The offsets into the data | `4 * (2 * n + 1)` bytes |
/// | The data: the key and then the row of each change | the rest |
///
/// All the integers are little-endian. Key `i` is `data[offsets[2i]..offsets[2i + 1]]`, and
/// row `i` is `data[offsets[2i + 1]..offsets[2i + 2]]`. So a reader finds change `i` with no
/// walk, and it reads each key and row as a slice of the buffer.
///
/// A clone shares the buffer, so it costs one reference count.
///
/// # Examples
///
/// ```
/// use diff_table::link::BatchBuilder;
///
/// let mut b = BatchBuilder::new();
/// b.push(b"k1", b"row one", 7, 1);
/// b.push(b"k2", b"row two", 7, -1);
/// let batch = b.finish();
///
/// assert_eq!(batch.len(), 2);
/// assert_eq!(batch.key(1), b"k2");
/// assert_eq!(batch.get(0), (&b"k1"[..], &b"row one"[..], 7, 1));
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct FlatBatch {
    buf: Bytes,
    len: usize,
}

/// The size of the count at the start of a batch.
const COUNT: usize = 4;

impl FlatBatch {
    /// Returns a batch with no changes.
    #[must_use]
    pub fn empty() -> Self {
        Self::from_bytes(Bytes::from_static(&[0, 0, 0, 0, 0, 0, 0, 0]))
            .expect("the empty batch is valid")
    }

    /// Reads a batch from its bytes, as [`FlatBatch::as_bytes`] gives them. The batch keeps
    /// `buf` and copies nothing.
    ///
    /// # Errors
    ///
    /// Returns an error if the bytes are not a valid batch: if the parts do not fit, or if an
    /// offset is out of order or out of the data.
    pub fn from_bytes(buf: Bytes) -> Result<Self, BatchError> {
        let head: [u8; COUNT] = buf
            .get(..COUNT)
            .ok_or(BatchError::Short)?
            .try_into()
            .expect("4 bytes");
        let len = usize::try_from(u32::from_le_bytes(head)).map_err(|_| BatchError::Short)?;
        let batch = Self { buf, len };
        let data = batch.data_start().ok_or(BatchError::Short)?;
        if data > batch.buf.len() {
            return Err(BatchError::Short);
        }
        let data_len = batch.buf.len() - data;
        let mut last = 0;
        for j in 0..=2 * len {
            let offset = batch.offset(j);
            if offset < last || offset > data_len {
                return Err(BatchError::Offset);
            }
            last = offset;
        }
        if last != data_len {
            return Err(BatchError::Offset);
        }
        Ok(batch)
    }

    /// Returns the bytes of the batch, in its wire form.
    #[must_use]
    pub fn as_bytes(&self) -> &Bytes {
        &self.buf
    }

    /// Returns the number of changes.
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns true if the batch has no changes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Returns the key of change `i`.
    ///
    /// # Panics
    ///
    /// Panics if `i` is out of range.
    #[inline]
    #[must_use]
    pub fn key(&self, i: usize) -> &[u8] {
        self.slice(2 * i)
    }

    /// Returns the row of change `i`.
    ///
    /// # Panics
    ///
    /// Panics if `i` is out of range.
    #[inline]
    #[must_use]
    pub fn row(&self, i: usize) -> &[u8] {
        self.slice(2 * i + 1)
    }

    /// Returns the time of change `i`.
    ///
    /// # Panics
    ///
    /// Panics if `i` is out of range.
    #[inline]
    #[must_use]
    pub fn time(&self, i: usize) -> Time {
        assert!(i < self.len, "change {i} is out of range");
        u64::from_le_bytes(self.word(COUNT + 8 * i))
    }

    /// Returns the diff of change `i`.
    ///
    /// # Panics
    ///
    /// Panics if `i` is out of range.
    #[inline]
    #[must_use]
    pub fn diff(&self, i: usize) -> i64 {
        assert!(i < self.len, "change {i} is out of range");
        i64::from_le_bytes(self.word(COUNT + 8 * self.len + 8 * i))
    }

    /// Returns the key, the row, the time, and the diff of change `i`.
    #[inline]
    #[must_use]
    pub fn get(&self, i: usize) -> (&[u8], &[u8], Time, i64) {
        (self.key(i), self.row(i), self.time(i), self.diff(i))
    }

    /// Returns an iterator over the changes, in order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&[u8], &[u8], Time, i64)> {
        (0..self.len).map(|i| self.get(i))
    }

    /// Returns the position of the offsets, or `None` if it overflows.
    fn offsets_start(&self) -> Option<usize> {
        self.len.checked_mul(16)?.checked_add(COUNT)
    }

    /// Returns the position of the data, or `None` if it overflows.
    fn data_start(&self) -> Option<usize> {
        let offsets = self.len.checked_mul(2)?.checked_add(1)?.checked_mul(4)?;
        self.offsets_start()?.checked_add(offsets)
    }

    fn word(&self, at: usize) -> [u8; 8] {
        self.buf[at..at + 8].try_into().expect("8 bytes")
    }

    /// Returns offset `j`, which `from_bytes` checked.
    fn offset(&self, j: usize) -> usize {
        let at = self.offsets_start().expect("a valid batch") + 4 * j;
        let bytes: [u8; 4] = self.buf[at..at + 4].try_into().expect("4 bytes");
        u32::from_le_bytes(bytes) as usize
    }

    /// Returns the data between offset `j` and offset `j + 1`.
    fn slice(&self, j: usize) -> &[u8] {
        assert!(j < 2 * self.len, "change {} is out of range", j / 2);
        let data = self.data_start().expect("a valid batch");
        &self.buf[data + self.offset(j)..data + self.offset(j + 1)]
    }
}

impl Default for FlatBatch {
    fn default() -> Self {
        Self::empty()
    }
}

impl fmt::Debug for FlatBatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlatBatch")
            .field("len", &self.len)
            .field("bytes", &self.buf.len())
            .finish()
    }
}

/// The error of [`FlatBatch::from_bytes`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum BatchError {
    /// The bytes are shorter than the parts of the batch.
    #[error("the batch is shorter than its parts")]
    Short,
    /// An offset is out of order, or out of the data.
    #[error("an offset of the batch is out of order or out of its data")]
    Offset,
}

/// Builds flat batches. It keeps its buffers, so a loop that builds many batches allocates
/// only for the batches themselves.
#[derive(Debug, Default)]
pub struct BatchBuilder {
    times: Vec<Time>,
    diffs: Vec<i64>,
    /// The offsets after the first, which is always 0.
    offsets: Vec<u32>,
    data: Vec<u8>,
}

impl BatchBuilder {
    /// Creates an empty builder.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a change.
    ///
    /// # Panics
    ///
    /// Panics if the data of the batch grows past 4 GiB.
    pub fn push(&mut self, key: &[u8], row: &[u8], time: Time, diff: i64) {
        self.times.push(time);
        self.diffs.push(diff);
        for part in [key, row] {
            self.data.extend_from_slice(part);
            let end = u32::try_from(self.data.len()).expect("a batch is smaller than 4 GiB");
            self.offsets.push(end);
        }
    }

    /// Returns the number of changes in the batch so far.
    #[must_use]
    pub fn len(&self) -> usize {
        self.times.len()
    }

    /// Returns true if the batch has no changes so far.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.times.is_empty()
    }

    /// Returns the size that the batch will have, in bytes.
    #[must_use]
    pub fn byte_len(&self) -> usize {
        COUNT + 16 * self.len() + 4 * (self.offsets.len() + 1) + self.data.len()
    }

    /// Returns the batch, and empties the builder. It allocates the buffer of the batch once,
    /// at its exact size.
    ///
    /// # Panics
    ///
    /// Panics if the batch has more than `u32::MAX` changes.
    pub fn finish(&mut self) -> FlatBatch {
        let len = self.len();
        let count = u32::try_from(len).expect("a batch has fewer than 2^32 changes");
        let mut buf = Vec::with_capacity(self.byte_len());
        buf.extend_from_slice(&count.to_le_bytes());
        for t in &self.times {
            buf.extend_from_slice(&t.to_le_bytes());
        }
        for d in &self.diffs {
            buf.extend_from_slice(&d.to_le_bytes());
        }
        buf.extend_from_slice(&0u32.to_le_bytes());
        for o in &self.offsets {
            buf.extend_from_slice(&o.to_le_bytes());
        }
        buf.extend_from_slice(&self.data);
        self.times.clear();
        self.diffs.clear();
        self.offsets.clear();
        self.data.clear();
        FlatBatch {
            buf: Bytes::from(buf),
            len,
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    type Change = (Vec<u8>, Vec<u8>, Time, i64);

    fn build(changes: &[Change]) -> FlatBatch {
        let mut b = BatchBuilder::new();
        for (k, r, t, d) in changes {
            b.push(k, r, *t, *d);
        }
        b.finish()
    }

    proptest! {
        #[test]
        fn a_batch_reads_back_its_changes(
            changes in proptest::collection::vec(
                (
                    proptest::collection::vec(any::<u8>(), 0..12),
                    proptest::collection::vec(any::<u8>(), 0..40),
                    any::<u64>(),
                    any::<i64>(),
                ),
                0..50,
            )
        ) {
            let batch = build(&changes);
            prop_assert_eq!(batch.len(), changes.len());
            for (i, (k, r, t, d)) in changes.iter().enumerate() {
                prop_assert_eq!(batch.get(i), (k.as_slice(), r.as_slice(), *t, *d));
            }
            let again = FlatBatch::from_bytes(batch.as_bytes().clone()).expect("valid");
            prop_assert_eq!(again, batch);
        }
    }

    #[test]
    fn a_builder_empties_after_finish() {
        let mut b = BatchBuilder::new();
        b.push(b"a", b"b", 1, 1);
        assert_eq!(b.byte_len(), b.finish().as_bytes().len());
        assert!(b.is_empty());
        let empty = b.finish();
        assert!(empty.is_empty());
        assert_eq!(empty, FlatBatch::empty());
        assert_eq!(empty.iter().count(), 0);
    }

    #[test]
    fn bad_bytes_are_errors() {
        let good = build(&[(b"k".to_vec(), b"row".to_vec(), 3, 1)]);
        let bytes = good.as_bytes();
        assert_eq!(
            FlatBatch::from_bytes(bytes.slice(..bytes.len() - 1)),
            Err(BatchError::Offset)
        );
        assert_eq!(
            FlatBatch::from_bytes(bytes.slice(..10)),
            Err(BatchError::Short)
        );
        assert_eq!(FlatBatch::from_bytes(Bytes::new()), Err(BatchError::Short));
        let mut huge = bytes.to_vec();
        huge[..4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(
            FlatBatch::from_bytes(Bytes::from(huge)),
            Err(BatchError::Short)
        );
        // The offsets are 0, 1, and 4. An offset past the data, and an offset before the one
        // before it, are errors.
        let offset = |j: usize, value: u32| {
            let mut b = bytes.to_vec();
            let at = 4 + 16 + 4 * j;
            b[at..at + 4].copy_from_slice(&value.to_le_bytes());
            FlatBatch::from_bytes(Bytes::from(b))
        };
        assert_eq!(offset(1, 9), Err(BatchError::Offset));
        assert_eq!(offset(2, 0), Err(BatchError::Offset));
        assert!(offset(1, 4).is_ok(), "an empty row is valid");
    }
}
