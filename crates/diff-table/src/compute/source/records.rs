//! Records: the upserts of a source, with their keys in one buffer.

use crate::compute::trace::Row;

/// Records for an upsert source, in order. Each record is a key and its new row, or a key
/// with no row, which deletes the key.
///
/// The keys are in one buffer. Each row is already a [`Row`], the form that the arrangement
/// keeps. So a record has one allocation, and it moves between threads and into the
/// arrangement with no copy.
///
/// # Example
///
/// ```
/// use diff_table::compute::source::Records;
///
/// let mut records = Records::new();
/// records.push(b"k1", Some(b"row 1"));
/// records.push(b"k2", None);
/// let keys: Vec<&[u8]> = records.iter().map(|(key, _)| key).collect();
/// assert_eq!(keys, [&b"k1"[..], &b"k2"[..]]);
/// ```
#[derive(Debug, Clone, Default)]
pub struct Records {
    keys: Vec<u8>,
    /// For each record: where its key ends, and its row. The key starts where the key of the
    /// record before it ends.
    entries: Vec<(usize, Option<Row>)>,
}

impl Records {
    /// Creates an empty list of records.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a record: a new row for `key`, or `None` to delete the key. It copies the bytes,
    /// so the caller can reuse its buffers.
    pub fn push(&mut self, key: &[u8], row: Option<&[u8]>) {
        self.push_row(key, row.map(Row::from));
    }

    /// Adds a record whose row is already a [`Row`].
    pub fn push_row(&mut self, key: &[u8], row: Option<Row>) {
        self.keys.extend_from_slice(key);
        self.entries.push((self.keys.len(), row));
    }

    /// Moves all the records of `other` to the end of this list, and leaves `other` empty.
    pub fn append(&mut self, other: &mut Records) {
        if self.is_empty() {
            // Take the buffers of `other`, and give it the empty buffers of this list.
            std::mem::swap(self, other);
            return;
        }
        let base = self.keys.len();
        self.keys.extend_from_slice(&other.keys);
        self.entries
            .extend(other.entries.drain(..).map(|(end, row)| (base + end, row)));
        other.keys.clear();
    }

    /// Returns the number of records.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns true if there are no records.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Removes all the records, and keeps the memory.
    pub fn clear(&mut self) {
        self.keys.clear();
        self.entries.clear();
    }

    /// Returns the key of record `i`.
    ///
    /// # Panics
    ///
    /// Panics if `i` is not less than [`len`](Self::len).
    #[inline]
    #[must_use]
    pub fn key(&self, i: usize) -> &[u8] {
        let start = if i == 0 { 0 } else { self.entries[i - 1].0 };
        &self.keys[start..self.entries[i].0]
    }

    /// Returns the row of record `i`, or `None` for a delete.
    ///
    /// # Panics
    ///
    /// Panics if `i` is not less than [`len`](Self::len).
    #[inline]
    #[must_use]
    pub fn row(&self, i: usize) -> Option<&Row> {
        self.entries[i].1.as_ref()
    }

    /// Removes the row of record `i` and returns it, with no clone.
    pub(crate) fn take_row(&mut self, i: usize) -> Option<Row> {
        self.entries[i].1.take()
    }

    /// Returns an iterator over the records: each key and its row.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&[u8], Option<&Row>)> {
        (0..self.len()).map(|i| (self.key(i), self.row(i)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn collect(r: &Records) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        r.iter()
            .map(|(k, row)| (k.to_vec(), row.map(|r| r.to_vec())))
            .collect()
    }

    #[test]
    fn append_moves_records_and_keeps_their_order() {
        let mut a = Records::new();
        let mut b = Records::new();
        b.push(b"k1", Some(b"r1"));
        a.append(&mut b);
        assert!(b.is_empty());
        b.push(b"k22", None);
        b.push(b"", Some(b""));
        a.append(&mut b);
        assert!(b.is_empty());
        assert_eq!(
            collect(&a),
            [
                (b"k1".to_vec(), Some(b"r1".to_vec())),
                (b"k22".to_vec(), None),
                (Vec::new(), Some(Vec::new())),
            ]
        );
    }
}
