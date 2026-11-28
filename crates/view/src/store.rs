//! Stores: the current rows of each binding of a subscribed node.

use std::collections::BTreeMap;
use std::sync::Arc;

use diff_table_link::{FlatBatch, Time};
use diff_table_plan::BindingId;
use rustc_hash::FxHashMap;

use crate::arrow::Encoder;
use crate::client::{Keys, RowBytes, Rows};

/// The keys that an apply removes from one store, and the rows that it adds or replaces.
type Changes = (Vec<RowBytes>, Vec<(RowBytes, RowBytes)>);

/// The bytes at the start of each key of a node with parameters: the cluster binding ID.
const BINDING_BYTES: usize = 8;

/// The rows of one binding at the time of the hub. A node with no parameters has one store.
#[derive(Debug, Default)]
pub(crate) struct Store {
    rows: BTreeMap<RowBytes, RowBytes>,
    /// The first time that has the rows of the binding, from the coordinator.
    pub(crate) bound_at: Option<Time>,
    /// True when the store has all its rows, so viewports can show them.
    pub(crate) ready: bool,
    /// The changes of the last apply, until the hub sends them.
    pub(crate) diff: Option<(Keys, Rows)>,
}

impl Store {
    /// Returns all the rows.
    pub(crate) fn snapshot(&self, encoder: &Arc<Encoder>) -> Rows {
        Rows::new(
            self.rows
                .iter()
                .map(|(k, r)| (RowBytes::clone(k), RowBytes::clone(r)))
                .collect(),
            encoder,
        )
    }

    /// Returns the changes that take the rows of `self` to the rows of `to`.
    pub(crate) fn difference(&self, to: &Self, encoder: &Arc<Encoder>) -> (Keys, Rows) {
        let remove = self
            .rows
            .keys()
            .filter(|k| !to.rows.contains_key(*k))
            .cloned()
            .collect();
        let upsert = to
            .rows
            .iter()
            .filter(|(k, r)| self.rows.get(*k) != Some(*r))
            .map(|(k, r)| (RowBytes::clone(k), RowBytes::clone(r)))
            .collect();
        (Keys::new(remove), Rows::new(upsert, encoder))
    }
}

/// Applies the changes of `batches` with times in `from..to` to `stores`, and keeps the
/// changes of each store in its `diff`. Then it drops the batches with no later changes.
///
/// For a node with parameters (`bound`), each key starts with its cluster binding ID, and the
/// store of the binding has the rest of the key. The changes of a binding with no store go
/// away.
///
/// The changes of one key can come in any order, from many batches and times. So the apply
/// sorts them by key and row, and adds up the diffs of each row. The row of a key is then the
/// row with a count above zero, where the row in the store counts once.
pub(crate) fn apply(
    batches: &mut Vec<FlatBatch>,
    from: Time,
    to: Time,
    bound: bool,
    stores: &mut FxHashMap<BindingId, Store>,
    encoder: &Arc<Encoder>,
) {
    let mut picks: Vec<(usize, usize)> = Vec::new();
    for (b, batch) in batches.iter().enumerate() {
        picks.extend((0..batch.len()).filter_map(|i| {
            let t = batch.time(i);
            (from <= t && t < to).then_some((b, i))
        }));
    }
    let key = |&(b, i): &(usize, usize)| batches[b].key(i);
    let row = |&(b, i): &(usize, usize)| batches[b].row(i);
    picks.sort_unstable_by(|x, y| key(x).cmp(key(y)).then_with(|| row(x).cmp(row(y))));

    let mut changes: FxHashMap<BindingId, Changes> = FxHashMap::default();
    for group in picks.chunk_by(|x, y| key(x) == key(y)) {
        let Some((binding, at)) = split(key(&group[0]), bound) else {
            continue;
        };
        let Some(store) = stores.get_mut(&binding) else {
            continue;
        };
        let new = {
            let old = store.rows.get(at).map(|r| &r[..]);
            let mut new = None;
            let mut touched = false;
            for same in group.chunk_by(|x, y| row(x) == row(y)) {
                let r = row(&same[0]);
                let mut count: i64 = same.iter().map(|&(b, i)| batches[b].diff(i)).sum();
                if old == Some(r) {
                    touched = true;
                    count += 1;
                }
                if count > 0 && new.is_none() {
                    new = Some(r);
                }
            }
            if new == old || (new.is_none() && !touched) {
                continue;
            }
            new
        };
        let (remove, upsert) = changes.entry(binding).or_default();
        match new {
            None => {
                let (k, _) = store.rows.remove_entry(at).expect("the key has a row");
                remove.push(k);
            }
            Some(r) => {
                let k = store
                    .rows
                    .get_key_value(at)
                    .map_or_else(|| RowBytes::from(at), |(k, _)| RowBytes::clone(k));
                let r = RowBytes::from(r);
                store.rows.insert(RowBytes::clone(&k), RowBytes::clone(&r));
                upsert.push((k, r));
            }
        }
    }
    for (binding, (remove, upsert)) in changes {
        if let Some(store) = stores.get_mut(&binding) {
            store.diff = Some((Keys::new(remove), Rows::new(upsert, encoder)));
        }
    }
    batches.retain(|b| (0..b.len()).any(|i| b.time(i) >= to));
}

/// Returns the store of a key, and the key in that store. A node with no parameters has the
/// one store with the binding ID 0. A key of a bound node that is too short has no store.
fn split(key: &[u8], bound: bool) -> Option<(BindingId, &[u8])> {
    if !bound {
        return Some((BindingId::new(0), key));
    }
    let (id, rest) = key.split_first_chunk::<BINDING_BYTES>()?;
    // The view server's own ID is the low 32 bits. The session is in the high 32 bits.
    let local = u64::from_be_bytes(*id) & u64::from(u32::MAX);
    Some((BindingId::new(local), rest))
}

#[cfg(test)]
mod tests {
    use diff_table_link::BatchBuilder;

    use super::*;

    fn encoder() -> Arc<Encoder> {
        Arc::new(Encoder::new(
            diff_table_data::Schema::default(),
            Arc::default(),
        ))
    }

    fn batch(changes: &[(&[u8], &[u8], Time, i64)]) -> FlatBatch {
        let mut b = BatchBuilder::new();
        for &(k, r, t, d) in changes {
            b.push(k, r, t, d);
        }
        b.finish()
    }

    fn rows(store: &Store) -> Vec<(Vec<u8>, Vec<u8>)> {
        store
            .snapshot(&encoder())
            .iter()
            .map(|(k, r)| (k.to_vec(), r.to_vec()))
            .collect()
    }

    #[test]
    fn an_apply_takes_the_changes_before_its_time_in_any_order() {
        let mut stores = FxHashMap::default();
        stores.insert(BindingId::new(0), Store::default());
        // The versions of key `a` at times 1 and 2 come in the wrong order, in two batches.
        let mut batches = vec![
            batch(&[
                (b"a", b"v2", 2, 1),
                (b"a", b"v1", 2, -1),
                (b"b", b"x", 5, 1),
            ]),
            batch(&[(b"a", b"v1", 1, 1)]),
        ];
        apply(&mut batches, 0, 3, false, &mut stores, &encoder());
        let store = &stores[&BindingId::new(0)];
        assert_eq!(rows(store), [(b"a".to_vec(), b"v2".to_vec())]);
        let (remove, upsert) = store.diff.clone().expect("a diff");
        assert!(remove.is_empty());
        assert_eq!(upsert.len(), 1);
        // The batch with the change at time 5 stays for a later apply.
        assert_eq!(batches.len(), 1);

        // The hub clears each diff after it sends it.
        stores.get_mut(&BindingId::new(0)).expect("the store").diff = None;
        let mut batches = vec![batch(&[(b"a", b"v2", 3, -1), (b"a", b"v2", 4, 1)])];
        apply(&mut batches, 3, 5, false, &mut stores, &encoder());
        assert_eq!(
            stores[&BindingId::new(0)].diff,
            None,
            "a and its row did not change"
        );
        let mut batches = vec![batch(&[(b"a", b"v2", 5, -1)])];
        apply(&mut batches, 5, 6, false, &mut stores, &encoder());
        let store = &stores[&BindingId::new(0)];
        assert!(rows(store).is_empty());
        assert_eq!(store.diff.as_ref().map(|(r, _)| r.len()), Some(1));
    }

    #[test]
    fn a_bound_key_goes_to_the_store_of_its_binding() {
        let mut stores = FxHashMap::default();
        stores.insert(BindingId::new(5), Store::default());
        // Session 9, binding 5, and binding 6, which has no store.
        let key = |binding: u64, rest: &[u8]| {
            let mut k = (9u64 << 32 | binding).to_be_bytes().to_vec();
            k.extend_from_slice(rest);
            k
        };
        let (k5, k6) = (key(5, b"a"), key(6, b"a"));
        let mut batches = vec![batch(&[
            (&k5, b"r", 0, 1),
            (&k6, b"r", 0, 1),
            (b"short", b"r", 0, 1),
        ])];
        apply(&mut batches, 0, 1, true, &mut stores, &encoder());
        assert_eq!(
            rows(&stores[&BindingId::new(5)]),
            [(b"a".to_vec(), b"r".to_vec())]
        );
        assert!(batches.is_empty());
    }

    #[test]
    fn a_difference_removes_and_upserts() {
        let mut a = Store::default();
        let mut b = Store::default();
        for (store, changes) in [
            (&mut a, &[(&b"k1"[..], &b"x"[..]), (b"k2", b"y")][..]),
            (&mut b, &[(b"k2", b"z"), (b"k3", b"w")]),
        ] {
            let mut stores = FxHashMap::default();
            stores.insert(BindingId::new(0), std::mem::take(store));
            let changes: Vec<_> = changes.iter().map(|&(k, r)| (k, r, 0, 1)).collect();
            apply(
                &mut vec![batch(&changes)],
                0,
                1,
                false,
                &mut stores,
                &encoder(),
            );
            *store = stores.remove(&BindingId::new(0)).expect("the store");
        }
        let (remove, upsert) = a.difference(&b, &encoder());
        assert_eq!(remove.iter().collect::<Vec<_>>(), [b"k1"]);
        assert_eq!(
            upsert.iter().collect::<Vec<_>>(),
            [(&b"k2"[..], &b"z"[..]), (b"k3", b"w")]
        );
    }
}
