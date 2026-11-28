//! Dictionaries for strings with few distinct values.
//!
//! A row stores the ID of such a string, not its text. Every process of a cluster must give the
//! same ID to the same string, so one place gives the IDs: the **dictionary authority**. A
//! dictionary in another process asks the authority for each string or ID that it has not seen,
//! and it keeps each answer. So it asks once for each string.

use std::error::Error;
use std::fmt;
use std::sync::{Arc, PoisonError, RwLock};

use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};

/// The name of a dictionary in a cluster. The dictionary authority gives these IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DictionaryId(u32);

impl DictionaryId {
    /// Creates the ID with the number `n`.
    #[must_use]
    pub const fn new(n: u32) -> Self {
        Self(n)
    }

    /// Returns the number of the ID.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for DictionaryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The source of string IDs for the dictionaries that do not give IDs themselves.
///
/// A dictionary calls it from worker threads, and waits for the answer.
pub trait DictionaryAuthority: Send + Sync + fmt::Debug {
    /// Returns the ID of `text` in the dictionary `dictionary`. It gives a new ID to a string
    /// that it has not seen.
    ///
    /// # Errors
    ///
    /// Returns an error if the dictionary is full, or if the authority cannot answer.
    fn intern(&self, dictionary: DictionaryId, text: &[u8]) -> Result<u32, DictionaryError>;

    /// Returns the text of the ID `id` in the dictionary `dictionary`, if the ID exists.
    ///
    /// # Errors
    ///
    /// Returns an error if the authority cannot answer.
    fn text(&self, dictionary: DictionaryId, id: u32)
    -> Result<Option<Arc<[u8]>>, DictionaryError>;
}

/// The error of a dictionary.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DictionaryError {
    /// The dictionary has no free IDs.
    #[error("dictionary {0} has no free IDs")]
    Full(DictionaryId),
    /// The dictionary authority did not answer.
    #[error("the dictionary authority did not answer")]
    Authority(#[source] Box<dyn Error + Send + Sync>),
}

/// The strings of one dictionary and their IDs.
///
/// All the workers of a process share a dictionary, so its methods take `&self`.
pub struct Dictionary {
    id: DictionaryId,
    inner: RwLock<Inner>,
    /// Gives the IDs. Without it, this dictionary gives them.
    authority: Option<Arc<dyn DictionaryAuthority>>,
}

#[derive(Debug, Default)]
struct Inner {
    ids: FxHashMap<Arc<[u8]>, u32>,
    /// The text of each ID. A dictionary with an authority knows only some IDs.
    texts: Vec<Option<Arc<[u8]>>>,
}

impl Inner {
    fn insert(&mut self, id: u32, text: Arc<[u8]>) {
        let at = id as usize;
        if self.texts.len() <= at {
            self.texts.resize(at + 1, None);
        }
        self.texts[at] = Some(Arc::clone(&text));
        self.ids.insert(text, id);
    }
}

impl Dictionary {
    /// Creates an empty dictionary that gives its own IDs. The dictionary authority uses these.
    #[must_use]
    pub fn new(id: DictionaryId) -> Self {
        Self {
            id,
            inner: RwLock::default(),
            authority: None,
        }
    }

    /// Creates an empty dictionary that gets its IDs from `authority`.
    #[must_use]
    pub fn with_authority(id: DictionaryId, authority: Arc<dyn DictionaryAuthority>) -> Self {
        Self {
            id,
            inner: RwLock::default(),
            authority: Some(authority),
        }
    }

    /// Returns the ID of the dictionary.
    #[must_use]
    pub fn id(&self) -> DictionaryId {
        self.id
    }

    /// Returns the ID of `text`. It gives a new ID to a string that it has not seen, or it asks
    /// its authority for the ID.
    ///
    /// # Errors
    ///
    /// Returns an error if the dictionary is full, or if the authority does not answer.
    pub fn intern(&self, text: &[u8]) -> Result<u32, DictionaryError> {
        if let Some(id) = self.read().ids.get(text) {
            return Ok(*id);
        }
        if let Some(authority) = &self.authority {
            // Ask without the lock. Two threads can ask for the same string, and the authority
            // gives both the same ID.
            let id = authority.intern(self.id, text)?;
            self.write().insert(id, text.into());
            return Ok(id);
        }
        let mut inner = self.write();
        if let Some(id) = inner.ids.get(text) {
            return Ok(*id);
        }
        let id = u32::try_from(inner.texts.len()).map_err(|_| DictionaryError::Full(self.id))?;
        inner.insert(id, text.into());
        Ok(id)
    }

    /// Returns the text of `id`, if the dictionary or its authority knows it.
    ///
    /// # Errors
    ///
    /// Returns an error if the authority does not answer.
    pub fn text(&self, id: u32) -> Result<Option<Arc<[u8]>>, DictionaryError> {
        if let Some(text) = self.known(id) {
            return Ok(Some(text));
        }
        let Some(authority) = &self.authority else {
            return Ok(None);
        };
        let text = authority.text(self.id, id)?;
        if let Some(text) = &text {
            self.write().insert(id, Arc::clone(text));
        }
        Ok(text)
    }

    /// Returns the text of `id` if this dictionary knows it, without a request to the
    /// authority.
    #[must_use]
    pub fn known(&self, id: u32) -> Option<Arc<[u8]>> {
        self.read().texts.get(id as usize).cloned().flatten()
    }

    /// Records that `id` is the ID of `text`, for example when the pair arrives with rows from
    /// another process.
    pub fn learn(&self, id: u32, text: Arc<[u8]>) {
        self.write().insert(id, text);
    }

    /// Learns the text of each ID in `entries`, as [`Dictionary::learn`] does, with one lock
    /// for all of them.
    pub fn learn_all(&self, entries: impl IntoIterator<Item = (u32, Arc<[u8]>)>) {
        let mut texts = self.write();
        for (id, text) in entries {
            texts.insert(id, text);
        }
    }

    /// Returns the number of IDs. Every ID that the dictionary knows is below it. A dictionary
    /// that gives its own IDs knows every ID below it.
    #[must_use]
    pub fn len(&self) -> usize {
        self.read().texts.len()
    }

    /// Returns true if the dictionary knows no strings.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    // A thread that panics while it holds the lock cannot leave `Inner` half changed, because
    // `insert` changes it only after it allocates. So a poisoned lock is safe to use.
    fn read(&self) -> std::sync::RwLockReadGuard<'_, Inner> {
        self.inner.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, Inner> {
        self.inner.write().unwrap_or_else(PoisonError::into_inner)
    }
}

impl fmt::Debug for Dictionary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Dictionary")
            .field("id", &self.id)
            .field("len", &self.len())
            .field("authority", &self.authority)
            .finish()
    }
}

/// The dictionaries of a process, by ID. All the workers of a process share them.
#[derive(Debug, Default)]
pub struct Dictionaries {
    map: RwLock<FxHashMap<DictionaryId, Arc<Dictionary>>>,
}

impl Dictionaries {
    /// Creates an empty set of dictionaries.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the dictionary with the ID `id`, if the set has it.
    #[must_use]
    pub fn get(&self, id: DictionaryId) -> Option<Arc<Dictionary>> {
        self.map
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&id)
            .cloned()
    }

    /// Returns the dictionary with the ID `id`. If the set does not have it, it adds the
    /// dictionary that `make` creates.
    pub fn get_or_insert_with(
        &self,
        id: DictionaryId,
        make: impl FnOnce() -> Dictionary,
    ) -> Arc<Dictionary> {
        if let Some(d) = self.get(id) {
            return d;
        }
        let mut map = self.map.write().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(map.entry(id).or_insert_with(|| Arc::new(make())))
    }

    /// Returns the number of dictionaries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.map
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Returns true if the set has no dictionaries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::{Dictionaries, Dictionary, DictionaryAuthority, DictionaryError, DictionaryId};

    /// An authority in the same process: the dictionaries that give the IDs.
    #[derive(Debug)]
    struct Local {
        dictionaries: Dictionaries,
        asked: AtomicUsize,
    }

    impl Local {
        fn dictionary(&self, id: DictionaryId) -> Arc<Dictionary> {
            self.dictionaries
                .get_or_insert_with(id, || Dictionary::new(id))
        }
    }

    impl DictionaryAuthority for Local {
        fn intern(&self, dictionary: DictionaryId, text: &[u8]) -> Result<u32, DictionaryError> {
            self.asked.fetch_add(1, Ordering::Relaxed);
            self.dictionary(dictionary).intern(text)
        }

        fn text(
            &self,
            dictionary: DictionaryId,
            id: u32,
        ) -> Result<Option<Arc<[u8]>>, DictionaryError> {
            self.asked.fetch_add(1, Ordering::Relaxed);
            self.dictionary(dictionary).text(id)
        }
    }

    /// An authority that never answers.
    #[derive(Debug)]
    struct Down;

    impl DictionaryAuthority for Down {
        fn intern(&self, _: DictionaryId, _: &[u8]) -> Result<u32, DictionaryError> {
            Err(DictionaryError::Authority("connection refused".into()))
        }

        fn text(&self, _: DictionaryId, _: u32) -> Result<Option<Arc<[u8]>>, DictionaryError> {
            Err(DictionaryError::Authority("connection refused".into()))
        }
    }

    #[test]
    fn processes_with_an_authority_give_a_string_the_same_id() {
        let (d0, d1) = (DictionaryId::new(0), DictionaryId::new(1));
        let authority = Arc::new(Local {
            dictionaries: Dictionaries::new(),
            asked: AtomicUsize::new(0),
        });
        let main = authority.dictionary(d1);
        let a = Dictionary::with_authority(d1, authority.clone());
        let b = Dictionary::with_authority(d1, authority.clone());

        // Each process sees the strings in another order.
        assert_eq!(main.intern(b"x").unwrap(), 0);
        assert_eq!(b.intern(b"z").unwrap(), 1);
        assert_eq!(a.intern(b"y").unwrap(), 2);
        assert_eq!(a.intern(b"z").unwrap(), 1);
        assert_eq!(b.intern(b"y").unwrap(), 2);
        let other = Dictionary::with_authority(d0, authority.clone());
        assert_eq!(
            other.intern(b"y").unwrap(),
            0,
            "each dictionary has its own IDs"
        );

        // An ID from another process: the text comes from the authority, once.
        assert_eq!(a.text(0).unwrap().as_deref(), Some(&b"x"[..]));
        let asked = authority.asked.load(Ordering::Relaxed);
        assert_eq!(a.text(0).unwrap().as_deref(), Some(&b"x"[..]));
        assert_eq!(a.intern(b"x").unwrap(), 0);
        assert_eq!(authority.asked.load(Ordering::Relaxed), asked);
        assert_eq!(a.text(7).unwrap(), None);

        // The authority knows every ID. A process knows only the ones that it used.
        assert_eq!(main.len(), 3);
        assert_eq!(a.len(), 3);
    }

    #[test]
    fn a_dictionary_learns_pairs_from_other_processes() {
        let d = Dictionary::with_authority(DictionaryId::new(3), Arc::new(Down));
        assert_eq!(d.known(5), None);
        d.learn(5, Arc::from(&b"east"[..]));
        assert_eq!(d.known(5).as_deref(), Some(&b"east"[..]));
        // A learned string needs no request, so the authority that is down does not matter.
        assert_eq!(d.intern(b"east").unwrap(), 5);
        assert_eq!(d.text(5).unwrap().as_deref(), Some(&b"east"[..]));
    }

    #[test]
    fn an_authority_that_is_down_gives_an_error() {
        let d = Dictionary::with_authority(DictionaryId::new(0), Arc::new(Down));
        assert!(matches!(d.intern(b"x"), Err(DictionaryError::Authority(_))));
        assert!(matches!(d.text(0), Err(DictionaryError::Authority(_))));
        assert!(d.is_empty());
    }

    #[test]
    fn a_set_of_dictionaries_adds_each_dictionary_once() {
        let set = Dictionaries::new();
        let id = DictionaryId::new(2);
        let first = set.get_or_insert_with(id, || Dictionary::new(id));
        first.intern(b"a").unwrap();
        let again = set.get_or_insert_with(id, || unreachable!("the set has it"));
        assert!(Arc::ptr_eq(&first, &again));
        assert_eq!(set.len(), 1);
        assert!(set.get(DictionaryId::new(9)).is_none());
    }
}
