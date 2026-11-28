//! The dictionaries of a compiled plan, with a local cache for each worker.

use std::sync::Arc;

use diff_table_data::{Dictionaries, Dictionary, DictionaryId};
use rustc_hash::FxHashMap;

/// The position of a dictionary in the dictionaries of one plan.
pub(crate) type DictSlot = u16;

/// The dictionaries that a plan reads and writes, each in a slot. The compiler fills it, and
/// each row program makes its own [`DictCache`] from it.
#[derive(Debug, Clone, Default)]
pub(crate) struct PlanDicts {
    dicts: Vec<Arc<Dictionary>>,
}

impl PlanDicts {
    /// Returns the slot of the dictionary `id`, and adds the dictionary from `all` if the plan
    /// does not use it yet. Returns `None` if the process does not have the dictionary.
    ///
    /// # Panics
    ///
    /// Panics if a plan uses more than 65,536 dictionaries.
    pub(crate) fn slot(&mut self, id: DictionaryId, all: &Dictionaries) -> Option<DictSlot> {
        let at = match self.dicts.iter().position(|d| d.id() == id) {
            Some(at) => at,
            None => {
                self.dicts.push(all.get(id)?);
                self.dicts.len() - 1
            }
        };
        Some(DictSlot::try_from(at).expect("a plan uses fewer than 65,536 dictionaries"))
    }

    /// Returns the dictionary in `slot`.
    pub(crate) fn get(&self, slot: DictSlot) -> &Arc<Dictionary> {
        &self.dicts[usize::from(slot)]
    }

    /// Makes an empty cache for one row program.
    pub(crate) fn cache(&self) -> DictCache {
        DictCache {
            dicts: self.dicts.clone(),
            texts: vec![Vec::new(); self.dicts.len()],
            ids: vec![FxHashMap::default(); self.dicts.len()],
        }
    }
}

/// A cache of the dictionaries of one row program on one worker.
///
/// A dictionary is shared by all the workers of a process, so each call to it takes a lock.
/// The cache keeps the texts and IDs that the program has seen, so a row takes no lock and
/// clones no `Arc`. Only a string or an ID that is new to this program goes to the shared
/// dictionary. The IDs of a dictionary are dense, so the texts are in a vector by ID.
#[derive(Debug, Clone)]
pub(crate) struct DictCache {
    dicts: Vec<Arc<Dictionary>>,
    texts: Vec<Vec<Option<Arc<[u8]>>>>,
    ids: Vec<FxHashMap<Arc<[u8]>, u32>>,
}

impl DictCache {
    /// Makes sure that the cache has the text of `id` in the dictionary of `slot`, if the
    /// dictionary knows it. Then [`peek`](Self::peek) returns it.
    ///
    /// # Panics
    ///
    /// Panics if the dictionary authority does not answer. The panic fails the view.
    pub(crate) fn fill(&mut self, slot: DictSlot, id: u32) {
        let s = usize::from(slot);
        let i = id as usize;
        if self.texts[s].get(i).is_some_and(Option::is_some) {
            return;
        }
        let text = self.dicts[s]
            .text(id)
            .expect("the dictionary authority answers");
        if let Some(text) = text {
            if self.texts[s].len() <= i {
                self.texts[s].resize(i + 1, None);
            }
            self.ids[s].insert(Arc::clone(&text), id);
            self.texts[s][i] = Some(text);
        }
    }

    /// Returns the text of `id` in the dictionary of `slot`, if the cache has it.
    pub(crate) fn peek(&self, slot: DictSlot, id: u32) -> Option<&[u8]> {
        self.texts[usize::from(slot)]
            .get(id as usize)
            .and_then(|t| t.as_deref())
    }

    /// Returns the text of `id` in the dictionary of `slot`, from the cache or from the
    /// dictionary.
    pub(crate) fn text(&mut self, slot: DictSlot, id: u32) -> Option<&[u8]> {
        self.fill(slot, id);
        self.peek(slot, id)
    }

    /// Returns the text of `id` in the dictionary of `slot` as a shared string. It clones an
    /// `Arc`, so it is for the rare case of a text that moves to another dictionary.
    pub(crate) fn text_shared(&mut self, slot: DictSlot, id: u32) -> Option<Arc<[u8]>> {
        self.fill(slot, id);
        self.texts[usize::from(slot)]
            .get(id as usize)
            .cloned()
            .flatten()
    }

    /// Returns the ID of `text` in the dictionary of `slot`, from the cache or from the
    /// dictionary, which gives a new ID to a new string.
    ///
    /// # Panics
    ///
    /// Panics if the dictionary is full or its authority does not answer. The panic fails the
    /// view.
    pub(crate) fn intern(&mut self, slot: DictSlot, text: &[u8]) -> u32 {
        let s = usize::from(slot);
        if let Some(id) = self.ids[s].get(text) {
            return *id;
        }
        let id = self.dicts[s]
            .intern(text)
            .expect("the dictionary has room and its authority answers");
        let text: Arc<[u8]> = Arc::from(text);
        let i = id as usize;
        if self.texts[s].len() <= i {
            self.texts[s].resize(i + 1, None);
        }
        self.texts[s][i] = Some(Arc::clone(&text));
        self.ids[s].insert(text, id);
        id
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cache_reads_through_to_the_shared_dictionary_once() {
        let all = Dictionaries::new();
        let mut plan = PlanDicts::default();
        assert_eq!(plan.slot(DictionaryId::new(7), &all), None);
        let shared = all.get_or_insert_with(DictionaryId::new(7), || {
            Dictionary::new(DictionaryId::new(7))
        });
        let slot = plan.slot(DictionaryId::new(7), &all).expect("added");
        assert_eq!(plan.slot(DictionaryId::new(7), &all), Some(slot));
        let east = shared.intern(b"east").expect("local");

        let mut cache = plan.cache();
        assert_eq!(cache.peek(slot, east), None);
        assert_eq!(cache.text(slot, east), Some(&b"east"[..]));
        assert_eq!(cache.intern(slot, b"east"), east);
        let west = cache.intern(slot, b"west");
        assert_eq!(shared.known(west).as_deref(), Some(&b"west"[..]));
        assert_eq!(cache.text(slot, 99), None);
    }
}
