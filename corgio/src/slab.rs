//! An array of slots looked up by number. The socket table (`Sock`) is kept here.
//!
//! A number carries a slot number and a generation. Taking a value out raises that slot's generation, so when
//! the number of a value already taken out arrives late (the number of a closed socket), the generation does
//! not match and nothing is found. A slot whose generation is at its maximum is not used again. Generations
//! start at 1, so no number is 0 (`Sock` keeps 0 free for `Option<Sock>`).

// number = generation (upper 32 bits) | slot number (lower 32 bits).
const _: () = assert!(usize::BITS == 64);

/// A number that points to one slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Key(usize);

impl Key {
    fn new(slot: usize, generation: u32) -> Key {
        Key((generation as usize) << 32 | slot)
    }

    pub(crate) fn slot(self) -> usize {
        self.0 as u32 as usize
    }

    fn generation(self) -> u32 {
        (self.0 >> 32) as u32
    }

    /// Used to carry the number where only one integer fits, such as the `data` of a `corgio` timer.
    pub(crate) fn as_usize(self) -> usize {
        self.0
    }

    /// Restores a number carried with [`as_usize`](Key::as_usize).
    pub(crate) fn from_usize(value: usize) -> Key {
        Key(value)
    }
}

struct Slot<T> {
    generation: u32,
    value: Option<T>,
}

/// Slots looked up by [`Key`]. One slot is given up after 2^32 - 1 uses: when its generation would wrap, the
/// slot stays empty for good, so an old number never matches a live value.
pub(crate) struct Slab<T> {
    slots: Vec<Slot<T>>,
    // Numbers of empty slots.
    free: Vec<usize>,
}

impl<T> Slab<T> {
    pub(crate) fn new() -> Slab<T> {
        Slab {
            slots: Vec::new(),
            free: Vec::new(),
        }
    }

    /// Puts a value into an empty slot and returns its number.
    pub(crate) fn insert(&mut self, value: T) -> Key {
        let slot = self.free.pop().unwrap_or_else(|| {
            assert!(
                self.slots.len() < u32::MAX as usize,
                "too many live entries"
            );
            self.slots.push(Slot {
                generation: 1,
                value: None,
            });
            self.slots.len() - 1
        });
        self.slots[slot].value = Some(value);
        Key::new(slot, self.slots[slot].generation)
    }

    /// The value the number points to. `None` for a dead number.
    pub(crate) fn get(&self, key: Key) -> Option<&T> {
        let slot = self.slots.get(key.slot())?;
        if slot.generation != key.generation() {
            return None;
        }
        slot.value.as_ref()
    }

    /// The value the number points to. `None` for a dead number.
    pub(crate) fn get_mut(&mut self, key: Key) -> Option<&mut T> {
        let slot = self.slots.get_mut(key.slot())?;
        if slot.generation != key.generation() {
            return None;
        }
        slot.value.as_mut()
    }

    /// Takes the value out and raises the generation so this number never matches again. If the generation is
    /// at its maximum, the slot is not put back on the free list, so it stays empty and this number matches
    /// nothing. `None` for a dead number.
    pub(crate) fn remove(&mut self, key: Key) -> Option<T> {
        let slot = self.slots.get_mut(key.slot())?;
        if slot.generation != key.generation() {
            return None;
        }
        let value = slot.value.take()?;
        if let Some(generation) = slot.generation.checked_add(1) {
            slot.generation = generation;
            self.free.push(key.slot());
        }
        Some(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn removed_key_never_matches_the_reused_slot() {
        let mut slab = Slab::new();
        let old = slab.insert('a');
        assert_eq!(slab.remove(old), Some('a'));
        let new = slab.insert('b');

        assert_eq!(new.slot(), old.slot());
        assert_ne!(new, old);
        assert_eq!(slab.get_mut(old), None);
        assert_eq!(slab.remove(old), None);
        assert_eq!(slab.get_mut(new), Some(&mut 'b'));
        assert_eq!(Key::from_usize(new.as_usize()), new);
    }

    #[test]
    fn slot_at_the_last_generation_is_retired() {
        let mut slab = Slab::new();
        let first = slab.insert('a');
        slab.slots[first.slot()].generation = u32::MAX;
        let old = Key::new(first.slot(), u32::MAX);
        assert_eq!(slab.remove(old), Some('a'));
        let new = slab.insert('b');

        assert_ne!(new.slot(), old.slot());
        assert_eq!(slab.get(old), None);
        assert_eq!(slab.get_mut(old), None);
        assert_eq!(slab.remove(old), None);
        assert_eq!(slab.get(new), Some(&'b'));
    }
}
