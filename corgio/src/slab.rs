//! 번호로 찾는 칸 배열. 두 길이 소켓 표(`Sock`)를, io_uring 길이 요청 표를 여기에 둔다.
//!
//! 번호에는 자리 번호와 세대를 싣는다. 값을 꺼내면 그 자리의 세대가 올라가므로, 이미 꺼낸 값의 번호가
//! 뒤늦게 와도(닫은 소켓의 번호) 세대가 맞지 않아 아무것도 찾지 못한다.

// 번호 = 세대(위 32비트) | 자리 번호(아래 32비트).
const _: () = assert!(usize::BITS == 64);

/// 칸 하나를 가리키는 번호.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Key(usize);

impl Key {
    fn new(slot: usize, generation: u32) -> Key {
        Key((generation as usize) << 32 | slot)
    }

    fn slot(self) -> usize {
        self.0 as u32 as usize
    }

    fn generation(self) -> u32 {
        (self.0 >> 32) as u32
    }

    /// 번호를 `corgio` 타이머의 `data`처럼 정수 하나만 실을 수 있는 곳에 실을 때 쓴다.
    pub(crate) fn as_usize(self) -> usize {
        self.0
    }

    /// [`as_usize`](Key::as_usize)로 실어 보낸 번호를 되살린다.
    pub(crate) fn from_usize(value: usize) -> Key {
        Key(value)
    }
}

struct Slot<T> {
    generation: u32,
    value: Option<T>,
}

pub(crate) struct Slab<T> {
    slots: Vec<Slot<T>>,
    // 비어 있는 자리 번호.
    free: Vec<usize>,
}

impl<T> Slab<T> {
    pub(crate) fn new() -> Slab<T> {
        Slab {
            slots: Vec::new(),
            free: Vec::new(),
        }
    }

    /// 빈 자리에 값을 넣고 그 번호를 돌려준다.
    pub(crate) fn insert(&mut self, value: T) -> Key {
        let slot = self.free.pop().unwrap_or_else(|| {
            assert!(
                self.slots.len() < u32::MAX as usize,
                "too many live entries"
            );
            self.slots.push(Slot {
                generation: 0,
                value: None,
            });
            self.slots.len() - 1
        });
        self.slots[slot].value = Some(value);
        Key::new(slot, self.slots[slot].generation)
    }

    /// 번호가 가리키는 값. 죽은 번호면 `None`이다.
    pub(crate) fn get(&self, key: Key) -> Option<&T> {
        let slot = self.slots.get(key.slot())?;
        if slot.generation != key.generation() {
            return None;
        }
        slot.value.as_ref()
    }

    /// 번호가 가리키는 값. 죽은 번호면 `None`이다.
    pub(crate) fn get_mut(&mut self, key: Key) -> Option<&mut T> {
        let slot = self.slots.get_mut(key.slot())?;
        if slot.generation != key.generation() {
            return None;
        }
        slot.value.as_mut()
    }

    /// 값을 꺼내고 세대를 올려 이 번호가 다시는 맞지 않게 한다. 죽은 번호면 `None`이다.
    pub(crate) fn remove(&mut self, key: Key) -> Option<T> {
        let slot = self.slots.get_mut(key.slot())?;
        if slot.generation != key.generation() {
            return None;
        }
        let value = slot.value.take()?;
        slot.generation = slot.generation.wrapping_add(1);
        self.free.push(key.slot());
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
}
