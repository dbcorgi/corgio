//! 스레드 하나에 등록된 소스의 표와, 차례를 청한 번호의 큐.
//!
//! mio 토큰에는 포인터가 아니라 자리 번호와 세대만 싣는다. 등록을 풀면 그 자리의 세대가 올라가므로,
//! 이미 풀린 등록의 번호가 뒤늦게 와도(같은 묶음에 들어 있던 이벤트, 큐에 남은 차례) 세대가 맞지 않아
//! 아무것도 찾지 못한다.

use mio::Token;
use std::collections::{HashSet, VecDeque};
use std::os::fd::RawFd;

// 번호 = 세대(위 32비트) | 자리 번호(아래 32비트).
const _: () = assert!(usize::BITS == 64);

/// 등록된 소스를 가리키는 번호.
///
/// [`Context::register`](crate::Context::register)가 돌려주고, 그 소스의 소식
/// ([`Handler::ready`](crate::Handler::ready), [`Handler::turn`](crate::Handler::turn))에 실려 온다.
/// 번호는 그것을 만든 스레드에서만 뜻이 있다.
///
/// 등록을 풀면 번호는 죽는다. 같은 자리가 다시 쓰여도 새 번호는 세대가 달라 옛 번호와 같지 않으므로,
/// 죽은 번호를 들고 있다가 써도 새 등록을 건드리지 못한다.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Id(usize);

impl Id {
    fn new(slot: usize, generation: u32) -> Id {
        Id((generation as usize) << 32 | slot)
    }

    /// 자리 번호. 그 스레드의 살아 있는 번호끼리는 겹치지 않는 작은 수다. 등록을 푼 뒤에 그 자리가
    /// 언제, 어느 등록에 다시 쓰이는지는 정해져 있지 않다.
    ///
    /// 핸들러가 연결 상태를 `Vec`에 두고 이 값으로 바로 찾을 때 쓴다. 죽은 번호의 소식은 핸들러에
    /// 오지 않으므로, 소식에 실려 온 번호의 자리는 늘 그 번호의 것이다.
    pub fn slot(self) -> usize {
        self.0 as u32 as usize
    }

    fn generation(self) -> u32 {
        (self.0 >> 32) as u32
    }

    pub(crate) fn token(self) -> Token {
        Token(self.0)
    }

    pub(crate) fn from_token(token: Token) -> Id {
        Id(token.0)
    }
}

/// 자리에 등록된 것의 종류.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// 핸들러가 등록한 소스. 소스는 핸들러가 갖고 있다.
    Source,
    /// 런타임의 듣기 소켓. 담긴 값은 그 스레드의 듣기 소켓 목록에서의 위치다.
    Listener(usize),
}

struct Entry {
    kind: Kind,
    // 등록된 소스의 fd. 번호와 소스가 짝이 맞는지 보는 데 쓴다.
    fd: RawFd,
    // 차례 큐에 들어 있는가. 같은 번호가 큐에 두 번 들어가지 않게 한다.
    turn_queued: bool,
}

struct Slot {
    generation: u32,
    entry: Option<Entry>,
}

#[derive(Default)]
pub(crate) struct Sources {
    slots: Vec<Slot>,
    // 비어 있는 자리 번호.
    free: Vec<usize>,
    // 등록돼 있는 fd. 같은 소스가 두 번 등록되는 것을 막는다.
    fds: HashSet<RawFd>,
    // 차례를 청한 번호. 청한 뒤에 등록이 풀린 번호도 남아 있을 수 있고, 꺼낼 때 걸러진다.
    turns: VecDeque<Id>,
}

impl Sources {
    /// 빈 자리를 하나 채우고 그 번호를 돌려준다. 이 fd가 이미 등록돼 있으면 아무것도 하지 않고
    /// `None`을 돌려준다.
    pub(crate) fn insert(&mut self, kind: Kind, fd: RawFd) -> Option<Id> {
        if !self.fds.insert(fd) {
            return None;
        }
        let slot = self.free.pop().unwrap_or_else(|| {
            // 자리 번호 u32::MAX는 깨우기 토큰(usize::MAX)의 자리라서 쓰지 않는다.
            assert!(
                self.slots.len() < u32::MAX as usize,
                "too many registered sources"
            );
            self.slots.push(Slot {
                generation: 0,
                entry: None,
            });
            self.slots.len() - 1
        });
        self.slots[slot].entry = Some(Entry {
            kind,
            fd,
            turn_queued: false,
        });
        Some(Id::new(slot, self.slots[slot].generation))
    }

    fn entry(&self, id: Id) -> Option<&Entry> {
        let slot = self.slots.get(id.slot())?;
        if slot.generation != id.generation() {
            return None;
        }
        slot.entry.as_ref()
    }

    fn entry_mut(&mut self, id: Id) -> Option<&mut Entry> {
        let slot = self.slots.get_mut(id.slot())?;
        if slot.generation != id.generation() {
            return None;
        }
        slot.entry.as_mut()
    }

    /// 번호가 가리키는 등록의 종류. 죽은 번호면 `None`이다.
    pub(crate) fn get(&self, id: Id) -> Option<Kind> {
        self.entry(id).map(|entry| entry.kind)
    }

    /// 번호로 등록된 소스의 fd. 죽은 번호면 `None`이다.
    pub(crate) fn fd(&self, id: Id) -> Option<RawFd> {
        self.entry(id).map(|entry| entry.fd)
    }

    /// 자리를 비우고 세대를 올려 이 번호가 다시는 맞지 않게 한다. 죽은 번호면 `false`를 돌려준다.
    pub(crate) fn remove(&mut self, id: Id) -> bool {
        let Some(slot) = self.slots.get_mut(id.slot()) else {
            return false;
        };
        if slot.generation != id.generation() {
            return false;
        }
        let Some(entry) = slot.entry.take() else {
            return false;
        };
        slot.generation = slot.generation.wrapping_add(1);
        self.free.push(id.slot());
        self.fds.remove(&entry.fd);
        true
    }

    /// 번호를 차례 큐 뒤에 넣는다. 죽은 번호이거나 이미 큐에 있으면 아무 일도 하지 않는다.
    pub(crate) fn request_turn(&mut self, id: Id) {
        match self.entry_mut(id) {
            Some(entry) if !entry.turn_queued => entry.turn_queued = true,
            _ => return,
        }
        self.turns.push_back(id);
    }

    /// 차례 큐의 길이.
    pub(crate) fn queued_turns(&self) -> usize {
        self.turns.len()
    }

    /// 차례 큐의 맨 앞을 꺼낸다. 큐가 비었거나, 꺼낸 번호가 그사이 죽었으면 `None`이다.
    pub(crate) fn next_turn(&mut self) -> Option<(Id, Kind)> {
        let id = self.turns.pop_front()?;
        let entry = self.entry_mut(id)?;
        entry.turn_queued = false;
        Some((id, entry.kind))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn removed_id_never_matches_the_reused_slot() {
        let mut sources = Sources::default();
        let old = sources.insert(Kind::Source, 3).unwrap();
        assert!(sources.remove(old));
        let new = sources.insert(Kind::Listener(7), 4).unwrap();

        assert_eq!(new.slot(), old.slot());
        assert_ne!(new, old);
        assert_eq!(sources.get(old), None);
        assert_eq!(sources.fd(old), None);
        assert_eq!(sources.get(new), Some(Kind::Listener(7)));
        assert!(!sources.remove(old));
        assert_eq!(sources.get(new), Some(Kind::Listener(7)));
        assert_eq!(sources.fd(new), Some(4));
    }

    #[test]
    fn fd_is_registered_at_most_once() {
        let mut sources = Sources::default();
        let first = sources.insert(Kind::Source, 3).unwrap();
        assert_eq!(sources.insert(Kind::Source, 3), None);
        // 거절된 등록은 자리를 쓰지 않았고 앞의 등록을 건드리지 않았다.
        assert_eq!(sources.fd(first), Some(3));

        // 등록을 풀면 같은 fd를 다시 등록할 수 있다.
        assert!(sources.remove(first));
        let second = sources.insert(Kind::Source, 3).unwrap();
        assert_ne!(second, first);
    }

    #[test]
    fn live_ids_have_distinct_slots() {
        let mut sources = Sources::default();
        let a = sources.insert(Kind::Source, 3).unwrap();
        let b = sources.insert(Kind::Source, 4).unwrap();
        assert_ne!(a.slot(), b.slot());
        assert_eq!(Id::from_token(a.token()), a);
    }

    #[test]
    fn turn_is_queued_once_and_in_order() {
        let mut sources = Sources::default();
        let a = sources.insert(Kind::Source, 3).unwrap();
        let b = sources.insert(Kind::Source, 4).unwrap();
        sources.request_turn(a);
        sources.request_turn(b);
        sources.request_turn(a);

        assert_eq!(sources.queued_turns(), 2);
        assert_eq!(sources.next_turn(), Some((a, Kind::Source)));
        assert_eq!(sources.next_turn(), Some((b, Kind::Source)));
        assert_eq!(sources.next_turn(), None);

        // 꺼낸 뒤에는 다시 청할 수 있다.
        sources.request_turn(a);
        assert_eq!(sources.next_turn(), Some((a, Kind::Source)));
    }

    #[test]
    fn turn_of_a_removed_id_is_skipped() {
        let mut sources = Sources::default();
        let old = sources.insert(Kind::Source, 3).unwrap();
        sources.request_turn(old);
        sources.remove(old);
        // 같은 자리를 다시 쓴 새 번호의 차례는 옛 번호의 차례와 섞이지 않는다.
        let new = sources.insert(Kind::Source, 3).unwrap();
        sources.request_turn(new);
        sources.request_turn(old);

        assert_eq!(sources.queued_turns(), 2);
        assert_eq!(sources.next_turn(), None);
        assert_eq!(sources.next_turn(), Some((new, Kind::Source)));
        assert_eq!(sources.queued_turns(), 0);
    }

    #[test]
    fn waker_token_is_never_a_live_id() {
        let mut sources = Sources::default();
        sources.insert(Kind::Source, 3).unwrap();
        assert_eq!(sources.get(Id::from_token(Token(usize::MAX))), None);
    }
}
