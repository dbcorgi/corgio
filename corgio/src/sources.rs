//! 스레드 하나에 등록된 소스의 표와, 소스마다 전해지기를 기다리는 일(준비 이벤트, 요청된 차례).
//!
//! mio 토큰에는 포인터가 아니라 자리 번호와 세대만 싣는다. 등록을 해제하면 그 자리의 세대가 올라가므로,
//! 이미 해제된 등록의 번호가 뒤늦게 와도(같은 묶음에 들어 있던 이벤트, 큐에 남은 번호) 세대가 맞지 않아
//! 아무것도 찾지 못한다.
//!
//! 기다리는 일은 소스의 자리에 적어 두고, 번호만 그 소스가 속한 그룹의 큐([`Shares`])에 넣는다. 일이
//! 기다리는 소스의 번호는 큐에 꼭 한 번 들어 있다. 큐에 들어 있는 동안 온 이벤트와 요청된 차례는 자리에 적힌
//! 것에 합쳐진다. 그래서 큐의 길이(번호 하나에 8바이트)는 등록된 소스의 수에, 큐에 들어간 채로 등록이 해제돼
//! 아직 꺼내지 않은 번호의 수를 더한 것을 넘지 않는다.

use crate::raw::RawSource;
use crate::shares::{Group, Shares};
use mio::event::Event;
use mio::Token;
use std::collections::HashSet;
use std::io;

// 번호 = 세대(위 32비트) | 자리 번호(아래 32비트).
const _: () = assert!(usize::BITS == 64);

/// 등록된 소스를 가리키는 번호.
///
/// [`Context::register`](crate::Context::register)가 돌려주고, 그 소스의 이벤트
/// ([`Handler::ready`](crate::Handler::ready), [`Handler::turn`](crate::Handler::turn))에 실려 온다.
/// 번호는 그것을 만든 스레드에서만 뜻이 있다.
///
/// 등록을 해제하면 번호는 죽는다. 같은 자리가 다시 쓰여도 새 번호는 세대가 달라 옛 번호와 같지 않으므로,
/// 죽은 번호를 들고 있다가 써도 새 등록을 건드리지 못한다.
///
/// 소스 없이 차례만 받는 자리([`Context::create_token`](crate::Context::create_token))도 같은 번호를
/// 쓴다. 그 번호에는 준비 이벤트가 오지 않고 요청한 차례만 온다.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Id(usize);

impl Id {
    fn new(slot: usize, generation: u32) -> Id {
        Id((generation as usize) << 32 | slot)
    }

    /// 자리 번호. 그 스레드의 살아 있는 번호끼리는 겹치지 않는 작은 수다. 등록을 해제한 뒤에 그 자리가
    /// 언제, 어느 등록에 다시 쓰이는지는 정해져 있지 않다.
    ///
    /// 핸들러가 연결 상태를 `Vec`에 두고 이 값으로 바로 찾을 때 쓴다. 죽은 번호의 이벤트는 핸들러에
    /// 오지 않으므로, 이벤트에 실려 온 번호의 자리는 늘 그 번호의 것이다.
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

/// 소스에 온 준비 이벤트.
///
/// 닫힘과 오류는 OS에 따라 어느 표시로 올지 정해져 있지 않다. 그래서 따로 알리지 않고, 읽는 쪽이
/// 닫힌 것은 읽기 이벤트에, 쓰는 쪽이 닫힌 것은 쓰기 이벤트에, 오류는 양쪽 이벤트에 넣는다. 핸들러는 읽거나
/// 써 보고 그 결과(0바이트, 오류)로 닫힘과 오류를 안다.
///
/// 그룹([`Group`])을 만든 스레드에서는 이벤트가 그 소스의 그룹 큐에 들어갔다가 전해진다. 그때까지 같은
/// 소스에 온 이벤트는 하나로 합쳐져 한 번에 온다.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ready {
    readable: bool,
    writable: bool,
}

impl Ready {
    /// 읽기와 쓰기 표시를 정해 이벤트를 만든다.
    ///
    /// 핸들러나 `corgio::tls`를 런타임 없이 테스트할 때 이벤트를 흉내 내는 데 쓴다. 런타임은 실제
    /// 이벤트로만 만든다.
    pub fn new(readable: bool, writable: bool) -> Ready {
        Ready { readable, writable }
    }

    pub(crate) fn from_event(event: &Event) -> Ready {
        let failed = event.is_error();
        Ready {
            readable: event.is_readable() || event.is_read_closed() || failed,
            writable: event.is_writable() || event.is_write_closed() || failed,
        }
    }

    // 두 이벤트를 하나로 합친다.
    fn merge(self, other: Ready) -> Ready {
        Ready {
            readable: self.readable || other.readable,
            writable: self.writable || other.writable,
        }
    }

    /// 읽어 볼 차례다: 읽을 데이터가 왔거나, 상대가 보내기를 끝냈거나, 오류가 났다.
    pub fn is_readable(self) -> bool {
        self.readable
    }

    /// 써 볼 차례다: 쓸 자리가 났거나(논블로킹 연결이 맺어진 것도 여기에 든다), 쓰는 쪽이 닫혔거나,
    /// 오류가 났다.
    pub fn is_writable(self) -> bool {
        self.writable
    }
}

/// 자리에 등록된 것의 종류.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// 핸들러가 등록한 소스. 소스는 핸들러가 갖고 있다.
    Source,
    /// 런타임의 리슨 소켓. 담긴 값은 그 스레드의 리슨 소켓 목록에서의 위치다.
    Listener(usize),
    /// 소스 없이 차례만 받는 자리([`Context::create_token`](crate::Context::create_token)). Poll에
    /// 등록되지 않으므로 준비 이벤트는 오지 않는다.
    Token,
}

/// 큐에서 꺼낸, 소스 하나에 전할 일. 준비 이벤트와 요청된 차례 가운데 적어도 하나가 있다.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Work {
    pub(crate) id: Id,
    pub(crate) kind: Kind,
    /// 요청된 차례가 있다.
    pub(crate) turn: bool,
    /// 그동안 온 준비 이벤트를 합친 것.
    pub(crate) ready: Option<Ready>,
}

struct Entry {
    kind: Kind,
    // OS가 등록된 소스에 준 번호(fd, Windows에서는 소켓 핸들). 번호와 소스가 짝이 맞는지 보는 데 쓴다.
    // 소스가 없는 자리(`Kind::Token`)에는 없다.
    raw: Option<RawSource>,
    group: Group,
    // 전해지기를 기다리는 일. 둘 가운데 하나라도 있으면 이 번호가 그룹의 큐에 들어 있다.
    turn: bool,
    ready: Option<Ready>,
}

impl Entry {
    fn queued(&self) -> bool {
        self.turn || self.ready.is_some()
    }
}

struct Slot {
    generation: u32,
    entry: Option<Entry>,
}

pub(crate) struct Sources {
    slots: Vec<Slot>,
    // 비어 있는 자리 번호.
    free: Vec<usize>,
    // 등록돼 있는 소스의 OS 번호. 같은 소스가 두 번 등록되는 것을 막는다.
    registered: HashSet<RawSource>,
    /// 그룹과, 그룹마다 일이 기다리는 번호의 큐. 큐에 들어간 뒤에 등록이 해제된 번호도 남아 있을 수 있고,
    /// 꺼낼 때 걸러진다. 큐에 넣고 꺼내는 일은 이 모듈만 한다.
    pub(crate) shares: Shares<Id>,
}

impl Default for Sources {
    fn default() -> Sources {
        Sources {
            slots: Vec::new(),
            free: Vec::new(),
            registered: HashSet::new(),
            shares: Shares::new(),
        }
    }
}

impl Sources {
    /// 빈 자리를 하나 채워 `group`에 넣고 그 번호를 돌려준다. 이 OS 번호의 소스가 이미 등록돼 있으면
    /// `AlreadyExists`, 그룹이 죽은 번호면 `NotFound`이고, 어느 쪽이든 아무것도 바꾸지 않는다.
    pub(crate) fn insert(&mut self, kind: Kind, raw: RawSource, group: Group) -> io::Result<Id> {
        if !self.registered.insert(raw) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "source is already registered on this thread",
            ));
        }
        let placed = self.place(kind, Some(raw), group);
        if placed.is_err() {
            self.registered.remove(&raw);
        }
        placed
    }

    /// 소스 없이 차례만 받는 자리를 하나 채워 `group`에 넣고 그 번호를 돌려준다. 그룹이 죽은 번호면
    /// `NotFound`이고 아무것도 바꾸지 않는다.
    pub(crate) fn insert_token(&mut self, group: Group) -> io::Result<Id> {
        self.place(Kind::Token, None, group)
    }

    // 빈 자리를 하나 채워 `group`에 넣는다.
    fn place(&mut self, kind: Kind, raw: Option<RawSource>, group: Group) -> io::Result<Id> {
        self.shares.join(group)?;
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
            raw,
            group,
            turn: false,
            ready: None,
        });
        Ok(Id::new(slot, self.slots[slot].generation))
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

    /// 번호로 등록된 소스의 OS 번호. 죽은 번호이거나 소스가 없는 자리면 `None`이다.
    pub(crate) fn raw(&self, id: Id) -> Option<RawSource> {
        self.entry(id).and_then(|entry| entry.raw)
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
        if let Some(raw) = entry.raw {
            self.registered.remove(&raw);
        }
        self.shares.leave(entry.group);
        true
    }

    /// 번호의 소스에 차례를 요청해 둔다. 일이 기다리고 있지 않던 번호면 그룹의 큐 뒤에 넣는다. 죽은
    /// 번호이거나 이미 차례를 요청해 두었으면 아무 일도 하지 않는다.
    pub(crate) fn request_turn(&mut self, id: Id) {
        let Some(entry) = self.entry_mut(id) else {
            return;
        };
        let queued = entry.queued();
        entry.turn = true;
        if !queued {
            let group = entry.group;
            self.shares.push(group, id);
        }
    }

    /// 번호의 소스에 온 준비 이벤트를 적어 둔다. 기다리던 이벤트가 있으면 거기에 합친다. 일이 기다리고
    /// 있지 않던 번호면 그룹의 큐 뒤에 넣는다. 죽은 번호면 아무 일도 하지 않는다.
    pub(crate) fn ready(&mut self, id: Id, ready: Ready) {
        let Some(entry) = self.entry_mut(id) else {
            return;
        };
        let queued = entry.queued();
        entry.ready = Some(entry.ready.map_or(ready, |earlier| earlier.merge(ready)));
        if !queued {
            let group = entry.group;
            self.shares.push(group, id);
        }
    }

    /// 다음에 일할 그룹의 큐 맨 앞 번호를 꺼내, 그 소스에 기다리던 일을 모두 내준다. 큐에 들어간 것이
    /// 없거나, 꺼낸 번호가 그사이 죽었으면 `None`이다.
    pub(crate) fn pop(&mut self) -> Option<Work> {
        let id = self.shares.pop()?;
        let entry = self.entry_mut(id)?;
        Some(Work {
            id,
            kind: entry.kind,
            turn: std::mem::take(&mut entry.turn),
            ready: entry.ready.take(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::ErrorKind;

    const READABLE: Ready = Ready {
        readable: true,
        writable: false,
    };
    const WRITABLE: Ready = Ready {
        readable: false,
        writable: true,
    };
    const BOTH: Ready = Ready {
        readable: true,
        writable: true,
    };

    fn source(sources: &mut Sources, raw: RawSource) -> Id {
        sources.insert(Kind::Source, raw, Group::default()).unwrap()
    }

    // 요청된 차례만 있는 일.
    fn turn(id: Id) -> Option<Work> {
        Some(Work {
            id,
            kind: Kind::Source,
            turn: true,
            ready: None,
        })
    }

    #[test]
    fn removed_id_never_matches_the_reused_slot() {
        let mut sources = Sources::default();
        let old = source(&mut sources, 3);
        assert!(sources.remove(old));
        let new = sources
            .insert(Kind::Listener(7), 4, Group::default())
            .unwrap();

        assert_eq!(new.slot(), old.slot());
        assert_ne!(new, old);
        assert_eq!(sources.get(old), None);
        assert_eq!(sources.raw(old), None);
        assert_eq!(sources.get(new), Some(Kind::Listener(7)));
        assert!(!sources.remove(old));
        assert_eq!(sources.get(new), Some(Kind::Listener(7)));
        assert_eq!(sources.raw(new), Some(4));
    }

    #[test]
    fn source_is_registered_at_most_once() {
        let mut sources = Sources::default();
        let first = source(&mut sources, 3);
        let refused = sources.insert(Kind::Source, 3, Group::default());
        assert_eq!(refused.unwrap_err().kind(), ErrorKind::AlreadyExists);
        // 거절된 등록은 자리를 쓰지 않았고 앞의 등록을 건드리지 않았다.
        assert_eq!(sources.raw(first), Some(3));

        // 등록을 해제하면 같은 번호의 소스를 다시 등록할 수 있다.
        assert!(sources.remove(first));
        let second = source(&mut sources, 3);
        assert_ne!(second, first);
    }

    #[test]
    fn live_ids_have_distinct_slots() {
        let mut sources = Sources::default();
        let a = source(&mut sources, 3);
        let b = source(&mut sources, 4);
        assert_ne!(a.slot(), b.slot());
        assert_eq!(Id::from_token(a.token()), a);
    }

    #[test]
    fn turn_is_queued_once_and_in_order() {
        let mut sources = Sources::default();
        let a = source(&mut sources, 3);
        let b = source(&mut sources, 4);
        sources.request_turn(a);
        sources.request_turn(b);
        sources.request_turn(a);

        assert_eq!(sources.shares.queued(), 2);
        assert_eq!(sources.pop(), turn(a));
        assert_eq!(sources.pop(), turn(b));
        assert_eq!(sources.pop(), None);

        // 꺼낸 뒤에는 다시 요청할 수 있다.
        sources.request_turn(a);
        assert_eq!(sources.pop(), turn(a));
    }

    #[test]
    fn turn_of_a_removed_id_is_skipped() {
        let mut sources = Sources::default();
        let old = source(&mut sources, 3);
        sources.request_turn(old);
        sources.remove(old);
        // 같은 자리를 다시 쓴 새 번호의 차례는 옛 번호의 차례와 섞이지 않는다.
        let new = source(&mut sources, 3);
        sources.request_turn(new);
        sources.request_turn(old);

        assert_eq!(sources.shares.queued(), 2);
        assert_eq!(sources.pop(), None);
        assert_eq!(sources.pop(), turn(new));
        assert_eq!(sources.shares.queued(), 0);
    }

    #[test]
    fn readiness_of_one_source_is_merged_and_queued_once() {
        let mut sources = Sources::default();
        let a = source(&mut sources, 3);
        let b = source(&mut sources, 4);
        sources.ready(a, READABLE);
        sources.ready(b, WRITABLE);
        // 큐에 들어 있는 동안 온 이벤트는 자리에 적힌 것에 합쳐지고, 큐는 길어지지 않는다.
        sources.ready(a, WRITABLE);
        sources.ready(a, READABLE);
        sources.ready(b, WRITABLE);
        assert_eq!(sources.shares.queued(), 2);

        let work = sources.pop().unwrap();
        assert_eq!((work.id, work.turn, work.ready), (a, false, Some(BOTH)));
        let work = sources.pop().unwrap();
        assert_eq!((work.id, work.turn, work.ready), (b, false, Some(WRITABLE)));
        assert_eq!(sources.pop(), None);

        // 꺼낸 뒤에 온 이벤트는 새로 큐에 들어가고, 앞서 전한 이벤트를 다시 싣지 않는다.
        sources.ready(a, READABLE);
        assert_eq!(sources.pop().unwrap().ready, Some(READABLE));
    }

    #[test]
    fn turn_and_readiness_of_one_source_share_one_place_in_the_queue() {
        let mut sources = Sources::default();
        let a = source(&mut sources, 3);
        let b = source(&mut sources, 4);
        sources.request_turn(a);
        sources.ready(b, READABLE);
        // 차례를 요청해 둔 소스에 이벤트가 오고, 이벤트가 기다리는 소스가 차례를 요청한다. 자리는 처음 큐에 들어간
        // 그대로다.
        sources.ready(a, WRITABLE);
        sources.request_turn(b);
        sources.request_turn(b);
        assert_eq!(sources.shares.queued(), 2);

        let work = sources.pop().unwrap();
        assert_eq!((work.id, work.turn, work.ready), (a, true, Some(WRITABLE)));
        let work = sources.pop().unwrap();
        assert_eq!((work.id, work.turn, work.ready), (b, true, Some(READABLE)));
        assert_eq!(sources.pop(), None);
    }

    #[test]
    fn readiness_of_a_dead_id_is_dropped() {
        let mut sources = Sources::default();
        let old = source(&mut sources, 3);
        sources.ready(old, READABLE);
        sources.remove(old);
        let new = source(&mut sources, 3);
        // 죽은 번호의 이벤트는 적히지 않고, 같은 자리를 쓰는 새 번호에 전해지지도 않는다.
        sources.ready(old, WRITABLE);
        assert_eq!(sources.shares.queued(), 1);
        assert_eq!(sources.pop(), None);
        sources.request_turn(new);
        assert_eq!(sources.pop(), turn(new));
    }

    #[test]
    fn source_queues_in_the_group_it_was_registered_in() {
        let mut sources = Sources::default();
        let group = sources.shares.create(100).unwrap();
        let plain = source(&mut sources, 3);
        let grouped = sources.insert(Kind::Source, 4, group).unwrap();
        // 그룹의 일에 값이 매겨지면, 값이 매겨지지 않은 기본 그룹의 일이 먼저 나온다.
        sources.request_turn(grouped);
        assert_eq!(sources.pop(), turn(grouped));
        sources.shares.charge(1_000);
        sources.request_turn(grouped);
        sources.request_turn(plain);
        assert_eq!(sources.pop(), turn(plain));
        assert_eq!(sources.pop(), turn(grouped));

        // 소스가 남아 있는 그룹은 없앨 수 없다. 등록을 해제하면 없앨 수 있다.
        let refused = sources.shares.remove(group).unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::ResourceBusy);
        sources.request_turn(grouped);
        assert!(sources.remove(grouped));
        sources.shares.remove(group).unwrap();
        assert_eq!(sources.shares.queued(), 0);

        // 죽은 그룹에는 등록되지 않고, 거절된 소스는 등록된 것으로 남지 않는다.
        let refused = sources.insert(Kind::Source, 4, group);
        assert_eq!(refused.unwrap_err().kind(), ErrorKind::NotFound);
        source(&mut sources, 4);
    }

    #[test]
    fn token_takes_a_slot_and_a_place_in_its_group_without_a_source() {
        let mut sources = Sources::default();
        let group = sources.shares.create(100).unwrap();
        let plain = source(&mut sources, 3);
        let token = sources.insert_token(group).unwrap();
        assert_ne!(token.slot(), plain.slot());
        assert_eq!(sources.get(token), Some(Kind::Token));
        assert_eq!(sources.raw(token), None);

        // 차례는 소스의 차례와 똑같이 그 그룹의 큐에 한 번 들어간다.
        sources.request_turn(token);
        sources.request_turn(token);
        assert_eq!(sources.shares.queued(), 1);
        let work = sources.pop().unwrap();
        assert_eq!((work.id, work.kind, work.turn), (token, Kind::Token, true));
        assert_eq!(work.ready, None);

        // 자리가 남아 있는 그룹은 없앨 수 없다. 자리를 없애면 번호가 죽고 그룹도 없앨 수 있다.
        let refused = sources.shares.remove(group).unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::ResourceBusy);
        sources.request_turn(token);
        assert!(sources.remove(token));
        assert_eq!(sources.get(token), None);
        assert_eq!(sources.pop(), None);
        sources.shares.remove(group).unwrap();

        // 죽은 그룹에는 만들어지지 않고, 소스의 등록은 그대로다.
        let refused = sources.insert_token(group).unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::NotFound);
        assert_eq!(sources.raw(plain), Some(3));
    }

    #[test]
    fn waker_token_is_never_a_live_id() {
        let mut sources = Sources::default();
        source(&mut sources, 3);
        assert_eq!(sources.get(Id::from_token(Token(usize::MAX))), None);
    }
}
