//! 스레드 하나의 타이머. 한 번 울리면 끝나는 타이머를 기한 순으로 들고 있다.
//!
//! 타이머는 그 스레드만 만지므로 잠금이 없다. 걸려 있는 타이머는 `(기한, 번호)`를 열쇠로 하는 정렬된
//! 집합에 있다. 걸기·취소·옮기기는 집합에 넣고 빼는 일이라 O(log n)이고, 가장 가까운 기한은 집합의
//! 맨 앞이다. 울리기 전에 취소되거나 뒤로 밀리는 타이머가 대부분이어도 남는 찌꺼기가 없다.
//!
//! 번호에는 [`Sock`](crate::Sock)처럼 자리 번호와 세대를 싣는다. 울리거나 취소된 타이머의 번호는 죽고,
//! 같은 자리가 다시 쓰여도 세대가 달라 옛 번호와 맞지 않는다.

use std::collections::BTreeSet;
use std::time::Instant;

// 번호 = 세대(위 32비트) | 자리 번호(아래 32비트).
const _: () = assert!(usize::BITS == 64);

/// 걸어 둔 타이머를 가리키는 번호.
///
/// [`Context::set_timer`](crate::Context::set_timer)가 돌려주고, 타이머가 울릴 때
/// [`Handler::timer`](crate::Handler::timer)에 실려 온다. 번호는 그것을 만든 스레드에서만 뜻이 있다.
///
/// 타이머가 울리거나 취소되면 번호는 죽는다. 죽은 번호로 하는 취소와 옮기기는 아무 일도 하지 않고
/// `false`를 돌려주며, 그 뒤에 건 다른 타이머를 건드리지 못한다.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TimerId(usize);

#[cfg(test)]
thread_local! {
    /// 이 스레드의 런타임 코드가 [`now`]로 시계를 읽은 횟수. 타이머가 없는 바퀴가 시계를 읽지 않는지 테스트가
    /// 본다.
    pub(crate) static CLOCK_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// 지금 시각. 런타임 코드는 시계를 이 함수로만 읽는다. 시험 빌드에서는 읽은 횟수를 [`CLOCK_READS`]에 센다.
pub(crate) fn now() -> Instant {
    #[cfg(test)]
    CLOCK_READS.with(|reads| reads.set(reads.get() + 1));
    Instant::now()
}

impl TimerId {
    fn new(slot: usize, generation: u32) -> TimerId {
        TimerId((generation as usize) << 32 | slot)
    }

    fn slot(self) -> usize {
        self.0 as u32 as usize
    }

    fn generation(self) -> u32 {
        (self.0 >> 32) as u32
    }
}

/// 타이머가 울리면 누구에게 가는지.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Owner {
    /// 핸들러가 건 타이머. 걸 때 받은 값과 함께 [`Handler::timer`](crate::Handler::timer)로 간다.
    Handler(usize),
    /// 수락에 실패한 뒤 건 재시도 타이머. 울리면 이 스레드의 이 자리(그 스레드가 가진 리슨 소켓 목록의
    /// 위치)의 리슨 소켓이 다시 수락한다(io_uring 길은 multishot accept를 다시 건다).
    ListenRetry(usize),
}

#[derive(Clone, Copy)]
enum State {
    // 비어 있다.
    Vacant,
    // 이 기한으로 `queue`에 들어 있다.
    Queued(Instant),
    // 살아 있지만 기한이 없어 `queue`에 없다. 옮기기로 기한을 받을 때까지 울리지 않는다.
    Never,
    // 기한이 되어 `queue`에서 `due`로 옮겨졌고, 울릴 차례를 기다린다.
    Due,
}

struct Slot {
    generation: u32,
    state: State,
    owner: Owner,
}

#[derive(Default)]
pub(crate) struct Timers {
    slots: Vec<Slot>,
    // 비어 있는 자리 번호.
    free: Vec<usize>,
    // 걸려 있는 타이머. 기한이 이른 것이 앞이고, 기한이 같으면 번호 값 순이다.
    queue: BTreeSet<(Instant, usize)>,
    // 이번에 울릴 타이머. 기한 순이고, `next_due`가 `due_at`부터 하나씩 꺼낸다.
    due: Vec<usize>,
    due_at: usize,
}

impl Timers {
    /// `deadline`에 울릴 타이머를 건다. `deadline`이 `None`이면 기한 없는 타이머다. 살아 있는 번호를
    /// 받지만, 옮기기([`reset`](Timers::reset))로 기한을 줄 때까지 울리지 않는다.
    pub(crate) fn set(&mut self, deadline: Option<Instant>, owner: Owner) -> TimerId {
        let slot = self.free.pop().unwrap_or_else(|| {
            assert!(self.slots.len() < u32::MAX as usize, "too many timers");
            self.slots.push(Slot {
                generation: 0,
                state: State::Vacant,
                owner,
            });
            self.slots.len() - 1
        });
        let id = TimerId::new(slot, self.slots[slot].generation);
        self.slots[slot].owner = owner;
        self.slots[slot].state = match deadline {
            Some(deadline) => {
                self.queue.insert((deadline, id.0));
                State::Queued(deadline)
            }
            None => State::Never,
        };
        id
    }

    // 살아 있는 번호의 자리. 죽은 번호면 `None`이다.
    fn live(&mut self, id: TimerId) -> Option<&mut Slot> {
        let slot = self.slots.get_mut(id.slot())?;
        let live = slot.generation == id.generation() && !matches!(slot.state, State::Vacant);
        live.then_some(slot)
    }

    /// 아직 울리지 않은 타이머의 주인. 죽은 번호면 `None`이다.
    pub(crate) fn owner(&mut self, id: TimerId) -> Option<Owner> {
        self.live(id).map(|slot| slot.owner)
    }

    /// 타이머를 취소한다. 아직 울리지 않았으면 `true`, 죽은 번호면 `false`다.
    pub(crate) fn cancel(&mut self, id: TimerId) -> bool {
        let Some(slot) = self.live(id) else {
            return false;
        };
        let state = slot.state;
        self.release(id);
        if let State::Queued(deadline) = state {
            self.queue.remove(&(deadline, id.0));
        }
        true
    }

    /// 아직 울리지 않은 타이머의 기한을 `deadline`으로 바꾼다. 번호와 주인은 그대로다. 죽은 번호면
    /// `false`다.
    pub(crate) fn reset(&mut self, id: TimerId, deadline: Instant) -> bool {
        let Some(slot) = self.live(id) else {
            return false;
        };
        // 이미 `due`로 옮겨진 타이머도 다시 건다. `next_due`는 상태가 Due가 아닌 것을 건너뛴다.
        let old = std::mem::replace(&mut slot.state, State::Queued(deadline));
        if let State::Queued(old) = old {
            self.queue.remove(&(old, id.0));
        }
        self.queue.insert((deadline, id.0));
        true
    }

    /// 가장 가까운 기한. 걸려 있는 타이머가 없으면 `None`이다.
    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        self.queue.first().map(|&(deadline, _)| deadline)
    }

    /// 기한이 `now` 이전인 타이머를 모두 울릴 목록으로 옮긴다. 이 뒤에 걸리거나 옮겨진 타이머는 기한이
    /// 지났더라도 이번 목록에 들어가지 않는다.
    pub(crate) fn collect_due(&mut self, now: Instant) {
        self.due.clear();
        self.due_at = 0;
        while let Some(&(deadline, raw)) = self.queue.first() {
            if deadline > now {
                break;
            }
            self.queue.pop_first();
            self.slots[TimerId(raw).slot()].state = State::Due;
            self.due.push(raw);
        }
    }

    /// 울릴 목록에서 다음 타이머를 꺼낸다. 꺼낸 타이머의 번호는 죽는다. 목록에 오른 뒤에 취소되거나
    /// 옮겨진 타이머는 건너뛴다.
    pub(crate) fn next_due(&mut self) -> Option<(TimerId, Owner)> {
        while let Some(&raw) = self.due.get(self.due_at) {
            self.due_at += 1;
            let id = TimerId(raw);
            let slot = &self.slots[id.slot()];
            if slot.generation == id.generation() && matches!(slot.state, State::Due) {
                let owner = slot.owner;
                self.release(id);
                return Some((id, owner));
            }
        }
        None
    }

    // 자리를 비우고 세대를 올려 이 번호가 다시는 맞지 않게 한다.
    fn release(&mut self, id: TimerId) {
        let slot = &mut self.slots[id.slot()];
        slot.state = State::Vacant;
        slot.generation = slot.generation.wrapping_add(1);
        self.free.push(id.slot());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    // 울릴 목록을 끝까지 꺼낸다.
    fn fire(timers: &mut Timers, now: Instant) -> Vec<TimerId> {
        timers.collect_due(now);
        std::iter::from_fn(|| timers.next_due().map(|(id, _)| id)).collect()
    }

    #[test]
    fn fires_in_deadline_order_and_not_before() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut timers = Timers::default();
        let late = timers.set(Some(at(30)), Owner::Handler(0));
        let early = timers.set(Some(at(10)), Owner::Handler(0));
        let middle = timers.set(Some(at(20)), Owner::Handler(0));

        assert_eq!(timers.next_deadline(), Some(at(10)));
        assert_eq!(fire(&mut timers, at(9)), []);
        // 기한과 같은 시각이면 울린다.
        assert_eq!(fire(&mut timers, at(20)), [early, middle]);
        assert_eq!(timers.next_deadline(), Some(at(30)));
        assert_eq!(fire(&mut timers, at(1000)), [late]);
        assert_eq!(timers.next_deadline(), None);
        assert_eq!(fire(&mut timers, at(2000)), []);
    }

    #[test]
    fn cancelled_timer_never_fires_and_its_id_is_dead() {
        let start = Instant::now();
        let mut timers = Timers::default();
        let cancelled = timers.set(Some(start), Owner::Handler(0));
        let kept = timers.set(Some(start), Owner::Handler(0));

        assert!(timers.cancel(cancelled));
        assert!(!timers.cancel(cancelled));
        assert!(!timers.reset(cancelled, start));
        assert_eq!(timers.owner(cancelled), None);

        // 같은 자리를 다시 쓴 새 타이머는 옛 번호와 같지 않고, 옛 번호로는 건드릴 수 없다.
        let reused = timers.set(Some(start), Owner::ListenRetry(7));
        assert_ne!(reused, cancelled);
        assert!(!timers.cancel(cancelled));
        assert_eq!(timers.owner(reused), Some(Owner::ListenRetry(7)));

        let fired = fire(&mut timers, start);
        assert_eq!(fired.len(), 2);
        assert!(fired.contains(&kept) && fired.contains(&reused));
    }

    #[test]
    fn fired_id_is_dead() {
        let start = Instant::now();
        let mut timers = Timers::default();
        let id = timers.set(Some(start), Owner::Handler(0));
        assert_eq!(fire(&mut timers, start), [id]);

        assert!(!timers.cancel(id));
        assert!(!timers.reset(id, start));
        assert_eq!(fire(&mut timers, start + Duration::from_secs(1)), []);
    }

    #[test]
    fn timer_without_a_deadline_fires_only_after_it_gets_one() {
        let start = Instant::now();
        let far = start + Duration::from_secs(3600);
        let mut timers = Timers::default();
        let never = timers.set(None, Owner::Handler(7));

        // 살아 있는 번호지만 기다릴 기한이 없고, 아무리 지나도 울리지 않는다.
        assert_eq!(timers.owner(never), Some(Owner::Handler(7)));
        assert_eq!(timers.next_deadline(), None);
        assert_eq!(fire(&mut timers, far), []);

        // 기한을 주면 여느 타이머와 같다.
        assert!(timers.reset(never, start));
        assert_eq!(timers.next_deadline(), Some(start));
        assert_eq!(fire(&mut timers, start), [never]);

        // 기한 없는 타이머도 취소할 수 있고, 취소하면 번호가 죽는다.
        let cancelled = timers.set(None, Owner::Handler(0));
        assert!(timers.cancel(cancelled));
        assert!(!timers.reset(cancelled, start));
        assert_eq!(fire(&mut timers, far), []);
    }

    #[test]
    fn owner_and_its_value_survive_a_reset() {
        let start = Instant::now();
        let mut timers = Timers::default();
        let id = timers.set(Some(start), Owner::Handler(42));
        assert!(timers.reset(id, start + Duration::from_millis(5)));

        timers.collect_due(start + Duration::from_millis(5));
        assert_eq!(timers.next_due(), Some((id, Owner::Handler(42))));
        assert_eq!(timers.next_due(), None);
    }

    #[test]
    fn reset_moves_the_deadline_and_keeps_the_id() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut timers = Timers::default();
        let pushed_back = timers.set(Some(at(10)), Owner::Handler(0));
        let pulled_in = timers.set(Some(at(500)), Owner::Handler(0));

        assert!(timers.reset(pushed_back, at(100)));
        assert!(timers.reset(pulled_in, at(50)));
        assert_eq!(timers.next_deadline(), Some(at(50)));

        assert_eq!(fire(&mut timers, at(10)), []);
        assert_eq!(fire(&mut timers, at(60)), [pulled_in]);
        assert_eq!(fire(&mut timers, at(99)), []);
        assert_eq!(fire(&mut timers, at(100)), [pushed_back]);
        assert_eq!(timers.next_deadline(), None);
    }

    #[test]
    fn timer_cancelled_or_moved_after_it_became_due_does_not_fire_now() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut timers = Timers::default();
        let first = timers.set(Some(at(1)), Owner::Handler(0));
        let cancelled = timers.set(Some(at(2)), Owner::Handler(0));
        let moved = timers.set(Some(at(3)), Owner::Handler(0));
        let last = timers.set(Some(at(4)), Owner::Handler(0));

        // 네 개가 모두 울릴 목록에 올랐다. 첫째가 울린 뒤(핸들러 안에서) 둘째를 취소하고 셋째를 옮긴다.
        timers.collect_due(at(10));
        assert_eq!(timers.next_due(), Some((first, Owner::Handler(0))));
        assert!(timers.cancel(cancelled));
        assert!(timers.reset(moved, at(50)));
        // 이때 건 타이머는 기한이 지났어도 다음 번 목록에 오른다.
        let added = timers.set(Some(at(5)), Owner::Handler(0));

        assert_eq!(timers.next_due(), Some((last, Owner::Handler(0))));
        assert_eq!(timers.next_due(), None);
        assert_eq!(timers.next_deadline(), Some(at(5)));
        assert_eq!(fire(&mut timers, at(10)), [added]);
        assert_eq!(fire(&mut timers, at(50)), [moved]);
    }

    #[test]
    fn timers_with_the_same_deadline_each_fire_once() {
        let start = Instant::now();
        let mut timers = Timers::default();
        let ids: Vec<TimerId> = (0..100)
            .map(|_| timers.set(Some(start), Owner::Handler(0)))
            .collect();

        let mut fired = fire(&mut timers, start);
        fired.sort_unstable_by_key(|id| id.0);
        let mut expected = ids;
        expected.sort_unstable_by_key(|id| id.0);
        assert_eq!(fired, expected);
    }
}
