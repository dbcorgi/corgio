//! 스레드 하나의 그룹과 몫. 일이 큐에 들어 있는 그룹 가운데 다음에 일할 그룹을 고른다.
//!
//! 그룹마다 큐(먼저 온 것이 먼저 나간다) 하나와 몫, 가상 시간이 있다. 그룹의 일이 돌고 나면 그 일에 든
//! 값(준비 방식 런타임에서는 핸들러 호출에 걸린 시간, 완료 방식 런타임에서는 받은 바이트)을 몫으로 나눠 그
//! 그룹의 가상 시간에 더하고, 다음 일은 큐가 비지 않은 그룹 가운데 가상 시간이 가장 작은 그룹에서 꺼낸다.
//! 그래서 큐가 계속 차 있는 그룹들은 값을 몫에 비례해 나눠 쓰고, 혼자 큐가 차 있는 그룹은 몫과 상관없이
//! 전부를 쓴다. glommio의 태스크 큐
//! (`executor/mod.rs`의 `TaskQueue::account_vruntime`과 `run_one_task_queue`)와 Linux CFS가 쓰는
//! 방식이다.
//!
//! 큐가 비어 있던 그룹은 쉬는 동안 몫을 모아 두지 못한다. 다시 일이 생기면 그 그룹의 가상 시간을, 그때
//! 일하고 있는 그룹들의 가장 작은 가상 시간(`floor`)보다 작게 두지 않는다. glommio(`maybe_activate`)는
//! 이때 가상 시간을 그 값으로 덮어써서 더 쓴 것까지 잊지만, 여기서는 CFS(`place_entity`)처럼 둘 중 큰
//! 쪽을 쓴다. 준비 이벤트로 일하는 그룹은 큐가 자주 비므로, 빌 때마다 더 쓴 것을 잊으면 몫이 지켜지지
//! 않는다. 더 쓴 양은 많아야 일 하나의 값이다(일은 도중에 끊지 않는다).
//!
//! `floor`는 마지막으로 일을 꺼낼 때의 값이라, 그 일의 값이 매겨지기 전의 자리다. 그래서 일이 도는
//! 동안 다시 큐에 들어간 그룹은 그 일 하나의 값만큼 앞선 자리에서 시작할 수 있다. 덜 쓴 그룹만 이 자리를
//! 얻으므로 쌓이지는 않는다.
//!
//! 이 모듈은 시계를 보지 않고, 큐에 들어가는 것이 무엇인지도 모른다. 값은 부르는 쪽이 재서 준다.

use std::cmp::Reverse;
use std::collections::binary_heap::PeekMut;
use std::collections::{BinaryHeap, VecDeque};
use std::io;

// 번호 = 세대(위 32비트) | 자리 번호(아래 32비트).
const _: () = assert!(usize::BITS == 64);

/// 그룹에 줄 수 있는 가장 큰 몫. 몫은 1부터 이 값까지의 정수다
/// ([`Context::create_group`](crate::Context::create_group),
/// [`Context::set_share`](crate::Context::set_share)). Linux cgroup v2의 `cpu.weight`와 같은 범위다.
pub const MAX_SHARE: u32 = 10_000;

/// 기본 그룹([`Group::default`])이 처음에 갖는 몫. 다른 그룹의 몫은 이 값에 견주어 정하면 된다.
/// `cpu.weight`의 기본값과 같다.
pub const DEFAULT_SHARE: u32 = 100;

/// 스레드의 일을 몫에 따라 나눠 갖는 그룹을 가리키는 번호.
///
/// 스레드 하나가 맡은 연결을 사용자 코드가 정한 기준으로 묶어, 연결이 많거나 일이 큰 묶음이
/// 스레드를 차지하지 못하게 하는 데 쓴다. [`Context::create_group`](crate::Context::create_group)으로
/// 몫을 주어 그룹을 만들고, [`Context::register_in`](crate::Context::register_in)으로 소스를 그 그룹에
/// 등록한다. 그룹은 스레드마다 따로 있다. 번호는 그것을 만든 스레드에서만 뜻이 있고, 스레드를 건너
/// 몫을 맞추는 일은 없다.
///
/// # 나누는 것
///
/// 그룹에 속한 소스의 일에 걸린 시간이다. 일 하나는 런타임이 그 소스를 큐에서 한 번 꺼내 전하는
/// 것이다: [`Handler::ready`](crate::Handler::ready) 호출 하나이거나,
/// [`Handler::turn`](crate::Handler::turn) 호출 하나이거나, 그 소스에 차례와 이벤트가 함께 기다리고
/// 있었으면 `turn`과 `ready`를 잇달아 부르는 두 호출이다. 런타임은 준비 이벤트와 요청된 차례를 그 소스의
/// 그룹 큐에 넣어 두었다가, 큐가 비지 않은 그룹 가운데 지금까지 쓴 시간을 몫으로 나눈 값이 가장 작은
/// 그룹의 일부터 전한다. 시간은 일 앞뒤에 시계를 읽어 잰다. 바이트 수나 호출 횟수가 아니므로 일 하나가
/// 무거운 그룹(큰 결과를 옮긴다, TLS를 쓴다)은 그만큼 덜 불린다. 재는 것은 벽시계 시간이라서, 일 도중에
/// OS가 스레드를 쉬게 한 시간도 그 일의 것으로 셈한다.
///
/// - 일이 계속 있는 그룹들은 스레드의 핸들러 시간을 몫에 비례해 나눠 쓴다. 일은 도중에 끊기지
///   않으므로, 어느 때든 한 그룹이 제 몫보다 더 쓴 양은 그 그룹의 일 하나(많으면 두 호출)에 걸린
///   시간을 넘지 않는다.
/// - 일이 없는 그룹은 몫을 모아 두지 못한다. 오래 쉬었다가 일이 생긴 그룹도 그때부터 제 몫만큼만 쓴다.
///   다만 다른 그룹의 일이 도는 동안 일이 생긴 그룹은, 그 일 하나에 걸린 시간만큼 앞선 자리에서 시작할
///   수 있다.
/// - 일이 있는 그룹이 하나뿐이면 그 그룹이 몫과 상관없이 스레드를 다 쓴다.
/// - 같은 그룹의 소스들은 큐에 들어간 순서대로 한 번씩 불린다.
///
/// ## 완료 방식에서 나누는 것
///
/// 완료 방식 런타임([`crate::completion`])에서 나누는 것은 받은 바이트다. 그룹은
/// [`completion::Context::create_group`](crate::completion::Context::create_group)으로 만들고, 소켓은
/// [`completion::Context::set_group`](crate::completion::Context::set_group)으로 넣는다.
///
/// - 받기가 걸린 소켓이 있는 그룹이 둘 이상일 때만 나눈다. 그런 그룹이 하나 이하이면 몫을 보지 않고 받기가
///   걸린 소켓마다 루프 한 바퀴에 버퍼 하나씩 읽는다. 만든 그룹 수가 아니라 받기가 걸린 그룹 수로 센다.
/// - 나눌 때는 루프 한 바퀴에 읽는 바이트를 상한(512 KiB, 마지막 받기 하나만큼 넘을 수 있다)까지 두고, 읽을
///   것이 있는 그룹들이 그 바이트를 몫에 비례해 나눠 받는다. 읽을 것이 있는 그룹이 하나뿐이면 그 그룹이 다
///   받는다. 쉬던 그룹은 몫을 모아 두지 못한다.
/// - 한 바퀴에 소켓 하나는 버퍼 하나(64 KiB)까지만 읽는다. 그래서 몫은 읽을 소켓이 한 바퀴의 상한을 채울
///   만큼(8개) 넘을 때 작동하고, 바쁜 소켓이 그보다 적은 그룹은 몫보다 덜 받을 수 있다.
/// - 핸들러 호출에 걸린 시간은 재지 않는다. 그래서 바이트 하나에 드는 일이 무거운 그룹(TLS를 쓴다, 받은
///   것을 해석한다)은 몫보다 CPU를 더 쓴다.
/// - 보내기, 타이머, 메시지, 수락은 몫과 상관없이 전해진다.
///
/// # 시간이 매겨지는 곳
///
/// 시간이 매겨지는 것은 큐에서 꺼내 전한 일뿐이다.
///
/// - 핸들러가 등록한 소스의 `ready`와 `turn`은 그 소스의 그룹에 매겨진다.
/// - 소스 없이 만든 자리([`Context::create_token`](crate::Context::create_token))의 `turn`은 그 자리를
///   넣은 그룹에 매겨진다.
/// - 런타임의 리슨 소켓이 연결을 수락하는 일은 기본 그룹에 매겨진다. 수락한 연결을 그 스레드가 맡으면
///   [`Handler::accepted`](crate::Handler::accepted)가 그 자리에서 불리므로, 거기에 걸린 시간도 기본
///   그룹의 것이다. 핸들러가 그 연결을 어느 그룹에 등록하든 그렇다.
/// - 타이머([`Handler::timer`](crate::Handler::timer)), 메시지
///   ([`Handler::message`](crate::Handler::message)), 다른 스레드가 수락해서 맡긴 연결의 `accepted`는 어느
///   그룹에도 매겨지지 않고, 몫과 상관없이 전해진다. 여기서 시작하는 긴 일을 몫에 넣으려면, 그 일을 맡을
///   소스의 차례를 요청해([`Context::request_turn`](crate::Context::request_turn)) 그 차례에서 한다.
///
/// # 기본 그룹
///
/// [`Group::default`]는 스레드마다 처음부터 있는 기본 그룹이다. 처음 몫은 [`DEFAULT_SHARE`]이고, 없앨
/// 수 없다.
/// [`Context::register`](crate::Context::register)로 등록한 소스와 런타임의 리슨 소켓이 여기에 든다.
/// 기본 그룹의 번호는 모든 스레드에서 같다. 그룹을 만들지 않으면 모든 소스가 이 한 그룹에 있으므로
/// 나눌 것이 없다. 그런 스레드는 시간을 재지 않고 준비 이벤트를 큐에 넣지도 않는다
/// ([`Handler`](crate::Handler#그룹과-몫)).
///
/// # 죽은 번호
///
/// 그룹을 없애면([`Context::remove_group`](crate::Context::remove_group)) 번호는 죽는다. 같은 자리가
/// 다시 쓰여도 새 번호는 세대가 달라 옛 번호와 같지 않으므로, 죽은 번호로는 새 그룹을 건드리지 못한다.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Group(usize);

impl Group {
    fn new(slot: usize, generation: u32) -> Group {
        Group((generation as usize) << 32 | slot)
    }

    pub(crate) fn slot(self) -> usize {
        self.0 as u32 as usize
    }

    fn generation(self) -> u32 {
        (self.0 >> 32) as u32
    }
}

impl Default for Group {
    /// 기본 그룹.
    fn default() -> Group {
        Group::new(0, 0)
    }
}

struct State<T> {
    share: u32,
    // 이 그룹의 일에 매겨진 값을 몫으로 나눠 쌓은 것. 작을수록 먼저 일한다.
    vruntime: u64,
    // 이 그룹에 등록된 소스의 수.
    sources: usize,
    queue: VecDeque<T>,
}

struct Slot<T> {
    generation: u32,
    state: Option<State<T>>,
}

pub(crate) struct Shares<T> {
    slots: Vec<Slot<T>>,
    // 비어 있는 자리 번호.
    free: Vec<usize>,
    // 큐가 비지 않은 그룹의 (가상 시간, 자리 번호). 가장 작은 것이 맨 위다. `running`은 여기 없다.
    active: BinaryHeap<Reverse<(u64, usize)>>,
    // 마지막으로 일을 꺼낸 그룹의 자리 번호. 그 일의 값이 매겨지고 나서, 다음 일을 꺼낼 때 `active`로
    // 돌아간다.
    running: Option<usize>,
    // 마지막으로 일을 꺼낼 때의 가장 작은 가상 시간. 줄어들지 않는다.
    floor: u64,
    // 모든 그룹의 큐에 들어 있는 것의 수.
    queued: usize,
}

impl<T> Shares<T> {
    /// 기본 그룹 하나만 있는 상태.
    pub(crate) fn new() -> Shares<T> {
        let mut shares = Shares {
            slots: Vec::new(),
            free: Vec::new(),
            active: BinaryHeap::new(),
            running: None,
            floor: 0,
            queued: 0,
        };
        let default = shares.create(DEFAULT_SHARE).expect("share in range");
        debug_assert_eq!(default, Group::default());
        shares
    }

    /// 몫이 `share`인 그룹을 만든다. 몫이 범위(1~[`MAX_SHARE`]) 밖이면 `InvalidInput`이다.
    pub(crate) fn create(&mut self, share: u32) -> io::Result<Group> {
        check(share)?;
        let slot = self.free.pop().unwrap_or_else(|| {
            assert!(self.slots.len() < u32::MAX as usize, "too many groups");
            self.slots.push(Slot {
                generation: 0,
                state: None,
            });
            self.slots.len() - 1
        });
        self.slots[slot].state = Some(State {
            share,
            // 새 그룹도 쉬다가 일이 생긴 그룹과 같은 자리에서 시작한다(`push`가 맞춘다).
            vruntime: 0,
            sources: 0,
            queue: VecDeque::new(),
        });
        Ok(Group::new(slot, self.slots[slot].generation))
    }

    fn state(&self, group: Group) -> io::Result<&State<T>> {
        self.slots
            .get(group.slot())
            .filter(|slot| slot.generation == group.generation())
            .and_then(|slot| slot.state.as_ref())
            .ok_or_else(not_found)
    }

    fn state_mut(&mut self, group: Group) -> io::Result<&mut State<T>> {
        self.slots
            .get_mut(group.slot())
            .filter(|slot| slot.generation == group.generation())
            .and_then(|slot| slot.state.as_mut())
            .ok_or_else(not_found)
    }

    /// 그룹의 몫을 바꾼다. 이 뒤에 매기는 값부터 새 몫으로 나눈다. 죽은 번호면 `NotFound`, 몫이 범위
    /// 밖이면 `InvalidInput`이고, 어느 쪽이든 아무것도 바꾸지 않는다.
    pub(crate) fn set_share(&mut self, group: Group, share: u32) -> io::Result<()> {
        let state = self.state_mut(group)?;
        check(share)?;
        state.share = share;
        Ok(())
    }

    /// 그룹을 없앤다. 죽은 번호면 `NotFound`, 기본 그룹이면 `InvalidInput`, 등록된 소스가 남아 있으면
    /// `ResourceBusy`이고, 어느 쪽이든 아무것도 바꾸지 않는다.
    ///
    /// 큐에 남은 것은 버린다. 등록된 소스가 없으니 남은 것은 모두 이미 해제된 등록의 것이다.
    pub(crate) fn remove(&mut self, group: Group) -> io::Result<()> {
        let state = self.state(group)?;
        let (sources, queued) = (state.sources, state.queue.len());
        if group == Group::default() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the default group cannot be removed",
            ));
        }
        if sources > 0 {
            return Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "group still has registered sources",
            ));
        }
        let slot = group.slot();
        self.queued -= queued;
        if self.running == Some(slot) {
            self.running = None;
        } else if queued > 0 {
            self.active.retain(|&Reverse((_, active))| active != slot);
        }
        self.slots[slot].state = None;
        self.slots[slot].generation = self.slots[slot].generation.wrapping_add(1);
        self.free.push(slot);
        Ok(())
    }

    /// 그룹에 소스 하나가 등록됐다. 죽은 번호면 `NotFound`다.
    pub(crate) fn join(&mut self, group: Group) -> io::Result<()> {
        self.state_mut(group)?.sources += 1;
        Ok(())
    }

    /// 그룹에서 소스 하나의 등록이 풀렸다.
    pub(crate) fn leave(&mut self, group: Group) {
        let state = self.state_mut(group).expect("a source's group is alive");
        state.sources -= 1;
    }

    /// 그룹의 큐 뒤에 넣는다. 그룹은 살아 있어야 한다.
    pub(crate) fn push(&mut self, group: Group, item: T) {
        let (slot, floor) = (group.slot(), self.floor);
        let idle = self.running != Some(slot);
        let state = self
            .state_mut(group)
            .expect("a queued source's group is alive");
        let activated = idle && state.queue.is_empty();
        state.queue.push_back(item);
        if activated {
            // 쉬는 동안 다른 그룹이 일한 만큼을 몫으로 모아 두지 못하게 한다.
            state.vruntime = state.vruntime.max(floor);
            let key = Reverse((state.vruntime, slot));
            self.active.push(key);
        }
        self.queued += 1;
    }

    /// 다음 일을 꺼낸다: 큐가 비지 않은 그룹 가운데 가상 시간이 가장 작은 그룹의 맨 앞. 가상 시간이
    /// 같으면 자리 번호가 작은 그룹이다. 큐에 들어간 것이 없으면 `None`이다.
    ///
    /// 이 뒤에 부르는 [`charge`](Shares::charge)는 이 그룹에 매겨진다.
    pub(crate) fn pop(&mut self) -> Option<T> {
        // 앞서 일한 그룹의 큐에 남은 것이 있으면, 값이 매겨진 가상 시간으로 다른 그룹들과 다시 견준다.
        let waiting = self.running.take().and_then(|slot| {
            let state = self.slots[slot].state.as_ref().expect("running group");
            (!state.queue.is_empty()).then_some((state.vruntime, slot))
        });
        let (vruntime, slot) = match (waiting, self.active.peek_mut()) {
            // 더 작은 그룹이 있다. 그 그룹을 꺼내고 그 자리에 앞서 일한 그룹을 넣는다.
            (Some(key), Some(mut top)) if top.0 < key => {
                std::mem::replace(&mut *top, Reverse(key)).0
            }
            // 앞서 일한 그룹이 여전히 가장 작다. 일이 있는 그룹이 하나뿐이면 늘 이쪽이고, 힙을 건드리지
            // 않는다.
            (Some(key), _) => key,
            (None, Some(top)) => PeekMut::pop(top).0,
            (None, None) => return None,
        };
        self.floor = vruntime;
        self.running = Some(slot);
        self.queued -= 1;
        let state = self.slots[slot].state.as_mut().expect("active group");
        state.queue.pop_front()
    }

    /// 방금 꺼낸 일에 든 값을 그 일의 그룹에 매긴다. 그 그룹이 그사이 없어졌으면 아무 일도 하지 않는다.
    pub(crate) fn charge(&mut self, cost: u64) {
        let Some(state) = self
            .running
            .and_then(|slot| self.slots[slot].state.as_mut())
        else {
            return;
        };
        // 몫이 클수록 가상 시간이 천천히 간다. 몫이 가장 큰 그룹의 가상 시간이 값 그대로다. 값이 0으로
        // 재져도(시계가 그만큼 잘지 않다) 가상 시간은 나아가게 해서, 한 그룹만 거듭 골라지지 않게 한다.
        let scaled = cost.saturating_mul(u64::from(MAX_SHARE)) / u64::from(state.share);
        let scaled = scaled.max(1);
        if let Some(vruntime) = state.vruntime.checked_add(scaled) {
            state.vruntime = vruntime;
            return;
        }
        // 가상 시간이 u64를 넘는다. 모든 그룹의 가상 시간을 `floor`만큼 당겨 자리를 만든다. 그룹
        // 사이의 차이는 그대로다. `floor`보다 작던 그룹은 0이 되는데, 큐가 빈 그룹뿐이고 일이 생기면
        // 어차피 `floor`에 맞춰진다.
        let floor = std::mem::take(&mut self.floor);
        for state in self.slots.iter_mut().filter_map(|slot| slot.state.as_mut()) {
            state.vruntime = state.vruntime.saturating_sub(floor);
        }
        self.active = std::mem::take(&mut self.active)
            .into_iter()
            .map(|Reverse((vruntime, slot))| Reverse((vruntime.saturating_sub(floor), slot)))
            .collect();
        let state = self
            .running
            .and_then(|slot| self.slots[slot].state.as_mut());
        let state = state.expect("running group");
        state.vruntime = state.vruntime.saturating_add(scaled);
    }

    /// 모든 그룹의 큐에 들어 있는 것의 수.
    pub(crate) fn queued(&self) -> usize {
        self.queued
    }

    /// 살아 있는 그룹의 수. 기본 그룹이 있으므로 1 이상이다.
    pub(crate) fn groups(&self) -> usize {
        self.slots.len() - self.free.len()
    }
}

fn check(share: u32) -> io::Result<()> {
    if (1..=MAX_SHARE).contains(&share) {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "share must be between 1 and 10000",
    ))
}

fn not_found() -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, "group does not exist")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::ErrorKind;

    // 그룹 하나의 일: 큐에 들어가는 것은 그룹의 순번이고, 일 하나의 값은 `cost`다.
    struct Load {
        group: Group,
        share: u32,
        cost: u64,
    }

    fn load(shares: &mut Shares<usize>, share: u32, cost: u64) -> Load {
        let group = shares.create(share).unwrap();
        Load { group, share, cost }
    }

    // 늘 일이 있는 그룹들을 `picks`번 돌리고 그룹별로 매겨진 값을 돌려준다. 꺼낸 일은 값을 매긴 뒤
    // 다시 큐에 넣는다. 일을 하나 돌릴 때마다, 어느 그룹도 다른 그룹보다 제 몫에 견주어 자기 일 하나의
    // 값보다 더 앞서 있지 않은지 본다.
    fn run(shares: &mut Shares<usize>, loads: &[Load], picks: usize) -> Vec<u64> {
        let mut got = vec![0_u64; loads.len()];
        for _ in 0..picks {
            let at = shares.pop().expect("every group has work");
            shares.charge(loads[at].cost);
            got[at] += loads[at].cost;
            shares.push(loads[at].group, at);
            for i in 0..loads.len() {
                for j in 0..loads.len() {
                    // got_i / share_i <= got_j / share_j + cost_i / share_i
                    let (share_i, share_j) =
                        (u128::from(loads[i].share), u128::from(loads[j].share));
                    let ahead = u128::from(got[i]) * share_j;
                    let limit = u128::from(got[j]) * share_i + u128::from(loads[i].cost) * share_j;
                    assert!(ahead <= limit, "group {i} ran ahead of group {j}");
                }
            }
        }
        got
    }

    // 그룹마다 일을 하나씩 큐에 넣어 시작한다.
    fn start(shares: &mut Shares<usize>, loads: &[Load]) {
        for (at, load) in loads.iter().enumerate() {
            shares.push(load.group, at);
        }
    }

    // 전체에서 차지한 비율.
    fn fractions(got: &[u64]) -> Vec<f64> {
        let total: u64 = got.iter().sum();
        got.iter().map(|&got| got as f64 / total as f64).collect()
    }

    fn assert_close(got: f64, want: f64) {
        assert!((got - want).abs() < 0.01, "got {got}, want {want}");
    }

    #[test]
    fn equal_shares_split_the_cost_evenly_whatever_one_item_costs() {
        let mut shares = Shares::new();
        // 한쪽은 일 하나가 64배 무겁다. 횟수가 아니라 값이 반반이어야 한다.
        let loads = [
            load(&mut shares, 100, 64_000),
            load(&mut shares, 100, 1_000),
        ];
        start(&mut shares, &loads);
        let got = run(&mut shares, &loads, 10_000);
        let fractions = fractions(&got);
        assert_close(fractions[0], 0.5);
        assert_close(fractions[1], 0.5);
    }

    #[test]
    fn shares_one_to_three_split_the_cost_one_to_three() {
        let mut shares = Shares::new();
        let loads = [
            load(&mut shares, 100, 30_000),
            load(&mut shares, 300, 30_000),
        ];
        start(&mut shares, &loads);
        let got = run(&mut shares, &loads, 10_000);
        let fractions = fractions(&got);
        assert_close(fractions[0], 0.25);
        assert_close(fractions[1], 0.75);
    }

    #[test]
    fn three_groups_split_the_cost_by_their_shares() {
        let mut shares = Shares::new();
        let loads = [
            load(&mut shares, 100, 5_000),
            load(&mut shares, 200, 40_000),
            load(&mut shares, 500, 1_000),
        ];
        start(&mut shares, &loads);
        let got = run(&mut shares, &loads, 30_000);
        let fractions = fractions(&got);
        assert_close(fractions[0], 0.125);
        assert_close(fractions[1], 0.25);
        assert_close(fractions[2], 0.625);
    }

    #[test]
    fn group_alone_gets_everything_whatever_its_share() {
        let mut shares = Shares::new();
        // 몫이 가장 작은 그룹과 가장 큰 그룹.
        let small = load(&mut shares, 1, 1_000);
        let large = load(&mut shares, MAX_SHARE, 1_000);
        // 몫이 큰 그룹에 일이 없는 동안에는 작은 그룹이 다 쓴다.
        shares.push(small.group, 0);
        for _ in 0..1_000 {
            assert_eq!(shares.pop(), Some(0));
            shares.charge(small.cost);
            shares.push(small.group, 0);
        }
        // 큰 그룹에 일이 생기면 몫대로 나눈다. 1:10000이라 작은 그룹은 거의 돌지 못한다.
        shares.push(large.group, 1);
        let mut small_ran = 0;
        for _ in 0..1_000 {
            let at = shares.pop().unwrap();
            shares.charge(1_000);
            small_ran += usize::from(at == 0);
            shares.push([small.group, large.group][at], at);
        }
        assert!(small_ran <= 1, "the small group ran {small_ran} times");
        // 큰 그룹의 일이 끝나면 작은 그룹이 다시 다 쓴다. 큐에는 두 그룹의 일이 하나씩 남아 있다.
        let mut left = [shares.pop().unwrap(), shares.pop().unwrap()];
        left.sort();
        assert_eq!(left, [0, 1]);
        shares.push(small.group, 0);
        for _ in 0..1_000 {
            assert_eq!(shares.pop(), Some(0));
            shares.charge(small.cost);
            shares.push(small.group, 0);
        }
    }

    #[test]
    fn idle_group_hoards_no_credit() {
        let mut shares = Shares::new();
        let loads = [load(&mut shares, 100, 1_000), load(&mut shares, 100, 1_000)];
        // 한 그룹만 오래 일한다. 다른 그룹은 그동안 일이 없다.
        shares.push(loads[0].group, 0);
        for _ in 0..1_000_000 {
            assert_eq!(shares.pop(), Some(0));
            shares.charge(loads[0].cost);
            shares.push(loads[0].group, 0);
        }
        // 쉬던 그룹에 일이 생긴다. 쉰 만큼을 몰아 쓰지 못하고, 그때부터 반씩 나눈다. `run`은 일을
        // 하나 돌릴 때마다 어느 쪽도 일 하나보다 더 앞서지 않는지 본다.
        shares.push(loads[1].group, 1);
        let got = run(&mut shares, &loads, 1_000);
        assert_eq!(got, [500_000, 500_000]);
    }

    #[test]
    fn overdrawn_group_does_not_shed_its_debt_by_going_idle() {
        let mut shares = Shares::new();
        let heavy = shares.create(100).unwrap();
        let light = shares.create(100).unwrap();
        shares.push(heavy, 0);
        shares.push(light, 1);
        // 무거운 일 하나가 가벼운 일 100개만큼 든다. 그 일이 끝나고 무거운 그룹의 줄은 빈다.
        assert_eq!(shares.pop(), Some(0));
        shares.charge(100_000);
        // 무거운 그룹에 곧바로 다시 일이 생겨도, 가벼운 그룹이 그만큼 쓸 때까지는 가벼운 그룹이 돈다.
        for _ in 0..100 {
            assert_eq!(shares.pop(), Some(1));
            shares.charge(1_000);
            shares.push(light, 1);
            if shares.queued() == 1 {
                shares.push(heavy, 0);
            }
        }
        // 이제 둘이 같은 만큼 썼다. 가상 시간이 같으면 자리 번호가 작은 그룹이 먼저다.
        assert_eq!(shares.pop(), Some(0));
    }

    #[test]
    fn work_that_costs_nothing_does_not_starve_another_group() {
        let mut shares = Shares::new();
        let first = shares.create(100).unwrap();
        let second = shares.create(100).unwrap();
        shares.push(first, 0);
        shares.push(second, 1);
        // 시계가 잘지 않아 값이 늘 0으로 재졌다. 그래도 두 그룹이 번갈아 돈다.
        for round in 0..100 {
            let at = shares.pop().unwrap();
            assert_eq!(at, round % 2);
            shares.charge(0);
            shares.push([first, second][at], at);
        }
    }

    #[test]
    fn share_change_takes_effect_from_then_on() {
        let mut shares = Shares::new();
        let mut loads = [
            load(&mut shares, 100, 30_000),
            load(&mut shares, 100, 30_000),
        ];
        start(&mut shares, &loads);
        let got = run(&mut shares, &loads, 10_000);
        assert_close(fractions(&got)[1], 0.5);

        shares.set_share(loads[1].group, 300).unwrap();
        loads[1].share = 300;
        let got = run(&mut shares, &loads, 10_000);
        assert_close(fractions(&got)[1], 0.75);
    }

    #[test]
    fn items_of_one_group_leave_in_the_order_they_came() {
        let mut shares = Shares::new();
        let group = Group::default();
        for item in [3, 1, 2] {
            shares.push(group, item);
        }
        assert_eq!(shares.queued(), 3);
        assert_eq!(shares.pop(), Some(3));
        shares.charge(1_000);
        // 다시 큐에 들어간 것은 먼저 들어 있던 것들 뒤로 간다.
        shares.push(group, 3);
        assert_eq!(shares.pop(), Some(1));
        assert_eq!(shares.pop(), Some(2));
        assert_eq!(shares.pop(), Some(3));
        assert_eq!(shares.pop(), None);
        assert_eq!(shares.queued(), 0);
    }

    #[test]
    fn group_with_sources_is_not_removed_and_keeps_its_queue() {
        let mut shares = Shares::new();
        let group = shares.create(100).unwrap();
        shares.join(group).unwrap();
        shares.push(group, 7);

        let refused = shares.remove(group).unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::ResourceBusy);
        // 거절된 뒤에도 그룹과 큐에 들어간 일은 그대로다.
        assert_eq!(shares.queued(), 1);
        assert_eq!(shares.pop(), Some(7));
        shares.charge(1_000);
        assert_eq!(shares.groups(), 2);

        let refused = shares.remove(Group::default()).unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::InvalidInput);
        shares.push(Group::default(), 1);
        assert_eq!(shares.pop(), Some(1));
    }

    #[test]
    fn removed_group_drops_its_queue_and_its_id_is_dead() {
        let mut shares = Shares::new();
        let group = shares.create(100).unwrap();
        // 소스가 큐에 들어간 채로 등록이 해제됐다. 큐에는 그 번호가 남아 있다.
        shares.join(group).unwrap();
        shares.push(group, 7);
        shares.push(group, 8);
        shares.leave(group);
        shares.push(Group::default(), 1);

        shares.remove(group).unwrap();
        assert_eq!(shares.queued(), 1);
        assert_eq!(shares.groups(), 1);
        for result in [
            shares.remove(group),
            shares.set_share(group, 100),
            shares.join(group),
        ] {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::NotFound);
        }

        // 같은 자리를 다시 쓴 새 그룹은 옛 번호와 같지 않고, 옛 그룹의 큐를 물려받지 않는다.
        let reused = shares.create(100).unwrap();
        assert_ne!(reused, group);
        shares.push(reused, 9);
        assert_eq!(shares.pop(), Some(1));
        assert_eq!(shares.pop(), Some(9));
        assert_eq!(shares.pop(), None);
    }

    #[test]
    fn group_removed_while_its_item_runs_is_not_charged() {
        let mut shares = Shares::new();
        let group = shares.create(100).unwrap();
        shares.push(group, 7);
        shares.push(Group::default(), 1);
        // 가상 시간이 같으면 자리 번호가 작은 기본 그룹이 먼저다.
        assert_eq!(shares.pop(), Some(1));
        shares.charge(1_000);
        assert_eq!(shares.pop(), Some(7));
        // 그 일을 돌리던 핸들러가 그룹을 없앴다. 같은 자리에 새 그룹이 생겨도 그 일의 값은 새 그룹에
        // 매겨지지 않는다. 매겨졌다면 새 그룹은 기본 그룹과 같은 만큼 쓴 것이 되어 기본 그룹 뒤에 돈다.
        shares.remove(group).unwrap();
        let reused = shares.create(100).unwrap();
        shares.charge(1_000);
        shares.push(Group::default(), 1);
        shares.push(reused, 9);
        assert_eq!(shares.pop(), Some(9));
        assert_eq!(shares.pop(), Some(1));
        assert_eq!(shares.pop(), None);
    }

    #[test]
    fn share_outside_the_range_is_refused() {
        let mut shares = Shares::<usize>::new();
        for share in [0, MAX_SHARE + 1, u32::MAX] {
            assert_eq!(
                shares.create(share).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
            let refused = shares.set_share(Group::default(), share).unwrap_err();
            assert_eq!(refused.kind(), ErrorKind::InvalidInput);
        }
        // 거절된 뒤에 만든 그룹이 첫 그룹이다. 거절은 자리를 쓰지 않았다.
        let lowest = shares.create(1).unwrap();
        let highest = shares.create(MAX_SHARE).unwrap();
        assert_eq!((lowest.slot(), highest.slot()), (1, 2));
        shares.set_share(Group::default(), MAX_SHARE).unwrap();
    }

    #[test]
    fn virtual_time_overflow_keeps_the_distance_between_groups() {
        let mut shares = Shares::new();
        // 몫이 1이면 가상 시간이 값의 10000배로 간다. `edge`만큼 쓰면 u64의 끝에 닿는다.
        let edge = u64::MAX / u64::from(MAX_SHARE);
        let first = shares.create(1).unwrap();
        let second = shares.create(1).unwrap();
        shares.push(first, 0);
        shares.push(second, 1);
        // 두 그룹을 u64의 끝 가까이로 보낸다. 첫 그룹이 1만큼 더 썼다.
        assert_eq!(shares.pop(), Some(0));
        shares.charge(edge - 1);
        shares.push(first, 0);
        assert_eq!(shares.pop(), Some(1));
        shares.charge(edge - 2);
        shares.push(second, 1);
        // 덜 쓴 둘째 그룹이 돌고, 그 값으로 가상 시간이 넘친다. 이제 둘째가 9만큼 더 썼다.
        assert_eq!(shares.pop(), Some(1));
        shares.charge(10);
        shares.push(second, 1);
        // 넘친 뒤에도 차이는 그대로여서, 첫 그룹이 9를 채울 때까지 돈다.
        for _ in 0..3 {
            assert_eq!(shares.pop(), Some(0));
            shares.charge(3);
            shares.push(first, 0);
        }
        // 같아졌다. 자리 번호가 작은 첫 그룹이 한 번 더 돌고, 그 뒤에 둘째다.
        assert_eq!(shares.pop(), Some(0));
        shares.charge(3);
        shares.push(first, 0);
        assert_eq!(shares.pop(), Some(1));
        // 쉬다가 일이 생긴 그룹은 넘친 뒤에도 몫을 몰아 쓰지 못한다. 한 번 돌고 나면 덜 쓴 그룹에
        // 차례가 간다.
        shares.set_share(Group::default(), 1).unwrap();
        shares.push(Group::default(), 2);
        shares.charge(10);
        shares.push(second, 1);
        assert_eq!(shares.pop(), Some(2));
        shares.charge(10);
        shares.push(Group::default(), 2);
        assert_eq!(shares.pop(), Some(0));
    }
}
