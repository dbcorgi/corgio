//! 완료 방식의 그룹과 받기 흐름: 소켓이 든 그룹, 그룹마다 받기가 걸린 소켓 수(흐름 수), 흐름 있는 그룹 수,
//! 그리고 흐름 있는 그룹이 둘 이상일 때 한 바퀴의 받기를 그룹의 몫대로 나누는 큐. 입출력은 하지 않는다.
//!
//! 몫은 받은 바이트로 센다. 받기 하나를 [`Shares`]에서 꺼내 읽고, 읽은 바이트를 그 그룹에 매긴다. 한 바퀴에
//! 내주는 바이트는 [`R`]까지이고, 받기 하나가 읽는 바이트는 [`G`]까지다.
//!
//! 흐름 있는 그룹이 하나 이하이면 나눌 것이 없으므로 받기는 큐를 거치지 않는다. 그룹을 몇 개 만들었는지가
//! 아니라 받기가 걸린 그룹이 몇 개인지로 센다. 그래서 대상 하나에 그룹 하나를 둔 프록시는 큐를 거치지 않는다.

use crate::completion::Sock;
use crate::shares::{Group, Shares};
use std::io;

/// 몫을 나누는 바퀴에서 받기 하나가 읽는 바이트의 상한.
pub(crate) const G: usize = 64 * 1024;

/// 몫을 나누는 바퀴 하나에 내주는 바이트. 마지막 받기 하나만큼 넘을 수 있다.
pub(crate) const R: usize = 512 * 1024;

pub(crate) struct Flows {
    shares: Shares<Sock>,
    // 그룹 자리 번호마다 받기가 걸린 소켓 수.
    flows: Vec<usize>,
    // 받기가 걸린 소켓이 하나라도 있는 그룹 수.
    active: usize,
    // 이번 바퀴에 남은 바이트.
    left: usize,
}

impl Flows {
    /// 기본 그룹 하나만 있고 흐름은 없는 상태.
    pub(crate) fn new() -> Flows {
        Flows {
            shares: Shares::new(),
            flows: vec![0],
            active: 0,
            left: 0,
        }
    }

    /// 몫이 `share`인 그룹을 만든다. 몫이 범위 밖이면 `InvalidInput`이다.
    pub(crate) fn create(&mut self, share: u32) -> io::Result<Group> {
        let group = self.shares.create(share)?;
        if self.flows.len() <= group.slot() {
            self.flows.resize(group.slot() + 1, 0);
        }
        Ok(group)
    }

    /// 그룹의 몫을 바꾼다([`Shares::set_share`]).
    pub(crate) fn set_share(&mut self, group: Group, share: u32) -> io::Result<()> {
        self.shares.set_share(group, share)
    }

    /// 그룹을 없앤다([`Shares::remove`]). 소켓이 남은 그룹은 `ResourceBusy`이므로, 없애는 그룹의 흐름 수는
    /// 0이다.
    pub(crate) fn remove(&mut self, group: Group) -> io::Result<()> {
        self.shares.remove(group)?;
        debug_assert_eq!(self.flows[group.slot()], 0);
        Ok(())
    }

    /// 소켓 하나가 그룹에 들었다. 죽은 번호면 `NotFound`다.
    pub(crate) fn join(&mut self, group: Group) -> io::Result<()> {
        self.shares.join(group)
    }

    /// 소켓 하나가 그룹에서 나갔다.
    pub(crate) fn leave(&mut self, group: Group) {
        self.shares.leave(group);
    }

    /// 그룹의 소켓 하나에 받기가 걸렸다.
    pub(crate) fn start(&mut self, group: Group) {
        let flows = &mut self.flows[group.slot()];
        *flows += 1;
        if *flows == 1 {
            self.active += 1;
        }
    }

    /// 그룹의 소켓 하나의 받기가 끝났다. 받기 하나에 꼭 한 번 부른다.
    pub(crate) fn end(&mut self, group: Group) {
        let flows = &mut self.flows[group.slot()];
        debug_assert!(*flows > 0, "a receive ended twice");
        *flows -= 1;
        if *flows == 0 {
            self.active -= 1;
        }
    }

    /// 흐름 있는 그룹이 둘 이상이라 받기를 몫대로 나누는가.
    pub(crate) fn shared(&self) -> bool {
        self.active >= 2
    }

    /// 읽을 소켓을 그 그룹의 큐 뒤에 넣는다.
    pub(crate) fn push(&mut self, group: Group, sock: Sock) {
        self.shares.push(group, sock);
    }

    /// 그룹 큐에 남은 소켓 수.
    pub(crate) fn queued(&self) -> usize {
        self.shares.queued()
    }

    /// 몫을 나누는 바퀴를 시작한다. 이번 바퀴에 [`R`]바이트를 내준다.
    pub(crate) fn begin_round(&mut self) {
        self.left = R;
    }

    /// 이번 바퀴에 읽을 다음 소켓. 내줄 바이트가 남지 않았거나 큐가 비었으면 `None`이다. 꺼낸 소켓을 읽었으면
    /// [`charge`](Flows::charge)를 부르고, 읽지 않고 건너뛰면 부르지 않는다.
    pub(crate) fn next(&mut self) -> Option<Sock> {
        if self.left == 0 {
            return None;
        }
        self.shares.pop()
    }

    /// 방금 꺼낸 소켓에서 읽은 바이트를 그 그룹에 매기고 이번 바퀴의 남은 바이트에서 뺀다. 0바이트(읽을 것이
    /// 없었다, EOF, 오류)도 1로 친다.
    pub(crate) fn charge(&mut self, bytes: usize) {
        self.shares.charge(bytes as u64);
        self.left = self.left.saturating_sub(bytes.max(1));
    }

    /// 그룹 큐에 남은 소켓을 모두 꺼내(매기지 않는다) 꺼낸 순서대로 `into` 뒤에 붙인다.
    pub(crate) fn drain(&mut self, into: &mut Vec<Sock>) {
        while let Some(sock) = self.shares.pop() {
            into.push(sock);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::slab::Slab;

    // 서로 다른 소켓 번호 `n`개.
    fn socks(n: usize) -> Vec<Sock> {
        let mut slab = Slab::new();
        (0..n).map(|_| Sock::from_key(slab.insert(()))).collect()
    }

    // 이 테스트가 잡는 결함: 0↔1 전이가 아니라 흐름마다 F를 올리고 내림, 그룹이 아니라 소켓 단위로 셈.
    #[test]
    fn groups_with_a_flow_are_counted_once_each() {
        let mut flows = Flows::new();
        let (g1, g2) = (flows.create(100).unwrap(), flows.create(100).unwrap());
        assert_eq!(flows.active, 0);
        flows.start(g1);
        assert_eq!(flows.active, 1);
        assert!(!flows.shared());
        // 같은 그룹의 둘째 흐름은 F를 바꾸지 않는다.
        flows.start(g1);
        assert_eq!(flows.active, 1);
        assert!(!flows.shared());
        flows.start(g2);
        assert_eq!(flows.active, 2);
        assert!(flows.shared());
        // g1에 흐름이 하나 남아 있다.
        flows.end(g1);
        assert_eq!(flows.active, 2);
        flows.end(g2);
        assert_eq!(flows.active, 1);
        assert!(!flows.shared());
        flows.end(g1);
        assert_eq!(flows.active, 0);
    }

    // 이 테스트가 잡는 결함: 바퀴에 R을 걸지 않음, 남은 몫을 바이트가 아니라 꺼낸 수로 깎음.
    #[test]
    fn a_round_hands_out_at_most_r_bytes() {
        let mut flows = Flows::new();
        let (g1, g2) = (flows.create(100).unwrap(), flows.create(300).unwrap());
        let all = socks(100);
        for (at, &sock) in all.iter().enumerate() {
            flows.push(if at % 2 == 0 { g1 } else { g2 }, sock);
        }
        flows.begin_round();
        let mut popped = 0;
        while flows.next().is_some() {
            popped += 1;
            flows.charge(G);
        }
        assert_eq!(popped, R.div_ceil(G));
        assert_eq!(flows.queued(), all.len() - popped);
    }

    // 이 테스트가 잡는 결함: 매긴 바이트가 꺼낸 그룹이 아닌 다른 그룹에 매겨짐.
    #[test]
    fn bytes_are_divided_by_share() {
        let mut flows = Flows::new();
        let (g1, g3) = (flows.create(100).unwrap(), flows.create(300).unwrap());
        let mut group_of = std::collections::HashMap::new();
        for (at, sock) in socks(8).into_iter().enumerate() {
            let group = if at < 4 { g1 } else { g3 };
            group_of.insert(sock, group);
            flows.push(group, sock);
        }
        // 두 그룹이 늘 큐에 있도록, 꺼낸 소켓을 매긴 뒤 다시 넣는다. 바퀴의 상한은 여기서 보지 않는다.
        let mut bytes = [0usize; 2];
        for _ in 0..400 {
            flows.begin_round();
            let sock = flows.next().unwrap();
            flows.charge(G);
            let group = group_of[&sock];
            bytes[usize::from(group == g3)] += G;
            flows.push(group, sock);
        }
        // 1:3이면 400번 가운데 100번과 300번이다. 고르는 차례가 결정적이므로 한 번 차이까지만 둔다.
        let ones = bytes[0] / G;
        assert!((99..=101).contains(&ones), "{bytes:?}");
    }

    // 이 테스트가 잡는 결함: 몫을 나누다가 나누지 않게 될 때 그룹 큐에 남은 소켓을 잃음.
    #[test]
    fn draining_returns_every_queued_socket() {
        let mut flows = Flows::new();
        let (g1, g2) = (flows.create(100).unwrap(), flows.create(100).unwrap());
        flows.start(g1);
        flows.start(g2);
        let all = socks(30);
        for (at, &sock) in all.iter().enumerate() {
            flows.push(if at % 3 == 0 { g1 } else { g2 }, sock);
        }
        flows.begin_round();
        let mut popped = Vec::new();
        for _ in 0..R / G {
            popped.push(flows.next().unwrap());
            flows.charge(G);
        }
        let left = flows.queued();
        assert_eq!(left, all.len() - R / G);
        // g2의 흐름이 끝나 나누지 않게 됐다. 다음 바퀴 처음에 남은 것을 모두 꺼낸다.
        flows.end(g2);
        assert!(!flows.shared());
        let mut drained = Vec::new();
        flows.drain(&mut drained);
        assert_eq!(drained.len(), left);
        assert_eq!(flows.queued(), 0);
        let mut expected: Vec<Sock> = all
            .iter()
            .copied()
            .filter(|sock| !popped.contains(sock))
            .collect();
        let mut got = drained;
        expected.sort_by_key(|sock| sock.key().as_usize());
        got.sort_by_key(|sock| sock.key().as_usize());
        assert_eq!(got, expected);
    }
}
