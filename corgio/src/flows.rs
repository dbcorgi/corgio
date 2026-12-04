//! Completion-based groups and receive flows: the group each socket is in, the number of sockets with a receive
//! pending per group (the flow count), the number of groups with flow, and the queue that splits a round's
//! receives by the groups' shares when two or more groups have flow. It does no I/O.
//!
//! Shares are counted in received bytes. A receive is taken from [`Shares`] and read, and the bytes read are
//! charged to its group. A round hands out up to [`R`] bytes, and one receive reads up to the bytes left in that
//! round rounded up to the buffer size (`poll::socks`).
//!
//! What goes into the queue differs by path. The poll path puts in the sockets to read (`Flows<Sock>`), and the
//! io_uring path puts in the numbers of the group buffer rings to fill (`Flows<u16>`, bgid). The io_uring path
//! charges the buffer size to the group each time it fills one buffer into the ring (a round newly fills at most
//! `R / buffer size` buffers across all groups).
//!
//! With one group with flow or none, there is nothing to split, so receives do not go through the queue. It
//! counts how many groups have receives armed, not how many groups were created. So a proxy with one group
//! per target does not go through the queue.

use crate::shares::{Group, Shares};
use crate::sock::Sock;
use std::io;

/// The bytes handed out in one round that divides by share. It can be exceeded by one last receive. It is also
/// the upper bound of the buffer size and of the bytes read at once (`buf::Sizes`).
pub(crate) const R: usize = 512 * 1024;

pub(crate) struct Flows<T = Sock> {
    shares: Shares<T>,
    // The number of sockets with a receive armed, per group slot number.
    flows: Vec<usize>,
    // The number of groups with at least one socket with a receive armed.
    active: usize,
    // The sum of the shares of the groups with flow.
    active_share: u64,
    // The sum of the shares of the groups with flow dropped, or the share of such a group changed (group limits
    // may have risen). Groups at the limit must be checked again.
    limit_rose: bool,
    // The bytes left in this round.
    left: usize,
}

impl<T> Flows<T> {
    /// A state with only the default group and no flow.
    pub(crate) fn new() -> Flows<T> {
        Flows {
            shares: Shares::new(),
            flows: vec![0],
            active: 0,
            active_share: 0,
            limit_rose: false,
            left: 0,
        }
    }

    /// Creates a group whose share is `share`. `InvalidInput` if the share is out of range.
    pub(crate) fn create(&mut self, share: u32) -> io::Result<Group> {
        let group = self.shares.create(share)?;
        if self.flows.len() <= group.slot() {
            self.flows.resize(group.slot() + 1, 0);
        }
        Ok(group)
    }

    /// Changes a group's share ([`Shares::set_share`]). For a group with receives, the limits change, so groups
    /// at the limit are checked again (whether the share grew or shrank is not distinguished; checking again does
    /// no harm).
    pub(crate) fn set_share(&mut self, group: Group, share: u32) -> io::Result<()> {
        let old = self.shares.share(group)?;
        self.shares.set_share(group, share)?;
        if self.flows[group.slot()] > 0 {
            self.active_share = self.active_share - u64::from(old) + u64::from(share);
            self.limit_rose = true;
        }
        Ok(())
    }

    /// Removes a group ([`Shares::remove`]). A group with sockets left is `ResourceBusy`, so the flow count of a
    /// group being removed is 0.
    pub(crate) fn remove(&mut self, group: Group) -> io::Result<()> {
        self.shares.remove(group)?;
        debug_assert_eq!(self.flows[group.slot()], 0);
        self.limit_rose = true;
        Ok(())
    }

    /// A socket joined the group. `NotFound` for a dead number.
    pub(crate) fn join(&mut self, group: Group) -> io::Result<()> {
        self.shares.join(group)
    }

    /// A socket left the group.
    pub(crate) fn leave(&mut self, group: Group) {
        self.shares.leave(group);
    }

    /// A receive was armed on a socket of the group.
    pub(crate) fn start(&mut self, group: Group) {
        let flows = &mut self.flows[group.slot()];
        *flows += 1;
        if *flows == 1 {
            self.active += 1;
            self.active_share += u64::from(self.shares.share(group).expect("a live group"));
        }
    }

    /// The receive of a socket of the group ended. Called exactly once per receive.
    pub(crate) fn end(&mut self, group: Group) {
        let flows = &mut self.flows[group.slot()];
        debug_assert!(*flows > 0, "a receive ended twice");
        *flows -= 1;
        if *flows == 0 {
            self.active -= 1;
            self.active_share -= u64::from(self.shares.share(group).expect("a live group"));
            self.limit_rose = true;
        }
    }

    /// Whether group limits rose since last time.
    pub(crate) fn limit_rose(&self) -> bool {
        self.limit_rose
    }

    /// Takes (clears) the mark that limits rose.
    pub(crate) fn take_limit_rose(&mut self) -> bool {
        std::mem::take(&mut self.limit_rose)
    }

    /// Whether two or more groups have flow, so receives are split by share.
    pub(crate) fn shared(&self) -> bool {
        self.active >= 2
    }

    /// The limit on the number of buffers a group can hold at once through receives: `count` buffers split by the
    /// shares of the groups with flow, at least 1. `count` if only one group has flow. For a group without flow,
    /// it is the limit it would get if it armed a receive now. `NotFound` for a dead number.
    pub(crate) fn limit(&self, group: Group, count: usize) -> io::Result<usize> {
        let share = u64::from(self.shares.share(group)?);
        let total = if self.flows[group.slot()] > 0 {
            self.active_share
        } else {
            self.active_share + share
        };
        Ok(((count as u64 * share / total) as usize).max(1))
    }

    /// Puts a socket to read at the back of its group's queue.
    pub(crate) fn push(&mut self, group: Group, item: T) {
        self.shares.push(group, item);
    }

    /// The number of sockets left in the group queues.
    pub(crate) fn queued(&self) -> usize {
        self.shares.queued()
    }

    /// Starts a round that divides by share. This round hands out [`R`] bytes.
    pub(crate) fn begin_round(&mut self) {
        self.left = R;
    }

    /// The next socket to read in this round. `None` if no bytes are left to hand out or the queue is empty. If
    /// the socket taken was read, call [`charge`](Flows::charge); if it is skipped without reading, do not.
    pub(crate) fn next(&mut self) -> Option<T> {
        if self.left == 0 {
            return None;
        }
        self.shares.pop()
    }

    /// The bytes left in this round.
    pub(crate) fn left(&self) -> usize {
        self.left
    }

    /// Charges the bytes read from the socket just taken to its group and subtracts them from the bytes left in
    /// this round. 0 bytes (nothing to read, EOF, error) counts as 1.
    pub(crate) fn charge(&mut self, bytes: usize) {
        self.shares.charge(bytes as u64);
        self.left = self.left.saturating_sub(bytes.max(1));
    }

    /// Takes everything left in the group queues (without charging) and appends it to `into`
    /// ([`Shares::drain`]). The groups' virtual time stays as is, so a lead in shares carries over to the next
    /// round.
    pub(crate) fn drain(&mut self, into: &mut Vec<T>) {
        self.shares.drain(into);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::slab::Slab;

    // The bytes one receive reads. The default buffer size.
    const G: usize = crate::buf::DEFAULT_BUFFER_SIZE;

    // `n` distinct socket numbers.
    fn socks(n: usize) -> Vec<Sock> {
        let mut slab = Slab::new();
        (0..n).map(|_| Sock::from_key(slab.insert(()))).collect()
    }

    // Defect this test catches: F is raised and lowered on every flow rather than on the 0↔1 transition; counting
    // per socket rather than per group.
    #[test]
    fn groups_with_a_flow_are_counted_once_each() {
        let mut flows: Flows = Flows::new();
        let (g1, g2) = (flows.create(100).unwrap(), flows.create(100).unwrap());
        assert_eq!(flows.active, 0);
        flows.start(g1);
        assert_eq!(flows.active, 1);
        assert!(!flows.shared());
        // A second flow in the same group does not change F.
        flows.start(g1);
        assert_eq!(flows.active, 1);
        assert!(!flows.shared());
        flows.start(g2);
        assert_eq!(flows.active, 2);
        assert!(flows.shared());
        // g1 has one flow left.
        flows.end(g1);
        assert_eq!(flows.active, 2);
        flows.end(g2);
        assert_eq!(flows.active, 1);
        assert!(!flows.shared());
        flows.end(g1);
        assert_eq!(flows.active, 0);
    }

    // Defect this test catches: the round is not capped at R; the remaining share is reduced by the number of
    // takes rather than by bytes.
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

    // Defect this test catches: the charged bytes are charged to a group other than the one taken from.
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
        // To keep both groups always in the queue, a taken socket is put back after it is charged. The round's
        // upper bound is not checked here.
        let mut bytes = [0usize; 2];
        for _ in 0..400 {
            flows.begin_round();
            let sock = flows.next().unwrap();
            flows.charge(G);
            let group = group_of[&sock];
            bytes[usize::from(group == g3)] += G;
            flows.push(group, sock);
        }
        // At 1:3, that is 100 and 300 out of 400. The order of picks is deterministic, so at most a difference of
        // one is allowed.
        let ones = bytes[0] / G;
        assert!((99..=101).contains(&ones), "{bytes:?}");
    }

    // Defect this test catches: sockets left in the group queues are lost when dividing by share stops.
    #[test]
    fn draining_returns_every_queued_socket() {
        let mut flows = Flows::new();
        let (g1, g2) = (flows.create(100).unwrap(), flows.create(100).unwrap());
        flows.start(g1);
        flows.start(g2);
        // Comfortably more than what one round takes.
        let all = socks(R / G * 4);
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
        // g2's flow ended, so dividing stopped. At the start of the next round, everything left is taken.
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

    // Defect this test catches: the `drain` at the end of a round erases the lead in shares, so every group
    // restarts from the same line each round (a group with a small share also gets one per round, so 1:10 and
    // 1:100 both become 1:7; ⑥-2 A review P2-1).
    //
    // It follows the exact order in which the io_uring path's fill calls `Flows`: put in two rings that are short,
    // take and charge as much as the round's budget, put a ring back if it is still short, and discard what is
    // left at the end of the round.
    #[test]
    fn draining_keeps_the_lead_between_rounds() {
        for (shares, expected, slack) in [([100, 1000], 10.0, 1.0), ([100, 10000], 100.0, 10.0)] {
            let mut flows: Flows<usize> = Flows::new();
            let groups = shares.map(|share| flows.create(share).unwrap());
            let mut filled = [0usize; 2];
            let mut left = Vec::new();
            for _ in 0..1000 {
                for (at, &group) in groups.iter().enumerate() {
                    flows.push(group, at);
                }
                flows.begin_round();
                for _ in 0..R / G {
                    let at = flows.next().unwrap();
                    flows.charge(G);
                    filled[at] += 1;
                    flows.push(groups[at], at);
                }
                left.clear();
                flows.drain(&mut left);
            }
            let ratio = filled[1] as f64 / filled[0] as f64;
            assert!(
                (ratio - expected).abs() <= slack,
                "{shares:?} filled {filled:?}, B/A = {ratio:.2}"
            );
        }
    }
}
