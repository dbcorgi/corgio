//! One receive and one ordered send per socket. Closing retains any submitted buffers.
use crate::budget::{Budget, Credit};
use corgio::{Context, SendQueue, Sock, TimerId, MAX_SEND_BUFS, MAX_TOKEN};
use std::{collections::VecDeque, time::Duration};
pub(crate) type Cx<'a> = Context<'a, ()>;
pub(crate) type Id = u64;

// A monotonically allocated connection number replaces a wrapping slot generation.
// Never reuse a number during a worker's lifetime, including after a late completion.
pub(crate) const CONNECT: u64 = 0;
pub(crate) const IO: u64 = 1;
pub(crate) const CLOSE: u64 = 2;
pub(crate) const REJECT: u64 = 3;
pub(crate) fn next_id(seq: &mut Id) -> Option<Id> {
    if *seq >= (MAX_TOKEN >> 2).min(usize::MAX as u64) {
        return None;
    }
    *seq += 1;
    Some(*seq)
}

pub(crate) struct Wire {
    pub id: Id,
    pub sock: Sock,
    pub timer: Option<TimerId>,
    pub reading: bool,
    pub closing: bool,
    pub connecting: bool,
    pub send: SendQueue,
    pub prefix: Vec<corgio::Buf>,
    #[cfg(feature = "rustls")]
    pub tls: Option<Box<crate::secure::Secure>>,
    deferred: Option<(Vec<u8>, Credit)>,
}
impl Wire {
    pub fn new(id: Id, sock: Sock, connecting: bool) -> Self {
        Self {
            id,
            sock,
            timer: None,
            reading: false,
            closing: false,
            connecting,
            send: SendQueue::new(),
            prefix: Vec::new(),
            #[cfg(feature = "rustls")]
            tls: None,
            deferred: None,
        }
    }
    pub fn arm(&mut self, cx: &mut Cx) {
        if !self.reading {
            #[cfg(feature = "rustls")]
            if let Some(tls) = &mut self.tls {
                self.reading = true;
                tls.schedule();
                return;
            }
            cx.recv(self.sock, self.id << 2 | IO);
            self.reading = true;
        }
    }
    // Never cross a known message boundary in a multi-buffer read. When the
    // remaining body fits one buffer, the parser handles any pipelined suffix.
    pub fn arm_body(&mut self, cx: &mut Cx, bound: usize) {
        if !self.reading && self.plaintext() && bound > 16 * 1024 {
            cx.recv_batch(self.sock, self.id << 2 | IO, bound);
            self.reading = true;
        } else {
            self.arm(cx);
        }
    }
    pub fn disarm(&mut self, cx: &mut Cx) -> bool {
        if !self.reading || cx.disarm_recv(self.sock).is_err() {
            return false;
        }
        self.reading = false;
        true
    }
    pub fn clear(&mut self, cx: &mut Cx) {
        if let Some(t) = self.timer.take() {
            cx.cancel_timer(t);
        }
    }
    pub fn deadline(&mut self, cx: &mut Cx, d: Duration) {
        self.clear(cx);
        self.timer = Some(cx.set_timer_after(d, self.id as usize));
    }
    pub fn forward(&mut self, cx: &mut Cx, prefix: &mut Vec<corgio::Buf>, buf: corgio::Buf) {
        debug_assert!(!self.closing && !self.writing());
        for part in prefix.drain(..) {
            self.send.push(part);
        }
        self.send.push(buf);
        self.flush(cx)
    }
    pub fn plaintext(&self) -> bool {
        #[cfg(feature = "rustls")]
        {
            self.tls.is_none()
        }
        #[cfg(not(feature = "rustls"))]
        {
            true
        }
    }
    pub fn writing(&self) -> bool {
        #[cfg(feature = "rustls")]
        if let Some(tls) = &self.tls {
            return tls.writing();
        }
        self.deferred.is_some() || !self.send.is_empty()
    }
    // A paused source owns no receive buffer. Queue at most one frame per destination.
    pub fn write(
        &mut self,
        cx: &mut Cx,
        data: Vec<u8>,
        budget: &Budget,
        queue: &mut VecDeque<Id>,
    ) -> bool {
        if self.writing() || self.closing || data.is_empty() || data.len() > crate::h1::MAX_WIRE {
            return false;
        }
        #[cfg(feature = "rustls")]
        if let Some(tls) = &mut self.tls {
            return tls.write(data, budget);
        }
        if queue.is_empty() && self.submit(cx, &data) {
            return true;
        }
        let mut credit = budget.credit();
        if !credit.grow(data.capacity()) {
            return false;
        }
        self.deferred = Some((data, credit));
        queue.push_back(self.id);
        true
    }
    pub fn resume(&mut self, cx: &mut Cx) -> bool {
        let Some((data, credit)) = self.deferred.take() else {
            return true;
        };
        if !self.submit(cx, &data) {
            self.deferred = Some((data, credit));
            return false;
        }
        true
    }
    pub fn abandon(&mut self, cx: &mut Cx) {
        self.deferred = None;
        self.send.discard_waiting(cx)
    }
    // Reserve the complete bounded frame before submitting any byte. No wait while holding buffers.
    fn submit(&mut self, cx: &mut Cx, mut data: &[u8]) -> bool {
        debug_assert!(self.send.is_empty());
        if data.is_empty() || data.len() > crate::h1::MAX_WIRE {
            return false;
        }
        while !data.is_empty() {
            let stats = cx.buffer_stats();
            if stats.in_use >= stats.limit / 2 {
                self.send.discard_waiting(cx);
                return false;
            }
            let Some(mut buf) = cx.alloc() else {
                self.send.discard_waiting(cx);
                return false;
            };
            let n = {
                let mut dst = cx.spare(&mut buf);
                let n = dst.len().min(data.len());
                dst[..n].copy_from_slice(&data[..n]);
                n
            };
            buf.fill(n);
            data = &data[n..];
            self.send.push(buf);
        }
        self.flush(cx);
        true
    }
    pub fn flush(&mut self, cx: &mut Cx) {
        self.send
            .send_next(cx, self.sock, self.id << 2 | IO, MAX_SEND_BUFS);
    }
    pub fn close(&mut self, cx: &mut Cx) {
        if !self.closing {
            self.closing = true;
            for part in self.prefix.drain(..) {
                cx.release(part);
            }
            self.clear(cx);
            self.abandon(cx);
            cx.close(self.sock, self.id << 2 | CLOSE);
        }
    }
}
