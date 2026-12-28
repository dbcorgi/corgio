use super::{
    budget::{Budget, Credit},
    h1::{self, Request, Requests, Response, Responses},
    inspection::Inbox,
    wire::*,
    Action, Inspection, InspectionLimits, Limits, Origin, StatusCode, Verdict,
};
use corgio::{Completion, Handler, Sock, TimerId};
use std::{
    collections::{HashMap, VecDeque},
    io,
    sync::mpsc::Sender,
    time::Instant,
};

struct Held {
    request: Request,
    body: Vec<u8>,
    credit: Credit,
    until: Instant,
}
struct Down {
    replay: Option<(Vec<u8>, Credit)>,
    input: Requests,
    credit: Credit,
    state: State,
    close: bool,
    head_only: bool,
}
#[derive(Clone, Copy)]
enum State {
    Head,
    Inspecting,
    Parked,
    Queued,
    Waiting(Id),
    Writing,
}
enum Recipient {
    Down(Id),
    Client(Sender<io::Result<Response>>),
}
struct Job {
    credit: Credit,
    to: Recipient,
    data: Vec<u8>,
}
struct Up {
    credit: Credit,
    to: Recipient,
    data: Vec<u8>,
    input: Responses,
    reply: h1::ReplyStream,
    committed: bool,
}

pub(crate) struct Driver<S> {
    pub calls: Option<std::sync::mpsc::Receiver<crate::client::Call>>,
    limits: Limits,
    origin: Option<Origin>,
    service: S,
    #[cfg(feature = "rustls")]
    pub tls_config: Option<std::sync::Arc<crate::rustls::ServerConfig>>,
    #[cfg(feature = "rustls")]
    tls_ready: crate::secure::Queue,
    #[cfg(feature = "rustls")]
    tls_starved: Vec<Id>,
    inspection: Option<InspectionLimits>,
    inbox: Inbox,
    ready: VecDeque<crate::inspection::Ready>,
    held: HashMap<Id, Held>,
    scratch: Budget,
    paused: VecDeque<Id>,
    seq: Id,
    wires: HashMap<Id, Wire>,
    down: HashMap<Id, Down>,
    active: HashMap<Id, Up>,
    idle: VecDeque<(Id, Instant)>,
    waiting: VecDeque<Job>,
}
impl<S: FnMut(&Request, &[u8]) -> Inspection> Driver<S> {
    pub fn new(
        limits: Limits,
        origin: Option<Origin>,
        inspection: Option<InspectionLimits>,
        service: S,
    ) -> Self {
        Self {
            calls: None,
            scratch: Budget::new(limits.scratch_bytes),
            limits,
            origin,
            service,
            #[cfg(feature = "rustls")]
            tls_config: None,
            #[cfg(feature = "rustls")]
            tls_ready: Default::default(),
            #[cfg(feature = "rustls")]
            tls_starved: Vec::new(),
            inspection,
            inbox: Inbox::default(),
            ready: VecDeque::new(),
            held: HashMap::new(),
            paused: VecDeque::new(),
            seq: 0,
            wires: HashMap::new(),
            down: HashMap::new(),
            active: HashMap::new(),
            idle: VecDeque::new(),
            waiting: VecDeque::new(),
        }
    }
    #[cfg(feature = "rustls")]
    fn drive_tls(&mut self, cx: &mut Cx) {
        use crate::secure::Event;
        for id in self.tls_starved.drain(..) {
            if let Some(w) = self.wires.get_mut(&id) {
                w.tls.as_mut().unwrap().schedule();
            }
        }
        // A bounded turn prevents pipelined plaintext from starving other sockets.
        for _ in 0..256 {
            let id = self.tls_ready.borrow_mut().pop_front();
            let Some(id) = id else { return };
            let Some(w) = self.wires.get_mut(&id) else {
                continue;
            };
            if w.closing {
                continue;
            }
            match w.tls.as_mut().unwrap().drive(cx, w.reading) {
                Ok(Event::Wait) => (),
                Ok(Event::Read(buf)) => {
                    w.reading = false;
                    self.received(cx, id, &mut Vec::new(), buf)
                }
                Ok(Event::Written) => self.written(cx, id),
                Ok(Event::Short) => self.tls_starved.push(id),
                Err(e) if corgio::is_no_buffers(&e) => self.tls_starved.push(id),
                Err(_) => self.disconnect(cx, id),
            }
        }
        if !self.tls_ready.borrow().is_empty() {
            cx.request_turn()
        }
    }
    fn close(&mut self, cx: &mut Cx, id: Id) {
        if let Some(w) = self.wires.get_mut(&id) {
            w.close(cx)
        }
    }
    fn disconnect(&mut self, cx: &mut Cx, id: Id) {
        self.cancel_check(id);
        if let Some(d) = self.down.remove(&id) {
            match d.state {
                State::Waiting(up) => {
                    self.active.remove(&up);
                    self.close(cx, up);
                }
                State::Queued => self
                    .waiting
                    .retain(|j| !matches!(j.to,Recipient::Down(n) if n==id)),
                _ => (),
            }
        }
        self.close(cx, id)
    }
    fn error(&mut self, cx: &mut Cx, id: Id, status: StatusCode) {
        let mut r = Response::new(status, Vec::new());
        r.close = true;
        self.respond(cx, id, r);
    }
    fn respond(&mut self, cx: &mut Cx, id: Id, r: Response) {
        let Some(d) = self.down.get_mut(&id) else {
            return;
        };
        d.close |= r.close || !d.input.body_done();
        d.state = State::Writing;
        let w = self.wires.get_mut(&id).unwrap();
        w.deadline(cx, self.limits.exchange_timeout);
        if w.writing()
            || !r
                .encode_for(d.close, d.head_only)
                .is_ok_and(|b| w.write(cx, b, &self.scratch, &mut self.paused))
        {
            self.disconnect(cx, id)
        }
    }
    fn head(&mut self, cx: &mut Cx, id: Id) {
        let d = self.down.get_mut(&id).unwrap();
        d.head_only = false;
        let req = match d.input.take_head() {
            Ok(None) => {
                self.wires.get_mut(&id).unwrap().arm(cx);
                return;
            }
            Ok(Some(req)) => req,
            Err(h1::Error::BodyLimit) => return self.error(cx, id, StatusCode::PAYLOAD_TOO_LARGE),
            Err(h1::Error::Expectation) => {
                return self.error(cx, id, StatusCode::EXPECTATION_FAILED)
            }
            Err(h1::Error::TooLarge) => {
                return self.error(cx, id, StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE)
            }
            Err(_) => return self.error(cx, id, StatusCode::BAD_REQUEST),
        };
        if d.input.buffered() == 0 && d.input.capacity() == 0 {
            d.credit = self.scratch.credit();
        }
        d.close = req.close;
        d.head_only = req.method == h1::Method::HEAD;
        if let Some(limits) = self.inspection {
            let size = match req.framing {
                h1::Framing::Fixed(n) if n > limits.body_bytes => {
                    return self.error(cx, id, StatusCode::PAYLOAD_TOO_LARGE)
                }
                h1::Framing::Fixed(n) => n,
                _ => limits.body_bytes,
            };
            let mut credit = self.scratch.credit();
            if self.held.len() >= limits.slots || !credit.grow(h1::MAX_HEAD + size) {
                return self.error(cx, id, StatusCode::SERVICE_UNAVAILABLE);
            }
            let w = self.wires.get_mut(&id).unwrap();
            let until = Instant::now() + limits.timeout;
            w.deadline(cx, limits.timeout);
            d.state = State::Inspecting;
            let invite = req.expect_continue && !d.input.body_done() && d.input.buffered() == 0;
            self.held.insert(
                id,
                Held {
                    request: req,
                    body: Vec::with_capacity(size),
                    credit,
                    until,
                },
            );
            if invite {
                if !w.write(
                    cx,
                    b"HTTP/1.1 100 Continue\r\n\r\n".to_vec(),
                    &self.scratch,
                    &mut self.paused,
                ) {
                    self.disconnect(cx, id)
                }
                return;
            }
            return self.inspect(cx, id);
        }
        let Inspection::Ready(action) = (self.service)(&req, &[]) else {
            unreachable!()
        };
        self.apply(cx, id, req, action)
    }
    fn cancel_check(&mut self, id: Id) {
        if self.held.remove(&id).is_some() {
            self.inbox.cancel(id)
        }
    }
    fn inspect(&mut self, cx: &mut Cx, id: Id) {
        let d = self.down.get_mut(&id).unwrap();
        let held = self.held.get_mut(&id).unwrap();
        match d
            .input
            .collect_payload(&mut held.body, self.inspection.unwrap().body_bytes)
        {
            Ok(false) => return self.wires.get_mut(&id).unwrap().arm(cx),
            Err(e) => {
                self.cancel_check(id);
                return self.error(
                    cx,
                    id,
                    if e == h1::Error::BodyLimit {
                        StatusCode::PAYLOAD_TOO_LARGE
                    } else {
                        StatusCode::BAD_REQUEST
                    },
                );
            }
            Ok(true) => (),
        }
        if Instant::now() >= held.until {
            self.cancel_check(id);
            return self.error(cx, id, StatusCode::GATEWAY_TIMEOUT);
        }
        match (self.service)(&held.request, &held.body) {
            Inspection::Ready(action) => self.resolve(cx, id, action),
            Inspection::Park(start) => {
                let Some(ticket) = self.inbox.register(cx, id, held.until) else {
                    self.cancel_check(id);
                    return self.error(cx, id, StatusCode::SERVICE_UNAVAILABLE);
                };
                d.state = State::Parked;
                if d.input.buffered() == 0 {
                    self.wires.get_mut(&id).unwrap().arm(cx);
                }
                start(ticket);
            }
        }
    }
    fn resolve(&mut self, cx: &mut Cx, id: Id, action: Action) {
        let Some(mut held) = self.held.remove(&id) else {
            return;
        };
        if Instant::now() >= held.until {
            return self.error(cx, id, StatusCode::GATEWAY_TIMEOUT);
        }
        held.request.expect_continue = false;
        held.request.framing = h1::Framing::Fixed(held.body.len());
        if matches!(action, Action::Forward) && !held.body.is_empty() {
            self.down.get_mut(&id).unwrap().replay = Some((held.body, held.credit));
        }
        self.apply(cx, id, held.request, action)
    }
    fn apply(&mut self, cx: &mut Cx, id: Id, req: Request, action: Action) {
        let d = self.down.get_mut(&id).unwrap();
        match action {
            Action::Respond(r) => self.respond(cx, id, r),
            Action::Forward => {
                let Some(origin) = &self.origin else {
                    return self.error(cx, id, StatusCode::BAD_GATEWAY);
                };
                let Ok(mut data) = req.forward(&origin.authority) else {
                    return self.error(cx, id, StatusCode::BAD_REQUEST);
                };
                // Do not invite an upload when the destination pool cannot admit it.
                let immediate = self.active.len() < self.limits.active && self.waiting.is_empty();
                let mut credit = self.scratch.credit();
                if (!immediate && self.waiting.len() >= self.limits.waiters)
                    || !credit.grow(data.capacity())
                {
                    return self.error(cx, id, StatusCode::SERVICE_UNAVAILABLE);
                }
                let w = self.wires.get_mut(&id).unwrap();
                // Observe disconnects while waiting. A pipelined tail is bounded to one frame.
                if req.expect_continue
                    && d.input.buffered() == 0
                    && !w.write(
                        cx,
                        b"HTTP/1.1 100 Continue\r\n\r\n".to_vec(),
                        &self.scratch,
                        &mut self.paused,
                    )
                {
                    return self.disconnect(cx, id);
                }
                if d.input.buffered() == 0 && d.input.body_done() {
                    w.arm(cx)
                }
                w.deadline(cx, self.limits.exchange_timeout);
                d.state = State::Queued;
                // Coalesce a fixed-length prefix already in the head read. Never
                // wait for more input or consume bytes from a pipelined request.
                let n = d.input.buffered();
                if immediate
                    && n != 0
                    && !req.expect_continue
                    && d.replay.is_none()
                    && matches!(req.framing, h1::Framing::Fixed(len) if n <= len)
                    && data.len() + n <= h1::MAX_BODY
                    && credit.grow(data.len() + n)
                {
                    data.reserve_exact(n);
                    d.input.append_fixed(&mut data);
                }
                let job = Job {
                    credit,
                    to: Recipient::Down(id),
                    data,
                };
                if immediate {
                    self.lease(cx, job)
                } else {
                    self.waiting.push_back(job)
                }
            }
        }
    }
    fn release_read(cx: &mut Cx, prefix: &mut Vec<corgio::Buf>, buf: corgio::Buf) {
        for part in prefix.drain(..) {
            cx.release(part);
        }
        cx.release(buf);
    }

    fn received(&mut self, cx: &mut Cx, id: Id, prefix: &mut Vec<corgio::Buf>, buf: corgio::Buf) {
        let n = buf.len() + prefix.iter().map(corgio::Buf::len).sum::<usize>();
        let room = || {
            let stats = cx.buffer_stats();
            self.paused.is_empty() && stats.in_use <= stats.limit / 2
        };
        if let Some(d) = self.down.get_mut(&id) {
            if let State::Waiting(up) = d.state {
                let w = self.wires.get_mut(&up).unwrap();
                if !w.connecting
                    && !w.writing()
                    && !self.active[&up].committed
                    && room()
                    && d.input.direct(n)
                {
                    w.forward(cx, prefix, buf);
                    return;
                }
            }
            if !d.credit.append(d.input.buffered(), n) {
                Self::release_read(cx, prefix, buf);
                return self.disconnect(cx, id);
            }
            let result = prefix
                .iter()
                .chain([&buf])
                .try_for_each(|part| d.input.push(&cx.bytes(part)));
            Self::release_read(cx, prefix, buf);
            if result.is_err() {
                self.disconnect(cx, id)
            } else if matches!(d.state, State::Head) {
                self.head(cx, id)
            } else if matches!(d.state, State::Inspecting) {
                self.inspect(cx, id)
            } else if let State::Waiting(up) = d.state {
                self.upload(cx, up)
            }
        } else if let Some(up) = self.active.get_mut(&id) {
            if matches!(up.to, Recipient::Client(_)) {
                let result = up.input.feed(&cx.bytes(&buf));
                Self::release_read(cx, prefix, buf);
                self.collect(cx, id, result);
                return;
            }
            if let Recipient::Down(d) = up.to {
                let w = self.wires.get_mut(&d).unwrap();
                if up.committed && w.plaintext() && !w.writing() && room() {
                    if let Some(complete) = up.reply.direct(n) {
                        w.forward(cx, prefix, buf);
                        if complete {
                            let reusable = up.reply.reusable();
                            self.down.get_mut(&d).unwrap().state = State::Writing;
                            self.active.remove(&id);
                            self.release_origin(cx, id, reusable);
                        }
                        return;
                    }
                }
            }
            let result = up.credit.append(up.reply.buffered(), n)
                && prefix
                    .iter()
                    .chain([&buf])
                    .all(|part| up.reply.push(&cx.bytes(part)).is_ok());
            Self::release_read(cx, prefix, buf);
            if !result {
                return self.fail(cx, id, io::ErrorKind::InvalidData);
            }
            self.download(cx, id, false)
        } else {
            Self::release_read(cx, prefix, buf);
            self.retire_idle(cx, id);
        }
    }

    fn collect(&mut self, cx: &mut Cx, id: Id, result: Result<Option<Response>, h1::Error>) {
        match result {
            Ok(None) => self.wires.get_mut(&id).unwrap().arm(cx),
            Ok(Some(r)) if self.calls.is_some() => {
                let up = self.active.remove(&id).unwrap();
                self.release_origin(cx, id, !r.close);
                self.deliver(cx, up.to, Ok(r));
            }
            Ok(Some(r)) => self.finish(cx, id, Ok(r)),
            Err(_) => self.fail(cx, id, io::ErrorKind::InvalidData),
        }
    }

    // A nonempty output queue pauses its source. Only the last Sent resumes it.
    // Read the upstream response independently, even while the upload is paused.
    fn upload(&mut self, cx: &mut Cx, id: Id) {
        let up = &self.active[&id];
        let Recipient::Down(d) = up.to else { return };
        let w = &self.wires[&id];
        if w.connecting || w.writing() || up.committed {
            return;
        }
        let down = self.down.get_mut(&d).unwrap();
        let frame = match down.replay.take() {
            Some((body, _credit)) => Ok(Some(body)),
            None => down.input.body_frame(),
        };
        match frame {
            Ok(Some(frame)) => {
                if !self.wires.get_mut(&id).unwrap().write(
                    cx,
                    frame,
                    &self.scratch,
                    &mut self.paused,
                ) {
                    self.fail(cx, id, io::ErrorKind::OutOfMemory)
                }
            }
            Ok(None) => {
                if !down.input.body_done() || down.input.buffered() == 0 {
                    self.wires
                        .get_mut(&d)
                        .unwrap()
                        .arm_body(cx, down.input.read_bound())
                }
            }
            Err(e) => {
                self.active.remove(&id);
                self.close(cx, id);
                let code = if e == h1::Error::BodyLimit {
                    StatusCode::PAYLOAD_TOO_LARGE
                } else {
                    StatusCode::BAD_REQUEST
                };
                self.error(cx, d, code)
            }
        }
    }

    fn download(&mut self, cx: &mut Cx, id: Id, eof: bool) {
        let up = self.active.get_mut(&id).unwrap();
        let Recipient::Down(d) = up.to else { return };
        if self.wires[&d].writing() {
            return;
        }
        let down = self.down.get_mut(&d).unwrap();
        let early = down.replay.is_some() || !down.input.body_done() || self.wires[&id].writing();
        let frame = match up.reply.next_frame(down.head_only, down.close, early, eof) {
            Ok(Some(frame)) => frame,
            Ok(None) => {
                let bound = if self.wires[&d].plaintext() {
                    up.reply.read_bound()
                } else {
                    0
                };
                self.wires.get_mut(&id).unwrap().arm_body(cx, bound);
                return;
            }
            Err(_) => return self.fail(cx, id, io::ErrorKind::InvalidData),
        };
        up.committed |= frame.final_started;
        down.close |= frame.close;
        let empty = frame.bytes.is_empty();
        if frame.final_started && early {
            self.wires.get_mut(&id).unwrap().abandon(cx)
        }
        if !empty
            && !self.wires.get_mut(&d).unwrap().write(
                cx,
                frame.bytes,
                &self.scratch,
                &mut self.paused,
            )
        {
            return self.disconnect(cx, d);
        }
        if frame.complete {
            down.state = State::Writing;
            self.active.remove(&id);
            self.release_origin(cx, id, frame.reusable);
            if empty {
                self.written(cx, d)
            }
        }
    }
    fn eof(&mut self, cx: &mut Cx, id: Id) {
        match self.active.get_mut(&id) {
            Some(up) if matches!(up.to, Recipient::Client(_)) => {
                let result = up.input.eof();
                self.collect(cx, id, result);
            }
            Some(_) => self.download(cx, id, true),
            None => self.fail(cx, id, io::ErrorKind::UnexpectedEof),
        }
    }
    fn written(&mut self, cx: &mut Cx, id: Id) {
        if let Some(d) = self.down.get_mut(&id) {
            if let State::Waiting(up) = d.state {
                if !self.wires[&up].connecting && !self.wires[&up].reading {
                    self.download(cx, up, false)
                }
                return;
            }
            if matches!(d.state, State::Inspecting) {
                return self.inspect(cx, id);
            }
            if !matches!(d.state, State::Writing) {
                return;
            }
            if d.close {
                #[cfg(feature = "rustls")]
                if let Some(tls) = &mut self.wires.get_mut(&id).unwrap().tls {
                    tls.finish();
                    return;
                }
                return self.disconnect(cx, id);
            }
            d.state = State::Head;
            self.wires
                .get_mut(&id)
                .unwrap()
                .deadline(cx, self.limits.header_timeout);
            self.head(cx, id);
        } else {
            self.upload(cx, id)
        }
    }
}

impl<S: FnMut(&Request, &[u8]) -> Inspection> Driver<S> {
    pub fn client(&mut self, cx: &mut Cx, data: Vec<u8>, tx: Sender<io::Result<Response>>) {
        let mut credit = self.scratch.credit();
        if !credit.grow(data.capacity()) {
            let _ = tx.send(Err(io::ErrorKind::OutOfMemory.into()));
            return;
        }
        self.lease(
            cx,
            Job {
                credit,
                to: Recipient::Client(tx),
                data,
            },
        );
    }
    fn retire_idle(&mut self, cx: &mut Cx, id: Id) {
        self.idle.retain(|&(n, _)| n != id);
        self.close(cx, id)
    }
    fn reuse(&mut self, cx: &mut Cx) -> Option<Id> {
        while let Some((id, expires)) = self.idle.pop_back() {
            let w = self.wires.get_mut(&id).unwrap();
            if cx.now() < expires && w.disarm(cx) {
                w.clear(cx);
                return Some(id);
            }
            w.close(cx)
        }
        None
    }
    fn lease(&mut self, cx: &mut Cx, job: Job) {
        let id = if let Some(id) = self.reuse(cx) {
            id
        } else {
            let Some(id) = next_id(&mut self.seq) else {
                return self.deliver(cx, job.to, Err(io::ErrorKind::OutOfMemory.into()));
            };
            let sock = cx.connect(self.origin.as_ref().unwrap().address, id << 2 | CONNECT);
            let mut wire = Wire::new(id, sock, true);
            wire.deadline(cx, self.limits.connect_timeout);
            self.wires.insert(id, wire);
            id
        };
        if let Recipient::Down(d) = job.to {
            self.down.get_mut(&d).unwrap().state = State::Waiting(id);
        }
        self.active.insert(
            id,
            Up {
                credit: job.credit,
                to: job.to,
                data: job.data,
                input: Responses::default(),
                reply: h1::ReplyStream::default(),
                committed: false,
            },
        );
        if !self.wires[&id].connecting {
            self.send_request(cx, id)
        }
    }
    fn send_request(&mut self, cx: &mut Cx, id: Id) {
        let w = self.wires.get_mut(&id).unwrap();
        w.deadline(cx, self.limits.exchange_timeout);
        let data = std::mem::take(&mut self.active.get_mut(&id).unwrap().data);
        w.arm(cx);
        if !w.write(cx, data, &self.scratch, &mut self.paused) {
            self.fail(cx, id, io::ErrorKind::OutOfMemory)
        }
    }
    fn deliver(&mut self, cx: &mut Cx, to: Recipient, result: io::Result<Response>) {
        match to {
            Recipient::Client(tx) => {
                let _ = tx.send(result);
            }
            Recipient::Down(d) => match result {
                Ok(mut r) => {
                    r.close = false;
                    self.respond(cx, d, r)
                }
                Err(e) => self.error(
                    cx,
                    d,
                    match e.kind() {
                        io::ErrorKind::TimedOut => StatusCode::GATEWAY_TIMEOUT,
                        io::ErrorKind::OutOfMemory => StatusCode::SERVICE_UNAVAILABLE,
                        _ => StatusCode::BAD_GATEWAY,
                    },
                ),
            },
        }
    }
    fn finish(&mut self, cx: &mut Cx, id: Id, result: io::Result<Response>) {
        let up = self.active.remove(&id).unwrap();
        self.close(cx, id);
        if up.committed {
            if let Recipient::Down(d) = up.to {
                self.disconnect(cx, d)
            }
            return;
        }
        self.deliver(cx, up.to, result)
    }
    fn release_origin(&mut self, cx: &mut Cx, id: Id, reusable: bool) {
        if reusable && !self.wires[&id].writing() && self.limits.idle != 0 {
            if self.idle.len() == self.limits.idle {
                let (old, _) = self.idle.pop_front().unwrap();
                self.close(cx, old);
            }
            let w = self.wires.get_mut(&id).unwrap();
            w.deadline(cx, self.limits.idle_timeout);
            w.arm(cx);
            self.idle
                .push_back((id, cx.now() + self.limits.idle_timeout));
        } else {
            self.close(cx, id)
        }
    }
    fn fail(&mut self, cx: &mut Cx, id: Id, kind: io::ErrorKind) {
        if self.down.contains_key(&id) {
            self.disconnect(cx, id)
        } else if self.active.contains_key(&id) {
            self.finish(cx, id, Err(kind.into()))
        } else {
            self.retire_idle(cx, id)
        }
    }
}

impl<S: FnMut(&Request, &[u8]) -> Inspection> Handler for Driver<S> {
    type Message = ();
    fn accepted(&mut self, cx: &mut Cx, _: usize, sock: Sock) {
        if self.down.len() >= self.limits.connections {
            cx.close(sock, REJECT);
            return;
        }
        let Some(id) = next_id(&mut self.seq) else {
            cx.close(sock, REJECT);
            return;
        };
        let mut w = Wire::new(id, sock, false);
        #[cfg(feature = "rustls")]
        if let Some(config) = &self.tls_config {
            let Ok(tls) =
                crate::secure::Secure::new(cx, id, sock, config.clone(), self.tls_ready.clone())
            else {
                cx.close(sock, REJECT);
                return;
            };
            w.tls = Some(Box::new(tls));
        }
        w.deadline(cx, self.limits.header_timeout);
        w.arm(cx);
        self.wires.insert(id, w);
        self.down.insert(
            id,
            Down {
                credit: self.scratch.credit(),
                input: Requests::default(),
                state: State::Head,
                replay: None,
                close: false,
                head_only: false,
            },
        );
    }
    fn completed(&mut self, cx: &mut Cx, token: u64, c: Completion) {
        let id = token >> 2;
        let Some(w) = self.wires.get_mut(&id) else {
            if let Completion::Recv(Ok(Some(buf)), _) = c {
                cx.release(buf)
            }
            return;
        };
        #[cfg(feature = "rustls")]
        if let Some(tls) = &mut w.tls {
            if token & 3 == CLOSE {
                let tls = self.wires.remove(&id).unwrap().tls.unwrap();
                tls.release(cx);
            } else if !matches!(tls.completed(cx, c), Ok(false)) && !w.closing {
                self.disconnect(cx, id);
            }
            return;
        }
        match c {
            Completion::Done(_) if token & 3 == CLOSE => {
                debug_assert!(w.send.is_empty() && !w.reading && !w.connecting);
                self.wires.remove(&id);
            }
            Completion::Done(result) => {
                w.connecting = false;
                if !w.closing {
                    match result {
                        Ok(()) => self.send_request(cx, id),
                        Err(e) => self.fail(cx, id, e.kind()),
                    }
                }
            }
            Completion::Recv(result, more) => {
                w.reading = more;
                match result {
                    Ok(Some(buf)) if w.closing => cx.release(buf),
                    Ok(Some(buf)) if more => w.prefix.push(buf),
                    Ok(Some(buf)) if w.prefix.is_empty() => {
                        self.received(cx, id, &mut Vec::new(), buf)
                    }
                    Ok(Some(buf)) => {
                        let mut prefix = std::mem::take(&mut w.prefix);
                        self.received(cx, id, &mut prefix, buf);
                        if let Some(w) = self.wires.get_mut(&id) {
                            w.prefix = prefix;
                        }
                    }
                    _ if w.closing => (),
                    Ok(None) => self.eof(cx, id),
                    Err(e) => self.fail(cx, id, e.kind()),
                }
            }
            Completion::Sent(result, _) => {
                let zero = matches!(result, Ok(0));
                let sent = w.send.on_sent(cx, result);
                if w.closing {
                    w.send.discard_waiting(cx)
                } else if self.active.get(&id).is_some_and(|up| up.committed) {
                    w.send.discard_waiting(cx);
                } else if let Err(e) = sent {
                    self.fail(cx, id, e.kind())
                } else if zero {
                    self.fail(cx, id, io::ErrorKind::WriteZero)
                } else if w.send.is_empty() {
                    self.written(cx, id)
                } else {
                    w.flush(cx)
                }
            }
            _ => unreachable!("unexpected HTTP completion"),
        }
    }
    fn after_completions(&mut self, cx: &mut Cx) {
        if let Some(calls) = &self.calls {
            if let Ok((data, tx)) = calls.try_recv() {
                self.client(cx, data, tx);
            }
        }
        if let Some(limits) = self.inspection {
            if self.inbox.drain(&mut self.ready, limits.resumes_per_turn) {
                cx.request_turn()
            }
            while let Some((id, verdict, observation)) = self.ready.pop_front() {
                if let Some((at, observe)) = observation {
                    observe(at.elapsed());
                }
                let action = match verdict {
                    Verdict::Forward => Action::Forward,
                    Verdict::Reject(code) => {
                        let status = if code.is_client_error() || code.is_server_error() {
                            code
                        } else {
                            StatusCode::INTERNAL_SERVER_ERROR
                        };
                        let mut r = Response::new(status, Vec::new());
                        r.close = true;
                        Action::Respond(r)
                    }
                };
                self.resolve(cx, id, action);
            }
        }
        #[cfg(feature = "rustls")]
        if self.tls_config.is_some() {
            self.drive_tls(cx);
        }
        // Retry in admission order after completions return buffers. Never spin on shortage.
        while let Some(&id) = self.paused.front() {
            if let Some(w) = self.wires.get_mut(&id) {
                if !w.resume(cx) {
                    break;
                }
            }
            self.paused.pop_front();
        }
        for _ in 0..64 {
            if self.active.len() >= self.limits.active {
                return;
            }
            let Some(job) = self.waiting.pop_front() else {
                return;
            };
            self.lease(cx, job);
        }
        if !self.waiting.is_empty() && self.active.len() < self.limits.active {
            cx.request_turn()
        }
    }
    fn timer(&mut self, cx: &mut Cx, timer: TimerId, data: usize) {
        let id = data as Id;
        let Some(w) = self.wires.get_mut(&id) else {
            return;
        };
        if w.timer != Some(timer) {
            return;
        }
        w.timer = None;
        if let Some(d) = self.down.get(&id) {
            match d.state {
                State::Head if d.input.buffered() != 0 => {
                    self.error(cx, id, StatusCode::REQUEST_TIMEOUT)
                }
                State::Inspecting | State::Parked => {
                    let code = if matches!(d.state, State::Inspecting) {
                        StatusCode::REQUEST_TIMEOUT
                    } else {
                        StatusCode::GATEWAY_TIMEOUT
                    };
                    self.cancel_check(id);
                    self.error(cx, id, code)
                }
                State::Queued => {
                    self.waiting
                        .retain(|j| !matches!(j.to,Recipient::Down(n) if n==id));
                    self.error(cx, id, StatusCode::GATEWAY_TIMEOUT)
                }
                State::Waiting(up) => self.fail(cx, up, io::ErrorKind::TimedOut),
                _ => self.disconnect(cx, id),
            }
        } else {
            self.fail(cx, id, io::ErrorKind::TimedOut)
        }
    }
}
