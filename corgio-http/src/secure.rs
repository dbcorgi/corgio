//! Downstream TLS is driven by the HTTP worker. Keep ciphertext in Corgio
//! and expose at most one outstanding plaintext frame to the HTTP driver.
use crate::{
    budget::{Budget, Credit},
    wire::{Cx, Id, IO},
};
use corgio::{
    tls::{rustls::ServerConfig, TlsStream},
    Buf, Completion, Sock,
};
use std::{cell::RefCell, collections::VecDeque, io, rc::Rc, sync::Arc};

pub(crate) type Queue = Rc<RefCell<VecDeque<Id>>>;
pub(crate) enum Event {
    Read(Buf),
    Written,
    Wait,
    Short,
}
pub(crate) struct Secure {
    id: Id,
    stream: TlsStream,
    queue: Queue,
    scheduled: bool,
    output: Option<(Vec<u8>, usize, Credit)>,
    finishing: bool,
}
impl Secure {
    pub fn new(
        cx: &mut Cx,
        id: Id,
        sock: Sock,
        config: Arc<ServerConfig>,
        queue: Queue,
    ) -> io::Result<Self> {
        let mut stream =
            TlsStream::server(sock, config, &[], id << 2 | IO).map_err(|e| e.into_parts().0)?;
        stream.start(cx)?;
        Ok(Self {
            id,
            stream,
            queue,
            scheduled: false,
            output: None,
            finishing: false,
        })
    }
    pub fn schedule(&mut self) {
        if !self.scheduled {
            self.scheduled = true;
            self.queue.borrow_mut().push_back(self.id);
        }
    }
    pub fn writing(&self) -> bool {
        self.output.is_some()
    }
    pub fn write(&mut self, data: Vec<u8>, budget: &Budget) -> bool {
        let mut credit = budget.credit();
        if !credit.grow(data.capacity()) {
            return false;
        }
        self.output = Some((data, 0, credit));
        self.schedule();
        true
    }
    pub fn finish(&mut self) {
        self.finishing = true;
        self.schedule()
    }
    pub fn completed(&mut self, cx: &mut Cx, completion: Completion) -> io::Result<bool> {
        match completion {
            Completion::Recv(result, more) => {
                self.stream.on_recv(cx, result, more)?;
            }
            Completion::Sent(result, _) => {
                self.stream.on_sent(cx, result);
            }
            Completion::Done(result) => {
                self.stream.on_done(cx, result)?;
                return Ok(true);
            }
            _ => unreachable!(),
        }
        self.schedule();
        Ok(false)
    }
    pub fn drive(&mut self, cx: &mut Cx, reading: bool) -> io::Result<Event> {
        self.scheduled = false;
        let progress = self.stream.resume(cx)?;
        if progress.needs_buffers {
            return Ok(Event::Short);
        }
        if self.finishing {
            self.stream.close_write(cx)?;
            return Ok(Event::Wait);
        }
        if let Some((bytes, offset, _)) = &mut self.output {
            while *offset < bytes.len() {
                match self.stream.write(cx, &bytes[*offset..]) {
                    Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                    Ok(n) => *offset += n,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) => return Err(e),
                }
            }
            if *offset == bytes.len() {
                match self.stream.flush(cx) {
                    Ok(()) => {
                        self.output = None;
                        if reading && progress.readable {
                            self.schedule();
                        }
                        return Ok(Event::Written);
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => (),
                    Err(e) => return Err(e),
                }
            }
        }
        if reading && progress.readable {
            let Some(mut buf) = cx.alloc() else {
                return Ok(Event::Short);
            };
            let result = self.stream.read(&mut cx.spare(&mut buf));
            match result {
                Ok(n) if n > 0 => {
                    buf.fill(n);
                    return Ok(Event::Read(buf));
                }
                other => {
                    cx.release(buf);
                    match other {
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                            if self.stream.resume(cx)?.needs_buffers {
                                return Ok(Event::Short);
                            }
                        }
                        Err(e) => return Err(e),
                        _ => return Err(io::ErrorKind::UnexpectedEof.into()),
                    }
                }
            }
        }
        Ok(Event::Wait)
    }
    pub fn release(self, cx: &mut Cx) {
        debug_assert_eq!(self.stream.in_flight(), 0);
        for buf in self.stream.into_parts().2 {
            cx.release(buf)
        }
    }
}
