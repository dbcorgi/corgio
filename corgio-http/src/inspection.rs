//! Worker-local admission and one-shot completion from an external executor.
use crate::{
    wire::{Cx, Id},
    Action, StatusCode,
};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};

/// Limits apply independently on each worker, including incomplete uploads.
#[derive(Clone, Copy, Debug)]
pub struct InspectionLimits {
    pub slots: usize,
    pub body_bytes: usize,
    pub timeout: Duration,
    pub resumes_per_turn: usize,
}
impl Default for InspectionLimits {
    fn default() -> Self {
        Self {
            slots: 256,
            body_bytes: 64 * 1024,
            timeout: Duration::from_secs(2),
            resumes_per_turn: 64,
        }
    }
}

pub enum Inspection {
    Ready(Action),
    /// Submit work without blocking. The callback runs once after admission.
    Park(Box<dyn FnOnce(Deferred)>),
}
#[derive(Clone, Copy, Debug)]
pub enum Verdict {
    Forward,
    Reject(StatusCode),
}
#[derive(Debug, PartialEq, Eq)]
pub enum CompletionError {
    Stale,
    Unavailable,
}

pub(crate) type Ready = (Id, Verdict, Observation);
pub(crate) type Observation = Option<(Instant, fn(Duration))>;
#[derive(Default)]
struct Queue {
    slots: HashMap<Id, (u64, Instant)>,
    ready: VecDeque<Ready>,
}
#[derive(Default)]
pub(crate) struct Inbox {
    queue: Arc<Mutex<Queue>>,
    sequence: u64,
}
impl Inbox {
    pub fn register(&mut self, cx: &Cx, id: Id, until: Instant) -> Option<Deferred> {
        self.sequence = self.sequence.checked_add(1)?;
        self.queue
            .lock()
            .unwrap()
            .slots
            .insert(id, (self.sequence, until));
        Some(Deferred {
            queue: Arc::downgrade(&self.queue),
            thread: cx.thread(),
            handle: cx.handle().clone(),
            id,
            sequence: self.sequence,
            until,
        })
    }
    pub fn cancel(&self, id: Id) {
        let mut q = self.queue.lock().unwrap();
        if q.slots.remove(&id).is_none() {
            q.ready.retain(|(key, _, _)| *key != id);
        }
    }
    // Never run user callbacks or issue I/O under the producer lock.
    pub fn drain(&self, out: &mut VecDeque<Ready>, limit: usize) -> bool {
        let mut q = self.queue.lock().unwrap();
        if q.ready.len() <= limit {
            std::mem::swap(out, &mut q.ready);
            false
        } else {
            out.extend(q.ready.drain(..limit));
            true
        }
    }
}

/// A single-use result permit. Dropping it without completion rejects the request.
/// Success means queued. The owning worker resolves disconnects and deadlines.
///
/// ```compile_fail,E0382
/// use corgio_http::{Deferred, Verdict};
/// fn repeated(ticket: Deferred) {
///     let _ = ticket.complete(Verdict::Forward);
///     let _ = ticket.complete(Verdict::Forward);
/// }
/// ```
pub struct Deferred {
    queue: Weak<Mutex<Queue>>,
    handle: corgio::Handle<()>,
    thread: usize,
    id: Id,
    sequence: u64,
    until: Instant,
}
impl Deferred {
    pub fn deadline(&self) -> Instant {
        self.until
    }
    pub fn is_cancelled(&self) -> bool {
        self.until <= Instant::now()
            || self.queue.upgrade().is_none_or(|q| {
                q.lock().unwrap().slots.get(&self.id) != Some(&(self.sequence, self.until))
            })
    }
    pub fn complete(mut self, verdict: Verdict) -> Result<(), CompletionError> {
        self.submit(verdict, None)
    }
    /// Record elapsed time from the start of submission until worker dispatch.
    /// The observer runs on the HTTP worker and must not block.
    pub fn complete_timed(
        mut self,
        verdict: Verdict,
        observer: fn(Duration),
    ) -> Result<(), CompletionError> {
        self.submit(verdict, Some((Instant::now(), observer)))
    }
    fn submit(
        &mut self,
        verdict: Verdict,
        observation: Observation,
    ) -> Result<(), CompletionError> {
        let Some(queue) = std::mem::take(&mut self.queue).upgrade() else {
            return Err(CompletionError::Stale);
        };
        let mut q = queue.lock().unwrap();
        if q.slots.get(&self.id) != Some(&(self.sequence, self.until))
            || Instant::now() >= self.until
        {
            return Err(CompletionError::Stale);
        }
        q.slots.remove(&self.id);
        // Keep the first verdict private until the wake succeeds. The worker takes
        // this same lock, so it cannot miss the first enqueue or dispatch a failed one.
        if q.ready.is_empty() {
            self.handle
                .request_turn(self.thread)
                .map_err(|_| CompletionError::Unavailable)?;
        }
        q.ready.push_back((self.id, verdict, observation));
        Ok(())
    }
}
impl Drop for Deferred {
    fn drop(&mut self) {
        let _ = self.submit(Verdict::Reject(StatusCode::SERVICE_UNAVAILABLE), None);
    }
}
