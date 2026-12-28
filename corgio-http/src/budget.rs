//! Worker-local reservations. A dropped exchange releases its own credit even on cancellation.
use std::{cell::Cell, rc::Rc};

pub(crate) struct Budget(Rc<Cell<usize>>);
pub(crate) struct Credit {
    remaining: Rc<Cell<usize>>,
    held: usize,
}
impl Budget {
    pub fn new(bytes: usize) -> Self {
        Self(Rc::new(Cell::new(bytes)))
    }
    pub fn credit(&self) -> Credit {
        Credit {
            remaining: self.0.clone(),
            held: 0,
        }
    }
}
impl Credit {
    pub fn grow(&mut self, size: usize) -> bool {
        if size <= self.held {
            return true;
        }
        let Some(left) = self.remaining.get().checked_sub(size - self.held) else {
            return false;
        };
        self.remaining.set(left);
        self.held = size;
        true
    }
    pub fn append(&mut self, used: usize, n: usize) -> bool {
        let size = used + n;
        size <= crate::h1::MAX_WIRE && self.grow(size.next_power_of_two().max(8))
    }
}
impl Drop for Credit {
    fn drop(&mut self) {
        self.remaining.set(self.remaining.get() + self.held)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failed_growth_keeps_the_original_credit() {
        let b = Budget::new(128);
        let mut x = b.credit();
        let mut y = b.credit();
        assert!(x.append(0, 63));
        assert!(y.grow(64));
        assert!(!x.append(63, 2));
        drop(y);
        assert!(x.append(63, 2));
        drop(x);
        assert_eq!(b.0.get(), 128);
    }
}
