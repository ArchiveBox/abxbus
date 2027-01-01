//! Shared by the native runner and the embedded hosts. No handler payload
//! crosses this boundary: the host reports the validated outcome of a call.
//! A first-result *wait* never changes which handlers may run.

use std::collections::VecDeque;

/// A waiter is a runtime-owned wakeup handle. The core alone orders those
/// handles and transfers permits, including cancellation after handoff.
pub struct AsyncLockState<T> {
    pub in_use: usize,
    pub waiters: VecDeque<T>,
}

impl<T> Default for AsyncLockState<T> {
    fn default() -> Self {
        Self {
            in_use: 0,
            waiters: VecDeque::new(),
        }
    }
}

impl<T> AsyncLockState<T> {
    pub fn acquire(&mut self, size: usize, waiter: impl FnOnce() -> T) -> bool {
        if self.in_use < size && self.waiters.is_empty() {
            self.in_use += 1;
            true
        } else {
            self.waiters.push_back(waiter());
            false
        }
    }

    pub fn release(&mut self) -> Option<T> {
        // Handoff without a gap: a new arrival cannot take the permit
        // between waking the oldest waiter and its runtime polling it.
        let next = self.waiters.pop_front();
        if next.is_none() {
            self.in_use = self.in_use.saturating_sub(1);
        }
        next
    }

    pub fn cancel(&mut self, matches: impl Fn(&T) -> bool) -> Option<T> {
        if let Some(index) = self.waiters.iter().position(matches) {
            self.waiters.remove(index);
            None
        } else {
            // Already handed off, but cancelled before the wakeup ran.
            self.release()
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Dispatch {
    Complete,
    Invoke(usize),
    Parallel,
    Race,
    Cancel,
    Wait,
}

impl Dispatch {
    // Nonnegative results are ordinals in the host's callable array. Returning
    // a single integer avoids allocating an object for every serial callback.
    pub fn code(self) -> i32 {
        match self {
            Self::Invoke(index) => index as i32,
            Self::Complete => -1,
            Self::Parallel => -2,
            Self::Race => -3,
            Self::Cancel => -4,
            Self::Wait => -5,
        }
    }
}

pub struct HandlerDispatch {
    parallel: bool,
    first: bool,
    total: usize,
    completed: usize,
}

impl HandlerDispatch {
    pub fn new(parallel: bool, first: bool, total: usize) -> Self {
        Self {
            parallel,
            first,
            total,
            completed: 0,
        }
    }

    pub fn start(&self) -> Dispatch {
        match (self.total, self.parallel, self.first) {
            (0, _, _) => Dispatch::Complete,
            (_, false, _) => Dispatch::Invoke(0),
            (_, true, true) => Dispatch::Race,
            (_, true, false) => Dispatch::Parallel,
        }
    }

    pub fn finish(&mut self, included: bool) -> Dispatch {
        // A parallel callback can finish while another is unwinding. Only
        // the first qualifying response may cause cancellation.
        if self.completed == self.total {
            return Dispatch::Complete;
        }
        self.completed += 1;
        if self.first && included {
            self.completed = self.total;
            Dispatch::Cancel
        } else if self.completed == self.total {
            Dispatch::Complete
        } else if self.parallel {
            Dispatch::Wait
        } else {
            Dispatch::Invoke(self.completed)
        }
    }
}
