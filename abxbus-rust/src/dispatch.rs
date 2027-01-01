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
#[repr(u32)]
pub enum Dispatch {
    Complete = 0,
    Invoke = 1,
    Parallel = 2,
    Race = 3,
    Cancel = 4,
}

// The host supplies an ordinal into its native callables. Nothing here
// depends on a runtime's object layout, task implementation or clock.
pub fn dispatch(
    parallel: bool,
    first: bool,
    remaining: usize,
    completed: bool,
    result: bool,
) -> Dispatch {
    if completed && first && result {
        Dispatch::Cancel
    } else if remaining == 0 {
        Dispatch::Complete
    } else if !parallel {
        Dispatch::Invoke
    } else if completed {
        // All parallel callbacks have already been issued. An error, null or
        // forwarded event cannot win, so leave the remaining calls alone.
        Dispatch::Complete
    } else if first {
        Dispatch::Race
    } else {
        Dispatch::Parallel
    }
}

#[cfg(target_arch = "wasm32")]
#[no_mangle]
pub extern "C" fn abxbus_dispatch(
    parallel: u32,
    first: u32,
    remaining: u32,
    completed: u32,
    result: u32,
) -> u32 {
    dispatch(
        parallel != 0,
        first != 0,
        remaining as usize,
        completed != 0,
        result != 0,
    ) as u32
}
