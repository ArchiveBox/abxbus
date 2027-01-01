//! Shared by the native runner and the embedded hosts. No handler payload
//! crosses this boundary: the host reports the validated outcome of a call.
//! A first-result *wait* never changes which handlers may run.

use crate::types::{EventConcurrencyMode, EventHandlerConcurrencyMode};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};

// A queued wakeup can arrive after destroy. A single state transition
// prevents it from starting a second runner or reviving a closed bus.
#[derive(Default, PartialEq, Eq)]
pub enum Runloop {
    #[default]
    Stopped,
    Running,
    Destroyed,
}

impl Runloop {
    pub fn start(&mut self) -> bool {
        if *self != Self::Stopped {
            return false;
        }
        *self = Self::Running;
        true
    }

    pub fn stop(&mut self) {
        if self.running() {
            *self = Self::Stopped;
        }
    }

    pub fn destroy(&mut self) -> bool {
        std::mem::replace(self, Self::Destroyed) != Self::Destroyed
    }

    pub fn running(&self) -> bool {
        *self == Self::Running
    }
    pub fn destroyed(&self) -> bool {
        *self == Self::Destroyed
    }
}

pub fn matches_pattern(pattern: &[u8], kind: &[u8]) -> bool {
    pattern == b"*" || pattern == kind
}

// The three levels are nullable, but a negative override explicitly
// disables expiry. Resolve inheritance before interpreting that value.
// Infinity is the identity for min() when selecting the next deadline.
#[no_mangle]
pub extern "C" fn abxbus_ttl(handler: f64, event: f64, bus: f64) -> f64 {
    let ttl = if !handler.is_nan() {
        handler
    } else if !event.is_nan() {
        event
    } else {
        bus
    };
    if ttl >= 0.0 {
        ttl
    } else {
        f64::INFINITY
    }
}

// Compare the same absolute timestamp that was queued. Subtracting two
// epoch times can round the age below the TTL and requeue a due entry
// forever. Zero expires immediately, even with a future completion stamp.
#[no_mangle]
pub extern "C" fn abxbus_ttl_deadline(completed: f64, ttl: f64) -> f64 {
    if !completed.is_finite() {
        f64::INFINITY
    } else if ttl == 0.0 {
        0.0
    } else {
        completed + ttl
    }
}

// Updating a TTL must remove its previous deadline even when it is years
// away. Keep both indexes under one owner so rescheduling and expiry are
// atomic, and break equal deadlines in registration order.
#[derive(Default)]
pub struct TTLDeadlines {
    by_id: HashMap<Vec<u8>, (u64, u64)>,
    queue: BTreeMap<(u64, u64), Vec<u8>>,
    sequence: u64,
}

impl TTLDeadlines {
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub fn cancel(&mut self, id: &[u8]) {
        if let Some(key) = self.by_id.remove(id) {
            self.queue.remove(&key);
        }
    }

    pub fn schedule(&mut self, id: &[u8], deadline: f64) {
        // Nonnegative epoch timestamps have the same ordering as their
        // IEEE bit patterns. Negative deadlines are already due.
        let time = deadline.max(0.0).to_bits();
        if self.by_id.get(id).is_some_and(|key| key.0 == time) {
            return;
        }
        self.cancel(id);
        self.sequence += 1;
        let key = (time, self.sequence);
        self.by_id.insert(id.to_vec(), key);
        self.queue.insert(key, id.to_vec());
    }

    pub fn pop_due(&mut self, now: f64) -> Option<Vec<u8>> {
        if f64::from_bits(self.queue.first_key_value()?.0 .0) > now {
            return None;
        }
        let (_, id) = self.queue.pop_first()?;
        self.by_id.remove(&id);
        Some(id)
    }

    pub fn clear(&mut self) {
        *self = Self::default();
    }
}

// Two calls can read the same clock tick. The registration timestamp is
// part of the handler ID, so reserve a distinct nanosecond even on coarse
// clocks. Only this counter needs ordering, not any event or handler data.
#[no_mangle]
pub extern "C" fn abxbus_monotonic_ns(epoch_ns: u64) -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let mut last = LAST.load(Ordering::Relaxed);
    loop {
        let next = epoch_ns.max(last + 1);
        match LAST.compare_exchange_weak(last, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return next,
            Err(observed) => last = observed,
        }
    }
}

// Resolve overrides before touching a lock. Native hosts pass lazy lock
// accessors; WASM returns an index into the host's native wakeup handles.
pub fn event_lock<T>(
    event: Option<EventConcurrencyMode>,
    default: EventConcurrencyMode,
    global: impl FnOnce() -> T,
    bus: impl FnOnce() -> T,
) -> Option<T> {
    match event.unwrap_or(default) {
        EventConcurrencyMode::GlobalSerial => Some(global()),
        EventConcurrencyMode::BusSerial => Some(bus()),
        EventConcurrencyMode::Parallel => None,
    }
}

pub fn parallel_handlers(
    event: Option<EventHandlerConcurrencyMode>,
    default: EventHandlerConcurrencyMode,
) -> bool {
    event.unwrap_or(default) == EventHandlerConcurrencyMode::Parallel
}

// The initiating bus can make progress through its own serial section.
// A forwarded bus can reenter only when it uses that same physical lock.
pub fn bypass_event_lock(initiating_bus: bool, shared_lock: bool) -> bool {
    initiating_bus || shared_lock
}

// A dequeued event can still be blocked on its caller's serial lock.
// Reenter only before a handler starts; once running, that invocation
// owns completion even if a second now() is requested.
pub fn claim_event(available: bool, reentrant: bool, running: bool) -> bool {
    !running && (available || reentrant)
}

// A forwarded copy settles only its own acceptance. Already-in-path
// redispatches settle zero copies and cancellation can settle several.
#[no_mangle]
pub extern "C" fn abxbus_settle_buses(pending: usize, settled: usize) -> usize {
    pending.saturating_sub(settled)
}

// A timeout can force completion before a host callback returns. Ordinary
// completion must wait for every bus, result and blocking child.
#[no_mangle]
pub extern "C" fn abxbus_completion_ready(force: bool, pending: bool, blocked: bool) -> bool {
    force || !(pending || blocked)
}

// Python and JS observe assignments to live handler TTLs. A change can
// affect multiple histories (forwarding), so each bus consumes it once.
// Ordinary registration and dispatch never walk the handler registry.
static TTL_CHANGES: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

pub fn handler_ttl_changed() {
    TTL_CHANGES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

#[derive(Default)]
pub struct TTLBackfillPolicy {
    changes: u32,
    event: Option<f64>,
    result: Option<f64>,
}

impl TTLBackfillPolicy {
    pub fn changed(&mut self, event: Option<f64>, result: Option<f64>) -> bool {
        let changes = TTL_CHANGES.load(std::sync::atomic::Ordering::Relaxed);
        let changed = self.changes != changes || self.event != event || self.result != result;
        self.changes = changes;
        self.event = event;
        self.result = result;
        changed
    }
}

// Runloop hosts can briefly observe an empty queue between dispatch and
// a child emit. Require a second idle observation for those waiters.
#[derive(Default)]
pub struct IdleCheck(bool);

impl IdleCheck {
    pub fn observe(&mut self, idle: bool) -> bool {
        let ready = self.0 && idle;
        self.0 = idle && !ready;
        ready
    }
}

// Select the override before discarding a disabled timeout: zero suppresses
// the handler default but cannot extend the enclosing event's deadline.
pub fn handler_timeout(
    handler: Option<f64>,
    default: Option<f64>,
    event: Option<f64>,
) -> Option<f64> {
    let handler = handler.or(default).filter(|seconds| *seconds > 0.0);
    let event = event.filter(|seconds| *seconds > 0.0);
    match (handler, event) {
        (Some(a), Some(b)) => Some(a.min(b)),
        _ => handler.or(event),
    }
}

// A warning at or beyond the hard deadline cannot fire while the call
// is still running. Zero disables a deadline in every runtime.
pub fn should_warn(slow: f64, timeout: f64) -> bool {
    slow > 0.0 && (timeout <= 0.0 || slow < timeout)
}

#[cfg(target_arch = "wasm32")]
#[no_mangle]
pub extern "C" fn abxbus_should_warn(slow: f64, timeout: f64) -> u32 {
    should_warn(slow, timeout) as u32
}

// Native callers store the actual event reference. WASM callers supply an
// opaque reference into their runtime's object table. Only this queue has
// ordering information; a queue jump consumes the same entry as a normal pop.
pub struct PendingEventQueue<T>(VecDeque<T>);

impl<T> Default for PendingEventQueue<T> {
    fn default() -> Self {
        Self(VecDeque::new())
    }
}

impl<T> PendingEventQueue<T> {
    pub fn enqueue(&mut self, event: T, immediate: bool) {
        if immediate {
            self.0.push_front(event);
        } else {
            self.0.push_back(event);
        }
    }

    pub fn next_event(&mut self) -> Option<T> {
        self.0.pop_front()
    }

    pub fn get(&self, index: usize) -> Option<&T> {
        self.0.get(index)
    }

    pub fn remove(&mut self, index: usize) -> Option<T> {
        self.0.remove(index)
    }

    pub fn take(&mut self, matches: impl FnMut(&T) -> bool) -> Option<T> {
        let index = self.0.iter().position(matches)?;
        self.0.remove(index)
    }

    pub fn iter(&self) -> std::collections::vec_deque::Iter<'_, T> {
        self.0.iter()
    }

    #[cfg(not(abxbus_dispatch))]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn clear(&mut self) {
        self.0.clear();
    }
}

// A pause may outlive the bus being cleared. A counter alone would let a
// stale release consume a new pause, or a repeated release resume early.
#[derive(Default)]
pub struct RunloopPauses {
    next: u32,
    active: HashSet<u32>,
}

impl RunloopPauses {
    pub fn request(&mut self) -> u32 {
        loop {
            self.next = self.next.wrapping_add(1);
            if self.next != 0 && self.active.insert(self.next) {
                return self.next;
            }
        }
    }

    pub fn release(&mut self, token: u32) -> bool {
        self.active.remove(&token) && self.active.is_empty()
    }

    pub fn is_paused(&self) -> bool {
        !self.active.is_empty()
    }

    pub fn clear(&mut self) {
        self.active.clear();
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HandlerExecutionState {
    Held,
    Yielded,
    Closed,
}

impl HandlerExecutionState {
    pub fn yield_for_child(&mut self) -> bool {
        if *self != Self::Held {
            return false;
        }
        *self = Self::Yielded;
        true
    }

    pub fn can_reclaim(&self) -> bool {
        *self == Self::Yielded
    }

    pub fn reclaim(&mut self) -> bool {
        // Exit may race with the async acquire. The caller must return the
        // newly acquired permit if the handler no longer owns the call.
        if !self.can_reclaim() {
            return false;
        }
        *self = Self::Held;
        true
    }

    pub fn exit(&mut self) -> bool {
        std::mem::replace(self, Self::Closed) == Self::Held
    }
}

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
            // No sibling can run concurrently or win a race. The host still
            // uses the event's actual lock mode and handler execution context.
            (1, _, _) => Dispatch::Invoke(0),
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
