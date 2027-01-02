//! Shared by the native runner and the embedded hosts. No handler payload
//! crosses this boundary: the host reports the validated outcome of a call.
//! A first-result *wait* never changes which handlers may run.

use crate::types::{
    EventConcurrencyMode, EventHandlerCompletionMode, EventHandlerConcurrencyMode,
    EventResultStatus,
};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};

// A queued wakeup can arrive after destroy. A single state transition
// prevents it from starting a second runner or reviving a closed bus.
#[derive(Default, PartialEq, Eq)]
pub enum Runloop {
    #[default]
    Stopped,
    // An immediate host dispatch starts the bus without a queue thread.
    // The first contended emit must still be able to start that thread.
    #[cfg(not(abxbus_dispatch))]
    Inline,
    Running,
    Destroyed,
}

impl Runloop {
    pub fn start(&mut self) -> bool {
        if self.destroyed() || *self == Self::Running {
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
        !matches!(self, Self::Stopped | Self::Destroyed)
    }
    pub fn destroyed(&self) -> bool {
        *self == Self::Destroyed
    }
}

pub fn matches_pattern(pattern: &[u8], kind: &[u8]) -> bool {
    pattern == b"*" || pattern == kind
}

// Resolve each ancestor once, irrespective of fanout. Only the live
// statuses at dispatch count: a failed ancestor does not consume depth.
// This is deliberately local to the dispatch, never stored on the bus.
#[cfg(not(abxbus_dispatch))]
#[derive(Default)]
pub struct HandlerDepths {
    counts: HashMap<String, usize>,
    visited: HashSet<String>,
}

#[cfg(not(abxbus_dispatch))]
impl HandlerDepths {
    pub fn visit(&mut self, id: &str) -> bool {
        self.visited.insert(id.to_owned())
    }

    pub fn record(&mut self, handler: &str, status: EventResultStatus) {
        if status != EventResultStatus::Error {
            *self.counts.entry(handler.to_owned()).or_default() += 1;
        }
    }

    pub fn depth(&self, handler: &str) -> usize {
        self.counts.get(handler).copied().unwrap_or_default()
    }
}

// Automatic handler transitions cannot overwrite a result that was
// cancelled or timed out while host code was still running. Explicit
// EventResult.update calls are user edits and have separate semantics.
pub fn handler_transition(current: EventResultStatus, next: EventResultStatus) -> bool {
    use EventResultStatus::*;
    match next {
        Started => current == Pending,
        Completed | Error => matches!(current, Pending | Started),
        Pending => false,
    }
}

// Timeouts and first-completion races interrupt only live invocations.
// A pending callback has no task to abort. Consult its status, not the
// timestamp: explicit updates can supply a timestamp independently.
#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum HandlerInterruption {
    None,
    Cancel,
    Abort,
}

pub fn interrupt_handler(status: EventResultStatus) -> HandlerInterruption {
    use EventResultStatus::*;
    match status {
        Pending => HandlerInterruption::Cancel,
        Started => HandlerInterruption::Abort,
        Completed | Error => HandlerInterruption::None,
    }
}

pub struct ResultUpdate {
    pub status: EventResultStatus,
    pub start: bool,
    pub complete: bool,
}

// A supplied value can be null. Only field presence controls the transition;
// explicit status wins even for partial updates and timestamp reuse.
pub fn update_result(
    current: EventResultStatus,
    status: Option<EventResultStatus>,
    result: bool,
    error: bool,
    started: bool,
    completed: bool,
) -> ResultUpdate {
    use EventResultStatus::*;
    let status = status.unwrap_or(if error {
        Error
    } else if result {
        Completed
    } else {
        current
    });
    ResultUpdate {
        status,
        start: !started && status != Pending,
        complete: !completed && matches!(status, Completed | Error),
    }
}

// Parent indices refer to a single ordered snapshot of live objects. IDs and
// retention can change between trims, so never persist this graph on the bus.
pub fn history_removals(
    parents: &[Option<usize>],
    limit: usize,
    eligible: impl Fn(usize) -> bool,
) -> Vec<usize> {
    let n = parents.len();
    if n <= limit {
        return Vec::new();
    }
    // Disabled history keeps only in-flight events, regardless of ancestry.
    if limit == 0 {
        return (0..n).filter(|&i| eligible(i)).collect();
    }
    let mut children = vec![0usize; n];
    for parent in parents.iter().flatten() {
        children[*parent] += 1;
    }
    // A parent freed by eviction goes behind all existing leaves. Cycles
    // never become leaves and cannot cause an infinite reclamation loop.
    let mut leaves: Vec<_> = (0..n)
        .filter(|&i| children[i] == 0 && eligible(i))
        .take(n - limit)
        .collect();
    let mut cursor = 0;
    while cursor < leaves.len() && leaves.len() < n - limit {
        if let Some(parent) = parents[leaves[cursor]] {
            children[parent] -= 1;
            if children[parent] == 0 && eligible(parent) {
                leaves.push(parent);
            }
        }
        cursor += 1;
    }
    leaves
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

// Fixed-width UTC output for the native and standalone WASM builds. Do
// the civil-date calculation once, without constructing a host Date or
// converting a fractional second through floating point.
pub fn format_epoch_ns(ns: u64) -> [u8; 30] {
    let seconds = ns / 1_000_000_000;
    // Count March-based years so February's variable length falls at
    // the end of a year. Gregorian 400-year eras contain 146097 days.
    let days = (seconds / 86400) as u32 + 719468;
    let era = days / 146097;
    let day = days % 146097;
    let year = (day - day / 1460 + day / 36524 - day / 146096) / 365;
    let ordinal = day - (365 * year + year / 4 - year / 100);
    let month = (5 * ordinal + 2) / 153;
    let date = ordinal - (153 * month + 2) / 5 + 1;
    let year = year + era * 400 + u32::from(month >= 10);
    let month = if month >= 10 { month - 9 } else { month + 3 };
    let time = (seconds % 86400) as u32;
    let mut out = *b"0000-00-00T00:00:00.000000000Z";
    fn pair(buf: &mut [u8; 30], i: usize, n: u32) {
        buf[i] = b'0' + (n / 10) as u8;
        buf[i + 1] = b'0' + (n % 10) as u8;
    }
    pair(&mut out, 0, year / 100);
    pair(&mut out, 2, year % 100);
    pair(&mut out, 5, month);
    pair(&mut out, 8, date);
    pair(&mut out, 11, time / 3600);
    pair(&mut out, 14, time / 60 % 60);
    pair(&mut out, 17, time % 60);
    let mut fraction = (ns % 1_000_000_000) as u32;
    for digit in out[20..29].iter_mut().rev() {
        *digit += (fraction % 10) as u8;
        fraction /= 10;
    }
    out
}

#[cfg(all(test, not(abxbus_dispatch)))]
#[test]
fn epoch_ns_matches_chrono() {
    // Cover every day through the supported years, including 2000's
    // leap day and the missing leap days in 2100, 2200 and 2300.
    for day in 0..193_580_u64 {
        let ns = day * 86_400_000_000_000 + 86_399_012_345_678;
        let expected = chrono::DateTime::from_timestamp((ns / 1_000_000_000) as i64, 12_345_678)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
        assert_eq!(format_epoch_ns(ns).as_slice(), expected.as_bytes());
    }
}

// Exact output shape of now_iso. A valid canonical timestamp can pass
// through unchanged; offsets, rollover and other precisions still need
// the host parser and its original normalization/error semantics.
pub fn canonical_utc(value: &[u8]) -> bool {
    let Ok(s): Result<&[u8; 30], _> = value.try_into() else {
        return false;
    };
    if [s[4], s[7], s[10], s[13], s[16], s[19], s[29]] != *b"--T::.Z"
        || !s[20..29].iter().all(u8::is_ascii_digit)
    {
        return false;
    }
    let pair = |i: usize| {
        let a = s[i].wrapping_sub(b'0');
        let b = s[i + 1].wrapping_sub(b'0');
        if a > 9 || b > 9 {
            100
        } else {
            u32::from(a * 10 + b)
        }
    };
    let year = pair(0) * 100 + pair(2);
    if pair(2) == 100
        || !(1991..2500).contains(&year)
        || pair(11) >= 24
        || pair(14) >= 60
        || pair(17) >= 60
    {
        return false;
    }
    let days = match pair(5) {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        _ => return false,
    };
    (1..=days).contains(&pair(8))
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

// Awaiting a sibling or an unrelated event can jump the queue but must
// never transfer cancellation or completion ownership to that caller.
#[no_mangle]
pub extern "C" fn abxbus_blocks_parent_completion(
    same_event: bool,
    same_parent: bool,
    same_handler: bool,
    linked: bool,
) -> bool {
    !same_event && same_parent && same_handler && linked
}

// Capacity is checked before acquiring a pending slot. Zero disables
// retention, not dispatch; dropping buses trim after insertion instead.
pub fn history_full(size: usize, limit: usize, drop_old: bool) -> bool {
    !drop_old && limit > 0 && size >= limit
}

// A timestamp can survive serialization even if the status field was
// omitted. Replaying such an event must never run its handlers again.
#[no_mangle]
pub extern "C" fn abxbus_should_skip_handler_execution(completed: bool, stamped: bool) -> bool {
    completed || stamped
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

// Dispatch and result readers must agree on the winner. Forwarding returns
// an event reference, not the downstream handler's value.
#[no_mangle]
pub extern "C" fn abxbus_default_result_include(
    completed: bool,
    has_value: bool,
    error: bool,
    forwarded: bool,
) -> bool {
    completed && has_value && !error && !forwarded
}

// A published subset is readable while siblings still run. Between the
// last return and completion, list readers need the completion barrier;
// first-result readers must not delay the remaining work.
#[no_mangle]
pub extern "C" fn abxbus_results_ready(
    started: bool,
    first: bool,
    settled: bool,
    pending: bool,
) -> bool {
    settled && (!started || first || pending)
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

// Zero explicitly disables a deadline. Select the winning setting before
// filtering it so an outer default cannot silently turn it back on.
pub fn event_timeout(event: Option<f64>, bus: Option<f64>) -> Option<f64> {
    event.or(bus).filter(|seconds| *seconds > 0.0)
}

// Select the override before discarding a disabled timeout: zero suppresses
// the handler default but cannot extend the enclosing event's deadline.
pub fn handler_timeout(
    handler: Option<f64>,
    default: Option<f64>,
    event: Option<f64>,
) -> Option<f64> {
    let handler = event_timeout(handler, default);
    let event = event.filter(|seconds| *seconds > 0.0);
    match (handler, event) {
        (Some(a), Some(b)) => Some(a.min(b)),
        _ => handler.or(event),
    }
}

// A handler timer is only needed if it wins outright. The enclosing
// event owns ties, including the error type and descendant cancellation.
// A remaining budget of zero means expired, not disabled.
pub fn handler_deadline(limit: Option<f64>, remaining: Option<f64>) -> Option<f64> {
    limit.filter(|limit| *limit > 0.0 && remaining.is_none_or(|left| *limit < left))
}

pub fn handler_slow_timeout(
    handler: Option<f64>,
    event: Option<f64>,
    bus: Option<f64>,
) -> Option<f64> {
    // Select before checking for zero: it explicitly disables warnings.
    handler.or(event).or(bus)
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

    // Parallel emit normally reclaims the item it just appended. A peer
    // may have enqueued another event, but cannot reuse its live handle.
    pub fn take_last(&mut self, matches: impl FnMut(&T) -> bool) -> Option<T> {
        let index = self.0.iter().rposition(matches)?;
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
    pub fn new(
        parallel: bool,
        completion: Option<EventHandlerCompletionMode>,
        default: EventHandlerCompletionMode,
        total: usize,
    ) -> Self {
        // Only the event and bus settings control cancellation. A waiter
        // may leave after the first result without changing this dispatch.
        let first = completion.unwrap_or(default) == EventHandlerCompletionMode::First;
        Self {
            parallel,
            first,
            total,
            completed: 0,
        }
    }

    pub fn first(&self) -> bool {
        self.first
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
