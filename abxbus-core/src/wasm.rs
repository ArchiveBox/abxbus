//! Build the same dispatch implementation for hosts without a native loader.
//! Hosts keep native wakeup callbacks, never copies of the permit count.

#[path = "../../abxbus-rust/src/dispatch.rs"]
mod dispatch;
#[path = "../../abxbus-rust/src/types.rs"]
mod types;

use dispatch::{
    AsyncLockState, HandlerDispatch, HandlerExecutionState, PendingEventQueue, RunloopPauses,
};
use std::cell::RefCell;
use std::collections::BTreeMap;

// Host limits can exceed wasm32's usize. Saturate instead of wrapping
// a large limit to zero (which would disable pressure entirely).
#[no_mangle]
pub extern "C" fn abxbus_history_full(size: u32, limit: f64, drop_old: bool) -> bool {
    dispatch::history_full(size as usize, limit.ceil() as usize, drop_old)
}

fn result_status(value: u32) -> Option<types::EventResultStatus> {
    use types::EventResultStatus::*;
    match value {
        0 => Some(Pending),
        1 => Some(Started),
        2 => Some(Completed),
        3 => Some(Error),
        _ => None,
    }
}

#[no_mangle]
pub extern "C" fn abxbus_interrupt_handler(current: u32) -> u32 {
    result_status(current).map_or(0, |state| dispatch::interrupt_handler(state) as u32)
}

#[no_mangle]
pub extern "C" fn abxbus_handler_transition(current: u32, next: u32, epoch_ns: u64) -> *const u8 {
    // The caller holds the live result until this returns. Issue a stamp
    // only on acceptance, in the same WASM crossing as the decision.
    if let (Some(current), Some(next)) = (result_status(current), result_status(next)) {
        if dispatch::handler_transition(current, next) {
            return abxbus_now_iso(epoch_ns);
        }
    }
    std::ptr::null()
}

#[no_mangle]
pub extern "C" fn abxbus_update_result(current: u32, status: u32, fields: u32) -> u32 {
    // Keep the call scalar: no serialization of the host's result or
    // timestamps, only two status codes and field-presence bits.
    let next = dispatch::update_result(
        result_status(current).unwrap_or(types::EventResultStatus::Pending),
        result_status(status),
        fields & 1 != 0,
        fields & 2 != 0,
        fields & 4 != 0,
        fields & 8 != 0,
    );
    next.status as u32 | ((next.start as u32) << 2) | ((next.complete as u32) << 3)
}

#[no_mangle]
pub extern "C" fn abxbus_event_timeout(event: f64, bus: f64) -> f64 {
    dispatch::event_timeout((event >= 0.).then_some(event), Some(bus)).unwrap_or_default()
}

#[no_mangle]
pub extern "C" fn abxbus_handler_timeout(handler: f64, default: f64, event: f64) -> f64 {
    // Negative values cannot be supplied by callers and encode an absent
    // override without confusing it with an explicit zero.
    dispatch::handler_timeout(
        (handler >= 0.0).then_some(handler),
        Some(default),
        Some(event),
    )
    .unwrap_or_default()
}

#[no_mangle]
pub extern "C" fn abxbus_handler_deadline(limit: f64, event: f64) -> f64 {
    dispatch::handler_deadline(Some(limit), (event > 0.).then_some(event)).unwrap_or_default()
}

#[no_mangle]
pub extern "C" fn abxbus_handler_slow_timeout(handler: f64, event: f64, bus: f64) -> f64 {
    let supplied = |seconds: f64| (seconds >= 0.).then_some(seconds);
    dispatch::handler_slow_timeout(supplied(handler), supplied(event), supplied(bus)).unwrap_or(-1.)
}

#[no_mangle]
pub extern "C" fn abxbus_event_lock(event: u32, default: u32) -> u32 {
    use types::EventConcurrencyMode::*;
    let mode = |value| match value {
        1 => Some(GlobalSerial),
        2 => Some(BusSerial),
        3 => Some(Parallel),
        _ => None,
    };
    dispatch::event_lock(mode(event), mode(default).unwrap_or(BusSerial), || 1, || 2).unwrap_or(0)
}

#[no_mangle]
pub extern "C" fn abxbus_parallel_handlers(event: u32, default: u32) -> bool {
    use types::EventHandlerConcurrencyMode::*;
    let mode = |value| match value {
        1 => Some(Serial),
        2 => Some(Parallel),
        _ => None,
    };
    dispatch::parallel_handlers(mode(event), mode(default).unwrap_or(Serial))
}

struct EventClaim {
    sequence: u64,
    waiting_for_lock: u32,
}

#[derive(Default)]
struct LockManager {
    runloop: dispatch::Runloop,
    deadlines: dispatch::TTLDeadlines,
    find_waiters: (u32, BTreeMap<u32, Vec<u8>>),
    in_flight: BTreeMap<Vec<u8>, EventClaim>,
    sequence: u64,
    ttl: dispatch::TTLBackfillPolicy,
    idle: dispatch::IdleCheck,
    pauses: RunloopPauses,
    next: u32,
    first: u32,
    last: u32,
    active: BTreeMap<u32, HandlerContext>,
    current: BTreeMap<u64, u32>,
}

struct HandlerContext {
    wake_runloop: bool,
    entered: u64,
    previous: u32,
    next: u32,
    context: u64,
    parent: u32,
}

impl LockManager {
    // Parallel handlers need not finish in stack order. Link the live
    // invocations so that finishing 50k siblings in registration order
    // doesn't shift the remaining siblings 50k times.
    fn enter(&mut self, context: u64) -> u32 {
        loop {
            self.next = self.next.wrapping_add(1);
            if self.next != 0 && !self.active.contains_key(&self.next) {
                break;
            }
        }
        let id = self.next;
        if self.last == 0 {
            self.first = id;
        } else {
            self.active.get_mut(&self.last).unwrap().next = id;
        }
        // A goroutine nests calls synchronously. JS provides its own
        // async-local context, for which there is no numeric thread ID.
        let (parent, entered) = if context == 0 {
            (0, 0)
        } else {
            // Synchronous nesting can cross managers on the same goroutine.
            // Manager creation order says nothing about the innermost call.
            let entered = ENTERED.with(|seq| {
                seq.set(seq.get().wrapping_add(1));
                seq.get()
            });
            (
                self.current.insert(context, id).unwrap_or_default(),
                entered,
            )
        };
        self.active.insert(
            id,
            HandlerContext {
                wake_runloop: false,
                entered,
                previous: self.last,
                next: 0,
                context,
                parent,
            },
        );
        self.last = id;
        id
    }

    fn exit(&mut self, id: u32) {
        // A callback may still be unwinding after the bus was cleared.
        let Some(entry) = self.active.remove(&id) else {
            return;
        };
        if entry.previous == 0 {
            self.first = entry.next;
        } else {
            self.active.get_mut(&entry.previous).unwrap().next = entry.next;
        }
        if entry.next == 0 {
            self.last = entry.previous;
        } else {
            self.active.get_mut(&entry.next).unwrap().previous = entry.previous;
        }
        if entry.context != 0 {
            if entry.parent == 0 {
                self.current.remove(&entry.context);
            } else {
                self.current.insert(entry.context, entry.parent);
            }
        }
    }
}

// A WASM instance runs on one thread at a time. Integer handles avoid
// exposing Rust pointers to the host or allowing duplicate frees.
thread_local! {
    // One transfer buffer per instance; a call consumes it synchronously
    // before any user code can run. IDs must not be reduced to hashes.
    static EVENT_ID: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    static HISTORY: RefCell<Vec<u32>> = const { RefCell::new(Vec::new()) };
    static ENTERED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static HANDLER_LOCKS: RefCell<(u32, BTreeMap<u32, HandlerExecutionState>)> = const { RefCell::new((0, BTreeMap::new())) };
    static QUEUES: RefCell<(u32, BTreeMap<u32, PendingEventQueue<u32>>)> = const { RefCell::new((0, BTreeMap::new())) };
    static MANAGERS: RefCell<(u32, BTreeMap<u32, LockManager>)> = const { RefCell::new((0, BTreeMap::new())) };
    static QUEUE_JUMPS: RefCell<(u32, BTreeMap<u32, BTreeMap<u32, u32>>)> = const { RefCell::new((0, BTreeMap::new())) };
    static FORWARDED: RefCell<(u32, BTreeMap<u32, Vec<u32>>)> = const { RefCell::new((0, BTreeMap::new())) };
    static DISPATCHES: RefCell<(u32, BTreeMap<u32, HandlerDispatch>)> = const { RefCell::new((0, BTreeMap::new())) };
    static LOCKS: RefCell<(u32,BTreeMap<u32, AsyncLockState<u32>>)> = const { RefCell::new((0,BTreeMap::new())) };
}

fn insert<T>(entries: &mut (u32, BTreeMap<u32, T>), value: T) -> u32 {
    insert_with_limit(entries, value, u32::MAX)
}

fn insert_with_limit<T>(
    (next, entries): &mut (u32, BTreeMap<u32, T>),
    value: T,
    limit: u32,
) -> u32 {
    loop {
        *next = if *next == limit { 1 } else { *next + 1 };
        if !entries.contains_key(next) {
            entries.insert(*next, value);
            return *next;
        }
    }
}

#[no_mangle]
pub extern "C" fn abxbus_handler_lock_new() -> u32 {
    HANDLER_LOCKS.with_borrow_mut(|entries| insert(entries, HandlerExecutionState::Held))
}

#[no_mangle]
pub extern "C" fn abxbus_handler_lock_yield(id: u32) -> bool {
    HANDLER_LOCKS.with_borrow_mut(|(_, entries)| {
        entries
            .get_mut(&id)
            .is_some_and(HandlerExecutionState::yield_for_child)
    })
}

#[no_mangle]
pub extern "C" fn abxbus_handler_lock_can_reclaim(id: u32) -> bool {
    HANDLER_LOCKS.with_borrow(|(_, entries)| {
        entries
            .get(&id)
            .is_some_and(HandlerExecutionState::can_reclaim)
    })
}

#[no_mangle]
pub extern "C" fn abxbus_handler_lock_reclaim(id: u32) -> bool {
    HANDLER_LOCKS.with_borrow_mut(|(_, entries)| {
        entries
            .get_mut(&id)
            .is_some_and(HandlerExecutionState::reclaim)
    })
}

#[no_mangle]
pub extern "C" fn abxbus_handler_lock_exit(id: u32) -> bool {
    HANDLER_LOCKS
        .with_borrow_mut(|(_, entries)| entries.remove(&id).is_some_and(|mut state| state.exit()))
}

#[no_mangle]
pub extern "C" fn abxbus_queue_new() -> u32 {
    QUEUES.with_borrow_mut(|entries| insert(entries, PendingEventQueue::default()))
}

#[no_mangle]
pub extern "C" fn abxbus_queue_free(id: u32) {
    QUEUES.with_borrow_mut(|(_, entries)| {
        entries.remove(&id);
    });
}

#[no_mangle]
pub extern "C" fn abxbus_queue_clear(id: u32) {
    QUEUES.with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().clear());
}

#[no_mangle]
pub extern "C" fn abxbus_queue_len(id: u32) -> u32 {
    QUEUES.with_borrow(|(_, entries)| entries[&id].iter().len() as u32)
}

#[no_mangle]
pub extern "C" fn abxbus_queue_push(id: u32, event: u32) {
    QUEUES.with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().enqueue(event, false));
}

#[no_mangle]
pub extern "C" fn abxbus_queue_get(id: u32, index: u32) -> u32 {
    QUEUES.with_borrow(|(_, entries)| {
        entries[&id]
            .get(index as usize)
            .copied()
            .unwrap_or_default()
    })
}

#[no_mangle]
pub extern "C" fn abxbus_queue_remove(id: u32, index: u32) -> u32 {
    QUEUES.with_borrow_mut(|(_, entries)| {
        let queue = entries.get_mut(&id).unwrap();
        if index == 0 {
            queue.next_event()
        } else {
            queue.remove(index as usize)
        }
        .unwrap_or_default()
    })
}

#[no_mangle]
pub extern "C" fn abxbus_event_id(len: u32) -> *mut u8 {
    EVENT_ID.with_borrow_mut(|buf| {
        buf.resize(len as usize, 0);
        buf.as_mut_ptr()
    })
}

#[no_mangle]
pub extern "C" fn abxbus_history(len: usize) -> *mut u32 {
    HISTORY.with_borrow_mut(|buf| {
        buf.resize(len, 0);
        buf.as_mut_ptr()
    })
}

#[no_mangle]
pub extern "C" fn abxbus_trim_history(limit: usize) -> usize {
    // Each word is a one-based parent index and one eligibility bit. Consume
    // the snapshot before any host callback, then return only removed indices.
    HISTORY.with_borrow_mut(|buf| {
        let parents: Vec<_> = buf
            .iter()
            .map(|v| ((v >> 1) as usize).checked_sub(1))
            .collect();
        let removed = dispatch::history_removals(&parents, limit, |i| buf[i] & 1 != 0);
        for (slot, &idx) in buf.iter_mut().zip(&removed) {
            *slot = idx as u32;
        }
        removed.len()
    })
}

#[no_mangle]
pub extern "C" fn abxbus_now_iso(epoch_ns: u64) -> *const u8 {
    // A synchronous caller copies these bytes before the next WASM call.
    // Do not overwrite the event ID transfer buffer used by dispatch.
    thread_local! {
        static STAMP: std::cell::RefCell<[u8; 30]> = const { std::cell::RefCell::new([0; 30]) };
    }
    STAMP.with_borrow_mut(|buf| {
        *buf = dispatch::format_epoch_ns(dispatch::abxbus_monotonic_ns(epoch_ns));
        buf.as_ptr()
    })
}

#[no_mangle]
pub extern "C" fn abxbus_canonical_utc() -> bool {
    EVENT_ID.with_borrow(|value| dispatch::canonical_utc(value))
}

#[no_mangle]
pub extern "C" fn abxbus_register_find_waiter(id: u32) -> u32 {
    MANAGERS.with_borrow_mut(|(_, entries)| {
        let manager = entries.get_mut(&id).unwrap();
        if manager.runloop.destroyed() {
            return 0;
        }
        EVENT_ID.with_borrow(|pattern| insert(&mut manager.find_waiters, pattern.clone()))
    })
}

#[no_mangle]
pub extern "C" fn abxbus_release_waiter(id: u32, token: u32) -> bool {
    MANAGERS.with_borrow_mut(|(_, entries)| {
        entries
            .get_mut(&id)
            .unwrap()
            .find_waiters
            .1
            .remove(&token)
            .is_some()
    })
}

// Match the exact UTF-8 event type. A predicate runs in the host and may
// reject a candidate, so keep subscriptions until explicit release.
#[no_mangle]
pub extern "C" fn abxbus_next_match(id: u32, after: u32) -> u32 {
    MANAGERS.with_borrow(|(_, entries)| {
        EVENT_ID.with_borrow(|kind| {
            entries[&id]
                .find_waiters
                .1
                .range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded))
                .find_map(|(&id, pattern)| dispatch::matches_pattern(pattern, kind).then_some(id))
                .unwrap_or_default()
        })
    })
}

#[no_mangle]
pub extern "C" fn abxbus_claim_parallel(id: u32, queue: u32, token: u32) -> bool {
    // A concurrent runner or now() can consume this handle during the
    // pending hook. In that case it already owns both dispatch and cleanup.
    QUEUES.with_borrow_mut(|(_, entries)| {
        let queue = entries.get_mut(&queue).unwrap();
        if token == 0 || !queue.iter().rev().any(|&item| item == token) || !abxbus_claim_event(id) {
            return false;
        }
        queue.take_last(|&item| item == token);
        true
    })
}

#[no_mangle]
pub extern "C" fn abxbus_claim_queue_head(
    id: u32,
    queue: u32,
    expected: u32,
    waiting_for_lock: bool,
) -> u32 {
    // A handler can pause the runner or jump the head while the host
    // awaits a permit. Check both again before committing the claim.
    // No callback may run between testing ownership and removing the item.
    if expected == 0 || abxbus_is_paused(id) != 0 || abxbus_queue_get(queue, 0) != expected {
        return 0;
    }
    let claimed = claim_event(id, false, if waiting_for_lock { expected } else { 0 });
    abxbus_queue_remove(queue, 0);
    // A duplicate queue entry for an active event still consumes the
    // reference, but must not start the same event twice.
    if claimed {
        1
    } else {
        2
    }
}

#[no_mangle]
pub extern "C" fn abxbus_claim_immediate(
    id: u32,
    queue: u32,
    token: u32,
    initiator: u32,
    initiating_lock: u32,
    target_lock: u32,
    permit_before_dequeue: bool,
) -> u32 {
    // A normal dequeue can win before now() reaches the queue. Only a
    // runner waiting on the caller's lock can then be reentered. Consume
    // an outstanding entry even when another invocation already owns it.
    if token != 0 {
        QUEUES.with_borrow_mut(|(_, entries)| {
            entries.get_mut(&queue).unwrap().take(|&item| item == token)
        });
    }
    // JS acquires before dequeue. A Go runner can already hold the claim
    // while blocked on the caller's permit. Only an active handler can
    // lend that permit, including to a child on a shared global lock.
    let bypass = (permit_before_dequeue || abxbus_active_handler(initiator, 0) != 0)
        && dispatch::bypass_event_lock(
            id == initiator,
            initiating_lock != 0 && initiating_lock == target_lock,
        );
    if !claim_event(id, bypass, 0) {
        return 0;
    }
    if bypass {
        2
    } else {
        1
    }
}

#[no_mangle]
pub extern "C" fn abxbus_claim_event(id: u32) -> bool {
    claim_event(id, false, 0)
}

fn claim_event(id: u32, reentrant: bool, waiting_for_lock: u32) -> bool {
    MANAGERS.with_borrow_mut(|(_, entries)| {
        let bus = entries.get_mut(&id).unwrap();
        EVENT_ID.with_borrow(|key| {
            let current = bus.in_flight.get_mut(key);
            if bus.runloop.destroyed()
                || !dispatch::claim_event(
                    current.is_none(),
                    reentrant,
                    current
                        .as_ref()
                        .is_some_and(|claim| claim.waiting_for_lock == 0),
                )
            {
                return false;
            }
            if let Some(claim) = current {
                claim.waiting_for_lock = 0;
            } else {
                bus.sequence += 1;
                bus.in_flight.insert(
                    key.clone(),
                    EventClaim {
                        sequence: bus.sequence,
                        waiting_for_lock,
                    },
                );
            }
            true
        })
    })
}

#[no_mangle]
pub extern "C" fn abxbus_begin_event(id: u32, token: u32) -> bool {
    // The original runner and Now race for this transition, not for the
    // first handler result: started middleware can suspend before results
    // exist. Only the winner owns the eventual event_finished call.
    MANAGERS.with_borrow_mut(|(_, entries)| {
        EVENT_ID.with_borrow(|key| {
            entries
                .get_mut(&id)
                .unwrap()
                .in_flight
                .get_mut(key)
                .filter(|claim| claim.waiting_for_lock == token)
                .is_some_and(|claim| std::mem::take(&mut claim.waiting_for_lock) != 0)
        })
    })
}

#[no_mangle]
pub extern "C" fn abxbus_event_active(id: u32) -> bool {
    MANAGERS.with_borrow(|(_, entries)| {
        EVENT_ID.with_borrow(|key| entries[&id].in_flight.contains_key(key))
    })
}

#[no_mangle]
pub extern "C" fn abxbus_event_finished(id: u32) -> bool {
    MANAGERS.with_borrow_mut(|(_, entries)| {
        EVENT_ID.with_borrow(|key| {
            entries
                .get_mut(&id)
                .unwrap()
                .in_flight
                .remove(key)
                .is_some()
        })
    })
}

#[no_mangle]
pub extern "C" fn abxbus_active_count(id: u32) -> usize {
    MANAGERS.with_borrow(|(_, entries)| entries[&id].in_flight.len())
}

#[no_mangle]
pub extern "C" fn abxbus_active_clear(id: u32) {
    MANAGERS.with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().in_flight.clear())
}

#[no_mangle]
pub extern "C" fn abxbus_has_deadlines(id: u32) -> bool {
    MANAGERS.with_borrow(|(_, entries)| !entries[&id].deadlines.is_empty())
}

#[no_mangle]
pub extern "C" fn abxbus_track_ttl(id: u32, deadline: f64) {
    MANAGERS.with_borrow_mut(|(_, entries)| {
        EVENT_ID.with_borrow(|key| {
            entries
                .get_mut(&id)
                .unwrap()
                .deadlines
                .schedule(key, deadline)
        })
    })
}

#[no_mangle]
pub extern "C" fn abxbus_untrack_ttl(id: u32) {
    MANAGERS.with_borrow_mut(|(_, entries)| {
        EVENT_ID.with_borrow(|key| entries.get_mut(&id).unwrap().deadlines.cancel(key))
    })
}

#[no_mangle]
pub extern "C" fn abxbus_clear_ttl(id: u32) {
    MANAGERS.with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().deadlines.clear())
}

#[no_mangle]
pub extern "C" fn abxbus_pop_due(id: u32, now: f64) -> i32 {
    MANAGERS.with_borrow_mut(|(_, entries)| {
        let Some(key) = entries.get_mut(&id).unwrap().deadlines.pop_due(now) else {
            return -1;
        };
        let len = key.len();
        EVENT_ID.replace(key);
        len as i32
    })
}

#[no_mangle]
pub extern "C" fn abxbus_active_ids(id: u32) -> usize {
    // Iteration is public in JS and follows insertion order. Only construct
    // the enumeration when requested; the hot path uses point lookups.
    MANAGERS.with_borrow(|(_, entries)| {
        EVENT_ID.with_borrow_mut(|buf| {
            let mut ids: Vec<_> = entries[&id].in_flight.iter().collect();
            ids.sort_unstable_by_key(|(_, claim)| claim.sequence);
            buf.clear();
            for (key, _) in ids {
                buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
                buf.extend_from_slice(key);
            }
            buf.len()
        })
    })
}

#[no_mangle]
pub extern "C" fn abxbus_schedule_event(id: u32, handler: u32, parallel: bool) -> i32 {
    MANAGERS.with_borrow_mut(|(_, entries)| {
        let manager = entries.get_mut(&id).unwrap();
        if manager.runloop.destroyed() {
            return 0;
        }
        if parallel {
            return 2;
        }
        let Some(context) = manager.active.get_mut(&handler) else {
            return i32::from(manager.runloop.start());
        };
        // All queued serial siblings depend on the same completion. One
        // host waiter is sufficient even if the handler emits 50k children.
        if std::mem::replace(&mut context.wake_runloop, true) {
            0
        } else {
            3
        }
    })
}

#[no_mangle]
pub extern "C" fn abxbus_runloop_next(id: u32, queue: u32) -> i32 {
    // Stop in the same turn that observes the empty queue. Otherwise a
    // concurrent emit can see a running consumer just as it exits and
    // never schedule another one. The claim rechecks after any host await.
    MANAGERS.with_borrow_mut(|(_, entries)| {
        let manager = entries.get_mut(&id).unwrap();
        if manager.runloop.destroyed() || abxbus_queue_len(queue) == 0 {
            manager.runloop.stop();
            0
        } else if manager.pauses.is_paused() {
            -1
        } else {
            1
        }
    })
}

#[no_mangle]
pub extern "C" fn abxbus_runloop_start(id: u32) -> bool {
    MANAGERS.with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().runloop.start())
}

#[no_mangle]
pub extern "C" fn abxbus_runloop_stop(id: u32) {
    MANAGERS.with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().runloop.stop())
}

#[no_mangle]
pub extern "C" fn abxbus_runloop_destroy(id: u32) -> bool {
    MANAGERS.with_borrow_mut(|(_, entries)| {
        let manager = entries.get_mut(&id).unwrap();
        manager.in_flight.clear();
        manager.find_waiters.1.clear();
        manager.runloop.destroy()
    })
}

#[no_mangle]
pub extern "C" fn abxbus_runloop_running(id: u32) -> bool {
    MANAGERS.with_borrow(|(_, entries)| entries[&id].runloop.running())
}

#[no_mangle]
pub extern "C" fn abxbus_runloop_destroyed(id: u32) -> bool {
    MANAGERS.with_borrow(|(_, entries)| entries[&id].runloop.destroyed())
}

#[no_mangle]
pub extern "C" fn abxbus_lock_manager_new() -> u32 {
    // Single-bus events refer directly to this registration, even after
    // destruction. Never recycle the ID for another bus in this instance.
    MANAGERS.with_borrow_mut(|(next, entries)| {
        assert!(*next < FORWARDED_BIT - 1);
        *next += 1;
        entries.insert(*next, LockManager::default());
        *next
    })
}

// Labels and event IDs survive serialization. Neither denotes a live
// acceptance. Keep the common single-bus case allocation-free; only
// forwarding needs a separate ordered list and a host cleanup callback.
const FORWARDED_BIT: u32 = 1 << 31;

#[no_mangle]
pub extern "C" fn abxbus_attach_bus(path: u32, manager: u32) -> u32 {
    if path == 0 || path == manager {
        return manager;
    }
    FORWARDED.with_borrow_mut(|entries| {
        if path & FORWARDED_BIT == 0 {
            return FORWARDED_BIT
                | insert_with_limit(entries, vec![path, manager], FORWARDED_BIT - 1);
        }
        let buses = entries.1.get_mut(&(path & !FORWARDED_BIT)).unwrap();
        if !buses.contains(&manager) {
            buses.push(manager);
        }
        path
    })
}

#[no_mangle]
pub extern "C" fn abxbus_bus_on_path(path: u32, index: usize) -> u32 {
    if path & FORWARDED_BIT == 0 {
        return if index == 0 { path } else { 0 };
    }
    FORWARDED.with_borrow(|(_, entries)| {
        entries[&(path & !FORWARDED_BIT)]
            .get(index)
            .copied()
            .unwrap_or_default()
    })
}

#[no_mangle]
pub extern "C" fn abxbus_free_path(path: u32) {
    FORWARDED.with_borrow_mut(|(_, entries)| {
        entries.remove(&(path & !FORWARDED_BIT));
    });
}

#[no_mangle]
pub extern "C" fn abxbus_lock_manager_free(id: u32) {
    MANAGERS.with_borrow_mut(|(_, entries)| {
        entries.remove(&id);
    });
}

#[no_mangle]
pub extern "C" fn abxbus_lock_manager_clear(id: u32) {
    MANAGERS.with_borrow_mut(|(_, entries)| {
        let manager = entries.get_mut(&id).unwrap();
        manager.pauses.clear();
        manager.idle = dispatch::IdleCheck::default();
        manager.active.clear();
        manager.current.clear();
        manager.first = 0;
        manager.last = 0;
    });
}

#[no_mangle]
pub extern "C" fn abxbus_handler_ttl_changed() {
    dispatch::handler_ttl_changed();
}

#[no_mangle]
pub extern "C" fn abxbus_ttl_backfill_policy_changed(id: u32, event: f64, result: f64) -> bool {
    MANAGERS.with_borrow_mut(|(_, entries)| {
        entries.get_mut(&id).unwrap().ttl.changed(
            (!event.is_nan()).then_some(event),
            (!result.is_nan()).then_some(result),
        )
    })
}

#[no_mangle]
pub extern "C" fn abxbus_check_idle(id: u32, idle: bool) -> bool {
    MANAGERS.with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().idle.observe(idle))
}

#[no_mangle]
pub extern "C" fn abxbus_handler_enter(id: u32, context: u64) -> u32 {
    MANAGERS.with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().enter(context))
}

#[no_mangle]
pub extern "C" fn abxbus_handler_exit(id: u32, token: u32) {
    MANAGERS.with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().exit(token));
}

#[no_mangle]
pub extern "C" fn abxbus_handler_manager(context: u64) -> u32 {
    MANAGERS.with_borrow(|(_, entries)| {
        entries
            .iter()
            .filter_map(|(&id, manager)| {
                let token = manager.current.get(&context)?;
                Some((manager.active[token].entered, id))
            })
            .max()
            .map(|(_, id)| id)
            .unwrap_or_default()
    })
}

#[no_mangle]
pub extern "C" fn abxbus_active_handler(id: u32, context: u64) -> u32 {
    MANAGERS.with_borrow(|(_, entries)| {
        let manager = &entries[&id];
        if context == 0 {
            manager.last
        } else {
            manager.current.get(&context).copied().unwrap_or_default()
        }
    })
}

#[no_mangle]
pub extern "C" fn abxbus_next_handler(id: u32, previous: u32) -> u32 {
    MANAGERS.with_borrow(|(_, entries)| {
        let manager = &entries[&id];
        if previous == 0 {
            manager.first
        } else {
            manager.active[&previous].next
        }
    })
}

#[no_mangle]
pub extern "C" fn abxbus_queue_jump_pause(
    jump: u32,
    manager: u32,
    initiator: u32,
    event: u32,
    default: u32,
) -> u32 {
    // A handler holds its pause across successive serial children. A
    // forwarding pass instead pauses only the other accepted buses and
    // releases them together, independently of the handler's lifetime.
    if manager == initiator || (initiator == 0 && abxbus_event_lock(event, default) == 0) {
        return jump;
    }
    QUEUE_JUMPS.with_borrow_mut(|entries| {
        let jump = if jump == 0 {
            insert(entries, BTreeMap::new())
        } else {
            jump
        };
        entries
            .1
            .get_mut(&jump)
            .unwrap()
            .entry(manager)
            .or_insert_with(|| abxbus_request_runloop_pause(manager));
        jump
    })
}

#[no_mangle]
pub extern "C" fn abxbus_release_queue_jump(jump: u32) -> u32 {
    // Only the final outstanding pause wakes a host channel or promise.
    // A manager can be cleared or collected while a child is running.
    QUEUE_JUMPS.with_borrow_mut(|(_, jumps)| {
        let Some(pauses) = jumps.get_mut(&jump) else {
            return 0;
        };
        while let Some((id, token)) = pauses.pop_first() {
            if MANAGERS.with_borrow_mut(|(_, entries)| {
                entries
                    .get_mut(&id)
                    .is_some_and(|m| m.pauses.release(token))
            }) {
                return id;
            }
        }
        jumps.remove(&jump);
        0
    })
}

#[no_mangle]
pub extern "C" fn abxbus_request_runloop_pause(id: u32) -> u32 {
    MANAGERS.with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().pauses.request())
}

#[no_mangle]
pub extern "C" fn abxbus_release_runloop_pause(id: u32, token: u32) -> u32 {
    MANAGERS
        .with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().pauses.release(token) as u32)
}

#[no_mangle]
pub extern "C" fn abxbus_is_paused(id: u32) -> u32 {
    MANAGERS.with_borrow(|(_, entries)| entries[&id].pauses.is_paused() as u32)
}

#[no_mangle]
pub extern "C" fn abxbus_dispatch_new(
    mode: u32,
    default_mode: u32,
    completion: u32,
    default_completion: u32,
    count: u32,
) -> u32 {
    use types::EventHandlerCompletionMode::*;
    let parse = |value| match value {
        1 => Some(All),
        2 => Some(First),
        _ => None,
    };
    DISPATCHES.with_borrow_mut(|entries| {
        insert(
            entries,
            HandlerDispatch::new(
                abxbus_parallel_handlers(mode, default_mode),
                parse(completion),
                parse(default_completion).unwrap_or(All),
                count as usize,
            ),
        )
    })
}

#[no_mangle]
pub extern "C" fn abxbus_dispatch_first(id: u32) -> bool {
    DISPATCHES.with_borrow(|(_, entries)| entries[&id].first())
}

#[no_mangle]
pub extern "C" fn abxbus_dispatch_start(id: u32) -> i32 {
    DISPATCHES.with_borrow(|(_, entries)| entries[&id].start().code())
}

#[no_mangle]
pub extern "C" fn abxbus_dispatch_finish(id: u32, included: u32) -> i32 {
    DISPATCHES
        .with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().finish(included != 0).code())
}

#[no_mangle]
pub extern "C" fn abxbus_dispatch_free(id: u32) {
    DISPATCHES.with_borrow_mut(|(_, entries)| {
        entries.remove(&id);
    });
}

#[no_mangle]
pub extern "C" fn abxbus_lock_new() -> u32 {
    LOCKS.with_borrow_mut(|entries| insert(entries, AsyncLockState::default()))
}

#[no_mangle]
pub extern "C" fn abxbus_lock_free(id: u32) {
    LOCKS.with_borrow_mut(|(_, locks)| {
        locks.remove(&id);
    });
}

#[no_mangle]
pub extern "C" fn abxbus_lock_acquire(id: u32, size: u32, waiter: u32) -> u32 {
    LOCKS.with_borrow_mut(|(_, locks)| {
        let lock = locks.get_mut(&id).unwrap();
        lock.acquire(size as usize, || waiter) as u32
    })
}

#[no_mangle]
pub extern "C" fn abxbus_lock_release(id: u32) -> u32 {
    LOCKS.with_borrow_mut(|(_, locks)| locks.get_mut(&id).unwrap().release().unwrap_or_default())
}

#[no_mangle]
pub extern "C" fn abxbus_lock_cancel(id: u32, waiter: u32) -> u32 {
    LOCKS.with_borrow_mut(|(_, locks)| {
        locks
            .get_mut(&id)
            .unwrap()
            .cancel(|w| *w == waiter)
            .unwrap_or_default()
    })
}

#[no_mangle]
pub extern "C" fn abxbus_lock_in_use(id: u32) -> u32 {
    LOCKS.with_borrow(|(_, locks)| locks[&id].in_use as u32)
}
