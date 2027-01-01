//! Build the same dispatch implementation for hosts without a native loader.
//! Hosts keep native wakeup callbacks, never copies of the permit count.

#[path = "../../abxbus-rust/src/dispatch.rs"]
mod dispatch;

use dispatch::{AsyncLockState, HandlerDispatch, PendingEventQueue, RunloopPauses};
use std::cell::RefCell;
use std::collections::BTreeMap;

// A WASM instance runs on one thread at a time. Integer handles avoid
// exposing Rust pointers to the host or allowing duplicate frees.
thread_local! {
    static QUEUES: RefCell<(u32, BTreeMap<u32, PendingEventQueue<u32>>)> = const { RefCell::new((0, BTreeMap::new())) };
    static PAUSES: RefCell<(u32, BTreeMap<u32, RunloopPauses>)> = const { RefCell::new((0, BTreeMap::new())) };
    static DISPATCHES: RefCell<(u32, BTreeMap<u32, HandlerDispatch>)> = const { RefCell::new((0, BTreeMap::new())) };
    static LOCKS: RefCell<(u32,BTreeMap<u32, AsyncLockState<u32>>)> = const { RefCell::new((0,BTreeMap::new())) };
}

fn insert<T>((next, entries): &mut (u32, BTreeMap<u32, T>), value: T) -> u32 {
    loop {
        *next = next.wrapping_add(1);
        if *next != 0 && !entries.contains_key(next) {
            entries.insert(*next, value);
            return *next;
        }
    }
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
pub extern "C" fn abxbus_queue_take(id: u32, event: u32) -> u32 {
    QUEUES.with_borrow_mut(|(_, entries)| {
        entries
            .get_mut(&id)
            .unwrap()
            .take(|e| *e == event)
            .unwrap_or_default()
    })
}

#[no_mangle]
pub extern "C" fn abxbus_pauses_new() -> u32 {
    PAUSES.with_borrow_mut(|entries| insert(entries, RunloopPauses::default()))
}

#[no_mangle]
pub extern "C" fn abxbus_pauses_free(id: u32) {
    PAUSES.with_borrow_mut(|(_, entries)| {
        entries.remove(&id);
    });
}

#[no_mangle]
pub extern "C" fn abxbus_pauses_clear(id: u32) {
    PAUSES.with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().clear());
}

#[no_mangle]
pub extern "C" fn abxbus_request_runloop_pause(id: u32) -> u32 {
    PAUSES.with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().request())
}

#[no_mangle]
pub extern "C" fn abxbus_release_runloop_pause(id: u32, token: u32) -> u32 {
    PAUSES.with_borrow_mut(|(_, entries)| entries.get_mut(&id).unwrap().release(token) as u32)
}

#[no_mangle]
pub extern "C" fn abxbus_is_paused(id: u32) -> u32 {
    PAUSES.with_borrow(|(_, entries)| entries[&id].is_paused() as u32)
}

#[no_mangle]
pub extern "C" fn abxbus_dispatch_new(parallel: u32, first: u32, count: u32) -> u32 {
    DISPATCHES.with_borrow_mut(|entries| {
        insert(
            entries,
            HandlerDispatch::new(parallel != 0, first != 0, count as usize),
        )
    })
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
