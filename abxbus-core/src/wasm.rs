//! Build the same dispatch implementation for hosts without a native loader.
//! Hosts keep native wakeup callbacks, never copies of the permit count.

#[path = "../../abxbus-rust/src/dispatch.rs"]
mod dispatch;

use dispatch::AsyncLockState;
use std::cell::RefCell;
use std::collections::BTreeMap;

// A WASM instance runs on one thread at a time. Integer handles avoid
// exposing Rust pointers to the host or allowing duplicate frees.
thread_local! {
    static LOCKS: RefCell<(u32,BTreeMap<u32, AsyncLockState<u32>>)> = const { RefCell::new((0,BTreeMap::new())) };
}

#[no_mangle]
pub extern "C" fn abxbus_lock_new() -> u32 {
    LOCKS.with_borrow_mut(|(next, locks)| {
        loop {
            *next = next.wrapping_add(1);
            if *next != 0 && !locks.contains_key(next) {
                break;
            }
        }
        locks.insert(*next, AsyncLockState::default());
        *next
    })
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
