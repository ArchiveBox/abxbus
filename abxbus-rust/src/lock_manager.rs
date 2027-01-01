use std::{
    collections::HashMap,
    sync::{Arc, Condvar, Mutex as StdMutex},
    thread::{self, ThreadId},
    time::{Duration, Instant},
};

use parking_lot::{Mutex, ReentrantMutex, ReentrantMutexGuard};

#[cfg(all(unix, feature = "tachyon"))]
use crate::protocol::{CoreToHostMessage as Reply, HostToCoreMessage as Request};

use crate::{
    base_event::BaseEvent,
    dispatch::{
        event_lock, parallel_handlers, AsyncLockState, HandlerExecutionState, RunloopPauses,
    },
    event_bus::EventBus,
    event_result::EventResult,
};

#[derive(Clone)]
pub struct AsyncLock {
    inner: Arc<AsyncLockInner>,
}

struct AsyncLockInner {
    size: Option<usize>,
    state: StdMutex<AsyncLockState<Arc<AsyncLockWaiter>>>,
    waiters_changed: Condvar,
}

#[derive(Default)]
struct AsyncLockWaiter {
    ready: StdMutex<bool>,
    cvar: Condvar,
}

pub struct AsyncLockGuard {
    lock: AsyncLock,
    active: bool,
}

impl AsyncLock {
    pub fn new(size: usize) -> Self {
        assert!(size > 0, "AsyncLock size must be greater than zero");
        Self {
            inner: Arc::new(AsyncLockInner {
                size: Some(size),
                state: StdMutex::new(AsyncLockState::default()),
                waiters_changed: Condvar::new(),
            }),
        }
    }

    pub fn infinite() -> Self {
        Self {
            inner: Arc::new(AsyncLockInner {
                size: None,
                state: StdMutex::new(AsyncLockState::default()),
                waiters_changed: Condvar::new(),
            }),
        }
    }

    pub fn acquire(&self) -> AsyncLockGuard {
        let Some(size) = self.inner.size else {
            return AsyncLockGuard {
                lock: self.clone(),
                active: false,
            };
        };

        let waiter = {
            let mut state = self.inner.state.lock().expect("async lock state");
            if state.acquire(size, || Arc::new(AsyncLockWaiter::default())) {
                return AsyncLockGuard {
                    lock: self.clone(),
                    active: true,
                };
            }

            self.inner.waiters_changed.notify_all();
            state.waiters.back().expect("queued waiter").clone()
        };

        let mut ready = waiter.ready.lock().expect("async lock waiter");
        while !*ready {
            ready = waiter.cvar.wait(ready).expect("async lock waiter");
        }

        AsyncLockGuard {
            lock: self.clone(),
            active: true,
        }
    }

    pub fn release(&self) {
        let Some(_size) = self.inner.size else {
            return;
        };

        let next_waiter = {
            let mut state = self.inner.state.lock().expect("async lock state");
            let next = state.release();
            if next.is_some() {
                self.inner.waiters_changed.notify_all();
            }
            next
        };

        if let Some(waiter) = next_waiter {
            let mut ready = waiter.ready.lock().expect("async lock waiter");
            *ready = true;
            waiter.cvar.notify_one();
        }
    }

    pub fn in_use(&self) -> usize {
        self.inner.state.lock().expect("async lock state").in_use
    }

    pub fn waiters_len(&self) -> usize {
        self.inner
            .state
            .lock()
            .expect("async lock state")
            .waiters
            .len()
    }

    pub fn wait_until_waiters(&self, expected: usize) {
        let mut state = self.inner.state.lock().expect("async lock state");
        while state.waiters.len() != expected {
            state = self
                .inner
                .waiters_changed
                .wait(state)
                .expect("async lock waiters changed");
        }
    }
}

impl Drop for AsyncLockGuard {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.lock.release();
        }
    }
}

pub fn run_with_lock<T, E>(
    lock: Option<&AsyncLock>,
    run: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    let _guard = lock.map(AsyncLock::acquire);
    run()
}

pub struct HandlerLock {
    lock: Option<AsyncLock>,
    state: StdMutex<HandlerExecutionState>,
    guard: StdMutex<Option<AsyncLockGuard>>,
}

impl HandlerLock {
    pub fn new_held(lock: AsyncLock, guard: AsyncLockGuard) -> Self {
        Self {
            lock: Some(lock),
            state: StdMutex::new(HandlerExecutionState::Held),
            guard: StdMutex::new(Some(guard)),
        }
    }

    pub fn null() -> Self {
        Self {
            lock: None,
            state: StdMutex::new(HandlerExecutionState::Held),
            guard: StdMutex::new(None),
        }
    }

    pub fn yield_handler_lock_for_child_run(&self) -> bool {
        let mut state = self.state.lock().expect("handler lock state");
        if self.lock.is_none() || !state.yield_for_child() {
            return false;
        }
        self.guard.lock().expect("handler lock guard").take();
        true
    }

    pub fn reclaim_handler_lock_if_running(&self) -> bool {
        let Some(lock) = self.lock.clone() else {
            return false;
        };
        if !self.state.lock().expect("handler lock state").can_reclaim() {
            return false;
        }

        let guard = lock.acquire();
        let mut state = self.state.lock().expect("handler lock state");
        if !state.reclaim() {
            drop(guard);
            return false;
        }

        *self.guard.lock().expect("handler lock guard") = Some(guard);
        true
    }

    pub fn exit_handler_run(&self) {
        let mut state = self.state.lock().expect("handler lock state");
        if state.exit() {
            self.guard.lock().expect("handler lock guard").take();
        }
    }

    pub fn run_queue_jump<T>(&self, run: impl FnOnce() -> T) -> T {
        let yielded = self.yield_handler_lock_for_child_run();
        let value = run();
        if yielded {
            self.reclaim_handler_lock_if_running();
        }
        value
    }
}

#[derive(Default, Clone)]
pub struct ReentrantLock {
    lock: Arc<ReentrantMutex<()>>,
    // A daemon dispatch can resume on another worker after an IPC reply.
    // Unlike a native callback, it cannot hold a thread-affine guard.
    pub(crate) host: Arc<futures::lock::Mutex<()>>,
    state: Arc<StdMutex<ReentrantLockState>>,
}

#[derive(Default)]
struct ReentrantLockState {
    actual_holders: usize,
    thread_depths: HashMap<ThreadId, usize>,
}

pub struct ReentrantLockGuard<'a> {
    lock: &'a ReentrantLock,
    actual_guard: Option<ReentrantMutexGuard<'a, ()>>,
}

pub struct ReentrantContextMark<'a> {
    lock: &'a ReentrantLock,
    thread_id: ThreadId,
    previous_depth: usize,
    restored: bool,
}

impl ReentrantLock {
    pub fn lock(&self) -> ReentrantLockGuard<'_> {
        let current_depth = self.depth();
        if current_depth > 0 {
            self.set_depth_for_current_thread(current_depth + 1);
            return ReentrantLockGuard {
                lock: self,
                actual_guard: None,
            };
        }

        let guard = self.lock.lock();
        {
            let mut state = self.state.lock().expect("reentrant lock state");
            state.actual_holders += 1;
            state.thread_depths.insert(thread::current().id(), 1);
        }
        ReentrantLockGuard {
            lock: self,
            actual_guard: Some(guard),
        }
    }

    pub fn locked(&self) -> bool {
        self.state
            .lock()
            .expect("reentrant lock state")
            .actual_holders
            > 0
    }

    pub fn depth(&self) -> usize {
        self.state
            .lock()
            .expect("reentrant lock state")
            .thread_depths
            .get(&thread::current().id())
            .copied()
            .unwrap_or(0)
    }

    pub fn mark_held_in_current_context(&self) -> ReentrantContextMark<'_> {
        let thread_id = thread::current().id();
        let previous_depth = {
            let mut state = self.state.lock().expect("reentrant lock state");
            let previous_depth = state.thread_depths.get(&thread_id).copied().unwrap_or(0);
            state.thread_depths.insert(thread_id, previous_depth + 1);
            previous_depth
        };
        ReentrantContextMark {
            lock: self,
            thread_id,
            previous_depth,
            restored: false,
        }
    }

    fn set_depth_for_current_thread(&self, depth: usize) {
        let mut state = self.state.lock().expect("reentrant lock state");
        Self::set_thread_depth(&mut state, thread::current().id(), depth);
    }

    fn set_thread_depth(state: &mut ReentrantLockState, thread_id: ThreadId, depth: usize) {
        if depth == 0 {
            state.thread_depths.remove(&thread_id);
        } else {
            state.thread_depths.insert(thread_id, depth);
        }
    }
}

impl Drop for ReentrantLockGuard<'_> {
    fn drop(&mut self) {
        let thread_id = thread::current().id();
        let mut state = self.lock.state.lock().expect("reentrant lock state");
        let depth = state.thread_depths.get(&thread_id).copied().unwrap_or(0);
        let next_depth = depth.saturating_sub(1);
        ReentrantLock::set_thread_depth(&mut state, thread_id, next_depth);
        if self.actual_guard.is_some() {
            state.actual_holders = state.actual_holders.saturating_sub(1);
        }
        drop(state);
        self.actual_guard.take();
    }
}

impl ReentrantContextMark<'_> {
    pub fn restore(&mut self) {
        if self.restored {
            return;
        }
        self.restored = true;
        let mut state = self.lock.state.lock().expect("reentrant lock state");
        ReentrantLock::set_thread_depth(&mut state, self.thread_id, self.previous_depth);
    }
}

impl Drop for ReentrantContextMark<'_> {
    fn drop(&mut self) {
        self.restore();
    }
}

#[derive(Default)]
pub struct LockManager {
    // A guard may outlive its EventBus. It must not keep a disconnected
    // session (or any of the session's outstanding pauses) alive.
    #[cfg(all(unix, feature = "tachyon"))]
    pub(crate) shared_bus: std::sync::OnceLock<std::sync::Weak<EventBus>>,
    locks: Mutex<HashMap<String, Arc<ReentrantLock>>>,
    pauses: StdMutex<RunloopPauses>,
    pause_cvar: Condvar,
    resumed: event_listener::Event,
}

impl LockManager {
    pub fn get_lock(&self, key: &str) -> Arc<ReentrantLock> {
        let mut locks = self.locks.lock();
        locks
            .entry(key.to_string())
            .or_insert_with(|| Arc::new(ReentrantLock::default()))
            .clone()
    }

    pub fn clear(&self) {
        self.locks.lock().clear();
        self.pauses.lock().expect("pauses").clear();
        self.pause_cvar.notify_all();
        self.resumed.notify(usize::MAX);
    }

    pub fn get_lock_for_event(
        &self,
        bus: &EventBus,
        event: &Arc<BaseEvent>,
    ) -> Option<Arc<ReentrantLock>> {
        let mode = event.inner.lock().event_concurrency;
        event_lock(
            mode,
            bus.event_concurrency,
            || bus.global_serial_lock.clone(),
            || bus.event_bus_serial_lock(),
        )
    }

    pub fn get_lock_for_event_handler(
        &self,
        _bus: &EventBus,
        event: &Arc<BaseEvent>,
        _event_result: &EventResult,
    ) -> Option<Arc<ReentrantLock>> {
        let inner = event.inner.lock();
        if parallel_handlers(
            inner.event_handler_concurrency,
            _bus.event_handler_concurrency,
        ) {
            return None;
        }
        let key = format!("handler:{}", inner.event_id);
        drop(inner);
        Some(self.get_lock(&key))
    }

    #[cfg(all(unix, feature = "tachyon"))]
    fn shared_bus(&self) -> Option<Arc<EventBus>> {
        self.shared_bus
            .get()?
            .upgrade()
            .filter(|bus| bus.active_transport().is_some())
    }

    fn pause(&self) -> PauseToken {
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(bus) = self.shared_bus() {
            let token = crate::id::uuid_v7_string();
            bus.transport
                .as_ref()
                .unwrap()
                .request_sync(Request::RequestRunloopPause {
                    bus_id: bus.id.clone(),
                    token: token.clone(),
                })
                .expect("request_runloop_pause");
            return PauseToken::Shared(token);
        }
        PauseToken::Local(self.pauses.lock().expect("pauses").request())
    }

    pub fn request_runloop_pause(&self) -> RunloopPauseGuard<'_> {
        RunloopPauseGuard {
            manager: self,
            token: Some(self.pause()),
        }
    }

    fn release_runloop_pause(&self, token: PauseToken) {
        let token = match token {
            PauseToken::Local(token) => token,
            #[cfg(all(unix, feature = "tachyon"))]
            PauseToken::Shared(token) => {
                // Detach releases outstanding tokens, including when the
                // transport closes concurrently with dropping the guard.
                if let Some(bus) = self.shared_bus() {
                    let _ = bus
                        .transport
                        .as_ref()
                        .unwrap()
                        .request_sync(Request::ReleaseRunloopPause { token });
                }
                return;
            }
        };
        if self.pauses.lock().expect("pauses").release(token) {
            self.pause_cvar.notify_all();
            self.resumed.notify(usize::MAX);
        }
    }

    #[doc(hidden)]
    pub async fn wait_until_runloop_resumed_async(&self) {
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(bus) = self.shared_bus() {
            let wait =
                bus.transport
                    .as_ref()
                    .unwrap()
                    .request_async(Request::WaitUntilRunloopResumed {
                        bus_id: bus.id.clone(),
                    });
            drop(bus);
            let _ = wait.await;
            return;
        }
        // Blocking the transport reader on the condvar would prevent it
        // from processing the release. Subscribe before checking the guard.
        loop {
            let resumed = self.resumed.listen();
            if !self.pauses.lock().expect("pauses").is_paused() {
                return;
            }
            resumed.await;
        }
    }

    pub fn wait_until_runloop_resumed(&self) {
        #[cfg(all(unix, feature = "tachyon"))]
        if self.shared_bus.get().is_some() {
            return pollster::block_on(self.wait_until_runloop_resumed_async());
        }
        let mut pauses = self.pauses.lock().expect("pauses");
        while pauses.is_paused() {
            pauses = self.pause_cvar.wait(pauses).expect("pauses");
        }
    }

    pub fn is_paused(&self) -> bool {
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(bus) = self.shared_bus() {
            return matches!(
                bus.transport
                    .as_ref()
                    .unwrap()
                    .request_sync(Request::GetRunloop {
                        bus_id: bus.id.clone()
                    }),
                Ok(Reply::Runloop { paused: true, .. })
            );
        }
        self.pauses.lock().expect("pauses").is_paused()
    }

    pub fn wait_for_idle(
        &self,
        timeout: Option<Duration>,
        mut is_idle_and_queue_empty: impl FnMut() -> bool,
    ) -> bool {
        let start = Instant::now();
        let mut check = crate::dispatch::IdleCheck::default();
        loop {
            if check.observe(is_idle_and_queue_empty()) {
                return true;
            }

            if timeout.is_some_and(|timeout| start.elapsed() >= timeout) {
                return false;
            }
            thread::sleep(Duration::from_millis(1));
        }
    }
}

enum PauseToken {
    Local(u32),
    #[cfg(all(unix, feature = "tachyon"))]
    Shared(String),
}

pub struct RunloopPauseGuard<'a> {
    manager: &'a LockManager,
    token: Option<PauseToken>,
}

impl RunloopPauseGuard<'_> {
    pub fn release(&mut self) {
        if let Some(token) = self.token.take() {
            self.manager.release_runloop_pause(token);
        }
    }
}

impl Drop for RunloopPauseGuard<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

pub struct OwnedRunloopPauseGuard {
    manager: Arc<LockManager>,
    token: Option<PauseToken>,
}

impl OwnedRunloopPauseGuard {
    pub fn is_for_manager(&self, manager: &Arc<LockManager>) -> bool {
        Arc::ptr_eq(&self.manager, manager)
    }

    pub fn release(&mut self) {
        if let Some(token) = self.token.take() {
            self.manager.release_runloop_pause(token);
        }
    }
}

impl Drop for OwnedRunloopPauseGuard {
    fn drop(&mut self) {
        self.release();
    }
}

impl LockManager {
    pub fn request_owned_runloop_pause(self: &Arc<Self>) -> OwnedRunloopPauseGuard {
        OwnedRunloopPauseGuard {
            manager: self.clone(),
            token: Some(self.pause()),
        }
    }
}
