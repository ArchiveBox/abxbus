use std::{
    collections::{BinaryHeap, HashMap, HashSet, VecDeque},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc as std_mpsc, Arc, OnceLock, Weak,
    },
    thread,
    time::{Duration, Instant},
};

use event_listener::Event;
#[cfg(all(unix, feature = "tachyon"))]
#[path = "shared.rs"]
pub(crate) mod shared;
use futures::{
    executor::{block_on, ThreadPool},
    FutureExt, StreamExt,
};
use futures_timer::Delay;
use indexmap::IndexMap;
use parking_lot::Mutex;
use serde::{Serialize, Serializer};
use serde_json::{json, Map, Value};

use crate::{
    base_event::{now_iso, BaseEvent, BaseEventData},
    dispatch::{
        abxbus_ttl, abxbus_ttl_deadline, should_warn, Dispatch, HandlerDispatch, PendingEventQueue,
    },
    event_handler::{
        validate_optional_seconds_nonnegative, EventHandler, EventHandlerCallable,
        EventHandlerOptions, HandlerFuture,
    },
    event_result::{EventResult, EventResultStatus},
    id::uuid_v7_string,
    lock_manager::{LockManager, ReentrantLock},
    protocol::PrunedResults,
    types::{
        EventConcurrencyMode, EventHandlerCompletionMode, EventHandlerConcurrencyMode, EventStatus,
    },
};

pub(crate) static GLOBAL_SERIAL_LOCK: OnceLock<Arc<ReentrantLock>> = OnceLock::new();
static HANDLER_CALL_EXECUTOR: OnceLock<ThreadPool> = OnceLock::new();
static PARALLEL_EVENT_EXECUTOR: OnceLock<ThreadPool> = OnceLock::new();
static QUEUE_JUMP_EXECUTOR: OnceLock<HandlerExecutor> = OnceLock::new();
static SLOW_WARNING_SCHEDULER: OnceLock<SlowWarningScheduler> = OnceLock::new();
static ALL_INSTANCES: OnceLock<Mutex<Vec<Weak<EventBus>>>> = OnceLock::new();
thread_local! {
    static CURRENT_TIMEOUT: std::cell::RefCell<Option<Arc<std::sync::atomic::AtomicBool>>> = const { std::cell::RefCell::new(None) };
    static CURRENT_BUS_ID: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
    static CURRENT_EVENT_ID: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
    static CURRENT_HANDLER_ID: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
    static CURRENT_EVENT_CONCURRENCY: std::cell::RefCell<Option<EventConcurrencyMode>> = const { std::cell::RefCell::new(None) };
}

// A remote invocation listens for the committed cancellation reason. The
// event driver owns its future during normal execution, but a timeout or a
// first-mode winner drops that driver before the host has been notified.
struct HostCall(Option<HandlerFuture>);

impl Drop for HostCall {
    fn drop(&mut self) {
        if let Some(pending) = self.0.take() {
            EventBus::handler_call_executor().spawn_ok(async move {
                let _ = pending.await;
            });
        }
    }
}

// Workers and the transport reader are shared by unrelated handlers. Restore
// the previous context on nested calls and unwinding, not just normal return.
struct HandlerContext {
    timeout: Option<Arc<std::sync::atomic::AtomicBool>>,
    bus: Option<String>,
    event: Option<String>,
    handler: Option<String>,
    concurrency: Option<EventConcurrencyMode>,
}

impl HandlerContext {
    fn enter(
        bus: String,
        event: String,
        handler: String,
        concurrency: EventConcurrencyMode,
    ) -> Self {
        Self {
            timeout: CURRENT_TIMEOUT.take(),
            bus: CURRENT_BUS_ID.replace(Some(bus)),
            event: CURRENT_EVENT_ID.replace(Some(event)),
            handler: CURRENT_HANDLER_ID.replace(Some(handler)),
            concurrency: CURRENT_EVENT_CONCURRENCY.replace(Some(concurrency)),
        }
    }
}

impl Drop for HandlerContext {
    fn drop(&mut self) {
        CURRENT_TIMEOUT.set(self.timeout.take());
        CURRENT_BUS_ID.set(self.bus.take());
        CURRENT_EVENT_ID.set(self.event.take());
        CURRENT_HANDLER_ID.set(self.handler.take());
        CURRENT_EVENT_CONCURRENCY.set(self.concurrency.take());
    }
}

struct FindWaiter {
    id: u64,
    pattern: String,
    child_of_event_id: Option<String>,
    where_filter: Option<HashMap<String, Value>>,
    sender: futures::channel::mpsc::UnboundedSender<Arc<BaseEvent>>,
    continuous: bool,
}

// A transport disconnect drops the waiting future, just like a cancelled
// embedded search. Neither should retain a predicate or a dead receiver.
#[doc(hidden)]
pub struct FindRegistration {
    runtime: Weak<BusRuntime>,
    id: u64,
    receiver: futures::channel::mpsc::UnboundedReceiver<Arc<BaseEvent>>,
    where_predicate: Option<FindPredicate>,
}

impl Drop for FindRegistration {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.upgrade() {
            runtime.find_waiters.lock().retain(|w| w.id != self.id);
        }
    }
}

impl FindRegistration {
    pub async fn next_event(&mut self) -> Option<Arc<BaseEvent>> {
        // A predicate can emit another event on this bus. Run it on the
        // consumer, never inside notify_find_waiters' critical section.
        while let Some(event) = self.receiver.next().await {
            if EventBus::matches_where_predicate(&event, self.where_predicate.as_ref()) {
                return Some(event);
            }
        }
        None
    }

    async fn wait(mut self, timeout: f64) -> Option<Arc<BaseEvent>> {
        if timeout == f64::INFINITY {
            return self.next_event().await;
        }
        let timer = Delay::new(Duration::from_secs_f64(timeout));
        let pending = self.next_event();
        futures::pin_mut!(pending);
        match futures::future::select(pending, timer).await {
            futures::future::Either::Left((result, _)) => result,
            futures::future::Either::Right(_) => None,
        }
    }
}

// The runner borrows the lifetime of the public bus and its clones. Wake
// it on the last drop so an empty queue can't retain a thread and history.
struct RunloopOwner(Weak<BusRuntime>);

impl Drop for RunloopOwner {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.upgrade() {
            runtime.queue_notify.notify(usize::MAX);
        }
    }
}

struct BusRuntime {
    handle: std::sync::OnceLock<String>,
    host_callbacks: bool,
    queue: Mutex<PendingEventQueue<Arc<BaseEvent>>>,
    queue_notify: Event,
    // Completion wakes before runner bookkeeping is cleared. Keep idle
    // notifications separate so now() can await that boundary without polling.
    idle_notify: Event,
    #[cfg(all(unix, feature = "tachyon"))]
    deliveries: AtomicUsize,
    runloop: Mutex<crate::dispatch::Runloop>,
    active_event_ids: Mutex<HashSet<String>>,
    processing_event_ids: Mutex<HashSet<String>>,
    events: Mutex<HashMap<String, Arc<BaseEvent>>>,
    shared_emit: Mutex<()>,
    event_contexts: Mutex<HashMap<String, dcontext::ContextSnapshot>>,
    event_context_count: AtomicUsize,
    history_order: Mutex<VecDeque<String>>,
    history_options: Mutex<(Option<usize>, bool)>,
    ttl_deadlines: Mutex<crate::dispatch::TTLDeadlines>,
    // Shared buses live behind Arc. A host can change the defaults after
    // registration without replacing the bus being used by other processes.
    shared_ttl: Mutex<Option<(Option<f64>, Option<f64>)>>,
    slow_warning_listeners: Mutex<HashMap<usize, SlowWarningListener>>,
    middleware: OnceLock<Mutex<HashMap<usize, Middleware>>>,
    find_waiters: Mutex<Vec<FindWaiter>>,
    next_waiter_id: Mutex<u64>,
}

type HandlerJob = Box<dyn FnOnce() + Send + 'static>;
type SlowWarningJob = Box<dyn FnOnce() + Send + 'static>;
type SlowWarningListener = Arc<dyn Fn(&str) + Send + Sync>;
type Middleware = Arc<
    dyn Fn(&BaseEvent, Option<&str>, EventStatus) -> futures::future::BoxFuture<'static, ()>
        + Send
        + Sync,
>;

impl BusRuntime {
    fn slow_warning(&self, message: String) {
        let listeners = self.slow_warning_listeners.lock();
        if listeners.is_empty() {
            eprintln!("{message}");
        } else {
            for send in listeners.values() {
                send(&message);
            }
        }
    }
}

struct HandlerExecutor {
    sender: std_mpsc::Sender<HandlerJob>,
}

impl HandlerExecutor {
    fn new() -> Self {
        let parallelism = thread::available_parallelism()
            .map(|value| value.get())
            .unwrap_or(4);
        let worker_count = (parallelism * 4).max(32);
        let (sender, receiver) = std_mpsc::channel::<HandlerJob>();
        let receiver = Arc::new(Mutex::new(receiver));

        for _ in 0..worker_count {
            let receiver = receiver.clone();
            thread::spawn(move || loop {
                let job = receiver.lock().recv();
                match job {
                    Ok(job) => job(),
                    Err(_) => break,
                }
            });
        }

        Self { sender }
    }

    fn spawn(&self, job: impl FnOnce() + Send + 'static) {
        let _ = self.sender.send(Box::new(job));
    }
}

struct ScheduledSlowWarningJob {
    due_at: Instant,
    sequence: usize,
    job: Option<SlowWarningJob>,
}

impl PartialEq for ScheduledSlowWarningJob {
    fn eq(&self, other: &Self) -> bool {
        self.due_at == other.due_at && self.sequence == other.sequence
    }
}

impl Eq for ScheduledSlowWarningJob {}

impl PartialOrd for ScheduledSlowWarningJob {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScheduledSlowWarningJob {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other
            .due_at
            .cmp(&self.due_at)
            .then_with(|| other.sequence.cmp(&self.sequence))
    }
}

struct SlowWarningScheduler {
    sender: std_mpsc::Sender<ScheduledSlowWarningJob>,
    next_sequence: AtomicUsize,
}

impl SlowWarningScheduler {
    fn new() -> Self {
        let (sender, receiver) = std_mpsc::channel::<ScheduledSlowWarningJob>();
        thread::spawn(move || {
            let mut tasks = BinaryHeap::<ScheduledSlowWarningJob>::new();
            loop {
                if tasks.is_empty() {
                    match receiver.recv() {
                        Ok(task) => tasks.push(task),
                        Err(_) => break,
                    }
                }

                let now = Instant::now();
                while tasks.peek().is_some_and(|task| task.due_at <= now) {
                    if let Some(mut task) = tasks.pop() {
                        let Some(job) = task.job.take() else {
                            continue;
                        };
                        job();
                    }
                }

                let Some(next_due) = tasks.peek().map(|task| task.due_at) else {
                    continue;
                };
                match receiver.recv_timeout(next_due.saturating_duration_since(Instant::now())) {
                    Ok(task) => tasks.push(task),
                    Err(std_mpsc::RecvTimeoutError::Timeout) => {}
                    Err(std_mpsc::RecvTimeoutError::Disconnected) => break,
                }
            }
        });
        Self {
            sender,
            next_sequence: AtomicUsize::new(0),
        }
    }

    fn schedule(&self, delay: Duration, job: impl FnOnce() + Send + 'static) {
        let sequence = self.next_sequence.fetch_add(1, Ordering::Relaxed);
        let _ = self.sender.send(ScheduledSlowWarningJob {
            due_at: Instant::now() + delay,
            sequence,
            job: Some(Box::new(job)),
        });
    }
}

#[doc(hidden)]
#[derive(Debug)]
pub enum EmitError {
    HistoryLimitReached {
        size: usize,
        max_history_size: usize,
    },
    Message(String),
}

impl From<String> for EmitError {
    fn from(value: String) -> Self {
        Self::Message(value)
    }
}

impl std::fmt::Display for EmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HistoryLimitReached { max_history_size, .. } => write!(f, "EventBus history limit reached: max_history_size={max_history_size} and max_history_drop=false"),
            Self::Message(message) => f.write_str(message),
        }
    }
}

#[derive(Clone)]
pub struct EventBus {
    #[cfg(all(unix, feature = "tachyon"))]
    pub(crate) transport: Option<Arc<crate::tachyon::TachyonTransport>>,
    pub name: String,
    pub id: String,
    registration: Weak<Self>,
    pub event_concurrency: EventConcurrencyMode,
    pub event_timeout: Option<f64>,
    pub event_slow_timeout: Option<f64>,
    pub event_ttl: Option<f64>,
    pub event_result_ttl: Option<f64>,
    pub event_handler_concurrency: EventHandlerConcurrencyMode,
    pub event_handler_completion: EventHandlerCompletionMode,
    pub event_handler_slow_timeout: Option<f64>,
    pub event_handler_detect_file_paths: bool,
    pub max_handler_recursion_depth: usize,
    pub locks: Arc<LockManager>,
    // Re-registering an id must preserve its position. Scanning every earlier
    // registration here made registering N distinct handlers quadratic.
    handlers: Arc<Mutex<HashMap<String, IndexMap<String, EventHandler>>>>,
    runtime: Arc<BusRuntime>,
    owner: Option<Arc<RunloopOwner>>,
    bus_serial_lock: Arc<ReentrantLock>,
    pub(crate) global_serial_lock: Arc<ReentrantLock>,
}

impl Serialize for EventBus {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.to_json_value().serialize(serializer)
    }
}

#[derive(Debug, Clone, Serialize, serde::Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct EventBusOptions {
    pub id: Option<String>,
    pub max_history_size: Option<usize>,
    pub max_history_drop: bool,
    pub event_concurrency: EventConcurrencyMode,
    pub event_timeout: Option<f64>,
    pub event_slow_timeout: Option<f64>,
    pub event_ttl: Option<f64>,
    pub event_result_ttl: Option<f64>,
    pub event_handler_concurrency: EventHandlerConcurrencyMode,
    pub event_handler_completion: EventHandlerCompletionMode,
    pub event_handler_slow_timeout: Option<f64>,
    pub event_handler_detect_file_paths: bool,
    pub max_handler_recursion_depth: usize,
}

impl EventBusOptions {
    #[doc(hidden)]
    pub fn validate(&self) -> Result<(), String> {
        use crate::event_handler::validate_optional_seconds_at_least_minus_one;
        validate_optional_seconds_nonnegative("event_timeout", self.event_timeout)?;
        validate_optional_seconds_nonnegative("event_slow_timeout", self.event_slow_timeout)?;
        validate_optional_seconds_nonnegative(
            "event_handler_slow_timeout",
            self.event_handler_slow_timeout,
        )?;
        validate_optional_seconds_at_least_minus_one("event_ttl", self.event_ttl)?;
        validate_optional_seconds_at_least_minus_one("event_result_ttl", self.event_result_ttl)
    }
}

#[derive(Debug, Clone)]
pub struct DestroyOptions {
    pub clear: bool,
}

#[derive(Clone, Default)]
pub struct FindOptions {
    pub past: bool,
    pub past_window: Option<f64>,
    pub future: Option<f64>,
    pub child_of: Option<Arc<BaseEvent>>,
    pub where_filter: Option<HashMap<String, Value>>,
    pub where_predicate: Option<FindPredicate>,
}

#[derive(Clone)]
pub struct FilterOptions {
    pub past: bool,
    pub past_window: Option<f64>,
    pub future: Option<f64>,
    pub child_of: Option<Arc<BaseEvent>>,
    pub where_filter: Option<HashMap<String, Value>>,
    pub where_predicate: Option<FindPredicate>,
    pub limit: Option<usize>,
}

impl Default for FilterOptions {
    fn default() -> Self {
        Self {
            past: true,
            past_window: None,
            future: None,
            child_of: None,
            where_filter: None,
            where_predicate: None,
            limit: None,
        }
    }
}

pub type FindPredicate = Arc<dyn Fn(&Arc<BaseEvent>) -> bool + Send + Sync>;

impl Default for EventBusOptions {
    fn default() -> Self {
        Self {
            id: None,
            max_history_size: Some(100),
            max_history_drop: false,
            event_concurrency: EventConcurrencyMode::BusSerial,
            event_timeout: Some(60.0),
            event_slow_timeout: Some(300.0),
            event_ttl: None,
            event_result_ttl: None,
            event_handler_concurrency: EventHandlerConcurrencyMode::Serial,
            event_handler_completion: EventHandlerCompletionMode::All,
            event_handler_slow_timeout: Some(30.0),
            event_handler_detect_file_paths: true,
            max_handler_recursion_depth: 2,
        }
    }
}

impl Default for DestroyOptions {
    fn default() -> Self {
        Self { clear: true }
    }
}

impl EventBus {
    fn handler_call_executor() -> &'static ThreadPool {
        // A sync callback may block. Keep the same concurrency for those
        // handlers, but let futures waiting for children or IPC yield.
        HANDLER_CALL_EXECUTOR.get_or_init(|| {
            let threads = thread::available_parallelism().map_or(4, |n| n.get());
            ThreadPool::builder()
                .pool_size((threads * 4).max(32))
                .create()
                .expect("handler pool")
        })
    }

    fn queue_jump_executor() -> &'static HandlerExecutor {
        QUEUE_JUMP_EXECUTOR.get_or_init(HandlerExecutor::new)
    }

    fn slow_warning_scheduler() -> &'static SlowWarningScheduler {
        SLOW_WARNING_SCHEDULER.get_or_init(SlowWarningScheduler::new)
    }

    fn has_completed_on_bus(&self, event: &Arc<BaseEvent>) -> bool {
        let inner = event.inner.lock();
        if inner.event_status != EventStatus::Completed {
            return false;
        }
        inner
            .event_results
            .values()
            .any(|result| result.handler.eventbus_id == self.id)
    }

    pub fn global_serial_lock() -> Arc<ReentrantLock> {
        GLOBAL_SERIAL_LOCK
            .get_or_init(|| Arc::new(ReentrantLock::default()))
            .clone()
    }

    pub fn event_bus_serial_lock(&self) -> Arc<ReentrantLock> {
        self.bus_serial_lock.clone()
    }

    fn current_handler_context_is_stale() -> bool {
        let Some((current_event_id, current_handler_id)) = Self::current_handler_context() else {
            return false;
        };
        if CURRENT_TIMEOUT
            .with_borrow(|flag| flag.as_ref().is_some_and(|f| f.load(Ordering::Acquire)))
        {
            return true;
        }

        let Some(current_event) = Self::event_for_event_id(&current_event_id) else {
            return false;
        };
        let Some(current_inner) = current_event.inner.try_lock() else {
            return false;
        };
        let Some(result) = current_inner.event_results.get(&current_handler_id) else {
            return false;
        };
        if result.status != EventResultStatus::Error {
            return false;
        }
        result.error.as_ref().is_some_and(|error| {
            error.starts_with("EventHandlerTimeoutError:")
                || error.starts_with("EventHandlerCancelledError:")
                || error.starts_with("EventHandlerAbortedError:")
        })
    }

    pub fn is_inside_handler_context() -> bool {
        CURRENT_HANDLER_ID.with(|handler_id| handler_id.borrow().is_some())
    }

    fn current_handler_context() -> Option<(String, String)> {
        CURRENT_EVENT_ID.with(|event_id| {
            CURRENT_HANDLER_ID
                .with(|handler_id| Some((event_id.borrow().clone()?, handler_id.borrow().clone()?)))
        })
    }

    fn handler_context_is_active_in_runtime(&self, event_id: &str, handler_id: &str) -> bool {
        let parent = { self.runtime.events.lock().get(event_id).cloned() };
        let Some(parent) = parent else {
            return false;
        };
        let status = {
            parent
                .inner
                .lock()
                .event_results
                .get(handler_id)
                .map(|result| result.status)
        };
        status.is_some_and(|status| {
            matches!(
                status,
                EventResultStatus::Pending | EventResultStatus::Started
            )
        })
    }

    fn current_handler_event_shares_event_lock_with(&self, event: &Arc<BaseEvent>) -> bool {
        let current_bus_id = CURRENT_BUS_ID.with(|bus_id| bus_id.borrow().clone());
        let current_concurrency = CURRENT_EVENT_CONCURRENCY.with(|mode| *mode.borrow());
        let (Some(current_bus_id), Some(current_concurrency)) =
            (current_bus_id, current_concurrency)
        else {
            return false;
        };
        let target_concurrency = event
            .inner
            .lock()
            .event_concurrency
            .unwrap_or(self.event_concurrency);
        match (current_concurrency, target_concurrency) {
            (EventConcurrencyMode::GlobalSerial, EventConcurrencyMode::GlobalSerial) => true,
            (EventConcurrencyMode::BusSerial, EventConcurrencyMode::BusSerial) => {
                current_bus_id == self.id
            }
            _ => false,
        }
    }

    pub(crate) fn raise_if_terminal_destroyed(&self) {
        assert!(
            !self.runtime.runloop.lock().destroyed(),
            "{} has been destroyed and cannot be used again",
            self.label()
        );
    }

    fn live_instances() -> impl Iterator<Item = Arc<EventBus>> {
        // Snapshot weak references, never a process-wide set of owners. A
        // callback or lock wait on one bus must not extend another's life.
        let mut instances = ALL_INSTANCES.get_or_init(|| Mutex::new(Vec::new())).lock();
        instances.retain(|entry| entry.strong_count() != 0);
        instances
            .clone()
            .into_iter()
            .filter_map(|entry| entry.upgrade())
    }

    fn buses_on_path(event: &BaseEvent) -> Vec<Self> {
        // As with the runner, share runtime state but never hold the caller's
        // Arc past the idle notification that releases it.
        event
            .buses
            .lock()
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|bus| !bus.runtime.runloop.lock().destroyed())
            .map(|bus| (*bus).clone())
            .collect()
    }

    pub fn live_instance_by_id(eventbus_id: &str) -> Option<Arc<EventBus>> {
        Self::live_instances().find(|bus| bus.id == eventbus_id)
    }
    pub fn event_bus_for_event(event: &Arc<BaseEvent>) -> Option<Arc<EventBus>> {
        // Inside a forwarding callback prefer that participant. Outside a
        // callback the latest accepting bus owns the public event reference.
        let current = CURRENT_EVENT_ID.with_borrow(|id| {
            let id = id.as_ref()?;
            (*id == event.inner.lock().event_id)
                .then(|| CURRENT_BUS_ID.with_borrow(Clone::clone))
                .flatten()
        });
        let buses = event.buses.lock();
        current
            .and_then(|id| {
                buses
                    .iter()
                    .rev()
                    .filter_map(Weak::upgrade)
                    .find(|bus| bus.id == id)
            })
            .or_else(|| buses.last()?.upgrade())
            .filter(|bus| !bus.runtime.runloop.lock().destroyed())
    }

    pub fn event_bus_for_event_id(event_id: &str) -> Option<Arc<EventBus>> {
        if event_id.is_empty() {
            return None;
        }
        if let Some(current_bus_id) = CURRENT_EVENT_ID.with(|current_event_id| {
            CURRENT_BUS_ID.with(|current_bus_id| {
                (current_event_id.borrow().as_deref() == Some(event_id))
                    .then(|| current_bus_id.borrow().clone())
                    .flatten()
            })
        }) {
            if let Some(bus) = Self::live_instance_by_id(&current_bus_id) {
                return Some(bus);
            }
        }

        Self::live_instances().find(|bus| bus.runtime.events.lock().contains_key(event_id))
    }

    pub fn event_for_event_id(event_id: &str) -> Option<Arc<BaseEvent>> {
        if event_id.is_empty() {
            return None;
        }
        Self::live_instances().find_map(|bus| bus.runtime.events.lock().get(event_id).cloned())
    }

    pub fn new(name: Option<String>) -> Arc<Self> {
        Self::new_with_options(name, EventBusOptions::default())
    }

    pub fn new_with_history(
        name: Option<String>,
        max_history_size: Option<usize>,
        max_history_drop: bool,
    ) -> Arc<Self> {
        Self::new_with_options(
            name,
            EventBusOptions {
                max_history_size,
                max_history_drop,
                ..EventBusOptions::default()
            },
        )
    }

    pub fn new_with_options(name: Option<String>, options: EventBusOptions) -> Arc<Self> {
        #[cfg(all(unix, feature = "tachyon"))]
        if let (Some(name), Some(path)) = (&name, std::env::var_os("ABXBUS_CORE_SOCKET")) {
            if !path.is_empty() {
                options
                    .validate()
                    .unwrap_or_else(|message| panic!("{message}"));
                return Self::connect(name.clone(), options, path.as_ref());
            }
        }
        Self::new_with_options_and_loop(
            name,
            options,
            true,
            true,
            Self::global_serial_lock(),
            #[cfg(all(unix, feature = "tachyon"))]
            None,
        )
    }

    // The daemon owns the actual runner. It must never recursively attach
    // to a socket inherited from the launching process.
    #[doc(hidden)]
    pub fn new_embedded(
        name: Option<String>,
        options: EventBusOptions,
        global_serial_lock: Arc<ReentrantLock>,
    ) -> Arc<Self> {
        // A host may emit immediately after attaching. Worker creation is
        // connection setup, not time spent executing the first callback.
        Self::handler_call_executor();
        Self::new_with_options_and_loop(
            name,
            options,
            false,
            false,
            global_serial_lock,
            #[cfg(all(unix, feature = "tachyon"))]
            None,
        )
    }

    fn new_with_options_and_loop(
        name: Option<String>,
        options: EventBusOptions,
        native: bool,
        enforce_unique_name: bool,
        global_serial_lock: Arc<ReentrantLock>,
        #[cfg(all(unix, feature = "tachyon"))] transport: Option<
            Arc<crate::tachyon::TachyonTransport>,
        >,
    ) -> Arc<Self> {
        options
            .validate()
            .unwrap_or_else(|message| panic!("{message}"));
        let event_timeout = Some(options.event_timeout.unwrap_or(60.0));
        let event_slow_timeout = Some(options.event_slow_timeout.unwrap_or(300.0));
        let event_handler_slow_timeout = Some(options.event_handler_slow_timeout.unwrap_or(30.0));

        let id = options.id.unwrap_or_else(uuid_v7_string);
        let requested_name =
            name.unwrap_or_else(|| format!("EventBus_{}", &id[id.len().saturating_sub(8)..]));
        // Other languages accept names (e.g. hyphenated names in JS) that
        // aren't Rust identifiers. Native construction still checks its API.
        assert!(
            (!native && !requested_name.trim().is_empty())
                || requested_name
                    .chars()
                    .next()
                    .is_some_and(|ch| ch == '_' || ch.is_ascii_alphabetic())
                    && requested_name
                        .chars()
                        .all(|ch| ch == '_' || ch.is_ascii_alphanumeric()),
            "EventBus name must be a unique identifier string, got: {requested_name}"
        );

        let mut instances = ALL_INSTANCES.get_or_init(|| Mutex::new(Vec::new())).lock();
        instances.retain(|entry| entry.strong_count() != 0);
        let resolved_name = if enforce_unique_name {
            Self::resolve_unique_name(&requested_name, &id, &instances)
        } else {
            requested_name
        };
        let mut initialized = Self {
            #[cfg(all(unix, feature = "tachyon"))]
            transport,
            name: resolved_name,
            registration: Weak::new(),
            id,
            event_concurrency: options.event_concurrency,
            event_timeout,
            event_slow_timeout,
            event_ttl: options.event_ttl,
            event_result_ttl: options.event_result_ttl,
            event_handler_concurrency: options.event_handler_concurrency,
            event_handler_completion: options.event_handler_completion,
            event_handler_slow_timeout,
            event_handler_detect_file_paths: options.event_handler_detect_file_paths,
            max_handler_recursion_depth: options.max_handler_recursion_depth,
            locks: Arc::new(LockManager::default()),
            handlers: Arc::new(Mutex::new(HashMap::new())),
            owner: None,
            runtime: Arc::new(BusRuntime {
                handle: Default::default(),
                host_callbacks: !native,
                queue: Mutex::default(),
                queue_notify: Event::new(),
                idle_notify: Event::new(),
                #[cfg(all(unix, feature = "tachyon"))]
                deliveries: AtomicUsize::new(0),
                runloop: Default::default(),
                active_event_ids: Mutex::new(HashSet::new()),
                processing_event_ids: Mutex::new(HashSet::new()),
                events: Mutex::new(HashMap::new()),
                shared_emit: Mutex::new(()),
                event_contexts: Mutex::new(HashMap::new()),
                event_context_count: AtomicUsize::new(0),
                history_order: Mutex::new(VecDeque::new()),
                history_options: Mutex::new((options.max_history_size, options.max_history_drop)),
                ttl_deadlines: Mutex::default(),
                shared_ttl: Mutex::default(),
                slow_warning_listeners: Mutex::default(),
                middleware: OnceLock::new(),
                find_waiters: Mutex::new(Vec::new()),
                next_waiter_id: Mutex::new(0),
            }),
            bus_serial_lock: Arc::new(ReentrantLock::default()),
            global_serial_lock,
        };
        let owner = Arc::new(RunloopOwner(Arc::downgrade(&initialized.runtime)));
        // All clones used by the runner must refer to the public registration.
        // Construct the self reference only once the runtime owner is installed.
        initialized.owner = Some(owner);
        let bus = Arc::new_cyclic(|registration| {
            initialized.registration = registration.clone();
            initialized
        });
        #[cfg(all(unix, feature = "tachyon"))]
        if bus.transport.is_some() {
            bus.locks.shared_bus.set(Arc::downgrade(&bus)).unwrap();
        }
        instances.push(Arc::downgrade(&bus));
        drop(instances);
        bus
    }

    fn resolve_unique_name(requested_name: &str, id: &str, instances: &[Weak<EventBus>]) -> String {
        let has_conflict = |candidate: &str| {
            instances
                .iter()
                .filter_map(Weak::upgrade)
                .any(|existing| existing.name == candidate)
        };
        if !has_conflict(requested_name) {
            return requested_name.to_string();
        }

        let suffix = &id[id.len().saturating_sub(8)..];
        let mut candidate = format!("{requested_name}_{suffix}");
        let mut attempt = 2usize;
        while has_conflict(&candidate) {
            candidate = format!("{requested_name}_{suffix}_{attempt}");
            attempt += 1;
        }
        candidate
    }

    fn unregister_instance(&self) {
        let mut instances = ALL_INSTANCES.get_or_init(|| Mutex::new(Vec::new())).lock();
        instances.retain(|entry| entry.strong_count() != 0 && !std::ptr::eq(entry.as_ptr(), self));
    }

    pub fn all_instances_contains(bus: &Arc<Self>) -> bool {
        let instances = ALL_INSTANCES.get_or_init(|| Mutex::new(Vec::new())).lock();
        instances
            .iter()
            .any(|entry| std::ptr::eq(entry.as_ptr(), Arc::as_ptr(bus)))
    }
    pub fn all_instances_len() -> usize {
        let mut instances = ALL_INSTANCES.get_or_init(|| Mutex::new(Vec::new())).lock();
        instances.retain(|entry| entry.strong_count() != 0);
        instances.len()
    }

    fn ensure_loop_started(&self) {
        if self.runtime.runloop.lock().start() {
            Self::start_loop(self.clone());
        }
    }

    fn start_loop(mut bus: Self) {
        let owner = Arc::downgrade(&bus.owner.take().expect("bus owner"));
        thread::spawn(move || {
            block_on(async move {
                loop {
                    bus.locks.wait_until_runloop_resumed();
                    let listener = bus.runtime.queue_notify.listen();
                    let next_event = {
                        let mut queue = bus.runtime.queue.lock();
                        if bus.locks.is_paused() {
                            drop(queue);
                            drop(listener);
                            continue;
                        }
                        let next_event = queue.next_event();
                        if let Some(event) = &next_event {
                            let event_id = event.inner.lock().event_id.clone();
                            bus.runtime.active_event_ids.lock().insert(event_id);
                        }
                        next_event
                    };
                    if let Some(event) = next_event {
                        drop(listener);
                        let event_id = event.inner.lock().event_id.clone();
                        let mode = event
                            .inner
                            .lock()
                            .event_concurrency
                            .unwrap_or(bus.event_concurrency);
                        match mode {
                            EventConcurrencyMode::Parallel => {
                                bus.start_parallel_event(event, event_id);
                            }
                            EventConcurrencyMode::GlobalSerial
                            | EventConcurrencyMode::BusSerial => {
                                bus.process_event(event).await;
                                bus.runtime.active_event_ids.lock().remove(&event_id);
                                bus.runtime.idle_notify.notify(usize::MAX);
                            }
                        }
                        continue;
                    }

                    if bus.runtime.runloop.lock().destroyed() || owner.strong_count() == 0 {
                        break;
                    }
                    listener.await;
                }
            });
        });
    }

    fn start_parallel_event_task_from_queue(&self, event: Arc<BaseEvent>) {
        let event_id = event.inner.lock().event_id.clone();
        let removed = {
            let mut queue = self.runtime.queue.lock();
            if queue
                .take_last(|queued| Arc::ptr_eq(queued, &event))
                .is_some()
            {
                self.runtime
                    .active_event_ids
                    .lock()
                    .insert(event_id.clone());
                true
            } else {
                false
            }
        };
        if !removed {
            return;
        }
        self.start_parallel_event(event, event_id);
    }

    fn start_parallel_event(&self, event: Arc<BaseEvent>, event_id: String) {
        // Parallel events own no thread-affine guard. Poll them on a fixed
        // pool instead of allocating an OS thread and stack per event.
        // Blocking user callbacks must not occupy these workers: the event
        // future is responsible for timing out those same callbacks.
        let pool =
            PARALLEL_EVENT_EXECUTOR.get_or_init(|| ThreadPool::new().expect("parallel event pool"));
        let bus = self.clone();
        pool.spawn_ok(async move {
            bus.process_claimed_immediately(event, &event_id).await;
            bus.runtime.active_event_ids.lock().remove(&event_id);
            bus.runtime.idle_notify.notify(usize::MAX);
        });
    }

    pub fn destroy(&self) {
        self.destroy_with_options(DestroyOptions::default());
    }

    pub fn destroy_with_options(&self, options: DestroyOptions) {
        let first = self.runtime.runloop.lock().destroy();
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(host) = self.transport.as_ref().filter(|_| first) {
            // Only retain a local snapshot after the host has become
            // terminal. Disconnecting must not clear other peers' history.
            if !options.clear {
                let mut events = self.runtime.events.lock();
                let mut order = self.runtime.history_order.lock();
                for (id, record) in host.history(&self.id) {
                    order.push_back(id.clone());
                    events.insert(id, BaseEvent::from_json_value(record));
                }
            }
            let _ = host.request_sync(crate::protocol::HostToCoreMessage::CloseSession);
        }
        if first {
            self.unregister_instance();
        }
        self.clear_runtime_state(options.clear);
        self.runtime.queue_notify.notify(usize::MAX);
    }

    fn clear_runtime_state(&self, clear: bool) {
        let waiters = std::mem::take(&mut *self.runtime.find_waiters.lock());
        drop(waiters);
        self.runtime.queue.lock().clear();
        self.runtime.active_event_ids.lock().clear();
        self.runtime.processing_event_ids.lock().clear();
        self.runtime.idle_notify.notify(usize::MAX);
        self.runtime.event_contexts.lock().clear();
        self.runtime.event_context_count.store(0, Ordering::SeqCst);
        self.locks.clear();
        if clear {
            self.runtime.events.lock().clear();
            self.runtime.history_order.lock().clear();
            self.runtime.ttl_deadlines.lock().clear();
            self.handlers.lock().clear();
        }
    }

    // A public ID survives serialization and may be supplied by the caller.
    // Only this handle identifies a particular live registration for IPC.
    #[doc(hidden)]
    pub fn handle(&self) -> &str {
        self.runtime.handle.get_or_init(uuid_v7_string)
    }

    pub fn label(&self) -> String {
        format!(
            "{}#{}",
            self.name,
            &self.id[self.id.len().saturating_sub(4)..]
        )
    }

    #[doc(hidden)]
    pub fn detach_session(&self, session: usize, handlers: &HashMap<String, String>) {
        self.set_slow_warning_listener(session, None);
        self.set_middleware(session, None);
        if handlers.is_empty() {
            return;
        }
        // Removing individual IDs shifts the ordered tail on every off().
        // Compact each affected pattern once, preserving peer registration
        // order and leaving already-dispatched handler snapshots intact.
        let patterns: HashSet<_> = handlers.values().collect();
        let mut registry = self.handlers.lock();
        for pattern in patterns {
            if let Some(entries) = registry.get_mut(pattern) {
                entries.retain(|id, _| !handlers.contains_key(id));
                if entries.is_empty() {
                    registry.remove(pattern);
                }
            }
        }
    }

    #[doc(hidden)]
    pub fn set_slow_warning_listener(&self, session: usize, listener: Option<SlowWarningListener>) {
        let mut listeners = self.runtime.slow_warning_listeners.lock();
        if let Some(listener) = listener {
            listeners.insert(session, listener);
        } else {
            listeners.remove(&session);
        }
    }

    #[doc(hidden)]
    pub fn set_middleware(&self, session: usize, listener: Option<Middleware>) {
        if let Some(listener) = listener {
            self.runtime
                .middleware
                .get_or_init(Default::default)
                .lock()
                .insert(session, listener);
        } else if let Some(listeners) = self.runtime.middleware.get() {
            listeners.lock().remove(&session);
        }
    }

    async fn notify_middleware(
        &self,
        event: &BaseEvent,
        handler: Option<&str>,
        status: EventStatus,
    ) {
        // A hook may emit or detach a peer. Never hold the registry or
        // event lock while delivering user code, even on the same process.
        if let Some(listeners) = self.runtime.middleware.get() {
            let listeners: Vec<_> = listeners.lock().values().cloned().collect();
            for listener in listeners {
                listener(event, handler, status).await;
            }
        }
    }

    pub fn max_history_size(&self) -> Option<usize> {
        self.runtime.history_options.lock().0
    }

    pub fn max_history_drop(&self) -> bool {
        self.runtime.history_options.lock().1
    }

    #[doc(hidden)]
    pub fn update_history(&self, size: Option<usize>, drop_old: bool) {
        let _guard = self.runtime.shared_emit.lock();
        *self.runtime.history_options.lock() = (size, drop_old);
        // Switching to zero must also discard earlier completed entries.
        // Do this once on the edit, not on each admission in a burst.
        if size == Some(0) {
            self.trim_history_to_capacity(0);
        }
    }

    #[cfg(all(unix, feature = "tachyon"))]
    pub(crate) fn active_transport(&self) -> Option<&crate::tachyon::TachyonTransport> {
        self.transport
            .as_deref()
            .filter(|_| !self.runtime.runloop.lock().destroyed())
    }

    pub fn event_history_size(&self) -> usize {
        #[cfg(all(unix, feature = "tachyon"))]
        if self.active_transport().is_some() {
            return self.event_history_ids().len();
        }
        self.runtime.history_order.lock().len()
    }

    // A session can only resolve events on buses it has joined, not via
    // the process-wide event_for_event_id lookup.
    #[doc(hidden)]
    pub fn event_by_id(&self, event_id: &str) -> Option<Arc<BaseEvent>> {
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(host) = self.active_transport() {
            let crate::protocol::CoreToHostMessage::EventSnapshot { event, .. } = host
                .request_sync(crate::protocol::HostToCoreMessage::GetEvent {
                    event_id: event_id.into(),
                })
                .ok()?
            else {
                return None;
            };
            let event = BaseEvent::from_json_value(event);
            event.buses.lock().push(self.registration.clone());
            return Some(event);
        }
        self.runtime.events.lock().get(event_id).cloned()
    }

    #[doc(hidden)]
    pub fn pending_events(&self) -> Vec<Arc<BaseEvent>> {
        self.runtime.queue.lock().iter().cloned().collect()
    }

    pub fn is_idle_and_queue_empty(&self) -> bool {
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(host) = self.active_transport() {
            return self.runtime.deliveries.load(Ordering::Acquire) == 0
                && matches!(
                    host.request_sync(crate::protocol::HostToCoreMessage::GetRunloop {
                        bus_id: self.id.clone()
                    }),
                    Ok(crate::protocol::CoreToHostMessage::Runloop { idle: true, .. })
                );
        }
        self.local_idle()
    }

    fn local_idle(&self) -> bool {
        // An idle daemon does not mean the final reply has reached the
        // caller's event yet. Check this on the timeout path as well.
        #[cfg(all(unix, feature = "tachyon"))]
        if self.runtime.deliveries.load(Ordering::Acquire) != 0 {
            return false;
        }
        let queue_empty = self.runtime.queue.lock().is_empty();
        let no_active = self.runtime.active_event_ids.lock().is_empty();
        let no_processing = self.runtime.processing_event_ids.lock().is_empty();
        queue_empty && no_active && no_processing
    }

    pub fn is_running_for_test(&self) -> bool {
        self.is_running()
    }

    #[doc(hidden)]
    pub fn is_running(&self) -> bool {
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(host) = self.active_transport() {
            return matches!(
                host.request_sync(crate::protocol::HostToCoreMessage::GetRunloop {
                    bus_id: self.id.clone()
                }),
                Ok(crate::protocol::CoreToHostMessage::Runloop { running: true, .. })
            );
        }
        self.runtime.runloop.lock().running()
    }

    pub fn is_destroyed_for_test(&self) -> bool {
        self.runtime.runloop.lock().destroyed()
    }

    pub fn runtime_payload_for_test(&self) -> HashMap<String, Arc<BaseEvent>> {
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(host) = self.active_transport() {
            return host
                .history(&self.id)
                .into_iter()
                .map(|(id, value)| {
                    let event = BaseEvent::from_json_value(value);
                    event.buses.lock().push(self.registration.clone());
                    (id, event)
                })
                .collect();
        }
        self.runtime.events.lock().clone()
    }

    pub fn event_history_ids(&self) -> Vec<String> {
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(host) = self.active_transport() {
            let crate::protocol::CoreToHostMessage::EventHistory { event_ids, .. } = host
                .request_sync(crate::protocol::HostToCoreMessage::EventHistory {
                    bus_id: self.id.clone(),
                    event_id: None,
                    ids_only: true,
                    include_result_metadata: None,
                })
                .expect("event_history")
            else {
                unreachable!()
            };
            return event_ids;
        }
        self.runtime.history_order.lock().iter().cloned().collect()
    }

    pub fn find_waiter_count_for_test(&self) -> usize {
        self.find_waiter_count()
    }

    #[doc(hidden)]
    pub fn find_waiter_count(&self) -> usize {
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(host) = self.active_transport() {
            use crate::protocol::{CoreToHostMessage as Reply, HostToCoreMessage as Request};
            let Reply::FindWaiterCount { count } = host
                .request_sync(Request::FindWaiterCount {
                    bus_id: self.id.clone(),
                })
                .expect("find_waiter_count")
            else {
                unreachable!()
            };
            return count;
        }
        self.runtime.find_waiters.lock().len()
    }

    pub fn to_json_value(&self) -> Value {
        let handlers_by_pattern = self.handlers.lock().clone();
        let mut handlers = Map::new();
        let mut handlers_by_key = Map::new();

        let mut handler_entries: Vec<_> = handlers_by_pattern
            .values()
            .flat_map(|entries| entries.values().cloned())
            .collect();
        handler_entries.sort_by(|left, right| {
            left.handler_registered_at
                .cmp(&right.handler_registered_at)
                .then_with(|| left.id.cmp(&right.id))
        });
        for handler in handler_entries {
            handlers.insert(handler.id.clone(), handler.to_json_value());
        }

        let mut pattern_entries: Vec<_> = handlers_by_pattern.into_iter().collect();
        pattern_entries.sort_by(|left, right| {
            let left_registered_at = left
                .1
                .values()
                .map(|handler| &handler.handler_registered_at)
                .min();
            let right_registered_at = right
                .1
                .values()
                .map(|handler| &handler.handler_registered_at)
                .min();
            left_registered_at
                .cmp(&right_registered_at)
                .then_with(|| left.0.cmp(&right.0))
        });
        for (pattern, entries) in pattern_entries {
            let ids = entries.into_keys().map(Value::String).collect();
            handlers_by_key.insert(pattern, Value::Array(ids));
        }

        let mut event_history = Map::new();
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(host) = self.active_transport() {
            event_history.extend(host.history(&self.id));
        }
        let events = self.runtime.events.lock().clone();
        for event_id in self.runtime.history_order.lock().iter() {
            if let Some(event) = events.get(event_id) {
                event_history.insert(event_id.clone(), event.to_json_value());
            }
        }

        let mut pending_event_queue = Vec::new();
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(host) = self.active_transport() {
            let crate::protocol::CoreToHostMessage::EventHistory { event_ids, .. } = host
                .request_sync(crate::protocol::HostToCoreMessage::PendingEventQueue {
                    bus_id: self.id.clone(),
                    ids_only: true,
                })
                .expect("pending_event_queue")
            else {
                unreachable!()
            };
            pending_event_queue.extend(event_ids.into_iter().map(Value::String));
        }
        for event in self.pending_events() {
            let event_id = event.inner.lock().event_id.clone();
            if !event_history.contains_key(&event_id) {
                event_history.insert(event_id.clone(), event.to_json_value());
            }
            pending_event_queue.push(Value::String(event_id));
        }

        json!({
            "id": self.id,
            "name": self.name,
            "max_history_size": self.max_history_size(),
            "max_history_drop": self.max_history_drop(),
            "event_concurrency": self.event_concurrency,
            "event_timeout": self.event_timeout,
            "event_slow_timeout": self.event_slow_timeout,
            "event_ttl": self.event_ttl,
            "event_result_ttl": self.event_result_ttl,
            "event_handler_concurrency": self.event_handler_concurrency,
            "event_handler_completion": self.event_handler_completion,
            "event_handler_slow_timeout": self.event_handler_slow_timeout,
            "event_handler_detect_file_paths": self.event_handler_detect_file_paths,
            "handlers": handlers,
            "handlers_by_key": handlers_by_key,
            "event_history": event_history,
            "pending_event_queue": pending_event_queue,
        })
    }

    fn history_snapshot(&self) -> (HashMap<String, Arc<BaseEvent>>, VecDeque<String>) {
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(host) = self.active_transport() {
            // Use one ordered daemon snapshot. The local callback runtime
            // does not own or mirror the shared bus's history.
            let mut events = HashMap::new();
            let mut order = VecDeque::new();
            for (id, record) in host.history(&self.id) {
                order.push_back(id.clone());
                events.insert(
                    id,
                    BaseEvent::try_from_json_value(record).expect("event_history"),
                );
            }
            return (events, order);
        }
        let events = self.runtime.events.lock().clone();
        let history_order = self.runtime.history_order.lock().clone();
        (events, history_order)
    }

    pub fn log_tree(&self) -> String {
        let (events, history_order) = self.history_snapshot();
        let mut children_by_parent: HashMap<String, Vec<Arc<BaseEvent>>> = HashMap::new();
        for event in events.values() {
            let parent_id = event.inner.lock().event_parent_id.clone();
            if let Some(parent_id) = parent_id {
                if parent_id != event.inner.lock().event_id && events.contains_key(&parent_id) {
                    children_by_parent
                        .entry(parent_id)
                        .or_default()
                        .push(event.clone());
                }
            }
        }
        for children in children_by_parent.values_mut() {
            children.sort_by(|left, right| {
                left.inner
                    .lock()
                    .event_created_at
                    .cmp(&right.inner.lock().event_created_at)
            });
        }

        let mut roots = Vec::new();
        for event_id in history_order {
            let Some(event) = events.get(&event_id).cloned() else {
                continue;
            };
            let inner = event.inner.lock();
            let is_root = inner.event_parent_id.as_ref().is_none_or(|parent_id| {
                parent_id == &inner.event_id || !events.contains_key(parent_id)
            });
            drop(inner);
            if is_root {
                roots.push(event);
            }
        }
        if roots.is_empty() {
            return "(No events in history)".to_string();
        }

        let mut lines = Vec::new();
        lines.push(format!("📊 Event History Tree for {}", self.label()));
        lines.push("=".repeat(80));
        let mut visited = std::collections::HashSet::new();
        for (index, event) in roots.iter().enumerate() {
            let is_last = index == roots.len() - 1;
            self.push_log_event_lines(
                &mut lines,
                event.clone(),
                "",
                is_last,
                &children_by_parent,
                &events,
                &mut visited,
            );
        }
        lines.push("=".repeat(80));
        lines.join("\n")
    }

    #[allow(clippy::too_many_arguments)]
    fn push_log_event_lines(
        &self,
        lines: &mut Vec<String>,
        event: Arc<BaseEvent>,
        indent: &str,
        is_last: bool,
        children_by_parent: &HashMap<String, Vec<Arc<BaseEvent>>>,
        events: &HashMap<String, Arc<BaseEvent>>,
        visited: &mut std::collections::HashSet<String>,
    ) {
        let event_data = event.inner.lock().clone();
        let connector = if is_last { "└── " } else { "├── " };
        let status_icon = match event_data.event_status {
            EventStatus::Completed => "✅",
            EventStatus::Started => "🏃",
            EventStatus::Pending => "⏳",
        };
        let mut timing = format!(
            "[{}",
            Self::format_log_timestamp(&event_data.event_created_at)
        );
        if let Some(completed_at) = &event_data.event_completed_at {
            if let Some(duration) =
                Self::duration_seconds(&event_data.event_created_at, completed_at)
            {
                timing.push_str(&format!(" ({duration:.3}s)"));
            }
        }
        timing.push(']');
        lines.push(format!(
            "{indent}{connector}{status_icon} {}#{} {timing}",
            event_data.event_type,
            Self::short_suffix(&event_data.event_id)
        ));

        if !visited.insert(event_data.event_id.clone()) {
            return;
        }

        let extension = if is_last { "    " } else { "│   " };
        let child_indent = format!("{indent}{extension}");
        let mut result_items: Vec<EventResult> =
            event_data.event_results.values().cloned().collect();
        result_items.sort_by(|left, right| {
            left.handler
                .handler_registered_at
                .cmp(&right.handler.handler_registered_at)
                .then_with(|| left.handler.id.cmp(&right.handler.id))
        });

        let mut printed_child_ids = std::collections::HashSet::new();
        let children = children_by_parent
            .get(&event_data.event_id)
            .cloned()
            .unwrap_or_default();
        let extra_children: Vec<Arc<BaseEvent>> = children
            .iter()
            .filter(|child| child.inner.lock().event_emitted_by_handler_id.is_none())
            .cloned()
            .collect();

        let total = result_items.len() + extra_children.len();
        let mut item_index = 0;
        for result in result_items {
            item_index += 1;
            let is_last_item = item_index == total;
            self.push_log_result_lines(
                lines,
                &result,
                &child_indent,
                is_last_item,
                events,
                visited,
                &mut printed_child_ids,
            );
        }
        for child in extra_children {
            item_index += 1;
            if !printed_child_ids.insert(child.inner.lock().event_id.clone()) {
                continue;
            }
            self.push_log_event_lines(
                lines,
                child,
                &child_indent,
                item_index == total,
                children_by_parent,
                events,
                visited,
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push_log_result_lines(
        &self,
        lines: &mut Vec<String>,
        result: &EventResult,
        indent: &str,
        is_last: bool,
        events: &HashMap<String, Arc<BaseEvent>>,
        visited: &mut std::collections::HashSet<String>,
        printed_child_ids: &mut std::collections::HashSet<String>,
    ) {
        let connector = if is_last { "└── " } else { "├── " };
        let status_icon = match result.status {
            EventResultStatus::Completed => "✅",
            EventResultStatus::Error
                if result.error.as_deref().is_some_and(|error| {
                    error.starts_with("EventHandlerCancelledError:")
                        || error.starts_with("EventHandlerAbortedError:")
                }) =>
            {
                "🚫"
            }
            EventResultStatus::Error => "❌",
            EventResultStatus::Started => "🏃",
            EventResultStatus::Pending => "⏳",
        };
        let handler_display = format!(
            "{}#{}.{}#{}",
            result.handler.eventbus_name,
            Self::short_suffix(&result.handler.eventbus_id),
            result.handler.handler_name,
            Self::short_suffix(&result.handler.id)
        );
        let mut line = format!("{indent}{connector}{status_icon} {handler_display}");
        if let Some(started_at) = &result.started_at {
            line.push_str(&format!(" [{}", Self::format_log_timestamp(started_at)));
            if let Some(completed_at) = &result.completed_at {
                if let Some(duration) = Self::duration_seconds(started_at, completed_at) {
                    line.push_str(&format!(" ({duration:.3}s)"));
                }
            }
            line.push(']');
        }
        if result.status == EventResultStatus::Error {
            if let Some(error) = &result.error {
                if let Some(message) = error.strip_prefix("EventHandlerTimeoutError: ") {
                    line.push_str(&format!(" ⏱️ Timeout: {message}"));
                } else if let Some(message) = error.strip_prefix("EventHandlerCancelledError: ") {
                    line.push_str(&format!(" Cancelled: {message}"));
                } else if let Some(message) = error.strip_prefix("EventHandlerAbortedError: ") {
                    line.push_str(&format!(" Aborted: {message}"));
                } else {
                    line.push_str(&format!(" ☠️ {}", Self::format_error_for_log(error)));
                }
            }
        } else if result.status == EventResultStatus::Completed {
            line.push_str(&format!(
                " → {}",
                Self::format_result_value(result.result.as_ref())
            ));
        }
        lines.push(line);

        let extension = if is_last { "    " } else { "│   " };
        let child_indent = format!("{indent}{extension}");
        let children: Vec<Arc<BaseEvent>> = result
            .event_children
            .iter()
            .filter_map(|child_id| events.get(child_id).cloned())
            .filter(|child| !visited.contains(&child.inner.lock().event_id))
            .collect();
        for (index, child) in children.iter().enumerate() {
            printed_child_ids.insert(child.inner.lock().event_id.clone());
            self.push_log_event_lines(
                lines,
                child.clone(),
                &child_indent,
                index == children.len() - 1,
                &HashMap::new(),
                events,
                visited,
            );
        }
    }

    fn short_suffix(value: &str) -> String {
        value[value.len().saturating_sub(4)..].to_string()
    }

    fn format_log_timestamp(value: &str) -> String {
        chrono::DateTime::parse_from_rfc3339(value)
            .map(|timestamp| {
                timestamp
                    .with_timezone(&chrono::Utc)
                    .format("%H:%M:%S%.3f")
                    .to_string()
            })
            .unwrap_or_else(|_| "N/A".to_string())
    }

    fn duration_seconds(started_at: &str, completed_at: &str) -> Option<f64> {
        let started = chrono::DateTime::parse_from_rfc3339(started_at).ok()?;
        let completed = chrono::DateTime::parse_from_rfc3339(completed_at).ok()?;
        completed
            .signed_duration_since(started)
            .num_nanoseconds()
            .map(|nanos| nanos as f64 / 1_000_000_000.0)
    }

    fn format_result_value(value: Option<&Value>) -> String {
        match value {
            None | Some(Value::Null) => "None".to_string(),
            Some(Value::String(value)) => {
                serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string())
            }
            Some(Value::Number(value)) => value.to_string(),
            Some(Value::Bool(value)) => value.to_string(),
            Some(Value::Array(value)) => format!("list({} items)", value.len()),
            Some(Value::Object(value)) => format!("dict({} items)", value.len()),
        }
    }

    fn format_error_for_log(error: &str) -> String {
        if error.contains(": ") {
            error.to_string()
        } else {
            format!("Error: {error}")
        }
    }

    pub fn from_json_value(value: Value) -> Arc<Self> {
        let Value::Object(payload) = value else {
            panic!("EventBus.from_json_value(data) requires an object");
        };

        let options = EventBusOptions {
            id: payload
                .get("id")
                .and_then(Value::as_str)
                .map(ToString::to_string),
            max_history_size: match payload.get("max_history_size") {
                Some(Value::Null) => None,
                Some(value) => value.as_u64().map(|value| value as usize),
                None => Some(100),
            },
            max_history_drop: payload
                .get("max_history_drop")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            event_concurrency: payload
                .get("event_concurrency")
                .cloned()
                .and_then(|value| serde_json::from_value(value).ok())
                .unwrap_or(EventConcurrencyMode::BusSerial),
            event_timeout: match payload.get("event_timeout") {
                Some(Value::Null) => Some(60.0),
                Some(value) => value.as_f64(),
                None => Some(60.0),
            },
            event_slow_timeout: match payload.get("event_slow_timeout") {
                Some(Value::Null) => None,
                Some(value) => value.as_f64(),
                None => Some(300.0),
            },
            event_ttl: match payload.get("event_ttl") {
                Some(Value::Null) | None => None,
                Some(value) => value.as_f64(),
            },
            event_result_ttl: match payload.get("event_result_ttl") {
                Some(Value::Null) | None => None,
                Some(value) => value.as_f64(),
            },
            event_handler_concurrency: payload
                .get("event_handler_concurrency")
                .cloned()
                .and_then(|value| serde_json::from_value(value).ok())
                .unwrap_or(EventHandlerConcurrencyMode::Serial),
            event_handler_completion: payload
                .get("event_handler_completion")
                .cloned()
                .and_then(|value| serde_json::from_value(value).ok())
                .unwrap_or(EventHandlerCompletionMode::All),
            event_handler_slow_timeout: match payload.get("event_handler_slow_timeout") {
                Some(Value::Null) => None,
                Some(value) => value.as_f64(),
                None => Some(30.0),
            },
            event_handler_detect_file_paths: payload
                .get("event_handler_detect_file_paths")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            max_handler_recursion_depth: 2,
        };
        let name = payload
            .get("name")
            .and_then(Value::as_str)
            .map(ToString::to_string);
        crate::event_handler::validate_optional_seconds_at_least_minus_one(
            "event_ttl",
            options.event_ttl,
        )
        .expect("event_ttl must be finite and >= -1 or None");
        crate::event_handler::validate_optional_seconds_at_least_minus_one(
            "event_result_ttl",
            options.event_result_ttl,
        )
        .expect("event_result_ttl must be finite and >= -1 or None");
        let bus = Self::new_with_options_and_loop(
            name,
            options,
            true,
            false,
            Self::global_serial_lock(),
            #[cfg(all(unix, feature = "tachyon"))]
            None,
        );

        let mut handlers_by_id = HashMap::new();
        if let Some(Value::Object(raw_handlers)) = payload.get("handlers") {
            for (handler_id, handler_value) in raw_handlers {
                let mut handler = EventHandler::from_json_value(handler_value.clone());
                if handler.id.is_empty() {
                    handler.id = handler_id.clone();
                }
                handlers_by_id.insert(handler.id.clone(), handler);
            }
        }

        {
            let mut handlers = bus.handlers.lock();
            handlers.clear();
            if let Some(Value::Object(raw_handlers_by_key)) = payload.get("handlers_by_key") {
                for (pattern, raw_ids) in raw_handlers_by_key {
                    let Some(ids) = raw_ids.as_array() else {
                        continue;
                    };
                    for handler_id in ids.iter().filter_map(Value::as_str) {
                        if let Some(handler) = handlers_by_id.get(handler_id).cloned() {
                            handlers
                                .entry(pattern.clone())
                                .or_default()
                                .insert(handler.id.clone(), handler);
                        }
                    }
                }
            } else {
                for handler in handlers_by_id.values().cloned() {
                    handlers
                        .entry(handler.event_pattern.clone())
                        .or_default()
                        .insert(handler.id.clone(), handler);
                }
            }
        }

        bus.runtime.events.lock().clear();
        bus.runtime.event_contexts.lock().clear();
        bus.runtime.event_context_count.store(0, Ordering::SeqCst);
        bus.runtime.history_order.lock().clear();
        bus.runtime.ttl_deadlines.lock().clear();
        if let Some(Value::Object(raw_event_history)) = payload.get("event_history") {
            for (event_id_hint, event_value) in raw_event_history {
                let event = BaseEvent::from_json_value(event_value.clone());
                event.buses.lock().push(bus.registration.clone());
                let event_id = event.inner.lock().event_id.clone();
                if event_id.is_empty() {
                    event.inner.lock().event_id = event_id_hint.clone();
                }
                for result in event.inner.lock().event_results.values() {
                    let handler = result.handler.clone();
                    let mut handlers = bus.handlers.lock();
                    handlers
                        .entry(handler.event_pattern.clone())
                        .or_default()
                        .entry(handler.id.clone())
                        .or_insert(handler);
                }
                let event_id = event.inner.lock().event_id.clone();
                bus.runtime
                    .events
                    .lock()
                    .insert(event_id.clone(), event.clone());
                bus.runtime.history_order.lock().push_back(event_id);
                bus.track_event_ttl_deadline(&event);
            }
        }
        bus.runtime.queue.lock().clear();
        if let Some(Value::Array(raw_pending_ids)) = payload.get("pending_event_queue") {
            for event_id in raw_pending_ids.iter().filter_map(Value::as_str) {
                if let Some(event) = bus.runtime.events.lock().get(event_id).cloned() {
                    bus.runtime.queue.lock().enqueue(event, false);
                }
            }
        }

        bus
    }

    #[track_caller]
    pub fn on_raw<F, Fut>(&self, pattern: &str, handler_name: &str, handler_fn: F) -> EventHandler
    where
        F: Fn(Arc<BaseEvent>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Value, String>> + Send + 'static,
    {
        self.on_raw_with_options(
            pattern,
            handler_name,
            EventHandlerOptions::default(),
            handler_fn,
        )
    }

    #[track_caller]
    pub fn on_raw_with_options<F, Fut>(
        &self,
        pattern: &str,
        handler_name: &str,
        mut options: EventHandlerOptions,
        handler_fn: F,
    ) -> EventHandler
    where
        F: Fn(Arc<BaseEvent>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Value, String>> + Send + 'static,
    {
        self.raise_if_terminal_destroyed();
        if let Some(timeout) = options.handler_timeout {
            assert!(
                timeout.is_finite() && timeout >= 0.0,
                "handler_timeout must be finite and >= 0 or None"
            );
        }
        if let Some(timeout) = options.handler_slow_timeout {
            assert!(
                timeout.is_finite() && timeout >= 0.0,
                "handler_slow_timeout must be finite and >= 0 or None"
            );
        }
        if let Some(ttl) = options.handler_result_ttl {
            assert!(
                ttl.is_finite() && ttl >= -1.0,
                "handler_result_ttl must be finite and >= -1 or None"
            );
        }
        let detect_handler_file_path = options
            .detect_handler_file_path
            .unwrap_or(self.event_handler_detect_file_paths);
        options.detect_handler_file_path = Some(detect_handler_file_path);
        if detect_handler_file_path && options.handler_file_path.is_none() {
            let caller = std::panic::Location::caller();
            options.handler_file_path = Some(format!("{}:{}", caller.file(), caller.line()));
        }
        let callable: EventHandlerCallable = Arc::new(move |event| Box::pin(handler_fn(event)));
        self.register_callable(pattern, handler_name, options, callable)
    }

    #[track_caller]
    pub fn on_raw_sync<F>(&self, pattern: &str, handler_name: &str, handler_fn: F) -> EventHandler
    where
        F: Fn(Arc<BaseEvent>) -> Result<Value, String> + Send + Sync + 'static,
    {
        self.on_raw_sync_with_options(
            pattern,
            handler_name,
            EventHandlerOptions::default(),
            handler_fn,
        )
    }

    #[track_caller]
    pub fn on_raw_sync_with_options<F>(
        &self,
        pattern: &str,
        handler_name: &str,
        mut options: EventHandlerOptions,
        handler_fn: F,
    ) -> EventHandler
    where
        F: Fn(Arc<BaseEvent>) -> Result<Value, String> + Send + Sync + 'static,
    {
        self.raise_if_terminal_destroyed();
        if let Some(timeout) = options.handler_timeout {
            assert!(
                timeout.is_finite() && timeout >= 0.0,
                "handler_timeout must be finite and >= 0 or None"
            );
        }
        if let Some(timeout) = options.handler_slow_timeout {
            assert!(
                timeout.is_finite() && timeout >= 0.0,
                "handler_slow_timeout must be finite and >= 0 or None"
            );
        }
        if let Some(ttl) = options.handler_result_ttl {
            assert!(
                ttl.is_finite() && ttl >= -1.0,
                "handler_result_ttl must be finite and >= -1 or None"
            );
        }
        let detect_handler_file_path = options
            .detect_handler_file_path
            .unwrap_or(self.event_handler_detect_file_paths);
        options.detect_handler_file_path = Some(detect_handler_file_path);
        if detect_handler_file_path && options.handler_file_path.is_none() {
            let caller = std::panic::Location::caller();
            options.handler_file_path = Some(format!("{}:{}", caller.file(), caller.line()));
        }
        let callable: EventHandlerCallable = Arc::new(move |event| {
            let result = handler_fn(event);
            Box::pin(async move { result })
        });
        self.register_callable(pattern, handler_name, options, callable)
    }

    fn register_callable(
        &self,
        pattern: &str,
        handler_name: &str,
        options: EventHandlerOptions,
        callable: EventHandlerCallable,
    ) -> EventHandler {
        let entry = EventHandler::from_callable_with_options(
            pattern.to_string(),
            handler_name.to_string(),
            self.name.clone(),
            self.id.clone(),
            callable,
            options,
        );
        let mut handlers = self.handlers.lock();
        let entries = handlers.entry(pattern.to_string()).or_default();
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(host) = &self.transport {
            if !entries.contains_key(&entry.id) {
                host.register(&entry).expect("register_handler");
            }
        }
        entries.insert(entry.id.clone(), entry.clone());
        entry
    }

    pub fn off(&self, pattern: &str, handler_id: Option<&str>) {
        self.raise_if_terminal_destroyed();
        let mut handlers = self.handlers.lock();
        if let Some(list) = handlers.get_mut(pattern) {
            #[cfg(all(unix, feature = "tachyon"))]
            if let Some(host) = &self.transport {
                for id in list
                    .keys()
                    .filter(|id| handler_id.is_none_or(|wanted| *id == wanted))
                {
                    host.request_sync(crate::protocol::HostToCoreMessage::UnregisterHandler {
                        bus_id: self.id.clone(),
                        handler_id: id.clone(),
                    })
                    .expect("unregister_handler");
                }
            }
            if let Some(handler_id) = handler_id {
                list.shift_remove(handler_id);
            } else {
                list.clear();
            }
            if list.is_empty() {
                handlers.remove(pattern);
            }
        }
    }

    pub fn off_event<E: crate::typed::EventSpec>(&self, handler_id: Option<&str>) {
        self.off(E::event_type, handler_id);
    }

    pub fn emit_base(&self, event: Arc<BaseEvent>) -> Arc<BaseEvent> {
        self.raise_if_terminal_destroyed();
        self.enqueue_base(event)
    }

    // Only shared sessions can concurrently submit independent copies of
    // one event. Fence identity and insertion on the actual native bus, not
    // its name (which can be disambiguated when several cores coexist).
    #[doc(hidden)]
    pub fn emit_shared(
        &self,
        event: Arc<BaseEvent>,
    ) -> Result<(Arc<BaseEvent>, HashMap<String, PrunedResults>), EmitError> {
        // A forwarded, still-queued serial child must not start on its
        // target before now() can claim its source. The parent's existing
        // pause guards release on return if nobody awaits the child.
        if let Some(source) = event.event_bus() {
            if !Arc::ptr_eq(&source.runtime, &self.runtime)
                && self.locks.get_lock_for_event(self, &event).is_some()
                && source
                    .runtime
                    .queue
                    .lock()
                    .iter()
                    .any(|queued| Arc::ptr_eq(queued, &event))
            {
                let (parent, handler) = {
                    let data = event.inner.lock();
                    (
                        data.event_parent_id.clone(),
                        data.event_emitted_by_handler_id.clone(),
                    )
                };
                if let (Some(parent), Some(handler)) = (parent, handler) {
                    if let Some(parent) = source.event_by_id(&parent) {
                        if let Some(result) = parent
                            .inner
                            .lock()
                            .event_results
                            .get(&handler)
                            .filter(|r| r.invocation_active())
                        {
                            result.ensure_queue_jump_pause(self.locks.clone());
                        }
                    }
                }
            }
        }
        self.emit_shared_with_relation(event, false)
    }

    #[doc(hidden)]
    pub fn emit_shared_child(
        &self,
        event: Arc<BaseEvent>,
        parent: &Arc<BaseEvent>,
        handler_id: &str,
    ) -> Result<(Arc<BaseEvent>, HashMap<String, PrunedResults>), EmitError> {
        let (parent_id, mode) = {
            let inner = parent.inner.lock();
            if !inner.event_results.get(handler_id).is_some_and(|result| {
                result.handler.eventbus_id == self.id && result.invocation_active()
            }) {
                return Err(EmitError::Message("stale invocation".into()));
            }
            (
                inner.event_id.clone(),
                inner.event_concurrency.unwrap_or(self.event_concurrency),
            )
        };
        {
            let mut child = event.inner.lock();
            if child.event_id == parent_id {
                return Err(EmitError::Message("event cannot be its own parent".into()));
            }
            // Explicit lineage is part of the event payload. Only the active
            // invocation can establish ownership and block its own completion.
            child
                .event_parent_id
                .get_or_insert_with(|| parent_id.clone());
            child.event_emitted_by_handler_id = Some(handler_id.to_owned());
            child.event_blocks_parent_completion = false;
        }
        let _guard = HandlerContext::enter(self.id.clone(), parent_id, handler_id.to_owned(), mode);
        self.emit_shared_with_relation(event, true)
    }

    fn emit_shared_with_relation(
        &self,
        event: Arc<BaseEvent>,
        child: bool,
    ) -> Result<(Arc<BaseEvent>, HashMap<String, PrunedResults>), EmitError> {
        let _guard = self.runtime.shared_emit.lock();
        let id = event.inner.lock().event_id.clone();
        let mut pruned = HashMap::new();
        if let Some(stored) = self
            .event_by_id(&id)
            .filter(|stored| !Arc::ptr_eq(stored, &event))
        {
            // Duplicate-ID cleanup applies to the retained object, not the
            // incoming copy. Never let a replacement expire a running event.
            if !self.completed_event_expired_for_history(&stored)
                || event.inner.lock().event_status != EventStatus::Completed
            {
                return Err(EmitError::Message("duplicate event id".into()));
            }
            self.remove_history_entry(&id);
            self.runtime.history_order.lock().retain(|key| *key != id);
            pruned.insert(
                stored.handle(),
                PrunedResults {
                    handler_ids: stored.inner.lock().event_results.keys().cloned().collect(),
                    ..Default::default()
                },
            );
            return Ok((event, pruned));
        }
        let event = self.enqueue_base_with_relation(event, false, child, Some(&mut pruned))?;
        Ok((event, pruned))
    }

    pub fn emit_child_base(&self, event: Arc<BaseEvent>) -> Arc<BaseEvent> {
        self.raise_if_terminal_destroyed();
        self.enqueue_child_base(event)
    }

    pub(crate) fn enqueue_base(&self, event: Arc<BaseEvent>) -> Arc<BaseEvent> {
        self.enqueue_base_with_options(event, false)
    }

    pub(crate) fn enqueue_base_with_options(
        &self,
        event: Arc<BaseEvent>,
        queue_jump: bool,
    ) -> Arc<BaseEvent> {
        self.enqueue_base_with_relation(event, queue_jump, false, None)
            .unwrap_or_else(|error| panic!("{error}"))
    }

    pub(crate) fn enqueue_child_base(&self, event: Arc<BaseEvent>) -> Arc<BaseEvent> {
        self.enqueue_child_base_with_options(event, false)
    }

    pub(crate) fn enqueue_child_base_with_options(
        &self,
        event: Arc<BaseEvent>,
        queue_jump: bool,
    ) -> Arc<BaseEvent> {
        self.enqueue_base_with_relation(event, queue_jump, true, None)
            .unwrap_or_else(|error| panic!("{error}"))
    }

    fn validate_event_execution_timeout_fields(event: &BaseEvent) {
        Self::try_validate_event_execution_timeout_fields(event)
            .unwrap_or_else(|error| panic!("{error}"));
    }

    pub(crate) fn try_validate_event_execution_timeout_fields(
        event: &BaseEvent,
    ) -> Result<(), String> {
        let inner = event.inner.lock();
        validate_optional_seconds_nonnegative("event_timeout", inner.event_timeout)?;
        validate_optional_seconds_nonnegative("event_slow_timeout", inner.event_slow_timeout)?;
        validate_optional_seconds_nonnegative(
            "event_handler_timeout",
            inner.event_handler_timeout,
        )?;
        validate_optional_seconds_nonnegative(
            "event_handler_slow_timeout",
            inner.event_handler_slow_timeout,
        )
    }

    fn enqueue_base_with_relation(
        &self,
        event: Arc<BaseEvent>,
        queue_jump: bool,
        track_child: bool,
        pruned: Option<&mut HashMap<String, PrunedResults>>,
    ) -> Result<Arc<BaseEvent>, EmitError> {
        self.raise_if_terminal_destroyed();
        if Self::current_handler_context_is_stale() {
            return Ok(event);
        }
        Self::validate_event_execution_timeout_fields(&event);
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(host) = &self.transport {
            host.emit(self, &event, track_child, queue_jump)?;
            return Ok(event);
        }
        let current_handler_context = Self::current_handler_context();
        let emitted_from_active_handler =
            current_handler_context
                .as_ref()
                .is_some_and(|(parent_id, handler_id)| {
                    self.handler_context_is_active_in_runtime(parent_id, handler_id)
                });
        let emitted_inside_active_handler = current_handler_context.is_some();

        let bus_label = self.label();
        let (event_id, already_in_event_path, should_skip_handler_execution) = {
            let inner = event.inner.lock();
            (
                inner.event_id.clone(),
                inner.event_path.contains(&bus_label),
                crate::dispatch::abxbus_should_skip_handler_execution(
                    inner.event_status == EventStatus::Completed,
                    inner.event_completed_at.is_some(),
                ),
            )
        };
        let already_in_history = self.runtime.events.lock().contains_key(&event_id);
        if (already_in_event_path || already_in_history)
            && self.completed_event_expired_for_history(&event)
        {
            self.runtime.events.lock().remove(&event_id);
            self.untrack_event_ttl_deadline(&event_id);
            self.runtime
                .history_order
                .lock()
                .retain(|id| id != &event_id);
            return Ok(event);
        }
        if already_in_event_path {
            if should_skip_handler_execution {
                self.register_in_history(event.clone(), pruned)?;
                self.notify_find_waiters(event.clone());
                self.settle_skipped_handler_execution(&event, 0);
            }
            return Ok(event);
        }
        self.register_in_history(event.clone(), pruned)?;
        event.buses.lock().push(self.registration.clone());

        {
            let mut inner = event.inner.lock();
            inner.event_pending_bus_count += 1;
            inner.event_path.push(bus_label);
            if track_child && inner.event_parent_id.is_none() {
                CURRENT_EVENT_ID.with(|id| {
                    let current_parent = id.borrow().clone();
                    if current_parent.as_deref() != Some(inner.event_id.as_str()) {
                        inner.event_parent_id = current_parent;
                    }
                });
            }
            if track_child
                && emitted_from_active_handler
                && inner.event_emitted_by_handler_id.is_none()
            {
                CURRENT_HANDLER_ID.with(|id| {
                    inner.event_emitted_by_handler_id = id.borrow().clone();
                });
            }
        }

        if track_child && emitted_from_active_handler {
            let emitted_child_id = event.inner.lock().event_id.clone();
            CURRENT_EVENT_ID.with(|current_event_id| {
                CURRENT_HANDLER_ID.with(|current_handler_id| {
                    let Some(parent_id) = current_event_id.borrow().clone() else {
                        return;
                    };
                    let Some(handler_id) = current_handler_id.borrow().clone() else {
                        return;
                    };
                    let Some(parent_event) = self.runtime.events.lock().get(&parent_id).cloned()
                    else {
                        return;
                    };
                    let mut parent_inner = parent_event.inner.lock();
                    if let Some(result) = parent_inner.event_results.get_mut(&handler_id) {
                        if !result.event_children.contains(&emitted_child_id) {
                            result.event_children.push(emitted_child_id.clone());
                        }
                    }
                });
            });
        }

        if should_skip_handler_execution {
            self.notify_find_waiters(event.clone());
            self.settle_skipped_handler_execution(&event, 1);
            return Ok(event);
        }

        let event_concurrency = event
            .inner
            .lock()
            .event_concurrency
            .unwrap_or(self.event_concurrency);
        let defer_for_handler_queue_jump = emitted_from_active_handler
            || (emitted_inside_active_handler
                && self.current_handler_event_shares_event_lock_with(&event));
        if defer_for_handler_queue_jump && event_concurrency != EventConcurrencyMode::Parallel {
            // Acquire the target pause before publishing the child. Otherwise
            // an already running consumer can take it before now() claims it.
            self.pause_current_handler_queue_jumps();
        }
        if self.runtime.host_callbacks && self.start_host_event(&event, event_concurrency) {
            return Ok(event);
        }
        self.runtime.queue.lock().enqueue(event.clone(), queue_jump);
        self.notify_find_waiters(event.clone());
        if event_concurrency == EventConcurrencyMode::Parallel {
            self.start_parallel_event_task_from_queue(event.clone());
        }
        // Only the target needs a wakeup. A paused consumer waits on its
        // lock manager until the last handler or queue jump releases it.
        self.ensure_loop_started();
        self.runtime.queue_notify.notify(1);
        Ok(event)
    }

    // Publish immediately runnable invocations before acknowledging emit.
    // A serial event behind a pause, older queue entry or occupied lock
    // stays on the normal runloop. Never wait for a callback on the reader.
    fn start_host_event(&self, event: &Arc<BaseEvent>, mode: EventConcurrencyMode) -> bool {
        let id = event.inner.lock().event_id.clone();
        let guard = {
            let queue = self.runtime.queue.lock();
            let mut active = self.runtime.active_event_ids.lock();
            let guard = if mode == EventConcurrencyMode::Parallel {
                None
            } else {
                if !queue.is_empty() || !active.is_empty() || self.locks.is_paused() {
                    return false;
                }
                let lock = self.locks.get_lock_for_event(self, event).unwrap();
                let Some(guard) = lock.host.try_lock_owned() else {
                    return false;
                };
                Some(guard)
            };
            active.insert(id.clone());
            guard
        };
        {
            let mut state = self.runtime.runloop.lock();
            if *state == crate::dispatch::Runloop::Stopped {
                *state = crate::dispatch::Runloop::Inline;
            }
        }
        self.notify_find_waiters(event.clone());
        let event = event.clone();
        let bus = self.clone();
        Self::poll_host_work(async move {
            bus.process_claimed_immediately(event, &id).await;
            drop(guard);
            bus.runtime.active_event_ids.lock().remove(&id);
            bus.runtime.idle_notify.notify(usize::MAX);
        });
        true
    }

    fn poll_host_work(work: impl std::future::Future<Output = ()> + Send + 'static) {
        let mut work = Box::pin(work);
        if work.as_mut().now_or_never().is_none() {
            Self::handler_call_executor().spawn_ok(work);
        }
    }

    fn pause_current_handler_queue_jumps(&self) {
        let Some((current_event_id, current_handler_id)) = Self::current_handler_context() else {
            return;
        };
        for bus in Self::live_instances() {
            let Some(parent_event) = bus.runtime.events.lock().get(&current_event_id).cloned()
            else {
                continue;
            };
            let mut parent_inner = parent_event.inner.lock();
            let Some(result) = parent_inner.event_results.get_mut(&current_handler_id) else {
                continue;
            };
            result.ensure_queue_jump_pause(self.locks.clone());
            break;
        }
    }

    pub fn queue_jump_if_waited(event: Arc<BaseEvent>) {
        Self::queue_jump_if_waited_blocking(event, false);
    }

    pub fn queue_jump_if_waited_from_handler(event: Arc<BaseEvent>) {
        Self::queue_jump_if_waited_blocking(event, false);
    }

    fn queue_jump_if_waited_blocking(event: Arc<BaseEvent>, dedicated_thread: bool) {
        let (tx, rx) = std_mpsc::channel();
        let initiating_context = Self::mark_blocks_parent_completion_if_awaited(event.clone());
        let job = move || {
            block_on(Self::queue_jump_if_waited_async_with_context(
                event,
                initiating_context,
            ));
            let _ = tx.send(());
        };
        if dedicated_thread {
            thread::spawn(job);
        } else {
            Self::queue_jump_executor().spawn(job);
        }
        let _ = rx.recv();
    }

    pub async fn queue_jump_if_waited_async(event: Arc<BaseEvent>) {
        let initiating_context = Self::mark_blocks_parent_completion_if_awaited(event.clone());
        Self::queue_jump_if_waited_async_with_context(event, initiating_context).await;
    }

    pub(crate) fn spawn_queue_jump_if_waited_with_context(
        event: Arc<BaseEvent>,
        initiating_context: Option<(String, String, String)>,
    ) {
        // A single initiating bus bypasses its own lock. For host callbacks
        // the first poll only queues a delivery, so do it in request order.
        // Racing worker threads here lets a later sibling overtake a child
        // that the serial parent already awaited. Forwarding may need a
        // different bus's blocking lock and must stay off the reader.
        if let Some(bus) = Self::event_bus_for_event(&event) {
            if bus.runtime.host_callbacks
                && initiating_context
                    .as_ref()
                    .is_none_or(|(id, _, _)| *id == bus.id)
                && event.inner.lock().event_path.len() == 1
            {
                Self::poll_host_work(async move {
                    if let Some((id, pause)) = bus.claim_immediate(&event, true) {
                        bus.process_claimed_immediately(event, &id).await;
                        bus.finish_immediate(&id, pause);
                    }
                });
                return;
            }
        }
        Self::queue_jump_executor().spawn(move || {
            block_on(Self::queue_jump_if_waited_async_with_context(
                event,
                initiating_context,
            ));
        });
    }

    pub async fn queue_jump_if_waited_async_with_context(
        event: Arc<BaseEvent>,
        initiating_context: Option<(String, String, String)>,
    ) {
        let initiating_bus = initiating_context
            .as_ref()
            .and_then(|(bus_id, _, _)| Self::live_instance_by_id(bus_id))
            .or_else(|| Self::event_bus_for_event(&event));
        let initiating_event_lock = initiating_bus
            .as_ref()
            .and_then(|bus| bus.locks.get_lock_for_event(bus, &event));

        let initiating_runtime = initiating_bus.map(|bus| bus.runtime.clone());
        for bus in Self::buses_on_path(&event) {
            let initiating = initiating_runtime
                .as_ref()
                .is_some_and(|runtime| Arc::ptr_eq(&bus.runtime, runtime));
            let shared = !initiating
                && initiating_event_lock
                    .as_ref()
                    .is_some_and(|initiating_lock| {
                        bus.locks
                            .get_lock_for_event(&bus, &event)
                            .as_ref()
                            .is_some_and(|bus_lock| Arc::ptr_eq(bus_lock, initiating_lock))
                    });
            bus.process_event_immediately_if_queued(
                event.clone(),
                crate::dispatch::bypass_event_lock(initiating, shared),
            )
            .await;
        }
    }

    pub fn mark_blocks_parent_completion_if_awaited(
        event: Arc<BaseEvent>,
    ) -> Option<(String, String, String)> {
        let context = CURRENT_BUS_ID.with(|bus_id| {
            CURRENT_EVENT_ID.with(|event_id| {
                CURRENT_HANDLER_ID.with(|handler_id| {
                    Some((
                        bus_id.borrow().clone()?,
                        event_id.borrow().clone()?,
                        handler_id.borrow().clone()?,
                    ))
                })
            })
        });
        let (bus_id, parent_id, handler_id) = context?;
        if let Some(parent) = Self::live_instance_by_id(&bus_id)
            .and_then(|bus| bus.runtime.events.lock().get(&parent_id).cloned())
        {
            Self::mark_awaited_child(&event, &parent, &parent_id, &handler_id);
        }
        Some((bus_id, parent_id, handler_id))
    }

    fn mark_awaited_child(
        event: &BaseEvent,
        parent: &BaseEvent,
        parent_id: &str,
        handler_id: &str,
    ) {
        // Never nest child and parent guards. Completion can be walking
        // the same tree in reverse on another runtime thread.
        let child_id = event.inner.lock().event_id.clone();
        let deadline = parent
            .inner
            .lock()
            .event_results
            .get(handler_id)
            .filter(|result| result.event_children.contains(&child_id))
            .map(|result| result.event_deadline);
        let mut child = event.inner.lock();
        if crate::dispatch::abxbus_blocks_parent_completion(
            child.event_id == parent_id,
            child.event_parent_id.as_deref() == Some(parent_id),
            child.event_emitted_by_handler_id.as_deref() == Some(handler_id),
            deadline.is_some(),
        ) {
            child.event_blocks_parent_completion = true;
            if let Some(Some(limit)) = deadline {
                let _ = event.parent_deadline.set(limit);
            }
        }
    }

    #[doc(hidden)]
    pub fn mark_shared_child_awaited(
        &self,
        child: Arc<BaseEvent>,
        parent: &Arc<BaseEvent>,
        handler_id: &str,
    ) -> Option<(String, String, String)> {
        let parent_id = parent.inner.lock().event_id.clone();
        Self::mark_awaited_child(&child, parent, &parent_id, handler_id);
        Some((self.id.clone(), parent_id, handler_id.to_owned()))
    }

    async fn process_event_immediately_if_queued(
        &self,
        event: Arc<BaseEvent>,
        bypass_event_lock: bool,
    ) {
        if let Some((id, pause)) = self.claim_immediate(&event, bypass_event_lock) {
            if bypass_event_lock {
                self.process_claimed_immediately(event, &id).await;
            } else {
                self.process_event(event).await;
            }
            self.finish_immediate(&id, pause);
        }
    }

    fn claim_immediate(
        &self,
        event: &Arc<BaseEvent>,
        bypass_event_lock: bool,
    ) -> Option<(String, crate::lock_manager::RunloopPauseGuard<'_>)> {
        let event_id = event.inner.lock().event_id.clone();
        if self.has_completed_on_bus(event) {
            return None;
        }
        if event
            .inner
            .lock()
            .event_results
            .values()
            .any(|result| result.handler.eventbus_id == self.id)
        {
            return None;
        }

        let mut runloop_pause = None;
        let removed = {
            let mut queue = self.runtime.queue.lock();
            if queue
                .take(|queued| {
                    Arc::ptr_eq(queued, &event) || queued.inner.lock().event_id == event_id
                })
                .is_some()
            {
                runloop_pause = Some(self.locks.request_runloop_pause());
                self.runtime
                    .active_event_ids
                    .lock()
                    .insert(event_id.clone());
                true
            } else {
                false
            }
        };
        if !crate::dispatch::claim_event(
            removed,
            bypass_event_lock,
            !removed && event.should_skip_handler_execution(),
        ) {
            return None;
        }
        let pause = runloop_pause.unwrap_or_else(|| self.locks.request_runloop_pause());
        if !removed {
            self.runtime
                .active_event_ids
                .lock()
                .insert(event_id.clone());
        }
        Some((event_id, pause))
    }

    async fn process_claimed_immediately(&self, event: Arc<BaseEvent>, event_id: &str) {
        if !self
            .runtime
            .processing_event_ids
            .lock()
            .insert(event_id.to_owned())
        {
            return;
        }
        self.process_event_inner(event).await;
        self.runtime.processing_event_ids.lock().remove(event_id);
        self.runtime.idle_notify.notify(usize::MAX);
    }

    fn finish_immediate(
        &self,
        event_id: &str,
        runloop_pause: crate::lock_manager::RunloopPauseGuard<'_>,
    ) {
        self.runtime.active_event_ids.lock().remove(event_id);
        self.runtime.idle_notify.notify(usize::MAX);
        drop(runloop_pause);
        self.runtime.queue_notify.notify(usize::MAX);
    }

    #[doc(hidden)]
    pub fn add_event(
        &self,
        record: Value,
        integer_fields: Vec<String>,
    ) -> Result<Arc<BaseEvent>, String> {
        let _guard = self.runtime.shared_emit.lock();
        let event = BaseEvent::try_from_json_value(record)?;
        let _ = event.integer_fields.set(integer_fields);
        self.register_in_history(event.clone(), None)
            .map_err(|e| e.to_string())?;
        self.track_event_ttl_deadline(&event);
        Ok(event)
    }

    #[doc(hidden)]
    pub fn remove_event(&self, id: Option<&str>) -> bool {
        // Only history owns these references. An in-flight invocation, a
        // queue entry or a waiter can still finish using its own Arc.
        let _guard = self.runtime.shared_emit.lock();
        if let Some(id) = id {
            if self.runtime.events.lock().remove(id).is_none() {
                return false;
            }
            self.runtime.history_order.lock().retain(|key| key != id);
            self.untrack_event_ttl_deadline(id);
        } else {
            self.runtime.history_order.lock().clear();
            self.runtime.events.lock().clear();
            self.runtime.ttl_deadlines.lock().clear();
        }
        true
    }

    fn register_in_history(
        &self,
        event: Arc<BaseEvent>,
        pruned: Option<&mut HashMap<String, PrunedResults>>,
    ) -> Result<(), EmitError> {
        let event_id = event.inner.lock().event_id.clone();
        self.trim_event_history(false, None);

        let (size, drop_old) = *self.runtime.history_options.lock();
        let snapshot = Self::capture_context_snapshot();
        // Concurrent emitters must not both see the final slot as free.
        // Match destroy's map -> order lock order, and release both before
        // trimming, which may need to inspect individual event locks.
        let mut events = self.runtime.events.lock();
        let mut history_order = self.runtime.history_order.lock();
        if let Some(previous) = events.get_mut(&event_id) {
            *previous = event;
            let mut seen = false;
            history_order.retain(|id| {
                if id != &event_id {
                    return true;
                }
                if seen {
                    return false;
                }
                seen = true;
                true
            });
            if !seen {
                history_order.push_back(event_id);
            }
            return Ok(());
        }

        let limit = size.unwrap_or_default();
        if crate::dispatch::history_full(history_order.len(), limit, drop_old) {
            return Err(EmitError::HistoryLimitReached {
                size: history_order.len(),
                max_history_size: limit,
            });
        }

        if let Some(snapshot) = snapshot {
            let mut contexts = self.runtime.event_contexts.lock();
            if contexts.insert(event_id.clone(), snapshot).is_none() {
                self.runtime
                    .event_context_count
                    .fetch_add(1, Ordering::SeqCst);
            }
        }
        events.insert(event_id.clone(), event);
        history_order.push_back(event_id);
        drop(history_order);
        drop(events);
        self.trim_event_history(true, pruned);
        Ok(())
    }

    fn now_epoch_seconds() -> f64 {
        let now = chrono::Utc::now();
        now.timestamp() as f64 + (now.timestamp_subsec_nanos() as f64 / 1_000_000_000.0)
    }

    fn completed_at_epoch_seconds(event: &BaseEventData) -> Option<f64> {
        if event.event_status != EventStatus::Completed {
            return None;
        }
        let completed_at = event.event_completed_at.as_ref()?;
        let completed_at = chrono::DateTime::parse_from_rfc3339(&completed_at).ok()?;
        Some(
            completed_at.timestamp() as f64
                + (completed_at.timestamp_subsec_nanos() as f64 / 1_000_000_000.0),
        )
    }

    #[doc(hidden)]
    pub fn update_handler(
        &self,
        pattern: &str,
        id: &str,
        options: EventHandlerOptions,
    ) -> Result<(), String> {
        validate_optional_seconds_nonnegative("handler_timeout", options.handler_timeout)?;
        validate_optional_seconds_nonnegative(
            "handler_slow_timeout",
            options.handler_slow_timeout,
        )?;
        crate::event_handler::validate_optional_seconds_at_least_minus_one(
            "handler_result_ttl",
            options.handler_result_ttl,
        )?;
        let ttl_changed = {
            let mut handlers = self.handlers.lock();
            let handler = handlers
                .get_mut(pattern)
                .and_then(|entries| entries.get_mut(id))
                .ok_or("unknown handler")?;
            let changed = handler.handler_result_ttl != options.handler_result_ttl;
            handler.handler_timeout = options.handler_timeout;
            handler.handler_slow_timeout = options.handler_slow_timeout;
            handler.handler_result_ttl = options.handler_result_ttl;
            changed
        };
        // Retained results share the registration's TTL, but a timeout
        // already selected for an active invocation must not be restarted.
        if ttl_changed {
            let events: Vec<_> = self.runtime.events.lock().values().cloned().collect();
            for event in events {
                let mut data = event.inner.lock();
                if let Some(result) = data
                    .event_results
                    .get_mut(id)
                    .filter(|r| r.handler.eventbus_id == self.id)
                {
                    result.handler.handler_result_ttl = options.handler_result_ttl;
                    drop(data);
                    self.track_event_ttl_deadline(&event);
                }
            }
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn update_ttl(
        &self,
        event_id: Option<&str>,
        handle: Option<&str>,
        handler_result_ttl: HashMap<String, Option<f64>>,
        ttl: Option<f64>,
        result_ttl: Option<f64>,
    ) -> Result<(), String> {
        if [ttl, result_ttl]
            .into_iter()
            .flatten()
            .any(|v| !v.is_finite() || v < -1.0)
        {
            return Err("invalid TTL".into());
        }
        if let Some(id) = event_id {
            // A retained public object may already have left the history, or
            // the same user ID may have been reused for a different event.
            let Some(event) = self.event_by_id(id) else {
                return Ok(());
            };
            if handle.is_some_and(|handle| event.handle() != handle) {
                return Ok(());
            }
            for ttl in handler_result_ttl.values() {
                crate::event_handler::validate_optional_seconds_at_least_minus_one(
                    "handler_result_ttl",
                    *ttl,
                )?;
            }
            let mut data = event.inner.lock();
            for (id, ttl) in handler_result_ttl {
                if let Some(result) = data
                    .event_results
                    .get_mut(&id)
                    .filter(|r| r.handler.eventbus_id == self.id)
                {
                    result.handler.handler_result_ttl = ttl;
                }
            }
            data.event_ttl = ttl;
            data.event_result_ttl = result_ttl;
            drop(data);
            self.track_completed_event_ttl_deadlines_across_buses(&event);
        } else {
            let mut defaults = self.runtime.shared_ttl.lock();
            if defaults.unwrap_or((self.event_ttl, self.event_result_ttl)) == (ttl, result_ttl) {
                return Ok(());
            }
            *defaults = Some((ttl, result_ttl));
            drop(defaults);
            let events: Vec<_> = self.runtime.events.lock().values().cloned().collect();
            for event in events {
                self.track_event_ttl_deadline(&event);
            }
        }
        Ok(())
    }

    fn resolve_event_ttl(&self, event: &BaseEventData) -> f64 {
        abxbus_ttl(
            f64::NAN,
            event.event_ttl.unwrap_or(f64::NAN),
            self.runtime
                .shared_ttl
                .lock()
                .map_or(self.event_ttl, |v| v.0)
                .unwrap_or(f64::NAN),
        )
    }

    fn completed_event_expired_for_history(&self, event: &Arc<BaseEvent>) -> bool {
        let inner = event.inner.lock();
        let ttl = self.resolve_event_ttl(&inner);
        ttl.is_finite()
            && Self::completed_at_epoch_seconds(&inner)
                .is_some_and(|stamp| abxbus_ttl_deadline(stamp, ttl) <= Self::now_epoch_seconds())
    }

    fn resolve_event_result_ttl(&self, event: &BaseEventData, result: &EventResult) -> f64 {
        abxbus_ttl(
            result.handler.handler_result_ttl.unwrap_or(f64::NAN),
            event.event_result_ttl.unwrap_or(f64::NAN),
            self.runtime
                .shared_ttl
                .lock()
                .map_or(self.event_result_ttl, |v| v.1)
                .unwrap_or(f64::NAN),
        )
    }
    fn untrack_event_ttl_deadline(&self, event_id: &str) {
        self.runtime
            .ttl_deadlines
            .lock()
            .cancel(event_id.as_bytes());
    }

    fn earliest_ttl_deadline(&self, event: &Arc<BaseEvent>) -> Option<f64> {
        let inner = event.inner.lock();
        let best = inner
            .event_results
            .values()
            .filter(|result| result.handler.eventbus_id == self.id)
            .map(|result| self.resolve_event_result_ttl(&inner, result))
            .fold(self.resolve_event_ttl(&inner), f64::min);
        if !best.is_finite() {
            return None;
        }
        Some(abxbus_ttl_deadline(
            Self::completed_at_epoch_seconds(&inner)?,
            best,
        ))
    }
    fn track_event_ttl_deadline(&self, event: &Arc<BaseEvent>) {
        let event_id = event.inner.lock().event_id.clone();
        let Some(deadline) = self.earliest_ttl_deadline(event) else {
            self.untrack_event_ttl_deadline(&event_id);
            return;
        };
        self.runtime
            .ttl_deadlines
            .lock()
            .schedule(event_id.as_bytes(), deadline);
    }

    fn track_completed_event_ttl_deadlines_across_buses(&self, event: &Arc<BaseEvent>) {
        let (event_id, is_completed, event_path_len) = {
            let inner = event.inner.lock();
            (
                inner.event_id.clone(),
                inner.event_status == EventStatus::Completed,
                inner.event_path.len(),
            )
        };
        if !is_completed {
            return;
        }
        if event_path_len <= 1 {
            if self
                .runtime
                .events
                .lock()
                .get(&event_id)
                .is_some_and(|candidate| Arc::ptr_eq(candidate, event))
            {
                self.track_event_ttl_deadline(event);
            }
            return;
        }
        for bus in Self::live_instances() {
            if bus
                .runtime
                .events
                .lock()
                .get(&event_id)
                .is_some_and(|candidate| Arc::ptr_eq(candidate, event))
            {
                bus.track_event_ttl_deadline(event);
            }
        }
    }

    fn retrack_completed_history_ttl_deadlines(&self) {
        // Public TTL fields can change without a setter. Inspect only the
        // retained results, never unrelated registrations. Release the history
        // guard before taking event locks: completion takes the opposite order.
        let events: Vec<_> = self.runtime.events.lock().values().cloned().collect();
        for event in events {
            let data = event.inner.lock();
            if data.event_status != EventStatus::Completed {
                continue;
            }
            if self.resolve_event_ttl(&data).is_finite()
                || data.event_results.values().any(|result| {
                    result.handler.eventbus_id == self.id
                        && self.resolve_event_result_ttl(&data, result).is_finite()
                })
            {
                drop(data);
                self.track_event_ttl_deadline(&event);
            }
        }
    }

    fn trim_event_history(
        &self,
        include_ttl: bool,
        mut pruned: Option<&mut HashMap<String, PrunedResults>>,
    ) {
        if let Some(max_size) = self.max_history_size().filter(|n| *n != 0) {
            self.trim_history_to_capacity(max_size);
        }
        if !include_ttl {
            return;
        }

        // TTL cleanup is tied to normal bus cleanup points rather than a timer,
        // but it must only remove due candidates. Retracking first keeps runtime
        // TTL edits observable without storing serialized TTL state on the event.
        self.retrack_completed_history_ttl_deadlines();
        if self.runtime.ttl_deadlines.lock().is_empty() {
            return;
        }
        let now = Self::now_epoch_seconds();
        loop {
            // Drop the queue lock before reading history or rescheduling the event.
            let Some(id) = self.runtime.ttl_deadlines.lock().pop_due(now) else {
                break;
            };
            let id = String::from_utf8(id).unwrap();
            let Some(event) = self.runtime.events.lock().get(&id).cloned() else {
                continue;
            };
            let mut inner = event.inner.lock();
            let Some(stamp) = Self::completed_at_epoch_seconds(&inner) else {
                continue;
            };
            let event_id = inner.event_id.clone();
            let result_ids: Vec<String> = inner
                .event_results
                .iter()
                .filter_map(|(result_id, result)| {
                    if result.handler.eventbus_id != self.id {
                        return None;
                    }
                    let ttl = self.resolve_event_result_ttl(&inner, result);
                    (abxbus_ttl_deadline(stamp, ttl) <= now).then(|| result_id.clone())
                })
                .collect();
            if !result_ids.is_empty() {
                for result_id in &result_ids {
                    inner.event_results.remove(result_id);
                }
                // Filter the order once, even when all 50k results expire.
                let data = &mut *inner;
                data.event_result_order
                    .retain(|id| data.event_results.contains_key(id));
                if let Some(changes) = pruned.as_deref_mut() {
                    changes.entry(event.handle()).or_default().handler_ids = result_ids;
                }
            }
            let event_ttl = self.resolve_event_ttl(&inner);
            let parent = inner
                .event_parent_id
                .clone()
                .zip(inner.event_emitted_by_handler_id.clone());
            drop(inner);
            if abxbus_ttl_deadline(stamp, event_ttl) > now {
                self.track_event_ttl_deadline(&event);
                continue;
            }
            // Never hold the child lock while following a parent link.
            // Forwarded children may still be retained by the owning bus.
            if let Some((parent_id, handler_id)) = parent {
                if let Some(parent) = self.event_by_id(&parent_id) {
                    let mut data = parent.inner.lock();
                    if let Some(result) = data
                        .event_results
                        .get_mut(&handler_id)
                        .filter(|result| result.handler.eventbus_id == self.id)
                    {
                        result.event_children.retain(|id| *id != event_id);
                        if let Some(changes) = pruned.as_deref_mut() {
                            changes
                                .entry(parent.handle())
                                .or_default()
                                .event_children
                                .entry(handler_id)
                                .or_default()
                                .push(event_id.clone());
                        }
                    }
                }
            }
            self.remove_history_entry(&event_id);
            self.runtime
                .history_order
                .lock()
                .retain(|id| id != &event_id);
        }
    }

    fn remove_history_entry(&self, event_id: &str) {
        self.runtime.events.lock().remove(event_id);
        self.untrack_event_ttl_deadline(event_id);
        if self
            .runtime
            .event_contexts
            .lock()
            .remove(event_id)
            .is_some()
        {
            self.runtime
                .event_context_count
                .fetch_sub(1, Ordering::SeqCst);
        }
    }

    fn trim_history_to_capacity(&self, target: usize) {
        let oldest = {
            let order = self.runtime.history_order.lock();
            if order.len() <= target {
                return;
            }
            (target > 0 && order.len() == target + 1).then(|| order[0].clone())
        };
        // One insertion usually displaces one completed leaf. Only snapshot
        // references here: taking event locks under the history map lock would
        // invert the lock order used by handlers emitting child events.
        if let Some(oldest) = oldest {
            let candidate = self.runtime.events.lock().get(&oldest).cloned();
            if candidate.is_some_and(|e| e.inner.lock().event_status == EventStatus::Completed) {
                let events: Vec<_> = self.runtime.events.lock().values().cloned().collect();
                if !events
                    .iter()
                    .any(|e| e.inner.lock().event_parent_id.as_ref() == Some(&oldest))
                {
                    let mut order = self.runtime.history_order.lock();
                    if order.len() == target + 1 && order.front() == Some(&oldest) {
                        order.pop_front();
                        drop(order);
                        self.remove_history_entry(&oldest);
                        return;
                    }
                }
            }
        }
        let order = self.runtime.history_order.lock().clone();
        if order.len() <= target {
            return;
        }
        let events = self.runtime.events.lock().clone();
        let positions: HashMap<_, _> = order.iter().enumerate().map(|(i, id)| (id, i)).collect();
        let parents: Vec<_> = order
            .iter()
            .map(|id| {
                let event = events.get(id)?.inner.lock();
                positions.get(event.event_parent_id.as_ref()?).copied()
            })
            .collect();
        let leaves = crate::dispatch::history_removals(&parents, target, |i| {
            events
                .get(&order[i])
                .is_some_and(|event| event.inner.lock().event_status == EventStatus::Completed)
        });
        if leaves.is_empty() {
            return;
        }
        let mut removed = HashSet::with_capacity(leaves.len());
        for i in leaves {
            self.remove_history_entry(&order[i]);
            removed.insert(&order[i]);
        }
        self.runtime
            .history_order
            .lock()
            .retain(|id| !removed.contains(id));
    }

    fn context_for_event(&self, event: &Arc<BaseEvent>) -> Option<dcontext::ContextSnapshot> {
        if self.runtime.event_context_count.load(Ordering::SeqCst) == 0 {
            return None;
        }
        let event_id = event.inner.lock().event_id.clone();
        self.runtime.event_contexts.lock().get(&event_id).cloned()
    }

    fn capture_context_snapshot() -> Option<dcontext::ContextSnapshot> {
        (!dcontext::scope_chain().is_empty()).then(dcontext::capture)
    }

    pub async fn find(
        &self,
        pattern: &str,
        past: bool,
        future: Option<f64>,
        child_of: Option<Arc<BaseEvent>>,
    ) -> Option<Arc<BaseEvent>> {
        self.find_with_options(
            pattern,
            FindOptions {
                past,
                past_window: None,
                future,
                child_of,
                where_filter: None,
                where_predicate: None,
            },
        )
        .await
    }

    #[doc(hidden)]
    pub fn register_find_waiter(
        &self,
        pattern: &str,
        child_of_event_id: Option<String>,
        where_filter: Option<HashMap<String, Value>>,
        where_predicate: Option<FindPredicate>,
        continuous: bool,
    ) -> FindRegistration {
        let (sender, receiver) = futures::channel::mpsc::unbounded();
        let id = {
            let mut next = self.runtime.next_waiter_id.lock();
            *next += 1;
            *next
        };
        self.runtime.find_waiters.lock().push(FindWaiter {
            id,
            pattern: pattern.to_string(),
            child_of_event_id,
            where_filter,
            sender,
            continuous: continuous || where_predicate.is_some(),
        });
        FindRegistration {
            runtime: Arc::downgrade(&self.runtime),
            id,
            receiver,
            where_predicate,
        }
    }

    pub async fn find_with_options(
        &self,
        pattern: &str,
        options: FindOptions,
    ) -> Option<Arc<BaseEvent>> {
        self.filter_with_options(
            pattern,
            FilterOptions {
                past: options.past,
                past_window: options.past_window,
                future: options.future,
                child_of: options.child_of,
                where_filter: options.where_filter,
                where_predicate: options.where_predicate,
                limit: Some(1),
            },
        )
        .await
        .into_iter()
        .next()
    }

    pub async fn filter(
        &self,
        pattern: &str,
        past: bool,
        future: Option<f64>,
        child_of: Option<Arc<BaseEvent>>,
        limit: Option<usize>,
    ) -> Vec<Arc<BaseEvent>> {
        self.filter_with_options(
            pattern,
            FilterOptions {
                past,
                future,
                child_of,
                limit,
                ..FilterOptions::default()
            },
        )
        .await
    }

    pub async fn filter_with_options(
        &self,
        pattern: &str,
        options: FilterOptions,
    ) -> Vec<Arc<BaseEvent>> {
        self.raise_if_terminal_destroyed();
        #[cfg(all(unix, feature = "tachyon"))]
        if self.transport.is_some() {
            return self.shared_filter(pattern, options).await;
        }
        if !options.past && options.future.is_none() {
            return Vec::new();
        }
        if options.limit == Some(0) {
            return Vec::new();
        }

        let child_of_event_id = options
            .child_of
            .as_ref()
            .map(|event| event.inner.lock().event_id.clone());

        let mut results = Vec::new();
        // Subscribe before scanning history so a concurrent emit cannot fall
        // between the last history entry and installation of the waiter.
        let waiter = options.future.map(|timeout| {
            (
                self.register_find_waiter(
                    pattern,
                    child_of_event_id.clone(),
                    options.where_filter.clone(),
                    options.where_predicate.clone(),
                    false,
                ),
                timeout,
            )
        });
        if options.past {
            results.extend(self.filter_in_history(
                pattern,
                child_of_event_id.as_deref(),
                options.where_filter.as_ref(),
                options.where_predicate.as_ref(),
                options.past_window,
                options.limit,
            ));
            if options.limit.is_some_and(|limit| results.len() >= limit) {
                return results;
            }
        }
        if let Some((registration, timeout)) = waiter {
            if let Some(matched) = registration.wait(timeout).await {
                if !results.iter().any(|r| Arc::ptr_eq(r, &matched)) {
                    results.push(matched);
                }
            }
        }
        results
    }

    fn filter_in_history(
        &self,
        pattern: &str,
        child_of_event_id: Option<&str>,
        where_filter: Option<&HashMap<String, Value>>,
        where_predicate: Option<&FindPredicate>,
        past_window: Option<f64>,
        limit: Option<usize>,
    ) -> Vec<Arc<BaseEvent>> {
        let mut results = Vec::new();
        let history = self.runtime.history_order.lock().clone();
        for event_id in history.iter().rev() {
            let Some(event) = self.runtime.events.lock().get(event_id).cloned() else {
                continue;
            };
            if !Self::is_within_past_window(&event, past_window) {
                continue;
            }
            if !self.matches_pattern(&event, pattern) {
                continue;
            }
            if let Some(parent_id) = child_of_event_id {
                let event_id = event.inner.lock().event_id.clone();
                if !self.event_is_child_of_ids(&event_id, parent_id) {
                    continue;
                }
            }
            if !Self::matches_where_filter(&event, where_filter) {
                continue;
            }
            if !Self::matches_where_predicate(&event, where_predicate) {
                continue;
            }
            results.push(event);
            if limit.is_some_and(|limit| results.len() >= limit) {
                break;
            }
        }
        results
    }

    fn is_within_past_window(event: &Arc<BaseEvent>, past_window: Option<f64>) -> bool {
        let Some(past_window) = past_window else {
            return true;
        };
        let created_at = event.inner.lock().event_created_at.clone();
        let Ok(created_at) = chrono::DateTime::parse_from_rfc3339(&created_at) else {
            return false;
        };
        let age = chrono::Utc::now().signed_duration_since(created_at.with_timezone(&chrono::Utc));
        age.num_nanoseconds()
            .map(|nanos| (nanos as f64) / 1_000_000_000.0 <= past_window)
            .unwrap_or(false)
    }

    fn matches_pattern(&self, event: &Arc<BaseEvent>, pattern: &str) -> bool {
        crate::dispatch::matches_pattern(
            pattern.as_bytes(),
            event.inner.lock().event_type.as_bytes(),
        )
    }

    fn notify_find_waiters(&self, event: Arc<BaseEvent>) {
        let mut waiters = self.runtime.find_waiters.lock();
        if waiters.is_empty() {
            return;
        }
        // Only descendant filters need the ID. Drop the event guard before
        // walking ancestors since a forwarded event can already be in history.
        let mut event_id = None;
        waiters.retain(|waiter| {
            let matched = self.matches_pattern(&event, &waiter.pattern)
                && waiter.child_of_event_id.as_deref().is_none_or(|id| {
                    let actual =
                        event_id.get_or_insert_with(|| event.inner.lock().event_id.clone());
                    self.event_is_child_of_ids(actual, id)
                })
                && Self::matches_where_filter(&event, waiter.where_filter.as_ref());
            // The predicate can live in another runtime. Keep collecting
            // ordered candidates while the caller evaluates the last one.
            !matched || (waiter.sender.unbounded_send(event.clone()).is_ok() && waiter.continuous)
        });
    }

    fn matches_where_filter(
        event: &Arc<BaseEvent>,
        where_filter: Option<&HashMap<String, Value>>,
    ) -> bool {
        let Some(where_filter) = where_filter else {
            return true;
        };
        if where_filter.is_empty() {
            return true;
        }

        let Value::Object(record) = event.to_json_value() else {
            return false;
        };
        where_filter.iter().all(|(key, expected)| {
            record.get(key).is_some_and(|actual| {
                // JSON hosts encode whole seconds as integers. Never coerce
                // unrelated integer IDs through a lossy f64 comparison.
                actual == expected
                    || ((expected.is_f64() || actual.is_f64())
                        && actual.is_number()
                        && expected.is_number()
                        && actual.as_f64() == expected.as_f64()
                        && actual
                            .as_f64()
                            .is_some_and(|n| n.abs() < (1u64 << 53) as f64))
            })
        })
    }

    fn matches_where_predicate(
        event: &Arc<BaseEvent>,
        where_predicate: Option<&FindPredicate>,
    ) -> bool {
        where_predicate
            .map(|predicate| predicate(event))
            .unwrap_or(true)
    }

    pub fn event_is_child_of(
        &self,
        child_event: &Arc<BaseEvent>,
        parent_event: &Arc<BaseEvent>,
    ) -> bool {
        let child_id = child_event.inner.lock().event_id.clone();
        let parent_id = parent_event.inner.lock().event_id.clone();
        self.event_is_child_of_ids(&child_id, &parent_id)
    }

    pub fn event_is_parent_of(
        &self,
        parent_event: &Arc<BaseEvent>,
        child_event: &Arc<BaseEvent>,
    ) -> bool {
        self.event_is_child_of(child_event, parent_event)
    }

    fn event_is_child_of_ids(&self, child_event_id: &str, parent_event_id: &str) -> bool {
        if child_event_id == parent_event_id {
            return false;
        }

        let mut visited = HashSet::new();
        let mut current_id = child_event_id.to_string();
        loop {
            if !visited.insert(current_id.clone()) {
                return false;
            }
            let Some(current_event) = self.event_by_id(&current_id) else {
                return false;
            };
            let current_parent = current_event.inner.lock().event_parent_id.clone();
            let Some(current_parent_id) = current_parent else {
                return false;
            };
            if current_parent_id == parent_event_id {
                return true;
            }
            current_id = current_parent_id;
        }
    }

    pub async fn wait_until_idle(&self, timeout: Option<f64>) -> bool {
        self.raise_if_terminal_destroyed();
        let mut deadline = timeout.map(|seconds| Delay::new(Duration::from_secs_f64(seconds)));
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(host) = &self.transport {
            if !matches!(
                host.request_async(crate::protocol::HostToCoreMessage::WaitBusIdle {
                    bus_id: self.id.clone(),
                    timeout,
                })
                .await,
                Ok(crate::protocol::CoreToHostMessage::BusIdle { idle: true })
            ) {
                return false;
            }
        }
        loop {
            // A handler can finish between checking the queue and sleeping.
            // Subscribe first and keep one deadline across every wakeup.
            let changed = self.runtime.idle_notify.listen();
            // The remote wait above already observed the daemon's idle
            // boundary. A new remote emit cannot wake a local subscriber.
            if self.local_idle() {
                return true;
            }
            if let Some(timer) = deadline.as_mut() {
                if let futures::future::Either::Right(_) =
                    futures::future::select(changed, timer).await
                {
                    return self.local_idle();
                }
            } else {
                changed.await;
            }
        }
    }

    pub(crate) async fn wait_until_event_idle(event: Arc<BaseEvent>, timeout: Option<f64>) -> bool {
        let event_id = event.inner.lock().event_id.clone();
        let start = Instant::now();
        loop {
            let attached_buses = Self::buses_on_path(&event);
            // Subscribe before checking state so a runner clearing its final
            // active/processing marker cannot leave us asleep after its notify.
            let listeners: Vec<_> = attached_buses
                .iter()
                .map(|bus| Box::pin(bus.runtime.idle_notify.listen()))
                .collect();
            let event_is_idle = attached_buses.iter().all(|bus| {
                let queued = bus
                    .runtime
                    .queue
                    .lock()
                    .iter()
                    .any(|queued| queued.inner.lock().event_id == event_id);
                let active = bus.runtime.active_event_ids.lock().contains(&event_id);
                let processing = bus.runtime.processing_event_ids.lock().contains(&event_id);
                !queued && !active && !processing
            });
            if event_is_idle {
                return true;
            }

            if let Some(timeout) = timeout {
                if start.elapsed() > Duration::from_secs_f64(timeout) {
                    return false;
                }
            }
            // Any attached bus may be the last one to finish. Notifications
            // are only wakeups: recheck every bus, retaining the same deadline
            // and completion contract even when an unrelated event wakes us.
            let changed = Box::pin(futures::future::select_all(listeners));
            if let Some(timeout) = timeout {
                let remaining = Duration::from_secs_f64(timeout).saturating_sub(start.elapsed());
                let _ = futures::future::select(changed, Delay::new(remaining)).await;
            } else {
                changed.await;
            }
        }
    }

    async fn process_event(&self, event: Arc<BaseEvent>) {
        if self.has_completed_on_bus(&event) {
            return;
        }
        let event_id = event.inner.lock().event_id.clone();
        let lock = self.locks.get_lock_for_event(self, &event);
        // Only the acquisition differs: native handlers can reenter on
        // the same thread, whereas a host continuation may move workers.
        match lock {
            Some(lock) if self.runtime.host_callbacks => {
                let _guard = lock.host.lock().await;
                self.process_claimed_immediately(event, &event_id).await;
            }
            Some(lock) => {
                let _guard = lock.lock();
                self.process_claimed_immediately(event, &event_id).await;
            }
            None => self.process_claimed_immediately(event, &event_id).await,
        }
    }

    async fn process_event_inner(&self, event: Arc<BaseEvent>) {
        // A queue jump may complete the event while a runner waits for its lock.
        // Every caller owns the processing claim here, so recheck after claiming.
        if self.has_completed_on_bus(&event) {
            return;
        }
        Self::validate_event_execution_timeout_fields(&event);
        let observed = self.runtime.middleware.get().is_some();
        if observed {
            self.notify_middleware(&event, None, EventStatus::Pending)
                .await;
        }
        let started_at = Instant::now();
        let event_timeout =
            crate::dispatch::event_timeout(event.inner.lock().event_timeout, self.event_timeout);
        let event_deadline = event_timeout.and_then(|limit| {
            started_at
                .checked_add(Duration::from_secs_f64(limit))
                .map(|end| (end, limit))
        });
        let (event_type_for_slow_warning, event_slow_timeout) = {
            let inner = event.inner.lock();
            (
                inner.event_type.clone(),
                inner.event_slow_timeout.or(self.event_slow_timeout),
            )
        };
        if let Some(event_slow_timeout) = event_slow_timeout {
            if should_warn(event_slow_timeout, event_timeout.unwrap_or_default()) {
                let event_for_warning = Arc::downgrade(&event);
                let bus_name_for_warning = self.name.clone();
                let runtime = Arc::downgrade(&self.runtime);
                Self::slow_warning_scheduler().schedule(
                    Duration::from_secs_f64(event_slow_timeout),
                    move || {
                    let Some(event_for_warning) = event_for_warning.upgrade() else {
                        return;
                    };
                    let still_running =
                        event_for_warning.inner.lock().event_status != EventStatus::Completed;
                    if still_running {
                        let running_handler_count = event_for_warning
                            .inner
                            .lock()
                            .event_results
                            .values()
                            .filter(|result| result.status == EventResultStatus::Started)
                            .count();
                        if let Some(runtime) = runtime.upgrade() {
                            runtime.slow_warning(format!(
                                "Slow event processing: {bus_name_for_warning}.on({event_type_for_slow_warning}, {running_handler_count} handlers) still running after {event_slow_timeout:.3}s"
                            ));
                        }
                    }
                    },
                );
            }
        }

        let event_type = event.inner.lock().event_type.clone();
        let handlers: Vec<_> = {
            let registry = self.handlers.lock();
            [event_type.as_str(), "*"]
                .into_iter()
                .filter_map(|pattern| registry.get(pattern))
                .flat_map(IndexMap::values)
                .cloned()
                .collect()
        };

        // An event with no handlers transitions directly to completed.
        // Completion assigns the same timestamp to both fields in that case.
        if !handlers.is_empty() || observed {
            event.mark_started();
        }
        if observed {
            self.notify_middleware(&event, None, EventStatus::Started)
                .await;
        }
        let mut dispatch = {
            let inner = event.inner.lock();
            HandlerDispatch::new(
                crate::dispatch::parallel_handlers(
                    inner.event_handler_concurrency,
                    self.event_handler_concurrency,
                ),
                inner.event_handler_completion,
                self.event_handler_completion,
                handlers.len(),
            )
        };

        self.create_pending_handler_results(&event, &handlers, event_timeout);
        if observed {
            for handler in &handlers {
                self.notify_middleware(&event, Some(&handler.id), EventStatus::Pending)
                    .await;
            }
        }

        let first = dispatch.first();
        let depths = self.handler_depths(&event, &handlers);
        match dispatch.start() {
            Dispatch::Complete => {}
            Dispatch::Cancel | Dispatch::Wait => unreachable!("no outcome before invocation"),
            mut action @ Dispatch::Invoke(_) => {
                while let Dispatch::Invoke(index) = action {
                    let timed_out = self
                        .run_handler(
                            event.clone(),
                            &handlers[index],
                            depths.as_ref().map_or(0, |d| d.depth(&handlers[index].id)),
                            event_deadline,
                            event_timeout,
                            first.then_some(&handlers[index + 1..]),
                        )
                        .await;
                    if timed_out {
                        self.cancel_remaining_timeout_results(&event, &handlers[index + 1..]);
                    }
                    if observed {
                        self.notify_middleware(
                            &event,
                            Some(&handlers[index].id),
                            EventStatus::Completed,
                        )
                        .await;
                    }
                    action = if timed_out {
                        Dispatch::Complete
                    } else {
                        dispatch.finish(first && Self::included_result(&event, &handlers[index].id))
                    };
                    if observed && !matches!(action, Dispatch::Invoke(_)) {
                        for skipped in &handlers[index + 1..] {
                            self.notify_middleware(
                                &event,
                                Some(&skipped.id),
                                EventStatus::Completed,
                            )
                            .await;
                        }
                    }
                }
            }
            action @ (Dispatch::Parallel | Dispatch::Race) => {
                // The event owner polls all completion receivers. A blocked
                // callback cannot reserve the slot needed by its sibling.
                let mut pending = futures::stream::FuturesUnordered::new();
                let first_mode_handlers = first.then_some(handlers.as_slice());
                for handler in &handlers {
                    let event = &event;
                    let depth = depths.as_ref().map_or(0, |d| d.depth(&handler.id));
                    pending.push(async move {
                        let timed_out = self
                            .run_handler(
                                event.clone(),
                                handler,
                                depth,
                                event_deadline,
                                event_timeout,
                                first_mode_handlers,
                            )
                            .await;
                        (handler, timed_out)
                    });
                }
                let mut delivered = HashSet::new();
                while let Some((handler, timed_out)) = pending.next().await {
                    if observed {
                        self.notify_middleware(&event, Some(&handler.id), EventStatus::Completed)
                            .await;
                        if first {
                            delivered.insert(&handler.id);
                        }
                    }
                    if action == Dispatch::Race {
                        if timed_out {
                            // Other calls also need to commit their timeout.
                            continue;
                        }
                        if dispatch.finish(Self::included_result(&event, &handler.id))
                            == Dispatch::Cancel
                        {
                            if observed {
                                for other in &handlers {
                                    if !delivered.contains(&other.id) {
                                        self.notify_middleware(
                                            &event,
                                            Some(&other.id),
                                            EventStatus::Completed,
                                        )
                                        .await;
                                    }
                                }
                            }
                            break;
                        }
                    }
                }
            }
        }

        if let Some((end, timeout)) = event_deadline {
            if Instant::now() >= end {
                self.cancel_children(&event, &format!("parent event timed out after {timeout}s"));
            }
        }

        let should_complete = {
            let mut inner = event.inner.lock();
            inner.event_pending_bus_count =
                crate::dispatch::abxbus_settle_buses(inner.event_pending_bus_count, 1);
            let done = crate::dispatch::abxbus_completion_ready(
                false,
                inner.event_pending_bus_count != 0,
                false,
            );
            if done && inner.event_status != EventStatus::Completed {
                inner.event_completed_at = Some(now_iso());
            }
            done
        };
        let capacity = self.max_history_size();
        if capacity == Some(0) {
            let event_id = event.inner.lock().event_id.clone();
            self.runtime.events.lock().remove(&event_id);
            self.untrack_event_ttl_deadline(&event_id);
            if self
                .runtime
                .event_contexts
                .lock()
                .remove(&event_id)
                .is_some()
            {
                self.runtime
                    .event_context_count
                    .fetch_sub(1, Ordering::SeqCst);
            }
            self.runtime
                .history_order
                .lock()
                .retain(|id| id != &event_id);
        } else if capacity.is_some() {
            self.trim_event_history(false, None);
        }

        if should_complete {
            if observed {
                event.begin_completion_hooks();
                self.notify_middleware(&event, None, EventStatus::Completed)
                    .await;
                event.end_completion_hooks();
            } else {
                event.mark_completed();
            }
            self.track_completed_event_ttl_deadlines_across_buses(&event);
        }
    }

    fn settle_skipped_handler_execution(
        &self,
        event: &Arc<BaseEvent>,
        pending_bus_count_decrement: usize,
    ) {
        // Events that skip handler execution still use the normal completion
        // lifecycle. The decrement is 1 only for a bus that just accepted this
        // event; already-in-path re-dispatches only refresh completion state
        // without changing pending counts.
        let should_complete = {
            let mut inner = event.inner.lock();
            inner.event_pending_bus_count = crate::dispatch::abxbus_settle_buses(
                inner.event_pending_bus_count,
                pending_bus_count_decrement,
            );
            crate::dispatch::abxbus_completion_ready(
                false,
                inner.event_pending_bus_count != 0,
                false,
            )
        };
        // No handler ran, but the event still becomes completed through the
        // same mark-completed path once every accepted bus slot has settled.
        // TTL pruning is intentionally deferred to normal trim calls so
        // completion hooks can observe the event.
        if should_complete {
            event.mark_completed();
            self.track_completed_event_ttl_deadlines_across_buses(event);
        }
    }

    fn cancel_children(&self, event: &Arc<BaseEvent>, reason: &str) {
        // Drop the parent lock before descending. Only copy child IDs,
        // not every handler and its potentially large return value.
        let ids = event
            .inner
            .lock()
            .event_results
            .values()
            .flat_map(|result| result.event_children.iter().cloned())
            .collect::<Vec<_>>();
        self.cancel_awaited_children(ids, reason);
    }

    fn cancel_awaited_children(&self, ids: Vec<String>, reason: &str) {
        for id in ids {
            let child = { self.runtime.events.lock().get(&id).cloned() };
            if let Some(child) = child {
                if child.inner.lock().event_blocks_parent_completion {
                    self.cancel_child(&child, reason);
                }
            }
        }
    }

    // An awaited child can be polled before the parent's timer wakes. Use
    // exactly the same error and notifications whichever driver wins.
    fn cancel_child(&self, child: &Arc<BaseEvent>, reason: &str) {
        self.cancel_children(child, reason);
        for result in child.inner.lock().event_results.values_mut() {
            let message = match result.status {
                EventResultStatus::Pending => {
                    "EventHandlerCancelledError: Cancelled pending handler"
                }
                EventResultStatus::Started => "EventHandlerAbortedError: Aborted running handler",
                _ => continue,
            };
            result.interrupt();
            result.release_queue_jump_pauses();
            result.status = EventResultStatus::Error;
            result.error = Some(format!("{message} due to parent error: {reason}"));
            result.completed_at = Some(now_iso());
        }
        child.mark_completed();
    }

    fn create_pending_handler_results(
        &self,
        event: &Arc<BaseEvent>,
        handlers: &[EventHandler],
        event_timeout: Option<f64>,
    ) {
        // Handler lookup is by pattern, but result order is by registration time.
        // Sort references, preserving the first matching handler for duplicate ids.
        let mut ordered: Vec<_> = handlers.iter().collect();
        ordered.sort_unstable_by(|a, b| {
            a.handler_registered_at
                .cmp(&b.handler_registered_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        let mut inner = event.inner.lock();
        let event_handler_timeout = inner.event_handler_timeout;
        inner.event_results.reserve(handlers.len());
        inner.event_result_order.reserve(handlers.len());
        let mut known = HashSet::with_capacity(handlers.len());
        known.extend(inner.event_result_order.iter().map(String::as_str));
        let additional: Vec<_> = ordered
            .into_iter()
            .filter(|handler| known.insert(handler.id.as_str()))
            .map(|handler| handler.id.clone())
            .collect();
        drop(known);
        inner.event_result_order.extend(additional);
        let event_id = inner.event_id.clone();
        for handler in handlers {
            inner
                .event_results
                .entry(handler.id.clone())
                .or_insert_with(|| {
                    EventResult::new(
                        event_id.clone(),
                        handler.clone(),
                        Self::result_timeout_for_handler(
                            event_handler_timeout,
                            handler,
                            event_timeout,
                        ),
                    )
                });
        }
    }

    fn result_timeout_for_handler(
        event_handler_timeout: Option<f64>,
        handler: &EventHandler,
        event_timeout: Option<f64>,
    ) -> Option<f64> {
        crate::dispatch::handler_timeout(
            handler.handler_timeout,
            event_handler_timeout,
            event_timeout,
        )
    }

    fn included_result(event: &Arc<BaseEvent>, handler_id: &str) -> bool {
        event
            .inner
            .lock()
            .event_results
            .get(handler_id)
            .is_some_and(Self::is_winner)
    }

    fn is_winner(result: &EventResult) -> bool {
        BaseEvent::default_result_include(result.result.as_ref(), result)
    }

    fn cancel_remaining_timeout_results(
        &self,
        event: &Arc<BaseEvent>,
        remaining_handlers: &[EventHandler],
    ) {
        let mut inner = event.inner.lock();
        for handler in remaining_handlers {
            if let Some(result) = inner.event_results.get_mut(&handler.id) {
                if result.status != EventResultStatus::Pending {
                    continue;
                }
                result.status = EventResultStatus::Error;
                result.result = None;
                result.error = Some(
                    "EventHandlerCancelledError: Cancelled pending handler due to event timeout"
                        .to_string(),
                );
                if result.started_at.is_none() {
                    result.started_at = Some(now_iso());
                }
                result.completed_at = Some(now_iso());
            }
        }
    }

    fn cancel_first_mode_losers(
        inner: &mut BaseEventData,
        handlers: &[EventHandler],
        winner_id: &str,
    ) -> Vec<String> {
        // The caller holds the event lock from committing this winner until
        // every loser is terminal. Earlier successes on forwarded buses
        // belong to separate dispatches and must never decide this race.
        let mut children = Vec::new();
        for handler in handlers {
            if handler.id == winner_id {
                continue;
            }
            let Some(result) = inner.event_results.get_mut(&handler.id) else {
                continue;
            };
            if result.status == EventResultStatus::Pending {
                result.error = Some(
                    "EventHandlerCancelledError: Cancelled: first result resolved".to_string(),
                );
            } else if result.status == EventResultStatus::Started {
                children.extend(result.event_children.iter().cloned());
                result.error =
                    Some("EventHandlerAbortedError: Aborted: first result resolved".to_string());
            } else {
                continue;
            }
            result.status = EventResultStatus::Error;
            result.result = None;
            result.interrupt();
            result.release_queue_jump_pauses();
            if result.started_at.is_none() {
                result.started_at = Some(now_iso());
            }
            result.completed_at = Some(now_iso());
        }
        children
    }

    fn handler_depths(
        &self,
        event: &BaseEvent,
        handlers: &[EventHandler],
    ) -> Option<crate::dispatch::HandlerDepths> {
        if handlers.is_empty() {
            return None;
        }
        let mut parent = Some(event.inner.lock().event_parent_id.clone()?);
        let mut depths = crate::dispatch::HandlerDepths::default();
        while let Some(id) = parent {
            if !depths.visit(&id) {
                break;
            }
            // Most children stay on the same bus. Forwarded ancestry may
            // span other buses in this store but never an unrelated core.
            let local = self.runtime.events.lock().get(&id).cloned();
            let Some(ancestor) = local.or_else(|| {
                Self::live_instances()
                    .filter(|bus| Arc::ptr_eq(&bus.global_serial_lock, &self.global_serial_lock))
                    .find_map(|bus| bus.runtime.events.lock().get(&id).cloned())
            }) else {
                break;
            };
            let data = ancestor.inner.lock();
            // A single child handler under a large fanout should not have
            // to scan every sibling result just to check its own recursion.
            if handlers.len() < data.event_results.len() {
                for handler in handlers {
                    if let Some(result) = data.event_results.get(&handler.id) {
                        depths.record(&handler.id, result.status);
                    }
                }
            } else {
                for (handler, result) in &data.event_results {
                    depths.record(handler, result.status);
                }
            }
            parent = data.event_parent_id.clone();
        }
        Some(depths)
    }

    async fn run_handler(
        &self,
        event: Arc<BaseEvent>,
        handler: &EventHandler,
        recursion_depth: usize,
        event_deadline: Option<(Instant, f64)>,
        event_timeout: Option<f64>,
        first_mode_handlers: Option<&[EventHandler]>,
    ) -> bool {
        let event_handler_timeout = event.inner.lock().event_handler_timeout;
        // event_timeout was resolved before dispatch. In particular, a
        // disabled event deadline must not re-enable the bus default here.
        let result_timeout =
            Self::result_timeout_for_handler(event_handler_timeout, handler, event_timeout);
        // A timer wakeup and a child outcome may both be ready after a
        // worker stall. A queue jump must never reset an ancestor's budget
        // or start the next serial sibling after that budget was exhausted.
        let deadline = event_deadline
            .into_iter()
            .chain(event.parent_deadline.get().copied())
            .min_by_key(|(end, _)| *end);
        let parent_expired = || {
            if let Some(&(end, seconds)) = event.parent_deadline.get() {
                if event_deadline.is_none_or(|(own, _)| end <= own) && Instant::now() >= end {
                    self.cancel_child(&event, &format!("parent event timed out after {seconds}s"));
                    return true;
                }
            }
            false
        };
        if parent_expired() {
            return true;
        }
        if recursion_depth > self.max_handler_recursion_depth {
            let mut inner = event.inner.lock();
            let mut result = inner
                .event_results
                .get(&handler.id)
                .cloned()
                .unwrap_or_else(|| {
                    EventResult::new(inner.event_id.clone(), handler.clone(), result_timeout)
                });
            if result.status != EventResultStatus::Pending {
                return false;
            }
            result.status = EventResultStatus::Error;
            result.result = None;
            result.error = Some(format!(
                "Infinite loop detected: Handler {}.{} has recursively processed {} levels of events. Current event: {}, Handler: {}",
                handler.eventbus_name,
                handler.handler_name,
                recursion_depth,
                inner.event_id,
                handler.id
            ));
            if result.started_at.is_none() {
                result.started_at = Some(now_iso());
            }
            result.completed_at = Some(now_iso());
            inner.event_results.insert(handler.id.clone(), result);
            return false;
        }

        {
            let mut inner = event.inner.lock();
            let Some(result) = inner.event_results.get_mut(&handler.id) else {
                return false;
            };
            if !crate::dispatch::handler_transition(result.status, EventResultStatus::Started) {
                return false;
            }
            result.status = EventResultStatus::Started;
            result.handler_timeout_expired = false;
            result.event_deadline = deadline;
            result.started_at = Some(now_iso());
        }
        if self.runtime.middleware.get().is_some() {
            self.notify_middleware(&event, Some(&handler.id), EventStatus::Started)
                .await;
            if parent_expired() {
                return true;
            }
        }
        // A start hook may await durable I/O. Only the callback gets a
        // fresh handler budget; neither event nor ancestor deadlines move.
        let remaining =
            deadline.map(|(end, _)| end.saturating_duration_since(Instant::now()).as_secs_f64());
        let handler_deadline = crate::dispatch::handler_deadline(result_timeout, remaining);
        let handler_timeout_won_on_timeout = handler_deadline.is_some();
        let call_timeout = handler_deadline.or(remaining);
        let (event_type_for_slow_warning, event_handler_slow_timeout) = {
            let inner = event.inner.lock();
            (inner.event_type.clone(), inner.event_handler_slow_timeout)
        };
        if let Some(slow_timeout) = crate::dispatch::handler_slow_timeout(
            handler.handler_slow_timeout,
            event_handler_slow_timeout,
            self.event_handler_slow_timeout,
        )
        .filter(|slow| should_warn(*slow, call_timeout.unwrap_or_default()))
        {
            // A diagnostic timer must not retain an evicted event and its results.
            let event_for_warning = Arc::downgrade(&event);
            let handler_id_for_warning = handler.id.clone();
            let handler_name_for_warning = format!(
                "{}#{}",
                handler.handler_name,
                Self::short_suffix(&handler.id)
            );
            let bus_name_for_warning = self.name.clone();
            let runtime = Arc::downgrade(&self.runtime);
            Self::slow_warning_scheduler().schedule(
                Duration::from_secs_f64(slow_timeout),
                move || {
                    let Some(event_for_warning) = event_for_warning.upgrade() else {
                        return;
                    };
                    let still_running = event_for_warning
                        .inner
                        .lock()
                        .event_results
                        .get(&handler_id_for_warning)
                        .is_some_and(|result| result.status == EventResultStatus::Started);
                    if still_running {
                        if let Some(runtime) = runtime.upgrade() {
                            runtime.slow_warning(format!(
                                "Slow event handler: {bus_name_for_warning}.on({event_type_for_slow_warning}, {handler_name_for_warning}) still running after {slow_timeout:.3}s"
                            ));
                        }
                    }
                },
            );
        }

        let call = handler
            .callable
            .as_ref()
            .expect("handler callable missing")
            .clone();
        let runloop_pause = self.locks.request_runloop_pause();
        let call_result = if call_timeout.is_some_and(|timeout| timeout <= 0.0) {
            Err("timeout".to_string())
        } else if self.runtime.host_callbacks {
            // Session::invoke only enqueues and awaits the remote outcome.
            // Poll it alongside the deadline so an already received reply
            // cannot lose to a timer while waiting for another worker.
            let mut pending = HostCall(Some(call(event.clone())));
            let reply = pending.0.as_mut().unwrap();
            let result = if let Some(seconds) = call_timeout {
                let timer = Delay::new(Duration::from_secs_f64(seconds));
                match futures::future::select(reply, timer).await {
                    futures::future::Either::Left((outcome, _)) => Ok(outcome),
                    futures::future::Either::Right(_) => Err("timeout".to_string()),
                }
            } else {
                Ok(reply.await)
            };
            if result.is_ok() {
                pending.0.take();
            }
            result
        } else {
            let context = self.context_for_event(&event);
            let (event_id, mode) = {
                let inner = event.inner.lock();
                (
                    inner.event_id.clone(),
                    inner.event_concurrency.unwrap_or(self.event_concurrency),
                )
            };
            let bus_id = self.id.clone();
            let handler_id = handler.id.clone();
            let (tx, rx) = futures::channel::oneshot::channel();
            let expired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let flag = expired.clone();
            let input = event.clone();
            let work = async move {
                // Handlers can resume on another thread. Even creating a sync
                // callback's future can run user code, so enter on every poll.
                let work = async move { call(input).await };
                futures::pin_mut!(work);
                let scoped = futures::future::poll_fn(|cx| {
                    use std::future::Future;
                    let _guard = HandlerContext::enter(
                        bus_id.clone(),
                        event_id.clone(),
                        handler_id.clone(),
                        mode,
                    );
                    CURRENT_TIMEOUT.set(Some(flag.clone()));
                    work.as_mut().poll(cx)
                });
                let work = std::panic::AssertUnwindSafe(scoped).catch_unwind();
                // Even a callback with no inherited values can set its own
                // before an await and resume on a different worker.
                let result =
                    dcontext::ContextFutureExt::attach(work, context.unwrap_or_default()).await;
                let _ = tx.send(result.unwrap_or_else(|_| Err("handler panicked".into())));
            };
            Self::handler_call_executor().spawn_ok(work);

            // A sync callback may sleep past its deadline. The timer must
            // be polled independently, and late emits must stay suppressed
            // even if the timed-out event has already left history.
            if let Some(seconds) = call_timeout {
                let timer = Delay::new(Duration::from_secs_f64(seconds));
                match futures::future::select(rx, timer).await {
                    futures::future::Either::Left((result, _)) => {
                        result.map_err(|_| "handler channel closed".to_string())
                    }
                    futures::future::Either::Right(_) => {
                        expired.store(true, Ordering::Release);
                        Err("timeout".to_string())
                    }
                }
            } else {
                rx.await.map_err(|_| "handler channel closed".to_string())
            }
        };
        drop(runloop_pause);

        // Validation can call user code. Commit under the event lock *after*
        // validation so a late response cannot undo cancellation or lose children.
        let timed_out = matches!(&call_result, Err(e) if e == "timeout");
        if parent_expired() {
            return true;
        }
        let event_timed_out = timed_out && !handler_timeout_won_on_timeout;
        let outcome = match call_result {
            Ok(Ok(value)) => event.validate_result_value(value),
            Ok(Err(error)) => Err(error),
            Err(error) => {
                let error_type = if error == "timeout" && handler_timeout_won_on_timeout {
                    "EventHandlerTimeoutError"
                } else {
                    "EventHandlerAbortedError"
                };
                Err(format!("{error_type}: {error}"))
            }
        };
        let mut inner = event.inner.lock();
        let Some(current) = inner.event_results.get_mut(&handler.id) else {
            return false;
        };
        current.release_queue_jump_pauses();
        if !current.invocation_active() {
            return false;
        }
        current.completed_at = Some(now_iso());
        current.handler_timeout_expired = timed_out && handler_timeout_won_on_timeout;
        match outcome {
            Ok(value) => {
                // The host's outcome has already been received. Drop the
                // interrupt listener even for previously published results.
                current.interrupt();
                current.status = EventResultStatus::Completed;
                current.result = Some(value);
                let included = Self::is_winner(current);
                let mut children = Vec::new();
                if included {
                    event.capture_first_result(&inner);
                    if let Some(handlers) = first_mode_handlers {
                        children =
                            Self::cancel_first_mode_losers(&mut inner, handlers, &handler.id);
                    }
                }
                drop(inner);
                self.cancel_awaited_children(children, "first result resolved");
                if included {
                    event.result_ready.notify(usize::MAX);
                }
            }
            Err(error) => {
                current.interrupt();
                current.status = EventResultStatus::Error;
                current.result = None;
                current.error = Some(error);
                return event_timed_out;
            }
        }
        false
    }
}
