use crate::protocol::{
    CoreToHostMessage as Reply, HandlerOutcome, HostToCoreMessage as Request, PrunedResults,
};
use abxbus::{
    base_event::BaseEvent,
    event_bus::{
        EmitError, EventBus, EventBusOptions, FilterOptions, FindOptions, FindRegistration,
    },
    event_result::EventResultStatus,
};
use async_channel::{unbounded, Receiver, Sender};
use futures::{
    channel::oneshot,
    executor::block_on,
    future::{select, Either},
};
use parking_lot::Mutex;
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Weak,
    },
    time::Duration,
};

// A live bus, including its history and execution claims, has exactly one
// owner. Transport connections only attach to it; they never import replicas.
pub trait EventStore: Send + Sync {
    fn register_bus(
        &self,
        name: String,
        options: EventBusOptions,
        process_id: Option<u32>,
    ) -> Result<Arc<EventBus>, String>;
    fn unregister_bus(&self, bus: &Arc<EventBus>, process_id: Option<u32>);
    fn forward_event(
        &self,
        handle: &str,
        event: Arc<BaseEvent>,
    ) -> Result<(Arc<BaseEvent>, HashMap<String, PrunedResults>), EmitError>;
    fn emit_event(
        &self,
        bus: &EventBus,
        event: Arc<BaseEvent>,
    ) -> Result<(Arc<BaseEvent>, HashMap<String, PrunedResults>), EmitError>;
    fn emit_child(
        &self,
        bus: &EventBus,
        event: Arc<BaseEvent>,
        parent: &Arc<BaseEvent>,
        handler_id: &str,
    ) -> Result<(Arc<BaseEvent>, HashMap<String, PrunedResults>), EmitError>;
}

struct RegisteredBus {
    options: EventBusOptions,
    bus: Arc<EventBus>,
    hosts: Vec<Option<u32>>,
}

#[derive(Default)]
pub struct InMemoryStore {
    buses: Mutex<Vec<RegisteredBus>>,
    // All hosts attached to this store share global-serial ordering, but
    // a second embedded store must make progress independently.
    global_serial_lock: Arc<abxbus::lock_manager::ReentrantLock>,
}

impl EventStore for InMemoryStore {
    fn register_bus(
        &self,
        name: String,
        options: EventBusOptions,
        process_id: Option<u32>,
    ) -> Result<Arc<EventBus>, String> {
        let mut buses = self.buses.lock();
        // Neither names nor user-provided IDs are unique within a runtime.
        // Join peers across processes in creation order, never an existing
        // instance from the same runtime. An explicit ID selects the peer.
        if let Some(existing) = buses.iter_mut().find(|entry| {
            (process_id.is_none() || !entry.hosts.contains(&process_id))
                && match &options.id {
                    Some(id) => &entry.bus.id == id,
                    None => entry.bus.name == name,
                }
        }) {
            let mut expected = existing.options.clone();
            expected.id.clone_from(&options.id);
            if existing.bus.name != name || expected != options {
                return Err("conflicting options for shared bus".into());
            }
            existing.hosts.push(process_id);
            return Ok(existing.bus.clone());
        }
        // The host has already resolved the public name. Renaming a bus again
        // here would make its path disagree with the host's name#id label.
        let bus =
            EventBus::new_embedded(Some(name), options.clone(), self.global_serial_lock.clone());
        buses.push(RegisteredBus {
            options,
            bus: bus.clone(),
            hosts: vec![process_id],
        });
        Ok(bus)
    }

    fn unregister_bus(&self, bus: &Arc<EventBus>, process_id: Option<u32>) {
        let mut buses = self.buses.lock();
        buses.retain_mut(|entry| {
            if !Arc::ptr_eq(&entry.bus, bus) {
                return true;
            }
            if let Some(index) = entry.hosts.iter().position(|pid| *pid == process_id) {
                entry.hosts.swap_remove(index);
            }
            if entry.hosts.is_empty() {
                entry.bus.destroy();
            }
            !entry.hosts.is_empty()
        });
    }

    fn emit_event(
        &self,
        bus: &EventBus,
        event: Arc<BaseEvent>,
    ) -> Result<(Arc<BaseEvent>, HashMap<String, PrunedResults>), EmitError> {
        bus.emit_shared(event)
    }

    fn forward_event(
        &self,
        handle: &str,
        event: Arc<BaseEvent>,
    ) -> Result<(Arc<BaseEvent>, HashMap<String, PrunedResults>), EmitError> {
        // The source and destination may have separate transports. Resolve
        // only the destination here: a source must already own the event.
        let target = self
            .buses
            .lock()
            .iter()
            .find(|entry| entry.bus.handle() == handle)
            .map(|entry| entry.bus.clone())
            .ok_or_else(|| EmitError::Message("unknown bus".into()))?;
        self.emit_event(&target, event)
    }

    fn emit_child(
        &self,
        bus: &EventBus,
        event: Arc<BaseEvent>,
        parent: &Arc<BaseEvent>,
        handler_id: &str,
    ) -> Result<(Arc<BaseEvent>, HashMap<String, PrunedResults>), EmitError> {
        bus.emit_shared_child(event, parent, handler_id)
    }
}

pub struct Core<S = InMemoryStore> {
    store: S,
    next_invocation: AtomicU64,
    // Protect ownership independently of the native registry: a duplicate
    // explicit handler id must never replace a different host's callback.
    handlers: Mutex<HashMap<String, HashSet<String>>>,
}

impl<S: EventStore + 'static> Core<S> {
    pub fn new(store: S) -> Self {
        Self {
            store,
            next_invocation: AtomicU64::new(1),
            handlers: Mutex::default(),
        }
    }

    pub fn connect(self: &Arc<Self>) -> Arc<Session<S>> {
        let (tx, rx) = unbounded();
        Arc::new(Session {
            include_result_metadata: AtomicBool::new(false),
            first_result_snapshot: AtomicBool::new(false),
            core: self.clone(),
            state: Mutex::default(),
            tx,
            rx,
            ready: Arc::default(),
            closed: event_listener::Event::new(),
        })
    }
}

struct Invocation {
    delivered: bool,
    handler_id: String,
    bus_id: String,
    event: Arc<BaseEvent>,
    outcome: oneshot::Sender<HandlerOutcome>,
}

enum Delivery {
    Middleware(Box<Reply>),
    SlowWarning(String),
    Invoke(u64),
    Cancel(u64, String),
}

struct Waiter {
    registration: futures::lock::Mutex<FindRegistration>,
    deadline: Option<std::time::Instant>,
    cancelled: Receiver<()>,
}

struct EventWaiter {
    bus_id: String,
    _pause: Option<abxbus::lock_manager::OwnedRunloopPauseGuard>,
    _first: Option<Arc<FirstDelivery>>,
}

struct FirstDelivery(event_listener::Event);

impl Drop for FirstDelivery {
    fn drop(&mut self) {
        // Only first-result waiters own this signal. The final release,
        // including detach or disconnect, wakes all completion subscribers.
        self.0.notify(usize::MAX);
    }
}

struct EmittedEvent {
    event: Arc<BaseEvent>,
    first: Weak<FirstDelivery>,
}

#[derive(Default)]
struct State {
    event_waiters: HashMap<String, EventWaiter>,
    pauses: HashMap<String, abxbus::lock_manager::OwnedRunloopPauseGuard>,
    waiters: HashMap<String, (String, Sender<()>, Arc<Waiter>)>,
    process_id: Option<u32>,
    buses: HashMap<String, Arc<EventBus>>,
    // Compare directly writable defaults with what this host last supplied.
    // A peer changing the shared defaults must not cause an unrelated emit
    // on this connection to silently restore the old values.
    bus_ttl: HashMap<String, (Option<f64>, Option<f64>)>,
    history_options: HashMap<String, (Option<usize>, bool)>,
    handlers: HashMap<String, HashMap<String, String>>,
    // A caller can retain a BaseEvent after eviction (including max_history_size=0).
    // Keep its actual Arc until ReleaseEvent, never a second copy of the results.
    events: HashMap<String, EmittedEvent>,
    invocations: HashMap<u64, Invocation>,
    middleware: HashMap<u64, (String, oneshot::Sender<()>)>,
    closed: bool,
}

impl State {
    fn reserve(&mut self, id: &str, event: &Arc<BaseEvent>) -> Result<(), String> {
        // The first poll can immediately invoke a handler on this very
        // session. Reserve the ID before releasing the guard for dispatch.
        if self.events.contains_key(id) {
            return Err("duplicate event id".into());
        }
        self.events.insert(
            id.to_owned(),
            EmittedEvent {
                event: event.clone(),
                first: Weak::new(),
            },
        );
        Ok(())
    }
}

impl<S: EventStore> Session<S> {
    fn emitted(
        &self,
        event_id: String,
        skipped: Option<bool>,
        result: Result<(Arc<BaseEvent>, HashMap<String, PrunedResults>), EmitError>,
    ) -> Result<Reply, String> {
        let (event, pruned_results) = match result {
            Ok(pair) => pair,
            Err(error) => {
                // Only new emissions reserve a handle. Rejecting a forward
                // must leave the original delivery and its waiter intact.
                if skipped.is_some() {
                    self.state.lock().events.remove(&event_id);
                }
                return emit_error(error);
            }
        };
        // Return lineage with the handle so the host sees the authoritative
        // parent immediately, even if the new event is still queued.
        let data = event.inner.lock();
        // Forwarding has no new completion subscriber. Its caller needs
        // only the accepted path and whether completion already won the race.
        let settled = skipped.unwrap_or(data.event_status == abxbus::types::EventStatus::Completed);
        Ok(Reply::EventEmitted {
            invocation_ready: !self.rx.is_empty(),
            // The initial poll can already have settled a delivery. Hosts
            // cannot reconstruct the count by incrementing their input.
            event_path: data.event_path.clone(),
            event_pending_bus_count: data.event_pending_bus_count,
            event: settled.then(|| crate::protocol::EventCompletion {
                event_status: data.event_status,
                event_started_at: data.event_started_at.clone(),
                event_completed_at: data.event_completed_at.clone(),
            }),
            pruned_results,
            event_id,
            handle: event.handle(),
            event_parent_id: data.event_parent_id.clone(),
            event_emitted_by_handler_id: data.event_emitted_by_handler_id.clone(),
        })
    }
}

fn emit_error(error: EmitError) -> Result<Reply, String> {
    match error {
        EmitError::HistoryLimitReached {
            size,
            max_history_size,
        } => Ok(Reply::HistoryLimitReached {
            size,
            max_history_size,
        }),
        EmitError::Message(message) => Err(message),
    }
}

pub struct Session<S: EventStore = InMemoryStore> {
    include_result_metadata: AtomicBool,
    first_result_snapshot: AtomicBool,
    core: Arc<Core<S>>,
    state: Mutex<State>,
    tx: Sender<Delivery>,
    rx: Receiver<Delivery>,
    ready: Arc<event_listener::Event>,
    closed: event_listener::Event,
}

fn duration(seconds: f64) -> Result<Duration, String> {
    Duration::try_from_secs_f64(seconds).map_err(|_| "invalid timeout".into())
}

impl<S: EventStore> Session<S> {
    fn detach(&self, state: &mut State, bus_id: &str) -> Result<(), String> {
        let bus = state.buses.remove(bus_id).ok_or("unknown bus")?;
        state.bus_ttl.remove(bus_id);
        state.history_options.remove(bus_id);
        let handlers = state.handlers.remove(bus_id).unwrap_or_default();
        bus.detach_session(std::ptr::from_ref(self) as usize, &handlers);
        state.middleware.retain(|_, (id, _)| id != bus_id);
        state
            .pauses
            .retain(|_, guard| !guard.is_for_manager(&bus.locks));
        state.waiters.retain(|_, (id, _, _)| id != bus_id);
        state
            .event_waiters
            .retain(|_, waiter| waiter.bus_id != bus_id);
        let mut owners = self.core.handlers.lock();
        if let Some(ids) = owners.get_mut(bus.handle()) {
            for id in handlers.keys() {
                ids.remove(id);
            }
            if ids.is_empty() {
                owners.remove(bus.handle());
            }
        }
        drop(owners);
        state
            .invocations
            .retain(|_, invocation| invocation.bus_id != bus_id);
        self.core.store.unregister_bus(&bus, state.process_id);
        Ok(())
    }

    pub fn close(&self) {
        let mut state = self.state.lock();
        state.closed = true;
        state.invocations.clear();
        state.events.clear();
        for id in state.buses.keys().cloned().collect::<Vec<_>>() {
            let _ = self.detach(&mut state, &id);
        }
        self.tx.close();
        self.closed.notify(usize::MAX);
    }
}

impl<S: EventStore> Drop for Session<S> {
    fn drop(&mut self) {
        self.close();
    }
}

impl<S: EventStore + 'static> Session<S> {
    fn bus(&self, id: &str) -> Result<Arc<EventBus>, String> {
        self.state
            .lock()
            .buses
            .get(id)
            .cloned()
            .ok_or_else(|| "unknown bus".into())
    }

    fn snapshot(&self, event: &BaseEvent) -> serde_json::Value {
        event.snapshot(self.include_result_metadata.load(Ordering::Relaxed))
    }

    fn event_list(&self, events: &[Arc<BaseEvent>]) -> Reply {
        let handles = events.iter().map(|e| e.handle()).collect();
        let mut integer_fields_by_id = HashMap::new();
        let events = events
            .iter()
            .map(|event| {
                if let Some(keys) = event.integer_fields.get().filter(|keys| !keys.is_empty()) {
                    integer_fields_by_id.insert(event.inner.lock().event_id.clone(), keys.clone());
                }
                self.snapshot(event)
            })
            .collect();
        Reply::EventList {
            handles,
            events,
            integer_fields_by_id,
        }
    }

    fn history(
        &self,
        bus: &EventBus,
        mut event_ids: Vec<String>,
        ids_only: bool,
        include_result_metadata: Option<bool>,
    ) -> Reply {
        // History must not return the emitter's retained handle after eviction.
        let metadata = include_result_metadata
            .unwrap_or_else(|| self.include_result_metadata.load(Ordering::Relaxed));
        let mut events = Vec::new();
        let mut handles = Vec::new();
        let mut integer_fields_by_id = HashMap::new();
        event_ids.retain(|id| {
            let Some(event) = bus.event_by_id(id) else {
                return false;
            };
            if !ids_only {
                if let Some(keys) = event.integer_fields.get().filter(|keys| !keys.is_empty()) {
                    integer_fields_by_id.insert(id.clone(), keys.clone());
                }
                handles.push(event.handle());
                events.push(event.snapshot(metadata));
            }
            true
        });
        Reply::EventHistory {
            event_ids,
            handles,
            integer_fields_by_id,
            events,
        }
    }

    fn event(&self, id: &str) -> Result<Arc<BaseEvent>, String> {
        let state = self.state.lock();
        state
            .events
            .get(id)
            .map(|entry| entry.event.clone())
            .or_else(|| state.buses.values().find_map(|bus| bus.event_by_id(id)))
            .or_else(|| {
                state
                    .invocations
                    .values()
                    .find(|call| call.event.inner.lock().event_id == id)
                    .map(|call| call.event.clone())
            })
            .ok_or_else(|| "unknown event".into())
    }

    fn invoke(
        session: Weak<Self>,
        bus_id: String,
        handler_id: String,
        event: Arc<BaseEvent>,
    ) -> abxbus::event_handler::HandlerFuture {
        Box::pin(async move {
            // Subscribe under the same lock that changes Started to Error.
            // A per-handler deadline may expire long before event completion.
            let interrupted = event
                .inner
                .lock()
                .event_results
                .get_mut(&handler_id)
                .filter(|result| result.status == EventResultStatus::Started)
                .ok_or("stale invocation")?
                .listen_for_interruption();
            let (tx, rx) = oneshot::channel();
            let id = {
                let host = session.upgrade().ok_or("host disconnected")?;
                let id = host.core.next_invocation.fetch_add(1, Ordering::Relaxed);
                let mut state = host.state.lock();
                if !state.buses.contains_key(&bus_id) {
                    return Err("host disconnected".into());
                }
                state.invocations.insert(
                    id,
                    Invocation {
                        delivered: false,
                        handler_id: handler_id.clone(),
                        bus_id,
                        event: event.clone(),
                        outcome: tx,
                    },
                );
                if host.tx.try_send(Delivery::Invoke(id)).is_err() {
                    state.invocations.remove(&id);
                    return Err("session closed".into());
                }
                host.ready.notify(usize::MAX);
                id
            };
            match select(rx, interrupted).await {
                Either::Left((
                    Ok(HandlerOutcome::Completed {
                        result,
                        result_type,
                    }),
                    _,
                )) => {
                    if result_type.is_some() {
                        if let Some(record) = event.inner.lock().event_results.get_mut(&handler_id)
                        {
                            record.result_type = result_type;
                        }
                    }
                    Ok(result)
                }
                Either::Left((Ok(HandlerOutcome::Error { error }), _)) => Err(error),
                Either::Left((Err(_), _)) => Err("host disconnected".into()),
                Either::Right(_) => {
                    if let Some(host) = session.upgrade() {
                        // Undelivered calls disappear from the queue on the
                        // next receive. Only interrupt work the host claimed.
                        if host
                            .state
                            .lock()
                            .invocations
                            .remove(&id)
                            .is_some_and(|call| call.delivered)
                        {
                            // The interrupt and final error are committed under
                            // the same event guard. Publish that cause before
                            // the host wakes a cancelled callback.
                            let error = event
                                .inner
                                .lock()
                                .event_results
                                .get(&handler_id)
                                .and_then(|result| result.error.clone())
                                .unwrap_or_else(|| "stale invocation".into());
                            let _ = host.tx.try_send(Delivery::Cancel(id, error));
                            host.ready.notify(usize::MAX);
                        }
                    }
                    Err("stale invocation".into())
                }
            }
        })
    }

    async fn next(&self, timeout: Option<f64>) -> Result<Reply, String> {
        let deadline = timeout
            .filter(|seconds| *seconds != 0.0)
            .map(duration)
            .transpose()?
            .map(futures_timer::Delay::new);
        futures::pin_mut!(deadline);
        loop {
            let receive = self.rx.recv();
            futures::pin_mut!(receive);
            let delivery = match deadline.as_mut().as_pin_mut() {
                Some(limit) => match select(receive, limit).await {
                    Either::Left((id, _)) => id,
                    Either::Right(_) => return Ok(Reply::NoWork),
                },
                None if timeout == Some(0.0) => match self.rx.try_recv() {
                    Ok(delivery) => Ok(delivery),
                    Err(async_channel::TryRecvError::Empty) => return Ok(Reply::NoWork),
                    Err(async_channel::TryRecvError::Closed) => return Err("session closed".into()),
                },
                None => receive.await,
            }
            .map_err(|_| "session closed")?;
            let mut state = self.state.lock();
            if state.closed {
                return Err("session closed".into());
            }
            let id = match delivery {
                Delivery::Middleware(reply) => return Ok(*reply),
                Delivery::SlowWarning(message) => return Ok(Reply::SlowWarning { message }),
                Delivery::Cancel(invocation_id, error) => {
                    return Ok(Reply::CancelHandler {
                        invocation_id,
                        error,
                    })
                }
                Delivery::Invoke(id) => id,
            };
            let Some(invocation) = state.invocations.get_mut(&id) else {
                continue;
            };
            if !is_running(&invocation.event, &invocation.handler_id) {
                continue;
            }
            invocation.delivered = true;
            let event = invocation.event.clone();
            let handler_id = invocation.handler_id.clone();
            let bus_id = invocation.bus_id.clone();
            drop(state);
            let mut payload = event.to_invocation_json();
            {
                let data = event.inner.lock();
                let mut results = serde_json::Map::new();
                let metadata = self.include_result_metadata.load(Ordering::Relaxed);
                let mut add = |id: &String| {
                    if let Some(result) = data.event_results.get(id) {
                        if *id == handler_id || result.status == EventResultStatus::Pending {
                            let mut value = result.to_flat_json_value();
                            if metadata {
                                value["timeout"] = serde_json::json!(result.timeout);
                            }
                            results.insert(id.clone(), value);
                        }
                    }
                };
                // Waiting siblings are observable as soon as the first handler
                // runs. Send them once: doing this on every invocation makes
                // serial fanout quadratic even when each result is tiny.
                if data.event_result_order.first() == Some(&handler_id) {
                    data.event_result_order.iter().for_each(add);
                } else {
                    add(&handler_id);
                }
                payload["event_results"] = serde_json::Value::Object(results);
            }
            return Ok(Reply::InvokeHandler {
                dispatch_context: event.dispatch_context.get().cloned(),
                integer_fields: event.integer_fields.get().cloned().unwrap_or_default(),
                invocation_id: id,
                handle: event.handle(),
                event: payload,
                handler_id,
                bus_id,
            });
        }
    }

    pub fn dispatch(self: &Arc<Self>, request: Request) -> Result<Reply, String> {
        block_on(self.dispatch_async(request))
    }

    pub async fn dispatch_async(self: &Arc<Self>, request: Request) -> Result<Reply, String> {
        // Subscribe before checking state: disconnect must also wake a wait
        // whose event is owned by another live session.
        let closed = self.closed.listen();
        if self.state.lock().closed {
            return Err("session closed".into());
        }
        // Destroy resolves already-admitted searches and idle waits even
        // when another host keeps the bus alive. New requests and interrupted
        // event deliveries must still report the closed connection.
        let empty_list = matches!(request, Request::Filter { .. } | Request::NextMatch { .. });
        let find = matches!(request, Request::Find { .. });
        let idle = matches!(request, Request::WaitBusIdle { .. });
        let operation = self.apply(request);
        futures::pin_mut!(operation);
        match select(operation, closed).await {
            Either::Left((reply, _)) => reply,
            Either::Right(_) if empty_list => Ok(self.event_list(&[])),
            Either::Right(_) if find => Ok(Reply::EventSnapshot {
                pruned_results: HashMap::new(),
                event: serde_json::Value::Null,
            }),
            Either::Right(_) if idle => Ok(Reply::BusIdle { idle: true }),
            Either::Right(_) => Err("session closed".into()),
        }
    }

    async fn apply(self: &Arc<Self>, request: Request) -> Result<Reply, String> {
        match request {
            Request::RegisterBus {
                name,
                process_id,
                options,
                include_result_metadata,
                first_result_snapshot,
            } => {
                self.first_result_snapshot
                    .store(first_result_snapshot, Ordering::Relaxed);
                self.include_result_metadata
                    .store(include_result_metadata, Ordering::Relaxed);
                let mut state = self.state.lock();
                if state.closed {
                    return Err("session closed".into());
                }
                if !state.buses.is_empty() && state.process_id != process_id {
                    return Err("session process changed".into());
                }
                state.process_id = process_id;
                options.validate()?;
                let ttl = (options.event_ttl, options.event_result_ttl);
                let history = (options.max_history_size, options.max_history_drop);
                let bus = self.core.store.register_bus(name, options, process_id)?;
                let bus_id = bus.id.clone();
                let handle = bus.handle().to_owned();
                // Reject a conflicting registration before changing any of
                // the first bus's listener or deadline state.
                if let Some(existing) = state.buses.get(&bus_id) {
                    self.core.store.unregister_bus(&bus, process_id);
                    return if Arc::ptr_eq(existing, &bus) {
                        Ok(Reply::BusRegistered { bus_id, handle })
                    } else {
                        Err("bus id already registered in session".into())
                    };
                }
                state.bus_ttl.insert(bus.id.clone(), ttl);
                state.history_options.insert(bus.id.clone(), history);
                // Only hosts with a callback listener receive diagnostics.
                // The timer remains on the core's clock, alongside deadlines.
                if process_id.is_some() {
                    let tx = self.tx.clone();
                    let ready = self.ready.clone();
                    bus.set_slow_warning_listener(
                        Arc::as_ptr(self) as usize,
                        Some(Arc::new(move |message| {
                            let _ = tx.try_send(Delivery::SlowWarning(message.to_owned()));
                            ready.notify(usize::MAX);
                        })),
                    );
                }
                state.buses.insert(bus_id.clone(), bus);
                Ok(Reply::BusRegistered { bus_id, handle })
            }
            Request::UnregisterBus { bus_id } => {
                self.detach(&mut self.state.lock(), &bus_id)?;
                Ok(Reply::Ok)
            }
            Request::RegisterHandler {
                bus_id,
                event_pattern,
                handler_name,
                mut options,
            } => {
                let mut state = self.state.lock();
                let bus = state.buses.get(&bus_id).ok_or("unknown bus")?;
                // The remote host supplies its own source location; detecting
                // one here would identify session.rs as the handler.
                options.detect_handler_file_path = Some(false);
                let registered = options
                    .handler_registered_at
                    .get_or_insert_with(abxbus::base_event::now_iso);
                let id = options
                    .id
                    .get_or_insert_with(|| {
                        abxbus::id::compute_handler_id(
                            &bus_id,
                            &handler_name,
                            options.handler_file_path.as_deref(),
                            registered,
                            &event_pattern,
                        )
                    })
                    .clone();
                let mut owners = self.core.handlers.lock();
                let ids = owners.entry(bus.handle().to_owned()).or_default();
                if ids.contains(&id) {
                    return Err("handler already registered".into());
                }
                let session = Arc::downgrade(self);
                let handler_id = id.clone();
                let owner_bus = bus_id.clone();
                bus.on_raw_with_options(&event_pattern, &handler_name, options, move |event| {
                    Self::invoke(
                        session.clone(),
                        owner_bus.clone(),
                        handler_id.clone(),
                        event,
                    )
                });
                ids.insert(id.clone());
                state
                    .handlers
                    .entry(bus_id)
                    .or_default()
                    .insert(id.clone(), event_pattern);
                Ok(Reply::HandlerRegistered { handler_id: id })
            }
            Request::UpdateHandler {
                bus_id,
                handler_id,
                options,
            } => {
                let state = self.state.lock();
                let pattern = state
                    .handlers
                    .get(&bus_id)
                    .and_then(|ids| ids.get(&handler_id))
                    .ok_or("unknown handler")?;
                state.buses[&bus_id].update_handler(pattern, &handler_id, options)?;
                Ok(Reply::Ok)
            }
            Request::UpdateHistory {
                bus_id,
                max_history_size,
                max_history_drop,
            } => {
                let bus = self.bus(&bus_id)?;
                bus.update_history(max_history_size, max_history_drop);
                if let Some(options) = self.state.lock().history_options.get_mut(&bus_id) {
                    *options = (max_history_size, max_history_drop);
                }
                Ok(Reply::Ok)
            }
            Request::GetTtl { bus_id } => {
                let bus = self.bus(&bus_id)?;
                let (event_ttl, event_result_ttl) = *self
                    .state
                    .lock()
                    .bus_ttl
                    .get(&bus_id)
                    .ok_or("unknown bus")?;
                // Public fields in Go and Rust have no mutation hooks. Return
                // handles and TTLs only, never payloads or expired objects.
                let mut retained = HashMap::new();
                for id in bus.event_history_ids() {
                    let Some(event) = bus.event_by_id(&id) else {
                        continue;
                    };
                    let data = event.inner.lock();
                    if data.event_status == abxbus::types::EventStatus::Completed {
                        retained.insert(
                            event.handle(),
                            crate::protocol::EventTtl::read(&data, &bus_id),
                        );
                    }
                }
                let (max_history_size, max_history_drop) = *self
                    .state
                    .lock()
                    .history_options
                    .get(&bus_id)
                    .ok_or("unknown bus")?;
                Ok(Reply::Ttl {
                    max_history_size,
                    max_history_drop,
                    event_ttl,
                    event_result_ttl,
                    retained,
                })
            }
            Request::UpdateTtl {
                bus_id,
                event_id,
                handle,
                handler_result_ttl,
                event_ttl,
                event_result_ttl,
            } => {
                self.bus(&bus_id)?.update_ttl(
                    event_id.as_deref(),
                    handle.as_deref(),
                    handler_result_ttl,
                    event_ttl,
                    event_result_ttl,
                )?;
                if event_id.is_none() {
                    if let Some(values) = self.state.lock().bus_ttl.get_mut(&bus_id) {
                        *values = (event_ttl, event_result_ttl);
                    }
                }
                Ok(Reply::Ok)
            }
            Request::UnregisterHandler { bus_id, handler_id } => {
                let mut state = self.state.lock();
                let pattern = state
                    .handlers
                    .get_mut(&bus_id)
                    .and_then(|ids| ids.remove(&handler_id))
                    .ok_or("unknown handler")?;
                let bus = &state.buses[&bus_id];
                bus.off(&pattern, Some(&handler_id));
                self.core
                    .handlers
                    .lock()
                    .get_mut(bus.handle())
                    .expect("registered bus")
                    .remove(&handler_id);
                Ok(Reply::Ok)
            }
            Request::EmitEvent {
                dispatch_context,
                bus_id,
                event,
                integer_fields,
            } => {
                let bus = self.bus(&bus_id)?;
                let event = BaseEvent::from_host(event)?;
                if let Some(context) = dispatch_context {
                    let _ = event.dispatch_context.set(context);
                }
                if !integer_fields.is_empty() {
                    let _ = event.integer_fields.set(integer_fields);
                }
                let event_id = event.inner.lock().event_id.clone();
                self.state.lock().reserve(&event_id, &event)?;
                // A fast callback can finish before emit returns. It still
                // needs its real completion snapshot, unlike a replay.
                let skipped = event.should_skip_handler_execution();
                let event = self.core.store.emit_event(&bus, event);
                self.emitted(event_id, Some(skipped), event)
            }
            Request::EmitChild {
                dispatch_context,
                invocation_id,
                event,
                integer_fields,
            } => {
                let child = BaseEvent::from_host(event)?;
                if let Some(context) = dispatch_context {
                    let _ = child.dispatch_context.set(context);
                }
                if !integer_fields.is_empty() {
                    let _ = child.integer_fields.set(integer_fields);
                }
                let event_id = child.inner.lock().event_id.clone();
                let mut state = self.state.lock();
                let call = state
                    .invocations
                    .get(&invocation_id)
                    .ok_or("stale invocation")?;
                let bus = state.buses[&call.bus_id].clone();
                let parent = call.event.clone();
                let handler_id = call.handler_id.clone();
                state.reserve(&event_id, &child)?;
                drop(state);
                let skipped = child.should_skip_handler_execution();
                let child = self
                    .core
                    .store
                    .emit_child(&bus, child, &parent, &handler_id);
                self.emitted(event_id, Some(skipped), child)
            }
            Request::ForwardEvent {
                handle,
                event_id,
                event_timeout,
            } => {
                let event = self.event(&event_id)?;
                if let Some(timeout) = event_timeout {
                    duration(timeout)?;
                    event.inner.lock().event_timeout = Some(timeout);
                }
                self.emitted(
                    event_id,
                    None,
                    self.core.store.forward_event(&handle, event),
                )
            }
            Request::GetEvent { event_id } => Ok(Reply::EventSnapshot {
                pruned_results: HashMap::new(),
                event: self.snapshot(self.event(&event_id)?.as_ref()),
            }),
            Request::PendingEventQueue { bus_id, ids_only } => {
                let pending = self.bus(&bus_id)?.pending_events();
                // Snapshot references under the queue lock, serialize after
                // releasing it so inspection never stalls a queue jump.
                let event_ids = pending
                    .iter()
                    .map(|e| e.inner.lock().event_id.clone())
                    .collect();
                let mut handles = Vec::new();
                let mut events = Vec::new();
                let mut integer_fields_by_id = HashMap::new();
                if !ids_only {
                    for event in pending {
                        if let Some(keys) =
                            event.integer_fields.get().filter(|keys| !keys.is_empty())
                        {
                            integer_fields_by_id
                                .insert(event.inner.lock().event_id.clone(), keys.clone());
                        }
                        handles.push(event.handle());
                        events.push(self.snapshot(&event));
                    }
                }
                Ok(Reply::EventHistory {
                    event_ids,
                    handles,
                    integer_fields_by_id,
                    events,
                })
            }
            Request::AddEvent {
                bus_id,
                event,
                integer_fields,
            } => {
                // Direct history writes restore records without scheduling
                // handlers or changing the event's path.
                let stored = self.bus(&bus_id)?.add_event(event, integer_fields)?;
                let event_id = stored.inner.lock().event_id.clone();
                Ok(Reply::EventHistory {
                    event_ids: vec![event_id],
                    handles: vec![stored.handle()],
                    integer_fields_by_id: HashMap::new(),
                    events: vec![],
                })
            }
            Request::RemoveEvent { bus_id, event_id } => {
                let removed = self.bus(&bus_id)?.remove_event(Some(&event_id));
                Ok(Reply::EventHistory {
                    event_ids: removed.then_some(event_id).into_iter().collect(),
                    handles: Vec::new(),
                    integer_fields_by_id: HashMap::new(),
                    events: Vec::new(),
                })
            }
            Request::ClearHistory { bus_id } => {
                self.bus(&bus_id)?.remove_event(None);
                Ok(Reply::Ok)
            }
            Request::EventHistory {
                bus_id,
                event_id,
                ids_only,
                include_result_metadata,
            } => {
                let bus = self.bus(&bus_id)?;
                let ids = match event_id {
                    Some(id) => vec![id],
                    None if ids_only => {
                        return Ok(Reply::EventHistory {
                            event_ids: bus.event_history_ids(),
                            handles: Vec::new(),
                            integer_fields_by_id: HashMap::new(),
                            events: Vec::new(),
                        })
                    }
                    None => bus.event_history_ids(),
                };
                Ok(self.history(&bus, ids, ids_only, include_result_metadata))
            }
            Request::EventChildren { bus_id, event_id } => {
                let bus = self.bus(&bus_id)?;
                // Drop the parent guard before fetching children: concurrent
                // completion can walk the same tree in the opposite direction.
                let mut ids = Vec::new();
                if let Ok(parent) = self.event(&event_id) {
                    let data = parent.inner.lock();
                    for id in &data.event_result_order {
                        if let Some(result) = data.event_results.get(id) {
                            ids.extend(result.event_children.iter().cloned());
                        }
                    }
                }
                Ok(self.history(&bus, ids, false, None))
            }
            Request::EventResult { event_id, options } => Ok(Reply::EventResult {
                result: self
                    .event(&event_id)?
                    .event_result_with_options(options)
                    .await?,
            }),
            Request::EventResultsList { event_id, options } => Ok(Reply::EventResultsList {
                results: self
                    .event(&event_id)?
                    .event_results_list_with_options(options)
                    .await?,
            }),
            Request::ReleaseEvent { event_id } => {
                self.state
                    .lock()
                    .events
                    .remove(&event_id)
                    .ok_or("unknown event")?;
                Ok(Reply::Ok)
            }
            Request::AwaitEvent {
                ref event_id,
                ref options,
                ref waiter_id,
                ..
            }
            | Request::WaitEventCompleted {
                ref event_id,
                ref options,
                ref waiter_id,
            } => {
                let event = self.event(event_id)?;
                if let Some(timeout) = options.timeout {
                    duration(timeout)?;
                }
                // Python exposes the first value before sibling cancellation;
                // other hosts expose the control errors in the same turn.
                let first = (options.first_result
                    && self.first_result_snapshot.load(Ordering::Relaxed))
                .then(|| event.watch_first_result());
                if let Some((id, bus)) = waiter_id
                    .as_ref()
                    .and_then(|id| event.event_bus().map(|bus| (id, bus)))
                {
                    let mut state = self.state.lock();
                    if state.waiters.contains_key(id) || state.event_waiters.contains_key(id) {
                        return Err("duplicate waiter".into());
                    }
                    // Keep serial siblings queued only until the host has
                    // applied now()'s reply. Passive waits never claim a lock.
                    if state
                        .buses
                        .get(&bus.id)
                        .is_some_and(|b| Arc::ptr_eq(b, &bus))
                    {
                        let pause = (matches!(request, Request::AwaitEvent { .. })
                            && bus.locks.get_lock_for_event(&bus, &event).is_some()
                            && !event.should_skip_handler_execution())
                        .then(|| bus.locks.request_owned_runloop_pause());
                        // A peer reading history has no local completion
                        // subscription. Only order replies to the emitter
                        // and never match a new event reusing a released ID.
                        let delivery = state
                            .events
                            .get_mut(event_id)
                            .filter(|entry| {
                                options.first_result && Arc::ptr_eq(&entry.event, &event)
                            })
                            .map(|entry| {
                                entry.first.upgrade().unwrap_or_else(|| {
                                    let signal =
                                        Arc::new(FirstDelivery(event_listener::Event::new()));
                                    entry.first = Arc::downgrade(&signal);
                                    signal
                                })
                            });
                        if pause.is_some() || delivery.is_some() {
                            state.event_waiters.insert(
                                id.clone(),
                                EventWaiter {
                                    bus_id: bus.id.clone(),
                                    _pause: pause,
                                    _first: delivery,
                                },
                            );
                        }
                    }
                }
                if let Request::AwaitEvent { invocation_id, .. } = request {
                    let initiating = if let Some(id) = invocation_id {
                        let state = self.state.lock();
                        let call = state.invocations.get(&id).ok_or("stale invocation")?;
                        if !is_running(&call.event, &call.handler_id) {
                            return Err("stale invocation".into());
                        }
                        state.buses[&call.bus_id].mark_shared_child_awaited(
                            event.clone(),
                            &call.event,
                            &call.handler_id,
                        )
                    } else {
                        None
                    };
                    event.now_with_context(options.clone(), initiating).await?;
                } else {
                    event.wait_with_options(options.clone()).await?;
                }
                if !options.first_result {
                    // Only hold the final reply, never execution or history.
                    // The same host object receives both snapshots, and its
                    // executor may otherwise apply completion before the winner.
                    let pending = self
                        .state
                        .lock()
                        .events
                        .get(event_id)
                        .filter(|entry| Arc::ptr_eq(&entry.event, &event))
                        .and_then(|entry| entry.first.upgrade())
                        .map(|signal| signal.0.listen());
                    if let Some(delivered) = pending {
                        delivered.await;
                    }
                    // The emitter already consumes one full terminal reply.
                    // A jump still has to acquire its pause and run to
                    // completion; only the second serialization is redundant.
                    if matches!(
                        request,
                        Request::AwaitEvent {
                            include_event: false,
                            ..
                        }
                    ) {
                        return Ok(Reply::Ok);
                    }
                }
                Ok(Reply::EventSnapshot {
                    pruned_results: HashMap::new(),
                    event: first
                        .as_ref()
                        .and_then(|r| r.get())
                        .cloned()
                        .unwrap_or_else(|| self.snapshot(&event)),
                })
            }
            Request::WaitUntilRunloopResumed { bus_id } => {
                self.bus(&bus_id)?
                    .locks
                    .wait_until_runloop_resumed_async()
                    .await;
                Ok(Reply::Ok)
            }
            Request::GetRunloop { bus_id } => {
                let bus = self.bus(&bus_id)?;
                Ok(Reply::Runloop {
                    idle: bus.is_idle_and_queue_empty(),
                    paused: bus.locks.is_paused(),
                    running: bus.is_running(),
                })
            }
            Request::WaitBusIdle { bus_id, timeout } => {
                if let Some(timeout) = timeout {
                    duration(timeout)?;
                }
                Ok(Reply::BusIdle {
                    idle: self.bus(&bus_id)?.wait_until_idle(timeout).await,
                })
            }
            Request::Find {
                bus_id,
                event_pattern,
                past,
                past_window,
                future,
                child_of,
                where_filter,
            } => {
                let future = crate::protocol::FutureWait::timeout(future)?;
                let event = self
                    .bus(&bus_id)?
                    .find_with_options(
                        &event_pattern,
                        FindOptions {
                            past,
                            past_window,
                            future,
                            child_of: child_of.as_deref().map(|id| self.event(id)).transpose()?,
                            where_filter,
                            where_predicate: None,
                        },
                    )
                    .await;
                Ok(Reply::EventSnapshot {
                    pruned_results: HashMap::new(),
                    event: event.map_or(serde_json::Value::Null, |e| self.snapshot(&e)),
                })
            }
            Request::Filter {
                waiter_id,
                bus_id,
                event_pattern,
                past,
                past_window,
                future,
                child_of,
                where_filter,
                limit,
            } => {
                let mut future = crate::protocol::FutureWait::timeout(future)?;
                let bus = self.bus(&bus_id)?;
                let parent = child_of.as_deref().map(|id| self.event(id)).transpose()?;
                if let (Some(id), Some(timeout)) = (waiter_id, future) {
                    // Subscribe before scanning history, even at capacity zero.
                    // A rejected candidate must not reset the deadline or open
                    // a gap during the round trip to the predicate's runtime.
                    let registration = bus.register_find_waiter(
                        &event_pattern,
                        child_of,
                        where_filter.clone(),
                        None,
                        true,
                    );
                    let (tx, cancelled) = unbounded();
                    let waiter = Arc::new(Waiter {
                        registration: futures::lock::Mutex::new(registration),
                        deadline: if timeout.is_finite() {
                            std::time::Instant::now().checked_add(duration(timeout)?)
                        } else {
                            None
                        },
                        cancelled,
                    });
                    let mut state = self.state.lock();
                    if state.closed || !state.buses.contains_key(&bus_id) {
                        return Err("session closed".into());
                    }
                    if state.waiters.contains_key(&id) || state.event_waiters.contains_key(&id) {
                        return Err("duplicate waiter".into());
                    }
                    state.waiters.insert(id, (bus_id, tx, waiter));
                    future = None;
                }
                let events = bus
                    .filter_with_options(
                        &event_pattern,
                        FilterOptions {
                            past: past.unwrap_or(FilterOptions::default().past),
                            past_window,
                            future,
                            child_of: parent,
                            where_filter,
                            where_predicate: None,
                            limit,
                        },
                    )
                    .await;
                Ok(self.event_list(&events))
            }
            Request::NextMatch { waiter_id } => {
                let waiter = self
                    .state
                    .lock()
                    .waiters
                    .get(&waiter_id)
                    .ok_or("unknown waiter")?
                    .2
                    .clone();
                let mut registration = waiter.registration.lock().await;
                let next = registration.next_event();
                let cancelled = async {
                    let cancel = waiter.cancelled.recv();
                    futures::pin_mut!(cancel);
                    if let Some(deadline) = waiter.deadline {
                        let _ = select(
                            cancel,
                            futures_timer::Delay::new(
                                deadline.saturating_duration_since(std::time::Instant::now()),
                            ),
                        )
                        .await;
                    } else {
                        let _ = cancel.await;
                    }
                };
                futures::pin_mut!(next, cancelled);
                let event = match select(next, cancelled).await {
                    Either::Left((event, _)) => event,
                    Either::Right(_) => None,
                };
                Ok(self.event_list(event.as_slice()))
            }
            Request::ReleaseWaiter { waiter_id } => {
                let mut state = self.state.lock();
                state.waiters.remove(&waiter_id);
                state.event_waiters.remove(&waiter_id);
                Ok(Reply::Ok)
            }
            Request::FindWaiterCount { bus_id } => Ok(Reply::FindWaiterCount {
                count: self.bus(&bus_id)?.find_waiter_count(),
            }),
            Request::SubscribeMiddleware { bus_id } => {
                let state = self.state.lock();
                let bus = state.buses.get(&bus_id).ok_or("unknown bus")?;
                let session = Arc::downgrade(self);
                bus.set_middleware(
                    Arc::as_ptr(self) as usize,
                    Some(Arc::new(move |event, handler_id, status| {
                        let Some(host) = session.upgrade() else {
                            return Box::pin(async {});
                        };
                        let invocation_id =
                            host.core.next_invocation.fetch_add(1, Ordering::Relaxed);
                        // Send only the changed result. Serializing every sibling
                        // on every hook makes middleware fanout quadratic.
                        let payload = if let Some(id) = handler_id {
                            let mut payload = event.to_invocation_json();
                            let data = event.inner.lock();
                            let Some(result) = data.event_results.get(id) else {
                                return Box::pin(async {});
                            };
                            payload["event_results"] =
                                serde_json::json!({(id): result.to_flat_json_value()});
                            payload
                        } else {
                            host.snapshot(event)
                        };
                        let message = Reply::Middleware {
                            invocation_id,
                            bus_id: bus_id.clone(),
                            handle: event.handle(),
                            event: payload,
                            handler_id: handler_id.map(str::to_owned),
                            status,
                        };
                        let (tx, rx) = oneshot::channel();
                        let mut state = host.state.lock();
                        if state.buses.contains_key(&bus_id)
                            && host
                                .tx
                                .try_send(Delivery::Middleware(Box::new(message)))
                                .is_ok()
                        {
                            state.middleware.insert(invocation_id, (bus_id.clone(), tx));
                            host.ready.notify(usize::MAX);
                        }
                        // Disconnect drops the sender. Never keep the session
                        // alive from a pending hook on its own bus.
                        Box::pin(async move {
                            let _ = rx.await;
                        })
                    })),
                );
                Ok(Reply::Ok)
            }
            Request::MiddlewareComplete { invocation_id } => {
                let (_, tx) = self
                    .state
                    .lock()
                    .middleware
                    .remove(&invocation_id)
                    .ok_or("stale invocation")?;
                let _ = tx.send(());
                Ok(Reply::Ok)
            }
            Request::RequestRunloopPause { bus_id, token } => {
                let mut state = self.state.lock();
                let bus = state.buses.get(&bus_id).ok_or("unknown bus")?;
                let guard = bus.locks.request_owned_runloop_pause();
                state.pauses.insert(token, guard);
                Ok(Reply::Ok)
            }
            Request::ReleaseRunloopPause { token } => {
                self.state.lock().pauses.remove(&token);
                Ok(Reply::Ok)
            }
            Request::WaitInvocation { timeout } => self.next(timeout).await,
            Request::WaitInvocationReady => {
                // A wakeup cannot consume a call: a synchronous emit may
                // drain it before the host's event loop sees the notification.
                let ready = self.ready.listen();
                if self.rx.is_empty() {
                    ready.await;
                }
                Ok(Reply::Ok)
            }
            Request::EventResultUpdate {
                invocation_id,
                result,
            } => {
                let state = self.state.lock();
                let call = state
                    .invocations
                    .get(&invocation_id)
                    .filter(|call| call.delivered)
                    .ok_or("stale invocation")?;
                call.event.publish_result(&call.handler_id, result)?;
                Ok(Reply::Ok)
            }
            Request::HandlerOutcome {
                invocation_id,
                outcome,
            } => {
                let invocation = self
                    .state
                    .lock()
                    .invocations
                    .remove(&invocation_id)
                    .ok_or("stale invocation")?;
                if !is_running(&invocation.event, &invocation.handler_id) {
                    return Err("stale invocation".into());
                }
                invocation
                    .outcome
                    .send(outcome)
                    .map_err(|_| "stale invocation")?;
                Ok(Reply::Ok)
            }
            Request::CloseSession => {
                self.close();
                Ok(Reply::Ok)
            }
        }
    }
}

fn is_running(event: &BaseEvent, handler_id: &str) -> bool {
    event
        .inner
        .lock()
        .event_results
        .get(handler_id)
        .is_some_and(|r| r.invocation_active())
}
