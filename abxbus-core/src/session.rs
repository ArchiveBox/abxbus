use crate::protocol::{CoreToHostMessage as Reply, HandlerOutcome, HostToCoreMessage as Request};
use abxbus::{
    base_event::BaseEvent,
    event_bus::{EventBus, EventBusOptions, FilterOptions, FindOptions},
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
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Weak,
    },
    time::Duration,
};

// A live bus, including its history and execution claims, has exactly one
// owner. Transport connections only attach to it; they never import replicas.
pub trait EventStore: Send + Sync {
    fn register_bus(&self, name: String, options: EventBusOptions)
        -> Result<Arc<EventBus>, String>;
    fn unregister_bus(&self, bus_id: &str);
    fn forward_event(&self, bus_id: &str, event: Arc<BaseEvent>) -> Result<Arc<BaseEvent>, String>;
    fn emit_event(&self, bus: &EventBus, event: Arc<BaseEvent>) -> Result<Arc<BaseEvent>, String>;
    fn emit_child(
        &self,
        bus: &EventBus,
        event: Arc<BaseEvent>,
        parent: &Arc<BaseEvent>,
        handler_id: &str,
    ) -> Result<Arc<BaseEvent>, String>;
}

struct RegisteredBus {
    options: EventBusOptions,
    bus: Arc<EventBus>,
    refs: usize,
}

#[derive(Default)]
pub struct InMemoryStore {
    buses: Mutex<HashMap<String, RegisteredBus>>,
}

impl EventStore for InMemoryStore {
    fn register_bus(
        &self,
        name: String,
        options: EventBusOptions,
    ) -> Result<Arc<EventBus>, String> {
        let mut buses = self.buses.lock();
        if let Some(existing) = buses.get_mut(&name) {
            if existing.options != options {
                return Err("conflicting options for shared bus".into());
            }
            existing.refs += 1;
            return Ok(existing.bus.clone());
        }
        if options
            .id
            .as_ref()
            .is_some_and(|id| buses.values().any(|entry| &entry.bus.id == id))
        {
            return Err("bus id already registered".into());
        }
        let bus = EventBus::new_embedded(Some(name.clone()), options.clone());
        buses.insert(
            name,
            RegisteredBus {
                options,
                bus: bus.clone(),
                refs: 1,
            },
        );
        Ok(bus)
    }

    fn unregister_bus(&self, bus_id: &str) {
        let mut buses = self.buses.lock();
        buses.retain(|_, entry| {
            if entry.bus.id != bus_id {
                return true;
            }
            entry.refs -= 1;
            if entry.refs == 0 {
                entry.bus.destroy();
            }
            entry.refs != 0
        });
    }

    fn emit_event(&self, bus: &EventBus, event: Arc<BaseEvent>) -> Result<Arc<BaseEvent>, String> {
        bus.emit_shared(event)
    }

    fn forward_event(&self, bus_id: &str, event: Arc<BaseEvent>) -> Result<Arc<BaseEvent>, String> {
        // The source and destination may have separate transports. Resolve
        // only the destination here: a source must already own the event.
        let target = self
            .buses
            .lock()
            .values()
            .find(|entry| entry.bus.id == bus_id)
            .map(|entry| entry.bus.clone())
            .ok_or("unknown bus")?;
        self.emit_event(&target, event)
    }

    fn emit_child(
        &self,
        bus: &EventBus,
        event: Arc<BaseEvent>,
        parent: &Arc<BaseEvent>,
        handler_id: &str,
    ) -> Result<Arc<BaseEvent>, String> {
        bus.emit_shared_child(event, parent, handler_id)
    }
}

pub struct Core<S = InMemoryStore> {
    store: S,
    next_invocation: AtomicU64,
    // Protect ownership independently of the native registry: a duplicate
    // explicit handler id must never replace a different host's callback.
    handlers: Mutex<std::collections::HashSet<(String, String)>>,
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
            include_result_types: AtomicBool::new(false),
            first_result_snapshot: AtomicBool::new(false),
            core: self.clone(),
            state: Mutex::default(),
            tx,
            rx,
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
    Invoke(u64),
    Cancel(u64, String),
}

#[derive(Default)]
struct State {
    buses: HashMap<String, Arc<EventBus>>,
    handlers: HashMap<(String, String), String>,
    // A caller can retain a BaseEvent after eviction (including max_history_size=0).
    // Keep its actual Arc until ReleaseEvent, never a second copy of the results.
    events: HashMap<String, Arc<BaseEvent>>,
    invocations: HashMap<u64, Invocation>,
    closed: bool,
}

impl State {
    fn emitted(&mut self, event_id: String, event: Arc<BaseEvent>) -> Reply {
        // Return lineage with the handle so the host sees the authoritative
        // parent immediately, even if the new event is still queued.
        let data = event.inner.lock();
        let reply = Reply::EventEmitted {
            event_id: event_id.clone(),
            handle: event.handle(),
            event_parent_id: data.event_parent_id.clone(),
            event_emitted_by_handler_id: data.event_emitted_by_handler_id.clone(),
        };
        drop(data);
        self.events.insert(event_id, event);
        reply
    }
}

pub struct Session<S: EventStore = InMemoryStore> {
    include_result_types: AtomicBool,
    first_result_snapshot: AtomicBool,
    core: Arc<Core<S>>,
    state: Mutex<State>,
    tx: Sender<Delivery>,
    rx: Receiver<Delivery>,
    closed: event_listener::Event,
}

fn duration(seconds: f64) -> Result<Duration, String> {
    Duration::try_from_secs_f64(seconds).map_err(|_| "invalid timeout".into())
}

impl<S: EventStore> Session<S> {
    fn detach(&self, state: &mut State, bus_id: &str) -> Result<(), String> {
        let bus = state.buses.remove(bus_id).ok_or("unknown bus")?;
        let mut owners = self.core.handlers.lock();
        state.handlers.retain(|(id, handler_id), pattern| {
            if id != bus_id {
                return true;
            }
            bus.off(pattern, Some(handler_id));
            owners.remove(&(id.clone(), handler_id.clone()));
            false
        });
        drop(owners);
        state
            .invocations
            .retain(|_, invocation| invocation.bus_id != bus_id);
        self.core.store.unregister_bus(bus_id);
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
        event.snapshot(self.include_result_types.load(Ordering::Relaxed))
    }

    fn history(&self, bus: &EventBus, mut event_ids: Vec<String>, ids_only: bool) -> Reply {
        // History must not return the emitter's retained handle after eviction.
        let mut events = Vec::new();
        let mut handles = Vec::new();
        event_ids.retain(|id| {
            let Some(event) = bus.event_by_id(id) else {
                return false;
            };
            if !ids_only {
                handles.push(event.handle());
                events.push(self.snapshot(&event));
            }
            true
        });
        Reply::EventHistory {
            event_ids,
            handles,
            events,
        }
    }

    fn event(&self, id: &str) -> Result<Arc<BaseEvent>, String> {
        let state = self.state.lock();
        state
            .events
            .get(id)
            .cloned()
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
                        }
                    }
                    Err("stale invocation".into())
                }
            }
        })
    }

    async fn next(&self, timeout: Option<f64>) -> Result<Reply, String> {
        let deadline = timeout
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
                None => receive.await,
            }
            .map_err(|_| "session closed")?;
            let mut state = self.state.lock();
            if state.closed {
                return Err("session closed".into());
            }
            let id = match delivery {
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
            // Never attach every sibling's results to each invocation: fanout
            // must not turn into N complete event serializations of N results.
            invocation.delivered = true;
            let event = invocation.event.clone();
            let handler_id = invocation.handler_id.clone();
            let bus_id = invocation.bus_id.clone();
            drop(state);
            // Send only this invocation's live result. Serializing every
            // sibling per call would make a 50k handler event quadratic.
            let mut payload = event.to_invocation_json();
            if let Some(result) = event.inner.lock().event_results.get(&handler_id) {
                payload["event_results"] =
                    serde_json::json!({(handler_id.clone()): result.to_flat_json_value()});
            }
            return Ok(Reply::InvokeHandler {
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
        let operation = self.apply(request);
        futures::pin_mut!(operation);
        match select(operation, closed).await {
            Either::Left((reply, _)) => reply,
            Either::Right(_) => Err("session closed".into()),
        }
    }

    async fn apply(self: &Arc<Self>, request: Request) -> Result<Reply, String> {
        match request {
            Request::RegisterBus {
                name,
                options,
                include_result_types,
                first_result_snapshot,
            } => {
                self.first_result_snapshot
                    .store(first_result_snapshot, Ordering::Relaxed);
                self.include_result_types
                    .store(include_result_types, Ordering::Relaxed);
                let mut state = self.state.lock();
                if state.closed {
                    return Err("session closed".into());
                }
                let bus = self.core.store.register_bus(name, options)?;
                let bus_id = bus.id.clone();
                if state.buses.insert(bus_id.clone(), bus).is_some() {
                    self.core.store.unregister_bus(&bus_id);
                }
                Ok(Reply::BusRegistered { bus_id })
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
                let key = (bus_id.clone(), id.clone());
                if owners.contains(&key) {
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
                owners.insert(key);
                state.handlers.insert((bus_id, id.clone()), event_pattern);
                Ok(Reply::HandlerRegistered { handler_id: id })
            }
            Request::UnregisterHandler { bus_id, handler_id } => {
                let mut state = self.state.lock();
                let pattern = state
                    .handlers
                    .remove(&(bus_id.clone(), handler_id.clone()))
                    .ok_or("unknown handler")?;
                state.buses[&bus_id].off(&pattern, Some(&handler_id));
                self.core.handlers.lock().remove(&(bus_id, handler_id));
                Ok(Reply::Ok)
            }
            Request::EmitEvent { bus_id, event } => {
                let bus = self.bus(&bus_id)?;
                let event = BaseEvent::try_new("", event)?;
                let event_id = event.inner.lock().event_id.clone();
                let mut state = self.state.lock();
                if state.events.contains_key(&event_id) {
                    return Err("duplicate event id".into());
                }
                let event = self.core.store.emit_event(&bus, event)?;
                Ok(state.emitted(event_id, event))
            }
            Request::EmitChild {
                invocation_id,
                event,
            } => {
                let child = BaseEvent::try_new("", event)?;
                let event_id = child.inner.lock().event_id.clone();
                let mut state = self.state.lock();
                let call = state
                    .invocations
                    .get(&invocation_id)
                    .ok_or("stale invocation")?;
                if state.events.contains_key(&event_id) {
                    return Err("duplicate event id".into());
                }
                let child = self.core.store.emit_child(
                    &state.buses[&call.bus_id],
                    child,
                    &call.event,
                    &call.handler_id,
                )?;
                Ok(state.emitted(event_id, child))
            }
            Request::ForwardEvent { bus_id, event_id } => {
                let event = self
                    .core
                    .store
                    .forward_event(&bus_id, self.event(&event_id)?)?;
                Ok(Reply::EventSnapshot {
                    event: event.to_invocation_json(),
                })
            }
            Request::GetEvent { event_id } => Ok(Reply::EventSnapshot {
                event: self.snapshot(self.event(&event_id)?.as_ref()),
            }),
            Request::EventHistory {
                bus_id,
                event_id,
                ids_only,
            } => {
                let bus = self.bus(&bus_id)?;
                let ids = match event_id {
                    Some(id) => vec![id],
                    None if ids_only => {
                        return Ok(Reply::EventHistory {
                            event_ids: bus.event_history_ids(),
                            handles: Vec::new(),
                            events: Vec::new(),
                        })
                    }
                    None => bus.event_history_ids(),
                };
                Ok(self.history(&bus, ids, ids_only))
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
                Ok(self.history(&bus, ids, false))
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
                ..
            }
            | Request::WaitEventCompleted {
                ref event_id,
                ref options,
            } => {
                let event = self.event(event_id)?;
                if let Some(timeout) = options.timeout {
                    duration(timeout)?;
                }
                let first = (options.first_result
                    && self.first_result_snapshot.load(Ordering::Relaxed))
                .then(|| event.watch_first_result());
                if let Request::AwaitEvent { invocation_id, .. } = request {
                    if let Some(id) = invocation_id {
                        let state = self.state.lock();
                        let call = state.invocations.get(&id).ok_or("stale invocation")?;
                        if !is_running(&call.event, &call.handler_id) {
                            return Err("stale invocation".into());
                        }
                        state.buses[&call.bus_id].mark_shared_child_awaited(
                            event.clone(),
                            &call.event,
                            &call.handler_id,
                        );
                    }
                    event.now_with_options(options.clone()).await?;
                } else {
                    event.wait_with_options(options.clone()).await?;
                }
                Ok(Reply::EventSnapshot {
                    event: first
                        .as_ref()
                        .and_then(|r| r.get())
                        .cloned()
                        .unwrap_or_else(|| self.snapshot(&event)),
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
                    event: event.map_or(serde_json::Value::Null, |e| self.snapshot(&e)),
                })
            }
            Request::Filter {
                bus_id,
                event_pattern,
                past,
                past_window,
                future,
                child_of,
                where_filter,
                limit,
            } => {
                let future = crate::protocol::FutureWait::timeout(future)?;
                let events = self
                    .bus(&bus_id)?
                    .filter_with_options(
                        &event_pattern,
                        FilterOptions {
                            past: past.unwrap_or(FilterOptions::default().past),
                            past_window,
                            future,
                            child_of: child_of.as_deref().map(|id| self.event(id)).transpose()?,
                            where_filter,
                            where_predicate: None,
                            limit,
                        },
                    )
                    .await;
                Ok(Reply::EventList {
                    events: events.iter().map(|e| self.snapshot(e)).collect(),
                })
            }
            Request::WaitInvocation { timeout } => self.next(timeout).await,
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
