use crate::protocol::{CoreToHostMessage as Reply, HandlerOutcome, HostToCoreMessage as Request};
use abxbus::{
    base_event::BaseEvent,
    event_bus::{EventBus, EventBusOptions},
    event_result::EventResultStatus,
};
use crossbeam_channel::{bounded, Receiver, Sender};
use futures::{
    channel::oneshot,
    executor::block_on,
    future::{select, Either},
};
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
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
}

#[derive(Default)]
pub struct InMemoryStore {
    buses: Mutex<HashMap<String, (EventBusOptions, Arc<EventBus>, usize)>>,
}

impl EventStore for InMemoryStore {
    fn register_bus(
        &self,
        name: String,
        options: EventBusOptions,
    ) -> Result<Arc<EventBus>, String> {
        let mut buses = self.buses.lock();
        if let Some((existing, bus, refs)) = buses.get_mut(&name) {
            if existing != &options {
                return Err("conflicting options for shared bus".into());
            }
            *refs += 1;
            return Ok(bus.clone());
        }
        if options
            .id
            .as_ref()
            .is_some_and(|id| buses.values().any(|(_, bus, _)| &bus.id == id))
        {
            return Err("bus id already registered".into());
        }
        let bus = EventBus::new_with_options(Some(name.clone()), options.clone());
        buses.insert(name, (options, bus.clone(), 1));
        Ok(bus)
    }

    fn unregister_bus(&self, bus_id: &str) {
        let mut buses = self.buses.lock();
        buses.retain(|_, (_, bus, refs)| {
            if bus.id != bus_id {
                return true;
            }
            *refs -= 1;
            if *refs == 0 {
                bus.destroy();
            }
            *refs != 0
        });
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
        let (tx, rx) = bounded(1024);
        Arc::new(Session {
            core: self.clone(),
            state: Mutex::default(),
            tx,
            rx,
        })
    }
}

struct Invocation {
    handler_id: String,
    bus_id: String,
    event: Arc<BaseEvent>,
    outcome: oneshot::Sender<HandlerOutcome>,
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

pub struct Session<S: EventStore = InMemoryStore> {
    core: Arc<Core<S>>,
    state: Mutex<State>,
    tx: Sender<u64>,
    rx: Receiver<u64>,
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
        let _ = self.tx.try_send(0);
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

    fn event(&self, id: &str) -> Result<Arc<BaseEvent>, String> {
        self.state
            .lock()
            .events
            .get(id)
            .cloned()
            .ok_or_else(|| "unknown event".into())
    }

    fn invoke(
        session: Weak<Self>,
        bus_id: String,
        handler_id: String,
        event: Arc<BaseEvent>,
    ) -> abxbus::event_handler::HandlerFuture {
        Box::pin(async move {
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
                        handler_id: handler_id.clone(),
                        bus_id,
                        event: event.clone(),
                        outcome: tx,
                    },
                );
                if host.tx.try_send(id).is_err() {
                    state.invocations.remove(&id);
                    return Err("host inbox full".into());
                }
                id
            };
            // The Rust runner can finish this event without a host response,
            // e.g. when a different handler wins in first-completion mode.
            let finished = event.completed.listen();
            if !is_running(&event, &handler_id) {
                if let Some(host) = session.upgrade() {
                    host.state.lock().invocations.remove(&id);
                }
                return Err("stale invocation".into());
            }
            match select(rx, finished).await {
                Either::Left((Ok(HandlerOutcome::Completed { result }), _)) => Ok(result),
                Either::Left((Ok(HandlerOutcome::Error { error }), _)) => Err(error),
                Either::Left((Err(_), _)) => Err("host disconnected".into()),
                Either::Right(_) => {
                    if let Some(host) = session.upgrade() {
                        host.state.lock().invocations.remove(&id);
                    }
                    Err("stale invocation".into())
                }
            }
        })
    }

    fn next(&self, timeout: Option<f64>) -> Result<Reply, String> {
        let start = std::time::Instant::now();
        let limit = timeout.map(duration).transpose()?;
        loop {
            let id = match limit {
                Some(limit) => match self.rx.recv_timeout(limit.saturating_sub(start.elapsed())) {
                    Ok(id) => id,
                    Err(_) => return Ok(Reply::NoWork),
                },
                None => self.rx.recv().map_err(|_| "session closed")?,
            };
            let state = self.state.lock();
            if state.closed {
                return Err("session closed".into());
            }
            let Some(invocation) = state.invocations.get(&id) else {
                continue;
            };
            if !is_running(&invocation.event, &invocation.handler_id) {
                continue;
            }
            // Never attach every sibling's results to each invocation: fanout
            // must not turn into N complete event serializations of N results.
            let event = invocation.event.clone();
            let handler_id = invocation.handler_id.clone();
            let bus_id = invocation.bus_id.clone();
            drop(state);
            return Ok(Reply::InvokeHandler {
                invocation_id: id,
                event: event.to_invocation_json(),
                handler_id,
                bus_id,
            });
        }
    }

    pub fn dispatch(self: &Arc<Self>, request: Request) -> Result<Reply, String> {
        if self.state.lock().closed {
            return Err("session closed".into());
        }
        match request {
            Request::RegisterBus { name, options } => {
                let mut state = self.state.lock();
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
                let id = options
                    .id
                    .get_or_insert_with(abxbus::id::uuid_v7_string)
                    .clone();
                let mut owners = self.core.handlers.lock();
                let key = (bus_id.clone(), id.clone());
                if owners.contains(&key)
                    || state.handlers.contains_key(&(bus_id.clone(), id.clone()))
                {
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
                state.events.insert(event_id.clone(), bus.emit_base(event));
                Ok(Reply::EventEmitted { event_id })
            }
            Request::ForwardEvent { bus_id, event_id } => {
                self.bus(&bus_id)?.emit_base(self.event(&event_id)?);
                Ok(Reply::EventEmitted { event_id })
            }
            Request::GetEvent { event_id } => Ok(Reply::EventSnapshot {
                event: self.event(&event_id)?.to_json_value(),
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
            }
            | Request::WaitEventCompleted {
                ref event_id,
                ref options,
            } => {
                let event = self.event(event_id)?;
                if let Some(timeout) = options.timeout {
                    duration(timeout)?;
                }
                if matches!(request, Request::AwaitEvent { .. }) {
                    block_on(event.now_with_options(options.clone()))?;
                } else {
                    block_on(event.wait_with_options(options.clone()))?;
                }
                Ok(Reply::EventSnapshot {
                    event: event.to_json_value(),
                })
            }
            Request::WaitBusIdle { bus_id, timeout } => {
                if let Some(timeout) = timeout {
                    duration(timeout)?;
                }
                Ok(Reply::BusIdle {
                    idle: block_on(self.bus(&bus_id)?.wait_until_idle(timeout)),
                })
            }
            Request::Filter {
                bus_id,
                event_pattern,
                limit,
            } => {
                let events =
                    block_on(
                        self.bus(&bus_id)?
                            .filter(&event_pattern, true, None, None, limit),
                    );
                Ok(Reply::EventList {
                    events: events.iter().map(|e| e.to_json_value()).collect(),
                })
            }
            Request::WaitInvocation { timeout } => self.next(timeout),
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
        .is_some_and(|r| r.status == EventResultStatus::Started)
}
