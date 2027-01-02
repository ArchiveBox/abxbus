use super::*;
use crate::{
    base_event::EventWaitOptions,
    protocol::{CoreToHostMessage as Reply, HandlerOutcome, HostToCoreMessage as Request},
    tachyon::TachyonTransport,
};
use futures::future::{AbortHandle, Abortable};
use std::path::Path;

// The owner of the Arc can outlive history eviction. Only a daemon-issued
// handle can direct a deletion to that exact Arc, never a reused event ID.
static HANDLES: std::sync::LazyLock<Mutex<HashMap<String, Weak<BaseEvent>>>> =
    std::sync::LazyLock::new(Default::default);

pub(crate) struct EventHandle {
    id: String,
    // Only the emitting Arc has an outstanding completion subscription.
    // A peer's history snapshot has a handle but no delivery to await.
    delivery: Option<OnceLock<Result<(), String>>>,
}

impl Drop for EventHandle {
    fn drop(&mut self) {
        HANDLES.lock().remove(&self.id);
    }
}

fn bind(handle: String, event: &Arc<BaseEvent>, subscribed: bool) {
    event.shared_handle.get_or_init(|| {
        HANDLES.lock().insert(handle.clone(), Arc::downgrade(event));
        EventHandle {
            id: handle,
            delivery: subscribed.then(OnceLock::new),
        }
    });
}

fn prune(changes: HashMap<String, PrunedResults>) {
    for (handle, removed) in changes {
        let event = HANDLES.lock().get(&handle).and_then(Weak::upgrade);
        if let Some(event) = event {
            let mut data = event.inner.lock();
            for id in removed.handler_ids {
                data.event_results.remove(&id);
            }
            for (id, children) in removed.event_children {
                if let Some(result) = data.event_results.get_mut(&id) {
                    let expired: HashSet<_> = children.into_iter().collect();
                    result
                        .event_children
                        .retain(|child| !expired.contains(child));
                }
            }
            let data = &mut *data;
            data.event_result_order
                .retain(|id| data.event_results.contains_key(id));
        }
    }
}

thread_local! {
    static INVOCATION: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

// Context snapshots belong to this process, not to the daemon's event
// history. Keep them alive only through the terminal delivery, even when
// the emitter drops its Arc immediately or registration fails.
type Context = (Weak<BaseEvent>, Option<dcontext::ContextSnapshot>);
static CONTEXTS: std::sync::LazyLock<Mutex<HashMap<String, Context>>> =
    std::sync::LazyLock::new(Default::default);

struct DispatchContext(String);

impl Drop for DispatchContext {
    fn drop(&mut self) {
        CONTEXTS.lock().remove(&self.0);
    }
}

struct Waiter<'a>(&'a TachyonTransport, String);

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        // request_async writes synchronously. Drop only the reply;
        // cancellation of this future must also remove its waiter.
        drop(self.0.request_async(Request::ReleaseWaiter {
            waiter_id: self.1.clone(),
        }));
    }
}

impl EventBus {
    pub(super) fn connect(name: String, mut options: EventBusOptions, path: &Path) -> Arc<Self> {
        let host = Arc::new(TachyonTransport::connect(path).expect("connect to abxbusd"));
        // Resolve before attaching so the path recorded by the daemon
        // uses exactly the public Rust label. Only constructors compete;
        // never hold the live-instance registry across an IPC call.
        static REGISTER: Mutex<()> = Mutex::new(());
        let registration = REGISTER.lock();
        let name = {
            let instances = ALL_INSTANCES.get_or_init(|| Mutex::new(Vec::new())).lock();
            let id = options.id.clone().unwrap_or_else(uuid_v7_string);
            let resolved = Self::resolve_unique_name(&name, &id, &instances);
            if resolved != name {
                options.id = Some(id);
            }
            resolved
        };
        let Reply::BusRegistered { bus_id, handle } = host
            .request_sync(Request::RegisterBus {
                process_id: Some(std::process::id()),
                include_result_metadata: true,
                first_result_snapshot: false,
                name: name.clone(),
                options: options.clone(),
            })
            .expect("register_bus")
        else {
            unreachable!()
        };
        let bus = Self::new_with_options_and_loop(
            Some(name),
            EventBusOptions {
                id: Some(bus_id),
                ..options
            },
            true,
            false,
            Self::global_serial_lock(),
            Some(host.clone()),
        );
        bus.runtime.handle.set(handle).expect("new bus");
        drop(registration);
        let weak = Arc::downgrade(&bus);
        // Register the receive before exposing the bus. Otherwise even a
        // synchronous first registration can race the receiver's startup.
        let mut next = host.request_async(Request::WaitInvocation { timeout: None });
        Self::handler_call_executor().spawn_ok(async move {
            // A pending receive must not keep its own transport alive. Once
            // the last bus is dropped, Writer shuts down and wakes the reader.
            drop(host);
            let calls = Arc::new(Mutex::new(HashMap::<u64, AbortHandle>::new()));
            loop {
                let delivery = next.await;
                let Some(bus) = weak.upgrade() else { break };
                let host = bus.transport.as_ref().unwrap().clone();
                next = host.request_async(Request::WaitInvocation { timeout: None });
                drop(bus);
                let (invocation_id, handler_id, event, dispatch_context) = match delivery {
                    Ok(Reply::SlowWarning { message }) => {
                        eprintln!("{message}");
                        continue;
                    }
                    Ok(Reply::CancelHandler { invocation_id, .. }) => {
                        if let Some(handle) = calls.lock().remove(&invocation_id) {
                            handle.abort();
                        }
                        continue;
                    }
                    Ok(Reply::InvokeHandler {
                        dispatch_context,
                        invocation_id,
                        handler_id,
                        event,
                        ..
                    }) => (invocation_id, handler_id, event, dispatch_context),
                    _ => break,
                };
                let Some(bus) = weak.upgrade() else { break };
                let (handle, registration) = AbortHandle::new_pair();
                calls.lock().insert(invocation_id, handle);
                let calls = calls.clone();
                Self::handler_call_executor().spawn_ok(async move {
                    let (owner, context) = dispatch_context
                        .and_then(|id| CONTEXTS.lock().get(&id).cloned())
                        .unwrap_or_default();
                    let work = std::panic::AssertUnwindSafe(bus.invoke(
                        invocation_id,
                        handler_id,
                        event,
                        owner,
                    ))
                    .catch_unwind();
                    let work =
                        dcontext::ContextFutureExt::attach(work, context.unwrap_or_default());
                    let result = Abortable::new(work, registration).await;
                    calls.lock().remove(&invocation_id);
                    let Ok(result) = result else { return };
                    let outcome = result.unwrap_or_else(|_| Err("handler panicked".into()));
                    let outcome = match outcome {
                        Ok(result) => HandlerOutcome::Completed {
                            result_type: None,
                            result,
                        },
                        Err(error) => HandlerOutcome::Error { error },
                    };
                    let _ = host
                        .request_async(Request::HandlerOutcome {
                            invocation_id,
                            outcome,
                        })
                        .await;
                });
            }
            for (_, handle) in calls.lock().drain() {
                handle.abort();
            }
        });
        bus
    }

    pub(super) async fn shared_filter(
        &self,
        pattern: &str,
        options: FilterOptions,
    ) -> Vec<Arc<BaseEvent>> {
        let host = self.transport.as_ref().unwrap();
        // Rust exposes mutable metadata on the original Arc. Select the
        // time window against that live value, not a stale serialization.
        let live = options.where_predicate.is_some() || options.past_window.is_some();
        let waiter = (live && options.future.is_some()).then(|| Waiter(host, uuid_v7_string()));
        let request = Request::Filter {
            waiter_id: waiter.as_ref().map(|w| w.1.clone()),
            bus_id: self.id.clone(),
            event_pattern: pattern.into(),
            past: Some(options.past),
            past_window: None,
            future: options.future.map(crate::protocol::FutureWait::Seconds),
            child_of: options
                .child_of
                .map(|event| event.inner.lock().event_id.clone()),
            where_filter: options.where_filter,
            limit: options.limit.filter(|_| !live),
        };
        let Reply::EventList {
            events, handles, ..
        } = host.request_async(request).await.expect("filter")
        else {
            unreachable!()
        };
        let hydrate = |(handle, payload): (String, Value)| {
            let mut refs = HANDLES.lock();
            if let Some(event) = refs.get(&handle).and_then(Weak::upgrade) {
                drop(refs);
                if event.inner.lock().event_status != EventStatus::Completed {
                    TachyonTransport::apply(
                        &event,
                        Reply::EventSnapshot {
                            event: payload,
                            pruned_results: Default::default(),
                        },
                    )
                    .expect("event snapshot");
                }
                return event;
            }
            let event = BaseEvent::from_json_value(payload);
            event.buses.lock().push(self.registration.clone());
            refs.insert(handle.clone(), Arc::downgrade(&event));
            let _ = event.shared_handle.set(EventHandle {
                id: handle,
                delivery: None,
            });
            event
        };
        let limit = options.limit.unwrap_or(usize::MAX);
        let mut matches: Vec<_> = handles
            .into_iter()
            .zip(events)
            .map(hydrate)
            .filter(|event| Self::is_within_past_window(event, options.past_window))
            .filter(|event| Self::matches_where_predicate(event, options.where_predicate.as_ref()))
            .take(limit)
            .collect();
        if let Some(waiter) = waiter {
            while matches.len() < limit {
                let Reply::EventList {
                    events, handles, ..
                } = host
                    .request_async(Request::NextMatch {
                        waiter_id: waiter.1.clone(),
                    })
                    .await
                    .expect("filter")
                else {
                    unreachable!()
                };
                let Some(event) = handles.into_iter().zip(events).next().map(hydrate) else {
                    break;
                };
                if Self::matches_where_predicate(&event, options.where_predicate.as_ref()) {
                    matches.push(event);
                    break;
                }
            }
        }
        matches
    }

    async fn invoke(
        &self,
        id: u64,
        handler_id: String,
        payload: Value,
        owner: Weak<BaseEvent>,
    ) -> Result<Value, String> {
        let event = BaseEvent::try_from_json_value(payload)?;
        event.buses.lock().push(self.registration.clone());
        let (event_id, pattern, mode) = {
            let inner = event.inner.lock();
            // The caller may already be inspecting the original Arc when
            // its handler starts. Never regress a sibling that already began.
            if let Some(owner) = owner.upgrade() {
                let mut data = owner.inner.lock();
                if data.event_status != EventStatus::Completed {
                    data.event_status = inner.event_status;
                    data.event_started_at.clone_from(&inner.event_started_at);
                    for key in &inner.event_result_order {
                        if key != &handler_id && data.event_results.contains_key(key) {
                            continue;
                        }
                        if data
                            .event_results
                            .insert(key.clone(), inner.event_results[key].clone())
                            .is_none()
                        {
                            data.event_result_order.push(key.clone());
                        }
                    }
                }
            }
            (
                inner.event_id.clone(),
                inner.event_type.clone(),
                inner.event_concurrency.unwrap_or(self.event_concurrency),
            )
        };
        let callable = {
            let handlers = self.handlers.lock();
            [pattern.as_str(), "*"]
                .into_iter()
                .find_map(|key| handlers.get(key)?.get(&handler_id)?.callable.clone())
                .ok_or("unknown handler")?
        };
        // A suspended callback may resume on another worker. Never leave its
        // invocation token visible to a sibling while it waits on the daemon.
        struct Reset(Option<u64>);
        impl Drop for Reset {
            fn drop(&mut self) {
                INVOCATION.set(self.0);
            }
        }
        let work = async { callable(event.clone()).await };
        futures::pin_mut!(work);
        futures::future::poll_fn(|cx| {
            use std::future::Future;
            let _context = HandlerContext {
                bus: self.registration.clone(),
                event: event.clone(),
                event_id: event_id.clone(),
                handler_id: handler_id.clone(),
                concurrency: mode,
                timeout: None,
            }
            .enter();
            let _reset = Reset(INVOCATION.replace(Some(id)));
            work.as_mut().poll(cx)
        })
        .await
    }
}

impl TachyonTransport {
    pub(super) fn register(&self, h: &EventHandler) -> Result<Reply, String> {
        self.request_sync(Request::RegisterHandler {
            bus_id: h.eventbus_id.clone(),
            event_pattern: h.event_pattern.clone(),
            handler_name: h.handler_name.clone(),
            options: EventHandlerOptions {
                id: Some(h.id.clone()),
                handler_file_path: h.handler_file_path.clone(),
                handler_registered_at: Some(h.handler_registered_at.clone()),
                handler_timeout: h.handler_timeout,
                handler_slow_timeout: h.handler_slow_timeout,
                handler_result_ttl: h.handler_result_ttl,
                detect_handler_file_path: Some(false),
            },
        })
    }

    pub(super) fn history(&self, bus_id: &str) -> impl Iterator<Item = (String, Value)> {
        let Reply::EventHistory {
            event_ids, events, ..
        } = self
            .request_sync(Request::EventHistory {
                bus_id: bus_id.into(),
                event_id: None,
                ids_only: false,
                // Live results carry timeout and type information for the
                // host. A history export must match BaseEvent::to_json_value.
                include_result_metadata: Some(false),
            })
            .expect("event_history")
        else {
            unreachable!()
        };
        event_ids.into_iter().zip(events)
    }

    fn retrack_ttl(&self, bus: &EventBus) -> Result<(), String> {
        let Reply::Ttl {
            event_ttl,
            event_result_ttl,
            retained,
            ..
        } = self.request_sync(Request::GetTtl {
            bus_id: bus.id.clone(),
        })?
        else {
            return Err("expected TTLs".into());
        };
        if bus.event_ttl != event_ttl || bus.event_result_ttl != event_result_ttl {
            self.request_sync(Request::UpdateTtl {
                bus_id: bus.id.clone(),
                event_id: None,
                handle: None,
                event_ttl: bus.event_ttl,
                event_result_ttl: bus.event_result_ttl,
                handler_result_ttl: HashMap::new(),
            })?;
        }
        for (handle, previous) in retained {
            // Drop the registry lock before upgrading the next handle: a
            // last Arc being dropped unregisters itself under the same lock.
            let event = HANDLES.lock().get(&handle).and_then(Weak::upgrade);
            let Some(event) = event else { continue };
            if !event
                .buses
                .lock()
                .last()
                .is_some_and(|owner| owner.ptr_eq(&bus.registration))
            {
                continue;
            }
            let data = event.inner.lock();
            if data.event_status != EventStatus::Completed {
                continue;
            }
            let current = crate::protocol::EventTtl::read(&data, &bus.id);
            if current == previous {
                continue;
            }
            let handler_result_ttl = previous
                .handler_result_ttl
                .keys()
                .chain(current.handler_result_ttl.keys())
                .filter(|id| {
                    current.handler_result_ttl.get(*id) != previous.handler_result_ttl.get(*id)
                })
                .map(|id| (id.clone(), current.handler_result_ttl.get(id).copied()))
                .collect();
            let request = Request::UpdateTtl {
                bus_id: bus.id.clone(),
                event_id: Some(data.event_id.clone()),
                handle: Some(handle),
                event_ttl: data.event_ttl,
                event_result_ttl: data.event_result_ttl,
                handler_result_ttl,
            };
            drop(data);
            self.request_sync(request)?;
        }
        Ok(())
    }

    pub(super) fn emit(
        self: &Arc<Self>,
        bus: &EventBus,
        event: &Arc<BaseEvent>,
        child: bool,
        jump: bool,
    ) -> Result<(), String> {
        // A capacity rejection is a synchronous Rust emit error even for
        // an event forwarded from a different session.
        let accepted = |reply| match reply {
            Reply::HistoryLimitReached {
                size,
                max_history_size,
            } => Err(EmitError::HistoryLimitReached {
                size,
                max_history_size,
            }
            .to_string()),
            reply => Ok(reply),
        };
        let forwarded = {
            let inner = event.inner.lock();
            (!inner.event_path.is_empty()).then(|| inner.event_id.clone())
        };
        if let Some(event_id) = forwarded {
            if let Some(source) = event.event_bus().and_then(|b| b.transport.clone()) {
                // The existing event already has an owner and a completion
                // subscriber. Forward by reference, not by re-emitting JSON.
                let Reply::EventEmitted {
                    event: settled,
                    event_path,
                    event_pending_bus_count,
                    pruned_results,
                    ..
                } = accepted(source.request_sync(Request::ForwardEvent {
                    handle: bus.handle().to_owned(),
                    event_id,
                    event_timeout: event.inner.lock().event_timeout,
                })?)?
                else {
                    return Err("expected event_emitted".into());
                };
                prune(pruned_results);
                let mut inner = event.inner.lock();
                if inner.event_status != EventStatus::Completed || settled.is_some() {
                    inner.event_path = event_path;
                    inner.event_pending_bus_count = event_pending_bus_count;
                }
                return Ok(());
            }
        }
        self.retrack_ttl(bus)?;
        let Value::Object(payload) = event.to_json_value() else {
            return Err("invalid event".into());
        };
        // Bind before sending: a reader on another worker can receive the
        // invocation before emit returns the daemon's persistent handle.
        let context = DispatchContext(uuid::Uuid::new_v4().to_string());
        CONTEXTS.lock().insert(
            context.0.clone(),
            (Arc::downgrade(event), EventBus::capture_context_snapshot()),
        );
        let dispatch_context = Some(context.0.clone());
        let request = match (child, INVOCATION.get()) {
            (true, Some(invocation_id)) => Request::EmitChild {
                dispatch_context,
                integer_fields: vec![],
                invocation_id,
                event: payload,
            },
            _ => Request::EmitEvent {
                dispatch_context,
                integer_fields: vec![],
                bus_id: bus.id.clone(),
                event: payload,
            },
        };
        let Reply::EventEmitted {
            event: settled,
            event_path,
            event_pending_bus_count,
            event_id,
            handle,
            pruned_results,
            event_parent_id,
            event_emitted_by_handler_id,
            ..
        } = accepted(self.request_sync(request)?)?
        else {
            return Err("expected event_emitted".into());
        };
        prune(pruned_results);
        bind(handle, event, settled.is_none());
        event.buses.lock().push(bus.registration.clone());
        {
            let mut inner = event.inner.lock();
            inner.event_parent_id = event_parent_id;
            inner.event_emitted_by_handler_id = event_emitted_by_handler_id;
            inner.event_path = event_path;
            inner.event_pending_bus_count = event_pending_bus_count;
            if let Some(data) = settled {
                inner.event_status = data.event_status;
                inner.event_started_at = data.event_started_at;
                inner.event_completed_at = data.event_completed_at;
                let completed = inner.event_status == EventStatus::Completed;
                drop(inner);
                if completed {
                    event.notify_completed();
                }
                self.request_sync(Request::ReleaseEvent { event_id })?;
                return Ok(());
            }
        }
        let completion = if jump {
            Request::AwaitEvent {
                include_event: true,
                waiter_id: None,
                event_id: event_id.clone(),
                invocation_id: INVOCATION.get(),
                options: Default::default(),
            }
        } else {
            Request::WaitEventCompleted {
                waiter_id: None,
                event_id: event_id.clone(),
                options: Default::default(),
            }
        };
        // Subscribe before returning. The caller can discard the event or
        // issue a first-result wait without affecting the daemon's work.
        // The daemon can become idle before the executor has applied the
        // final reply to the caller's Arc. Count only outstanding deliveries.
        let runtime = bus.runtime.clone();
        runtime.deliveries.fetch_add(1, Ordering::Relaxed);
        let pending = self.request_async(completion);
        let host = self.clone();
        let event = Arc::downgrade(event);
        EventBus::handler_call_executor().spawn_ok(async move {
            let reply = pending.await;
            drop(context);
            if let Some(event) = event.upgrade() {
                let result = reply.and_then(|reply| Self::apply(&event, reply));
                if let Some(delivery) = event.shared_handle.get().and_then(|h| h.delivery.as_ref())
                {
                    let _ = delivery.set(result);
                    event.notify_completed();
                }
            }
            if runtime.deliveries.fetch_sub(1, Ordering::AcqRel) == 1 {
                runtime.idle_notify.notify(usize::MAX);
            }
            let _ = host.request_async(Request::ReleaseEvent { event_id }).await;
        });
        Ok(())
    }

    pub(crate) fn refresh(&self, event: &Arc<BaseEvent>) -> Result<(), String> {
        let event_id = event.inner.lock().event_id.clone();
        let reply = self.request_sync(Request::GetEvent { event_id })?;
        Self::apply(event, reply)
    }

    pub(crate) async fn wait(
        &self,
        event: &Arc<BaseEvent>,
        immediate: bool,
        options: EventWaitOptions,
    ) -> Result<Arc<BaseEvent>, String> {
        let event_id = {
            let inner = event.inner.lock();
            if inner.event_status == EventStatus::Completed {
                return Ok(event.clone());
            }
            inner.event_id.clone()
        };
        let delivery = event
            .shared_handle
            .get()
            .and_then(|h| h.delivery.as_ref())
            .filter(|d| {
                !matches!(d.get(), Some(Ok(())))
                    && !options.first_result
                    && (immediate || options.timeout.is_none())
            });
        let waiter = (immediate || options.first_result).then(|| Waiter(self, uuid_v7_string()));
        let waiter_id = waiter.as_ref().map(|w| w.1.clone());
        let request = if immediate {
            // A typed child exposes its blocking flag even while the caller
            // is suspended. Only the invocation that emitted it may set it.
            CURRENT_HANDLER.with_borrow(|current| {
                let Some(ctx) = current else { return };
                let mut data = event.inner.lock();
                if data.event_parent_id.as_ref() == Some(&ctx.event_id)
                    && data.event_emitted_by_handler_id.as_ref() == Some(&ctx.handler_id)
                {
                    data.event_blocks_parent_completion = true;
                }
            });
            Request::AwaitEvent {
                include_event: delivery.is_none(),
                waiter_id,
                event_id,
                invocation_id: INVOCATION.get(),
                options,
            }
        } else {
            Request::WaitEventCompleted {
                event_id,
                options,
                waiter_id,
            }
        };
        if immediate || delivery.is_none() {
            let reply = self.request_async(request).await;
            if event.inner.lock().event_status != EventStatus::Completed {
                match reply? {
                    Reply::Ok if delivery.is_some() => (),
                    snapshot => Self::apply(event, snapshot)?,
                }
            }
        }
        if let Some(delivery) = delivery {
            // Subscribe before checking the terminal delivery. A disconnect
            // must wake all local waiters just as a successful snapshot does.
            loop {
                let notified = event.completed.listen();
                if event.inner.lock().event_status == EventStatus::Completed {
                    break;
                }
                if let Some(result) = delivery.get() {
                    result.clone()?;
                    break;
                }
                notified.await;
            }
        }
        Ok(event.clone())
    }

    fn apply(event: &Arc<BaseEvent>, reply: Reply) -> Result<(), String> {
        let Reply::EventSnapshot { event: payload, .. } = reply else {
            return Err("expected event_snapshot".into());
        };
        let snapshot = BaseEvent::try_from_json_value(payload)?;
        let mut inner = event.inner.lock();
        if inner.event_status != EventStatus::Completed {
            let data = Arc::try_unwrap(snapshot)
                .ok()
                .expect("unique snapshot")
                .inner
                .into_inner();
            // A typed caller can edit the payload or its options between
            // reads. Only lifecycle fields belong to the remote execution.
            inner.event_status = data.event_status;
            inner.event_started_at = data.event_started_at;
            inner.event_completed_at = data.event_completed_at;
            inner.event_path = data.event_path;
            inner.event_pending_bus_count = data.event_pending_bus_count;
            inner.event_blocks_parent_completion = data.event_blocks_parent_completion;
            inner.event_results = data.event_results;
            // JSON null represents an absent value on a failed invocation.
            // A successful handler returning JSON null still has a result.
            for result in inner.event_results.values_mut() {
                // Untyped handler errors already contain the exact string
                // supplied by Rust. The generic wire tag isn't part of it.
                if let Some(message) = result
                    .error
                    .as_ref()
                    .and_then(|s| s.strip_prefix("Error: "))
                {
                    result.error = Some(message.to_owned());
                }
                if result.status == EventResultStatus::Error && result.result == Some(Value::Null) {
                    result.result = None;
                }
            }
            inner.event_result_order = data.event_result_order;
            if inner.event_status == EventStatus::Completed {
                event.completed.notify(usize::MAX);
            }
            event.result_ready.notify(usize::MAX);
        }
        Ok(())
    }
}
