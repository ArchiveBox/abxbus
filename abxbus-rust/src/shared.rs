use super::*;
use crate::{
    base_event::EventWaitOptions,
    protocol::{CoreToHostMessage as Reply, HandlerOutcome, HostToCoreMessage as Request},
    tachyon::TachyonTransport,
};
use std::path::Path;

thread_local! {
    static INVOCATION: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

impl EventBus {
    pub(super) fn connect(name: String, options: EventBusOptions, path: &Path) -> Arc<Self> {
        let host = Arc::new(TachyonTransport::connect(path).expect("connect to abxbusd"));
        let Reply::BusRegistered { bus_id } = host
            .request_sync(Request::RegisterBus {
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
            false,
            false,
            Some(host.clone()),
        );
        let weak = Arc::downgrade(&bus);
        thread::spawn(move || {
            // A pending receive must not keep its own transport alive. Once
            // the last bus is dropped, Writer shuts down and wakes the reader.
            drop(host);
            loop {
                let Some(bus) = weak.upgrade() else { break };
                let next = bus
                    .transport
                    .as_ref()
                    .unwrap()
                    .request_async(Request::WaitInvocation { timeout: None });
                drop(bus);
                let Ok(Reply::InvokeHandler {
                    invocation_id,
                    handler_id,
                    event,
                    ..
                }) = pollster::block_on(next)
                else {
                    break;
                };
                let Some(bus) = weak.upgrade() else { break };
                let host = bus.transport.as_ref().unwrap().clone();
                Self::handler_call_executor().spawn(move || {
                    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        bus.invoke(invocation_id, handler_id, event)
                    }))
                    .unwrap_or_else(|_| Err("handler panicked".into()));
                    let outcome = match outcome {
                        Ok(result) => HandlerOutcome::Completed { result },
                        Err(error) => HandlerOutcome::Error { error },
                    };
                    let _ = host.request_sync(Request::HandlerOutcome {
                        invocation_id,
                        outcome,
                    });
                });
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
        let request = Request::Filter {
            bus_id: self.id.clone(),
            event_pattern: pattern.into(),
            past: Some(options.past),
            past_window: options.past_window,
            future: options.future.map(crate::protocol::FutureWait::Seconds),
            child_of: options
                .child_of
                .map(|event| event.inner.lock().event_id.clone()),
            where_filter: options.where_filter,
            limit: options.limit.filter(|_| options.where_predicate.is_none()),
        };
        let Reply::EventList { events } = host.request_async(request).await.expect("filter") else {
            unreachable!()
        };
        events
            .into_iter()
            .map(|payload| {
                let event = BaseEvent::from_json_value(payload);
                event.set_runtime_eventbus_id(Some(self.id_ref.clone()));
                event
            })
            .filter(|event| Self::matches_where_predicate(event, options.where_predicate.as_ref()))
            .take(options.limit.unwrap_or(usize::MAX))
            .collect()
    }

    fn invoke(&self, id: u64, handler_id: String, payload: Value) -> Result<Value, String> {
        let event = BaseEvent::try_from_json_value(payload)?;
        event.set_runtime_eventbus_id(Some(self.id_ref.clone()));
        let (event_id, pattern, mode) = {
            let inner = event.inner.lock();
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
        let _context = HandlerContext::enter(self.id.clone(), event_id, handler_id, mode);
        // This worker polls exactly one callback until it returns. Restore
        // the token on panic as well as success before the worker is reused.
        struct Reset(Option<u64>);
        impl Drop for Reset {
            fn drop(&mut self) {
                INVOCATION.set(self.0);
            }
        }
        let _reset = Reset(INVOCATION.replace(Some(id)));
        pollster::block_on(callable(event))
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

    pub(super) fn emit(
        self: &Arc<Self>,
        bus: &EventBus,
        event: &Arc<BaseEvent>,
        child: bool,
        jump: bool,
    ) -> Result<(), String> {
        let Value::Object(payload) = event.to_json_value() else {
            return Err("invalid event".into());
        };
        let request = match (child, INVOCATION.get()) {
            (true, Some(invocation_id)) => Request::EmitChild {
                invocation_id,
                event: payload,
            },
            _ => Request::EmitEvent {
                bus_id: bus.id.clone(),
                event: payload,
            },
        };
        let Reply::EventEmitted { event_id } = self.request_sync(request)? else {
            return Err("expected event_emitted".into());
        };
        event.set_runtime_eventbus_id(Some(bus.id_ref.clone()));
        {
            let mut inner = event.inner.lock();
            inner.event_path.push(bus.label());
            inner.event_pending_bus_count += 1;
        }
        let completion = if jump {
            Request::AwaitEvent {
                event_id: event_id.clone(),
                invocation_id: INVOCATION.get(),
                options: Default::default(),
            }
        } else {
            Request::WaitEventCompleted {
                event_id: event_id.clone(),
                options: Default::default(),
            }
        };
        // Subscribe before returning. The caller can discard the event or
        // issue a first-result wait without affecting the daemon's work.
        static REPLIES: OnceLock<futures::executor::ThreadPool> = OnceLock::new();
        let pending = self.request_async(completion);
        let host = self.clone();
        let event = Arc::downgrade(event);
        REPLIES
            .get_or_init(|| futures::executor::ThreadPool::new().expect("reply pool"))
            .spawn_ok(async move {
                let reply = pending.await;
                if let (Some(event), Ok(reply)) = (event.upgrade(), reply) {
                    let _ = Self::apply(&event, reply);
                }
                let _ = host.request_async(Request::ReleaseEvent { event_id }).await;
            });
        Ok(())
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
        let request = if immediate {
            Request::AwaitEvent {
                event_id,
                invocation_id: INVOCATION.get(),
                options,
            }
        } else {
            Request::WaitEventCompleted { event_id, options }
        };
        let reply = self.request_async(request).await;
        if event.inner.lock().event_status != EventStatus::Completed {
            Self::apply(event, reply?)?;
        }
        Ok(event.clone())
    }

    fn apply(event: &Arc<BaseEvent>, reply: Reply) -> Result<(), String> {
        let Reply::EventSnapshot { event: payload } = reply else {
            return Err("expected event_snapshot".into());
        };
        let snapshot = BaseEvent::try_from_json_value(payload)?;
        let mut inner = event.inner.lock();
        if inner.event_status != EventStatus::Completed {
            *inner = Arc::try_unwrap(snapshot)
                .ok()
                .expect("unique snapshot")
                .inner
                .into_inner();
            if inner.event_status == EventStatus::Completed {
                event.completed.notify(usize::MAX);
            }
            event.result_ready.notify(usize::MAX);
        }
        Ok(())
    }
}
