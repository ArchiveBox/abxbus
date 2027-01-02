use abxbus_core::{
    abxbus::{
        base_event::EventWaitOptions, event_bus::EventBusOptions, EventHandlerConcurrencyMode,
    },
    protocol::{CoreToHostMessage as Reply, HandlerOutcome, HostToCoreMessage as Request},
    Core, InMemoryStore, Session,
};
use serde_json::{json, Value};
use std::sync::Arc;

#[test]
fn history_releases_parents_only_after_the_last_child() {
    use abxbus_core::abxbus::dispatch::history_removals;
    // 0 has two children; 3 is an unrelated leaf. 4 and 5 form a cycle.
    let parents = [None, Some(0), Some(0), None, Some(5), Some(4)];
    let trim = |blocked: Option<usize>| history_removals(&parents, 1, |i| Some(i) != blocked);
    assert_eq!(trim(None), [1, 2, 3, 0]);
    assert_eq!(trim(Some(2)), [1, 3]);
    assert_eq!(trim(Some(0)), [1, 2, 3]);
    assert_eq!(history_removals(&parents, 5, |_| true), [1]);
    assert_eq!(history_removals(&parents, 0, |i| i != 2), [0, 1, 3, 4, 5]);
}

#[test]
fn canonical_utc_requires_a_valid_calendar_date() {
    use abxbus_core::abxbus::dispatch::canonical_utc;
    for date in ["1991-01-01", "2000-02-29", "2024-02-29", "2499-12-31"] {
        assert!(canonical_utc(
            format!("{date}T23:59:59.999999999Z").as_bytes()
        ));
    }
    for date in [
        "1990-12-31",
        "2500-01-01",
        "2100-02-29",
        "2025-02-29",
        "2024-04-31",
        "2024-00-00",
    ] {
        assert!(!canonical_utc(
            format!("{date}T00:00:00.000000000Z").as_bytes()
        ));
    }
    for time in [
        "24:00:00.000000000Z",
        "00:60:00.123456789Z",
        "00:00:00.00000000Z",
        "01:02:03.12345678XZ",
        "12:00:00.123456789+01:00",
    ] {
        assert!(!canonical_utc(format!("2024-12-31T{time}").as_bytes()));
    }
}

fn attach(core: &Arc<Core>, name: &str) -> (Arc<Session>, String) {
    let host = core.connect();
    let Reply::BusRegistered { bus_id, .. } = host
        .dispatch(Request::RegisterBus {
            process_id: None,
            include_result_metadata: false,
            first_result_snapshot: false,
            name: name.into(),
            options: EventBusOptions {
                max_history_size: Some(0),
                event_handler_concurrency: EventHandlerConcurrencyMode::Parallel,
                ..Default::default()
            },
        })
        .unwrap()
    else {
        panic!("missing bus")
    };
    (host, bus_id)
}

#[test]
fn concurrent_emitters_share_one_remaining_history_slot() {
    let core = Arc::new(Core::new(InMemoryStore::default()));
    let (host, bus_id) = attach(&core, "CapacityAccounting");
    host.dispatch(Request::UpdateHistory {
        bus_id: bus_id.clone(),
        max_history_size: Some(1),
        max_history_drop: false,
    })
    .unwrap();

    // Race independent calls at the same capacity boundary. Which caller
    // wins is immaterial; every other caller must observe a full history.
    let start = std::sync::Barrier::new(8);
    let accepted = std::thread::scope(|scope| {
        let calls: Vec<_> = (0..8)
            .map(|i| {
                let start = &start;
                let host = &host;
                let bus_id = bus_id.clone();
                scope.spawn(move || {
                    let request = Request::EmitEvent {
                        dispatch_context: None,
                        integer_fields: vec![],
                        bus_id,
                        event: json!({"event_type":"CapacityEvent","seq":i})
                            .as_object()
                            .unwrap()
                            .clone(),
                    };
                    start.wait();
                    match host.dispatch(request).unwrap() {
                        Reply::EventEmitted { event_id, .. } => Some(event_id),
                        Reply::HistoryLimitReached {
                            size: 1,
                            max_history_size: 1,
                        } => None,
                        other => panic!("unexpected emit reply: {other:?}"),
                    }
                })
            })
            .collect();
        calls
            .into_iter()
            .filter_map(|call| call.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(accepted.len(), 1);
    let Reply::EventHistory { event_ids, .. } = host
        .dispatch(Request::EventHistory {
            bus_id,
            event_id: None,
            ids_only: true,
            include_result_metadata: None,
        })
        .unwrap()
    else {
        panic!("missing history")
    };
    assert_eq!(event_ids, accepted);
}

fn register(host: &Arc<Session>, bus_id: &str, name: &str) -> String {
    let Reply::HandlerRegistered { handler_id } = host
        .dispatch(Request::RegisterHandler {
            bus_id: bus_id.into(),
            handler_name: name.into(),
            event_pattern: "PyTsIntResultEvent".into(),
            options: Default::default(),
        })
        .unwrap()
    else {
        panic!("missing handler")
    };
    handler_id
}

fn emit(host: &Arc<Session>, bus_id: &str) -> String {
    let Reply::EventEmitted { event_id, .. } = host
        .dispatch(Request::EmitEvent {
            dispatch_context: None,
            integer_fields: vec![],
            bus_id: bus_id.into(),
            event: json!({"event_type":"PyTsIntResultEvent","event_result_type":{"type":"integer"},
                      "value":7,"label":"parent"})
            .as_object()
            .unwrap()
            .clone(),
        })
        .unwrap()
    else {
        panic!("missing event")
    };
    event_id
}

fn receive(host: &Arc<Session>, handler: &str) -> u64 {
    let Reply::InvokeHandler {
        invocation_id,
        handler_id,
        event,
        ..
    } = host
        .dispatch(Request::WaitInvocation { timeout: Some(5.) })
        .unwrap()
    else {
        panic!("no invocation")
    };
    assert_eq!(event["value"], 7);
    assert_eq!(handler_id, handler);
    invocation_id
}

fn outcome(invocation_id: u64, result: i32) -> Request {
    Request::HandlerOutcome {
        invocation_id,
        outcome: HandlerOutcome::Completed {
            result_type: None,
            result: result.into(),
        },
    }
}

fn wait(host: &Arc<Session>, id: &str, first_result: bool) -> Value {
    let Reply::EventSnapshot { event, .. } = host
        .dispatch(Request::WaitEventCompleted {
            waiter_id: None,
            event_id: id.into(),
            options: EventWaitOptions {
                first_result,
                timeout: Some(5.),
            },
        })
        .unwrap()
    else {
        panic!("no snapshot")
    };
    event
}

#[test]
fn separate_cores_with_same_bus_name() {
    let (first, a) = attach(&Arc::new(Core::new(InMemoryStore::default())), "Isolated");
    let (second, b) = attach(&Arc::new(Core::new(InMemoryStore::default())), "Isolated");
    assert_ne!(a, b);
    let event = emit(&second, &b);
    assert!(first
        .dispatch(Request::GetEvent {
            event_id: event.clone()
        })
        .is_err());
    assert_eq!(wait(&second, &event, false)["event_id"], event);
}

#[test]
fn global_serial_is_scoped_to_the_core() {
    let core = Arc::new(Core::new(InMemoryStore::default()));
    let (a, a_id) = attach(&core, "SerialA");
    let (b, b_id) = attach(&core, "SerialB");
    let (other, other_id) = attach(&Arc::new(Core::new(InMemoryStore::default())), "SerialA");
    let a_handler = register(&a, &a_id, "a");
    let b_handler = register(&b, &b_id, "b");
    let other_handler = register(&other, &other_id, "other");
    let emit_serial = |host: &Arc<Session>, bus_id: String| {
        let Reply::EventEmitted {
            invocation_ready,
            event_id,
            ..
        } = host
            .dispatch(Request::EmitEvent {
                dispatch_context: None,
                integer_fields: vec![],
                bus_id,
                event: json!({"event_type":"PyTsIntResultEvent", "value":7, "label":"parent",
                "event_concurrency":"global-serial"})
                .as_object()
                .unwrap()
                .clone(),
            })
            .unwrap()
        else {
            panic!("missing emit")
        };
        (event_id, invocation_ready)
    };
    // Rust polls immediately runnable work before acknowledging emit. A's
    // handler is still active, so only B in the same store must be queued.
    let (first, ready) = emit_serial(&a, a_id);
    assert!(ready);
    let running = receive(&a, &a_handler);
    let (second, ready) = emit_serial(&b, b_id);
    assert!(!ready);
    let (independent, ready) = emit_serial(&other, other_id);
    assert!(ready);
    other
        .dispatch(outcome(receive(&other, &other_handler), 8))
        .unwrap();
    assert_eq!(
        wait(&other, &independent, false)["event_status"],
        "completed"
    );
    a.dispatch(outcome(running, 9)).unwrap();
    b.dispatch(outcome(receive(&b, &b_handler), 10)).unwrap();
    assert_eq!(wait(&a, &first, false)["event_status"], "completed");
    assert_eq!(wait(&b, &second, false)["event_status"], "completed");
}

#[test]
fn now_does_not_wait_for_an_unrelated_bus_with_the_same_ids() {
    let core = Arc::new(Core::new(InMemoryStore::default()));
    let id = abxbus_core::abxbus::id::uuid_v7_string();
    let event_id = abxbus_core::abxbus::id::uuid_v7_string();
    let create = || {
        let session = core.connect();
        session
            .dispatch(Request::RegisterBus {
                name: "HistoryOrderBus".into(),
                process_id: Some(std::process::id()),
                options: EventBusOptions {
                    id: Some(id.clone()),
                    ..Default::default()
                },
                include_result_metadata: false,
                first_result_snapshot: false,
            })
            .unwrap();
        session
    };
    let first = create();
    let second = create();
    let handler = register(&first, &id, "blocked");
    let submit = || Request::EmitEvent {
        dispatch_context: None,
        integer_fields: vec![],
        bus_id: id.clone(),
        event: json!({"event_id":event_id,"event_type":"PyTsIntResultEvent","value":7})
            .as_object()
            .unwrap()
            .clone(),
    };
    first.dispatch(submit()).unwrap();
    let invocation = receive(&first, &handler);
    second.dispatch(submit()).unwrap();
    // Both the serialized path and event ID match, but only the first
    // registration has a running callback. Don't release it until now returns.
    let result = second.dispatch(Request::AwaitEvent {
        include_event: true,
        event_id: event_id.clone(),
        invocation_id: None,
        waiter_id: None,
        options: EventWaitOptions {
            first_result: false,
            timeout: Some(1.),
        },
    });
    first.dispatch(outcome(invocation, 7)).unwrap();
    let Reply::EventSnapshot { event, .. } = result.unwrap() else {
        panic!("missing event")
    };
    assert_eq!(event["event_status"], "completed");
    assert_eq!(event["event_id"], event_id);
    assert!(!event.as_object().unwrap().contains_key("event_results"));
    let completed = wait(&first, &event_id, false);
    assert_eq!(completed["event_results"][&handler]["result"], 7);
}

#[test]
fn handler_lookups_use_the_current_registration_for_identical_ids() {
    use abxbus_core::abxbus::{base_event::BaseEvent, event_bus::EventBus};
    use futures::executor::block_on;

    let first = EventBus::new(Some("First".into()));
    let second = EventBus::new_with_options(
        Some("Second".into()),
        EventBusOptions {
            id: Some(first.id.clone()),
            ..Default::default()
        },
    );
    let event = BaseEvent::new("ParentEvent", Default::default());
    let copy = BaseEvent::from_json_value(event.to_json_value());
    block_on(first.emit_base(event).wait()).unwrap();
    second.on_raw("ParentEvent", "lookup", |event| async move {
        let id = event.inner.lock().event_id.clone();
        let owner = EventBus::event_bus_for_event_id(&id).unwrap();
        let live = EventBus::event_for_event_id(&id).unwrap();
        Ok(json!([owner.name, Arc::ptr_eq(&live, &event)]))
    });
    let copy = second.emit_base(copy);
    assert_eq!(
        block_on(copy.event_result()).unwrap(),
        Some(json!(["Second", true]))
    );
    first.destroy();
    second.destroy();
}

#[test]
fn independent_buses_with_the_same_explicit_id() {
    let core = Arc::new(Core::new(InMemoryStore::default()));
    let id = abxbus_core::abxbus::id::uuid_v7_string();
    let create = || {
        let session = core.connect();
        let Reply::BusRegistered { handle, .. } = session
            .dispatch(Request::RegisterBus {
                name: "HistoryOrderBus".into(),
                process_id: Some(std::process::id()),
                options: EventBusOptions {
                    id: Some(id.clone()),
                    ..Default::default()
                },
                include_result_metadata: false,
                first_result_snapshot: false,
            })
            .unwrap()
        else {
            panic!("missing bus")
        };
        (session, handle)
    };
    let (first, a) = create();
    let (second, b) = create();
    assert_ne!(a, b);
    let event = emit(&first, &id);
    assert_eq!(wait(&first, &event, false)["event_id"], event);
    assert!(second
        .dispatch(Request::GetEvent { event_id: event })
        .is_err());
    first.close();
    let event = emit(&second, &id);
    assert_eq!(wait(&second, &event, false)["event_id"], event);
}

#[test]
fn multiple_hosts_reference_one_event_on_an_attached_bus() {
    let core = Arc::new(Core::new(InMemoryStore::default()));
    let (caller, id) = attach(&core, "Shared");
    let (worker, _) = attach(&core, "Shared");
    let (other, _) = attach(&core, "Other");
    let handler = register(&worker, &id, "double");
    let event_id = emit(&caller, &id);
    let invocation = receive(&worker, &handler);
    let get = || Request::GetEvent {
        event_id: event_id.clone(),
    };
    let Reply::EventSnapshot { event, .. } = worker.dispatch(get()).unwrap() else {
        panic!("missing event")
    };
    assert_eq!(event["event_status"], "started");
    assert!(other.dispatch(get()).is_err());
    let duplicate = Request::EmitEvent {
        dispatch_context: None,
        integer_fields: vec![],
        bus_id: id,
        event: json!({
            "event_type":"PyTsIntResultEvent", "event_id":event_id, "value":9, "label":"parent"
        })
        .as_object()
        .unwrap()
        .clone(),
    };
    assert!(worker.dispatch(duplicate).is_err());
    worker.dispatch(outcome(invocation, 14)).unwrap();
    // Outcome submission wakes the runner. As on main, a read during
    // Started may legitimately see only a subset of the results.
    let completed = wait(&caller, &event_id, false);
    assert_eq!(completed["event_results"][&handler]["result"], 14);
    let Reply::EventResult { result } = caller
        .dispatch(Request::EventResult {
            event_id: event_id.clone(),
            options: Default::default(),
        })
        .unwrap()
    else {
        panic!("missing result")
    };
    assert_eq!(result, Some(json!(14)));
    let Reply::EventResultsList { results } = caller
        .dispatch(Request::EventResultsList {
            event_id,
            options: Default::default(),
        })
        .unwrap()
    else {
        panic!("missing results")
    };
    assert_eq!(results, vec![json!(14)]);
}

#[test]
fn parallel_invocations_can_wait_for_each_other() {
    let core = Arc::new(Core::new(InMemoryStore::default()));
    let (host, id) = attach(&core, "Parallel");
    // A rendezvous must work even when there are more pending callbacks
    // than worker threads. No callback can return before all have arrived.
    let count = (std::thread::available_parallelism().unwrap().get() * 4).max(32) + 1;
    let mut handlers = std::collections::HashSet::new();
    for i in 0..count {
        handlers.insert(register(&host, &id, &format!("handler{i}")));
    }
    let event = emit(&host, &id);
    let mut calls = Vec::new();
    for _ in 0..count {
        let Reply::InvokeHandler {
            invocation_id,
            handler_id,
            ..
        } = host
            .dispatch(Request::WaitInvocation { timeout: Some(5.) })
            .unwrap()
        else {
            panic!("{} handlers never started", handlers.len());
        };
        assert!(handlers.remove(&handler_id));
        calls.push(invocation_id);
    }
    for call in calls {
        host.dispatch(outcome(call, 8)).unwrap();
    }
    let done = wait(&host, &event, false);
    let results = done["event_results"].as_object().unwrap();
    assert_eq!(results.len(), count);
    assert!(results.values().all(|result| result["result"] == 8));
}

#[test]
fn first_result_only_releases_the_waiter() {
    let core = Arc::new(Core::new(InMemoryStore::default()));
    let (caller, id) = attach(&core, "FirstResult");
    let (a, _) = attach(&core, "FirstResult");
    let (b, _) = attach(&core, "FirstResult");
    let slow = register(&a, &id, "slow");
    let fast = register(&b, &id, "fast");
    let event = emit(&caller, &id);
    let x = receive(&a, &slow);
    let y = receive(&b, &fast);
    assert!(a.dispatch(outcome(y, 0)).is_err());
    b.dispatch(outcome(y, 8)).unwrap();
    assert!(b.dispatch(outcome(y, 9)).is_err());
    let first = wait(&caller, &event, true);
    assert_eq!(first["event_status"], "started");
    assert_eq!(first["event_results"][&fast]["result"], 8);
    a.dispatch(outcome(x, 17)).unwrap();
    let done = wait(&caller, &event, false);
    assert_eq!(done["event_status"], "completed");
    assert_eq!(done["event_results"][&slow]["result"], 17);
    assert_eq!(done["event_results"][&fast]["result"], 8);
    caller
        .dispatch(Request::ReleaseEvent {
            event_id: event.clone(),
        })
        .unwrap();
    assert!(caller
        .dispatch(Request::GetEvent { event_id: event })
        .is_err());
}

#[test]
fn first_result_delivery_orders_snapshots_without_blocking_handlers() {
    use futures::FutureExt;
    let core = Arc::new(Core::new(InMemoryStore::default()));
    let (caller, id) = attach(&core, "FirstDelivery");
    let (worker, _) = attach(&core, "FirstDelivery");
    let handler = register(&worker, &id, "double");
    let event = emit(&caller, &id);
    let invocation = receive(&worker, &handler);
    let wait = |first_result, waiter_id: Option<&str>| {
        caller.dispatch_async(Request::WaitEventCompleted {
            event_id: event.clone(),
            waiter_id: waiter_id.map(str::to_owned),
            options: EventWaitOptions {
                first_result,
                timeout: Some(5.),
            },
        })
    };
    let mut first = Box::pin(wait(true, Some("first")));
    let mut second = Box::pin(wait(true, Some("second")));
    assert!(first.as_mut().now_or_never().is_none());
    assert!(second.as_mut().now_or_never().is_none());
    worker.dispatch(outcome(invocation, 14)).unwrap();
    for future in [first, second] {
        let Reply::EventSnapshot { event, .. } = futures::executor::block_on(future).unwrap()
        else {
            panic!("no first result")
        };
        assert_eq!(event["event_results"][&handler]["result"], 14);
    }
    // Observe actual completion independently: a pending reply below must
    // be waiting for delivery, not for the handler or the runloop to finish.
    assert!(matches!(
        caller
            .dispatch(Request::WaitBusIdle {
                bus_id: id,
                timeout: Some(5.),
            })
            .unwrap(),
        Reply::BusIdle { idle: true }
    ));
    let mut completion = Box::pin(wait(false, None));
    for waiter_id in ["second", "first"] {
        assert!(completion.as_mut().now_or_never().is_none());
        caller
            .dispatch(Request::ReleaseWaiter {
                waiter_id: waiter_id.into(),
            })
            .unwrap();
    }
    let Reply::EventSnapshot { event, .. } = futures::executor::block_on(completion).unwrap()
    else {
        panic!("no completion")
    };
    assert_eq!(event["event_status"], "completed");
}

#[test]
fn disconnect_preserves_peer_order_and_releases_ids() {
    let core = Arc::new(Core::new(InMemoryStore::default()));
    let (caller, id) = attach(&core, "DisconnectOrder");
    let (a, _) = attach(&core, "DisconnectOrder");
    let (b, _) = attach(&core, "DisconnectOrder");
    let first = register(&b, &id, "first");
    let removed = register(&a, &id, "second");
    let last = register(&b, &id, "third");
    register(&a, &id, "fourth");
    let reuse = || Request::RegisterHandler {
        bus_id: id.clone(),
        handler_name: "second".into(),
        event_pattern: "PyTsIntResultEvent".into(),
        options: abxbus_core::abxbus::event_handler::EventHandlerOptions {
            id: Some(removed.clone()),
            ..Default::default()
        },
    };
    assert!(b.dispatch(reuse()).is_err());
    a.close();
    b.dispatch(reuse()).unwrap();
    let event = emit(&caller, &id);
    // Parallel callbacks can arrive in any order. Only the committed
    // results must be ordered by registration.
    for value in 1..=3 {
        let Reply::InvokeHandler { invocation_id, .. } = b
            .dispatch(Request::WaitInvocation { timeout: Some(5.) })
            .unwrap()
        else {
            panic!("missing invocation")
        };
        b.dispatch(outcome(invocation_id, value)).unwrap();
    }
    let done = wait(&caller, &event, false);
    let ids: Vec<_> = done["event_results"].as_object().unwrap().keys().collect();
    assert_eq!(ids, [&first, &last, &removed]);
}

#[test]
fn disconnect_releases_outstanding_invocation_but_preserves_other_hosts() {
    let core = Arc::new(Core::new(InMemoryStore::default()));
    let (caller, id) = attach(&core, "Disconnect");
    let (a, _) = attach(&core, "Disconnect");
    let (b, _) = attach(&core, "Disconnect");
    let lost = register(&a, &id, "lost");
    let live = register(&b, &id, "live");
    let event = emit(&caller, &id);
    receive(&a, &lost);
    drop(a);
    let y = receive(&b, &live);
    b.dispatch(outcome(y, 8)).unwrap();
    let done = wait(&caller, &event, false);
    assert_eq!(done["event_results"][&lost]["status"], "error");
    assert_eq!(done["event_results"][&live]["result"], 8);
    let event = emit(&caller, &id);
    let y = receive(&b, &live);
    b.dispatch(outcome(y, 0)).unwrap();
    let done = wait(&caller, &event, false);
    assert_eq!(done["event_results"].as_object().unwrap().len(), 1);
    assert_eq!(done["event_results"][&live]["result"], 0);
}
