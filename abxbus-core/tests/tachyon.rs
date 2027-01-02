use abxbus_core::{
    abxbus::base_event::EventWaitOptions,
    protocol::{CoreToHostMessage as Reply, HandlerOutcome, HostToCoreMessage as Request},
    tachyon::TachyonTransport,
    Transport,
};
use serde_json::json;
use std::{
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
};

struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        self.0.wait().unwrap();
    }
}

fn start() -> (tempfile::TempDir, Daemon, std::path::PathBuf) {
    // Use a short private directory: the per-session ring sockets also have
    // to fit in sockaddr_un on Darwin.
    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let path = dir.path().join("abxbus");
    let mut daemon = Daemon(
        Command::new(env!("CARGO_BIN_EXE_abxbusd"))
            .arg(&path)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut ready = String::new();
    BufReader::new(daemon.0.stdout.take().unwrap())
        .read_line(&mut ready)
        .unwrap();
    assert!(ready.contains("listening"));
    (dir, daemon, path)
}

#[test]
fn close_session_at_flow_control_boundary() {
    let (_dir, _daemon, path) = start();
    // Each small request and response fits one frame. Exercise either side
    // of the credit window as well as closing on its last frame.
    for count in 14..=17 {
        let host = TachyonTransport::connect(&path).unwrap();
        for n in 0..count {
            host.request(Request::RegisterBus {
                process_id: None,
                include_result_metadata: false,
                first_result_snapshot: false,
                name: format!("CrossRuntime{n}"),
                options: Default::default(),
            })
            .unwrap();
        }
        assert!(matches!(
            host.request(Request::CloseSession).unwrap(),
            Reply::Ok
        ));
    }
}

#[test]
fn close_session_drains_pending_invocations() {
    let (_dir, _daemon, path) = start();
    let host = std::sync::Arc::new(TachyonTransport::connect(&path).unwrap());
    let waits: Vec<_> = (0..48)
        .map(|_| host.request_async(Request::WaitInvocation { timeout: None }))
        .collect();
    // Closing wakes all pending invocations, which fills several reply
    // windows. The reader must stay alive until their credits arrive.
    let (tx, rx) = std::sync::mpsc::channel();
    let closing = host.clone();
    std::thread::spawn(move || tx.send(closing.request(Request::CloseSession)).unwrap());
    assert!(matches!(
        rx.recv_timeout(std::time::Duration::from_secs(5))
            .unwrap()
            .unwrap(),
        Reply::Ok
    ));
    for wait in waits {
        assert_eq!(
            futures::executor::block_on(wait).unwrap_err(),
            "session closed"
        );
    }
}

#[test]
fn emitting_and_handling_on_the_same_connection() {
    let (_dir, _daemon, path) = start();
    let host = TachyonTransport::connect(&path).unwrap();
    let Reply::BusRegistered { bus_id, .. } = host
        .request(Request::RegisterBus {
            process_id: None,
            include_result_metadata: false,
            first_result_snapshot: false,
            name: "CrossRuntime".into(),
            options: Default::default(),
        })
        .unwrap()
    else {
        panic!("no bus")
    };
    let Reply::HandlerRegistered { handler_id } = host
        .request(Request::RegisterHandler {
            bus_id: bus_id.clone(),
            event_pattern: "PyTsIntResultEvent".into(),
            handler_name: "double".into(),
            options: Default::default(),
        })
        .unwrap()
    else {
        panic!("no handler")
    };
    let Reply::EventEmitted { event_id, .. } = host
        .request(Request::EmitEvent {
            dispatch_context: None,
            integer_fields: vec![],
            bus_id,
            event: json!({"event_type":"PyTsIntResultEvent", "value":7, "label":"parent"})
                .as_object()
                .unwrap()
                .clone(),
        })
        .unwrap()
    else {
        panic!("no event")
    };
    // Both waits need an outcome. Serializing the transport until the first
    // wait returns would deadlock even without a nested handler.
    {
        let wait = || {
            host.request_async(Request::WaitEventCompleted {
                waiter_id: None,
                event_id: event_id.clone(),
                options: EventWaitOptions {
                    timeout: Some(3.),
                    ..Default::default()
                },
            })
        };
        let a = wait();
        let b = wait();
        let Reply::InvokeHandler {
            invocation_id,
            event,
            ..
        } = host
            .request(Request::WaitInvocation { timeout: Some(3.) })
            .unwrap()
        else {
            panic!("no invocation")
        };
        host.request(Request::HandlerOutcome {
            invocation_id,
            outcome: HandlerOutcome::Completed {
                result_type: None,
                result: (event["value"].as_i64().unwrap() * 2).into(),
            },
        })
        .unwrap();
        for waiter in [a, b] {
            let Reply::EventSnapshot { event, .. } = futures::executor::block_on(waiter).unwrap()
            else {
                panic!("no snapshot")
            };
            assert_eq!(event["event_results"][&handler_id]["result"], 14);
        }
    }
    let waiting = host.request_async(Request::WaitInvocation { timeout: None });
    host.request(Request::CloseSession).unwrap();
    assert!(futures::executor::block_on(waiting).is_err());
}

#[test]
fn future_find_and_filter_share_the_emitting_connection() {
    let (_dir, _daemon, path) = start();
    let host = TachyonTransport::connect(&path).unwrap();
    let Reply::BusRegistered { bus_id, .. } = host
        .request(Request::RegisterBus {
            process_id: None,
            include_result_metadata: false,
            first_result_snapshot: false,
            name: "CrossRuntime".into(),
            options: Default::default(),
        })
        .unwrap()
    else {
        panic!("no bus")
    };
    let find = host.request_async(
        serde_json::from_value(json!({
            "type":"find", "bus_id":bus_id, "event_pattern":"PyTsIntResultEvent",
            "future":3.0, "where_filter":{"value":8}
        }))
        .unwrap(),
    );
    let mut emitted = Vec::new();
    for value in [7, 8] {
        let Reply::EventEmitted { event_id, .. } = host
            .request(Request::EmitEvent {
                dispatch_context: None,
                integer_fields: vec![],
                bus_id: bus_id.clone(),
                event: json!({"event_type":"PyTsIntResultEvent", "value":value})
                    .as_object()
                    .unwrap()
                    .clone(),
            })
            .unwrap()
        else {
            panic!("no event")
        };
        emitted.push(event_id);
    }
    let Reply::EventSnapshot { event, .. } = futures::executor::block_on(find).unwrap() else {
        panic!("no match")
    };
    assert_eq!(event["event_id"], emitted[1]);
    let Reply::EventList { events, .. } = host
        .request(
            serde_json::from_value(json!({
                "type":"filter", "bus_id":bus_id, "event_pattern":"*", "where_filter":{"value":7}
            }))
            .unwrap(),
        )
        .unwrap()
    else {
        panic!("no history")
    };
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["event_id"], emitted[0]);
}

#[test]
fn queue_jump_does_not_block_outcomes_on_its_connection() {
    let (_dir, _daemon, path) = start();
    let host = TachyonTransport::connect(&path).unwrap();
    let Reply::BusRegistered { bus_id, .. } = host
        .request(Request::RegisterBus {
            process_id: None,
            include_result_metadata: false,
            first_result_snapshot: false,
            name: "CrossRuntime".into(),
            options: Default::default(),
        })
        .unwrap()
    else {
        panic!("no bus")
    };
    host.request(Request::RegisterHandler {
        bus_id: bus_id.clone(),
        event_pattern: "PyTsIntResultEvent".into(),
        handler_name: "double".into(),
        options: Default::default(),
    })
    .unwrap();
    let emit = |value| {
        let Reply::EventEmitted { event_id, .. } = host
            .request(Request::EmitEvent {
                dispatch_context: None,
                integer_fields: vec![],
                bus_id: bus_id.clone(),
                event: json!({"event_type":"PyTsIntResultEvent", "value":value})
                    .as_object()
                    .unwrap()
                    .clone(),
            })
            .unwrap()
        else {
            panic!("no event")
        };
        event_id
    };
    let next = || {
        let Reply::InvokeHandler {
            invocation_id,
            event,
            ..
        } = host
            .request(Request::WaitInvocation { timeout: Some(3.) })
            .unwrap()
        else {
            panic!("no invocation")
        };
        (invocation_id, event)
    };
    let finish = |invocation_id, result| {
        host.request(Request::HandlerOutcome {
            invocation_id,
            outcome: HandlerOutcome::Completed {
                result_type: None,
                result,
            },
        })
        .unwrap();
    };
    // Hold the serial runloop so only the explicit now() can start the
    // second event. Its outcome must cross the same connection as the wait.
    let first = emit(7);
    let (blocker, event) = next();
    assert_eq!(event["event_id"], first);
    let second = emit(8);
    let wait = host.request_async(Request::AwaitEvent {
        include_event: true,
        waiter_id: None,
        event_id: second.clone(),
        invocation_id: None,
        options: EventWaitOptions {
            timeout: Some(3.),
            ..Default::default()
        },
    });
    let (jump, event) = next();
    assert_eq!(event["event_id"], second);
    finish(jump, json!(16));
    let Reply::EventSnapshot { event, .. } = futures::executor::block_on(wait).unwrap() else {
        panic!("no event")
    };
    assert_eq!(event["event_status"], "completed");
    finish(blocker, json!(14));
    assert!(matches!(
        host.request(Request::WaitBusIdle {
            bus_id,
            timeout: Some(3.)
        })
        .unwrap(),
        Reply::BusIdle { idle: true }
    ));
}

#[test]
fn child_emit_belongs_to_the_live_handler_invocation() {
    let (_dir, _daemon, path) = start();
    let host = TachyonTransport::connect(&path).unwrap();
    let other = TachyonTransport::connect(&path).unwrap();
    let Reply::BusRegistered { bus_id, .. } = host
        .request(Request::RegisterBus {
            process_id: None,
            include_result_metadata: false,
            first_result_snapshot: false,
            name: "CrossRuntime".into(),
            options: Default::default(),
        })
        .unwrap()
    else {
        panic!("no bus")
    };
    let Reply::HandlerRegistered { handler_id } = host
        .request(Request::RegisterHandler {
            bus_id: bus_id.clone(),
            event_pattern: "PyTsIntResultEvent".into(),
            handler_name: "double".into(),
            options: Default::default(),
        })
        .unwrap()
    else {
        panic!("no handler")
    };
    let Reply::EventEmitted { event_id, .. } = host
        .request(Request::EmitEvent {
            dispatch_context: None,
            integer_fields: vec![],
            bus_id,
            event: json!({"event_type":"PyTsIntResultEvent","value":7,"label":"parent"})
                .as_object()
                .unwrap()
                .clone(),
        })
        .unwrap()
    else {
        panic!("no parent")
    };
    let Reply::InvokeHandler { invocation_id, .. } = host
        .request(Request::WaitInvocation { timeout: Some(5.) })
        .unwrap()
    else {
        panic!("no invocation")
    };
    let emit_child = || Request::EmitChild {
        dispatch_context: None,
        integer_fields: vec![],
        invocation_id,
        event: json!({"event_type":"PyTsIntResultEvent","value":14,"label":"child"})
            .as_object()
            .unwrap()
            .clone(),
    };
    assert!(other.request(emit_child()).is_err());
    let Reply::EventEmitted {
        event_id: child_id, ..
    } = host.request(emit_child()).unwrap()
    else {
        panic!("no child")
    };
    let wait = host.request_async(Request::AwaitEvent {
        include_event: true,
        waiter_id: None,
        event_id: child_id.clone(),
        invocation_id: Some(invocation_id),
        options: EventWaitOptions {
            timeout: Some(5.),
            ..Default::default()
        },
    });
    let Reply::InvokeHandler {
        invocation_id: child_call,
        event,
        ..
    } = host
        .request(Request::WaitInvocation { timeout: Some(5.) })
        .unwrap()
    else {
        panic!("no child invocation")
    };
    assert_eq!(event["event_parent_id"], event_id);
    assert_eq!(event["event_emitted_by_handler_id"], handler_id);
    host.request(Request::HandlerOutcome {
        invocation_id: child_call,
        outcome: HandlerOutcome::Completed {
            result_type: None,
            result: json!(28),
        },
    })
    .unwrap();
    let Reply::EventSnapshot { event, .. } = futures::executor::block_on(wait).unwrap() else {
        panic!("no child snapshot")
    };
    assert_eq!(event["event_blocks_parent_completion"], true);
    host.request(Request::HandlerOutcome {
        invocation_id,
        outcome: HandlerOutcome::Completed {
            result_type: None,
            result: json!(14),
        },
    })
    .unwrap();
    assert!(host.request(emit_child()).is_err());
    let Reply::EventSnapshot { event, .. } = host
        .request(Request::WaitEventCompleted {
            waiter_id: None,
            event_id,
            options: EventWaitOptions {
                timeout: Some(5.),
                ..Default::default()
            },
        })
        .unwrap()
    else {
        panic!("no parent snapshot")
    };
    assert_eq!(
        event["event_results"][handler_id]["event_children"],
        json!([child_id])
    );
}

#[test]
fn shared_bus_large_event_and_disconnect() {
    let (_dir, daemon, path) = start();
    let connect = || {
        let host = TachyonTransport::connect(&path).unwrap();
        let Reply::BusRegistered { bus_id, .. } = host
            .request(Request::RegisterBus {
                process_id: None,
                include_result_metadata: false,
                first_result_snapshot: false,
                name: "CrossRuntime".into(),
                options: Default::default(),
            })
            .unwrap()
        else {
            panic!("no bus")
        };
        (host, bus_id)
    };
    let (caller, bus_id) = connect();
    let (worker, id) = connect();
    assert_eq!(id, bus_id);
    let Reply::HandlerRegistered { handler_id } = worker
        .request(Request::RegisterHandler {
            bus_id: id,
            handler_name: "double".into(),
            event_pattern: "PyTsIntResultEvent".into(),
            options: Default::default(),
        })
        .unwrap()
    else {
        panic!("no handler")
    };
    let emit = |label: &str| {
        let event = json!({
            "event_type":"PyTsIntResultEvent","event_result_type":{"type":"integer"},
            "label":label, "value":7
        });
        let Reply::EventEmitted { event_id, .. } = caller
            .request(Request::EmitEvent {
                dispatch_context: None,
                integer_fields: vec![],
                bus_id: bus_id.clone(),
                event: event.as_object().unwrap().clone(),
            })
            .unwrap()
        else {
            panic!("no event")
        };
        let Reply::InvokeHandler {
            invocation_id,
            event,
            ..
        } = worker
            .request(Request::WaitInvocation { timeout: Some(5.) })
            .unwrap()
        else {
            panic!("no invocation")
        };
        assert_eq!(event["event_id"], event_id);
        assert_eq!(event["label"], label);
        (event_id, invocation_id, event["value"].as_i64().unwrap())
    };
    let wait = |event_id| {
        let Reply::EventSnapshot { event, .. } = caller
            .request(Request::WaitEventCompleted {
                waiter_id: None,
                event_id,
                options: EventWaitOptions {
                    timeout: Some(5.),
                    ..Default::default()
                },
            })
            .unwrap()
        else {
            panic!("no snapshot")
        };
        event
    };
    let label = "x".repeat(2 * 1024 * 1024 + 1);
    let (event_id, invocation_id, value) = emit(&label);
    worker
        .request(Request::HandlerOutcome {
            invocation_id,
            outcome: HandlerOutcome::Completed {
                result_type: None,
                result: (value * 2).into(),
            },
        })
        .unwrap();
    let done = wait(event_id);
    assert_eq!(done["label"], label);
    assert_eq!(done["event_results"][&handler_id]["result"], 14);
    let (event_id, _, _) = emit("disconnect");
    drop(worker);
    let done = wait(event_id);
    assert_eq!(done["event_results"][&handler_id]["status"], "error");
    drop(daemon);
    assert!(caller
        .request(Request::WaitBusIdle {
            bus_id,
            timeout: None
        })
        .is_err());
}
