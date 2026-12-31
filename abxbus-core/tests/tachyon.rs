#![cfg(feature = "tachyon")]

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

#[test]
fn shared_bus_large_event_and_disconnect() {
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
    let connect = || {
        let host = TachyonTransport::connect(&path).unwrap();
        let Reply::BusRegistered { bus_id } = host
            .request(Request::RegisterBus {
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
    let emit =
        |label: &str| {
            let Reply::EventEmitted { event_id } = caller.request(Request::EmitEvent {
            bus_id: bus_id.clone(),
            event: json!({"event_type":"PyTsIntResultEvent","event_result_type":{"type":"integer"},
                          "label":label,"value":7}).as_object().unwrap().clone()
        }).unwrap() else { panic!("no event") };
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
        let Reply::EventSnapshot { event } = caller
            .request(Request::WaitEventCompleted {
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
