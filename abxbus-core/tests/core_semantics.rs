use abxbus_core::{
    abxbus::{
        base_event::EventWaitOptions, event_bus::EventBusOptions, EventHandlerConcurrencyMode,
    },
    protocol::{CoreToHostMessage as Reply, HandlerOutcome, HostToCoreMessage as Request},
    Core, InMemoryStore, Session,
};
use serde_json::{json, Value};
use std::sync::Arc;

fn attach(core: &Arc<Core>, name: &str) -> (Arc<Session>, String) {
    let host = core.connect();
    let Reply::BusRegistered { bus_id } = host
        .dispatch(Request::RegisterBus {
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
    let Reply::EventEmitted { event_id } = host
        .dispatch(Request::EmitEvent {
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
            result: result.into(),
        },
    }
}

fn wait(host: &Arc<Session>, id: &str, first_result: bool) -> Value {
    let Reply::EventSnapshot { event } = host
        .dispatch(Request::WaitEventCompleted {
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
