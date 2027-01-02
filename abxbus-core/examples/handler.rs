use abxbus::{
    base_event::{EventResultOptions, EventWaitOptions},
    event,
    event_bus::EventBus,
};
use futures::executor::block_on;
use std::sync::mpsc;
use std::time::Duration;

event! {
    struct PyTsIntResultEvent {
        value: i64,
        label: String,
        event_result_type: i64,
    }
}

event! {
    struct ChildEvent {
        value: i64,
        event_result_type: i64,
    }
}

fn main() {
    let bus = EventBus::new(Some("CrossRuntime".into()));
    let (sent, received) = mpsc::channel();
    bus.on(ChildEvent, |event: ChildEvent| async move {
        Ok(event.value * 3)
    });
    bus.on(PyTsIntResultEvent, move |event: PyTsIntResultEvent| {
        let sent = sent.clone();
        async move {
            let child = event.emit(ChildEvent {
                value: event.value,
                ..Default::default()
            });
            let value = child
                .now()
                .await?
                .event_result()
                .await?
                .ok_or("missing child")?;
            if event.label == "parent" {
                sent.send(()).unwrap();
            }
            Ok(value)
        }
    });
    block_on(async {
        let event = bus.emit(PyTsIntResultEvent {
            value: 3,
            label: "child".into(),
            ..Default::default()
        });
        let mut results = event
            .now()
            .await
            .unwrap()
            .event_results_list()
            .await
            .unwrap();
        results.sort();
        assert_eq!(results, [4, 9]);
    });
    // The Python peer must observe this guard before any more emits.
    let pause = bus.locks.request_runloop_pause();
    println!("{}", bus.id);
    let mut command = String::new();
    std::io::stdin().read_line(&mut command).unwrap();
    assert_eq!(command.trim(), "resume");
    drop(pause);
    assert!(bus.locks.is_paused());
    println!("resumed");
    bus.locks.wait_until_runloop_resumed();
    command.clear();
    std::io::stdin().read_line(&mut command).unwrap();
    assert!(matches!(command.trim(), "rust" | "first_result"));
    block_on(async {
        let outbound = bus.emit(PyTsIntResultEvent {
            value: 19,
            label: "rust".into(),
            ..Default::default()
        });
        if command.trim() == "first_result" {
            let first = outbound
                .now_with_options(EventWaitOptions {
                    timeout: Some(10.0),
                    first_result: true,
                })
                .await
                .unwrap();
            assert_eq!(
                first
                    .event_result_with_options(EventResultOptions {
                        raise_if_any: false,
                        ..Default::default()
                    })
                    .await
                    .unwrap(),
                Some(20)
            );
            println!("{}", first.event_id);
        }
        let event = outbound.wait().await.unwrap();
        assert_eq!(event.event_results_list().await.unwrap(), [20, 57, 38, 76]);
        println!("{}", event.event_id);
    });
    received.recv_timeout(Duration::from_secs(15)).unwrap();
    assert!(block_on(bus.wait_until_idle(Some(5.0))));
    let parent = block_on(bus.find("PyTsIntResultEvent", true, None, None)).expect("parent");
    assert_eq!(parent.inner.lock().event_results.len(), 4);
    let child = block_on(bus.find("ChildEvent", true, None, Some(parent))).expect("child");
    assert!(child.inner.lock().event_blocks_parent_completion);
    bus.destroy();
}
