use abxbus::{
    base_event::{EventResultOptions, EventWaitOptions},
    event_bus::EventBusOptions,
    event_handler::EventHandlerOptions,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::HashMap;

pub const PROTOCOL_VERSION: u16 = 1;

// A transport binds one connection to one session. The caller cannot choose
// another session's identity by changing a field in a request.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum HostToCoreMessage {
    RegisterBus {
        name: String,
        #[serde(default)]
        options: EventBusOptions,
    },
    UnregisterBus {
        bus_id: String,
    },
    RegisterHandler {
        bus_id: String,
        event_pattern: String,
        handler_name: String,
        #[serde(default)]
        options: EventHandlerOptions,
    },
    UnregisterHandler {
        bus_id: String,
        handler_id: String,
    },
    EmitEvent {
        bus_id: String,
        event: Map<String, Value>,
    },
    EmitChild {
        invocation_id: u64,
        event: Map<String, Value>,
    },
    ForwardEvent {
        bus_id: String,
        event_id: String,
    },
    AwaitEvent {
        event_id: String,
        invocation_id: Option<u64>,
        #[serde(default)]
        options: EventWaitOptions,
    },
    WaitEventCompleted {
        event_id: String,
        #[serde(default)]
        options: EventWaitOptions,
    },
    GetEvent {
        event_id: String,
    },
    EventResult {
        event_id: String,
        #[serde(default)]
        options: EventResultOptions,
    },
    EventResultsList {
        event_id: String,
        #[serde(default)]
        options: EventResultOptions,
    },
    ReleaseEvent {
        event_id: String,
    },
    Find {
        bus_id: String,
        event_pattern: String,
        #[serde(default)]
        past: bool,
        past_window: Option<f64>,
        future: Option<f64>,
        child_of: Option<String>,
        where_filter: Option<HashMap<String, Value>>,
    },
    Filter {
        bus_id: String,
        event_pattern: String,
        past: Option<bool>,
        past_window: Option<f64>,
        future: Option<f64>,
        child_of: Option<String>,
        where_filter: Option<HashMap<String, Value>>,
        limit: Option<usize>,
    },
    WaitBusIdle {
        bus_id: String,
        timeout: Option<f64>,
    },
    WaitInvocation {
        timeout: Option<f64>,
    },
    HandlerOutcome {
        invocation_id: u64,
        outcome: HandlerOutcome,
    },
    CloseSession,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum HandlerOutcome {
    Completed { result: Value },
    Error { error: String },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CoreToHostMessage {
    BusRegistered {
        bus_id: String,
    },
    HandlerRegistered {
        handler_id: String,
    },
    EventEmitted {
        event_id: String,
    },
    InvokeHandler {
        invocation_id: u64,
        handler_id: String,
        bus_id: String,
        event: Value,
    },
    EventSnapshot {
        event: Value,
    },
    EventResult {
        result: Option<Value>,
    },
    EventResultsList {
        results: Vec<Value>,
    },
    EventList {
        events: Vec<Value>,
    },
    BusIdle {
        idle: bool,
    },
    NoWork,
    Ok,
    Error {
        message: String,
    },
}
