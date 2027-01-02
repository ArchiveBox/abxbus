use crate::{
    base_event::{EventResultOptions, EventWaitOptions},
    event_bus::EventBusOptions,
    event_handler::EventHandlerOptions,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::HashMap;

pub const PROTOCOL_VERSION: u16 = 2;

// Dropping a child from history must also release references from live
// parents. Result IDs alone cannot identify an expired child.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct PrunedResults {
    pub handler_ids: Vec<String>,
    pub event_children: HashMap<String, Vec<String>>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct EventCompletion {
    pub event_status: crate::types::EventStatus,
    pub event_started_at: Option<String>,
    pub event_completed_at: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub struct EventTtl {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_ttl: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_result_ttl: Option<f64>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub handler_result_ttl: HashMap<String, f64>,
}

impl EventTtl {
    pub fn read(data: &crate::base_event::BaseEventData, bus_id: &str) -> Self {
        Self {
            event_ttl: data.event_ttl,
            event_result_ttl: data.event_result_ttl,
            handler_result_ttl: data
                .event_results
                .iter()
                .filter(|(_, r)| r.handler.eventbus_id == bus_id)
                .filter_map(|(id, r)| Some((id.clone(), r.handler.handler_result_ttl?)))
                .collect(),
        }
    }
}

// Python distinguishes future=True (no deadline) from future=1.0.
// Keep that distinction on the wire, including for MessagePack peers.
#[derive(Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum FutureWait {
    Enabled(bool),
    Seconds(f64),
}

impl FutureWait {
    pub fn timeout(value: Option<Self>) -> Result<Option<f64>, String> {
        match value {
            None | Some(Self::Enabled(false)) => Ok(None),
            Some(Self::Enabled(true)) => Ok(Some(f64::INFINITY)),
            Some(Self::Seconds(seconds)) => std::time::Duration::try_from_secs_f64(seconds)
                .map(|_| Some(seconds))
                .map_err(|_| "invalid timeout".into()),
        }
    }
}

// A transport binds one connection to one session. The caller cannot choose
// another session's identity by changing a field in a request.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum HostToCoreMessage {
    RegisterBus {
        name: String,
        process_id: Option<u32>,
        #[serde(default)]
        include_result_metadata: bool,
        #[serde(default)]
        first_result_snapshot: bool,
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
    UpdateHandler {
        bus_id: String,
        handler_id: String,
        options: EventHandlerOptions,
    },
    GetTtl {
        bus_id: String,
    },
    UpdateHistory {
        bus_id: String,
        max_history_size: Option<usize>,
        max_history_drop: bool,
    },
    UpdateTtl {
        bus_id: String,
        event_id: Option<String>,
        handle: Option<String>,
        #[serde(default)]
        handler_result_ttl: HashMap<String, Option<f64>>,
        event_ttl: Option<f64>,
        event_result_ttl: Option<f64>,
    },
    EmitEvent {
        dispatch_context: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        integer_fields: Vec<String>,
        bus_id: String,
        event: Map<String, Value>,
    },
    EmitChild {
        dispatch_context: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        integer_fields: Vec<String>,
        invocation_id: u64,
        event: Map<String, Value>,
    },
    ForwardEvent {
        handle: String,
        event_id: String,
        event_timeout: Option<f64>,
    },
    AwaitEvent {
        event_id: String,
        include_event: bool,
        invocation_id: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        waiter_id: Option<String>,
        #[serde(default)]
        options: EventWaitOptions,
    },
    WaitEventCompleted {
        event_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        waiter_id: Option<String>,
        #[serde(default)]
        options: EventWaitOptions,
    },
    GetEvent {
        event_id: String,
    },
    EventChildren {
        bus_id: String,
        event_id: String,
    },
    PendingEventQueue {
        bus_id: String,
        #[serde(default)]
        ids_only: bool,
    },
    EventHistory {
        bus_id: String,
        event_id: Option<String>,
        #[serde(default)]
        ids_only: bool,
        #[serde(default)]
        include_result_metadata: Option<bool>,
    },
    AddEvent {
        bus_id: String,
        event: Value,
        #[serde(default)]
        integer_fields: Vec<String>,
    },
    RemoveEvent {
        bus_id: String,
        event_id: String,
    },
    ClearHistory {
        bus_id: String,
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
        future: Option<FutureWait>,
        child_of: Option<String>,
        where_filter: Option<HashMap<String, Value>>,
    },
    Filter {
        waiter_id: Option<String>,
        bus_id: String,
        event_pattern: String,
        past: Option<bool>,
        past_window: Option<f64>,
        future: Option<FutureWait>,
        child_of: Option<String>,
        where_filter: Option<HashMap<String, Value>>,
        limit: Option<usize>,
    },
    NextMatch {
        waiter_id: String,
    },
    ReleaseWaiter {
        waiter_id: String,
    },
    FindWaiterCount {
        bus_id: String,
    },
    RequestRunloopPause {
        bus_id: String,
        token: String,
    },
    ReleaseRunloopPause {
        token: String,
    },
    WaitUntilRunloopResumed {
        bus_id: String,
    },
    GetRunloop {
        bus_id: String,
    },
    WaitBusIdle {
        bus_id: String,
        timeout: Option<f64>,
    },
    WaitInvocation {
        timeout: Option<f64>,
    },
    WaitInvocationReady,
    SubscribeMiddleware {
        bus_id: String,
    },
    MiddlewareComplete {
        invocation_id: u64,
    },
    EventResultUpdate {
        invocation_id: u64,
        result: Value,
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
    Completed {
        result: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result_type: Option<Value>,
    },
    Error {
        error: String,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CoreToHostMessage {
    BusRegistered {
        bus_id: String,
        handle: String,
    },
    HandlerRegistered {
        handler_id: String,
    },
    HistoryLimitReached {
        size: usize,
        max_history_size: usize,
    },
    EventEmitted {
        invocation_ready: bool,
        event_path: Vec<String>,
        event_pending_bus_count: usize,
        // An event supplied already complete has no handler delivery. Return
        // only its settled lifecycle, never a replacement for its live results.
        #[serde(skip_serializing_if = "Option::is_none")]
        event: Option<EventCompletion>,
        #[serde(default, skip_serializing_if = "HashMap::is_empty")]
        pruned_results: HashMap<String, PrunedResults>,
        event_id: String,
        handle: String,
        event_parent_id: Option<String>,
        event_emitted_by_handler_id: Option<String>,
    },
    InvokeHandler {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dispatch_context: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        integer_fields: Vec<String>,
        invocation_id: u64,
        handler_id: String,
        bus_id: String,
        handle: String,
        event: Value,
    },
    SlowWarning {
        message: String,
    },
    Middleware {
        invocation_id: u64,
        bus_id: String,
        handle: String,
        event: Value,
        handler_id: Option<String>,
        status: crate::types::EventStatus,
    },
    CancelHandler {
        invocation_id: u64,
        error: String,
    },
    EventSnapshot {
        #[serde(default, skip_serializing_if = "HashMap::is_empty")]
        pruned_results: HashMap<String, PrunedResults>,
        event: Value,
    },
    Ttl {
        max_history_size: Option<usize>,
        max_history_drop: bool,
        event_ttl: Option<f64>,
        event_result_ttl: Option<f64>,
        retained: HashMap<String, EventTtl>,
    },
    EventHistory {
        event_ids: Vec<String>,
        handles: Vec<String>,
        #[serde(default, skip_serializing_if = "HashMap::is_empty")]
        integer_fields_by_id: HashMap<String, Vec<String>>,
        events: Vec<Value>,
    },
    EventResult {
        result: Option<Value>,
    },
    EventResultsList {
        results: Vec<Value>,
    },
    EventList {
        handles: Vec<String>,
        #[serde(default, skip_serializing_if = "HashMap::is_empty")]
        integer_fields_by_id: HashMap<String, Vec<String>>,
        events: Vec<Value>,
    },
    BusIdle {
        idle: bool,
    },
    Runloop {
        idle: bool,
        paused: bool,
        running: bool,
    },
    FindWaiterCount {
        count: usize,
    },
    NoWork,
    Ok,
    Error {
        message: String,
    },
}
