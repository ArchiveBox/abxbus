use std::{collections::HashMap, fmt, sync::Arc, time::Duration};

use event_listener::Event;
use futures_timer::Delay;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Map, Value};

use crate::{
    event_handler::{validate_optional_seconds_at_least_minus_one, EventHandler},
    event_result::{EventResult, EventResultStatus},
    id::uuid_v7_string,
    jsonschema::{normalize_json_schema, validate_json_schema_value},
    types::{
        EventConcurrencyMode, EventHandlerCompletionMode, EventHandlerConcurrencyMode, EventStatus,
    },
};

pub fn now_iso() -> String {
    use std::{
        sync::LazyLock,
        time::{Instant, SystemTime, UNIX_EPOCH},
    };
    // Anchor once to wall time so an adjustment to the system clock does
    // not reorder event, handler and result timestamps within a runtime.
    static ANCHOR: LazyLock<(Instant, Duration)> = LazyLock::new(|| {
        (
            Instant::now(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap(),
        )
    });
    let epoch_ns = (ANCHOR.1 + ANCHOR.0.elapsed()).as_nanos() as u64;
    let ns = crate::dispatch::abxbus_monotonic_ns(epoch_ns);
    String::from_utf8(crate::dispatch::format_epoch_ns(ns).to_vec()).unwrap()
}

#[derive(Clone, Serialize, Deserialize)]
pub struct BaseEventData {
    pub event_type: String,
    pub event_version: String,
    pub event_timeout: Option<f64>,
    pub event_slow_timeout: Option<f64>,
    pub event_concurrency: Option<EventConcurrencyMode>,
    pub event_handler_timeout: Option<f64>,
    pub event_handler_slow_timeout: Option<f64>,
    pub event_ttl: Option<f64>,
    pub event_result_ttl: Option<f64>,
    pub event_handler_concurrency: Option<EventHandlerConcurrencyMode>,
    pub event_handler_completion: Option<EventHandlerCompletionMode>,
    pub event_blocks_parent_completion: bool,
    pub event_result_type: Option<Value>,
    pub event_id: String,
    pub event_path: Vec<String>,
    pub event_parent_id: Option<String>,
    pub event_emitted_by_handler_id: Option<String>,
    pub event_pending_bus_count: usize,
    pub event_created_at: String,
    pub event_status: EventStatus,
    pub event_started_at: Option<String>,
    pub event_completed_at: Option<String>,
    pub event_results: HashMap<String, EventResult>,
    #[serde(skip)]
    pub event_result_order: Vec<String>,
    #[serde(flatten)]
    pub event_extra_payload: Map<String, Value>,
}

pub struct BaseEvent {
    pub inner: Mutex<BaseEventData>,
    pub completed: Event,
    completion_hooks: std::sync::atomic::AtomicBool,
    pub(crate) result_ready: Event,
    // Only an awaited child inherits the emitting invocation's deadline.
    // It is local to the core clock and never belongs in public event JSON.
    pub(crate) parent_deadline: std::sync::OnceLock<(std::time::Instant, f64)>,
    // Only an IPC caller that needs the state at the first result installs
    // a listener. The event must not retain a snapshot once waiters leave.
    first_snapshot: std::sync::OnceLock<Mutex<std::sync::Weak<std::sync::OnceLock<Value>>>>,
    // Display labels and IDs can collide across independent registrations.
    // Keep only actual acceptances in order, inline for a single bus. Weak
    // ownership avoids a history -> event -> bus cycle, even after eviction.
    pub(crate) buses: Mutex<smallvec::SmallVec<[std::sync::Weak<crate::event_bus::EventBus>; 1]>>,
    // Distinguish two independent live objects with the same user-supplied
    // event_id. Never include process handles in the public event JSON.
    handle: std::sync::OnceLock<uuid::Uuid>,
    #[doc(hidden)]
    pub integer_fields: std::sync::OnceLock<Vec<String>>,
    // A threaded client can receive an invocation before emit returns its
    // daemon handle. Carry an opaque reference, never native context values.
    #[doc(hidden)]
    pub dispatch_context: std::sync::OnceLock<String>,
    #[cfg(all(unix, feature = "tachyon"))]
    pub(crate) shared_handle: std::sync::OnceLock<crate::event_bus::shared::EventHandle>,
}

#[derive(Clone, Copy, Debug)]
pub struct EventResetOptions {
    pub ids: bool,
    pub status: bool,
    pub timestamps: bool,
    pub results: bool,
}

impl Default for EventResetOptions {
    fn default() -> Self {
        Self {
            ids: true,
            status: true,
            timestamps: true,
            results: true,
        }
    }
}

pub type EventResultInclude = Arc<dyn Fn(Option<&Value>, &EventResult) -> bool + Send + Sync>;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EventWaitOptions {
    pub timeout: Option<f64>,
    pub first_result: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EventResultOptions {
    pub raise_if_any: bool,
    pub raise_if_none: bool,
    // An include callback belongs to its runtime, not the event wire format.
    #[serde(skip)]
    pub include: Option<EventResultInclude>,
}

impl Clone for EventResultOptions {
    fn clone(&self) -> Self {
        Self {
            raise_if_any: self.raise_if_any,
            raise_if_none: self.raise_if_none,
            include: self.include.clone(),
        }
    }
}

impl fmt::Debug for EventResultOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EventResultOptions")
            .field("raise_if_any", &self.raise_if_any)
            .field("raise_if_none", &self.raise_if_none)
            .field("include", &self.include.as_ref().map(|_| "<include>"))
            .finish()
    }
}

impl Default for EventResultOptions {
    fn default() -> Self {
        Self {
            raise_if_any: true,
            raise_if_none: false,
            include: None,
        }
    }
}

fn short_id(id: &str) -> String {
    let start = id.len().saturating_sub(4);
    id[start..].to_string()
}

fn take_from_value<T>(payload: &mut Map<String, Value>, key: &str) -> Result<Option<T>, String>
where
    T: for<'de> Deserialize<'de>,
{
    let Some(value) = payload.remove(key) else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(|error| format!("Invalid {key}: {error}"))
}

fn take_option_from_value<T>(
    payload: &mut Map<String, Value>,
    key: &str,
) -> Result<Option<T>, String>
where
    T: for<'de> Deserialize<'de>,
{
    take_from_value(payload, key)
}

fn take_string(payload: &mut Map<String, Value>, key: &str) -> Result<Option<String>, String> {
    take_from_value(payload, key)
}

fn take_option_string(
    payload: &mut Map<String, Value>,
    key: &str,
) -> Result<Option<String>, String> {
    take_from_value(payload, key)
}

fn take_vec_string(
    payload: &mut Map<String, Value>,
    key: &str,
) -> Result<Option<Vec<String>>, String> {
    take_from_value(payload, key)
}

fn take_bool(payload: &mut Map<String, Value>, key: &str) -> Result<Option<bool>, String> {
    take_from_value(payload, key)
}

fn take_usize(payload: &mut Map<String, Value>, key: &str) -> Result<Option<usize>, String> {
    take_from_value(payload, key)
}

fn take_option_f64_at_least_minus_one(
    payload: &mut Map<String, Value>,
    key: &str,
) -> Result<Option<f64>, String> {
    let value: Option<f64> = take_from_value(payload, key)?;
    if let Some(value) = value {
        if !value.is_finite() || value < -1.0 {
            return Err(format!("Invalid {key}: must be finite and >= -1 or null"));
        }
    }
    Ok(value)
}

fn take_option_f64_nonnegative(
    payload: &mut Map<String, Value>,
    key: &str,
) -> Result<Option<f64>, String> {
    let value: Option<f64> = take_from_value(payload, key)?;
    if let Some(value) = value {
        if !value.is_finite() || value < 0.0 {
            return Err(format!("Invalid {key}: must be finite and >= 0 or null"));
        }
    }
    Ok(value)
}

fn take_option_value(payload: &mut Map<String, Value>, key: &str) -> Option<Value> {
    match payload.remove(key) {
        Some(Value::Null) | None => None,
        Some(value) => Some(value),
    }
}

fn normalize_event_json_object(object: &mut Map<String, Value>) {
    // A flat event may already have its own metadata payload.
    if object.keys().any(|k| k.starts_with("event_")) {
        return;
    }
    if let Some(Value::Object(metadata)) = object.get("metadata") {
        if metadata.contains_key("event_id")
            && metadata.contains_key("event_type")
            && metadata.keys().all(|k| k.starts_with("event_"))
        {
            if let Some(Value::Object(fields)) = object.remove("metadata") {
                object.extend(fields);
            }
        }
    }
}

impl Serialize for BaseEvent {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.to_json_value().serialize(serializer)
    }
}

impl BaseEvent {
    #[doc(hidden)]
    pub fn handle(&self) -> String {
        self.handle.get_or_init(uuid::Uuid::new_v4).to_string()
    }

    pub fn new(event_type: impl Into<String>, payload: Map<String, Value>) -> Arc<Self> {
        Self::try_new(event_type, payload).expect("invalid base event")
    }

    pub fn try_new(
        event_type: impl Into<String>,
        payload: Map<String, Value>,
    ) -> Result<Arc<Self>, String> {
        Self::from_payload(event_type, payload, false)
    }

    #[doc(hidden)]
    pub fn from_host(payload: Map<String, Value>) -> Result<Arc<Self>, String> {
        Self::from_payload("", payload, true)
    }

    fn from_payload(
        event_type: impl Into<String>,
        payload: Map<String, Value>,
        from_host: bool,
    ) -> Result<Arc<Self>, String> {
        let mut payload = payload;
        let event_type = payload
            .remove("event_type")
            .and_then(|value| serde_json::from_value::<String>(value).ok())
            .unwrap_or_else(|| event_type.into());
        // A hyphen is legal in a TypeScript event type but not a Rust
        // identifier. Preserve the original key for routing and history.
        Self::validate_event_type(&event_type, from_host)?;

        let event_version =
            take_string(&mut payload, "event_version")?.unwrap_or_else(|| "0.0.1".to_string());
        let event_timeout = take_option_f64_nonnegative(&mut payload, "event_timeout")?;
        let event_slow_timeout = take_option_f64_nonnegative(&mut payload, "event_slow_timeout")?;
        let event_concurrency = take_option_from_value(&mut payload, "event_concurrency")?;
        let event_handler_timeout =
            take_option_f64_nonnegative(&mut payload, "event_handler_timeout")?;
        let event_handler_slow_timeout =
            take_option_f64_nonnegative(&mut payload, "event_handler_slow_timeout")?;
        let event_ttl = take_option_f64_at_least_minus_one(&mut payload, "event_ttl")?;
        let event_result_ttl =
            take_option_f64_at_least_minus_one(&mut payload, "event_result_ttl")?;
        let event_handler_concurrency =
            take_option_from_value(&mut payload, "event_handler_concurrency")?;
        let event_handler_completion =
            take_option_from_value(&mut payload, "event_handler_completion")?;
        let event_blocks_parent_completion =
            take_bool(&mut payload, "event_blocks_parent_completion")?.unwrap_or(false);
        let event_result_type =
            take_option_value(&mut payload, "event_result_type").map(normalize_json_schema);
        let event_id = take_string(&mut payload, "event_id")?.unwrap_or_else(uuid_v7_string);
        let event_path = take_vec_string(&mut payload, "event_path")?.unwrap_or_default();
        let event_parent_id = take_option_string(&mut payload, "event_parent_id")?;
        let event_emitted_by_handler_id =
            take_option_string(&mut payload, "event_emitted_by_handler_id")?;
        let event_pending_bus_count =
            take_usize(&mut payload, "event_pending_bus_count")?.unwrap_or(0);
        let event_created_at =
            take_string(&mut payload, "event_created_at")?.unwrap_or_else(now_iso);
        let event_status =
            take_from_value(&mut payload, "event_status")?.unwrap_or(EventStatus::Pending);
        let event_started_at = take_option_string(&mut payload, "event_started_at")?;
        let event_completed_at = take_option_string(&mut payload, "event_completed_at")?;
        let event_results = take_from_value(&mut payload, "event_results")?.unwrap_or_default();
        Self::validate_payload_fields(&payload)?;

        Ok(Arc::new(Self {
            inner: Mutex::new(BaseEventData {
                event_type,
                event_version,
                event_timeout,
                event_slow_timeout,
                event_concurrency,
                event_handler_timeout,
                event_handler_slow_timeout,
                event_ttl,
                event_result_ttl,
                event_handler_concurrency,
                event_handler_completion,
                event_blocks_parent_completion,
                event_result_type,
                event_id,
                event_path,
                event_parent_id,
                event_emitted_by_handler_id,
                event_pending_bus_count,
                event_created_at,
                event_status,
                event_started_at,
                event_completed_at,
                event_results,
                event_result_order: Vec::new(),
                event_extra_payload: payload,
            }),
            completed: Event::new(),
            completion_hooks: Default::default(),
            result_ready: Event::new(),
            parent_deadline: Default::default(),
            first_snapshot: Default::default(),
            handle: Default::default(),
            integer_fields: Default::default(),
            dispatch_context: Default::default(),
            #[cfg(all(unix, feature = "tachyon"))]
            shared_handle: Default::default(),
            buses: Default::default(),
        }))
    }

    pub fn event_bus(self: &Arc<Self>) -> Option<Arc<crate::event_bus::EventBus>> {
        crate::event_bus::EventBus::event_bus_for_event(self)
    }

    pub fn bus(self: &Arc<Self>) -> Option<Arc<crate::event_bus::EventBus>> {
        self.event_bus()
    }

    fn validate_event_type(event_type: &str, from_host: bool) -> Result<(), String> {
        let mut chars = event_type.chars();
        let Some(first) = chars.next() else {
            return Err("Invalid event name: empty".to_string());
        };
        if first == '_' || !first.is_ascii_alphabetic() {
            return Err(format!("Invalid event name: {event_type}"));
        }
        if !chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric() || (from_host && ch == '-')) {
            return Err(format!("Invalid event name: {event_type}"));
        }
        Ok(())
    }

    fn validate_payload_fields(payload: &Map<String, Value>) -> Result<(), String> {
        const RESERVED_USER_EVENT_FIELDS: &[&str] = &[
            "bus", "emit", "now", "wait", "toString", "toJSON", "fromJSON",
        ];
        for key in payload.keys() {
            if key == "event_extra_payload" {
                return Err(
                    "Event JSON must be flat; event_extra_payload is runtime-only and must not appear on the wire"
                        .to_string(),
                );
            }
            if RESERVED_USER_EVENT_FIELDS.contains(&key.as_str()) {
                return Err(format!(
                    "Reserved runtime field is not allowed in payload: {key}"
                ));
            }
            if key.starts_with("event_") {
                return Err(format!(
                    "Field starts with event_ but is not a recognized BaseEvent field: {key}"
                ));
            }
            if key.starts_with("model_") {
                return Err(format!(
                    "Model-prefixed field is not allowed in payload: {key}"
                ));
            }
        }
        Ok(())
    }

    pub async fn now(self: &Arc<Self>) -> Result<Arc<Self>, String> {
        self.now_with_options(EventWaitOptions::default()).await
    }

    pub async fn now_with_options(
        self: &Arc<Self>,
        options: EventWaitOptions,
    ) -> Result<Arc<Self>, String> {
        self.now_with_context(options, None).await
    }

    #[doc(hidden)]
    pub async fn now_with_context(
        self: &Arc<Self>,
        options: EventWaitOptions,
        initiating: Option<(String, String, String)>,
    ) -> Result<Arc<Self>, String> {
        self.ensure_attached_or_completed()?;
        if options.timeout.is_some_and(|timeout| timeout < 0.0) {
            return Err("timeout must be >= 0 or None".to_string());
        }
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(bus) = self.event_bus() {
            if let Some(host) = &bus.transport {
                return host.wait(self, true, options).await;
            }
        }
        let deadline = options
            .timeout
            .filter(|t| *t > 0.0)
            .map(|t| std::time::Instant::now() + Duration::from_secs_f64(t));
        if self.inner.lock().event_status != EventStatus::Completed {
            // The waiting task may itself read the handler's response (for
            // example on a multiplexed transport). Never block its executor
            // on the queue jump. A caller timeout does not cancel the work.
            // A forwarded event's most recent bus is not necessarily the
            // one whose lock is held by the awaiting invocation.
            let context = initiating.or_else(|| {
                crate::event_bus::EventBus::mark_blocks_parent_completion_if_awaited(self.clone())
            });
            crate::event_bus::EventBus::spawn_queue_jump_if_waited_with_context(
                self.clone(),
                context,
            );
        }
        if !self
            .wait_for_result(options.first_result, options.timeout)
            .await
        {
            let event = self.inner.lock();
            let target = if options.first_result {
                "first result"
            } else {
                "completion"
            };
            return Err(format!(
                "Timed out waiting for {} {target} after {:.3}s",
                event.event_type,
                options.timeout.unwrap_or_default()
            ));
        }
        if options.first_result {
            return Ok(self.clone());
        }

        let remaining_timeout = if let Some(deadline) = deadline {
            let now = std::time::Instant::now();
            if now >= deadline {
                Some(0.000_001)
            } else {
                Some(deadline.saturating_duration_since(now).as_secs_f64())
            }
        } else {
            None
        };
        if crate::event_bus::EventBus::wait_until_event_idle(self.clone(), remaining_timeout).await
        {
            Ok(self.clone())
        } else {
            let event = self.inner.lock();
            Err(format!(
                "Timed out waiting for {} completion after {:.3}s",
                event.event_type,
                options.timeout.unwrap_or_default()
            ))
        }
    }

    #[doc(hidden)]
    pub fn ensure_attached_or_completed(&self) -> Result<(), String> {
        let event = self.inner.lock();
        if event.event_status == EventStatus::Pending
            && event.event_path.is_empty()
            && event.event_pending_bus_count == 0
            && event.event_results.is_empty()
        {
            return Err("event has no bus attached".to_string());
        }
        Ok(())
    }

    pub async fn wait(self: &Arc<Self>) -> Result<Arc<Self>, String> {
        self.wait_with_options(EventWaitOptions::default()).await
    }

    pub async fn wait_with_options(
        self: &Arc<Self>,
        options: EventWaitOptions,
    ) -> Result<Arc<Self>, String> {
        self.ensure_attached_or_completed()?;
        if options.timeout.is_some_and(|timeout| timeout < 0.0) {
            return Err("timeout must be >= 0 or None".to_string());
        }
        #[cfg(all(unix, feature = "tachyon"))]
        if let Some(bus) = self.event_bus() {
            if let Some(host) = &bus.transport {
                return host.wait(self, false, options).await;
            }
        }
        let completed = self
            .wait_for_result(options.first_result, options.timeout)
            .await;
        if completed {
            Ok(self.clone())
        } else {
            let event = self.inner.lock();
            Err(format!(
                "Timed out waiting for {} completion after {:.3}s",
                event.event_type,
                options.timeout.unwrap_or_default()
            ))
        }
    }

    async fn wait_for_result(&self, first: bool, timeout: Option<f64>) -> bool {
        let ready = || {
            let event = self.inner.lock();
            (event.event_status == EventStatus::Completed
                && !self
                    .completion_hooks
                    .load(std::sync::atomic::Ordering::Acquire))
                || (first
                    && event
                        .event_results
                        .values()
                        .any(|r| Self::default_result_include(r.result.as_ref(), r)))
        };
        if ready() {
            return true;
        }
        // The completion signal is also used to abandon outstanding IPC
        // invocations. A first result must wake only first-result listeners.
        let changed = if first {
            &self.result_ready
        } else {
            &self.completed
        };
        let wait = async {
            loop {
                let listener = changed.listen();
                if ready() {
                    break;
                }
                listener.await;
            }
        };
        if let Some(seconds) = timeout.filter(|t| *t > 0.0) {
            futures::pin_mut!(wait);
            let timer = Delay::new(Duration::from_secs_f64(seconds));
            match futures::future::select(wait, timer).await {
                futures::future::Either::Left(_) => true,
                futures::future::Either::Right(_) => ready(),
            }
        } else {
            wait.await;
            true
        }
    }

    async fn ensure_results_ready(self: &Arc<Self>, first_result: bool) -> Result<(), String> {
        let status = self.inner.lock().event_status;
        // An earlier first-result delivery cannot describe later siblings.
        // Inspect the current state without waiting for event completion.
        #[cfg(all(unix, feature = "tachyon"))]
        if status == EventStatus::Started {
            if let Some(bus) = self.event_bus() {
                if let Some(host) = &bus.transport {
                    return host.refresh(self);
                }
            }
        }
        if status == EventStatus::Completed {
            return Ok(());
        }
        if status == EventStatus::Pending {
            return self
                .now_with_options(EventWaitOptions {
                    timeout: None,
                    first_result,
                })
                .await
                .map(|_| ());
        }
        Ok(())
    }

    pub async fn event_result(self: &Arc<Self>) -> Result<Option<Value>, String> {
        self.event_result_with_options(EventResultOptions::default())
            .await
    }

    pub async fn event_result_with_options(
        self: &Arc<Self>,
        options: EventResultOptions,
    ) -> Result<Option<Value>, String> {
        self.ensure_results_ready(true).await?;
        let include = options.include.clone();
        let results = if let Some(include) = include {
            self.collect_event_results(options, move |result, event_result| {
                include(result, event_result)
            })
            .await?
        } else {
            self.collect_event_results(options, Self::default_result_include)
                .await?
        };
        Ok(results.into_iter().next())
    }

    pub async fn event_results_list(self: &Arc<Self>) -> Result<Vec<Value>, String> {
        self.event_results_list_with_options(EventResultOptions::default())
            .await
    }

    pub async fn event_results_list_with_options(
        self: &Arc<Self>,
        options: EventResultOptions,
    ) -> Result<Vec<Value>, String> {
        self.ensure_results_ready(false).await?;
        let include = options.include.clone();
        if let Some(include) = include {
            self.collect_event_results(options, move |result, event_result| {
                include(result, event_result)
            })
            .await
        } else {
            self.collect_event_results(options, Self::default_result_include)
                .await
        }
    }

    async fn collect_event_results<F>(
        self: &Arc<Self>,
        options: EventResultOptions,
        include: F,
    ) -> Result<Vec<Value>, String>
    where
        F: Fn(Option<&Value>, &EventResult) -> bool,
    {
        let all_results = self.ordered_event_results();
        let error_results: Vec<String> = all_results
            .iter()
            .filter_map(|event_result| event_result.error.clone())
            .collect();

        if options.raise_if_any && !error_results.is_empty() {
            if error_results.len() == 1 {
                return Err(error_results[0].clone());
            }
            let event = self.inner.lock();
            return Err(format!(
                "Event {}#{} had {} handler error(s): {}",
                event.event_type,
                short_id(&event.event_id),
                error_results.len(),
                error_results.join("; ")
            ));
        }

        let values: Vec<Value> = all_results
            .iter()
            .filter(|result| {
                let value = result.result.as_ref();
                include(value, result)
            })
            .filter_map(|result| result.result.clone())
            .collect();

        if options.raise_if_none && values.is_empty() {
            let event = self.inner.lock();
            return Err(format!(
                "Expected at least one handler to return a non-null result, but none did: {}#{}",
                event.event_type,
                short_id(&event.event_id)
            ));
        }

        Ok(values)
    }

    pub(crate) fn default_result_include(
        result: Option<&Value>,
        event_result: &EventResult,
    ) -> bool {
        crate::dispatch::abxbus_default_result_include(
            event_result.status == EventResultStatus::Completed,
            result.is_some_and(|value| !value.is_null()),
            event_result.error.is_some(),
            result.is_some_and(Self::is_base_event_json),
        )
    }

    pub(crate) fn is_base_event_json(value: &Value) -> bool {
        value.as_object().is_some_and(|object| {
            object.contains_key("event_type") && object.contains_key("event_id")
        })
    }

    pub(crate) fn validate_result_value(&self, value: Value) -> Result<Value, String> {
        let schema = self.inner.lock().event_result_type.clone();
        let Some(schema) = schema else {
            return Ok(value);
        };
        if value.is_null() || Self::is_base_event_json(&value) {
            return Ok(value);
        }
        validate_json_schema_value(&schema, &schema, &value, "$")
            .map_err(|error| {
                let preview = serde_json::to_string(&value)
                    .unwrap_or_else(|_| value.to_string())
                    .chars()
                    .take(40)
                    .collect::<String>();
                format!(
                    "EventHandlerResultSchemaError: Event handler return value {preview}... did not match event_result_type: {error}"
                )
            })?;
        Ok(value)
    }

    fn ordered_event_results_from_data(event: &BaseEventData) -> Vec<&EventResult> {
        let mut results = Vec::with_capacity(event.event_results.len());
        for handler_id in &event.event_result_order {
            if let Some(event_result) = event.event_results.get(handler_id) {
                results.push(event_result);
            }
        }
        // The runtime maintains a complete order. Only a partially restored
        // event needs to find missing entries; never scan the whole order
        // for each handler in a large fan-out.
        if results.len() != event.event_results.len() {
            let known: std::collections::HashSet<_> = event.event_result_order.iter().collect();
            let ordered = results.len();
            results.extend(
                event
                    .event_results
                    .iter()
                    .filter_map(|(id, result)| (!known.contains(id)).then_some(result)),
            );
            results[ordered..].sort_by(|left, right| {
                left.handler
                    .handler_registered_at
                    .cmp(&right.handler.handler_registered_at)
                    .then_with(|| left.started_at.cmp(&right.started_at))
                    .then_with(|| left.handler.id.cmp(&right.handler.id))
            });
        }
        results
    }

    fn ordered_event_results(&self) -> Vec<EventResult> {
        let event = self.inner.lock();
        Self::ordered_event_results_from_data(&event)
            .into_iter()
            .cloned()
            .collect()
    }

    pub fn mark_started(&self) {
        let mut event = self.inner.lock();
        if event.event_status == EventStatus::Completed || event.event_completed_at.is_some() {
            return;
        }
        if event.event_started_at.is_none() {
            event.event_started_at = Some(now_iso());
        }
        event.event_status = EventStatus::Started;
    }

    pub fn mark_completed(&self) {
        self.mark_completed_without_notify();
        self.notify_completed();
    }

    // A new waiter can arrive while a middleware is persisting the terminal
    // snapshot. Delaying just the wakeup would let that waiter race the write.
    pub(crate) fn begin_completion_hooks(&self) {
        self.completion_hooks
            .store(true, std::sync::atomic::Ordering::Release);
        self.mark_completed_without_notify();
    }

    pub(crate) fn end_completion_hooks(&self) {
        self.completion_hooks
            .store(false, std::sync::atomic::Ordering::Release);
        self.notify_completed();
    }

    pub(crate) fn mark_completed_without_notify(&self) {
        let mut event = self.inner.lock();
        event.event_status = EventStatus::Completed;
        if event.event_completed_at.is_none() {
            event.event_completed_at = Some(now_iso());
        }
        if event.event_started_at.is_none() {
            event.event_started_at = event.event_completed_at.clone();
        }
    }

    #[doc(hidden)]
    pub fn should_skip_handler_execution(&self) -> bool {
        let event = self.inner.lock();
        crate::dispatch::abxbus_should_skip_handler_execution(
            event.event_status == EventStatus::Completed,
            event.event_completed_at.is_some(),
        )
    }

    pub(crate) fn notify_completed(&self) {
        self.completed.notify(usize::MAX);
        self.result_ready.notify(usize::MAX);
    }

    pub fn event_reset(&self) -> Arc<Self> {
        self.event_reset_with_options(EventResetOptions::default())
    }

    pub fn event_reset_with_options(&self, options: EventResetOptions) -> Arc<Self> {
        let mut data = self.inner.lock().clone();
        // Bridges and event_reset share this lifecycle reset path so redispatch semantics stay aligned.
        if options.ids {
            data.event_id = uuid_v7_string();
            data.event_path.clear();
            data.event_parent_id = None;
            data.event_emitted_by_handler_id = None;
            data.event_blocks_parent_completion = false;
        }
        if options.status {
            data.event_status = EventStatus::Pending;
            data.event_completed_at = None;
        }
        if options.timestamps {
            data.event_started_at = None;
            data.event_completed_at = None;
        }
        data.event_pending_bus_count = 0;
        if options.results {
            data.event_results.clear();
            data.event_result_order.clear();
        } else if options.ids {
            let event_id = data.event_id.clone();
            for result in data.event_results.values_mut() {
                result.event_id = event_id.clone();
            }
        }
        Arc::new(Self {
            inner: Mutex::new(data),
            completed: Event::new(),
            completion_hooks: Default::default(),
            result_ready: Event::new(),
            parent_deadline: Default::default(),
            first_snapshot: Default::default(),
            handle: Default::default(),
            integer_fields: Default::default(),
            dispatch_context: Default::default(),
            #[cfg(all(unix, feature = "tachyon"))]
            shared_handle: Default::default(),
            buses: Default::default(),
        })
    }

    // An invocation needs the event payload and execution options, not a
    // clone of the entire result map for every sibling handler.
    pub fn to_invocation_json(&self) -> Value {
        Self::snapshot_fields(&self.inner.lock(), None)
    }

    // Serializing BaseEventData first would allocate every handler result
    // twice: once in HashMap order, then again in registration order. Build
    // the shared fields once and leave results out of invocation payloads.
    fn snapshot_fields(data: &BaseEventData, results: Option<Value>) -> Value {
        let mut value = serde_json::json!({
            "event_type": data.event_type,
            "event_version": data.event_version,
            "event_timeout": data.event_timeout,
            "event_slow_timeout": data.event_slow_timeout,
            "event_concurrency": data.event_concurrency,
            "event_handler_timeout": data.event_handler_timeout,
            "event_handler_slow_timeout": data.event_handler_slow_timeout,
            "event_ttl": data.event_ttl,
            "event_result_ttl": data.event_result_ttl,
            "event_handler_concurrency": data.event_handler_concurrency,
            "event_handler_completion": data.event_handler_completion,
            "event_blocks_parent_completion": data.event_blocks_parent_completion,
            "event_result_type": data.event_result_type,
            "event_id": data.event_id,
            "event_path": data.event_path,
            "event_parent_id": data.event_parent_id,
            "event_emitted_by_handler_id": data.event_emitted_by_handler_id,
            "event_pending_bus_count": data.event_pending_bus_count,
            "event_created_at": data.event_created_at,
            "event_status": data.event_status,
            "event_started_at": data.event_started_at,
            "event_completed_at": data.event_completed_at,
        });
        let fields = value.as_object_mut().unwrap();
        if let Some(results) = results {
            fields.insert("event_results".to_owned(), results);
        }
        for (key, item) in &data.event_extra_payload {
            fields.insert(key.clone(), item.clone());
        }
        value
    }

    pub fn to_json_value(&self) -> Value {
        self.snapshot(false)
    }

    #[doc(hidden)]
    pub fn snapshot(&self, include_result_metadata: bool) -> Value {
        Self::snapshot_locked(&self.inner.lock(), include_result_metadata)
    }

    #[doc(hidden)]
    pub fn watch_first_result(&self) -> Arc<std::sync::OnceLock<Value>> {
        let event = self.inner.lock();
        let mut slot = self.first_snapshot.get_or_init(Default::default).lock();
        if let Some(waiter) = slot.upgrade() {
            return waiter;
        }
        let waiter = Arc::new(std::sync::OnceLock::new());
        if event
            .event_results
            .values()
            .any(|r| Self::default_result_include(r.result.as_ref(), r))
        {
            waiter.get_or_init(|| Self::snapshot_locked(&event, true));
        } else {
            *slot = Arc::downgrade(&waiter);
        }
        waiter
    }

    pub(crate) fn capture_first_result(&self, event: &BaseEventData) {
        // Serializing after waking the waiter races cancellation of parallel
        // handlers. Detach the slot now so later waits see the current state.
        if let Some(slot) = self.first_snapshot.get() {
            if let Some(waiter) = std::mem::take(&mut *slot.lock()).upgrade() {
                waiter.get_or_init(|| Self::snapshot_locked(event, true));
            }
        }
    }

    fn snapshot_locked(event: &BaseEventData, include_result_metadata: bool) -> Value {
        let results = (!event.event_results.is_empty()).then(|| {
            let results = Self::ordered_event_results_from_data(event)
                .into_iter()
                .map(|result| {
                    let mut value = result.to_flat_json_value();
                    if include_result_metadata {
                        value["timeout"] = serde_json::json!(result.timeout);
                        if result.handler_timeout_expired {
                            value["handler_timeout_expired"] = Value::Bool(true);
                        }
                    }
                    if include_result_metadata && !value["result"].is_null() {
                        if let Some(kind) = &result.result_type {
                            value["result_type"] = kind.clone();
                        }
                    }
                    (result.handler.id.clone(), value)
                })
                .collect();
            Value::Object(results)
        });
        let mut value = Self::snapshot_fields(event, results);
        if let Some(schema) = value.get_mut("event_result_type") {
            *schema = normalize_json_schema(schema.take());
        }
        value
    }

    pub fn to_json_value_with_mode(&self, mode: &str) -> Result<Value, String> {
        match mode {
            "flat" => Ok(Value::Object(self.event_flat())),
            "data" => Ok(Value::Object(self.event_payload())),
            "metadata" => Ok(Value::Object(self.event_metadata())),
            "tidy" => self.event_tidy().map(Value::Object),
            other => Err(format!("Unsupported event json mode: {other}")),
        }
    }

    pub fn event_flat(&self) -> Map<String, Value> {
        match self.to_json_value() {
            Value::Object(object) => object,
            _ => Map::new(),
        }
    }

    pub fn event_payload(&self) -> Map<String, Value> {
        self.inner
            .lock()
            .event_extra_payload
            .iter()
            .filter(|(key, _)| !key.starts_with("event_"))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }

    pub fn event_metadata(&self) -> Map<String, Value> {
        self.event_flat()
            .into_iter()
            .filter(|(key, _)| key.starts_with("event_"))
            .collect()
    }

    pub fn event_tidy(&self) -> Result<Map<String, Value>, String> {
        let mut payload = self.event_payload();
        if payload.contains_key("metadata") {
            return Err("event_tidy() cannot replace an existing metadata payload".into());
        }
        payload.insert("metadata".to_string(), Value::Object(self.event_metadata()));
        Ok(payload)
    }

    pub fn event_errors(&self) -> Vec<String> {
        self.inner
            .lock()
            .event_results
            .values()
            .filter_map(|result| result.error.clone())
            .collect()
    }

    // Publishing a value is distinct from returning from the handler. Keep
    // its interrupt listener until the invocation has actually finished.
    #[doc(hidden)]
    pub fn publish_result(&self, handler_id: &str, result: Value) -> Result<(), String> {
        let value = self.validate_result_value(result)?;
        let mut event = self.inner.lock();
        let current = event
            .event_results
            .get_mut(handler_id)
            .filter(|current| current.invocation_active())
            .ok_or("stale invocation")?;
        current.update(None, Some(Some(value)), None);
        if Self::default_result_include(current.result.as_ref(), current) {
            self.capture_first_result(&event);
        }
        drop(event);
        self.result_ready.notify(usize::MAX);
        Ok(())
    }

    pub fn event_result_update(
        &self,
        handler: &EventHandler,
        status: Option<EventResultStatus>,
        result: Option<Option<Value>>,
        error: Option<Option<String>>,
        timeout: Option<Option<f64>>,
    ) -> EventResult {
        let mut event = self.inner.lock();
        let handler_id = handler.id.clone();
        let event_id = event.event_id.clone();
        let initial_status = status.unwrap_or(EventResultStatus::Pending);
        let initial_timeout = timeout.unwrap_or(event.event_timeout);
        if !event.event_result_order.contains(&handler_id) {
            event.event_result_order.push(handler_id.clone());
        }

        let (updated, updated_status, updated_started_at) = {
            let event_result = event.event_results.entry(handler_id).or_insert_with(|| {
                EventResult::construct_pending_handler_result(
                    event_id,
                    handler.clone(),
                    initial_status,
                    initial_timeout,
                )
            });
            event_result.handler = handler.clone();
            event_result.update(status, result, error);
            if let Some(timeout) = timeout {
                event_result.timeout = timeout;
            }
            (
                event_result.clone(),
                event_result.status,
                event_result.started_at.clone(),
            )
        };

        if updated_status == EventResultStatus::Started {
            if let Some(started_at) = updated_started_at {
                if event.event_started_at.is_none() {
                    event.event_started_at = Some(started_at);
                }
                event.event_status = EventStatus::Started;
            }
        }
        if matches!(
            updated_status,
            EventResultStatus::Pending | EventResultStatus::Started
        ) {
            event.event_completed_at = None;
        }
        drop(event);
        if Self::default_result_include(updated.result.as_ref(), &updated) {
            self.result_ready.notify(usize::MAX);
        }
        updated
    }

    pub fn from_json_value(value: Value) -> Arc<Self> {
        Self::try_from_json_value(value).unwrap_or_else(|error| panic!("{error}"))
    }

    pub(crate) fn try_from_json_value(mut value: Value) -> Result<Arc<Self>, String> {
        let mut event_result_order = Vec::new();
        if let Value::Object(ref mut object) = value {
            normalize_event_json_object(object);
            if !object.contains_key("event_version") {
                object.insert(
                    "event_version".to_string(),
                    Value::String("0.0.1".to_string()),
                );
            }
            for key in [
                "event_timeout",
                "event_slow_timeout",
                "event_concurrency",
                "event_handler_timeout",
                "event_handler_slow_timeout",
                "event_ttl",
                "event_result_ttl",
                "event_handler_concurrency",
                "event_handler_completion",
                "event_result_type",
                "event_parent_id",
                "event_emitted_by_handler_id",
                "event_started_at",
                "event_completed_at",
            ] {
                if !object.contains_key(key) {
                    object.insert(key.to_string(), Value::Null);
                }
            }
            if !object.contains_key("event_blocks_parent_completion") {
                object.insert(
                    "event_blocks_parent_completion".to_string(),
                    Value::Bool(false),
                );
            }
            if !object.contains_key("event_path") {
                object.insert("event_path".to_string(), Value::Array(Vec::new()));
            }
            if !object.contains_key("event_pending_bus_count") {
                object.insert("event_pending_bus_count".to_string(), Value::from(0));
            }
            if !object.contains_key("event_status") {
                object.insert(
                    "event_status".to_string(),
                    Value::String("pending".to_string()),
                );
            }
            if let Some(schema) = object.get_mut("event_result_type") {
                *schema = normalize_json_schema(schema.take());
            }

            if let Some(Value::Array(raw_results)) = object.get("event_results").cloned() {
                let fallback_event_id = object
                    .get("event_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let fallback_event_type = object
                    .get("event_type")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let fallback_event_created_at = object
                    .get("event_created_at")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let mut normalized_results = Map::new();
                for raw_result in raw_results {
                    let Some(result) = EventResult::from_flat_json_value(
                        raw_result,
                        &fallback_event_id,
                        &fallback_event_type,
                        &fallback_event_created_at,
                    ) else {
                        continue;
                    };
                    event_result_order.push(result.handler.id.clone());
                    normalized_results.insert(
                        result.handler.id.clone(),
                        serde_json::to_value(result).map_err(|error| {
                            format!("event result serialization failed: {error:?}")
                        })?,
                    );
                }
                object.insert(
                    "event_results".to_string(),
                    Value::Object(normalized_results),
                );
            } else if let Some(Value::Object(raw_results)) = object.get("event_results").cloned() {
                let mut normalized_results = Map::new();
                for (handler_id, raw_result) in raw_results {
                    let resolved_handler_id = raw_result
                        .as_object()
                        .and_then(|result| result.get("handler_id"))
                        .and_then(Value::as_str)
                        .map(ToString::to_string)
                        .unwrap_or(handler_id);
                    normalized_results.insert(resolved_handler_id, raw_result);
                }
                object.insert(
                    "event_results".to_string(),
                    Value::Object(normalized_results),
                );
            } else if !object.contains_key("event_results") {
                object.insert("event_results".to_string(), Value::Object(Map::new()));
            }
        }

        let mut parsed: BaseEventData = serde_json::from_value(value)
            .map_err(|error| format!("invalid base_event json: {error:?}"))?;
        validate_optional_seconds_at_least_minus_one("event_ttl", parsed.event_ttl)?;
        validate_optional_seconds_at_least_minus_one("event_result_ttl", parsed.event_result_ttl)?;
        parsed.event_result_order = event_result_order
            .into_iter()
            .filter(|handler_id| parsed.event_results.contains_key(handler_id))
            .collect();
        if parsed.event_result_order.len() != parsed.event_results.len() {
            parsed.event_result_order = Self::ordered_event_results_from_data(&parsed)
                .into_iter()
                .map(|result| result.handler.id.clone())
                .collect();
        }
        Ok(Arc::new(Self {
            inner: Mutex::new(parsed),
            completed: Event::new(),
            completion_hooks: Default::default(),
            result_ready: Event::new(),
            parent_deadline: Default::default(),
            first_snapshot: Default::default(),
            handle: Default::default(),
            integer_fields: Default::default(),
            dispatch_context: Default::default(),
            #[cfg(all(unix, feature = "tachyon"))]
            shared_handle: Default::default(),
            buses: Default::default(),
        }))
    }
}
