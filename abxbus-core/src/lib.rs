//! The native abxbus runtime is the only scheduler. A session owns its
//! registrations, references to emitted events, and outstanding invocations.
pub use abxbus;
mod ffi;
#[cfg(all(unix, feature = "node"))]
mod node;
pub use abxbus::protocol;
mod session;
#[cfg(all(unix, feature = "tachyon"))]
pub mod tachyon;
pub use session::{Core, EventStore, InMemoryStore, Session};

use protocol::{CoreToHostMessage, HostToCoreMessage};
use std::sync::Arc;

fn reply_pool() -> &'static futures::executor::ThreadPool {
    static POOL: std::sync::OnceLock<futures::executor::ThreadPool> = std::sync::OnceLock::new();
    POOL.get_or_init(|| futures::executor::ThreadPool::new().expect("reply pool"))
}

#[cfg(feature = "python")]
#[pyo3::pymodule]
mod _core {
    use pyo3::class::gc::{PyTraverseError, PyVisit};
    use pyo3::prelude::*;
    use pyo3::types::{PySet, PyTuple, PyWeakrefMethods, PyWeakrefReference};

    // The public Python sets are the actual storage. Code holding references
    // to them observes the same transitions as the native runner.
    #[pyclass]
    struct Runloop {
        state: abxbus::dispatch::Runloop,
        deadlines: abxbus::dispatch::TTLDeadlines,
        ttl: abxbus::dispatch::TTLBackfillPolicy,
        history_changes: usize,
        // A dequeued event waiting for a serial permit can be claimed by
        // its parent. Once middleware runs it is no longer reentrant, even
        // if no result exists. The awaiting step keeps the object alive.
        waiting_for_lock: std::collections::HashSet<usize>,
        // Only observers of an already-running serial event need a
        // handoff. Never pause a bus for unrelated or parallel work.
        observers:
            std::collections::HashMap<usize, (abxbus::dispatch::RunloopPauses, Option<Py<PyAny>>)>,
        #[pyo3(get)]
        in_flight: Py<PySet>,
        #[pyo3(get)]
        processing: Py<PySet>,
        #[pyo3(get)]
        parallel_tasks: Py<PySet>,
        #[pyo3(get)]
        middleware_tasks: Py<PySet>,
        #[pyo3(get)]
        find_waiters: Py<PySet>,
    }

    #[pymethods]
    impl Runloop {
        #[new]
        fn new(py: Python<'_>) -> PyResult<Self> {
            Ok(Self {
                state: Default::default(),
                deadlines: Default::default(),
                ttl: Default::default(),
                history_changes: 0,
                waiting_for_lock: Default::default(),
                observers: Default::default(),
                in_flight: PySet::empty(py)?.unbind(),
                processing: PySet::empty(py)?.unbind(),
                parallel_tasks: PySet::empty(py)?.unbind(),
                middleware_tasks: PySet::empty(py)?.unbind(),
                find_waiters: PySet::empty(py)?.unbind(),
            })
        }

        fn notify_find_waiters(&self, event: &Bound<'_, PyAny>, kind: &str) -> PyResult<()> {
            let py = event.py();
            for waiter in self.find_waiters.bind(py).iter() {
                let pattern: String = waiter.getattr(pyo3::intern!(py, "event_key"))?.extract()?;
                if abxbus::dispatch::matches_pattern(pattern.as_bytes(), kind.as_bytes()) {
                    waiter
                        .getattr(pyo3::intern!(py, "events"))?
                        .call_method1(pyo3::intern!(py, "put_nowait"), (event,))?;
                }
            }
            Ok(())
        }

        #[pyo3(signature = (limit, drop, size, changed, drained))]
        fn trim_history(
            &mut self,
            limit: Option<isize>,
            drop: bool,
            size: usize,
            changed: bool,
            drained: bool,
        ) -> bool {
            let Some(limit) = limit else { return false };
            self.history_changes += usize::from(changed);
            // During a pending flood, an ancestry walk per event would be
            // quadratic. Flush the final partial batch when the bus drains.
            let trim = limit == 0
                || (limit > 0
                    && drop
                    && size > limit as usize
                    && self.history_changes > 0
                    && (drained || self.history_changes >= size / 10));
            if trim {
                self.history_changes = 0;
            }
            trim
        }
        #[pyo3(signature = (event, result))]
        fn ttl_changed(&mut self, event: Option<f64>, result: Option<f64>) -> bool {
            self.ttl.changed(event, result)
        }
        fn has_deadlines(&self) -> bool {
            !self.deadlines.is_empty()
        }
        fn track_ttl(&mut self, id: &str, deadline: f64) {
            self.deadlines.schedule(id.as_bytes(), deadline);
        }
        fn untrack_ttl(&mut self, id: &str) {
            self.deadlines.cancel(id.as_bytes());
        }
        fn pop_due(&mut self, now: f64) -> Option<String> {
            self.deadlines
                .pop_due(now)
                .map(|id| String::from_utf8(id).unwrap())
        }
        fn clear_ttl(&mut self) {
            self.deadlines.clear();
        }
        fn start(&mut self) -> bool {
            self.state.start()
        }
        fn stop(&mut self) {
            self.state.stop();
        }
        fn destroy(&mut self) {
            self.state.destroy();
        }
        #[getter]
        fn running(&self) -> bool {
            self.state.running()
        }
        #[getter]
        fn destroyed(&self) -> bool {
            self.state.destroyed()
        }

        fn enqueue(
            &self,
            bus: &Bound<'_, PyAny>,
            event: &Bound<'_, PyAny>,
            queue: &Bound<'_, PyAny>,
            history: &Bound<'_, PyAny>,
            parallel: bool,
        ) -> PyResult<bool> {
            let py = event.py();
            let id = event.getattr(pyo3::intern!(py, "event_id"))?;
            // QueueFull must not leave a history entry or wake a finder.
            // asyncio schedules its getters for a later turn, so ownership
            // and history are visible before any consumer can take the item.
            queue.call_method1(pyo3::intern!(py, "put_nowait"), (event,))?;
            attach_bus(event, bus)?;
            history.set_item(&id, event)?;
            self.in_flight.bind(py).add(id)?;
            // A late forward can unblock an active now() on another bus.
            let changed = event.getattr(pyo3::intern!(py, "_event_results_changed_signal"))?;
            if !changed.is_none() {
                changed.call_method0(pyo3::intern!(py, "set"))?;
            }
            if !self.find_waiters.bind(py).is_empty() {
                let kind = event.getattr(pyo3::intern!(py, "event_type"))?;
                self.notify_find_waiters(event, kind.extract()?)?;
            }
            // An idle consumer can launch the head itself. Only a child
            // behind other work needs a separate wakeup to avoid blocking.
            Ok(parallel
                && (!self.processing.bind(py).is_empty()
                    || queue
                        .call_method0(pyo3::intern!(py, "qsize"))?
                        .extract::<usize>()?
                        > 1))
        }
        fn begin(&mut self, event: &Bound<'_, PyAny>) -> PyResult<()> {
            let py = event.py();
            self.processing
                .bind(py)
                .add(event.getattr(pyo3::intern!(py, "event_id"))?)?;
            self.waiting_for_lock.insert(event.as_ptr() as usize);
            Ok(())
        }
        fn begin_event(&mut self, event: &Bound<'_, PyAny>) -> PyResult<Option<bool>> {
            // A transferred claim is finalized by now(). A completed item
            // still owned by the runner requires bookkeeping but no callback.
            if !self.waiting_for_lock.remove(&(event.as_ptr() as usize)) {
                return Ok(None);
            }
            Ok(Some(!event_is_complete(event)?))
        }
        #[pyo3(signature = (event, queue, claimed))]
        fn end_step(
            &mut self,
            event: &Bound<'_, PyAny>,
            queue: &Bound<'_, PyAny>,
            claimed: Option<bool>,
        ) -> PyResult<bool> {
            // Cancellation while acquiring the permit is different from
            // cancellation inside a callback. Only the former can be replayed,
            // and only if a reentrant now() hasn't already taken ownership.
            let waiting = self.waiting_for_lock.remove(&(event.as_ptr() as usize));
            let py = event.py();
            if !queue.is_none() {
                if waiting && self.running() && !event_is_complete(event)? {
                    self.processing
                        .bind(py)
                        .discard(event.getattr(pyo3::intern!(py, "event_id"))?)?;
                    // Restore the original entry, not a new put(): asyncio
                    // still counts this item and later emits must follow it.
                    queue
                        .getattr("_queue")?
                        .cast::<PendingEventQueue>()?
                        .borrow_mut()
                        .0
                        .enqueue(event.clone().unbind(), true);
                    queue.call_method1("_wakeup_next", (queue.getattr("_getters")?,))?;
                    return Ok(false);
                }
                queue.call_method0(pyo3::intern!(py, "task_done"))?;
            }
            Ok(waiting || claimed.is_some())
        }
        fn handoff<'py>(
            &mut self,
            event: &Bound<'py, PyAny>,
            signal_factory: &Bound<'py, PyAny>,
        ) -> PyResult<Option<Bound<'py, PyAny>>> {
            let Some((_, signal)) = self.observers.get_mut(&(event.as_ptr() as usize)) else {
                return Ok(None);
            };
            // An unfinished forwarded event may still depend on queued
            // work. Only the final completion yields to its awaiters.
            if !event_is_complete(event)? {
                return Ok(None);
            }
            let wake = signal_factory.call0()?;
            *signal = Some(wake.clone().unbind());
            Ok(Some(wake))
        }
        fn claim_parallel(
            &self,
            event: &Bound<'_, PyAny>,
            queue: &Bound<'_, PyAny>,
            dequeued: bool,
        ) -> PyResult<bool> {
            let py = event.py();
            if !dequeued {
                if queue.is_none() {
                    return Ok(false);
                }
                let native = queue.getattr(pyo3::intern!(py, "_queue"))?;
                let mut queue = native.cast::<PendingEventQueue>()?.borrow_mut();
                // asyncio runs deferred callbacks in FIFO order. Prefer
                // the head on a burst and the tail behind a serial backlog.
                // now() or the main consumer may have already taken it.
                let found = if queue.0.get(0).is_some_and(|item| item.is(event)) {
                    queue.0.next_event()
                } else {
                    queue.0.take_last(|item| item.is(event))
                };
                if found.is_none() {
                    return Ok(false);
                }
            }
            self.processing
                .bind(py)
                .add(event.getattr(pyo3::intern!(py, "event_id"))?)?;
            Ok(true)
        }
        fn complete(&self, id: &Bound<'_, PyAny>) -> PyResult<()> {
            self.in_flight.bind(id.py()).discard(id)?;
            Ok(())
        }
        fn finish(&self, id: &Bound<'_, PyAny>) -> PyResult<()> {
            self.processing.bind(id.py()).discard(id)?;
            self.complete(id)
        }
        fn active(&self, py: Python<'_>) -> bool {
            !self.in_flight.bind(py).is_empty()
                || !self.processing.bind(py).is_empty()
                || !self.parallel_tasks.bind(py).is_empty()
                || !self.middleware_tasks.bind(py).is_empty()
        }
        fn notify_idle(
            &self,
            queue: &Bound<'_, PyAny>,
            signal: &Bound<'_, PyAny>,
        ) -> PyResult<bool> {
            // A queue jump can consume the last item before the handler
            // finishes. Only publish idle once its callbacks have drained.
            let py = queue.py();
            if signal.is_none()
                || queue.is_none()
                || self.active(py)
                || !queue
                    .call_method0(pyo3::intern!(py, "empty"))?
                    .is_truthy()?
            {
                return Ok(false);
            }
            signal.call_method0(pyo3::intern!(py, "set"))?;
            Ok(true)
        }
        fn clear(&mut self, py: Python<'_>) {
            self.waiting_for_lock.clear();
            self.observers.clear();
            self.in_flight.bind(py).clear();
            self.processing.bind(py).clear()
        }
        fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
            for (_, wake) in self.observers.values() {
                visit.call(wake)?;
            }
            visit.call(&self.in_flight)?;
            visit.call(&self.find_waiters)?;
            visit.call(&self.parallel_tasks)?;
            visit.call(&self.middleware_tasks)?;
            visit.call(&self.processing)
        }
    }

    #[cfg(all(unix, feature = "tachyon"))]
    #[pyclass(frozen)]
    struct TachyonTransport {
        transport: crate::tachyon::TachyonTransport,
        handles: Py<PyAny>,
        contexts: Py<pyo3::types::PyDict>,
    }

    #[cfg(all(unix, feature = "tachyon"))]
    #[pymethods]
    impl TachyonTransport {
        #[new]
        fn new(py: Python<'_>, path: String) -> PyResult<Self> {
            let transport =
                py.detach(|| crate::tachyon::TachyonTransport::connect(path.as_ref()))?;
            // A result can expire on a forwarding target different from
            // the emitter. Resolve the daemon's opaque handle in this
            // interpreter, without retaining events or their histories.
            let module = py.import("abxbus._core")?;
            let handles = if module.hasattr("_event_handles")? {
                module.getattr("_event_handles")?
            } else {
                let refs = py
                    .import("weakref")?
                    .getattr("WeakValueDictionary")?
                    .call0()?;
                module.setattr("_event_handles", &refs)?;
                refs
            }
            .unbind();
            Ok(Self {
                transport,
                handles,
                contexts: pyo3::types::PyDict::new(py).unbind(),
            })
        }

        // ContextVar tokens (including OpenTelemetry's) can only be reset
        // in the identical Context that attached them. The daemon orders
        // start, invocation and completion; siblings have distinct result IDs.
        fn handler_context(
            &self,
            py: Python<'_>,
            result_id: &str,
            status: &str,
            context: Py<PyAny>,
        ) -> PyResult<Py<PyAny>> {
            let contexts = self.contexts.bind(py);
            if status == "started" {
                contexts.set_item(result_id, &context)?;
            } else if let Some(active) = contexts.get_item(result_id)? {
                if status == "completed" {
                    contexts.del_item(result_id)?;
                }
                return Ok(active.unbind());
            }
            Ok(context)
        }

        fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
            visit.call(&self.handles)?;
            visit.call(&self.contexts)
        }

        // Only a handle returned by the daemon can identify a live object.
        // No ID lookup or history membership is inferred from Python objects.
        fn bind_event(&self, py: Python<'_>, handle: &str, event: Py<PyAny>) -> PyResult<()> {
            self.handles.bind(py).set_item(handle, event)
        }

        fn resolve_event(&self, py: Python<'_>, handle: &str) -> PyResult<Py<PyAny>> {
            Ok(self
                .handles
                .bind(py)
                .call_method1("get", (handle,))?
                .unbind())
        }

        fn request(&self, py: Python<'_>, request: &[u8]) -> PyResult<Vec<u8>> {
            use crate::Transport;
            let operation = serde_json::from_slice(request)
                .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
            py.detach(|| {
                self.transport
                    .request(operation)
                    .and_then(|reply| serde_json::to_vec(&reply).map_err(|e| e.to_string()))
            })
            .map_err(pyo3::exceptions::PyRuntimeError::new_err)
        }

        // The loop that owns the event is the only one that may request
        // active dispatch. A foreign waiter can still observe completion.
        fn await_event(
            &self,
            py: Python<'_>,
            task: &Bound<'_, PyAny>,
            event_loop: &Bound<'_, PyAny>,
            immediate: bool,
            first: bool,
        ) -> PyResult<(bool, Option<String>)> {
            let active = immediate
                && (task.is_none()
                    || task
                        .call_method0(pyo3::intern!(py, "get_loop"))?
                        .is(event_loop));
            Ok((active, (active || first).then(abxbus::id::uuid_v7_string)))
        }

        fn delivered(&self, py: Python<'_>, waiter_id: String) {
            // Submit in order without yielding the calling task or waiting
            // for a round trip. Closing a session also releases all tokens.
            py.detach(|| {
                drop(self.transport.request_async(
                    abxbus::protocol::HostToCoreMessage::ReleaseWaiter { waiter_id },
                ))
            });
        }

        fn request_async(
            &self,
            py: Python<'_>,
            request: &[u8],
            callback: Py<PyAny>,
        ) -> PyResult<()> {
            use pyo3::exceptions::PyValueError;
            let operation = serde_json::from_slice(request)
                .map_err(|e| PyValueError::new_err(e.to_string()))?;
            // Submit before returning so the next sync operation cannot
            // overtake this one. Never occupy a Python executor thread per
            // wait: a full executor would deadlock on nested handler calls.
            let reply = py.detach(|| self.transport.request_async(operation));
            crate::reply_pool().spawn_ok(async move {
                let value = reply
                    .await
                    .and_then(|reply| serde_json::to_vec(&reply).map_err(|e| e.to_string()));
                let _ = Python::try_attach(|py| {
                    let args = match value {
                        Ok(bytes) => (Some(bytes), None),
                        Err(error) => (None, Some(error)),
                    };
                    if let Err(error) = callback.call1(py, args) {
                        error.write_unraisable(py, Some(callback.bind(py)));
                    }
                });
            });
            Ok(())
        }
    }

    #[pyfunction]
    fn history_removals<'py>(
        history: &Bound<'py, pyo3::types::PyDict>,
        retained: &Bound<'py, pyo3::types::PyDict>,
        limit: usize,
    ) -> PyResult<Vec<Bound<'py, PyAny>>> {
        let py = history.py();
        let entries: Vec<_> = history.iter().collect();
        let complete = pyo3::intern!(py, "completed");
        let status = pyo3::intern!(py, "event_status");
        let parent_key = pyo3::intern!(py, "event_parent_id");
        // Resolve only actual parent links. Most histories are flat, so
        // allocating a second index of every ID on every trim is wasteful.
        let mut positions = None;
        let mut eligible = Vec::with_capacity(entries.len());
        let mut parents = Vec::with_capacity(entries.len());
        for (id, event) in &entries {
            eligible.push(
                event.getattr(status)?.eq(complete)? && (limit == 0 || !retained.contains(id)?),
            );
            let mut parent = None;
            if limit > 0 {
                let value = event.getattr(parent_key)?;
                if !value.is_none() {
                    if positions.is_none() {
                        let index = pyo3::types::PyDict::new(py);
                        for (i, (key, _)) in entries.iter().enumerate() {
                            index.set_item(key, i)?;
                        }
                        positions = Some(index);
                    }
                    if let Some(index) = &positions {
                        parent = index
                            .get_item(value)?
                            .map(|i| i.extract::<usize>())
                            .transpose()?;
                    }
                }
            }
            parents.push(parent);
        }
        let removed = abxbus::dispatch::history_removals(&parents, limit, |i| eligible[i]);
        Ok(removed.into_iter().map(|i| entries[i].0.clone()).collect())
    }

    #[pyfunction]
    fn mark_awaited_child(
        event: &Bound<'_, PyAny>,
        parent: &Bound<'_, PyAny>,
        handler_id: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let Some(result) = parent
            .getattr("event_results")?
            .cast::<pyo3::types::PyDict>()?
            .get_item(handler_id)?
        else {
            return Ok(());
        };
        let id = event.getattr("event_id")?;
        let parent_id = parent.getattr("event_id")?;
        let mut linked = false;
        for child in result.getattr("event_children")?.try_iter()? {
            if child?.getattr("event_id")?.eq(&id)? {
                linked = true;
                break;
            }
        }
        if abxbus::dispatch::abxbus_blocks_parent_completion(
            id.eq(&parent_id)?,
            event.getattr("event_parent_id")?.eq(&parent_id)?,
            event
                .getattr("event_emitted_by_handler_id")?
                .eq(handler_id)?,
            linked,
        ) {
            event.setattr("event_blocks_parent_completion", true)?;
        }
        Ok(())
    }

    #[pyfunction]
    fn history_full(history: &Bound<'_, PyAny>) -> PyResult<bool> {
        let py = history.py();
        let limit = history.getattr(pyo3::intern!(py, "max_history_size"))?;
        Ok(abxbus::dispatch::history_full(
            history.len()?,
            limit.extract::<Option<f64>>()?.unwrap_or_default().ceil() as usize,
            history
                .getattr(pyo3::intern!(py, "max_history_drop"))?
                .is_truthy()?,
        ))
    }

    #[pyfunction]
    fn should_skip_handler_execution(completed: bool, stamped: bool) -> bool {
        abxbus::dispatch::abxbus_should_skip_handler_execution(completed, stamped)
    }

    #[pyfunction]
    fn attach_bus(event: &Bound<'_, PyAny>, bus: &Bound<'_, PyAny>) -> PyResult<()> {
        // Only accepting a live event creates an attachment. The immutable
        // tuple can be shared by a shallow copy without mutating its source.
        let py = event.py();
        let key = pyo3::intern!(py, "_event_buses");
        let previous = event.getattr(key)?;
        let refs = previous.cast::<PyTuple>()?;
        let owner = PyWeakrefReference::new(bus)?;
        if !refs.is_empty() && refs.iter().any(|r| r.is(&owner)) {
            return Ok(());
        }
        event.setattr(key, refs.add(PyTuple::new(py, [owner])?)?)
    }

    fn attached_bus<'py>(
        item: &Bound<'py, PyAny>,
        event: &Bound<'py, PyAny>,
        id: &Bound<'py, PyAny>,
    ) -> PyResult<Option<Bound<'py, PyAny>>> {
        let py = event.py();
        let Some(bus) = item.cast::<PyWeakrefReference>()?.upgrade() else {
            return Ok(None);
        };
        // A shallow model_copy inherits both the ID and the tuple of weak
        // references. Only the accepted object can claim or settle this ID.
        if bus.getattr(pyo3::intern!(py, "_destroyed"))?.is_truthy()?
            || !bus
                .getattr(pyo3::intern!(py, "event_history"))?
                .cast::<pyo3::types::PyDict>()?
                .get_item(id)?
                .is_some_and(|entry| entry.is(event))
        {
            return Ok(None);
        }
        Ok(Some(bus))
    }

    fn buses_on_path<'py>(
        event: &Bound<'py, PyAny>,
        id: &Bound<'py, PyAny>,
    ) -> PyResult<Vec<Bound<'py, PyAny>>> {
        let refs = event.getattr(pyo3::intern!(event.py(), "_event_buses"))?;
        let refs = refs.cast::<PyTuple>()?;
        let mut owners = Vec::with_capacity(refs.len());
        for item in refs.iter() {
            if let Some(bus) = attached_bus(&item, event, id)? {
                owners.push(bus);
            }
        }
        Ok(owners)
    }

    #[pyfunction]
    fn track_event_ttl(event: &Bound<'_, PyAny>) -> PyResult<()> {
        let py = event.py();
        let id = event.getattr(pyo3::intern!(py, "event_id"))?;
        for owner in buses_on_path(event, &id)? {
            owner.call_method1(pyo3::intern!(py, "_track_event_ttl_deadline"), (event,))?;
        }
        Ok(())
    }

    fn mark_event_complete_on_all_buses(event: &Bound<'_, PyAny>) -> PyResult<()> {
        let py = event.py();
        let id = event.getattr(pyo3::intern!(py, "event_id"))?;
        for owner in buses_on_path(event, &id)? {
            let state = owner.getattr(pyo3::intern!(py, "_runloop"))?;
            let runner = state.cast::<Runloop>()?;
            runner.borrow().complete(&id)?;
            let history = owner.getattr(pyo3::intern!(py, "event_history"))?;
            if history
                .getattr(pyo3::intern!(py, "max_history_size"))?
                .eq(0)?
            {
                history.call_method1("remove_event", (&id,))?;
                runner.borrow_mut().untrack_ttl(id.extract()?);
            } else {
                owner.call_method1(pyo3::intern!(py, "_track_event_ttl_deadline"), (event,))?;
            }
        }
        Ok(())
    }

    #[pyclass]
    #[derive(Default)]
    struct ParentCompletion(std::collections::HashSet<String>);

    #[pymethods]
    impl ParentCompletion {
        #[new]
        fn new() -> Self {
            Self::default()
        }

        fn advance<'py>(
            &mut self,
            child: &Bound<'py, PyAny>,
            bus: &Bound<'py, PyAny>,
            completed: &Bound<'py, PyAny>,
        ) -> PyResult<Option<(Bound<'py, PyAny>, Bound<'py, PyAny>)>> {
            let py = bus.py();
            let mut current = child.clone();
            // The next ancestor may change during an async completion hook.
            // Stop at each notification and resume from the live event.
            loop {
                let id = current.getattr(pyo3::intern!(py, "event_parent_id"))?;
                if !id.is_truthy()? || !self.0.insert(id.extract()?) {
                    return Ok(None);
                }
                let mut found = false;
                for owner in bus.get_type().getattr("all_instances")?.try_iter()? {
                    let owner = owner?;
                    if !owner.is_truthy()? {
                        continue;
                    }
                    let history = owner.getattr(pyo3::intern!(py, "event_history"))?;
                    if !history.contains(&id)? {
                        continue;
                    }
                    current = history.get_item(&id)?;
                    if !current
                        .getattr(pyo3::intern!(py, "event_status"))?
                        .eq(completed)?
                        && mark_completed(&current, Some(&owner), completed)?
                    {
                        return Ok(Some((owner, current)));
                    }
                    found = true;
                    break;
                }
                if !found {
                    return Ok(None);
                }
            }
        }
    }

    #[pyfunction]
    fn finalize_local_event_processing<'py>(
        event: &Bound<'py, PyAny>,
        bus: &Bound<'py, PyAny>,
        completed: &Bound<'py, PyAny>,
    ) -> PyResult<Vec<Bound<'py, PyAny>>> {
        let py = event.py();
        let id = event.getattr(pyo3::intern!(py, "event_id"))?;
        bus.getattr(pyo3::intern!(py, "_runloop"))?
            .cast::<Runloop>()?
            .borrow()
            .finish(&id)?;
        // A completed leaf has already notified middleware. A cancellation
        // can still leave descendants needing a post-order completion pass.
        if event
            .getattr(pyo3::intern!(py, "event_status"))?
            .eq(completed)?
            && !event
                .getattr(pyo3::intern!(py, "event_children"))?
                .is_truthy()?
        {
            return Ok(Vec::new());
        }
        complete_event_tree(event, bus, completed)
    }

    #[pyfunction]
    fn settle_skipped_handler_execution<'py>(
        event: &Bound<'py, PyAny>,
        bus: &Bound<'py, PyAny>,
        completed: &Bound<'py, PyAny>,
    ) -> PyResult<Vec<Bound<'py, PyAny>>> {
        let py = event.py();
        let id = event.getattr(pyo3::intern!(py, "event_id"))?;
        let history = bus.getattr(pyo3::intern!(py, "event_history"))?;
        attach_bus(event, bus)?;
        history.set_item(&id, event)?;
        bus.getattr(pyo3::intern!(py, "_runloop"))?
            .cast::<Runloop>()?
            .borrow()
            .notify_find_waiters(
                event,
                event.getattr(pyo3::intern!(py, "event_type"))?.extract()?,
            )?;
        // Replay records acceptance but never enqueues a new delivery.
        // Pending deliveries on other buses still own completion.
        if event
            .getattr(pyo3::intern!(py, "event_pending_bus_count"))?
            .is_truthy()?
        {
            return Ok(Vec::new());
        }
        let already_completed = event
            .getattr(pyo3::intern!(py, "event_status"))?
            .eq(completed)?;
        let notifications = complete_event_tree(event, bus, completed)?;
        if already_completed && history.contains(&id)? {
            bus.call_method1(pyo3::intern!(py, "_track_event_ttl_deadline"), (event,))?;
        }
        Ok(notifications)
    }

    fn complete_event_tree<'py>(
        root: &Bound<'py, PyAny>,
        bus: &Bound<'py, PyAny>,
        status: &Bound<'py, PyAny>,
    ) -> PyResult<Vec<Bound<'py, PyAny>>> {
        // Cancellation changes child results after the first completion check.
        // Visit descendants first without recursing through the Python stack.
        let mut completed = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let mut pending = vec![(root.clone(), false)];
        while let Some((event, visited)) = pending.pop() {
            if !visited {
                if !seen.insert(event.getattr("event_id")?.extract::<String>()?) {
                    continue;
                }
                let children = event.getattr("event_children")?;
                pending.push((event, true));
                let start = pending.len();
                for child in children.try_iter()? {
                    pending.push((child?, false));
                }
                pending[start..].reverse();
                continue;
            }
            // Only the root may ignore this bus's in-flight marker. A queued
            // child still has to be picked up by its own runner.
            let current = event.is(root).then_some(bus);
            if mark_completed(&event, current, status)? {
                completed.push(event);
            }
        }
        Ok(completed)
    }

    fn handler_depths<'py>(
        bus: &Bound<'py, PyAny>,
        event: &Bound<'py, PyAny>,
        handlers: &Bound<'py, pyo3::types::PyDict>,
    ) -> PyResult<abxbus::dispatch::HandlerDepths> {
        use abxbus::event_result::EventResultStatus::*;
        let py = bus.py();
        let mut depths = abxbus::dispatch::HandlerDepths::default();
        let parent = pyo3::intern!(py, "event_parent_id");
        let mut id = event.getattr(parent)?;
        while id.is_truthy()? && depths.visit(id.extract()?) {
            let mut found = false;
            for owner in bus.get_type().getattr("all_instances")?.try_iter()? {
                let history = owner?.getattr(pyo3::intern!(py, "event_history"))?;
                let Some(ancestor) = history.cast::<pyo3::types::PyDict>()?.get_item(&id)? else {
                    continue;
                };
                let results = ancestor.getattr(pyo3::intern!(py, "event_results"))?;
                let results = results.cast::<pyo3::types::PyDict>()?;
                // Use the smaller side of the intersection: a single handler
                // may have emitted a child from a very large parent fanout.
                let smaller = if handlers.len() < results.len() {
                    handlers
                } else {
                    results
                };
                for (key, _) in smaller.iter() {
                    let Some(result) = results.get_item(&key)? else {
                        continue;
                    };
                    let status = match result
                        .getattr(pyo3::intern!(py, "status"))?
                        .extract::<&str>()?
                    {
                        "pending" => Pending,
                        "started" => Started,
                        "completed" => Completed,
                        _ => Error,
                    };
                    depths.record(key.extract()?, status);
                }
                id = ancestor.getattr(parent)?;
                found = true;
                break;
            }
            if !found {
                break;
            }
        }
        Ok(depths)
    }

    #[pyfunction]
    fn handlers_for_event<'py>(
        bus: &Bound<'py, PyAny>,
        event: &Bound<'py, PyAny>,
        bus_type: &Bound<'py, pyo3::types::PyType>,
        method_type: &Bound<'py, pyo3::types::PyType>,
        logger: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, pyo3::types::PyDict>> {
        use pyo3::types::PyDict;
        let py = bus.py();
        let handlers = bus.getattr(pyo3::intern!(py, "handlers"))?;
        let handlers = handlers.cast::<PyDict>()?;
        let keys = bus.getattr(pyo3::intern!(py, "handlers_by_key"))?;
        let keys = keys.cast::<PyDict>()?;
        let results = event.getattr(pyo3::intern!(py, "event_results"))?;
        let results = results.cast::<PyDict>()?;
        let started = event
            .getattr(pyo3::intern!(py, "event_status"))?
            .eq("started")?;
        let max_depth = bus
            .getattr(pyo3::intern!(py, "max_handler_recursion_depth"))?
            .extract::<usize>()?;
        let selected = PyDict::new(py);
        let depths = if event
            .getattr(pyo3::intern!(py, "event_parent_id"))?
            .is_truthy()?
        {
            Some(handler_depths(bus, event, handlers)?)
        } else {
            None
        };
        // Exact matches precede wildcards. Read the live registration and
        // result objects: neither off() nor replay should need a shadow index.
        let kind = event.getattr(pyo3::intern!(py, "event_type"))?;
        for pattern in [&kind, pyo3::intern!(py, "*").as_any()] {
            let Some(ids) = keys.get_item(pattern)? else {
                continue;
            };
            for id in ids.try_iter()? {
                let Some(entry) = handlers.get_item(id?)? else {
                    continue;
                };
                let id = entry.getattr(pyo3::intern!(py, "id"))?;
                let handler = entry.getattr(pyo3::intern!(py, "handler"))?;
                if handler.is_none() {
                    selected.set_item(id, entry)?;
                    continue;
                }
                let mut forward = false;
                if handler.is_instance(method_type)?
                    && matches!(
                        handler.getattr("__name__")?.extract::<&str>()?,
                        "emit" | "dispatch"
                    )
                {
                    let target = handler.getattr("__self__")?;
                    forward = target.is_instance(bus_type)?;
                    if forward
                        && event
                            .getattr("event_path")?
                            .contains(target.getattr("label")?)?
                    {
                        logger
                            .call_method1("debug", ("Skipping forwarding loop for %s", &entry))?;
                        continue;
                    }
                }
                // A rehydrated pending placeholder can run until the enclosing
                // event starts. Started and settled callbacks must never reenter.
                if let Some(result) = results.get_item(&id)? {
                    if started
                        || !result.getattr("status")?.eq("pending")?
                        || !result.getattr("completed_at")?.is_none()
                    {
                        logger.call_method1(
                            "debug",
                            ("Skipping existing handler result for %s", &entry),
                        )?;
                        continue;
                    }
                }
                if !forward && (depths.is_some() || max_depth == 0) {
                    let depth = match &depths {
                        Some(counts) => counts.depth(id.extract()?),
                        None => 0,
                    };
                    if depth >= max_depth {
                        let label = entry.getattr("label")?;
                        if depth > max_depth {
                            return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                                "Infinite loop detected: Handler {label} has recursively processed {depth} levels of events. Current event: {event}, Handler: {id}"
                            )));
                        }
                        logger.call_method1("warning", ("⚠️ %s handler %s at maximum recursion depth (%s levels) - next level will raise exception", bus, label, max_depth))?;
                    }
                }
                selected.set_item(id, entry)?;
            }
        }
        Ok(selected)
    }

    #[pyfunction]
    fn interrupt_handler(status: &str) -> Option<&'static str> {
        use abxbus::dispatch::HandlerInterruption;
        use abxbus::event_result::EventResultStatus::*;
        let current = match status {
            "pending" => Pending,
            "started" => Started,
            "completed" => Completed,
            _ => Error,
        };
        match abxbus::dispatch::interrupt_handler(current) {
            HandlerInterruption::Cancel => Some("cancel"),
            HandlerInterruption::Abort => Some("abort"),
            HandlerInterruption::None => None,
        }
    }

    #[pyfunction]
    fn start_handler(result: &Bound<'_, PyAny>) -> PyResult<bool> {
        use abxbus::event_result::EventResultStatus::*;
        let py = result.py();
        let status = pyo3::intern!(py, "status");
        let current = result.getattr(status)?;
        // A manually started result can already carry a start time. It
        // may run its callback, but must never publish a second start.
        if current.eq(pyo3::intern!(py, "started"))? {
            return Ok(true);
        }
        let state = if current.eq(pyo3::intern!(py, "pending"))? {
            Pending
        } else if current.eq(pyo3::intern!(py, "completed"))? {
            Completed
        } else {
            Error
        };
        if !abxbus::dispatch::handler_transition(state, Started) {
            return Ok(false);
        }
        result.setattr(status, pyo3::intern!(py, "started"))?;
        let start = pyo3::intern!(py, "started_at");
        if result.getattr(start)?.is_none() {
            result.setattr(start, monotonic_datetime()?)?;
        }
        Ok(true)
    }

    #[pyfunction]
    fn update_result(
        result: &Bound<'_, PyAny>,
        fields: &Bound<'_, pyo3::types::PyDict>,
    ) -> PyResult<()> {
        let py = result.py();
        let value = pyo3::intern!(py, "result");
        let error = pyo3::intern!(py, "error");
        let status = pyo3::intern!(py, "status");
        use abxbus::event_result::EventResultStatus::*;
        let start = pyo3::intern!(py, "started_at");
        let end = pyo3::intern!(py, "completed_at");
        let states = [
            pyo3::intern!(py, "pending"),
            pyo3::intern!(py, "started"),
            pyo3::intern!(py, "completed"),
            error,
        ];
        let decode = |state: &Bound<'_, PyAny>| -> PyResult<_> {
            for code in [Pending, Started, Completed, Error] {
                if state.eq(states[code as usize])? {
                    return Ok(code);
                }
            }
            Err(pyo3::exceptions::PyAssertionError::new_err(
                "Invalid status",
            ))
        };
        let supplied = fields.get_item(value)?;
        let cause = fields.get_item(error)?;
        let current = result.getattr(status)?;
        let explicit = fields.get_item(status)?;
        let next = abxbus::dispatch::update_result(
            decode(&current)?,
            explicit.as_ref().map(decode).transpose()?,
            supplied.is_some(),
            cause.is_some(),
            result.getattr(start)?.is_truthy()?,
            result.getattr(end)?.is_truthy()?,
        );
        if let Some(item) = &supplied {
            result.setattr(value, item)?;
        }
        if let Some(cause) = cause {
            result.setattr(error, cause)?;
        }
        if let Some(explicit) = explicit {
            result.setattr(status, explicit)?;
        } else if !current.eq(states[next.status as usize])? {
            result.setattr(status, states[next.status as usize])?;
        }
        if next.start {
            result.setattr(start, monotonic_datetime()?)?;
        }
        let success = next.status == Completed;
        if !success && next.status != Error {
            return Ok(());
        }
        if next.complete {
            result.setattr(end, monotonic_datetime()?)?;
        }
        // A committed remote result already carries its completion time.
        // Its local waiters still need the same notification as embedded ones.
        let signal = result.getattr(pyo3::intern!(py, "_handler_completed_signal"))?;
        if !signal.is_none() {
            signal.call_method0(pyo3::intern!(py, "set"))?;
        }
        if success && supplied.is_some() {
            let publish = result.getattr(pyo3::intern!(py, "_publish_result"))?;
            if !publish.is_none() {
                publish.call1((result.getattr(value)?,))?;
            }
        }
        let changed = result.getattr(pyo3::intern!(py, "_event_results_changed_signal"))?;
        if !changed.is_none() {
            changed.call_method0(pyo3::intern!(py, "set"))?;
        }
        Ok(())
    }

    #[pyfunction]
    fn mark_started(
        event: &Bound<'_, PyAny>,
        stamp: &Bound<'_, PyAny>,
        started: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let py = event.py();
        let status = event.getattr(pyo3::intern!(py, "event_status"))?;
        if status.eq(pyo3::intern!(py, "completed"))?
            || !event
                .getattr(pyo3::intern!(py, "event_completed_at"))?
                .is_none()
        {
            return Ok(());
        }
        // Forwarding and parallel callbacks can report starts out of order.
        // Keep the earliest timestamp without replaying the pending transition.
        let previous = event.getattr(pyo3::intern!(py, "event_started_at"))?;
        if previous.is_none() || stamp.lt(previous)? {
            event.setattr(pyo3::intern!(py, "event_started_at"), stamp)?;
        }
        if status.eq(pyo3::intern!(py, "pending"))? {
            event.setattr(pyo3::intern!(py, "event_status"), started)?;
        }
        event.setattr(pyo3::intern!(py, "_event_is_complete_flag"), false)
    }

    #[pyfunction]
    #[pyo3(signature = (event, bus, completed))]
    fn mark_completed(
        event: &Bound<'_, PyAny>,
        bus: Option<&Bound<'_, PyAny>>,
        completed: &Bound<'_, PyAny>,
    ) -> PyResult<bool> {
        let py = event.py();
        let was_complete = event
            .getattr(pyo3::intern!(py, "event_status"))?
            .eq(completed)?;
        let previous = event.getattr(pyo3::intern!(py, "event_completed_at"))?;
        let signal = event.getattr(pyo3::intern!(py, "_event_completed_signal"))?;
        let forced = was_complete || !previous.is_none();
        let signalled =
            !forced && !signal.is_none() && signal.call_method0("is_set")?.is_truthy()?;
        let mut latest = previous;
        if !forced && !signalled {
            // Read the live result objects in one pass. In particular, a
            // first-result waiter never turns a pending result into success.
            let results = event.getattr(pyo3::intern!(py, "event_results"))?;
            for (_, result) in results.cast::<pyo3::types::PyDict>()?.iter() {
                let status = result.getattr(pyo3::intern!(py, "status"))?;
                if !status.eq(pyo3::intern!(py, "completed"))?
                    && !status.eq(pyo3::intern!(py, "error"))?
                {
                    return Ok(false);
                }
                let stamp = result.getattr(pyo3::intern!(py, "completed_at"))?;
                if !stamp.is_none() && (latest.is_none() || stamp.gt(&latest)?) {
                    latest = stamp;
                }
            }
            let id = event.getattr(pyo3::intern!(py, "event_id"))?;
            let mut queued = false;
            for other in buses_on_path(event, &id)? {
                if !bus.is_some_and(|owner| other.is(owner))
                    && other
                        .call_method1(pyo3::intern!(py, "is_event_inflight_or_queued"), (&id,))?
                        .is_truthy()?
                {
                    queued = true;
                    break;
                }
            }
            let blocked = !queued && !children_complete(event, completed)?;
            if !abxbus::dispatch::abxbus_completion_ready(false, queued, blocked) {
                return Ok(false);
            }
        }
        if latest.is_none() {
            latest = monotonic_datetime()?.into_pyobject(py)?.into_any();
        }
        event.setattr(pyo3::intern!(py, "event_completed_at"), &latest)?;
        if event
            .getattr(pyo3::intern!(py, "event_started_at"))?
            .is_none()
        {
            event.setattr(pyo3::intern!(py, "event_started_at"), &latest)?;
        }
        event.setattr(pyo3::intern!(py, "event_status"), completed)?;
        event.setattr(pyo3::intern!(py, "_event_is_complete_flag"), true)?;
        // Don't retain an idle serial lock in every history record. A forced
        // completion may still have a callback or a handoff on another loop.
        let key = pyo3::intern!(py, "_lock_for_event_handler");
        let lock = event.getattr(key)?;
        if !lock.is_none()
            && lock
                .getattr(pyo3::intern!(py, "_lock"))?
                .cast::<AsyncLock>()?
                .borrow()
                .active
                .is_empty()
        {
            event.setattr(key, py.None())?;
        }
        if !signal.is_none() && !signalled {
            signal.call_method0("set")?;
        }
        let changed = event.getattr(pyo3::intern!(py, "_event_results_changed_signal"))?;
        if !changed.is_none() {
            changed.call_method0("set")?;
        }
        if !signalled {
            event.setattr(pyo3::intern!(py, "_event_dispatch_context"), py.None())?;
        }
        if !was_complete {
            mark_event_complete_on_all_buses(event)?;
        }
        Ok(!was_complete)
    }

    fn children_complete(event: &Bound<'_, PyAny>, completed: &Bound<'_, PyAny>) -> PyResult<bool> {
        let py = event.py();
        let mut visited = std::collections::HashSet::<String>::new();
        let mut pending = vec![event.clone()];
        // Forwarded events can form cycles, and deeply nested dispatch must
        // not consume one Python stack frame per descendant.
        while let Some(parent) = pending.pop() {
            let children = parent.getattr(pyo3::intern!(py, "event_children"))?;
            if !children.is_truthy()? || !visited.insert(parent.getattr("event_id")?.extract()?) {
                continue;
            }
            for child in children.try_iter()? {
                let child = child?;
                if !child
                    .getattr("event_blocks_parent_completion")?
                    .is_truthy()?
                {
                    continue;
                }
                if !child.getattr("event_status")?.eq(completed)? {
                    return Ok(false);
                }
                pending.push(child);
            }
        }
        Ok(true)
    }

    #[pyfunction]
    #[pyo3(signature = (event, default, global_lock, bus_lock))]
    fn event_lock(
        event: Option<&str>,
        default: &str,
        global_lock: Py<PyAny>,
        bus_lock: Py<PyAny>,
    ) -> Option<Py<PyAny>> {
        use abxbus::EventConcurrencyMode::*;
        let mode = |value: &str| match value {
            "global-serial" => GlobalSerial,
            "parallel" => Parallel,
            _ => BusSerial,
        };
        abxbus::dispatch::event_lock(event.map(mode), mode(default), || global_lock, || bus_lock)
    }

    // Assignment validation is off for live models, so both emit and
    // execution must check the current values, including subclass defaults.
    #[pyfunction]
    fn validate_timeouts(event: &Bound<'_, PyAny>, handler: bool) -> PyResult<()> {
        let py = event.py();
        let check = |key: &Bound<'_, pyo3::types::PyString>| -> PyResult<()> {
            let value = event.getattr(key)?;
            if !value.is_none() {
                let seconds = if value.is_instance_of::<pyo3::types::PyString>() {
                    py.get_type::<pyo3::types::PyFloat>()
                        .call1((&value,))?
                        .extract::<f64>()?
                } else {
                    value.extract::<f64>()?
                };
                if seconds.is_nan() || seconds < 0.0 {
                    return Err(pyo3::exceptions::PyAssertionError::new_err(format!(
                        "{key} must be >= 0 or None, got: {}",
                        value.repr()?
                    )));
                }
            }
            Ok(())
        };
        if handler {
            check(pyo3::intern!(py, "handler_timeout"))?;
            check(pyo3::intern!(py, "handler_slow_timeout"))
        } else {
            check(pyo3::intern!(py, "event_timeout"))?;
            check(pyo3::intern!(py, "event_slow_timeout"))?;
            check(pyo3::intern!(py, "event_handler_timeout"))?;
            check(pyo3::intern!(py, "event_handler_slow_timeout"))
        }
    }

    #[pyfunction]
    #[pyo3(signature = (bus_id, name, path, registered_at, pattern))]
    fn compute_handler_id(
        bus_id: &str,
        name: &str,
        path: Option<&str>,
        registered_at: &str,
        pattern: &str,
    ) -> String {
        abxbus::id::compute_handler_id(bus_id, name, path, registered_at, pattern)
    }

    #[pyfunction]
    fn canonical_utc(value: &str) -> bool {
        abxbus::dispatch::canonical_utc(value.as_bytes())
    }

    #[pyfunction]
    fn monotonic_datetime() -> PyResult<String> {
        let stamp = abxbus::base_event::now_iso();
        if stamp.as_str() < "1991" || stamp.as_str() >= "2500" {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "Datetime year must be >1990 and <2500",
            ));
        }
        Ok(stamp)
    }

    #[cfg(target_os = "macos")]
    fn full_path(path: &str) -> Option<String> {
        // realpath walks every directory for every registration. Ask Darwin
        // for the current resolved path in one lookup, still following symlinks.
        let path = std::ffi::CString::new(path).ok()?;
        let mut attrs = libc::attrlist {
            bitmapcount: libc::ATTR_BIT_MAP_COUNT as u16,
            reserved: 0,
            commonattr: libc::ATTR_CMN_FULLPATH,
            volattr: 0,
            dirattr: 0,
            fileattr: 0,
            forkattr: 0,
        };
        let mut buf = [0u8; 12 + libc::PATH_MAX as usize];
        // SAFETY: the path is NUL-terminated and both output and attribute
        // buffers are live and sized for the duration of getattrlist.
        let status = unsafe {
            libc::getattrlist(
                path.as_ptr(),
                std::ptr::addr_of_mut!(attrs).cast(),
                buf.as_mut_ptr().cast(),
                buf.len(),
                0,
            )
        };
        if status != 0 {
            return None;
        }
        // attrreference_t offsets are relative to the reference itself,
        // immediately after the leading u32 buffer length.
        let used = u32::from_ne_bytes(buf[..4].try_into().ok()?) as usize;
        let offset = u32::from_ne_bytes(buf[4..8].try_into().ok()?) as usize + 4;
        let len = u32::from_ne_bytes(buf[8..12].try_into().ok()?) as usize;
        let value = buf.get(..used)?.get(offset..offset + len)?;
        Some(
            std::ffi::CStr::from_bytes_with_nul(value)
                .ok()?
                .to_str()
                .ok()?
                .to_owned(),
        )
    }

    #[pyfunction]
    #[pyo3(signature = (path, line))]
    fn handler_source_path(path: &str, line: Option<i64>) -> Option<String> {
        use std::fmt::Write;
        let mut display = resolved_path(path)?;
        // HOME can change after registration. Resolve it and the source on
        // each call; only the final display string crosses into Python.
        let home = std::env::var("HOME").ok()?;
        let home = home.trim_end_matches('/');
        if home.is_empty() {
            return None;
        }
        if display
            .strip_prefix(home)
            .is_some_and(|tail| tail.is_empty() || tail.starts_with('/'))
        {
            display.replace_range(..home.len(), "~");
        }
        if let Some(line) = line.filter(|n| *n != 0) {
            write!(&mut display, ":{line}").ok()?;
        }
        Some(display)
    }

    fn resolved_path(path: &str) -> Option<String> {
        // Use the OS resolver for real source files. Generated code and
        // missing files still need Python's non-strict path semantics.
        #[cfg(unix)]
        if path.starts_with('/') {
            #[cfg(target_os = "macos")]
            if let Some(resolved) = full_path(path) {
                return Some(resolved);
            }
            return std::fs::canonicalize(path)
                .ok()?
                .into_os_string()
                .into_string()
                .ok();
        }
        None
    }

    #[pyfunction]
    fn default_result_include(
        completed: bool,
        has_value: bool,
        error: bool,
        forwarded: bool,
    ) -> bool {
        abxbus::dispatch::abxbus_default_result_include(completed, has_value, error, forwarded)
    }

    fn parallel_handlers(event: Option<&str>, default: &str) -> bool {
        use abxbus::EventHandlerConcurrencyMode::*;
        let mode = |value: &str| {
            if value == "parallel" {
                Parallel
            } else {
                Serial
            }
        };
        abxbus::dispatch::parallel_handlers(event.map(mode), mode(default))
    }

    #[pyfunction]
    #[pyo3(signature = (event, mode, default, factory))]
    fn handler_lock<'py>(
        event: &Bound<'py, PyAny>,
        mode: Option<&str>,
        default: &str,
        factory: &Bound<'py, PyAny>,
    ) -> PyResult<Option<Bound<'py, PyAny>>> {
        if parallel_handlers(mode, default) {
            return Ok(None);
        }
        let key = pyo3::intern!(event.py(), "_lock_for_event_handler");
        let mut lock = event.getattr(key)?;
        if lock.is_none() {
            lock = factory.call0()?;
            event.setattr(key, &lock)?;
        }
        Ok(Some(lock))
    }

    #[pyfunction]
    #[pyo3(signature = (timeout, event, bus))]
    fn event_timeout(timeout: Option<f64>, event: Option<f64>, bus: Option<f64>) -> Option<f64> {
        abxbus::dispatch::event_timeout(timeout.or(event), bus)
    }

    #[pyfunction]
    #[pyo3(signature = (handler, default, event, timeout_override))]
    fn handler_timeout(
        handler: Option<f64>,
        default: Option<f64>,
        event: Option<f64>,
        timeout_override: Option<f64>,
    ) -> Option<f64> {
        use abxbus::dispatch::handler_timeout;
        let cap = handler_timeout(event, None, timeout_override);
        handler_timeout(handler, default, cap)
    }

    #[pyfunction]
    #[pyo3(signature = (limit, event))]
    fn handler_deadline(limit: f64, event: Option<f64>) -> Option<f64> {
        abxbus::dispatch::handler_deadline(Some(limit), event.filter(|v| *v > 0.0))
    }

    #[pyfunction]
    #[pyo3(signature = (handler, event, bus))]
    fn handler_slow_timeout(
        handler: Option<f64>,
        event: Option<f64>,
        bus: Option<f64>,
    ) -> Option<f64> {
        abxbus::dispatch::handler_slow_timeout(handler, event, bus)
    }

    #[pyfunction]
    #[pyo3(signature = (slow, timeout))]
    fn should_warn(slow: Option<f64>, timeout: Option<f64>) -> bool {
        abxbus::dispatch::should_warn(slow.unwrap_or_default(), timeout.unwrap_or_default())
    }

    #[pyfunction]
    #[pyo3(signature = (handler, event, bus))]
    fn ttl(handler: Option<f64>, event: Option<f64>, bus: Option<f64>) -> f64 {
        abxbus::dispatch::abxbus_ttl(
            handler.unwrap_or(f64::NAN),
            event.unwrap_or(f64::NAN),
            bus.unwrap_or(f64::NAN),
        )
    }

    #[pyfunction]
    fn ttl_deadline(completed: f64, ttl: f64) -> f64 {
        abxbus::dispatch::abxbus_ttl_deadline(completed, ttl)
    }

    #[pyfunction]
    fn handler_ttl_changed() {
        abxbus::dispatch::handler_ttl_changed();
    }

    fn event_is_complete(event: &Bound<'_, PyAny>) -> PyResult<bool> {
        let py = event.py();
        if event
            .getattr(pyo3::intern!(py, "_event_is_complete_flag"))?
            .is_truthy()?
        {
            return Ok(true);
        }
        let signal = event.getattr(pyo3::intern!(py, "_event_completed_signal"))?;
        Ok(!signal.is_none()
            && signal
                .call_method0(pyo3::intern!(py, "is_set"))?
                .is_truthy()?)
    }

    #[pyclass]
    #[derive(Default)]
    struct QueueJump {
        next: usize,
        queue: Option<Py<PyAny>>,
        observers: Vec<(Py<Runloop>, usize, u32)>,
        released: bool,
    }

    #[pymethods]
    impl QueueJump {
        #[new]
        fn new() -> Self {
            Self::default()
        }

        fn finish(&mut self, py: Python<'_>) -> PyResult<()> {
            // A transferred claim still has a runner owning its queue
            // entry. Only a direct removal gives us a task to acknowledge.
            if let Some(queue) = self.queue.take() {
                queue.call_method0(py, pyo3::intern!(py, "task_done"))?;
            }
            Ok(())
        }

        fn release(&mut self, py: Python<'_>) -> PyResult<()> {
            // first_result and timed waits can finish while dispatch
            // continues. They cannot install new pauses after returning.
            self.released = true;
            for (runner, key, token) in self.observers.drain(..) {
                let mut runner = runner.borrow_mut(py);
                if runner
                    .observers
                    .get_mut(&key)
                    .is_some_and(|(pauses, _)| pauses.release(token))
                {
                    if let Some((_, Some(wake))) = runner.observers.remove(&key) {
                        wake.call_method0(py, "set")?;
                    }
                }
            }
            Ok(())
        }

        fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
            visit.call(&self.queue)?;
            for (runner, _, _) in &self.observers {
                visit.call(runner)?;
            }
            Ok(())
        }

        fn advance<'py>(
            &mut self,
            event: &Bound<'py, PyAny>,
            event_loop: &Bound<'py, PyAny>,
            signal_factory: &Bound<'py, PyAny>,
        ) -> PyResult<Option<Bound<'py, PyAny>>> {
            let py = event.py();
            if event_is_complete(event)? {
                return Ok(None);
            }
            // Forwarding during a callback appends a new attachment. Resume
            // at the next weak reference, then revisit earlier participants
            // before sleeping. Do not retain the buses across an await.
            let refs = event.getattr(pyo3::intern!(py, "_event_buses"))?;
            let refs = refs.cast::<PyTuple>()?;
            let start = self.next.min(refs.len());
            let id = event.getattr(pyo3::intern!(py, "event_id"))?;
            for index in (start..refs.len()).chain(0..start) {
                let item = refs.get_item(index)?;
                let Some(bus) = attached_bus(&item, event, &id)? else {
                    continue;
                };
                if let Some(queued) = self.claim(&bus, event, event_loop)? {
                    self.next = index + 1;
                    if queued {
                        self.queue = Some(
                            bus.getattr(pyo3::intern!(py, "pending_event_queue"))?
                                .unbind(),
                        );
                    }
                    return Ok(Some(bus));
                }
            }
            // Arm the wakeup in the same turn as the unsuccessful scan.
            // A later enqueue or completion wakes every parked now() task.
            self.next = 0;
            let key = pyo3::intern!(py, "_event_results_changed_signal");
            let mut signal = event.getattr(key)?;
            if signal.is_none() {
                signal = signal_factory.call0()?;
                event.setattr(key, &signal)?;
            } else {
                signal.call_method0("clear")?;
            }
            Ok(Some(signal))
        }
    }

    impl QueueJump {
        fn claim(
            &mut self,
            bus: &Bound<'_, PyAny>,
            event: &Bound<'_, PyAny>,
            event_loop: &Bound<'_, PyAny>,
        ) -> PyResult<Option<bool>> {
            let py = event.py();
            // The registry spans threads. Only the owning loop may touch
            // asyncio queue bookkeeping or enter the callback.
            if !bus.is_truthy()? || !bus.getattr(pyo3::intern!(py, "_is_running"))?.is_truthy()? {
                return Ok(None);
            }
            let task = bus.getattr(pyo3::intern!(py, "_runloop_task"))?;
            if task.is_none()
                || !task
                    .call_method0(pyo3::intern!(py, "get_loop"))?
                    .is(event_loop)
            {
                return Ok(None);
            }
            let queued = bus
                .call_method1(
                    pyo3::intern!(py, "remove_event_from_pending_queue"),
                    (event,),
                )?
                .is_truthy()?;
            let runner = bus.getattr(pyo3::intern!(py, "_runloop"))?;
            let runner = runner.cast::<Runloop>()?;
            if queued {
                runner
                    .borrow()
                    .processing
                    .bind(py)
                    .add(event.getattr(pyo3::intern!(py, "event_id"))?)?;
                return Ok(Some(true));
            }
            if !runner
                .borrow()
                .processing
                .bind(py)
                .contains(event.getattr(pyo3::intern!(py, "event_id"))?)?
            {
                return Ok(None);
            }
            // Only the context already holding this permit can unblock
            // its own child. An unrelated now() waits for the runner.
            let lock = bus
                .getattr("locks")?
                .call_method1("get_lock_for_event", (bus, event))?;
            if lock.is_none() {
                return Ok(None);
            }
            let key = event.as_ptr() as usize;
            if runner.borrow().waiting_for_lock.contains(&key)
                && lock.call_method0("_depth")?.is_truthy()?
            {
                runner.borrow_mut().waiting_for_lock.remove(&key);
                return Ok(Some(false));
            }
            if !self.released && !self.observers.iter().any(|(owner, _, _)| owner.is(runner)) {
                let token = runner
                    .borrow_mut()
                    .observers
                    .entry(key)
                    .or_default()
                    .0
                    .request();
                self.observers.push((runner.clone().unbind(), key, token));
            }
            Ok(None)
        }
    }

    #[pyclass]
    #[derive(Default)]
    struct PendingEventQueue(abxbus::dispatch::PendingEventQueue<Py<PyAny>>);

    #[pymethods]
    impl PendingEventQueue {
        #[new]
        fn new() -> Self {
            Self::default()
        }

        fn append(&mut self, item: Py<PyAny>) {
            self.0.enqueue(item, false);
        }

        fn popleft(&mut self) -> PyResult<Py<PyAny>> {
            self.0
                .next_event()
                .ok_or_else(|| pyo3::exceptions::PyIndexError::new_err("empty queue"))
        }

        fn remove_item(&mut self, item: &Bound<'_, PyAny>) -> bool {
            // Queue jumps claim a live object, not another event comparing
            // equal after deserialization. Never invoke Python equality under
            // the mutable queue borrow.
            self.0.take(|queued| queued.is(item)).is_some()
        }

        fn items(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyTuple>> {
            Ok(pyo3::types::PyTuple::new(py, self.0.iter())?.unbind())
        }

        fn __len__(&self) -> usize {
            self.0.iter().len()
        }

        fn __getitem__(&self, py: Python<'_>, index: isize) -> PyResult<Py<PyAny>> {
            let index = if index < 0 {
                self.__len__() as isize + index
            } else {
                index
            };
            self.0
                .get(index as usize)
                .map(|item| item.clone_ref(py))
                .ok_or_else(|| pyo3::exceptions::PyIndexError::new_err("queue index out of range"))
        }

        fn clear(&mut self) {
            self.0.clear();
        }

        fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
            // An event can hold a reference to its own bus. Expose native
            // references to cyclic GC just like asyncio's deque does.
            for event in self.0.iter() {
                visit.call(event)?;
            }
            Ok(())
        }

        fn __clear__(&mut self) {
            self.clear();
        }
    }

    type Waiters = abxbus::dispatch::AsyncLockState<Py<PyAny>>;

    #[pyclass]
    struct AsyncLock {
        id: usize,
        depths: Py<PyAny>,
        // The global-serial lock can be used by several loops simultaneously.
        // Keep only live permits; never retain a loop after its last release.
        active: Vec<(usize, Waiters)>,
    }

    impl AsyncLock {
        fn key(&self, event_loop: &Bound<'_, PyAny>) -> (usize, usize) {
            (self.id, event_loop.as_ptr() as usize)
        }

        fn set_depth(&self, event_loop: &Bound<'_, PyAny>, depth: usize) -> PyResult<Py<PyAny>> {
            let var = self.depths.bind(event_loop.py());
            // asyncio copies contexts by reference. Mutating the previous
            // dictionary would grant ownership to unrelated sibling tasks.
            let depths = var
                .call_method0("get")?
                .cast_into::<pyo3::types::PyDict>()?
                .copy()?;
            if depth == 0 {
                depths.del_item(self.key(event_loop))?;
            } else {
                depths.set_item(self.key(event_loop), depth)?;
            }
            Ok(var.call_method1("set", (depths,))?.unbind())
        }

        fn handoff(
            &mut self,
            event_loop: &Bound<'_, PyAny>,
            cancelled: Option<&Bound<'_, PyAny>>,
        ) -> Option<Py<PyAny>> {
            let key = event_loop.as_ptr() as usize;
            let i = self.active.iter().position(|(id, _)| *id == key)?;
            let state = &mut self.active[i].1;
            let next = match cancelled {
                Some(future) => state.cancel(|waiter| waiter.is(future)),
                None => state.release(),
            };
            if state.in_use == 0 {
                self.active.swap_remove(i);
            }
            next
        }
    }

    #[pymethods]
    impl AsyncLock {
        #[new]
        fn new(depths: Py<PyAny>) -> Self {
            use std::sync::atomic::{AtomicUsize, Ordering};
            static NEXT: AtomicUsize = AtomicUsize::new(1);
            Self {
                id: NEXT.fetch_add(1, Ordering::Relaxed),
                depths,
                active: Vec::new(),
            }
        }

        fn locked(&self, event_loop: &Bound<'_, PyAny>) -> bool {
            self.active
                .iter()
                .any(|(id, _)| *id == event_loop.as_ptr() as usize)
        }

        fn depth(&self, event_loop: &Bound<'_, PyAny>) -> PyResult<usize> {
            let depths = self.depths.bind(event_loop.py()).call_method0("get")?;
            let value = depths
                .cast::<pyo3::types::PyDict>()?
                .get_item(self.key(event_loop))?;
            value.map_or(Ok(0), |n| n.extract())
        }

        fn mark(&self, event_loop: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
            self.set_depth(event_loop, self.depth(event_loop)? + 1)
        }

        fn acquire(&mut self, event_loop: &Bound<'_, PyAny>) -> PyResult<Option<Py<PyAny>>> {
            let depth = self.depth(event_loop)?;
            if depth == 0 {
                let key = event_loop.as_ptr() as usize;
                if let Some((_, state)) = self.active.iter_mut().find(|(id, _)| *id == key) {
                    let future = event_loop.call_method0("create_future")?.unbind();
                    state.acquire(1, || future.clone_ref(event_loop.py()));
                    return Ok(Some(future));
                }
                let mut state = Waiters::default();
                state.acquire(1, || unreachable!());
                self.active.push((key, state));
            }
            self.set_depth(event_loop, depth + 1)?;
            Ok(None)
        }

        fn release(&mut self, event_loop: &Bound<'_, PyAny>) -> PyResult<Option<Py<PyAny>>> {
            let depth = self.depth(event_loop)?;
            if depth > 0 {
                self.set_depth(event_loop, depth - 1)?;
            }
            Ok(if depth == 1 {
                self.handoff(event_loop, None)
            } else {
                None
            })
        }

        fn cancel(
            &mut self,
            event_loop: &Bound<'_, PyAny>,
            future: &Bound<'_, PyAny>,
        ) -> Option<Py<PyAny>> {
            self.handoff(event_loop, Some(future))
        }

        fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
            visit.call(&self.depths)?;
            for (_, state) in &self.active {
                for waiter in &state.waiters {
                    visit.call(waiter)?;
                }
            }
            Ok(())
        }

        fn __clear__(&mut self) {
            self.active.clear();
        }
    }

    #[pyclass]
    struct HandlerDispatch(abxbus::dispatch::HandlerDispatch);

    #[pymethods]
    impl HandlerDispatch {
        #[new]
        #[pyo3(signature = (mode, default_mode, completion, default_completion, count))]
        fn new(
            mode: Option<&str>,
            default_mode: &str,
            completion: Option<&str>,
            default_completion: &str,
            count: usize,
        ) -> Self {
            use abxbus::EventHandlerCompletionMode::*;
            let parse = |value: &str| if value == "first" { First } else { All };
            Self(abxbus::dispatch::HandlerDispatch::new(
                parallel_handlers(mode, default_mode),
                completion.map(parse),
                parse(default_completion),
                count,
            ))
        }

        #[getter]
        fn first(&self) -> bool {
            self.0.first()
        }

        fn start(&self) -> i32 {
            self.0.start().code()
        }

        fn finish(&mut self, included: bool) -> i32 {
            self.0.finish(included).code()
        }
    }
}

/// Both transports consume exactly the same operations. There is no codec or
/// socket between an embedded Rust host and the scheduler.
pub trait Transport: Send + Sync {
    fn request(&self, operation: HostToCoreMessage) -> Result<CoreToHostMessage, String>;
    fn submit(
        &self,
        operation: HostToCoreMessage,
    ) -> futures::future::BoxFuture<'static, Result<CoreToHostMessage, String>>;
}

#[cfg(all(unix, feature = "tachyon"))]
impl Transport for tachyon::TachyonTransport {
    fn request(&self, operation: HostToCoreMessage) -> Result<CoreToHostMessage, String> {
        self.request_sync(operation)
    }

    fn submit(
        &self,
        operation: HostToCoreMessage,
    ) -> futures::future::BoxFuture<'static, Result<CoreToHostMessage, String>> {
        Box::pin(self.request_async(operation))
    }
}

impl<S: EventStore + 'static> Transport for Arc<Session<S>> {
    fn request(&self, operation: HostToCoreMessage) -> Result<CoreToHostMessage, String> {
        self.dispatch(operation)
    }

    fn submit(
        &self,
        operation: HostToCoreMessage,
    ) -> futures::future::BoxFuture<'static, Result<CoreToHostMessage, String>> {
        let session = self.clone();
        Box::pin(async move { session.dispatch_async(operation).await })
    }
}
