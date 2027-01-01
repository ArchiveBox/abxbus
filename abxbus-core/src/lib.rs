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

    #[cfg(all(unix, feature = "tachyon"))]
    #[pyclass(frozen)]
    struct TachyonTransport(crate::tachyon::TachyonTransport);

    #[cfg(all(unix, feature = "tachyon"))]
    #[pymethods]
    impl TachyonTransport {
        #[new]
        fn new(py: Python<'_>, path: String) -> PyResult<Self> {
            py.detach(|| crate::tachyon::TachyonTransport::connect(path.as_ref()))
                .map(Self)
                .map_err(Into::into)
        }

        fn request(&self, py: Python<'_>, request: &[u8]) -> PyResult<Vec<u8>> {
            use crate::Transport;
            let operation = serde_json::from_slice(request)
                .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
            py.detach(|| {
                self.0
                    .request(operation)
                    .and_then(|reply| serde_json::to_vec(&reply).map_err(|e| e.to_string()))
            })
            .map_err(pyo3::exceptions::PyRuntimeError::new_err)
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
            let reply = py.detach(|| self.0.request_async(operation));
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
    #[pyo3(signature = (slow, timeout))]
    fn should_warn(slow: Option<f64>, timeout: Option<f64>) -> bool {
        abxbus::dispatch::should_warn(slow.unwrap_or_default(), timeout.unwrap_or_default())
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

    #[pyclass]
    #[derive(Default)]
    struct AsyncLock {
        state: abxbus::dispatch::AsyncLockState<Py<PyAny>>,
    }

    #[pymethods]
    impl AsyncLock {
        #[new]
        fn new() -> Self {
            Self::default()
        }

        fn locked(&self) -> bool {
            self.state.in_use != 0
        }

        fn acquire(
            &mut self,
            py: Python<'_>,
            event_loop: &Bound<'_, PyAny>,
        ) -> PyResult<Option<Py<PyAny>>> {
            // asyncio owns Future instances; avoid allocating one for the
            // uncontended path. All callbacks are invoked on the owning loop.
            if !self.locked() {
                self.state.acquire(1, || unreachable!());
                return Ok(None);
            }
            let future = event_loop.call_method0("create_future")?.unbind();
            self.state.acquire(1, || future.clone_ref(py));
            Ok(Some(future))
        }

        fn release(&mut self) -> Option<Py<PyAny>> {
            self.state.release()
        }

        fn cancel(&mut self, future: &Bound<'_, PyAny>) -> Option<Py<PyAny>> {
            self.state.cancel(|waiter| waiter.is(future))
        }

        fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
            // A suspended task holds the lock through its context manager,
            // and its Future owns a bound callback back to that task.
            for waiter in &self.state.waiters {
                visit.call(waiter)?;
            }
            Ok(())
        }

        fn __clear__(&mut self) {
            self.state.waiters.clear();
        }
    }

    #[pyclass]
    struct HandlerDispatch(abxbus::dispatch::HandlerDispatch);

    #[pymethods]
    impl HandlerDispatch {
        #[new]
        fn new(parallel: bool, first: bool, count: usize) -> Self {
            Self(abxbus::dispatch::HandlerDispatch::new(
                parallel, first, count,
            ))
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
