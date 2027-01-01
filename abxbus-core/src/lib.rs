//! The native abxbus runtime is the only scheduler. A session owns its
//! registrations, references to emitted events, and outstanding invocations.
pub use abxbus;
mod ffi;
pub mod protocol;
mod session;
#[cfg(feature = "tachyon")]
pub mod tachyon;
pub use session::{Core, EventStore, InMemoryStore, Session};

use protocol::{CoreToHostMessage, HostToCoreMessage};
use std::sync::Arc;

#[cfg(feature = "python")]
#[pyo3::pymodule]
mod _core {
    use pyo3::prelude::*;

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
    }

    #[pyclass]
    struct HandlerDispatch(abxbus::dispatch::HandlerDispatch);

    #[pymethods]
    impl HandlerDispatch {
        #[new]
        fn new(parallel: bool, first: bool, count: usize) -> Self {
            Self(abxbus::dispatch::HandlerDispatch::new(parallel, first, count))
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
}

impl<S: EventStore + 'static> Transport for Arc<Session<S>> {
    fn request(&self, operation: HostToCoreMessage) -> Result<CoreToHostMessage, String> {
        self.dispatch(operation)
    }
}
