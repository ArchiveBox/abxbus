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
