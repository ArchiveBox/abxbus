use crate::{protocol::HostToCoreMessage, Transport};
use napi::{
    bindgen_prelude::{Function, Object},
    threadsafe_function::ThreadsafeFunctionCallMode,
    Env, Error, Result,
};
use napi_derive::napi;
use serde_json::Value;

#[napi]
pub struct TachyonTransport(crate::tachyon::TachyonTransport);

#[napi]
impl TachyonTransport {
    #[napi(constructor)]
    pub fn new(path: String) -> Result<Self> {
        crate::tachyon::TachyonTransport::connect(path.as_ref())
            .map(Self)
            .map_err(|error| Error::from_reason(error.to_string()))
    }

    #[napi]
    pub fn request(&self, request: Value) -> Result<Value> {
        let operation: HostToCoreMessage = serde_json::from_value(request)?;
        let reply = self.0.request(operation).map_err(Error::from_reason)?;
        Ok(serde_json::to_value(reply)?)
    }

    #[napi]
    pub fn wait_invocation(&self, callback: Function<'_, Value, ()>) -> Result<()> {
        // A passive subscription must not keep an otherwise idle Node
        // environment alive. Explicit waits below remain referenced.
        let callback = callback
            .build_threadsafe_function::<Value>()
            .callee_handled::<true>()
            .weak::<true>()
            .build()?;
        let reply = self
            .0
            .request_async(HostToCoreMessage::WaitInvocation { timeout: None });
        crate::reply_pool().spawn_ok(async move {
            let result = reply
                .await
                .map_err(Error::from_reason)
                .and_then(|message| Ok(serde_json::to_value(message)?));
            callback.call(result, ThreadsafeFunctionCallMode::NonBlocking);
        });
        Ok(())
    }

    #[napi]
    pub fn request_async<'a>(&self, env: &'a Env, request: Value) -> Result<Object<'a>> {
        let operation: HostToCoreMessage = serde_json::from_value(request)?;
        let (deferred, promise) = env.create_deferred::<Value, _>()?;
        // Submit on the calling thread to preserve order with sync emit.
        // A blocking wait on the libuv pool can deadlock when every worker
        // is waiting for a callback that needs another operation.
        let reply = self.0.request_async(operation);
        crate::reply_pool().spawn_ok(async move {
            match reply.await {
                Ok(reply) => deferred.resolve(move |_| Ok(serde_json::to_value(reply)?)),
                Err(message) => deferred.reject(Error::from_reason(message)),
            }
        });
        Ok(promise)
    }
}
