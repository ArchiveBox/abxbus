use crate::{
    protocol::{CoreToHostMessage, HostToCoreMessage, PROTOCOL_VERSION},
    Core, InMemoryStore, Transport,
};
use futures::FutureExt;
use std::{
    ffi::{c_char, CStr, CString},
    ptr,
    sync::{Arc, OnceLock},
};

pub struct Client(Box<dyn Transport>);

#[no_mangle]
pub unsafe extern "C" fn abxbus_connect(version: u16, path: *const c_char) -> *mut Client {
    static CORE: OnceLock<Arc<Core>> = OnceLock::new();
    if version != PROTOCOL_VERSION {
        return ptr::null_mut();
    }
    if path.is_null() {
        let core = CORE.get_or_init(|| Arc::new(Core::new(InMemoryStore::default())));
        return Box::into_raw(Box::new(Client(Box::new(core.connect()))));
    }
    #[cfg(all(unix, feature = "tachyon"))]
    {
        // SAFETY: caller owns a NUL-terminated path for the duration of this call.
        if let Ok(path) = unsafe { CStr::from_ptr(path) }.to_str() {
            if let Ok(client) = crate::tachyon::TachyonTransport::connect(path.as_ref()) {
                return Box::into_raw(Box::new(Client(Box::new(client))));
            }
        }
    }
    ptr::null_mut()
}

#[no_mangle]
pub unsafe extern "C" fn abxbus_request(
    client: *const Client,
    request: *const c_char,
) -> *mut c_char {
    if client.is_null() || request.is_null() {
        return ptr::null_mut();
    }
    // Do not unwind across the C ABI when native argument validation panics.
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: the host keeps both input pointers alive until return.
        let (client, request) = unsafe { (&*client, CStr::from_ptr(request)) };
        let message = serde_json::from_slice::<HostToCoreMessage>(request.to_bytes())
            .map_err(|e| e.to_string())?;
        client.0.request(message)
    }))
    .unwrap_or_else(|_| Err("invalid operation".into()));
    encode(result)
}

fn encode(result: Result<CoreToHostMessage, String>) -> *mut c_char {
    let reply = result.unwrap_or_else(|message| CoreToHostMessage::Error { message });
    serde_json::to_vec(&reply)
        .ok()
        .and_then(|bytes| CString::new(bytes).ok())
        .map_or(ptr::null_mut(), CString::into_raw)
}

#[no_mangle]
pub unsafe extern "C" fn abxbus_request_async(
    client: *const Client,
    request: *const c_char,
    token: usize,
    callback: extern "C" fn(usize, *mut c_char),
) {
    // Poll the first step inline so the host can mix synchronous and
    // asynchronous operations without reordering emit, wait and close.
    // Only the token and callback survive submission, never host pointers.
    let submitted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if client.is_null() || request.is_null() {
            return Err("invalid operation".to_string());
        }
        let request = unsafe { CStr::from_ptr(request) };
        let operation = serde_json::from_slice(request.to_bytes()).map_err(|e| e.to_string())?;
        Ok(unsafe { &*client }.0.submit(operation))
    }))
    .unwrap_or_else(|_| Err("invalid operation".into()));
    let response = std::panic::AssertUnwindSafe(async move { submitted?.await }).catch_unwind();
    let mut response = Box::pin(response);
    let deliver = move |result: std::thread::Result<_>| {
        callback(
            token,
            encode(result.unwrap_or_else(|_| Err("invalid operation".into()))),
        )
    };
    if let Some(result) = response.as_mut().now_or_never() {
        deliver(result);
    } else {
        crate::reply_pool().spawn_ok(async move { deliver(response.await) });
    }
}

#[no_mangle]
pub unsafe extern "C" fn abxbus_reply_len(reply: *const c_char) -> usize {
    // A host that borrows the reply for decoding needs a bounded byte
    // slice, not a second allocation or an unbounded pointer scan.
    if reply.is_null() {
        return 0;
    }
    unsafe { CStr::from_ptr(reply) }.to_bytes().len()
}

#[no_mangle]
pub unsafe extern "C" fn abxbus_release(reply: *mut c_char) {
    // SAFETY: returned by abxbus_request and consumed exactly once.
    if !reply.is_null() {
        drop(unsafe { CString::from_raw(reply) });
    }
}

#[no_mangle]
pub unsafe extern "C" fn abxbus_disconnect(client: *mut Client) {
    // SAFETY: no request may still be using this handle when disconnected.
    if !client.is_null() {
        drop(unsafe { Box::from_raw(client) });
    }
}
