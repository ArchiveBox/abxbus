use crate::{
    protocol::{CoreToHostMessage as Reply, HostToCoreMessage as Request},
    Core,
};
pub use abxbus::tachyon::TachyonTransport;
use futures::{executor::ThreadPool, FutureExt};
use std::{
    io,
    os::unix::net::{UnixListener, UnixStream},
    path::Path,
    sync::{mpsc, Arc},
    thread,
};

fn serve(core: Arc<Core>, control: UnixStream, path: &Path, pool: ThreadPool) -> io::Result<()> {
    let (mut writer, mut reader) = abxbus::tachyon::accept(control, path)?;
    let session = core.connect();
    // A large response may block on flow control. Its sender must not be
    // the reader responsible for delivering that same acknowledgement.
    let (out, responses) = mpsc::channel::<(u64, Option<Reply>)>();
    thread::Builder::new().spawn(move || {
        let mut closing = None;
        for (id, reply) in responses {
            if let Some(reply) = reply {
                if writer.send(&(id, reply)).is_err() {
                    return;
                }
            } else {
                closing = Some(id);
            }
        }
        // Every pending request owns a sender. Only acknowledge close
        // once all its replies have reached the ring, in either order.
        if let Some(id) = closing {
            let _ = writer.send(&(id, Reply::Ok));
        }
    })?;
    let result = loop {
        let (id, request) = match reader.receive::<(u64, Request)>() {
            Ok(request) => request,
            Err(e) => break Err(e),
        };
        if matches!(request, Request::CloseSession) {
            session.close();
            let _ = out.send((id, None));
            drop(out);
            // Closing wakes outstanding waits. Their replies can fill the
            // window, so keep consuming credits until Writer shuts down
            // the socket. Never dispatch another request after close.
            let _ = reader.receive::<(u64, Request)>();
            return Ok(());
        }
        let session = session.clone();
        let out = out.clone();
        // Poll once in wire order. Only actual pending waits need an
        // executor; registration, emit and handler outcomes usually finish
        // inline. Blocking here would prevent a host answering its own call.
        let mut operation = Box::pin(async move {
            let reply = std::panic::AssertUnwindSafe(session.dispatch_async(request))
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err("invalid operation".into()))
                .unwrap_or_else(|message| Reply::Error { message });
            let _ = out.send((id, Some(reply)));
        });
        if operation.as_mut().now_or_never().is_none() {
            pool.spawn_ok(operation);
        }
    };
    session.close();
    result
}

pub fn listen(listener: UnixListener, core: Arc<Core>) -> io::Result<()> {
    let path = listener
        .local_addr()?
        .as_pathname()
        .ok_or_else(|| io::Error::other("expected a socket path"))?
        .to_owned();
    let pool = ThreadPool::new()?;
    for stream in listener.incoming() {
        let stream = stream?;
        let path = path.clone();
        let core = core.clone();
        let pool = pool.clone();
        thread::Builder::new().spawn(move || {
            if let Err(e) = serve(core, stream, &path, pool) {
                if e.kind() != io::ErrorKind::UnexpectedEof {
                    eprintln!("abxbus session: {e}");
                }
            }
        })?;
    }
    Ok(())
}
