use crate::{
    protocol::{CoreToHostMessage as Reply, HostToCoreMessage as Request, PROTOCOL_VERSION},
    Core, Transport,
};
use futures::{
    channel::oneshot,
    executor::{block_on, ThreadPool},
    FutureExt,
};
use parking_lot::Mutex;
use serde::{de::DeserializeOwned, Serialize};
use std::{
    collections::HashMap,
    io::{self, Read, Write},
    net::Shutdown,
    os::unix::net::{UnixListener, UnixStream},
    path::Path,
    sync::{mpsc, Arc},
    thread,
    time::{Duration, Instant},
};
use tachyon_ipc::Bus;

const CAPACITY: usize = 1 << 20;
// Tachyon 0.5.1 publishes RX progress in groups of 32, not on each
// commit. Leave room for another 16 outstanding frames, alignment and
// one wraparound skip. Otherwise a healthy reader can hit BufferFull.
const FRAME: usize = 20 * 1024;
const WINDOW: usize = 16;
const MORE: u32 = 1;
const LAST: u32 = 2;
const READY: u8 = 1;
const CONSUMED: u8 = 2;

struct Writer {
    tx: Bus,
    control: UnixStream,
    credits: mpsc::Receiver<()>,
    sent: usize,
}

struct Reader {
    rx: Bus,
    control: UnixStream,
    credits: mpsc::Sender<()>,
    received: usize,
}

fn error(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

fn split(tx: Bus, rx: Bus, control: UnixStream) -> io::Result<(Writer, Reader)> {
    let (send, recv) = mpsc::channel();
    Ok((
        Writer {
            tx,
            control: control.try_clone()?,
            credits: recv,
            sent: 0,
        },
        Reader {
            rx,
            control,
            credits: send,
            received: 0,
        },
    ))
}

impl Writer {
    // Each direction has exactly one ring producer. The socket is for
    // wakeups, flow control and EOF only; payloads stay in shared memory.
    fn send<T: Serialize>(&mut self, msg: &T) -> io::Result<()> {
        let bytes = rmp_serde::to_vec_named(msg).map_err(error)?;
        for (i, chunk) in bytes.chunks(FRAME).enumerate() {
            if self.sent == WINDOW {
                self.credits.recv().map_err(error)?;
                self.sent = 0;
            }
            let more = (i + 1) * FRAME < bytes.len();
            self.tx
                .send(chunk, if more { MORE } else { LAST })
                .map_err(error)?;
            self.control.write_all(&[READY])?;
            self.sent += 1;
        }
        Ok(())
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        // Wake our reader as well as the peer, including on a partial send.
        let _ = self.control.shutdown(Shutdown::Both);
    }
}

impl Reader {
    fn receive<T: DeserializeOwned>(&mut self) -> io::Result<T> {
        let mut pending = Vec::new();
        loop {
            let mut signal = [0];
            self.control.read_exact(&mut signal)?;
            match signal[0] {
                CONSUMED => {
                    self.credits.send(()).map_err(error)?;
                    continue;
                }
                READY => (),
                _ => return Err(error("invalid frame notification")),
            }
            let guard = self.rx.acquire_rx(0).map_err(error)?;
            let reply = match guard.type_id {
                LAST if pending.is_empty() => {
                    Some(rmp_serde::from_slice(guard.data()).map_err(error)?)
                }
                LAST => {
                    pending.extend_from_slice(guard.data());
                    Some(rmp_serde::from_slice(&pending).map_err(error)?)
                }
                MORE if guard.actual_size == FRAME => {
                    pending.extend_from_slice(guard.data());
                    None
                }
                _ => return Err(error("invalid frame")),
            };
            guard.commit().map_err(error)?;
            self.received += 1;
            if self.received == WINDOW {
                self.control.write_all(&[CONSUMED])?;
                self.received = 0;
            }
            if let Some(reply) = reply {
                return Ok(reply);
            }
        }
    }
}

#[derive(Default)]
struct Pending {
    next: u64,
    replies: HashMap<u64, oneshot::Sender<Reply>>,
    closed: bool,
}

pub struct TachyonTransport {
    writer: Mutex<Writer>,
    pending: Arc<Mutex<Pending>>,
}

impl TachyonTransport {
    pub fn connect(path: &Path) -> io::Result<Self> {
        let mut control = UnixStream::connect(path)?;
        control.write_all(&PROTOCOL_VERSION.to_le_bytes())?;
        let mut token = [0; 36];
        control.read_exact(&mut token)?;
        let token = std::str::from_utf8(&token).map_err(error)?;
        if !token.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-') {
            return Err(error("invalid session id"));
        }
        let attach = |direction| {
            let socket = path.with_file_name(format!("{token}.{direction}"));
            let socket = socket
                .to_str()
                .ok_or_else(|| error("invalid socket path"))?;
            // Upstream listen() blocks through the FD transfer and has no
            // ready callback. Only rendezvous is asynchronous, never dispatch.
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                match Bus::connect(socket) {
                    Ok(bus) => return Ok(bus),
                    Err(e) if Instant::now() >= deadline => return Err(error(e)),
                    Err(_) => thread::yield_now(),
                }
            }
        };
        let (writer, mut reader) = split(attach(0)?, attach(1)?, control)?;
        let pending = Arc::new(Mutex::new(Pending::default()));
        let incoming = pending.clone();
        thread::Builder::new().spawn(move || {
            while let Ok((id, reply)) = reader.receive::<(u64, Reply)>() {
                let waiter = incoming.lock().replies.remove(&id);
                if let Some(waiter) = waiter {
                    let _ = waiter.send(reply);
                }
            }
            let mut pending = incoming.lock();
            pending.closed = true;
            pending.replies.clear();
        })?;
        Ok(Self {
            writer: Mutex::new(writer),
            pending,
        })
    }

    // Start the request synchronously so emit/registration order on one
    // session is unambiguous. No lock survives into the returned future.
    pub fn request_async(
        &self,
        request: Request,
    ) -> impl std::future::Future<Output = Result<Reply, String>> {
        let (tx, rx) = oneshot::channel();
        let mut writer = self.writer.lock();
        let sent = {
            let mut pending = self.pending.lock();
            if pending.closed {
                Err("session closed".to_string())
            } else {
                let id = pending.next;
                pending.next += 1;
                pending.replies.insert(id, tx);
                drop(pending);
                writer.send(&(id, request)).map_err(|e| {
                    let _ = writer.control.shutdown(Shutdown::Both);
                    e.to_string()
                })
            }
        };
        async move {
            sent?;
            match rx.await.map_err(|_| "session closed")? {
                Reply::Error { message } => Err(message),
                reply => Ok(reply),
            }
        }
    }
}

impl Transport for TachyonTransport {
    fn request(&self, operation: Request) -> Result<Reply, String> {
        block_on(self.request_async(operation))
    }
}

fn serve(
    core: Arc<Core>,
    mut control: UnixStream,
    path: &Path,
    pool: ThreadPool,
) -> io::Result<()> {
    let mut version = [0; 2];
    control.read_exact(&mut version)?;
    if u16::from_le_bytes(version) != PROTOCOL_VERSION {
        return Err(error("incompatible protocol version"));
    }
    let token = abxbus::id::uuid_v7_string();
    control.write_all(token.as_bytes())?;
    let listen = |direction| {
        let socket = path.with_file_name(format!("{token}.{direction}"));
        Bus::listen(
            socket
                .to_str()
                .ok_or_else(|| error("invalid socket path"))?,
            CAPACITY,
        )
        .map_err(error)
    };
    let rx = listen(0)?;
    let (mut writer, mut reader) = split(listen(1)?, rx, control)?;
    let session = core.connect();
    // A large response may block on flow control. Its sender must not be
    // the reader responsible for delivering that same acknowledgement.
    let (out, responses) = mpsc::channel::<(u64, Reply)>();
    thread::Builder::new().spawn(move || {
        for reply in responses {
            if writer.send(&reply).is_err() {
                break;
            }
        }
    })?;
    let result = loop {
        let (id, request) = match reader.receive::<(u64, Request)>() {
            Ok(request) => request,
            Err(e) => break Err(e),
        };
        let close = matches!(request, Request::CloseSession);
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
            let _ = out.send((id, reply));
        });
        if operation.as_mut().now_or_never().is_none() {
            pool.spawn_ok(operation);
        }
        if close {
            break Ok(());
        }
    };
    session.close();
    result
}

pub fn listen(listener: UnixListener, core: Arc<Core>) -> io::Result<()> {
    let path = listener
        .local_addr()?
        .as_pathname()
        .ok_or_else(|| error("expected a socket path"))?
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
