use crate::protocol::{CoreToHostMessage as Reply, HostToCoreMessage as Request, PROTOCOL_VERSION};
use futures::channel::oneshot;
use parking_lot::Mutex;
use serde::{de::DeserializeOwned, Serialize};
use std::{
    collections::HashMap,
    io::{self, Read, Write},
    net::Shutdown,
    os::unix::net::UnixStream,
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

pub struct Writer {
    tx: Bus,
    control: UnixStream,
    credits: mpsc::Receiver<()>,
    sent: usize,
}

pub struct Reader {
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
    pub fn send<T: Serialize>(&mut self, msg: &T) -> io::Result<()> {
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
    pub fn receive<T: DeserializeOwned>(&mut self) -> io::Result<T> {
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
                // CloseSession may have already closed the peer's socket.
                // A failed credit for the *next* window must not discard a
                // complete reply already consumed from the ring.
                if let Err(err) = self.control.write_all(&[CONSUMED]) {
                    let _ = self.control.shutdown(Shutdown::Both);
                    return reply.ok_or(err);
                }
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
                // Close is the final request. The reader still delivers
                // every outstanding response while its writer drains.
                pending.closed = matches!(request, Request::CloseSession);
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

impl TachyonTransport {
    pub fn request_sync(&self, operation: Request) -> Result<Reply, String> {
        // Registration and emit are synchronous, including when called
        // from a Rust future. The reader thread alone resolves this reply;
        // nesting futures::executor::block_on here would panic.
        pollster::block_on(self.request_async(operation))
    }
}

pub fn accept(mut control: UnixStream, path: &Path) -> io::Result<(Writer, Reader)> {
    let mut version = [0; 2];
    control.read_exact(&mut version)?;
    if u16::from_le_bytes(version) != PROTOCOL_VERSION {
        return Err(error("incompatible protocol version"));
    }
    let token = crate::id::uuid_v7_string();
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
    split(listen(1)?, rx, control)
}
