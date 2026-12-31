use crate::{
    protocol::{CoreToHostMessage, HostToCoreMessage, PROTOCOL_VERSION},
    Core, Transport,
};
use parking_lot::Mutex;
use serde::{de::DeserializeOwned, Serialize};
use std::{
    io::{self, Read, Write},
    os::unix::net::{UnixListener, UnixStream},
    path::Path,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};
use tachyon_ipc::Bus;

const CAPACITY: usize = 1 << 20;
// Tachyon 0.5.1 only publishes the consumer tail every 32 commits. Its
// exported flush() flushes TX, not RX. Fit 32 frames, alignment and a
// wraparound skip even when the payload spans multiple turns of the ring.
const FRAME: usize = 30 * 1024;
const MORE: u32 = 1;
const LAST: u32 = 2;

struct Channel {
    tx: Bus,
    rx: Bus,
    control: UnixStream,
}

fn error(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

impl Channel {
    // Tachyon releases the rendezvous socket after mapping the ring. Retain a
    // control socket for wakeups and EOF so a dead peer cannot strand a wait.
    // Only frame notifications flow here; all data goes through shared memory.
    fn send<T: Serialize>(&mut self, msg: &T) -> io::Result<()> {
        let bytes = rmp_serde::to_vec_named(msg).map_err(error)?;
        for (i, chunk) in bytes.chunks(FRAME).enumerate() {
            let more = (i + 1) * FRAME < bytes.len();
            self.tx
                .send(chunk, if more { MORE } else { LAST })
                .map_err(error)?;
            self.control.write_all(&[1])?;
            if more {
                self.signal()?;
            }
        }
        Ok(())
    }

    fn signal(&mut self) -> io::Result<()> {
        let mut b = [0];
        self.control.read_exact(&mut b)?;
        if b != [1] {
            return Err(error("invalid frame notification"));
        }
        Ok(())
    }

    fn receive<T: DeserializeOwned>(&mut self) -> io::Result<T> {
        let mut pending = Vec::new();
        loop {
            self.signal()?;
            let guard = self.rx.acquire_rx(0).map_err(error)?;
            match guard.type_id {
                LAST if pending.is_empty() => {
                    return rmp_serde::from_slice(guard.data()).map_err(error)
                }
                LAST => {
                    pending.extend_from_slice(guard.data());
                    return rmp_serde::from_slice(&pending).map_err(error);
                }
                MORE if guard.actual_size == FRAME => {
                    pending.extend_from_slice(guard.data());
                    guard.commit().map_err(error)?;
                    self.control.write_all(&[1])?;
                }
                _ => return Err(error("invalid frame")),
            }
        }
    }
}

pub struct TachyonTransport(Mutex<Channel>);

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
        let tx = attach(0)?;
        let rx = attach(1)?;
        Ok(Self(Mutex::new(Channel { tx, rx, control })))
    }
}

impl Transport for TachyonTransport {
    fn request(&self, operation: HostToCoreMessage) -> Result<CoreToHostMessage, String> {
        let mut channel = self.0.lock();
        channel.send(&operation).map_err(|e| e.to_string())?;
        match channel.receive().map_err(|e| e.to_string())? {
            CoreToHostMessage::Error { message } => Err(message),
            reply => Ok(reply),
        }
    }
}

fn serve(core: Arc<Core>, mut control: UnixStream, path: &Path) -> io::Result<()> {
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
    let tx = listen(1)?;
    let mut channel = Channel { tx, rx, control };
    let session = core.connect();
    loop {
        let request = channel.receive()?;
        let close = matches!(request, HostToCoreMessage::CloseSession);
        let reply = session
            .dispatch(request)
            .unwrap_or_else(|message| CoreToHostMessage::Error { message });
        channel.send(&reply)?;
        if close {
            return Ok(());
        }
    }
}

pub fn listen(listener: UnixListener, core: Arc<Core>) -> io::Result<()> {
    let path = listener
        .local_addr()?
        .as_pathname()
        .ok_or_else(|| error("expected a socket path"))?
        .to_owned();
    for stream in listener.incoming() {
        let stream = stream?;
        let path = path.clone();
        let core = core.clone();
        thread::spawn(move || {
            if let Err(e) = serve(core, stream, &path) {
                if e.kind() != io::ErrorKind::UnexpectedEof {
                    eprintln!("abxbus session: {e}");
                }
            }
        });
    }
    Ok(())
}
