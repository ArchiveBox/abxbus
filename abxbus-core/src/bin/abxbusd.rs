use abxbus_core::{tachyon, Core, InMemoryStore};
use std::{io, os::unix::net::UnixListener, sync::Arc};

fn main() -> io::Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .expect("usage: abxbusd <socket-path>");
    let listener = UnixListener::bind(&path)?;
    println!("abxbusd listening on {}", path.to_string_lossy());
    tachyon::listen(listener, Arc::new(Core::new(InMemoryStore::default())))
}
