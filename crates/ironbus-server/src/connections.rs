// SPDX-License-Identifier: MIT OR Apache-2.0
//! The connections of clients that are open at the moment, so that the broker can end all of them at once.
//!
//! A node of a cluster does that when it does not lead any more. Its clients then notice at once that they have to go to another one,
//! also those that wait for messages.

use std::collections::BTreeMap;
use std::io::{self, IoSlice, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::ops::Deref;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// The socket of a client. Its clones are the same socket, so another thread can close the connection.
#[derive(Clone, Debug)]
pub(crate) struct Socket(Arc<TcpStream>);

impl From<TcpStream> for Socket {
    fn from(stream: TcpStream) -> Socket {
        Socket(Arc::new(stream))
    }
}

impl Deref for Socket {
    type Target = TcpStream;

    fn deref(&self) -> &TcpStream {
        &self.0
    }
}

impl Read for Socket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (&*self.0).read(buf)
    }
}

impl Write for Socket {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        (&*self.0).write(buf)
    }

    // TLS uses this one.
    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        (&*self.0).write_vectored(bufs)
    }

    fn flush(&mut self) -> io::Result<()> {
        (&*self.0).flush()
    }
}

/// The sockets of all clients.
#[derive(Debug, Default)]
pub struct Connections(Mutex<Open>);

#[derive(Debug, Default)]
struct Open {
    /// The number of the next one.
    next: u64,
    sockets: BTreeMap<u64, Socket>,
}

impl Connections {
    fn open(&self) -> MutexGuard<'_, Open> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds the connection of `socket`, until the [`Entry`] is dropped.
    pub(crate) fn add(self: &Arc<Self>, socket: &Socket) -> Entry {
        let mut open = self.open();
        let number = open.next;
        open.next += 1;
        open.sockets.insert(number, socket.clone());
        Entry {
            connections: Arc::clone(self),
            number,
        }
    }

    /// Ends all connections that are open now. The threads that serve them notice that when they use the socket the next time.
    pub fn close_all(&self) {
        for socket in self.open().sockets.values() {
            // Otherwise, the client has already closed it.
            let _ = socket.shutdown(Shutdown::Both);
        }
    }
}

/// One of the [`Connections`].
#[derive(Debug)]
pub(crate) struct Entry {
    connections: Arc<Connections>,
    number: u64,
}

impl Drop for Entry {
    fn drop(&mut self) {
        self.connections.open().sockets.remove(&self.number);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::ErrorKind;
    use std::net::TcpListener;
    use std::time::Duration;

    /// Both ends of a connection.
    fn pair(listener: &TcpListener) -> (Socket, TcpStream) {
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        (listener.accept().unwrap().0.into(), client)
    }

    #[test]
    fn only_the_open_ones_are_closed() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let connections = Arc::<Connections>::default();
        let (first, mut at_first) = pair(&listener);
        let (second, mut at_second) = pair(&listener);
        let (third, mut at_third) = pair(&listener);
        let entries = [&first, &second].map(|socket| connections.add(socket));
        // This one is not served any more, but its socket is still there.
        drop(connections.add(&third));
        connections.close_all();
        for client in [&mut at_first, &mut at_second] {
            assert_eq!(client.read(&mut [0]).unwrap(), 0);
        }
        let time = Some(Duration::from_millis(50));
        at_third.set_read_timeout(time).unwrap();
        let error = at_third.read(&mut [0]).unwrap_err();
        assert!(
            matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut),
            "{error}"
        );
        drop(entries);
        assert!(connections.open().sockets.is_empty());
        assert_eq!(Arc::strong_count(&first.0), 1);
    }
}
