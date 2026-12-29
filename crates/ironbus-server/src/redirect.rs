// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a node of a cluster does for clients while another one leads: it tells them which one that is.
//!
//! Only the node that leads runs a broker. All others answer the first request of each client with a
//! [`NotLeader`](FrameType::NotLeader), which has the address of the leader, and close the connection. The clients of this repository
//! go on there by themselves.
//!
//! They answer before a login, because the address of a node is no secret.

use std::io::{self, ErrorKind, Read as _, Write as _};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ironbus_proto::frame::{decode_frame_with_cap, encode_frame, FrameDecode, FrameType};
use ironbus_proto::message::{encode_not_leader, NotLeaderBody};

use crate::obs::Throttle;
use crate::places::Place;
use crate::preauth::PreAuthGuard;
use crate::server::{set_nodelay_best_effort, TlsTermination};

/// How long a client can take for its first request, and for hearing the answer.
const CLIENT_TIME: Duration = Duration::from_secs(5);

/// How often the loop looks for new connections, and whether it has to end.
const ACCEPT_TIME: Duration = Duration::from_millis(50);

/// How many bytes the first request can have. It says what the client can do, and has its login.
const REQUEST_BYTES: u32 = 128 << 10;

/// Who gets an answer, and which one.
pub struct Redirect<'a> {
    /// Where clients reach the leader, if that is known.
    pub leader: &'a (dyn Fn() -> Option<String> + Sync),
    /// How many clients can wait for their answer at the same time.
    pub max_connections: usize,
    /// The same as for a broker.
    pub tls: TlsTermination,
    /// The same as for a broker.
    pub preauth: Option<Arc<PreAuthGuard>>,
}

impl Redirect<'_> {
    /// Answers all clients that come to `listener`, until `is_stopped` is set.
    ///
    /// # Errors
    /// If the listener cannot be used.
    pub fn run(&self, listener: &TcpListener, is_stopped: &AtomicBool) -> io::Result<()> {
        listener.set_nonblocking(true)?;
        let start = Instant::now();
        let mut throttle = Throttle::default();
        let count = Arc::new(AtomicUsize::new(0));
        while !is_stopped.load(Ordering::Acquire) {
            let problem = match listener.accept() {
                Ok((stream, address)) => {
                    let half_open = match &self.preauth {
                        Some(guard) => guard.on_accept(address.ip()).map(Some),
                        None => Ok(None),
                    };
                    let place = Place::take(&count, self.max_connections);
                    // Otherwise, too many clients come from there, or have come at all. They try again later.
                    let (Ok(half_open), Some(place)) = (half_open, place) else {
                        continue;
                    };
                    let (tls, leader) = (self.tls.clone(), (self.leader)());
                    let thread = std::thread::Builder::new().name("ironbus-redirect".to_owned());
                    let started = thread.spawn(move || {
                        if let Err(error) = answer(stream, &tls, leader.as_deref()) {
                            tracing::debug!(%error, "could not tell a client which node leads");
                        }
                        drop((place, half_open));
                    });
                    match started {
                        Ok(_) => continue,
                        Err(error) => error,
                    }
                }
                Err(error) => error,
            };
            if problem.kind() != ErrorKind::WouldBlock {
                let now = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
                if let Some(held_back) = throttle.admit(now) {
                    tracing::warn!(%problem, held_back, "cannot accept a connection");
                }
            }
            std::thread::sleep(ACCEPT_TIME);
        }
        Ok(())
    }
}

/// Waits for the first request, and says who leads.
fn answer(stream: TcpStream, tls: &TlsTermination, leader: Option<&str>) -> io::Result<()> {
    // On some systems, it has this from the listener.
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(CLIENT_TIME))?;
    stream.set_write_timeout(Some(CLIENT_TIME))?;
    set_nodelay_best_effort(&stream);
    let end = Instant::now() + CLIENT_TIME;
    let mut stream = tls.wrap(stream)?;
    let mut request = Vec::new();
    let mut buf = [0; 4 << 10];
    loop {
        match decode_frame_with_cap(&request, REQUEST_BYTES) {
            Ok(FrameDecode::Incomplete { .. }) => {}
            Ok(_) => break,
            // This is no client.
            Err(error) => return Err(io::Error::other(error.to_string())),
        }
        let len = stream.read(&mut buf)?;
        if len == 0 || Instant::now() > end {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        request.extend_from_slice(&buf[..len]);
    }
    let mut body = Vec::new();
    let leader_hint = leader.unwrap_or_default();
    let encoded = encode_not_leader(&NotLeaderBody { leader_hint }, &mut body);
    encoded.map_err(|error| io::Error::other(error.to_string()))?;
    let mut reply = Vec::new();
    let encoded = encode_frame(FrameType::NotLeader, &body, &mut reply);
    encoded.map_err(|error| io::Error::other(error.to_string()))?;
    stream.write_all(&reply)?;
    stream.flush()?;
    // If something has come that nobody has read, closing the connection would throw the answer away.
    let socket = stream.socket();
    socket.shutdown(Shutdown::Write)?;
    while Instant::now() < end && matches!((&*socket).read(&mut buf), Ok(1..)) {}
    Ok(())
}

#[cfg(test)]
mod tests;
