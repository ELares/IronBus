// SPDX-License-Identifier: MIT OR Apache-2.0
//! A broker that a test scripts frame by frame, to decide exactly what is sent and when.

// Every test file compiles its own copy, and none uses all of it.
#![allow(dead_code)]

use ironbus_core::clock::Clock as _;
use ironbus_proto::frame::{decode_frame, encode_frame, FrameDecode, FrameType};
use ironbus_proto::message::{
    encode_deliver, encode_flow_end, encode_info, encode_pub_ack, DeliverBody, FlowEndBody,
    InfoBody, PubAckBody,
};
use ironbus_server::clock::SystemClock;
use ironbus_server::liveness::LivenessBeacon;
use ironbus_server::redirect::redirect;
use ironbus_server::server::{Clients, TlsTermination};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

/// What a connection runs over: plain TCP, or a TLS session on top of it.
trait Transport: Read + Write + Send {}
impl<T: Read + Write + Send> Transport for T {}

/// The broker's end of one connection, on a blocking thread as in the real broker.
pub struct Peer {
    transport: Box<dyn Transport>,
    buf: Vec<u8>,
    /// How long to pause before each read of at most 4 KiB, to be slower than the client.
    pub pause: Duration,
}

impl Peer {
    /// The next request, or `None` once the client has hung up.
    pub fn recv(&mut self) -> Option<(FrameType, Vec<u8>)> {
        loop {
            if let FrameDecode::Frame {
                type_tag,
                body,
                consumed,
            } = decode_frame(&self.buf).unwrap()
            {
                let request = (FrameType::from_u8(type_tag).unwrap(), body.to_vec());
                self.buf.drain(..consumed);
                return Some(request);
            }
            std::thread::sleep(self.pause);
            let mut chunk = [0u8; 4096];
            match self.transport.read(&mut chunk) {
                Ok(n) if n > 0 => self.buf.extend_from_slice(&chunk[..n]),
                _ => return None,
            }
        }
    }

    /// Sends the frames in ONE write, as the broker flushes everything a request produced.
    pub fn send(&mut self, frames: &[(FrameType, Vec<u8>)]) {
        let mut wire = Vec::new();
        for (ty, body) in frames {
            encode_frame(*ty, body, &mut wire).unwrap();
        }
        // The client may already have given up on this connection.
        let _ = self
            .transport
            .write_all(&wire)
            .and_then(|()| self.transport.flush());
    }

    /// Sends one frame in many small pieces, for about as long as `time`.
    pub fn trickle(&mut self, frame: &(FrameType, Vec<u8>), time: Duration) {
        let mut wire = Vec::new();
        encode_frame(frame.0, &frame.1, &mut wire).unwrap();
        for piece in wire.chunks(wire.len().div_ceil(32)) {
            std::thread::sleep(time / 32);
            let _ = self
                .transport
                .write_all(piece)
                .and_then(|()| self.transport.flush());
        }
    }

    /// Answers what a streaming consumer asks first: it subscribes, and wants to know where its group has got to.
    pub fn start_streaming(&mut self, position: u64) {
        assert_eq!(self.recv().unwrap().0, FrameType::SubTo);
        self.send(&[ok()]);
        assert_eq!(self.recv().unwrap().0, FrameType::StreamFetch);
        self.send(&[start_at(position)]);
    }

    /// Answers every request with whatever `answer` returns, until the client hangs up.
    pub fn serve(mut self, mut answer: impl FnMut(FrameType, &[u8]) -> Vec<(FrameType, Vec<u8>)>) {
        while let Some((ty, body)) = self.recv() {
            let frames = answer(ty, &body);
            self.send(&frames);
        }
    }
}

/// Starts a broker for one connection. It completes the handshake, confirming every capability, and
/// hands the connection to `script`.
pub fn broker(script: impl FnOnce(Peer) + Send + 'static) -> SocketAddr {
    late_broker(0, script)
}

/// [`broker`], but it ends so many connections before that, as a node of a cluster does when it begins to lead.
pub fn late_broker(ended: usize, script: impl FnOnce(Peer) + Send + 'static) -> SocketAddr {
    accept_one(ended, |socket| Box::new(socket), script)
}

/// [`broker`] over TLS, for a client that connects with [`tls`].
#[cfg(feature = "tls")]
pub fn tls_broker(script: impl FnOnce(Peer) + Send + 'static) -> SocketAddr {
    use tokio_rustls::rustls::{ServerConnection, StreamOwned};

    let config = ironbus_server::tls::server_config_from_pem(TLS_CERT, TLS_KEY).unwrap();
    let session = ServerConnection::new(std::sync::Arc::new(config)).unwrap();
    accept_one(
        0,
        |socket| Box::new(StreamOwned::new(session, socket)),
        script,
    )
}

/// How a client trusts [`tls_broker`].
#[cfg(feature = "tls")]
pub fn tls() -> ironbus_client_async::TlsClientConfig {
    ironbus_client_async::TlsClientConfig::new(TLS_CERT.to_vec(), "localhost")
}

fn accept_one(
    ended: usize,
    transport: impl FnOnce(TcpStream) -> Box<dyn Transport> + Send + 'static,
    script: impl FnOnce(Peer) + Send + 'static,
) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for number in 0..ended {
            let (mut socket, _) = listener.accept().unwrap();
            if number % 2 == 0 {
                // The client gets another error if it was heard.
                let _ = socket.read(&mut [0; 4096]);
            }
        }
        let (socket, _) = listener.accept().unwrap();
        let mut peer = Peer {
            transport: transport(socket),
            buf: Vec::new(),
            pause: Duration::ZERO,
        };
        assert_eq!(peer.recv().unwrap().0, FrameType::Connect);
        let mut info = Vec::new();
        encode_info(
            &InfoBody {
                ephemeral_groups: true,
                only_new: true,
                streams_wait: true,
                streaming: true,
                streams: true,
                ..InfoBody::default()
            },
            &mut info,
        );
        peer.send(&[(FrameType::Info, info)]);
        script(peer);
    });
    addr
}

/// A node of a cluster that does not lead. Each time that a client asks it who does, it gives the next answer, or the last one again.
pub struct Follower {
    pub addr: SocketAddr,
    is_stopped: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Follower {
    pub fn start(answers: &[Option<SocketAddr>], tls: TlsTermination) -> Follower {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let is_stopped = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&is_stopped);
        let answers = answers.to_vec();
        let thread = std::thread::spawn(move || {
            let asked = AtomicUsize::new(0);
            let leader = || {
                let next = asked.fetch_add(1, Ordering::SeqCst).min(answers.len() - 1);
                answers[next].map(|leader| leader.to_string())
            };
            let clients = Clients {
                tls,
                ..Clients::new(8)
            };
            let clock = SystemClock::new();
            let progress = LivenessBeacon::new(clock.now_monotonic_nanos());
            redirect(&listener, &stop, &clock, &progress, &clients, &leader).unwrap();
        });
        Follower {
            addr,
            is_stopped,
            thread: Some(thread),
        }
    }
}

impl Drop for Follower {
    fn drop(&mut self) {
        self.is_stopped.store(true, Ordering::SeqCst);
        let _ = self.thread.take().map(JoinHandle::join);
    }
}

/// The address of a node that is gone.
pub fn nobody() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

/// How a [`Follower`] encrypts its connections for a client with [`tls`].
#[cfg(feature = "tls")]
pub fn tls_termination() -> TlsTermination {
    let config = ironbus_server::tls::server_config_from_pem(TLS_CERT, TLS_KEY).unwrap();
    TlsTermination::with_config(Arc::new(config))
}

pub fn pong() -> (FrameType, Vec<u8>) {
    (FrameType::Pong, Vec::new())
}

pub fn ok() -> (FrameType, Vec<u8>) {
    (FrameType::Ok, Vec::new())
}

pub fn pub_ack(offset: u64) -> (FrameType, Vec<u8>) {
    let mut body = Vec::new();
    encode_pub_ack(&PubAckBody { offset }, &mut body);
    (FrameType::PubAck, body)
}

/// The answer to a streaming fetch that wants no messages, only its start.
pub fn start_at(offset: u64) -> (FrameType, Vec<u8>) {
    let end = FlowEndBody {
        delivered: 0,
        start: Some(offset),
    };
    let mut body = Vec::new();
    encode_flow_end(&end, &mut body);
    (FrameType::FlowEnd, body)
}

pub fn flow_end() -> (FrameType, Vec<u8>) {
    (FrameType::FlowEnd, 0u32.to_le_bytes().to_vec())
}

/// A message whose payload is its own offset.
pub fn deliver(offset: u64) -> (FrameType, Vec<u8>) {
    deliver_with(offset, 0, b"", offset.to_string().as_bytes())
}

pub fn deliver_with(
    offset: u64,
    flags: u8,
    headers: &[u8],
    payload: &[u8],
) -> (FrameType, Vec<u8>) {
    let mut body = Vec::new();
    encode_deliver(
        &DeliverBody {
            offset,
            generation: 1,
            flags,
            timestamp_ms: 0,
            key: b"",
            headers,
            payload,
        },
        &mut body,
    )
    .unwrap();
    (FrameType::Deliver, body)
}

/// A self-signed certificate for "localhost" that is valid until 2100, and its key.
#[cfg(feature = "tls")]
const TLS_CERT: &[u8] = b"\
-----BEGIN CERTIFICATE-----
MIIBVzCB/aADAgECAhMjGIxpQAwb+081fMl2nX2WEMQ8MAoGCCqGSM49BAMCMB4x
HDAaBgNVBAMME2lyb25idXMtdGVzdC1zZXJ2ZXIwIBcNMjAwMTAxMDAwMDAwWhgP
MjEwMDAxMDEwMDAwMDBaMB4xHDAaBgNVBAMME2lyb25idXMtdGVzdC1zZXJ2ZXIw
WTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAAS4ZuCioex4thlFvAdYg6ER4GlPiFK/
yqG6VNwt0cp7LoCwHmOkcr6JLYLNSa2mar9F2nTFk2cSj49+OzMYbF+AoxgwFjAU
BgNVHREEDTALgglsb2NhbGhvc3QwCgYIKoZIzj0EAwIDSQAwRgIhAJ+smDY9Jybx
FoJDOjOor9Cb56IyQQ64ts0roLO5NVx9AiEAnB1pAliacK3UDfG6xKEig12h4tzf
UrjVOalNQ4uwFJg=
-----END CERTIFICATE-----
";
#[cfg(feature = "tls")]
const TLS_KEY: &[u8] = b"\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgWd4kisc5NnK6Nv0I
RL0rrbnn9ozoIOti7I4eisF3CHWhRANCAAS4ZuCioex4thlFvAdYg6ER4GlPiFK/
yqG6VNwt0cp7LoCwHmOkcr6JLYLNSa2mar9F2nTFk2cSj49+OzMYbF+A
-----END PRIVATE KEY-----
";
