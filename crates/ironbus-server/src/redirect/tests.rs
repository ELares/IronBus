// SPDX-License-Identifier: MIT OR Apache-2.0
//! What clients hear from a node that does not lead. The clients of this repository have tests of their own with it.

use super::*;
use crate::audit::{AuditEmitter, AuditSink};
use crate::clock::SystemClock;
use crate::preauth::{PreAuthConfig, PreAuthGuard};
use crate::server::tests::{takes_connections_at_once, SharedBuf};
use ironbus_core::clock::ManualClock;
use ironbus_proto::frame::decode_frame;
use ironbus_proto::message::{decode_not_leader, encode_connect, ConnectBody};
use std::net::SocketAddr;
use std::sync::Mutex;

const PATIENCE: Duration = Duration::from_secs(20);

/// Runs `test` with the address of a node that knows this `leader`. A client only gives its place back a moment after its
/// connection has ended, so there are more places than a test has clients.
fn with_follower(leader: Option<&str>, test: impl FnOnce(SocketAddr)) {
    with_follower_for(&Clients::new(64), leader, test);
}

/// Runs `test` with the address of a node that takes these `clients`.
fn with_follower_for(clients: &Clients, leader: Option<&str>, test: impl FnOnce(SocketAddr)) {
    /// Ends the thread of the node, also if the test fails.
    struct End<'a>(&'a AtomicBool);
    impl Drop for End<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let is_stopped = AtomicBool::new(false);
    let clock = SystemClock::new();
    let progress = LivenessBeacon::new(clock.now_monotonic_nanos());
    let run = || {
        let leader = || leader.map(str::to_owned);
        redirect(&listener, &is_stopped, &clock, &progress, clients, &leader).unwrap();
    };
    std::thread::scope(|scope| {
        scope.spawn(run);
        let _end = End(&is_stopped);
        test(address);
    });
}

/// The first request of a client.
fn connect_request() -> Vec<u8> {
    let (mut body, mut request) = (Vec::new(), Vec::new());
    encode_connect(&ConnectBody::default(), &mut body);
    encode_frame(FrameType::Connect, &body, &mut request).unwrap();
    request
}

/// All that comes until the end of the connection.
fn read_all(mut stream: &TcpStream) -> Vec<u8> {
    stream.set_read_timeout(Some(PATIENCE)).unwrap();
    let mut all = Vec::new();
    match stream.read_to_end(&mut all) {
        // Without an answer, some systems say it like that.
        Err(error) if all.is_empty() => {
            let is_end = matches!(
                error.kind(),
                ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
            );
            assert!(is_end, "{error}");
        }
        end => drop(end.unwrap()),
    }
    all
}

/// Who leads, according to the only frame in `answer`.
fn hint(answer: &[u8]) -> String {
    let Ok(FrameDecode::Frame {
        type_tag,
        body,
        consumed,
    }) = decode_frame(answer)
    else {
        panic!("{answer:?}");
    };
    assert_eq!(FrameType::from_u8(type_tag), Some(FrameType::NotLeader));
    assert_eq!(consumed, answer.len());
    decode_not_leader(body).unwrap().leader_hint.to_owned()
}

#[test]
fn a_client_hears_who_leads() {
    for leader in [Some("node-2.example:7777"), None] {
        with_follower(leader, |address| {
            let request = connect_request();
            // The request can come in parts, and a client may go on without waiting for the answer.
            let more = vec![7; 1 << 20];
            for (at, rest) in [(0, &[][..]), (3, &[][..]), (request.len(), &more[..])] {
                let mut stream = TcpStream::connect(address).unwrap();
                stream.write_all(&request[..at]).unwrap();
                std::thread::sleep(Duration::from_millis(5));
                stream.write_all(&request[at..]).unwrap();
                stream.write_all(rest).unwrap();
                assert_eq!(hint(&read_all(&stream)), leader.unwrap_or_default());
            }
        });
    }
}

/// So a client that looks for the leader has asked all brokers soon.
#[test]
fn a_client_hears_it_at_once() {
    with_follower(Some("leader:1"), |address| {
        takes_connections_at_once(|| {
            let mut stream = TcpStream::connect(address).unwrap();
            stream.write_all(&connect_request()).unwrap();
            assert_eq!(hint(&read_all(&stream)), "leader:1");
        });
    });
}

#[test]
fn who_is_no_client_gets_no_answer() {
    with_follower(Some("leader:1"), |address| {
        for request in ["GET / HTTP/1.1\r\n\r\n", ""] {
            let mut stream = TcpStream::connect(address).unwrap();
            stream.write_all(request.as_bytes()).unwrap();
            stream.shutdown(Shutdown::Write).unwrap();
            assert_eq!(read_all(&stream), b"", "{request}");
        }
    });
}

#[test]
fn only_some_clients_can_wait_at_the_same_time() {
    with_follower_for(&Clients::new(2), Some("leader:1"), |address| {
        let ask = || {
            let mut stream = TcpStream::connect(address).unwrap();
            // This one is closed already if there is no place.
            let _ = stream.write_all(&connect_request());
            read_all(&stream)
        };
        let silent = [(); 2].map(|()| TcpStream::connect(address).unwrap());
        assert_eq!(ask(), b"");
        drop(silent);
        let start = Instant::now();
        let answer = loop {
            let answer = ask();
            if !answer.is_empty() {
                break answer;
            }
            assert!(start.elapsed() < PATIENCE);
        };
        assert_eq!(hint(&answer), "leader:1");
    });
}

/// Those that must not come too often are refused by every node, and the operator hears of it.
#[test]
fn who_comes_too_often_is_refused() {
    let clients = Clients::new(8);
    let one_each_second = PreAuthConfig {
        per_ip_rate_per_sec: 1,
        per_ip_burst: 1,
        half_open_cap: 0,
        lockout_threshold: 0,
        lockout_window_ms: 0,
        lockout_cooldown_ms: 0,
    };
    let clock = Arc::new(ManualClock::new());
    let guard = PreAuthGuard::new(one_each_second, clock.clone(), Arc::clone(&clients.connz));
    let written = Arc::<Mutex<Vec<u8>>>::default();
    let sink = AuditSink::writer(Box::new(SharedBuf(Arc::clone(&written))));
    let clients = Clients {
        preauth: Some(Arc::new(guard)),
        audit: Some(AuditEmitter::new(sink, clock)),
        ..clients
    };
    with_follower_for(&clients, Some("leader:1"), |address| {
        let ask = || {
            let mut stream = TcpStream::connect(address).unwrap();
            let _ = stream.write_all(&connect_request());
            read_all(&stream)
        };
        assert_eq!(hint(&ask()), "leader:1");
        assert_eq!(ask(), b"");
    });
    assert_eq!(clients.connz.snapshot().rejected_rate_limited, 1);
    let written = String::from_utf8(written.lock().unwrap().clone()).unwrap();
    assert!(written.starts_with("event=preauth_rejection "), "{written}");
}
