// SPDX-License-Identifier: MIT OR Apache-2.0
//! What clients hear from a node that does not lead. The clients of this repository have tests of their own with it.

use super::*;
use ironbus_proto::frame::decode_frame;
use ironbus_proto::message::{decode_not_leader, encode_connect, ConnectBody};
use std::net::SocketAddr;

const PATIENCE: Duration = Duration::from_secs(20);

/// Runs `test` with the address of a node that knows this `leader`, and takes two clients at a time.
fn with_follower(leader: Option<&str>, test: impl FnOnce(SocketAddr)) {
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
    let leader = || leader.map(str::to_owned);
    let redirect = Redirect {
        leader: &leader,
        max_connections: 2,
        tls: TlsTermination::default(),
        preauth: None,
    };
    std::thread::scope(|scope| {
        scope.spawn(|| redirect.run(&listener, &is_stopped).unwrap());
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
        Err(error) if all.is_empty() => assert_eq!(error.kind(), ErrorKind::ConnectionReset),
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
    with_follower(Some("leader:1"), |address| {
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
