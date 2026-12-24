// SPDX-License-Identifier: MIT OR Apache-2.0
//! A broker that a test scripts frame by frame, to decide exactly what is sent and when.

// Every test file compiles its own copy, and none uses all of it.
#![allow(dead_code)]

use ironbus_proto::frame::{decode_frame, encode_frame, FrameDecode, FrameType};
use ironbus_proto::message::{encode_deliver, encode_info, DeliverBody, InfoBody};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};

/// The broker's end of one connection, on a blocking thread as in the real broker.
pub struct Peer {
    socket: TcpStream,
    buf: Vec<u8>,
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
            let mut chunk = [0u8; 4096];
            match self.socket.read(&mut chunk) {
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
        let _ = self.socket.write_all(&wire);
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
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        let mut peer = Peer {
            socket,
            buf: Vec::new(),
        };
        assert_eq!(peer.recv().unwrap().0, FrameType::Connect);
        let mut info = Vec::new();
        encode_info(
            &InfoBody {
                ephemeral_groups: true,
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

pub fn pong() -> (FrameType, Vec<u8>) {
    (FrameType::Pong, Vec::new())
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
