// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for the spans about messages that the broker sends to a collector (#770).

use super::consumer::ack_frame;
use super::numbered::PUBLISHES;
use super::*;
use crate::obs::{BoundedSpanQueue, SpanKindTag, SpanSink};

/// The end of what a producer sends along, so that the spans of the broker belong to its own trace.
const TRACE: &[u8] = b"traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

const TOKEN: &[u8] = b"tok-a-000000000000000000000000000";

fn message(headers: &[u8]) -> PubBody<'_> {
    PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers,
        dedup: None,
        fire_and_forget: false,
        payload: b"payload",
    }
}

/// There is only a span if the message is stored, and not once more if its producer repeats it.
#[test]
fn a_repeated_message_has_no_span() {
    let queue = Arc::new(BoundedSpanQueue::with_capacity(16));
    let sink = SpanSink::new(Arc::clone(&queue), 1.0);
    let e = DirectEngine::new(engine()).with_span_sink(sink);
    let mut session = Session::new();
    let connect = frame(FrameType::Connect, &streams_connect_body());
    let bind = bind_frame(b"orders", b"a.*");
    let requests = [connect, bind].concat();
    session.process(&e, &requests, &mut Vec::new()).unwrap();
    for (verb, encode) in PUBLISHES {
        if verb == FrameType::TxnPrepare {
            continue;
        }
        let message = PubBody {
            dedup: Some(PubDedup {
                producer_id: b"p",
                epoch: 0,
                msg_id: &[verb as u8],
                seq: None,
            }),
            ..message(b"")
        };
        let (mut message_body, mut body) = (Vec::new(), Vec::new());
        encode_pub(&message, &mut message_body).unwrap();
        encode(&message_body, &mut body);
        for (answer, spans) in [(FrameType::PubAck, 1), (FrameType::PubAckDuplicate, 0)] {
            let mut out = Vec::new();
            session.process(&e, &frame(verb, &body), &mut out).unwrap();
            assert_eq!(one_response(&out).0, answer, "{verb:?}");
            assert_eq!(queue.drain().len(), spans, "{verb:?}");
        }
    }
}

#[test]
fn each_message_has_a_span_with_its_stream_and_its_group() {
    let scopes = &[Scope::Publish, Scope::Subscribe, Scope::Admin];
    let auth = mt_auth(&[(TOKEN, scopes, "acme")], &[]);
    for (is_tenant, default_stream, orders) in
        [(false, "", "orders"), (true, "acme", "acme/orders")]
    {
        // The producer has decided that there is a trace, so the ratio does not matter.
        let queue = Arc::new(BoundedSpanQueue::with_capacity(16));
        let sink = SpanSink::new(Arc::clone(&queue), 0.0);
        let e = DirectEngine::new(engine()).with_span_sink(sink);
        let mut session = if is_tenant {
            mt_session(&e, &auth, 1, TOKEN, true)
        } else {
            let connect = frame(FrameType::Connect, &streams_connect_body());
            let mut session = Session::new();
            session.process(&e, &connect, &mut Vec::new()).unwrap();
            session
        };
        // The answers to a request, and the spans that have come with it.
        let mut ask = |request: &[u8]| {
            let mut out = Vec::new();
            session.process(&e, request, &mut out).unwrap();
            let spans = queue.drain().into_iter().map(|span| {
                assert_eq!(
                    span.ctx.kind == SpanKindTag::Consumer,
                    span.ctx.link_count == 1
                );
                let name = |name: &Option<Arc<str>>| name.as_deref().unwrap_or_default().to_owned();
                (span.ctx.kind, name(&span.stream), name(&span.group))
            });
            (out, spans.collect::<Vec<_>>())
        };
        ask(&bind_frame(b"orders", b"a.*"));
        for (verb, encode) in PUBLISHES {
            if verb == FrameType::TxnPrepare {
                continue;
            }
            let publish = |headers: &[u8]| {
                let (mut message_body, mut body) = (Vec::new(), Vec::new());
                encode_pub(&message(headers), &mut message_body).unwrap();
                encode(&message_body, &mut body);
                frame(verb, &body)
            };
            let (stream, subscribe) = match verb {
                FrameType::Pub => (default_stream, frame(FrameType::Sub, b"g")),
                _ => (orders, sub_to_frame(b"orders", b"g")),
            };
            let (answers, spans) = ask(&publish(TRACE));
            assert_eq!(decode_all(&answers)[0].0, FrameType::PubAck, "{verb:?}");
            let published = (SpanKindTag::Producer, stream.to_owned(), String::new());
            assert_eq!(spans, [published], "{verb:?}");

            let (answers, _) = ask(&subscribe);
            assert_eq!(decode_all(&answers)[0].0, FrameType::Ok, "{verb:?}");
            let (answers, spans) = ask(&fetch_frame(1, 0, 0, true));
            assert_eq!(decode_all(&answers)[0].0, FrameType::Deliver, "{verb:?}");
            let delivered = (SpanKindTag::Consumer, stream.to_owned(), "g".to_owned());
            assert_eq!(spans, [delivered], "{verb:?}");
            let token = delivered_tokens(&answers)[0];
            ask(&ack_frame(AckOp::Ack, token));

            // Its producer does not record this one.
            let (answers, spans) = ask(&publish(&[&TRACE[..TRACE.len() - 1], b"0"].concat()));
            assert_eq!(decode_all(&answers)[0].0, FrameType::PubAck, "{verb:?}");
            assert!(spans.is_empty(), "{verb:?}: {spans:?}");
            let (answers, spans) = ask(&fetch_frame(1, 0, 0, true));
            let token = delivered_tokens(&answers)[0];
            assert!(spans.is_empty(), "{verb:?}: {spans:?}");
            ask(&ack_frame(AckOp::Ack, token));
        }
        // Nothing is stored here.
        for refused in [pubto_frame(b"no name", b""), pubsub_frame(b"b.c", b"")] {
            let (answers, spans) = ask(&refused);
            assert_eq!(decode_all(&answers)[0].0, FrameType::Err);
            assert!(spans.is_empty(), "{spans:?}");
        }
    }
}
