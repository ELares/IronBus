// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for what a client hears about a stream.

use super::consumer::{auth, engine_with_stream, new_session};
use super::*;
use ironbus_proto::err::ServerErrorCode;
use ironbus_proto::message::{
    decode_stream_info_response, encode_stream_declare, encode_stream_info, StreamDeclareBody,
    StreamInfoBody, StreamInfoResponseBody,
};

fn request(stream: &str, wants_history: bool) -> Vec<u8> {
    let request = StreamInfoBody {
        stream_id: stream.as_bytes(),
        wants_history,
    };
    let mut body = Vec::new();
    encode_stream_info(&request, &mut body).unwrap();
    frame(FrameType::StreamInfo, &body)
}

/// The answer, and how long its body is.
fn answer(out: &[u8]) -> (StreamInfoResponseBody, usize) {
    let (ty, body) = one_response(out);
    assert_eq!(ty, FrameType::StreamInfo, "{body:?}");
    (decode_stream_info_response(&body).unwrap(), body.len())
}

/// Only who asks for the id of the history gets it, and the answer to everybody else is as it was before there was one.
#[test]
fn a_client_can_ask_for_the_id_of_the_history() {
    let auth = auth();
    for kind in [
        "default",
        "named",
        "shared",
        "default of a tenant",
        "named of a tenant",
        "partitioned",
        "priority",
    ] {
        let fs = InMemoryFs::new();
        let e = engine_with_stream(kind, fs, ManualClock::new(), test_config());
        let e = DirectEngine::new(e);
        let (mut session, connect) = new_session(kind, &auth);
        session.process(&e, &connect, &mut Vec::new()).unwrap();
        let mut ask = |stream, wants_history| {
            let mut out = Vec::new();
            let request = request(stream, wants_history);
            session.process(&e, &request, &mut out).unwrap();
            answer(&out)
        };
        let is_default = kind.starts_with("default");
        let stream = if is_default { "" } else { "orders" };
        let (plain, len) = ask(stream, false);
        assert_eq!((plain.exists, plain.history), (true, None), "{kind}");
        let (with_id, longer) = ask(stream, true);
        let has_parts = matches!(kind, "partitioned" | "priority");
        assert_eq!(with_id.history.is_none(), has_parts, "{kind}");
        assert_eq!(longer, if has_parts { len } else { len + 16 }, "{kind}");
        assert_eq!(ask(stream, true).0, with_id, "{kind}");
        let without = StreamInfoResponseBody {
            history: None,
            ..with_id
        };
        assert_eq!(without, plain, "{kind}");
        let (unknown, _) = ask("unknown", true);
        assert_eq!(unknown, StreamInfoResponseBody::default(), "{kind}");
    }
}

/// Who may read a stream or publish to it can ask about it, also if it belongs to another tenant that shares it. Nobody else can.
#[test]
fn a_client_can_ask_about_each_stream_that_it_can_use() {
    use Scope::{Admin, Publish, Subscribe};
    let token = b"tok-of-globex-aaaaaaaaaaaaaaaaaaaa";
    // What the client may do, and what the owner of the stream lets others do: read it, publish to it.
    for (scopes, may_read, may_publish) in [
        (&[Subscribe][..], true, false),
        (&[Subscribe], false, true),
        (&[Publish], true, false),
        (&[Publish], false, true),
        (&[Publish, Subscribe, Admin], true, false),
        (&[Publish, Subscribe], false, true),
        (&[Publish, Subscribe], true, true),
        (&[Publish, Subscribe], false, false),
    ] {
        let e = DirectEngine::new(engine());
        for stream in ["globex/own", "acme/orders", "acme/secret"] {
            e.engine_mut().declare_stream(stream).unwrap();
        }
        let export = export_stream("orders", aud(&["globex"]), may_read, may_publish);
        let auth = share_auth(
            &[(token, scopes, "globex")],
            &[("acme", export)],
            &[
                ("globex", import_stream("acme", "orders", "partner")),
                ("globex", import_stream("acme", "secret", "other")),
            ],
        );
        let mut session = mt_session(&e, &auth, 1, token, true);
        let mut ask = |stream| {
            let mut out = Vec::new();
            session
                .process(&e, &request(stream, true), &mut out)
                .unwrap();
            out
        };
        let place = format!("{scopes:?}, {may_read}, {may_publish}");
        assert!(answer(&ask("own")).0.exists, "{place}");
        // Without the prefix of a tenant, this is one of its own streams.
        assert!(!answer(&ask("acme/orders")).0.exists, "{place}");
        let can_read = may_read && scopes.contains(&Subscribe);
        let can_publish = may_publish && scopes.contains(&Publish);
        let shared = ask("partner");
        if can_read || can_publish {
            let id = e.engine_mut().stream_history("acme/orders").unwrap();
            assert_eq!(answer(&shared).0.history, id, "{place}");
        } else {
            let refused = Some(ServerErrorCode::ImportNotGranted);
            assert_eq!(err_code(&shared), refused, "{place}");
        }
        assert_eq!(
            err_code(&ask("other")),
            Some(ServerErrorCode::ImportNotGranted)
        );
    }
}

/// Somebody who creates streams, but neither reads nor publishes, can see which ones there are. That is only about those of the
/// own tenant, because only there this login creates any.
#[test]
fn who_creates_streams_can_ask_about_them() {
    let token = b"tok-of-globex-aaaaaaaaaaaaaaaaaaaa";
    let e = DirectEngine::new(engine());
    e.engine_mut().declare_stream("acme/orders").unwrap();
    let export = export_stream("orders", aud(&["globex"]), true, true);
    let import = import_stream("acme", "orders", "partner");
    let auth = share_auth(
        &[(token, &[Scope::Admin], "globex")],
        &[("acme", export)],
        &[("globex", import)],
    );
    let mut session = mt_session(&e, &auth, 1, token, true);
    for stream in ["orders", "partner", "acme/orders"] {
        for is_there in [false, true] {
            let mut out = Vec::new();
            session
                .process(&e, &request(stream, true), &mut out)
                .unwrap();
            assert_eq!(answer(&out).0.exists, is_there, "{stream}");
            out.clear();
            let declare = StreamDeclareBody {
                stream_id: stream.as_bytes(),
                partition_count: 1,
                priority: false,
            };
            let mut body = Vec::new();
            encode_stream_declare(&declare, &mut body).unwrap();
            let declare = frame(FrameType::StreamDeclare, &body);
            session.process(&e, &declare, &mut out).unwrap();
            assert_eq!(one_response(&out).0, FrameType::Ok, "{stream}");
        }
        let own = format!("globex/{stream}");
        assert!(e.engine_mut().stream_info(&own).unwrap().exists, "{own}");
    }
}
