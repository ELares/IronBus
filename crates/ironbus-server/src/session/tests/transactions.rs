// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for what the broker asks producers about transactions, and for their answers.

use super::*;
use ironbus_proto::err::ServerErrorCode;
use ironbus_proto::message::{
    encode_txn_check_result, encode_txn_listen, TxnCheckDecision, TxnCheckResultBody,
    TxnListenBody, MAX_TXN_ID_LEN,
};

/// The broker asks 30 s after a transaction is prepared.
const FIRST_QUESTION_NANOS: u64 = 30_000_000_000;

fn listen_frame(group: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    encode_txn_listen(&TxnListenBody { group }, &mut body).unwrap();
    frame(FrameType::TxnListen, &body)
}

fn answer_frame(txn_id: &[u8], decision: TxnCheckDecision) -> Vec<u8> {
    let mut body = Vec::new();
    encode_txn_check_result(&TxnCheckResultBody { txn_id, decision }, &mut body).unwrap();
    frame(FrameType::TxnCheckResult, &body)
}

/// Sends a request. This returns the type of the answer, and the transactions that the broker asks the producer about.
fn send<C: Clock + Clone + 'static>(
    producer: &mut Session,
    e: &DirectEngine<InMemoryFs, C>,
    request: &[u8],
) -> (FrameType, Vec<Vec<u8>>) {
    let answer = answers(producer, e, request);
    let mut frames = decode_all(&answer).into_iter();
    let first = frames.next().unwrap().0;
    let ids = frames.map(|(ty, body)| {
        assert_eq!(ty, FrameType::TxnCheck);
        decode_txn_resolve(&body).unwrap().txn_id.to_vec()
    });
    (first, ids.collect())
}

fn questions<C: Clock + Clone + 'static>(
    producer: &mut Session,
    e: &DirectEngine<InMemoryFs, C>,
) -> Vec<Vec<u8>> {
    send(producer, e, &frame(FrameType::Ping, b"")).1
}

/// A producer can end before it commits its transactions. Any other one of its group can do it instead.
#[test]
fn another_producer_of_the_group_can_end_a_transaction() {
    let clock = Arc::new(ManualClock::new());
    let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
    let mut first = connected_session(&e);
    let nothing: [&[u8]; 0] = [];
    let listening = send(&mut first, &e, &listen_frame(b"group"));
    assert_eq!(listening.0, FrameType::Ok);
    for id in [b"a", b"b"] {
        let prepared = send(&mut first, &e, &txn_prepare_frame(id, id));
        assert_eq!(prepared.0, FrameType::Ok);
    }
    drop(first);
    clock.advance_monotonic_nanos(FIRST_QUESTION_NANOS);

    let commit = answer_frame(b"a", TxnCheckDecision::Commit);
    let mut stranger = connected_session(&e);
    for _ in 0..2 {
        assert_eq!(questions(&mut stranger, &e), nothing);
        let refused = err_code(&answers(&mut stranger, &e, &commit));
        assert_eq!(refused, Some(ServerErrorCode::TxnCheckUnauthorized));
        // The second time, it belongs to another group.
        let listening = send(&mut stranger, &e, &listen_frame(b"other"));
        assert_eq!(listening.1, nothing);
    }
    let mut second = connected_session(&e);
    let listening = send(&mut second, &e, &listen_frame(b"group"));
    assert_eq!(listening.1, [b"a", b"b"]);
    assert_eq!(questions(&mut second, &e), nothing);
    let cancel = answer_frame(b"b", TxnCheckDecision::Rollback);
    for answer in [&commit, &cancel, &commit, &cancel] {
        assert_eq!(send(&mut second, &e, answer).0, FrameType::Ok);
    }
    assert_eq!(e.engine_mut().open_transactions(), 0);
    assert_eq!(e.engine_mut().flushed_offset(), Offset::new(1));
}

/// Tenants know nothing about each other's transactions, even if the ids and the groups have the same names. The broker asks
/// with the id that the producer has sent, however long it is.
#[test]
fn a_tenant_is_only_asked_about_its_own_transactions() {
    let auth = mt_auth(
        &[
            (b"first", &[Scope::Publish], "t1"),
            (b"second", &[Scope::Publish], "t2"),
        ],
        &[],
    );
    let clock = Arc::new(ManualClock::new());
    let e = DirectEngine::new(engine_with(Arc::clone(&clock), 5));
    let longest = [b'x'; MAX_TXN_ID_LEN];
    for id in [&b"t"[..], &longest] {
        let mut producers = [(b"first".as_slice(), 1), (b"second", 2)].map(|(token, member)| {
            let auth = Arc::clone(&auth);
            let mut producer = Session::with_member_id_and_auth(MemberId::new(member), auth, None);
            for request in [mt_connect(token, false), listen_frame(b"group")] {
                answers(&mut producer, &e, &request);
            }
            producer
        });
        let [first, second] = &mut producers;
        let prepared = send(first, &e, &txn_prepare_frame(id, b"half"));
        assert_eq!(prepared.0, FrameType::Ok);
        clock.advance_monotonic_nanos(FIRST_QUESTION_NANOS);
        assert!(questions(second, &e).is_empty());
        assert_eq!(questions(first, &e), [id]);

        let commit = answer_frame(id, TxnCheckDecision::Commit);
        let refused = err_code(&answers(second, &e, &commit));
        assert_eq!(refused, Some(ServerErrorCode::Txn));
        assert_eq!(e.engine_mut().open_transactions(), 1);
        assert_eq!(send(first, &e, &commit).0, FrameType::Ok);
        assert_eq!(e.engine_mut().open_transactions(), 0);
    }
    assert_eq!(e.engine_mut().stream_head("t1"), Offset::new(2));
}

/// With a slash in its name, it could be the group of a tenant.
#[test]
fn a_group_of_producers_needs_a_proper_name() {
    let e = DirectEngine::new(engine());
    let mut producer = connected_session(&e);
    for group in [&b""[..], b"tenant/group"] {
        let refused = send(&mut producer, &e, &listen_frame(group));
        assert_eq!(refused.0, FrameType::Err, "{group:?}");
    }
}
