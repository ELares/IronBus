// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for the request that removes a node from the cluster.

use super::*;
use crate::server::RemoveNode;
use ironbus_proto::err::{decode_err_body, ServerErrorCode};
use ironbus_proto::message::encode_remove_node;
use std::sync::Mutex;

const TOKEN: &[u8] = b"remove-0000000000000000000000000";

fn request(node: u64) -> Vec<u8> {
    let mut body = Vec::new();
    encode_remove_node(&RemoveNodeBody { node }, &mut body);
    frame(FrameType::RemoveNode, &body)
}

/// Only node 2 of this cluster can be removed. Also returns the list of the nodes about which somebody has asked.
fn cluster() -> (RemoveNode, Arc<Mutex<Vec<u64>>>) {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let nodes = Arc::clone(&asked);
    let remove = move |node| {
        nodes.lock().unwrap().push(node);
        if node == 2 {
            Ok(())
        } else {
            Err(format!("node {node} has to stay"))
        }
    };
    (RemoveNode(Arc::new(remove)), asked)
}

/// The text of a refusal with the code for this request.
fn refusal(out: &[u8]) -> String {
    let (frame_type, body) = one_response(out);
    assert_eq!(frame_type, FrameType::Err);
    let error = decode_err_body(&body);
    assert_eq!(error.code, Some(ServerErrorCode::CannotRemoveNode));
    error.message.to_string()
}

#[test]
fn a_client_hears_whether_a_node_was_removed() {
    let e = DirectEngine::new(engine());
    let (remove_node, asked) = cluster();
    let mut out = Vec::new();
    // It has to say hello first.
    let mut s = Session::new().with_remove_node(remove_node.clone());
    s.process(&e, &request(2), &mut out).unwrap();
    assert_eq!(one_response(&out).0, FrameType::Err);

    let mut s = connected_session(&e).with_remove_node(remove_node);
    out.clear();
    s.process(&e, &frame(FrameType::RemoveNode, b"2"), &mut out)
        .unwrap();
    assert_eq!(one_response(&out).0, FrameType::Err);
    assert!(asked.lock().unwrap().is_empty());

    out.clear();
    s.process(&e, &request(2), &mut out).unwrap();
    assert_eq!(one_response(&out), (FrameType::Ok, Vec::new()));
    out.clear();
    s.process(&e, &request(3), &mut out).unwrap();
    assert_eq!(refusal(&out), "node 3 has to stay");
    assert_eq!(*asked.lock().unwrap(), [2, 3]);

    // This broker is alone.
    let mut s = connected_session(&e);
    out.clear();
    s.process(&e, &request(2), &mut out).unwrap();
    assert_eq!(refusal(&out), "this broker does not belong to a cluster");
}

/// The nodes are there for all tenants.
#[test]
fn only_an_admin_of_the_broker_can_remove_a_node() {
    let of_a_tenant = |scopes: &[Scope]| mt_auth(&[(TOKEN, scopes, "acme")], &[]);
    for (auth, may) in [
        (bearer_auth(TOKEN, &[Scope::Admin]), true),
        (
            bearer_auth(TOKEN, &[Scope::Publish, Scope::Subscribe]),
            false,
        ),
        (of_a_tenant(&[Scope::Admin]), false),
        (of_a_tenant(&[Scope::Publish]), false),
    ] {
        let e = DirectEngine::new(engine());
        let (remove_node, asked) = cluster();
        let (audit, written) = capturing_audit();
        let mut s = Session::with_member_id_and_auth(MemberId::new(1), auth, None)
            .with_audit(audit)
            .with_remove_node(remove_node);
        s.process(&e, &connect_with_bearer(TOKEN), &mut Vec::new())
            .unwrap();
        let mut out = Vec::new();
        let result = s.process(&e, &request(2), &mut out);
        let events = audit_text(&written);
        if may {
            assert_eq!(one_response(&out).0, FrameType::Ok);
            assert_eq!(*asked.lock().unwrap(), [2]);
            assert!(
                events.contains("summary=\"id has removed node 2 from the cluster\""),
                "{events}"
            );
            // A refused one changes nothing.
            s.process(&e, &request(3), &mut out).unwrap();
            assert_eq!(audit_text(&written), events);
        } else {
            assert!(matches!(result, Err(SessionError::AuthViolation)));
            assert!(asked.lock().unwrap().is_empty());
            assert!(events.contains("scope=admin verb=RemoveNode"), "{events}");
        }
    }
}
