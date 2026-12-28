// SPDX-License-Identifier: MIT OR Apache-2.0
//! Clients send requests to others, and get their replies, through a real broker (#764).
#![cfg(unix)]

mod broker;

use broker::{Broker, PATIENCE};
use ironbus_client::{AuthCredential, AuthMechanism, Client, ClientConfig, ClientError};
use std::os::unix::fs::PermissionsExt;
use std::time::Duration;

const SOON: Duration = Duration::from_millis(20);

/// Waits for a request, and answers it with its own text and `suffix`.
fn answer(responder: &mut Client, suffix: &str) {
    let request = responder.next_request(PATIENCE).unwrap().unwrap();
    let reply = [&request.payload, suffix.as_bytes()].concat();
    responder.reply(&request, &reply).unwrap();
}

/// The text of the reply to a request.
fn ask(client: &mut Client, subject: &str, text: &str) -> String {
    let reply = client.request(subject, text.as_bytes(), PATIENCE).unwrap();
    String::from_utf8(reply.payload).unwrap()
}

#[test]
fn a_responder_only_gets_requests_that_somebody_waits_for() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &[]);
    let mut responder = broker.connect();
    responder.register_responder("rpc.echo", "workers").unwrap();
    drop(responder);
    let mut client = broker.connect();
    let answered = client.request("rpc.echo", b"too late", SOON);
    let is_late = matches!(answered, Err(ClientError::RequestTimeout));
    assert!(is_late, "{answered:?}");
    // The broker has got it before that, so it has expired there, too.
    std::thread::sleep(SOON);

    let mut responder = broker.connect();
    std::thread::scope(|scope| {
        let asker = scope.spawn(|| ask(&mut client, "rpc.echo", "in time"));
        responder.register_responder("rpc.echo", "workers").unwrap();
        answer(&mut responder, "!");
        assert_eq!(asker.join().unwrap(), "in time!");
    });
    assert_eq!(responder.next_request(SOON).unwrap(), None);

    // Those that others have answered are none of its business.
    responder.register_responder("rpc.echo", "new").unwrap();
    assert_eq!(responder.next_request(SOON).unwrap(), None);
}

#[test]
fn a_busy_responder_does_not_hold_up_the_others() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &[]);
    let [mut busy, mut idle] = [(); 2].map(|()| {
        let mut responder = broker.connect();
        responder.register_responder("rpc.echo", "workers").unwrap();
        responder
    });
    let mut clients = [(); 3].map(|()| broker.connect());
    std::thread::scope(|scope| {
        let askers: Vec<_> = clients
            .iter_mut()
            .map(|client| scope.spawn(|| ask(client, "rpc.echo", "hello")))
            .collect();
        let request = busy.next_request(PATIENCE).unwrap().unwrap();
        answer(&mut idle, " at once");
        answer(&mut idle, " at once");
        busy.reply(&request, b"sorry").unwrap();
        let mut replies: Vec<_> = askers.into_iter().map(|it| it.join().unwrap()).collect();
        replies.sort();
        assert_eq!(replies, ["hello at once", "hello at once", "sorry"]);
    });
}

/// `serve_requests` ends, but the next one goes on with the next request.
#[test]
fn a_responder_can_stop_after_some_requests() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &[]);
    let mut responder = broker.connect();
    responder.register_responder("rpc.echo", "workers").unwrap();
    let mut clients = [(); 2].map(|()| broker.connect());
    std::thread::scope(|scope| {
        let askers = clients.each_mut();
        let askers = askers.map(|client| scope.spawn(|| ask(client, "rpc.echo", "hello")));
        for _ in 0..2 {
            let served = responder.serve_requests(1, PATIENCE, <[u8]>::to_vec);
            assert_eq!(served.unwrap(), 1);
        }
        for asker in askers {
            assert_eq!(asker.join().unwrap(), "hello");
        }
    });
    let served = responder.serve_requests(1, SOON, <[u8]>::to_vec);
    assert_eq!(served.unwrap(), 0);
}

#[test]
fn similar_subjects_are_not_mixed_up() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &[]);
    let subjects = ["a.b", "a_b", "a-b", "a.B"];
    let mut responders = subjects.map(|subject| {
        let mut responder = broker.connect();
        responder.register_responder(subject, "workers").unwrap();
        responder
    });
    let mut client = broker.connect();
    for (subject, responder) in subjects.into_iter().zip(&mut responders) {
        std::thread::scope(|scope| {
            let asker = scope.spawn(|| ask(&mut client, subject, subject));
            answer(responder, "!");
            assert_eq!(asker.join().unwrap(), format!("{subject}!"));
        });
    }
}

#[test]
fn a_request_fails_at_once_if_nobody_answers_its_subject() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &[]);
    let mut client = broker.connect();
    let mut is_unknown = |subject| {
        let answered = client.request(subject, b"", PATIENCE);
        assert!(
            matches!(answered, Err(ClientError::NoResponders)),
            "{answered:?}"
        );
    };
    is_unknown("rpc.echo");
    let mut responder = broker.connect();
    responder.register_responder("rpc.echo", "workers").unwrap();
    responder.unregister_responder("rpc.echo").unwrap();
    is_unknown("rpc.echo");
    let wrong = responder.register_responder("rpc.*", "workers");
    assert!(
        matches!(wrong, Err(ClientError::InvalidSubject(_))),
        "{wrong:?}"
    );
}

/// Otherwise, it would silently go on with other messages after the request.
#[test]
fn a_consumer_cannot_send_requests_on_the_same_connection() {
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &[]);
    let mut responder = broker.connect();
    let refused = |answered: Result<(), ClientError>| {
        let is_refused = matches!(answered, Err(ClientError::WrongSubscription(_)));
        assert!(is_refused, "{answered:?}");
    };
    // It would confirm messages of the default stream.
    refused(responder.next_request(SOON).map(drop));
    responder.register_responder("rpc.echo", "workers").unwrap();

    let mut client = broker.connect();
    client
        .publish_to("orders", &broker::message(b"tea"))
        .unwrap();
    client.subscribe_to("orders", "workers").unwrap();
    refused(client.request("rpc.echo", b"", PATIENCE).map(drop));
    let fetched = client.fetch(10).unwrap();
    assert_eq!(fetched.messages[0].payload, b"tea");
    client.unsubscribe().unwrap();
    std::thread::scope(|scope| {
        let asker = scope.spawn(|| ask(&mut client, "rpc.echo", "hello"));
        answer(&mut responder, "!");
        assert_eq!(asker.join().unwrap(), "hello!");
    });
}

/// Then the broker does not know the subjects of the messages. So a requester also gets the replies to others.
#[cfg(feature = "encryption")]
#[test]
fn a_requester_leaves_out_the_replies_to_others() {
    let dir = tempfile::tempdir().unwrap();
    let key = dir.path().join("key");
    std::fs::write(&key, [7; 32]).unwrap();
    std::fs::set_permissions(&key, PermissionsExt::from_mode(0o600)).unwrap();
    let key = key.to_str().unwrap();
    let settings = ["--encryption-key-file", key, "--encryption-key-id", "7"];
    let broker = Broker::start(&dir.path().join("data"), &settings);
    let mut responder = broker.connect();
    responder.register_responder("rpc.echo", "workers").unwrap();
    let mut clients = [(); 2].map(|()| broker.connect());
    std::thread::scope(|scope| {
        let clients = clients.each_mut();
        let askers = clients.map(|client| scope.spawn(|| ask(client, "rpc.echo", "hello")));
        let requests = [(); 2].map(|()| responder.next_request(PATIENCE).unwrap().unwrap());
        for (request, reply) in requests.iter().zip(["one", "two"]) {
            responder.reply(request, reply.as_bytes()).unwrap();
        }
        let mut replies = askers.map(|asker| asker.join().unwrap());
        replies.sort();
        assert_eq!(replies, ["one", "two"]);
    });
}

/// The operator's name for the tenant is as long as it can be, and its subjects are longer than the name of a stream.
#[test]
fn only_who_makes_a_stream_has_to_be_an_administrator() {
    let tenant = "t".repeat(64);
    let user = |tenant: &str, scopes: &str, token_hash: &str| {
        format!(
            "[[identity]]\nname = \"{token_hash}\"\ntenant = \"{tenant}\"\nscopes = {scopes}\n\
             token_hashes = [\"{token_hash}\"]\n"
        )
    };
    let users = [
        user(&tenant, r#"["publish", "subscribe", "admin"]"#, ADMIN),
        user(&tenant, r#"["publish", "subscribe"]"#, APP),
        user("other", r#"["publish", "subscribe"]"#, OTHER),
    ];
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("users.toml");
    std::fs::write(&file, users.concat()).unwrap();
    std::fs::set_permissions(&file, PermissionsExt::from_mode(0o600)).unwrap();
    let settings = ["--auth-config", file.to_str().unwrap()];
    let broker = Broker::start(&dir.path().join("data"), &settings);
    let log_in = |name: &str| {
        let credential = AuthCredential {
            mechanism: AuthMechanism::Bearer,
            material: format!("token-of-{name}").into_bytes(),
        };
        broker.connect_with(ClientConfig {
            credential: Some(credential),
            ..ClientConfig::default()
        })
    };

    let mut admin = log_in("admin");
    let long = format!("long.{}", "x".repeat(200));
    let group = "g".repeat(200);
    admin.register_responder(&long, &group).unwrap();
    admin.bind_subject("rpc", "rpc.>").unwrap();
    drop(admin);
    for subject in [long.as_str(), "rpc.echo"] {
        let mut responder = log_in("app");
        responder.register_responder(subject, &group).unwrap();
        // This is also the first request ever.
        let mut client = log_in("app");
        std::thread::scope(|scope| {
            let asker = scope.spawn(|| ask(&mut client, subject, "hello"));
            answer(&mut responder, "!");
            assert_eq!(asker.join().unwrap(), "hello!");
        });
        let answered = log_in("other").request(subject, b"", PATIENCE);
        assert!(
            matches!(answered, Err(ClientError::NoResponders)),
            "{answered:?}"
        );
    }
    let refused = log_in("app").register_responder("other.echo", "workers");
    assert!(refused.is_err());
}

/// SHA-256 of `token-of-admin`, `token-of-app` and `token-of-other`.
const ADMIN: &str = "47736f3a2b34f7f36ba93874745efa96c67707390dc74443d38defa81b58535d";
const APP: &str = "4b12f9cbb0e6dc62d5e6a27e91e681d64115b840e27560abe706f696f241327f";
const OTHER: &str = "82a0d374b10bc2d3660a88327dddb67501017608fb70e38e8391f9075b86db9e";
