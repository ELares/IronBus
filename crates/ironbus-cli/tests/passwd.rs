// SPDX-License-Identifier: MIT OR Apache-2.0
//! What `ironbus passwd` writes is what the broker goes by (#631).
#![cfg(unix)]

mod broker;

use broker::{message, refused, Broker};
use ironbus_client::{pack_password_material, AuthCredential, AuthMechanism};
use ironbus_client::{Client, ClientConfig, ClientError};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Output};

/// Writes a file that only its owner can read.
fn write_secret(path: &Path, text: &str) {
    std::fs::write(path, text).unwrap();
    std::fs::set_permissions(path, PermissionsExt::from_mode(0o600)).unwrap();
}

/// Runs `ironbus passwd` for the file `users.toml` in `dir`, with `password`.
fn passwd(dir: &Path, password: &str, arguments: &[&str]) -> Output {
    let password_file = dir.join("password");
    write_secret(&password_file, password);
    Command::new(env!("CARGO_BIN_EXE_ironbus"))
        .args(["passwd", "--auth-config"])
        .arg(dir.join("users.toml"))
        .arg("--password-file")
        .arg(&password_file)
        .args(arguments)
        .output()
        .unwrap()
}

fn set_password(dir: &Path, password: &str, arguments: &[&str]) {
    let output = passwd(dir, password, arguments);
    assert!(output.status.success(), "{output:?}");
}

fn start(dir: &Path) -> Broker {
    let users = dir.join("users.toml");
    let data = dir.join("data");
    Broker::start(&data, &["--auth-config", users.to_str().unwrap()])
}

fn login(broker: &Broker, user: &str, password: &str) -> Result<Client, ClientError> {
    let material = pack_password_material(user.as_bytes(), password.as_bytes()).unwrap();
    let config = ClientConfig {
        understands_streams: true,
        read_timeout: Some(broker::PATIENCE),
        credential: Some(AuthCredential {
            mechanism: AuthMechanism::Password,
            material,
        }),
        ..ClientConfig::default()
    };
    Client::connect_with(broker.addr(), &config)
}

/// Whoever gets a new password must not get access to anything new with it.
#[test]
fn a_user_with_a_new_password_stays_in_the_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let users = dir.join("users.toml");
    // The tenant's default stream and one more.
    write_secret(&users, "[[tenant]]\nname = \"acme\"\nmax_streams = 2\n");
    let scopes = ["--scopes", "publish,subscribe"];
    let app = [&["--user", "app", "--tenant", "acme"], &scopes[..]].concat();
    set_password(dir, "old", &app);
    let ops = [&["--user", "ops", "--no-tenant"], &scopes[..]].concat();
    set_password(dir, "secret", &ops);

    let broker = start(dir);
    let mut client = login(&broker, "app", "old").unwrap();
    client.publish_to("orders", &message(b"of acme")).unwrap();
    // The operator sees whose stream it is.
    let mut client = login(&broker, "ops", "secret").unwrap();
    client.publish_to("orders", &message(b"ours")).unwrap();
    client.subscribe_to("acme/orders", "audit").unwrap();
    assert_eq!(client.fetch(9).unwrap().messages[0].payload, b"of acme");
    drop(client);
    let log = broker.stop();
    let warnings: Vec<_> = log
        .iter()
        .filter(|line| line.contains("WARN: auth"))
        .collect();
    assert!(
        warnings.len() == 1 && warnings[0].contains("the identity `ops` has no tenant"),
        "{log:?}"
    );

    set_password(dir, "new", &["--user", "app"]);
    let broker = start(dir);
    assert!(login(&broker, "app", "old").is_err());
    let mut client = login(&broker, "app", "new").unwrap();
    client.subscribe_to("orders", "workers").unwrap();
    let messages = client.fetch(9).unwrap().messages;
    let payloads: Vec<_> = messages.iter().map(|m| m.payload.as_slice()).collect();
    assert_eq!(payloads, [b"of acme"]);
    // The limits of the tenant are still there, too.
    client.publish_to("orders", &message(b"more")).unwrap();
    let refused = client.publish_to("invoices", &message(b"x")).unwrap_err();
    assert!(refused.to_string().contains("quota"), "{refused}");
    drop(client);
    broker.stop();
}

/// Two tenants and an operator use the same names, and each gets only what it has published itself.
#[test]
fn tenants_share_a_broker_without_seeing_each_other() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let users = ["ops", "acme", "globex"];
    for user in users {
        let tenant = match user {
            "ops" => &["--no-tenant"][..],
            tenant => &["--tenant", tenant][..],
        };
        let scopes = ["--scopes", "publish,subscribe"];
        set_password(
            dir,
            "secret",
            &[&["--user", user], &scopes, tenant].concat(),
        );
    }

    let broker = start(dir);
    let mut clients = users.map(|user| login(&broker, user, "secret").unwrap());
    for (user, client) in users.iter().zip(&mut clients) {
        client.produce(&message(user.as_bytes())).unwrap();
        client
            .publish_to("orders", &message(user.as_bytes()))
            .unwrap();
    }
    let check = |clients: &mut [Client; 3], what: &str| {
        for (user, client) in users.iter().zip(clients) {
            let messages = client.fetch(9).unwrap().messages;
            let payloads: Vec<_> = messages.iter().map(|m| m.payload.as_slice()).collect();
            assert_eq!(payloads, [user.as_bytes()], "{what}");
            let message = &messages[0];
            assert!(client.ack(message.offset, message.generation).unwrap());
        }
    };
    check(&mut clients, "before a subscription");
    for client in &mut clients {
        client.subscribe_to("orders", "workers").unwrap();
    }
    check(&mut clients, "orders");
    for (user, client) in users.iter().zip(&mut clients) {
        client.unsubscribe().unwrap();
        client.produce(&message(user.as_bytes())).unwrap();
    }
    check(&mut clients, "after an unsubscribe");
    // The operator can name the streams of the others.
    let [ops, ..] = &mut clients;
    ops.subscribe_to("globex/orders", "audit").unwrap();
    assert_eq!(ops.fetch(9).unwrap().messages[0].payload, b"globex");
    drop(clients);
    broker.stop();

    // The offline commands take the full names.
    for (stream, records) in [
        ("acme", 2),
        ("acme/orders", 1),
        ("globex", 2),
        ("globex/orders", 1),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_ironbus"))
            .args(["stream", "info", stream, "--data-dir"])
            .arg(dir.join("data"))
            .output()
            .unwrap();
        let output = String::from_utf8(output.stdout).unwrap();
        let expected = format!("stream \"{stream}\" records={records} ");
        assert!(output.contains(&expected), "{output}");
    }
}

/// The example in docs/AUTHENTICATION.md has everything that can be in the file.
#[test]
fn the_documented_example_is_valid() {
    let docs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/AUTHENTICATION.md");
    let docs = std::fs::read_to_string(docs).unwrap();
    let (_, example) = docs.split_once("```toml\n").unwrap();
    let (example, _) = example.split_once("```").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let users = dir.join("users.toml");
    write_secret(&users, example);
    set_password(dir, "secret", &["--user", "alice"]);
    let text = std::fs::read_to_string(&users).unwrap();
    let lines = text.lines().zip(example.lines());
    assert_eq!(lines.filter(|(new, old)| new != old).count(), 1);
    let broker = start(dir);
    let mut alice = login(&broker, "alice", "secret").unwrap();
    // This is a stream of `acme`, which has not published anything yet.
    let error = alice.subscribe_to("acme-orders", "alice").unwrap_err();
    assert!(error.to_string().contains("acme/orders"), "{error}");
    drop(alice);
    let log = broker.stop();
    let warnings = log.iter().filter(|line| line.contains("WARN: auth"));
    assert_eq!(warnings.count(), 1, "{log:?}");
}

/// A mistake in the file must not give anybody more than was meant.
#[test]
fn the_broker_does_not_start_with_a_mistake_in_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    set_password(dir, "secret", &["--user", "app", "--tenant", "acme"]);
    let users = dir.join("users.toml");
    let text = std::fs::read_to_string(&users).unwrap();
    let wrong = text.replace("tenant = ", "tennant = ");
    assert_ne!(wrong, text);
    for (text, problem) in [
        (wrong.as_str(), "identity `app`: unknown key `tennant`"),
        // Nobody can log in, which must not mean that nobody has to.
        ("identity = []", "must contain at least one `[[identity]]`"),
    ] {
        std::fs::write(&users, text).unwrap();
        let options = ["--auth-config", users.to_str().unwrap()];
        let said = refused(&dir.join("data"), &options);
        assert!(said.contains(problem), "{said}");
    }
}
