// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which ports `ironbus serve` opens, and for whom (#629, #633, #1067).
#![cfg(unix)]

mod broker;
mod certificates;

use broker::{free_port, refused, Broker};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
#[cfg(all(target_os = "linux", feature = "tls"))]
use std::{
    io::{ErrorKind, Read as _},
    net::TcpStream,
    time::Duration,
};

/// Writes a file that only its owner can read.
fn write_secret(path: PathBuf, text: &str) -> String {
    std::fs::write(&path, text).unwrap();
    std::fs::set_permissions(&path, PermissionsExt::from_mode(0o600)).unwrap();
    path.into_os_string().into_string().unwrap()
}

/// A file for `--auth-config`, so that clients need a login.
fn users(dir: &Path) -> String {
    let hash = "ab".repeat(32);
    let user = "[[identity]]\nname = \"app\"\nscopes = [\"publish\"]";
    let text = format!("{user}\ntoken_hashes = [\"{hash}\"]\n");
    write_secret(dir.join("users.toml"), &text)
}

/// The port for the other brokers of a cluster has no login. Where clients need one, it takes an explicit consent, and the
/// start warns about it.
#[test]
fn a_port_without_a_login_needs_consent() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let users = users(dir.path());
    let address = format!("127.0.0.1:{}", free_port());
    let own = format!("1={address}");
    let node = ["--cluster-id", "1", "--cluster-peer", &own];
    let with_login = [&node[..], &["--auth-config", &users]].concat();

    let text = refused(&data, &with_login);
    assert!(text.contains(&address), "{text}");
    assert!(text.contains("--insecure-plaintext-peers"), "{text}");
    assert!(!data.exists(), "refused before anything is written");

    let consent = [&with_login[..], &["--insecure-plaintext-peers"]].concat();
    let broker = Broker::start(&data, &consent);
    let warnings = broker.first_lines.concat();
    assert!(warnings.contains("WARNING: --insecure-plaintext-peers"));
    assert!(warnings.contains(&address), "{warnings}");
    // The next one needs the same port.
    drop(broker);

    // Without a login anywhere, there is nothing to get around.
    let broker = Broker::start(&data, &node);
    let warnings = broker.first_lines.concat();
    assert!(
        !warnings.contains("--insecure-plaintext-peers"),
        "{warnings}"
    );
}

/// The limits for clients that have not logged in yet hold for an encrypted port as well. Only on Linux, because on a
/// Mac, the firewall asks the user about each program that listens on such an address.
#[cfg(all(target_os = "linux", feature = "tls"))]
#[test]
fn an_encrypted_port_has_limits_before_the_login() {
    let dir = tempfile::tempdir().unwrap();
    let users = users(dir.path());
    let cert = write_secret(dir.path().join("cert.pem"), certificates::SERVER);
    let key = write_secret(dir.path().join("key.pem"), certificates::SERVER_KEY);
    let encrypted = [
        "--addr",
        "0.0.0.0:0",
        "--tls-cert",
        &cert,
        "--tls-key",
        &key,
    ];
    // One connection per second and address, and up to four at once.
    let limits = ["--auth-config", &users, "--preauth-rate-per-ip", "1"];
    let broker = Broker::start(
        &dir.path().join("data"),
        &[&encrypted[..], &limits].concat(),
    );
    let (_, port) = broker.addr().rsplit_once(':').unwrap();
    let port: u16 = port.parse().unwrap();

    let connect = |_| TcpStream::connect(("127.0.0.1", port)).unwrap();
    let mut connections: Vec<TcpStream> = (0..40).map(connect).collect();
    // Whether the broker closes the connection, instead of waiting for the client to begin.
    let is_closed = |connection: &mut TcpStream| {
        let patience = Duration::from_millis(50);
        connection.set_read_timeout(Some(patience)).unwrap();
        match connection.read(&mut [0]) {
            Ok(count) => count == 0,
            Err(error) => error.kind() == ErrorKind::ConnectionReset,
        }
    };
    let closed = connections.iter_mut().map(is_closed);
    let closed = closed.filter(|is_closed| *is_closed).count();
    assert!((20..40).contains(&closed), "{closed} of 40 are closed");
}
