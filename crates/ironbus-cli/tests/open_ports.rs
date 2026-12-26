// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which ports `ironbus serve` opens, and for whom (#629, #633, #1067).
#![cfg(unix)]

mod broker;

use broker::{refused, Broker, PATIENCE};
use std::io::{ErrorKind, Read as _};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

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

/// A free port on this host. The one that is higher by two, for links between clusters, is free as well. No system gives
/// ports in this range to outgoing connections, so nobody takes them before the broker does.
fn free_port() -> u16 {
    let is_free = |port| TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok();
    let first = u16::try_from(20_000 + std::process::id() % 10_000).unwrap();
    let mut candidates = first..first + 100;
    let port = candidates.find(|port| is_free(*port) && is_free(port + 2));
    port.expect("two free ports")
}

/// Whether the broker closes the connection, instead of waiting for the client to begin.
fn is_closed(connection: &mut TcpStream, patience: Duration) -> bool {
    connection.set_read_timeout(Some(patience)).unwrap();
    match connection.read(&mut [0]) {
        Ok(count) => count == 0,
        Err(error) => error.kind() == ErrorKind::ConnectionReset,
    }
}

/// The port for links between clusters has no login. Where clients need one, it takes an explicit consent, and the
/// start warns about it.
#[test]
fn a_port_without_a_login_needs_consent() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let users = users(dir.path());
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let link_addr = format!("127.0.0.1:{}", port + 2);
    let hub = ["--addr", &addr, "--leaf-hub-serve", "hub"];
    let with_login = [&hub[..], &["--auth-config", &users]].concat();

    let text = refused(&data, &with_login);
    assert!(text.contains(&link_addr), "{text}");
    assert!(text.contains("--insecure-plaintext-peers"), "{text}");
    assert!(!data.exists(), "refused before anything is written");

    let consent = [&with_login[..], &["--insecure-plaintext-peers"]].concat();
    let broker = Broker::start(&data, &consent);
    let warnings = broker.first_lines.concat();
    assert!(warnings.contains("WARNING: --insecure-plaintext-peers"));
    assert!(warnings.contains(&link_addr), "{warnings}");
    TcpStream::connect(&link_addr).unwrap();
    // The next one needs the same ports.
    drop(broker);

    // Without a login anywhere, there is nothing to get around.
    let limited = [&hub[..], &["--max-connections", "2"]].concat();
    let broker = Broker::start(&data, &limited);
    let warnings = broker.first_lines.concat();
    assert!(
        !warnings.contains("--insecure-plaintext-peers"),
        "{warnings}"
    );
    // But not everyone can have a link at the same time.
    let connect = || TcpStream::connect(&link_addr).unwrap();
    let mut links = [connect(), connect()];
    for number in 0..3 {
        assert!(is_closed(&mut connect(), PATIENCE), "{number}");
    }
    for link in &mut links {
        assert!(!is_closed(link, Duration::from_millis(50)));
    }
    // Clients have a port and a limit of their own.
    drop(broker.connect());
    let log = broker.stop();
    let refusal = "refusing a link from another cluster: too many are open";
    let refusals = log.iter().filter(|line| line.contains(refusal));
    let refusals: Vec<_> = refusals.collect();
    let is_one = refusals.len() == 1 && refusals[0].contains(r#""limit":2,"#);
    assert!(is_one, "{log:?}");
}

/// The limits for clients that have not logged in yet hold for an encrypted port as well. Only on Linux, because on a
/// Mac, the firewall asks the user about each program that listens on such an address.
#[cfg(all(target_os = "linux", feature = "tls"))]
#[test]
fn an_encrypted_port_has_limits_before_the_login() {
    const CERT: &str = "-----BEGIN CERTIFICATE-----
MIIBVzCB/aADAgECAhMjGIxpQAwb+081fMl2nX2WEMQ8MAoGCCqGSM49BAMCMB4x
HDAaBgNVBAMME2lyb25idXMtdGVzdC1zZXJ2ZXIwIBcNMjAwMTAxMDAwMDAwWhgP
MjEwMDAxMDEwMDAwMDBaMB4xHDAaBgNVBAMME2lyb25idXMtdGVzdC1zZXJ2ZXIw
WTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAAS4ZuCioex4thlFvAdYg6ER4GlPiFK/
yqG6VNwt0cp7LoCwHmOkcr6JLYLNSa2mar9F2nTFk2cSj49+OzMYbF+AoxgwFjAU
BgNVHREEDTALgglsb2NhbGhvc3QwCgYIKoZIzj0EAwIDSQAwRgIhAJ+smDY9Jybx
FoJDOjOor9Cb56IyQQ64ts0roLO5NVx9AiEAnB1pAliacK3UDfG6xKEig12h4tzf
UrjVOalNQ4uwFJg=
-----END CERTIFICATE-----
";
    const KEY: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgWd4kisc5NnK6Nv0I
RL0rrbnn9ozoIOti7I4eisF3CHWhRANCAAS4ZuCioex4thlFvAdYg6ER4GlPiFK/
yqG6VNwt0cp7LoCwHmOkcr6JLYLNSa2mar9F2nTFk2cSj49+OzMYbF+A
-----END PRIVATE KEY-----
";
    let dir = tempfile::tempdir().unwrap();
    let users = users(dir.path());
    let cert = write_secret(dir.path().join("cert.pem"), CERT);
    let key = write_secret(dir.path().join("key.pem"), KEY);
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

    let connect = |_| TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();
    let mut connections: Vec<TcpStream> = (0..40).map(connect).collect();
    let patience = Duration::from_millis(50);
    let closed = connections
        .iter_mut()
        .filter_map(|connection| is_closed(connection, patience).then_some(()));
    let closed = closed.count();
    assert!((20..40).contains(&closed), "{closed} of 40 are closed");
}
