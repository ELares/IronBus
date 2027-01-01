// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands log in at a broker that wants to know who its clients are (#631, #884).
#![cfg(unix)]

mod broker;
mod certificates;

use broker::Broker;
use std::fs::File;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

/// The token of `reader`, which may only read, is `token-of-reader`, that of `creator`, which may only create streams and the like,
/// is `token-of-creator`, and the one of `ops` is `token-of-ops`.
const USERS: &str = r#"
[[identity]]
name = "ops"
scopes = ["publish", "subscribe", "admin"]
token_hashes = ["f5b8221f952b0fd34964e3812afb5758afe04d8a8dc6d2b4ddec17fa40dd6200"]

[[identity]]
name = "reader"
scopes = ["subscribe"]
token_hashes = ["f9e36f90379bbb3c10c8874dde93c9c078b38316c1d9d076ea507844b76d2278"]

[[identity]]
name = "creator"
scopes = ["admin"]
token_hashes = ["30e2e93106b5bb9487a1f80ccca2fe0fe6810f32b5583c9b7fc6789b6b46f530"]
"#;

const PASSWORD: &str = "a \"password\" \\ with = signs";

/// A folder with everything that the commands need: the users, their secrets, and the file of the contexts.
struct Rig {
    broker: Broker,
    dir: tempfile::TempDir,
}

impl Rig {
    fn new() -> Rig {
        let dir = tempfile::tempdir().unwrap();
        for (name, text) in [
            ("users.toml", USERS),
            ("token", "token-of-ops\n"),
            ("reader", "token-of-reader"),
            ("creator", "token-of-creator"),
            ("password", PASSWORD),
            ("wrong", "a password"),
        ] {
            write_secret(&dir.path().join(name), text);
        }
        let users = dir.path().join("users.toml");
        let users = users.to_str().unwrap();
        let password = dir.path().join("password");
        let output = Command::new(env!("CARGO_BIN_EXE_ironbus"))
            .args(["passwd", "--user", "app", "--no-tenant"])
            .args(["--scopes", "publish,subscribe,admin"])
            .args(["--auth-config", users, "--password-file"])
            .arg(password)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let settings = ["--auth-config", users, "--broadcast-group", "others"];
        let broker = Broker::start(&dir.path().join("data"), &settings);
        Rig { broker, dir }
    }

    fn file(&self, name: &str) -> String {
        self.dir.path().join(name).to_str().unwrap().to_string()
    }

    /// Runs a command that finds nothing else in its environment than `environment`, and gets `stdin`.
    fn run(&self, environment: &[(&str, &str)], arguments: &[&str], stdin: &str) -> Output {
        std::fs::write(self.file("stdin"), stdin).unwrap();
        let create = |name| File::create(self.file(name)).unwrap();
        let mut process = Command::new(env!("CARGO_BIN_EXE_ironbus"))
            .env_clear()
            .env("IRONBUS_CONFIG", self.file("contexts.toml"))
            .envs(environment.iter().copied())
            .args(arguments)
            .stdin(File::open(self.file("stdin")).unwrap())
            .stdout(create("stdout"))
            .stderr(create("stderr"))
            .spawn()
            .unwrap();
        let deadline = Instant::now() + broker::PATIENCE;
        while process.try_wait().unwrap().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        let _ = process.kill();
        let read = |name| std::fs::read_to_string(self.file(name)).unwrap();
        Output {
            code: process.wait().unwrap().code(),
            out: read("stdout"),
            err: read("stderr"),
        }
    }

    /// Runs every kind of command that connects to the broker, and expects that it works.
    fn use_broker(&self, environment: &[(&str, &str)], login: &[&str]) {
        let run = |arguments: &[&str]| {
            let output = self.run(environment, &[arguments, login].concat(), "");
            assert_eq!(output.code, Some(0), "{environment:?} {login:?} {output:?}");
            output.out
        };
        run(&["pub", "hello"]);
        let received = run(&["sub", "--group", "workers", "--ack"]);
        assert!(received.contains("hello"), "{received}");
        run(&["cumulative-ack", "--group", "others", "--up-to", "0"]);
        run(&["stream", "create", "orders", "--partitions", "2"]);
        run(&["bench", "--count", "3", "--i-understand-this-is-live"]);
    }

    /// Runs a command that has to fail with an error that ends with `advice`.
    fn refuses(&self, environment: &[(&str, &str)], arguments: &[&str], advice: &str) {
        let output = self.run(environment, arguments, "");
        assert_eq!(output.code, Some(70), "{arguments:?} {output:?}");
        let expected = format!("Authorization Violation: {advice}\n");
        assert!(output.err.ends_with(&expected), "{arguments:?} {output:?}");
    }
}

#[derive(Debug)]
struct Output {
    code: Option<i32>,
    out: String,
    err: String,
}

/// Writes a file that only its owner can read.
fn write_secret(path: &Path, text: &str) {
    std::fs::write(path, text).unwrap();
    std::fs::set_permissions(path, PermissionsExt::from_mode(0o600)).unwrap();
}

const NEEDS_ONE: &str =
    "it wants a login, so pass `--user` with `--password-file`, or `--token-file`, or use a \
                         context for this address that has one";
const IS_WRONG: &str = "it does not accept this login";
const MAY_NOT: &str = "this login may not do that";

#[test]
fn every_command_can_log_in() {
    let rig = Rig::new();
    let addr = ["--addr", rig.broker.addr()];
    let (token, password) = (&*rig.file("token"), &*rig.file("password"));
    let user = ["--user", "app", "--password-file", password];
    rig.use_broker(&[], &[&addr[..], &user].concat());
    rig.use_broker(&[], &[addr, ["--token-file", token]].concat());
    rig.use_broker(&[("IRONBUS_TOKEN_FILE", token)], &addr);
    let user = [("IRONBUS_USER", "app"), ("IRONBUS_PASSWORD_FILE", password)];
    rig.use_broker(&user, &addr);

    let (wrong, reader) = (&*rig.file("wrong"), &*rig.file("reader"));
    for command in [
        &["pub", "hello"][..],
        &["sub"],
        &["cumulative-ack", "--up-to", "0"],
        &["stream", "create", "orders"],
        &["bench", "--count", "3", "--i-understand-this-is-live"],
    ] {
        let refuses = |login: &[&str], advice: &str| {
            rig.refuses(&[], &[command, &addr, login].concat(), advice);
        };
        refuses(&[], NEEDS_ONE);
        refuses(&["--user", "app", "--password-file", wrong], IS_WRONG);
        refuses(&["--token-file", password], IS_WRONG);
        if matches!(command[0], "pub" | "bench" | "stream") {
            refuses(&["--token-file", reader], MAY_NOT);
        }
    }
}

/// It takes the scope `admin` and nothing else to create a stream. Without it, the command also fails if the stream exists.
#[test]
fn a_login_can_be_just_for_creating_streams() {
    let rig = Rig::new();
    let (creator, reader) = (rig.file("creator"), rig.file("reader"));
    let addr = ["--addr", rig.broker.addr(), "--token-file"];
    for expected in ["created stream \"jobs\"", "already exists"] {
        let create = ["stream", "create", "jobs"];
        rig.refuses(&[], &[&create[..], &addr, &[&reader]].concat(), MAY_NOT);
        let output = rig.run(&[], &[&create[..], &addr, &[&creator]].concat(), "");
        assert_eq!(output.code, Some(0), "{output:?}");
        assert!(output.out.contains(expected), "{output:?}");
    }
    let publish = ["pub", "--stream", "jobs", "hello"];
    rig.refuses(&[], &[&publish[..], &addr, &[&creator]].concat(), MAY_NOT);
}

/// `bench` connects in four different ways.
#[test]
fn every_client_of_bench_logs_in() {
    let rig = Rig::new();
    let token = rig.file("token");
    let run = |arguments: &str| {
        let environment = [("IRONBUS_TOKEN_FILE", &*token)];
        let live = ["--addr", rig.broker.addr(), "--i-understand-this-is-live"];
        let arguments: Vec<&str> = arguments.split(' ').chain(live).collect();
        let output = rig.run(&environment, &arguments, "");
        assert_eq!(output.code, Some(0), "{arguments:?} {output:?}");
    };
    run("bench --count 5 --mode publish --producers 2");
    run("bench --count 5 --mode round-trip");
    run("bench --count 5 --mode subscribe");
    run("bench --count 5 --mode subscribe --consume-tier streaming");
    run("bench --count 5 --mode publish --subjects 2");
    run("bench --count 6 --mode subscribe --subjects 2 --filter bench.s0");
    let output = rig.run(&[], &["bench", "--count", "5", "--token-file", &token], "");
    assert_eq!(output.code, Some(1), "{output:?}");
    assert!(
        output.err.contains("a login is only for `--addr`"),
        "{output:?}"
    );
}

#[test]
fn a_context_logs_in_at_its_own_address_only() {
    let rig = Rig::new();
    let addr = rig.broker.addr();
    let (token, password) = (rig.file("token"), rig.file("password"));
    for (name, login) in [
        ("user", vec!["--user", "app", "--password-file", &password]),
        ("token", vec!["--token-file", &token]),
    ] {
        let create = ["context", "create", name, "--addr", addr, "--use"];
        let output = rig.run(&[], &[&create[..], &login].concat(), "");
        assert_eq!(output.code, Some(0), "{output:?}");
        rig.use_broker(&[], &[]);
        rig.use_broker(&[], &["--addr", addr]);

        let shown = rig.run(&[], &["context", "show"], "").out;
        let listed = rig.run(&[], &["context", "list"], "").out;
        for text in [&shown, &listed] {
            assert!(
                !text.contains("a \"password") && !text.contains("token-of-ops"),
                "{text}"
            );
        }
        assert_eq!(
            shown.contains("\nuser: app\npassword: <set>\n"),
            name == "user",
            "{shown}"
        );
        assert_eq!(
            shown.contains("\ntoken: <set>\n"),
            name == "token",
            "{shown}"
        );
    }

    // Another login counts before the one of the context.
    let reader = rig.file("reader");
    let reader = [("IRONBUS_TOKEN_FILE", &*reader)];
    rig.refuses(&reader, &["pub", "hello"], MAY_NOT);
    let wrong = rig.file("wrong");
    rig.refuses(&reader, &["pub", "--token-file", &wrong, "hello"], IS_WRONG);

    // And who asks another broker shows it nothing.
    let users = rig.file("users.toml");
    let other = Broker::start(&rig.dir.path().join("other"), &["--auth-config", &users]);
    rig.refuses(&[], &["pub", "--addr", other.addr(), "hello"], NEEDS_ONE);
}

/// A client certificate is a login, too.
#[cfg(feature = "tls")]
#[test]
fn a_context_can_log_in_with_a_certificate() {
    let rig = Rig::new();
    let write = |name: &str, text: &str| {
        write_secret(&rig.dir.path().join(name), text);
        rig.file(name)
    };
    let device = "[[identity]]\nname = \"device\"\nmtls_san = [\"spiffe://ironbus/client-a\"]\n\
                  scopes = [\"publish\", \"subscribe\", \"admin\"]\n";
    let users = write("with-device.toml", &format!("{USERS}{device}"));
    let server = write("server.pem", certificates::SERVER);
    let server_key = write("server.key", certificates::SERVER_KEY);
    let client_ca = write("client-ca.pem", certificates::CLIENT_CA);
    let client = write("client.pem", certificates::CLIENT);
    let client_key = write("client.key", certificates::CLIENT_KEY);
    let of_broker = [
        ["--auth-config", &users],
        ["--tls-cert", &server],
        ["--tls-key", &server_key],
        ["--tls-client-ca", &client_ca],
        ["--broadcast-group", "others"],
    ];
    let broker = Broker::start(&rig.dir.path().join("encrypted"), &of_broker.concat());
    let addr = ["--addr", broker.addr()];
    let of_client = [
        ["context", "create"],
        ["device", "--use"],
        addr,
        ["--tls-ca", &server],
        ["--tls-server-name", "localhost"],
        ["--tls-client-cert", &client],
        ["--tls-client-key", &client_key],
    ];
    let output = rig.run(&[], &of_client.concat(), "");
    assert_eq!(output.code, Some(0), "{output:?}");
    rig.use_broker(&[], &addr);
    // Any other login counts before it.
    let reader = rig.file("reader");
    rig.refuses(&[], &["pub", "--token-file", &reader, "hello"], MAY_NOT);
}

/// Stdin can have the payload or the secret, but not both.
#[test]
fn a_secret_can_come_from_stdin() {
    let rig = Rig::new();
    let addr = rig.broker.addr();
    let login = [
        "pub",
        "--addr",
        addr,
        "--user",
        "app",
        "--password-file",
        "-",
    ];
    let output = rig.run(
        &[],
        &[&login[..], &["hello"]].concat(),
        &format!("{PASSWORD}\n"),
    );
    assert_eq!(output.code, Some(0), "{output:?}");
    let output = rig.run(&[], &login, &format!("{PASSWORD}\n"));
    assert_eq!(output.code, Some(1), "{output:?}");
    let expected = "error: the login and the payload cannot both be read from stdin\n";
    assert!(output.err.starts_with(expected), "{output:?}");
    // The message of this one comes from stdin.
    let token = rig.file("token");
    let output = rig.run(
        &[],
        &["pub", "--addr", addr, "--token-file", &token],
        "from stdin",
    );
    assert_eq!(output.code, Some(0), "{output:?}");
    let output = rig.run(
        &[],
        &["sub", "--addr", addr, "--token-file", &token, "--ack"],
        "",
    );
    assert!(
        output.out.contains("hello") && output.out.contains("from stdin"),
        "{output:?}"
    );
}

/// A broker that knows no logins takes no notice of one.
#[test]
fn a_login_does_no_harm_where_none_is_needed() {
    let mut rig = Rig::new();
    let open = rig.dir.path().join("open");
    rig.broker = Broker::start(&open, &["--broadcast-group", "others"]);
    let token = rig.file("token");
    rig.use_broker(
        &[("IRONBUS_TOKEN_FILE", &token)],
        &["--addr", rig.broker.addr()],
    );
}
