// SPDX-License-Identifier: MIT OR Apache-2.0
//! `ironbus link` between two real brokers (#1075).
#![cfg(unix)]

mod broker;
mod certificates;

use broker::{free_port, ironbus, message, Broker, PATIENCE};
use ironbus_client::{
    AuthCredential, AuthMechanism, Client, ClientConfig, Destination, StreamConsumerConfig,
    StreamStart,
};
use std::fmt::Write as _;
use std::fs::Permissions;
use std::io::{BufRead as _, BufReader};
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::time::Instant;

/// The token of each user is `token-of-` and the name. The link only needs what the last two have.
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
name = "writer"
scopes = ["publish"]
token_hashes = ["e79323b5f8f14b0c255aecdba137fef1ceca8bd46d378871117f61a01de2f132"]
"#;

const SOURCE: usize = 0;
const DESTINATION: usize = 1;

/// Two brokers that want logins, and the folder of a link between them.
struct Rig {
    brokers: [Option<Broker>; 2],
    ports: [u16; 2],
    dir: tempfile::TempDir,
}

impl Rig {
    fn new() -> Rig {
        let mut rig = Rig {
            brokers: [None, None],
            ports: [free_port(), free_port()],
            dir: tempfile::tempdir().unwrap(),
        };
        rig.write("users", USERS);
        for user in ["ops", "reader", "writer"] {
            rig.write(user, &format!("token-of-{user}\n"));
        }
        rig.write(
            "links.toml",
            &rig.links(
                "reader",
                "writer",
                "\"orders\", { from = \"\", to = \"copy\" }",
            ),
        );
        rig.start(SOURCE);
        rig.start(DESTINATION);
        rig
    }

    fn write(&self, name: &str, text: &str) {
        let path = self.dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        std::fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    }

    /// The file with a link that logs in as these two users.
    fn links(&self, reader: &str, writer: &str, streams: &str) -> String {
        let mut text = format!("[[link]]\nname = \"site-7\"\nstreams = [{streams}]\n");
        for (side, user) in [("from", reader), ("to", writer)] {
            let port = self.ports[usize::from(side == "to")];
            let addr = format!("addr = \"127.0.0.1:{port}\"");
            write!(text, "[link.{side}]\n{addr}\ntoken_file = \"{user}\"\n").unwrap();
        }
        text
    }

    fn start(&mut self, which: usize) {
        self.start_with(which, &[]);
    }

    fn start_with(&mut self, which: usize, flags: &[&str]) {
        let addr = format!("127.0.0.1:{}", self.ports[which]);
        let users = self.dir.path().join("users");
        let users = users.to_str().unwrap();
        let flags = [&["--addr", &addr, "--auth-config", users], flags].concat();
        let data = self.dir.path().join(format!("data-{which}"));
        self.brokers[which] = Some(Broker::start(&data, &flags));
    }

    /// Ends a broker like a crash does.
    fn kill(&mut self, which: usize) {
        self.brokers[which] = None;
    }

    fn client(&self, which: usize) -> Client {
        let credential = AuthCredential {
            mechanism: AuthMechanism::Bearer,
            material: b"token-of-ops".to_vec(),
        };
        let config = ClientConfig {
            credential: Some(credential),
            ..ClientConfig::default()
        };
        self.brokers[which].as_ref().unwrap().connect_with(config)
    }

    /// Runs `ironbus link` with these flags until it ends.
    fn link(&self, flags: &str) -> (Option<i32>, String, String) {
        let dir = self.dir.path();
        ironbus(dir, &dir.join("contexts"), &format!("link {flags}"))
    }
}

/// `ironbus link`, which goes on until it is dropped.
struct RunningLink {
    process: Child,
    lines: Receiver<String>,
}

impl RunningLink {
    fn start(dir: &Path) -> RunningLink {
        let mut process = Command::new(env!("CARGO_BIN_EXE_ironbus"))
            .args(["link", "--file", "links.toml"])
            .current_dir(dir)
            .env("IRONBUS_CONFIG", dir.join("contexts"))
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let (sender, lines) = channel();
        let out = process.stdout.take().unwrap();
        std::thread::spawn(move || {
            for line in BufReader::new(out).lines().map_while(Result::ok) {
                let _ = sender.send(line);
            }
        });
        RunningLink { process, lines }
    }

    #[track_caller]
    fn wait_for(&self, text: &str) {
        let start = Instant::now();
        let mut seen = Vec::new();
        while !seen.last().is_some_and(|line: &String| line.contains(text)) {
            let left = PATIENCE.checked_sub(start.elapsed()).unwrap_or_default();
            let Ok(line) = self.lines.recv_timeout(left) else {
                panic!("no {text:?} in {seen:?}");
            };
            seen.push(line);
        }
    }
}

impl Drop for RunningLink {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// Publishes a message for each of the numbers to both streams that the link copies.
fn publish(source: &mut Client, numbers: std::ops::Range<u32>) {
    let payloads: Vec<_> = numbers.map(|number| number.to_string()).collect();
    for stream in ["orders", ""] {
        let to = Destination::Stream(stream);
        let messages = payloads
            .iter()
            .map(|payload| (to, message(payload.as_bytes())));
        let messages: Vec<_> = messages.collect();
        for answer in source.publish_window(&messages).unwrap() {
            answer.unwrap();
        }
    }
}

fn read_numbers(client: &mut Client, stream: &str) -> Vec<u32> {
    let config = StreamConsumerConfig {
        start: StreamStart::Offset(0),
        ..StreamConsumerConfig::default()
    };
    let mut consumer = client
        .streaming_consumer_with(stream, "test", &config)
        .unwrap();
    let mut numbers = Vec::new();
    loop {
        let messages = consumer.next_batch().unwrap().messages;
        if messages.is_empty() {
            return numbers;
        }
        for message in messages {
            numbers.push(String::from_utf8(message.payload).unwrap().parse().unwrap());
        }
    }
}

/// While messages are on their way, one of the three programs is killed, again and again.
#[test]
fn a_copy_is_complete_whoever_is_killed() {
    let mut rig = Rig::new();
    let mut link = RunningLink::start(rig.dir.path());
    let mut count = 0;
    for round in 0..9 {
        publish(&mut rig.client(SOURCE), count..count + 500);
        count += 500;
        match round % 3 {
            0 => {
                rig.kill(DESTINATION);
                rig.start(DESTINATION);
            }
            1 => {
                rig.kill(SOURCE);
                rig.start(SOURCE);
            }
            _ => {
                drop(link);
                link = RunningLink::start(rig.dir.path());
            }
        }
    }
    let start = Instant::now();
    let mut client = rig.client(DESTINATION);
    for stream in ["orders", "copy"] {
        while client.stream_info(stream).unwrap().head < u64::from(count) {
            assert!(start.elapsed() < PATIENCE, "the copy is not complete");
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }
    // It waits for more now, and copies that at once.
    publish(&mut rig.client(SOURCE), count..count + 1);
    count += 1;
    link.wait_for("copying from message");
    while client.stream_info("copy").unwrap().head < u64::from(count) {
        assert!(start.elapsed() < PATIENCE, "the new message is missing");
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    drop(link);
    let (ended, out, _) = rig.link("--file links.toml --once");
    assert_eq!(ended, Some(0));
    for stream in ["`orders`", "the default stream to `copy`"] {
        for event in [
            &format!("copying from message {count} on"),
            "the copy is complete (0 messages copied)",
        ] {
            let expected = format!("site-7, {stream}: {event}\n");
            assert!(out.contains(&expected), "{out}");
        }
    }
    for stream in ["orders", "copy"] {
        assert_eq!(read_numbers(&mut client, stream), Vec::from_iter(0..count));
    }
}

/// The source only takes encrypted connections.
#[test]
fn a_link_can_be_encrypted() {
    let mut rig = Rig::new();
    let text = rig.links("reader", "writer", "\"orders\"");
    let tls = "tls_ca = \"server.pem\"\ntls_server_name = \"localhost\"\n[link.to]";
    rig.write("links.toml", &text.replace("[link.to]", tls));
    encrypt(&mut rig);
}

#[cfg(not(feature = "tls"))]
fn encrypt(rig: &mut Rig) {
    let (code, _, err) = rig.link("--file links.toml --check-only");
    let expected = "error: `links.toml`, link `site-7`, from: there are settings for TLS, but this ironbus build has no TLS";
    assert!(code == Some(1) && err.starts_with(expected), "{err}");
}

#[cfg(feature = "tls")]
fn encrypt(rig: &mut Rig) {
    publish(&mut rig.client(SOURCE), 0..3);
    rig.write("server.pem", certificates::SERVER);
    rig.write("server.key", certificates::SERVER_KEY);
    let [certificate, key] = ["server.pem", "server.key"].map(|name| {
        let path = rig.dir.path().join(name);
        path.to_str().unwrap().to_owned()
    });
    rig.kill(SOURCE);
    rig.start_with(SOURCE, &["--tls-cert", &certificate, "--tls-key", &key]);
    let (code, out, err) = rig.link("--file links.toml --once");
    assert_eq!(code, Some(0), "{out}{err}");
    let numbers = read_numbers(&mut rig.client(DESTINATION), "orders");
    assert_eq!(numbers, [0, 1, 2]);
}

#[test]
fn a_link_that_runs_once_says_how_it_has_ended() {
    let mut rig = Rig::new();
    publish(&mut rig.client(SOURCE), 0..3);
    let orders = "\"orders\"";
    let (source, destination) = (rig.ports[SOURCE], rig.ports[DESTINATION]);
    let done = "site-7, `orders`: copying from message 0 on\n\
                site-7, `orders`: the copy is complete (3 messages copied)\n";
    for (reader, writer, streams, flags, code, expected) in [
        ("reader", "writer", orders, "", 0, done.to_owned()),
        (
            "reader",
            "writer",
            "\"orders\", \"nothing\"",
            " --check-only",
            0,
            "`links.toml` is fine (links: 1, streams: 2)\n".to_owned(),
        ),
        (
            "reader",
            "writer",
            "\"nothing\"",
            "",
            2,
            format!("error: site-7, `nothing`: there is no such stream at 127.0.0.1:{source}\n"),
        ),
        (
            "reader",
            "nobody",
            orders,
            "",
            1,
            "error: `links.toml`, link `site-7`, to: ".to_owned(),
        ),
        (
            "writer",
            "writer",
            orders,
            "",
            70,
            format!("error: site-7, `orders`: reading from the broker at 127.0.0.1:{source}: "),
        ),
        (
            "reader",
            "reader",
            orders,
            "",
            70,
            format!("error: site-7, `orders`: copying to the broker at 127.0.0.1:{destination}: "),
        ),
    ] {
        rig.write("links.toml", &rig.links(reader, writer, streams));
        let (ended, out, err) = rig.link(&format!("--file links.toml --once{flags}"));
        assert_eq!(ended, Some(code), "{out}{err}");
        assert!([out, err].concat().starts_with(&expected), "{expected}");
    }
    rig.write("links.toml", &rig.links("reader", "writer", orders));
    rig.kill(DESTINATION);
    let (code, _, err) = rig.link("--file links.toml --once");
    let expected =
        format!("error: site-7, `orders`: connecting to broker at 127.0.0.1:{destination}: ");
    assert!(code == Some(5) && err.starts_with(&expected), "{err}");

    // Without a login, it says what to do.
    let text = rig
        .links("reader", "writer", orders)
        .replace("token_file = \"reader\"\n", "");
    rig.write("links.toml", &text);
    let (code, _, err) = rig.link("--file links.toml --once");
    let advice = "it wants a login, so set `token_file`, or `user` and `password_file`\n";
    assert!(code == Some(70) && err.ends_with(advice), "{err}");
    for flags in ["", "--file", "--file links.toml --onec", "--file none.toml"] {
        let (code, _, err) = rig.link(flags);
        assert_eq!(code, Some(1), "{err}");
    }
}
