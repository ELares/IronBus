// SPDX-License-Identifier: MIT OR Apache-2.0
//! A real broker process for tests.
#![allow(dead_code)] // Every test file uses its own part of this.

use ironbus_client::proto::PubBody;
use ironbus_client::{Client, ClientConfig};
use ironbus_storage::fs::{Filesystem as _, StdFs};
use ironbus_storage::io::RandomAccessFile as _;
use ironbus_storage::naming::{segment_file_name, segment_ids};
use ironbus_storage::segment::SegmentReader;
use std::io::{BufRead, BufReader, Read as _, Write as _};
use std::net::{Ipv4Addr, TcpStream};
use std::path::Path;
use std::process::{Child, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

/// Long enough for a very busy machine. Only a broken broker takes this long.
pub const PATIENCE: Duration = Duration::from_secs(60);

/// Writes `bytes` behind the last record of the newest segment in `data`, which is where a power cut can leave part
/// of a record. The file goes on with zeros there, the space that the segment has reserved for more records.
pub fn write_behind_records(data: &Path, bytes: &[u8]) {
    let fs = StdFs::new(data.to_path_buf());
    let newest = segment_file_name(*segment_ids(&fs).unwrap().last().unwrap());
    let reader = SegmentReader::open(fs.open(&newest).unwrap()).unwrap();
    let end = reader.scan_recovery().unwrap().valid_end;
    let file = fs.open(&newest).unwrap();
    file.write_all_at(bytes, end).unwrap();
    file.sync_all().unwrap();
}

/// A running `ironbus serve`, killed when dropped.
pub struct Broker {
    process: Child,
    addr: String,
    /// What standard output says before the broker listens, for example warnings.
    pub first_lines: Vec<String>,
    /// Standard error, line by line.
    pub log: Receiver<String>,
}

fn serve(data_dir: &Path, extra: &[&str]) -> Command {
    with_arguments(Command::new(env!("CARGO_BIN_EXE_ironbus")), data_dir, extra)
}

fn with_arguments(mut command: Command, data_dir: &Path, extra: &[&str]) -> Command {
    command
        .args(["serve", "--addr", "127.0.0.1:0", "--data-dir"])
        .arg(data_dir)
        .args(extra)
        .env_remove("IRONBUS_LOG_LEVEL")
        .env_remove("IRONBUS_DAMAGED_SEGMENTS");
    command
}

/// The same with at most `files` open files. That is what the shell's `ulimit` gets.
fn serve_with_files(files: &str, data_dir: &Path, extra: &[&str]) -> Command {
    let mut command = Command::new("sh");
    command
        .arg("-c")
        .arg(format!("ulimit {files} && exec \"$0\" \"$@\""))
        .arg(env!("CARGO_BIN_EXE_ironbus"));
    with_arguments(command, data_dir, extra)
}

/// Starts a broker that must give up at once, and returns what it says on standard error.
pub fn refused(data_dir: &Path, extra: &[&str]) -> String {
    gives_up(serve(data_dir, extra))
}

/// The same with at most `files` open files, as in [`Broker::start_with_files`].
pub fn refused_with_files(files: &str, data_dir: &Path) -> String {
    gives_up(serve_with_files(files, data_dir, &[]))
}

fn gives_up(mut command: Command) -> String {
    let mut process = command
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + PATIENCE;
    while process.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = process.kill();
    let output = process.wait_with_output().unwrap();
    assert!(output.status.code().is_some_and(|code| code != 0));
    String::from_utf8(output.stderr).unwrap()
}

impl Broker {
    pub fn start(data_dir: &Path, extra: &[&str]) -> Broker {
        Broker::start_with_output(Stdio::piped(), Stdio::piped(), data_dir, extra)
    }

    /// Starts a broker with these variables in its environment.
    pub fn start_with_env(env: &[(&str, &str)], data_dir: &Path, extra: &[&str]) -> Broker {
        let mut command = serve(data_dir, extra);
        command.envs(env.iter().copied());
        Broker::launch(Stdio::piped(), Stdio::piped(), command).0
    }

    /// Starts the broker of another `program`, for example of an older version.
    pub fn start_program(program: &Path, data_dir: &Path, extra: &[&str]) -> Broker {
        let command = with_arguments(Command::new(program), data_dir, extra);
        Broker::launch(Stdio::piped(), Stdio::piped(), command).0
    }

    /// Starts a broker that stores everything in memory. `extra` must have `--max-total-bytes`.
    pub fn start_in_memory(extra: &[&str]) -> Broker {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ironbus"));
        command
            .args(["serve", "--addr", "127.0.0.1:0"])
            .args(["--storage", "memory", "--ephemeral-loss-ack"])
            .args(extra)
            .env_remove("IRONBUS_LOG_LEVEL");
        Broker::launch(Stdio::piped(), Stdio::piped(), command).0
    }

    /// Starts a broker that also answers what a monitoring system asks, and returns the address for that too.
    pub fn start_with_health(data_dir: &Path, extra: &[&str]) -> (Broker, String) {
        let extra = [&["--health-addr", "127.0.0.1:0"], extra].concat();
        Broker::with_health(serve(data_dir, &extra))
    }

    /// `command` must set an address for the health requests.
    fn with_health(command: Command) -> (Broker, String) {
        let (broker, stdout) = Broker::launch(Stdio::piped(), Stdio::piped(), command);
        let prefix = "ironbus health endpoints on ";
        // There can be warnings before it.
        let mut lines = stdout.unwrap().lines().map(Result::unwrap);
        let line = lines.find(|line| line.starts_with(prefix));
        let addr = after(&line.unwrap(), prefix).to_string();
        (broker, addr)
    }

    /// Starts a broker that can have at most `files` open files, for example `-n 100`. With `-S -n 100`, it can raise
    /// that itself.
    pub fn start_with_files(files: &str, data_dir: &Path, extra: &[&str]) -> Broker {
        let command = serve_with_files(files, data_dir, extra);
        Broker::launch(Stdio::piped(), Stdio::piped(), command).0
    }

    /// The same as [`Broker::start_with_health`].
    pub fn start_with_files_and_health(files: &str, data_dir: &Path) -> (Broker, String) {
        let extra = ["--health-addr", "127.0.0.1:0"];
        Broker::with_health(serve_with_files(files, data_dir, &extra))
    }

    /// Reads the output until the broker listens and then closes it, as a supervisor may.
    pub fn start_with_output(
        stdout: Stdio,
        stderr: Stdio,
        data_dir: &Path,
        extra: &[&str],
    ) -> Broker {
        Broker::launch(stdout, stderr, serve(data_dir, extra)).0
    }

    fn launch(
        stdout: Stdio,
        stderr: Stdio,
        mut command: Command,
    ) -> (Broker, Option<BufReader<ChildStdout>>) {
        let mut process = command.stdout(stdout).stderr(stderr).spawn().unwrap();
        let (tx, log) = channel();
        if let Some(stderr) = process.stderr.take() {
            std::thread::spawn(move || {
                for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                    let _ = tx.send(line);
                }
            });
        }
        let mut stdout = process.stdout.take().map(BufReader::new);
        let mut first_lines = Vec::new();
        let addr = if let Some(stdout) = &mut stdout {
            let listening = "ironbus listening on ";
            loop {
                let mut line = String::new();
                let length = stdout.read_line(&mut line).unwrap();
                if line.starts_with(listening) {
                    break after(&line, listening).to_string();
                }
                if length == 0 {
                    let more = || log.recv_timeout(Duration::from_secs(1)).ok();
                    let log: Vec<_> = std::iter::from_fn(more).collect();
                    panic!("the broker gave up: {first_lines:?} {log:?}");
                }
                first_lines.push(line);
            }
        } else {
            after(&log.recv_timeout(PATIENCE).unwrap(), " addr=").to_string()
        };
        let broker = Broker {
            process,
            addr,
            first_lines,
            log,
        };
        (broker, stdout)
    }

    pub fn addr(&self) -> &str {
        &self.addr
    }

    pub fn connect(&self) -> Client {
        self.connect_with(ClientConfig::default())
    }

    pub fn connect_with(&self, config: ClientConfig) -> Client {
        let config = ClientConfig {
            read_timeout: Some(PATIENCE),
            ..config
        };
        Client::connect_with(&self.addr, &config).unwrap()
    }

    pub fn pid(&self) -> u32 {
        self.process.id()
    }

    pub fn signal(&self, signal: i32) {
        let pid = i32::try_from(self.pid()).unwrap();
        // SAFETY: `kill` only takes a process id and a signal, and the process is our own child.
        #[allow(unsafe_code)]
        let sent = unsafe { libc::kill(pid, signal) };
        assert_eq!(sent, 0);
    }

    /// Asks the broker to stop and waits for it, then returns the rest of the log.
    pub fn stop(mut self) -> Vec<String> {
        self.signal(libc::SIGTERM);
        let deadline = Instant::now() + PATIENCE;
        let status = loop {
            match self.process.try_wait().unwrap() {
                Some(status) => break status,
                None if Instant::now() > deadline => panic!("the broker does not stop"),
                None => std::thread::sleep(Duration::from_millis(20)),
            }
        };
        let log = self.log.iter().collect();
        assert!(status.success(), "{status}: {log:?}");
        log
    }
}

/// What follows `prefix` in `line`, up to the next space or comma.
fn after<'a>(line: &'a str, prefix: &str) -> &'a str {
    let (_, rest) = line
        .split_once(prefix)
        .unwrap_or_else(|| panic!("no {prefix:?} in {line:?}"));
    rest.split([' ', ',']).next().unwrap_or(rest)
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// 96 kB that no compression makes smaller, neither in the broker nor in the file system.
pub fn random(number: u64) -> Vec<u8> {
    let mut state = number.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let words = std::iter::repeat_with(|| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.to_le_bytes()
    });
    words.take(12_000).flatten().collect()
}

pub fn message(payload: &[u8]) -> PubBody<'_> {
    PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
        payload,
    }
}

/// Runs a command in the folder `at`, with the contexts in the file `config`. Returns its exit code, what it prints, and
/// what it complains about.
pub fn ironbus(at: &Path, config: &Path, command: &str) -> (Option<i32>, String, String) {
    let mut process = Command::new(env!("CARGO_BIN_EXE_ironbus"))
        .env_clear()
        .env("IRONBUS_CONFIG", config)
        .current_dir(at)
        .args(command.split_whitespace())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + PATIENCE;
    while process.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let _ = process.kill();
    let output = process.wait_with_output().unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    let code = output.status.code();
    (code, text(output.stdout), text(output.stderr))
}

/// Whether nobody listens on this port of the host. This does not try to listen there, because a program that another test starts
/// at this moment could keep the port then: on macOS, it can get every socket that this one has just made.
pub fn is_free(port: u16) -> bool {
    TcpStream::connect((Ipv4Addr::LOCALHOST, port)).is_err()
}

/// A free port on this host, for brokers that have to know each other's before they start. The system gives none from this range to
/// anybody, and no other test in this program gets the same one.
pub fn free_port() -> u16 {
    static TRIES: AtomicU32 = AtomicU32::new(0);
    // Several such programs can run at the same time.
    let first = std::process::id() % 100 * 100;
    let mut ports = std::iter::repeat_with(|| {
        let tries = TRIES.fetch_add(1, Ordering::Relaxed);
        u16::try_from(20_000 + (first + tries) % 10_000).unwrap()
    });
    let port = ports.by_ref().take(1000).find(|port| is_free(*port));
    port.expect("a free port")
}

/// What the broker answers on its port for monitoring: the code, and the text.
pub fn http_get(addr: &str, path: &str) -> (u32, String) {
    let mut connection = TcpStream::connect(addr).unwrap();
    connection.set_read_timeout(Some(PATIENCE)).unwrap();
    write!(connection, "GET {path} HTTP/1.0\r\n\r\n").unwrap();
    let mut answer = String::new();
    connection.read_to_string(&mut answer).unwrap();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap();
    let code = head.split(' ').nth(1).unwrap();
    (code.parse().unwrap(), body.to_owned())
}
