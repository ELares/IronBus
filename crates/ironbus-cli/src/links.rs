// SPDX-License-Identifier: MIT OR Apache-2.0
//! Links between brokers (#1075): each of them copies streams from one broker to another. `ironbus link` runs them, or a broker does it
//! itself ([`Links`]).
//!
//! A link is an ordinary client of both brokers. So everything that clients have works for it, too: logins, TLS, and clusters. Only
//! the link needs to reach the other two. Which streams it copies, and between which brokers, is in a file ([`mod@file`]).

mod copy;
mod file;
#[cfg(unix)]
mod log;

use std::fmt;
use std::io::Write;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;

use ironbus_client::{Client, ClientConfig};
use ironbus_server::health::links::LinkMetrics;
use ironbus_server::rss::PER_CONNECTION_STACK_BYTES;

use crate::context::{client_config, Context};
use crate::login::{self, Names};
use crate::{take_value, CliError};
use copy::{Copier, Event, WINDOW_BYTES};

/// How often a broker of a cluster looks whether it has to run its links.
#[cfg(unix)]
const LOOK_TIME: std::time::Duration = std::time::Duration::from_millis(200);

/// How many windows of messages a stream of a link has in memory, at most: what the source sends just now, the messages in it, the ones
/// before, and these again as requests for the destination. The rest is for what each message takes besides its content.
const WINDOWS_IN_MEMORY: u64 = 6;

/// The keys of a login in the file.
const LOGIN: Names = Names {
    token: "token_file",
    user: "user",
    password: "password_file",
};

/// One of the links in a file.
#[derive(Debug, PartialEq, Eq)]
struct Link {
    /// The first broker knows the link by this name. So it has to stay the same.
    name: String,
    from: End,
    to: End,
    routes: Vec<Route>,
}

/// One of the two brokers of a link, and how to log in there.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct End {
    addr: String,
    token_file: Option<String>,
    user: Option<String>,
    password_file: Option<String>,
    /// Only what this says about TLS counts.
    tls: Context,
}

/// A stream and its copy. The empty name is that of the default stream.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Route {
    from: String,
    to: String,
}

impl End {
    /// The settings of a client for this broker. It reads the files with the secrets and certificates each time, so that a running
    /// link notices when they change.
    fn client_config(&self) -> Result<ClientConfig, CliError> {
        let mut config = client_config(Some(&self.tls), &self.addr)?;
        let (token, user, password) = (&self.token_file, &self.user, &self.password_file);
        let login = login::read(&LOGIN, token.clone(), user.clone(), password.clone())?;
        if let Some(login) = login {
            config.credential = Some(login.credential()?);
        }
        Ok(config)
    }

    fn connect(&self, config: &ClientConfig) -> Result<Client, CliError> {
        let advice = "it wants a login, so set `token_file`, or `user` and `password_file`";
        login::connect(&self.addr, config, advice)
    }
}

impl fmt::Display for Route {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = |stream: &str| match stream {
            "" => "the default stream".to_owned(),
            name => format!("`{name}`"),
        };
        let (from, to) = (name(&self.from), name(&self.to));
        if from == to {
            f.write_str(&from)
        } else {
            write!(f, "{from} to {to}")
        }
    }
}

/// Reads the links in the file at `path`, and everything that they need to log in.
///
/// # Errors
/// [`CliError::Usage`] says what is wrong, and where.
fn read(path: &str) -> Result<Vec<Link>, CliError> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| CliError::Usage(format!("cannot read `{path}`: {e}")))?;
    let links = file::parse(&text, path).map_err(CliError::Usage)?;
    for link in &links {
        for (side, end) in [("from", &link.from), ("to", &link.to)] {
            end.client_config()
                .map_err(|e| e.at(&format!("`{path}`, link `{}`, {side}", link.name)))?;
        }
    }
    Ok(links)
}

/// The links that a broker runs itself (`serve --links-file`), if there are any.
#[derive(Default)]
pub(crate) struct Links {
    /// What to copy, and where to write down how it goes.
    streams: Vec<(Arc<Link>, Route, Arc<LinkMetrics>)>,
    window_bytes: u64,
}

impl Links {
    /// Reads the file at `path`. If there is a limit for the memory of the broker (`--ram-ceiling-bytes`, or else 0), the links may take
    /// less.
    ///
    /// # Errors
    /// As [`read`].
    pub(crate) fn read(path: &str, ram_ceiling_bytes: u64) -> Result<Links, CliError> {
        let mut streams = Vec::new();
        for link in read(path)? {
            let link = Arc::new(link);
            for route in &link.routes {
                let metrics = LinkMetrics::new(&link.name, &route.from);
                streams.push((Arc::clone(&link), route.clone(), Arc::new(metrics)));
            }
        }
        let window_bytes = match ram_ceiling_bytes {
            0 => WINDOW_BYTES,
            bytes => (bytes / 1024).clamp(64 << 10, WINDOW_BYTES),
        };
        Ok(Links {
            streams,
            window_bytes,
        })
    }

    /// How much memory they take, at most, if no message is larger than a window.
    pub(crate) fn memory_bytes(&self) -> u64 {
        let each = WINDOWS_IN_MEMORY * self.window_bytes + PER_CONNECTION_STACK_BYTES;
        (self.streams.len() as u64).saturating_mul(each)
    }

    /// How many connections they have. Each stream has one to both brokers.
    #[cfg(unix)]
    pub(crate) fn connections(&self) -> usize {
        2 * self.streams.len()
    }

    #[cfg(unix)]
    pub(crate) fn metrics(&self) -> Vec<Arc<LinkMetrics>> {
        let metrics = |(_, _, metrics): &(_, _, Arc<LinkMetrics>)| Arc::clone(metrics);
        self.streams.iter().map(metrics).collect()
    }

    /// Runs them in threads of their own until the broker stops, whenever it serves clients. In a cluster, only one of the brokers does.
    ///
    /// Nobody has to wait for these threads. Whatever a link has not copied yet, it copies the next time.
    #[cfg(unix)]
    pub(crate) fn start(
        &self,
        is_stopped: &Arc<AtomicBool>,
        serves: impl Fn() -> bool + Clone + Send + 'static,
    ) -> Result<(), CliError> {
        for (link, route, metrics) in &self.streams {
            let (is_stopped, serves) = (Arc::clone(is_stopped), serves.clone());
            let has_to_stop = {
                let is_stopped = Arc::clone(&is_stopped);
                move || is_stopped.load(Ordering::Acquire) || !serves()
            };
            let copier = Copier {
                window_bytes: self.window_bytes,
                is_over: Box::new(has_to_stop),
                metrics: Arc::clone(metrics),
                report: log::to_log(&link.name, &route.from),
                ..Copier::new(link, route)
            };
            start_thread(move || {
                while !is_stopped.load(Ordering::Acquire) {
                    if (copier.is_over)() {
                        thread::sleep(LOOK_TIME);
                    } else {
                        copier.run();
                    }
                }
            })?;
        }
        Ok(())
    }
}

fn start_thread(run: impl FnOnce() + Send + 'static) -> Result<(), CliError> {
    let thread = thread::Builder::new().name("ib-link".to_owned());
    match thread.spawn(run) {
        Ok(_) => Ok(()),
        Err(error) => Err(CliError::Internal(format!(
            "cannot start a thread for a link: {error}"
        ))),
    }
}

fn usage<T>(text: &str) -> Result<T, CliError> {
    Err(CliError::Usage(text.to_owned()))
}

/// Runs `link`.
///
/// # Errors
/// [`CliError::Usage`] for a wrong argument or file. With `--once`, also the first error of a copy.
pub(crate) fn run_link(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut path = None;
    let (mut only_once, mut only_checks) = (false, false);
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--file" => {
                path = Some(take_value("--file", args, &mut i)?);
                continue;
            }
            "--once" => only_once = true,
            "--check-only" => only_checks = true,
            other => return usage(&format!("unexpected argument `{other}` for link")),
        }
        i += 1;
    }
    let Some(path) = path else {
        return usage("link needs `--file` with the file that says what to copy");
    };
    let links = read(&path)?;
    if only_checks {
        let streams: usize = links.iter().map(|link| link.routes.len()).sum();
        let count = links.len();
        writeln!(out, "`{path}` is fine (links: {count}, streams: {streams})")?;
        return Ok(());
    }

    let (sender, events) = mpsc::channel();
    for link in links {
        let link = Arc::new(link);
        for route in &link.routes {
            let sender = sender.clone();
            let name = format!("{}, {route}", link.name);
            let copier = Copier {
                only_once,
                report: Box::new(move |event| {
                    // Nobody listens any more if the program ends.
                    let _ = sender.send((name.clone(), event));
                }),
                ..Copier::new(&link, route)
            };
            start_thread(move || copier.run())?;
        }
    }
    drop(sender);

    // Without `--once`, this only ends if nobody reads what it prints.
    let mut result = Ok(());
    for (name, event) in events {
        match event {
            Event::Failed { error, pause: None } if result.is_ok() => result = Err(error.at(&name)),
            event => {
                writeln!(out, "{name}: {event}")?;
                out.flush()?;
            }
        }
    }
    result
}
