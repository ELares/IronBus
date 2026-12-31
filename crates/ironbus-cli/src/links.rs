// SPDX-License-Identifier: MIT OR Apache-2.0
//! Links between brokers (#1075): each of them copies streams from one broker to another, and `ironbus link` runs them.
//!
//! A link is an ordinary client of both brokers. So everything that clients have works for it, too: logins, TLS, and clusters. Only
//! the link needs to reach the other two. Which streams it copies, and between which brokers, is in a file ([`file`]).

mod copy;
mod file;

use std::fmt;
use std::io::Write;
use std::sync::atomic::AtomicBool;
use std::sync::{mpsc, Arc};
use std::thread;

use ironbus_client::{Client, ClientConfig};

use crate::context::{client_config, Context};
use crate::login::{self, Names};
use crate::{take_value, CliError};
use copy::{Copier, Event};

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

    let is_over = Arc::new(AtomicBool::new(false));
    let (sender, events) = mpsc::channel();
    for link in links {
        let link = Arc::new(link);
        for route in &link.routes {
            let sender = sender.clone();
            let name = format!("{}, {route}", link.name);
            let copier = Copier {
                link: Arc::clone(&link),
                route: route.clone(),
                only_once,
                is_over: Arc::clone(&is_over),
                report: Box::new(move |event| {
                    // Nobody listens any more if the program ends.
                    let _ = sender.send((name.clone(), event));
                }),
            };
            let thread = thread::Builder::new().name("ib-link".to_owned());
            thread.spawn(move || copier.run())?;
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
