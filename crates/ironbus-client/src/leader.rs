// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a client finds the node of a cluster that leads.
//!
//! Only that one runs the broker. Each of the others tells a client that connects where the leader is. If there is none at the moment,
//! because the nodes are choosing a new one, the client asks again for a while.
//!
//! A [`Search`] does no IO, so both Rust clients use it.

use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::time::{Duration, Instant};

use crate::ClientError;

/// How long a client looks for the leader, if [`ClientConfig::connect_timeout`](crate::ClientConfig::connect_timeout) does not say
/// it.
const PATIENCE: Duration = Duration::from_secs(10);

/// How long it waits before it asks all nodes again. This doubles each time.
const FIRST_PAUSE: Duration = Duration::from_millis(100);

/// The longest pause. A node lets only some connections of the same machine in within a second, if it has a public address.
const LONGEST_PAUSE: Duration = Duration::from_millis(500);

/// How long a node can take, if there is something else to try after it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// To take the connection. A machine that is gone gives no answer at all, and the other nodes only find out after a while that it
    /// does not lead any more.
    pub connect: Duration,
    /// To answer the first request. This does not take long, but many clients come at the same time if there is a new leader.
    pub answer: Duration,
}

const LIMITS: Limits = Limits {
    connect: Duration::from_secs(2),
    answer: Duration::from_secs(if cfg!(test) { 1 } else { 10 }),
};

/// The addresses of several nodes of a cluster, for [`Client::connect`](crate::Client::connect). `nodes` is `host:port` for each of
/// them, with commas in between.
///
/// ```no_run
/// # fn main() -> Result<(), ironbus_client::ClientError> {
/// let nodes = ironbus_client::resolve("node-1:7777, node-2:7777, node-3:7777")?;
/// let client = ironbus_client::Client::connect(&nodes[..])?;
/// # Ok(())
/// # }
/// ```
///
/// # Errors
/// If a part is no `host:port`, or if none of the names is known. If only some of them are not, they are left out.
pub fn resolve(nodes: &str) -> io::Result<Vec<SocketAddr>> {
    let mut addresses = Vec::new();
    let mut problem = None;
    for node in nodes.split(',') {
        match node.trim().to_socket_addrs() {
            Ok(found) => addresses.extend(found),
            Err(error) if error.kind() == io::ErrorKind::InvalidInput => return Err(error),
            Err(error) => problem = Some(error),
        }
    }
    match problem {
        Some(error) if addresses.is_empty() => Err(error),
        _ => Ok(addresses),
    }
}

/// What a client does next.
#[derive(Debug)]
pub enum Step {
    /// Connect to this address.
    Try(SocketAddr, Option<Limits>),
    /// Connect to the leader at this `host:port`.
    Follow(String, Limits),
    /// Wait for so long.
    Wait(Duration),
    /// Return this error.
    GiveUp(ClientError),
}

/// Where a client has already looked for the leader.
#[derive(Debug)]
pub struct Search {
    addresses: Vec<SocketAddr>,
    /// How many of them it has tried in this round.
    tried: usize,
    /// Where the leader is, if the node that was asked last knows it.
    leader: Option<String>,
    /// If the last step was [`Step::Follow`], where that has led.
    followed: Option<String>,
    /// Whether the addresses are nodes of a cluster, as far as the client knows. Otherwise, there is no reason to ask again.
    is_cluster: bool,
    last_error: Option<ClientError>,
    pause: Duration,
    end: Instant,
}

impl Search {
    /// Begins with `addresses`. One node of a cluster is enough.
    #[must_use]
    pub fn new(addresses: Vec<SocketAddr>, patience: Option<Duration>) -> Search {
        Search {
            addresses,
            tried: 0,
            leader: None,
            followed: None,
            is_cluster: false,
            last_error: None,
            pause: FIRST_PAUSE,
            end: Instant::now() + patience.unwrap_or(PATIENCE),
        }
    }

    /// What to do next. If the client cannot connect there, [`Search::failed`] has to know it.
    pub fn next_step(&mut self) -> Step {
        self.followed = self.leader.take();
        if let Some(leader) = &self.followed {
            return Step::Follow(leader.clone(), LIMITS);
        }
        if let Some(address) = self.addresses.get(self.tried) {
            self.tried += 1;
            let is_last = self.tried == self.addresses.len() && !self.is_cluster;
            return Step::Try(*address, (!is_last).then_some(LIMITS));
        }
        if self.is_cluster && Instant::now() < self.end {
            self.tried = 0;
            let pause = self.pause;
            self.pause = LONGEST_PAUSE.min(pause * 2);
            return Step::Wait(pause);
        }
        let error = self.last_error.take();
        Step::GiveUp(error.unwrap_or_else(|| {
            let text = "there is no address to connect to";
            ClientError::Io(io::Error::new(io::ErrorKind::InvalidInput, text))
        }))
    }

    /// The client is not connected after the last step, because of `error`.
    ///
    /// # Errors
    /// The `error`, if it would be the same elsewhere.
    pub fn failed(&mut self, error: ClientError) -> Result<(), ClientError> {
        self.last_error = Some(match (error, &self.followed) {
            (ClientError::NotLeader { leader_hint }, followed) => {
                self.is_cluster = true;
                // Two nodes that do not know the latest could send the client back and forth, without a pause.
                if followed.is_none() {
                    self.leader.clone_from(&leader_hint);
                }
                ClientError::NotLeader { leader_hint }
            }
            (ClientError::Io(error), Some(leader)) => {
                let text =
                    format!("cannot connect to the leader of the cluster at {leader}: {error}");
                ClientError::Io(io::Error::new(error.kind(), text))
            }
            (error @ (ClientError::Io(_) | ClientError::Closed), _) => {
                // A node also closes its connections when it begins or stops to lead. All of them can do that at the same moment.
                self.is_cluster |= self.addresses.len() > 1 && was_connected(&error);
                error
            }
            (error, _) => return Err(error),
        });
        Ok(())
    }
}

/// Whether there was a connection, and the other side has ended it.
fn was_connected(error: &ClientError) -> bool {
    use io::ErrorKind::{BrokenPipe, ConnectionAborted, ConnectionReset, UnexpectedEof};
    let ends = [
        BrokenPipe,
        ConnectionAborted,
        ConnectionReset,
        UnexpectedEof,
    ];
    match error {
        ClientError::Io(error) => ends.contains(&error.kind()),
        error => matches!(error, ClientError::Closed),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addresses(count: u16) -> Vec<SocketAddr> {
        let ports = 1..=count;
        ports.map(|port| ([127, 0, 0, 1], port).into()).collect()
    }

    fn not_leader(hint: &str) -> ClientError {
        let leader_hint = Some(hint.to_owned()).filter(|hint| !hint.is_empty());
        ClientError::NotLeader { leader_hint }
    }

    fn refused() -> ClientError {
        ClientError::Io(io::ErrorKind::ConnectionRefused.into())
    }

    /// Runs a search in which nobody leads. `answer` gives the error for each place. Returns up to `most` steps, and the error at the
    /// end if there is one.
    fn run(
        mut search: Search,
        most: usize,
        mut answer: impl FnMut(&str) -> ClientError,
    ) -> (String, Option<ClientError>) {
        let mut steps = Vec::new();
        while steps.len() < most {
            let place = match search.next_step() {
                Step::Try(address, None) => format!("{}!", address.port()),
                Step::Try(address, Some(LIMITS)) => address.port().to_string(),
                Step::Follow(leader, LIMITS) => leader,
                Step::Wait(time) => {
                    steps.push(format!("({})", time.as_millis()));
                    continue;
                }
                Step::GiveUp(error) => return (steps.join(" "), Some(error)),
                other => panic!("{other:?}"),
            };
            let end = search.failed(answer(place.trim_end_matches('!')));
            steps.push(place);
            if let Err(error) = end {
                return (steps.join(" "), Some(error));
            }
        }
        (steps.join(" "), None)
    }

    #[test]
    fn nodes_are_separated_by_commas() {
        let found = resolve("127.0.0.1:1, [::1]:2,127.0.0.1:3").unwrap();
        assert_eq!(
            found.iter().map(SocketAddr::port).collect::<Vec<_>>(),
            [1, 2, 3]
        );
        for wrong in ["", "127.0.0.1", "127.0.0.1:1,", "127.0.0.1:1,127.0.0.1:x"] {
            let error = resolve(wrong).unwrap_err();
            assert_eq!(
                error.kind(),
                io::ErrorKind::InvalidInput,
                "{wrong}: {error}"
            );
        }
    }

    #[test]
    fn a_client_asks_all_nodes_again_and_again() {
        let patience = Some(Duration::from_secs(60));
        // What node 2 knows, each time that it is asked.
        let mut hints = ["gone", "", "", "old"].into_iter();
        let (steps, _) = run(
            Search::new(addresses(2), patience),
            20,
            |place| match place {
                "2" => not_leader(hints.next().unwrap_or_default()),
                // This one knows of another leader, but that can be just as old.
                "old" => not_leader("older"),
                _ => refused(),
            },
        );
        assert_eq!(
            steps,
            "1 2! gone (100) 1 2 (200) 1 2 (400) 1 2 old (500) 1 2 (500) 1 2 (500)"
        );
    }

    /// They do that when they begin or stop to lead.
    #[test]
    fn a_client_asks_again_if_the_nodes_end_its_connections() {
        let patience = Some(Duration::from_secs(60));
        let kinds = [
            None,
            Some(io::ErrorKind::BrokenPipe),
            Some(io::ErrorKind::ConnectionAborted),
            Some(io::ErrorKind::ConnectionReset),
            Some(io::ErrorKind::UnexpectedEof),
        ];
        for kind in kinds {
            let end = || kind.map_or(ClientError::Closed, |kind| ClientError::Io(kind.into()));
            let answer = |place: &str| if place == "1" { end() } else { refused() };
            let (steps, _) = run(Search::new(addresses(2), patience), 7, answer);
            assert_eq!(steps, "1 2 (100) 1 2 (200) 1");
            // Nobody says that this one is a node of a cluster.
            let (steps, error) = run(Search::new(addresses(1), patience), 7, answer);
            assert_eq!(steps, "1!");
            assert_eq!(error.unwrap().to_string(), end().to_string());
        }
    }

    #[test]
    fn a_client_gives_up_with_the_last_error() {
        // There is no cluster, so there is no reason to try again.
        let (steps, error) = run(Search::new(addresses(2), None), 9, |_| refused());
        assert_eq!(steps, "1 2!");
        assert!(matches!(error, Some(ClientError::Io(_))), "{error:?}");
        let (steps, error) = run(Search::new(Vec::new(), None), 9, |_| refused());
        assert_eq!(steps, "");
        assert!(matches!(error, Some(ClientError::Io(_))), "{error:?}");

        // There is one, but the time is over.
        let search = |count| Search::new(addresses(count), Some(Duration::ZERO));
        let (steps, error) = run(search(2), 9, |_| not_leader(""));
        assert_eq!(steps, "1 2");
        let error = error.unwrap();
        assert!(
            matches!(error, ClientError::NotLeader { leader_hint: None }),
            "{error:?}"
        );
        let (steps, error) = run(search(1), 9, |place| match place {
            "1" => not_leader("leader:7"),
            _ => refused(),
        });
        assert_eq!(steps, "1! leader:7");
        let text = error.unwrap().to_string();
        assert!(
            text.contains("the leader of the cluster at leader:7"),
            "{text}"
        );

        // The others would refuse the same login.
        let (steps, error) = run(Search::new(addresses(2), None), 9, |_| {
            ClientError::Server(crate::ServerError::uncoded("no".to_owned()))
        });
        assert_eq!(steps, "1");
        assert!(matches!(error, Some(ClientError::Server(_))), "{error:?}");
    }
}
