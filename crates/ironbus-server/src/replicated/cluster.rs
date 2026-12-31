// SPDX-License-Identifier: MIT OR Apache-2.0
//! A running node of a cluster, with its threads and its connections.
//!
//! One thread has the [`Node`], and gives it what comes from the others and from the broker. For each other node, a thread makes the
//! connection to it, and sends what there is for it. One more thread takes the connections of the others, and starts one for each that
//! reads from it. And one saves the files of the node from time to time. If a node needs all files of another one, both have a thread
//! for that, see [`copies`]. The last one looks for damage in the files of the node, see [`repair`].
//!
//! If a cluster is started for the first time, its nodes have to find each other before that, see [`super::identity`]. For this, each
//! of them asks the others again and again. So does a new node in a cluster that is there already, until the others have agreed that it
//! is a member. They do not ask for it.

use std::collections::BTreeMap;
use std::io;
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, sync_channel, Receiver, RecvTimeoutError, Sender, SyncSender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use ironbus_core::clock::Clock;
use ironbus_storage::check::Part;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::replicated::ReplicatedFs;
use raft::eraftpb::{Message, MessageType};

use super::identity::{
    list, Card, DataId, Fit, Identity, IdentityError, Member, Members, Wish, MOST_NODES,
};
use super::key::PeerKey;
use super::link::{Greeting, Link, LinkError, Request, PING_TIME};
use super::node::{Answer, Checked, Figures, Node, NodeError, Removal, Role, Save, Saved, TICK};
use super::raft_log::EntryId;
use crate::places::Place;
use crate::queue_room::QueueRoom;
use crate::server::{wait_for_connection, RemoveNode, ACCEPT_POLL};

mod copies;
mod repair;

pub use repair::Checks;

/// How long to wait before the next try to reach a node.
const RETRY_TIME: Duration = Duration::from_millis(500);

/// How long a connection can take. If nobody answers, there is no other sign.
const CONNECT_TIME: Duration = Duration::from_secs(2);

/// All nodes have to be there when the cluster is started for the first time: this is how long ago they may have asked.
const NEW_TIME: Duration = Duration::from_secs(5);

/// How often the log says what this node is waiting for.
const REMIND_TIME: Duration = Duration::from_secs(10);

/// How long whoever removes a member waits for the others.
const REMOVE_TIME: Duration = Duration::from_secs(10);

/// How long the end of a node can take. After that, nobody waits for its threads any more: they may wait for a disk that hangs.
const STOP_TIME: Duration = Duration::from_secs(5);

/// How long the disk of a node that leads can take for one thing, before the clients should go to another one. The other nodes choose a
/// new leader after 2 to 4 seconds.
const DISK_TIME: Duration = Duration::from_secs(4);

/// How long after a check of all its files a node begins the next one.
const CHECK_TIME: Duration = Duration::from_secs(24 * 60 * 60);

/// How many messages can wait for a connection. If there are more, the other node is too slow, and gets them again later.
const MOST_WAITING: usize = 256;

/// How many bytes are sent at once, if there are more messages.
const SEND_BYTES: usize = 64 << 10;

/// How many bytes of messages can wait for this node.
const RECEIVED_BYTES: u64 = 16 << 20;

/// How long to wait before the next look whether there is room again for a message.
const FULL_TIME: Duration = Duration::from_millis(5);

/// After how many inputs a node does what follows from them.
const MOST_AT_ONCE: usize = 1024;

/// What a node has to know about its cluster.
#[derive(Clone)]
pub struct Settings {
    /// The number of this node.
    pub node: u64,
    /// The addresses of all nodes, this one included, as `host:port`. This only says where they are. Those that are not members of the
    /// cluster can ask for a place in it.
    pub nodes: BTreeMap<u64, String>,
    /// The cluster secret, which all nodes must have, or none of them.
    pub secret: Option<Arc<PeerKey>>,
    /// The port where this node takes clients. The other nodes tell it to clients that come to them.
    pub client_port: u16,
    /// Where clients reach a node, as `host:port`. Without that, it is the host in `nodes`, and the port that the node itself says.
    pub client_addresses: BTreeMap<u64, String>,
    /// Whether this node is new in a cluster that is there already. It is one more, or takes the place of the one that had its number
    /// before. This only counts if its data directory is new.
    pub joins: bool,
    /// The unit of time, [`TICK`] except in tests.
    pub tick: Duration,
    /// How long the disk can take for one thing if this node leads. This is 4 seconds except in tests.
    pub disk_time: Duration,
    /// How long after a check of all files the next one begins. This is a day except in tests.
    pub check_time: Duration,
}

impl Settings {
    /// The settings of `node`, which takes clients at `client_port`, in a cluster without a secret.
    #[must_use]
    pub fn new(node: u64, nodes: BTreeMap<u64, String>, client_port: u16) -> Settings {
        Settings {
            node,
            nodes,
            secret: None,
            client_port,
            client_addresses: BTreeMap::new(),
            joins: false,
            tick: TICK,
            disk_time: DISK_TIME,
            check_time: CHECK_TIME,
        }
    }
}

/// What has happened to a node.
pub enum Event<F: Filesystem> {
    /// It does something else now.
    Role(Role<F>),
    /// Its files were damaged, or not there, and are good now.
    GoodFiles,
    /// It cannot go on, and does not take part in the cluster any more. The text says why.
    Failed(String),
}

/// What the last [`Event::Role`] has said.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Told {
    /// This node leads in this term, and its files must be whole, or not.
    Leads(u64, bool),
    /// Another one leads, or nobody.
    Follows(Option<u64>),
}

/// What the thread with the [`Node`] gets from the others.
enum Input {
    /// This node belongs to a cluster now.
    Joined,
    /// The list of another node.
    Members(Members),
    /// A new node with these files wants to be the member with this number.
    WantsPlace(u64, DataId),
    /// Somebody wants to take this member out of the cluster, and waits for the result of [`Node::remove`].
    Remove(u64, Sender<Result<Removal, String>>),
    /// A message from a node with these files, and the room that it has taken.
    Message(Message, DataId, u64),
    /// An entry of the broker that was started in this term.
    Entry(u64, Vec<u8>),
    /// There is no connection to this node any more. What was sent last may be lost.
    Unreachable(u64),
    /// What a [`Save`] has returned.
    Saved(io::Result<Saved>),
    /// Another node with these files offers all of them.
    Offer(Message, DataId, Sender<Answer>),
    /// See [`Node::end_copy`]. Somebody waits until the node knows that.
    EndCopy(Option<EntryId>, Sender<()>),
    /// Somebody has read files of this node, and wants to know [`Node::version`] and [`Node::last_change`].
    FilesWereRead(Sender<(u64, EntryId)>),
    /// Another node has good bytes for a damaged file.
    Repair(Repair),
    /// See [`Node::files_were_checked`].
    WereChecked(u64, Checked),
    /// This node has all files of this one now, or not.
    CopyWasSent(u64, bool),
    /// The broker that was started here in this term is ready.
    HasStarted(u64),
    /// It cannot start, because the files are damaged.
    IsDamaged(u64),
    StopLeading,
    HandOver,
    Failed(String),
    Stop,
}

/// What [`Node::repair`] needs, and where its result goes.
struct Repair {
    version: u64,
    path: String,
    part: Part,
    good: Vec<u8>,
    answer: Sender<io::Result<bool>>,
}

impl Repair {
    fn run<F: Filesystem + Clone, C: Clock + Clone>(self, node: &mut Node<F, C>) {
        let result = node.repair(self.version, &self.path, &self.part, &self.good);
        let _ = self.answer.send(result);
    }
}

/// Where the messages for another node go.
#[derive(Default)]
struct Line {
    /// There is one while there is a connection.
    queue: Mutex<Option<SyncSender<Message>>>,
    /// Why there is no connection.
    problem: Mutex<Option<String>>,
    /// What the node has said about itself when it was connected the last time.
    greeting: Mutex<Option<Greeting>>,
    /// Whether it gets all files of this one at the moment.
    gets_files: AtomicBool,
    /// Why it did not get them the last time.
    copy_problem: Mutex<Option<String>>,
    /// How many copies in a row have ended too early.
    failed_copies: AtomicU32,
    /// Why a new node with this number cannot be a member yet.
    place_problem: Mutex<Option<String>>,
}

struct Shared<F: Filesystem> {
    settings: Settings,
    /// The data directory.
    dir: F,
    identity: Mutex<Identity<F>>,
    /// The members of the cluster, as in `identity`. There are none before this node belongs to one. Whoever looks at them does not have to
    /// wait for the disk.
    members: Mutex<Members>,
    /// The nodes that are new, too, and when they have said so.
    newcomers: Mutex<BTreeMap<u64, (Card, Instant)>>,
    /// Whether this node is new, and has asked the others for the place of a member.
    asks: AtomicBool,
    /// The ways to the other nodes in the settings.
    lines: BTreeMap<u64, Line>,
    inputs: Sender<Input>,
    /// For the messages in `inputs`.
    room: Arc<QueueRoom>,
    /// How many nodes are connected to this one, or are trying to be. See [`Place`].
    callers: Arc<AtomicUsize>,
    is_stopped: Arc<AtomicBool>,
    /// The number of the node that leads, or 0.
    leader: AtomicU64,
    /// Whether this node belongs to a cluster already.
    has_cluster: AtomicBool,
    /// Since when the thread of the node does what it does now. `None` before it takes part in the cluster.
    busy_since: Mutex<Option<Instant>>,
    /// What the node has said about itself at its last tick.
    figures: Mutex<Figures>,
    /// See [`Node::version`].
    version: AtomicU64,
    /// How many threads change the files of this node, or want to, apart from its own one. See [`Place`].
    takes_files: Arc<AtomicUsize>,
    /// Why this node did not get all files of another one the last time.
    copy_problem: Mutex<Option<String>>,
    checks: Mutex<Checks>,
}

/// How far a node has come since its start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// The cluster is new, and begins when all of its nodes are there.
    Waits,
    /// The node is new, and the others have to agree that it is a member.
    Asks,
    /// The node reads what is on its disk.
    Reads,
    /// The node takes part in the cluster.
    TakesPart,
}

/// What a node knows about its cluster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    /// The number of this node.
    pub node: u64,
    /// The node that leads, as far as this one knows.
    pub leader: Option<u64>,
    /// How far this node has come.
    pub phase: Phase,
    /// The other nodes, and whether this one has a connection to them.
    pub others: BTreeMap<u64, bool>,
    /// For how long this node has been doing what it does now. This is long if its disk hangs.
    pub busy: Duration,
    /// Whether that is longer than the node may take if it leads.
    pub is_stuck: bool,
    /// Numbers about this node, not older than a tick unless it is busy.
    pub figures: Figures,
    /// What the checks of its files have found.
    pub checks: Checks,
}

/// A running node of a cluster, see the [module](self). It stops when this is dropped.
pub struct Cluster<F: Filesystem> {
    shared: Arc<Shared<F>>,
    events: Mutex<Receiver<Event<F>>>,
    /// If this node leads, the files of the broker.
    files: Mutex<Option<ReplicatedFs<F>>>,
    threads: Vec<JoinHandle<()>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<F: Filesystem + Clone + 'static> Cluster<F> {
    /// Starts the node with the data directory `dir`. The others reach it through `listener`.
    ///
    /// # Errors
    /// [`io::ErrorKind::InvalidInput`] if the settings or the directory do not fit. Others if the disk fails, or if the system does
    /// not allow more threads.
    pub fn start<C: Clock + Clone + Send + 'static>(
        dir: &F,
        clock: C,
        settings: Settings,
        listener: TcpListener,
    ) -> io::Result<Cluster<F>> {
        let nodes: Vec<u64> = settings.nodes.keys().copied().collect();
        if !nodes.contains(&settings.node) || nodes.contains(&0) || nodes.len() > MOST_NODES {
            let text = format!(
                "a cluster has up to {MOST_NODES} nodes with numbers from 1 on, and this node is one of them"
            );
            return Err(io::Error::new(io::ErrorKind::InvalidInput, text));
        }
        let identity = Identity::open(dir, settings.node, nodes.clone(), settings.joins);
        let identity = identity.map_err(|error| match error {
            IdentityError::DoesNotFit(text) => io::Error::new(io::ErrorKind::InvalidInput, text),
            error => io::Error::other(error.to_string()),
        })?;
        listener.set_nonblocking(true)?;
        let (inputs, all_inputs) = channel();
        let others = nodes.iter().filter(|node| **node != settings.node);
        let shared = Arc::new(Shared {
            lines: others.map(|node| (*node, Line::default())).collect(),
            settings,
            dir: dir.clone(),
            identity: Mutex::new(identity),
            members: Mutex::default(),
            newcomers: Mutex::default(),
            asks: AtomicBool::default(),
            inputs,
            room: QueueRoom::new(RECEIVED_BYTES),
            callers: Arc::default(),
            is_stopped: Arc::default(),
            leader: AtomicU64::new(0),
            has_cluster: AtomicBool::default(),
            busy_since: Mutex::default(),
            figures: Mutex::default(),
            version: AtomicU64::new(0),
            takes_files: Arc::default(),
            copy_problem: Mutex::default(),
            checks: Mutex::default(),
        });
        let (events, all_events) = channel();
        // Its `drop` ends the threads that are there if one of them cannot be started.
        let mut this = Cluster {
            shared: Arc::clone(&shared),
            events: Mutex::new(all_events),
            files: Mutex::default(),
            threads: Vec::new(),
        };
        let card = shared.card();
        if !card.is_new() {
            shared.note_members(&card.members);
            if shared.settings.joins {
                tracing::info!("this node belongs to the cluster already, and does not need --cluster-join any more");
            }
            let _ = shared.inputs.send(Input::Joined);
        } else if nodes.len() == 1 {
            shared.found_cluster();
        }
        let start = |name: &str, run: Box<dyn FnOnce() + Send>| {
            std::thread::Builder::new()
                .name(format!("ib-cluster-{name}"))
                .spawn(run)
        };
        let (saves, all_saves) = channel::<Save<F>>();
        let at = Arc::clone(&shared);
        // Nobody waits for the end of it. The next start makes the changes again that are not saved.
        start(
            "save",
            Box::new(move || {
                for save in all_saves {
                    let _ = at.inputs.send(Input::Saved(save.run()));
                }
            }),
        )?;
        let (at, its_clock) = (Arc::clone(&shared), clock.clone());
        // Nobody waits for this one either. It only reads, and may be waiting for the network.
        start("check", Box::new(move || at.keep_files_good(&its_clock)))?;
        let at = Arc::clone(&shared);
        this.threads.push(start(
            "node",
            Box::new(move || {
                if let Err(reason) = at.run_node(clock, &all_inputs, &events, &saves) {
                    tracing::error!(reason, "this node cannot go on in the cluster");
                    at.stop();
                    let _ = events.send(Event::Failed(reason));
                }
            }),
        )?);
        let at = Arc::clone(&shared);
        let listen = Box::new(move || at.take_callers(&listener));
        this.threads.push(start("listen", listen)?);
        for node in shared.lines.keys().copied() {
            let at = Arc::clone(&shared);
            // Nobody waits for the end of it. It may be waiting for the network.
            start(
                &format!("to-{node}"),
                Box::new(move || at.call_again_and_again(node)),
            )?;
        }
        Ok(this)
    }

    /// Waits for the next event, but not longer than `wait`. As long as this node leads, somebody has to ask for them all the time: this
    /// also finds out whether its disk hangs.
    #[must_use]
    pub fn next_event(&self, wait: Duration) -> Option<Event<F>> {
        let event = match lock(&self.events).recv_timeout(wait) {
            Ok(event) => event,
            Err(RecvTimeoutError::Timeout) => return self.leave_hanging_disk(),
            Err(RecvTimeoutError::Disconnected) => Event::Failed("this node has ended".to_owned()),
        };
        *lock(&self.files) = match &event {
            Event::Role(Role::Leads(_, files)) => Some(files.clone()),
            Event::Role(Role::Follows(_)) | Event::GoodFiles | Event::Failed(_) => None,
        };
        Some(event)
    }

    /// If this node leads and its disk hangs, the other nodes choose a new leader, but the broker here would keep its clients waiting.
    /// The thread of the node cannot end it, because it waits for the disk, too.
    fn leave_hanging_disk(&self) -> Option<Event<F>> {
        // If there is nobody else, it can only wait.
        if !self.is_stuck() || !self.shared.can_another_lead() {
            return None;
        }
        let files = lock(&self.files).take()?;
        tracing::error!("the disk does not answer, so another node of the cluster has to lead");
        self.shared.leader.store(0, Ordering::SeqCst);
        self.stop_leading();
        // This can take as long as the disk.
        let thread = std::thread::Builder::new().name("ib-cluster-close".to_owned());
        let _ = thread.spawn(move || files.close());
        Some(Event::Role(Role::Follows(None)))
    }

    /// Whether the disk of this node takes longer for something than it may.
    #[must_use]
    pub fn is_stuck(&self) -> bool {
        self.busy() > self.shared.settings.disk_time
    }

    fn busy(&self) -> Duration {
        let since = *lock(&self.shared.busy_since);
        since.map_or(Duration::ZERO, |since| since.elapsed())
    }

    fn phase(&self) -> Phase {
        if lock(&self.shared.busy_since).is_some() {
            return Phase::TakesPart;
        }
        if self.shared.has_cluster.load(Ordering::SeqCst) {
            return Phase::Reads;
        }
        if self.shared.asks.load(Ordering::SeqCst) {
            return Phase::Asks;
        }
        Phase::Waits
    }

    /// What this node knows about its cluster. This does not wait for its disk.
    #[must_use]
    pub fn status(&self) -> Status {
        let others = self.shared.others().into_iter();
        let is_there = |line: Option<&Line>| line.is_some_and(|line| lock(&line.queue).is_some());
        Status {
            node: self.shared.settings.node,
            leader: self.leader(),
            phase: self.phase(),
            others: others.map(|(node, line)| (node, is_there(line))).collect(),
            busy: self.busy(),
            is_stuck: self.is_stuck(),
            figures: lock(&self.shared.figures).clone(),
            checks: lock(&self.shared.checks).clone(),
        }
    }

    /// See [`Node::broker_has_started`].
    pub fn broker_has_started(&self, term: u64) {
        let _ = self.shared.inputs.send(Input::HasStarted(term));
    }

    /// See [`Node::files_are_damaged`].
    pub fn files_are_damaged(&self, term: u64) {
        let _ = self.shared.inputs.send(Input::IsDamaged(term));
    }

    /// If this node leads, another one should do it, see [`Node::stop_leading`].
    pub fn stop_leading(&self) {
        let _ = self.shared.inputs.send(Input::StopLeading);
    }

    /// If this node leads, another one does it within moments, see [`Node::hand_over`]. This waits for the end of the lead, but not
    /// longer than `wait`. Before the broker has ended, it would only disturb it.
    pub fn hand_over(&self, wait: Duration) {
        if !self.shared.can_another_lead() {
            return;
        }
        let _ = self.shared.inputs.send(Input::HandOver);
        let end = Instant::now() + wait;
        while self.leader() == Some(self.shared.settings.node) && Instant::now() < end {
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// The number of the node that leads, as far as this one knows. It does not have to be ready for clients yet.
    #[must_use]
    pub fn leader(&self) -> Option<u64> {
        Some(self.shared.leader.load(Ordering::SeqCst)).filter(|leader| *leader != 0)
    }

    /// Where clients reach another node that leads, as `host:port`, if that is known.
    #[must_use]
    pub fn leader_address(&self) -> Option<String> {
        let leader = self.leader()?;
        let settings = &self.shared.settings;
        // This node only gives clients an address while its broker does not run.
        let line = self.shared.lines.get(&leader)?;
        settings.client_addresses.get(&leader).cloned().or_else(|| {
            let (host, _) = settings.nodes.get(&leader)?.rsplit_once(':')?;
            let port = lock(&line.greeting).as_ref()?.client_port;
            Some(format!("{host}:{port}"))
        })
    }

    /// Takes a node out of the cluster for good, see [`Node::remove`]. This has to be the node that runs the broker. It waits for the others,
    /// but not much longer than [`REMOVE_TIME`].
    #[must_use]
    pub fn remover(&self) -> RemoveNode {
        let shared = Arc::clone(&self.shared);
        RemoveNode(Arc::new(move |node| shared.remove(node)))
    }

    /// The nodes to which this one has no connection, and why.
    #[must_use]
    pub fn problems(&self) -> BTreeMap<u64, String> {
        let problem = |line: Option<&Line>| match line {
            Some(line) => lock(&line.problem).clone(),
            None => Some("the settings of this node do not say where it is".to_owned()),
        };
        let others = self.shared.others().into_iter();
        others
            .filter_map(|(node, line)| Some((node, problem(line)?)))
            .collect()
    }
}

impl<F: Filesystem> Drop for Cluster<F> {
    fn drop(&mut self) {
        self.shared.stop();
        let end = Instant::now() + STOP_TIME;
        let wait_for = |is_over: &dyn Fn() -> bool| {
            while !is_over() && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(1));
            }
            is_over()
        };
        for thread in self.threads.drain(..) {
            if wait_for(&|| thread.is_finished()) {
                let _ = thread.join();
            }
        }
        // After this, somebody else can have the directory.
        wait_for(&|| self.shared.takes_files.load(Ordering::SeqCst) == 0);
    }
}

impl<F: Filesystem> Shared<F> {
    fn stop(&self) {
        self.is_stopped.store(true, Ordering::SeqCst);
        let _ = self.inputs.send(Input::Stop);
        self.room.close();
        for line in self.lines.values() {
            *lock(&line.queue) = None;
        }
    }

    fn is_stopped(&self) -> bool {
        self.is_stopped.load(Ordering::SeqCst)
    }

    fn card(&self) -> Card {
        lock(&self.identity).card().clone()
    }

    fn greeting(&self) -> Greeting {
        Greeting {
            card: self.card(),
            client_port: self.settings.client_port,
        }
    }

    /// This node belongs to the cluster with these members from now on.
    fn join(&self, members: &Members) {
        let mut identity = lock(&self.identity);
        if !identity.card().is_new() || self.is_stopped() {
            return;
        }
        let _ = self.inputs.send(match identity.join(members.clone()) {
            Ok(()) => {
                let nodes: Vec<u64> = members.nodes.keys().copied().collect();
                let nodes = list(&nodes);
                tracing::info!(nodes, "this node belongs to a cluster now");
                self.note_members(members);
                Input::Joined
            }
            Err(error) => Input::Failed(error.to_string()),
        });
    }

    /// Takes the list of the members from the node, which may have a newer one.
    fn learn(&self, members: &Members) -> Result<(), String> {
        let learned = lock(&self.identity).learn(members);
        if learned.map_err(|error| error.to_string())? {
            self.note_members(members);
        }
        Ok(())
    }

    /// From now on, the cluster has these members.
    fn note_members(&self, members: &Members) {
        let before = std::mem::replace(&mut *lock(&self.members), members.clone());
        let gone = before.nodes.into_keys();
        for node in gone.filter(|node| !members.nodes.contains_key(node)) {
            if node == self.settings.node {
                // The others may not know that yet, so they can still need it.
                tracing::warn!(
                    "this node was removed from the cluster. The command that has asked for that says when the others do not need it any more"
                );
            } else {
                tracing::info!(node, "a node was removed from the cluster");
            }
        }
        let others = self.others().into_iter();
        let unknown = others.filter_map(|(node, line)| line.is_none().then_some(node));
        let unknown: Vec<u64> = unknown.collect();
        if !unknown.is_empty() {
            let nodes = list(&unknown);
            tracing::warn!(
                nodes,
                "this node cannot reach all others, because its settings do not say where these are"
            );
        }
    }

    /// The other members, each with the way to it. There is none if the settings do not say where the member is. Before there is a
    /// cluster, these are the nodes in the settings.
    fn others(&self) -> Vec<(u64, Option<&Line>)> {
        let members = lock(&self.members);
        let mut nodes: Vec<u64> = members.nodes.keys().copied().collect();
        if nodes.is_empty() {
            nodes = self.lines.keys().copied().collect();
        }
        nodes.retain(|node| *node != self.settings.node);
        let others = nodes.into_iter();
        others.map(|node| (node, self.lines.get(&node))).collect()
    }

    /// Whether there is another node that counts, so that it could lead.
    fn can_another_lead(&self) -> bool {
        let members = lock(&self.members);
        let mut nodes = members.nodes.iter();
        nodes.any(|(node, member)| member.counts && *node != self.settings.node)
    }

    /// The list of another node of the cluster may be newer than the one of this node.
    fn learn_from(&self, other: &Card) {
        if other.members.since > lock(&self.identity).card().members.since {
            let members = Input::Members(other.members.clone());
            let _ = self.inputs.send(members);
        }
    }

    /// Whether this node or the `other` one is not a member any more. If that one has a newer list than this node, it must know better.
    /// When they connect again, both hear why that is not possible.
    fn is_gone(&self, other: &Card) -> bool {
        let identity = lock(&self.identity);
        let own = identity.card();
        let is_gone = |card: &Card| !own.members.has(card.node, card.data);
        is_gone(own) || (own.members.since > other.members.since && is_gone(other))
    }

    /// See [`Cluster::remover`].
    fn remove(&self, node: u64) -> Result<(), String> {
        let members = lock(&self.members).clone();
        // If it is only in the settings, it may be removed already, and somebody waits for the others to know that.
        if !members.nodes.contains_key(&node) && !self.lines.contains_key(&node) {
            let numbers = members.numbers();
            return Err(format!(
                "the cluster has the nodes {numbers}, and not {node}"
            ));
        }
        let start = Instant::now();
        loop {
            let (answer, result) = channel();
            let _ = self.inputs.send(Input::Remove(node, answer));
            // Its disk may hang.
            let result = result.recv_timeout(REMOVE_TIME);
            match result.map_err(|_| "this node does not answer".to_owned())?? {
                Removal::Done => return Ok(()),
                Removal::Waits(reason) if start.elapsed() > REMOVE_TIME => return Err(reason),
                Removal::Waits(_) => std::thread::sleep(ACCEPT_POLL),
            }
        }
    }

    /// Either this node or the other one is new, and wants to be a member of the cluster of the other one, see [`Fit::WantsPlace`].
    fn note_wish(&self, other: &Card) {
        if other.is_new() {
            let _ = (self.inputs).send(Input::WantsPlace(other.node, other.data));
        } else {
            self.asks.store(true, Ordering::SeqCst);
        }
    }
}

/// How a new cluster begins.
impl<F: Filesystem> Shared<F> {
    fn note_newcomer(&self, card: Card) {
        if self.lines.contains_key(&card.node) {
            lock(&self.newcomers).insert(card.node, (card, Instant::now()));
            self.found_cluster();
        }
    }

    /// Makes the list of the members, if all of them are there, and if this node has to do it. Only one of them may: the one that has the
    /// files with which the cluster begins, or else the first one.
    fn found_cluster(&self) {
        if !self.missing().is_empty() {
            return;
        }
        let own = self.card();
        let mut all = vec![own.clone()];
        all.extend(lock(&self.newcomers).values().map(|(card, _)| card.clone()));
        let shares = all.iter().find(|card| card.wish == Wish::Share);
        let shares = shares.map(|card| card.node);
        if shares.or(all.iter().map(|card| card.node).min()) != Some(own.node) {
            return;
        }
        let nodes = all.iter().map(|card| {
            let (node, data) = (card.node, card.data);
            // Those that do not have the files yet do not count.
            let counts = shares.is_none() || shares == Some(node);
            (node, Member { data, counts })
        });
        self.join(&Members {
            cluster: own.data,
            since: 0,
            nodes: nodes.collect(),
        });
    }

    /// Which nodes were not there in the last moments.
    fn missing(&self) -> Vec<u64> {
        let newcomers = lock(&self.newcomers);
        let is_there = |node: &u64| {
            let new = newcomers.get(node);
            new.is_some_and(|(_, last)| last.elapsed() < NEW_TIME)
        };
        let others = self.lines.keys().copied();
        others.filter(|node| !is_there(node)).collect()
    }

    /// Waits until this node belongs to a cluster. Returns `false` if it has to stop before that.
    fn wait_for_cluster(&self, inputs: &Receiver<Input>) -> Result<bool, String> {
        loop {
            match inputs.recv_timeout(REMIND_TIME) {
                Ok(Input::Joined) => return Ok(true),
                Ok(Input::Failed(reason)) => return Err(reason),
                Ok(Input::Stop) | Err(RecvTimeoutError::Disconnected) => return Ok(false),
                // The other nodes know it already.
                Ok(Input::Message(.., room)) => self.room.give_back(room),
                Ok(_) => {}
                Err(RecvTimeoutError::Timeout) if self.asks.load(Ordering::SeqCst) => {
                    tracing::info!("waiting for the cluster to take this node in");
                }
                Err(RecvTimeoutError::Timeout) => {
                    let missing = list(&self.missing());
                    tracing::info!(missing, "waiting for the other nodes to start the cluster");
                }
            }
        }
    }
}

/// The thread with the node.
impl<F: Filesystem + Clone + 'static> Shared<F> {
    /// Returns when the node has to stop, or an error if it cannot go on.
    fn run_node<C: Clock + Clone>(
        self: &Arc<Self>,
        clock: C,
        inputs: &Receiver<Input>,
        events: &Sender<Event<F>>,
        saves: &Sender<Save<F>>,
    ) -> Result<(), String> {
        if !self.wait_for_cluster(inputs)? {
            return Ok(());
        }
        self.has_cluster.store(true, Ordering::SeqCst);
        let entries = self.inputs.clone();
        let propose = move |term, entry| drop(entries.send(Input::Entry(term, entry)));
        let members = self.card().members;
        let text = |error: NodeError| error.to_string();
        let node = Node::open(self.settings.node, &self.dir, clock, &members, propose);
        let mut node = node.map_err(text)?;
        let mut next_tick = Instant::now() + self.settings.tick;
        let (mut has_more, mut told) = (true, None);
        loop {
            *lock(&self.busy_since) = Some(Instant::now());
            let wait = if has_more {
                Duration::ZERO
            } else {
                next_tick.saturating_duration_since(Instant::now())
            };
            let mut are_good = false;
            let first = inputs.recv_timeout(wait).ok();
            let others = inputs.try_iter();
            for input in first.into_iter().chain(others).take(MOST_AT_ONCE) {
                match input {
                    Input::Message(message, data, room) => {
                        node.receive(message, data);
                        self.room.give_back(room);
                    }
                    Input::Members(members) => node.take_members(members).map_err(text)?,
                    Input::WantsPlace(id, data) => self.take_in(&mut node, id, data),
                    Input::Remove(id, answer) => drop(answer.send(node.remove(id))),
                    Input::Entry(term, entry) => node.propose(term, entry),
                    Input::Unreachable(other) => node.is_unreachable(other),
                    Input::Saved(done) => {
                        let done = done.map_err(NodeError::Files).map_err(text)?;
                        node.is_saved(done).map_err(text)?;
                    }
                    Input::Offer(offer, data, answer) => {
                        let does_it = node.take_offer(offer, data).map_err(text)?;
                        // Whoever reads the files has to know it before the first one is removed.
                        self.version.store(node.version(), Ordering::SeqCst);
                        let _ = answer.send(does_it);
                    }
                    Input::EndCopy(last_change, answer) => {
                        node.end_copy(last_change).map_err(text)?;
                        self.version.store(node.version(), Ordering::SeqCst);
                        are_good |= last_change.is_some();
                        let _ = answer.send(());
                    }
                    Input::FilesWereRead(answer) => {
                        let _ = answer.send((node.version(), node.last_change()));
                    }
                    Input::Repair(repair) => repair.run(&mut node),
                    Input::WereChecked(version, result) => {
                        are_good |= node.files_were_checked(version, result);
                    }
                    Input::CopyWasSent(to, is_complete) => node.copy_was_sent(to, is_complete),
                    Input::HasStarted(term) => node.broker_has_started(term),
                    Input::IsDamaged(term) => node.files_are_damaged(term),
                    Input::StopLeading => node.stop_leading(),
                    Input::HandOver => node.hand_over(),
                    Input::Joined => {}
                    Input::Failed(reason) => return Err(reason),
                    Input::Stop => return node.save_at_the_end().map_err(text),
                }
            }
            if are_good {
                let _ = events.send(Event::GoodFiles);
            }
            // If this node had no time for a while, it does not make up for the ticks: what has come from the others in the meantime
            // is there now, and the leader is not gone.
            if Instant::now() >= next_tick {
                node.tick().map_err(text)?;
                next_tick = Instant::now() + self.settings.tick;
                *lock(&self.figures) = node.figures();
            }
            let mut lost = Vec::new();
            let mut send = |message: Message| lost.extend(self.send(message));
            has_more = node.work(&mut send).map_err(text)?;
            // It is also another one if this node has just begun to lead with damaged files. Whoever gets them needs better ones then, and
            // somebody has to look at them again.
            self.version.store(node.version(), Ordering::SeqCst);
            for other in lost {
                node.is_unreachable(other);
            }
            self.learn(node.members())?;
            if let Some(save) = node.next_save() {
                let _ = saves.send(save);
            }
            let role = node.role();
            let (now, leader) = match &role {
                Role::Leads(term, files) => {
                    let now = Told::Leads(*term, files.must_be_whole());
                    (now, self.settings.node)
                }
                Role::Follows(leader) => (Told::Follows(*leader), leader.unwrap_or(0)),
            };
            if told != Some(now) {
                told = Some(now);
                self.leader.store(leader, Ordering::SeqCst);
                let _ = events.send(Event::Role(role));
            }
        }
    }

    /// A new node with the files `data` wants to be the member `id`.
    fn take_in<C: Clock + Clone>(&self, node: &mut Node<F, C>, id: u64, data: DataId) {
        let Some(line) = self.lines.get(&id) else {
            return;
        };
        let knows_it = |other: u64| {
            let greeting = lock(&self.lines.get(&other)?.greeting);
            Some(greeting.as_ref()?.card.settings.contains(&id))
        };
        match node.take_in(id, data, knows_it) {
            Ok(()) => *lock(&line.place_problem) = None,
            Err(problem) if is_new(&problem, &line.place_problem) => {
                tracing::warn!(
                    node = id,
                    problem,
                    "a new node cannot be a member of the cluster yet"
                );
            }
            Err(_) => {}
        }
    }

    /// Gives a message to the connection. If there is none, or if it has too much to do, returns the node for which it was.
    fn send(self: &Arc<Self>, message: Message) -> Option<u64> {
        if message.get_msg_type() == MessageType::MsgSnapshot {
            self.start_copy(message);
            return None;
        }
        let to = message.to;
        let Some(line) = self.lines.get(&to) else {
            return Some(to);
        };
        let queue = lock(&line.queue);
        let is_sent = queue
            .as_ref()
            .is_some_and(|queue| queue.try_send(message).is_ok());
        (!is_sent).then_some(to)
    }
}

/// The threads that make the connections to the others.
impl<F: Filesystem> Shared<F> {
    fn call_again_and_again(&self, to: u64) {
        let Some(line) = self.lines.get(&to) else {
            return;
        };
        let is_needed = || self.others().iter().any(|(node, _)| *node == to);
        while !self.is_stopped() {
            if !is_needed() {
                // It is not a member. If it wants to be one, it calls this node.
                std::thread::sleep(RETRY_TIME);
                continue;
            }
            let problem = match self.call(to) {
                Ok((connection, other, Fit::Together)) => {
                    self.learn_from(&other.card);
                    *lock(&line.greeting) = Some(other.clone());
                    *lock(&line.problem) = None;
                    tracing::info!(node = to, "connected to another node of the cluster");
                    let end = self.send_all(connection, line, &other.card);
                    let _ = self.inputs.send(Input::Unreachable(to));
                    format!("the connection has ended: {end}")
                }
                Ok((_, other, Fit::CanJoin)) => {
                    self.join(&other.card.members);
                    continue;
                }
                Ok((_, other, fit @ (Fit::IsJoining | Fit::BothNew | Fit::WantsPlace))) => {
                    if fit == Fit::WantsPlace {
                        self.note_wish(&other.card);
                    }
                    // Every cluster begins like that, so this is nothing for the log.
                    let problem = "it does not belong to the cluster yet".to_owned();
                    *lock(&line.problem) = Some(problem);
                    std::thread::sleep(RETRY_TIME);
                    continue;
                }
                Err(LinkError::DoesNotFit(text)) => text,
                Err(LinkError::Io(error)) => error.to_string(),
            };
            if self.is_stopped() {
                return;
            }
            // The connection to a member that was removed has to end.
            if is_needed() && is_new(&problem, &line.problem) {
                tracing::warn!(
                    node = to,
                    problem,
                    "no connection to another node of the cluster"
                );
            }
            std::thread::sleep(RETRY_TIME);
        }
    }

    fn call(&self, to: u64) -> Result<(Link, Greeting, Fit), LinkError> {
        // A name can lead to another address each time.
        let address = self.settings.nodes.get(&to).map_or("", String::as_str);
        let mut stream = Err(io::ErrorKind::AddrNotAvailable.into());
        for address in address.to_socket_addrs()? {
            stream = TcpStream::connect_timeout(&address, CONNECT_TIME);
            if stream.is_ok() {
                break;
            }
        }
        let secret = self.settings.secret.as_deref();
        Link::call(stream?, &self.greeting(), to, secret, &self.is_stopped)
    }

    /// Sends all messages for the `other` node, until the connection fails, or this node stops, or that one is not a member any more.
    fn send_all(&self, mut connection: Link, line: &Line, other: &Card) -> io::Error {
        let (queue, messages) = sync_channel(MOST_WAITING);
        *lock(&line.queue) = Some(queue);
        let end = loop {
            let next = messages.recv_timeout(PING_TIME);
            if self.is_stopped() {
                break io::Error::other("this node stops");
            }
            if self.is_gone(other) {
                break io::Error::other("one of them is not a member of the cluster any more");
            }
            match connection.look() {
                Ok(()) => {}
                Err(LinkError::Io(error)) => break error,
                Err(LinkError::DoesNotFit(text)) => break io::Error::other(text),
            }
            let result = match next {
                Ok(message) => send_with_next(&mut connection, message, &messages),
                Err(_) => connection.ping(),
            };
            if let Err(error) = result {
                break error;
            }
        };
        *lock(&line.queue) = None;
        end
    }
}

/// Whether the last try has not failed because of this `problem`. If several in a row do, only the first one gets a line in the log.
fn is_new(problem: &str, last: &Mutex<Option<String>>) -> bool {
    lock(last).replace(problem.to_owned()).as_deref() != Some(problem)
}

/// Sends `message`, and those after it that are there already.
fn send_with_next(link: &mut Link, message: Message, rest: &Receiver<Message>) -> io::Result<()> {
    let mut next = Some(message);
    while let Some(message) = next {
        if let Err(error) = link.add(&message) {
            // It would not be another one next time.
            tracing::error!(%error, "cannot send a message to another node");
        }
        let has_room = link.waiting() < SEND_BYTES;
        next = has_room.then(|| rest.try_recv().ok()).flatten();
    }
    link.flush()
}

/// The threads that take the connections of the others.
impl<F: Filesystem + Clone + 'static> Shared<F> {
    fn take_callers(self: &Arc<Self>, listener: &TcpListener) {
        // Some more than one for each other node, because one that is gone is only noticed after a while.
        let most = 8 + 4 * self.lines.len();
        let mut last_problem = None;
        while !self.is_stopped() {
            let problem = match listener.accept() {
                Ok((stream, _)) => match Place::take(&self.callers, most) {
                    Some(place) => match self.start_answer(stream, place) {
                        Ok(()) => continue,
                        Err(error) => error,
                    },
                    // This connection ends here.
                    None => continue,
                },
                Err(error) => error,
            };
            if problem.kind() == io::ErrorKind::WouldBlock {
                wait_for_connection(listener);
                continue;
            }
            let text = problem.to_string();
            if last_problem.as_ref() != Some(&text) {
                tracing::warn!(%problem, "cannot take a connection for the cluster");
                last_problem = Some(text);
            }
            std::thread::sleep(ACCEPT_POLL);
        }
    }

    fn start_answer(self: &Arc<Self>, stream: TcpStream, place: Place) -> io::Result<()> {
        let at = Arc::clone(self);
        let thread = std::thread::Builder::new().name("ib-cluster-from".to_owned());
        thread.spawn(move || {
            at.answer(stream);
            drop(place);
        })?;
        Ok(())
    }

    /// Answers another node, and takes its messages until the connection ends.
    fn answer(self: &Arc<Self>, stream: TcpStream) {
        let secret = self.settings.secret.as_deref();
        let answered = Link::answer(stream, &self.greeting(), secret, &self.is_stopped);
        let (mut link, other) = match answered {
            Ok((link, other, Fit::Together)) => {
                // It has to know the other node before it takes a message from it.
                self.learn_from(&other.card);
                (link, other.card)
            }
            Ok((_, other, Fit::BothNew)) => return self.note_newcomer(other.card),
            Ok((_, other, Fit::WantsPlace)) => return self.note_wish(&other.card),
            Ok((_, _, Fit::IsJoining | Fit::CanJoin)) => return,
            Err(error) => {
                // This node says the same in the log when it calls the other one.
                tracing::debug!(%error, "did not take a connection for the cluster");
                return;
            }
        };
        loop {
            match link.next_request() {
                Ok(_) if self.is_gone(&other) => {
                    tracing::debug!(node = other.node, "a node that is gone was still connected");
                    return;
                }
                Ok(Request::Bytes(needs)) => return self.give_bytes(link, &needs),
                Ok(Request::Message(offer, _))
                    if offer.get_msg_type() == MessageType::MsgSnapshot =>
                {
                    return self.take_copy(&mut link, offer, other.data);
                }
                Ok(Request::Message(message, bytes)) => {
                    let room = bytes as u64;
                    while !self.room.try_take(room) {
                        // The node has too much to do, but it is there.
                        if self.is_stopped() || link.show_life().is_err() {
                            return;
                        }
                        std::thread::sleep(FULL_TIME);
                    }
                    let message = Input::Message(message, other.data, room);
                    if self.inputs.send(message).is_err() {
                        return;
                    }
                }
                Err(error) => {
                    tracing::debug!(%error, "a connection from another node has ended");
                    return;
                }
            }
        }
    }
}

#[cfg(all(test, unix))]
mod tests;
