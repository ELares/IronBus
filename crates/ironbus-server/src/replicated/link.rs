// SPDX-License-Identifier: MIT OR Apache-2.0
//! A connection from one node to another.
//!
//! Each node has one to each of the others, and only sends on it. What the others have to say comes on theirs. Only at the beginning,
//! both say who they are, and after that, the other node shows from time to time that it is still there. Without that, the one that sends
//! would not notice if the other one is gone: its system tries for many minutes to get rid of what was sent, also when that node is
//! back long since, but with another address.
//!
//! If a node gets all files of another one, that takes one more connection. The first message on it is the offer. After that, the node
//! that gets the files says each time when it is ready for the next part, and the other one sends it.
//!
//! So does a node that only [`Needs`] some bytes, because its own ones are damaged. It makes the connection itself, and says first what
//! it needs.
//!
//! # Format
//!
//! First, both send a hello, the node that has made the connection before the other one:
//!
//! | Bytes | |
//! |---|---|
//! | 4 | `IBCL` |
//! | 1 | the version, 1 |
//! | 1 | 1 if the node has a cluster secret, else 0 |
//! | 8 | its number |
//! | 8 | the number of the node that it wants to talk to |
//! | 16 | random |
//!
//! After that, there are only frames:
//!
//! | Bytes | |
//! |---|---|
//! | 4 | the length of the content |
//! | 1 or more | the content, whose first byte is the [`Kind`] |
//! | 32 | the seal |
//!
//! With a cluster secret, the seal is the HMAC-SHA-256 of the number of the frame and the content. The key comes from the secret and
//! from both hellos, so each connection and each direction has its own. Nobody can make a frame without the secret, or change one, or
//! send one again. Without a secret, the seal only shows damage. Nothing is encrypted in either case.
//!
//! The first frames are the [`Greeting`]s, in the same order as the hellos: 2 bytes with the port for clients, and the [`Card`]. If the
//! nodes do not fit, the second one is a refusal, with the reason as text.

use std::fmt;
use std::io::{self, BufRead as _, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use ironbus_storage::check::Extent;
use protobuf::{CodedInputStream, Message as _};
use raft::eraftpb::Message;
use subtle::ConstantTimeEq as _;
use xxhash_rust::xxh3::xxh3_64_with_seed;

use super::identity::{Card, Fit};
use super::key::PeerKey;

const MAGIC: [u8; 4] = *b"IBCL";
const VERSION: u8 = 1;
const HELLO_BYTES: usize = 38;
const LEN_BYTES: usize = 4;
const SEAL_BYTES: usize = 32;

/// How long the beginning can take.
const HELLO_TIME: Duration = Duration::from_secs(5);

/// How often a node sends something, even if it has nothing to say.
pub const PING_TIME: Duration = Duration::from_secs(2);

/// If nothing has come for so long, the other node is gone.
const SILENCE: Duration = Duration::from_secs(20);

/// The same for a node that sends its messages, and only gets signs of life. After a break in the network, a new connection works sooner
/// than the old one, on which the system tries again less and less often.
const NO_SIGN: Duration = Duration::from_secs(6);

/// How often a thread that waits for the other node looks whether it has to end, and one that sends whether the other node is still there.
const LOOK_TIME: Duration = Duration::from_millis(200);

/// How long the other node can take nothing, although there is something for it.
const WRITE_TIME: Duration = Duration::from_secs(5);

/// How many bytes a content can have at the beginning, before it is clear who the other one is.
const MOST_AT_FIRST: usize = 4 << 10;

/// How many bytes a content can have after that. One entry of the broker has a bit more than 512 KiB at most.
const MOST_BYTES: usize = 4 << 20;

const NOT_ASKED_FOR: &str = "the other node has sent something that was not asked for";

/// How deep a message can be nested. The deepest real one has a snapshot, with metadata, with the list of the members.
const MOST_DEPTH: u32 = 16;

/// Why there is no connection, or no longer.
#[derive(Debug)]
pub enum LinkError {
    /// The network, or the other node has ended.
    Io(io::Error),
    /// The two nodes cannot work together. The text says why.
    DoesNotFit(String),
}

impl fmt::Display for LinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LinkError::Io(error) => error.fmt(f),
            LinkError::DoesNotFit(text) => f.write_str(text),
        }
    }
}

impl std::error::Error for LinkError {}

impl From<io::Error> for LinkError {
    fn from(error: io::Error) -> LinkError {
        LinkError::Io(error)
    }
}

fn does_not_fit<T>(text: impl Into<String>) -> Result<T, LinkError> {
    Err(LinkError::DoesNotFit(text.into()))
}

/// What a node says about itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Greeting {
    /// Who it is.
    pub card: Card,
    /// The port where it takes clients.
    pub client_port: u16,
}

impl Greeting {
    fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = self.client_port.to_le_bytes().to_vec();
        bytes.extend(self.card.to_bytes());
        bytes
    }

    fn from_bytes(bytes: &[u8]) -> Option<Greeting> {
        let (port, card) = bytes.split_first_chunk()?;
        Some(Greeting {
            card: Card::from_bytes(card)?,
            client_port: u16::from_le_bytes(*port),
        })
    }
}

/// What is in a frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// Who the node is.
    Greeting = 1,
    /// Why the nodes cannot work together.
    Refusal = 2,
    /// A message of Raft.
    Message = 3,
    /// Only a sign of life.
    Ping = 4,
    /// Some of the files of the node, see [`AllFiles`](ironbus_storage::replicated::AllFiles).
    Files = 5,
    /// The last part of them: the index and the term of the last entry whose changes can be in the files, with 8 bytes each, and
    /// [`AllFiles::marker`](ironbus_storage::replicated::AllFiles::marker).
    LastFiles = 6,
    /// The node is ready for the next part.
    Ready = 7,
    /// It needs some bytes, see [`Needs`].
    Needs = 8,
}

impl Kind {
    const ALL: [Kind; 8] = [
        Kind::Greeting,
        Kind::Refusal,
        Kind::Message,
        Kind::Ping,
        Kind::Files,
        Kind::LastFiles,
        Kind::Ready,
        Kind::Needs,
    ];
}

/// The bytes that a node needs from another one, because its own ones are damaged. The other node sends the header of the segment first,
/// then the parts of the bytes ([`GoodBytes::part`](ironbus_storage::check::GoodBytes::part)), and nothing at the end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Needs {
    /// The directory of the log, from the one with the files of all nodes on.
    pub log: String,
    /// The segment in which they are.
    pub segment_id: u64,
    /// Where they are there.
    pub extent: Extent,
    /// The last entry whose changes can be in the damaged file. The files of the other node must have them, too.
    pub last_change: u64,
}

impl Needs {
    /// Four numbers with 8 bytes each, and the name of the directory.
    fn to_bytes(&self) -> Vec<u8> {
        let Extent { start, end } = self.extent;
        let numbers = [self.segment_id, start, end.unwrap_or(0), self.last_change];
        let mut bytes = numbers.map(u64::to_le_bytes).concat();
        bytes.extend(self.log.as_bytes());
        bytes
    }

    fn from_bytes(bytes: &[u8]) -> Option<Needs> {
        let number = |at: usize| Some(u64::from_le_bytes(*bytes.get(at..)?.first_chunk()?));
        Some(Needs {
            segment_id: number(0)?,
            extent: Extent {
                start: number(8)?,
                end: number(16).filter(|end| *end != 0),
            },
            last_change: number(24)?,
            log: String::from_utf8(bytes.get(32..)?.to_vec()).ok()?,
        })
    }
}

/// What another node wants from this one.
#[derive(Debug)]
pub enum Request {
    /// It has sent a message, which had so many bytes.
    Message(Message, usize),
    /// It needs these bytes, and nothing else on this connection.
    Bytes(Needs),
}

/// Some of the files that a node gets from another one.
pub struct Files {
    /// With its kind in front.
    content: Vec<u8>,
    /// Whether these are the last ones.
    pub is_last: bool,
}

impl Files {
    /// What was given to [`Link::send_files`].
    #[must_use]
    pub fn part(&self) -> &[u8] {
        &self.content[1..]
    }
}

struct Hello {
    has_secret: bool,
    from: u64,
    to: u64,
    random: [u8; 16],
}

impl Hello {
    fn new(from: u64, to: u64, has_secret: bool) -> io::Result<Hello> {
        let mut random = [0; 16];
        getrandom::getrandom(&mut random).map_err(|error| io::Error::other(error.to_string()))?;
        Ok(Hello {
            has_secret,
            from,
            to,
            random,
        })
    }

    fn to_bytes(&self) -> [u8; HELLO_BYTES] {
        let mut bytes = [0; HELLO_BYTES];
        bytes[..4].copy_from_slice(&MAGIC);
        bytes[4] = VERSION;
        bytes[5] = u8::from(self.has_secret);
        bytes[6..14].copy_from_slice(&self.from.to_le_bytes());
        bytes[14..22].copy_from_slice(&self.to.to_le_bytes());
        bytes[22..].copy_from_slice(&self.random);
        bytes
    }

    fn from_bytes(bytes: &[u8; HELLO_BYTES]) -> Result<Hello, LinkError> {
        let number = |at: usize| {
            bytes[at..at + 8]
                .iter()
                .rev()
                .fold(0, |n, byte| n << 8 | u64::from(*byte))
        };
        if bytes[..4] != MAGIC {
            return does_not_fit("at the other end, there is no node of a cluster");
        }
        if bytes[4] != VERSION || bytes[5] > 1 {
            return does_not_fit(
                "the other node has another version, which this one does not understand",
            );
        }
        let mut random = [0; 16];
        random.copy_from_slice(&bytes[22..]);
        Ok(Hello {
            has_secret: bytes[5] == 1,
            from: number(6),
            to: number(14),
            random,
        })
    }
}

/// Makes the seals of one direction of a connection.
struct Seals {
    key: Option<PeerKey>,
    /// The number of the next frame.
    next: u64,
}

impl Seals {
    fn next(&mut self, content: &[u8]) -> [u8; SEAL_BYTES] {
        let number = self.next;
        self.next += 1;
        if let Some(key) = &self.key {
            return key.code_of(&[&number.to_le_bytes(), content]);
        }
        let mut seal = [0; SEAL_BYTES];
        seal[..8].copy_from_slice(&xxh3_64_with_seed(content, number).to_le_bytes());
        seal
    }
}

/// A connection to another node, after both have said who they are.
pub struct Link {
    stream: BufReader<TcpStream>,
    own: u64,
    other: u64,
    sends: Seals,
    receives: Seals,
    /// The frames that are not on their way yet.
    out: Vec<u8>,
    /// When this node has sent something the last time.
    said: Instant,
    /// When the other node has shown the last time that it is there ([`Link::look`]).
    heard: Instant,
    looked: Instant,
    is_stopped: Arc<AtomicBool>,
}

impl fmt::Debug for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Link from node {} to node {}", self.own, self.other)
    }
}

impl Link {
    /// Says hello to node `to`, to which there is a connection now. `own` is what this node says about itself. Returns what the other
    /// one says, and what they have in common. All waiting ends soon after `is_stopped` is set.
    ///
    /// # Errors
    /// If the connection fails, or if they do not fit.
    pub fn call(
        stream: TcpStream,
        own: &Greeting,
        to: u64,
        secret: Option<&PeerKey>,
        is_stopped: &Arc<AtomicBool>,
    ) -> Result<(Link, Greeting, Fit), LinkError> {
        let end = Instant::now() + HELLO_TIME;
        let node = own.card.node;
        let mut link = Link::new(stream, node, to, is_stopped)?;
        let ours = Hello::new(node, to, secret.is_some())?;
        link.stream.get_mut().write_all(&ours.to_bytes())?;
        let theirs = link.receive_hello(end)?;
        check(&ours, &theirs)?;
        link.set_keys(secret, [&ours, &theirs], true);
        link.send(Kind::Greeting, &own.to_bytes())?;
        let (kind, content) = link.receive(MOST_AT_FIRST, Some(end))?;
        if kind == Kind::Refusal {
            return is_refused(&content);
        }
        let other = link.greeting(kind, &content)?;
        let fit = own.card.fit(&other.card).map_err(LinkError::DoesNotFit)?;
        link.heard = Instant::now();
        Ok((link, other, fit))
    }

    /// Answers a node that has made a connection to this one. Like [`Link::call`] otherwise.
    ///
    /// # Errors
    /// If the connection fails, or if they do not fit.
    pub fn answer(
        stream: TcpStream,
        own: &Greeting,
        secret: Option<&PeerKey>,
        is_stopped: &Arc<AtomicBool>,
    ) -> Result<(Link, Greeting, Fit), LinkError> {
        let end = Instant::now() + HELLO_TIME;
        let node = own.card.node;
        let mut link = Link::new(stream, node, 0, is_stopped)?;
        let theirs = link.receive_hello(end)?;
        link.other = theirs.from;
        // Then the other one can find out by itself what does not fit.
        let ours = Hello::new(node, theirs.from, secret.is_some())?;
        link.stream.get_mut().write_all(&ours.to_bytes())?;
        check(&ours, &theirs)?;
        link.set_keys(secret, [&theirs, &ours], false);
        let found = link.receive(MOST_AT_FIRST, Some(end));
        let found = found.and_then(|(kind, content)| link.greeting(kind, &content));
        let fit = found.and_then(|other| {
            let fit = own.card.fit(&other.card).map_err(LinkError::DoesNotFit)?;
            Ok((other, fit))
        });
        match fit {
            Ok((other, fit)) => {
                link.send(Kind::Greeting, &own.to_bytes())?;
                Ok((link, other, fit))
            }
            Err(error) => {
                if let LinkError::DoesNotFit(text) = &error {
                    let _ = link.refuse(text);
                }
                Err(error)
            }
        }
    }

    fn new(
        stream: TcpStream,
        own: u64,
        other: u64,
        is_stopped: &Arc<AtomicBool>,
    ) -> io::Result<Link> {
        // On some systems, it has this from the listener.
        stream.set_nonblocking(false)?;
        stream.set_read_timeout(Some(LOOK_TIME))?;
        stream.set_write_timeout(Some(WRITE_TIME))?;
        crate::server::set_nodelay_best_effort(&stream);
        let no_key = || Seals { key: None, next: 0 };
        let now = Instant::now();
        Ok(Link {
            stream: BufReader::with_capacity(64 << 10, stream),
            own,
            other,
            sends: no_key(),
            receives: no_key(),
            out: Vec::new(),
            said: now,
            heard: now,
            looked: now,
            is_stopped: Arc::clone(is_stopped),
        })
    }

    /// `hellos` are in the order in which they were sent.
    fn set_keys(&mut self, secret: Option<&PeerKey>, hellos: [&Hello; 2], has_called: bool) {
        let [first, second] = hellos.map(Hello::to_bytes);
        let key = |direction: &[u8]| {
            secret.map(|secret| secret.key_for(&[b"ironbus cluster 1", direction, &first, &second]))
        };
        let mut keys = [key(b">"), key(b"<")];
        if !has_called {
            keys.reverse();
        }
        [self.sends.key, self.receives.key] = keys;
    }

    fn receive_hello(&mut self, end: Instant) -> Result<Hello, LinkError> {
        let mut bytes = [0; HELLO_BYTES];
        self.read(&mut bytes, Some(end))?;
        Hello::from_bytes(&bytes)
    }

    fn greeting(&self, kind: Kind, content: &[u8]) -> Result<Greeting, LinkError> {
        let greeting = Greeting::from_bytes(&content[1..]).filter(|other| {
            // It is who it was in its hello.
            kind == Kind::Greeting && other.card.node == self.other
        });
        greeting.map_or_else(|| does_not_fit("the other node does not say who it is"), Ok)
    }

    /// Fills `buf`. All of it has to come until `end`, or some of it at least from time to time. Then the other node also hears from time to
    /// time that this one is there.
    fn read(&mut self, buf: &mut [u8], end: Option<Instant>) -> io::Result<()> {
        let mut filled = 0;
        let mut last = Instant::now();
        while filled < buf.len() {
            match self.stream.read(&mut buf[filled..]) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(more) => {
                    filled += more;
                    last = Instant::now();
                }
                Err(error) => match error.kind() {
                    io::ErrorKind::Interrupted
                    | io::ErrorKind::WouldBlock
                    | io::ErrorKind::TimedOut => {}
                    _ => return Err(error),
                },
            }
            let is_late = end.is_some_and(|end| Instant::now() > end) || last.elapsed() > SILENCE;
            if is_late && filled < buf.len() || self.is_stopped.load(Ordering::Relaxed) {
                return Err(io::ErrorKind::TimedOut.into());
            }
            if end.is_none() {
                self.show_life()?;
            }
        }
        Ok(())
    }

    /// The next frame. The content still has its kind in front.
    fn receive(&mut self, most: usize, end: Option<Instant>) -> Result<(Kind, Vec<u8>), LinkError> {
        let mut len = [0; LEN_BYTES];
        self.read(&mut len, end)?;
        let len = usize::try_from(u32::from_le_bytes(len)).unwrap_or(usize::MAX);
        if len == 0 || len > most {
            return does_not_fit(
                "the other node sends something that this one does not understand",
            );
        }
        let mut content = vec![0; len];
        self.read(&mut content, end)?;
        let mut seal = [0; SEAL_BYTES];
        self.read(&mut seal, end)?;
        let is_first = self.receives.next == 0;
        if !bool::from(self.receives.next(&content).ct_eq(&seal)) {
            return does_not_fit(match &self.receives.key {
                Some(_) if is_first => format!(
                    "node {} and node {} have different cluster secrets",
                    self.own, self.other
                ),
                _ => "something has changed what the other node has sent".to_owned(),
            });
        }
        match (Kind::ALL.into_iter()).find(|kind| *kind as u8 == content[0]) {
            Some(kind) => Ok((kind, content)),
            None => does_not_fit("the other node sends something that this one does not know"),
        }
    }

    /// The next frame that says something.
    fn receive_next(&mut self) -> Result<(Kind, Vec<u8>), LinkError> {
        loop {
            match self.receive(MOST_BYTES, None)? {
                (Kind::Ping, _) => {}
                (Kind::Refusal, content) => return is_refused(&content),
                next => return Ok(next),
            }
        }
    }

    /// The next message from the other node, or what it needs.
    ///
    /// # Errors
    /// If the connection has ended, or if this is none from this node.
    pub fn next_request(&mut self) -> Result<Request, LinkError> {
        let (kind, content) = self.receive_next()?;
        let request = match kind {
            Kind::Message => {
                let len = content.len();
                let is_right =
                    |message: &Message| (message.from, message.to) == (self.other, self.own);
                let message = decode(content).filter(is_right);
                message.map(|message| Request::Message(message, len))
            }
            Kind::Needs => Needs::from_bytes(&content[1..]).map(Request::Bytes),
            _ => return does_not_fit(NOT_ASKED_FOR),
        };
        request.map_or_else(
            || does_not_fit("the other node has sent a message that is none"),
            Ok,
        )
    }

    /// Asks the other node for some bytes. They come with [`Link::next_files`].
    ///
    /// # Errors
    /// If the connection fails.
    pub fn ask_for(&mut self, needs: &Needs) -> io::Result<()> {
        self.send(Kind::Needs, &needs.to_bytes())
    }

    /// Asks for the next files, and waits for them.
    ///
    /// # Errors
    /// If the connection has ended, or if the other node says why there are no more.
    pub fn next_files(&mut self) -> Result<Files, LinkError> {
        self.say_ready()?;
        let (kind, content) = self.receive_next()?;
        let is_last = match kind {
            Kind::Files => false,
            Kind::LastFiles => true,
            _ => return does_not_fit(NOT_ASKED_FOR),
        };
        Ok(Files { content, is_last })
    }

    /// The other node can go on.
    ///
    /// # Errors
    /// If the connection fails.
    pub fn say_ready(&mut self) -> io::Result<()> {
        self.send(Kind::Ready, &[])
    }

    /// Waits until the other node says [`Link::say_ready`].
    ///
    /// # Errors
    /// If the connection has ended, or if the other node says why it does not go on.
    pub fn wait_until_ready(&mut self) -> Result<(), LinkError> {
        match self.receive_next()? {
            (Kind::Ready, _) => Ok(()),
            _ => does_not_fit(NOT_ASKED_FOR),
        }
    }

    /// Sends some files, for which the other node has to be ready.
    ///
    /// # Errors
    /// If the connection fails, or if this is too large.
    pub fn send_files(&mut self, part: &[u8], is_last: bool) -> io::Result<()> {
        let kind = if is_last {
            Kind::LastFiles
        } else {
            Kind::Files
        };
        self.send(kind, part)
    }

    /// Tells the other node why this one does not go on.
    ///
    /// # Errors
    /// If the connection fails.
    pub fn refuse(&mut self, why: &str) -> io::Result<()> {
        self.send(Kind::Refusal, why.as_bytes())
    }

    /// Adds a message for the other node. [`Link::flush`] sends it.
    ///
    /// # Errors
    /// If it is too large.
    pub fn add(&mut self, message: &Message) -> io::Result<()> {
        self.add_frame(Kind::Message, |out| {
            message.write_to_vec(out).map_err(io::Error::other)
        })
    }

    /// How many bytes [`Link::flush`] would send.
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.out.len()
    }

    /// Sends what was added.
    ///
    /// # Errors
    /// If the connection fails.
    pub fn flush(&mut self) -> io::Result<()> {
        let sent = self.stream.get_mut().write_all(&self.out);
        self.out.clear();
        self.said = Instant::now();
        sent
    }

    /// Shows the other node that this one is still there.
    ///
    /// # Errors
    /// If the connection fails.
    pub fn ping(&mut self) -> io::Result<()> {
        self.send(Kind::Ping, &[])
    }

    /// The same, if the other node has not heard of this one for some time. Whoever takes messages has to do that, and [`Link::next_request`]
    /// does it while it waits.
    ///
    /// # Errors
    /// If the connection fails.
    pub fn show_life(&mut self) -> io::Result<()> {
        if self.said.elapsed() < PING_TIME {
            return Ok(());
        }
        self.ping()
    }

    /// Finds out whether the other node still takes messages, without waiting for it. Whoever sends messages has to do that before the next
    /// ones.
    ///
    /// # Errors
    /// If the connection has ended, or if the other node has not shown for too long that it is there.
    pub fn look(&mut self) -> Result<(), LinkError> {
        if self.looked.elapsed() < LOOK_TIME {
            return Ok(());
        }
        self.looked = Instant::now();
        if self.has_more()? {
            match self.receive(MOST_AT_FIRST, None)? {
                (Kind::Ping, _) => self.heard = self.looked,
                (Kind::Refusal, content) => return is_refused(&content),
                _ => return does_not_fit(NOT_ASKED_FOR),
            }
        }
        if self.heard.elapsed() > NO_SIGN {
            return Err(LinkError::Io(io::ErrorKind::TimedOut.into()));
        }
        Ok(())
    }

    /// Whether there is something from the other node that was not read yet.
    fn has_more(&mut self) -> io::Result<bool> {
        self.stream.get_ref().set_nonblocking(true)?;
        let found = self.stream.fill_buf().map(<[u8]>::len);
        self.stream.get_ref().set_nonblocking(false)?;
        match found {
            Ok(0) => Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(_) => Ok(true),
            Err(error) => match error.kind() {
                io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock => Ok(false),
                _ => Err(error),
            },
        }
    }

    fn send(&mut self, kind: Kind, body: &[u8]) -> io::Result<()> {
        self.add_frame(kind, |out| {
            out.extend_from_slice(body);
            Ok(())
        })?;
        self.flush()
    }

    fn add_frame(
        &mut self,
        kind: Kind,
        write_body: impl FnOnce(&mut Vec<u8>) -> io::Result<()>,
    ) -> io::Result<()> {
        let start = self.out.len();
        self.out.extend_from_slice(&[0; LEN_BYTES]);
        self.out.push(kind as u8);
        let written = write_body(&mut self.out);
        let len = self.out.len() - start - LEN_BYTES;
        let len = u32::try_from(len).ok().filter(|_| len <= MOST_BYTES);
        let Some(len) = len.filter(|_| written.is_ok()) else {
            self.out.truncate(start);
            return written.and(Err(io::ErrorKind::InvalidInput.into()));
        };
        self.out[start..start + LEN_BYTES].copy_from_slice(&len.to_le_bytes());
        let seal = self.sends.next(&self.out[start + LEN_BYTES..]);
        self.out.extend_from_slice(&seal);
        Ok(())
    }
}

/// The error for a [`Kind::Refusal`].
fn is_refused<T>(content: &[u8]) -> Result<T, LinkError> {
    does_not_fit(String::from_utf8_lossy(&content[1..]))
}

/// Whether two nodes that have said hello can talk to each other.
fn check(ours: &Hello, theirs: &Hello) -> Result<(), LinkError> {
    let (own, other) = (ours.from, theirs.from);
    if ours.to != other {
        return does_not_fit(format!(
            "node {other} answers at the address of node {}",
            ours.to
        ));
    }
    if theirs.to != own {
        let to = theirs.to;
        return does_not_fit(format!(
            "node {other} wants to talk to node {to}, but this is node {own}"
        ));
    }
    if own == other {
        return does_not_fit(format!("there is another node with the number {own}"));
    }
    match (ours.has_secret, theirs.has_secret) {
        (true, false) => does_not_fit(format!(
            "node {other} has no cluster secret, but node {own} has one"
        )),
        (false, true) => does_not_fit(format!(
            "node {own} has no cluster secret, but node {other} has one"
        )),
        _ => Ok(()),
    }
}

/// The message in a frame. Its entries share the memory of `content`.
fn decode(content: Vec<u8>) -> Option<Message> {
    let body = Bytes::from(content).slice(1..);
    let mut input = CodedInputStream::from_carllerche_bytes(&body);
    // The library would go so deep that the stack overflows.
    input.set_recursion_limit(MOST_DEPTH);
    let mut message = Message::new();
    let read = message.merge_from(&mut input);
    read.and_then(|()| input.check_eof()).ok()?;
    Some(message)
}

#[cfg(test)]
mod tests;
