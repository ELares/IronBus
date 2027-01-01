// SPDX-License-Identifier: MIT OR Apache-2.0
//! Both brokers run in the process of the test, with their disks in memory. So the tests can break whatever they want.

use super::*;
use crate::links::End;
use crate::tests::test_serve_config;
use crate::{auth_file, open_engine_with, ServeConfig};
use ironbus_client::{AuthCredential, AuthMechanism, StreamStart};
use ironbus_core::compress::{compress_payload, CompressConfig};
use ironbus_proto::frame::FrameType;
use ironbus_proto::message::{
    decode_info, decode_stream_info_response, encode_info, encode_stream_info_response, InfoBody,
};
use ironbus_server::actor::{spawn_actor, EngineHandle, DEFAULT_CHANNEL_BOUND};
use ironbus_server::auth::AuthConfig;
use ironbus_server::clock::SystemClock;
use ironbus_server::connections::Connections;
use ironbus_server::engine::Engine;
use ironbus_server::liveness::LivenessBeacon;
use ironbus_server::server::{serve_clients, Clients};
use ironbus_storage::admin::{purge_log, restore_data_dir, snapshot_data_dir};
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::{Filesystem as _, InMemoryFs};
use ironbus_storage::io::RandomAccessFile as _;
use ironbus_storage::sim::{seeds, SplitMix64};
use ironbus_storage::stream_logs::StreamLog;
use std::collections::BTreeMap;
use std::fs::Permissions;
use std::io::{Read as _, Write as _};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::ops::Range;
use std::os::unix::fs::PermissionsExt as _;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};

type Disk = FaultFs<InMemoryFs>;

/// A broker, and what it takes to stop it.
struct Broker {
    disk: InMemoryFs,
    control: FaultControl,
    addr: String,
    engine: EngineHandle<Disk, SystemClock>,
    shutdown: Arc<AtomicBool>,
    connections: Arc<Connections>,
    server: JoinHandle<()>,
    actor: JoinHandle<Engine<Disk, SystemClock>>,
}

impl Broker {
    fn new() -> Broker {
        Broker::start(&InMemoryFs::new())
    }

    fn start(disk: &InMemoryFs) -> Broker {
        Broker::start_with(disk, |_| {})
    }

    fn start_with(disk: &InMemoryFs, change: impl FnOnce(&mut ServeConfig)) -> Broker {
        Broker::start_for(None, disk, change)
    }

    /// With `users`, only these can log in.
    fn start_for(
        users: Option<Arc<AuthConfig>>,
        disk: &InMemoryFs,
        change: impl FnOnce(&mut ServeConfig),
    ) -> Broker {
        let mut config = test_serve_config(16, 1);
        change(&mut config);
        let (fs, control) = FaultFs::new(disk.clone());
        let engine = open_engine_with(fs, &config, &[], &[], "in memory");
        let engine = engine.map_err(|e| e.error.to_string()).unwrap();
        let (engine, actor) = spawn_actor(engine, DEFAULT_CHANNEL_BOUND);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let shutdown = Arc::new(AtomicBool::new(false));
        let clients = Clients {
            auth: users,
            ..Clients::new(64)
        };
        let connections = Arc::clone(&clients.connections);
        let server = {
            let (engine, shutdown) = (engine.clone(), Arc::clone(&shutdown));
            thread::spawn(move || {
                let (clock, beacon) = (SystemClock::new(), LivenessBeacon::new(0));
                serve_clients(&listener, &engine, &shutdown, &clock, &beacon, &clients).unwrap();
            })
        };
        Broker {
            disk: disk.clone(),
            control,
            addr,
            engine,
            shutdown,
            connections,
            server,
            actor,
        }
    }

    /// Stops the broker as an operator would, and returns its disk.
    fn stop(self) -> InMemoryFs {
        self.shutdown.store(true, Ordering::Release);
        self.server.join().unwrap();
        self.connections.close_all();
        let _ = self.engine.shutdown();
        drop(self.engine);
        drop(self.actor.join().unwrap());
        self.disk
    }

    /// Takes away the power, and returns the disk.
    fn crash(self) -> InMemoryFs {
        let changes = self.control.change_count();
        self.control.stop_after(changes);
        let disk = self.stop();
        // Which blocks the disk has written that it did not have to write yet.
        disk.simulate_power_loss_with(SplitMix64::new(changes).next_u64());
        disk
    }

    /// Publishes a message for each of the numbers, with its [`subject`]. All of them have `padding` behind the number.
    fn publish(&self, stream: &str, numbers: Range<u32>, padding: &str) {
        let texts = |n| (subject(n), format!("{n} {padding}"));
        let texts: Vec<_> = numbers.map(texts).collect();
        let messages = texts.iter().map(|(subject, payload)| {
            let to = Destination::Exact {
                stream,
                priority: 0,
                subject,
                after: None,
            };
            (to, message(payload.as_bytes()))
        });
        let messages: Vec<_> = messages.collect();
        let mut client = Client::connect(&self.addr).unwrap();
        for answer in client.publish_window(&messages).unwrap() {
            answer.unwrap();
        }
    }

    /// All messages that are in the stream now, as they are stored. From now on, the broker deletes none of them, because there is a
    /// group that has not confirmed them.
    fn read(&self, stream: &str) -> Vec<Message> {
        self.read_as(None, stream)
    }

    /// The same, as the user who has this token.
    fn read_as(&self, token: Option<&str>, stream: &str) -> Vec<Message> {
        let config = ClientConfig {
            decompresses: false,
            credential: token.map(|token| AuthCredential {
                mechanism: AuthMechanism::Bearer,
                material: token.as_bytes().to_vec(),
            }),
            ..ClientConfig::default()
        };
        let mut client = Client::connect_with(&self.addr, &config).unwrap();
        let config = StreamConsumerConfig {
            start: StreamStart::Offset(0),
            ..StreamConsumerConfig::default()
        };
        let mut consumer = client
            .streaming_consumer_with(stream, "test", &config)
            .unwrap();
        let mut all = Vec::new();
        loop {
            let batch = consumer.next_batch().unwrap();
            if batch.messages.is_empty() {
                return all;
            }
            all.extend(batch.messages);
        }
    }

    /// The numbers of the messages that [`Broker::publish`] has published.
    fn numbers(&self, stream: &str) -> Vec<u32> {
        let number = |message: Message| {
            let payload = String::from_utf8(message.payload).unwrap();
            let number = payload.split(' ').next().unwrap().parse().unwrap();
            assert_eq!(message.subject, subject(number));
            number
        };
        self.read(stream).into_iter().map(number).collect()
    }
}

/// Two of three messages have no subject.
fn subject(number: u32) -> String {
    if number % 3 == 1 {
        format!("numbers.{number}")
    } else {
        String::new()
    }
}

fn message(payload: &[u8]) -> PubBody<'_> {
    PubBody {
        timestamp_ms: 0,
        flags: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
        payload,
    }
}

/// Passes on what the link and a broker say to each other. When that were `most` bytes, it hangs up.
struct Way {
    addr: String,
    /// Set this before the broker stops for good. Otherwise, this could get to the broker of another test, which has got the same
    /// address.
    is_closed: Arc<AtomicBool>,
    is_over: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

/// Passes on what one side says to the other one, up to so many bytes.
type PassOn = fn(&TcpStream, &TcpStream, &Mutex<usize>);

impl Way {
    fn to(broker: &str, most: usize) -> Way {
        Way::with(broker, most, pass_on)
    }

    fn with(broker: &str, most: usize, pass_back: PassOn) -> Way {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let [is_closed, is_over] = [false; 2].map(|it| Arc::new(AtomicBool::new(it)));
        let thread = {
            let broker = broker.to_owned();
            let (is_closed, is_over) = (Arc::clone(&is_closed), Arc::clone(&is_over));
            thread::spawn(move || {
                while !is_over.load(Ordering::Acquire) {
                    let Ok((near, _)) = listener.accept() else {
                        sleep(Duration::from_millis(1));
                        continue;
                    };
                    if is_closed.load(Ordering::Acquire) {
                        continue;
                    }
                    let far = TcpStream::connect(&broker).unwrap();
                    near.set_nonblocking(false).unwrap();
                    for socket in [&near, &far] {
                        socket.set_nodelay(true).unwrap();
                    }
                    let left = Mutex::new(most);
                    thread::scope(|scope| {
                        scope.spawn(|| pass_on(&near, &far, &left));
                        pass_back(&far, &near, &left);
                    });
                }
            })
        };
        Way {
            addr,
            is_closed,
            is_over,
            thread: Some(thread),
        }
    }
}

impl Drop for Way {
    fn drop(&mut self) {
        self.is_over.store(true, Ordering::Release);
        let _ = self.thread.take().unwrap().join();
    }
}

fn pass_on(mut from: &TcpStream, mut to: &TcpStream, left: &Mutex<usize>) {
    let mut buffer = [0; 4096];
    while let Ok(count @ 1..) = from.read(&mut buffer) {
        let allowed = {
            let mut left = left.lock().unwrap();
            let allowed = count.min(*left);
            *left -= allowed;
            allowed
        };
        if to.write_all(&buffer[..allowed]).is_err() || allowed < count {
            break;
        }
    }
    for socket in [from, to] {
        let _ = socket.shutdown(Shutdown::Both);
    }
}

/// As if the broker was too old to know what the history of a stream is.
fn pass_on_without_histories(from: &TcpStream, to: &TcpStream, _: &Mutex<usize>) {
    pass_on_changed(from, to, |frame| {
        if frame[0] == FrameType::StreamInfo.as_u8() {
            let mut info = decode_stream_info_response(&frame[1..]).unwrap();
            info.history = None;
            frame.truncate(1);
            encode_stream_info_response(&info, frame);
        }
    });
}

/// As if the broker was too old to say which subject a message has.
fn pass_on_without_subjects(from: &TcpStream, to: &TcpStream, _: &Mutex<usize>) {
    pass_on_with_info(from, to, |info| info.subjects = false);
}

/// As if the broker did not know messages that name both a stream and a subject.
fn pass_on_without_pub_to_subject(from: &TcpStream, to: &TcpStream, _: &Mutex<usize>) {
    pass_on_with_info(from, to, |info| info.pub_to_subject = false);
}

/// Changes what the broker says that it can do.
fn pass_on_with_info(from: &TcpStream, to: &TcpStream, change: fn(&mut InfoBody)) {
    pass_on_changed(from, to, |frame| {
        if frame[0] == FrameType::Info.as_u8() {
            let mut info = decode_info(&frame[1..]).unwrap();
            change(&mut info);
            frame.truncate(1);
            encode_info(&info, frame);
        }
    });
}

/// Changes frames on their way. Each has its type as the first byte.
fn pass_on_changed(mut from: &TcpStream, mut to: &TcpStream, change: impl Fn(&mut Vec<u8>)) {
    let mut pass_on = || -> std::io::Result<()> {
        loop {
            let mut length = [0; 4];
            from.read_exact(&mut length)?;
            let mut frame = vec![0; usize::try_from(u32::from_le_bytes(length)).unwrap()];
            from.read_exact(&mut frame)?;
            change(&mut frame);
            let length = u32::try_from(frame.len()).unwrap().to_le_bytes();
            to.write_all(&[&length[..], &frame].concat())?;
        }
    };
    let _ = pass_on();
    for socket in [from, to] {
        let _ = socket.shutdown(Shutdown::Both);
    }
}

/// A link from the stream `streams[0]` at `from` to `streams[1]` at `to`.
fn link(from: &str, to: &str, streams: [&str; 2]) -> Arc<Link> {
    let end = |addr: &str| End {
        addr: addr.to_owned(),
        ..End::default()
    };
    let [from_stream, to_stream] = streams.map(str::to_owned);
    Arc::new(Link {
        name: "test".to_owned(),
        from: end(from),
        to: end(to),
        routes: vec![Route {
            from: from_stream,
            to: to_stream,
        }],
    })
}

/// Copies what there is once each time it runs, and what it reports.
fn copier(link: &Arc<Link>) -> (Copier, Arc<Mutex<Vec<String>>>) {
    let reported: Arc<Mutex<Vec<String>>> = Arc::default();
    let copier = Copier {
        only_once: true,
        report: {
            let reported = Arc::clone(&reported);
            Box::new(move |event| reported.lock().unwrap().push(event.to_string()))
        },
        ..Copier::new(link, &link.routes[0])
    };
    (copier, reported)
}

/// Copies what there is, and returns what the link reports.
fn copy(from: &str, to: &str, streams: [&str; 2]) -> Vec<String> {
    let (copier, reported) = copier(&link(from, to, streams));
    copier.run();
    let reported = reported.lock().unwrap();
    reported.clone()
}

/// What the link reports if it copies `count` messages from the one at `offset` on.
fn copied(offset: u64, count: usize) -> [String; 2] {
    [
        format!("copying from message {offset} on"),
        format!("the copy is complete ({count} messages copied)"),
    ]
}

/// Consumers of the copy get the same messages as those of the stream itself.
#[test]
fn a_copy_has_the_same_messages() {
    let compressed = RecordFlags::COMPRESSED.bits();
    let long = vec![b'x'; 300_000];
    let own = compress_payload(&long, &CompressConfig::default()).unwrap();
    let times = |delay, ttl| {
        let time = |seconds| (seconds > 0).then(|| Duration::from_secs(seconds));
        DeliveryTimes {
            delay: time(delay),
            ttl: time(ttl),
        }
    };
    for streams in [["", ""], ["", "copy"], ["orders", ""], ["orders", "copy"]] {
        let (from, to) = (Broker::new(), Broker::new());
        let mut client = Client::connect(&from.addr).unwrap();
        let headers = [
            times(0, 0).with_headers(b""),
            times(0, 0).with_headers(b"TTL1 is what the time to live begins with"),
            times(3_600, 0).with_headers(b"later"),
            times(0, 3_600).with_headers(b"not for long"),
            times(60, 3_600).with_headers(b""),
        ];
        for (number, headers) in (1..).zip(&headers) {
            for (subject, (flags, payload)) in
                ["", "a", "", "größe.42", "orders.new"].into_iter().zip([
                    (0, &b"short"[..]),
                    (0, b""),
                    (0, &long),
                    (compressed, &own.stored),
                    (compressed, b"\x01\0\0\0\0\x10\0\0\0nobody can read this"),
                ])
            {
                let message = PubBody {
                    timestamp_ms: 1_000 * number,
                    flags,
                    key: b"key",
                    headers,
                    ..message(payload)
                };
                let to = Destination::Exact {
                    stream: streams[0],
                    priority: 0,
                    subject,
                    after: None,
                };
                client.publish(to, &message).unwrap();
            }
        }
        let count = 5 * headers.len();
        assert_eq!(copy(&from.addr, &to.addr, streams), copied(0, count));

        let (here, there) = (from.read(streams[0]), to.read(streams[1]));
        assert_eq!([here.len(), there.len()], [count; 2]);
        for (here, there) in here.iter().zip(there) {
            // The destination calculates the time from the delay that is left.
            match [here.due_at_ms, there.due_at_ms] {
                [Some(here), Some(there)] => assert!(here.abs_diff(there) < 20_000),
                other => assert_eq!(other, [None, None]),
            }
            let due_at_ms = here.due_at_ms;
            assert_eq!(*here, Message { due_at_ms, ..there });
        }
        from.stop();
        to.stop();
    }
}

#[test]
fn a_copy_goes_on_where_it_was() {
    let streams = ["orders", "copy"];
    let (from, to) = (Broker::new(), Broker::new());
    let copy = || copy(&from.addr, &to.addr, streams);
    from.publish("orders", 0..10, "");
    assert_eq!(copy(), copied(0, 10));
    assert_eq!(copy(), copied(10, 0));
    from.publish("orders", 10..15, "");
    assert_eq!(copy(), copied(10, 5));
    assert_eq!(to.numbers("copy"), Vec::from_iter(0..15));
}

/// The connection to one of the brokers ends again and again, each time a few bytes later. So it also ends when a message is stored, but
/// the link does not know that yet.
#[test]
fn nothing_is_lost_or_there_twice_if_connections_end() {
    let streams = ["orders", "copy"];
    let try_all = |ends_at: usize, messages_every: usize| {
        let (from, to) = (Broker::new(), Broker::new());
        let head = || {
            let info = to.engine.with(|e| e.stream_info("copy").unwrap().head);
            info.unwrap()
        };
        let (mut count, mut rounds, mut stored) = (0, 0, 0);
        loop {
            if rounds % messages_every == 0 {
                from.publish(streams[0], count..count + 1, "");
                count += 1;
            }
            let before = head();
            let mut addresses = [from.addr.clone(), to.addr.clone()];
            let way = Way::to(&addresses[ends_at], 7 * rounds);
            addresses[ends_at].clone_from(&way.addr);
            let events = copy(&addresses[0], &addresses[1], streams);
            rounds += 1;
            if events.last().unwrap().contains("complete") {
                break;
            }
            stored += usize::from(head() > before);
            assert!(rounds < 1_000);
        }
        println!("{rounds} rounds, {stored} of them have ended after a message was stored");
        assert!(rounds > 50 && stored > 0, "{rounds}, {stored}");
        assert_eq!(copy(&from.addr, &to.addr, streams), copied(count.into(), 0));
        assert_eq!(to.numbers(streams[1]), Vec::from_iter(0..count));
    };
    thread::scope(|scope| {
        // All messages that come from the source arrive together or not at all, so there must not be too many of them.
        scope.spawn(|| try_all(0, 10));
        scope.spawn(|| try_all(1, 1));
    });
}

/// Copies messages while anything can happen to the two brokers.
struct Chaos {
    random: SplitMix64,
    /// The source and the destination. Each is only gone while it starts again.
    brokers: [Option<Broker>; 2],
    streams: [&'static str; 2],
    /// How many messages were published.
    count: u32,
    backup: Option<InMemoryFs>,
    /// Whether the destination can lose messages that it has got, and whether it has.
    can_lose: bool,
    has_lost: bool,
    /// Whether the power of the destination has failed while it was storing messages.
    was_interrupted: bool,
}

impl Chaos {
    fn below(&mut self, limit: u64) -> u64 {
        self.random.next_u64() % limit
    }

    fn broker(&self, which: usize) -> &Broker {
        self.brokers[which].as_ref().unwrap()
    }

    /// Stops a broker and starts it on the disk that `change` returns.
    fn start_again(&mut self, which: usize, stop: impl FnOnce(Broker) -> InMemoryFs) {
        let disk = stop(self.brokers[which].take().unwrap());
        self.brokers[which] = Some(Chaos::start(which, &disk));
    }

    fn start(which: usize, disk: &InMemoryFs) -> Broker {
        Broker::start_with(disk, |config| {
            config.compression = crate::CompressionArg::None;
            config.max_segment_bytes = 4_096;
            // Only the source deletes messages.
            config.max_messages = if which == 0 { 30 } else { 0 };
        })
    }

    fn publish(&mut self) {
        let more = u32::try_from(self.below(30)).unwrap();
        let numbers = self.count..self.count + more;
        self.count += more;
        self.broker(0)
            .publish(self.streams[0], numbers, &"x".repeat(300));
    }

    fn step(&mut self) {
        let which = usize::try_from(self.below(2)).unwrap();
        match self.below(14) {
            0..=2 => self.publish(),
            3..=7 => {
                let mut addresses = [0, 1].map(|which| self.broker(which).addr.clone());
                let most = usize::try_from(self.below(20_000)).unwrap();
                let way = Way::to(&addresses[which], most);
                addresses[which].clone_from(&way.addr);
                copy(&addresses[0], &addresses[1], self.streams);
            }
            8 => self.start_again(which, Broker::stop),
            9..=11 => {
                // Mostly while messages are on their way. The destination has opened its stream before, so it only writes some of these and
                // syncs them, and then the next ones. The second time, there are more of them.
                if self.below(3) > 0 {
                    copy(&self.broker(0).addr, &self.broker(1).addr, self.streams);
                    self.publish();
                    let control = self.broker(which).control.clone();
                    control.stop_after(control.change_count() + 1 + 2 * self.below(3));
                    copy(&self.broker(0).addr, &self.broker(1).addr, self.streams);
                    self.was_interrupted |= which == 1;
                }
                self.start_again(which, Broker::crash);
            }
            12 => {
                let mut backup = None;
                self.start_again(1, |broker| {
                    let disk = broker.stop();
                    let copy = InMemoryFs::new();
                    snapshot_data_dir(&disk, &copy).unwrap();
                    backup = Some(copy);
                    disk
                });
                self.backup = backup;
            }
            _ if !self.can_lose => {}
            _ => {
                let disk = InMemoryFs::new();
                if let Some(backup) = &self.backup {
                    restore_data_dir(backup, &disk, false).unwrap();
                }
                self.has_lost = true;
                self.start_again(1, |broker| {
                    broker.crash();
                    disk
                });
            }
        }
    }
}

/// Whatever happens to the two brokers: in the end, the destination has every message that the source still has, in the right order. None
/// is there twice, unless the power of the destination has failed while it was storing messages. If it has never lost any that it had
/// confirmed, it also has all that the source has deleted since the first copy.
#[test]
fn a_copy_is_complete_whatever_happens() {
    let all_streams = [["", ""], ["", "copy"], ["orders", ""], ["orders", "copy"]];
    let run = |seed: u64| {
        let disks = [InMemoryFs::new(), InMemoryFs::new()];
        let mut chaos = Chaos {
            random: SplitMix64::new(seed),
            brokers: [0, 1].map(|which| Some(Chaos::start(which, &disks[which]))),
            streams: all_streams[usize::try_from(seed % 4).unwrap()],
            count: 0,
            backup: None,
            can_lose: seed % 8 < 4,
            has_lost: false,
            was_interrupted: false,
        };
        chaos.broker(0).publish(chaos.streams[0], 0..1, "");
        chaos.count = 1;
        let _ = copy(&chaos.broker(0).addr, &chaos.broker(1).addr, chaos.streams);
        for _ in 0..40 {
            chaos.step();
        }
        let events = copy(&chaos.broker(0).addr, &chaos.broker(1).addr, chaos.streams);
        assert!(events.last().unwrap().contains("complete"), "{events:?}");
        let here = chaos.broker(0).numbers(chaos.streams[0]);
        let there = chaos.broker(1).numbers(chaos.streams[1]);
        println!(
            "{seed}: {} {} {} {:?}",
            chaos.count,
            here.len(),
            there.len(),
            chaos.has_lost
        );
        // If one comes again, so do all after it. So the last copies count.
        let places: BTreeMap<_, _> = there.iter().zip(0..).collect();
        let is_once = places.len() == there.len();
        assert!(is_once || chaos.was_interrupted, "{there:?}");
        let mut pairs = places.values().zip(places.values().skip(1));
        assert!(pairs.all(|(one, next)| one < next), "{there:?}");
        let there: Vec<_> = places.into_keys().copied().collect();
        assert!(there.ends_with(&here), "{here:?} {there:?}");
        if !chaos.has_lost {
            assert_eq!(there, Vec::from_iter(0..chaos.count));
        }
    };
    // Each run makes many connections. With ten times as many, the system would have no ports left.
    let first = seeds(0..40).start;
    thread::scope(|scope| {
        for number in 0..8 {
            let seeds = (first + number..first + 40).step_by(8);
            scope.spawn(move || seeds.for_each(run));
        }
    });
}

/// The disk of the destination has written the last messages, but not one in front of them. Then the link copies this one again, and does
/// not take the later ones for a sign that it is there.
#[test]
fn what_the_destination_has_lost_is_copied_again() {
    let streams = ["orders", "copy"];
    let (from, to) = (Broker::new(), Broker::new());
    from.publish("orders", 0..10, "text");
    assert_eq!(copy(&from.addr, &to.addr, streams), copied(0, 10));
    let disk = to.crash();
    let log = StreamLog::Named("copy".to_owned());
    let dir = log.dir(&disk).unwrap().unwrap();
    let mut segments = dir.list().unwrap().into_iter();
    let newest = segments.rfind(|name| name.starts_with("seg-"));
    let newest = dir.open(&newest.unwrap()).unwrap();
    let content = newest.snapshot();
    let mut places = content.windows(6);
    let at = places.position(|bytes| bytes == b"7 text").unwrap();
    newest.write_all_at(&[0; 6], at as u64).unwrap();

    let to = Broker::start(&disk);
    assert_eq!(copy(&from.addr, &to.addr, streams), copied(7, 3));
    let expected = [0, 1, 2, 3, 4, 5, 6, 8, 9, 7, 8, 9];
    assert_eq!(to.numbers("copy"), expected);
    from.publish("orders", 10..12, "text");
    let to = Broker::start(&to.crash());
    assert_eq!(copy(&from.addr, &to.addr, streams), copied(10, 2));
    let expected = [&expected[..], &[10, 11]].concat();
    assert_eq!(to.numbers("copy"), expected);
}

#[test]
fn the_link_reports_which_messages_are_missing() {
    let streams = ["orders", "copy"];
    let log = StreamLog::Named("orders".to_owned());
    let (from, to) = (Broker::new(), Broker::new());
    from.publish("orders", 0..5, "");
    assert_eq!(copy(&from.addr, &to.addr, streams), copied(0, 5));
    from.publish("orders", 5..10, "");
    let disk = from.stop();
    purge_log(&disk, SystemClock::new(), &log).unwrap();
    let from = Broker::start(&disk);
    from.publish("orders", 10..15, "");
    let disk = from.stop();
    let dir = log.dir(&disk).unwrap().unwrap();
    let mut segments = dir.list().unwrap().into_iter();
    let newest = segments.rfind(|name| name.starts_with("seg-"));
    let newest = dir.open(&newest.unwrap()).unwrap();
    let content = newest.snapshot();
    let at = content
        .windows(3)
        .position(|bytes| bytes == b"12 ")
        .unwrap();
    newest.write_all_at(b"X", at as u64).unwrap();
    let from = Broker::start(&disk);
    let missing = |messages: &str| format!("{messages} at the source");
    let [damaged, complete] = [
        missing("message 12 cannot be copied: damaged"),
        "the copy is complete (4 messages copied)".to_owned(),
    ];
    assert_eq!(
        copy(&from.addr, &to.addr, streams),
        [
            "copying from message 5 on",
            &missing("messages 5 to 9 cannot be copied: deleted"),
            &damaged,
            &complete,
        ]
    );
    assert_eq!(to.numbers("copy"), [0, 1, 2, 3, 4, 10, 11, 13, 14]);

    // Those that were deleted before are no part of a new copy.
    let to = Broker::new();
    let anew = "the destination has nothing of this copy, so it gets all messages again";
    assert_eq!(
        copy(&from.addr, &to.addr, streams),
        [anew, &damaged, &complete]
    );
    assert_eq!(to.numbers("copy"), [10, 11, 13, 14]);

    // This one has messages of somebody else.
    let to = Broker::new();
    to.publish("copy", 100..101, "");
    from.publish("orders", 15..16, "");
    let unsure = "the destination does not know how far this copy has got; it goes on with message 15, so a few can be there twice";
    let complete = "the copy is complete (1 messages copied)";
    assert_eq!(copy(&from.addr, &to.addr, streams), [unsure, complete]);
    assert_eq!(to.numbers("copy"), [100, 15]);
}

/// If the link fails before the destination has got the next message, it finds the missing ones again.
#[test]
fn what_is_missing_is_reported_once() {
    let streams = ["orders", "copy"];
    let (from, to) = (Broker::new(), Broker::new());
    from.publish("orders", 0..5, "");
    copy(&from.addr, &to.addr, streams);
    from.publish("orders", 5..10, "");
    let disk = from.stop();
    let log = StreamLog::Named("orders".to_owned());
    purge_log(&disk, SystemClock::new(), &log).unwrap();
    let from = Broker::start(&disk);
    from.publish("orders", 10..15, "");

    let (mut copier, reported) = copier(&link(&from.addr, &to.addr, streams));
    let is_complete = (0..200).any(|round| {
        let way = Way::to(&to.addr, 10 * round);
        copier.link = link(&from.addr, &way.addr, streams);
        copier.run();
        let events = reported.lock().unwrap();
        events.last().unwrap().contains("complete")
    });
    assert!(is_complete);
    let events = reported.lock().unwrap();
    let is_missing = |event: &&String| event.contains("messages 5 to 9 cannot be copied");
    assert_eq!(events.iter().filter(is_missing).count(), 1);
    let failures = events.iter().skip_while(|event| !is_missing(event)).count() - 1;
    println!("{failures} failures after that");
    assert!(failures > 5);
    let numbers = [Vec::from_iter(0..5), Vec::from_iter(10..15)].concat();
    assert_eq!(to.numbers("copy"), numbers);

    // Another destination misses them, too. But they have been there before its copy begins.
    drop(events);
    let to = Broker::new();
    copier.link = link(&from.addr, &to.addr, streams);
    copier.run();
    assert_eq!(to.numbers("copy"), Vec::from_iter(10..15));
}

/// It does not wait for the next message until it says that the copy is complete, and it knows how much is missing while it cannot
/// copy anything.
#[test]
fn a_running_link_knows_how_far_it_has_got() {
    let (from, to) = (Broker::new(), Broker::new());
    from.publish("orders", 0..3, "");
    let way = Way::to(&to.addr, usize::MAX);
    let link = link(&from.addr, &way.addr, ["orders", "copy"]);
    let is_over = Arc::new(AtomicBool::new(false));
    let (sender, events) = std::sync::mpsc::channel();
    let copier = Copier {
        is_over: {
            let is_over = Arc::clone(&is_over);
            Box::new(move || is_over.load(Ordering::Acquire))
        },
        report: Box::new(move |event| sender.send(event.to_string()).unwrap()),
        ..Copier::new(&link, &link.routes[0])
    };
    let metrics = Arc::clone(&copier.metrics);
    assert_eq!(metrics.lag(), None);
    let copying = thread::spawn(move || copier.run());
    let next_event = || events.recv_timeout(WAIT / 2).unwrap();
    let wait_for = |copied: u64, lag: u64| {
        let start = Instant::now();
        while (metrics.copied(), metrics.lag()) != (copied, Some(lag)) {
            assert!(start.elapsed() < WAIT / 2, "{metrics:?}");
            sleep(Duration::from_millis(5));
        }
    };
    assert_eq!([next_event(), next_event()], copied(0, 3));
    wait_for(3, 0);
    from.publish("orders", 3..5, "");
    wait_for(5, 0);

    let addr = way.addr.clone();
    way.is_closed.store(true, Ordering::Release);
    to.stop();
    from.publish("orders", 5..12, "");
    wait_for(5, 7);
    let failure = next_event();
    let expected = format!("copying to the broker at {addr}: ");
    assert!(failure.starts_with(&expected), "{failure}");

    // It does not rest until the end of its pause if somebody ends it.
    is_over.store(true, Ordering::Release);
    copying.join().unwrap();
    let expected = format!("connecting to broker at {addr}: ");
    assert!(events.iter().all(|event| event.starts_with(&expected)));
}

/// A broker takes messages that are a little larger than those that a copy can have.
#[test]
fn a_message_that_is_too_large_does_not_stop_a_link() {
    let from = Broker::start_with(&InMemoryFs::new(), |config| {
        config.compression = crate::CompressionArg::None;
    });
    let to = Broker::new();
    let mut client = Client::connect(&from.addr).unwrap();
    let largest = vec![b'x'; 16_842_722];
    for payload in [&b"0 "[..], &largest, b"2 "] {
        client.publish_to("", &message(payload)).unwrap();
    }
    let too_large = "message 1 cannot be copied: too large for a copy".to_owned();
    let [begins, complete] = copied(0, 2);
    let events = copy(&from.addr, &to.addr, ["", "copy"]);
    assert_eq!(events, [begins, too_large, complete]);
    assert_eq!(to.numbers("copy"), [0, 2]);
}

#[test]
fn the_link_says_why_it_cannot_copy() {
    let (from, to) = (Broker::new(), Broker::new());
    let mut client = Client::connect(&from.addr).unwrap();
    client.declare_partitioned_stream("parts", 2).unwrap();
    from.publish("orders", 0..1, "");
    for (addr, streams, error) in [
        (
            &*to.addr,
            ["nothing", "copy"],
            "there is no such stream at ",
        ),
        (
            &to.addr,
            ["parts", "copy"],
            "this stream has partitions or priority levels at ",
        ),
        (
            &from.addr,
            ["orders", "orders"],
            "the source and the destination are one and the same stream",
        ),
        (
            "127.0.0.1:1",
            ["orders", "copy"],
            "connecting to broker at 127.0.0.1:1: ",
        ),
    ] {
        let events = copy(&from.addr, addr, streams);
        assert!(
            events.len() == 1 && events[0].starts_with(error),
            "{events:?}"
        );
    }

    // Nobody can read many messages of one stream at once if all streams are in one log.
    let shared = Broker::start_with(&InMemoryFs::new(), |config| {
        config.storage_mode = crate::StorageModeArg::SharedWal;
    });
    shared.publish("orders", 0..1, "");
    let events = copy(&shared.addr, &to.addr, ["orders", "copy"]);
    let error = "groups cannot stream if the streams of the broker share a log";
    assert!(
        events.len() == 1 && events[0].ends_with(error),
        "{events:?}"
    );
}

/// It would store the question which number is the next one, or the messages without their subjects.
#[test]
fn a_broker_that_is_too_old_gets_nothing() {
    let (from, to) = (Broker::new(), Broker::new());
    from.publish("orders", 0..1, "");
    let old = |broker: &Broker, how: PassOn| Way::with(&broker.addr, usize::MAX, how);
    for (is_source, how) in [
        (true, pass_on_without_histories as PassOn),
        (true, pass_on_without_subjects),
        (false, pass_on_without_histories),
        (false, pass_on_without_pub_to_subject),
    ] {
        let old = old(if is_source { &from } else { &to }, how);
        let (from, to) = if is_source {
            (&old.addr, &to.addr)
        } else {
            (&from.addr, &old.addr)
        };
        let error = format!(
            "the broker at {} is too old for links, so update it first",
            old.addr
        );
        assert_eq!(copy(from, to, ["orders", "copy"]), [error]);
    }
    let mut client = Client::connect(&to.addr).unwrap();
    assert!(!client.stream_info("copy").unwrap().exists);

    // Each of the two only has to know its own part.
    let from = old(&from, pass_on_without_pub_to_subject);
    let to = old(&to, pass_on_without_subjects);
    assert_eq!(copy(&from.addr, &to.addr, ["orders", "copy"]), copied(0, 1));
}

/// A consumer that only wants some subjects names no stream. So somebody has to say once at the destination where they are.
#[test]
fn consumers_of_a_copy_can_choose_subjects() {
    let (from, to) = (Broker::new(), Broker::new());
    let mut client = Client::connect(&from.addr).unwrap();
    client.bind_subject("orders", "orders.>").unwrap();
    let subjects = ["orders.eu.new", "orders.us.new", "orders.eu.paid"];
    for subject in subjects {
        let message = message(subject.as_bytes());
        client.publish_subject(subject, &message).unwrap();
    }
    client.publish_to("orders", &message(b"none")).unwrap();
    let events = copy(&from.addr, &to.addr, ["orders", "copy"]);
    assert_eq!(events, copied(0, 4));

    let mut client = Client::connect(&to.addr).unwrap();
    client.bind_subject("copy", "orders.>").unwrap();
    client
        .subscribe_subject_filtered("orders.eu.*", "test")
        .unwrap();
    let messages = client.fetch(10).unwrap().messages;
    let got: Vec<_> = messages.iter().map(|it| &it.subject[..]).collect();
    assert_eq!(got, [subjects[0], subjects[2]]);
}

/// The user of the link has a tenant at the destination, whose name is one more part of each subject there. So one that has all 32 parts
/// already is too much.
#[test]
fn a_subject_that_the_destination_cannot_have_does_not_stop_a_link() {
    let users = r#"
        [[identity]]
        name = "ops"
        tenant = "acme"
        scopes = ["publish", "subscribe"]
        token_hashes = ["f5b8221f952b0fd34964e3812afb5758afe04d8a8dc6d2b4ddec17fa40dd6200"]
    "#;
    let users = auth_file::parse(users, "users").unwrap().config;
    let dir = tempfile::tempdir().unwrap();
    let token_file = dir.path().join("token");
    std::fs::write(&token_file, "token-of-ops\n").unwrap();
    std::fs::set_permissions(&token_file, Permissions::from_mode(0o600)).unwrap();

    let from = Broker::new();
    let to = Broker::start_for(Some(users), &InMemoryFs::new(), |_| {});
    let mut client = Client::connect(&from.addr).unwrap();
    let parts = |count| vec!["x"; count].join(".");
    let subjects = [32, 31, 1, 32, 32, 31, 32].map(parts);
    for subject in &subjects {
        let to = Destination::Exact {
            stream: "orders",
            priority: 0,
            subject,
            after: None,
        };
        client.publish(to, &message(subject.as_bytes())).unwrap();
    }
    let mut link = link(&from.addr, &to.addr, ["orders", "copy"]);
    let login = &mut Arc::get_mut(&mut link).unwrap().to.token_file;
    *login = Some(token_file.to_str().unwrap().to_owned());
    let (copier, reported) = copier(&link);
    let run = || {
        copier.run();
        std::mem::take(&mut *reported.lock().unwrap())
    };
    let missing = |offset| {
        format!("message {offset} cannot be copied: the destination cannot have its subject")
    };
    let [begins, complete] = copied(0, 3);
    let expected = [
        begins,
        missing(0),
        missing(3),
        missing(4),
        missing(6),
        complete,
    ];
    assert_eq!(run(), expected);
    let got = to.read_as(Some("token-of-ops"), "copy");
    let got: Vec<_> = got.into_iter().map(|it| (it.subject, it.payload)).collect();
    let expected = [1, 2, 5].map(|at: usize| {
        let subject = subjects[at].clone();
        (subject.clone(), subject.into_bytes())
    });
    assert_eq!(got, expected);
    // It does not say it again, but the last one is still the next to copy.
    assert_eq!(run(), copied(6, 3));
}

/// Says that it is over when it is dropped, also if a test fails. Otherwise, the threads that wait for that would never end.
struct Over<'a>(&'a AtomicBool);

impl Drop for Over<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// For example on two machines, so that the copy goes on if one of them fails.
#[test]
fn a_link_can_run_twice_at_the_same_time() {
    let streams = ["orders", "copy"];
    let (from, to) = (Broker::new(), Broker::new());
    let is_over = AtomicBool::new(false);
    from.publish("orders", 0..1, "");
    let rounds = [AtomicU32::new(0), AtomicU32::new(0)];
    let link = |rounds: &AtomicU32| {
        while !is_over.load(Ordering::Acquire) {
            let events = copy(&from.addr, &to.addr, streams);
            assert!(events.last().unwrap().contains("complete"), "{events:?}");
            rounds.fetch_add(1, Ordering::Release);
        }
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut count = 1;
    thread::scope(|scope| {
        for rounds in &rounds {
            scope.spawn(move || link(rounds));
        }
        let _over = Over(&is_over);
        // How many messages that takes depends on how busy the machine is.
        let is_slow = |rounds: &AtomicU32| rounds.load(Ordering::Acquire) <= 10;
        while count < 300 || rounds.iter().any(is_slow) {
            assert!(Instant::now() < deadline, "{rounds:?}");
            from.publish("orders", count..count + 1, "");
            count += 1;
        }
    });
    println!("{rounds:?} rounds, {count} messages");
    copy(&from.addr, &to.addr, streams);
    assert_eq!(to.numbers("copy"), Vec::from_iter(0..count));
}

/// The messages of several sites can go into the same stream.
#[test]
fn copies_can_share_a_stream() {
    let (sites, hub) = ([Broker::new(), Broker::new()], Broker::new());
    let streams = ["orders", "all"];
    for round in 0..3 {
        for (site, broker) in (0..).zip(&sites) {
            let first = 1000 * site + 100 * round;
            broker.publish("orders", first..first + 100, "");
            let way = Way::to(&hub.addr, 3_000);
            copy(&broker.addr, &way.addr, streams);
        }
    }
    for broker in &sites {
        let events = copy(&broker.addr, &hub.addr, streams);
        assert!(events.last().unwrap().contains("complete"), "{events:?}");
    }
    let all = hub.numbers("all");
    assert_eq!(all.len(), 600);
    for first in [0, 1000] {
        let of_site = all.iter().copied().filter(|n| n / 1000 == first / 1000);
        assert_eq!(Vec::from_iter(of_site), Vec::from_iter(first..first + 300));
    }
}

/// The messages with one key stay in their order.
#[test]
fn a_copy_can_have_partitions() {
    let (from, to) = (Broker::new(), Broker::new());
    let mut client = Client::connect(&to.addr).unwrap();
    client.declare_partitioned_stream("copy", 3).unwrap();
    let mut source = Client::connect(&from.addr).unwrap();
    for number in 0..100_u32 {
        let (key, payload) = (
            [b'a' + u8::try_from(number % 10).unwrap()],
            number.to_string(),
        );
        let message = PubBody {
            key: &key,
            ..message(payload.as_bytes())
        };
        source.publish_to("orders", &message).unwrap();
        if number % 30 == 7 {
            let way = Way::to(&to.addr, 2_000);
            copy(&from.addr, &way.addr, ["orders", "copy"]);
        }
    }
    let events = copy(&from.addr, &to.addr, ["orders", "copy"]);
    assert!(events[1].starts_with("the copy is complete"), "{events:?}");
    let mut all = Vec::new();
    for partition in 0..3 {
        client
            .subscribe_to_partition("copy", partition, "test")
            .unwrap();
        let mut last = [None; 256];
        loop {
            let messages = client.fetch(10).unwrap().messages;
            if messages.is_empty() {
                break;
            }
            for message in messages {
                let number: u32 = String::from_utf8(message.payload).unwrap().parse().unwrap();
                let before = last[usize::from(message.key[0])].replace(number);
                assert!(before < Some(number));
                client.ack(message.offset, message.generation).unwrap();
                all.push(number);
            }
        }
    }
    all.sort_unstable();
    assert_eq!(all, Vec::from_iter(0..100));
}
