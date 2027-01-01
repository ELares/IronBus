// SPDX-License-Identifier: MIT OR Apache-2.0
use super::super::identity::Identity;
use super::*;
use ironbus_storage::fs::InMemoryFs;
use ironbus_storage::sim::{seeds, SplitMix64};
use raft::eraftpb::{Entry, MessageType};
use std::net::{Shutdown, TcpListener};

type Greeted = Result<(Link, Greeting, Fit), LinkError>;

impl Link {
    /// The next message. The other node must not want anything else.
    fn next_message(&mut self) -> Result<Message, LinkError> {
        match self.next_request()? {
            Request::Message(message, _) => Ok(message),
            Request::Bytes(needs) => panic!("{needs:?}"),
        }
    }
}

/// What a node says that belongs to no cluster yet.
fn greeting(node: u16) -> Greeting {
    let identity = Identity::open(&InMemoryFs::new(), node.into(), vec![1, 2, 3], false).unwrap();
    Greeting {
        card: identity.card().clone(),
        client_port: 7000 + node,
    }
}

fn secret(text: &str) -> PeerKey {
    PeerKey::from_secret_bytes(text.as_bytes())
}

fn pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let one = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    (one, listener.accept().unwrap().0)
}

/// `caller` says hello to node `to` on the first stream, and `other` answers on the second one.
fn greet_on(
    streams: (TcpStream, TcpStream),
    (caller, to, first_secret): (&Greeting, u64, Option<PeerKey>),
    (other, second_secret): (&Greeting, Option<PeerKey>),
) -> (Greeted, Greeted) {
    let runs = Arc::new(AtomicBool::new(false));
    std::thread::scope(|threads| {
        let answer =
            threads.spawn(|| Link::answer(streams.1, other, second_secret.as_ref(), &runs));
        let call = Link::call(streams.0, caller, to, first_secret.as_ref(), &runs);
        (call, answer.join().unwrap())
    })
}

fn message(from: u64, to: u64, sizes: &[usize]) -> Message {
    let entries = sizes.iter().map(|size| Entry {
        data: vec![7; *size].into(),
        ..Entry::default()
    });
    Message {
        msg_type: MessageType::MsgAppend,
        from,
        to,
        entries: entries.collect::<Vec<_>>().into(),
        ..Message::default()
    }
}

#[test]
fn two_nodes_say_who_they_are() {
    let (one, two) = (greeting(1), greeting(2));
    for has_secret in [false, true] {
        let secret = || has_secret.then(|| secret("a"));
        let (first, second) = greet_on(pair(), (&one, 2, secret()), (&two, secret()));
        let (mut first, other, fit) = first.unwrap();
        assert_eq!((other, fit), (two.clone(), Fit::BothNew));
        let (mut second, other, fit) = second.unwrap();
        assert_eq!((other, fit), (one.clone(), Fit::BothNew));

        let small = message(1, 2, &[1, 0, 100]);
        let large = message(1, 2, &[600 << 10]);
        first.ping().unwrap();
        first.add(&small).unwrap();
        first.add(&large).unwrap();
        assert!(first.waiting() > 600 << 10);
        std::thread::scope(|threads| {
            let received = threads.spawn(|| [(); 2].map(|()| second.next_message().unwrap()));
            first.flush().unwrap();
            assert_eq!(received.join().unwrap(), [small.clone(), large]);
        });
        // One that is too large does not end the connection.
        assert!(first.add(&message(1, 2, &[5 << 20])).is_err());
        first.add(&small).unwrap();
        first.flush().unwrap();
        assert_eq!(second.next_message().unwrap(), small);
        // Nobody can speak for another node.
        first.add(&message(3, 2, &[1])).unwrap();
        first.flush().unwrap();
        let error = second.next_message().unwrap_err();
        assert!(matches!(error, LinkError::DoesNotFit(_)), "{error}");
        drop(first);
        let error = second.next_message().unwrap_err();
        assert!(matches!(error, LinkError::Io(_)), "{error}");
    }
}

/// A node asks for each part of the files, so both know whether the other one goes on. If one of them does not, it says why.
#[test]
fn files_come_in_parts() {
    let (one, two) = (greeting(1), greeting(2));
    let (first, second) = greet_on(pair(), (&one, 2, None), (&two, None));
    let (mut sender, mut receiver) = (first.unwrap().0, second.unwrap().0);
    let parts = [vec![1; 3 << 20], Vec::new(), vec![7]];
    let taken = std::thread::scope(|threads| {
        let taken = threads.spawn(|| {
            let mut taken = Vec::new();
            loop {
                // It is busy, but still there.
                receiver.ping().unwrap();
                let files = receiver.next_files().unwrap();
                taken.push(files.part().to_vec());
                if files.is_last {
                    receiver.say_ready().unwrap();
                    return taken;
                }
            }
        });
        for (at, part) in parts.iter().enumerate() {
            sender.wait_until_ready().unwrap();
            sender.send_files(part, at == 2).unwrap();
        }
        sender.wait_until_ready().unwrap();
        taken.join().unwrap()
    });
    assert_eq!(taken, parts);

    let is_error = |result: Result<(), LinkError>, expected: &str| {
        let Err(LinkError::DoesNotFit(text)) = result else {
            panic!("{expected}: {result:?}");
        };
        assert_eq!(text, expected);
    };
    receiver.refuse("the disk is full").unwrap();
    is_error(sender.wait_until_ready(), "the disk is full");
    sender.refuse("it has ended").unwrap();
    is_error(receiver.next_files().map(drop), "it has ended");
    sender.wait_until_ready().unwrap();
    // These come at the wrong time.
    sender.say_ready().unwrap();
    is_error(receiver.next_files().map(drop), NOT_ASKED_FOR);
    sender.send_files(b"a", false).unwrap();
    is_error(receiver.next_message().map(drop), NOT_ASKED_FOR);
    receiver.send_files(b"a", true).unwrap();
    sender.wait_until_ready().unwrap();
    is_error(sender.wait_until_ready(), NOT_ASKED_FOR);
}

/// Both nodes say the same reason in their log.
/// A node with damaged files can ask for good bytes.
#[test]
fn a_node_says_which_bytes_it_needs() {
    let (mut asks, mut gives) = connected();
    let some = Needs {
        log: "streams/orders".to_owned(),
        segment_id: 7,
        extent: Extent {
            start: 64,
            end: Some(u64::MAX),
        },
        last_change: 12,
    };
    let all = Needs {
        log: String::new(),
        segment_id: 0,
        extent: Extent {
            start: 0,
            end: None,
        },
        last_change: 0,
    };
    for needs in [some, all] {
        asks.ask_for(&needs).unwrap();
        let Request::Bytes(wanted) = gives.next_request().unwrap() else {
            panic!("a message instead of {needs:?}");
        };
        assert_eq!(wanted, needs);
        let bytes = needs.to_bytes();
        for bad in [&bytes[..31], &[&bytes[..], &[0xFF]].concat()] {
            asks.send(Kind::Needs, bad).unwrap();
            let error = gives.next_request().map(drop).unwrap_err();
            assert!(matches!(error, LinkError::DoesNotFit(_)), "{error}");
        }
    }
}

#[test]
fn nodes_that_do_not_fit_say_why() {
    let (one, two) = (greeting(1), greeting(2));
    let mut other_settings = two.clone();
    other_settings.card.settings = vec![1, 2];
    for (caller, answerer, texts) in [
        (
            (&one, 2, None),
            (&two, Some(secret("a"))),
            ["node 1 has no cluster secret"; 2],
        ),
        (
            (&one, 2, Some(secret("a"))),
            (&two, None),
            ["node 2 has no cluster secret"; 2],
        ),
        (
            (&one, 2, Some(secret("a"))),
            (&two, Some(secret("b"))),
            ["have different cluster secrets"; 2],
        ),
        (
            (&one, 3, None),
            (&two, None),
            [
                "node 2 answers at the address of node 3",
                "node 1 wants to talk to node 3, but this is node 2",
            ],
        ),
        // The address of node 2 leads to this node itself.
        (
            (&one, 2, None),
            (&greeting(1), None),
            [
                "node 1 answers at the address of node 2",
                "node 1 wants to talk to node 2, but this is node 1",
            ],
        ),
        (
            (&greeting(2), 2, None),
            (&two, None),
            ["there is another node with the number 2"; 2],
        ),
        (
            (&one, 2, None),
            (&other_settings, None),
            ["their settings do not fit"; 2],
        ),
    ] {
        let (first, second) = greet_on(pair(), caller, answerer);
        for (found, text) in [first, second].into_iter().zip(texts) {
            let Err(LinkError::DoesNotFit(found)) = found else {
                panic!("{text}: {found:?}");
            };
            assert!(found.contains(text), "{found}");
        }
    }
}

#[test]
fn something_else_at_the_other_end_is_no_node() {
    let runs = Arc::new(AtomicBool::new(false));
    let newer = {
        let mut bytes = Hello::new(1, 2, false).unwrap().to_bytes();
        bytes[4] += 1;
        bytes
    };
    for (bytes, text) in [
        (&[b'x'; HELLO_BYTES][..], "there is no node of a cluster"),
        (&newer, "another version"),
    ] {
        let (mut stream, other) = pair();
        stream.write_all(bytes).unwrap();
        let error = Link::answer(other, &greeting(2), None, &runs).unwrap_err();
        assert!(error.to_string().contains(text), "{error}");
        let (mut stream, other) = pair();
        stream.write_all(bytes).unwrap();
        let error = Link::call(other, &greeting(2), 1, None, &runs).unwrap_err();
        assert!(error.to_string().contains(text), "{error}");
    }
    let (stream, other) = pair();
    stream.shutdown(Shutdown::Write).unwrap();
    let error = Link::answer(other, &greeting(2), None, &runs).unwrap_err();
    assert!(matches!(error, LinkError::Io(_)), "{error}");
}

/// Passes on what comes on the first stream, and returns it. `change` can do something to it.
fn pass_on(from: TcpStream, mut to: TcpStream, change: impl Fn(usize, &mut Vec<u8>)) -> Vec<u8> {
    let (mut from, mut all) = (from, Vec::new());
    let mut buf = [0; 1000];
    while let Ok(len @ 1..) = from.read(&mut buf) {
        let mut bytes = buf[..len].to_vec();
        change(all.len(), &mut bytes);
        all.extend_from_slice(&bytes);
        if to.write_all(&bytes).is_err() {
            break;
        }
    }
    let _ = to.shutdown(Shutdown::Write);
    all
}

/// Somebody between the nodes cannot change anything, or use it later.
#[test]
fn nobody_without_the_secret_can_speak_for_a_node() {
    let (one, two) = (greeting(1), greeting(2));
    // The first byte that is changed. Without a change, both are content.
    for at in [
        None,
        Some(6),
        Some(25),
        Some(HELLO_BYTES + 2),
        Some(HELLO_BYTES + 20),
        Some(HELLO_BYTES + 80),
    ] {
        let ((caller, near), (far, answerer)) = (pair(), pair());
        let change = |start: usize, bytes: &mut Vec<u8>| {
            let place = at.and_then(|at| at.checked_sub(start));
            if let Some(byte) = place.and_then(|place| bytes.get_mut(place)) {
                *byte ^= 1;
            }
        };
        let (first, second, seen) = std::thread::scope(|threads| {
            let (near_too, far_too) = (near.try_clone().unwrap(), far.try_clone().unwrap());
            let forth = threads.spawn(move || pass_on(near, far, change));
            threads.spawn(|| pass_on(far_too, near_too, |_, _| {}));
            let streams = (caller, answerer);
            let (first, second) = greet_on(
                streams,
                (&one, 2, Some(secret("a"))),
                (&two, Some(secret("a"))),
            );
            let (first, second) = (first.map(drop), second.map(drop));
            (first, second, forth.join().unwrap())
        });
        assert_eq!(first.is_ok(), at.is_none(), "{at:?}");
        assert_eq!(second.is_ok(), at.is_none(), "{at:?}");
        if at.is_none() {
            // All that was said, once more.
            let (mut stream, answerer) = pair();
            stream.write_all(&seen).unwrap();
            let runs = Arc::new(AtomicBool::new(false));
            let error = Link::answer(answerer, &two, Some(&secret("a")), &runs).unwrap_err();
            assert!(
                error.to_string().contains("different cluster secrets"),
                "{error}"
            );
        }
    }
}

/// A frame counts only once, only in its place, and only in its direction.
#[test]
fn each_seal_is_different() {
    let (one, two) = (
        Hello::new(1, 2, true).unwrap(),
        Hello::new(2, 1, true).unwrap(),
    );
    let seals = |secret: Option<PeerKey>, has_called| {
        let (stream, _) = pair();
        let mut link = Link::new(stream, 1, 2, &Arc::default()).unwrap();
        link.set_keys(secret.as_ref(), [&one, &two], has_called);
        let [first, second] = [(); 2].map(|()| link.sends.next(b"abc"));
        [first, second, link.receives.next(b"abc")]
    };
    let [first, second, received] = seals(Some(secret("a")), true);
    // The other node has it the other way round.
    let [other_first, _, other_received] = seals(Some(secret("a")), false);
    assert_eq!([other_first, other_received], [received, first]);
    let all = [first, second, received, seals(Some(secret("b")), true)[0]];
    let without = seals(None, true);
    assert_ne!(without[0], without[1]);
    for (n, seal) in all.iter().enumerate() {
        assert!(!all[..n].contains(seal), "{n}");
        assert!(!without.contains(seal), "{n}");
    }
}

/// Whoever reaches the port of a cluster without a secret can send anything.
#[test]
fn a_hostile_message_is_refused() {
    let content = |body: &[u8]| [&[Kind::Message as u8], body].concat();

    // No real message is deeper than one with a snapshot, which has the list of the members in it.
    let mut real = message(1, 2, &[1, 0, 100]);
    let metadata = real.mut_snapshot().mut_metadata();
    metadata.mut_conf_state().set_voters(vec![1, 2, 3]);
    let body = real.write_to_bytes().unwrap();
    assert_eq!(decode(content(&body)), Some(real));
    assert_eq!(decode(content(&[&body[..], &[0]].concat())), None);

    // Groups in each other, in field 100, which messages do not have. Who goes into each of them needs a large stack.
    let groups = move |depth: usize| {
        let (start, end) = ([0xa3, 6], [0xa4, 6]);
        content(&[start.repeat(depth), end.repeat(depth)].concat())
    };
    let depths = [(1, true), (2, false), (100_000, false)];
    let small = std::thread::Builder::new().stack_size(256 << 10);
    let reader = small.spawn(move || depths.map(|(depth, _)| decode(groups(depth)).is_some()));
    assert_eq!(
        reader.unwrap().join().unwrap(),
        depths.map(|(_, fits)| fits)
    );

    // Whatever comes, the node goes on.
    let mut random = SplitMix64::new(seeds(7..8).start);
    let mut below = |end: usize| usize::try_from(random.next_u64() % end as u64).unwrap();
    let mut refused = 0;
    for round in 0..20_000 {
        let mut bytes = body.clone();
        if round % 2 == 0 {
            bytes.truncate(below(60));
            bytes.fill_with(|| below(256).to_le_bytes()[0]);
        } else {
            let at = below(bytes.len());
            bytes[at] = below(256).to_le_bytes()[0];
        }
        refused += u32::from(decode(content(&bytes)).is_none());
    }
    assert!((1_000..19_000).contains(&refused), "{refused}");
}

/// Two nodes that are connected.
fn connected() -> (Link, Link) {
    let (first, second) = greet_on(
        pair(),
        (&greeting(1), 2, Some(secret("a"))),
        (&greeting(2), Some(secret("a"))),
    );
    (first.unwrap().0, second.unwrap().0)
}

/// Looks again and again whether the other node is there. Returns when it is not, and after how long that is.
fn look_until_it_is_gone(link: &mut Link) -> (LinkError, Duration) {
    let start = Instant::now();
    loop {
        if let Err(error) = link.look() {
            return (error, start.elapsed());
        }
        assert!(start.elapsed() < NO_SIGN * 5, "it does not notice");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A node only sends on its connection to another one. So nothing else tells it that this one is gone: what it writes only goes to its own
/// system, and that finds nothing wrong with it for many minutes.
#[test]
fn a_node_notices_that_the_other_one_is_gone() {
    // Its program has ended.
    let (mut first, second) = connected();
    first.look().unwrap();
    drop(second);
    let (error, time) = look_until_it_is_gone(&mut first);
    assert!(matches!(error, LinkError::Io(_)), "{error}");
    assert!(time < NO_SIGN / 2, "{time:?}");

    // The network does not reach it any more, or its computer is gone. That is the same as if it said nothing.
    let (mut first, _silent) = connected();
    let (error, time) = look_until_it_is_gone(&mut first);
    let LinkError::Io(error) = error else {
        panic!("{error}");
    };
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(time > NO_SIGN / 2, "{time:?}");

    // It says something that is no sign of life.
    let (mut first, mut second) = connected();
    second.add(&message(2, 1, &[1])).unwrap();
    second.flush().unwrap();
    let (error, _) = look_until_it_is_gone(&mut first);
    assert_eq!(error.to_string(), NOT_ASKED_FOR);
    second.refuse("it has ended").unwrap();
    let (error, _) = look_until_it_is_gone(&mut first);
    assert_eq!(error.to_string(), "it has ended");
}

/// A greeting that takes long is no silence.
#[test]
fn a_greeting_shows_that_the_other_node_is_there() {
    let (near, far) = pair();
    std::thread::scope(|threads| {
        threads.spawn(|| {
            // The first one has begun.
            far.peek(&mut [0]).unwrap();
            std::thread::sleep(LOOK_TIME);
            Link::answer(far, &greeting(2), None, &Arc::default()).unwrap();
        });
        let (link, _, _) = Link::call(near, &greeting(1), 2, None, &Arc::default()).unwrap();
        // Nobody has looked yet, so that is still the time when it began.
        assert!(link.heard.duration_since(link.looked) >= LOOK_TIME);
    });
}

/// Messages wait meanwhile.
#[test]
fn looking_for_the_other_node_takes_no_time() {
    let (mut first, _silent) = connected();
    let has_waited = |_: &i32| {
        std::thread::sleep(LOOK_TIME);
        let start = Instant::now();
        first.look().unwrap();
        start.elapsed() > LOOK_TIME / 2
    };
    // A busy computer can take its time once, but not always.
    assert!((0..5).filter(has_waited).count() < 5);
}

/// Whether it gets nothing, or one message after the other.
#[test]
fn a_node_that_takes_messages_shows_that_it_is_there() {
    for pause in [None, Some(Duration::from_millis(20))] {
        let (mut first, mut second) = connected();
        std::thread::scope(|threads| {
            let taker = threads.spawn(move || while second.next_message().is_ok() {});
            let start = Instant::now();
            while start.elapsed() < NO_SIGN + PING_TIME {
                first.look().unwrap();
                if pause.is_some() {
                    first.add(&message(1, 2, &[1])).unwrap();
                    first.flush().unwrap();
                } else {
                    first.show_life().unwrap();
                }
                assert!(!taker.is_finished());
                std::thread::sleep(pause.unwrap_or(LOOK_TIME));
            }
            drop(first);
        });
    }
}

/// A thread that waits for the other node ends soon if this one stops.
#[test]
fn waiting_ends_with_the_node() {
    let is_stopped = Arc::new(AtomicBool::new(false));
    let (_silent, stream) = pair();
    std::thread::scope(|threads| {
        let waiting = threads.spawn(|| Link::answer(stream, &greeting(2), None, &is_stopped));
        std::thread::sleep(Duration::from_millis(50));
        let start = Instant::now();
        is_stopped.store(true, Ordering::Relaxed);
        assert!(waiting.join().unwrap().is_err());
        assert!(start.elapsed() < HELLO_TIME / 2);
    });
}
