// SPDX-License-Identifier: MIT OR Apache-2.0
//! Copies one stream of a link.
//!
//! The destination knows how far the copy has got, because each message has a number: its offset at the source. The link asks for that
//! each time it connects, and always says which number comes before the next one. So no message is there twice, none is missing, and
//! their order stays the same, whatever breaks down in between. The link itself has nothing to remember. It can be stopped at any
//! time, and it does no harm if it runs twice.
//!
//! The source keeps a position, too, in a group that only the link uses. It is a bit late, but it keeps the source from deleting
//! messages that are not copied yet.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::sleep;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ironbus_client::proto::{PubBody, PubDedup};
use ironbus_client::{
    publish, Client, ClientConfig, ClientError, DeliveryTimes, Destination, Message, StreamBatch,
    StreamConsumerConfig,
};
use ironbus_core::types::RecordFlags;

use super::{Link, Route};
use crate::{classify, CliError};

/// So long the source waits for a message until it says that there is none.
const WAIT: Duration = Duration::from_secs(20);

/// After an error, the link tries again after this time, and then after twice the time before, up to the longest one.
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);

/// How many bytes of messages can be on their way to the destination, if there is more than one of them.
const WINDOW_BYTES: u64 = 1 << 20;

/// Something that whoever looks after the link may want to know.
#[derive(Debug)]
pub(super) enum Event {
    /// The next message to copy is the one at this offset, or the first one after it.
    Begins { offset: u64 },
    /// The destination has nothing of what was copied before, so the link copies everything that the source has.
    BeginsAnew,
    /// The destination has messages, but it does not know which ones it has got from the link. So the link goes on where it is as far as
    /// the source knows, and that can be a bit late.
    GoesOn { offset: u64 },
    /// The destination has everything now. So many messages were copied since the link was started.
    IsComplete { copied: u64 },
    /// The messages from one offset up to another, which is the first one after them, cannot be copied.
    Misses { from: u64, to: u64, reason: Reason },
    /// The copying has ended. It goes on after this time, if there is one.
    Failed {
        error: CliError,
        pause: Option<Duration>,
    },
}

/// Why a message cannot be copied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Reason {
    Deleted,
    Damaged,
    TooLarge,
}

impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Event::Begins { offset } => write!(f, "copying from message {offset} on"),
            Event::BeginsAnew => f.write_str(
                "the destination has nothing of this copy, so it gets all messages again",
            ),
            Event::GoesOn { offset } => write!(
                f,
                "the destination does not know how far this copy has got; it goes on with message {offset}, so a few can be there \
                 twice"
            ),
            Event::IsComplete { copied } => {
                write!(f, "the copy is complete ({copied} messages copied)")
            }
            Event::Misses { from, to, reason } => {
                let last = to.saturating_sub(1);
                if *from == last {
                    write!(f, "message {last} cannot be copied: {reason}")
                } else {
                    write!(f, "messages {from} to {last} cannot be copied: {reason}")
                }
            }
            Event::Failed { error, pause: None } => error.fmt(f),
            Event::Failed {
                error,
                pause: Some(pause),
            } => write!(f, "{error}; trying again in {} s", pause.as_secs()),
        }
    }
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Reason::Deleted => "deleted at the source",
            Reason::Damaged => "damaged at the source",
            Reason::TooLarge => "too large for a copy",
        })
    }
}

/// Copies one stream.
pub(super) struct Copier {
    pub(super) link: Arc<Link>,
    pub(super) route: Route,
    /// Only copies what is there, and ends at the first error.
    pub(super) only_once: bool,
    /// Set by whoever wants it to end.
    pub(super) is_over: Arc<AtomicBool>,
    pub(super) report: Box<dyn Fn(Event) + Send>,
}

/// The connection to the destination.
struct Target<'a> {
    client: Client,
    copier: &'a Copier,
    /// This is who the messages come from, as far as the destination knows. It stands for the source stream and its history, because
    /// that is what the numbers belong to.
    producer: Vec<u8>,
    /// The number before the next one, unless the destination has nothing of the copy.
    last: Option<u64>,
}

impl Copier {
    /// Runs until it is over. With `only_once`, that is after the last message, or after an error.
    pub(super) fn run(&self) {
        let mut copied = 0;
        let mut pause = FIRST_PAUSE;
        loop {
            let before = copied;
            let Err(error) = self.copy(&mut copied) else {
                return;
            };
            if self.is_over() {
                return;
            }
            if self.only_once {
                return self.report(Event::Failed { error, pause: None });
            }
            if copied > before {
                pause = FIRST_PAUSE;
            }
            self.report(Event::Failed {
                error,
                pause: Some(pause),
            });
            self.rest(pause);
            pause = (pause * 2).min(LONGEST_PAUSE);
        }
    }

    fn is_over(&self) -> bool {
        self.is_over.load(Ordering::Acquire)
    }

    fn report(&self, event: Event) {
        (self.report)(event);
    }

    /// Does nothing for this time, unless it is over before.
    fn rest(&self, time: Duration) {
        let started = Instant::now();
        while started.elapsed() < time && !self.is_over() {
            sleep(Duration::from_millis(100));
        }
    }

    /// Connects to both brokers, and copies messages until something fails or it is over. Adds to `copied` how many there were.
    fn copy(&self, copied: &mut u64) -> Result<(), CliError> {
        let (link, route) = (&self.link, &self.route);
        let failed = |e: ClientError| classify(&link.from.addr, "reading from the", &e);
        let mut source = link.from.connect(&ClientConfig {
            // The destination gets the messages as they are, also those that nobody can read.
            decompresses: false,
            request_gap_marker: true,
            ..link.from.client_config()?
        })?;
        let info = source.stream_info(&route.from).map_err(failed)?;
        let addr = &link.from.addr;
        if !info.exists {
            let error = format!("there is no such stream at {addr}");
            return Err(CliError::NotFound(error));
        }
        if info.partitions > 1 || info.has_priorities {
            return Err(CliError::Usage(format!(
                "this stream has partitions or priority levels at {addr}, and a link cannot copy these"
            )));
        }
        let history = source.stream_history(&route.from).map_err(failed)?;
        let history = history.ok_or_else(|| too_old(addr))?;
        let mut target = Target {
            client: link.to.connect(&link.to.client_config()?)?,
            copier: self,
            producer: [&b"link/"[..], &history].concat(),
            last: None,
        };
        let is_new = target.is_new(history)?;
        let next = target.next_number()?;

        let config = StreamConsumerConfig {
            max_bytes: WINDOW_BYTES,
            wait: if self.only_once { Duration::ZERO } else { WAIT },
            ..StreamConsumerConfig::default()
        };
        let group = format!("link-{}", link.name);
        let mut consumer = source
            .streaming_consumer_with(&route.from, &group, &config)
            .map_err(failed)?;
        let position = consumer.next_offset();
        if next > 0 {
            target.last = Some(next - 1);
            self.report(Event::Begins { offset: next });
            consumer.seek(next).map_err(failed)?;
        } else if position <= info.earliest {
            self.report(Event::Begins { offset: position });
        } else if is_new {
            self.report(Event::BeginsAnew);
            consumer.seek(0).map_err(failed)?;
        } else {
            self.report(Event::GoesOn { offset: position });
        }

        let mut was_complete = false;
        while !self.is_over() {
            let batch = consumer.next_batch().map_err(failed)?;
            self.report_missing(&batch, target.last.is_none());
            if !batch.is_empty() {
                target.store(&batch.messages, copied)?;
                continue;
            }
            if !was_complete {
                was_complete = true;
                self.report(Event::IsComplete { copied: *copied });
            }
            if self.only_once {
                consumer.finish().map_err(failed)?;
                break;
            }
            // So the link notices if the destination is gone, and the destination that the link is still there.
            let pong = target.client.ping();
            pong.map_err(|e| target.failed("connected to the", &e))?;
        }
        Ok(())
    }

    /// Reports the messages that the source does not have any more. Those in front of the first message of a copy are not missing in it.
    fn report_missing(&self, batch: &StreamBatch, is_first: bool) {
        let first = batch.messages.first().map(|message| message.offset);
        for gap in &batch.gaps {
            let is_part = !is_first || first.is_some_and(|first| first < gap.from);
            let reason = match gap.reason {
                1 if is_part => Reason::Deleted,
                4 => Reason::Damaged,
                // Also those that a compaction has removed are not missing.
                _ => continue,
            };
            let (from, to) = (gap.from, gap.to);
            self.report(Event::Misses { from, to, reason });
        }
    }
}

impl Target<'_> {
    /// Whether the stream has never had a message. If it has partitions, the broker does not say so.
    fn is_new(&mut self, source: [u8; 16]) -> Result<bool, CliError> {
        let stream = &self.copier.route.to;
        let info = self.client.stream_info(stream);
        let info = info.map_err(|e| self.failed("asking the", &e))?;
        let mut history = |stream| {
            let history = self.client.stream_history(stream);
            history.map_err(|e| self.failed("asking the", &e))
        };
        let own = history(stream)?;
        if own == Some(source) {
            return Err(CliError::Usage(
                "the source and the destination are one and the same stream".to_owned(),
            ));
        }
        // A broker that does not know this question would store the next one. It knows an answer for its default stream in any case.
        if own.is_none() && history("")?.is_none() {
            return Err(too_old(&self.copier.link.to.addr));
        }
        Ok(!info.exists || (info.head == 0 && info.partitions == 1))
    }

    /// Asks which number the next message can have. This is 0 if the destination knows nothing of the copy.
    fn next_number(&mut self) -> Result<u64, CliError> {
        // This one cannot be stored, because the message before it is not there. The broker says what it expects instead.
        let impossible = (u64::MAX - 1, u64::MAX);
        let to = Destination::After(&self.copier.route.to, impossible.0);
        let question = message(&self.producer, impossible.1);
        let answers = self.client.publish_window(&[(to, question)]);
        let mut answers = answers.map_err(|e| self.failed("asking the", &e))?;
        match answers.pop() {
            Some(Err(ClientError::Server(error))) if error.expected_number().is_some() => {
                Ok(error.expected_number().unwrap_or_default())
            }
            Some(Err(error)) => Err(self.failed("copying to the", &error)),
            _ => {
                let error = ClientError::BadResponse("a message without a predecessor was stored");
                Err(self.failed("asking the", &error))
            }
        }
    }

    /// Publishes `messages`. Adds to `copied` how many of them were not there yet.
    fn store(&mut self, messages: &[Message], copied: &mut u64) -> Result<(), CliError> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let now = now.unwrap_or_default();
        let headers: Vec<_> = messages.iter().map(|m| headers_of(m, now)).collect();
        let mut done = 0;
        while done < messages.len() {
            let rest = messages[done..].iter().zip(&headers[done..]);
            let to = &self.copier.route.to;
            let window = window(rest, to, &self.producer, self.last);
            if window.is_empty() {
                let from = messages[done].offset;
                let (to, reason) = (from + 1, Reason::TooLarge);
                self.copier.report(Event::Misses { from, to, reason });
                done += 1;
                continue;
            }
            let answers = self.client.publish_window(&window);
            for answer in answers.map_err(|e| self.failed("copying to the", &e))? {
                let offset = messages[done].offset;
                let answer = answer.map_err(|error| {
                    let doing = format!("copying message {offset} to the");
                    self.failed(&doing, &error)
                })?;
                *copied += u64::from(!answer.duplicate);
                self.last = Some(offset);
                done += 1;
            }
        }
        Ok(())
    }

    fn failed(&self, doing: &str, error: &ClientError) -> CliError {
        classify(&self.copier.link.to.addr, doing, error)
    }
}

/// The requests that copy `messages`, with their headers, to a stream. `last` is [`Target::last`]. If one of them is too large, it is the
/// first one that is not in there.
fn window<'a>(
    messages: impl Iterator<Item = (&'a Message, &'a Vec<u8>)>,
    stream: &'a str,
    producer: &'a [u8],
    mut last: Option<u64>,
) -> Vec<(Destination<'a>, PubBody<'a>)> {
    let requests = messages.map(|(original, headers)| {
        let to = match last.replace(original.offset) {
            Some(last) => Destination::After(stream, last),
            None => Destination::Stream(stream),
        };
        let copy = PubBody {
            timestamp_ms: original.timestamp_ms,
            flags: original.flags & RecordFlags::COMPRESSED.bits(),
            key: &original.key,
            headers,
            payload: &original.payload,
            ..message(producer, original.offset)
        };
        (to, copy)
    });
    // Only the payload can be so large that it is worth trying.
    let fits = |request: &(Destination<'_>, PubBody<'_>)| {
        request.1.payload.len() < 8 << 20 || publish::requests([*request]).is_ok()
    };
    requests.take_while(fits).collect()
}

/// An empty message with this number.
fn message(producer: &[u8], number: u64) -> PubBody<'_> {
    PubBody {
        timestamp_ms: 0,
        flags: 0,
        key: b"",
        headers: b"",
        payload: b"",
        dedup: Some(PubDedup {
            producer_id: producer,
            epoch: 0,
            msg_id: b"",
            seq: Some(number),
        }),
        fire_and_forget: false,
    }
}

fn too_old(addr: &str) -> CliError {
    CliError::Usage(format!(
        "the broker at {addr} is too old for links, so update it first"
    ))
}

/// What to publish as the headers of the copy, so that consumers get it when they would get `message` itself.
fn headers_of(message: &Message, now: Duration) -> Vec<u8> {
    let sent = Duration::from_millis(message.timestamp_ms);
    let since = |start: Duration, at_ms| Duration::from_millis(at_ms).checked_sub(start);
    let times = DeliveryTimes {
        delay: message.due_at_ms.and_then(|at_ms| since(now, at_ms)),
        ttl: (message.expires_at_ms).map(|at_ms| since(sent, at_ms).unwrap_or_default()),
    };
    times.with_headers(&message.headers)
}

#[cfg(all(test, unix))]
mod tests;
