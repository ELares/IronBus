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

use std::cell::Cell;
use std::fmt;
use std::sync::Arc;
use std::thread::sleep;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ironbus_client::proto::{PubBody, PubDedup};
use ironbus_client::{
    publish, Client, ClientConfig, ClientError, DeliveryTimes, Destination, Message,
    ServerErrorCode, StreamBatch, StreamConsumerConfig, StreamingConsumer,
};
use ironbus_core::types::RecordFlags;
use ironbus_server::health::links::{LinkMetrics, WhyMissing};

use super::{Link, Route};
use crate::{classify, CliError};

/// So long the source waits for a message until it says that there is none.
const WAIT: Duration = Duration::from_secs(20);

/// After an error, the link tries again after this time, and then after twice the time before, up to the longest one.
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);

/// How many bytes of messages can be on their way to the destination, if there is more than one of them.
pub(super) const WINDOW_BYTES: u64 = 1 << 20;

/// What a message takes in memory besides its content, at most. So a window with small messages does not have more than this allows.
const BYTES_PER_MESSAGE: u64 = 512;

/// While there is more to copy, the link asks the source this often how much. In the tests of this module, it does so all the time.
const LOOK_TIME: Duration = if cfg!(test) {
    Duration::ZERO
} else {
    Duration::from_secs(5)
};

/// Something that whoever looks after the link may want to know. The first three only come when the destination has got something, or
/// when there is nothing to copy. Until then, nobody knows whether it works.
#[derive(Debug)]
pub(super) enum Event {
    /// The next message to copy was the one at this offset, or the first one after it.
    Begins { offset: u64 },
    /// The destination has nothing of what was copied before, so the link copies everything that the source has.
    BeginsAnew,
    /// The destination has messages, but it does not know which ones it has got from the link. So the link goes on where it is as far as
    /// the source knows, and that can be a bit late.
    GoesOn { offset: u64 },
    /// The destination has everything now. So many messages were copied since the link was started.
    IsComplete { copied: u64 },
    /// The messages from one offset up to another, which is the first one after them, cannot be copied.
    Misses { from: u64, to: u64, why: WhyMissing },
    /// The copying has ended. It goes on after this time, if there is one.
    Failed {
        error: CliError,
        pause: Option<Duration>,
    },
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
            Event::Misses { from, to, why } => {
                let last = to.saturating_sub(1);
                let why = reason(*why);
                if *from == last {
                    write!(f, "message {last} cannot be copied: {why}")
                } else {
                    write!(f, "messages {from} to {last} cannot be copied: {why}")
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

pub(super) fn reason(why: WhyMissing) -> &'static str {
    match why {
        WhyMissing::Deleted => "deleted at the source",
        WhyMissing::Damaged => "damaged at the source",
        WhyMissing::TooLarge => "too large for a copy",
        WhyMissing::InvalidSubject => "the destination cannot have its subject",
    }
}

/// Copies one stream.
pub(super) struct Copier {
    pub(super) link: Arc<Link>,
    pub(super) route: Route,
    /// Only copies what is there, and ends at the first error.
    pub(super) only_once: bool,
    /// Usually [`WINDOW_BYTES`].
    pub(super) window_bytes: u64,
    /// Whether somebody wants it to end.
    pub(super) is_over: Box<dyn Fn() -> bool + Send>,
    /// Where it writes down how it goes.
    pub(super) metrics: Arc<LinkMetrics>,
    pub(super) report: Box<dyn Fn(Event) + Send>,
    /// A history of the stream at the source, and the offset up to which the missing messages are reported. The link finds them again if
    /// it fails before the destination has got the next message.
    pub(super) reported: Cell<([u8; 16], u64)>,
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
    /// What to report as soon as it is sure that the copy goes on.
    begins: Option<Event>,
}

impl Copier {
    /// One that nobody ends, and that nobody hears of.
    pub(super) fn new(link: &Arc<Link>, route: &Route) -> Copier {
        Copier {
            link: Arc::clone(link),
            route: route.clone(),
            only_once: false,
            window_bytes: WINDOW_BYTES,
            is_over: Box::new(|| false),
            metrics: Arc::new(LinkMetrics::new(&link.name, &route.from)),
            report: Box::new(|_| {}),
            reported: Cell::default(),
        }
    }

    /// Runs until it is over. With `only_once`, that is after the last message, or after an error.
    pub(super) fn run(&self) {
        let mut pause = FIRST_PAUSE;
        loop {
            let before = self.metrics.copied();
            let result = self.copy();
            self.metrics.set_up(false);
            let Err(error) = result else {
                return;
            };
            if (self.is_over)() {
                return;
            }
            self.metrics.add_failure();
            if self.only_once {
                return self.report(Event::Failed { error, pause: None });
            }
            if self.metrics.copied() > before {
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

    fn report(&self, event: Event) {
        (self.report)(event);
    }

    /// Does nothing for this time, unless it is over before.
    fn rest(&self, time: Duration) {
        let started = Instant::now();
        while started.elapsed() < time && !(self.is_over)() {
            sleep(Duration::from_millis(100));
        }
    }

    /// Connects to both brokers, and copies messages until something fails or it is over.
    fn copy(&self) -> Result<(), CliError> {
        let (link, route) = (&self.link, &self.route);
        let failed = |e: ClientError| classify(&link.from.addr, "reading from the", &e);
        let mut source = link.from.connect(&ClientConfig {
            // The destination gets the messages as they are, also those that nobody can read.
            decompresses: false,
            request_gap_marker: true,
            ..link.from.client_config()?
        })?;
        let addr = &link.from.addr;
        if !source.tells_subjects() {
            return Err(too_old(addr));
        }
        let info = source.stream_info(&route.from).map_err(failed)?;
        if !info.exists {
            let error = format!("there is no such stream at {addr}");
            return Err(CliError::NotFound(error));
        }
        if info.partitions > 1 || info.has_priorities {
            return Err(CliError::Usage(format!(
                "this stream has partitions or priority levels at {addr}, and a link cannot copy these"
            )));
        }
        // So it shows how much there is to copy also while the destination is gone.
        self.metrics.set_end(info.head);
        let history = source.stream_history(&route.from).map_err(failed)?;
        let history = history.ok_or_else(|| too_old(addr))?;
        let mut target = Target {
            client: link.to.connect(&link.to.client_config()?)?,
            copier: self,
            producer: [&b"link/"[..], &history].concat(),
            last: None,
            begins: None,
        };
        if !target.client.takes_stream_and_subject() {
            return Err(too_old(&link.to.addr));
        }
        let is_new = target.is_new(history)?;
        let next = target.next_number()?;

        let most = self.window_bytes / BYTES_PER_MESSAGE;
        let config = StreamConsumerConfig {
            max_records: u32::try_from(most).unwrap_or(u32::MAX),
            max_bytes: self.window_bytes,
            wait: if self.only_once { Duration::ZERO } else { WAIT },
            ..StreamConsumerConfig::default()
        };
        let group = format!("link-{}", link.name);
        let mut consumer = source
            .streaming_consumer_with(&route.from, &group, &config)
            .map_err(failed)?;
        let position = consumer.next_offset();
        let begins = if next > 0 {
            target.last = Some(next - 1);
            consumer.seek(next).map_err(failed)?;
            Event::Begins { offset: next }
        } else if position <= info.earliest {
            Event::Begins { offset: position }
        } else if is_new {
            consumer.seek(0).map_err(failed)?;
            Event::BeginsAnew
        } else {
            Event::GoesOn { offset: position }
        };
        if self.reported.get().0 != history || matches!(begins, Event::BeginsAnew) {
            self.reported.set((history, 0));
        }
        target.begins = Some(begins);
        self.copy_batches(consumer, &mut target, info.head)
    }

    /// Copies one batch after the other until something fails or it is over. `end` is where the stream at the source has ended before.
    fn copy_batches(
        &self,
        mut consumer: StreamingConsumer<'_>,
        target: &mut Target<'_>,
        mut end: u64,
    ) -> Result<(), CliError> {
        let failed = |e: ClientError| classify(&self.link.from.addr, "reading from the", &e);
        let mut looked = Instant::now();
        let (mut was_complete, mut is_empty) = (false, false);
        while !(self.is_over)() {
            let next = consumer.next_offset();
            if is_empty {
                // If the stream ends later nevertheless, the source does not have the messages in between any more.
                end = next;
            } else if (next >= end && !was_complete) || looked.elapsed() >= LOOK_TIME {
                end = next + consumer.lag().map_err(failed)?;
                looked = Instant::now();
            }
            self.metrics.set_next(next);
            self.metrics.set_end(end);
            // Not later, because the next batch waits for a message if there is none.
            if next >= end && !was_complete {
                was_complete = true;
                target.goes_on();
                let copied = self.metrics.copied();
                self.report(Event::IsComplete { copied });
                if self.only_once {
                    consumer.finish().map_err(failed)?;
                    return Ok(());
                }
            }
            let batch = consumer.next_batch().map_err(failed)?;
            is_empty = batch.is_empty();
            if is_empty {
                // So the link notices if the destination is gone, and the destination that the link is still there.
                let pong = target.client.ping();
                pong.map_err(|e| target.failed("connected to the", &e))?;
            } else {
                target.report_missing(&batch);
                target.store(&batch.messages)?;
            }
        }
        Ok(())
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

    /// Now it is sure that the copy goes on.
    fn goes_on(&mut self) {
        if let Some(begins) = self.begins.take() {
            self.copier.metrics.set_up(true);
            self.copier.report(begins);
        }
    }

    /// Reports the messages that the source does not have any more. Those in front of the first message of a copy are not missing in it.
    fn report_missing(&mut self, batch: &StreamBatch) {
        let is_first = self.last.is_none();
        let first = batch.messages.first().map(|message| message.offset);
        for gap in &batch.gaps {
            let is_part = !is_first || first.is_some_and(|first| first < gap.from);
            let why = match gap.reason {
                1 if is_part => WhyMissing::Deleted,
                4 => WhyMissing::Damaged,
                // Also those that a compaction has removed are not missing.
                _ => continue,
            };
            self.miss(gap.from, gap.to, why);
        }
    }

    /// The messages from one offset up to another cannot be copied.
    fn miss(&mut self, from: u64, to: u64, why: WhyMissing) {
        let (history, reported) = self.copier.reported.get();
        let from = from.max(reported);
        if from < to {
            self.goes_on();
            self.copier.reported.set((history, to));
            self.copier.metrics.add_missing(why, to - from);
            self.copier.report(Event::Misses { from, to, why });
        }
    }

    /// Publishes `messages`.
    fn store(&mut self, messages: &[Message]) -> Result<(), CliError> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let now = now.unwrap_or_default();
        let headers: Vec<_> = messages.iter().map(|m| headers_of(m, now)).collect();
        let mut done = 0;
        while done < messages.len() {
            let rest = messages[done..].iter().zip(&headers[done..]);
            let to = &self.copier.route.to;
            let window = window(rest, to, &self.producer, self.last);
            if window.is_empty() {
                let offset = messages[done].offset;
                self.miss(offset, offset + 1, WhyMissing::TooLarge);
                done += 1;
                continue;
            }
            let answers = self.client.publish_window(&window);
            for answer in answers.map_err(|e| self.failed("copying to the", &e))? {
                let offset = messages[done].offset;
                match answer {
                    Ok(answer) => {
                        // It is there already if a connection was lost before its answer has come.
                        self.copier.metrics.add_copied(u64::from(!answer.duplicate));
                        self.goes_on();
                        self.last = Some(offset);
                        done += 1;
                    }
                    Err(ClientError::Server(error))
                        if error.code() == Some(ServerErrorCode::InvalidSubject) =>
                    {
                        self.miss(offset, offset + 1, WhyMissing::InvalidSubject);
                        done += 1;
                        // Each of the others comes after the one before, so they are refused, too. The next window begins with them.
                        break;
                    }
                    Err(error) => {
                        let doing = format!("copying message {offset} to the");
                        return Err(self.failed(&doing, &error));
                    }
                }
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
        let to = Destination::Exact {
            stream,
            priority: 0,
            subject: &original.subject,
            after: last.replace(original.offset),
        };
        let copy = PubBody {
            timestamp_ms: original.timestamp_ms,
            flags: original.flags & RecordFlags::COMPRESSED.bits(),
            key: &original.key,
            headers,
            payload: &original.payload,
            ..message(producer, original.offset)
        };
        // Only with a large payload or a long subject, it is worth trying.
        let is_small = original.payload.len() < 8 << 20 && original.subject.len() <= 1_024;
        (is_small, (to, copy))
    });
    let fits = |request: &(bool, (Destination<'_>, PubBody<'_>))| {
        let (is_small, request) = request;
        *is_small || publish::requests([*request]).is_ok()
    };
    let requests = requests.take_while(fits);
    requests.map(|(_, request)| request).collect()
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
