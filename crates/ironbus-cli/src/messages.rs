// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands `pub` and `sub`, which send messages to a running broker and print those that it has.

use crate::json_envelope::escape;
use crate::login::LoginFlags;
use crate::selection::take_stream;
use crate::{classify, connect, context, take_number, take_value, CliError, DEFAULT_ADDR};
use base64ct::{Base64, Encoding as _};
use ironbus_client::proto::PubBody;
use ironbus_client::{
    Client, ClientError, DeliveryTimes, Destination, Fetch, Message, ServerErrorCode,
    SubjectOptions, SubscribeOptions, Truncation, TxnId, Unreadable,
};
use ironbus_core::clock::Clock as _;
use ironbus_core::subject::{Subject, SubjectError, SubjectPattern};
use ironbus_server::clock::SystemClock;
use std::fmt::{self, Display, Formatter};
use std::io::{self, Read as _, Write};
use std::time::{Duration, Instant};

/// How many messages `sub` prints without `--max`.
const DEFAULT_MAX: u64 = 10;

/// How long `sub --follow` asks the broker to wait for a message. Then it asks again.
const WAIT: Duration = Duration::from_secs(20);

/// The least time between two such questions if there is no message. A broker of version 0.1.0 does not wait.
const PAUSE: Duration = Duration::from_millis(500);

/// What `pub` sends, and where.
#[derive(Debug, Default)]
pub(crate) struct Publish {
    /// If there is none, the message goes to where its subject leads to, or to the default stream.
    pub(crate) stream: Option<String>,
    /// The level, in a stream that has priority levels.
    pub(crate) priority: u8,
    pub(crate) subject: Option<String>,
    pub(crate) key: String,
    pub(crate) times: DeliveryTimes,
    pub(crate) payload: Vec<u8>,
}

pub(crate) fn run_pub(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut addr: Option<String> = None;
    let mut login = LoginFlags::default();
    let mut priority = None;
    let mut message = Publish::default();
    let mut payload: Option<String> = None;
    // After `--`, there are no more flags. So a payload can begin with `--`, too.
    let mut has_flags = true;
    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        if !has_flags || !arg.starts_with("--") {
            if payload.is_some() {
                return Err(CliError::Usage(
                    "pub takes at most one payload argument".to_string(),
                ));
            }
            payload = Some(arg.to_string());
            i += 1;
            continue;
        }
        match arg {
            "--" => {
                has_flags = false;
                i += 1;
            }
            "--addr" => addr = Some(take_value(arg, args, &mut i)?),
            "--token-file" | "--user" | "--password-file" => login.take(args, &mut i)?,
            "--stream" => message.stream = Some(take_stream(args, &mut i)?),
            "--priority" => priority = Some(take_number(arg, args, &mut i)?),
            "--subject" => message.subject = Some(take_value(arg, args, &mut i)?),
            "--key" => message.key = take_value(arg, args, &mut i)?,
            "--delay-ms" => message.times.delay = take_millis(arg, args, &mut i)?,
            "--ttl-ms" => message.times.ttl = take_millis(arg, args, &mut i)?,
            _ => return Err(CliError::Usage(format!("unknown flag `{arg}` for pub"))),
        }
    }
    check_part(
        message.stream.as_deref(),
        priority.is_some().then_some("--priority"),
    )?;
    message.priority = priority.unwrap_or(0);
    if let Some(subject) = &message.subject {
        Subject::parse_literal(subject).map_err(|error| invalid_subject(subject, &error))?;
    }
    let login = login.or_from(|name| std::env::var(name).ok());
    message.payload = if let Some(payload) = payload {
        payload.into_bytes()
    } else if login.takes_stdin() {
        return Err(CliError::Usage(
            "the login and the payload cannot both be read from stdin".to_string(),
        ));
    } else {
        let mut bytes = Vec::new();
        io::stdin().read_to_end(&mut bytes)?;
        bytes
    };
    let addr = context::resolve_addr(addr.as_deref(), DEFAULT_ADDR)?;
    cmd_pub(&addr, &login, &message, out)
}

fn invalid_subject(subject: &str, error: &SubjectError) -> CliError {
    CliError::Usage(format!("invalid subject {subject:?}: {error}"))
}

/// The value of a flag that takes milliseconds, where 0 stands for none.
fn take_millis(flag: &str, args: &[String], i: &mut usize) -> Result<Option<Duration>, CliError> {
    let millis = take_number(flag, args, i)?;
    Ok((millis > 0).then(|| Duration::from_millis(millis)))
}

/// `part` is a flag that says which part of a stream is meant, if there is one. It needs the name of the stream.
fn check_part(stream: Option<&str>, part: Option<&str>) -> Result<(), CliError> {
    match part {
        Some(flag) if stream.map_or(true, str::is_empty) => Err(CliError::Usage(format!(
            "`{flag}` needs the name of a stream (`--stream`)"
        ))),
        _ => Ok(()),
    }
}

pub(crate) fn cmd_pub(
    addr: &str,
    login: &LoginFlags,
    message: &Publish,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let mut client = connect(addr, login)?;
    let body = PubBody {
        flags: 0,
        timestamp_ms: SystemClock::new().now_unix_millis(),
        key: message.key.as_bytes(),
        headers: &message.times.with_headers(b""),
        dedup: None,
        fire_and_forget: false,
        payload: &message.payload,
    };
    let (stream, priority) = (message.stream.as_deref(), message.priority);
    let to = match (stream, message.subject.as_deref()) {
        (None, Some(subject)) => Destination::Subject(subject),
        (Some(stream), Some(subject)) => Destination::Exact {
            stream,
            priority,
            subject,
            after: None,
        },
        (None | Some(""), None) => Destination::Stream(""),
        (Some(stream), None) => Destination::Priority(stream, priority),
    };
    let ack = client.publish(to, &body);
    let ack = ack.map_err(|e| classify(addr, "publishing to", &e))?;
    writeln!(out, "{}", ack.offset)?;
    Ok(())
}

/// What `sub` does with each message after it has printed it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Disposition {
    /// Nothing. The broker delivers it again when the time for it is over.
    #[default]
    Peek,
    /// Confirms it (`--ack`).
    Ack,
    /// Gives it back (`--nack`), so that it comes again after this time, or when the `--backoff-ms` of the broker says.
    Nack { delay_ms: Option<u64> },
    /// Gives it up (`--term`).
    Term,
}

/// What `sub` prints.
#[derive(Debug)]
pub(crate) struct Subscribe {
    /// Empty for the default stream.
    pub(crate) stream: String,
    pub(crate) partition: Option<u32>,
    /// Instead of the stream: only its messages with such a subject.
    pub(crate) subject: Option<String>,
    /// Empty for the group without a name, which only the default stream has.
    pub(crate) group: Option<String>,
    /// Whether a new group starts with the messages that are published from now on.
    pub(crate) only_new: bool,
    /// Whether the command waits for new messages.
    pub(crate) follows: bool,
    /// How many messages it prints at most.
    pub(crate) max: u64,
    pub(crate) disposition: Disposition,
    /// Whether each line is a JSON object.
    pub(crate) json: bool,
}

impl Default for Subscribe {
    fn default() -> Self {
        Subscribe {
            stream: String::new(),
            partition: None,
            subject: None,
            group: None,
            only_new: false,
            follows: false,
            max: DEFAULT_MAX,
            disposition: Disposition::Peek,
            json: false,
        }
    }
}

pub(crate) fn run_sub(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut addr: Option<String> = None;
    let mut login = LoginFlags::default();
    let mut stream = None;
    let mut max = None;
    let mut sub = Subscribe::default();
    let mut delay_ms: Option<u64> = None;
    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "--addr" => addr = Some(take_value(arg, args, &mut i)?),
            "--token-file" | "--user" | "--password-file" => login.take(args, &mut i)?,
            "--stream" => stream = Some(take_stream(args, &mut i)?),
            "--partition" => sub.partition = Some(take_number(arg, args, &mut i)?),
            "--subject" => sub.subject = Some(take_value(arg, args, &mut i)?),
            "--group" => sub.group = Some(take_value(arg, args, &mut i)?),
            "--max" => max = Some(take_number(arg, args, &mut i)?),
            "--delay-ms" => delay_ms = Some(take_number(arg, args, &mut i)?),
            "--only-new" => {
                sub.only_new = true;
                i += 1;
            }
            "--follow" => {
                sub.follows = true;
                i += 1;
            }
            "--json" => {
                sub.json = true;
                i += 1;
            }
            "--ack" | "--nack" | "--term" => {
                if sub.disposition != Disposition::Peek {
                    return Err(CliError::Usage(
                        "sub takes at most one of `--ack`, `--nack`, `--term`".to_string(),
                    ));
                }
                sub.disposition = match arg {
                    "--ack" => Disposition::Ack,
                    "--term" => Disposition::Term,
                    _ => Disposition::Nack { delay_ms: None },
                };
                i += 1;
            }
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!("unknown flag `{flag}` for sub")))
            }
            other => {
                return Err(CliError::Usage(format!(
                    "sub takes no positional arguments, got `{other}`"
                )))
            }
        }
    }
    if delay_ms.is_some() {
        if sub.disposition != (Disposition::Nack { delay_ms: None }) {
            return Err(CliError::Usage(
                "`--delay-ms` is only valid with `--nack`".to_string(),
            ));
        }
        sub.disposition = Disposition::Nack { delay_ms };
    }
    if stream.is_some() && sub.subject.is_some() {
        return Err(CliError::Usage(
            "`--stream` and `--subject` cannot be used together, because the broker knows which stream a subject \
             belongs to"
                .to_string(),
        ));
    }
    check_part(
        stream.as_deref(),
        sub.partition.is_some().then_some("--partition"),
    )?;
    sub.stream = stream.unwrap_or_default();
    sub.max = max.unwrap_or(if sub.follows { u64::MAX } else { DEFAULT_MAX });
    sub.check()?;
    let addr = context::resolve_addr(addr.as_deref(), DEFAULT_ADDR)?;
    cmd_sub(&addr, &login, &sub, out)
}

impl Subscribe {
    /// Whether the command reads with a group that nobody else has, and that is gone when it ends. A named stream has no group
    /// without a name, and one that is only made to look at some messages would stay there, and keep them from being deleted.
    fn has_own_group(&self) -> bool {
        self.group.is_none() && (self.subject.is_some() || !self.stream.is_empty())
    }

    /// Whether the group gets on, so that it does not get the same messages again at once.
    fn gets_on(&self) -> bool {
        let is_settled = matches!(self.disposition, Disposition::Ack | Disposition::Term);
        self.has_own_group() || is_settled
    }

    fn check(&self) -> Result<(), CliError> {
        if self.has_own_group() && self.disposition != Disposition::Peek {
            return Err(CliError::Usage(
                "`--ack`, `--nack` and `--term` need the name of a group (`--group`). Without one, the command reads with a \
                 group of its own, so they would have no effect"
                    .to_string(),
            ));
        }
        if self.follows && !self.gets_on() {
            return Err(CliError::Usage(
                "`--follow` needs `--ack` or `--term` here, because a group gets messages again and again that nobody confirms"
                    .to_string(),
            ));
        }
        if let Some(subject) = &self.subject {
            // This one can have wildcards.
            SubjectPattern::parse(subject).map_err(|error| invalid_subject(subject, &error))?;
        }
        Ok(())
    }

    /// Joins the group.
    fn join(&self, client: &mut Client) -> Result<(), ClientError> {
        let ephemeral = self.has_own_group();
        let group = if ephemeral {
            let id = TxnId::random();
            format!("ironbus-sub-{}", String::from_utf8_lossy(id.as_bytes()))
        } else {
            self.group.clone().unwrap_or_default()
        };
        if let Some(subject) = &self.subject {
            let options = SubjectOptions {
                filtered: true,
                ephemeral,
                only_new: self.only_new,
            };
            return client.subscribe_subject_with(subject, &group, &options);
        }
        let options = SubscribeOptions {
            partition: self.partition,
            ephemeral,
            only_new: self.only_new,
        };
        if !self.stream.is_empty() || options != SubscribeOptions::default() {
            client.subscribe_with(&self.stream, &group, &options)
        } else if group.is_empty() {
            Ok(())
        } else {
            client.subscribe(&group)
        }
    }

    /// The broker does not let the command join the group.
    fn refused(&self, addr: &str, error: &ClientError) -> CliError {
        let refused = classify(addr, "subscribing to", error);
        let is_unsupported = matches!(error, ClientError::Server(e) if e.code() == Some(ServerErrorCode::UnsupportedSubscription));
        match refused {
            // There, only groups that stay are possible.
            CliError::Internal(text) if is_unsupported && self.has_own_group() => {
                CliError::Internal(format!(
                    "{text}. A stream with partitions needs `--partition` and `--group`, and one with priority levels needs `--group`"
                ))
            }
            other => other,
        }
    }

    /// Gets the next messages of the group.
    fn fetch(&self, client: &mut Client, total: u64) -> Result<Fetch, ClientError> {
        let max = u32::try_from(self.max - total).unwrap_or(u32::MAX);
        if !self.follows {
            return client.fetch(max);
        }
        let asked = Instant::now();
        let fetched = client.fetch_batch(max, 0, WAIT, false)?;
        if is_empty(&fetched) {
            std::thread::sleep(PAUSE.saturating_sub(asked.elapsed()));
        }
        Ok(fetched)
    }

    /// Does with a message what the flags say, and prints that.
    fn settle(
        &self,
        client: &mut Client,
        addr: &str,
        message: &Message,
        out: &mut impl Write,
    ) -> Result<(), CliError> {
        let (offset, generation) = (message.offset, message.generation);
        let (settled, doing, done) = match self.disposition {
            Disposition::Peek => return Ok(()),
            Disposition::Ack => (
                client.ack(offset, generation),
                "acking to",
                ("ack", "committed"),
            ),
            Disposition::Nack { delay_ms } => (
                client.nack(offset, generation, delay_ms),
                "nacking to",
                ("nack", "requeued"),
            ),
            Disposition::Term => (
                client.term(offset, generation),
                "terminating on",
                ("term", "dropped"),
            ),
        };
        let is_done = settled.map_err(|e| classify(addr, doing, &e))?;
        let (disposition, done) = done;
        let status = if is_done { done } else { "fenced" };
        self.say(
            &Line::Settled {
                message,
                disposition,
                status,
            },
            out,
        )
    }

    fn say(&self, line: &Line<'_>, out: &mut impl Write) -> Result<(), CliError> {
        if self.json {
            writeln!(out, "{}", line.json())?;
        } else {
            writeln!(out, "{line}")?;
        }
        Ok(())
    }
}

/// What `sub` has to say. Each of these gets a line of its own.
enum Line<'a> {
    Message(&'a Message),
    /// What the broker has made of the [`Disposition`] of a message.
    Settled {
        message: &'a Message,
        disposition: &'static str,
        status: &'static str,
    },
    /// The client cannot decompress this one.
    Unreadable(&'a Unreadable),
    /// The group does not get the message with this offset, because too many attempts have failed (#63).
    DeadLetter {
        offset: u64,
        reason: &'static str,
    },
    /// Messages that were deleted, or are damaged, before the group had got to them (#82, #84).
    Truncated(Truncation),
    /// How many messages there were.
    End(u64),
}

impl Display for Line<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Line::Message(message) => {
                let payload = String::from_utf8_lossy(&message.payload);
                write!(f, "{} payload={payload}", label(message))
            }
            Line::Settled {
                disposition,
                status,
                ..
            } => write!(f, "  {disposition} {status}"),
            Line::Unreadable(it) => write!(f, "unreadable: {}: {}", label(&it.message), it.reason),
            Line::DeadLetter { offset, reason } => {
                write!(f, "dead-letter offset={offset} reason={reason}")
            }
            Line::Truncated(it) => write!(
                f,
                "truncated: resumed at offset {}, skipped {} record(s)",
                it.earliest_retained, it.skipped
            ),
            Line::End(total) => write!(f, "fetched {total} message(s)"),
        }
    }
}

impl Line<'_> {
    /// The same as a JSON object. For a message, that has its fields. All others have one field that says what they are.
    fn json(&self) -> String {
        match self {
            Line::Message(message) => {
                let payload = content("payload", &message.payload);
                format!("{{{},{payload}}}", fields(message))
            }
            Line::Settled {
                message,
                disposition,
                status,
            } => format!(
                r#"{{"settled":{{"offset":{},"gen":{},"disposition":"{disposition}","ack_status":"{status}"}}}}"#,
                message.offset, message.generation
            ),
            Line::Unreadable(it) => format!(
                r#"{{"unreadable":{{{},"reason":"{}"}}}}"#,
                fields(&it.message),
                escape(&it.reason.to_string())
            ),
            Line::DeadLetter { offset, reason } => {
                format!(r#"{{"dead_letter":{{"offset":{offset},"reason":"{reason}"}}}}"#)
            }
            Line::Truncated(it) => format!(
                r#"{{"truncated":{{"resumed_at":{},"skipped":{}}}}}"#,
                it.earliest_retained, it.skipped
            ),
            Line::End(total) => format!(r#"{{"fetched":{total}}}"#),
        }
    }
}

/// The JSON fields of a message, except for its payload. What it does not have is left out.
fn fields(message: &Message) -> String {
    let Message {
        offset,
        generation,
        timestamp_ms,
        ..
    } = message;
    let mut all = vec![format!(
        r#""offset":{offset},"gen":{generation},"ts_ms":{timestamp_ms}"#
    )];
    let times = [
        ("due_at_ms", message.due_at_ms),
        ("expires_at_ms", message.expires_at_ms),
    ];
    for (name, time) in times {
        all.extend(time.map(|time| format!(r#""{name}":{time}"#)));
    }
    let contents = [
        ("key", &message.key[..]),
        ("subject", message.subject.as_bytes()),
        ("headers", &message.headers),
    ];
    for (name, bytes) in contents {
        if !bytes.is_empty() {
            all.push(content(name, bytes));
        }
    }
    all.join(",")
}

/// A JSON field with something that a producer has written: as it is, if that is text. Otherwise, it is in base64, and the name says so.
fn content(name: &str, bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) => format!(r#""{name}":"{}""#, escape(text)),
        Err(_) => format!(r#""{name}_base64":"{}""#, Base64::encode_string(bytes)),
    }
}

/// Whether the group has nothing more for now. Notices take places in an answer, too, so there can be messages after one that
/// has only notices.
fn is_empty(fetched: &Fetch) -> bool {
    fetched.messages.is_empty()
        && fetched.unreadable.is_empty()
        && fetched.dead_letters.is_empty()
        && fetched.truncations.is_empty()
}

/// What is said about a message in front of its payload.
fn label(message: &Message) -> String {
    let key = String::from_utf8_lossy(&message.key);
    let label = format!("#{} gen={} key={key}", message.offset, message.generation);
    if message.subject.is_empty() {
        return label;
    }
    format!("{label} subject={}", message.subject)
}

pub(crate) fn cmd_sub(
    addr: &str,
    login: &LoginFlags,
    sub: &Subscribe,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let mut client = connect(addr, login)?;
    sub.join(&mut client).map_err(|e| sub.refused(addr, &e))?;
    let mut total: u64 = 0;
    // The broker gives a consumer only so many messages before it settles them. If they are not settled for good, the next
    // answer would have the same ones again.
    while total < sub.max {
        let fetched = sub
            .fetch(&mut client, total)
            .map_err(|e| classify(addr, "fetching from", &e))?;
        for m in &fetched.messages {
            sub.say(&Line::Message(m), out)?;
            sub.settle(&mut client, addr, m, out)?;
        }
        // Nobody has read these, so they are not acknowledged. They come again when their time is over, and become dead
        // letters after a few attempts.
        for u in &fetched.unreadable {
            sub.say(&Line::Unreadable(u), out)?;
            if sub.disposition == Disposition::Term {
                sub.settle(&mut client, addr, &u.message, out)?;
            }
        }
        for dl in &fetched.dead_letters {
            let reason = if dl.reason == 0 {
                "max-deliver"
            } else {
                "reserved"
            };
            let offset = dl.offset;
            sub.say(&Line::DeadLetter { offset, reason }, out)?;
        }
        for &it in &fetched.truncations {
            sub.say(&Line::Truncated(it), out)?;
        }
        if sub.has_own_group() {
            let unreadable = fetched.unreadable.iter().map(|u| &u.message);
            let all = fetched.messages.iter().chain(unreadable);
            let settled: Vec<_> = all.map(|m| (m.offset, m.generation)).collect();
            client
                .ack_many(&settled)
                .map_err(|e| classify(addr, "acking to", &e))?;
        }
        total += fetched.messages.len() as u64;
        let is_over = is_empty(&fetched) || (!fetched.messages.is_empty() && !sub.gets_on());
        if is_over && !sub.follows {
            break;
        }
    }
    sub.say(&Line::End(total), out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironbus_core::compress::DecompressError;

    fn message() -> Message {
        Message {
            offset: 7,
            generation: 2,
            timestamp_ms: 5,
            payload: b"say \"hi\"\n".to_vec(),
            ..Message::default()
        }
    }

    /// Each line says the same in both forms.
    #[test]
    fn everything_can_be_json() {
        let plain = message();
        let rich = Message {
            key: b"k".to_vec(),
            subject: "orders.eu".to_owned(),
            headers: vec![0xff, 0],
            payload: vec![0xc3, 0x28, 1],
            due_at_ms: Some(8),
            expires_at_ms: Some(9),
            ..message()
        };
        let unreadable = Unreadable {
            message: Message {
                payload: Vec::new(),
                ..message()
            },
            reason: DecompressError::TruncatedDescriptor,
        };
        let settled = Line::Settled {
            message: &plain,
            disposition: "ack",
            status: "committed",
        };
        let truncation = Truncation {
            earliest_retained: 9,
            skipped: 4,
        };
        let (offset, reason) = (3, "max-deliver");
        let why = unreadable.reason;
        for (line, text, json) in [
            (
                Line::Message(&plain),
                "#7 gen=2 key= payload=say \"hi\"\n",
                r#"{"offset":7,"gen":2,"ts_ms":5,"payload":"say \"hi\"\n"}"#,
            ),
            (
                Line::Message(&rich),
                "#7 gen=2 key=k subject=orders.eu payload=\u{fffd}(\u{1}",
                r#"{"offset":7,"gen":2,"ts_ms":5,"due_at_ms":8,"expires_at_ms":9,"key":"k","subject":"orders.eu","headers_base64":"/wA=","payload_base64":"wygB"}"#,
            ),
            (
                settled,
                "  ack committed",
                r#"{"settled":{"offset":7,"gen":2,"disposition":"ack","ack_status":"committed"}}"#,
            ),
            (
                Line::Unreadable(&unreadable),
                &format!("unreadable: #7 gen=2 key=: {why}"),
                &format!(r#"{{"unreadable":{{"offset":7,"gen":2,"ts_ms":5,"reason":"{why}"}}}}"#),
            ),
            (
                Line::DeadLetter { offset, reason },
                "dead-letter offset=3 reason=max-deliver",
                r#"{"dead_letter":{"offset":3,"reason":"max-deliver"}}"#,
            ),
            (
                Line::Truncated(truncation),
                "truncated: resumed at offset 9, skipped 4 record(s)",
                r#"{"truncated":{"resumed_at":9,"skipped":4}}"#,
            ),
            (Line::End(6), "fetched 6 message(s)", r#"{"fetched":6}"#),
        ] {
            assert_eq!(line.to_string(), text);
            assert_eq!(line.json(), json);
        }
    }
}
