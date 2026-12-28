// SPDX-License-Identifier: MIT OR Apache-2.0
//! When consumers get a message (#549, #555). On the wire and in the broker, this is in front of its headers.

use ironbus_core::delay::{encode_delay_headers, Delay, DELAY_HEADER_LEN, DUE_HEADER_MAGIC};
use ironbus_core::ttl::{decode_ttl_headers, encode_ttl_headers, Deadline, Ttl};
use std::time::Duration;

/// When consumers get a message, if that is not at once, or not for good. This works with every function that publishes
/// something:
///
/// ```no_run
/// use ironbus_client::{proto::PubBody, Client, DeliveryTimes};
/// use std::time::Duration;
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let mut client = Client::connect("127.0.0.1:7777")?;
/// let times = DeliveryTimes {
///     delay: Some(Duration::from_secs(60)),
///     ttl: Some(Duration::from_secs(3_600)),
/// };
/// client.publish_to("reminders", &PubBody {
///     headers: &times.with_headers(b"source: calendar"),
///     payload: b"the meeting begins",
///     // ...
/// #    flags: 0, timestamp_ms: 0, key: b"", dedup: None, fire_and_forget: false,
/// })?;
/// # Ok(())
/// # }
/// ```
///
/// They are about consumer groups. A streaming consumer reads the stream as it is, so it gets a message at once, and also when
/// its time is over. It can look at [`Message::due_at_ms`](crate::Message::due_at_ms) and
/// [`Message::expires_at_ms`](crate::Message::expires_at_ms).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeliveryTimes {
    /// No group gets the message before this time is over. It begins when the broker stores the message. The broker refuses
    /// more than its `--max-delay-ms`, which is 3 days by default.
    ///
    /// A group gets the messages of a stream in their order. So those after this one wait as long as it does. If some have to
    /// wait and others not, use a stream of their own for them.
    pub delay: Option<Duration>,
    /// No group gets the message any more after this time. It begins with the message's
    /// [`timestamp_ms`](crate::proto::PubBody::timestamp_ms). A shorter `--default-message-ttl-ms` of the broker comes first.
    pub ttl: Option<Duration>,
}

impl DeliveryTimes {
    /// What to publish as the headers of a message so that it has these times. Consumers only get `headers`.
    #[must_use]
    pub fn with_headers(&self, headers: &[u8]) -> Vec<u8> {
        // Rather a bit later than too early. In front of the headers, 0 means that there is no such time.
        let millis = |time: Duration| {
            let millis = time.as_nanos().div_ceil(1_000_000);
            u64::try_from(millis).unwrap_or(u64::MAX)
        };
        let delay = Delay::from_millis(self.delay.map_or(0, millis));
        let ttl = Ttl::from_millis(self.ttl.map_or(0, |ttl| millis(ttl).max(1)));
        encode_ttl_headers(ttl, &encode_delay_headers(delay, headers))
    }
}

/// What the headers of a message in the broker are made of.
pub(crate) struct StoredHeaders<'a> {
    pub(crate) due_at_ms: Option<u64>,
    pub(crate) expires_at_ms: Option<u64>,
    /// Those that the producer has given it.
    pub(crate) own: &'a [u8],
}

impl StoredHeaders<'_> {
    pub(crate) fn read(headers: &[u8], timestamp_ms: u64) -> StoredHeaders<'_> {
        let (ttl, mut own) = decode_ttl_headers(headers);
        let expires_at = ttl.deadline_from(timestamp_ms);
        let mut due_at_ms = None;
        if let Some((due, rest)) = own.split_first_chunk::<DELAY_HEADER_LEN>() {
            if let Some(due) = due.strip_prefix(&DUE_HEADER_MAGIC) {
                let mut millis = [0; 8];
                millis.copy_from_slice(due);
                due_at_ms = Some(u64::from_le_bytes(millis));
                own = rest;
            }
        }
        StoredHeaders {
            due_at_ms,
            expires_at_ms: expires_at.map(Deadline::as_unix_millis),
            own,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironbus_core::delay::resolve_delay_headers;

    const NOW: u64 = 1_700_000_000_000;

    /// What a consumer reads after the broker has stored the message at [`NOW`].
    fn sent(times: DeliveryTimes, headers: &[u8]) -> (Option<u64>, Option<u64>, Vec<u8>) {
        let sent = times.with_headers(headers);
        let stored = resolve_delay_headers(&sent, NOW, 0).unwrap();
        let stored = stored.unwrap_or(sent);
        let read = StoredHeaders::read(&stored, NOW);
        (read.due_at_ms, read.expires_at_ms, read.own.to_vec())
    }

    #[test]
    fn a_consumer_gets_the_times_and_the_headers() {
        let [second, hour] = [1, 3_600].map(Duration::from_secs);
        for headers in [&b""[..], b"a: b", b"TTL1", b"DUE1", b"DLY1"] {
            for (delay, ttl, due_at, expires_at) in [
                (None, None, None, None),
                (Some(second), None, Some(1_000), None),
                (None, Some(hour), None, Some(3_600_000)),
                (Some(second), Some(hour), Some(1_000), Some(3_600_000)),
                (Some(Duration::ZERO), None, None, None),
                (None, Some(Duration::ZERO), None, Some(1)),
                (Some(Duration::from_nanos(1)), None, Some(1), None),
            ] {
                let times = DeliveryTimes { delay, ttl };
                let expected = [due_at, expires_at].map(|at| at.map(|at| NOW + at));
                let (due_at, expires_at, own) = sent(times, headers);
                assert_eq!([due_at, expires_at], expected, "{times:?}");
                assert_eq!(own, headers, "{times:?}");
            }
        }
        let forever = Some(Duration::MAX);
        let times = DeliveryTimes {
            delay: forever,
            ttl: forever,
        };
        assert_eq!(
            sent(times, b"h"),
            (Some(u64::MAX), Some(u64::MAX), b"h".to_vec())
        );
    }
}
