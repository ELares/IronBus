// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the metrics say about the links that a broker runs itself (#1075). A link copies streams from one broker to another, as a client
//! of both of them. So it is not part of this crate, and only writes down here how it goes.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use super::escape_label;

/// Stands for an offset that nobody knows yet. No message can have it.
const UNKNOWN: u64 = u64::MAX;

/// Why a link cannot copy a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WhyMissing {
    /// The source has deleted it before it was copied.
    Deleted,
    /// It is damaged at the source.
    Damaged,
    /// With what the copy needs in addition, it is larger than a message can be.
    TooLarge,
    /// The destination cannot have its subject. With the name of a tenant in front, that can have too many parts.
    InvalidSubject,
}

impl WhyMissing {
    const ALL: [WhyMissing; 4] = [
        WhyMissing::Deleted,
        WhyMissing::Damaged,
        WhyMissing::TooLarge,
        WhyMissing::InvalidSubject,
    ];

    fn label(self) -> &'static str {
        match self {
            WhyMissing::Deleted => "deleted",
            WhyMissing::Damaged => "damaged",
            WhyMissing::TooLarge => "too_large",
            WhyMissing::InvalidSubject => "invalid_subject",
        }
    }
}

/// How it goes with one stream that a link copies.
#[derive(Debug)]
pub struct LinkMetrics {
    link: String,
    stream: String,
    is_up: AtomicBool,
    copied: AtomicU64,
    failures: AtomicU64,
    /// In the order of [`WhyMissing::ALL`].
    missing: [AtomicU64; 4],
    /// The offset after the last message at the source.
    end: AtomicU64,
    /// The offset of the message to copy next.
    next: AtomicU64,
}

impl LinkMetrics {
    /// For a link with this name, and this stream of its source. The name of the default stream is empty.
    #[must_use]
    pub fn new(link: &str, stream: &str) -> LinkMetrics {
        LinkMetrics {
            link: link.to_owned(),
            stream: stream.to_owned(),
            is_up: AtomicBool::new(false),
            copied: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            missing: Default::default(),
            end: AtomicU64::new(UNKNOWN),
            next: AtomicU64::new(UNKNOWN),
        }
    }

    /// Whether the link is connected to both brokers, and copies the stream.
    pub fn set_up(&self, is_up: bool) {
        self.is_up.store(is_up, Ordering::Relaxed);
    }

    /// So many more messages are at the destination now.
    pub fn add_copied(&self, count: u64) {
        self.copied.fetch_add(count, Ordering::Relaxed);
    }

    /// How many messages the link has copied since the program was started.
    #[must_use]
    pub fn copied(&self) -> u64 {
        self.copied.load(Ordering::Relaxed)
    }

    /// The link could not go on, and has to begin with new connections.
    pub fn add_failure(&self) {
        self.failures.fetch_add(1, Ordering::Relaxed);
    }

    /// So many more messages will never be at the destination.
    pub fn add_missing(&self, why: WhyMissing, count: u64) {
        self.missing[why as usize].fetch_add(count, Ordering::Relaxed);
    }

    /// The source has said where its stream ends: this is the offset after the last message.
    pub fn set_end(&self, end: u64) {
        self.end.store(end, Ordering::Relaxed);
    }

    /// The destination has all messages in front of this offset, except for the missing ones.
    pub fn set_next(&self, next: u64) {
        self.next.store(next, Ordering::Relaxed);
    }

    /// How many messages the destination does not have yet, as far as the link knows. `None` if it has not reached both brokers so far.
    #[must_use]
    pub fn lag(&self) -> Option<u64> {
        let (end, next) = (&self.end, &self.next);
        let [end, next] = [end, next].map(|offset| offset.load(Ordering::Relaxed));
        (end != UNKNOWN && next != UNKNOWN).then(|| end.saturating_sub(next))
    }
}

/// The metrics of all `links`. If there are none, it is not worth saying so.
pub(super) fn link_lines(s: &mut String, links: &[Arc<LinkMetrics>]) {
    if links.is_empty() {
        return;
    }
    let mut family =
        |name: &str, kind: &str, help: &str, value: &dyn Fn(&LinkMetrics) -> Vec<(String, u64)>| {
            let _ = write!(s, "# HELP {name} {help}\n# TYPE {name} {kind}\n");
            for link in links {
                let (name_of_link, stream) = (escape_label(&link.link), escape_label(&link.stream));
                for (more, value) in value(link) {
                    let _ = writeln!(
                        s,
                        "{name}{{link=\"{name_of_link}\",stream=\"{stream}\"{more}}} {value}"
                    );
                }
            }
        };
    let one = |value: u64| vec![(String::new(), value)];
    let count = |counter: &AtomicU64| one(counter.load(Ordering::Relaxed));
    family(
        "ironbus_link_up",
        "gauge",
        "Whether a link of this broker is connected to both ends and copies this stream of its source (1) or not (0).",
        &|link| one(u64::from(link.is_up.load(Ordering::Relaxed))),
    );
    family(
        "ironbus_link_lag",
        "gauge",
        "How many messages of the stream the destination does not have yet, as far as the link knows.",
        &|link| link.lag().map(one).unwrap_or_default(),
    );
    family(
        "ironbus_link_copied_total",
        "counter",
        "Messages of the stream that the link has copied.",
        &|link| count(&link.copied),
    );
    family(
        "ironbus_link_failures_total",
        "counter",
        "How often an error has ended the copying of the stream. The link tries again each time.",
        &|link| count(&link.failures),
    );
    family(
        "ironbus_link_missing_total",
        "counter",
        "Messages of the stream that cannot be copied: the source has deleted them, they are damaged there, they are too large, or the destination cannot have their subject.",
        &|link| {
            let of = |why: WhyMissing| {
                let count = link.missing[why as usize].load(Ordering::Relaxed);
                (format!(",reason=\"{}\"", why.label()), count)
            };
            WhyMissing::ALL.map(of).into()
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_metrics_say_how_each_stream_of_a_link_goes() {
        let new = |stream| Arc::new(LinkMetrics::new("site-7", stream));
        let links = [new(""), new("orders")];
        links[1].set_up(true);
        links[1].set_next(40);
        links[1].set_end(42);
        links[1].add_copied(30);
        links[1].add_copied(3);
        links[1].add_failure();
        links[1].add_missing(WhyMissing::Damaged, 4);
        links[1].add_missing(WhyMissing::TooLarge, 1);
        assert_eq!(links[1].copied(), 33);

        let mut text = String::new();
        link_lines(&mut text, &links);
        let values: Vec<_> = text.lines().filter(|line| !line.starts_with('#')).collect();
        assert_eq!(
            values,
            [
                r#"ironbus_link_up{link="site-7",stream=""} 0"#,
                r#"ironbus_link_up{link="site-7",stream="orders"} 1"#,
                // Nobody knows it for the first one yet.
                r#"ironbus_link_lag{link="site-7",stream="orders"} 2"#,
                r#"ironbus_link_copied_total{link="site-7",stream=""} 0"#,
                r#"ironbus_link_copied_total{link="site-7",stream="orders"} 33"#,
                r#"ironbus_link_failures_total{link="site-7",stream=""} 0"#,
                r#"ironbus_link_failures_total{link="site-7",stream="orders"} 1"#,
                r#"ironbus_link_missing_total{link="site-7",stream="",reason="deleted"} 0"#,
                r#"ironbus_link_missing_total{link="site-7",stream="",reason="damaged"} 0"#,
                r#"ironbus_link_missing_total{link="site-7",stream="",reason="too_large"} 0"#,
                r#"ironbus_link_missing_total{link="site-7",stream="",reason="invalid_subject"} 0"#,
                r#"ironbus_link_missing_total{link="site-7",stream="orders",reason="deleted"} 0"#,
                r#"ironbus_link_missing_total{link="site-7",stream="orders",reason="damaged"} 4"#,
                r#"ironbus_link_missing_total{link="site-7",stream="orders",reason="too_large"} 1"#,
                r#"ironbus_link_missing_total{link="site-7",stream="orders",reason="invalid_subject"} 0"#,
            ]
        );

        // Each of them is explained once in the text, and in the documents.
        let explained: Vec<_> = text
            .lines()
            .filter_map(|line| line.strip_prefix("# TYPE "))
            .collect();
        assert_eq!(explained.len(), 5);
        for line in explained {
            let (name, kind) = line.split_once(' ').unwrap();
            assert_eq!(kind == "counter", name.ends_with("_total"), "{name}");
            assert!(text.contains(&format!("# HELP {name} ")), "{name}");
            let documents = include_str!("../../../../docs/METRICS.md");
            assert!(documents.contains(&format!("| `{name}{{")), "{name}");
        }

        // The source can have lost its last messages.
        links[1].set_end(30);
        assert_eq!(links[1].lag(), Some(0));
        let mut text = String::new();
        link_lines(&mut text, &[]);
        assert_eq!(text, "");
    }
}
