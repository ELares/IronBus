// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a broker writes to its log about the links that it runs itself. `docs/METRICS.md` has a list of these events.

use std::cell::RefCell;
use std::time::Instant;

use ironbus_server::obs::Throttle;

use super::copy::{reason, Event};

/// What the log says about one stream of a link so far.
#[derive(Default)]
struct Logged {
    last: Last,
    /// Whether it still has to say that the copy is complete.
    is_incomplete: bool,
    failures: Throttle,
    misses: Throttle,
}

#[derive(Default, PartialEq)]
enum Last {
    #[default]
    Nothing,
    /// The stream is copied.
    Copies,
    /// It is not, and why.
    Problem(String),
}

impl Logged {
    /// Whether to write this event to the log, `now` nanoseconds after the start. If so, returns how many of its kind were left out since
    /// the last one.
    ///
    /// A link that tries again and again does not write the same line each time. But a line that says that it works follows on each one
    /// that says that it does not, so the last one is right.
    fn admit(&mut self, event: &Event, now: u64) -> Option<u64> {
        match event {
            // Then there was an error in between, which was left out.
            Event::Begins { .. } if self.last == Last::Copies => None,
            Event::Begins { .. } | Event::BeginsAnew | Event::GoesOn { .. } => {
                self.last = Last::Copies;
                self.is_incomplete = true;
                Some(0)
            }
            Event::IsComplete { .. } => std::mem::take(&mut self.is_incomplete).then_some(0),
            Event::Misses { .. } => self.misses.admit(now),
            Event::Failed { error, .. } => {
                let problem = Last::Problem(error.to_string());
                if self.last == problem {
                    return None;
                }
                let held_back = self.failures.admit(now)?;
                self.last = problem;
                Some(held_back)
            }
        }
    }
}

/// Writes what is reported about this stream of a link to the log.
pub(super) fn to_log(link: &str, stream: &str) -> Box<dyn Fn(Event) + Send> {
    let (link, stream) = (link.to_owned(), stream.to_owned());
    let started = Instant::now();
    let logged = RefCell::new(Logged::default());
    Box::new(move |event| {
        let now = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        if let Some(held_back) = logged.borrow_mut().admit(&event, now) {
            write(&link, &stream, &event, held_back);
        }
    })
}

fn write(link: &str, stream: &str, event: &Event, held_back: u64) {
    match event {
        Event::Begins { offset } => {
            tracing::info!(link, stream, offset, "a link copies a stream");
        }
        Event::BeginsAnew => tracing::warn!(
            link,
            stream,
            "the destination of a link has nothing of a copy that was there, so it gets all messages again"
        ),
        Event::GoesOn { offset } => tracing::warn!(
            link,
            stream,
            offset,
            "the destination of a link does not know how far a copy has got, so a few messages can be there twice"
        ),
        Event::IsComplete { copied } => {
            tracing::info!(link, stream, copied, "the copy of a stream is complete");
        }
        Event::Misses { from, to, why } => {
            let last_offset = to.saturating_sub(1);
            tracing::warn!(
                link,
                stream,
                first_offset = from,
                last_offset,
                reason = reason(*why),
                held_back,
                "a link cannot copy messages"
            );
        }
        Event::Failed { error, .. } => {
            tracing::warn!(link, stream, problem = %error, held_back, "a link cannot copy a stream at the moment");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CliError;
    use ironbus_server::health::links::WhyMissing;

    #[test]
    fn the_log_says_it_once_whether_a_link_works() {
        let mut logged = Logged::default();
        // The second in which something happens, and how many like it were left out if it is written.
        let mut expect = |second: u64, event: Event, expected: Option<u64>| {
            let admitted = logged.admit(&event, second * 1_000_000_000);
            assert_eq!(admitted, expected, "{event} after {second} s");
        };
        let begins = |offset| Event::Begins { offset };
        let complete = || Event::IsComplete { copied: 7 };
        let failed = |text: &str| Event::Failed {
            error: CliError::Unreachable(text.to_owned()),
            pause: None,
        };
        let misses = || Event::Misses {
            from: 3,
            to: 5,
            why: WhyMissing::Deleted,
        };

        // A source that comes later than the link.
        expect(0, failed("no route"), Some(0));
        expect(1, failed("no route"), None);
        expect(3, begins(0), Some(0));
        expect(3, complete(), Some(0));
        // Such a short interruption is not worth a line so soon after the last one. The next line is still right.
        expect(5, failed("closed"), None);
        expect(6, begins(20), None);
        expect(6, complete(), None);
        // This one is longer.
        expect(8, failed("closed"), None);
        expect(9, failed("no route"), None);
        expect(11, failed("no route"), Some(3));
        expect(15, failed("no route"), None);
        expect(23, failed("no login"), Some(0));
        expect(39, failed("no login"), None);
        expect(69, begins(20), Some(0));
        // It is only complete much later.
        expect(70, misses(), Some(0));
        expect(71, misses(), None);
        expect(82, misses(), Some(1));
        expect(600, complete(), Some(0));
        expect(601, complete(), None);
        // These have consequences for the messages, so they are always there.
        expect(602, Event::BeginsAnew, Some(0));
        expect(602, complete(), Some(0));
        expect(603, Event::GoesOn { offset: 30 }, Some(0));
        expect(603, complete(), Some(0));
        // Not only the first one is written.
        expect(700, failed("no login"), Some(0));
    }
}
