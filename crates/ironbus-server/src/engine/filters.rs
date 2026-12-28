// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which stream a consumer reads that only says which subjects it wants (#594).

use super::{Engine, EngineError, StreamId};
use crate::tenant::TenantId;
use ironbus_core::binding::{single_home, Resolution};
use ironbus_core::clock::Clock;
use ironbus_core::subject::SubjectPattern;
use ironbus_storage::fs::Filesystem;

impl<F: Filesystem, C: Clock + Clone> Engine<F, C> {
    /// The stream that a consumer reads if it only wants the messages whose subjects match `pattern`.
    ///
    /// That is the one that all these subjects are bound to. If there is none, it is the only one that has some of them. For a
    /// pattern of the tenant `owner`, only the streams of this tenant count. The operator can have bound one that matches,
    /// too, for example `>`.
    ///
    /// # Errors
    /// The consumer would never get a message, or miss some without knowing it.
    ///
    /// - [`EngineError::NoStreamForSubject`] if none of these subjects is bound to a stream.
    /// - [`EngineError::AmbiguousSubject`] if there are several such streams. A consumer only reads one.
    /// - [`EngineError::InvalidSubject`] if `pattern` is no valid pattern.
    pub fn stream_of_filter(
        &self,
        pattern: &str,
        owner: Option<&TenantId>,
    ) -> Result<StreamId, EngineError> {
        let filter = SubjectPattern::parse(pattern)?;
        let (mut with_all, mut with_some) = (Vec::new(), Vec::new());
        for (bound, stream) in self.bindings.entries() {
            if owner.is_some_and(|tenant| !tenant.owns_stream(stream.name())) {
                continue;
            }
            let bound = SubjectPattern::parse(bound)?;
            if covers(&bound, &filter) {
                with_all.push(stream.clone());
            } else if overlap(&bound, &filter) {
                with_some.push(stream.clone());
            }
        }
        let streams = if with_all.is_empty() {
            with_some
        } else {
            with_all
        };
        let subject = pattern.to_string();
        match single_home(&streams) {
            Resolution::Routed(stream) => Ok(stream),
            Resolution::NoStream => Err(EngineError::NoStreamForSubject { subject }),
            Resolution::Ambiguous { matched } => {
                Err(EngineError::AmbiguousSubject { subject, matched })
            }
        }
    }
}

/// Whether `pattern` matches all subjects that `other` matches.
fn covers(pattern: &SubjectPattern<'_>, other: &SubjectPattern<'_>) -> bool {
    let (mut tokens, mut others) = (pattern.tokens(), other.tokens());
    loop {
        match (tokens.next(), others.next()) {
            // It matches everything from here on, but not nothing.
            (Some(">"), rest) => return rest.is_some(),
            (Some("*"), Some(token)) if token != ">" => {}
            (Some(token), Some(other)) if token == other => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

/// Whether there is a subject that both patterns match.
fn overlap(one: &SubjectPattern<'_>, other: &SubjectPattern<'_>) -> bool {
    let (mut ones, mut others) = (one.tokens(), other.tokens());
    loop {
        match (ones.next(), others.next()) {
            (Some(">"), Some(_)) | (Some(_), Some(">")) | (None, None) => return true,
            (Some("*"), Some(_)) | (Some(_), Some("*")) => {}
            (Some(token), Some(other)) if token == other => {}
            _ => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironbus_core::subject::Subject;

    /// Compares both answers with what the patterns say about all subjects with up to four tokens.
    #[test]
    fn two_patterns_are_compared_by_what_they_match() {
        let sequences = |tokens: &[&str], most: usize| {
            let mut all = vec![String::new()];
            let mut last = all.clone();
            for _ in 0..most {
                let longer = last.iter().flat_map(|start| {
                    let start = start.clone();
                    tokens.iter().map(move |token| match start.as_str() {
                        "" => (*token).to_string(),
                        start => format!("{start}.{token}"),
                    })
                });
                last = longer.collect();
                all.extend(last.iter().cloned());
            }
            all.remove(0);
            all
        };
        // A `*` or `>` also matches tokens that are in none of the patterns, such as `c`.
        let subjects = sequences(&["a", "b", "c"], 4);
        let patterns = sequences(&["a", "b", "*", ">"], 3);
        let patterns: Vec<_> = patterns
            .iter()
            .filter_map(|text| SubjectPattern::parse(text).ok())
            .collect();
        assert_eq!(patterns.len(), 4 + 3 * 4 + 9 * 4);
        let matches: Vec<Vec<bool>> = patterns
            .iter()
            .map(|pattern| {
                let subject = |text| Subject::parse_literal(text).unwrap();
                subjects
                    .iter()
                    .map(|text| pattern.matches(&subject(text)))
                    .collect()
            })
            .collect();
        for (one, its) in patterns.iter().zip(&matches) {
            for (other, others) in patterns.iter().zip(&matches) {
                let mut both = its.iter().zip(others);
                let has_all = both.clone().all(|(one, other)| *one || !other);
                assert_eq!(covers(one, other), has_all, "{one:?} covers {other:?}");
                let share_one = both.any(|(one, other)| *one && *other);
                assert_eq!(overlap(one, other), share_one, "{one:?} and {other:?}");
            }
        }
    }
}
