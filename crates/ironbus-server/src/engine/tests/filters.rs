// SPDX-License-Identifier: MIT OR Apache-2.0
//! A consumer that only says which subjects it wants gets a stream that has them, or an error.

use super::*;
use crate::tenant::TenantId;

/// The stream for `pattern`, or how many there are.
fn find<F: Filesystem, C: Clock + Clone>(
    e: &Engine<F, C>,
    pattern: &str,
    owner: Option<&TenantId>,
) -> Result<String, usize> {
    match e.stream_of_filter(pattern, owner) {
        Ok(stream) => Ok(stream.name().to_string()),
        Err(EngineError::NoStreamForSubject { subject }) => {
            assert_eq!(subject, pattern);
            Err(0)
        }
        Err(EngineError::AmbiguousSubject { subject, matched }) => {
            assert_eq!(subject, pattern);
            Err(matched)
        }
        Err(other) => panic!("{pattern}: {other}"),
    }
}

#[test]
fn a_filter_reads_the_stream_that_has_its_subjects() {
    let mut e = open(config(10, 5));
    assert_eq!(find(&e, "orders.*", None), Err(0));
    for (stream, pattern) in [
        ("orders", "orders.>"),
        ("orders", "orders.*"),
        ("audit", "*.audit"),
        ("", "msg.>"),
        ("bills", "bill.old.paid"),
        ("bills", "bill.old.sent"),
        ("a", "shared.a"),
        ("b", "shared.b"),
        ("mirror", "copied.>"),
        ("copies", "copied.*"),
    ] {
        e.bind_subject(stream, pattern).unwrap();
    }
    for (filter, expected) in [
        // This one has all subjects, and `audit` only one of them.
        ("orders.*", Ok("orders")),
        ("orders.new.>", Ok("orders")),
        ("msg.orders.*", Ok("")),
        // No binding has all of these, but they are all in the same stream.
        ("bill.old.*", Ok("bills")),
        ("bill.old.>", Ok("bills")),
        ("bill.old.paid", Ok("bills")),
        ("bill.old.lost", Err(0)),
        // The stream `audit` has `bill.audit` and `shared.audit`.
        ("bill.>", Err(2)),
        ("shared.*", Err(3)),
        ("shared.a", Ok("a")),
        ("copied.it", Err(2)),
        ("orders", Err(0)),
        // Only `audit` has one of these.
        ("other.*", Ok("audit")),
        ("other.new.*", Err(0)),
    ] {
        assert_eq!(
            find(&e, filter, None),
            expected.map(str::to_string),
            "{filter}"
        );
    }
    let refused = e.stream_of_filter("a..b", None);
    assert!(matches!(refused, Err(EngineError::InvalidSubject(_))));
}

/// Nobody finds out what others have bound, or gets their messages.
#[test]
fn a_tenant_only_reads_streams_of_its_own() {
    let mut e = open(config(10, 5));
    let [acme, other] = ["acme", "other"].map(|name| TenantId::parse(name).unwrap());
    e.bind_subject("everything", ">").unwrap();
    e.bind_subject("other/orders", "acme.orders.*").unwrap();
    assert_eq!(find(&e, "acme.orders.*", Some(&acme)), Err(0));
    e.bind_subject("acme/orders", "acme.orders.*").unwrap();
    e.bind_subject("acme", "acme.msg.*").unwrap();
    let own = |stream: &str| Ok(stream.to_string());
    assert_eq!(find(&e, "acme.orders.*", Some(&acme)), own("acme/orders"));
    assert_eq!(find(&e, "acme.msg.*", Some(&acme)), own("acme"));
    assert_eq!(find(&e, "acme.orders.*", Some(&other)), own("other/orders"));
    assert_eq!(find(&e, "acme.orders.*", None), Err(3));
}
