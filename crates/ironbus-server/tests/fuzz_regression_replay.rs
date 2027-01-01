// SPDX-License-Identifier: MIT OR Apache-2.0
//! Runs the committed seeds of the fuzz targets, `fuzz/corpus-regression/<target>/<sha256>`, in the ordinary tests (#385).
//!
//! The nightly workflow lets libFuzzer look for new inputs that make a parser panic or read out of bounds. That needs a nightly
//! toolchain and a lot of time. This test only runs the inputs that are known, but on every system, with the stable toolchain,
//! and in every pull request. They are valid messages, damaged ones, and those that once made a parser fail.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

/// These files with fuzz targets become modules, and [`TARGETS`] is the list of them. So what runs here cannot differ from what
/// libFuzzer runs.
macro_rules! targets {
    ($($path:tt => $name:ident,)*) => {
        $(
            #[path = $path]
            // They say `#![no_main]`, which is only for programs.
            #[allow(unused_attributes, clippy::doc_markdown)]
            mod $name;
        )*

        const TARGETS: &[(&str, fn(&[u8]))] = &[$((stringify!($name), $name::run),)*];
    };
}

targets! {
    "../../../fuzz/fuzz_targets/ack_body.rs" => ack_body,
    "../../../fuzz/fuzz_targets/bind_subject_body.rs" => bind_subject_body,
    "../../../fuzz/fuzz_targets/compressed_unit.rs" => compressed_unit,
    "../../../fuzz/fuzz_targets/connect_auth_section.rs" => connect_auth_section,
    "../../../fuzz/fuzz_targets/connect_body.rs" => connect_body,
    "../../../fuzz/fuzz_targets/crafted_log.rs" => crafted_log,
    "../../../fuzz/fuzz_targets/cursor_snapshot.rs" => cursor_snapshot,
    "../../../fuzz/fuzz_targets/dead_letter_body.rs" => dead_letter_body,
    "../../../fuzz/fuzz_targets/deliver_batch_body.rs" => deliver_batch_body,
    "../../../fuzz/fuzz_targets/deliver_body.rs" => deliver_body,
    "../../../fuzz/fuzz_targets/frame_decode.rs" => frame_decode,
    "../../../fuzz/fuzz_targets/gap_marker_body.rs" => gap_marker_body,
    "../../../fuzz/fuzz_targets/info_body.rs" => info_body,
    "../../../fuzz/fuzz_targets/other_bodies.rs" => other_bodies,
    "../../../fuzz/fuzz_targets/password_material.rs" => password_material,
    "../../../fuzz/fuzz_targets/pub_body.rs" => pub_body,
    "../../../fuzz/fuzz_targets/pub_subject_body.rs" => pub_subject_body,
    "../../../fuzz/fuzz_targets/pub_to_body.rs" => pub_to_body,
    "../../../fuzz/fuzz_targets/record_codec.rs" => record_codec,
    "../../../fuzz/fuzz_targets/segment_scan.rs" => segment_scan,
    "../../../fuzz/fuzz_targets/segment_scan_compacted.rs" => segment_scan_compacted,
    "../../../fuzz/fuzz_targets/seq_snapshot.rs" => seq_snapshot,
    "../../../fuzz/fuzz_targets/sub_subject_body.rs" => sub_subject_body,
    "../../../fuzz/fuzz_targets/sub_to_body.rs" => sub_to_body,
    "../../../fuzz/fuzz_targets/txn_prepare_body.rs" => txn_prepare_body,
}

// Here, this program is the `libfuzzer_sys` of the targets, from which they get the macro.
extern crate self as libfuzzer_sys;

/// Only makes a function of each target.
#[macro_export]
macro_rules! fuzz_target {
    (|$data:ident: &[u8]| $body:block) => {
        pub fn run($data: &[u8]) $body
    };
}

/// A place in the repository.
fn place(path: &str) -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    root.join(path)
}

fn text(path: &str) -> String {
    std::fs::read_to_string(place(path)).unwrap()
}

/// The names of what is in this directory, without `.rs`.
fn names(dir: &str) -> BTreeSet<String> {
    let entries = std::fs::read_dir(place(dir)).unwrap();
    let names = entries.map(|entry| entry.unwrap().file_name().into_string().unwrap());
    let names = names.map(|name| name.trim_end_matches(".rs").to_owned());
    names.collect()
}

/// A panic says which seed it was: the output of a failed test has the last line that was printed.
#[test]
fn no_seed_makes_a_target_panic() {
    for (target, run) in TARGETS {
        let dir = format!("fuzz/corpus-regression/{target}");
        let seeds = names(&dir);
        assert!(!seeds.is_empty(), "{target}");
        for name in seeds {
            let seed = std::fs::read(place(&format!("{dir}/{name}"))).unwrap();
            let sha256 = Sha256::digest(&seed);
            let sha256 = sha256.iter().fold(String::new(), |mut text, byte| {
                write!(text, "{byte:02x}").unwrap();
                text
            });
            assert_eq!(
                name, sha256,
                "{target}: run `sh fuzz/seed-regression-corpus.sh`"
            );
            println!("{target} with the seed {name}");
            run(&seed);
        }
    }
}

/// A target that is missing here, or in `fuzz/Cargo.toml`, would not run, and nobody would notice.
#[test]
fn all_targets_are_there() {
    let here: BTreeSet<String> = TARGETS.iter().map(|(name, _)| (*name).to_owned()).collect();
    assert_eq!(here, names("fuzz/fuzz_targets"));
    assert_eq!(here, names("fuzz/corpus-regression"));
    let manifest = text("fuzz/Cargo.toml");
    let programs = manifest.split("[[bin]]").skip(1).map(|program| {
        let mut lines = program.lines().skip(1);
        let name = lines.next().unwrap().trim_start_matches("name = ");
        let name = name.trim_matches('"').to_owned();
        let path = format!("path = \"fuzz_targets/{name}.rs\"");
        assert_eq!(lines.next(), Some(&*path));
        name
    });
    assert_eq!(here, programs.collect());
}

/// Whoever adds a request or an answer to the protocol also has to add its decoder to a target.
#[test]
fn every_decoder_of_the_protocol_is_in_a_target() {
    let targets: String = TARGETS
        .iter()
        .map(|(name, _)| text(&format!("fuzz/fuzz_targets/{name}.rs")))
        .collect();
    let mut count = 0;
    for file in ["err", "frame", "message"] {
        let code = text(&format!("crates/ironbus-proto/src/{file}.rs"));
        for line in code.lines() {
            let Some(name) = line.strip_prefix("pub fn ") else {
                continue;
            };
            let name = name.split('(').next().unwrap();
            let is_decoder = ["decode_", "parse_", "unpack_"];
            if is_decoder.iter().any(|start| name.starts_with(start)) {
                assert!(targets.contains(&format!("{name}(")), "{name}");
                count += 1;
            }
        }
    }
    assert!(count > 30, "{count}");
}
