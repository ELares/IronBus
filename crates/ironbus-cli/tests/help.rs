// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the program says to somebody who does not know how to call it.

use std::process::{Command, Output};

fn ironbus(arguments: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ironbus"));
    command.args(arguments).output().unwrap()
}

/// The message must not disappear above a long text.
#[test]
fn an_error_in_the_arguments_only_says_what_is_wrong_and_where_to_look() {
    let fails = |arguments: &[&str]| {
        let output = ironbus(arguments);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        String::from_utf8(output.stderr).unwrap()
    };
    assert_eq!(
        fails(&["pub", "--nonsense"]),
        "error: unknown flag `--nonsense` for pub\nSee `ironbus pub --help`.\n"
    );
    assert_eq!(
        fails(&["publish"]),
        "error: unknown command `publish`\nSee `ironbus help`.\n"
    );
    assert_eq!(
        fails(&["help", "publish"]),
        "error: unknown command `publish`\nSee `ironbus help`.\n"
    );
    assert_eq!(fails(&[]), "error: no command given\nSee `ironbus help`.\n");
}

#[test]
fn a_command_explains_itself() {
    let page = |arguments: &[&str]| {
        let output = ironbus(arguments);
        assert_eq!(output.status.code(), Some(0), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };
    let of_pub = page(&["pub", "--help"]);
    assert!(of_pub.starts_with("USAGE:\n    ironbus pub "), "{of_pub}");
    assert!(of_pub.contains("--password-file <file>"), "{of_pub}");
    assert_eq!(page(&["help", "pub"]), of_pub);
    assert!(page(&["--help"]).contains("\n    pub  "));
}
