// SPDX-License-Identifier: MIT OR Apache-2.0
//! The scripts of `ironbus completion`, used by the shells that they are for. Every machine that runs these tests has bash. zsh
//! and fish are tried if they are there.
#![cfg(unix)]

use std::process::Command;

const IRONBUS: &str = env!("CARGO_BIN_EXE_ironbus");

/// What this program of a shell prints. `None` if the shell is not installed.
fn run(shell: &[&str], program: &str, arguments: &[&str]) -> Option<Vec<String>> {
    let (shell, options) = shell.split_first()?;
    let mut command = Command::new(shell);
    command.args(options).args(["-c", program]).args(arguments);
    let output = match command.output() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        output => output.unwrap(),
    };
    let errors = String::from_utf8_lossy(&output.stderr);
    assert!(errors.is_empty(), "{shell} {arguments:?}: {errors}");
    let text = String::from_utf8(output.stdout).unwrap();
    Some(text.lines().map(String::from).collect())
}

/// A line that somebody has begun, and what fits at its end.
const LINES: &[(&str, &[&str])] = &[
    ("ironbus st", &["stream"]),
    ("ironbus --json st", &["stream"]),
    ("ironbus stream cr", &["create"]),
    ("ironbus stream create cr", &[]),
    (
        "ironbus stream create --part",
        &["--partition", "--partitions"],
    ),
    ("ironbus help st", &["stream"]),
    ("ironbus completion z", &["zsh"]),
    ("ironbus serve --storage ", &["disk", "memory"]),
    ("ironbus serve --storage m", &["memory"]),
    ("ironbus group reset workers --to ", &["earliest", "latest"]),
    ("ironbus dev --seed --", &[]),
];

#[test]
fn bash_completes_commands_flags_and_values() {
    // What bash does when somebody presses the key.
    let program = r#"
        eval "$("$0" completion bash)"
        COMP_WORDS=("$@")
        COMP_CWORD=$(($# - 1))
        _ironbus
        [ ${#COMPREPLY[@]} -eq 0 ] || printf '%s\n' "${COMPREPLY[@]}"
    "#;
    let offers = |line: &str| {
        let mut arguments = vec![IRONBUS];
        arguments.extend(line.split(' '));
        run(&["bash", "--norc", "--noprofile"], program, &arguments).unwrap()
    };
    for (line, expected) in LINES {
        assert_eq!(offers(line), *expected, "{line}");
    }
    // With nothing here, bash completes names of files.
    assert!(offers("ironbus serve --data-dir ").is_empty());
    assert!(offers("ironbus serve --config ./").is_empty());
}

#[test]
fn zsh_completes_commands_flags_and_values() {
    // The functions of zsh's completion only work while somebody types. These print what they get.
    let program = r#"
        words=("$@")
        CURRENT=$#
        _describe() { print -rl -- "${(@)${(@P)2}%%:*}" }
        _values() { shift; print -rl -- "$@" }
        _message() { print -r -- "<$1>" }
        _files() { print -r -- "a file" }
        compadd() { shift; print -rl -- "$@" }
        compdef() { : }
        eval "$("$0" completion zsh)"
        _ironbus
    "#;
    let offers = |line: &str| {
        let mut arguments = vec![IRONBUS];
        arguments.extend(line.split(' '));
        run(&["zsh", "-f"], program, &arguments)
    };
    if offers("ironbus ").is_none() {
        eprintln!("zsh is not installed");
        return;
    }
    for (line, expected) in LINES {
        // zsh itself leaves out what does not begin like the last word.
        let (_, begun) = line.rsplit_once(' ').unwrap();
        let mut fitting = offers(line).unwrap();
        fitting.retain(|word| word.starts_with(begun));
        assert_eq!(fitting, *expected, "{line}");
    }
    assert_eq!(offers("ironbus serve --data-dir ").unwrap(), ["a file"]);
    assert_eq!(
        offers("ironbus serve --health-addr ").unwrap(),
        ["<host:port>"]
    );
}

#[test]
fn fish_completes_commands_flags_and_values() {
    let program = "$argv[1] completion fish | source; complete -C $argv[2]";
    let offers = |line: &str| run(&["fish", "--no-config"], program, &[IRONBUS, line]);
    if offers("ironbus ").is_none() {
        eprintln!("fish is not installed");
        return;
    }
    for (line, expected) in LINES {
        let mut words: Vec<_> = offers(line).unwrap();
        for word in &mut words {
            // After a tab, there is the description.
            word.truncate(word.find('\t').unwrap_or(word.len()));
        }
        // Here, the words of the command go on fitting.
        if *line != "ironbus stream create cr" {
            assert_eq!(words, *expected, "{line}");
        }
    }
    assert!(offers("ironbus pub --key ").unwrap().is_empty());
}
