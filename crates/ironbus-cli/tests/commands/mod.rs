// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands for the data directory of a stopped broker.
#![allow(dead_code)] // Every test file uses its own part of this.

use crate::broker::Broker;
use ironbus_client::Client;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The directory of the stream `orders`.
pub const ORDERS: &str = "streams/6f7264657273";

/// Runs a command, in which `''` stands for an empty argument. Returns its exit code, what it prints, and what it
/// complains about.
pub fn try_ironbus(data: &Path, command: &str) -> (i32, String, String) {
    let arguments = command.split_whitespace();
    let output = Command::new(env!("CARGO_BIN_EXE_ironbus"))
        .args(arguments.map(|argument| if argument == "''" { "" } else { argument }))
        .arg("--data-dir")
        .arg(data)
        .output()
        .unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    let code = output.status.code().unwrap();
    (code, text(output.stdout), text(output.stderr))
}

/// Runs a command that connects to the broker. Returns the same as [`try_ironbus`].
pub fn ask(broker: &Broker, command: &str) -> (i32, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_ironbus"))
        .args(command.split_whitespace())
        .args(["--addr", broker.addr()])
        .env("IRONBUS_CONFIG", "/nowhere/contexts.toml")
        .output()
        .unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    let code = output.status.code().unwrap();
    (code, text(output.stdout), text(output.stderr))
}

/// Runs a command that has to work, and returns what it prints.
pub fn ironbus(data: &Path, command: &str) -> String {
    let (code, printed, complaint) = try_ironbus(data, command);
    assert_eq!(code, 0, "{command}: {printed}{complaint}");
    printed
}

/// Runs a command that has to end with the exit code `expected`, and returns what it prints and what it complains about.
pub fn fails(data: &Path, command: &str, expected: i32) -> (String, String) {
    let (code, printed, complaint) = try_ironbus(data, command);
    assert_eq!(code, expected, "{command}: {printed}{complaint}");
    (printed, complaint)
}

/// All files below `dir`, with what is in them.
pub fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(&path));
        } else {
            found.insert(path.clone(), std::fs::read(&path).unwrap());
        }
    }
    found
}

pub fn connect(broker: &Broker) -> Client {
    broker.connect()
}
