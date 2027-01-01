#!/usr/bin/env python3
# SPDX-License-Identifier: MIT OR Apache-2.0
"""Compiles the examples for the Rust and Go clients in the documents, as a reader would: in projects outside of this
repository's workspace, which have only what the documents tell the reader to add.

Each example becomes a function of its own. What the reader has to fill in, for example the message, is a parameter of it, or
one of the small functions below.

Usage: python3 scripts/ci/compile-examples.py <new directory>
"""

import pathlib
import re
import shutil
import subprocess
import sys

DOCUMENTS = ["README.md", "docs/CLIENT_SDKS.md", "docs/LINKS.md", "sdk/go/README.md"]

CARGO = """[package]
name = "documents"
version = "0.0.0"
edition = "2021"

[dependencies]
ironbus-client = {{ path = "{root}/crates/ironbus-client", features = ["tls"] }}
ironbus-client-async = {{ path = "{root}/crates/ironbus-client-async" }}

[workspace]
"""

RUST = """#![allow(unused, clippy::all)]
use std::time::Duration;

#[derive(Debug)]
struct MyError;
impl std::fmt::Display for MyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("mine")
    }
}
impl std::error::Error for MyError {}
enum State { Paid, Failed, Unknown }
struct Orders;
impl Orders {
    fn state_of<T>(&self, _: T) -> State { State::Unknown }
}
fn charge_customer() -> Result<(), MyError> { Ok(()) }
fn look_up(_: &[u8]) -> Vec<u8> { Vec::new() }
async fn prices_from_the_database(_: &[u8]) -> Vec<u8> { Vec::new() }

fn main() {}
"""

RUST_EXAMPLE = """
/// {place}
mod example_{number} {{
    use super::*;
    use {crate}::{{proto::*, *}};
    {kind}fn example(
        mut client: {client}, mut responder: {client}, orders: Orders, token: String, nodes: Vec<std::net::SocketAddr>,
        config: ClientConfig, message: PubBody<'_>, order: PubBody<'_>, job: PubBody<'_>, entry: PubBody<'_>,
    ) -> Result<(), Box<dyn std::error::Error>> {{
{code}
        Ok(())
    }}
}}
"""

GO_MOD = """module example.org/examples

go 1.24

require github.com/ELares/IronBus/sdk/go v0.0.0

replace github.com/ELares/IronBus/sdk/go => {root}/sdk/go
"""

GO = """package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"time"

	ironbus "github.com/ELares/IronBus/sdk/go"
)

type State int

const (
	Paid State = iota
	Failed
)

type Orders struct{}

func (Orders) StateOf(string) State { return Paid }

func chargeCustomer() error { return nil }

func use(...any) {}

var (
	err error
	_   = tls.Config{}
	_   = x509.NewCertPool
	_   = time.Second
)

func main() {}
"""

GO_PARAMETERS = {
    "ctx": "context.Context",
    "client": "*ironbus.Client",
    "message": "*ironbus.Message",
    "order": "*ironbus.Message",
    "job": "*ironbus.Message",
    "entry": "*ironbus.Message",
    "orders": "Orders",
    "p": "[]byte",
    "ca": "[]byte",
    "token": "string",
    "user": "string",
    "pass": "string",
    "addr": "string",
}


def examples(root, language):
    """The examples in this language, each with its place."""
    for document in DOCUMENTS:
        text = (root / document).read_text(encoding="utf-8")
        for block in re.finditer(rf"^```{language}\n(.*?)^```", text, re.S | re.M):
            yield f"{document}:{text[: block.start()].count(chr(10)) + 2}", block.group(1)


def rust(root, directory):
    """A project with all examples in Rust."""
    source = RUST
    for number, (place, code) in enumerate(examples(root, "rust"), 1):
        in_async = ".await" in code
        source += RUST_EXAMPLE.format(
            number=number,
            place=place,
            code=code,
            kind="async " if in_async else "",
            crate="ironbus_client_async" if in_async else "ironbus_client",
            client="AsyncClient" if in_async else "Client",
        )
    (directory / "src").mkdir(parents=True)
    (directory / "src/main.rs").write_text(source, encoding="utf-8")
    (directory / "Cargo.toml").write_text(CARGO.format(root=root), encoding="utf-8")
    # The versions that everything else here is tested with.
    shutil.copy(root / "Cargo.lock", directory)
    return number


def go(root, directory):
    """The same in Go."""
    source = GO
    for number, (place, code) in enumerate(examples(root, "go"), 1):
        code = re.sub(r"^import (\(.*?^\)|.*?)$", "", code, flags=re.S | re.M)
        declared = {name for names in re.findall(r"^(\w+(?:, \w+)*) :=", code, re.M) for name in names.split(", ")} - {"_"}
        parameters = ", ".join(f"{name} {kind}" for name, kind in GO_PARAMETERS.items() if name not in declared)
        used = ", ".join(sorted(declared))
        source += f"\n// {place}\nfunc example{number}({parameters}) {{\n{code}\n\tuse({used})\n}}\n"
    directory.mkdir(parents=True)
    (directory / "main.go").write_text(source, encoding="utf-8")
    (directory / "go.mod").write_text(GO_MOD.format(root=root), encoding="utf-8")
    return number


def main():
    root = pathlib.Path(__file__).resolve().parents[2]
    directory = pathlib.Path(sys.argv[1]).resolve()
    count = rust(root, directory / "rust")
    target = root / "target"
    subprocess.run(["cargo", "check", "--quiet", "--target-dir", target], cwd=directory / "rust", check=True)
    print(f"ok: {count} examples in Rust compile")
    count = go(root, directory / "go")
    subprocess.run(["go", "mod", "tidy"], cwd=directory / "go", check=True)
    subprocess.run(["go", "vet", "."], cwd=directory / "go", check=True)
    print(f"ok: {count} examples in Go compile")


if __name__ == "__main__":
    main()
