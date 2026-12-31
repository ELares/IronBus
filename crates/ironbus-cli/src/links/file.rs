// SPDX-License-Identifier: MIT OR Apache-2.0
//! The file with the links.
//!
//! ```toml
//! [[link]]
//! name = "warehouse"
//! streams = ["orders", { from = "alarms", to = "warehouse.alarms" }]
//!
//! [link.from]
//! addr = "warehouse.example.org:7777"
//! token_file = "/etc/ironbus/warehouse-token"
//! tls_ca = "/etc/ironbus/ca.pem"
//!
//! [link.to]
//! addr = "127.0.0.1:7777"
//! ```

use ironbus_storage::naming::is_valid_stream_name;
use toml::Value;

use super::{End, Link, Route, LOGIN};
use crate::context::Context;
use crate::login::Login;
use crate::toml_table::Section;

/// Together with what the link puts around it, this still fits into the name of a group and the id of a producer.
const MOST_NAME_BYTES: usize = 64;

/// Reads the `text` of the file `path`.
///
/// # Errors
/// What is wrong with it, and where.
pub(super) fn parse(text: &str, path: &str) -> Result<Vec<Link>, String> {
    let name = format!("`{path}`");
    let parsed: Value = text
        .parse()
        .map_err(|e| format!("{name} is not valid TOML: {e}"))?;
    let file = Section::of_file(name, &parsed)?;
    file.check_keys(&["link"])?;
    let mut links: Vec<Link> = Vec::new();
    for mut table in file.tables("link")? {
        let link = read_link(&mut table, &file)?;
        if links.iter().any(|other| other.name == link.name) {
            return Err(table.error("there is another link with this name"));
        }
        links.push(link);
    }
    if links.is_empty() {
        return Err(file.error("there is no `[[link]]` in it"));
    }
    match find_circle(&links) {
        Some((addr, route)) => Err(file.error(format!(
            "what is copied from {route} at {addr} would come back there, and be copied again and again; give the copy a stream of \
             its own"
        ))),
        None => Ok(links),
    }
}

fn read_link(table: &mut Section, file: &Section) -> Result<Link, String> {
    let name = table.take_name(file, "link")?;
    let is_good = |c: char| c.is_ascii_alphanumeric() || "-_.".contains(c);
    if !(1..=MOST_NAME_BYTES).contains(&name.len()) || !name.chars().all(is_good) {
        return Err(table.error(format!(
            "a name has 1 to {MOST_NAME_BYTES} letters, digits, `-`, `_` and `.`"
        )));
    }
    table.check_keys(&["name", "streams", "from", "to"])?;
    let from = table.needed("from", table.table("from")?)?;
    let to = table.needed("to", table.table("to")?)?;
    Ok(Link {
        name: name.to_owned(),
        from: read_end(&from)?,
        to: read_end(&to)?,
        routes: read_routes(table)?,
    })
}

fn read_end(table: &Section) -> Result<End, String> {
    table.check_keys(&[
        "addr",
        "token_file",
        "user",
        "password_file",
        "tls_ca",
        "tls_server_name",
        "tls_client_cert",
        "tls_client_key",
    ])?;
    let text = |key| Ok::<_, String>(table.text(key)?.map(str::to_owned));
    let addr = table.needed("addr", text("addr")?)?;
    if addr.trim().is_empty() {
        return Err(table.error("`addr` is empty"));
    }
    let (token_file, user) = (text("token_file")?, text("user")?);
    let password_file = text("password_file")?;
    for (key, file) in [
        ("token_file", &token_file),
        ("password_file", &password_file),
    ] {
        // Elsewhere, this is stdin. A link reads it more than once.
        if file.as_deref() == Some("-") {
            return Err(table.error(format!("`{key}` must be the name of a file")));
        }
    }
    let login = (token_file.clone(), user.clone(), password_file.clone());
    Login::new(&LOGIN, login.0, login.1, login.2).map_err(|e| table.error(e))?;
    Ok(End {
        addr,
        token_file,
        user,
        password_file,
        tls: Context {
            tls_ca: text("tls_ca")?,
            tls_server_name: text("tls_server_name")?,
            tls_client_cert: text("tls_client_cert")?,
            tls_client_key: text("tls_client_key")?,
            ..Context::default()
        },
    })
}

fn read_routes(table: &Section) -> Result<Vec<Route>, String> {
    let read = |value: &'_ Value| value.as_array().cloned();
    let expected = "a list of streams: `\"orders\"`, or `{ from = \"orders\", to = \"copy\" }`";
    let streams = table.needed("streams", table.get("streams", expected, read)?)?;
    let mut routes: Vec<Route> = Vec::new();
    for (number, stream) in (1..).zip(&streams) {
        let route = match stream {
            Value::String(name) => Route {
                from: name.clone(),
                to: name.clone(),
            },
            Value::Table(entries) => {
                let table = table.below(&format!("stream #{number}"), entries);
                table.check_keys(&["from", "to"])?;
                Route {
                    from: table.needed("from", table.text("from")?)?.to_owned(),
                    to: table.needed("to", table.text("to")?)?.to_owned(),
                }
            }
            _ => return Err(table.error(format!("`streams` must be {expected}"))),
        };
        for name in [&route.from, &route.to] {
            if !name.is_empty() && !is_valid_stream_name(name) {
                return Err(table.error(format!("{name:?} cannot be the name of a stream")));
            }
        }
        // They would share their position in it.
        if routes.iter().any(|other| other.from == route.from) {
            return Err(table.error(format!(
                "{route}: one link can copy a stream only once; use another link for the second copy"
            )));
        }
        routes.push(route);
    }
    if routes.is_empty() {
        return Err(table.error("`streams` is empty"));
    }
    Ok(routes)
}

/// A stream whose copies come back to it, over whatever way, if there is one. This only sees the links of this file, and takes two
/// addresses for two brokers.
fn find_circle(links: &[Link]) -> Option<(&str, &Route)> {
    let mut steps = Vec::new();
    for link in links {
        for route in &link.routes {
            let from = (link.from.addr.as_str(), route.from.as_str());
            let to = (link.to.addr.as_str(), route.to.as_str());
            steps.push((from, to, route));
        }
    }
    for (start, first, route) in &steps {
        let mut reached = vec![*first];
        let mut done = 0;
        while let Some(place) = reached.get(done).copied() {
            if place == *start {
                return Some((start.0, route));
            }
            for (from, to, _) in &steps {
                if *from == place && !reached.contains(to) {
                    reached.push(*to);
                }
            }
            done += 1;
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const TWO_LINKS: &str = r#"
        [[link]]
        name = "warehouse"
        streams = ["orders", { from = "alarms", to = "warehouse.alarms" }, ""]
        [link.from]
        addr = "warehouse.example.org:7777,standby.example.org:7777"
        token_file = "/etc/ironbus/warehouse-token"
        tls_ca = "/etc/ironbus/ca.pem"
        tls_server_name = "warehouse"
        tls_client_cert = "/etc/ironbus/link.pem"
        tls_client_key = "/etc/ironbus/link-key.pem"
        [link.to]
        addr = "127.0.0.1:7777"
        user = "link"
        password_file = "/etc/ironbus/link-password"

        [[link]]
        name = "Prices_2.0-a"
        streams = [{ from = "", to = "prices" }]
        from = { addr = "127.0.0.1:7777" }
        to = { addr = "warehouse.example.org:7777" }
    "#;

    fn route(from: &str, to: &str) -> Route {
        Route {
            from: from.to_owned(),
            to: to.to_owned(),
        }
    }

    #[test]
    fn a_file_with_everything() {
        let some = |text: &str| Some(text.to_owned());
        let here = "127.0.0.1:7777".to_owned();
        let links = [
            Link {
                name: "warehouse".to_owned(),
                from: End {
                    addr: "warehouse.example.org:7777,standby.example.org:7777".to_owned(),
                    token_file: some("/etc/ironbus/warehouse-token"),
                    tls: Context {
                        tls_ca: some("/etc/ironbus/ca.pem"),
                        tls_server_name: some("warehouse"),
                        tls_client_cert: some("/etc/ironbus/link.pem"),
                        tls_client_key: some("/etc/ironbus/link-key.pem"),
                        ..Context::default()
                    },
                    ..End::default()
                },
                to: End {
                    addr: here.clone(),
                    user: some("link"),
                    password_file: some("/etc/ironbus/link-password"),
                    ..End::default()
                },
                routes: vec![
                    route("orders", "orders"),
                    route("alarms", "warehouse.alarms"),
                    route("", ""),
                ],
            },
            Link {
                name: "Prices_2.0-a".to_owned(),
                from: End {
                    addr: here,
                    ..End::default()
                },
                to: End {
                    addr: "warehouse.example.org:7777".to_owned(),
                    ..End::default()
                },
                routes: vec![route("", "prices")],
            },
        ];
        assert_eq!(parse(TWO_LINKS, "links.toml").unwrap(), links);
    }

    /// Each mistake is one change of a file that is right.
    #[test]
    fn a_mistake_is_an_error_that_says_where_it_is() {
        let long = format!("name = \"{}\"", "x".repeat(65));
        let name = "name = \"warehouse\"";
        let streams = "\"orders\", {";
        let token = "token_file = \"/etc/ironbus/warehouse-token\"";
        let at = |place: &str| format!("`links.toml`, link `warehouse`{place}: ");
        let (link, from) = (at(""), at(", from"));
        let naming = "a name has 1 to 64 letters, digits, `-`, `_` and `.`";
        #[rustfmt::skip]
        let mistakes = [
            (name, "", "`links.toml`, link #1: ", "`name` is missing"),
            (name, "name = 7", "`links.toml`, link #1: ", "`name` must be a string"),
            (name, "name = \"\"", "`links.toml`, link ``: ", naming),
            (name, "name = \"a b\"", "`links.toml`, link `a b`: ", naming),
            (name, &long, "`links.toml`, link `xxx", naming),
            (name, "name = \"Prices_2.0-a\"", "`links.toml`, link `Prices_2.0-a`: ", "there is another link with this name"),
            (name, "name = \"warehouse\"\nstream = \"a\"", &link, "unknown key `stream`"),
            (streams, "7, {", &link, "`streams` must be a list of streams: "),
            (streams, "\"two words\", {", &link, "\"two words\" cannot be the name of a stream"),
            (streams, "\"alarms\", {", &link, "`alarms` to `warehouse.alarms`: one link can copy a stream only once"),
            (", to = \"warehouse.alarms\"", "", &at(", stream #2"), "`to` is missing"),
            ("from = \"alarms\",", "form = \"alarms\",", &at(", stream #2"), "unknown key `form`"),
            ("[link.from]", "[link.source]", &link, "unknown key `source`"),
            ("[link.to]", "[link.from.to]", &link, "`to` is missing"),
            (token, "token_file = \"-\"", &from, "`token_file` must be the name of a file"),
            (token, "user = \"link\"", &from, "`user` needs `password_file`"),
            (token, "password = \"secret\"", &from, "unknown key `password`"),
            ("addr = \"127.0.0.1:7777\"\n        user", "user", &at(", to"), "`addr` is missing"),
            ("addr = \"127.0.0.1:7777\"\n        user", "addr = \" \"\nuser", &at(", to"), "`addr` is empty"),
            ("[[link]]", "[[link]", "`links.toml` ", "is not valid TOML: "),
        ];
        for (old, new, place, error) in mistakes {
            assert!(TWO_LINKS.contains(old), "{old}");
            let text = TWO_LINKS.replacen(old, new, 1);
            let result = parse(&text, "links.toml").unwrap_err();
            assert!(
                result.starts_with(place) && result.contains(error),
                "{new}: {result}"
            );
        }
        for (text, error) in [
            ("", "`links.toml`: there is no `[[link]]` in it"),
            (
                "[[links]]",
                "`links.toml`: unknown key `links` (known are `link`)",
            ),
            (
                "link = 7",
                "`links.toml`: `link` must be a list of tables in `[[ ]]`",
            ),
        ] {
            assert_eq!(parse(text, "links.toml").unwrap_err(), error);
        }
    }

    #[test]
    fn the_examples_in_the_documents_are_right() {
        for (document, name) in [
            (include_str!("../../../../docs/LINKS.md"), "docs/LINKS.md"),
            (include_str!("../../../../README.md"), "README.md"),
        ] {
            // On Windows, git ends the lines in another way.
            let document = document.replace("\r\n", "\n");
            let blocks = document.split("```toml\n").skip(1);
            let blocks = blocks.filter_map(|rest| rest.split("```").next());
            let examples: Vec<_> = blocks.filter(|text| text.contains("[[link]]")).collect();
            assert!(!examples.is_empty(), "{name}");
            for example in examples {
                let links = parse(example, name).unwrap();
                assert_eq!(links[0].routes[1], route("alarms", "site-7.alarms"));
            }
        }
    }

    /// Each link is written as `<from> <to>`, with the address and the stream of both ends.
    #[test]
    fn copies_must_not_come_back() {
        for (links, circle) in [
            (&["a/orders b/orders", "b/prices a/prices"][..], None),
            (
                &["a/orders b/orders", "a/orders b/copy", "b/orders c/orders"],
                None,
            ),
            (&["a/orders a/orders"], Some("`orders` at a")),
            (
                &["a/orders b/copy", "b/copy a/orders"],
                Some("`orders` to `copy` at a"),
            ),
            (
                &["x/a a/a", "a/a b/b", "b/b c/c", "c/c a/a"],
                Some("`a` to `b` at a"),
            ),
        ] {
            let links = links.iter().zip(1..).map(|(link, number)| {
                let (from, to) = link.split_once(' ').unwrap();
                let [from, to] = [from, to].map(|end| end.split_once('/').unwrap());
                format!(
                    "[[link]]\nname = \"{number}\"\nstreams = [{{ from = \"{}\", to = \"{}\" }}]\n\
                     from = {{ addr = \"{}\" }}\nto = {{ addr = \"{}\" }}\n",
                    from.1, to.1, from.0, to.0
                )
            });
            let text: String = links.collect();
            let result = parse(&text, "links.toml");
            let expected = circle.map(|stream| {
                format!("`links.toml`: what is copied from {stream} would come back there, and be copied again and again; give the \
                         copy a stream of its own")
            });
            assert_eq!(result.err(), expected, "{text}");
        }
    }
}
