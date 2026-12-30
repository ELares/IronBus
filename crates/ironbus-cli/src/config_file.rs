// SPDX-License-Identifier: MIT OR Apache-2.0
//! The TOML config-FILE layer (#85, #86, #382): the file IO half of the configuration
//! system, the layer that slots BETWEEN env and default so the precedence becomes
//! `flag > env > FILE > default` (`docs/CONFIG.md` section 2).
//!
//! This module owns the parts that touch a FILE; the PURE grammar and the typed-key /
//! coupled-set validation live in the IO-free [`ironbus_core::config`] core and are
//! shared with the flag/env resolver. The flow is whole-read -> parse -> flatten ->
//! strict-validate -> build the per-key override layer:
//!
//! 1. read the whole file (a missing/unreadable file is a typed config error),
//! 2. parse it with the pure-Rust `toml` crate (a broken file fails fatally with the
//!    PATH and the line/column the parser reports),
//! 3. FLATTEN the nested `[section]` tables into dotted `section.key` -> raw-value pairs,
//! 4. strictly validate the KEY SET against [`ironbus_core::config::KEY_TABLE`]: an
//!    unknown key is REJECTED with a did-you-mean (or, under `--allow-unknown-config`,
//!    downgraded to a warning),
//! 5. expose the known keys as a [`FileLayer`] the resolver consults via the SAME
//!    `IRONBUS_<FLAG>` env-name mapping the env layer uses, so the existing
//!    `flag > env > default` resolvers gain the file layer with NO change to their
//!    relative order (env still beats file, file still beats default).
//!
//! With NO `--config`, none of this runs and the broker resolves exactly as today
//! (flag > env > default), so the default behavior is byte-for-byte unchanged.

use std::collections::BTreeMap;

use ironbus_core::config::{
    self, parse_byte_size, parse_duration_ms, KeyKind, RawKeyMap, UnknownKey,
};

use crate::{env_var_name, EnvFn};

/// A failure loading or parsing the `--config` file, carrying enough context for a clean
/// usage/config exit (never a panic). The caller maps each onto the usage exit code and the
/// message names the PATH (and, for a parse error, the line/column the `toml` parser reports).
#[derive(Debug)]
pub enum ConfigFileError {
    /// The file could not be read (absent, a directory, unreadable): names the path and the
    /// underlying IO error.
    Read {
        /// The `--config` path as given.
        path: String,
        /// The underlying IO error message.
        source: String,
    },
    /// The file is not valid TOML: names the path and the parser's line/column message.
    Parse {
        /// The `--config` path as given.
        path: String,
        /// The `toml` parser's message (already includes "line N, column M").
        message: String,
    },
    /// A known key carried the wrong TOML type (a string where an integer was expected, etc.):
    /// names the key and what was expected.
    Type {
        /// The fully-qualified dotted key.
        key: String,
        /// The mismatch description.
        message: String,
    },
    /// A duration/size LITERAL under a known key did not parse (a missing unit, a decimal-SI
    /// size, an overflow): names the key and the literal-grammar error.
    Literal {
        /// The fully-qualified dotted key.
        key: String,
        /// The literal-grammar error message.
        message: String,
    },
    /// One or more UNKNOWN keys, rejected (the default strict policy). Carries every rejected
    /// key with its did-you-mean so the operator sees them all at once.
    UnknownKeys(Vec<UnknownKey>),
}

impl std::fmt::Display for ConfigFileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConfigFileError::Read { path, source } => {
                write!(f, "cannot read config file `{path}`: {source}")
            }
            ConfigFileError::Parse { path, message } => {
                write!(f, "config file `{path}` is not valid TOML: {message}")
            }
            // A wrong-type and a bad-literal both name the key then the mismatch/grammar message.
            ConfigFileError::Type { key, message } | ConfigFileError::Literal { key, message } => {
                write!(f, "config key `{key}`: {message}")
            }
            ConfigFileError::UnknownKeys(keys) => {
                write!(f, "config file rejected: ")?;
                for (i, k) in keys.iter().enumerate() {
                    if i > 0 {
                        write!(f, "; ")?;
                    }
                    write!(f, "{k}")?;
                }
                Ok(())
            }
        }
    }
}

/// The resolved FILE layer: the known config keys mapped to the `IRONBUS_<FLAG>` env-name the
/// resolver looks up, so the existing `flag > env > default` resolvers consult the file by
/// reading this layer AFTER env and BEFORE the default. Built by [`load_config_file`]; consumed
/// through [`FileLayer::lookup_env_name`] inside a combined env-then-file closure.
#[derive(Debug, Default, Clone)]
pub struct FileLayer {
    /// `IRONBUS_<FLAG>` env-var name -> the already-normalized value string the resolver parses
    /// (durations/sizes as decimal-integer strings, bools as `true`/`false`, lists comma-joined,
    /// plain strings as-is), so the file value flows through the same parse path as an env value.
    by_env_name: BTreeMap<String, String>,
    /// Non-fatal warnings to surface: the unknown keys that `--allow-unknown-config` lets through.
    warnings: Vec<String>,
    /// True when the file explicitly set ANY retention key (drives the coupled-set
    /// "retention requested but all off" check, which fires only on an explicit request).
    retention_requested: bool,
}

impl FileLayer {
    /// Looks the FILE value up by its `IRONBUS_<FLAG>` env-name, the same name the resolver
    /// passes the env seam. Returns `None` when the file did not set that key, so the resolver
    /// falls through to the default. This is the read used by the combined env-then-file closure.
    #[must_use]
    pub fn lookup_env_name(&self, env_name: &str) -> Option<String> {
        self.by_env_name.get(env_name).cloned()
    }

    /// Says which key of the file an error is about. Whoever finds something wrong in a value from the file
    /// takes it for one from the environment, and calls it by the name of the variable.
    #[must_use]
    pub fn name_the_keys(&self, error: String, env: &EnvFn<'_>) -> String {
        let keys = config::KEY_TABLE.iter().filter_map(|spec| {
            let variable = env_var_name(spec.flag);
            let is_from_here = self.by_env_name.contains_key(&variable) && env(&variable).is_none();
            is_from_here.then(|| {
                (
                    format!("`{variable}`"),
                    format!("`{}` in the config file", spec.key),
                )
            })
        });
        keys.fold(error, |error, (variable, key)| {
            error.replace(&variable, &key)
        })
    }

    /// The non-fatal warnings the loader accumulated (downgraded unknown keys, etc.), for the
    /// caller to print to the log stream.
    #[must_use]
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    /// True when the file explicitly set any retention key, so the coupled-set validator runs the
    /// "retention requested but every limit is 0" check only when the operator asked for retention.
    #[must_use]
    pub fn retention_requested(&self) -> bool {
        self.retention_requested
    }
}

/// Reads, parses, and validates the `--config` file at `path`, producing a [`FileLayer`].
///
/// This is the whole-read -> parse -> flatten -> strict-validate pipeline. `allow_unknown`
/// (from `--allow-unknown-config`) downgrades an unknown key from a fatal error to a warning;
/// by default an unknown key is fatal (with a did-you-mean), so a typo that would silently
/// disable durability or retention is caught. A broken file fails with the PATH + line/column.
///
/// `read` is the whole-file reader seam: production passes a `std::fs::read_to_string` closure,
/// tests pass an in-memory map, so this function (and every test of the precedence and the
/// strict validation) is deterministic and IO-injectable.
///
/// # Errors
/// [`ConfigFileError`] for an unreadable file, a TOML parse error (with line/column), a typed
/// key with the wrong TOML type, a bad duration/size literal, or (strict mode) unknown keys.
pub fn load_config_file(
    path: &str,
    allow_unknown: bool,
    read: &dyn Fn(&str) -> Result<String, String>,
) -> Result<FileLayer, ConfigFileError> {
    let text = read(path).map_err(|source| ConfigFileError::Read {
        path: path.to_string(),
        source,
    })?;
    // Parse the WHOLE document to a typed `toml::Value`. The `toml` Display already carries
    // "line N column M"; keep it verbatim so the operator gets the exact location, and prefix the
    // path so a multi-file setup is clear.
    let value: toml::Value =
        toml::from_str(&text).map_err(|e: toml::de::Error| ConfigFileError::Parse {
            path: path.to_string(),
            message: e.to_string(),
        })?;
    // A valid TOML document is always a table at the top level; `from_str` rejects a non-table root.
    let table = value.as_table().ok_or_else(|| ConfigFileError::Parse {
        path: path.to_string(),
        message: "the top-level TOML value is not a table".to_string(),
    })?;

    // FLATTEN the nested tables into dotted `section.key` -> Value. A non-table top-level value
    // (the bare `profile` key) is kept as a top-level dotted key with no section prefix.
    let mut flat: BTreeMap<String, toml::Value> = BTreeMap::new();
    flatten_table("", table, &mut flat);

    // The raw key SET for the strict unknown-key check (the values are not consulted yet).
    let key_set: RawKeyMap = flat.keys().map(|k| (k.clone(), String::new())).collect();
    let unknown = config::validate_known_keys(&key_set);
    let mut warnings = Vec::new();
    if !unknown.is_empty() {
        if allow_unknown {
            // Downgraded: keep going, but surface every unknown key as a loud warning so an
            // operator who opted into the escape hatch still sees the typo.
            for u in &unknown {
                warnings.push(format!("ignoring {u} (--allow-unknown-config)"));
            }
        } else {
            return Err(ConfigFileError::UnknownKeys(unknown));
        }
    }

    // Build the env-name override layer from the KNOWN keys only (an unknown key, if it reached
    // here, was downgraded and is ignored, never wired into a knob).
    let mut by_env_name = BTreeMap::new();
    let mut retention_requested = false;
    for (key, value) in &flat {
        let Some(spec) = config::lookup_key(key) else {
            continue; // Unknown, but allowed.
        };
        let normalized = normalize_value(key, spec.kind, value)?;
        if key.starts_with("retention.") {
            retention_requested = true;
        }
        by_env_name.insert(env_var_name(spec.flag), normalized);
    }

    Ok(FileLayer {
        by_env_name,
        warnings,
        retention_requested,
    })
}

/// Recursively flattens a TOML table into dotted `section.key` -> leaf-value pairs. A nested
/// table extends the prefix; a leaf (scalar or array) is recorded under the accumulated dotted
/// key. Only ONE level of nesting is expected today (`[network.tls]` is the deepest), but the
/// recursion is general so a future nested section flattens without a special case.
fn flatten_table(
    prefix: &str,
    table: &toml::value::Table,
    out: &mut BTreeMap<String, toml::Value>,
) {
    for (key, value) in table {
        let dotted = if prefix.is_empty() {
            key.clone()
        } else {
            format!("{prefix}.{key}")
        };
        match value {
            toml::Value::Table(inner) => flatten_table(&dotted, inner, out),
            other => {
                out.insert(dotted, other.clone());
            }
        }
    }
}

/// Normalizes one typed TOML value into the string form the existing resolver parses, enforcing
/// the key's [`KeyKind`]: a duration/size literal STRING is parsed by the shared literal grammar
/// and re-emitted as a decimal-integer string (so the resolver's numeric parse sees a plain
/// integer); a plain integer is emitted as-is; a bool as `true`/`false`; an int list as a
/// comma-separated string; a free string as-is. A TOML type that does not match the key's kind is
/// a typed [`ConfigFileError::Type`] naming the key.
fn normalize_value(
    key: &str,
    kind: KeyKind,
    value: &toml::Value,
) -> Result<String, ConfigFileError> {
    match kind {
        KeyKind::Duration => {
            let raw = as_literal_str(key, value, "a duration string like \"30s\"")?;
            let ms = parse_duration_ms(&raw).map_err(|e| ConfigFileError::Literal {
                key: key.to_string(),
                message: e.to_string(),
            })?;
            Ok(ms.to_string())
        }
        KeyKind::ByteSize => {
            // A byte size may be a literal string (`"64MiB"`) OR a plain integer (raw bytes), so
            // an operator can write either; an integer is taken as a byte count verbatim.
            if let Some(i) = value.as_integer() {
                return non_negative(key, i);
            }
            let raw = as_literal_str(key, value, "a byte-size string like \"64MiB\"")?;
            let bytes = parse_byte_size(&raw).map_err(|e| ConfigFileError::Literal {
                key: key.to_string(),
                message: e.to_string(),
            })?;
            Ok(bytes.to_string())
        }
        KeyKind::Integer => {
            let i = value.as_integer().ok_or_else(|| ConfigFileError::Type {
                key: key.to_string(),
                message: format!("expected an integer, got a {}", value.type_str()),
            })?;
            non_negative(key, i)
        }
        KeyKind::Bool => {
            let b = value.as_bool().ok_or_else(|| ConfigFileError::Type {
                key: key.to_string(),
                message: format!("expected a boolean, got a {}", value.type_str()),
            })?;
            Ok(if b {
                "true".to_string()
            } else {
                "false".to_string()
            })
        }
        KeyKind::Ratio => match value {
            toml::Value::Float(ratio) => Ok(ratio.to_string()),
            toml::Value::Integer(ratio) => non_negative(key, *ratio),
            other => Err(ConfigFileError::Type {
                key: key.to_string(),
                message: format!("expected a number from 0 to 1, got a {}", other.type_str()),
            }),
        },
        KeyKind::Str => {
            let s = value.as_str().ok_or_else(|| ConfigFileError::Type {
                key: key.to_string(),
                message: format!("expected a string, got a {}", value.type_str()),
            })?;
            Ok(s.to_string())
        }
        KeyKind::IntList => {
            let arr = value.as_array().ok_or_else(|| ConfigFileError::Type {
                key: key.to_string(),
                message: format!("expected a list of integers, got a {}", value.type_str()),
            })?;
            let mut parts = Vec::with_capacity(arr.len());
            for item in arr {
                let i = item.as_integer().ok_or_else(|| ConfigFileError::Type {
                    key: key.to_string(),
                    message: format!(
                        "expected a list of integers, found a {} element",
                        item.type_str()
                    ),
                })?;
                parts.push(non_negative(key, i)?);
            }
            if parts.is_empty() {
                return Err(ConfigFileError::Type {
                    key: key.to_string(),
                    message: "expected a non-empty list of integers".to_string(),
                });
            }
            Ok(parts.join(","))
        }
        KeyKind::StrList => string_list(key, value),
    }
}

/// The strings of a list, as the environment variable has them: with commas between them.
fn string_list(key: &str, value: &toml::Value) -> Result<String, ConfigFileError> {
    let wrong = |message: String| ConfigFileError::Type {
        key: key.to_string(),
        message,
    };
    let not_a_list = || {
        let found = value.type_str();
        wrong(format!("expected a list of strings, got a {found}"))
    };
    let mut parts = Vec::new();
    for item in value.as_array().ok_or_else(not_a_list)? {
        let found = item.type_str();
        let not_a_string = || {
            wrong(format!(
                "expected a list of strings, found a {found} element"
            ))
        };
        let part = item.as_str().ok_or_else(not_a_string)?;
        // In the variable, it would be the end of the value.
        if part.contains(',') {
            return Err(wrong(format!("a value cannot have a comma: `{part}`")));
        }
        parts.push(part);
    }
    Ok(parts.join(","))
}

/// Extracts a literal STRING value for a duration/size key, or a typed type error naming the key.
fn as_literal_str(key: &str, value: &toml::Value, want: &str) -> Result<String, ConfigFileError> {
    value
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| ConfigFileError::Type {
            key: key.to_string(),
            message: format!("expected {want}, got a {}", value.type_str()),
        })
}

/// Rejects a negative TOML integer (every knob is a non-negative count/size), returning the
/// non-negative value as a decimal string.
fn non_negative(key: &str, i: i64) -> Result<String, ConfigFileError> {
    if i < 0 {
        return Err(ConfigFileError::Type {
            key: key.to_string(),
            message: format!("expected a non-negative integer, got {i}"),
        });
    }
    Ok(i.to_string())
}

#[cfg(test)]
mod tests {
    use ironbus_core::config::KeySpec;

    use super::*;

    /// A whole-file reader seam over a fixed in-memory document, so the loader is deterministic.
    fn reader(doc: &'static str) -> impl Fn(&str) -> Result<String, String> {
        move |_path: &str| Ok(doc.to_string())
    }

    /// The rows of the tables in the document about the configuration.
    fn rows() -> impl Iterator<Item = &'static str> {
        let document = include_str!("../../../docs/CONFIG.md");
        document.lines().filter(|line| line.starts_with("| `"))
    }

    #[test]
    fn the_document_has_every_key() {
        // The key without its section, and the flag. That is how a row begins.
        let names = config::KEY_TABLE.iter().map(|spec| {
            let (_, name) = spec.key.rsplit_once('.').unwrap_or(("", spec.key));
            let variable = env_var_name(spec.flag);
            format!("| `{name}` | `{}` / `{variable}` | ", spec.flag)
        });
        let mut names: Vec<_> = names.filter(|name| !name.contains("--profile")).collect();
        let mut described: Vec<_> = rows()
            .filter(|row| row.contains("` / `IRONBUS_"))
            .map(|row| row.split_inclusive("| ").take(3).collect::<String>())
            .collect();
        names.sort_unstable();
        described.sort_unstable();
        assert_eq!(described, names);
    }

    /// Somebody will copy them, and take away the comments in front of what they need.
    #[test]
    fn the_examples_in_the_document_work() {
        let document = include_str!("../../../docs/CONFIG.md").replace("\r\n", "\n");
        let examples = document.split("\n```toml\n").skip(1);
        let examples = examples.map(|rest| rest.split_once("\n```\n").unwrap().0);
        let is_setting = |text: &str| match text.split_once(" = ") {
            Some((key, _)) => !key.contains(' '),
            None => text.starts_with('[') && text.ends_with(']'),
        };
        let line_with_all = |line: &str| {
            let hidden = line.strip_prefix("# ").filter(|text| is_setting(text));
            hidden.unwrap_or(line).to_string() + "\n"
        };
        let mut most = 0;
        for example in examples {
            let with_all: String = example.lines().map(line_with_all).collect();
            for example in [example, &with_all] {
                let read = |_: &str| Ok(example.to_string());
                let layer = load_config_file("x", false, &read).unwrap();
                assert_eq!(layer.warnings(), [""; 0]);
                most = most.max(layer.by_env_name.len());
                let args = ["--config", "x"].map(ToString::to_string);
                crate::parse_serve_flags_with_env_and_reader(&args, &|_| None, &read).unwrap();
            }
        }
        assert!(most > 25, "{most}");
    }

    /// Values for this key that are not the default: how the file has them, and how they come after the flag.
    fn example(spec: &KeySpec) -> (String, &'static [&'static str]) {
        let text = match spec.kind {
            KeyKind::Bool => return ("true".to_string(), &[]),
            KeyKind::ByteSize => return ("\"5MiB\"".to_string(), &["5242880"]),
            KeyKind::Duration => return ("\"7s\"".to_string(), &["7000"]),
            KeyKind::Integer => return ("7".to_string(), &["7"]),
            KeyKind::Ratio => return ("0.5".to_string(), &["0.5"]),
            KeyKind::IntList => return ("[3, 4]".to_string(), &["3,4"]),
            KeyKind::StrList if spec.key.starts_with("cluster.") => {
                return ("[\"7=a:1\", \"8=b:2\"]".to_string(), &["7=a:1", "8=b:2"])
            }
            KeyKind::StrList => return ("[\"a\", \"b\"]".to_string(), &["a", "b"]),
            KeyKind::Str => match spec.flag {
                "--profile" => &["edge-tiny"],
                "--storage-mode" => &["shared-wal"],
                "--io-mode" => &["direct"],
                "--damaged-segments" => &["accept"],
                "--durability-level" => &["interval"],
                "--disk-full-policy" => &["drop-oldest"],
                "--compression" => &["none"],
                "--log-level" => &["debug"],
                "--cluster-listen" => &["a:2"],
                // An address, a path or a name.
                _ => &["something"],
            },
        };
        (format!("\"{}\"", text[0]), text)
    }

    #[test]
    fn a_setting_is_the_same_from_everywhere() {
        let settings = |args: &[&str], variable: Option<(&str, &str)>, file: &str| {
            let args: Vec<_> = args.iter().map(ToString::to_string).collect();
            let env = |name: &str| {
                let value = variable.filter(|(variable, _)| *variable == name);
                value.map(|(_, value)| value.to_string())
            };
            let read = |_: &str| Ok(file.to_string());
            let parsed = crate::parse_serve_flags_with_env_and_reader(&args, &env, &read);
            parsed
                .map(|mut parsed| {
                    // These say that there is a file, and what stands in it.
                    (parsed.reload, parsed.retention_requested) = (None, false);
                    format!("{parsed:#?}")
                })
                .map_err(|error| error.to_string())
        };
        let default = settings(&[], None, "");
        for spec in config::KEY_TABLE {
            // What else has to be there.
            let more: &[&str] = match spec.key {
                "encryption.key_file" => &["--encryption-key-id", "1"],
                "encryption.key_id" => &["--encryption-key-file", "x"],
                "cluster.id" => &["--cluster-peer", "7=a:1"],
                "cluster.peers" => &["--cluster-id", "7"],
                "cluster.listen" => &["--cluster-id", "7", "--cluster-peer", "7=a:1"],
                "cluster.peer_clients" => &[
                    "--cluster-id",
                    "7",
                    "--cluster-peer",
                    "7=a:3",
                    "--cluster-peer",
                    "8=b:4",
                ],
                _ => &[],
            };
            let (value, values) = example(spec);
            let flags = values.iter().flat_map(|value| [spec.flag, value]);
            let flags = if values.is_empty() {
                vec![spec.flag]
            } else {
                flags.collect()
            };
            let with_flag = settings(&[more, &flags].concat(), None, "");
            assert_ne!(with_flag, default, "{}", spec.flag);
            // Other builds refuse to start with these.
            let is_built = cfg!(feature = "encryption") || !spec.key.starts_with("encryption.");
            assert_eq!(with_flag.is_ok(), is_built, "{}: {with_flag:?}", spec.flag);

            let file = match spec.key.rsplit_once('.') {
                Some((section, name)) => format!("[{section}]\n{name} = {value}\n"),
                None => format!("{} = {value}\n", spec.key),
            };
            let with_file = settings(&[more, &["--config", "x"]].concat(), None, &file);
            assert_eq!(with_file, with_flag, "{file}");

            let (name, all) = (env_var_name(spec.flag), values.join(","));
            let all = if values.is_empty() { "true" } else { &all };
            let with_variable = settings(more, Some((&name, all)), "");
            assert_eq!(with_variable, with_flag, "{name}={all}");
        }
    }

    #[test]
    fn a_list_in_the_file_has_no_commas() {
        for (list, error) in [
            ("\"a\"", "expected a list of strings, got a string"),
            (
                "[\"a\", 1]",
                "expected a list of strings, found a integer element",
            ),
            ("[\"a,b\"]", "a value cannot have a comma: `a,b`"),
        ] {
            let read = |_: &str| Ok(format!("[delivery]\nbroadcast_groups = {list}\n"));
            let found = load_config_file("x", false, &read).unwrap_err().to_string();
            assert!(found.contains("delivery.broadcast_groups"), "{found}");
            assert!(found.contains(error), "{found}");
        }
    }

    /// The path of the file can come from the environment, so that a package or a container does not need another command.
    #[test]
    fn a_variable_can_name_the_file() {
        let load = |args: &[&str], variables: &[(&str, &str)]| {
            let args: Vec<_> = args.iter().map(ToString::to_string).collect();
            let env = |name: &str| {
                let mut all = variables.iter().copied();
                let found = all.find(|(variable, _)| *variable == name);
                found.map(|(_, value)| value.to_string())
            };
            let read = |path: &str| Ok(format!("[backpressure]\nmax_groups = {path}\nx = 1\n"));
            let parsed = crate::parse_serve_flags_with_env_and_reader(&args, &env, &read);
            parsed.map(|parsed| {
                (
                    parsed.config.max_groups,
                    parsed.reload.map(|origin| origin.path),
                )
            })
        };
        let (file, warns) = (crate::CONFIG_FILE, "IRONBUS_ALLOW_UNKNOWN_CONFIG");
        let from = |path: &str| (path.parse().unwrap(), Some(path.to_string()));
        assert_eq!(
            load(&[], &[(file, "3"), (warns, "true")]).unwrap(),
            from("3")
        );
        // The flag counts more.
        let with_flag = load(&["--config", "4"], &[(file, "3"), (warns, "1")]);
        assert_eq!(with_flag.unwrap(), from("4"));
        // An empty one is none, and `IRONBUS_CONFIG` belongs to the other commands.
        let nothing = (crate::DEFAULT_MAX_GROUPS, None);
        assert_eq!(
            load(&[], &[(file, ""), ("IRONBUS_CONFIG", "3")]).unwrap(),
            nothing
        );
        assert!(load(&[], &[(file, "3")])
            .unwrap_err()
            .to_string()
            .contains("backpressure.x"));
    }

    /// If the value is from the environment, that has to be changed, whatever the file says.
    #[test]
    fn an_error_says_where_the_value_is_from() {
        let error = |variable: Option<&str>| {
            let args = ["--config", "x"].map(ToString::to_string);
            let read = |_: &str| Ok("[durability]\nlevel = \"sinc\"\n".to_string());
            let env = |name: &str| {
                variable
                    .filter(|_| name == "IRONBUS_DURABILITY_LEVEL")
                    .map(ToString::to_string)
            };
            let parsed = crate::parse_serve_flags_with_env_and_reader(&args, &env, &read);
            parsed.unwrap_err().to_string()
        };
        let (in_file, in_environment) = (error(None), error(Some("anything")));
        assert!(
            in_file.contains("`durability.level` in the config file must be"),
            "{in_file}"
        );
        assert!(
            in_file.contains("`sinc`") && !in_file.contains("IRONBUS_"),
            "{in_file}"
        );
        assert!(
            in_environment.contains("`IRONBUS_DURABILITY_LEVEL` must be"),
            "{in_environment}"
        );
        assert!(in_environment.contains("`anything`"), "{in_environment}");
    }

    #[test]
    fn the_document_promises_no_reload_that_does_not_happen() {
        let hot = rows().filter(|row| row.contains("| HOT"));
        let mut hot: Vec<_> = hot.filter_map(|row| row.split('`').nth(1)).collect();
        hot.sort_unstable();
        let mut live = crate::reload::LIVE.map(|key| key.rsplit('.').next().unwrap());
        live.sort_unstable();
        assert_eq!(hot, live);
    }

    #[test]
    fn a_file_value_is_exposed_under_its_env_name() {
        let doc = "[storage]\nsegment_size = \"32MiB\"\n";
        let layer = load_config_file("/x.toml", false, &reader(doc)).unwrap();
        assert_eq!(
            layer.lookup_env_name("IRONBUS_MAX_SEGMENT_BYTES"),
            Some((32 * 1024 * 1024).to_string())
        );
    }

    #[test]
    fn a_duration_literal_is_normalized_to_milliseconds() {
        let doc = "[delivery]\nvisibility_timeout_ms = \"45s\"\n";
        let layer = load_config_file("/x.toml", false, &reader(doc)).unwrap();
        assert_eq!(
            layer.lookup_env_name("IRONBUS_VISIBILITY_TIMEOUT_MS"),
            Some("45000".to_string())
        );
    }

    #[test]
    fn a_byte_size_may_be_a_literal_or_a_plain_integer() {
        let doc = "[storage]\nmax_total_bytes = 1048576\n";
        let layer = load_config_file("/x.toml", false, &reader(doc)).unwrap();
        assert_eq!(
            layer.lookup_env_name("IRONBUS_MAX_TOTAL_BYTES"),
            Some("1048576".to_string())
        );
    }

    #[test]
    fn a_bool_and_a_list_normalize() {
        let doc = "[delivery]\nallow_unlimited_deliver = true\nbackoff_ms = [100, 500, 2000]\n";
        let layer = load_config_file("/x.toml", false, &reader(doc)).unwrap();
        assert_eq!(
            layer.lookup_env_name("IRONBUS_ALLOW_UNLIMITED_DELIVER"),
            Some("true".to_string())
        );
        assert_eq!(
            layer.lookup_env_name("IRONBUS_BACKOFF_MS"),
            Some("100,500,2000".to_string())
        );
    }

    #[test]
    fn the_dead_letter_keys_map_to_their_env_names() {
        // The #710 V2-M4 routing keys: a duration (normalized to ms), a string target list, and a
        // bool, each exposed under its IRONBUS_<FLAG> env name for the shared resolution path.
        let doc = "[delivery]\ndefault_message_ttl_ms = \"30s\"\n\
                   dead_letter_exchange = \"dead-a,dead-b\"\ndead_letter_expired = true\n";
        let layer = load_config_file("/x.toml", false, &reader(doc)).unwrap();
        assert_eq!(
            layer.lookup_env_name("IRONBUS_DEFAULT_MESSAGE_TTL_MS"),
            Some("30000".to_string())
        );
        assert_eq!(
            layer.lookup_env_name("IRONBUS_DEAD_LETTER_EXCHANGE"),
            Some("dead-a,dead-b".to_string())
        );
        assert_eq!(
            layer.lookup_env_name("IRONBUS_DEAD_LETTER_EXPIRED"),
            Some("true".to_string())
        );
    }

    #[test]
    fn the_encryption_keys_map_to_their_env_names() {
        let doc = "[encryption]\nkey_file = \"/etc/ironbus/at-rest.key\"\nkey_id = 7\n";
        let layer = load_config_file("/x.toml", false, &reader(doc)).unwrap();
        assert_eq!(
            layer.lookup_env_name("IRONBUS_ENCRYPTION_KEY_FILE"),
            Some("/etc/ironbus/at-rest.key".to_string())
        );
        assert_eq!(
            layer.lookup_env_name("IRONBUS_ENCRYPTION_KEY_ID"),
            Some("7".to_string())
        );
        assert!(layer.warnings().is_empty(), "{:?}", layer.warnings());
    }

    #[test]
    fn an_unknown_key_is_rejected_with_a_suggestion() {
        let doc = "[storage]\nsegmnet_size = \"32MiB\"\n";
        let err = load_config_file("/x.toml", false, &reader(doc)).unwrap_err();
        match err {
            ConfigFileError::UnknownKeys(keys) => {
                assert_eq!(keys.len(), 1);
                assert_eq!(keys[0].suggestion, Some("storage.segment_size"));
            }
            other => panic!("expected UnknownKeys, got {other}"),
        }
    }

    #[test]
    fn an_unknown_key_is_a_warning_under_allow_unknown() {
        let doc = "[storage]\nsegmnet_size = \"32MiB\"\n";
        let layer = load_config_file("/x.toml", true, &reader(doc)).unwrap();
        assert_eq!(layer.warnings().len(), 1);
        assert!(layer.warnings()[0].contains("segmnet_size"));
        // The unknown key is NOT wired into any knob.
        assert!(layer.lookup_env_name("IRONBUS_MAX_SEGMENT_BYTES").is_none());
    }

    /// Whoever writes that believes that nobody gets in without the token.
    #[test]
    fn a_mistake_in_any_section_refuses_the_file() {
        for (doc, message) in [
            ("[auth]\ntoken = \"x\"\n", "unknown config key `auth.token`"),
            (
                "[auth]\nconfig = \"/etc/ironbus/auth.toml\"\n",
                "unknown config key `auth.config`; did you mean `auth.config_file`?",
            ),
            (
                "[compression]\nlevel = 3\n[observability]\nmetrics_addr = \"x\"\n",
                "unknown config key `compression.level`; unknown config key `observability.metrics_addr`",
            ),
        ] {
            let error = load_config_file("/x.toml", false, &reader(doc)).unwrap_err();
            assert_eq!(error.to_string(), format!("config file rejected: {message}"));
            let layer = load_config_file("/x.toml", true, &reader(doc)).unwrap();
            assert_eq!(layer.warnings().len(), message.matches("unknown").count());
            assert!(layer.by_env_name.is_empty());
        }
    }

    #[test]
    fn a_ratio_is_a_number() {
        let load = |doc| load_config_file("/x.toml", false, &reader(doc));
        for (doc, value) in [
            ("[observability]\notlp_sample_ratio = 0.25\n", "0.25"),
            ("[observability]\notlp_sample_ratio = 1\n", "1"),
        ] {
            let value = Some(value.to_string());
            assert_eq!(
                load(doc)
                    .unwrap()
                    .lookup_env_name("IRONBUS_OTLP_SAMPLE_RATIO"),
                value
            );
        }
        for doc in [
            "[observability]\notlp_sample_ratio = \"1\"\n",
            "[observability]\notlp_sample_ratio = -1\n",
        ] {
            let error = load(doc).unwrap_err();
            assert!(
                error
                    .to_string()
                    .starts_with("config key `observability.otlp_sample_ratio`: expected"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_unitless_duration_in_the_file_is_rejected() {
        let doc = "[delivery]\nvisibility_timeout_ms = \"45\"\n";
        let err = load_config_file("/x.toml", false, &reader(doc)).unwrap_err();
        assert!(matches!(err, ConfigFileError::Literal { .. }), "{err}");
    }

    #[test]
    fn a_decimal_si_size_in_the_file_is_rejected() {
        let doc = "[storage]\nsegment_size = \"32MB\"\n";
        let err = load_config_file("/x.toml", false, &reader(doc)).unwrap_err();
        assert!(matches!(err, ConfigFileError::Literal { .. }), "{err}");
    }

    #[test]
    fn a_wrong_type_is_a_typed_error() {
        // consumer_credit is an integer; a string is a type error naming the key.
        let doc = "[backpressure]\nconsumer_credit = \"lots\"\n";
        let err = load_config_file("/x.toml", false, &reader(doc)).unwrap_err();
        match err {
            ConfigFileError::Type { key, .. } => {
                assert_eq!(key, "backpressure.consumer_credit");
            }
            other => panic!("expected Type, got {other}"),
        }
    }

    #[test]
    fn a_broken_file_reports_the_path_and_a_location() {
        let doc = "[storage\nsegment_size = \"32MiB\"\n";
        let err = load_config_file("/etc/ironbus.toml", false, &reader(doc)).unwrap_err();
        match err {
            ConfigFileError::Parse { path, message } => {
                assert_eq!(path, "/etc/ironbus.toml");
                assert!(message.contains("line"), "{message}");
            }
            other => panic!("expected Parse, got {other}"),
        }
    }

    #[test]
    fn an_unreadable_file_is_a_typed_read_error() {
        let read = |_p: &str| Err("No such file or directory".to_string());
        let err = load_config_file("/nope.toml", false, &read).unwrap_err();
        assert!(matches!(err, ConfigFileError::Read { .. }), "{err}");
    }

    #[test]
    fn setting_a_retention_key_marks_retention_requested() {
        let doc = "[retention]\nmax_retained_bytes = \"1GiB\"\n";
        let layer = load_config_file("/x.toml", false, &reader(doc)).unwrap();
        assert!(layer.retention_requested());
    }
}
