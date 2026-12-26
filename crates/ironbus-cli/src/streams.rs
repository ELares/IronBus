// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands for the streams in the data directory of a stopped broker (#586): `stream ls`, `info`, `create`, `bind`,
//! `purge` and `rm`.

use crate::selection::Flags;
use crate::CliError;
#[cfg(unix)]
use crate::{
    escape_json, lock_stopped_broker, map_offline_err,
    selection::{
        find_logs, map_log_err, members_of, name_of, name_of_group, open_data_dir, Selection,
    },
    SystemClock,
};
use ironbus_core::subject::SubjectPattern;
use ironbus_storage::naming::is_valid_stream_name;
#[cfg(unix)]
use ironbus_storage::{
    admin::{create_stream, purge_log, remove_stream},
    fs::Filesystem as _,
    layout::SHARED_WAL_SUBDIR,
    log::LogConfig,
    segment::StorageError,
    stream_logs::{LogRange, StreamLog},
};
use std::io::Write;
#[cfg(unix)]
use std::path::Path;

/// The version of the object that `stream ls --json` writes (`ironbus.cli.stream-ls.vN`), per `docs/CLI_CONTRACT.md`.
/// Another optional field does not change it. Everything else does. It is also in `docs/compat/versions.md`, as the others.
#[cfg(unix)]
const STREAM_LS_SCHEMA_VERSION: u32 = 2;
/// The same for `stream info` (`ironbus.cli.stream-info.vN`).
#[cfg(unix)]
const STREAM_INFO_SCHEMA_VERSION: u32 = 2;
/// The same for `stream create` (`ironbus.cli.stream-create.vN`).
#[cfg(unix)]
const STREAM_CREATE_SCHEMA_VERSION: u32 = 1;
/// The same for `stream bind` (`ironbus.cli.stream-bind.vN`).
#[cfg(unix)]
const STREAM_BIND_SCHEMA_VERSION: u32 = 1;
/// The same for `stream purge` and `stream rm` (`ironbus.cli.stream-purge.vN` and `ironbus.cli.stream-rm.vN`).
#[cfg(unix)]
const STREAM_PURGE_SCHEMA_VERSION: u32 = 1;

/// Runs `stream`.
///
/// # Errors
/// [`CliError::Usage`] for a wrong subcommand, flag or name. The others are those of the subcommand.
pub(crate) fn run_stream(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let (sub, rest) = args.split_first().ok_or_else(|| {
        CliError::Usage("stream needs a subcommand (ls|info|create|bind|purge|rm)".to_string())
    })?;
    let verb = format!("stream {sub}");
    let parse = |names, more: &[&str]| Flags::parse(&verb, rest, names, more);
    // The stream is what these commands are about, so its name needs no flag.
    let parse_name = |more: &[&str]| {
        let mut flags = parse(1, more)?;
        flags.selection.stream = flags.names.pop();
        Ok::<_, CliError>(flags)
    };
    match sub.as_str() {
        "ls" => list(&verb, &parse(0, &[])?, out),
        "info" => list(&verb, &parse_name(&["--partition"])?, out),
        "create" => {
            let flags = parse(1, &[])?;
            let stream = &flags.names[0];
            if !is_valid_stream_name(stream) {
                return Err(CliError::Usage(format!(
                    "stream create needs a valid NAMED stream name (1 to 128 graphic-ASCII bytes), got {stream:?} \
                     (the default stream \"\" always exists and cannot be created)"
                )));
            }
            create(&flags, stream, out)
        }
        "bind" => {
            let flags = parse(2, &[])?;
            let (subject, stream) = (&flags.names[0], &flags.names[1]);
            // The broker refuses such a pattern, too.
            SubjectPattern::parse(subject).map_err(|error| {
                CliError::Usage(format!("invalid subject pattern {subject:?}: {error}"))
            })?;
            if !stream.is_empty() && !is_valid_stream_name(stream) {
                return Err(CliError::Usage(format!(
                    "stream bind needs a valid target stream name (1 to 128 graphic-ASCII bytes) or \"\" \
                     for the default stream, got {stream:?}"
                )));
            }
            bind(&flags, subject, stream, out)
        }
        "purge" | "rm" => {
            let more: &[&str] = match sub.as_str() {
                "purge" => &["--force", "--partition"],
                _ => &["--force"],
            };
            let flags = parse_name(more)?;
            match flags.selection.stream.as_deref() {
                Some("") => {
                    return Err(CliError::Usage(format!(
                        "{verb} cannot target the default stream \"\" (it is the root log); name a stream"
                    )));
                }
                Some(stream) if !is_valid_stream_name(stream) => {
                    return Err(CliError::Usage(format!(
                        "{verb} needs a valid NAMED stream name (1 to 128 graphic-ASCII bytes), got {stream:?}"
                    )));
                }
                _ => {}
            }
            delete(&verb, &flags, out)
        }
        other => Err(CliError::Usage(format!(
            "unknown stream subcommand `{other}` (expected ls|info|create|bind|purge|rm)"
        ))),
    }
}

/// Runs `stream ls`, or `stream info` for one stream: tells which messages each log has. Changes nothing, and takes no
/// lock. If a log cannot be read, the others are still listed, and the exit code tells about it.
#[cfg(unix)]
fn list(verb: &str, flags: &Flags, out: &mut impl Write) -> Result<(), CliError> {
    let (data_dir, selection) = (&*flags.data_dir, &flags.selection);
    let logs = if selection.stream.is_some() {
        selection.logs(data_dir)?
    } else {
        find_logs(data_dir, None, None)?
    };
    let mut result = Ok(());
    let logs = logs.into_iter().map(|(log, range)| {
        let range = range.map_err(|error| {
            let error = map_log_err(data_dir, &log, &error);
            let text = error.to_string();
            if result.is_ok() {
                result = Err(error);
            }
            text
        });
        (log, range)
    });
    let logs: Vec<_> = logs.collect();
    if flags.json {
        let version = match verb {
            "stream info" => STREAM_INFO_SCHEMA_VERSION,
            _ => STREAM_LS_SCHEMA_VERSION,
        };
        let logs = logs.iter().map(|(log, range)| log_json(log, range));
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.{}.v{version}\",\"logs\":[{}],\"ok\":{},\"exit_code\":{}}}",
            verb.replace(' ', "-"),
            logs.collect::<Vec<_>>().join(","),
            result.is_ok(),
            result.as_ref().map_or_else(CliError::exit_code, |()| 0),
        )?;
        return result;
    }
    for (log, range) in &logs {
        let part = match log {
            StreamLog::Partition(_, partition) => format!(" partition={partition}"),
            StreamLog::Level(_, level) => format!(" level={level}"),
            StreamLog::Default | StreamLog::Named(_) => String::new(),
        };
        // The default stream is called like the default group.
        write!(out, "stream {}{part} ", name_of_group(log.stream()))?;
        match range {
            Ok(range) => writeln!(
                out,
                "records={} range=[{}, {}){}",
                range.records,
                range.earliest_retained,
                range.durable_head,
                if range.has_loss { " LOSS" } else { "" },
            )?,
            Err(error) => writeln!(out, "cannot be read: {error}")?,
        }
    }
    result
}

/// The JSON object for a log, or for why it cannot be read.
#[cfg(unix)]
fn log_json(log: &StreamLog, range: &Result<LogRange, String>) -> String {
    let kind = match log {
        StreamLog::Default | StreamLog::Named(_) => "stream",
        StreamLog::Partition(..) => "partition",
        StreamLog::Level(..) => "level",
    };
    let members = members_of(log.stream(), log.part());
    let range = match range {
        Ok(range) => format!(
            "\"earliest_retained\":{},\"durable_head\":{},\"records\":{},\"has_loss\":{}",
            range.earliest_retained, range.durable_head, range.records, range.has_loss,
        ),
        Err(error) => format!("\"unreadable\":\"{}\"", escape_json(error)),
    };
    format!("{{{members}\"kind\":\"{kind}\",{range}}}")
}

/// Creates a stream while no broker is running ([`create_stream`]). Returns whether there was none.
#[cfg(unix)]
fn create_if_absent(data_dir: &Path, stream: &str) -> Result<bool, CliError> {
    let _lock = lock_stopped_broker(data_dir, "create a stream in")?;
    let (clock, config) = (SystemClock::new(), LogConfig::default());
    let created = create_stream(&open_data_dir(data_dir)?, clock, config, stream);
    created.map_err(|error| map_offline_err(data_dir, &error))
}

/// Runs `stream create`.
#[cfg(unix)]
fn create(flags: &Flags, stream: &str, out: &mut impl Write) -> Result<(), CliError> {
    let created = create_if_absent(&flags.data_dir, stream)?;
    if flags.json {
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.stream-create.v{STREAM_CREATE_SCHEMA_VERSION}\",\"stream\":\"{}\",\"created\":{created},\"ok\":true,\"exit_code\":0}}",
            escape_json(stream),
        )?;
    } else if created {
        writeln!(out, "stream create: created stream {stream:?}")?;
    } else {
        writeln!(
            out,
            "stream create: stream {stream:?} already exists (no change)"
        )?;
    }
    Ok(())
}

/// Runs `stream bind`: creates the stream that a subject is to be bound to. The binding itself needs a running broker,
/// which saves it. So this only makes sure that there is a stream, and says so.
#[cfg(unix)]
fn bind(flags: &Flags, subject: &str, stream: &str, out: &mut impl Write) -> Result<(), CliError> {
    // The default stream always exists.
    let declared = !stream.is_empty() && create_if_absent(&flags.data_dir, stream)?;
    if flags.json {
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.stream-bind.v{STREAM_BIND_SCHEMA_VERSION}\",\"subject\":\"{}\",\"stream\":\"{}\",\"target_declared\":{declared},\"route_persisted\":false,\"ok\":true,\"exit_code\":0}}",
            escape_json(subject),
            escape_json(stream),
        )?;
        return Ok(());
    }
    let target = name_of_group(stream);
    let what = if declared {
        format!("declared target stream {target}")
    } else {
        format!("target stream {target} already exists")
    };
    writeln!(out, "stream bind: {what} for subject {subject:?}")?;
    writeln!(
        out,
        "note: the subject is NOT bound yet. This command only makes sure that the stream exists. A client with the \
         admin scope binds the subject while the broker runs (BindSubject), and the broker keeps that from then on."
    )?;
    Ok(())
}

/// Runs `stream purge` or `stream rm` while no broker is running ([`purge_log`], [`remove_stream`]). Without `--force`,
/// this only says how much would be deleted.
#[cfg(unix)]
fn delete(verb: &str, flags: &Flags, out: &mut impl Write) -> Result<(), CliError> {
    let (data_dir, selection) = (&*flags.data_dir, &flags.selection);
    let is_removal = verb == "stream rm";
    let data = open_data_dir(data_dir)?;
    if data.subdir_exists(SHARED_WAL_SUBDIR)? {
        return Err(CliError::Usage(format!(
            "{verb} cannot delete a single stream here, because all streams share one log \
             (--storage-mode shared-wal)"
        )));
    }
    let name = selection.name();
    if !flags.is_forced {
        let records = count_records(selection, data_dir)?;
        let more = if is_removal {
            ", its dead letters and the positions of its groups"
        } else {
            ""
        };
        return Err(CliError::Usage(format!(
            "{verb} would DROP {records} of the {name}{more}: pass --force (or --yes) to confirm (nothing was \
             deleted)"
        )));
    }
    let _lock = lock_stopped_broker(data_dir, "delete a stream in")?;
    let (records, segments) = if is_removal {
        let removed = remove_stream(&data, selection.stream());
        let removed = removed.map_err(|error| match &error {
            StorageError::Io(e) if e.kind() == std::io::ErrorKind::NotFound => {
                selection.not_found(data_dir)
            }
            error => map_offline_err(data_dir, error),
        })?;
        (removed.records, removed.segments_removed)
    } else {
        let (mut records, mut segments) = (0, 0);
        for log in selection.dirs(data_dir)? {
            let purged = purge_log(&data, SystemClock::new(), &log);
            let purged = purged.map_err(|error| map_log_err(data_dir, &log, &error))?;
            records += purged.records;
            segments += purged.segments_removed;
        }
        (Ok(records), segments)
    };
    // Nobody knows how many records there were in a log that cannot be read.
    let unreadable = records.as_ref().err().map(ToString::to_string);
    let records = records.unwrap_or(0);
    if flags.json {
        let unreadable = unreadable.map(|e| format!(",\"unreadable\":\"{}\"", escape_json(&e)));
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.{}.v{STREAM_PURGE_SCHEMA_VERSION}\",{}\"records_dropped\":{records},\"segments_removed\":{segments}{},\"ok\":true,\"exit_code\":0}}",
            verb.replace(' ', "-"),
            members_of(selection.stream(), selection.partition),
            unreadable.unwrap_or_default(),
        )?;
        return Ok(());
    }
    let records = match unreadable {
        Some(error) => format!("an unknown number of records ({error})"),
        None => format!("{records} record(s)"),
    };
    let done = if is_removal {
        format!("removed the {name} with {records}")
    } else {
        format!("dropped {records} from the {name}")
    };
    writeln!(out, "{verb}: {done} ({segments} segment file(s) removed)")?;
    Ok(())
}

/// How many records would be deleted. That they cannot be read does not keep them from being deleted.
#[cfg(unix)]
fn count_records(selection: &Selection, data_dir: &Path) -> Result<String, CliError> {
    let mut records = 0;
    for (log, range) in selection.logs(data_dir)? {
        match range {
            Ok(range) => records += range.records,
            Err(error @ StorageError::Io(_)) if !error.is_damage() => {
                return Err(map_log_err(data_dir, &log, &error));
            }
            Err(error) => {
                let name = name_of(&log);
                return Ok(format!("an unknown number of records ({name}: {error})"));
            }
        }
    }
    Ok(format!("{records} record(s)"))
}

#[cfg(not(unix))]
use crate::selection::unix_only;
#[cfg(not(unix))]
fn list(verb: &str, _: &Flags, _: &mut impl Write) -> Result<(), CliError> {
    Err(unix_only(verb))
}
#[cfg(not(unix))]
fn create(_: &Flags, _: &str, _: &mut impl Write) -> Result<(), CliError> {
    Err(unix_only("stream create"))
}
#[cfg(not(unix))]
fn bind(_: &Flags, _: &str, _: &str, _: &mut impl Write) -> Result<(), CliError> {
    Err(unix_only("stream bind"))
}
#[cfg(not(unix))]
fn delete(verb: &str, _: &Flags, _: &mut impl Write) -> Result<(), CliError> {
    Err(unix_only(verb))
}
