// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands for the streams in the data directory of a stopped broker (#586): `stream ls`, `info`, `create`, `bind`,
//! `unbind`, `purge` and `rm`. `stream create` can also ask a running broker.

use crate::selection::{Flags, KEY_FILE};
use crate::{classify, connect, context, escape_json, CliError, DEFAULT_ADDR};
#[cfg(unix)]
use crate::{
    lock_stopped_broker, map_offline_err,
    open_files::raise_limit,
    selection::{
        encryption_of, find_logs, key_file, map_log_err, members_of, name_of, name_of_group,
        open_data_dir, open_to_read, Selection,
    },
    SystemClock,
};
use ironbus_client::{Client, ClientError, ServerErrorCode};
use ironbus_core::subject::SubjectPattern;
use ironbus_storage::admin::StreamLayout;
use ironbus_storage::naming::{is_valid_stream_name, MAX_STREAM_NAME_LEN};
#[cfg(unix)]
use ironbus_storage::{
    admin::{create_stream, purge_log, remove_stream},
    bindings::{BindError, Binding, Bindings, BINDINGS_FILE},
    fs::{Filesystem as _, StdFs},
    layout::{check_layout_marker, SHARED_WAL_SUBDIR},
    log::{AtRestCrypto, LogConfig},
    segment::StorageError,
    stream_logs::{LogRange, StreamLog},
    streamset::StreamId,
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
const STREAM_CREATE_SCHEMA_VERSION: u32 = 1;
/// The same for `stream bind` (`ironbus.cli.stream-bind.vN`).
#[cfg(unix)]
const STREAM_BIND_SCHEMA_VERSION: u32 = 1;
/// The same for `stream unbind` (`ironbus.cli.stream-unbind.vN`).
#[cfg(unix)]
const STREAM_UNBIND_SCHEMA_VERSION: u32 = 1;
/// The same for `stream purge` and `stream rm` (`ironbus.cli.stream-purge.vN` and `ironbus.cli.stream-rm.vN`).
#[cfg(unix)]
const STREAM_PURGE_SCHEMA_VERSION: u32 = 1;

/// Runs `stream`.
///
/// # Errors
/// [`CliError::Usage`] for a wrong subcommand, flag or name. The others are those of the subcommand.
pub(crate) fn run_stream(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let (sub, rest) = args.split_first().ok_or_else(|| {
        CliError::Usage(
            "stream needs a subcommand (ls|info|create|bind|unbind|purge|rm)".to_string(),
        )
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
        "ls" => list(&verb, &parse(0, &[KEY_FILE])?, out),
        "info" => list(&verb, &parse_name(&["--partition", KEY_FILE])?, out),
        "create" => {
            let more = [
                KEY_FILE,
                "--partitions",
                "--priority-levels",
                "--addr",
                "--token-file",
                "--user",
                "--password-file",
            ];
            let flags = parse(1, &more)?;
            let stream = &flags.names[0];
            if !is_valid_stream_name(stream) {
                return Err(CliError::Usage(format!(
                    "stream create needs a valid NAMED stream name (1 to {MAX_STREAM_NAME_LEN} graphic-ASCII bytes), got {stream:?} \
                     (the default stream \"\" always exists and cannot be created)"
                )));
            }
            if flags.asks_broker() {
                create_at_broker(flags, out)
            } else {
                create(&flags, stream, out)
            }
        }
        "bind" | "unbind" => {
            let more: &[&str] = match sub.as_str() {
                "bind" => &[KEY_FILE],
                _ => &[],
            };
            let flags = parse(2, more)?;
            let (subject, stream) = (&flags.names[0], &flags.names[1]);
            // The broker refuses such a pattern, too.
            SubjectPattern::parse(subject).map_err(|error| {
                CliError::Usage(format!("invalid subject pattern {subject:?}: {error}"))
            })?;
            if !stream.is_empty() && !is_valid_stream_name(stream) {
                return Err(CliError::Usage(format!(
                    "{verb} needs a valid target stream name (1 to {MAX_STREAM_NAME_LEN} graphic-ASCII bytes) or \"\" \
                     for the default stream, got {stream:?}"
                )));
            }
            match sub.as_str() {
                "bind" => bind(&flags, subject, stream, out),
                _ => unbind(&flags, subject, stream, out),
            }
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
                        "{verb} needs a valid NAMED stream name (1 to {MAX_STREAM_NAME_LEN} graphic-ASCII bytes), got {stream:?}"
                    )));
                }
                _ => {}
            }
            delete(&verb, &flags, out)
        }
        other => Err(CliError::Usage(format!(
            "unknown stream subcommand `{other}` (expected ls|info|create|bind|unbind|purge|rm)"
        ))),
    }
}

/// Fails if there is a stream already, but not as the flags of `stream create` say. `existing` is what there is.
fn check_existing(flags: &Flags, existing: Option<StreamLayout>) -> Result<(), CliError> {
    match (existing, flags.layout) {
        (Some(existing), Some(wanted)) if existing != wanted => Err(CliError::Usage(format!(
            "stream {:?} already exists, {existing}, and that never changes",
            flags.names[0]
        ))),
        _ => Ok(()),
    }
}

/// Says what `stream create` has done, if there was `existing` before. `place` is what comes after that.
fn say_created(
    flags: &Flags,
    existing: Option<StreamLayout>,
    place: &str,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let (stream, is_new) = (&flags.names[0], existing.is_none());
    let layout = existing.or(flags.layout).unwrap_or(StreamLayout::Single);
    if flags.json {
        let parts = match layout {
            StreamLayout::Single => String::new(),
            StreamLayout::Partitions(count) => format!("\"partitions\":{count},"),
            StreamLayout::Levels(count) => format!("\"priority_levels\":{count},"),
        };
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.stream-create.v{STREAM_CREATE_SCHEMA_VERSION}\",\"stream\":\"{}\",{parts}\"created\":{is_new},\"ok\":true,\"exit_code\":0}}",
            escape_json(stream),
        )?;
        return Ok(());
    }
    let parts = match layout {
        StreamLayout::Single => String::new(),
        layout => format!(" {layout}"),
    };
    if is_new {
        writeln!(
            out,
            "stream create: created stream {stream:?}{parts}{place}"
        )?;
    } else {
        writeln!(
            out,
            "stream create: stream {stream:?}{parts} already exists (no change){place}"
        )?;
    }
    Ok(())
}

/// What a running broker says about a stream: how its messages are stored, or `None` if there is no such stream.
fn layout_at_broker(
    client: &mut Client,
    addr: &str,
    stream: &str,
) -> Result<Option<StreamLayout>, CliError> {
    let info = client.stream_info(stream);
    let info = info.map_err(|error| classify(addr, "asking for the stream at the", &error))?;
    Ok(match (info.partitions, info.has_priorities) {
        _ if !info.exists => None,
        // 0.1.0 does not say how many there are, because it has no streams with partitions.
        (0 | 1, false) => Some(StreamLayout::Single),
        (count, false) => Some(StreamLayout::Partitions(count)),
        (count, true) => Some(StreamLayout::Levels(count)),
    })
}

/// Runs `stream create` for a running broker.
fn create_at_broker(mut flags: Flags, out: &mut impl Write) -> Result<(), CliError> {
    if flags.key_file.is_some() {
        return Err(CliError::Usage(format!(
            "stream create only takes `{KEY_FILE}` with `--data-dir`, because a running broker has the key itself"
        )));
    }
    let login = std::mem::take(&mut flags.login).or_from(|name| std::env::var(name).ok());
    let addr = context::resolve_addr(flags.addr.as_deref(), DEFAULT_ADDR)?;
    let mut client = connect(&addr, &login).map_err(|error| match error {
        CliError::Unreachable(text) => CliError::Unreachable(format!(
            "{text} (for a broker that is not running, pass `--data-dir <dir>`)"
        )),
        error => error,
    })?;
    let stream = &flags.names[0];
    let existing = layout_at_broker(&mut client, &addr, stream)?;
    check_existing(&flags, existing)?;
    let layout = existing.or(flags.layout).unwrap_or(StreamLayout::Single);
    // Also if it exists. Otherwise, somebody who may not create streams would not notice that.
    let created = match layout {
        StreamLayout::Single => client.declare_stream(stream),
        StreamLayout::Partitions(count) => client.declare_partitioned_stream(stream, count),
        StreamLayout::Levels(count) => client.declare_priority_stream(stream, count),
    };
    created.map_err(|error| match &error {
        // Somebody else has created it in the meantime, with other partitions.
        ClientError::Server(refused)
            if refused.code() == Some(ServerErrorCode::InvalidStreamName) =>
        {
            CliError::Usage(format!("the broker at {addr} refuses it: {error}"))
        }
        error => classify(&addr, "creating the stream at the", error),
    })?;
    // 0.1.0 creates a stream without partitions and says that all is well, whatever it is asked for.
    match layout_at_broker(&mut client, &addr, stream)? {
        Some(found) if found != layout => {
            return Err(CliError::Internal(format!(
                "the broker at {addr} has created the stream {stream:?}, but {found}, so it is probably too old for that"
            )));
        }
        _ => {}
    }
    say_created(&flags, existing, &format!(" (broker at {addr})"), out)
}

/// Runs `stream ls`, or `stream info` for one stream: tells which messages each log has, and which subjects are bound to
/// the streams. Changes nothing, and takes no lock. If a log cannot be read, the others are still listed, and the exit code
/// tells about it.
#[cfg(unix)]
fn list(verb: &str, flags: &Flags, out: &mut impl Write) -> Result<(), CliError> {
    let (data_dir, selection) = (&*flags.data_dir, &flags.selection);
    let at_rest = encryption_of(data_dir, flags.key_file.as_ref())?;
    let logs = if selection.stream.is_some() {
        selection.logs(data_dir, &at_rest)?
    } else {
        find_logs(data_dir, &at_rest, None, None)?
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
    let bindings = open_to_read(data_dir).and_then(|data| {
        let (bindings, are_lost) = open_bindings(&data, data_dir)?;
        if are_lost {
            return Err(lost_bindings());
        }
        let mut bindings = bindings.entries().to_vec();
        let stream = selection.stream.as_deref();
        bindings.retain(|(_, id)| stream.map_or(true, |stream| id.name() == stream));
        Ok(bindings)
    });
    let bindings = bindings.map_err(|error| {
        if result.is_ok() {
            result = Err(error);
        }
    });
    if flags.json {
        let version = match verb {
            "stream info" => STREAM_INFO_SCHEMA_VERSION,
            _ => STREAM_LS_SCHEMA_VERSION,
        };
        let logs = logs.iter().map(|(log, range)| log_json(log, range));
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.{}.v{version}\",\"logs\":[{}],\"bindings\":{},\"ok\":{},\"exit_code\":{}}}",
            verb.replace(' ', "-"),
            logs.collect::<Vec<_>>().join(","),
            bindings.map_or_else(|()| "null".to_string(), |bindings| bindings_json(&bindings)),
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
    for (subject, stream) in bindings.unwrap_or_default() {
        let stream = name_of_group(stream.name());
        writeln!(out, "subject {subject:?} stream={stream}")?;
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

/// The JSON list of the subjects that are bound to streams.
#[cfg(unix)]
fn bindings_json(bindings: &[Binding]) -> String {
    let bindings = bindings.iter().map(|(subject, stream)| {
        format!(
            "{{\"subject\":\"{}\",\"stream\":\"{}\"}}",
            escape_json(subject),
            escape_json(stream.name()),
        )
    });
    format!("[{}]", bindings.collect::<Vec<_>>().join(","))
}

/// The subjects that are bound to streams. Also says whether they are all lost, because their file is damaged.
#[cfg(unix)]
pub(crate) fn open_bindings(
    data: &StdFs,
    data_dir: &Path,
) -> Result<(Bindings<StdFs>, bool), CliError> {
    let bindings = check_layout_marker(data).and_then(|_| Bindings::open(data));
    bindings.map_err(|error| match &error {
        // Perhaps a newer version has written them. The broker does not start with them either.
        StorageError::Io(e) if e.kind() == std::io::ErrorKind::InvalidData => {
            CliError::Corrupt(format!("{}: {e}", data_dir.display()))
        }
        error => map_offline_err(data_dir, error),
    })
}

#[cfg(unix)]
fn lost_bindings() -> CliError {
    CliError::HandledCorruption(format!(
        "it is lost which subjects were bound to which streams, because {BINDINGS_FILE} is damaged"
    ))
}

/// Creates a stream while no broker is running ([`create_stream`]). Returns the layout of the one that there is already, or `None`.
///
/// A key is refused if nothing is encrypted yet. Otherwise there would be a stream now that is not encrypted either, and a
/// broker with this key would not start.
#[cfg(unix)]
fn create_if_absent(
    data: &StdFs,
    flags: &Flags,
    stream: &str,
) -> Result<Option<StreamLayout>, CliError> {
    let data_dir = &*flags.data_dir;
    let at_rest = encryption_of(data_dir, flags.key_file.as_ref())?;
    if key_file(flags.key_file.as_ref()).is_some() && !at_rest.is_encrypted() {
        return Err(CliError::Usage(format!(
            "there is a key (`{KEY_FILE}` or `IRONBUS_ENCRYPTION_KEY_FILE`), but nothing in {} is encrypted. Start the broker \
             once with the key, or leave it out here",
            data_dir.display()
        )));
    }
    let (clock, config) = (SystemClock::new(), LogConfig::default());
    let layout = flags.layout.unwrap_or(StreamLayout::Single);
    // Each partition has files of its own, which are open at the same time.
    raise_limit();
    let existing = create_stream(data, clock, config, &at_rest, stream, layout);
    existing.map_err(|error| match &error {
        // The streams share one log.
        StorageError::Io(e) if e.kind() == std::io::ErrorKind::Unsupported => {
            CliError::Usage(e.to_string())
        }
        error => map_offline_err(data_dir, error),
    })
}

/// Runs `stream create` for a broker that is not running.
#[cfg(unix)]
fn create(flags: &Flags, stream: &str, out: &mut impl Write) -> Result<(), CliError> {
    let data_dir = &*flags.data_dir;
    let _lock = lock_stopped_broker(data_dir, "create a stream in")?;
    let existing = create_if_absent(&open_data_dir(data_dir)?, flags, stream)?;
    check_existing(flags, existing)?;
    say_created(flags, existing, "", out)
}

/// Runs `stream bind`: binds a subject to a stream, which it creates if there is none, as the broker does for a client.
#[cfg(unix)]
fn bind(flags: &Flags, subject: &str, stream: &str, out: &mut impl Write) -> Result<(), CliError> {
    let data_dir = &*flags.data_dir;
    let _lock = lock_stopped_broker(data_dir, "bind a subject in")?;
    let data = open_data_dir(data_dir)?;
    let (mut bindings, are_lost) = open_bindings(&data, data_dir)?;
    let id = id_of(stream)?;
    let refused = |error| map_bind_err(data_dir, &error);
    // Nobody should get a new stream for a binding that is refused.
    bindings.check(subject, &id).map_err(refused)?;
    // The default stream always exists.
    let created = !stream.is_empty() && create_if_absent(&data, flags, stream)?.is_none();
    let is_new = bindings.bind(&data, subject, id).map_err(refused)?;
    // It can be read by now, so nobody else would say it.
    let result = if are_lost {
        Err(lost_bindings())
    } else {
        Ok(())
    };
    if flags.json {
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.stream-bind.v{STREAM_BIND_SCHEMA_VERSION}\",\"subject\":\"{}\",\"stream\":\"{}\",\"target_declared\":{created},\"newly_bound\":{is_new},\"route_persisted\":true,\"ok\":{},\"exit_code\":{}}}",
            escape_json(subject),
            escape_json(stream),
            result.is_ok(),
            result.as_ref().map_or_else(CliError::exit_code, |()| 0),
        )?;
        return result;
    }
    let target = name_of_group(stream);
    if created {
        writeln!(out, "stream bind: created stream {target}")?;
    }
    let what = if is_new { "bound" } else { "was already bound" };
    writeln!(
        out,
        "stream bind: subject {subject:?} {what} to stream {target}"
    )?;
    result
}

/// Runs `stream unbind`: takes back a binding. The stream stays, with its messages.
#[cfg(unix)]
fn unbind(
    flags: &Flags,
    subject: &str,
    stream: &str,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let data_dir = &*flags.data_dir;
    let _lock = lock_stopped_broker(data_dir, "unbind a subject in")?;
    let data = open_data_dir(data_dir)?;
    let (mut bindings, are_lost) = open_bindings(&data, data_dir)?;
    if are_lost {
        return Err(lost_bindings());
    }
    let unbound = bindings.unbind(&data, subject, &id_of(stream)?);
    let target = name_of_group(stream);
    if !unbound.map_err(|error| map_bind_err(data_dir, &error))? {
        return Err(CliError::NotFound(format!(
            "subject {subject:?} is not bound to stream {target}"
        )));
    }
    if flags.json {
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.stream-unbind.v{STREAM_UNBIND_SCHEMA_VERSION}\",\"subject\":\"{}\",\"stream\":\"{}\",\"ok\":true,\"exit_code\":0}}",
            escape_json(subject),
            escape_json(stream),
        )?;
        return Ok(());
    }
    writeln!(
        out,
        "stream unbind: subject {subject:?} is no longer bound to stream {target}"
    )?;
    Ok(())
}

#[cfg(unix)]
fn id_of(stream: &str) -> Result<StreamId, CliError> {
    if stream.is_empty() {
        return Ok(StreamId::default_stream());
    }
    StreamId::named(stream).map_err(|error| CliError::Usage(error.to_string()))
}

#[cfg(unix)]
fn map_bind_err(data_dir: &Path, error: &BindError) -> CliError {
    match error {
        BindError::Storage(error) => map_offline_err(data_dir, error),
        error => CliError::Usage(format!("the subject cannot be bound: {error}")),
    }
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
    // Each stream has its own logs here, so this takes no key.
    for (log, range) in selection.logs(data_dir, &AtRestCrypto::default())? {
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
fn unbind(_: &Flags, _: &str, _: &str, _: &mut impl Write) -> Result<(), CliError> {
    Err(unix_only("stream unbind"))
}
#[cfg(not(unix))]
fn delete(verb: &str, _: &Flags, _: &mut impl Write) -> Result<(), CliError> {
    Err(unix_only(verb))
}
