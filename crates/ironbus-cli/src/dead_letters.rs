// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands for the dead letters in the data directory of a stopped broker (#63, #299, #595): `dlq ls`, `peek`,
//! `redrive` and `purge`. `dump --dlq` is the same as `dlq peek`, and `admin dlq-redrive` the same as `dlq redrive`.

#[cfg(unix)]
use crate::{
    escape_json, lock_stopped_broker, map_offline_err, write_loss, Missing, StdFs, SystemClock,
};
use crate::{take_number, take_value, CliError};
use ironbus_storage::dlq::DeadLetterExchange;
use ironbus_storage::naming::is_valid_stream_name;
#[cfg(unix)]
use ironbus_storage::{
    dead_letter_tools::{
        DeadLetterPlace, DeadLetterPurge, MessageTime, RedriveError, RedriveOutcome,
    },
    dlq::{DlqEntry, DLQ_SUBDIR},
    fs::Filesystem as _,
    layout::SHARED_WAL_SUBDIR,
    log::LogConfig,
    segment::StorageError,
    stream_logs::StreamLog,
};
#[cfg(unix)]
use std::collections::BTreeMap;
#[cfg(unix)]
use std::io;
use std::io::Write;
use std::path::Path;

/// The version of the object that `dlq ls --json` writes (`ironbus.cli.dlq-ls.vN`), per `docs/CLI_CONTRACT.md`. Another
/// optional field does not change it. Everything else does. It is also in `docs/compat/versions.md`, as the other two.
#[cfg(unix)]
const DLQ_LS_SCHEMA_VERSION: u32 = 2;
/// The same for `dlq redrive` and `admin dlq-redrive` (`ironbus.cli.admin-dlq-redrive.vN`).
#[cfg(unix)]
const ADMIN_DLQ_REDRIVE_SCHEMA_VERSION: u32 = 1;
/// The same for `dlq purge` (`ironbus.cli.dlq-purge.vN`).
#[cfg(unix)]
const DLQ_PURGE_SCHEMA_VERSION: u32 = 1;

/// Which dead letters a command is about.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(not(unix), allow(dead_code))]
pub(crate) struct Selection {
    /// The stream that they come from. Empty for the default stream.
    stream: String,
    /// The partition, or the level of a priority stream. `None` for all of them.
    partition: Option<u32>,
    /// The target of a dead-letter exchange. `None` for the directory that is used without one.
    exchange: Option<String>,
}

/// What follows the name of a command.
#[derive(Debug, Default)]
#[cfg_attr(not(unix), allow(dead_code))]
struct Flags {
    data_dir: String,
    json: bool,
    selection: Selection,
    limit: Option<u64>,
    keeps_timestamps: bool,
    is_forced: bool,
}

/// Runs `dlq`.
///
/// # Errors
/// [`CliError::Usage`] for a wrong subcommand or flag. The others are those of the subcommand.
pub(crate) fn run_dlq(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let (sub, rest) = args.split_first().ok_or_else(|| {
        CliError::Usage("dlq needs a subcommand (ls|peek|redrive|purge)".to_string())
    })?;
    match sub.as_str() {
        "ls" => ls(&Flags::parse("dlq ls", rest, &[])?, out),
        "peek" => {
            let flags = Flags::parse("dlq peek", rest, &["--stream", "--limit"])?;
            let Flags {
                selection,
                limit,
                json,
                ..
            } = &flags;
            peek(Path::new(&flags.data_dir), selection, *limit, *json, out)
        }
        "redrive" => run_redrive("dlq redrive", rest, out),
        "purge" => purge(
            &Flags::parse("dlq purge", rest, &["--stream", "--force"])?,
            out,
        ),
        other => Err(CliError::Usage(format!(
            "unknown dlq subcommand `{other}` (expected ls|peek|redrive|purge)"
        ))),
    }
}

/// Runs `dlq redrive` or `admin dlq-redrive`. `verb` is the one that was used.
///
/// # Errors
/// [`CliError::Usage`] for a wrong flag, [`CliError::NotFound`] if there is no such data directory or stream,
/// [`CliError::Unreachable`] if a broker is running, [`CliError::Corrupt`] if the dead letters or the stream are damaged,
/// and [`CliError::Internal`] for an IO error.
pub(crate) fn run_redrive(
    verb: &str,
    args: &[String],
    out: &mut impl Write,
) -> Result<(), CliError> {
    let flags = Flags::parse(verb, args, &["--stream", "--keep-timestamps"])?;
    redrive(verb, &flags, out)
}

impl Selection {
    /// Takes the flag at `args[*i]` with its value if it says which dead letters are meant. Returns whether it does.
    ///
    /// # Errors
    /// [`CliError::Usage`] if the value is missing or wrong.
    pub(crate) fn take(&mut self, args: &[String], i: &mut usize) -> Result<bool, CliError> {
        match args[*i].as_str() {
            "--stream" => {
                let name = take_value("--stream", args, i)?;
                if !name.is_empty() && !is_valid_stream_name(&name) {
                    return Err(CliError::Usage(format!(
                        "`--stream` needs a stream name (1 to 128 graphic-ASCII bytes, or \"\" for the default \
                         stream), got {name:?}"
                    )));
                }
                self.stream = name;
            }
            "--partition" => self.partition = Some(take_number("--partition", args, i)?),
            "--exchange" => {
                let name = take_value("--exchange", args, i)?;
                if !DeadLetterExchange::can_be_target(&name) {
                    return Err(CliError::Usage(format!(
                        "`--exchange` needs the name of a dead-letter target, got `{name}`"
                    )));
                }
                self.exchange = Some(name);
            }
            _ => return Ok(false),
        }
        Ok(true)
    }
}

impl Flags {
    /// `more` has the flags that `verb` takes besides `--data-dir` and `--json`. `--stream` stands for all those of a
    /// [`Selection`].
    fn parse(verb: &str, args: &[String], more: &[&str]) -> Result<Flags, CliError> {
        let mut flags = Flags::default();
        let mut data_dir = None;
        let mut i = 0;
        while i < args.len() {
            if more.contains(&"--stream") && flags.selection.take(args, &mut i)? {
                continue;
            }
            match args[i].as_str() {
                "--data-dir" => data_dir = Some(take_value("--data-dir", args, &mut i)?),
                "--limit" if more.contains(&"--limit") => {
                    flags.limit = Some(take_number("--limit", args, &mut i)?);
                }
                "--json" => {
                    flags.json = true;
                    i += 1;
                }
                "--keep-timestamps" if more.contains(&"--keep-timestamps") => {
                    flags.keeps_timestamps = true;
                    i += 1;
                }
                "--force" | "--yes" if more.contains(&"--force") => {
                    flags.is_forced = true;
                    i += 1;
                }
                flag if flag.starts_with("--") => {
                    return Err(CliError::Usage(format!("unknown flag `{flag}` for {verb}")));
                }
                other => {
                    return Err(CliError::Usage(format!(
                        "{verb} takes no positional arguments, got `{other}`"
                    )));
                }
            }
        }
        flags.data_dir = data_dir
            .ok_or_else(|| CliError::Usage(format!("{verb} requires `--data-dir <dir>`")))?;
        Ok(flags)
    }
}

/// What is said about the dead letters in one place, for people and for programs.
#[cfg(unix)]
struct Names {
    /// Such as `stream "orders", partition 2`.
    text: String,
    /// The same as members of a JSON object, with a comma behind each.
    members: String,
}

#[cfg(unix)]
impl Names {
    fn of(stream: &str, part: Option<u32>, is_level: bool, target: &str) -> Names {
        let members = format!(
            "\"stream\":\"{}\",\"partition\":{},\"exchange\":\"{}\",",
            escape_json(stream),
            part.map_or("null".to_string(), |part| part.to_string()),
            escape_json(target),
        );
        let stream = if stream.is_empty() {
            "default stream".to_string()
        } else {
            format!("stream {stream:?}")
        };
        let kind = if is_level { "level" } else { "partition" };
        let part = part.map_or(String::new(), |part| format!(", {kind} {part}"));
        let target = if target == DLQ_SUBDIR {
            String::new()
        } else {
            format!(", exchange {target:?}")
        };
        let text = format!("{stream}{part}{target}");
        Names { text, members }
    }

    fn of_place(place: &DeadLetterPlace) -> Names {
        let log = place.log();
        let is_level = matches!(log, StreamLog::Level(..));
        Names::of(log.stream(), log.part(), is_level, place.target())
    }
}

#[cfg(unix)]
impl Selection {
    fn target(&self) -> &str {
        self.exchange.as_deref().unwrap_or(DLQ_SUBDIR)
    }

    fn names(&self) -> Names {
        Names::of(&self.stream, self.partition, false, self.target())
    }

    /// The places that are meant, whether there are dead letters in them or not.
    ///
    /// # Errors
    /// [`CliError::NotFound`] if there is no such data directory, stream or partition.
    fn places(&self, data_dir: &Path) -> Result<Vec<DeadLetterPlace>, CliError> {
        let data = open_data_dir(data_dir)?;
        let logs = StreamLog::all(&data)?;
        let is_meant = |log: &StreamLog| {
            log.stream() == self.stream
                && (self.partition.is_none() || log.part() == self.partition)
        };
        let logs = logs.into_iter().filter(is_meant);
        let places = logs.filter_map(|log| DeadLetterPlace::new(log, self.target()));
        let places: Vec<_> = places.collect();
        // If all streams share one log, a stream without dead letters can have no directory.
        if places.is_empty() && !data.subdir_exists(SHARED_WAL_SUBDIR)? {
            let names = Names::of(&self.stream, self.partition, false, DLQ_SUBDIR);
            return Err(CliError::NotFound(format!(
                "there is no {} in {}",
                names.text,
                data_dir.display()
            )));
        }
        Ok(places)
    }
}

#[cfg(unix)]
fn open_data_dir(data_dir: &Path) -> Result<StdFs, CliError> {
    if data_dir.is_dir() {
        return Ok(StdFs::new(data_dir.to_path_buf()));
    }
    Err(CliError::NotFound(format!(
        "no data directory at {}",
        data_dir.display()
    )))
}

/// Says which dead letters an error is about.
#[cfg(unix)]
fn map_err(data_dir: &Path, place: &DeadLetterPlace, error: &StorageError) -> CliError {
    let dir = data_dir.join(place.path());
    match error {
        // It is not a directory of dead letters.
        StorageError::Io(e) if e.kind() == io::ErrorKind::InvalidInput => {
            CliError::Usage(format!("{}: {e}", dir.display()))
        }
        error => map_offline_err(&dir, error),
    }
}

/// Says which dead letters or which stream an error is about.
#[cfg(unix)]
fn map_redrive_err(data_dir: &Path, place: &DeadLetterPlace, error: &RedriveError) -> CliError {
    match (error, place.log().path()) {
        (RedriveError::DeadLetters(error), _) => map_err(data_dir, place, error),
        (RedriveError::Stream(error), stream) if stream.is_empty() => {
            map_offline_err(data_dir, error)
        }
        (RedriveError::Stream(error), stream) => map_offline_err(&data_dir.join(stream), error),
    }
}

/// What `dlq ls` says about the dead letters in one place.
#[cfg(unix)]
#[derive(Default)]
struct Summary {
    records: u64,
    not_redriven: u64,
    by_group: BTreeMap<String, u64>,
    missing: Missing,
}

#[cfg(unix)]
impl Summary {
    fn of(data: &StdFs, place: &DeadLetterPlace) -> Result<Summary, StorageError> {
        let mut summary = Summary::default();
        if let Some(letters) = place.open(data)? {
            for letter in letters.read() {
                let letter = letter?;
                summary.records += 1;
                summary.not_redriven += u64::from(!letters.is_redriven(&letter));
                *summary.by_group.entry(letter.group).or_default() += 1;
            }
            summary.missing = Missing::from(letters.log());
        }
        Ok(summary)
    }

    fn is_empty(&self) -> bool {
        self.records == 0 && self.missing.is_empty()
    }
}

/// Runs `dlq ls`: lists the dead letters of every stream. Changes nothing, and takes no lock.
///
/// If some of them are damaged or cannot be read, the others are still listed, and the exit code tells about it.
#[cfg(unix)]
fn ls(flags: &Flags, out: &mut impl Write) -> Result<(), CliError> {
    let data_dir = Path::new(&flags.data_dir);
    let data = open_data_dir(data_dir)?;
    let places = DeadLetterPlace::all(&data).map_err(|e| map_offline_err(data_dir, &e))?;
    let (mut result, mut damage) = (Ok(()), Ok(()));
    let mut listed = Vec::new();
    for place in places {
        let names = Names::of_place(&place);
        match Summary::of(&data, &place) {
            Ok(summary) if summary.is_empty() => {}
            Ok(summary) => {
                damage = damage.and_then(|()| summary.missing.check());
                listed.push((names, Ok(summary)));
            }
            Err(error) => {
                let error = map_err(data_dir, &place, &error);
                listed.push((names, Err(error.to_string())));
                result = result.and(Err(error));
            }
        }
    }
    let result = result.and(damage);
    let summaries = || {
        listed
            .iter()
            .filter_map(|(_, summary)| summary.as_ref().ok())
    };
    let records: u64 = summaries().map(|summary| summary.records).sum();
    if flags.json {
        let damaged = summaries().map(|summary| summary.missing.damaged_records());
        let logs: Vec<_> = listed.iter().map(summary_json).collect();
        let exit_code = result.as_ref().map_or_else(CliError::exit_code, |()| 0);
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.dlq-ls.v{DLQ_LS_SCHEMA_VERSION}\",\"records\":{records},\"damaged_records\":{},\"logs\":[{}],\"ok\":{},\"exit_code\":{exit_code}}}",
            damaged.sum::<u64>(),
            logs.join(","),
            result.is_ok(),
        )?;
        return result;
    }
    writeln!(out, "dlq: {records} dead-letter record(s)")?;
    for (names, summary) in &listed {
        let summary = match summary {
            Ok(summary) => summary,
            Err(error) => {
                writeln!(out, "  {}: {error}", names.text)?;
                continue;
            }
        };
        writeln!(
            out,
            "  {}: {} record(s), {} not redriven",
            names.text, summary.records, summary.not_redriven
        )?;
        for (group, records) in &summary.by_group {
            let group = match group.as_str() {
                "" => "(default)".to_string(),
                group => format!("{group:?}"),
            };
            writeln!(out, "    group {group}: {records} record(s)")?;
        }
        let damaged = summary.missing.damaged_records();
        if damaged > 0 {
            writeln!(
                out,
                "    note: {damaged} dead-letter record(s) are damaged and not counted"
            )?;
        }
    }
    result
}

/// The JSON object for the dead letters in one place, or for why they cannot be read.
#[cfg(unix)]
fn summary_json((names, summary): &(Names, Result<Summary, String>)) -> String {
    let members = &names.members;
    match summary {
        Ok(summary) => {
            let groups = summary.by_group.iter().map(|(group, records)| {
                format!(
                    "{{\"group\":\"{}\",\"records\":{records}}}",
                    escape_json(group)
                )
            });
            format!(
                "{{{members}\"records\":{},\"not_redriven\":{},\"by_group\":[{}],\"damaged_records\":{}}}",
                summary.records,
                summary.not_redriven,
                groups.collect::<Vec<_>>().join(","),
                summary.missing.damaged_records(),
            )
        }
        Err(error) => format!("{{{members}\"unreadable\":\"{}\"}}", escape_json(error)),
    }
}

/// Runs `dlq peek`, or `dump --dlq`: shows at most `limit` of the dead letters. Changes nothing, and takes no lock.
///
/// # Errors
/// [`CliError::NotFound`] if there is no such data directory or stream. If some of the dead letters are damaged or
/// cannot be read, the others are still shown.
#[cfg(unix)]
pub(crate) fn peek(
    data_dir: &Path,
    selection: &Selection,
    limit: Option<u64>,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let places = selection.places(data_dir)?;
    let data = open_data_dir(data_dir)?;
    let mut left = limit.unwrap_or(u64::MAX);
    let mut result = Ok(());
    for place in &places {
        let letters = match place.open(&data) {
            Ok(Some(letters)) => letters,
            Ok(None) => continue,
            Err(error) => {
                result = result.and(Err(map_err(data_dir, place, &error)));
                continue;
            }
        };
        // The lines for the default stream say nothing about it, as they always did.
        let (log, mut names) = (place.log(), String::new());
        if *log != StreamLog::Default {
            names = match log.part() {
                Some(part) if json => format!(
                    "\"stream\":\"{}\",\"partition\":{part},",
                    escape_json(log.stream())
                ),
                None if json => format!("\"stream\":\"{}\",", escape_json(log.stream())),
                Some(part) => format!("stream={:?} partition={part} ", log.stream()),
                None => format!("stream={:?} ", log.stream()),
            };
        }
        for letter in letters.read() {
            if left == 0 {
                break;
            }
            left -= 1;
            match letter {
                Ok(letter) => {
                    let is_redriven = letters.is_redriven(&letter);
                    write_letter(&names, &letter, is_redriven, json, out)?;
                }
                Err(error) => result = result.and(Err(map_err(data_dir, place, &error))),
            }
        }
        let missing = Missing::from(letters.log());
        write_loss(&missing, &names, json, out)?;
        result = result.and_then(|()| missing.check());
    }
    result
}

/// Writes one dead letter as a line for people or as a JSON object. `names` says which stream it is from. Only the
/// sizes of its parts are shown, so a binary message cannot break the output.
#[cfg(unix)]
fn write_letter(
    names: &str,
    letter: &DlqEntry,
    is_redriven: bool,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let DlqEntry {
        dlq_offset,
        source_offset,
        group,
        attempt,
        timestamp_ms,
        ..
    } = letter;
    let (bytes, key_bytes) = (letter.payload.len(), letter.key.len());
    let reason = letter.reason.label();
    let subject = String::from_utf8_lossy(&letter.subject);
    if json {
        let subject = match &*subject {
            "" => String::new(),
            subject => format!(",\"subject\":\"{}\"", escape_json(subject)),
        };
        writeln!(
            out,
            "{{{names}\"dlq_offset\":{},\"source_offset\":{source_offset},\"group\":\"{}\",\"attempt\":{attempt},\"ts_ms\":{timestamp_ms},\"bytes\":{bytes},\"key_bytes\":{key_bytes},\"reason\":\"{reason}\"{subject},\"redriven\":{is_redriven}}}",
            dlq_offset.get(),
            escape_json(group),
        )?;
    } else {
        let subject = match &*subject {
            "" => String::new(),
            subject => format!(" subject={subject:?}"),
        };
        writeln!(
            out,
            "{names}dlq_offset={} source_offset={source_offset} group={group:?} attempt={attempt} ts_ms={timestamp_ms} bytes={bytes} key_bytes={key_bytes} reason={reason}{subject} redriven={is_redriven}",
            dlq_offset.get(),
        )?;
    }
    Ok(())
}

/// Puts dead letters back into the streams that they come from, while no broker is running
/// ([`DeadLetterPlace::redrive`]).
#[cfg(unix)]
fn redrive(verb: &str, flags: &Flags, out: &mut impl Write) -> Result<(), CliError> {
    let (data_dir, selection) = (Path::new(&flags.data_dir), &flags.selection);
    let _lock = lock_stopped_broker(data_dir, "redrive the dead letters in")?;
    let time = if flags.keeps_timestamps {
        MessageTime::Original
    } else {
        MessageTime::Now
    };
    let (clock, config) = (SystemClock::new(), LogConfig::default());
    let data = open_data_dir(data_dir)?;
    let mut sum = RedriveOutcome::default();
    for place in selection.places(data_dir)? {
        let outcome = place.redrive(&data, &clock, config, time);
        let outcome = outcome.map_err(|error| map_redrive_err(data_dir, &place, &error))?;
        sum.redriven += outcome.redriven;
        sum.messages += outcome.messages;
        sum.dlq_records += outcome.dlq_records;
        sum.already_redriven += outcome.already_redriven;
        sum.damaged_records += outcome.damaged_records;
    }
    let names = selection.names();
    let RedriveOutcome {
        redriven,
        messages,
        dlq_records,
        already_redriven,
        damaged_records,
    } = sum;
    if flags.json {
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.admin-dlq-redrive.v{ADMIN_DLQ_REDRIVE_SCHEMA_VERSION}\",\"data_dir\":\"{}\",{}\"redriven\":{redriven},\"messages\":{messages},\"dlq_records\":{dlq_records},\"already_redriven\":{already_redriven},\"damaged_records\":{damaged_records},\"ok\":true,\"exit_code\":0}}",
            escape_json(&flags.data_dir),
            names.members,
        )?;
        return Ok(());
    }
    writeln!(
        out,
        "{verb}: {}: re-injected {redriven} of {dlq_records} dead-letter record(s) as {messages} message(s) ({already_redriven} already redriven)",
        names.text,
    )?;
    if damaged_records > 0 {
        writeln!(
            out,
            "  note: {damaged_records} more dead-letter record(s) are damaged and cannot be redriven"
        )?;
    }
    if dlq_records == 0 && damaged_records == 0 {
        let places = DeadLetterPlace::all(&data).map_err(|e| map_offline_err(data_dir, &e))?;
        if !places.is_empty() {
            writeln!(
                out,
                "  note: there are dead letters elsewhere, `ironbus dlq ls` lists them"
            )?;
        }
    }
    Ok(())
}

/// Runs `dlq purge`: deletes dead letters while no broker is running ([`DeadLetterPlace::purge`]). Without `--force`, it
/// only says how many there are.
#[cfg(unix)]
fn purge(flags: &Flags, out: &mut impl Write) -> Result<(), CliError> {
    let (data_dir, selection) = (Path::new(&flags.data_dir), &flags.selection);
    let names = selection.names();
    if !flags.is_forced {
        let data = open_data_dir(data_dir)?;
        let (mut records, mut not_redriven, mut are_all_read) = (0, 0, true);
        for place in selection.places(data_dir)? {
            // Being unreadable does not keep them from being deleted.
            let summary = Summary::of(&data, &place).ok();
            are_all_read &= summary.as_ref().is_some_and(|s| s.missing.check().is_ok());
            let summary = summary.unwrap_or_default();
            records += summary.records;
            not_redriven += summary.not_redriven;
        }
        let others = if are_all_read {
            ""
        } else {
            " and others that cannot be read"
        };
        return Err(CliError::Usage(format!(
            "dlq purge would DELETE {records} dead-letter record(s){others} of the {}, and {not_redriven} of \
             them were not redriven: pass --force (or --yes) to confirm (nothing was deleted)",
            names.text,
        )));
    }
    let _lock = lock_stopped_broker(data_dir, "delete the dead letters in")?;
    let data = open_data_dir(data_dir)?;
    let mut sum = DeadLetterPurge::default();
    for place in selection.places(data_dir)? {
        let purged = place.purge(&data);
        let purged = purged.map_err(|error| map_err(data_dir, &place, &error))?;
        sum.dlq_records += purged.dlq_records;
        sum.not_redriven += purged.not_redriven;
        sum.segments_removed += purged.segments_removed;
    }
    let DeadLetterPurge {
        dlq_records,
        not_redriven,
        segments_removed,
    } = sum;
    if flags.json {
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.dlq-purge.v{DLQ_PURGE_SCHEMA_VERSION}\",{}\"records_dropped\":{dlq_records},\"not_redriven\":{not_redriven},\"segments_removed\":{segments_removed},\"ok\":true,\"exit_code\":0}}",
            names.members,
        )?;
    } else {
        writeln!(
            out,
            "dlq purge: {}: dropped {dlq_records} dead-letter record(s), {not_redriven} of them not redriven ({segments_removed} segment file(s) removed)",
            names.text,
        )?;
    }
    Ok(())
}

/// All of this needs Unix in v1, because the storage on the disk does.
#[cfg(not(unix))]
fn unix_only(verb: &str) -> CliError {
    CliError::Internal(format!(
        "ironbus {verb} requires a Unix host in v1: on-disk storage is Unix-only"
    ))
}
#[cfg(not(unix))]
fn ls(_: &Flags, _: &mut impl Write) -> Result<(), CliError> {
    Err(unix_only("dlq ls"))
}
#[cfg(not(unix))]
pub(crate) fn peek(
    _: &Path,
    _: &Selection,
    _: Option<u64>,
    _: bool,
    _: &mut impl Write,
) -> Result<(), CliError> {
    Err(unix_only("dlq peek"))
}
#[cfg(not(unix))]
fn redrive(verb: &str, _: &Flags, _: &mut impl Write) -> Result<(), CliError> {
    Err(unix_only(verb))
}
#[cfg(not(unix))]
fn purge(_: &Flags, _: &mut impl Write) -> Result<(), CliError> {
    Err(unix_only("dlq purge"))
}
