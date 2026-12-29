// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands for the dead letters in the data directory of a stopped broker (#63, #299, #595): `dlq ls`, `peek`,
//! `redrive` and `purge`. `dump --dlq` is the same as `dlq peek`, and `admin dlq-redrive` the same as `dlq redrive`.

use crate::selection::{Flags, KEY_FILE};
use crate::CliError;
#[cfg(unix)]
use crate::{
    escape_json, lock_stopped_broker, map_offline_err,
    selection::{
        encryption_of, map_log_err, members_of, name_of, name_of_group, open_data_dir,
        open_to_read, prefix_of, Selection,
    },
    write_loss, Missing, StdFs, SystemClock,
};
#[cfg(unix)]
use ironbus_storage::{
    dead_letter_tools::{
        DeadLetterPlace, DeadLetterPurge, MessageTime, RedriveError, RedriveOutcome,
    },
    dlq::{DlqEntry, DLQ_SUBDIR},
    log::{AtRestCrypto, LogConfig},
    segment::StorageError,
    stream_logs::StreamLog,
};
#[cfg(unix)]
use std::collections::BTreeMap;
#[cfg(unix)]
use std::io;
use std::io::Write;
#[cfg(unix)]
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

/// The flags of all commands about some dead letters.
const SELECTION: [&str; 4] = ["--stream", "--partition", "--exchange", KEY_FILE];

/// Runs `dlq`.
///
/// # Errors
/// [`CliError::Usage`] for a wrong subcommand or flag. The others are those of the subcommand.
pub(crate) fn run_dlq(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let (sub, rest) = args.split_first().ok_or_else(|| {
        CliError::Usage("dlq needs a subcommand (ls|peek|redrive|purge)".to_string())
    })?;
    let parse = |more: &[&str]| Flags::parse(&format!("dlq {sub}"), rest, 0, more);
    match sub.as_str() {
        "ls" => ls(&parse(&[KEY_FILE])?, out),
        "peek" => peek(&parse(&[&SELECTION[..], &["--limit"]].concat())?, out),
        "redrive" => run_redrive("dlq redrive", rest, out),
        "purge" => purge(&parse(&[&SELECTION[..], &["--force"]].concat())?, out),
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
    let more = [&SELECTION[..], &["--keep-timestamps"]].concat();
    redrive(verb, &Flags::parse(verb, args, 0, &more)?, out)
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
    /// `log` is what the log of the stream is called.
    fn of(log: String, stream: &str, part: Option<u32>, target: &str) -> Names {
        let members = format!(
            "{}\"exchange\":\"{}\",",
            members_of(stream, part),
            escape_json(target)
        );
        let text = if target == DLQ_SUBDIR {
            log
        } else {
            format!("{log}, exchange {target:?}")
        };
        Names { text, members }
    }

    fn of_place(place: &DeadLetterPlace) -> Names {
        let log = place.log();
        Names::of(name_of(log), log.stream(), log.part(), place.target())
    }
}

#[cfg(unix)]
impl Selection {
    fn target(&self) -> &str {
        self.exchange.as_deref().unwrap_or(DLQ_SUBDIR)
    }

    fn names(&self) -> Names {
        Names::of(self.name(), self.stream(), self.partition, self.target())
    }

    /// The places that are meant, whether there are dead letters in them or not.
    ///
    /// # Errors
    /// [`CliError::NotFound`] if there is no such data directory, stream or partition.
    fn places(&self, data_dir: &Path) -> Result<Vec<DeadLetterPlace>, CliError> {
        let logs = self.dirs(data_dir)?.into_iter();
        let places = logs.filter_map(|log| DeadLetterPlace::new(log, self.target()));
        Ok(places.collect())
    }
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
    match error {
        RedriveError::DeadLetters(error) => map_err(data_dir, place, error),
        RedriveError::Stream(error) => map_log_err(data_dir, place.log(), error),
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
    fn of(
        data: &StdFs,
        at_rest: &AtRestCrypto,
        place: &DeadLetterPlace,
    ) -> Result<Summary, StorageError> {
        let mut summary = Summary::default();
        if let Some(letters) = place.open(data, at_rest)? {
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
    let data_dir = &*flags.data_dir;
    let data = open_to_read(data_dir)?;
    let at_rest = encryption_of(data_dir, flags.key_file.as_ref())?;
    let places = DeadLetterPlace::all(&data).map_err(|e| map_offline_err(data_dir, &e))?;
    let (mut result, mut damage) = (Ok(()), Ok(()));
    let mut listed = Vec::new();
    for place in places {
        let names = Names::of_place(&place);
        match Summary::of(&data, &at_rest, &place) {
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
            let group = name_of_group(group);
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

/// Runs `dlq peek`, or `dump --dlq`: shows the dead letters, at most as many as `--limit` says. Changes nothing, and takes no
/// lock.
///
/// # Errors
/// [`CliError::NotFound`] if there is no such data directory or stream. If some of the dead letters are damaged or
/// cannot be read, the others are still shown.
#[cfg(unix)]
pub(crate) fn peek(flags: &Flags, out: &mut impl Write) -> Result<(), CliError> {
    let (data_dir, json) = (&*flags.data_dir, flags.json);
    let places = flags.selection.places(data_dir)?;
    let data = open_to_read(data_dir)?;
    let at_rest = encryption_of(data_dir, flags.key_file.as_ref())?;
    let mut left = flags.limit.unwrap_or(u64::MAX);
    let mut result = Ok(());
    for place in &places {
        let letters = match place.open(&data, &at_rest) {
            Ok(Some(letters)) => letters,
            Ok(None) => continue,
            Err(error) => {
                result = result.and(Err(map_err(data_dir, place, &error)));
                continue;
            }
        };
        let log = place.log();
        let names = match log.part() {
            _ if !json => prefix_of(log),
            // The lines for the default stream say nothing about it, as they always did.
            _ if *log == StreamLog::Default => String::new(),
            None => format!("\"stream\":\"{}\",", escape_json(log.stream())),
            part => members_of(log.stream(), part),
        };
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
    let (data_dir, selection) = (&*flags.data_dir, &flags.selection);
    let _lock = lock_stopped_broker(data_dir, "redrive the dead letters in")?;
    let time = if flags.keeps_timestamps {
        MessageTime::Original
    } else {
        MessageTime::Now
    };
    let (clock, config) = (SystemClock::new(), LogConfig::default());
    let data = open_data_dir(data_dir)?;
    let at_rest = encryption_of(data_dir, flags.key_file.as_ref())?;
    let mut sum = RedriveOutcome::default();
    for place in selection.places(data_dir)? {
        let outcome = place.redrive(&data, &at_rest, &clock, config, time);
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
            escape_json(&data_dir.display().to_string()),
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
    let (data_dir, selection) = (&*flags.data_dir, &flags.selection);
    let names = selection.names();
    let at_rest = encryption_of(data_dir, flags.key_file.as_ref())?;
    if !flags.is_forced {
        let data = open_to_read(data_dir)?;
        let (mut records, mut not_redriven, mut are_all_intact) = (0, 0, true);
        for place in selection.places(data_dir)? {
            // Being unreadable does not keep them from being deleted.
            let letters = match place.open(&data, &at_rest) {
                Ok(Some(letters)) => letters,
                Ok(None) => continue,
                Err(_) => {
                    are_all_intact = false;
                    continue;
                }
            };
            let count = letters.count();
            are_all_intact &= count.is_ok() && Missing::from(letters.log()).check().is_ok();
            let count = count.unwrap_or_default();
            records += count.records;
            not_redriven += count.not_redriven;
        }
        let others = if are_all_intact {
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
        let purged = place.purge(&data, &at_rest);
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

#[cfg(not(unix))]
use crate::selection::unix_only;
#[cfg(not(unix))]
fn ls(_: &Flags, _: &mut impl Write) -> Result<(), CliError> {
    Err(unix_only("dlq ls"))
}
#[cfg(not(unix))]
pub(crate) fn peek(_: &Flags, _: &mut impl Write) -> Result<(), CliError> {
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
