// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands for the work groups in the data directory of a stopped broker (#299, #586): `group ls`, `info`, `reset`,
//! `purge` and `rm`. `admin consumer-reset` is the same as `group reset`.
//!
//! A group has a position in each log that it reads. In a stream with partitions or priority levels, these are several.

use crate::selection::{Flags, KEY_FILE};
use crate::CliError;
#[cfg(unix)]
use crate::{
    escape_json, lock_stopped_broker, lost_position,
    selection::{
        encryption_of, find_logs, map_log_err, members_of, name_of, name_of_group, open_data_dir,
        open_to_read, prefix_of,
    },
    unreadable_json,
};
use ironbus_storage::admin::ResetTarget;
#[cfg(unix)]
use ironbus_storage::{
    admin::{
        cursors_of, drop_group, reset_consumer, unreadable_cursors, AdminError, CursorStatus,
        UnreadableCursor,
    },
    stream_logs::StreamLog,
};
use std::io::Write;
#[cfg(unix)]
use std::path::Path;

/// The version of the object that `group ls --json` writes (`ironbus.cli.group-ls.vN`), per `docs/CLI_CONTRACT.md`.
/// Another optional field does not change it. Everything else does. It is also in `docs/compat/versions.md`, as the others.
#[cfg(unix)]
const GROUP_LS_SCHEMA_VERSION: u32 = 2;
/// The same for `group info` (`ironbus.cli.group-info.vN`).
#[cfg(unix)]
const GROUP_INFO_SCHEMA_VERSION: u32 = 2;
/// The same for `group reset` and `admin consumer-reset` (`ironbus.cli.admin-consumer-reset.vN`).
#[cfg(unix)]
const ADMIN_CONSUMER_RESET_SCHEMA_VERSION: u32 = 2;
/// The same for `group purge` and `group rm` (`ironbus.cli.group-purge.vN` and `ironbus.cli.group-rm.vN`).
#[cfg(unix)]
const GROUP_DROP_SCHEMA_VERSION: u32 = 1;

/// Runs `group`.
///
/// # Errors
/// [`CliError::Usage`] for a wrong subcommand or flag. The others are those of the subcommand.
pub(crate) fn run_group(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let (sub, rest) = args.split_first().ok_or_else(|| {
        CliError::Usage("group needs a subcommand (ls|info|reset|purge|rm)".to_string())
    })?;
    let verb = format!("group {sub}");
    let parse = |names, more: &[&str]| {
        let more = [&["--stream", "--partition"], more].concat();
        Flags::parse(&verb, rest, names, &more)
    };
    match sub.as_str() {
        "ls" => {
            let flags = parse(0, &[KEY_FILE])?;
            if flags.selection.partition.is_some() && flags.selection.stream.is_none() {
                return Err(CliError::Usage(
                    "group ls needs `--stream <name>` with `--partition <n>`".to_string(),
                ));
            }
            list(&flags, None, out)
        }
        "info" => {
            let flags = parse(1, &[KEY_FILE])?;
            list(&flags, Some(&flags.names[0]), out)
        }
        "reset" => {
            let flags = parse(1, &["--to", KEY_FILE])?;
            let target = target_of(&verb, &flags)?;
            reset(&verb, &flags, &flags.names[0], target, out)
        }
        "purge" | "rm" => remove(&verb, &parse(1, &["--force"])?, out),
        other => Err(CliError::Usage(format!(
            "unknown group subcommand `{other}` (expected ls|info|reset|purge|rm)"
        ))),
    }
}

/// Runs `admin consumer-reset`.
///
/// # Errors
/// [`CliError::Usage`] for a wrong flag. The others are those of `group reset`.
pub(crate) fn run_consumer_reset(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let verb = "admin consumer-reset";
    let flags = Flags::parse(
        verb,
        args,
        0,
        &["--group", "--to", "--stream", "--partition", KEY_FILE],
    )?;
    // An operator must name the group, so that this never moves the wrong one because the name was forgotten.
    let group = flags.group.as_deref().ok_or_else(|| {
        CliError::Usage(format!(
            "{verb} requires `--group <name>` (use --group \"\" for the default group)"
        ))
    })?;
    reset(verb, &flags, group, target_of(verb, &flags)?, out)
}

/// Where a group is to be moved.
fn target_of(verb: &str, flags: &Flags) -> Result<ResetTarget, CliError> {
    let missing = || CliError::Usage(format!("{verb} requires `--to <offset|earliest|latest>`"));
    flags.to.ok_or_else(missing)
}

/// Runs `group ls`, or `group info` for one group: tells where the groups are, and how far behind. Changes nothing, and
/// takes no lock. `ls` is about all streams if none is given.
///
/// If a log or a position is damaged, the others are still listed, and the exit code tells about it (#1206).
#[cfg(unix)]
fn list(flags: &Flags, group: Option<&str>, out: &mut impl Write) -> Result<(), CliError> {
    let (data_dir, selection) = (&*flags.data_dir, &flags.selection);
    let at_rest = encryption_of(data_dir, flags.key_file.as_ref())?;
    let logs = if group.is_none() && selection.stream.is_none() {
        find_logs(data_dir, &at_rest, None, None)?
    } else {
        selection.logs(data_dir, &at_rest)?
    };
    let data = open_to_read(data_dir)?;
    let is_meant = |name: &str| group.map_or(true, |group| name == group);
    let mut found = Found::default();
    let mut result = Ok(());
    for (log, range) in logs {
        // In a shared log, a stream without groups can be without a directory after a restore.
        let Some(dir) = log.dir(&data)? else {
            continue;
        };
        match range {
            Ok(range) => {
                let cursors = cursors_of(&dir, &range);
                let cursors = cursors.map_err(|error| map_log_err(data_dir, &log, &error))?;
                let cursors = cursors.into_iter().filter(|cursor| is_meant(&cursor.group));
                found
                    .positions
                    .extend(cursors.map(|cursor| (log.clone(), cursor)));
            }
            Err(error) => {
                let error = map_log_err(data_dir, &log, &error);
                found.unreadable_logs.push((log.clone(), error.to_string()));
                result = result.and(Err(error));
            }
        }
        let cursors = unreadable_cursors(&dir);
        let cursors = cursors.map_err(|error| map_log_err(data_dir, &log, &error))?;
        let cursors = cursors.into_iter().filter(|cursor| is_meant(&cursor.group));
        found
            .unreadable
            .extend(cursors.map(|cursor| (log.clone(), cursor)));
    }
    let damaged = found.damaged().count();
    if let Some(group) = group {
        if found.positions.is_empty() && damaged == 0 && result.is_ok() {
            return Err(CliError::NotFound(format!(
                "no work-group {} in the {} (no durable cursor checkpoint)",
                name_of_group(group),
                selection.name(),
            )));
        }
    }
    if damaged > 0 {
        result = result.and(Err(CliError::HandledCorruption(format!(
            "the saved position of {damaged} work-group(s) is damaged"
        ))));
    }
    if flags.json {
        let schema = match group {
            Some(_) => format!("group-info.v{GROUP_INFO_SCHEMA_VERSION}"),
            None => format!("group-ls.v{GROUP_LS_SCHEMA_VERSION}"),
        };
        found.write_json(&schema, &result, out)?;
    } else {
        found.write_text(out)?;
    }
    result
}

/// What is known about the groups of some logs.
#[cfg(unix)]
#[derive(Default)]
struct Found {
    positions: Vec<(StreamLog, CursorStatus)>,
    unreadable: Vec<(StreamLog, UnreadableCursor)>,
    /// The logs whose messages cannot be read, so that nobody knows where their groups are, and why.
    unreadable_logs: Vec<(StreamLog, String)>,
}

#[cfg(unix)]
impl Found {
    /// The positions that are lost.
    fn damaged(&self) -> impl Iterator<Item = &(StreamLog, UnreadableCursor)> {
        let unreadable = self.unreadable.iter();
        unreadable.filter(|(_, cursor)| cursor.is_damaged)
    }

    fn write_json(
        &self,
        schema: &str,
        result: &Result<(), CliError>,
        out: &mut impl Write,
    ) -> Result<(), CliError> {
        let members = |log: &StreamLog| members_of(log.stream(), log.part());
        let groups = self.positions.iter().map(|(log, cursor)| {
            format!(
                "{{{}\"group\":\"{}\",\"committed\":{},\"lag\":{},\"in_range\":{}}}",
                members(log),
                escape_json(&cursor.group),
                cursor.committed,
                cursor.lag,
                cursor.in_range,
            )
        });
        let unreadable = self.unreadable.iter();
        let unreadable = unreadable
            .map(|(log, cursor)| format!("{{{}{}}}", members(log), unreadable_json(cursor)));
        let logs = self.unreadable_logs.iter();
        let logs = logs.map(|(log, error)| {
            format!(
                "{{{}\"unreadable\":\"{}\"}}",
                members(log),
                escape_json(error)
            )
        });
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.{schema}\",\"groups\":[{}],\"unreadable\":[{}],\"unreadable_logs\":[{}],\"ok\":{},\"exit_code\":{}}}",
            groups.collect::<Vec<_>>().join(","),
            unreadable.collect::<Vec<_>>().join(","),
            logs.collect::<Vec<_>>().join(","),
            result.is_ok(),
            result.as_ref().map_or_else(CliError::exit_code, |()| 0),
        )?;
        Ok(())
    }

    fn write_text(&self, out: &mut impl Write) -> Result<(), CliError> {
        if self.positions.is_empty()
            && self.damaged().next().is_none()
            && self.unreadable_logs.is_empty()
        {
            writeln!(out, "no work-groups (no durable cursor checkpoints)")?;
        }
        for (log, cursor) in &self.positions {
            let range = if cursor.in_range {
                "in-range"
            } else {
                "OUT-OF-RANGE"
            };
            writeln!(
                out,
                "{}group {} committed={} lag={} ({range})",
                prefix_of(log),
                name_of_group(&cursor.group),
                cursor.committed,
                cursor.lag,
            )?;
        }
        for (log, cursor) in self.damaged() {
            let (prefix, group) = (prefix_of(log), name_of_group(&cursor.group));
            writeln!(out, "{prefix}group {group} {}", lost_position())?;
        }
        for (log, error) in &self.unreadable_logs {
            writeln!(out, "{}: {error}", name_of(log))?;
        }
        Ok(())
    }
}

/// Runs `group reset` or `admin consumer-reset`: moves a group while no broker is running ([`reset_consumer`]). In a
/// stream with partitions or priority levels, that is in each of them, unless one is picked.
#[cfg(unix)]
fn reset(
    verb: &str,
    flags: &Flags,
    group: &str,
    target: ResetTarget,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let (data_dir, selection) = (&*flags.data_dir, &flags.selection);
    // A running broker blocks this before anything is read or written.
    let _lock = lock_stopped_broker(data_dir, "reset the consumer of")?;
    let data = open_data_dir(data_dir)?;
    let at_rest = encryption_of(data_dir, flags.key_file.as_ref())?;
    let logs = selection.logs(data_dir, &at_rest)?;
    if logs.len() > 1 && matches!(target, ResetTarget::Offset(_)) {
        return Err(CliError::Usage(format!(
            "the {} has {} partitions or levels, each with offsets of its own: pick one with `--partition <n>`, or use \
             `--to earliest` or `--to latest`",
            selection.name(),
            logs.len(),
        )));
    }
    // Nothing is changed if one of them cannot be read.
    let logs = logs.into_iter().map(|(log, range)| match range {
        Ok(range) => Ok((log, range)),
        Err(error) => Err(map_log_err(data_dir, &log, &error)),
    });
    let logs = logs.collect::<Result<Vec<_>, _>>()?;
    let mut done = Vec::new();
    for (log, range) in logs {
        let outcome = reset_consumer(&data, &log, &range, group, target);
        let outcome = outcome.map_err(|error| map_admin_err(data_dir, &log, &error))?;
        done.push((log, outcome));
    }
    if flags.json {
        let logs = done.iter().map(|(log, outcome)| {
            let previous = outcome.previous_committed;
            format!(
                "{{{}\"committed\":{},\"previous_committed\":{},\"earliest_retained\":{},\"head\":{}}}",
                members_of(log.stream(), log.part()),
                outcome.committed,
                previous.map_or("null".to_string(), |offset| offset.to_string()),
                outcome.earliest_retained,
                outcome.head,
            )
        });
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.admin-consumer-reset.v{ADMIN_CONSUMER_RESET_SCHEMA_VERSION}\",\"data_dir\":\"{}\",\"group\":\"{}\",\"logs\":[{}],\"ok\":true,\"exit_code\":0}}",
            escape_json(&data_dir.display().to_string()),
            escape_json(group),
            logs.collect::<Vec<_>>().join(","),
        )?;
        return Ok(());
    }
    for (log, outcome) in &done {
        let previous = outcome.previous_committed;
        writeln!(
            out,
            "{verb}: {}group {} cursor {} -> {} (durable range [{}, {}])",
            prefix_of(log),
            name_of_group(group),
            previous.map_or("(none)".to_string(), |offset| offset.to_string()),
            outcome.committed,
            outcome.earliest_retained,
            outcome.head,
        )?;
    }
    Ok(())
}

/// Runs `group purge` or `group rm`, which are the same: deletes the position and the delivery counts of a group while no
/// broker is running ([`drop_group`]). This is refused without `--force`.
#[cfg(unix)]
fn remove(verb: &str, flags: &Flags, out: &mut impl Write) -> Result<(), CliError> {
    let (data_dir, selection) = (&*flags.data_dir, &flags.selection);
    let group = &flags.names[0];
    let (group_name, stream_name) = (name_of_group(group), selection.name());
    if !flags.is_forced {
        return Err(CliError::Usage(format!(
            "{verb} {group_name} would DROP the group's position in the {stream_name}: pass --force (or --yes) to \
             confirm (nothing was deleted)"
        )));
    }
    let _lock = lock_stopped_broker(data_dir, "delete a group in")?;
    let data = open_data_dir(data_dir)?;
    let mut existed = false;
    for log in selection.dirs(data_dir)? {
        if let Some(dir) = log.dir(&data)? {
            let outcome = drop_group(&dir, group);
            let outcome = outcome.map_err(|error| map_admin_err(data_dir, &log, &error))?;
            existed |= outcome.existed;
        }
    }
    if !existed {
        // So a typo is never a silent success.
        return Err(CliError::NotFound(format!(
            "no work-group {group_name} in the {stream_name} (nothing of it is saved)"
        )));
    }
    if flags.json {
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.{}.v{GROUP_DROP_SCHEMA_VERSION}\",{}\"group\":\"{}\",\"removed\":true,\"ok\":true,\"exit_code\":0}}",
            verb.replace(' ', "-"),
            members_of(selection.stream(), selection.partition),
            escape_json(group),
        )?;
    } else {
        writeln!(
            out,
            "{verb}: removed the position of group {group_name} in the {stream_name}"
        )?;
    }
    Ok(())
}

/// A wrong name or offset is a usage error, which the operator can correct. All others are those of the log.
#[cfg(unix)]
fn map_admin_err(data_dir: &Path, log: &StreamLog, error: &AdminError) -> CliError {
    match error {
        AdminError::OutOfRange { .. } | AdminError::InvalidGroup(_) => {
            CliError::Usage(error.to_string())
        }
        AdminError::Storage(error) => map_log_err(data_dir, log, error),
    }
}

#[cfg(not(unix))]
use crate::selection::unix_only;
#[cfg(not(unix))]
fn list(_: &Flags, group: Option<&str>, _: &mut impl Write) -> Result<(), CliError> {
    Err(unix_only(group.map_or("group ls", |_| "group info")))
}
#[cfg(not(unix))]
fn reset(
    verb: &str,
    _: &Flags,
    _: &str,
    _: ResetTarget,
    _: &mut impl Write,
) -> Result<(), CliError> {
    Err(unix_only(verb))
}
#[cfg(not(unix))]
fn remove(verb: &str, _: &Flags, _: &mut impl Write) -> Result<(), CliError> {
    Err(unix_only(verb))
}
