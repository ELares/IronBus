// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the commands `group`, `stream`, `dlq`, `peek` and `dump` have in common, which can be about any stream in the data
//! directory of a stopped broker: how they are told which one is meant, and what it is called in their output.

use crate::login::LoginFlags;
#[cfg(unix)]
use crate::{escape_json, map_offline_err, resolve_opt_string, StdFs};
use crate::{parse_reset_target, take_number, take_value, CliError};
use ironbus_storage::admin::{ResetTarget, StreamLayout};
use ironbus_storage::dlq::DeadLetterExchange;
use ironbus_storage::naming::{is_valid_stream_name, MAX_STREAM_NAME_LEN};
use ironbus_storage::partitioned::{MAX_PARTITIONS, PRIORITY_LEVELS};
#[cfg(unix)]
use ironbus_storage::{
    fs::Filesystem as _,
    layout::SHARED_WAL_SUBDIR,
    log::AtRestCrypto,
    segment::StorageError,
    stream_logs::{FoundLog, StreamLog},
};
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;

/// The flag for the key of the messages (#780). Only the commands that read or write some take it.
pub(crate) const KEY_FILE: &str = "--encryption-key-file";

/// Which logs of a data directory a command is about.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Selection {
    /// The stream. Empty for the default stream, and `None` if there was no `--stream`.
    pub(crate) stream: Option<String>,
    /// The partition, or the level of a priority stream. `None` for all of them.
    pub(crate) partition: Option<u32>,
    /// The target of a dead-letter exchange, if the command is about dead letters. `None` for the directory that is used
    /// without one.
    pub(crate) exchange: Option<String>,
}

/// What follows the name of a command.
#[derive(Debug, Default)]
pub(crate) struct Flags {
    /// The data directory of a stopped broker. Empty for a command that asks a running one instead.
    pub(crate) data_dir: PathBuf,
    /// What stands there without a flag, such as the name of a group.
    pub(crate) names: Vec<String>,
    pub(crate) selection: Selection,
    pub(crate) json: bool,
    pub(crate) group: Option<String>,
    pub(crate) to: Option<ResetTarget>,
    pub(crate) limit: Option<u64>,
    /// The offset of the first message that is wanted.
    pub(crate) from_offset: Option<u64>,
    pub(crate) keeps_timestamps: bool,
    pub(crate) is_forced: bool,
    /// The file with the key of the messages.
    pub(crate) key_file: Option<String>,
    /// Which partitions or priority levels a new stream gets, if there is a flag for that.
    pub(crate) layout: Option<StreamLayout>,
    /// The address of a running broker.
    pub(crate) addr: Option<String>,
    pub(crate) login: LoginFlags,
}

/// Takes `--stream` at `args[*i]` with its value, which is empty for the default stream.
///
/// # Errors
/// [`CliError::Usage`] if the value is missing, or no stream can have this name.
pub(crate) fn take_stream(args: &[String], i: &mut usize) -> Result<String, CliError> {
    let name = take_value("--stream", args, i)?;
    if !name.is_empty() && !is_valid_stream_name(&name) {
        return Err(CliError::Usage(format!(
            "`--stream` needs a stream name (1 to {MAX_STREAM_NAME_LEN} graphic-ASCII bytes, or \"\" for the default \
             stream), got {name:?}"
        )));
    }
    Ok(name)
}

impl Selection {
    /// Takes the flag at `args[*i]` with its value if it says what a command is about. Returns whether it does.
    ///
    /// # Errors
    /// [`CliError::Usage`] if the value is missing or wrong.
    pub(crate) fn take(&mut self, args: &[String], i: &mut usize) -> Result<bool, CliError> {
        match args[*i].as_str() {
            "--stream" => self.stream = Some(take_stream(args, i)?),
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
    /// Whether this is about a running broker, and not about the files of a stopped one.
    pub(crate) fn asks_broker(&self) -> bool {
        self.data_dir.as_os_str().is_empty()
    }

    /// Takes `--partitions` or `--priority-levels` at `args[*i]` with its value.
    fn take_layout(&mut self, args: &[String], i: &mut usize) -> Result<(), CliError> {
        let flag = args[*i].as_str();
        let count: u32 = take_number(flag, args, i)?;
        let (layout, range) = match (flag, count) {
            ("--partitions", 1) => (StreamLayout::Single, 1..=MAX_PARTITIONS),
            ("--partitions", _) => (StreamLayout::Partitions(count), 1..=MAX_PARTITIONS),
            _ => (StreamLayout::Levels(count), PRIORITY_LEVELS),
        };
        if !range.contains(&count) {
            let (least, most) = range.into_inner();
            return Err(CliError::Usage(format!(
                "`{flag}` takes a number from {least} to {most}, got {count}"
            )));
        }
        if self.layout.replace(layout).is_some() {
            return Err(CliError::Usage(
                "a stream has either `--partitions` or `--priority-levels`, and only once".into(),
            ));
        }
        Ok(())
    }

    /// `more` has the flags that `verb` takes besides `--data-dir` and `--json`, and `names` is how many names it takes. With
    /// `--addr` among them, it can also ask a running broker, and does so without `--data-dir`.
    pub(crate) fn parse(
        verb: &str,
        args: &[String],
        names: usize,
        more: &[&str],
    ) -> Result<Flags, CliError> {
        let mut flags = Flags::default();
        let mut data_dir = None;
        let mut i = 0;
        while i < args.len() {
            let arg = args[i].as_str();
            if !arg.starts_with("--") {
                flags.names.push(arg.to_string());
                i += 1;
                continue;
            }
            let flag = if arg == "--yes" { "--force" } else { arg };
            let unknown = || CliError::Usage(format!("unknown flag `{arg}` for {verb}"));
            if !["--data-dir", "--json"].contains(&flag) && !more.contains(&flag) {
                return Err(unknown());
            }
            if flags.selection.take(args, &mut i)? {
                continue;
            }
            match flag {
                "--data-dir" => data_dir = Some(take_value(flag, args, &mut i)?),
                "--group" => flags.group = Some(take_value(flag, args, &mut i)?),
                "--to" => flags.to = Some(parse_reset_target(&take_value(flag, args, &mut i)?)?),
                "--limit" => flags.limit = Some(take_number(flag, args, &mut i)?),
                "--from-offset" | "--offset" => {
                    flags.from_offset = Some(take_number("--from-offset", args, &mut i)?);
                }
                KEY_FILE => flags.key_file = Some(take_value(flag, args, &mut i)?),
                "--partitions" | "--priority-levels" => flags.take_layout(args, &mut i)?,
                "--addr" => flags.addr = Some(take_value(flag, args, &mut i)?),
                "--token-file" | "--user" | "--password-file" => flags.login.take(args, &mut i)?,
                _ => {
                    match flag {
                        "--json" => flags.json = true,
                        "--keep-timestamps" => flags.keeps_timestamps = true,
                        "--force" => flags.is_forced = true,
                        _ => return Err(unknown()),
                    }
                    i += 1;
                }
            }
        }
        if flags.names.len() != names {
            let got = flags.names.len();
            return Err(CliError::Usage(match flags.names.first() {
                Some(name) if names == 0 => {
                    format!("{verb} takes no positional arguments, got `{name}`")
                }
                _ => format!("{verb} takes {names} positional argument(s), got {got}"),
            }));
        }
        match data_dir {
            Some(_) if flags.addr.is_some() || !flags.login.is_empty() => {
                return Err(CliError::Usage(
                    "`--data-dir` is for a broker that is not running, and `--addr` and a login are for one that is, so \
                     they do not go together"
                        .to_string(),
                ));
            }
            Some(data_dir) => flags.data_dir = PathBuf::from(data_dir),
            None if more.contains(&"--addr") => {}
            None => {
                return Err(CliError::Usage(format!(
                    "{verb} requires `--data-dir <dir>`"
                )));
            }
        }
        Ok(flags)
    }
}

/// What a log is called in a message, such as `stream "orders", partition 2`.
#[cfg(unix)]
pub(crate) fn name_of(log: &StreamLog) -> String {
    let kind = match log {
        StreamLog::Level(..) => "level",
        _ => "partition",
    };
    name(log.stream(), kind, log.part())
}

#[cfg(unix)]
fn name(stream: &str, kind_of_part: &str, part: Option<u32>) -> String {
    let stream = if stream.is_empty() {
        "default stream".to_string()
    } else {
        format!("stream {stream:?}")
    };
    let part = part.map_or(String::new(), |part| format!(", {kind_of_part} {part}"));
    stream + &part
}

/// What a line about something in a log begins with, such as `stream="orders" partition=2 `. The lines for the default
/// stream say nothing about it, as they always did.
#[cfg(unix)]
pub(crate) fn prefix_of(log: &StreamLog) -> String {
    match (log.stream(), log.part()) {
        ("", _) => String::new(),
        (stream, None) => format!("stream={stream:?} "),
        (stream, Some(part)) => format!("stream={stream:?} partition={part} "),
    }
}

/// Which log it is, as members of a JSON object with a comma behind each.
#[cfg(unix)]
pub(crate) fn members_of(stream: &str, part: Option<u32>) -> String {
    format!(
        "\"stream\":\"{}\",\"partition\":{},",
        escape_json(stream),
        part.map_or("null".to_string(), |part| part.to_string()),
    )
}

/// What a line, or a JSON object, about a message in a log begins with. There, too, the default stream has nothing.
#[cfg(unix)]
pub(crate) fn names_in_output(log: &StreamLog, json: bool) -> String {
    match log.part() {
        _ if !json => prefix_of(log),
        _ if *log == StreamLog::Default => String::new(),
        None => format!("\"stream\":\"{}\",", escape_json(log.stream())),
        part => members_of(log.stream(), part),
    }
}

/// What a group is called in a message.
#[cfg(unix)]
pub(crate) fn name_of_group(group: &str) -> String {
    match group {
        "" => "(default)".to_string(),
        group => format!("{group:?}"),
    }
}

#[cfg(unix)]
impl Selection {
    /// The name of the stream. Without `--stream`, that is the default one.
    pub(crate) fn stream(&self) -> &str {
        self.stream.as_deref().unwrap_or("")
    }

    /// What the logs are called in a message.
    pub(crate) fn name(&self) -> String {
        name(self.stream(), "partition", self.partition)
    }

    pub(crate) fn not_found(&self, data_dir: &Path) -> CliError {
        CliError::NotFound(format!(
            "there is no {} in {}",
            self.name(),
            data_dir.display()
        ))
    }

    /// The logs of the stream, each with its messages.
    ///
    /// # Errors
    /// [`CliError::NotFound`] if there is no such data directory, stream or partition.
    pub(crate) fn logs(
        &self,
        data_dir: &Path,
        at_rest: &AtRestCrypto,
    ) -> Result<Vec<FoundLog>, CliError> {
        let logs = find_logs(data_dir, at_rest, Some(self.stream()), self.partition)?;
        if logs.is_empty() {
            return Err(self.not_found(data_dir));
        }
        Ok(logs)
    }

    /// The logs of the stream, for a command that reads their messages itself.
    ///
    /// # Errors
    /// As [`Selection::logs`].
    pub(crate) fn logs_to_read(
        &self,
        data_dir: &Path,
        at_rest: &AtRestCrypto,
    ) -> Result<Vec<StreamLog>, CliError> {
        let logs = self.dirs(data_dir)?;
        if !logs.is_empty() {
            return Ok(logs);
        }
        // The streams share one log, and this one has no directory. So only the messages say whether it is there.
        let logs = self.logs(data_dir, at_rest)?;
        Ok(logs.into_iter().map(|(log, _)| log).collect())
    }

    /// The logs of the stream that have a directory. This reads no messages, so they can be damaged.
    ///
    /// # Errors
    /// As [`Selection::logs`]. But if all streams share one log, it is no error if there is no directory. A backup leaves
    /// out empty ones, so after a restore, a stream without groups and dead letters has none.
    pub(crate) fn dirs(&self, data_dir: &Path) -> Result<Vec<StreamLog>, CliError> {
        let data = open_to_read(data_dir)?;
        let mut logs = StreamLog::all(&data)?;
        logs.retain(|log| {
            log.stream() == self.stream()
                && (self.partition.is_none() || log.part() == self.partition)
        });
        if logs.is_empty() && !data.subdir_exists(SHARED_WAL_SUBDIR)? {
            return Err(self.not_found(data_dir));
        }
        Ok(logs)
    }
}

/// The logs of `stream`, or only the one with the number `partition`, each with its messages. Without `stream`, those of
/// all streams.
///
/// # Errors
/// [`CliError::NotFound`] if there is no such data directory. [`CliError::Corrupt`] if all named streams share one log
/// and that is damaged. An error in any other log is in the place of its messages.
#[cfg(unix)]
pub(crate) fn find_logs(
    data_dir: &Path,
    at_rest: &AtRestCrypto,
    stream: Option<&str>,
    partition: Option<u32>,
) -> Result<Vec<FoundLog>, CliError> {
    let logs = StreamLog::with_ranges(&open_to_read(data_dir)?, at_rest, stream, partition);
    logs.map_err(|error| match data_dir.join(SHARED_WAL_SUBDIR) {
        shared if error.is_damage() && shared.is_dir() => map_offline_err(&shared, &error),
        _ => map_offline_err(data_dir, &error),
    })
}

/// The file with the key of the messages (#780): that of the flag, or without one `IRONBUS_ENCRYPTION_KEY_FILE`.
#[cfg(unix)]
pub(crate) fn key_file(flag: Option<&String>) -> Option<String> {
    let env = |name: &str| std::env::var(name).ok();
    resolve_opt_string(KEY_FILE, flag.cloned(), &env)
}

/// The encryption at rest of the messages in a data directory, for a command with this flag ([`key_file`]). The directory says
/// which number the key has, so its file is enough. Without a key, or if the messages are not encrypted, there is no encryption.
///
/// # Errors
/// [`CliError::NotFound`] if there is no such data directory. [`CliError::Usage`] if this build cannot decrypt, if the file
/// has no key or others have access to it, or if it is another key.
#[cfg(unix)]
pub(crate) fn encryption_of(
    data_dir: &Path,
    flag: Option<&String>,
) -> Result<AtRestCrypto, CliError> {
    let Some(key_file) = key_file(flag) else {
        return Ok(AtRestCrypto::default());
    };
    let data = open_to_read(data_dir)?;
    #[cfg(feature = "encryption")]
    {
        let found = AtRestCrypto::of_data_dir(data, crate::read_encryption_key(&key_file, None)?);
        let found = found.map_err(|error| map_offline_err(data_dir, &error))?;
        Ok(found.unwrap_or_default())
    }
    #[cfg(not(feature = "encryption"))]
    {
        let _ = (data, key_file);
        Err(crate::cannot_encrypt())
    }
}

/// The data directory, for a command that changes something there.
#[cfg(unix)]
pub(crate) fn open_data_dir(data_dir: &Path) -> Result<StdFs, CliError> {
    check_data_dir(data_dir).map(|()| StdFs::new(data_dir.to_path_buf()))
}

/// The data directory, for a command that only looks at it ([`StdFs::read_only`]).
#[cfg(unix)]
pub(crate) fn open_to_read(data_dir: &Path) -> Result<StdFs, CliError> {
    check_data_dir(data_dir).map(|()| StdFs::read_only(data_dir.to_path_buf()))
}

#[cfg(unix)]
fn check_data_dir(data_dir: &Path) -> Result<(), CliError> {
    if data_dir.is_dir() {
        return Ok(());
    }
    Err(CliError::NotFound(format!(
        "no data directory at {}",
        data_dir.display()
    )))
}

/// Says which log an error is about.
#[cfg(unix)]
pub(crate) fn map_log_err(data_dir: &Path, log: &StreamLog, error: &StorageError) -> CliError {
    match log.path() {
        path if path.is_empty() => map_offline_err(data_dir, error),
        path => map_offline_err(&data_dir.join(path), error),
    }
}

/// The same for an error from reading the messages, which can be in a log that all named streams share.
#[cfg(unix)]
pub(crate) fn map_messages_err(data_dir: &Path, log: &StreamLog, error: &StorageError) -> CliError {
    match (log, data_dir.join(SHARED_WAL_SUBDIR)) {
        (StreamLog::Named(_), shared) if shared.is_dir() => map_offline_err(&shared, error),
        _ => map_log_err(data_dir, log, error),
    }
}

/// All of these commands need Unix in v1, because the storage on the disk does.
#[cfg(not(unix))]
pub(crate) fn unix_only(verb: &str) -> CliError {
    CliError::Internal(format!(
        "ironbus {verb} requires a Unix host in v1: on-disk storage is Unix-only"
    ))
}
