// SPDX-License-Identifier: MIT OR Apache-2.0
//! Reading the settings again while the broker runs (SIGHUP, #380).
//!
//! The broker finds out what its settings would be if it started now: with the same flags and variables, and with the
//! file as it is. So whatever counts more at a start does so here, too. A running broker can only change some of its
//! settings ([`LIVE`]). Of the others that have changed in the file, it says that they need a restart.

use ironbus_core::config::{KeySpec, KEY_TABLE};

use crate::config_file::FileLayer;
use crate::{env_var_name, EnvFn};

/// The keys of the settings that a running broker can change.
pub const LIVE: [&str; 6] = [
    "storage.daily_write_budget_bytes",
    "retention.max_retained_bytes",
    "retention.max_age_ms",
    "retention.max_messages",
    "backpressure.disk_full_policy",
    "observability.log_level",
];

/// Where the settings of a broker with a `--config` file come from.
#[derive(Debug, Clone)]
pub struct Origin {
    pub path: String,
    /// What was given to `serve`, `--config` included.
    pub args: Vec<String>,
    /// What the file said when the broker started.
    pub file: FileLayer,
}

/// What has to happen for a change in the file to count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Needs {
    Nothing,
    Restart,
    /// That neither a flag nor a variable sets the same thing.
    OnlyTheFile,
}

impl Origin {
    /// The keys for which the file says something else `now` than it did at the start.
    fn changes(&self, now: &FileLayer, env: &EnvFn<'_>) -> Vec<(&'static str, Needs)> {
        let change = |spec: &KeySpec| {
            let variable = env_var_name(spec.flag);
            if self.file.lookup_env_name(&variable) == now.lookup_env_name(&variable) {
                return None;
            }
            let has_flag = self.args.iter().any(|arg| arg == spec.flag);
            let needs = if env(&variable).is_some() || has_flag {
                Needs::OnlyTheFile
            } else if LIVE.contains(&spec.key) {
                Needs::Nothing
            } else {
                Needs::Restart
            };
            Some((spec.key, needs))
        };
        KEY_TABLE.iter().filter_map(change).collect()
    }
}

/// Reads the settings again. What a running broker can change counts from now on: the level of the log at once, and `change` does
/// the rest. It returns whether it could. This does nothing if a broker would not start with the file.
///
/// Returns whether the settings count.
#[cfg(unix)]
pub fn reload(
    origin: &Origin,
    out: &mut impl std::io::Write,
    change: impl FnOnce(&crate::ServeConfig) -> bool,
) -> bool {
    let env = |name: &str| std::env::var(name).ok();
    let read = crate::parse_serve_flags_with_env(&origin.args, &env);
    let fresh = match read.and_then(|fresh| fresh.validate().map(|()| fresh)) {
        Ok(fresh) => fresh,
        Err(error) => {
            let _ = writeln!(
                out,
                "WARN: config reload: nothing has changed, because a broker would not start with this file: {error}"
            );
            return false;
        }
    };
    for warning in &fresh.config_warnings {
        let _ = writeln!(out, "WARN: config reload: {warning}");
    }
    let file = fresh.reload.map(|origin| origin.file).unwrap_or_default();
    for (key, needs) in origin.changes(&file, &env) {
        let what_for = match needs {
            Needs::Nothing => continue,
            Needs::Restart => "needs a restart",
            Needs::OnlyTheFile => {
                "does not count, because a flag or an environment variable sets the same thing"
            }
        };
        let _ = writeln!(out, "WARN: config reload: the change of `{key}` {what_for}");
    }

    let config = &fresh.config;
    // Before the engine, which does not answer while its disk hangs: that is when more detail helps.
    if ironbus_server::obs::set_log_level(config.log_level) {
        let _ = writeln!(
            out,
            "config reload applied: log_level={}",
            config.log_level.as_str()
        );
    }
    if !change(config) {
        let _ = writeln!(out, "WARN: config reload: too late, the broker is stopping");
        return false;
    }
    let _ = writeln!(
        out,
        "config reload applied (re-read {}): max_retained_bytes={}, max_age_ms={}, max_messages={}, disk_full_policy={}, \
         daily_write_budget_bytes={}",
        origin.path,
        config.max_retained_bytes,
        config.max_age_ms,
        config.max_messages,
        config.disk_full_policy.as_str(),
        config.daily_write_budget_bytes
    );
    true
}

/// Changes in a running broker what it can change ([`LIVE`]), except for the level of the log. Returns whether it is still there.
#[cfg(unix)]
pub fn change<F: ironbus_storage::fs::Filesystem + 'static>(
    engine: &ironbus_server::actor::EngineHandle<F, ironbus_server::clock::SystemClock>,
    config: &crate::ServeConfig,
) -> bool {
    use ironbus_server::engine::DiskFullPolicy;

    let bounds = ironbus_storage::log::RetentionBounds {
        max_bytes: config.max_retained_bytes,
        max_age_ms: config.max_age_ms,
        max_messages: config.max_messages,
    };
    let policy = match config.disk_full_policy {
        crate::DiskFullPolicyArg::DropOldest => DiskFullPolicy::DropOldest,
        crate::DiskFullPolicyArg::DropNew => DiskFullPolicy::DropNew,
    };
    let write_budget = config.daily_write_budget_bytes;
    let changed = engine.with(move |engine| {
        engine.set_daily_write_budget(write_budget);
        engine.apply_reloadable_config(bounds, policy);
    });
    changed.is_ok()
}

/// The same for the settings of a broker that starts later.
#[cfg(unix)]
pub fn take_over(config: &mut crate::ServeConfig, fresh: &crate::ServeConfig) {
    config.max_retained_bytes = fresh.max_retained_bytes;
    config.max_age_ms = fresh.max_age_ms;
    config.max_messages = fresh.max_messages;
    config.disk_full_policy = fresh.disk_full_policy;
    config.daily_write_budget_bytes = fresh.daily_write_budget_bytes;
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// A node of a cluster that begins to serve starts its broker with the settings of the last reload.
    #[cfg(unix)]
    #[test]
    fn a_broker_that_starts_later_gets_every_live_setting() {
        let config = |change: &[&str]| {
            let args = [&["--data-dir", "d"], change].concat();
            let args: Vec<String> = args.into_iter().map(String::from).collect();
            let parsed = crate::parse_serve_flags_with_env(&args, &|_| None);
            parsed.unwrap().config
        };
        let live = KEY_TABLE.iter().filter(|spec| LIVE.contains(&spec.key));
        // There is only one log for the whole program.
        for spec in live.filter(|spec| spec.key != "observability.log_level") {
            let value = match spec.key {
                "backpressure.disk_full_policy" => "drop-oldest",
                _ => "1073741824",
            };
            let (mut config, fresh) = (config(&[]), config(&[spec.flag, value]));
            assert_ne!(format!("{config:?}"), format!("{fresh:?}"), "{}", spec.key);
            take_over(&mut config, &fresh);
            assert_eq!(format!("{config:?}"), format!("{fresh:?}"), "{}", spec.key);
        }
    }

    #[test]
    fn a_change_counts_at_once_or_needs_something() {
        let file = |text: &'static str| {
            let read = move |_: &str| Ok(text.to_string());
            crate::config_file::load_config_file("c.toml", false, &read).unwrap()
        };
        let before = file("[storage]\nsegment_size = \"1MiB\"\n[retention]\nmax_messages = 5\nmax_age_ms = \"1h\"\n");
        let changes = |args: &[&str], variable: &str, now| -> BTreeMap<_, _> {
            let origin = Origin {
                path: "c.toml".to_string(),
                args: args.iter().map(ToString::to_string).collect(),
                file: before.clone(),
            };
            let env = |name: &str| (name == variable).then(|| "1".to_string());
            origin.changes(&file(now), &env).into_iter().collect()
        };

        // The same in other words.
        let same = "[retention]\nmax_age_ms = \"60m\"\nmax_messages = 5\n[storage]\nsegment_size = \"1024KiB\"\n";
        assert_eq!(changes(&[], "", same), BTreeMap::new());

        // One setting is gone, one is another one, and one is new.
        let now = "[retention]\nmax_messages = 5\nmax_age_ms = \"2h\"\n[backpressure]\nmax_connections = 7\n";
        let needs = |segment_size, max_age_ms| {
            BTreeMap::from([
                ("storage.segment_size", segment_size),
                ("retention.max_age_ms", max_age_ms),
                ("backpressure.max_connections", Needs::Restart),
            ])
        };
        assert_eq!(
            changes(&["--config", "c.toml"], "IRONBUS_MAX_MESSAGES", now),
            needs(Needs::Restart, Needs::Nothing)
        );
        assert_eq!(
            changes(&["--max-segment-bytes", "4096"], "IRONBUS_MAX_AGE_MS", now),
            needs(Needs::OnlyTheFile, Needs::OnlyTheFile)
        );
        // Only the name of a directory.
        assert_eq!(
            changes(&["--data-dir", "max-segment-bytes"], "", now),
            needs(Needs::Restart, Needs::Nothing)
        );
    }
}
