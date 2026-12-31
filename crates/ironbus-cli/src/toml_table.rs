// SPDX-License-Identifier: MIT OR Apache-2.0
//! The tables of a TOML file in which everything has to be right: a key that the program does not know is an error, and so is a
//! value of another type. Each error says where it is.

use std::fmt::Display;
use toml::Value;

/// One table of the file.
pub(crate) struct Section<'a> {
    /// What it is called in an error, beginning with the path of the file.
    pub(crate) name: String,
    pub(crate) entries: &'a toml::value::Table,
}

impl<'a> Section<'a> {
    /// The whole file. `name` stands for it in an error.
    pub(crate) fn of_file(name: String, parsed: &'a Value) -> Result<Section<'a>, String> {
        match parsed.as_table() {
            Some(entries) => Ok(Section { name, entries }),
            None => Err(format!("{name} is not a table")),
        }
    }

    pub(crate) fn error(&self, problem: impl Display) -> String {
        format!("{}: {problem}", self.name)
    }

    /// Refuses every key but `known`.
    pub(crate) fn check_keys(&self, known: &[&str]) -> Result<(), String> {
        let mut keys = self.entries.keys();
        match keys.find(|key| !known.contains(&key.as_str())) {
            Some(key) => {
                let known = known.join("`, `");
                Err(self.error(format!("unknown key `{key}` (known are `{known}`)")))
            }
            None => Ok(()),
        }
    }

    /// What `read` gets out of the value of `key`, or `None` if there is no such key.
    pub(crate) fn get<T>(
        &self,
        key: &str,
        expected: &str,
        read: impl Fn(&'a Value) -> Option<T>,
    ) -> Result<Option<T>, String> {
        let Some(value) = self.entries.get(key) else {
            return Ok(None);
        };
        let read = read(value).ok_or_else(|| self.error(format!("`{key}` must be {expected}")));
        read.map(Some)
    }

    pub(crate) fn text(&self, key: &str) -> Result<Option<&'a str>, String> {
        self.get(key, "a string", Value::as_str)
    }

    /// The table `[key]` below this one.
    pub(crate) fn table(&self, key: &str) -> Result<Option<Section<'a>>, String> {
        let entries = self.get(key, "a table", Value::as_table)?;
        Ok(entries.map(|entries| self.below(key, entries)))
    }

    /// The tables `[[kind]]` below this one.
    pub(crate) fn tables(&self, kind: &str) -> Result<Vec<Section<'a>>, String> {
        let read = |value: &'a Value| value.as_array()?.iter().map(Value::as_table).collect();
        let tables: Option<Vec<_>> = self.get(kind, "a list of tables in `[[ ]]`", read)?;
        let numbered = (1..).zip(tables.unwrap_or_default());
        Ok(numbered
            .map(|(number, entries)| self.below(&format!("{kind} #{number}"), entries))
            .collect())
    }

    /// A table in this one, which an error calls `name`.
    pub(crate) fn below(&self, name: &str, entries: &'a toml::value::Table) -> Section<'a> {
        let name = format!("{}, {name}", self.name);
        Section { name, entries }
    }

    /// The value of `key`, which must not be missing.
    pub(crate) fn needed<T>(&self, key: &str, value: Option<T>) -> Result<T, String> {
        value.ok_or_else(|| self.error(format!("`{key}` is missing")))
    }

    /// The `name` of this table below `parent`. From now on, errors use it, too.
    pub(crate) fn take_name(&mut self, parent: &Section, kind: &str) -> Result<&'a str, String> {
        let name = self.needed("name", self.text("name")?)?;
        self.name = format!("{}, {kind} `{name}`", parent.name);
        Ok(name)
    }
}
