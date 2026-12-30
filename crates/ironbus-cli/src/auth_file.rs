// SPDX-License-Identifier: MIT OR Apache-2.0
//! The file of `--auth-config`: who can log in, what they may do, and which tenant they belong to (#631, #765,
//! #1163). The broker reads it, and `ironbus passwd` changes one identity in it.
//!
//! Whatever the broker does not understand in it is an error. An identity whose `tenant` was ignored would have
//! access to the streams of all tenants, and a limit that was ignored would limit nothing.

use std::collections::{BTreeSet, HashMap};
use std::fmt::Display;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use ironbus_server::auth::{
    check_password_phc, mint_password_phc, parse_token_digest_hex, AuthConfig, CredentialSet,
    Identity, Scope, ScopeSet, Secret,
};
use ironbus_server::tenant::{
    validate_share_stream, validate_share_subject, Audience, Export, GrantDirection, Import,
    ShareKind, SharingRegistry, TenantId, TenantQuotas, TenantRegistry,
};
use toml::Value;

use crate::{strict_mode_check_secret_file, take_value, CliError};

/// What the broker gets out of the file.
#[derive(Debug)]
pub(crate) struct AuthFile {
    pub(crate) config: Arc<AuthConfig>,
    /// What is allowed but can be a mistake.
    pub(crate) warnings: Vec<String>,
}

impl AuthFile {
    /// Adds a warning if a tenant has a limit for what it stores. This is for a broker that never deletes a message.
    pub(crate) fn warn_about_full_tenants(&mut self) {
        let can_be_full = self.config.tenants().is_some_and(|tenants| {
            let mut quotas = tenants.quotas().values();
            quotas.any(|quotas| quotas.max_storage_bytes.is_some())
        });
        if can_be_full {
            self.warnings.push(
                "a tenant has `max_storage_bytes`, but nothing is ever deleted: once its messages take up so much, \
                 every new one is refused, even if all others have been read; set --max-retained-bytes, \
                 --max-age-ms or --max-messages"
                    .to_string(),
            );
        }
    }
}

/// One table of the file.
struct Section<'a> {
    /// What it is called in an error, beginning with the path of the file.
    name: String,
    entries: &'a toml::value::Table,
}

impl<'a> Section<'a> {
    fn error(&self, problem: impl Display) -> String {
        format!("{}: {problem}", self.name)
    }

    /// Refuses every key but `known`.
    fn check_keys(&self, known: &[&str]) -> Result<(), String> {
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
    fn get<T>(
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

    fn text(&self, key: &str) -> Result<Option<&'a str>, String> {
        self.get(key, "a string", Value::as_str)
    }

    fn number(&self, key: &str) -> Result<Option<u64>, String> {
        let read = |value: &Value| u64::try_from(value.as_integer()?).ok();
        self.get(key, "a whole number that is not negative", read)
    }

    fn texts(&self, key: &str) -> Result<Option<Vec<&'a str>>, String> {
        let read = |value: &'a Value| value.as_array()?.iter().map(Value::as_str).collect();
        self.get(key, "a list of strings", read)
    }

    /// Like [`Section::texts`], but the list must not be empty.
    fn some_texts(&self, key: &str) -> Result<Option<Vec<&'a str>>, String> {
        match self.texts(key)? {
            Some(texts) if texts.is_empty() => Err(self.error(format!("`{key}` is empty"))),
            texts => Ok(texts),
        }
    }

    /// The tables `[[kind]]` below this one.
    fn tables(&self, kind: &str) -> Result<Vec<Section<'a>>, String> {
        let read = |value: &'a Value| value.as_array()?.iter().map(Value::as_table).collect();
        let tables: Option<Vec<_>> = self.get(kind, "a list of tables in `[[ ]]`", read)?;
        let numbered = (1..).zip(tables.unwrap_or_default());
        Ok(numbered
            .map(|(number, entries)| Section {
                name: format!("{}, {kind} #{number}", self.name),
                entries,
            })
            .collect())
    }

    /// The value of `key`, which must not be missing.
    fn needed<T>(&self, key: &str, value: Option<T>) -> Result<T, String> {
        value.ok_or_else(|| self.error(format!("`{key}` is missing")))
    }

    /// The `name` of this table below `parent`. From now on, errors use it, too.
    fn take_name(&mut self, parent: &Section, kind: &str) -> Result<&'a str, String> {
        let name = self.needed("name", self.text("name")?)?;
        self.name = format!("{}, {kind} `{name}`", parent.name);
        Ok(name)
    }

    fn tenant(&self, name: &str) -> Result<TenantId, String> {
        TenantId::parse(name).map_err(|e| self.error(format!("tenant `{name}`: {e}")))
    }
}

/// Reads the `text` of the file `path`.
///
/// # Errors
/// What is wrong with it, and where. The text of a credential is never repeated.
pub(crate) fn parse(text: &str, path: &str) -> Result<AuthFile, String> {
    let name = format!("--auth-config `{path}`");
    let parsed: Value = text
        .parse()
        .map_err(|e| format!("{name} is not valid TOML: {e}"))?;
    let entries = parsed.as_table();
    let entries = entries.ok_or_else(|| format!("{name} is not a table"))?;
    let file = Section { name, entries };
    file.check_keys(&["identity", "tenant"])?;

    let mut config = AuthConfig::new();
    let mut without_tenant = Vec::new();
    let mut tenants_in_use = BTreeSet::new();
    for mut table in file.tables("identity")? {
        let identity = read_identity(&mut table, &file)?;
        if let Some(other) = config.identity_with_credential_of(&identity) {
            let same = match &identity.credential {
                CredentialSet::Bearer { .. } => "token",
                CredentialSet::Password { .. } => "username",
                CredentialSet::Mtls { .. } => "certificate name",
            };
            return Err(table.error(format!("identity `{other}` already has the same {same}")));
        }
        if let Some(tenant) = &identity.tenant {
            tenants_in_use.insert(tenant.clone());
        } else {
            without_tenant.push(identity.name.clone());
        }
        config.add_identity(identity);
    }

    let mut warnings = Vec::new();
    let mut quotas = HashMap::new();
    let mut exports = HashMap::new();
    let mut imports = HashMap::new();
    for mut table in file.tables("tenant")? {
        let name = table.take_name(&file, "tenant")?;
        table.check_keys(&[
            "name",
            "max_streams",
            "max_storage_bytes",
            "max_bindings",
            "max_transactions",
            "max_connections",
            "export",
            "import",
        ])?;
        let id = table.tenant(name)?;
        let limits = TenantQuotas {
            max_streams: table.number("max_streams")?,
            max_storage_bytes: table.number("max_storage_bytes")?,
            max_bindings: table.number("max_bindings")?,
            max_transactions: table.number("max_transactions")?,
            max_connections: table.number("max_connections")?,
        };
        if quotas.insert(id.clone(), limits).is_some() {
            return Err(table.error("there are two tables for this tenant"));
        }
        let exported = table.tables("export")?;
        let exported = exported.iter().map(read_export);
        let exported = exported.collect::<Result<Vec<Export>, String>>()?;
        let imported = table.tables("import")?;
        let imported = imported.iter().map(read_import);
        let imported = imported.collect::<Result<Vec<Import>, String>>()?;
        if exported.is_empty() && !tenants_in_use.contains(&id) {
            warnings.push(format!(
                "no identity belongs to the tenant `{name}`, so its table has no effect"
            ));
        }
        if !exported.is_empty() {
            exports.insert(id.clone(), exported);
        }
        if !imported.is_empty() {
            imports.insert(id, imported);
        }
    }
    if !quotas.is_empty() || !tenants_in_use.is_empty() {
        for name in without_tenant {
            warnings.push(format!(
                "the identity `{name}` has no tenant, so it can use the streams of all tenants"
            ));
        }
    }
    if !quotas.is_empty() {
        config.set_tenants(Arc::new(TenantRegistry::new(quotas)));
    }
    if !exports.is_empty() || !imports.is_empty() {
        config.set_sharing(Arc::new(SharingRegistry::new(exports, imports)));
    }
    Ok(AuthFile {
        config: Arc::new(config),
        warnings,
    })
}

fn read_identity(table: &mut Section, file: &Section) -> Result<Identity, String> {
    let name = table.take_name(file, "identity")?;
    table.check_keys(&[
        "name",
        "scopes",
        "tenant",
        "token_hashes",
        "username",
        "password_hashes",
        "mtls_san",
    ])?;
    let mut scopes = ScopeSet::empty();
    for scope in table.needed("scopes", table.texts("scopes")?)? {
        scopes.grant(read_scope(scope).map_err(|e| table.error(e))?);
    }
    let tenant = table.text("tenant")?;
    Ok(Identity {
        name: name.to_string(),
        scopes,
        credential: read_credential(table)?,
        tenant: tenant.map(|name| table.tenant(name)).transpose()?,
    })
}

fn read_scope(scope: &str) -> Result<Scope, String> {
    match scope {
        "publish" => Ok(Scope::Publish),
        "subscribe" => Ok(Scope::Subscribe),
        "admin" => Ok(Scope::Admin),
        other => Err(format!(
            "unknown scope `{other}` (expected any of publish, subscribe, admin)"
        )),
    }
}

fn read_credential(table: &Section) -> Result<CredentialSet, String> {
    let tokens = table.some_texts("token_hashes")?;
    let username = table.text("username")?;
    let passwords = table.some_texts("password_hashes")?;
    let certificates = table.some_texts("mtls_san")?;
    match (tokens, username, passwords, certificates) {
        (Some(hashes), None, None, None) => {
            let digests = hashes.into_iter().map(parse_token_digest_hex);
            let digests = digests.collect::<Result<_, _>>();
            let digests = digests.map_err(|e| table.error(e))?;
            Ok(CredentialSet::Bearer { digests })
        }
        (None, Some(username), Some(hashes), None) => {
            let mut phc_hashes = Vec::with_capacity(hashes.len());
            for hash in hashes {
                check_password_phc(hash).map_err(|e| table.error(e))?;
                phc_hashes.push(Secret::new(hash.as_bytes().to_vec()));
            }
            Ok(CredentialSet::Password {
                username: username.to_string(),
                phc_hashes,
            })
        }
        (None, None, None, Some(names)) => Ok(CredentialSet::Mtls {
            san_identities: names.into_iter().map(str::to_string).collect(),
        }),
        _ => Err(table.error(
            "needs exactly one of `token_hashes`, `username` with `password_hashes`, or `mtls_san`",
        )),
    }
}

/// The resource that an `[[tenant.export]]` or `[[tenant.import]]` is about. It has either a `stream` or a
/// `subject`.
fn read_shared<'a>(table: &Section<'a>) -> Result<(ShareKind, &'a str), String> {
    match (table.text("stream")?, table.text("subject")?) {
        (Some(stream), None) => Ok((ShareKind::Stream, stream)),
        (None, Some(subject)) => Ok((ShareKind::Subject, subject)),
        _ => Err(table.error("needs either `stream` or `subject`")),
    }
}

fn check_shared(
    table: &Section,
    kind: ShareKind,
    name: &str,
    with_wildcards: bool,
) -> Result<(), String> {
    let checked = match kind {
        ShareKind::Stream => validate_share_stream(name),
        ShareKind::Subject => validate_share_subject(name, with_wildcards),
    };
    checked.map_err(|e| table.error(e))
}

fn read_export(table: &Section) -> Result<Export, String> {
    table.check_keys(&["stream", "subject", "to", "access"])?;
    let (kind, name) = read_shared(table)?;
    check_shared(table, kind, name, true)?;
    let audience = if table.entries.get("to").and_then(Value::as_str) == Some("public") {
        Audience::Public
    } else {
        let to = table.get("to", "\"public\" or a list of tenants", |value| {
            let tenants = value.as_array()?.iter().map(Value::as_str);
            tenants.collect::<Option<Vec<_>>>()
        })?;
        let tenants = table.needed("to", to)?;
        if tenants.is_empty() {
            return Err(table.error("`to` is empty"));
        }
        let tenants = tenants.into_iter().map(|name| table.tenant(name));
        Audience::Tenants(tenants.collect::<Result<_, _>>()?)
    };
    let mut direction = GrantDirection::default();
    for access in table.needed("access", table.some_texts("access")?)? {
        match access {
            "subscribe" => direction.subscribe = true,
            "publish" => direction.publish = true,
            other => {
                return Err(table.error(format!(
                    "unknown access `{other}` (expected subscribe or publish)"
                )))
            }
        }
    }
    Ok(Export {
        kind,
        name: name.to_string(),
        audience,
        direction,
    })
}

fn read_import(table: &Section) -> Result<Import, String> {
    table.check_keys(&["from", "stream", "subject", "as"])?;
    let from = table.needed("from", table.text("from")?)?;
    let (kind, remote) = read_shared(table)?;
    let local = table.needed("as", table.text("as")?)?;
    check_shared(table, kind, remote, false)?;
    check_shared(table, kind, local, false)?;
    Ok(Import {
        kind,
        from: table.tenant(from)?,
        remote: remote.to_string(),
        local: local.to_string(),
    })
}

/// Which tenant `ironbus passwd` is told to put the identity into.
#[derive(Debug)]
enum TenantArg {
    /// An existing identity stays in its tenant.
    Unsaid,
    /// `--no-tenant`
    None,
    /// `--tenant <name>`
    Named(String),
}

/// What `ironbus passwd` is told to do. The password itself is never held here (docs/SECRETS.md).
#[derive(Debug)]
struct PasswdArgs {
    auth_config: String,
    user: String,
    remove: bool,
    /// `None` leaves an existing identity as it is.
    scopes: Option<Vec<String>>,
    tenant: TenantArg,
    /// Without it, the password comes from stdin.
    password_file: Option<String>,
}

/// Runs `ironbus passwd` (#631): sets the password of a user in the `--auth-config` file, or removes the user. The
/// rest of the file stays as it is.
///
/// # Errors
/// [`CliError::Usage`] for a bad flag, an empty password, a file that others can read, or a file that the broker
/// would refuse. Nothing is changed then.
pub(crate) fn run_passwd(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let args = parse_passwd_args(args)?;
    let path = &args.auth_config;
    let old = read_text(path)?.unwrap_or_else(|| HEADER.to_string());
    let mut file: toml::value::Table = toml::from_str(&old)
        .map_err(|e| CliError::Usage(format!("--auth-config `{path}` is not valid TOML: {e}")))?;
    let change = if args.remove {
        remove_user(&mut file, &args)?
    } else {
        set_password(&mut file, &args)?
    };
    let mut new = old;
    for number in change.numbers.into_iter().rev() {
        new = change_identity(&new, number, change.new.as_ref());
    }
    let nothing_changed = |e: String| CliError::Usage(format!("nothing was changed: {e}"));
    if new.parse() != Ok(Value::Table(file)) {
        let by_hand = "its identities are not written as `[[identity]]` tables; change it by hand";
        return Err(nothing_changed(format!(
            "--auth-config `{path}`: {by_hand}"
        )));
    }
    parse(&new, path).map_err(nothing_changed)?;
    replace_file(Path::new(path), &new)
        .map_err(|e| CliError::Usage(format!("cannot write --auth-config `{path}`: {e}")))?;
    writeln!(out, "{}", change.done)?;
    Ok(())
}

/// The beginning of a new file.
const HEADER: &str = "\
# IronBus auth identity table (docs/AUTHENTICATION.md), changed by `ironbus passwd` or by hand. Owner-only 0600.
# Secrets are HASHES (Argon2id PHC / SHA-256 token digests), never plaintext.
";

/// What `ironbus passwd` has changed.
struct Change {
    /// The numbers of the identities that have changed.
    numbers: Vec<usize>,
    /// What they are now, or `None` if they are gone.
    new: Option<toml::value::Table>,
    /// What the user is told.
    done: String,
}

/// A header, a key with its value, or a line with neither.
struct Statement<'a> {
    text: &'a str,
    content: toml::value::Table,
}

impl Statement<'_> {
    fn is_header(&self) -> bool {
        self.text.trim_start().starts_with('[')
    }

    fn is_identity(&self) -> bool {
        self.is_header() && self.content.get("identity").is_some_and(Value::is_array)
    }
}

/// Splits `text` into its statements. A value can take several lines, but nothing less than all of them is valid.
fn statements(text: &str) -> Vec<Statement<'_>> {
    let mut statements = Vec::new();
    let mut rest = text;
    while !rest.is_empty() {
        let mut ends = rest.match_indices('\n').map(|(at, _)| at + 1);
        let valid = ends.find_map(|end| Some((end, toml::from_str(&rest[..end]).ok()?)));
        let (end, content) = valid.unwrap_or_else(|| {
            let last = toml::from_str(rest).unwrap_or_default();
            (rest.len(), last)
        });
        let (text, after) = rest.split_at(end);
        statements.push(Statement { text, content });
        rest = after;
    }
    statements
}

fn concat(statements: &[Statement]) -> String {
    statements.iter().map(|statement| statement.text).collect()
}

/// The last line of a file does not need to end like the others.
fn end_line(text: &mut String) {
    if !text.is_empty() && !text.ends_with('\n') {
        text.push('\n');
    }
}

/// `text` with `new` in the place of its identity `number`, or without that one. If there are only `number`
/// identities, `new` comes after them. Only the lines of the values that differ change.
fn change_identity(text: &str, number: usize, new: Option<&toml::value::Table>) -> String {
    let statements = statements(text);
    let headers = 0..statements.len();
    let headers: Vec<usize> = headers.filter(|&at| statements[at].is_identity()).collect();
    // An identity ends with its last key. Comments after that are about what follows.
    let end_of = |header: usize| {
        let own = (header + 1..statements.len()).take_while(|&at| !statements[at].is_header());
        let keys = own.filter(|&at| !statements[at].content.is_empty());
        keys.last().unwrap_or(header) + 1
    };
    let line = |key: &str, value: Value| {
        let line = Value::Table([(key.to_string(), value)].into_iter().collect());
        toml::to_string(&line).unwrap_or_default()
    };
    let mut missing = new.cloned().unwrap_or_default();
    let mut changed;
    let end;
    if let Some(&header) = headers.get(number) {
        end = end_of(header);
        changed = concat(&statements[..header]);
        let own = if new.is_some() { header..end } else { end..end };
        for Statement { text, content } in &statements[own] {
            match content.iter().next() {
                Some((key, old)) if key != "identity" => match missing.remove(key) {
                    Some(value) if value == *old => changed += text,
                    Some(value) => {
                        changed += &text[..text.len() - text.trim_start().len()];
                        changed += &line(key, value);
                    }
                    None => {}
                },
                _ => changed += text,
            }
        }
    } else {
        end = headers.last().map_or(statements.len(), |&at| end_of(at));
        changed = concat(&statements[..end]);
        end_line(&mut changed);
        changed += "\n[[identity]]\n";
    }
    if !missing.is_empty() {
        end_line(&mut changed);
    }
    for (key, value) in missing {
        changed += &line(&key, value);
    }
    changed + &concat(&statements[end..])
}

fn parse_passwd_args(args: &[String]) -> Result<PasswdArgs, CliError> {
    let mut auth_config = None;
    let mut user = None;
    let mut remove = false;
    let mut scopes = None;
    let mut tenant = TenantArg::Unsaid;
    let mut password_file = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--auth-config" => auth_config = Some(take_value("--auth-config", args, &mut i)?),
            "--user" => user = Some(take_value("--user", args, &mut i)?),
            "--remove" => {
                remove = true;
                i += 1;
            }
            "--scopes" => {
                let list = take_value("--scopes", args, &mut i)?;
                let list = list.split(',').map(str::trim).filter(|s| !s.is_empty());
                scopes = Some(list.map(str::to_string).collect::<Vec<_>>());
            }
            "--tenant" => tenant = TenantArg::Named(take_value("--tenant", args, &mut i)?),
            "--no-tenant" => {
                tenant = TenantArg::None;
                i += 1;
            }
            "--password-file" => {
                password_file = Some(take_value("--password-file", args, &mut i)?);
            }
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!("unknown flag `{flag}` for passwd")));
            }
            other => {
                return Err(CliError::Usage(format!(
                    "passwd takes no positional arguments, got `{other}`"
                )));
            }
        }
    }
    for scope in scopes.iter().flatten() {
        read_scope(scope).map_err(CliError::Usage)?;
    }
    if let TenantArg::Named(name) = &tenant {
        TenantId::parse(name).map_err(|e| CliError::Usage(format!("--tenant `{name}`: {e}")))?;
    }
    let missing = |flag: &str| CliError::Usage(format!("passwd requires `{flag}`"));
    Ok(PasswdArgs {
        auth_config: auth_config.ok_or_else(|| missing("--auth-config <path>"))?,
        user: user.ok_or_else(|| missing("--user <name>"))?,
        remove,
        scopes,
        tenant,
        password_file,
    })
}

/// The text of the file `path`, if there is one.
fn read_text(path: &str) -> Result<Option<String>, CliError> {
    let cannot_read =
        |e: io::Error| CliError::Usage(format!("cannot read --auth-config `{path}`: {e}"));
    match std::fs::metadata(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(cannot_read(e)),
        Ok(_) => strict_mode_check_secret_file(path)?,
    }
    std::fs::read_to_string(path).map(Some).map_err(cannot_read)
}

fn has(identity: &Value, key: &str, text: &str) -> bool {
    identity.get(key).and_then(Value::as_str) == Some(text)
}

/// The `[[identity]]` tables of the file.
fn identities<'a>(
    file: &'a mut toml::value::Table,
    args: &PasswdArgs,
) -> Result<&'a mut Vec<Value>, CliError> {
    let empty = || Value::Array(Vec::new());
    let list = file.entry("identity").or_insert_with(empty);
    list.as_array_mut().ok_or_else(|| {
        CliError::Usage(format!(
            "`identity` in --auth-config `{}` must be a list of `[[identity]]` tables",
            args.auth_config
        ))
    })
}

/// Takes away every identity that has the name of the user or logs in with it.
fn remove_user(file: &mut toml::value::Table, args: &PasswdArgs) -> Result<Change, CliError> {
    let (user, path) = (&args.user, &args.auth_config);
    let identities = identities(file, args)?;
    let is_user = |identity: &Value| has(identity, "name", user) || has(identity, "username", user);
    let numbers: Vec<usize> = (0..identities.len())
        .filter(|&number| is_user(&identities[number]))
        .collect();
    if numbers.is_empty() {
        return Err(CliError::Usage(format!(
            "no identity named `{user}` in `{path}` to remove"
        )));
    }
    identities.retain(|identity| !is_user(identity));
    if identities.is_empty() {
        file.remove("identity");
    }
    Ok(Change {
        numbers,
        new: None,
        done: format!("removed identity `{user}` from {path}"),
    })
}

/// Gives the user a new password, as the only one. A user that is not in the file yet is added. An identity that has
/// logged in with a token or a certificate uses the password from now on.
fn set_password(file: &mut toml::value::Table, args: &PasswdArgs) -> Result<Change, CliError> {
    let (user, path) = (&args.user, &args.auth_config);
    let has_tenants = file.contains_key("tenant");
    let identities = identities(file, args)?;
    let has_tenants = has_tenants || identities.iter().any(|i| i.get("tenant").is_some());

    // The username is what counts at the login. A name can belong to several identities, for example one with a
    // token and one with a certificate.
    let found = |key: &str| {
        let numbers = (0..identities.len()).filter(|&number| has(&identities[number], key, user));
        numbers.collect::<Vec<usize>>()
    };
    let by_username = found("username");
    let found = if by_username.is_empty() {
        found("name")
    } else {
        by_username
    };
    let number = match found[..] {
        [number] => number,
        [] => identities.len(),
        _ => {
            return Err(CliError::Usage(format!(
                "there are several identities `{user}` in `{path}`; change them by hand"
            )))
        }
    };
    if number == identities.len() {
        if has_tenants && matches!(args.tenant, TenantArg::Unsaid) {
            return Err(CliError::Usage(format!(
                "`{path}` has tenants, so say which one the new identity `{user}` belongs to: \
                 `--tenant <name>`, or `--no-tenant` for access to the streams of all tenants"
            )));
        }
        identities.push(Value::Table(toml::value::Table::new()));
    }
    let Some(identity) = identities[number].as_table_mut() else {
        return Err(CliError::Usage(format!(
            "`identity` in `{path}` must be a list of `[[identity]]` tables"
        )));
    };

    let hash = read_password_hash(args.password_file.as_deref())?;
    let text = |text: &str| Value::String(text.to_string());
    for key in ["name", "username"] {
        identity.entry(key).or_insert_with(|| text(user));
    }
    for key in ["token_hashes", "mtls_san"] {
        identity.remove(key);
    }
    identity.insert(
        "password_hashes".to_string(),
        Value::Array(vec![text(&hash)]),
    );
    if args.scopes.is_some() || !identity.contains_key("scopes") {
        let scopes = args.scopes.iter().flatten().map(|scope| text(scope));
        identity.insert("scopes".to_string(), Value::Array(scopes.collect()));
    }
    match &args.tenant {
        TenantArg::Unsaid => {}
        TenantArg::None => {
            identity.remove("tenant");
        }
        TenantArg::Named(name) => {
            identity.insert("tenant".to_string(), text(name));
        }
    }

    let scopes = identity.get("scopes").and_then(Value::as_array);
    let scopes = scopes.into_iter().flatten().filter_map(Value::as_str);
    let scopes = match scopes.collect::<Vec<_>>().join(", ") {
        none if none.is_empty() => "none".to_string(),
        scopes => scopes,
    };
    let tenant = match identity.get("tenant").and_then(Value::as_str) {
        Some(tenant) => format!("; tenant: {tenant}"),
        None if has_tenants => "; no tenant, so all streams".to_string(),
        None => String::new(),
    };
    Ok(Change {
        numbers: vec![number],
        new: Some(identity.clone()),
        done: format!("set password for `{user}` in {path} (scopes: {scopes}{tenant})"),
    })
}

/// Reads the password from `file` or from stdin, and returns its Argon2id hash.
fn read_password_hash(file: Option<&str>) -> Result<String, CliError> {
    let mut password = Vec::new();
    if let Some(file) = file {
        strict_mode_check_secret_file(file)?;
        password = std::fs::read(file)
            .map_err(|e| CliError::Usage(format!("cannot read --password-file `{file}`: {e}")))?;
    } else {
        io::stdin()
            .read_to_end(&mut password)
            .map_err(|e| CliError::Usage(format!("cannot read the password from stdin: {e}")))?;
    }
    // `echo` and most editors end the line.
    if password.last() == Some(&b'\n') {
        password.pop();
        if password.last() == Some(&b'\r') {
            password.pop();
        }
    }
    if password.is_empty() {
        return Err(CliError::Usage(
            "refusing to set an empty password; provide a non-empty password on stdin or via \
             --password-file"
                .to_string(),
        ));
    }
    mint_password_phc(&password)
        .map_err(|e| CliError::Usage(format!("could not mint the password hash: {e}")))
}

/// Replaces the file `path`, so that there is either the old or the new one after an error or a crash. The new one belongs
/// to the same user and group, and they have the same rights. If there was none, only its owner can read it.
fn replace_file(path: &Path, text: &str) -> io::Result<()> {
    use std::os::unix::fs::{fchown, MetadataExt, OpenOptionsExt};
    // The new file takes the place of the real one, not of a link to it.
    let path = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let mut staged = path.clone().into_os_string();
    staged.push(format!(".{}.new", std::process::id()));
    let staged = PathBuf::from(staged);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).mode(0o600);
    let write = |mut file: std::fs::File| {
        file.write_all(text.as_bytes())?;
        file.sync_all()
    };
    let old = std::fs::metadata(&path).ok();
    let with_rights = |file: std::fs::File| {
        if let Some(old) = &old {
            fchown(&file, Some(old.uid()), Some(old.gid()))?;
            file.set_permissions(old.permissions())?;
        }
        Ok(file)
    };
    let replaced = options
        .clone()
        .create_new(true)
        .open(&staged)
        .and_then(with_rights)
        .and_then(write)
        .and_then(|()| std::fs::rename(&staged, &path));
    let Err(error) = replaced else {
        // The rename is durable once the directory is. If that fails, there is still one of the two.
        let directory = match path.parent() {
            Some(directory) if !directory.as_os_str().is_empty() => directory,
            _ => Path::new("."),
        };
        let _ = std::fs::File::open(directory).and_then(|directory| directory.sync_all());
        return Ok(());
    };
    let _ = std::fs::remove_file(&staged);
    match error.raw_os_error() {
        // The user may write only this file, or cannot give another one to its owner, or it is mounted on its own, as
        // it is usual in a container.
        Some(libc::EACCES | libc::EPERM | libc::EBUSY | libc::EXDEV) => {
            options.create(true).truncate(true);
            options.open(&path).and_then(write)
        }
        _ => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironbus_proto::message::{pack_password_material, AuthCredential, AuthMechanism};
    use ironbus_server::tenant::{Access, Resolution};
    use std::os::unix::fs::{chown, symlink, MetadataExt, PermissionsExt};
    use tempfile::TempDir;

    const TOKEN_HASH: &str = "3c469e9d6c5875d37a43f353d4f88e61fcf812c66eee3457465a40b0da4153e0";

    /// A file with everything that it can have. The passwords are `old`.
    fn full_file() -> String {
        let old = mint_password_phc(b"old").unwrap();
        format!(
            r#"
            [[identity]]
            name = "ops"
            scopes = ["publish", "subscribe", "admin"]
            username = "ops"
            password_hashes = ["{old}"]

            [[identity]]
            name = "acme-app"
            tenant = "acme"
            scopes = ["publish"]
            token_hashes = ["{TOKEN_HASH}"]

            [[identity]]
            name = "acme-user"
            tenant = "acme"
            scopes = ["subscribe"]
            username = "alice"
            password_hashes = ["{old}"]

            [[identity]]
            name = "globex-app"
            tenant = "globex"
            scopes = ["subscribe"]
            mtls_san = ["spiffe://globex/app", "globex.example"]

            [[tenant]]
            name = "acme"
            max_streams = 2
            max_storage_bytes = 1000
            max_bindings = 3
            max_transactions = 4
            max_connections = 1
            [[tenant.export]]
            stream = "orders"
            to = ["globex"]
            access = ["subscribe"]
            [[tenant.export]]
            subject = "news.>"
            to = "public"
            access = ["subscribe", "publish"]

            [[tenant]]
            name = "globex"
            [[tenant.import]]
            from = "acme"
            stream = "orders"
            as = "acme-orders"
            [[tenant.import]]
            from = "acme"
            subject = "news.sport"
            as = "sport"
            "#
        )
    }

    fn login(config: &AuthConfig, mechanism: AuthMechanism, material: &[u8]) -> Option<Identity> {
        let credential = AuthCredential {
            mechanism,
            material: material.to_vec(),
        };
        let san = (mechanism == AuthMechanism::Mtls).then_some("globex.example");
        let (identity, _) = config.authenticate(&credential, san).ok()?;
        Some(identity)
    }

    fn login_with_password(config: &AuthConfig, user: &str, password: &str) -> Option<Identity> {
        let material = pack_password_material(user.as_bytes(), password.as_bytes()).unwrap();
        login(config, AuthMechanism::Password, &material)
    }

    #[test]
    fn everything_in_the_file_reaches_the_broker() {
        let AuthFile { config, warnings } = parse(&full_file(), "f").unwrap();
        let app = login(&config, AuthMechanism::Bearer, b"token").unwrap();
        assert_eq!(app.tenant.unwrap().as_str(), "acme");
        assert!(app.scopes.has(Scope::Publish) && !app.scopes.has(Scope::Subscribe));
        let alice = login_with_password(&config, "alice", "old").unwrap();
        assert_eq!(
            (alice.name.as_str(), alice.tenant),
            ("acme-user", TenantId::parse("acme").ok())
        );
        let globex = login(&config, AuthMechanism::Mtls, b"").unwrap();
        let globex = globex.tenant.unwrap();
        assert_eq!(globex.as_str(), "globex");
        assert!(login_with_password(&config, "ops", "old")
            .unwrap()
            .tenant
            .is_none());

        let acme = TenantId::parse("acme").unwrap();
        let limits = config.tenants().unwrap();
        let _first = limits.acquire_connection(&acme).unwrap();
        assert!(limits.acquire_connection(&acme).is_none());
        let expected = TenantQuotas {
            max_streams: Some(2),
            max_storage_bytes: Some(1000),
            max_bindings: Some(3),
            max_transactions: Some(4),
            max_connections: Some(1),
        };
        assert_eq!(limits.quotas().get(&acme), Some(&expected));
        let of_globex = limits.quotas().get(&globex).copied();
        assert_eq!(of_globex.unwrap_or_default(), TenantQuotas::default());

        let sharing = config.sharing().unwrap();
        let crossed = |name: &str| Resolution::Crossed {
            owner: acme.clone(),
            scoped: name.to_string(),
        };
        let stream = |access| sharing.resolve_stream(&globex, "acme-orders", access);
        assert_eq!(stream(Access::Subscribe), crossed("acme/orders"));
        assert_eq!(stream(Access::Publish), Resolution::Denied);
        let subject = sharing.resolve_subject(&globex, "sport", Access::Publish);
        assert_eq!(subject, crossed("acme.news.sport"));

        assert_eq!(
            warnings,
            ["the identity `ops` has no tenant, so it can use the streams of all tenants"]
        );
    }

    #[test]
    fn a_file_without_tenants_gives_no_warning() {
        let text =
            format!("[[identity]]\nname = \"a\"\nscopes = []\ntoken_hashes = [\"{TOKEN_HASH}\"]");
        let AuthFile { config, warnings } = parse(&text, "f").unwrap();
        assert!(warnings.is_empty(), "{warnings:?}");
        assert!(config.tenants().is_none() && config.sharing().is_none());

        // It has tenants if any table names one.
        let warnings = |more: &str| parse(&(text.clone() + more), "f").unwrap().warnings;
        let no_tenant = "the identity `a` has no tenant, so it can use the streams of all tenants";
        let unused = "no identity belongs to the tenant `x`, so its table has no effect";
        assert_eq!(warnings("\n[[tenant]]\nname = \"x\""), [unused, no_tenant]);
        let other = "\n[[identity]]\nname = \"b\"\ntenant = \"x\"\nscopes = []\nmtls_san = [\"b\"]";
        assert_eq!(warnings(other), [no_tenant]);
    }

    #[test]
    fn a_tenant_that_can_fill_up_for_good_gives_a_warning() {
        let warnings = |text: &str| {
            let mut file = parse(text, "f").unwrap();
            file.warnings.clear();
            file.warn_about_full_tenants();
            file.warnings
        };
        let text = full_file();
        let [warning] = &warnings(&text)[..] else {
            panic!("not one warning");
        };
        assert!(warning.contains("`max_storage_bytes`"), "{warning}");
        let line = "max_storage_bytes = 1000";
        assert!(text.contains(line));
        assert!(warnings(&text.replace(line, "")).is_empty());
        let no_tenants = "[[identity]]\nname = \"a\"\nscopes = []\nmtls_san = [\"a\"]";
        assert!(warnings(no_tenants).is_empty());
    }

    /// A limit for a tenant whose name is misspelled limits nobody.
    #[test]
    fn a_tenant_without_an_identity_gives_a_warning() {
        let text = full_file() + "[[tenant]]\nname = \"amce\"\nmax_streams = 1\n";
        let warnings = parse(&text, "f").unwrap().warnings;
        assert_eq!(
            warnings[0],
            "no identity belongs to the tenant `amce`, so its table has no effect"
        );
        // An operator can publish what such a tenant shares.
        let export = "[[tenant.export]]\nstream = \"s\"\nto = \"public\"\naccess = [\"subscribe\"]";
        assert_eq!(parse(&(text + export), "f").unwrap().warnings.len(), 1);
    }

    /// Each mistake is one replacement in the full file, and what the error must say.
    #[test]
    fn a_mistake_is_refused_and_named() {
        let mistakes = [
            // An identity whose tenant is not read would have access to all streams.
            ("name = \"acme-app\"\n            tenant =", "name = \"acme-app\"\n            tennant =", "identity `acme-app`: unknown key `tennant`"),
            ("name = \"acme-app\"\n            tenant = \"acme\"", "name = \"acme-app\"\n            tenant = 1", "identity `acme-app`: `tenant` must be a string"),
            ("name = \"acme-app\"\n            tenant = \"acme\"", "name = \"acme-app\"\n            tenant = \"\"", "identity `acme-app`: tenant ``: tenant id is empty"),
            // A limit that is not read limits nothing.
            ("max_streams = 2", "max_stream = 2", "tenant `acme`: unknown key `max_stream`"),
            ("max_streams = 2", "max_streams = \"2\"", "tenant `acme`: `max_streams` must be a whole number"),
            ("max_storage_bytes = 1000", "max_storage_bytes = -1", "tenant `acme`: `max_storage_bytes` must be a whole number that is not negative"),
            ("max_connections = 1", "max_connections = 1.5", "tenant `acme`: `max_connections` must be a whole number"),
            ("[[tenant]]\n            name = \"globex\"", "[[tenant]]\n            name = \"acme\"", "tenant `acme`: there are two tables"),
            ("[[tenant]]\n            name = \"globex\"", "[[tenants]]\n            name = \"globex\"", "unknown key `tenants`"),
            ("[[tenant]]\n            name = \"globex\"", "[[tenant]]", "tenant #2: `name` is missing"),
            // A key of another table.
            ("access = [\"subscribe\"]", "acces = [\"subscribe\"]", "tenant `acme`, export #1: unknown key `acces`"),
            ("to = [\"globex\"]", "to = \"globex\"", "export #1: `to` must be \"public\" or a list of tenants"),
            ("to = [\"globex\"]", "to = []", "export #1: `to` is empty"),
            ("to = [\"globex\"]", "", "export #1: `to` is missing"),
            ("access = [\"subscribe\"]", "access = [\"read\"]", "export #1: unknown access `read`"),
            ("access = [\"subscribe\"]", "access = []", "export #1: `access` is empty"),
            ("subject = \"news.>\"", "", "export #2: needs either `stream` or `subject`"),
            ("subject = \"news.>\"", "subject = \"news.>.x\"", "export #2: "),
            ("stream = \"orders\"", "stream = \"a/orders\"", "export #1: "),
            ("subject = \"news.sport\"", "subject = \"news.>\"", "tenant `globex`, import #2: "),
            ("as = \"sport\"", "", "import #2: `as` is missing"),
            ("as = \"sport\"", "as = \"sport.*\"", "import #2: "),
            ("from = \"acme\"", "form = \"acme\"", "import #1: unknown key `form`"),
            // Credentials.
            ("scopes = [\"publish\"]", "scopes = [\"write\"]", "identity `acme-app`: unknown scope `write`"),
            ("scopes = [\"publish\"]", "", "identity `acme-app`: `scopes` is missing"),
            ("username = \"alice\"", "username = \"ops\"", "identity `acme-user`: identity `ops` already has the same username"),
            ("username = \"alice\"", "", "identity `acme-user`: needs exactly one of"),
            ("mtls_san = [\"spiffe://globex/app\", \"globex.example\"]", "mtls_san = []", "`mtls_san` is empty"),
            ("mtls_san = [\"spiffe://globex/app\", \"globex.example\"]", "token_hashes = [\"TOKEN\"]", "identity `globex-app`: identity `acme-app` already has the same token"),
            ("[[tenant]]\n            name = \"acme\"", "[[identity]]\n            name = \"b\"\n            scopes = []\n            mtls_san = [\"b.example\", \"globex.example\"]\n            [[tenant]]\n            name = \"acme\"", "identity `b`: identity `globex-app` already has the same certificate name"),
            ("token_hashes = [\"TOKEN\"]", "token_hashes = [\"abc\"]", "identity `acme-app`: a bearer-token SHA-256 digest must be"),
            ("token_hashes = [\"TOKEN\"]", "token_hashes = \"TOKEN\"", "identity `acme-app`: `token_hashes` must be a list of strings"),
        ];
        for (old, new, expected) in mistakes {
            let (old, new) = (
                old.replace("TOKEN", TOKEN_HASH),
                new.replace("TOKEN", TOKEN_HASH),
            );
            let good = full_file();
            assert!(good.contains(&old), "{old}");
            let error = parse(&good.replacen(&old, &new, 1), "f").unwrap_err();
            assert!(error.starts_with("--auth-config `f`"), "{error}");
            assert!(error.contains(expected), "{error}\nexpected: {expected}");
        }
        assert!(parse("identity = 1", "f").is_err());
        assert!(parse("[tenant]\nname = \"a\"", "f").is_err());
        assert!(parse("[[identity]", "f").is_err());
    }

    /// Somebody puts the password itself into the file. The error must not show it to others.
    #[test]
    fn a_password_in_the_place_of_its_hash_is_refused_and_not_repeated() {
        let good = mint_password_phc(b"a").unwrap();
        let (without_hash, _) = good.rsplit_once('$').unwrap();
        for hash in [
            "hunter2",
            without_hash,
            // Too little memory, an unknown version, and another algorithm.
            &good.replace("m=19456", "m=1"),
            &good.replace("v=19", "v=18"),
            &good.replace("argon2id$v=19$m=19456,t=2,p=1", "pbkdf2-sha256"),
        ] {
            let text = format!("[[identity]]\nname = \"a\"\nscopes = []\nusername = \"a\"\npassword_hashes = [\"{hash}\"]");
            let error = parse(&text, "f").unwrap_err();
            assert!(error.contains("not an Argon2 PHC string"), "{error}");
            assert!(!error.contains(hash), "{error}");
        }
    }

    /// The file `auth.toml` in a new folder, and a password file.
    struct Fixture {
        folder: TempDir,
    }

    impl Fixture {
        fn new(text: &str) -> Fixture {
            let fixture = Fixture {
                folder: tempfile::tempdir().unwrap(),
            };
            fixture.write("auth.toml", text);
            fixture.write("password", "new\n");
            fixture
        }

        fn path(&self, name: &str) -> String {
            self.folder.path().join(name).to_str().unwrap().to_string()
        }

        fn write(&self, name: &str, text: &str) {
            std::fs::write(self.path(name), text).unwrap();
            let owner_only = std::fs::Permissions::from_mode(0o600);
            std::fs::set_permissions(self.path(name), owner_only).unwrap();
        }

        fn passwd(&self, args: &str) -> Result<String, String> {
            let args = format!("--auth-config {} {args}", self.path("auth.toml"));
            let mut args: Vec<String> = args.split_whitespace().map(str::to_string).collect();
            if !args.contains(&"--remove".to_string()) {
                args.extend(["--password-file".to_string(), self.path("password")]);
            }
            let mut out = Vec::new();
            match run_passwd(&args, &mut out) {
                Ok(()) => Ok(String::from_utf8(out).unwrap()),
                Err(CliError::Usage(e)) => Err(e),
                Err(other) => panic!("{other:?}"),
            }
        }

        fn text(&self) -> String {
            std::fs::read_to_string(self.path("auth.toml")).unwrap()
        }

        fn content(&self) -> Value {
            self.text().parse().unwrap()
        }
    }

    /// Whatever else is in the file, above all the tenants of the other identities, must stay.
    #[test]
    fn a_new_password_changes_only_one_line() {
        let fixture = Fixture::new(&full_file());
        // The username counts, not the name.
        for (user, name, note) in [
            ("alice", "acme-user", "(scopes: subscribe; tenant: acme)"),
            (
                "ops",
                "ops",
                "(scopes: publish, subscribe, admin; no tenant, so all streams)",
            ),
        ] {
            let before = fixture.text();
            let done = fixture.passwd(&format!("--user {user}")).unwrap();
            assert!(done.contains(note), "{done}");
            let after = fixture.text();
            assert_eq!(after.lines().count(), before.lines().count());
            let lines = before.lines().zip(after.lines());
            let mut changed = lines.filter(|(old, new)| old != new);
            let (_, new) = changed.next().unwrap();
            assert!(new.starts_with("            password_hashes = "), "{new}");
            assert_eq!(changed.next(), None);
            let config = parse(&after, "f").unwrap().config;
            assert_eq!(
                login_with_password(&config, user, "new").unwrap().name,
                name
            );
            assert!(login_with_password(&config, user, "old").is_none());
        }
    }

    /// Comments, the order, and how something is written are the business of the user.
    #[test]
    fn everything_else_stays_as_it_was_written() {
        let app = format!(
            r#"# Our customers
[[identity]] # the app
name = "app" # as in the logs
tenant = "acme" # contract 17
# as agreed
scopes = [
  "publish", # for now
]
token_hashes = ["{TOKEN_HASH}"]
"#
        );
        let new_app = r#"# Our customers
[[identity]] # the app
name = "app" # as in the logs
# as agreed
scopes = ["subscribe"]
password_hashes = ["NEW"]
username = "app"
"#;
        let ops = r#"
# Ours
[[identity]]
name = "ops"
scopes = ["admin"]
mtls_san = ["ops"]"#;
        let new = r#"
[[identity]]
name = "new"
password_hashes = ["NEW"]
scopes = []
tenant = "acme"
username = "new"
"#;
        let end = "# The tenants\n[[tenant]]\nname = \"acme\"\n";
        let all = format!("{app}{ops}\n{end}");
        for (before, args, after) in [
            (
                &all,
                "--user app --no-tenant --scopes subscribe",
                format!("{new_app}{ops}\n{end}"),
            ),
            (
                &all,
                "--user new --tenant acme",
                format!("{app}{ops}\n{new}{end}"),
            ),
            (&all, "--user ops --remove", format!("{app}\n# Ours\n{end}")),
            // The last line has no end.
            (
                &format!("{app}{ops}"),
                "--user new --tenant acme",
                format!("{app}{ops}\n{new}"),
            ),
        ] {
            let fixture = Fixture::new(before);
            fixture.passwd(args).unwrap();
            let text = fixture.text();
            let hashes = text.lines().filter(|line| line.contains("$argon2id$"));
            let changed = hashes.fold(text.clone(), |text, line| {
                text.replace(line, "password_hashes = [\"NEW\"]")
            });
            assert_eq!(changed, after, "{args}");
        }
    }

    #[test]
    fn a_new_file_gets_an_explanation() {
        let fixture = Fixture::new("");
        std::fs::remove_file(fixture.path("auth.toml")).unwrap();
        fixture.passwd("--user alice --scopes admin").unwrap();
        assert!(fixture.text().starts_with(HEADER), "{}", fixture.text());
        let config = parse(&fixture.text(), "f").unwrap().config;
        assert!(login_with_password(&config, "alice", "new").is_some());
        let mode = std::fs::metadata(fixture.path("auth.toml")).unwrap();
        assert_eq!(mode.permissions().mode() & 0o777, 0o600);
    }

    /// This is valid, but there is no `[[identity]]` to change.
    #[test]
    fn identities_that_are_written_in_another_way_are_refused() {
        let text = format!(
            r#"identity = [{{ name = "a", scopes = [], token_hashes = ["{TOKEN_HASH}"] }}]"#
        );
        parse(&text, "f").unwrap();
        for args in ["--user a", "--user b", "--user a --remove"] {
            let fixture = Fixture::new(&text);
            let error = fixture.passwd(args).unwrap_err();
            assert!(error.contains("change it by hand"), "{error}");
            assert_eq!(fixture.text(), text);
        }
    }

    #[test]
    fn scopes_and_tenant_change_only_if_they_are_named() {
        let fixture = Fixture::new(&full_file());
        for (args, scopes, tenant) in [
            (
                "--scopes publish,subscribe",
                "publish, subscribe",
                Some("acme"),
            ),
            ("--tenant globex", "publish, subscribe", Some("globex")),
            ("--no-tenant", "publish, subscribe", None),
            ("--scopes , --tenant acme", "none", Some("acme")),
        ] {
            let done = fixture.passwd(&format!("--user alice {args}")).unwrap();
            assert!(done.contains(&format!("scopes: {scopes};")), "{done}");
            let config = parse(&fixture.text(), "f").unwrap().config;
            let alice = login_with_password(&config, "alice", "new").unwrap();
            assert_eq!(
                alice.tenant.as_ref().map(TenantId::as_str),
                tenant,
                "{args}"
            );
            assert_eq!(alice.scopes.has(Scope::Publish), scopes != "none");
        }
    }

    #[test]
    fn a_new_user_among_tenants_needs_a_decision() {
        let fixture = Fixture::new(&full_file());
        let before = fixture.text();
        let error = fixture.passwd("--user bob").unwrap_err();
        assert!(error.contains("--no-tenant"), "{error}");
        assert_eq!(fixture.text(), before);
        fixture.passwd("--user bob --tenant acme").unwrap();
        fixture.passwd("--user carol --no-tenant").unwrap();
        let config = parse(&fixture.text(), "f").unwrap().config;
        let tenant = |user| login_with_password(&config, user, "new").unwrap().tenant;
        assert_eq!(tenant("bob").unwrap().as_str(), "acme");
        assert_eq!(tenant("carol"), None);

        let fixture = Fixture::new("");
        let done = fixture.passwd("--user bob").unwrap();
        assert!(done.trim_end().ends_with("(scopes: none)"), "{done}");
    }

    #[test]
    fn an_identity_with_a_token_changes_to_a_password() {
        let fixture = Fixture::new(&full_file());
        fixture.passwd("--user acme-app").unwrap();
        let config = parse(&fixture.text(), "f").unwrap().config;
        assert!(login(&config, AuthMechanism::Bearer, b"token").is_none());
        let app = login_with_password(&config, "acme-app", "new").unwrap();
        assert_eq!(app.tenant.unwrap().as_str(), "acme");

        // Which one is meant?
        let twice = full_file().replace("globex-app", "acme-app");
        let fixture = Fixture::new(&twice);
        let error = fixture.passwd("--user acme-app").unwrap_err();
        assert!(error.contains("several identities"), "{error}");
        assert_eq!(fixture.text(), twice);
    }

    /// `tenant` in an identity is enough. A user without one would see the streams of all.
    #[test]
    fn a_tenant_does_not_need_a_table() {
        let text = format!(
            "[[identity]]\nname = \"a\"\nscopes = []\ntoken_hashes = [\"{TOKEN_HASH}\"]\ntenant = \"acme\""
        );
        let fixture = Fixture::new(&text);
        let error = fixture.passwd("--user bob").unwrap_err();
        assert!(error.contains("--no-tenant"), "{error}");
        // The last line has no end, and gets one because others follow.
        let done = fixture.passwd("--user a").unwrap();
        assert!(done.contains("(scopes: none; tenant: acme)"), "{done}");
        parse(&fixture.text(), "f").unwrap();
    }

    #[test]
    fn a_removed_user_cannot_log_in() {
        let fixture = Fixture::new(&full_file());
        let mut expected = fixture.content();
        for (user, name) in [("alice", "acme-user"), ("globex-app", "globex-app")] {
            fixture.passwd(&format!("--user {user} --remove")).unwrap();
            let identities = expected.get_mut("identity").unwrap().as_array_mut();
            identities.unwrap().retain(|i| !has(i, "name", name));
            assert_eq!(fixture.content(), expected);
        }
        assert!(fixture.passwd("--user alice --remove").is_err());

        // One has this name, and another one logs in with it.
        let twice = full_file().replace("globex-app", "alice");
        let both = Fixture::new(&twice);
        both.passwd("--user alice --remove").unwrap();
        let left = both.content();
        let left = left["identity"].as_array().unwrap().iter();
        let names: Vec<_> = left.map(|i| i["name"].as_str().unwrap()).collect();
        assert_eq!(names, ["ops", "acme-app"]);

        // All can go, and new ones can come.
        for user in ["ops", "acme-app"] {
            fixture.passwd(&format!("--user {user} --remove")).unwrap();
        }
        fixture.passwd("--user dave --tenant acme").unwrap();
        let config = parse(&fixture.text(), "f").unwrap().config;
        assert!(login_with_password(&config, "dave", "new").is_some());
    }

    #[test]
    fn a_file_that_the_broker_would_refuse_stays_as_it_is() {
        let bad = full_file().replace("max_streams", "max_stream");
        let fixture = Fixture::new(&bad);
        for args in ["--user alice", "--user alice --remove"] {
            let error = fixture.passwd(args).unwrap_err();
            assert!(error.contains("unknown key `max_stream`"), "{error}");
            assert_eq!(fixture.text(), bad);
        }
        let fixture = Fixture::new(&full_file());
        let before = fixture.text();
        for args in [
            "--user ops --tenant a/b",
            "--user ops --scopes all",
            "--tenant acme",
        ] {
            assert!(fixture.passwd(args).is_err());
            assert_eq!(fixture.text(), before);
        }
    }

    /// It has been readable to others, so they may know the hashes in it.
    #[test]
    fn a_file_that_others_can_read_is_not_changed() {
        let before = full_file();
        let fixture = Fixture::new(&before);
        let mode = std::fs::Permissions::from_mode(0o644);
        std::fs::set_permissions(fixture.path("auth.toml"), mode).unwrap();
        let error = fixture.passwd("--user alice").unwrap_err();
        assert!(error.contains("chmod 0600"), "{error}");
        assert_eq!(fixture.text(), before);
    }

    /// It can belong to root, with a group for the broker. Then the broker still has to be able to read the new one.
    #[test]
    fn the_new_file_has_the_rights_of_the_old_one() {
        let fixture = Fixture::new(&full_file());
        let path = fixture.path("auth.toml");
        // Everybody can give their files to the groups that they are in.
        let groups = std::process::Command::new("id").arg("-G").output();
        let groups = String::from_utf8(groups.unwrap().stdout).unwrap();
        for group in groups.split_whitespace().take(2) {
            let before = fixture.text();
            let group = group.parse().unwrap();
            chown(&path, None, Some(group)).unwrap();
            std::fs::set_permissions(&path, PermissionsExt::from_mode(0o400)).unwrap();
            fixture.passwd("--user alice").unwrap();
            assert_ne!(fixture.text(), before);
            let new = std::fs::metadata(&path).unwrap();
            assert_eq!((new.gid(), new.mode() & 0o7777), (group, 0o400));
        }
    }

    #[test]
    fn the_file_is_replaced_as_a_whole() {
        let before = full_file();
        let fixture = Fixture::new(&before);
        std::fs::rename(fixture.path("auth.toml"), fixture.path("real.toml")).unwrap();
        symlink("real.toml", fixture.path("auth.toml")).unwrap();
        let reader = std::fs::File::open(fixture.path("real.toml")).unwrap();
        fixture.passwd("--user alice").unwrap();
        // The old file was not overwritten.
        assert_eq!(io::read_to_string(reader).unwrap(), before);
        assert_ne!(fixture.text(), before);
        let link = std::fs::symlink_metadata(fixture.path("auth.toml")).unwrap();
        assert!(link.is_symlink());
        let mode = std::fs::metadata(fixture.path("real.toml")).unwrap();
        assert_eq!(mode.permissions().mode() & 0o777, 0o600);
        let mut names: Vec<_> = std::fs::read_dir(fixture.folder.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        assert_eq!(names, ["auth.toml", "password", "real.toml"]);
    }

    /// Nothing can take the place of a file that is mounted on its own, as it is usual in a container, or that is in
    /// a folder that the user must not change.
    #[test]
    fn a_file_that_cannot_be_replaced_is_changed_in_place() {
        let fixture = Fixture::new(&full_file());
        let folder = fixture.folder.path();
        let allow = |mode| {
            let mode = std::fs::Permissions::from_mode(mode);
            std::fs::set_permissions(folder, mode).unwrap();
        };
        allow(0o500);
        let done = fixture.passwd("--user alice");
        allow(0o700);
        done.unwrap();
        let config = parse(&fixture.text(), "f").unwrap().config;
        assert!(login_with_password(&config, "alice", "new").is_some());
    }
}
