// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a command logs in at a broker that wants to know who its clients are (#631). The login comes from the flags, else from
//! the environment, else from the current context. The first of these that has one counts as a whole.
//!
//! Everybody on the computer can see the command line of a program, and its environment is passed on to every program that it
//! starts. So neither has the secret itself, only the name of the file that it is in, or `-` for stdin.

use crate::{classify, take_value, CliError};
use ironbus_client::{pack_password_material, AuthCredential, AuthMechanism};
use ironbus_client::{Client, ClientConfig, ClientError};
use ironbus_server::auth::AuthError;
use std::fmt;
use std::io::Read;

/// What the parts of a login are called in one of the places that it can come from.
pub(crate) struct Names {
    pub(crate) token: &'static str,
    pub(crate) user: &'static str,
    pub(crate) password: &'static str,
}

const FLAGS: Names = Names {
    token: "--token-file",
    user: "--user",
    password: "--password-file",
};

const ENVIRONMENT: Names = Names {
    token: "IRONBUS_TOKEN_FILE",
    user: "IRONBUS_USER",
    password: "IRONBUS_PASSWORD_FILE",
};

/// The keys in the file of the contexts.
pub(crate) const CONTEXT: Names = Names {
    token: "token",
    user: "user",
    password: "password",
};

/// What a client shows to a broker. It has a secret, which nothing prints.
#[derive(Clone, PartialEq, Eq)]
pub(crate) enum Login {
    Token(String),
    Password { user: String, password: String },
}

impl fmt::Debug for Login {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Login::Token(_) => f.write_str("Token(<redacted>)"),
            Login::Password { user, .. } => write!(f, "Password({user:?}, <redacted>)"),
        }
    }
}

impl Login {
    /// Puts the parts together, or returns `None` if there are none.
    pub(crate) fn new(
        names: &Names,
        token: Option<String>,
        user: Option<String>,
        password: Option<String>,
    ) -> Result<Option<Login>, String> {
        let Names {
            token: token_name,
            user: user_name,
            password: password_name,
        } = names;
        match (token, user, password) {
            (None, None, None) => Ok(None),
            (Some(token), None, None) => Ok(Some(Login::Token(token))),
            (None, Some(user), Some(password)) => Ok(Some(Login::Password { user, password })),
            (None, Some(_), None) => Err(format!("`{user_name}` needs `{password_name}`")),
            (None, None, Some(_)) => Err(format!("`{password_name}` needs `{user_name}`")),
            (Some(_), _, _) => Err(format!(
                "a login is either `{token_name}` or `{user_name}` with `{password_name}`"
            )),
        }
    }

    /// What the client library sends.
    pub(crate) fn credential(&self) -> Result<AuthCredential, CliError> {
        let (mechanism, material) = match self {
            Login::Token(token) => (AuthMechanism::Bearer, token.clone().into_bytes()),
            Login::Password { user, password } => (
                AuthMechanism::Password,
                pack_password_material(user.as_bytes(), password.as_bytes())
                    .map_err(|_| CliError::Usage("the user or the password is too long".into()))?,
            ),
        };
        Ok(AuthCredential {
            mechanism,
            material,
        })
    }
}

/// Whether the broker has refused the login, or what was asked of it with this login. It says no more on purpose.
pub(crate) fn is_refused(error: &ClientError) -> bool {
    matches!(error, ClientError::Server(error) if error.message() == AuthError::MESSAGE)
}

/// What to do if a broker wants a login, and a command has none.
pub(crate) const PASS_A_LOGIN: &str =
    "it wants a login, so pass `--user` with `--password-file`, or `--token-file`, or use a \
     context for this address that has one";

/// Connects to the broker at `addr`, which can be the addresses of several nodes of a cluster with commas between them. If the
/// broker wants a login and there is none, the error ends with `advice`.
pub(crate) fn connect(addr: &str, config: &ClientConfig, advice: &str) -> Result<Client, CliError> {
    let nodes = ironbus_client::resolve(addr).map_err(ClientError::Io);
    let connected = nodes.and_then(|nodes| Client::connect_with(&nodes[..], config));
    connected.map_err(|error| {
        if !is_refused(&error) {
            return classify(addr, "connecting to", &error);
        }
        let advice = if config.credential.is_some() {
            "it does not accept this login"
        } else {
            advice
        };
        CliError::Internal(format!("connecting to broker at {addr}: {error}: {advice}"))
    })
}

/// The flags of a command that say how to log in, or the variables that stand for them.
#[derive(Clone, Debug, Default)]
pub(crate) struct LoginFlags {
    is_from_env: bool,
    token_file: Option<String>,
    user: Option<String>,
    password_file: Option<String>,
}

impl LoginFlags {
    /// Takes the flag at `i`, which is one of these three, with its value.
    pub(crate) fn take(&mut self, args: &[String], i: &mut usize) -> Result<(), CliError> {
        let flag = args[*i].as_str();
        let value = Some(take_value(flag, args, i)?);
        match flag {
            "--token-file" => self.token_file = value,
            "--user" => self.user = value,
            _ => self.password_file = value,
        }
        Ok(())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.token_file.is_none() && self.user.is_none() && self.password_file.is_none()
    }

    /// These flags or, if there are none, what `env` has instead. An empty variable is like none.
    pub(crate) fn or_from(self, env: impl Fn(&str) -> Option<String>) -> LoginFlags {
        if !self.is_empty() {
            return self;
        }
        let get = |name| env(name).filter(|value| !value.is_empty());
        LoginFlags {
            is_from_env: true,
            token_file: get(ENVIRONMENT.token),
            user: get(ENVIRONMENT.user),
            password_file: get(ENVIRONMENT.password),
        }
    }

    /// Whether the secret is read from stdin.
    pub(crate) fn takes_stdin(&self) -> bool {
        let is_stdin = |file: &Option<String>| file.as_deref() == Some("-");
        is_stdin(&self.token_file) || is_stdin(&self.password_file)
    }

    /// Reads the secret, and returns the login if these flags have one.
    pub(crate) fn read(&self) -> Result<Option<Login>, CliError> {
        let LoginFlags {
            is_from_env,
            token_file,
            user,
            password_file,
        } = self.clone();
        let names = if is_from_env { &ENVIRONMENT } else { &FLAGS };
        read(names, token_file, user, password_file)
    }
}

/// Puts a login together whose secret is in a file.
pub(crate) fn read(
    names: &Names,
    token_file: Option<String>,
    user: Option<String>,
    password_file: Option<String>,
) -> Result<Option<Login>, CliError> {
    let login = Login::new(names, token_file, user, password_file).map_err(CliError::Usage)?;
    Ok(match login {
        Some(Login::Token(file)) => Some(Login::Token(read_secret(names.token, &file)?)),
        Some(Login::Password { user, password }) => Some(Login::Password {
            user,
            password: read_secret(names.password, &password)?,
        }),
        None => None,
    })
}

/// Reads a secret from `file`, which only its owner may be able to read, or from stdin if it is `-`. The end of the line that
/// `echo` and most editors add is not a part of it. `name` says where the name of the file comes from.
fn read_secret(name: &str, file: &str) -> Result<String, CliError> {
    let mut secret = Vec::new();
    if file == "-" {
        std::io::stdin()
            .read_to_end(&mut secret)
            .map_err(|e| CliError::Usage(format!("cannot read stdin (`{name}`): {e}")))?;
    } else {
        #[cfg(unix)]
        crate::strict_mode_check_secret_file(file)?;
        secret = std::fs::read(file)
            .map_err(|e| CliError::Usage(format!("cannot read {file} (`{name}`): {e}")))?;
    }
    if secret.last() == Some(&b'\n') {
        secret.pop();
        if secret.last() == Some(&b'\r') {
            secret.pop();
        }
    }
    if secret.is_empty() {
        return Err(CliError::Usage(format!(
            "there is nothing in {file} (`{name}`)"
        )));
    }
    String::from_utf8(secret)
        .map_err(|_| CliError::Usage(format!("{file} (`{name}`) is not valid UTF-8")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flags(args: &[&str]) -> Result<LoginFlags, CliError> {
        let args: Vec<String> = args.iter().map(|arg| (*arg).to_string()).collect();
        let mut flags = LoginFlags::default();
        let mut i = 0;
        while i < args.len() {
            flags.take(&args, &mut i)?;
        }
        Ok(flags)
    }

    fn write_secret(dir: &std::path::Path, text: &str) -> String {
        let file = dir.join("secret");
        std::fs::write(&file, text).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&file, PermissionsExt::from_mode(0o600)).unwrap();
        }
        file.to_str().unwrap().to_string()
    }

    fn message<T: fmt::Debug>(result: Result<T, CliError>) -> String {
        match result {
            Err(CliError::Usage(message)) => message,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_login_has_all_of_its_parts_and_only_those() {
        let dir = tempfile::tempdir().unwrap();
        let file = &write_secret(dir.path(), "s3cret\n");
        let token = flags(&["--token-file", file]).unwrap();
        assert_eq!(token.read().unwrap(), Some(Login::Token("s3cret".into())));
        let password = flags(&["--password-file", file, "--user", "app"]).unwrap();
        let expected = Login::Password {
            user: "app".into(),
            password: "s3cret".into(),
        };
        assert_eq!(password.read().unwrap(), Some(expected));
        let none = flags(&[]).unwrap();
        assert!(none.is_empty());
        assert_eq!(none.read().unwrap(), None);

        let needs = |args: &[&str]| message(flags(args).unwrap().read());
        let user = needs(&["--user", "app"]);
        assert_eq!(user, "`--user` needs `--password-file`");
        let password = needs(&["--password-file", file]);
        assert_eq!(password, "`--password-file` needs `--user`");
        let both = "a login is either `--token-file` or `--user` with `--password-file`";
        assert_eq!(needs(&["--token-file", file, "--user", "app"]), both);
        assert_eq!(
            needs(&["--token-file", file, "--password-file", file]),
            both
        );
        assert!(flags(&["--user"]).is_err());
    }

    #[test]
    fn a_secret_is_one_line_that_nobody_else_can_read() {
        let dir = tempfile::tempdir().unwrap();
        for (text, expected) in [
            ("a b", "a b"),
            ("a\n", "a"),
            ("a\r\n", "a"),
            ("a\n\n", "a\n"),
        ] {
            let file = write_secret(dir.path(), text);
            assert_eq!(read_secret("--token-file", &file).unwrap(), expected);
        }
        for text in ["", "\n"] {
            let file = write_secret(dir.path(), text);
            let error = message(read_secret("--token-file", &file));
            assert_eq!(
                error,
                format!("there is nothing in {file} (`--token-file`)")
            );
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let file = write_secret(dir.path(), "a");
            std::fs::set_permissions(&file, PermissionsExt::from_mode(0o644)).unwrap();
            assert!(read_secret("--token-file", &file).is_err());
        }
    }

    #[test]
    fn the_environment_can_stand_for_the_flags() {
        let dir = tempfile::tempdir().unwrap();
        let file = write_secret(dir.path(), "s3cret");
        let read = |given: &[&str], variables: &[(&str, &str)]| {
            let env = |name: &str| {
                let variable = variables.iter().find(|variable| variable.0 == name);
                variable.map(|variable| variable.1.to_string())
            };
            flags(given).unwrap().or_from(env).read()
        };
        let token = Some(Login::Token("s3cret".into()));
        let password = |user: &str| {
            Some(Login::Password {
                user: user.into(),
                password: "s3cret".into(),
            })
        };
        let token_file = ("IRONBUS_TOKEN_FILE", file.as_str());
        let user = ("IRONBUS_USER", "app");
        let password_file = ("IRONBUS_PASSWORD_FILE", file.as_str());
        assert_eq!(read(&[], &[]).unwrap(), None);
        assert_eq!(read(&[], &[token_file]).unwrap(), token);
        assert_eq!(read(&[], &[user, password_file]).unwrap(), password("app"));
        assert_eq!(
            read(&[], &[token_file, ("IRONBUS_USER", "")]).unwrap(),
            token
        );
        let error = message(read(&[], &[user]));
        assert_eq!(error, "`IRONBUS_USER` needs `IRONBUS_PASSWORD_FILE`");

        // They are not mixed with flags.
        let given = ["--user", "ops", "--password-file", &file];
        assert_eq!(read(&given, &[token_file, user]).unwrap(), password("ops"));
        assert_eq!(read(&["--token-file", &file], &[user]).unwrap(), token);
        let error = message(read(&["--user", "ops"], &[password_file]));
        assert_eq!(error, "`--user` needs `--password-file`");
    }

    #[test]
    fn a_login_is_never_printed_with_its_secret() {
        for login in [
            Login::Token("s3cret".into()),
            Login::Password {
                user: "app".into(),
                password: "s3cret".into(),
            },
        ] {
            let text = format!("{login:?} {:?}", login.credential().unwrap());
            assert!(!text.contains("s3cret"), "{text}");
        }
        let long = Login::Password {
            user: "app".into(),
            password: "s3cret".repeat(20_000),
        };
        let error = message(long.credential());
        assert_eq!(error, "the user or the password is too long");
    }
}
