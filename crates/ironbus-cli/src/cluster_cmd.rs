// SPDX-License-Identifier: MIT OR Apache-2.0
//! `ironbus cluster remove`: takes a broker out of its cluster for good.

use std::io::Write;

use ironbus_client::{ClientError, ServerErrorCode};

use crate::login::LoginFlags;
use crate::{classify, connect, context, take_value, CliError, DEFAULT_ADDR};

/// Runs `cluster`.
///
/// # Errors
/// [`CliError::Usage`] for a wrong argument. The others are those of the subcommand.
pub(crate) fn run_cluster(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    match args.split_first() {
        Some((sub, rest)) if sub == "remove" => run_remove(rest, out),
        Some((sub, _)) => usage(format!("unknown subcommand `cluster {sub}`")),
        None => usage("cluster needs a subcommand (remove)".to_owned()),
    }
}

fn usage<T>(text: String) -> Result<T, CliError> {
    Err(CliError::Usage(text))
}

/// The broker that serves the clients asks the others to agree. So this needs a connection to that one, and finds it by itself.
fn run_remove(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut addr = None;
    let mut login = LoginFlags::default();
    let mut broker = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => addr = Some(take_value("--addr", args, &mut i)?),
            "--token-file" | "--user" | "--password-file" => login.take(args, &mut i)?,
            flag if flag.starts_with("--") => {
                return usage(format!("unknown flag `{flag}` for cluster remove"));
            }
            number => {
                let Some(number) = number.parse().ok().filter(|number| *number > 0_u64) else {
                    return usage(format!("`{number}` is not the number of a broker"));
                };
                if broker.replace(number).is_some() {
                    return usage("cluster remove takes the number of one broker".to_owned());
                }
                i += 1;
            }
        }
    }
    let Some(broker) = broker else {
        return usage("cluster remove needs the number of the broker".to_owned());
    };
    let addr = context::resolve_addr(addr.as_deref(), DEFAULT_ADDR)?;
    match connect(&addr, &login)?.remove_node(broker) {
        Ok(()) => {}
        Err(ClientError::Server(error))
            if error.code() == Some(ServerErrorCode::CannotRemoveNode) =>
        {
            return usage(format!("cannot remove broker {broker}: {}", error.message));
        }
        Err(error) => {
            let doing = format!("removing broker {broker} through the");
            return Err(classify(&addr, &doing, &error));
        }
    }
    writeln!(
        out,
        "broker {broker} does not belong to the cluster now, and the others do not need it or its files any more. Stop it if it is still \
         running. When the others are started the next time, they do not need its --cluster-peer."
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::{run, CliError};

    #[test]
    fn a_wrong_command_is_refused() {
        for (command, text) in [
            ("cluster", "needs a subcommand"),
            ("cluster leave 3", "unknown subcommand `cluster leave`"),
            ("cluster remove", "needs the number of the broker"),
            ("cluster remove three", "`three` is not the number"),
            ("cluster remove 0", "`0` is not the number"),
            ("cluster remove 3 4", "takes the number of one broker"),
            ("cluster remove 3 --force", "unknown flag `--force`"),
            ("cluster remove 3 --addr", "--addr"),
        ] {
            let args: Vec<String> = command.split(' ').map(str::to_owned).collect();
            match run(&args, &mut Vec::new()) {
                Err(CliError::Usage(error)) => assert!(error.contains(text), "{command}: {error}"),
                other => panic!("{command}: {other:?}"),
            }
        }
    }
}
