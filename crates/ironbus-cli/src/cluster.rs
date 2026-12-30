// SPDX-License-Identifier: MIT OR Apache-2.0
//! The settings of a broker that is a node of a cluster: `--cluster-id` and what belongs to it.

use std::collections::{BTreeMap, BTreeSet};

use ironbus_server::replicated::identity::{list, MOST_NODES};
use ironbus_storage::substrate::IoMode;

#[cfg(any(unix, test))]
use crate::TransportSecurityFlags;
use crate::{
    resolve_list, resolve_opt_number, resolve_opt_string, CliError, DurabilityLevelArg, EnvFn,
    ServeConfig, StorageArg,
};

/// What the flags say.
#[derive(Default)]
pub(crate) struct ClusterFlags {
    /// `--cluster-id`
    pub(crate) node: Option<u64>,
    /// `--cluster-peer`
    pub(crate) peers: Vec<String>,
    /// `--cluster-peer-client`
    pub(crate) peer_clients: Vec<String>,
    /// `--cluster-listen`
    pub(crate) listen: Option<String>,
    /// `--cluster-join`
    pub(crate) joins: bool,
}

/// A node and its cluster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ClusterConfig {
    /// The number of this node.
    pub(crate) node: u64,
    /// Where the nodes reach each other, as `host:port`. This one is there, too.
    pub(crate) nodes: BTreeMap<u64, String>,
    /// Where clients reach a node, as `host:port`. Without that, it is the host in `nodes`, and the port that the node itself says.
    pub(crate) client_addresses: BTreeMap<u64, String>,
    /// Where this node listens for the others, as `host:port`, if that is not its address in `nodes`.
    pub(crate) listen: Option<String>,
    /// Whether this one takes the place of a node that has lost its disk, if its own is empty.
    pub(crate) joins: bool,
}

fn usage<T>(text: String) -> Result<T, CliError> {
    Err(CliError::Usage(text))
}

/// Whether this is `<host>:<port>`.
fn is_address(address: &str) -> bool {
    let Some((host, port)) = address.rsplit_once(':') else {
        return false;
    };
    let has_port = port.parse::<u16>().is_ok_and(|port| port != 0);
    // An IPv6 address needs brackets, or nobody knows where it ends.
    let is_whole = !host.contains(':') || (host.starts_with('[') && host.ends_with(']'));
    has_port && !host.is_empty() && !host.contains(char::is_whitespace) && is_whole
}

/// Reads `<id>=<host>:<port>`.
fn parse(spec: &str) -> Option<(u64, &str)> {
    let (node, address) = spec.split_once('=')?;
    let node = node.parse().ok().filter(|node| *node != 0)?;
    is_address(address).then_some((node, address))
}

/// The addresses of a flag that can be given once for each node.
fn addresses(flag: &str, specs: &[String]) -> Result<BTreeMap<u64, String>, CliError> {
    let mut addresses = BTreeMap::new();
    for spec in specs {
        let Some((node, address)) = parse(spec) else {
            return usage(format!(
                "`{flag}` takes `<id>=<host>:<port>` with an id from 1 on, for example `1=10.0.0.1:7400`, and not `{spec}`"
            ));
        };
        if addresses.insert(node, address.to_owned()).is_some() {
            return usage(format!("`{flag}` has node {node} twice"));
        }
    }
    Ok(addresses)
}

impl ClusterFlags {
    /// With what the environment or the config file says for those that nobody has given. Only `--cluster-join` is not in either of them,
    /// because it is for one start.
    pub(crate) fn with_variables(self, env: &EnvFn<'_>) -> Result<Self, CliError> {
        Ok(Self {
            node: resolve_opt_number("--cluster-id", self.node, env)?,
            peers: resolve_list("--cluster-peer", self.peers, env),
            peer_clients: resolve_list("--cluster-peer-client", self.peer_clients, env),
            listen: resolve_opt_string("--cluster-listen", self.listen, env),
            joins: self.joins,
        })
    }

    /// The cluster that the flags stand for. There is none without them.
    pub(crate) fn resolve(&self) -> Result<Option<ClusterConfig>, CliError> {
        let Some(node) = self.node else {
            let flags = [
                ("--cluster-peer", !self.peers.is_empty()),
                ("--cluster-peer-client", !self.peer_clients.is_empty()),
                ("--cluster-listen", self.listen.is_some()),
                ("--cluster-join", self.joins),
            ];
            return match flags.iter().find(|(_, is_there)| *is_there) {
                None => Ok(None),
                Some((flag, _)) => usage(format!(
                    "`{flag}` needs `--cluster-id`, which says which node of the cluster this broker is"
                )),
            };
        };
        let nodes = addresses("--cluster-peer", &self.peers)?;
        if nodes.is_empty() {
            return usage(
                "`--cluster-id` needs `--cluster-peer <id>=<host>:<port>`, once for each node of the cluster, this \
                 one included"
                    .to_owned(),
            );
        }
        let numbers: Vec<u64> = nodes.keys().copied().collect();
        if !nodes.contains_key(&node) {
            return usage(format!(
                "this broker is node {node} (`--cluster-id`), but `--cluster-peer` only has the nodes {}",
                list(&numbers)
            ));
        }
        if nodes.len() > MOST_NODES {
            return usage(format!("a cluster has at most {MOST_NODES} nodes"));
        }
        let mut seen = BTreeSet::new();
        if let Some(twice) = nodes.values().find(|address| !seen.insert(*address)) {
            return usage(format!(
                "`--cluster-peer` has the address `{twice}` for two nodes"
            ));
        }
        let client_addresses = addresses("--cluster-peer-client", &self.peer_clients)?;
        if let Some(unknown) = client_addresses
            .keys()
            .find(|node| !nodes.contains_key(node))
        {
            return usage(format!(
                "`--cluster-peer-client` has node {unknown}, but `--cluster-peer` only has the nodes {}",
                list(&numbers)
            ));
        }
        if let Some(wrong) = self.listen.as_ref().filter(|address| !is_address(address)) {
            return usage(format!(
                "`--cluster-listen` needs `<host>:<port>`, got `{wrong}`"
            ));
        }
        Ok(Some(ClusterConfig {
            node,
            nodes,
            client_addresses,
            listen: self.listen.clone(),
            joins: self.joins,
        }))
    }
}

impl ClusterConfig {
    /// Where this node listens for the others, and the flag that says so.
    fn listens(&self) -> (&'static str, &str) {
        match &self.listen {
            Some(address) => ("--cluster-listen", address),
            None => (
                "--cluster-peer",
                self.nodes.get(&self.node).map_or("", String::as_str),
            ),
        }
    }

    /// Where this node listens for the others.
    pub(crate) fn listen_address(&self) -> &str {
        self.listens().1
    }

    /// The numbers of all nodes, for somebody who reads them.
    pub(crate) fn numbers(&self) -> String {
        list(&self.nodes.keys().copied().collect::<Vec<_>>())
    }

    /// What is odd about the size of the cluster.
    pub(crate) fn warning(&self) -> Option<String> {
        let nodes = self.nodes.len();
        if nodes % 2 == 1 {
            return None;
        }
        // More than a half of them has to be there.
        let spare = nodes / 2 - 1;
        Some(format!(
            "a cluster of {nodes} nodes goes on if {spare} of them {are} gone, and so does one of {less}: use an odd \
             number of nodes",
            are = if spare == 1 { "is" } else { "are" },
            less = nodes - 1,
        ))
    }

    /// Decides whether the port for the other nodes may be opened (#1067). Nothing encrypts what goes through it. So it takes
    /// `--insecure-plaintext-peers` if other hosts can reach it, also with a cluster secret.
    ///
    /// Programs on this host may reach it, unless clients need a login: then it would be a way around that, if the nodes do not have
    /// a secret.
    ///
    /// Returns whether the start has to warn about it.
    #[cfg(any(unix, test))]
    pub(crate) fn check_port(&self, transport: &TransportSecurityFlags) -> Result<bool, CliError> {
        let (flag, address) = self.listens();
        let is_public = !crate::is_loopback(flag, address)?;
        let has_secret = transport.cluster_secret_file.is_some();
        if !is_public && (has_secret || !transport.has_auth_identity()) {
            return Ok(false);
        }
        if transport.insecure_plaintext_peers {
            return Ok(true);
        }
        if is_public {
            return usage(format!(
                "refusing to start: this node listens for the others on `{address}`, which other hosts can reach, and \
                 nothing encrypts what the nodes say to each other. If a private network or a VPN protects it, pass \
                 --insecure-plaintext-peers. Set --cluster-secret-file as well: then the nodes only take what is \
                 signed with this secret. It does not encrypt anything, so it does not replace the flag. If all nodes \
                 run on this host, use a loopback address."
            ));
        }
        usage(format!(
            "refusing to start: clients need a login, but this node listens for the others on `{address}` without one, \
             so any program on this host could read and change all messages. Set --cluster-secret-file, or pass \
             --insecure-plaintext-peers to accept that."
        ))
    }
}

/// Refuses the settings that do not work in a cluster.
///
/// `has_links`: whether this broker also copies messages from or to other clusters.
pub(crate) fn check_settings(config: &ServeConfig, has_links: bool) -> Result<(), CliError> {
    let refused = [
        (
            config.storage == StorageArg::Memory,
            "`--storage memory`",
            "the nodes keep everything on their disks",
        ),
        (
            config.durability_level != DurabilityLevelArg::Sync,
            "every `--durability-level` but `sync`",
            "a message counts as stored when a majority of the nodes has it on the disk",
        ),
        (
            config.io_mode == IoMode::Direct,
            "`--io-mode direct`",
            "the nodes do not write whole blocks",
        ),
        (
            config.compact,
            "`--compact`",
            "nobody has tested that",
        ),
        (
            config.encryption_key.is_some(),
            "`--encryption-key-file`",
            "nobody has tested that",
        ),
        (
            config.ram_ceiling_bytes != 0,
            "`--ram-ceiling-bytes` (which `--profile edge-tiny` sets, too)",
            "it does not count what a node keeps in memory for the others. `--ram-ceiling-bytes 0` switches it off",
        ),
        (
            has_links,
            "a link to another cluster (`--mirror`, `--source`, `--leaf-hub`, `--leaf-hub-serve`, `--federate`)",
            "only one of the nodes would have what it copies",
        ),
    ];
    match refused.iter().find(|(is_wanted, ..)| *is_wanted) {
        None => Ok(()),
        Some((_, setting, reason)) => usage(format!(
            "a cluster (`--cluster-id`) does not work with {setting}: {reason}"
        )),
    }
}

/// Loads the secret of the cluster, if there is one.
///
/// # Errors
/// [`CliError::Usage`] if others have access to the file, or if it is too short.
#[cfg(unix)]
pub(crate) fn load_secret(
    transport: &TransportSecurityFlags,
    audit: Option<&ironbus_server::audit::AuditEmitter>,
) -> Result<Option<std::sync::Arc<ironbus_server::replicated::key::PeerKey>>, CliError> {
    /// Less than that can be guessed.
    const LEAST_BYTES: usize = 32;

    let Some(path) = &transport.cluster_secret_file else {
        return Ok(None);
    };
    crate::strict_mode_check_secret_file_audited(path, audit)?;
    let secret = match std::fs::read(path) {
        Ok(secret) => zeroize::Zeroizing::new(secret),
        Err(error) => {
            return usage(format!(
                "cannot read --cluster-secret-file `{path}`: {error}"
            ))
        }
    };
    if secret.len() < LEAST_BYTES {
        return usage(format!(
            "--cluster-secret-file `{path}` has only {} bytes, and it takes at least {LEAST_BYTES} random ones. \
             `head -c 32 /dev/urandom > <file>` makes them. All nodes need the same file.",
            secret.len()
        ));
    }
    let key = ironbus_server::replicated::key::PeerKey::from_secret_bytes(&secret);
    Ok(Some(std::sync::Arc::new(key)))
}

#[cfg(test)]
mod tests;
