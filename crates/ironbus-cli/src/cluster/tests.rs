// SPDX-License-Identifier: MIT OR Apache-2.0

use super::*;

/// The cluster that these flags stand for.
fn resolve(
    node: Option<u64>,
    peers: &[&str],
    peer_clients: &[&str],
) -> Result<Option<ClusterConfig>, String> {
    let owned = |specs: &[&str]| specs.iter().map(ToString::to_string).collect();
    let flags = ClusterFlags {
        node,
        peers: owned(peers),
        peer_clients: owned(peer_clients),
        ..Default::default()
    };
    flags.resolve().map_err(|error| match error {
        CliError::Usage(text) => text,
        other => panic!("{other:?}"),
    })
}

/// A cluster with this many nodes, of which this one is the first.
fn cluster(nodes: u64) -> ClusterConfig {
    let peers: Vec<String> = (1..=nodes)
        .map(|node| format!("{node}=10.0.0.{node}:7400"))
        .collect();
    let peers: Vec<&str> = peers.iter().map(String::as_str).collect();
    resolve(Some(1), &peers, &[]).unwrap().unwrap()
}

/// What `serve --check-only` says about these settings.
fn check(settings: &str) -> Result<(), String> {
    let common = "serve --check-only --addr 127.0.0.1:7777";
    let args: Vec<String> = format!("{common} {settings}")
        .split_whitespace()
        .map(ToOwned::to_owned)
        .collect();
    crate::run(&args, &mut Vec::new()).map_err(|error| match error {
        CliError::Usage(text) => text,
        other => panic!("{settings}: {other:?}"),
    })
}

#[test]
fn the_flags_say_who_belongs_to_the_cluster() {
    assert_eq!(resolve(None, &[], &[]), Ok(None));
    let config = resolve(
        Some(2),
        &[
            "2=broker-2.example:7400",
            "10=[::1]:7401",
            "1=10.0.0.1:7400",
        ],
        &["1=broker.example:7777"],
    );
    let config = config.unwrap().unwrap();
    assert_eq!(config.node, 2);
    assert_eq!(config.listen_address(), "broker-2.example:7400");
    assert_eq!(config.numbers(), "1, 2, 10");
    assert_eq!(config.nodes[&1], "10.0.0.1:7400");
    assert_eq!(config.nodes[&10], "[::1]:7401");
    assert_eq!(config.client_addresses.len(), 1);
    assert_eq!(config.client_addresses[&1], "broker.example:7777");
}

#[test]
fn flags_that_do_not_make_a_cluster_are_refused() {
    let one = &["1=10.0.0.1:7400"][..];
    let many: Vec<String> = (1..=32).map(|node| format!("{node}=h{node}:1")).collect();
    let many: Vec<&str> = many.iter().map(String::as_str).collect();
    for (node, peers, clients, expected) in [
        (None, one, &[][..], "`--cluster-peer` needs `--cluster-id`"),
        (
            None,
            &[],
            one,
            "`--cluster-peer-client` needs `--cluster-id`",
        ),
        (Some(1), &[], &[], "`--cluster-id` needs `--cluster-peer"),
        (Some(1), &[], one, "`--cluster-id` needs `--cluster-peer"),
        (
            Some(2),
            one,
            &[],
            "is node 2 (`--cluster-id`), but `--cluster-peer` only has the nodes 1",
        ),
        (Some(0), one, &[], "is node 0"),
        (Some(1), &many, &[], "at most 31 nodes"),
        (
            Some(1),
            &["1=a:1", "2=b:1", "1=c:1"],
            &[],
            "`--cluster-peer` has node 1 twice",
        ),
        (
            Some(1),
            &["1=a:1", "2=a:1"],
            &[],
            "the address `a:1` for two nodes",
        ),
        (
            Some(1),
            one,
            &["1=a:1", "1=b:1"],
            "`--cluster-peer-client` has node 1 twice",
        ),
        (
            Some(1),
            one,
            &["2=a:1"],
            "`--cluster-peer-client` has node 2",
        ),
        (Some(1), one, &["1=a"], "`--cluster-peer-client` takes"),
    ] {
        let error = resolve(node, peers, clients).unwrap_err();
        assert!(error.contains(expected), "{expected}: {error}");
    }
    for wrong in [
        "",
        "1",
        "1=",
        "1=a",
        "1=a:",
        "1=:1",
        "=a:1",
        "one=a:1",
        "-1=a:1",
        "0=a:1",
        "1=a:0",
        "1=a:65536",
        "1=a:http",
        "1=a b:1",
        "1=::1",
        "1=[::1:1",
    ] {
        let error = resolve(Some(1), &[wrong], &[]).unwrap_err();
        assert!(error.contains(&format!("and not `{wrong}`")), "{error}");
        assert!(error.contains("`<id>=<host>:<port>`"), "{error}");
    }
}

/// Without a cluster, there is nothing to join.
#[test]
fn a_new_node_says_so_with_a_flag() {
    let error = check("--data-dir /never-created --cluster-join").unwrap_err();
    assert!(
        error.contains("`--cluster-join` needs `--cluster-id`"),
        "{error}"
    );
    let node = "--data-dir /never-created --cluster-id 1 --cluster-peer 1=127.0.0.1:7400";
    for (flag, joins) in [("", false), ("--cluster-join", true)] {
        let args: Vec<String> = format!("{node} {flag}")
            .split_whitespace()
            .map(ToOwned::to_owned)
            .collect();
        let parsed = crate::parse_serve_flags(&args).unwrap();
        assert_eq!(parsed.cluster.unwrap().joins, joins);
        check(&format!("{node} {flag}")).unwrap();
    }
}

/// In a container, the address that the others know is one of the computer around it.
#[test]
fn a_node_can_listen_on_another_address() {
    let settings = "--data-dir /never-created --insecure-plaintext-peers --cluster-listen";
    let node = "--cluster-id 1 --cluster-peer 1=broker-1.example:7400";
    // Nobody has to find out what the name stands for.
    check(&format!("{settings} 0.0.0.0:7400 {node}")).unwrap();
    for (rest, expected) in [
        ("0.0.0.0:7400", "`--cluster-listen` needs `--cluster-id`"),
        (
            &*format!("0.0.0.0 {node}"),
            "`--cluster-listen` needs `<host>:<port>`, got `0.0.0.0`",
        ),
        (
            &format!("0.0.0.0:0 {node}"),
            "`--cluster-listen` needs `<host>:<port>`, got `0.0.0.0:0`",
        ),
    ] {
        let error = check(&format!("{settings} {rest}")).unwrap_err();
        assert!(error.contains(expected), "{error}");
    }
    // It counts who can reach this port, and not what is in front of it.
    for (peer, listen, is_public) in [
        ("broker-1.example:7400", "127.0.0.1:7400", false),
        ("127.0.0.1:7400", "0.0.0.0:7400", true),
    ] {
        let mut config = resolve(Some(1), &[&format!("1={peer}")], &[])
            .unwrap()
            .unwrap();
        config.listen = Some(listen.to_string());
        let decide = |consent| {
            config.check_port(&TransportSecurityFlags {
                insecure_plaintext_peers: consent,
                ..Default::default()
            })
        };
        assert_eq!(decide(true).unwrap(), is_public);
        let without = decide(false);
        assert_eq!(without.is_err(), is_public, "{without:?}");
        if let Err(error) = without {
            assert!(error.to_string().contains(listen), "{error}");
        }
    }
}

/// The dry run refuses what a start would refuse.
#[test]
fn settings_that_do_not_work_in_a_cluster_are_refused() {
    let nodes = "--cluster-id 1 --cluster-peer 1=127.0.0.1:7400 --cluster-peer 2=127.0.0.1:7401 \
                 --cluster-peer 3=127.0.0.1:7402 --cluster-peer-client 1=127.0.0.1:7777";
    let disk = "--data-dir /never-created";
    check(&format!("{disk} {nodes}")).unwrap();
    let profile = format!("{disk} --profile edge-tiny");
    check(&format!("{profile} --ram-ceiling-bytes 0 {nodes}")).unwrap();
    // This only counts if no other node has good files.
    check(&format!("{disk} --damaged-segments accept {nodes}")).unwrap();
    for (settings, expected) in [
        (
            "--storage memory --ephemeral-loss-ack --max-total-bytes 1000000",
            "`--storage memory`",
        ),
        ("--durability-level interval", "`--durability-level`"),
        (
            "--durability-level async --async-loss-ack",
            "`--durability-level`",
        ),
        ("--io-mode direct", "`--io-mode direct`"),
        ("--compact", "`--compact`"),
        ("--profile edge-tiny", "`--ram-ceiling-bytes`"),
        ("--mirror copy=10.0.0.9:7779/orders", "`--mirror`"),
        ("--source copy=10.0.0.9:7779/orders", "`--source`"),
        (
            "--leaf-hub 10.0.0.9:7779 --leaf-mirror copy=orders",
            "`--leaf-hub`",
        ),
        ("--leaf-hub-serve inbox", "`--leaf-hub-serve`"),
        (
            "--gateway-domain here --federate orders=@here/orders",
            "`--federate`",
        ),
    ] {
        let place = if settings.contains("memory") {
            ""
        } else {
            disk
        };
        check(&format!("{place} {settings}")).unwrap();
        let error = check(&format!("{place} {settings} {nodes}")).unwrap_err();
        let begin = "a cluster (`--cluster-id`) does not work with ";
        assert!(error.starts_with(begin), "{settings}: {error}");
        assert!(error.contains(expected), "{settings}: {error}");
    }
}

#[test]
fn an_even_number_of_nodes_is_worth_a_warning() {
    for nodes in [1, 3, 5, 31] {
        assert_eq!(cluster(nodes).warning(), None);
    }
    let warning = |nodes| cluster(nodes).warning().unwrap();
    let two = "a cluster of 2 nodes goes on if 0 of them are gone, and so does one of 1";
    assert!(warning(2).starts_with(two), "{}", warning(2));
    let four = "a cluster of 4 nodes goes on if 1 of them is gone, and so does one of 3";
    assert!(warning(4).starts_with(four), "{}", warning(4));
}

/// Nothing encrypts what goes through this port. And without a secret it has no login either.
#[test]
fn the_port_for_the_other_nodes_needs_consent_where_it_lets_in_too_many() {
    let decide = |address: &str, login: [Option<&str>; 2], secret: Option<&str>, consent| {
        let config = resolve(Some(1), &[&format!("1={address}")], &[]);
        let [table, certificates] = login;
        let transport = TransportSecurityFlags {
            auth_config: table.map(ToOwned::to_owned),
            tls_client_ca: certificates.map(ToOwned::to_owned),
            cluster_secret_file: secret.map(ToOwned::to_owned),
            insecure_plaintext_peers: consent,
            // This one is only for the port for clients.
            insecure_plaintext_wire: true,
            ..Default::default()
        };
        let decision = config.unwrap().unwrap().check_port(&transport);
        decision.map_err(|error| error.to_string())
    };
    let (nobody, secret) = ([None, None], Some("/cluster.secret"));
    let logins = [[Some("/auth.toml"), None], [None, Some("/ca.pem")]];
    let names_the_ways_out = |text: &str, address: &str| {
        for part in [
            address,
            "--cluster-secret-file",
            "--insecure-plaintext-peers",
        ] {
            assert!(text.contains(part), "{part}: {text}");
        }
    };
    for address in ["127.0.0.1:7400", "127.0.0.9:7400", "[::1]:7400"] {
        for consent in [false, true] {
            // Only programs on this host can reach it, and they need no login elsewhere either.
            assert_eq!(decide(address, nobody, None, consent), Ok(false));
            for login in logins {
                assert_eq!(decide(address, login, secret, consent), Ok(false));
            }
        }
        for login in logins {
            let error = decide(address, login, None, false).unwrap_err();
            assert!(error.contains("clients need a login"), "{error}");
            names_the_ways_out(&error, address);
            assert_eq!(decide(address, login, None, true), Ok(true));
        }
    }
    for address in ["0.0.0.0:7400", "[::]:7400", "203.0.113.5:7400"] {
        for login in [nobody, logins[0], logins[1]] {
            for secret in [None, secret] {
                let error = decide(address, login, secret, false).unwrap_err();
                assert!(error.contains("other hosts can reach"), "{error}");
                names_the_ways_out(&error, address);
                assert_eq!(decide(address, login, secret, true), Ok(true));
            }
        }
    }
}

#[cfg(unix)]
#[test]
fn the_secret_comes_from_a_file_that_nobody_else_can_read() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name).display().to_string();
    let file = |name: &str, bytes: &[u8], mode| {
        std::fs::write(path(name), bytes).unwrap();
        let mode = std::fs::Permissions::from_mode(mode);
        std::fs::set_permissions(path(name), mode).unwrap();
        path(name)
    };
    let load = |file: Option<String>| {
        let transport = TransportSecurityFlags {
            cluster_secret_file: file,
            ..Default::default()
        };
        let secret = load_secret(&transport, None);
        secret.map_err(|error| error.to_string())
    };
    assert!(load(None).unwrap().is_none());
    assert!(load(Some(file("good", &[7; 32], 0o600))).unwrap().is_some());
    for (secret, expected) in [
        (file("short", &[7; 31], 0o600), "31 bytes"),
        (file("open", &[7; 32], 0o644), "644"),
        (path("missing"), "missing"),
    ] {
        let error = load(Some(secret.clone())).unwrap_err();
        assert!(error.contains(expected), "{error}");
        // The dry run says the same, but only if there is a cluster.
        let settings = format!("--data-dir /never-created --cluster-secret-file {secret}");
        check(&settings).unwrap();
        let nodes = "--cluster-id 1 --cluster-peer 1=127.0.0.1:7400";
        assert_eq!(check(&format!("{settings} {nodes}")), Err(error));
    }
}
