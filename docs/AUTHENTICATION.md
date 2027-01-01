# IronBus connection-scoped authentication and the three-scope authorization model

**Status (updated #631, V2-M7): IMPLEMENTED.** The connection-scoped
authentication and three-scope authorization model in this document is now wired
into the broker. On an auth-required broker (an `--auth-config` identity table or
an mTLS client-CA is configured) the `Connect` handshake authenticates against the
identity table, the resolved scope set is pinned to the connection for its
lifetime, and every scope-gated verb is checked against it with NO implication
between scopes (`admin` does NOT grant `publish` or `subscribe`); every failure is
the single uniform "Authorization Violation" with no oracle. Bearer (SHA-256 +
constant-time compare) and username/password (Argon2id) verify on audited
pure-Rust RustCrypto primitives. The credential rides an additive, backward-
compatible section of the `Connect` body, so a no-auth (loopback-dev) broker is
byte-for-byte unchanged. The mTLS mechanism's SAN-to-identity mapping is
implemented and enforced. It needs a build with the `tls` feature and
`--tls-client-ca` ([TRANSPORT.md](TRANSPORT.md) section 1); without a verified
certificate, an mTLS-mechanism connect fails closed, never a default-scope grant.
With `--tls-client-ca` but no `--auth-config`, there are no identities, and every
client with a certificate of that CA may do everything. The fail-closed bind
invariant (a non-loopback bind requires an auth identity, and TLS or
`--insecure-plaintext-wire`, validated pre-listen) ships with this. The honest posture is recorded in
[THREAT_MODEL.md](THREAT_MODEL.md). This spec is tracked by #106/#631 and is the
core auth contract every verb is gated by; it is the child of the security epic
#18 and the sibling of the TLS spec (#107), the at-rest encryption spec (#108),
and the secret-handling spec (#109).

Where this spec constrains an existing surface it cites the issue that owns it: the
#11 CONNECT handshake (the wire frames it extends), the #14 configuration system
(the keys it adds), and the #15 diagnostics surface (the commands it gates). It
never claims those surfaces already carry auth; they do not.

This document is the authority for the auth contract. The README "Secure by
default" bullets and the THREAT_MODEL security-controls table are summaries that
point here; where they differ, this document is canonical.

---

## Scope of v1

IronBus v1 specifies exactly **three** authentication mechanisms and exactly
**three** authorization scopes. Nothing else is in scope for v1.

- **Three mechanisms:** bearer token, username and password, and mTLS. NATS-style
  nkey and JWT account authentication is deliberately out of scope for v1. It is
  deferred, not flagged behind an option; the wire and config simply do not offer
  it, so an operator cannot select a mechanism that does not exist.
- **Three scopes:** `publish`, `subscribe`, `admin`. Each is granted explicitly per
  identity. **No scope implies another.** In particular `admin` does NOT imply
  `publish` or `subscribe`.

Authentication answers "who is this connection". Authorization answers "what may
this identity do". They are separate steps: a connection that authenticates
successfully but holds no scope for the verb it attempts is rejected exactly the
same way as a connection that fails authentication (see
[The uniform Authorization Violation](#the-uniform-authorization-violation)).

---

## Connection-scoped authentication

Authentication is established **once**, in the #11 CONNECT handshake, and is
**bound to the connection for its entire lifetime.** There is no re-authentication
verb, no credential refresh on the wire, and no way to change identity or scope on
a live connection. To assume a different identity, a client opens a new connection.

This is the MQTT session-scoped lesson stated as an invariant: the identity and the
authorized scope set are pinned at connect time and never consulted from
mutable per-message state thereafter. A verb is authorized against the connection's
pinned scope set, never against anything the client sends in the verb frame, so a
client cannot escalate by asserting a scope or identity in a later frame.

### Handshake placement (constrains #11)

Today the `Connect` frame (tag 1) and the `Info` reply (tag 2) carry **empty
bodies** (see [CONTRACTS.md](CONTRACTS.md), "FrameType tags", and
[COMPATIBILITY.md](COMPATIBILITY.md)). This spec gives `Connect` a body that
carries the credential and gives the server an authenticated/anonymous decision
before any other verb is accepted. The exact byte layout of the populated
`Connect`/`Info` bodies is a wire-format change owned by #11 and is frozen there,
not here; this document specifies the **semantics** the bytes must encode, not the
offsets.

The handshake sequence this spec requires:

1. The transport is established. On a non-loopback bind that means TLS 1.3 is
   already negotiated (#107), unless the operator has said with
   `--insecure-plaintext-wire` that something else encrypts the connection. The mTLS mechanism is part of that TLS handshake (see
   [mTLS](#mtls-san-based-identity)); the other two mechanisms present their
   credential in the `Connect` body inside the established TLS session.
2. The client sends `Connect` carrying its mechanism selector and credential
   material (for bearer token and username/password) or nothing beyond the selector
   (for mTLS, where the credential is the peer certificate already presented at the
   TLS layer).
3. The server authenticates the credential, resolves the connection to a single
   configured **identity**, and pins that identity's **scope set** to the
   connection.
4. On success the server replies `Info`. On any failure (unknown mechanism, bad
   credential, a verifying mTLS cert that matches no configured identity) the server
   replies with the single uniform `Err` "Authorization Violation" (tag 12) and
   closes the connection. There is no partial-auth state and no anonymous fallback
   on a configured-auth broker.

A connection that has not completed a successful `Connect` may send nothing but
`Connect`; any other verb before a successful handshake is an Authorization
Violation. This matches the existing dispatch rule that a verb sent before
`connected` is refused, tightened so that "connected" now means "authenticated".

---

## The three authentication mechanisms

### Bearer token

A bearer token is a high-entropy opaque secret presented in the `Connect` body. The
holder of the token is the identity; possession is proof.

- **Entropy.** A token MUST be at least 256 bits (32 bytes) of cryptographically
  random data. The broker does not mint tokens; the operator generates them out of
  band and configures their hashes (see [Rotation](#additive-credential-set-rotation)).
- **Storage.** The broker stores **only the SHA-256 of the token**, never the token
  itself. The configured value (#14 key, below) is the hex SHA-256 digest. A leaked
  config file therefore leaks digests, not usable tokens.
- **Comparison.** Verification hashes the presented token with SHA-256 and compares
  the digest to each configured digest using a **constant-time comparison** (a fixed
  32-byte compare that does not short-circuit on the first differing byte). This is
  mandatory: a byte-by-byte early-exit compare is a timing oracle that leaks the
  digest prefix and is a defect, not an option.
- **No reversible storage and no plaintext at rest.** Because only the digest is
  stored and the compare is over digests, the broker never holds a token in a form
  an attacker reading the config could replay.

SHA-256 (not a slow KDF) is correct here precisely because the token is full-entropy
random: there is no low-entropy secret to grind, so a password hash would add cost
with no security benefit. Username/password is the opposite case (below).

### Username and password

A human-memorable, therefore low-entropy, credential: a username string plus a
password presented in the `Connect` body.

- **Hashing.** The broker stores an **Argon2id** hash of each password, never the
  password. The edge profile parameters are **m = 19 MiB (memory cost), t = 2
  (iterations / time cost), p = 1 (parallelism)**. These are the OWASP-recommended
  Argon2id minimum and are chosen to be survivable on a small edge device while
  still making an offline guessing attack expensive. The salt is per-credential and
  stored in the standard PHC-string encoding alongside the hash, so the configured
  value is a self-describing Argon2id PHC string (it carries its own m, t, p, and
  salt).
- **Verification.** On `Connect`, the broker derives the Argon2id hash of the
  presented password using the parameters and salt encoded in the stored PHC string
  and compares. The verification itself is constant-time with respect to the stored
  hash bytes.
- **Why Argon2id and not SHA-256 here.** A password is low-entropy and guessable; a
  fast hash (SHA-256) would let an attacker who obtains the config grind billions of
  guesses per second. Argon2id's memory hardness makes that grinding expensive even
  on a GPU. The token case is reversed (full entropy, so a fast hash is correct):
  the mechanism dictates the hash, never operator preference.

### mTLS (SAN-based identity)

Mutual TLS: the client presents a certificate during the TLS 1.3 handshake (#107),
the broker verifies the chain to a configured trust anchor (CA), and the
**certificate's identity selects the configured scope set.**

- **Chain verification first.** The certificate MUST verify to a configured CA. A
  cert that does not chain-verify is rejected at the TLS layer; it never reaches
  identity resolution.
- **Identity is the SAN, by a fixed rule.** The identity is taken from the Subject
  Alternative Name extension using this exact precedence:
  1. the **first URI SAN**, if any URI SAN is present;
  2. otherwise the **first DNS SAN**.
- **CN is excluded.** The certificate **Common Name is NEVER used** as an identity,
  not even as a fallback when no SAN is present. CN-as-identity is a well-known
  source of impersonation bugs (CN is unstructured and was never meant to be an
  authorization principal). A certificate that verifies but carries no URI SAN and
  no DNS SAN has no usable identity and is rejected.
- **No default scope for a verifying cert.** A certificate that chain-verifies but
  whose resolved SAN identity matches **no configured identity** is **REJECTED**, not
  granted a default or empty scope and not allowed to connect anonymously. This is
  the load-bearing rule that closes the authz-bypass where "the cert verified, so let
  it in with some baseline access". Verification proves the cert is trusted; it does
  NOT prove the holder is authorized. Only an explicit SAN-to-identity match in the
  configured identity table grants any scope.

The SAN-to-identity match is exact-string against the configured identity name.
There is no wildcard, regex, or substring matching of SANs in v1.

---

## The three authorization scopes

Authorization is exactly three scopes, granted explicitly per identity. The scope
set pinned at connect time is the complete authority of the connection.

| Scope | Grants | Does NOT grant |
| --- | --- | --- |
| `publish` | Produce records (the `Pub` verb). | Consuming, acking, or any admin action. |
| `subscribe` | Subscribe and consume: `Sub`, `Unsub`, `Flow`, and the full ack vocabulary (`Ack`/`Nack`/`Term`/`Progress`, all carried as the `Ack` frame's op). | Producing, or any admin action. |
| `admin` | The admin-gated verbs and diagnostics (below). | Producing or consuming. **`admin` does NOT imply `publish` or `subscribe`.** |

**No scope implies another.** An identity that should both produce and consume is
granted `publish` and `subscribe` explicitly. An operator identity that should also
administer is granted all three. There is no "superuser" bit and no implication
chain; `admin` is the narrowest possible grant for administration, deliberately so,
to keep the blast radius of a leaked admin credential to administration alone.

### Verb-to-scope mapping (constrains the #11 verb set)

The frozen #11 verb set (see [CONTRACTS.md](CONTRACTS.md), "FrameType tags") maps to
scopes as follows. Server-to-client frames (`Info`, `Pong`, `Deliver`, `PubAck`,
`AckStatus`, `FlowEnd`, `DeadLetter`, `Truncated`, `Err`, `Ok`) are responses, not
client requests, so they are not scope-gated (`Pong` is the server reply to a
client `Ping`).

| Client verb (tag) | Required scope |
| --- | --- |
| `Connect` (1) | none (it IS the authentication step) |
| `Ping` (3) | none (liveness; carries no data and exposes no state) |
| `Pub` (5) | `publish` |
| `Sub` (6) | `subscribe` |
| `Unsub` (7) | `subscribe` |
| `Ack` (8), including the Nack/Term/Progress ops | `subscribe` |
| `Flow` (10) | `subscribe` |

The requests that came later:

| Requests (tags) | Required scope |
| --- | --- |
| `PubTo` (30), `PubSubject` (35), `TxnPrepare` (44), `TxnCommit` (45), `TxnRollback` (46), `TxnCheckResult` (48), `TxnListen` (49) | `publish` |
| `CumulativeAck` (19), `Fetch` (23), `StreamFetch` (24), `StreamCommit` (25), `SubTo` (31), `SubSubject` (36) | `subscribe` |
| `StreamInfo` (29) | `subscribe`, `publish` or `admin` |
| `StreamDeclare` (28), `BindSubject` (34), `PauseGroup` (52), `UnbindSubject` (53) | `admin`. To bind `_INBOX.>` to the stream `_INBOX`, `subscribe` is enough: that is where replies go ([Request and reply](CLIENT_SDKS.md#request-and-reply-rust)) |
| `RemoveNode` (54) | `admin`, and only for a user without a tenant, because the brokers of a [cluster](CLUSTER.md#removing-a-broker) are there for all tenants |

A verb whose pinned scope set lacks the required scope is an Authorization
Violation, indistinguishable on the wire from an authentication failure.

### The admin-gated verb and diagnostic list

`admin` gates **anything that exposes stored data or mutates retention, identities,
or consumer state.** No produce/consume path is in the admin set, and no admin
action is reachable from `publish` or `subscribe`.

**The HTTP port (`serve --health-addr`) is not covered yet: it has no login for
anybody, also if clients of the broker need one.** Whoever reaches it can read
`/metrics`, which names streams and groups, and the read-only `/admin` snapshot if
`serve --enable-admin` turns it on (#99, #105). So the broker refuses to open this port
where other hosts can reach it, unless `--health-allow-public` accepts that. To let
others in, put a proxy with a login in front of it.

This spec is to bring `/admin`, and the larger #15 / #136 diagnostic command tree, under
the `admin` scope. The following require `admin`, or will once they can be reached over a
connection:

- **Stored-data introspection.** The read-only `/admin` operational snapshot
  (durable head, cursors, lag, per-group state, DLQ depth, the config echo). It
  exposes stored offsets and operational state, so it belongs behind `admin`. The liveness
  probes `GET /healthz` and `GET /readyz` carry no stored data and stay ungated; the
  `GET /metrics` exposure decision is owned by #107 (the endpoint hardening issue)
  and is cross-referenced, not redefined here.
- **DLQ and stored-record inspection over the wire.** Any future verb or #15/#136
  diagnostic that reads stored records or the dead-letter sink to a client (the
  online analogues of the offline `peek`/`dump`/`dump --dlq` readers) requires
  `admin`, because it discloses message contents and metadata that `subscribe`'s
  normal delivery flow would not otherwise reveal out of order.
- **Mutating admin actions.** Consumer-cursor reset, DLQ redrive, and force-reap
  (the mutating-admin surface deferred to #299) require `admin`. These mutate
  retention and consumer state.
- **Identity and credential management, if ever exposed online.** Any future verb
  that lists, adds, or removes identities or credential hashes requires `admin`.
  (v1 rotation is config-and-deploy, not an online verb; see below.)

The **offline** CLI readers (`peek`, `dump`, `dlq peek`) read the data directory
directly with the broker stopped (#15, #136); they are governed by filesystem
permissions, not by a connection scope, because there is no connection. This spec
does not change that. It governs only what is reachable over an authenticated
connection or the embedded HTTP server.

---

## Additive credential-set rotation

Credential validity is an **additive set**, not a single value with an expiry
clock. There is **no server-side expiry timer** and no credential-lifetime field on
the wire or in config.

- Each mechanism's configured credential is a **list**, not a scalar: a list of
  bearer-token SHA-256 digests per identity, a list of Argon2id PHC strings per
  username, a list of accepted SAN identities. A presented credential authenticates
  if it matches **any** member of the relevant set.
- **Rotation is two deploys, with no clock dependence:**
  1. Add the new credential to the set and deploy. Both old and new are now valid.
     Clients migrate to the new credential at their own pace.
  2. Once every client uses the new credential, remove the old one from the set and
     deploy. The old credential is now rejected.
- **Revocation of a leaked credential** is the second deploy run immediately: add the
  replacement (if the identity is still needed), then remove the leaked entry. The
  containment is purely set-membership; it does not wait for any timer to lapse, and
  it is deterministic (the credential is rejected the instant the deploy lands, not
  "eventually").

This is the deliberate v1 trade: no expiry timer means no surprise mass-expiry
outage on an edge fleet with skewed clocks, and no dependence on a correct wall
clock for a security property (in the same clock-seam spirit as invariant I6,
where ordering never consults the wall clock; see [INVARIANTS.md](INVARIANTS.md), I6).
Short-lived / auto-expiring credentials (and any nkey/JWT lifetime semantics) are
explicitly out of v1 scope and are the natural follow-up if a time-bounded
credential is later required.

---

## The uniform Authorization Violation

Every authentication and authorization failure produces **one** on-the-wire result:
the `Err` frame (tag 12) carrying a single fixed message, **"Authorization
Violation"**, followed by the broker closing the connection. The `Err` body is a
plain UTF-8 message with no numeric code (see [CONTRACTS.md](CONTRACTS.md), "Error"),
which fits this design exactly: there is no code field to leak a sub-reason.

The following all map to the identical response, with **no oracle** distinguishing
them:

- an unknown or unsupported authentication mechanism;
- a bad bearer token (no digest match);
- a bad username or password (no Argon2id match, including an unknown username);
- an mTLS cert that verifies but matches no configured identity;
- a successfully authenticated connection attempting a verb its pinned scope set
  does not grant.

The reasons this is uniform:

- **No bad-credential vs insufficient-scope oracle.** If "wrong password" and "valid
  password, wrong scope" returned different errors, an attacker could confirm a valid
  credential by probing a verb. The uniform error denies that signal.
- **No username-enumeration oracle.** "Unknown username" and "known username, wrong
  password" are the same response, so an attacker cannot enumerate valid usernames.
- **No timing oracle.** Combined with the constant-time token compare and the
  constant-time Argon2id verification, the failure path does not leak which check
  failed through its response content, its error code (there is none), or its timing.

The broker MAY record the distinct internal reason in its own audit log for the
operator (the audit-event surface is owned by #109); the distinction never crosses
the wire to the client.

---

## Failure considerations and the two sharp risks

This design is shaped around the two specific failures the auth contract must not
have, called out in #106:

1. **A timing oracle in bearer-token comparison.** Mitigated by the mandatory
   constant-time 32-byte digest compare and the uniform Authorization Violation, so
   neither the compare's timing nor the response content reveals the stored digest.
2. **An authz bypass where a verifying cert gets a default scope.** Mitigated by
   requiring an explicit SAN-to-identity match: chain verification grants no scope,
   only an exact match in the configured identity table does, and a verifying cert
   with no match is rejected outright.

A leaked credential is contained by the additive set with no clock dependence: the
operator adds the replacement, deploys, then removes the leaked entry and deploys,
and the leaked credential is rejected the instant the second deploy lands.

---

## Configuration surface (constrains #14)

The credential and scope configuration is owned by the configuration system; this
spec states the keys it must provide and their semantics. These are **implemented**
(#631; minted and managed via the `ironbus passwd` tool and the `--auth-config`
identity table). The mTLS trust anchor needs a build with the `tls` feature (#766).

- An **identity table**: a set of named identities, each with an explicit scope set
  drawn from `{publish, subscribe, admin}` and a credential binding for one of the
  three mechanisms.
- Per identity, an **additive credential list** for its mechanism: bearer-token
  SHA-256 hex digests (e.g. a `token_hashes = [...]` list), or Argon2id PHC strings
  for username/password, or accepted SAN identities for mTLS.
- A **trust anchor** (CA bundle path) for mTLS chain verification (shared with the
  #107 TLS configuration).
- The whole credential-bearing configuration is subject to the #109 fail-closed
  secret-file-permission rule: the broker refuses to start if a file carrying
  credential material is group- or world-readable.

No configuration key carries a credential expiry time, by design (see
[Additive credential-set rotation](#additive-credential-set-rotation)).

### The identity table

`--auth-config <path>` names a TOML file that only the user of the broker may read
(`chmod 0600`), or that [belongs to root and is readable for the group of the
broker](SECRETS.md#the-fail-closed-permission-check-strictmodes). The broker reads it when
it starts. `ironbus passwd` changes the identities with a password in it; everything else
is edited by hand. An example with everything that can be in it:

```toml
# A service that logs in with a token. It belongs to the tenant `acme`.
[[identity]]
name = "acme-shop"
tenant = "acme"
scopes = ["publish", "subscribe"]
token_hashes = ["2894ac93c678b9f2ed0c89580d75eb06282995ebba63b7cec51fcc4bf20fa43c"]

# Somebody with a password. `ironbus passwd` writes identities like this one.
[[identity]]
name = "alice"
tenant = "globex"
scopes = ["subscribe"]
username = "alice"
password_hashes = ["$argon2id$v=19$m=19456,t=2,p=1$FG6O1RRBZ3mGDw244ecFXA$oc7+f0lsrzV2TkneJbyOX3ybKuK+C/VjfK+73ePj+CY"]

# An operator with a certificate. This identity has no tenant.
[[identity]]
name = "ops"
scopes = ["publish", "subscribe", "admin"]
mtls_san = ["spiffe://example.com/ops"]

# What the connections of `acme` can use together.
[[tenant]]
name = "acme"
max_streams = 20
max_storage_bytes = 1_000_000_000
max_bindings = 100
max_transactions = 1000
max_connections = 50

# `acme` lets `globex` read its stream `orders` ...
[[tenant.export]]
stream = "orders"
to = ["globex"]
access = ["subscribe"]

[[tenant]]
name = "globex"

# ... and `globex` calls it `acme-orders`.
[[tenant.import]]
from = "acme"
stream = "orders"
as = "acme-orders"
```

| Key of `[[identity]]` | Meaning |
| --- | --- |
| `name` | Required. The name in the audit log. |
| `scopes` | Required. Any of `publish`, `subscribe` and `admin`, or an empty list. |
| `tenant` | The tenant that the identity belongs to. Its connections can only name streams, subjects and groups of this tenant. **Without a tenant, an identity can use the streams of all tenants**, under their full names, for example `acme/orders`. |
| `token_hashes` | The SHA-256 digests of its tokens (`printf %s "$TOKEN" \| sha256sum`). |
| `username`, `password_hashes` | The name for the login, and the Argon2id hashes of its passwords. |
| `mtls_san` | The names in its certificates. |

An identity has exactly one of the three kinds of credentials. No two identities can
have the same token, username or certificate name.

| Key of `[[tenant]]` | Meaning |
| --- | --- |
| `name` | Required. Letters, digits, `_` and `-`, at most 64. |
| `max_streams` | How many streams it can have. Its default stream is one of them, and each partition or priority level of a stream counts as one. |
| `max_storage_bytes` | How many bytes the messages in its streams can take up. See [Limits](#limits). |
| `max_bindings` | How many subject patterns can be bound to its streams. See [Limits](#limits). |
| `max_transactions` | How many transactions it can have open at the same time. |
| `max_connections` | How many connections it can have at the same time. If another one was refused, a client makes room that does nothing ([CONTRACTS.md](CONTRACTS.md#how-long-a-client-can-be-silent)). |
| `[[tenant.export]]` | What others can use: a `stream`, or a `subject` that can have the wildcards `*` and `>`. `to` is a list of tenants, or `"public"` for all of them. `access` is a list with `subscribe`, `publish` or both. |
| `[[tenant.import]]` | What it uses of another tenant: `from` is that tenant, `stream` or `subject` the name there, and `as` the name here. Without a matching export, a request with this name is refused. |

A tenant needs a table only if it has limits, exports or imports. A limit that is
missing does not limit anything, and 0 allows nothing.

**The broker does not start with a file that it does not understand.** An unknown key,
a value of the wrong type, a hash that cannot be read, a login that two identities
have, or a second table for the same tenant is an error that names the place.
`ironbus serve --check-only` finds the same errors without starting anything.

Some things are allowed, but the broker warns about them when it starts: an identity
without a tenant in a file that has tenants, and a table of a tenant that no identity
belongs to and that exports nothing. In both cases, a name may be missing or misspelled.
The third one is `max_storage_bytes` in a broker that never deletes a message.

### Tenants

Tenants share a broker without seeing or changing anything of each other, for example
the customers of a service. Each has streams, subjects, groups and transactions of its
own. The broker puts the name of the tenant in front of every name that one of its
connections uses, so a connection cannot even ask for something outside:

| A connection of `acme` uses | In the broker, this is |
| --- | --- |
| the stream `orders` | `acme/orders` |
| the default stream | `acme` |
| the subject `orders.new` | `acme.orders.new` |
| all subjects, `>` | `acme.>` |

The full names are in the logs and metrics, and the offline commands take them, for
example `ironbus stream info`. An identity without a tenant uses them, too: it is an
operator of the whole broker, as far as its scopes allow. The default stream of the broker
belongs to no tenant.

- **The login alone decides which tenant a connection belongs to**, and that does not
  change. A second `Connect` with the login of another tenant closes the connection.
- The default stream of a tenant is a named stream. What only the default stream of the
  broker can do, for example broadcast groups, a tenant does not have.
- The subjects of a tenant lead only to streams of the tenant. What an operator binds to a
  stream, for example `>`, does not count for tenants.
- With an export and an import, a tenant can use a stream or a subject of another one.
  Its consumers have groups of their own there: the group `billing` of `globex` is
  `globex/billing` on the stream `acme/orders`. They do not move the groups of `acme`,
  and retention does not wait for them. What `globex` publishes there counts toward the
  limits of `acme`.
- Whoever imports a subject gets the messages that were published with it, not the others in
  the same stream. The consumers of a group share this choice, so they should all subscribe to
  the same subject: the last one decides for all of them.
- A consumer sees the subjects of messages by the names that its tenant uses for them. A message
  that belongs to another tenant comes without its subject, unless the consumer could also
  subscribe to exactly this subject.
- A message can name both a stream and a subject. They have to belong to the same tenant then. So
  who publishes to a stream of another tenant like this needs an import for the stream and one for
  the subject.

### Limits

`max_streams`, `max_storage_bytes` and `max_bindings` count what there is in the streams of the
tenant, no matter who has created, published or bound it, and also after a restart.

The name of a stream has at most 127 bytes, and the name of a group 120. The name of the tenant and
the `/` after it count, too.

- **A message counts until it is deleted**, and that needs one of the
  [retention options](CONFIG.md#retention-retention). Without any, nothing is ever deleted, and
  a tenant that has reached `max_storage_bytes` cannot publish any more, even if all of its
  messages have been read. The broker warns about that when it starts.
- A message takes up 44 bytes in addition to its key, headers and payload. Its subject is
  stored, too, and with `--storage-mode shared-wal` also the name of its stream. If the broker
  [compresses](CLI.md#serve-online-unix-only-in-v1) the payload, what is left of it counts.
- When a new message does not fit, the broker first deletes what retention does not keep and
  all consumers of the tenant have read. If that is not enough, it refuses the message with
  `ERR_TENANT_MAX_STORAGE_BYTES`, also with `--disk-full-policy drop-oldest`, and logs a warning.
  It can take up to a second then until it looks for space again.
- `--max-retained-bytes` is for each stream, so the streams of a tenant can take up too much
  together before one of them has so much. The largest one makes room then.
- So that some messages can be deleted while others are still needed, no segment of such a
  tenant gets larger than a quarter of `max_storage_bytes`, or 4 KiB if that is more.
- The message of an open transaction counts as if it were in its stream already. So there is
  always room for it when the transaction is committed, and a rollback gives the room back.
- Dead letters count, too, but only those since the last start of the broker. Nothing deletes
  them.
- A stream that is closed because of `--max-open-streams` keeps its messages until somebody
  uses it again.
- With `--storage-mode shared-wal`, the messages of all tenants are in the same files. They are
  deleted when none of them is needed any more, so a tenant at its limit can have to wait for the
  consumers of others.
- A tenant that cannot have its default stream cannot connect. If an operator creates streams for
  it before that, `max_streams` needs to leave room for one more.
- The bindings of all tenants are in one file with space for 60 KiB of patterns and names of
  streams. So with `max_bindings` for each of them, none can take the space of the others.
- `max_transactions` counts the transactions that the tenant has prepared and that have not ended,
  also those with a message for the stream of another tenant. All tenants together can have as many
  as `--max-prepared` says. The broker also remembers what became of the last transactions, by
  default 65,536 for all tenants together.
- Tenants that read the stream of another one can together have at most half of the groups that
  `--max-groups` allows there. The other half is for the tenant whose stream it is.

---

## Authentication status (implemented vs still-specified)

Most of the connection-scoped auth model below SHIPS today (#631 / #633 / #635). Auth is opt-in: a broker
with no configured auth table is unauthenticated (the dev default, unchanged), and a broker with an auth
table pins the identity and scope set at the `Connect` handshake. TLS needs a build with the `tls` Cargo
feature (#766), see [TRANSPORT.md](TRANSPORT.md).

| Item | Status | Owner |
| --- | --- | --- |
| Populated `Connect`/`Info` handshake bodies carrying the mechanism + credential (`parse_connect_auth`) | **IMPLEMENTED** | #631 |
| Bearer token (SHA-256 storage, constant-time compare) | **IMPLEMENTED** | #631 |
| Username/password (Argon2id m=19 MiB, t=2, p=1) | **IMPLEMENTED** | #631 |
| mTLS SAN identity (URI-then-DNS, CN excluded, no-match rejected) | **IMPLEMENTED** in builds with the `tls` feature | #631, #766 |
| The three scopes (publish/subscribe/admin, no implication) | **IMPLEMENTED** | #631 |
| Admin scope on `/admin` and the #15/#136 diagnostics | **NOT implemented**: the HTTP port has no login. The scope itself exists (#631), for example for declaring streams; mutating admin verbs remain open (#299) | #631, #299 |
| Additive credential-set rotation (no expiry timer; add-then-remove) | **IMPLEMENTED** | #631 |
| Uniform Authorization Violation `Err` (no oracle) | **IMPLEMENTED** (constant-time, one `AuthError::Violation`) | #631 |
| TLS 1.3 transport that carries the credential on a non-loopback bind | **IMPLEMENTED** in builds with the `tls` feature. Without it, a non-loopback bind takes `--insecure-plaintext-wire` | #766 |
| Failed-auth lockout and per-source pre-auth DoS defenses (per-IP rate limit, half-open cap, lockout) | **IMPLEMENTED** | #633 |
| Secret-file fail-closed permissions; security audit events | **IMPLEMENTED** (secret-file perms + the structured audit-event stream) | #109, #635 |

## The `ironbus passwd` minting tool (#631)

The operator mints and rotates username+password credentials with the
`ironbus passwd` verb (Unix only, because it relies on POSIX permissions for the
credential table):

```
ironbus passwd --auth-config <path> --user <name> [--scopes publish,subscribe,admin]
               [--tenant <name> | --no-tenant] [--password-file <path>] [--remove]
```

- The password is read by **reference** — from `--password-file <path>` (a secret
  file, with the same check of its permissions) or from **stdin** when no file is given
  — never from a CLI flag or an environment variable (the [SECRETS.md](SECRETS.md)
  rule), and is **never echoed, logged, or placed on the command line.**
- It writes the **Argon2id PHC hash** (the OWASP edge profile m = 19 MiB, t = 2,
  p = 1, with a per-credential 128-bit OS-CSPRNG salt) to the identity table, never
  the plaintext. The file keeps its owner, group and mode; a new one gets `0o600`.
- **It changes one identity**: the one with this username or, if there is none, with
  this name. The new password takes the place of all others that the identity had, also
  of its tokens or certificate names. A user that is not in the file yet is added.
- **Scopes and tenant of an existing identity stay** unless `--scopes`, `--tenant` or
  `--no-tenant` changes them. A new one has no scopes without `--scopes`. In a file with
  tenants, a new one needs either `--tenant` or `--no-tenant`.
- `--remove` deletes the identities with this username or name.
- **Everything else in the file stays as it was written**, comments included. If the
  broker would refuse the result, nothing is changed. A crash leaves either the old or
  the new file.
- For the two-deploy rotation above, add the new hash to `password_hashes` by hand:
  `ironbus passwd` with another file as `--auth-config` creates one.

## Logging in with the command line

`ironbus pub`, `sub`, `cumulative-ack`, `stream create`, `cluster remove` and `bench --addr` log in with `--user` and
`--password-file`, with `--token-file`, or with the current `ironbus context`:

```
ironbus pub --addr broker:7777 --user app --password-file /etc/ironbus/app.password hello
ironbus context create prod --addr broker:7777 --user app --password-file /etc/ironbus/app.password --use
ironbus sub --group workers --ack
```

[CLI.md](CLI.md#logging-in) has the details.

---

## Cross-references

- [THREAT_MODEL.md](THREAT_MODEL.md): the current no-auth posture (T4, T5, T6, T8)
  this spec closes, and the specified-controls table that points here.
- [CONTRACTS.md](CONTRACTS.md): the frozen `Connect`/`Info`/`Err` frames and the verb
  tag set this spec gates.
- [COMPATIBILITY.md](COMPATIBILITY.md): the empty-handshake / no-negotiation status
  the populated `Connect` body (#11) changes.
- [INVARIANTS.md](INVARIANTS.md): I6 (ordering never consults the wall clock),
  whose clock-seam discipline the no-expiry-timer rotation honors.
- [CLI.md](CLI.md): the `serve --enable-admin` flag and the `/admin`, `/healthz`,
  `/readyz`, `/metrics` endpoints.
- The README "Secure by default" section and the security epic #18.
