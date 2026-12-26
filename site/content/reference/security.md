+++
title = "Security reference"
description = "Cedar actions and policy schema, the audit log format, hardening settings, key rotation, webhook signing and how each control is enforced."
weight = 90
+++

The reference for every security control in `chronixd`: Cedar actions and policies, the audit log, hardening settings, key rotation, webhook signing and transport details. For a step-by-step setup, start with [Secure a server](@/guides/secure-a-server.md). Report a vulnerability through the [private reporting channel](https://github.com/hupe1980/chronix/security/advisories/new).

## Authorization (Cedar)

Chronix authorizes with [Cedar](https://www.cedarpolicy.com/), a formally
verified policy language. Two decisions are put to it, and the model contains
exactly those two:

| Decision | Resource | Actions |
|---|---|---|
| May this principal touch this tenant's data? | `Chronix::Namespace` | `Read`, `Write`, `Delete` |
| May this principal administer the server? | `Chronix::System` | the capabilities in the `Admin` group |

**There is no `Measurement` resource.** The unit of authorization is the
namespace, as it is for credentials, quotas and SQL sessions.

### The schema is compiled in, and every policy is validated against it

`chronixd` loads [`chronix.cedarschema`][schema] at startup and validates
every policy against it. A rule naming an action or an entity type this
server never asks about is a **startup error**, not a rule that quietly never
fires.

[schema]: https://github.com/hupe1980/chronix/blob/main/crates/chronix-security/src/authz/chronix.cedarschema

Read the schema for the authoritative list of entity types and actions. Two
things to know before writing a policy:

* **Everything is namespaced under `Chronix::`.** `Action::"Read"` is a
  different type from `Chronix::Action::"Read"` and matches nothing.
* **Roles are `Chronix::Role`, not groups.** A principal is in a role
  because its credential says so — `roles = [...]` on an API key, or the
  JWT claim named by `auth.jwt.role_claim`.

### Principals

```text
Chronix::User::"alice"                  a JWT subject or an API key name
  └── in Chronix::Role::"platform-team" from the credential's role list
```

### Policy examples

**A team reads and writes its own namespace:**

```cedar
permit(
  principal in Chronix::Role::"platform-team",
  action in [Chronix::Action::"Read", Chronix::Action::"Write"],
  resource == Chronix::Namespace::"team-platform"
);
```

**An ingest key writes, and only writes, and only there:**

```cedar
permit(
  principal == Chronix::User::"telegraf",
  action == Chronix::Action::"Write",
  resource == Chronix::Namespace::"metrics"
);
```

**Nobody deletes production except the on-call role:**

```cedar
forbid(
  principal,
  action == Chronix::Action::"Delete",
  resource == Chronix::Namespace::"production"
) unless {
  principal in Chronix::Role::"oncall"
};
```

**Every administrative capability at once** — `Admin` is an action *group*,
so this is `in`, not `==`:

```cedar
permit(
  principal in Chronix::Role::"root",
  action in Chronix::Action::"Admin",
  resource
);
```

**One capability:**

```cedar
permit(
  principal == Chronix::User::"backup-runner",
  action == Chronix::Action::"ManageBackups",
  resource
);
```

That credential can take, verify and restore backups, and nothing else.

| Capability | Covers |
|---|---|
| `ManageKeys` | API keys |
| `ManageBackups` | backup, verify, restore |
| `ManageNamespaces` | namespaces and their quotas |
| `ManageConfig` | the log level; rollups on a multi-tenant server |

The schema's remaining administrative actions belong to the separate cluster binary.

### Two gates, and both have to pass

An administrative request needs **both** the capability on its credential
(`admin = true` on the key, or `"admin": true` in the token) **and** a policy
permitting the specific action. Adding policies can therefore only ever
*narrow* what a credential can do — a permissive file in `authz_policy_dir`
never widens it.

Data requests need the credential's namespace binding — which is what keeps
tenants apart, and is enforced whether or not Cedar is configured — and then
the policy.

### What the method asks for

The data gate maps the HTTP method, and every gRPC and Flight SQL RPC names
its action directly:

| Method | Action |
|---|---|
| `GET`, `HEAD`, `OPTIONS` | `Read` |
| `POST`, `PUT`, `PATCH` | `Write` |
| `DELETE` | `Delete` |

Queries sent with `POST` — SQL, native queries, Grafana's PromQL — are still `Read`, and
the bulk-delete routes are `Delete`.

Outside the data gate are health, readiness, the metrics scrape and the OpenAPI
document, so a policy file cannot fail a liveness probe, and the administrative routes,
which are governed by their capability on `Chronix::System`. Everything else is refused
when no policy permits it.

### Turning it on

```toml
[server]
# Cedar authorization is on when a policy directory is set, and off when it
# is not. There is no `enabled` flag: an empty directory would be
# default-deny and refuse everything.
authz_policy_dir = "/etc/chronix/policies/"
```

Every `.cedar` file in the directory is loaded as one policy set, in filename
order. An `[auth]` section is required: a policy names a principal, and
without authentication every request is anonymous.

Policies are loaded at startup; to change them, change the files and restart.

### Cross-tenant isolation is not a policy

It is a property of the credential. A key or token carries the namespaces it
may act in, and a request naming any other is refused before Cedar is
consulted — so an operator cannot forget to deploy the rule that keeps
tenants apart. `chronixd` refuses to start multi-tenant with an unconfined
key.

### Failure behaviour

Cedar evaluation never panics. Entity-construction failures, malformed
requests and evaluation errors all produce a denial, logged server-side;
the caller is told `403` and the action that was refused, never a policy id
or an evaluation trace.

## Audit Logging

Changes, exports, failed logins and every refusal are recorded in an append-only file:

```toml
[audit]
path = "/var/log/chronix/audit.jsonl"
hmac_key_env = "CHRONIX_AUDIT_KEY"      # names the variable holding the key
sync_each = true                        # fsync every event; the default
```

### Format

One JSON object per line:

```json
{"id":42,"timestamp":1705314600000000000,"principal":"alice","action":"delete","resource":"cpu","decision":"allow","metadata":{"series":"3"},"prev_hash":"a3f2…","event_hash":"9b1e…"}
```

`timestamp` is Unix nanoseconds, `decision` is `allow` or `deny`, and `source_ip`,
`request_id` and `metadata` appear when there is something to say.

### Events

| `action` | Recorded for |
|---|---|
| `delete` | deletes, each item of a batch, physical series deletion |
| `schema_change` | a declared column; a measurement dropped or restored |
| `data_export` | Parquet exports |
| `write` | a rollup refresh |
| `read`, `write`, `delete` with `deny` | a data request refused by namespace or policy |
| `login_failure` | a rejected credential, on any protocol |
| `admin` | backup, verify and restore, the log level, and every administrative refusal |
| `api_key_create`, `api_key_revoke` | runtime key changes |
| `policy_load` | the policy set in force, at startup |
| `namespace_create`, `namespace_delete`, `quota_change` | tenants |
| `create_rollup`, `drop_rollup` | rollups |
| `create_detector`, `drop_detector` | detectors |
| `trigger_create`, `trigger_drop` | triggers created or altered, and dropped |
| `signal_fired` | a trigger that fired |

Successful reads, writes and logins are not recorded: the trail would become a second
request log.

### Hash chain

Each event carries the previous event's hash in `prev_hash` and its own in `event_hash`,
so changing, inserting or removing one breaks the chain at that point. The first event has
no `prev_hash`. The chain continues across restarts. An event that could not be written
does not advance it; `chronix_audit_chain_gaps_total` counts those, and any is worth an
alert.

**Set `hmac_key_env`.** Without a key the hash is plain SHA-256, which detects damage but
not somebody who rewrites the file and recomputes it.

Verify a log from Rust:

```rust
use chronix_security::audit::{read_events, verify_hash_chain_with_key};

let events = read_events("/var/log/chronix/audit.jsonl")?;
verify_hash_chain_with_key(&events, Some(&key))?;   // names the first broken link
```

## Hardening

| Control | What it does |
|---|---|
| Key material | Keys live in `SecretKey`, zeroised on drop and printed as `[REDACTED; N bytes]` |
| Path confinement | Parquet exports go to `<data_dir>/exports/` (only the file name of a request is used); backup and restore paths resolve inside a canonicalised `backup_root`, so neither `..` nor a planted symlink escapes it |
| Path normalisation | Before auth exemptions are matched, percent-encoding, `//`, `.` and `..` are resolved and the query string dropped; `/health` exempts `/health/live` but not `/healthcheck` |
| Read-only SQL | HTTP SQL, gRPC `ExecuteSql` and Flight SQL `DoGet` admit only reads, checked in one place, including the plan inside `EXPLAIN` |
| Query limits | Per-query memory (`per_query_memory_limit`), result size (`sql_max_rows`), one deadline from queueing to the last row, and the shared `max_concurrent_queries` slots |
| Write deadline | `write_timeout_secs` bounds how long a request waits (504, outcome unknown — the write is not abandoned) |
| Error redaction | Internal 5xx errors return a generic message and are logged in full server-side; deployment conditions (disk full, overload) are shown, since each has a remedy |
| Identifiers | In the trigger language, names are identifiers (`[A-Za-z_][A-Za-z0-9_]*`) unless quoted, so a name cannot smuggle syntax; measurement, tag and field names may not contain the reserved `\0` and `\x01` separators |
| Webhook targets | `https` only, no userinfo, no internal or non-routable addresses — see [below](#webhook-url-ssrf-protection) |

### Encryption at Rest

Chronix does not encrypt its data directory wholesale, and no setting makes
it. Use full-disk or filesystem encryption (LUKS, dm-crypt, FileVault, an
encrypted ZFS dataset) for the data directory, and the bucket's own
server-side encryption for the cold tier. That covers segments, WAL, catalog,
temporary files, core dumps and swap.

**Per-column encryption** (below) is what Chronix adds on top: a named column
encrypted with a key that is not on the machine, so a stolen disk or backup
is unreadable while ordinary queries keep working.

### Field-Level Encryption

A named column's data blocks are encrypted with AES-256-GCM in the `.csx`
segment format; the rest of the segment stays in plaintext.

```toml
[database.field_encryption]
columns = { patient_id = "phi-2026", diagnosis = "phi-2026" }
keys    = { phi-2026 = "CHRONIX_FIELD_KEY_PHI" }
```

`columns` maps a column to a key id. `keys` maps a key id to the **name of an
environment variable** holding the base64 of 32 bytes — the configuration file
holds no key material, so inject it from a secrets manager and a stolen disk
or backup stays unreadable. Column names are global, not per measurement.

**What it covers:**

| | |
|---|---|
| `.csx` segments, and every backup taken from them | Encrypted |
| Compaction output | Encrypted — the merge re-encrypts |
| The WAL | Sealed per key (AES-256-GCM) from the append onwards — no plaintext window before the flush |
| The memtable | Plaintext, in memory |
| Query results | Plaintext — the server holds the key |

It protects every copy on disk. It is not a substitute for authorisation and
does not hide data from the running server.

**After a crash the key is needed to open.** A write-ahead log record holds an
encrypted column's values sealed under that column's key, so reopening without
the key — or with the wrong key bytes — fails and names the key, rather than
replaying the points without their values and losing part of an acknowledged
write.

**Only a field can be encrypted.** A tag is part of the series key, which is
written in plaintext in the segment's `.series` sidecar, the inverted tag
index and its bloom filter. Declaring a tag — or the time column — is a write
error naming the column.

**An encrypted column does not leave the segment format.** A Parquet export, a
cold-tier archive and a rollup over the measurement are each refused, naming
the column. Project the column away, or drop the declaration.

**Statistics are suppressed** for an encrypted column — min, max, sum,
distinct count are left out. A query cannot skip data by
its values, so filter on plaintext columns (time range, `host`, `region`).

**Rotation** is a second key id: declare both, and segments written under the
old one stay readable. Every declared key must resolve at startup, including
one no column names. A missing variable, a value that is not base64, or one
that is not 32 bytes stops the server with the variable named and the value
never printed.

Each block carries a random 96-bit nonce, with the column name and the
segment's creation timestamp bound in as associated data.

### Custom model allowlist

`PluginRegistry::set_model_allowlist` restricts custom forecasting and
detection models to registrations whose SHA-256 is listed.

## Webhook Signing

Every webhook delivery is a [CloudEvents](https://cloudevents.io) 1.0
structured-mode JSON envelope, signed per the
[Standard Webhooks](https://www.standardwebhooks.com) `v1` scheme. At least
one signing secret is mandatory — unsigned webhooks are not permitted.

```rust
use chronix_streaming::signal::WebhookConfig;

let config = WebhookConfig::new(
    "https://alerts.example.com/webhook",
    "my-signing-secret",  // required
);

// During a rotation, sign with both — newest first.
let rotating = WebhookConfig::with_secrets(
    "https://alerts.example.com/webhook",
    vec!["new-secret".into(), "old-secret".into()],
);
```

The body carries the fired [`SignalEvent`] under `data`, so anything already
parsing that shape keeps working; `type`, `source`, `id` and `time` are what
make it recognisable to a CloudEvents-aware receiver with no code specific to
chronix:

```json
{
  "specversion": "1.0",
  "id": "3f9c1e2a-...",
  "source": "chronix:trigger/high_cpu",
  "type": "io.chronix.signal.fired",
  "time": "2026-01-15T10:30:00.123456789Z",
  "datacontenttype": "application/json",
  "data": { "trigger_id": "high_cpu", "measurement": "cpu", "value": 92.5, "..." : "..." }
}
```

Receivers verify the `webhook-signature` header, which — unlike a signature
over the body alone — also binds the request's age, so a captured request
cannot be replayed indefinitely:

```text
webhook-id: msg_3f9c1e2a5b6d4e8f9a0b1c2d3e4f5a6b
webhook-timestamp: 1768473000
webhook-signature: v1,base64(HMAC-SHA256(secret, "{webhook-id}.{webhook-timestamp}.{body}"))
```

Any [Standard Webhooks reference library](https://github.com/standard-webhooks/standard-webhooks/tree/main/libraries)
verifies this without any code specific to chronix.

### Rotating a signing secret

A delivery is signed with every configured secret and carries one `v1,<sig>`
per secret in the space-delimited `webhook-signature` header, so a receiver
holding any one of them verifies.

```toml
[triggers]
# Newest first. Both are sent; either verifies.
webhook_signing_secrets = ["$CHRONIX_WEBHOOK_KEY_NEW", "$CHRONIX_WEBHOOK_KEY_OLD"]
```

1. add the new secret at the front and restart;
2. roll it out to the receivers;
3. drop the old one.

`CHRONIX_WEBHOOK_SIGNING_SECRET` sets the whole list, comma-separated.

### Webhook URL SSRF Protection

A URL the database fetches is a request-forgery primitive pointed at your own
network, so it is checked twice.

**At `CREATE TRIGGER`** — where the URL may come from a tenant:

- **HTTPS only.** A payload carries the alert's contents and its HMAC
  signature; there is no localhost exception.
- **No userinfo.** `https://evil.com@169.254.169.254/` is refused — credentials
  belong in a header.
- **No internal host name.** `localhost`, and anything under `.localhost`,
  `.local`, `.internal`, `.home.arpa` or `.onion`.
- **No non-routable IP literal.** Loopback, RFC1918, link-local (the cloud
  metadata service), carrier-grade NAT `100.64.0.0/10`, multicast, broadcast
  and reserved space — IPv4 and IPv6, including IPv4-mapped, IPv4-compatible
  and 6to4 forms.

URLs are parsed with the same WHATWG parser the HTTP client uses, so the host
the check sees is the host the request reaches — including decimal, octal and
hexadecimal IPv4 literals, and bracketed IPv6.

**At the connection**, in `WebhookChannel`: the host is resolved, **every**
resolved address is checked, and the client is pinned to exactly those
addresses. Checking a name and then letting the client resolve it again would
leave DNS rebinding open.

`WebhookConfig::allow_private_targets` waives the address rule for an operator
pointing a webhook at their own network. Off by default; the trigger DSL never
sets it.

## How it is enforced

The request path — authentication, the two authorization gates, namespace
scoping, quotas, column encryption and the audit chain — is explained in
[Security internals](@/explanation/security.md).

## Transport security details

With `[tls] client_ca` set, a client must present a certificate signed by that CA. The
certificate protects the connection and is not an identity: requests still authenticate
with a key or a token.

### Certificate Revocation (CRL/OCSP)

Chronix does not check CRLs or OCSP. Prefer client certificates that live a day or less,
from a CA such as Vault PKI or cert-manager, so revocation is expiry. If you need
revocation lists, terminate mutual TLS in a proxy that enforces them.

### TLS errors

A certificate, key or CA that does not load stops `chronixd` at start with the
reason. The server never falls back to plaintext.

### Connector Credential Rotation

Set `credential_file` in `[kafka]` or `[mqtt]` to the path of a JSON file:

```json
{"username": "connector", "password": "..."}
```

The connector reads the file at startup. Replace the file and restart the
connector to rotate credentials. An unreadable or invalid file fails startup.

For Kafka, set `security_protocol = "SASL_SSL"` and choose a SASL mechanism; for MQTT, set
`tls = true`. An explicit `ca_cert` PEM bundle replaces the trusted roots. See the [connector settings](@/reference/configuration.md#connectors).
