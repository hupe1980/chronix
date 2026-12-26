+++
title = "Secure a server"
description = "Turn on TLS, API keys, JWT, Cedar policies and namespace isolation for chronixd, step by step, with a production checklist."
weight = 80
aliases = ["/docs/security/"]
+++

`chronixd` with no security section accepts every request — right for
`--demo` on loopback, wrong anywhere else. This guide turns on TLS,
authentication, authorization and tenant isolation, then lists what to check
before production. Every option is in the [security reference](@/reference/security.md).


{% <callout kind="warning" title="Before a multi-tenant deployment"> %}
Each of these is permissive when omitted, so none announces itself:

- **`namespaces` on every API key and token.** Under `multi_tenancy = true` a
  credential must say where it may act (`["*"]` = everywhere): the server does not
  start with a key that does not, and refuses a token that does not.
- **`admin` on exactly the keys that need it.** Restore, namespaces, keys and a
  multi-tenant server's rollups require it.
- **An `[audit]` section.** Without one the audit trail lives only in the
  process log and does not survive a restart.

A namespace is a **tag**, not a storage boundary: segments are not
partitioned by tenant on disk, so it stops a request from crossing tenants
and does nothing about read access to the data directory.
{% </callout> %}

## How the layers fit

A request passes four checks, in order, and each is configured below:

1. **Transport** — TLS; with a client CA, the client must present a certificate too.
2. **Authentication** — an API key or a JWT says who is asking.
3. **Namespace** — it must exist, and the credential must be allowed in it. Reads and
   writes then reach only that tenant's series.
4. **Authorization** — a Cedar policy allows the action, if you configured policies.

The order and the answers are the same on HTTP, gRPC and Flight SQL. Refusals and
changes can be written to a tamper-evident [audit log](@/reference/security.md#audit-logging).

## Start here: one key and TLS

```bash
export INGEST_KEY=$(openssl rand -hex 32)
export ADMIN_KEY=$(openssl rand -hex 32)
```

```toml
[tls]
cert = "/etc/chronix/certs/server-cert.pem"
key = "/etc/chronix/certs/server-key.pem"

[[auth.api_keys]]
name = "ingest"
key = "$INGEST_KEY"

[[auth.api_keys]]
name = "admin"
key = "$ADMIN_KEY"
admin = true
```

```bash
chronixd --config chronixd.toml --check-config     # refuses what would not work
curl https://db.example.com:8086/api/v1/measurements -H "Authorization: Bearer $INGEST_KEY"
```

A request without a valid credential gets `401`. Everything below refines this.

## Authentication

Authentication is on when the config has an `[auth]` section. Keys and JWTs can be used
side by side; both arrive as `Authorization: Bearer <token>`. An `[auth]` section with
neither is a startup error, because it would reject every request.

### API keys

```toml
[[auth.api_keys]]
name = "ingest"               # the principal, in policies and the audit log
key = "$INGEST_KEY"   # or "sha256:<hex digest>", or the key itself
namespaces = ["tenant-a"]     # where it may act
admin = false                 # administrative endpoints
roles = ["ingest-service"]    # Chronix::Role memberships, for Cedar policies
```

Keys are at least 16 characters; `openssl rand -hex 32` makes a good one. Keep it out of
the file with `$VAR`, or store only its digest:

```bash
printf 'sha256:%s\n' "$(printf %s "$INGEST_KEY" | openssl dgst -sha256 -r | cut -d' ' -f1)"
```

**Mint and revoke while the server runs**, with an `admin` credential:

```bash
curl -X POST https://db.example.com:8086/api/v1/admin/auth/keys \
  -H "Authorization: Bearer $ADMIN_KEY" -H "Content-Type: application/json" \
  -d '{"name": "telegraf", "namespaces": ["tenant-a"], "roles": ["ingest-service"]}'

curl -X DELETE https://db.example.com:8086/api/v1/admin/auth/keys/telegraf \
  -H "Authorization: Bearer $ADMIN_KEY"
```

The raw key is in the first response and nowhere else. Both changes take effect at once
and survive a restart: they are recorded, as digests, in `<data_dir>/auth/api_keys.json`,
readable by the server's user only. Revoking a key from the config file sticks too; give
that key a new secret in the file to use the name again. A minted key can never be `admin`.

### JWT and OpenID Connect

If your identity provider supports OpenID Connect, its address is enough:

```toml
[auth.jwt]
issuer = "https://auth.example.com"
audience = "chronix"
role_claim = "realm_access.roles"   # default "roles"; dots reach nested claims
```

The server finds the provider's signing keys through its discovery document and follows
their rotation. Set `audience`: without it, a token your provider issued for some other
service is accepted here too, and startup warns about that.

Without OpenID Connect, name the key instead — exactly one of:

```toml
[auth.jwt]
jwks_url = "https://auth.example.com/keys"            # a published key set
# public_key_pem_file = "/etc/chronix/jwt.pem"        # with algorithm = "RS256", "ES256", …
# secret = "$CHRONIX_JWT_SECRET"                      # HMAC, at least 32 bytes
```

| Claim | Becomes |
|---|---|
| `sub` (required) | the principal |
| `role_claim` | Cedar roles |
| `namespaces`: an array or one string | where the token may act |
| `admin`: `true` | administrative operations |

Expired tokens are refused, and so are tokens with a missing or different `iss` or `aud`
when you configured one. If the provider cannot be reached, tokens signed with keys already fetched keep
working for 24 hours; after that they get `503` rather than `401`.

### Running without authentication

Omit the `[auth]` section. Every endpoint is then open, which is right for a
laptop and wrong for anything reachable by anyone else.

## Namespace isolation

`multi_tenancy = true` gives every tenant its own namespace. Create it, then name it on
each request:

```bash
curl -X POST https://db.example.com:8086/api/v1/namespaces \
  -H "Authorization: Bearer $ADMIN_KEY" -H "Content-Type: application/json" \
  -d '{"name": "tenant-a"}'

curl https://db.example.com:8086/api/v1/measurements \
  -H "Authorization: Bearer $TENANT_A_KEY" -H "X-Namespace: tenant-a"
```

gRPC and Flight SQL read the same name from `x-namespace` metadata; the Kafka and MQTT
connectors take theirs from their configuration. Without it a request is in `default`. A
namespace that was never created is refused (400, or `INVALID_ARGUMENT`), and one the
credential may not act in is `403`, or `PERMISSION_DENIED`.

**What a tenant sees.** Every write is stamped with its namespace, and every read — SQL,
PromQL, native queries, discovery, remote read, exports — is confined to it. A client
cannot set or read the stamp. Another tenant's measurement answers "table not found",
exactly like one that does not exist.

**What tenants share:**

- **Column types.** Two tenants that write the same measurement share its schema, so one
  can meet a type conflict caused by the other.
- **Rollups.** A rollup reads all tenants' rows and decides when raw data may expire, so
  only an `admin` credential may create, refresh or delete one. Each tenant reads its own
  rows of the result.
- **Files.** Segments are not split by tenant. Encrypt the disk and restrict the data
  directory if somebody could read it directly.

**Deleting a namespace deletes its data**, detectors and triggers. If part of it cannot be
read, the request fails, the namespace stays, and you can repeat it.

**Decide before you ingest.** Points written with tenancy off belong to no namespace and
are invisible once it is on, and the other way round.

## TLS and client certificates

### Certificates for a test setup

```bash
# Generate CA
openssl req -x509 -newkey rsa:4096 -keyout ca-key.pem -out ca-cert.pem \
  -days 3650 -nodes -subj "/CN=Chronix CA"

# Generate server certificate
openssl req -newkey rsa:4096 -keyout server-key.pem -out server-csr.pem \
  -nodes -subj "/CN=chronix-server"
openssl x509 -req -in server-csr.pem -CA ca-cert.pem -CAkey ca-key.pem \
  -CAcreateserial -out server-cert.pem -days 365

# Generate client certificate
openssl req -newkey rsa:4096 -keyout client-key.pem -out client-csr.pem \
  -nodes -subj "/CN=chronix-client"
openssl x509 -req -in client-csr.pem -CA ca-cert.pem -CAkey ca-key.pem \
  -CAcreateserial -out client-cert.pem -days 365
```

### Configuration

```toml
[tls]
cert = "/etc/chronix/certs/server-cert.pem"
key = "/etc/chronix/certs/server-key.pem"
# Require every client to present a certificate signed by this CA:
client_ca = "/etc/chronix/certs/ca-cert.pem"
```

All three listeners use it. A client certificate protects the connection; it is not an
identity, so requests still need a key or a token.

### Certificate rotation

The certificate and key files are checked once a minute, and a change is used for new
connections on all three listeners without a restart. Set `reload_interval_secs` to
change the interval; `0` disables it. A file that does not parse, such as one caught
half-written, leaves the running certificate in place, counts
`chronix_tls_reloads_total{status="error"}` and is tried again.

## Best Practices

### Production Checklist

A section that is absent is off; none of these has an `enabled` flag.

- [ ] Enable authentication — set `[auth] api_keys` and/or `[auth] jwt`
- [ ] Enable Cedar authorization — point `authz_policy_dir` at a directory of
      `.cedar` files. With it unset, every authenticated request is permitted.
      Policies are validated against the compiled-in schema at startup, so a
      typo is a refusal to start rather than a rule that never fires
- [ ] Enable TLS — set `[tls] cert` and `[tls] key`
- [ ] Require client certificates where the network is shared — set `[tls] client_ca`
- [ ] Enable inter-node TLS (cluster builds) — set `[cluster.tls] ca_cert`,
      `cert` and `key`
- [ ] Enable audit logging — set `[audit] path`, and `hmac_key_env` so the
      chain is keyed rather than a recomputable hash
- [ ] Use a dedicated CA for Chronix certificates
- [ ] Rotate certificates before expiry — `[tls] reload_interval_secs` picks
      up a new pair without a restart
- [ ] Write least-privilege Cedar policies per team or service; a request
      matching no policy is denied
- [ ] Grant administrative credentials **one capability each** —
      `action == Chronix::Action::"ManageBackups"` rather than
      `action in Chronix::Action::"Admin"` — and give each its own key
- [ ] Monitor `chronix_auth_failures_total` for brute-force attempts, and
      `chronix_authz_denied_total` and `chronix_namespace_denied_total` for a
      credential reaching for something it is not allowed. All three are
      published **at zero** at startup, so an alert on them can be tested
      before the incident rather than during it
- [ ] Separate admin credentials from application credentials
- [ ] Use environment variables or secrets manager for sensitive config
- [ ] Encrypt the data directory at the filesystem or volume layer, and the cold-tier bucket with its own server-side encryption
- [ ] Declare `[database.field_encryption]` for columns whose key must not live on the machine, and inject the key from a secrets manager
- [ ] Set `audience` in `[auth.jwt]`, so tokens for other services are refused
- [ ] Confirm webhook URLs use HTTPS (enforced; the SSRF address rule is on by default and `triggers.webhook_allow_private_targets` is the named way off)
- [ ] Use `$VAR` syntax for connector credentials, and `CHRONIX_WEBHOOK_SIGNING_SECRET` for the webhook signing key — never embed literal secrets in config

### Namespace Security

- Each team should have a dedicated namespace
- Cross-namespace access should be explicitly denied by default
- Quota limits prevent resource exhaustion attacks
- Monitor `chronix_namespace_usage_ratio` for approaching limits

### Network Security

- Deploy MetaNodes in a private network segment
- Use network policies to restrict inter-node communication
- Expose only the client-facing port (8086) to application traffic
- Use a load balancer with TLS termination for external access

---
