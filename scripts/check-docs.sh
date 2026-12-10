#!/usr/bin/env bash
# The documentation must describe *this* tree.
#
# Every check here exists because the claim it makes failed silently. The site
# documented three different sets of listen ports and none of them matched the
# server; it linked to 25 examples at a path that had not existed since the
# crate layout changed; it named a dozen crates that were merged away; and it
# documented a GPU backend that had been deleted. None of that is visible to a
# compiler, a test, or a link checker — the links were syntactically fine and
# resolved to real pages. Only comparing the prose to the code finds it.
#
# `zola check` covers link and anchor integrity; this covers factual drift.
set -euo pipefail
cd "$(dirname "$0")/.."

fail=0
note() { printf '  %s\n' "$1"; fail=1; }

# ── Scope: everything a reader can reach ────────────────────────────────
# Every check below used to scan `site/content` and the top-level README,
# which is not the same set as "the documentation". `sdks/python/README.md`
# is on PyPI, is the first page a Python user sees, and sat outside all of
# it — so it went on showing `localhost:5555` and Flight SQL `5557` long
# after check 2 was written *for that exact drift*, and the ports were
# corrected on the site alone. A guard's question is as narrow as its scope.
#
# `CHANGELOG.md` is deliberately not here: a changelog's job is to name the
# ports, crates and subsystems that were removed. `concepts/reference/` holds
# third-party protocol documents, which are not ours to keep current.
PUBLISHED="site/content README.md CONTRIBUTING.md dashboards/README.md sdks/python/README.md"

# `CHANGELOG.md` is published too — the README and the facade's rustdoc link
# it — but it is **not** in `PUBLISHED`, and the distinction is
# the point. Most checks here ask "is this still true?", and a changelog
# exists to record states that are deliberately no longer true: adding it
# to `PUBLISHED` immediately flagged a 2024 entry describing the release
# that *fixed* a wrong port, for naming the wrong port. A check that fails
# for a benign reason is a check whose failures mean nothing.
#
# What does apply to it is **reachability** — a reader with the tarball and
# no repository cannot open a gitignored note — so it joins those checks
# and only those.
PUBLISHED_REACHABLE="$PUBLISHED CHANGELOG.md"
for f in $PUBLISHED; do
  [ -e "$f" ] || note "published document '$f' is missing"
done

# ── 1. Crates named in the docs must exist ──────────────────────────────
# The tree went from 33 crates to 9; the docs kept citing the old ones, so a
# reader following them would depend on packages that were never published.
echo "checking crate names…"
existing=$(ls crates | sort -u)
# `chronix-client` is the Python package on PyPI, not a workspace crate.
allow_extra=$'chronix-client'
# `chronix-*` also appears as certificate CNs, Kafka group ids, MQTT client ids,
# hostnames and bucket paths. Those are sample *values*, not package names, so
# the lines that carry them are excluded before the names are collected.
cited=$(grep -rhE '\bchronix-[a-z]+\b' $PUBLISHED 2>/dev/null \
        | grep -vE 'CN=|allowed_cns|group_id|client_id|://|<chronix-|chronix-data' \
        | grep -oE '\bchronix-[a-z]+\b' \
        | sort -u \
        | grep -vE '^chronix-(hero|accent)$' || true)
for c in $cited; do
  if ! grep -qx "$c" <<<"$existing" && ! grep -qx "$c" <<<"$allow_extra"; then
    note "docs cite crate '$c', which does not exist in crates/"
  fi
done

# ── 1b. Crate *paths* in code samples must resolve too ──────────────────
# `use chronix_anomaly::…` and `use chronix_compaction::…` sat in the internals
# pages long after those crates were merged away. Check 1 could not see them:
# it matches the hyphenated package name, and a Rust path is underscored.
echo "checking crate paths in code samples…"
existing_paths=$(ls crates | tr '-' '_' | sort -u)
for path in $(grep -rhoE '\buse chronix_[a-z_]+' $PUBLISHED 2>/dev/null \
              | sed 's/^use //' | sort -u); do
  if ! grep -qx "$path" <<<"$existing_paths"; then
    note "a code sample imports '$path', which is not a crate in crates/"
  fi
done

# ── 2. Documented default ports must match the code ─────────────────────
# The docs claimed 4242 and 5555/5556/5557 in different files while the server
# listened on 8086/8087/8817, so every copy-pasteable example failed.
echo "checking default ports…"
cfg=crates/chronixd/src/config.rs
for pair in "default_http_addr:HTTP" "default_grpc_addr:gRPC" "default_flight_addr:Flight SQL"; do
  fn=${pair%%:*}; label=${pair##*:}
  port=$(grep -A 2 "fn ${fn}()" "$cfg" | grep -oE '0\.0\.0\.0:[0-9]+' | cut -d: -f2 | head -1)
  [ -n "$port" ] || { note "could not read ${label} default port from ${cfg}"; continue; }
  if ! grep -rqF "$port" site/content/learn/server.md; then
    note "${label} default port ${port} is not mentioned in the server quickstart"
  fi
done
# Ports the docs used to claim, none of which the server has ever bound.
if grep -rnE '\b(4242|4243|4244|5555|5556|5557)\b' $PUBLISHED 2>/dev/null; then
  note "documentation references a port the server does not listen on"
fi

# ── 2b. The published crate must point at the changelog ─────────────────
# `cargo package` includes nothing from outside a package directory, so the
# root `CHANGELOG.md` is invisible on crates.io and docs.rs — which is what
# the design partner reported: they had to diff the repository to discover
# that `default = ["sql"]` was new in 0.3. There is exactly one changelog and
# it stays at the root; what travels with the crate is the README (cargo
# resolves `readme.workspace` against the workspace root and embeds it), so
# the README has to carry the link.
echo "checking the changelog is reachable from the crate…"
[ -f CHANGELOG.md ] || note "CHANGELOG.md is missing"
grep -qF 'blob/main/CHANGELOG.md' README.md \
  || note "README.md must link to CHANGELOG.md by absolute URL — a relative \
link resolves on GitHub and 404s on crates.io and docs.rs, which is where a \
consumer of the published crate reads it"
# The README is the **crates.io** front page. docs.rs renders the crate's own
# rustdoc, and that is where a reader lands after `cargo update` moved them a
# minor version — so the link has to be in `lib.rs` too. The design partner
# asked for the changelog in the published tarball; the answer is one
# changelog at the repository root, reached by link. A guard's scope is part
# of its question.
grep -qF 'blob/main/CHANGELOG.md' crates/chronix/src/lib.rs \
  || note "crates/chronix/src/lib.rs must link CHANGELOG.md by absolute URL — \
docs.rs renders this file, not the README"
# One changelog, at the repository root: no crate carries one of its own.
for extra in $(find crates -name CHANGELOG.md 2>/dev/null); do
  note "$extra: there is one changelog, at the repository root"
done

# ── 3. Every linked example must exist ──────────────────────────────────
echo "checking example links…"
grep -rhoE 'crates/chronix/examples/[a-z_0-9]+\.rs' site/content 2>/dev/null \
  | sort -u \
  | while read -r path; do
      [ -f "$path" ] || note "docs link to '$path', which does not exist"
    done

# ── 4. Published artifacts must not cite internal planning notes ────────
# The architecture notes are not published with the crates, so a reference to
# one is a dead end for every reader who is not the author. That includes doc
# comments, which docs.rs renders verbatim: `(D41)` on docs.rs points at a
# document nobody outside this checkout can open, and `concepts/QUERY.md` is a
# path that does not exist in the published source.
#
# Both halves are checked, because both have leaked: a path, and a bare `D<n>`
# or `R<n>` identifier.
# A document that has gone missing fails silently everywhere else: the grep
# below simply finds nothing in a file that is not there.
for f in README.md CONTRIBUTING.md; do
  [ -f "$f" ] || note "$f is missing"
done

# ── The README's code is a program that runs ───────────────────────────
# The first code a reader meets is copied, so it must run: a fence preceded by
# `<!-- example: PATH -->` is byte-identical to PATH, which CI runs. And the
# code comes first — a reader who has to scroll past an argument to find it
# has already been lost.
echo "checking the README's runnable example…"
example_fences_match() {
  # $1: a Markdown file. Prints a line per fence that differs from its source.
  awk -v md="$1" '
    /^<!-- example: .* -->$/ { src = $3; want = 1; next }
    want && /^```/ { inside = 1; want = 0; body = ""; next }
    inside && /^```$/ {
      inside = 0
      cmd = "cat \"" src "\" 2>/dev/null"; file = ""
      while ((cmd | getline line) > 0) file = file line "\n"
      close(cmd)
      if (file != body) print md ": the fence after <!-- example: " src " --> differs from " src
      next
    }
    inside { body = body $0 "\n" }
  ' "$1"
}
mismatch=$(example_fences_match README.md)
[ -z "$mismatch" ] || note "$mismatch"
first_rust=$(grep -n '^```rust' README.md | head -1 | cut -d: -f1)
if [ -z "$first_rust" ] || [ "$first_rust" -gt 30 ]; then
  note "README.md: the first \`\`\`rust fence is at line ${first_rust:-none}; it must be within the first 30 lines"
fi
# The check above must be able to fail: a copy with one changed line differs.
selftest=$(mktemp -d)
mkdir -p "$selftest/crates/chronix/examples"
sed '1s/^/\/\/ drift\n/' crates/chronix/examples/readme.rs > "$selftest/crates/chronix/examples/readme.rs"
cp README.md "$selftest/README.md"
if [ -z "$(cd "$selftest" && example_fences_match README.md)" ]; then
  note "check-docs self-test: a README fence differing from its example was not caught"
fi
rm -rf "$selftest"

echo "checking the README feature table…"
# Each row names a crate and one or more flags; the crate's manifest must
# declare them. Renaming `chronix-streaming`'s `flight` to `arrow` left the
# row behind, and nothing else in this file reads a feature name.
# `while` after a pipe runs in a subshell, where `note`'s `fail=1` would be
# lost — the check would print the problem and still exit 0. Feed it from a
# here-string so the loop stays in this shell.
rows=$(sed -n '/^| Crate | Flag |/,/^$/p' README.md | grep -E '^\| `')
while IFS= read -r row; do
    [ -n "$row" ] || continue
    crates=$(printf '%s' "$row" | cut -d'|' -f2 | grep -oE '`[a-z0-9-]+`' | tr -d '`')
    flags=$(printf '%s' "$row" | cut -d'|' -f3 | grep -oE '`[a-z0-9-]+`' | tr -d '`')
    for crate in $crates; do
        manifest="crates/$crate/Cargo.toml"
        if [ ! -f "$manifest" ]; then
            note "README feature table names unknown crate '$crate'"
            continue
        fi
        for flag in $flags; do
            if ! sed -n '/^\[features\]/,/^\[[a-z]/p' "$manifest" | grep -qE "^$flag *="; then
                note "README says '$crate' has flag '$flag'; $manifest does not declare it"
            fi
        done
    done
done <<EOF
$rows
EOF

echo "checking for internal references…"
# `specs/`, `.specify/` and `.claude/` are the Spec Kit feature specifications
# and the machinery that writes them — gitignored like `concepts/`, and a dead
# end for the same reader. The leading boundary keeps `foo-specs/` and the like
# from matching.
if grep -rnE '(^|[^A-Za-z0-9_-])(concepts/|specs/|\.specify/|\.claude/)' \
     $PUBLISHED_REACHABLE \
     Cargo.toml crates .github 2>/dev/null; then
  note "a published artifact references the internal architecture notes or feature specifications"
fi
# The same reference without the directory. `See ROADMAP.md` in a file that
# ships inside the crate sends a reader to a document that is not in it, and
# the check above cannot see it because the path is absent. Found in a
# `.cedarschema` — which is also why this one is not limited to `*.rs`: a
# guard's scope is part of its question, and the last scope that was too
# narrow was this script's own.
if grep -rnE '\b(ROADMAP|QUALITY|DECISIONS|RISKS|STORAGE|QUERY|SERVER|ARCHITECTURE|DATA_MODEL|OVERVIEW|SECURITY|ANALYTICS|STREAMING|ENCODING|CLUSTER|DESIGN_PARTNER|MARKET_LANDSCAPE)\.md\b' \
     crates 2>/dev/null; then
  note "a file inside a published crate names an architecture note, which is not published with it"
fi
if grep -rnE '\b[DR][0-9]{1,3}\b' --include='*.rs' crates 2>/dev/null; then
  note "a doc comment cites a D/R identifier, which resolves only in concepts/"
fi
# A manifest ships in the tarball too, and a `##` line in `[features]` is
# rendered on docs.rs by `document-features` — `(D6)` there reached the crate
# page. Same rule, the scope `*.rs` did not cover.
if grep -rnE '\b[DR][0-9]{1,3}\b' --include='Cargo.toml' crates 2>/dev/null; then
  note "a manifest cites a D/R identifier, which resolves only in concepts/"
fi
# The same citation in prose is the same defect: `concepts/` is not published,
# so "see D41" sends a reader nowhere. Scanned separately because the cluster
# pages legitimately draw R1/R2/R3 as *region* names in ASCII diagrams, which
# a bare identifier scan cannot tell apart from a citation.
if grep -rnE '\((D[0-9]{1,3}(, ?[DR][0-9]{1,3})*)\)|\bsee [DR][0-9]{1,3}\b' \
     README.md CONTRIBUTING.md site/content 2>/dev/null; then
  note "a published document cites a D/R identifier, which resolves only in concepts/"
fi

# ── 4b. Every documented install line must work ──────────────────────
# `cargo install chronixd` was documented for a release in which `chronixd`
# was not on crates.io, so the first command a server user copied failed. A
# `cargo install chronix…` line must name a crate the workspace publishes.
echo "checking install lines…"
publishable=$(cargo metadata --format-version 1 --no-deps 2>/dev/null \
  | python3 -c 'import json,sys; print("\n".join(p["name"] for p in json.load(sys.stdin)["packages"] if p.get("publish") is None))')
unpublished_installs() {
  grep -rhoE 'cargo install chronix[a-z0-9_-]*' "$@" 2>/dev/null \
    | awk '{print $3}' | sort -u \
    | while read -r crate; do grep -qx "$crate" <<<"$publishable" || echo "$crate"; done
}
for crate in $(unpublished_installs $PUBLISHED_REACHABLE); do
  note "docs say 'cargo install $crate', and $crate is not published"
done
# The guard guards itself: a line naming an unpublished crate must be caught.
selftest=$(mktemp)
echo 'cargo install chronixd-cluster' > "$selftest"
[ -n "$(unpublished_installs "$selftest")" ] \
  || note "the install-line check no longer catches an unpublished crate"
rm -f "$selftest"

# ── 4b. Published docs describe the present, not a history or a backlog ─
# A page states what Chronix does now. "Used to", "since 0.x", audit-pass
# numbers and "planned for" belong in CHANGELOG.md (not scanned) or nowhere. The phrases are narrow on purpose: "not yet materialised" is a
# state, "not yet implemented" is a backlog. Rust is scanned only in doc
# comments (`//!`, `///`), which docs.rs renders.
echo "checking that published docs carry no history or backlog…"
history_re='\b(used to (be|have|say|return|accept|refuse|read|write|keep|run|ship|scan|work|live|default|treat|mean|count|report|answer|cite|name|claim|list|print|document)|since v?0\.[0-9]|was changed|coming soon|will be added|on the roadmap|(audit )?pass [0-9]{2}|not yet (implemented|supported|available|built)|no longer (supported|exists|exist|available|works|work|needed)|planned for|in a future (release|version))\b'
history_hits=$(
  { grep -rniE "$history_re" site/content README.md CONTRIBUTING.md \
      dashboards/README.md sdks/python/README.md 2>/dev/null || true
    grep -niE "$history_re" Cargo.toml crates/*/Cargo.toml 2>/dev/null || true
    # Published crates only, and only their `src/`: tests, examples and the
    # frozen tier are not rendered on docs.rs.
    for c in $(scripts/publish-order.sh 2>/dev/null); do
      grep -rnE '^\s*//[!/]' --include='*.rs' "crates/$c/src" 2>/dev/null \
        | grep -iE "$history_re" || true
    done
  }
)
if [ -n "$history_hits" ]; then
  printf '%s\n' "$history_hits" | sed 's/^/    /' | head -40
  note "published docs narrate history or a backlog — state the current behaviour"
fi

# ── 5. Deleted subsystems must stay deleted in prose ────────────────────
# The GPU backend, the WASM plugin runtime and the in-house dashboards were
# all built and then removed; each lingered in the docs afterwards.
echo "checking for removed subsystems…"
if grep -rniE '\b(wgpu|WGSL|wasmtime|GPU acceleration|GPU compute)\b' $PUBLISHED 2>/dev/null \
     | grep -viE 'no GPU backend|why there is no|was built and then|deleted'; then
  note "documentation describes a subsystem that was removed"
fi

# The warm tier was cut (D77). The pages may explain that it is gone; they may
# not describe it as something an operator can configure or call.
if grep -rniE 'warm_tier_migrate|WarmTierConfig|warm_after|shards_to_warm' \
     $PUBLISHED 2>/dev/null; then
  note "documentation describes the warm tier, which was removed"
fi

# Every public facade method the docs name in prose must exist. The docs have
# outlived an API twice: `warm_tier_migrate` survived its own deletion in three
# pages, and a `rollup_registry.json` that is no longer written was still
# documented as where the watermark lives.
echo "checking documented facade methods…"
facade_methods=$(
  grep -rhoE '^\s*pub (async )?fn [a-z_0-9]+' crates/chronix/src/db/*.rs crates/chronix/src/*.rs \
    | sed -E 's/.*fn //' | sort -u
)
for m in $(grep -rhoE 'db\.[a-z_0-9]+\(' $PUBLISHED concepts 2>/dev/null \
             | sed -E 's/^db\.//; s/\($//' | sort -u); do
  case "$m" in
    # Builder and iterator chains, not facade methods.
    query|iter|next|collect|unwrap|clone|schema|sql|promql) continue ;;
  esac
  if ! printf '%s\n' "$facade_methods" | grep -qx "$m"; then
    note "documentation calls db.$m(), which is not a public method"
  fi
done


# ── 6. Documented configuration keys must exist ─────────────────────────
# The whole "Configuration Reference" was fiction: `[storage.objstore]`,
# `[storage.tiering]`, `[storage.warm]`, `[compute]`, `admission.*` and
# `segment.*` were documented with defaults and units, and none of them was a
# field of any config struct. Every configuration struct is
# `deny_unknown_fields`, so an operator following the docs got a startup error
# rather than the behaviour the page described.
#
# Scope: TOML blocks on the pages that document configuration. Keys elsewhere
# are illustrative payloads, not settings.
echo "checking documented configuration keys…"
# Every `pub` field in the tree, so a setting on a nested struct in any
# crate resolves. A documented key that matches none of them is a key an
# operator would copy into a config that does nothing.
config_fields=$(
  grep -rhoE '^[[:space:]]+pub [a-z_0-9]+:' crates/ \
    | sed -E 's/^[[:space:]]+pub //; s/://' | sort -u
)

# The cluster tier is frozen; `guides/ingest.md` shows Telegraf's own output
# config, which is not ours.
for page in $(find site/content -name '*.md' | sort); do
  case "$page" in
    */cluster.md|*/ingest.md) continue ;;
  esac
  [ -f "$page" ] || continue
  keys=$(awk '/^```toml/ {t=1; next} /^```/ {t=0} t' "$page" \
         | { grep -oE '^[a-z_0-9.]+[[:space:]]*=' || true; } \
         | sed -E 's/[[:space:]]*=$//' | sort -u)
  for key in $keys; do
    # Section prefixes are stripped: `auth.jwt.issuer` is `issuer`.
    leaf=${key##*.}
    grep -qx "$leaf" <<<"$config_fields" \
      || note "$page documents setting '$key', which is not a field of any config struct"
  done
done

# ── 8. A documented setting must be *read* somewhere ────────────────────
# Check 7 asks whether a documented key names a real field; this asks whether
# anything ever looks at it. Eleven did not — the whole `[multivariate]`
# section, four `[analytics]` defaults and the per-measurement overrides were
# parsed, validated and documented, and read by nothing, so a value set there
# changed no behaviour and raised no error. That is the failure mode of every
# setting: it does not fail, it is simply ignored.
echo "checking that documented settings are read…"
for page in $(find site/content -name '*.md' | sort); do
  case "$page" in
    */cluster.md|*/ingest.md) continue ;;
  esac
  [ -f "$page" ] || continue
  keys=$(awk '/^```toml/ {t=1; next} /^```/ {t=0} t' "$page" \
         | { grep -oE '^[a-z_0-9.]+[[:space:]]*=' || true; } \
         | sed -E 's/[[:space:]]*=$//' | sort -u)
  for key in $keys; do
    leaf=${key##*.}
    # Where is it named, other than in the `src/config.rs` that declares it?
    #
    # The exclusion is anchored on `src/` deliberately. It used to be a bare
    # `config\.rs$`, which also threw away `tests/documented_config.rs` — the
    # one file whose whole purpose is to prove that a documented key reaches
    # the engine. So a key that is *only* translated into an engine setting
    # inside the config module, and proved by that test, was reported as read
    # by nothing. A guard's question is as narrow as its wording.
    #
    # No `head` on this pipeline: it closes the pipe while `grep -r` is still
    # writing, and the SIGPIPE that follows fails the script under
    # `pipefail` — which is how this check passed locally and exited 2 in CI.
    # The second `grep` consumes the whole stream, so nothing is left writing
    # into a closed pipe.
    users=$(grep -rl "\b${leaf}\b" crates/ --include='*.rs' 2>/dev/null \
            | { grep -vE 'src/config\.rs$' || true; })
    if [ -z "$users" ]; then
      note "$page documents setting '$key', which no code outside a config module reads"
    fi
  done
done

# ── 12. Every setting a config struct accepts must be read ──────────────
# Check 11 asks the question from the documentation's side: of the keys a
# TOML block shows, which does no code read? This asks it from the struct's
# side, and the two are not the same set — a field can be absent from the
# documentation and still be **accepted from a file**, because
# `deny_unknown_fields` is what an operator reads as "this key works".
#
# `[analytics]` carried four of those: `default_forecast_model`,
# `default_anomaly_method`, `default_confidence_level` and
# `default_anomaly_threshold` each had a `#[serde(default)]`, a validated
# type and no reader anywhere. A file could set
# `default_confidence_level = 0.99`, be accepted, and get 0.95 for ever.
# D132 had already decided to delete them and deleted seven of the eleven
# settings it named — the four that survived are the four the compiler could
# not miss, because an unused *struct field with a serde default* is no more
# visible than an unused dependency (R53).
#
# The discriminator is **field access**, not mention. A field read only
# inside its own config module — `self.database.shard_duration_secs`
# converted to a `Duration` on the way to the engine builder — is read, and
# check 11's "outside a config module" wording would call it dead. A field
# nothing ever writes `.name` against is dead wherever it is declared.
echo "checking that every configuration field is read…"
for cfg in crates/*/src/config.rs; do
  [ -f "$cfg" ] || continue
  fields=$(grep -oE '^    pub [a-z_0-9]+:' "$cfg" | sed -E 's/^    pub //; s/:$//' | sort -u)
  for field in $fields; do
    # `|| true` inside the substitution, not after it: `grep` exits 1 when it
    # finds nothing, which under `set -e` and `pipefail` ends the script —
    # silently, and precisely on the field this check exists to report.
    n=$({ grep -rhoE "\.${field}\b" crates/ --include='*.rs' 2>/dev/null || true; } | wc -l | tr -d ' ')
    if [ "$n" -eq 0 ]; then
      note "$cfg declares setting '$field', which nothing ever reads — a file may set it and be ignored"
    fi
  done
done

# ── 13. One name, one meaning, within a crate ───────────────────────────
# A crate exporting two public types with the same name is a question nobody
# answered. Three pairs existed and each was locally sensible: two
# `AccuracyMetrics` (a forecast scorecard and a model-version record), two
# `DriftReport` (a sensor's clock drifting and a model's accuracy drifting),
# and two `ZoneMapOp` with different operator sets at two levels of one
# pruning ladder. Nothing breaks, so nothing surfaces it — until a caller
# holds both and reads "expected `DriftReport`, found `DriftReport`".
#
# Scope is per crate, because two crates may legitimately name the same
# concept, and the re-exporting facade is where that gets resolved.
echo "checking for duplicate public type names within a crate…"
for crate_src in crates/*/src; do
  crate=$(basename "$(dirname "$crate_src")")
  dupes=$(
    { grep -rhoE '^pub (struct|enum|trait) [A-Z][A-Za-z0-9_]*' "$crate_src" --include='*.rs' 2>/dev/null || true; } \
      | awk '{print $3}' | sort | uniq -d
  )
  for name in $dupes; do
    where=$({ grep -rlE "^pub (struct|enum|trait) $name\b" "$crate_src" --include='*.rs' 2>/dev/null || true; } | tr '\n' ' ')
    note "$crate declares two public types named '$name' ($where) — one name, two meanings"
  done
done

# ── 14. No test leaks its temporary directory ───────────────────────────
# `tempfile::TempDir` cleans up when it drops. A helper that opens a database
# and returns only the handle has to keep the directory alive somehow, and the
# tempting way is `std::mem::forget(dir)` — which works, and leaves a
# directory of database files behind on **every run, on every machine**. Two
# helpers did this; between them they filled a disk during the pass that found
# it, which is the cheapest possible way to learn it.
#
# `into_path()` and `keep()` are the same thing by another name: both consume
# the `TempDir` and disarm the cleanup.
#
# The fix is always the same shape — return the directory beside the handle and
# let the caller own the lifetime — so this refuses the shortcut rather than
# asking anyone to remember.
echo "checking that no test leaks a temporary directory…"
# Comment lines are stripped first. The first version of this check matched
# the doc comments *explaining the fix* — a guard tripping over prose about
# itself, which is the second time that has happened in this script.
leaks=$(
  { grep -rnE 'mem::forget\s*\(\s*[a-z_]*dir|TempDir[^;]*\.(into_path|keep)\(\)' \
      crates --include='*.rs' 2>/dev/null || true; } \
    | { grep -vE ':[0-9]+:\s*(//|/\*|\*)' || true; }
)
if [ -n "$leaks" ]; then
  printf '%s\n' "$leaks" >&2
  note "a test disarms a TempDir's cleanup — return the directory beside the handle instead"
fi

if [ "$fail" -eq 0 ]; then
  echo "documentation matches the tree"
else
  echo
  echo "documentation drift detected — see above" >&2
fi
exit "$fail"
