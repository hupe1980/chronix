#!/usr/bin/env bash
#
# Everything CI gates on, in one command, cheapest first.
#
# Usage: ./scripts/preflight.sh [--quick]
#   --quick  skip the examples, Miri and the all-features tests (~3 min instead
#            of ~15); run the full thing before opening a pull request.
set -uo pipefail
cd "$(dirname "$0")/.."

QUICK=0
[ "${1:-}" = "--quick" ] && QUICK=1

fail=0
step() {
    local name=$1; shift
    printf '\n\033[1m── %s\033[0m\n' "$name"
    if "$@"; then
        printf '   ok\n'
    else
        printf '\033[31m   FAILED: %s\033[0m\n' "$name"
        fail=1
    fi
}

# Prose and manifests — seconds, and the commonest thing to forget.
step "documentation vs the tree"   ./scripts/check-docs.sh
step "feature dependencies"        ./scripts/check-features.sh
step "D/R references"              ./scripts/check-references.sh
# The same order and packaging checks a release makes, without uploading.
step "publish order"               ./scripts/publish-order.sh --check
step "crates package"              ./scripts/check-package.sh
step "unused dependencies"         cargo machete

step "formatting"                  cargo fmt --all --check
step "clippy"                      cargo clippy --all-targets -- -D warnings

# The SIMD tiers are per architecture, so lint the one this machine does not
# compile. Clippy needs no linker for a cross target.
step "clippy (other architecture)" bash -c '
    host=$(rustc -vV | sed -n "s/^host: //p")
    case "$host" in
        aarch64-*) other=x86_64-apple-darwin ;;
        x86_64-*)  other=aarch64-apple-darwin ;;
        *)         echo "   skipped: unknown host $host"; exit 0 ;;
    esac
    case "$host" in *-apple-darwin) ;; *)
        other=$(echo "$other" | sed s/apple-darwin/unknown-linux-gnu/) ;;
    esac
    if ! rustup target list --installed 2>/dev/null | grep -qx "$other"; then
        echo "   skipped: rustup target add $other"; exit 0
    fi
    cargo clippy --all-targets --target "$other" -- -D warnings'

# The embedded build has no `sql`, which is on everywhere else.
step "embedded build (no sql)"     cargo clippy -p chronix --no-default-features \
                                       --all-targets -- -D warnings

# A lint inside `#[cfg(feature = …)]` is only seen with that feature on.
# Keep the list in step with CI's "Optional features" job.
step "feature matrix" bash -c '
    set -uo pipefail
    rc=0
    while IFS= read -r spec; do
        [ -z "$spec" ] && continue
        if ! eval "cargo clippy $spec --all-targets -- -D warnings" >/tmp/chronix-fm.log 2>&1; then
            printf "   %s\n" "$spec"
            grep -E "^error" /tmp/chronix-fm.log | head -3
            rc=1
        fi
    done <<SPECS
-p chronix --no-default-features
-p chronix --no-default-features --features pipeline
-p chronix --features streaming
-p chronix --features security
-p chronix --features pipeline
-p chronix --features pipeline,webhook
-p chronix --features object-store
-p chronix --features rust_decimal
-p chronix-core --features rust_decimal
-p chronix-engine --no-default-features
-p chronix-engine --features field-encryption
-p chronix-engine --features object-store
-p chronix-security --no-default-features
-p chronix-streaming
-p chronix-streaming --features arrow
-p chronix-streaming --features webhook
-p chronixd --features all-connectors
-p chronixd --features otlp
-p chronixd --features object-store
SPECS
    exit $rc'

# Neither `check` nor `clippy` resolves intra-doc links.
step "rustdoc links"               env RUSTDOCFLAGS="-D warnings" \
                                       cargo doc --no-deps --workspace --all-features

# With and without the connectors: a `#[cfg]` assertion can hold in only one.
step "tests (default build)"       cargo test
step "tests (connector features)"  cargo test -p chronixd --features kafka,mqtt

if [ "$QUICK" -eq 0 ]; then
    step "tests (workspace, all features)" \
        cargo test --workspace --all-features -- --test-threads=2
    # `cargo run` *skips* an example whose required-features are off, so the
    # feature set here has to be everything.
    step "examples" bash -c '
        set -euo pipefail
        for f in crates/chronix/examples/*.rs; do
            cargo run -q -p chronix --all-features --example "$(basename "$f" .rs)" >/dev/null
        done'

    # Undefined behaviour, and floating point whose last bit is unspecified.
    step "miri (chronix-core)" bash -c '
        if ! rustup toolchain list 2>/dev/null | grep -q nightly; then
            echo "   skipped: no nightly toolchain"; exit 0
        fi
        if ! cargo +nightly miri --version >/dev/null 2>&1; then
            echo "   skipped: rustup +nightly component add miri"; exit 0
        fi
        cargo +nightly miri test -p chronix-core >/dev/null'

    # `fuzz/` is a separate nightly workspace; this only checks that it builds.
    step "fuzz targets build" bash -c '
        if ! rustup toolchain list 2>/dev/null | grep -q nightly; then
            echo "   skipped: no nightly toolchain"; exit 0
        fi
        if ! command -v cargo-fuzz >/dev/null; then
            echo "   skipped: cargo-fuzz not installed"; exit 0
        fi
        cargo +nightly fuzz build >/dev/null'
fi

printf '\n'
if [ "$fail" -eq 0 ]; then
    printf '\033[32mpreflight passed\033[0m\n'
else
    printf '\033[31mpreflight failed — see above\033[0m\n'
fi
exit "$fail"
