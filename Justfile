# Uniji: the commands CI runs, so a local run and CI cannot drift

_default:
    @just --list

# Everything CI checks on the pinned toolchain, but the workflow audit (`just zizmor`)
check: fmt-check lint doc test deny

# Check formatting
fmt-check:
    cargo fmt --all --check

# Format in place
fmt:
    cargo fmt --all

# Clippy, with warnings as errors
lint:
    cargo clippy --workspace --all-targets --all-features --locked -- -D warnings

# Build the docs, with rustdoc's warnings as errors
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked

# Run the tests, then the doc-tests nextest does not run
test:
    cargo nextest run --workspace --all-features --locked
    cargo test --doc --workspace --all-features --locked

# Run Clippy and rustdoc and build the nextest binaries, so the next check starts warm (doc-tests still compile there)
warm: lint doc
    cargo nextest run --workspace --all-features --locked --no-run

# Check advisories, licences, bans and sources
deny:
    cargo deny check

# Lint the workflows for security issues
zizmor:
    zizmor --config .github/zizmor.yml .github/workflows/

# Check that the workspace builds on its minimum supported Rust version
msrv:
    #!/usr/bin/env bash
    set -euo pipefail
    version="$(sed -nE 's/^rust-version = "([^"]+)"/\1/p' Cargo.toml)"
    rustup run "$version" cargo --version > /dev/null 2>&1 || rustup toolchain install "$version" --profile minimal
    RUSTUP_TOOLCHAIN="$version" cargo check --workspace --all-features --locked

# Render the README's demo, dark and light, to assets/ from the tapes in demo/ (needs vhs, ttyd and uniji on PATH, and a demo link)
demo:
    #!/usr/bin/env bash
    set -euo pipefail
    for tool in vhs ttyd uniji; do
      command -v "$tool" >/dev/null || { echo "demo: $tool is not on PATH" >&2; exit 1; }
    done
    link_file="${UNIJI_DEMO_LINK_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/uniji/demo-link}"
    [ -r "$link_file" ] || {
      echo "demo: no link at $link_file; put the uniji://server/add link of a demo daemon there (mode 0600) or point UNIJI_DEMO_LINK_FILE at it" >&2
      exit 1
    }
    work="$(mktemp -d /tmp/uniji-demo.XXXXXX)"
    cleanup() {
      daemon="$(sed -n 's/^pid=//p' "$work/.uniji-demo/daemon.lock" 2>/dev/null || true)"
      if [ -n "$daemon" ]; then kill "$daemon" 2>/dev/null || true; fi
      rm -rf "$work"
    }
    trap cleanup EXIT
    HOME="$work" XDG_CONFIG_HOME="$work/.config" UNIJI_INSTANCE=demo uniji server add "$(head -n 1 "$link_file")" --id demo --name "Uniji demo" > /dev/null
    export UNIJI_DEMO_HOME="$work"
    vhs demo/dark.tape
    vhs demo/light.tape
