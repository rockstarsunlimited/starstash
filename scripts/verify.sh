#!/usr/bin/env bash
set -euo pipefail
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo check --no-default-features
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
