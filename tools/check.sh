#!/bin/sh
# Project checks (format, lint, tests). Exit non-zero on failure.
set -e
cd "$(dirname "$0")/.."
team lint
nix develop -c cargo build --workspace --all-targets
nix develop -c cargo test --workspace
