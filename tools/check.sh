#!/bin/sh
# Project checks (format, lint, tests, flake checks: cpvd units, socket activation, Home Manager module).
# Exit non-zero on failure.
set -e
cd "$(dirname "$0")/.."
if [ -f .claude/team.conf ]; then team lint; fi
nix develop -c cargo build --workspace --all-targets
nix develop -c cargo test --workspace
nix flake check
