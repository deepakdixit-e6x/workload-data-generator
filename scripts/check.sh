#!/bin/sh
# Lint, format check and tests. Run before every commit.
set -e
cd "$(dirname "$0")/.."
uv run ruff check packages
uv run ruff format --check packages
uv run pytest -q
uv run python scripts/build_engine_docs.py --check
uv run python scripts/build_schemas.py --check
# each package ships the repository's LICENSE unchanged
for d in packages/*/; do cmp -s LICENSE "${d}LICENSE" || { echo "${d}LICENSE differs from LICENSE"; exit 1; }; done
cargo fmt --manifest-path engine/Cargo.toml --all --check
cargo clippy --manifest-path engine/Cargo.toml --all-targets --quiet -- -D warnings
cargo test --manifest-path engine/Cargo.toml --release --quiet
