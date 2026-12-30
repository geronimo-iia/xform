# Contributing

## Prerequisites

- Rust stable (see `rust-toolchain.toml` for the pinned version, currently `1.100.1`)
- `cargo-deny` for supply chain checks: `cargo install cargo-deny`
- Optional: `cargo-make` to run `cargo make check` or `cargo make ci` from `Makefile.toml`

## Development workflow

Run the checks enforced by CI before opening a PR:

```bash
cargo fmt --all -- --check
cargo check --no-default-features --features alloc
cargo check --no-default-features --features "alloc bt"
cargo check --no-default-features --features "alloc bt-dsl"
cargo check --no-default-features --features "alloc bt-dsl-json"
cargo check --no-default-features --features all
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
cargo test --all-targets
cargo test --all-features
cargo test --doc --all-features
cargo deny check
```

If `cargo-make` is installed, `cargo make check` runs all build, feature-matrix, lint, doc, and test steps above.

## Commit style

Conventional commits, single line: `type(scope): short description`

Types: `feat`, `fix`, `docs`, `refactor`, `test`, `ci`, `chore`

No body, no bullet lists.

## Design first

Before implementing a new primitive or extension:

1. Read the relevant doc in `docs/guides/` or `docs/macros/` to understand the model.
2. Open an issue describing the addition and how it fits existing traits and feature flags.
3. Wait for discussion before writing code.

Trait or DSL schema changes require updating the matching docs in the same PR.

## Pull requests

- One logical change per PR.
- Add tests for new behavior, including `#![no_implicit_prelude]` coverage for macro changes.
- Keep `#![forbid(unsafe_code)]` and `#![no_std]` + `alloc` compatibility on core, `bt`, `bt-dsl`, and `bt-dsl-json`.
- Fix all `clippy::pedantic` warnings (`-D warnings` in CI).
- Keep PRs small.

## Pre-Release Checklist

Before tagging a release:

- [ ] Formatting passes: `cargo fmt --all -- --check`
- [ ] Feature matrix passes: `alloc`, `alloc bt`, `alloc bt-dsl`, `alloc bt-dsl-json`, and `all`
- [ ] Clippy passes: `cargo clippy --all-targets -- -D warnings` and `--all-features`
- [ ] Docs build cleanly: `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features`
- [ ] Tests pass: `cargo test --all-targets`, `cargo test --all-features`, and `cargo test --doc --all-features`
- [ ] Supply chain clean: `cargo deny check`
- [ ] Dry-run publish succeeds: `cargo publish --dry-run`
- [ ] `CHANGELOG.md` entry written and `[Unreleased]` updated
- [ ] Version bumped in `Cargo.toml`

## Reporting issues

Include: Rust version (`rustc --version`), enabled Cargo features, minimal reproduction, and expected vs actual behavior.
