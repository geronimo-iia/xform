# Contributing

## Prerequisites

- Rust stable (see `rust-toolchain.toml` for pinned version)
- `cargo-deny` for supply chain checks: `cargo install cargo-deny`

## Development workflow

```bash
cargo test          # run all tests
cargo clippy        # lint
cargo fmt           # format
cargo deny check    # supply chain (licenses + advisories)
```

All four must pass before opening a PR.

## Commit style

Conventional commits, single line: `type(scope): short description`

Types: `feat`, `fix`, `docs`, `refactor`, `test`, `chore`

No body, no bullet lists.

## Design first

This library is design-driven. Before implementing a new primitive or extension:

1. Read the relevant doc in `docs/` to understand the intended model
2. Open an issue describing the addition and how it fits the unified protocol
3. Wait for discussion before writing code

Trait design changes (new variants, changed signatures) require updating the design doc in the same PR.

## Pull requests

- One logical change per PR
- Tests required for new behaviour
- `cargo clippy` warnings are treated as errors in CI
- Keep PRs small — large diffs are hard to review correctly

## Pre-Release Checklist

Before tagging a release:

- [ ] All tests pass: `cargo test --all-features`
- [ ] Formatted: `cargo fmt --check`
- [ ] No lint issues: `RUSTFLAGS="-D warnings" cargo clippy --all-targets`
- [ ] Supply chain clean: `cargo deny check`
- [ ] Dry-run publish succeeds: `cargo publish --dry-run`
- [ ] `CHANGELOG.md` entry written and `[Unreleased]` section cleared
- [ ] Version bumped in `Cargo.toml`

## Reporting issues

Include: Rust version (`rustc --version`), minimal reproduction, expected vs actual behaviour.
