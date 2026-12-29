# Security Policy

## Supported Versions

Only the latest minor release receives security fixes.

| Version | Supported |
|---|---|
| `0.2.x` | yes |
| `< 0.2` | no |

## Reporting a Vulnerability

Do not open a public issue for security vulnerabilities.

Report vulnerabilities privately through GitHub Security Advisories:
https://github.com/geronimo-iia/xform/security/advisories/new

Include the following details in your report:

- `xform` version and enabled Cargo features (e.g., `std`, `bt`, `futures`, `tokio`, `serde`, `tracing`).
- Rust toolchain version (`rustc --version`).
- A minimal reproducible example or proof of concept.
- Expected impact (panic/DoS on untrusted input, infinite loop, memory exhaustion, or soundness issue in dependencies).

Expect an initial acknowledgement within 5 business days and a status update as the issue is triaged. Once a fix is ready, a patched release and advisory will be published.

## Security Model and Automated Checks

- `xform` enforces `#![forbid(unsafe_code)]` at the crate root.
- Default builds (`std`) and `#![no_std]` + `alloc` builds have zero external dependencies and no procedural macros.
- Optional features (`futures`, `tokio`, `serde`, `tracing`) pull in external crates checked in CI via `cargo-deny` and `cargo-audit` (`.github/workflows/ci.yml`).
- Behavior tree loops (`retry_until_success`, `retry_until_failure`, `repeat_while`, `repeat_until`, `do_while`) and unbounded channel buffering in caller code can spin or exhaust memory if driven with untrusted predicates or inputs; bound retries, timeouts, and channel capacities at the application boundary.
