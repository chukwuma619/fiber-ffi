# Security Policy

## Scope

`fiber-ffi` handles sensitive key material, `unsafe` C ABI boundaries, and CKB Light Client verification state, including:

- CKB secret key loading and `FIBER_SECRET_KEY_PASSWORD` encryption handling
- `unsafe extern "C"` FFI pointers, string ownership, and callback lifetimes (`crates/fiber-ffi/src/abi/`)
- Embedded CKB Light Client verification invariants and bounded peer-funding liveness checks (`crates/fiber-ffi/src/ckb_light_client/`)

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities.

Instead, report security issues privately using GitHub's **Private Vulnerability Reporting** ("Report a vulnerability" under the repository's **Security** tab) or contact the maintainers directly.

When reporting an issue, please include:

- A clear description of the vulnerability and affected files/functions
- Feature flags and platform/architecture (e.g., `disable-ckb-rpc`, Android `arm64-v8a`, iOS)
- Minimal reproduction steps or a proof-of-concept test

We will acknowledge receipt promptly and coordinate a fix and disclosure timeline with you.
