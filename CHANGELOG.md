# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- Reorganized the repository into a lean Cargo workspace (`crates/fiber-ffi`), keeping `examples/c-demo`, `crates/fiber-ffi/examples/rust-native.rs`, and `tests/e2e`.
- Modularized `crates/fiber-ffi/src/lib.rs` into `abi/` and `runtime/` submodules, and split `ckb_light_client/rpc_router.rs` into focused `rpc_router/` submodules.
- Enforced mutual exclusion between RocksDB and SQLite Light Client storage backends in `build.rs`.
- Added open-source documentation (`docs/architecture.md`, `docs/c-api.md`, `docs/configuration.md`), community templates, `CONTRIBUTING.md`, `SECURITY.md`, `CODE_OF_CONDUCT.md`, Dependabot config, and a tag-based release workflow (Linux, macOS, iOS, and Android).

### Removed

- Removed personal workspace notes (`AGENTS.md`), draft blog outline, standalone `tools/fiber-demo-cli` demo binary, and the standalone Android/iOS sample GUI apps (native mobile library targets remain in the root `Makefile` and release workflow).

## [0.9.0] - 2026-12-16

### Added

- Native Rust API (`fiber_ffi::native`) and typed C ABI (`fiber_ffi.h`) for Nervos Fiber Network nodes.
- Embedded CKB Light Client integration (`disable-ckb-rpc` / `ckb-light-client`), wallet-history discovery, `fiber_prepare_ckb` progress callbacks, readiness/balance queries, and operational lag tolerance.
- Example integrations for Rust CLI (`tools/fiber-demo-cli`), C (`examples/c-demo`), Android, iOS, and E2E smoke tests.
