# Contributing to `fiber-ffi`

Thank you for contributing! Please review the workspace layout and local verification steps below before opening a pull request.

## Toolchain & Prerequisites

- Rust toolchain pinned in [`rust-toolchain.toml`](rust-toolchain.toml) (`1.95.0`, with `rustfmt` and `clippy`)
- C11 compiler (`cc`) for validating [`crates/fiber-ffi/include/fiber_ffi.h`](crates/fiber-ffi/include/fiber_ffi.h) against C consumers
- Optional for mobile / E2E builds:
  - Android NDK (`ANDROID_NDK_HOME`) for `make build-android`
  - Xcode for `make build-ios` / `make build-ios-sim`
  - `ckb`, `ckb-cli`, `curl`, `nc`, `pkill`, `python3`, and a Fiber checkout (`FIBER_SOURCE_DIR`) for `make test-e2e`

## Workspace Layout

- `crates/fiber-ffi/`: Core `cdylib` + `rlib` library and canonical C header (`include/fiber_ffi.h`)
- `examples/c-demo/`: C11 background daemon example
- `tests/e2e/`: End-to-end CKB Light Client smoke tests

## Local Verification

Run formatting, clippy, C header checks, and unit tests across the supported feature matrix before submitting a PR:

```sh
cc -fsyntax-only -std=c11 -Wall -Wextra -Wpedantic -pthread -Icrates/fiber-ffi/include examples/c-demo/main.c
cc -fsyntax-only -std=c11 -Wall -Wextra -Wpedantic -pthread -Icrates/fiber-ffi/include tests/e2e/light-client/ffi_smoke.c

cargo fmt --all -- --check

cargo clippy -p fiber-ffi --all-targets -- -D warnings
cargo clippy -p fiber-ffi --all-targets --features disable-ckb-rpc -- -D warnings
cargo clippy -p fiber-ffi --all-targets --no-default-features --features sqlite -- -D warnings
cargo clippy -p fiber-ffi --all-targets --no-default-features --features sqlite,disable-ckb-rpc,light-client-sqlite -- -D warnings

cargo test --locked -p fiber-ffi
cargo test --locked -p fiber-ffi --features disable-ckb-rpc
cargo test --locked -p fiber-ffi --no-default-features --features sqlite,disable-ckb-rpc,light-client-sqlite
```

## C ABI Header Changes

`crates/fiber-ffi/include/fiber_ffi.h` is the single source of truth shared by C, Android, and iOS consumers. Whenever you modify any `#[repr(C)]` struct, constant, or `extern "C"` function in `crates/fiber-ffi/src/abi/`:

1. Update `crates/fiber-ffi/include/fiber_ffi.h` to match byte-for-byte.
2. Verify all C consumers compile cleanly with `-Wall -Wextra -Wpedantic`.
