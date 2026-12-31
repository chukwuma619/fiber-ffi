# fiber-ffi

Native Rust and C FFI wrapper for [Fiber](https://github.com/nervosnetwork/fiber), designed for embedding a Fiber Network node in Rust applications, C/C++ hosts, Android, and iOS.

## Overview

`fiber-ffi` exposes two layers from a single crate (`crates/fiber-ffi`):

- **Safe Rust API (`fiber_ffi::native`)**: `FiberNode` runs the node on a dedicated runtime thread while exposing async typed RPC methods (`node_info`, `open_channel`, `send_payment`, `new_invoice`, etc.) using Fiber's request and response types.
- **C ABI (`crates/fiber-ffi/include/fiber_ffi.h`)**: Stable C functions and option structs compiled into `libfiber_ffi.so` / `libfiber_ffi.dylib` for mobile and C/C++ embedders.

An optional embedded **CKB Light Client** backend (`disable-ckb-rpc` / `ckb-light-client`) translates Fiber's CKB RPC calls to in-process Light Client queries so client devices do not need to run or trust a full CKB node RPC.

See [docs/architecture.md](docs/architecture.md) for lifecycle details.

## Repository Layout

| Path | Purpose |
| --- | --- |
| [`crates/fiber-ffi`](crates/fiber-ffi) | Core library crate (`cdylib` + `rlib`) and canonical C header (`include/fiber_ffi.h`) |
| [`examples/c-demo`](examples/c-demo) | C11 background daemon example controlled via `fnn-cli` |
| [`tests/e2e`](tests/e2e) | End-to-end CKB Light Client smoke harness |
| [`docs`](docs) | Architecture, C API, configuration, and Light Client integration docs |

## Quickstart

### Prerequisites

- Rust toolchain pinned by [`rust-toolchain.toml`](rust-toolchain.toml) (`1.95.0`)
- A C11 compiler (`cc`) for C examples and tests
- Platform toolchains for mobile builds: Xcode (iOS) or Android NDK with `ANDROID_NDK_HOME` (Android)

### Rust (`rlib`)

Add `fiber-ffi` to your `Cargo.toml` and use `fiber_ffi::native::FiberNode`:

```rust,no_run
use fiber_ffi::native::{FiberNode, StartOptions};

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let node = FiberNode::start(StartOptions::new("config.yml"))?;
let info = node.node_info().await?;
println!("node: {:?}", info.node_id);
node.stop()?;
# Ok(())
# }
```

Run the minimal Rust example:

```sh
cargo run -p fiber-ffi --example rust-native -- path/to/config.yml
```

### C Demo

```sh
make -C examples/c-demo
make -C examples/c-demo run
```

See [examples/c-demo/README.md](examples/c-demo/README.md) for details.

### iOS

Requires macOS with full Xcode installed (not Command Line Tools alone).

```sh
make build-ios          # device (aarch64-apple-ios)
make build-ios-sim      # Apple Silicon simulator (aarch64-apple-ios-sim)
```

Outputs:

- `target/aarch64-apple-ios/release/libfiber_ffi.dylib`
- `target/aarch64-apple-ios-sim/release/libfiber_ffi.dylib`
- Header: [`crates/fiber-ffi/include/fiber_ffi.h`](crates/fiber-ffi/include/fiber_ffi.h)

Both dylibs are linked with `@rpath/libfiber_ffi.dylib` as their install name for embedding into an app bundle's `Frameworks/`. By default `MOBILE_FEATURES` enables `sqlite,disable-ckb-rpc,light-client-sqlite`; pass `MOBILE_FEATURES="sqlite"` for external-RPC mode.

### Android

Point `ANDROID_NDK_HOME` to your Android NDK (works on Linux, macOS, and WSL):

```sh
export ANDROID_NDK_HOME=/path/to/android-ndk
make build-android
```

Outputs:

- `target/aarch64-linux-android/release/libfiber_ffi.so` (`arm64-v8a`)
- Header: [`crates/fiber-ffi/include/fiber_ffi.h`](crates/fiber-ffi/include/fiber_ffi.h)

The library is linked with 16 KB ELF LOAD segment alignment (`-Wl,-z,max-page-size=16384`) for Android 15+ 16 KB page-size devices and uses vendored OpenSSL. By default `MOBILE_FEATURES` enables `sqlite,disable-ckb-rpc,light-client-sqlite`; pass `MOBILE_FEATURES="sqlite"` for external-RPC mode.

## Feature Flags

| Feature | Default | Description |
| --- | --- | --- |
| `rocksdb` | Yes | Enables RocksDB storage in `fnn` (and `ckb-light-client-lib` if enabled) |
| `watchtower` | Yes | Enables the built-in watchtower actor |
| `sqlite` | No | Uses SQLite storage in `fnn` (recommended for mobile builds) |
| `ckb-light-client` | No | Alias for `disable-ckb-rpc`; enables the embedded CKB Light Client |
| `disable-ckb-rpc` | No | Replaces external CKB RPC with the in-process Light Client + gateway |
| `light-client-rocksdb` | No | Enables RocksDB storage for `ckb-light-client-lib` |
| `light-client-sqlite` | No | Enables SQLite storage for `ckb-light-client-lib` |
| `ckb-light-client-portable` | No | Portable RocksDB Light Client for cross-CPU desktop/CI binaries |
| `portable` | No | Enables `fnn/portable` |
| `metrics` | No | Enables `fnn/metrics` |

`build.rs` enforces that `disable-ckb-rpc` has at least one Light Client storage backend enabled, and rejects enabling RocksDB and SQLite Light Client backends at the same time.

> **Upstream Fiber Dependency Note**: `crates/fiber-ffi/Cargo.toml` temporarily pins `fnn` to a JIT-enabled fork commit (`fce76d97`, branch `feat/jit-channel`) until those APIs are upstreamed to `nervosnetwork/fiber`.

## Documentation

- [Architecture & Lifecycle](docs/architecture.md)
- [C API Guide](docs/c-api.md)
- [Configuration Reference](docs/configuration.md)
- [Embedded CKB Light Client Design](docs/ckb-light-client.md)

## Credits

The embedded CKB Light Client gateway comes from joii2020's dev.ckb-light-cli branch (merged in #1). MIT licensed, see LICENSE.

## Contributing & Security

- [Contributing Guide](CONTRIBUTING.md)
- [Security Policy](SECURITY.md)
- [Code of Conduct](CODE_OF_CONDUCT.md)
- [Changelog](CHANGELOG.md)
- [MIT License](LICENSE)
