# Fiber FFI Embedded CKB Light Client Design

> Status: In progress
>
> Target repository: `fiber-ffi`
>
> Constraint: The initial implementation avoids modifying Fiber and `ckb-light-client` upstream source code.

## 1. Overview

Summary first: **CKB Light Client's built-in RPC cannot cover all CKB RPC methods currently used by Fiber as-is, but the requests Fiber actually needs can be fulfilled by Light Client paired with a local RPC translation service.** Under the "no changes to Fiber" constraint, the following methods require special handling:

- `get_epoch_by_number`: Called indirectly by the CKB SDK used inside Fiber when computing cellbase maturity height. When a locally proven block header exists for the target epoch, the exact epoch is returned; otherwise, only for the maturity epoch query currently issued by the SDK, a conservative, locally provable maturity height is returned.
- `get_live_cell`: First retrieves and verifies the transaction that created the cell via Light Client. Already-tracked scripts continue to be judged by Light Client's UTXO index; for peer-supplied funding inputs that are added ad hoc and not tracked locally, an optional same-chain full-node RPC may be explicitly configured to consult only its `live`/`dead` status, ignoring any cell contents it returns.
- `send_transaction`: Light Client resolves dependencies locally, confirms inputs are still `live`, verifies the transaction, and enqueues it for broadcast. Returning success does not mean a specific full node has accepted it into its mempool or that the transaction is already on-chain.

When the embedded Light Client is enabled, all Fiber CKB RPC requests are handled by the local gateway with no generic error-based fallback forwarding. The only configurable external request is the liveness check for untracked peer funding inputs; chain data, CellDeps, transaction verification, broadcast, and final confirmation remain the responsibility of Light Client. Any other request that cannot be answered reliably returns an explicit `not-ready` or `unsupported` error.

A Cargo feature flag in `fiber-ffi` selects the source of CKB on-chain data:

- Without the Light Client feature enabled: preserves existing behavior. Fiber accesses an external CKB full-node RPC via `CkbConfig.rpc_url`.
- With `disable-ckb-rpc` enabled: starts the embedded Light Client and the local RPC translation service.

When `disable-ckb-rpc` is enabled, `fiber-ffi` will:

1. Start `ckb-light-client-lib` in the current process.
2. Start a local CKB JSON-RPC translation service on a random port on `127.0.0.1`.
3. Have the translation service primarily call Light Client's internal services and local storage APIs; when configured, query `get_live_cell(..., false)` from a same-chain full node only for untracked peer funding inputs.
4. Override `CkbConfig.rpc_url` in memory to point to the local translation service address.
5. Start Fiber through its existing startup flow without modifying Fiber itself.

```mermaid
flowchart LR
    F["Existing Fiber code"] -->|"Local CKB JSON-RPC"| G["CKB RPC translation service"]
    G -->|"Direct Rust API calls"| L["ckb-light-client-lib"]
    G -.->|"Peer input live/dead reference only"| R["Optional full-node RPC"]
    L -->|"CKB P2P network"| P["CKB nodes"]
```

The translation service never disguises unverified data as on-chain fact. It only converts chain data already verified by Light Client into the CKB full-node RPC format expected by Fiber. The conservative `get_epoch_by_number` result is only used for CKB SDK maturity calculation and never allows cells not locally proven mature to enter the candidate set; neither `Consensus` nor script scan progress is ever fabricated.

The embedded Light Client has one single goal: provide the CKB on-chain data, transaction verification, and transaction broadcast required by Fiber in the current process. It is not a general-purpose CKB Light Client and does not serve external processes.

Features are only enabled if they satisfy at least one of the following:

- Fiber directly calls it today.
- It is required to fetch, verify, or broadcast data needed by Fiber.
- It is required to persist sync state, resume execution, or troubleshoot issues.

All other RPCs, network listeners, network protocols, and background tasks remain disabled. If Fiber needs new capabilities in the future, they should be enabled selectively based on Fiber's source code and tests rather than copying `light-client-bin`'s full runtime setup.

## 2. Scope of the Initial Version

This section describes what the initial version must provide and which features are explicitly disabled at runtime.

### 2.1 Required Capabilities

- Implement all CKB RPC methods currently used by Fiber without modifying Fiber's source code.
- Maintain compatibility with existing `fiber_start`, while adding an independent wallet history discovery API and a stable asynchronous `fiber_prepare_ckb` C API. Select the data source via Cargo feature flags. Standard mainnet and testnet runs must not require users to fill out Light Client configuration.
- When `disable-ckb-rpc` is not enabled, build output and existing external RPC behavior remain unchanged.
- When Light Client cannot serve a request, never generically forward it to an external RPC; only the explicit peer input liveness query defined in Section 6.3 is permitted.
- Start only the Light Client services required by Fiber. All unrelated capabilities are off by default with no runtime switch to re-enable them.

### 2.2 Disabled Features

- Do not implement the entire CKB full-node RPC surface; implement only what Fiber uses.
- Do not perform generic "forward on Light Client miss/error" fallbacks. The optional full-node RPC is strictly limited to a predefined peer funding input liveness boundary.
- Do not expose the local RPC translation service's address or port as an external interface. It is solely for Fiber inside the current process.
- Do not support multiple Light Client instances in the same process in the initial version.
- Do not invoke `light-client-bin`, expose a Light Client CLI entrypoint, or start its built-in public RPC server.
- Do not expose Light Client RPCs such as `set_scripts`, `get_scripts`, `get_peers`, `local_node_info`, `fetch_header`, or `fetch_transaction`. When needed, `fiber-ffi` calls internal Rust interfaces directly in-process.
- Do not listen on a CKB P2P port or accept inbound connections; only establish outbound connections to remote CKB nodes.
- Do not enable public addresses, UPnP, port mapping, hole punching, WebSocket P2P, bootnode mode, or outbound peer discovery announcements.
- Do not enable browser/WASM support, wallet UI, block explorer, or generic indexer query features unrelated to Fiber.
- Do not launch a separate Light Client metrics server. Required logs and metrics integrate into `fiber-ffi`'s existing logging/metrics setup.

### 2.3 Core Invariants

When Light Client finds no data, that does not necessarily mean the data does not exist—the relevant range may simply not be synced yet. "Not found" or "spent" may only be returned when coverage of the relevant range is confirmed complete.

Trimming unused components must not relax this invariant. With unrelated features disabled, Fiber's data verification, reorg handling, script scanning, and transaction broadcasting must remain intact.

## 3. Build Flags and Runtime Configuration

Cargo feature flags determine at compile time whether the embedded Light Client is included. A compiled binary cannot switch between external RPC and embedded Light Client modes at runtime.

### 3.1 Cargo Feature Flags

```toml
[features]
default = ["rocksdb", "watchtower"]
disable-ckb-rpc = [
    "dep:ckb-app-config",
    "dep:ckb-async-runtime",
    "dep:ckb-hash",
    "dep:ckb-jsonrpc-types",
    "dep:ckb-light-client-lib",
    "dep:ckb-network",
    "dep:ckb-stop-handler",
    "dep:jsonrpc-core",
    "dep:jsonrpc-http-server",
]
light-client-rocksdb = ["disable-ckb-rpc", "ckb-light-client-lib/rocksdb"]
light-client-sqlite = ["disable-ckb-rpc", "ckb-light-client-lib/sqlite"]
ckb-light-client-portable = ["light-client-rocksdb", "fnn/portable", "dep:ckb-rocksdb"]

[dependencies]
ckb-light-client-lib = { git = "https://github.com/nervosnetwork/ckb-light-client.git", rev = "7e4ebf23adcb6fd338f77940a76651ace119b191", default-features = false, optional = true }
ckb-async-runtime = { version = "=1.1.1", optional = true }
ckb-network = { version = "=1.2.3", optional = true }
ckb-stop-handler = { version = "=1.1.1", optional = true }
jsonrpc-core = { version = "18", optional = true }
jsonrpc-http-server = { version = "18", optional = true }
```

`disable-ckb-rpc` is not included in `default`. Compilation options:

- No extra feature flags: preserves the existing external CKB full-node RPC mode.
- `--features disable-ckb-rpc`: compiles Light Client dependencies and enables the embedded Light Client (default storage uses RocksDB; mobile/cross-platform builds can select `light-client-sqlite`, `light-client-rocksdb`, or `ckb-light-client-portable`).
- `build.rs` explicitly rejects combinations that enable both RocksDB and SQLite light-client storage backends at the same time (for example, `light-client-rocksdb` + `light-client-sqlite`, or `ckb-light-client-portable` + `light-client-sqlite`).

The project pins upstream `ckb-light-client-lib` to a specific commit for reproducible builds.

### 3.2 YAML Configuration

Standard single-funded runs on mainnet and testnet do not require a `ckb_light_client` section. Light Client uses the same `fiber.chain` as Fiber, while data directories, local RPC address, core timeouts, and protocol sets are managed internally by `fiber-ffi`. To avoid rescanning historical scripts for peer-provided old inputs during dual-funded channel opens, configuring a same-chain `peer_funding_liveness_rpc_url` is recommended.

When restoring an old node, importing a funded private key, running on a custom chain, tuning bounded peer/lag parameters, or enabling peer funding liveness checks, configure the optional fields:

```yaml
ckb_light_client:
  # Optional for advanced recovery; defaults to block 0 if neither provided nor persisted.
  # history_start_block: "0x0"

  # Optional. Liveness reference only for untracked peer funding inputs; must be on the same chain as fiber.chain.
  # Returned cell contents are ignored and never used for CellDeps or final transaction verification.
  peer_funding_liveness_rpc_url: "https://testnet.ckbapp.dev/"

  # Optional. Bounded peer/lag tuning parameters:
  # startup_min_peers: 4             # Default 4; must be within 1..=max_outbound_peers
  # max_outbound_peers: 8            # Default 8; must be within 1..=8
  # startup_script_lag_tolerance: 0  # Default 0
  # operational_lag_tolerance: 0     # Default 0 (fiber-demo-cli explicitly sets 6)

  # Optional. Prefer maintaining connections to self-hosted or low-latency regional CKB nodes; must include peer id.
  # Does not disable public peer discovery; at most 8 entries.
  preferred_peers:
    - "/ip4/10.0.0.2/tcp/8114/p2p/..."

  # Required only for custom chains. Mainnet and testnet use built-in CKB bootnodes.
  bootnodes:
    - "..."
```

The following values are fixed inside `fiber-ffi` and cannot be configured via YAML:

- Data directory: `<database_prefix>/ckb-light-client/store`.
- Network directory: `<database_prefix>/ckb-light-client/network`.
- Wallet birthday metadata: `<database_prefix>/ckb/wallet-birthday.json`, bound to network, genesis hash, address, and lock args; once created, it never automatically moves forward.
- Local RPC bind address: fixed to `127.0.0.1:0`, with an OS-assigned ephemeral port.
- P2P network listeners and services: empty `listen_addresses` / `public_addresses` (no inbound connections accepted), outbound connections capped at `max_outbound_peers` (`1..=8`, default `8`; `preferred_peers` are prioritized in addition to normal discovery), and fixed `support_protocols` / CKB protocols.
- Header readiness timeout: 120 seconds.
- Single remote data wait timeout: 8 seconds (must remain shorter than Fiber's fixed 10-second CKB RPC timeout).

The 120-second header readiness timeout does not limit historical script scanning. Scanning scripts from block 0 can take hours and must never hand incomplete data to Fiber simply because 120 seconds elapsed.

The CKB chain is derived directly from `fiber.chain` with no separate chain option, preventing Fiber and Light Client from connecting to different networks. Startup verifies that their genesis hashes match. Mainnet and testnet use bundled CKB bootnodes; when `fiber.chain` points to a custom chain spec file, matching CKB `bootnodes` must be provided or startup is rejected. `preferred_peers` are added to CKB network's whitelist peer list while `whitelist_only` stays disabled: the client actively maintains those connections while continuing to discover independent peers from bootnodes and Discovery for Light Client proof comparison. The filter scheduler never bypasses proof checks; it prioritizes whitelist peers only within candidates that have already proven the current tip. It tracks per-peer filter batch EWMA latency and consecutive failures, rotates peers on request timeouts, applies cooldowns past failure thresholds, and keeps sampling a small number of public nodes for failover and diversity.

Configuration rules:

- Without Light Client enabled: continues using `ckb.rpc_url`, does not start Light Client, and ignores `ckb_light_client`.
- With `disable-ckb-rpc` enabled: `ckb.rpc_url` in YAML is parsed only for compatibility with Fiber's existing config schema and is never retained as an upstream endpoint. In memory, the `rpc_url` passed to Fiber is overwritten with the local gateway address. For dual-funded channels, `peer_funding_liveness_rpc_url` configures the bounded liveness reference.
- YAML cannot override the local RPC address/port, P2P listen/public addresses, or protocol/service lists, and `max_outbound_peers` / `startup_min_peers` are strictly clamped/validated within safe bounds (`1..=8` and `1..=max_outbound_peers`). This prevents the embedded Light Client from being exposed as an external service or misconfigured.

## 4. `fiber-ffi` Internal Modules

```text
src/
  ckb_light_client/
    mod.rs              # Entrypoint and LocalCkbNodeHandle
    config.rs           # Builds LocalLightClientConfig and validates optional settings
    runtime.rs          # Assembles the minimal Light Client runtime required by Fiber
    rpc_server.rs       # Localhost-only JSON-RPC HTTP server (async spawn_blocking handlers)
    rpc_router.rs       # Local RPC implementations, type conversion, and controlled script tracking
```

Internally only `LocalCkbNodeHandle` is exposed to start, query, and stop the local Light Client. Fiber's primary RPC endpoint is always the local gateway; configuration optionally holds only `peer_funding_liveness_rpc_url`:

```rust
struct LocalLightClientConfig {
    // Light Client chain, storage paths, and bounded network/lag options
    peer_funding_liveness_rpc_url: Option<String>,
}

struct LocalCkbNodeHandle {
    rpc_url: String,
    // RPC server, network controller, storage, and Light Client services
}

impl LocalCkbNodeHandle {
    async fn start(/* ... */) -> Result<Self, LocalCkbError>;
    fn rpc_url(&self) -> &str;
    async fn wait_chain_ready(&self, cancel: &CancellationToken) -> Result<(), LocalCkbError>;
    async fn wait_required_scripts(&self, cancel: &CancellationToken) -> Result<(), LocalCkbError>;
    async fn shutdown(self);
}
```

`light-client-bin`'s `RunConfig::execute` is not a reusable library API. Therefore, `runtime.rs` wires together the public types from `ckb-light-client-lib` directly:

- `Storage`
- `Consensus`
- `Peers` and `PendingTxs`
- `SyncProtocol`, `RelayProtocol`, `LightClientProtocol`, and `FilterProtocol`
- `NetworkService` and `NetworkController`
- `LightClientService` and `LightClientChainService`

All of this lives inside `fiber-ffi` without modifying Light Client's source code.

`LightClientNetworkService` is not constructed. Fiber never calls `get_peers` or `local_node_info`; peer counts and sync status are read directly from `NetworkController`, `Peers`, and `Storage` for internal readiness checks and logging.

### 4.1 Minimal Network Scope

Only the following capabilities are retained in the CKB P2P network:

| Capability | Enabled | Reason |
|---|---|---|
| `Identify` | Yes | Confirms remote peer protocol support upon connection and drops incompatible peers; required by the network layer |
| `Ping` | Yes | Detects dead outbound connections |
| `Discovery` | Yes | Finds peers supporting Light Client and block filters starting from bundled bootnodes |
| `Feeler` | Yes | Probes discovered addresses to maintain a healthy outbound peer pool |
| `DisconnectMessage` | Yes | Used by `Ping`, `Feeler`, and peer checks when disconnecting misbehaving/stale peers |
| `LightClientProtocol` | Yes | Verifies latest chain state and fetches headers and transaction proofs by hash |
| `FilterProtocol` | Yes | Scans blocks matching Fiber's registered scripts |
| `SyncProtocol` | Yes | Downloads full blocks that match filter results; does not perform full-node block sync |
| `RelayProtocol` | Yes | Broadcasts transactions created and locally verified by Fiber |
| `Time` and `Alert` | No | Fiber does not read CKB node time-offset warnings or network alerts |
| `HolePunching` | No | No inbound connections are accepted, so hole punching is unnecessary |
| Inbound P2P connections | No | The embedded Light Client does not serve other nodes |
| Public addresses, UPnP, hole punching, and WebSocket | No | Fiber only needs outbound connections to CKB nodes |
| Bootnode mode and external node announcements | No | The embedded Light Client is not a public CKB node |

`NetworkConfig` uses empty `listen_addresses` and `public_addresses`, with `max_peers` and `max_outbound_peers` defaulting to `8` (and YAML `max_outbound_peers` bounded to `1..=8`), establishing outbound connections only. `upnp`, `bootnode_mode`, `discovery_local_address`, and `reuse_tcp_with_ws` are all set to `false`.

Underlying network `support_protocols` are fixed to `Identify`, `Ping`, `Discovery`, `Feeler`, and `DisconnectMessage`. CKB data protocols passed to `NetworkService` are fixed to `LightClient`, `Filter`, `Sync`, and `Relay`. `Time`, `Alert`, `HolePunching`, and other protocols are never registered and cannot be added via YAML.

`RelayProtocol` must remain enabled. `LightClientChainService::send_transaction` only verifies the transaction locally and adds it to the pending broadcast queue; `RelayProtocol` is required to actually send the transaction to remote CKB peers.

### 4.2 Minimal Service Scope

- Never invoke `light-client-bin::RunConfig::execute`, avoiding a full Light Client standalone daemon.
- Do not start Light Client's built-in RPC server.
- Call `set_scripts`, `get_scripts`, `fetch_header`, and `fetch_transaction` only as in-process Rust calls, never as RPC endpoints.
- Register only the Fiber-required methods listed in Section 6 on the local RPC translation server.
- Do not start standalone Light Client log servers, metrics servers, or management endpoints.

## 5. Startup and Shutdown Lifecycle

### 5.1 Startup

When importing a wallet for the first time, callers can first derive the Funding address locally via `fiber_ckb_funding_address`, then call `fiber_ckb_discover_history_start_block`. The discovery API explicitly accepts an external RPC URL plus one of `lock_args`, `pubkey`, or `address`, outputs only a suggested start block height, and neither reads config nor touches Light Client storage. Callers then pass that height into `fiber_prepare_ckb_with_history_start_block`. This keeps external RPC policy, credentials, and lifecycle in the application layer while preparation itself has zero external RPC dependency. When `wallet-birthday.json` already exists, calling `fiber_prepare_ckb` directly suffices.

Mobile and embedded clients use the `prepare` APIs to move header and required-script syncing into an explicit preparation phase. With `disable-ckb-rpc` enabled, the Light Client stays alive after the `ready` callback returns; the subsequent `fiber_start` using the same config and data directory adopts that running instance directly. Without `disable-ckb-rpc`, the prepare APIs still succeed asynchronously and report JSON containing `mode: external_rpc` and `skipped: true`. Callbacks never fire synchronously on the caller's stack, and JSON pointers passed to callbacks are valid only during the callback invocation. The embedded Light Client reports progress states such as `initializing`, `connecting`, `syncing_headers`, and `syncing_scripts` (the same state may repeat with updated progress) through the callback, terminating with either `ready` or `failed`. Callers must keep `user_data` alive at least until the terminal callback returns.

To cancel an in-progress preparation (for example, when a user aborts a long initial historical scan) or to tear down a prepared-but-not-yet-started Light Client before calling `fiber_start`, callers can invoke `fiber_cancel_prepare_ckb()` (or `native::cancel_prepare_ckb()` in Rust). Cancellation triggers the `CancellationToken` observed by `wait_chain_ready` and `wait_required_scripts`, stops the preparation cleanly (reporting `failed` on any active preparation callback), and shuts down the temporary Light Client instance.

For backward compatibility with existing callers, `fiber_start` may still be called directly without calling `fiber_prepare_ckb` first, in which case Light Client preparation runs during startup. If `fiber_start` is called while a preparation is still in progress, it fails explicitly and the application should wait for the preparation callback (or cancel it) before retrying.

```mermaid
sequenceDiagram
    participant App
    participant RPC as External RPC + Indexer
    participant FFI as fiber-ffi
    participant LC as Local Light Client
    participant GW as RPC Translation Service
    participant Fiber

    App->>FFI: fiber_ckb_funding_address(config)
    FFI-->>App: address
    App->>FFI: discover_history_start_block(RPC, address)
    FFI->>RPC: Query tip & Funding Lock Cells
    RPC-->>FFI: Indexer result
    FFI-->>App: history_start_block
    App->>FFI: prepare_ckb_with_history_start_block(config, height, callback)
    FFI->>FFI: Load Fiber config & bounded LC options
    FFI->>LC: Open DB, start outbound-only P2P network
    FFI->>GW: Bind 127.0.0.1:0
    FFI->>LC: Register startup-required scripts
    FFI->>LC: Wait for headers ready (cancelable via fiber_cancel_prepare_ckb)
    FFI->>LC: Wait for required scripts sync (cancelable via fiber_cancel_prepare_ckb)
    FFI-->>App: callback(initializing / connecting / syncing_headers)
    FFI-->>App: callback(syncing_scripts)
    FFI-->>App: callback(ready)
    App->>FFI: fiber_start(same config)
    FFI->>FFI: ckb_config.rpc_url = GW.rpc_url
    FFI->>Fiber: Execute remainder of start_node
    Fiber->>GW: CKB RPC
    GW->>LC: Read verified local data
```

Startup hooks into `start_node` after parsing configuration and before constructing `TypeIDResolver`. Because `TypeIDResolver` queries CKB immediately during Fiber initialization, the local RPC translation service must already be running and required scripts must already be synced to cover startup queries.

Waiting for headers uses at most a 120-second timeout. Historical script scanning is exempt from that 120-second cap: a fresh database scanning from block 0 can take hours, so progress is continuously logged/reported and callers can cancel at any time via `fiber_cancel_prepare_ckb()`. Fiber only proceeds once required scripts are ready. Subsequent startups reuse persisted data and typically only need to catch up on recent blocks.

`parse_config_from_path` returns an internal FFI config structure such as:

```rust
struct ParsedFfiConfig {
    fiber: fnn::Config,
    light_client: LocalLightClientConfig,
}
```

`LocalLightClientConfig` is derived primarily by `fiber-ffi` from `database_prefix`, `fiber.chain`, and fixed defaults, merged with optional YAML fields (`history_start_block`, startup parameters, `preferred_peers`, `peer_funding_liveness_rpc_url`, and custom-chain `bootnodes`). The standalone discovery API checks Node/Indexer tip, queries the first base CKB cell in ascending Funding Lock order (taking the earliest cell if funded, or Indexer tip if unfunded, minus a caller-supplied or default safety window). Preparation accepts this height, takes the minimum against any persisted height and legacy safety floor, and atomically persists wallet- and network-bound metadata. `startup_min_peers` defaults to `4` (must be within `1..=max_outbound_peers`); `startup_script_lag_tolerance` defaults to `0` (allowing already-persisted script indexes within the tolerance to start and continue catching up in the background); `operational_lag_tolerance` defaults to `0` (controlling the maximum allowed lag between the latest verified header and the operational indexed snapshot exposed to Fiber; `fiber-demo-cli`'s demo config uses `6`). When embedded Light Client is enabled, `ParsedFfiConfig.fiber.ckb.rpc_url` is updated only in memory without modifying the user's YAML file.

The local RPC no longer exposes a rapidly advancing Light Client header tip alongside a slightly slower script indexer tip. Instead, it defines the operational tip as the height covered completely by all registered required scripts, and serves that verified snapshot consistently across `get_tip_header`, `get_tip_block_number`, `get_indexer_tip`, cell queries, and pre-send liveness validation. Each transaction validation snapshots the operational tip at the start so newly arriving headers do not shift completion targets mid-flight. Consequently, readiness checks whether the operational snapshot is within tolerance of the real header tip instead of chasing a fleeting `lag = 0` instant.

When indexing lags behind, `fiber_ckb_readiness` includes a `wait_estimate` object (`lower_seconds`, `upper_seconds`, `retry_after_seconds`, and `confidence`). Initial queries produce a `low`-confidence range based on 1,000-block filter batches, a 3-second scheduler cycle, and a 60-second peer request timeout; consecutive queries on the same handle switch to `measured` estimates derived from observed `indexed_block_number` advancement. The last measured speed is retained when reaching `lag = 0` so a single new block does not immediately drop confidence back to low; confidence only degrades to `stalled` (widening the upper bound) if no progress is observed over a full 60-second peer request window. These values are UI hints, not guarantees—matched block downloads, peer switches, or advancing chain tips can extend actual sync time.

### 5.2 Shutdown

The shutdown order is:

1. Stop internal Fiber actors and watchtower so no new CKB RPC requests are generated.
2. Close the local RPC server and wait for in-flight handlers to finish.
3. Stop the Light Client P2P network.
4. Flush Light Client storage to disk and release storage resources.

`RunningNode` holds:

```rust
#[cfg(feature = "disable-ckb-rpc")]
local_ckb: Option<LocalCkbNodeHandle>,
```

Error paths in `start_node` after acquiring ownership of `local_ckb` cleanly await `local_ckb.shutdown().await` before returning, and `LocalCkbNodeHandle::drop` includes a bounded fallback shutdown if the handle is dropped without an explicit `shutdown()`.

Because CKB network uses a process-global `CancellationToken` from `ckb-stop-handler` that can only be triggered once, the initial implementation has the following constraints without modifying Light Client upstream:

- At most one local Light Client instance per process.
- Triggering global shutdown does not guarantee another Light Client instance can be started in the same process.
- Full multi-cycle in-process restarts require upstream per-instance stop tokens or running Light Client in a separate process.

## 6. RPC Translation Service

The local RPC translation service implements only the methods Fiber calls. Every method matches CKB JSON-RPC parameters and response formats.

The method allowlist is governed strictly by Fiber source code and E2E tests. A method existing in Light Client is never sufficient reason to expose it locally. Before adding a new method, its Fiber call site and test coverage must be identified.

Blocking handlers inside `rpc_server.rs` run asynchronously via `tokio::task::spawn_blocking` so slow P2P fetches or peer-funding liveness HTTP calls cannot starve fast local RPC methods on the 2-thread HTTP server. `get_cells` and `get_transactions` validate `script_search_mode` strictly and reject unknown or non-string values with `InvalidParams`.

| CKB RPC | Light Client / Local Translation Implementation | Fixed Routing |
|---|---|---|
| `get_cells` | Calls `LightClientService::get_cells`, translates `SearchKey`, pagination cursor, and Cell JSON; validates `script_search_mode` | Local only, no fallback |
| `get_transactions` | Calls `LightClientService::get_transactions`, supports both Fiber return formats; validates `script_search_mode` | Local only, no fallback |
| `get_tip_header` | Returns operational-tip header via `LightClientChainService` / verified storage | Local only |
| `get_tip_block_number` | Reads `number` of the operational-tip header | Local only |
| `get_indexer_tip` | Returns the minimum processed height across all currently required scripts and its block hash | Strictly local; never uses a full-node indexer tip |
| `get_consensus` | Converts the `Consensus` used to start Light Client into CKB JSON | Local only; never alters consensus parameters |
| `get_epoch_by_number` | Returns exact epoch when a locally proven header exists in that epoch; otherwise returns a locally provable conservative maturity view for `DefaultCellCollector`'s maturity query | Local only, no fallback; unprovable other historical epochs return `not-ready` |
| `get_block_by_number` | Fiber currently queries only block `0`, so returns Light Client's genesis block | Local only; other heights return `unsupported` |
| `get_header` | Checks local storage first; on miss, invokes `fetch_header` over Light Client P2P | Local only; supports JSON and binary formats |
| `get_header_by_number` | Calls `storage.get_block_hash(number)` then resolves the header | Returns `not-ready` if absent locally, no fallback |
| `get_block_median_time` | Reads the target header and its ancestors and computes median time per CKB consensus rules | Watchtower queries chain tip; computed locally from recent proven headers |
| `get_transaction` | Checks local storage first; on miss, invokes `fetch_transaction` over Light Client P2P | Local only; supports `verbosity` and `only_committed` |
| `get_live_cell` | Fetches & verifies creating tx and cell data via Light Client P2P; tracked scripts check local UTXO index, untracked peer funding inputs may query an explicitly configured same-chain RPC for `live`/`dead` only | Fixed routing; external RPC is liveness-only, errors never fall back elsewhere |
| `send_transaction` | Fetches & verifies inputs, CellDeps, DepGroups, and HeaderDeps; tracked inputs check UTXO filter, untracked inputs may reuse bounded liveness check; verifies locally via `LightClientChainService::send_transaction` and enqueues | CellDeps, cell content, verification, and broadcast stay local/Light Client; success only means locally queued |

Fiber production code does not call `get_cells_capacity`, `estimate_cycles`, or `get_genesis_block`, so they are not exposed to Fiber in the initial release (`get_genesis_block` is only used internally to implement `get_block_by_number(0)`).

All unlisted methods return `method not found`. In particular, Light Client's `set_scripts`, `get_scripts`, `get_peers`, `local_node_info`, `fetch_header`, and `fetch_transaction` must never be exposed. The local server rejects CORS, WebSocket RPC, subscriptions, management/debug methods, and JSON-RPC batch requests by default.

### 6.1 Encoded Binary Formats

Fiber issues the following binary requests:

- `get_transaction(hash, 0, true)` to obtain a Molecule-encoded committed transaction.
- `get_header(hash, 0)` to obtain a Molecule-encoded header.

Light Client's native RPC accepts only hashes and returns JSON objects. The local translation service parses optional parameters and, when `verbosity = 0`, returns the Molecule-encoded bytes as a `0x`-prefixed hex JSON string.

Light Client's `TransactionWithStatus` provides only `status` and `block_hash`, whereas Fiber's watchtower also reads `tx_status.block_number`. The local translation service populates `block_number` from the transaction's block header. `tx_index` is returned only when Light Client actually recorded a real transaction index—internal sentinel placeholder values (`u32::MAX`) are omitted (`null`) so callers never mistake a placeholder for a real block index.

### 6.2 Waiting for Remote Data

`fetch_header` and `fetch_transaction` progress through `Added -> Fetching -> Fetched/NotFound`. Because Fiber enforces a 10-second RPC timeout, the local translation service:

1. Queries local storage first.
2. Initiates a remote P2P fetch if absent locally.
3. Polls within a fixed 8-second budget.
4. Returns a dedicated JSON-RPC error (`-32010 light client data not ready`) on timeout instead of pretending the item does not exist.

"Not yet synced" must always be distinguished from "genuinely not found", otherwise Fiber could misinterpret an unsynced transaction as dropped or lost.

### 6.3 `get_live_cell`

`get_live_cell` cannot rely on Light Client's generic `CellProvider::cell`, which treats historical outputs as unspent as soon as the creating transaction exists. For wallet and tracked channel scripts, reliable `live`/`dead` status comes from the UTXO filter index covering creation through the operational tip. However, for old cells introduced ad hoc by a peer during cooperative dual-funding, rescanning the peer script's full history rarely completes within Fiber's 10-second RPC timeout.

The local implementation executes the following fixed pipeline within a shared 8-second deadline:

1. Fetch and verify the creating committed transaction via Light Client P2P. If missing, uncommitted, or out-of-bounds output index, return CKB RPC-compatible `unknown`.
2. Extract `output` and `data` strictly from the Light Client-verified transaction; ignore any `cell`, `output`, `data`, or `block_hash` returned by an external RPC.
3. If the full lock/type script is locally tracked, wait for it to reach the snapshot's operational tip, then query the UTXO index. Incomplete coverage or timeout returns `-32010`.
4. If neither script is tracked and `peer_funding_liveness_rpc_url` is configured, verify the external RPC's genesis hash matches and call `get_live_cell(out_point, false)`. Only `live` proceeds; `dead` and `unknown` are treated as unavailable, while network errors, timeouts, unexpected statuses, and chain mismatches return `not-ready`.
5. Construct the returned cell from Steps 1–2's Light Client data, including `data` according to `with_data`. `include_tx_pool = true` explicitly returns `unsupported`.

This is a strictly scoped input-type route, not a generic "fallback on local miss" forwarder. Tracked scripts always use the local UTXO index; without a configured reference RPC, untracked peer inputs return `not-ready` without silently registering historical scripts during reads. CellDeps never use external liveness results. A dishonest or stale external RPC can only affect availability: a fake `dead` rejects a valid channel open, while a fake `live` lets a spent input proceed to local verification / P2P relay where full nodes reject the invalid transaction and Light Client will never confirm it. Because cell contents are never taken from the external RPC, it cannot trick Fiber into signing over a forged output.

### 6.4 `send_transaction`

`send_transaction` never forwards transactions to a full-node RPC and never waits for P2P peer acceptance acknowledgments (CKB's relay protocol has no mempool accept/reject ACK, so waiting does not upgrade local queuing into mempool acceptance).

The local success boundary is fixed as:

1. Fetch and verify referenced inputs, CellDeps, DepGroup members, and HeaderDeps via Light Client P2P within a shared 8-second deadline.
2. Check committed inputs using local UTXO filter coverage for tracked lock/type scripts; untracked inputs may reuse the bounded liveness reference from Section 6.3. Unpinned CellDeps and DepGroup members always require full Light Client script coverage—never external RPC.
3. Check input conflicts among locally queued pending broadcasts. Resubmitting the identical transaction is idempotent and re-enqueues it; conflicting spends of the same input by different transactions are rejected.
4. Run Light Client transaction verification (non-contextual checks, `since`, capacity, minimum fee rate, DAO rules, and Script VM execution).
5. Upon insertion into `PendingTxs`, immediately return the transaction hash while `RelayProtocol` broadcasts asynchronously.

Fiber and watchtower continue polling `get_transaction` for `pending`/`committed` states and retry per existing logic. Success here must never be interpreted as peer mempool acceptance, proposal, or confirmation. Light Client's in-memory pending pool holds at most 64 transactions; local input reservations for evicted uncommitted transactions are cleaned up on subsequent submissions.

### 6.5 Indirect RPC Calls from CKB SDK

Not every RPC method is obvious from grepping Fiber alone. `ckb_sdk::DefaultCellCollector` indirectly calls:

- `get_consensus`
- `get_tip_header`
- `get_epoch_by_number`
- `get_tip_block_number`
- `get_indexer_tip`
- `get_cells`

The RPC allowlist and tests must include all of these indirect calls. `get_indexer_tip` must reflect Light Client's script scan progress—never forwarded to a full node—otherwise the CKB SDK assumes indexing is caught up before Light Client finishes scanning.

Each invocation of `DefaultCellCollector::collect_live_cells_async` computes cellbase maturity first by calling `get_epoch_by_number(floor(tip_epoch - cellbase_maturity))`.

Because Light Client does not maintain a directory of arbitrary historical epochs, the local handler handles two cases:

- A locally proven header exists in the target epoch: derive exact `start_number` and `length` from the header's epoch fraction.
- The target matches the SDK's current maturity query epoch and no header from that epoch is stored locally: pick the highest locally proven header whose epoch fraction does not exceed the maturity point and return a maturity-compatible view `{ start_number: header_height, length: 1 }`, causing CKB SDK to compute that block as max mature height.

This second branch is a conservative compatibility layer specifically for Fiber's cell collector, not a general historical epoch lookup. Because Light Client only indexes candidate cells whose creating header was fetched locally, unverified cellbase cells cannot falsely pass as mature. Future epochs return `null`; all other unproven historical epochs return `not-ready`.

## 7. Script Registration and Sync Status

Light Client only downloads blocks matching registered scripts. Therefore, synced headers alone do not mean Fiber's required cell/transaction history is synced.

### 7.1 Startup Pre-Registration

Before starting Fiber, at least the following scripts must be registered:

- Node funding lock script derived from the CKB private key.
- Full scripts resolved by `TypeIDResolver` from Fiber's `scripts` configuration.
- Exact, non-wildcard scripts in the UDT whitelist (regexes or wildcard `args` cannot be registered as Light Client scripts).
- Existing channel, funding, and commitment scripts recovered from Fiber's local storage.

Each script's start block height is determined in priority order:

1. Existing channels and on-chain transactions use the earliest relevant block height derivable from Fiber's local storage.
2. Bundled Fiber contracts use their built-in deployment block heights.
3. Newly generated funding scripts verified as never previously used start from Light Client's current tip height.
4. Funding scripts prioritize the persisted wallet birthday; on first run without a persisted birthday, applications may use the standalone discovery API against a trusted RPC/Indexer to find the earliest base CKB cell height and pass it explicitly to prepare. Any other indeterminate scripts use explicit `history_start_block` or fall back to block `0` to prevent missing historical funds.

Never treat an uncertain existing script as a brand-new script just to shorten sync time.

`ScriptStatus.block_number` records the highest block **already processed**, not the next block to scan. To include block `N` (`N > 0`), registration must pass `N - 1`; for block `0`, pass `0` (Light Client handles genesis separately). Passing cell creation height `N` directly would skip the very block that created the cell.

### 7.2 Runtime Script Handling

When the local RPC translation service receives `get_cells` or `get_transactions`, read queries are never treated as implicit script-registration commands:

1. Validate `script_search_mode` strictly (reject unknown or non-string modes with `InvalidParams`). When `script_search_mode` is `Exact`, extract the full script and script type from `SearchKey`.
2. If the script is already in the startup set or controlled channel-transaction chain set, wait until its `block_number` reaches `required_script_target_tip` — `max(indexed_tip, network_tip - operational_lag_tolerance)` — then return the query result.
3. If the script is not in the subscribed set, return an explicit `not-ready` error instructing the caller to register the script before starting; never implicitly call `set_scripts` and never return a misleading empty array.

Fiber's CKB RPC timeout is 10 seconds. Historical scans cannot reliably complete inside a single RPC request, and hiding `set_scripts` in read paths causes upstream Light Client to reset matched-block state, roll back the global filter cursor, and invalidate in-flight responses. Therefore, all historically significant scripts must be registered upfront before startup.

`Prefix` queries require special handling: Fiber's network and watchtower query commitment scripts by prefix, whereas CKB block filters match full script hashes. Prefix `SearchKey`s cannot be passed to `set_scripts`.

Complete scripts for commitment/channel tracking are extracted from controlled local sources:

- Recovered at startup from Fiber's local channel and watchtower storage.
- Extracted from transaction outputs submitted through `send_transaction`.
- Extracted from outputs of a committed transaction returned by `get_transaction` **only if** that transaction spends at least one input protected by an already-registered script (arbitrary `CellDep` or unrelated transaction queries must never expand subscriptions). If the transaction was mined at block `N`, the newly discovered script registers with first covered block `N` (underlying `ScriptStatus.block_number = N - 1`), rescanning only the necessary suffix.

The initial covered heights of dynamically discovered scripts are persisted separately. As long as required scripts and wallet birthday remain unchanged across restarts, these controlled dynamic scripts and their scan progress are preserved; if the marker version or required script set changes, a safe rebuild cleans up any scripts left over from older unconditional discovery behavior.

Channel force-close transactions spend registered funding cells. Because CKB block filters index input lock and type script hashes alongside output script hashes, registering the funding script discovers the closing transaction first, allowing the full commitment scripts in its outputs to be registered before `Prefix` queries succeed.

### 7.3 Fiber Startup Prerequisites

Before Fiber starts, all of the following must hold:

- Light Client's genesis block hash matches Fiber's chain configuration.
- Light Client has obtained proof headers from at least `startup_min_peers` peers (default `4`, bounded `1..=max_outbound_peers`). With 8 outbound peers, Light Client requires at least half the peers to agree before advancing filter checkpoints.
- Light Client's latest header timestamp is not excessively stale relative to wall-clock time (bounded by an internal constant, not configurable via YAML).
- Filter scan progress for all startup-required scripts covers the range needed by Fiber's startup queries (subject to `startup_script_lag_tolerance`).

If sufficient peers are not connected or headers do not become ready within 120 seconds, startup fails. Historical script scanning is not bound by the 120-second limit and continues reporting current and target heights. Fiber must not launch until required scripts are ready; otherwise sync-in-progress failures look like genuine on-chain errors.

## 8. Security Requirements and Error Handling

- Bind the local RPC server strictly to `127.0.0.1:0` with no YAML override for address or port.
- Never expose that port through C APIs, management interfaces, or external endpoints (beyond local diagnostic logging).
- Reject browser CORS requests, WebSockets, and subscriptions; bound request body sizes; expose only the allowlisted methods in Section 6.
- Reject JSON-RPC batch requests by default; cap pagination `limit` and validate `cursor`.
- CKB P2P binds no listening ports, advertises no public addresses, and accepts no inbound connections.
- Distinguish errors clearly: `not_found`, `not_ready`, `unsupported`, `verification_failed`, `rpc_failed`, and `internal`.
- Determine routing before executing each request; never fall back to an external RPC on local errors, timeouts, or missing data. External HTTP RPC is strictly confined to genesis verification and untracked peer funding input liveness in Section 6.3.
- Cell contents from an external RPC must never reach Fiber, signers, or transaction validators—only standard `live`/`dead`/`unknown` states are read, and logs record host/status without leaking full URLs that might contain credentials/API keys.

## 9. Storage and Dependency Considerations

### 9.1 Initial Desktop Storage

Desktop validation builds default to Light Client's RocksDB backend (`rocksdb` + `disable-ckb-rpc`). Light Client and Fiber use separate subdirectories under `database_prefix` and never share a database.

### 9.2 SQLite Storage Support (Historical Conflict Resolved)

Earlier versions of `ckb-light-client-lib` depended on `rusqlite 0.32` / `libsqlite3-sys 0.30`, conflicting on `links = "sqlite3"` with Fiber's `rusqlite 0.34` / `libsqlite3-sys 0.32`.

The pinned `ckb-light-client-lib` commit in `Cargo.toml` (`7e4ebf23adcb6fd338f77940a76651ace119b191`) now uses `rusqlite 0.34`, matching Fiber's `rusqlite` / `libsqlite3-sys` versions. Both desktop and iOS/Android mobile builds can therefore enable SQLite across both Fiber and Light Client directly (the default `MOBILE_FEATURES` configuration in `Makefile` and tested in CI):

```sh
cargo check --locked --no-default-features --features sqlite,disable-ckb-rpc,light-client-sqlite
```

When you want Fiber to use SQLite while Light Client continues using portable RocksDB (used by `examples/c-demo` and `tools/fiber-demo-cli`), enable `sqlite,ckb-light-client-portable`. `build.rs` guards against enabling both RocksDB and SQLite Light Client backends together.

## 10. Logging and Metrics

Log at least the following information:

- Connected peer count, latest header height, and header timestamp.
- Per-script scan progress (log script hashes only; never log sensitive full wallet scripts unnecessarily).
- RPC method names, durations, outcome types, and `not-ready` counts.
- Header and transaction fetch queue counts, successes, timeouts, and `not-found` counts.
- Actual loopback address bound by the local RPC translation service.

No separate logging server or metrics port is opened for Light Client. When metrics are enabled in `fiber-ffi`, add counters, gauges, and histograms to existing metrics; otherwise emit `tracing` events.

## 11. Testing Strategy

### 11.1 Unit Tests

- Parse positional and optional CKB RPC parameters.
- Convert between JSON and Molecule-encoded transactions/headers.
- Map Light Client transaction status into CKB `tx_status`, populating `block_number` from the corresponding header and omitting internal `u32::MAX` `tx_index` placeholders as `null`.
- Compute `get_tip_block_number`, `get_header_by_number`, and block median time.
- Return the exact `Consensus` used to initialize Light Client from `get_consensus`.
- Verify `get_indexer_tip` reflects Light Client's slowest required-script scan height rather than a full-node tip.
- Verify `get_epoch_by_number`, `get_live_cell`, and `send_transaction` stay locally routed, with only untracked peer funding inputs consulting an explicitly configured reference RPC.
- Test `get_epoch_by_number` across exact epoch matches, conservative maturity fallback, future epochs (`null`), and unproven historical epochs (`not-ready`).
- Test `get_live_cell` across `live`, `dead`, `unknown`, scan timeouts, replacement/omission of placeholder `tx_index` from full blocks, and `with_data` variants.
- Test `send_transaction` for idempotent resubmission, in-flight input conflicts, spent inputs, missing dependencies, incomplete script coverage, and verification failure error codes.
- Verify deduplicated script registration and `N - 1` start-height semantics when block `N` must be covered.
- Verify unregistered `Exact` queries return `not-ready` without implicit dynamic registration, `Prefix` queries cannot be registered directly as Light Client scripts, and unknown or non-string `script_search_mode` values return `InvalidParams`.
- Test peer-added old inputs: missing reference RPC returns `not-ready` for untracked scripts; configured RPC verifies matching genesis hash, consumes only `live`/`dead`, and confirms returned output/data always comes from Light Client.
- Test security boundaries for external RPC edge cases: forged cells, fake `dead`, fake `live`, `unknown`, invalid status strings, timeouts, and wrong-chain responses.
- Verify mainnet and testnet configs work with no `ckb_light_client` section.
- Verify YAML cannot override local RPC address/port, P2P listen/public addresses, or protocol/service lists, and enforces bounded validation on `max_outbound_peers` (`1..=8`) and `startup_min_peers` (`1..=max_outbound_peers`).
- Verify unlisted RPC methods, CORS, WebSockets, subscriptions, and batch requests are rejected.
- Verify P2P config disables listen addresses, public addresses, UPnP, hole punching, and bootnode mode.
- Verify underlying network protocols contain only `Identify`, `Ping`, `Discovery`, `Feeler`, and `DisconnectMessage`, and CKB protocols contain only `LightClient`, `Filter`, `Sync`, and `Relay`.

### 11.2 Differential Tests vs. Full-Node RPC

Send identical request suites to both a CKB full-node RPC and the local RPC translation service, comparing all Fiber-consumed fields and error semantics. Binary responses are decoded and compared as Molecule objects.

### 11.3 End-to-End Tests

Spin up a controlled CKB dev chain, connect Light Client over P2P, and verify:

1. Fiber startup, `TypeIDResolver`, and funding cell queries.
2. Dual-funded channel opens with an older peer input resolved via bounded liveness RPC while output/data comes from Light Client-verified transactions (covering `live`, spent, wrong chain, and RPC failures).
3. `get_epoch_by_number` produces valid/conservative max mature height in CKB SDK; `get_indexer_tip` and `send_transaction` stay handled locally by Light Client.
4. Setting Fiber's original `ckb.rpc_url` to an unreachable address does not affect embedded mode; HTTP requests only hit `peer_funding_liveness_rpc_url` for genesis check and `get_live_cell` on target inputs.
5. Transaction send, tracking, confirmation, reorgs, channel open, channel close, and watchtower flows.
6. Light Client opens no CKB P2P listening ports (outbound connections only).
7. Local RPC rejects all methods outside Section 6.

## 12. Phased Implementation

### Phase 0: Build Integration

- Add optional Light Client dependencies and the `disable-ckb-rpc` feature flag without altering startup flow yet.
- Confirm builds without `disable-ckb-rpc` preserve existing external CKB RPC behavior, and builds with `disable-ckb-rpc` compile cleanly.
- Verify Linux/macOS builds, mobile storage builds, and alignment of `ckb-*` crate versions with Fiber.

### Phase 1: Start Light Client and Local RPC Server

- Wire storage, consensus, and the minimal protocol set from Section 4.1.
- Enforce outbound-only P2P configuration (no public addresses, UPnP, hole punching, WebSockets, or bootnode mode).
- Implement localhost-only RPC server (`spawn_blocking` handlers), readiness checks, and `LocalCkbNodeHandle`.
- Confirm `light-client-bin`, built-in LC RPC, standalone metrics, and admin interfaces are absent.
- Implement direct translations (`get_tip_header`, `get_tip_block_number`, `get_consensus`, `get_indexer_tip`, `get_cells`, `get_transactions`) with strict fixed local routing.

### Phase 2: Boot Fiber via Local Translation Service

- Implement binary-encoded `get_header` and `get_transaction`, `get_block_by_number(0)`, and `get_tip_block_number`.
- Pre-register required scripts at startup.
- Override `ckb_config.rpc_url` before `TypeIDResolver`.
- Verify embedded Light Client startup succeeds end-to-end.

### Phase 3: Funding Transactions and On-Chain Tracking

- Complete `get_live_cell`, `send_transaction`, and P2P remote fetch workflows.
- Route `get_live_cell` via local UTXO index or bounded peer input liveness (Section 6.3), and `send_transaction` via local validation/queuing/relay (Section 6.4).
- Implement controlled script tracking and handle `not-ready` during incomplete scans.
- Test constructing, sending, and confirming funding transactions.

### Phase 4: Watchtower and Full Fiber Flows

- Implement `get_header_by_number` and `get_block_median_time`.
- Discover closing transactions from funding scripts and register full commitment scripts from their outputs rather than `Prefix` scripts.
- Test watchtower queries, penalty transactions, pagination, channel open/close, and dual-funded E2E flows.

### Phase 5: Mobile Support and Stability

- SQLite version unification (completed: pinned `ckb-light-client-lib` upgraded to `rusqlite 0.34`, enabling builds with `sqlite,disable-ckb-rpc,light-client-sqlite`).
- Validate mobile app backgrounding, network transitions, and database recovery.
- Support isolated instance shutdown and in-process restart once upstream Light Client supports per-instance stop signals.
- Run long-duration sync, reorg, network-partition, and crash-recovery tests.

## 13. Acceptance Criteria

"Fiber starts" is not enough. All of the following must hold:

- Without Light Client feature flags enabled, external CKB full-node RPC behavior is completely unchanged.
- With embedded Light Client enabled, Fiber's `rpc_url` points solely to the local RPC translation service.
- Mainnet/testnet single-funded runs and tracked scripts need zero extra config; dual-funded channels wishing to avoid rescanning peer scripts can set same-chain `peer_funding_liveness_rpc_url` per Section 3.2.
- Unsynced local state is never misreported as non-existent or `dead`; external `unknown` conservatively rejects the input without corrupting local state.
- Unsupported CKB RPCs fail explicitly and never fall back to external RPCs on local errors.
- Local RPC binds only to a random loopback port and disallows generic LC RPCs, CORS, WebSockets, subscriptions, and batches.
- Light Client accepts no inbound CKB P2P connections and enables only Section 4.1 protocols.
- No Light Client CLI, public RPC, standalone metrics, management interface, or unrelated background tasks are launched.
- Calling `fiber_stop` cleanly shuts down local RPC and P2P networking within Section 5.2's documented constraints.
- Full-node HTTP RPC is contacted only for initial chain verification and peer funding input liveness; `get_epoch_by_number`, cell contents, CellDeps, tx verification, broadcast, and confirmation use only Light Client verified state or Light Client P2P.
- `get_indexer_tip` and other local methods are never forwarded; `send_transaction` is never sent to an external HTTP RPC.
- Dual-funded opens, on-chain confirmation, closes, and watchtower flows pass end-to-end.
- Integration tests log and verify that full-node HTTP RPC receives only allowed genesis checks and `get_live_cell` calls.

## 14. Key Risks and Mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| CKB SDK inside Fiber calls non-obvious indirect RPCs | Missing `get_consensus`, `get_epoch_by_number`, or `get_indexer_tip` breaks coin selection | Inventory RPCs from CKB SDK source and re-verify on SDK upgrades |
| Light Client does not retain arbitrary historical epoch headers | Cannot answer generic arbitrary `get_epoch_by_number` | Return conservative locally provable maturity view for SDK maturity queries; exact match when proven header exists; `not-ready` otherwise |
| Peer attaches an old cell during dual-funded opens | Untracked script cannot rescan history within Fiber's 10s RPC timeout | Optional same-chain full-node RPC for `live`/`dead` only while keeping Light Client verification for cell contents; `not-ready` if unconfigured |
| Peer liveness RPC lies or becomes unavailable | Valid channel rejected or spent input temporarily reaches local checks | Confined to semi-trusted liveness hint: cell content ignored, wrong-chain/error/timeout rejected, never used for CellDeps; full nodes and Light Client enforce final validity |
| Historical scan for a new script exceeds 10s RPC limit | Timeouts or false empty results during reads | Pre-register known scripts at startup; return `not-ready` while incomplete rather than empty results |
| Generic `CellProvider` treats stored historical outputs as live | Spent cells risk passing naive checks | Restrict `get_live_cell` to configured/controlled script coverage checked via UTXO filter index; reads never register historical scripts implicitly |
| Fiber uses `Prefix` queries while Light Client requires exact scripts | Registering prefixes drops cells/txs | Extract full scripts from local Fiber storage, funding txs, and force-close outputs before registering |
| Off-by-one confusion in script start block height | Skipping block `N` that created the cell | Register `N - 1` whenever block `N` must be included, covered by unit tests |
| `send_transaction` success does not mean peer mempool acceptance | Fiber assumes remote mempool accepted the tx | Define success strictly as locally verified and enqueued for broadcast; rely on existing `get_transaction` polling and retries |
| Generic `CellProvider` during tx validation ignores spent status | Spent inputs might pass Script VM checks | Pre-check all inputs before validation: UTXO index for tracked scripts, bounded reference for untracked inputs; CellDeps require local coverage or genesis-pinned secp256k1 dep-group |
| Light Client relies on a global stop signal | Multi-instance or in-process restarts fail | Restrict to one instance per process initially; pursue per-instance stop tokens upstream later |
| SQLite `links` version conflict | iOS/Android failed to link when Fiber used `rusqlite 0.34` and LC used `0.32` | Resolved: pinned `ckb-light-client-lib` rev `7e4ebf23...` uses `rusqlite 0.34`, enabling `light-client-sqlite` on desktop and mobile; `build.rs` guards against mixed backends |
| RPC schema differences between Light Client and full nodes | Fiber SDK fails deserialization | Implement full-node-compatible shapes and verify with differential tests (Section 11.2) |
| Light Client does not store arbitrary full blocks | Cannot serve arbitrary full-block RPCs | Implement only Fiber-used methods (`get_block_by_number` supports genesis block `0` only) |
| Copying full `light-client-bin` setup | Exposes extra ports, overhead, and maintenance burden | Wire only Section 4 objects/protocols and test absence of extra services |

## 15. Baseline Scope & Evolution

Desktop validation with RocksDB established the core architecture without modifying Fiber, keeping non-local interactions tightly bounded and auditable:

- Linux/macOS initial desktop target using Light Client RocksDB (`disable-ckb-rpc`).
- Optional same-chain peer funding liveness reference on mainnet/testnet for dual-funded old inputs.
- Outbound-only CKB P2P and minimal Fiber-only local RPC gateway.
- Single Light Client instance per process (no in-process restart guarantee until upstream stop-token refactoring).
- Full coverage of Fiber startup, Type ID resolution, dual-funding, funding tx lifecycle, and core watchtower flows.
- Verified that external HTTP RPC sees only allowed liveness queries with no generic error fallback.
- Mobile SQLite builds (`iOS` and `Android`) are now supported and tested in CI using `MOBILE_FEATURES ?= sqlite,disable-ckb-rpc,light-client-sqlite`.

## 16. Reference Source Locations

Paths below are relative to each respective repository root as verified during design. Re-check exact call sites whenever Fiber, CKB SDK, or Light Client versions are bumped.

### 16.1 Fiber

| File | Relevant Implementation |
|---|---|
| `crates/fiber-lib/src/ckb/client.rs` | `CkbChainClient` RPC wrappers and JSON/binary tx/header formats |
| `crates/fiber-lib/src/ckb/config.rs` | CKB RPC client construction and 10s request timeout |
| `crates/fiber-lib/src/ckb/funding/funding_tx.rs` | `DefaultCellCollector`, genesis/tip queries, and per-input `get_live_cell` checks on peer funding inputs |
| `crates/fiber-lib/src/ckb/actor.rs` | Post-`send_transaction` handling and periodic retries (local queue success in LC mode) |
| `crates/fiber-lib/src/ckb/tx_tracing_actor.rs` | Transaction tracking using `get_tip_header` and `get_transaction` |
| `crates/fiber-lib/src/fiber/network.rs` | `SearchMode::Prefix` commitment cell queries |
| `crates/fiber-lib/src/watchtower/actor.rs` | Watchtower usage of `get_tip_header`, `get_block_median_time`, `get_cells`, `get_transactions`, `get_header_by_number`, and `tx_status.block_number` |

### 16.2 CKB SDK 5.1.0

Fiber pins `ckb-sdk 5.1.0`. Relevant modules in the Cargo source cache:

| File | Relevant Implementation |
|---|---|
| `src/traits/default_impls.rs` | `DefaultCellCollector` and `DefaultTransactionDependencyProvider` showing indirect CKB RPCs |
| `src/util.rs` | `get_max_mature_number_async` reading `Consensus`, tip header, and epoch for cellbase maturity |
| `src/traits/light_client_impls.rs` | `LightClientCellCollector`, `LightClientTransactionDependencyProvider`, and `LightClientHeaderDepResolver` (candidate upstream abstractions for future Fiber refactors) |
| `src/rpc/ckb.rs` | CKB RPC request parameters, `verbosity`, and return type schemas |

Note that `LightClientCellCollector` does not compute cellbase maturity identically to a full node; adopting it inside Fiber in a future phase requires verifying whether cellbase cells can be selected and adding tests accordingly.

### 16.3 CKB Light Client

| File | Relevant Implementation |
|---|---|
| `light-client-bin/src/rpc.rs` | Reference parameter and return conversions used by `ckb-light-client` |
| `light-client-lib/src/service/impls.rs` | `LightClientService`, `LightClientChainService`, remote header/tx fetches, and local verification/queuing |
| `light-client-lib/src/service/types.rs` | `TransactionWithStatus` and other return structs (lacks `block_number` required by Fiber watchtower) |
| `light-client-lib/src/storage/storage_trait.rs` | Script status, scan progress, UTXO index, and start block height (`ScriptStatus.block_number` = processed height) |
| `light-client-lib/src/storage/db/native.rs` | `CellProvider` used during verification (resolves creating tx outputs; cannot substitute for spent-state checks) |
| `light-client-lib/src/protocols/mod.rs` | `LAST_N_BLOCKS = 100` constant bounding recently retained proven headers |

### 16.4 CKB Block Filters

`build_filter_data` in `ckb-types/src/utilities/block_filter.rs` indexes both input lock/type script hashes and output script hashes. Thus registering funding scripts captures closing transactions, from whose outputs exact commitment scripts can be extracted and registered.

These locations reflect the current pinned dependencies and should be re-verified after any upgrade to Fiber, CKB SDK, or CKB Light Client.
