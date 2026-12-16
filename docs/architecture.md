# Architecture and Lifecycle

## Crate Structure

`crates/fiber-ffi` compiles both a `cdylib` (for C, Android, and iOS hosts) and an `rlib` (for Rust embedders):

- `src/native.rs`: Safe, typed Rust API (`FiberNode`, `StartOptions`, `native::types`, async RPC methods).
- `src/abi/`: `#[no_mangle] extern "C"` entry points, `repr(C)` option structs, parameter marshaling, and thread-local error handling.
- `src/runtime/`: Internal Tokio runtime thread management, configuration loading, wallet readiness/balance queries, and embedded CKB preparation state machine.
- `src/ckb_light_client/` (feature-gated by `disable-ckb-rpc`): Embedded CKB Light Client runtime, configuration builder, localhost JSON-RPC server, and RPC translation router.

## Startup & CKB Preparation Lifecycle

`fiber_prepare_ckb` (and `native::prepare_ckb`) gives client applications an asynchronous pre-start phase before calling `fiber_start` / `FiberNode::start`.

1. **Optional wallet-history discovery**:
   - `fiber_ckb_funding_address` locally derives the configured funding address from genesis + key.
   - `fiber_ckb_discover_history_start_block` queries an explicit CKB RPC/Indexer for the earliest base-CKB Cell (or indexer tip if empty), subtracts a safety window, and returns a conservative start height without mutating Light Client state.
2. **Pre-start preparation (`fiber_prepare_ckb` / `fiber_prepare_ckb_with_history_start_block`)**:
   - Always executes asynchronously; callbacks are never invoked inline on the calling stack.
   - With `disable-ckb-rpc`, it persists a wallet-bound birthday file (`wallet-birthday.json`), starts `ckb-light-client-lib`, connects to CKB peers, syncs headers, and scans required scripts.
   - Without `disable-ckb-rpc`, it completes asynchronously with `{"ready":true,"mode":"external_rpc","skipped":true,"status":"ready"}`.
3. **Node startup (`fiber_start` / `FiberNode::start`)**:
   - Reuses the prepared Light Client instance if `config_path`, `database_prefix`, config contents, funding key, and history start height match.
   - Overrides `ckb.rpc_url` in memory to point to the loopback Light Client RPC gateway (when `disable-ckb-rpc` is enabled).
   - Starts `RootActor`, `StoreActor`, `CkbChainActor`, the Fiber network actor, optional `WatchtowerActor`, and optional Fiber JSON-RPC server.
4. **Cancellation & shutdown**:
   - Call `fiber_cancel_prepare_ckb` to abort an in-progress or prepared-but-unstarted CKB preparation.
   - Call `fiber_stop` / `FiberNode::stop` to shut down the Fiber node, RPC server, and embedded Light Client cleanly.

## Embedded Light Client vs. External RPC

| Aspect | External RPC (`default` / `sqlite`) | Embedded Light Client (`disable-ckb-rpc`) |
| --- | --- | --- |
| Chain data source | External full-node RPC (`ckb.rpc_url`) | In-process `ckb-light-client-lib` + loopback translation gateway |
| `fiber_prepare_ckb` | Async no-op (`skipped: true`) | Syncs headers and required scripts before `fiber_start` |
| Readiness & balance | Queries `ckb.rpc_url` | Reads local Light Client snapshot and UTXO index |
| Dual-funding peer inputs | Queries `ckb.rpc_url` | Uses `peer_funding_liveness_rpc_url` (liveness boolean only) or Light Client scan |
