# Configuration Reference

`fiber-ffi` parses standard Fiber YAML configuration files (`services`, `fiber`, `ckb`, `rpc`) plus an optional `ckb_light_client` section when built with `disable-ckb-rpc`.

## `ckb_light_client` Options

| Option | Default | Description |
| --- | --- | --- |
| `history_start_block` | `0x0` (or discovered/persisted) | Earliest block height for initial Light Client script scanning. |
| `startup_min_peers` | `4` (clamped `1..=max_outbound_peers`) | Minimum CKB peers required before startup readiness completes. |
| `max_outbound_peers` | `8` (clamped `1..=8`) | Maximum outbound CKB Light Client peers. |
| `preferred_peers` | `[]` (up to 8 multiaddrs) | Priority CKB peer multiaddrs (including `/p2p/<peer-id>`) maintained alongside bootnodes/discovery. |
| `bootnodes` | Bundled mainnet/testnet | Custom CKB Light Client bootnode multiaddrs (useful on dev chains). |
| `startup_script_lag_tolerance` | `0` | Maximum allowed script scan lag behind the verified startup tip before `prepare_ckb` reports ready. |
| `operational_lag_tolerance` | `0` | Maximum block distance between the newest verified header and the indexed snapshot exposed to Fiber. |
| `trust_pinned_cell_deps` | `false` | When `true`, configured `CellDep` outpoints are treated as pinned dependencies (producing txs remain Light-Client verified; liveness is trusted from config). |
| `peer_funding_liveness_rpc_url` | `None` | Optional same-chain CKB full-node RPC used **only** to check `live`/`dead` status for untracked peer funding inputs in dual-funded channels. |

## Wallet Birthday Discovery & Persistence

1. `fiber_ckb_discover_history_start_block` (or `native::discover_ckb_history_start_block`) queries an explicit CKB RPC/Indexer for the earliest base-CKB Cell matching the funding lock (or the Indexer tip if empty), subtracting `safety_blocks` (default `1000`) and rejecting Indexers lagging by more than `max_indexer_lag` (default `100`).
2. `fiber_prepare_ckb` / `fiber_prepare_ckb_with_history_start_block` persists `ckb/wallet-birthday.json` bound to network, genesis hash, address, and `lock_args`.
3. Subsequent starts reuse the persisted birthday and never advance it automatically. `select_earliest_history_start_block` always takes the minimum of configured, persisted, discovered, and legacy heights (falling back to `0x0` if none are present).
4. Between `fiber_prepare_ckb` and `fiber_start`, keep the config path, config contents, `database_prefix`, funding key, and history height unchanged.

## Feature Combinations

| Target / Use Case | Cargo Features |
| --- | --- |
| Default desktop (RocksDB + watchtower, external CKB RPC) | *(default)* |
| Desktop with embedded Light Client (RocksDB) | `--features disable-ckb-rpc` |
| Desktop/CI with SQLite Fiber + portable RocksDB Light Client | `--no-default-features --features sqlite,ckb-light-client-portable` |
| Mobile (iOS / Android) with embedded SQLite Light Client | `--no-default-features --features sqlite,disable-ckb-rpc,light-client-sqlite` |
| Mobile (iOS / Android) with external CKB RPC | `--no-default-features --features sqlite` |
