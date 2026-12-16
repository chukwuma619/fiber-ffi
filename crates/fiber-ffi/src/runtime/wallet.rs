//! CKB chain readiness, balance queries, wallet-history discovery, and birthday metadata.

#[cfg(all(feature = "disable-ckb-rpc", unix))]
use std::os::unix::fs::PermissionsExt;
#[cfg(feature = "disable-ckb-rpc")]
use std::{
    fs::{File, OpenOptions},
    io::{BufReader, Write},
    sync::atomic::{AtomicU64, Ordering},
};
use std::{
    path::Path,
    time::{Duration, Instant},
};

use ckb_chain_spec::ChainSpec;
use ckb_resource::Resource;
use ckb_sdk::rpc::ckb_indexer::{
    Order as CkbIndexerOrder, ScriptType as CkbIndexerScriptType, SearchKey as CkbIndexerSearchKey,
    SearchKeyFilter as CkbIndexerSearchKeyFilter, SearchMode as CkbIndexerSearchMode,
};
use ckb_sdk::{Address as CkbAddress, AddressPayload as CkbAddressPayload, NetworkType};
use fnn::ckb::{client::CkbChainClient, client::CkbRpcClient, CkbConfig};
#[cfg(feature = "disable-ckb-rpc")]
use serde::Deserialize;
use serde::Serialize;

#[cfg(feature = "disable-ckb-rpc")]
use crate::ckb_light_client;
use crate::native;

#[cfg(feature = "disable-ckb-rpc")]
use super::config::ParsedFfiConfig;
use super::FiberHandle;

const CKB_READINESS_MAX_TIP_AGE_MILLIS: u64 = 2 * 60 * 60 * 1_000;
// Prefix cell queries made by Fiber's funding collector need every required
// script to be scanned through the current Light Client tip. Even a one-block
// gap can therefore abort channel funding after the opening handshake.
const CKB_READINESS_MAX_INDEXER_LAG: u64 = 0;
const CKB_READINESS_RETRY_SECONDS: u64 = 3;
const CKB_FILTER_BATCH_SIZE: u64 = 1_000;
const CKB_PEER_REQUEST_TIMEOUT_SECONDS: u64 = 60;
const CKB_BALANCE_PAGE_SIZE: u32 = 1_000;
pub(crate) const DEFAULT_CKB_HISTORY_DISCOVERY_SAFETY_BLOCKS: u64 = 1_000;
pub(crate) const DEFAULT_CKB_HISTORY_DISCOVERY_MAX_INDEXER_LAG: u64 = 100;
#[cfg(feature = "disable-ckb-rpc")]
const CKB_WALLET_BIRTHDAY_VERSION: u32 = 1;
// Filter synchronization advances in bursts and one peer request is allowed to
// take this long. Treating the quiet time between batches as a stall makes the
// estimate oscillate between measured and stalled even while indexing normally.
const CKB_SYNC_STALL_THRESHOLD: Duration = Duration::from_secs(CKB_PEER_REQUEST_TIMEOUT_SECONDS);
const CKB_SYNC_SAMPLE_RESET_THRESHOLD: Duration =
    Duration::from_secs(2 * CKB_PEER_REQUEST_TIMEOUT_SECONDS);

#[cfg(feature = "disable-ckb-rpc")]
static NEXT_WALLET_BIRTHDAY_TEMP_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug, Serialize)]
pub struct CkbWaitEstimate {
    pub lower_seconds: u64,
    pub upper_seconds: u64,
    pub retry_after_seconds: u64,
    pub confidence: &'static str,
}

#[derive(Default)]
pub(crate) struct CkbSyncEstimator {
    last_sample: Option<(Instant, u64)>,
    lag_started_at: Option<Instant>,
    last_progress_at: Option<Instant>,
    smoothed_blocks_per_second: Option<f64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CkbReadiness {
    pub ready: bool,
    pub mode: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tip_block_number: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub indexed_block_number: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lag: Option<u64>,
    pub max_acceptable_lag: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_estimate: Option<CkbWaitEstimate>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl CkbReadiness {
    fn unavailable(tip_block_number: Option<u64>, reason: impl Into<String>) -> Self {
        Self {
            ready: false,
            mode: ckb_readiness_mode(),
            tip_block_number,
            indexed_block_number: None,
            lag: None,
            max_acceptable_lag: CKB_READINESS_MAX_INDEXER_LAG,
            wait_estimate: None,
            reason: Some(reason.into()),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct CkbBalance {
    pub ready: bool,
    pub mode: &'static str,
    pub address: String,
    pub lock_args: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tip_block_number: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub indexed_block_number: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lag: Option<u64>,
    pub cell_count: u64,
    pub capacity_shannons: String,
    pub capacity_ckb: String,
    pub scope: &'static str,
}

#[cfg(feature = "disable-ckb-rpc")]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct WalletBirthdayMetadata {
    version: u32,
    network: String,
    genesis_hash: String,
    address: String,
    lock_args: String,
    history_start_block: u64,
    source: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct WalletHistoryDiscovery {
    pub(crate) indexer_tip: u64,
    pub(crate) earliest_base_ckb_cell_block: Option<u64>,
}

impl CkbSyncEstimator {
    fn observe(&mut self, readiness: &CkbReadiness, now: Instant) -> Option<CkbWaitEstimate> {
        if readiness.reason.as_deref() == Some("CKB chain tip is not current") {
            self.reset_unavailable();
            return None;
        }
        let (Some(indexed_block_number), Some(lag)) =
            (readiness.indexed_block_number, readiness.lag)
        else {
            self.reset_unavailable();
            return None;
        };

        if let Some((last_at, last_indexed)) = self.last_sample {
            let elapsed = now.saturating_duration_since(last_at);
            if indexed_block_number < last_indexed || elapsed > CKB_SYNC_SAMPLE_RESET_THRESHOLD {
                self.smoothed_blocks_per_second = None;
                self.last_progress_at = None;
                self.lag_started_at = Some(now);
            } else if indexed_block_number > last_indexed && elapsed >= Duration::from_millis(500) {
                let sample_rate =
                    (indexed_block_number - last_indexed) as f64 / elapsed.as_secs_f64();
                self.smoothed_blocks_per_second = Some(
                    self.smoothed_blocks_per_second
                        .map(|rate| rate * 0.5 + sample_rate * 0.5)
                        .unwrap_or(sample_rate),
                );
                self.last_progress_at = Some(now);
            }
        }
        self.last_sample = Some((now, indexed_block_number));

        if readiness.ready || lag == 0 {
            self.lag_started_at = None;
            return None;
        }

        self.lag_started_at.get_or_insert(now);

        if let Some(rate) = self.smoothed_blocks_per_second.filter(|rate| *rate > 0.0) {
            if self.last_progress_at.is_some_and(|last_progress| {
                now.saturating_duration_since(last_progress) < CKB_SYNC_STALL_THRESHOLD
            }) {
                let expected = ((lag as f64 / rate).ceil() as u64).max(1);
                return Some(CkbWaitEstimate {
                    lower_seconds: (expected / 2).max(1),
                    upper_seconds: expected
                        .saturating_mul(2)
                        .saturating_add(CKB_READINESS_RETRY_SECONDS),
                    retry_after_seconds: CKB_READINESS_RETRY_SECONDS,
                    confidence: "measured",
                });
            }
        }

        let batches = lag.div_ceil(CKB_FILTER_BATCH_SIZE).max(1);
        let lag_started_at = self.lag_started_at.unwrap_or(now);
        let stalled = now.saturating_duration_since(lag_started_at) >= CKB_SYNC_STALL_THRESHOLD;
        Some(CkbWaitEstimate {
            lower_seconds: batches.saturating_mul(CKB_READINESS_RETRY_SECONDS),
            upper_seconds: batches
                .saturating_mul(CKB_PEER_REQUEST_TIMEOUT_SECONDS)
                .clamp(
                    CKB_PEER_REQUEST_TIMEOUT_SECONDS,
                    30 * CKB_PEER_REQUEST_TIMEOUT_SECONDS,
                )
                .max(if stalled {
                    2 * CKB_PEER_REQUEST_TIMEOUT_SECONDS
                } else {
                    0
                }),
            retry_after_seconds: CKB_READINESS_RETRY_SECONDS,
            confidence: if stalled { "stalled" } else { "low" },
        })
    }

    fn reset_unavailable(&mut self) {
        self.last_sample = None;
        self.lag_started_at = None;
        self.last_progress_at = None;
        self.smoothed_blocks_per_second = None;
    }
}

fn ckb_readiness_mode() -> &'static str {
    if cfg!(feature = "disable-ckb-rpc") {
        "light_client"
    } else {
        "external_rpc"
    }
}

fn evaluate_ckb_readiness(
    tip_block_number: u64,
    tip_timestamp_millis: u64,
    indexed_block_number: u64,
    now_millis: u64,
) -> CkbReadiness {
    evaluate_ckb_readiness_with_lag_tolerance(
        tip_block_number,
        tip_timestamp_millis,
        indexed_block_number,
        now_millis,
        CKB_READINESS_MAX_INDEXER_LAG,
    )
}

fn evaluate_ckb_readiness_with_lag_tolerance(
    tip_block_number: u64,
    tip_timestamp_millis: u64,
    indexed_block_number: u64,
    now_millis: u64,
    max_acceptable_lag: u64,
) -> CkbReadiness {
    let lag = tip_block_number.saturating_sub(indexed_block_number);
    let tip_is_current = tip_block_number > 0
        && now_millis.abs_diff(tip_timestamp_millis) <= CKB_READINESS_MAX_TIP_AGE_MILLIS;
    let reason = if !tip_is_current {
        Some("CKB chain tip is not current".to_string())
    } else if lag > max_acceptable_lag {
        Some(format!(
            "CKB indexer is {lag} block(s) behind the chain tip; maximum acceptable lag is {max_acceptable_lag}"
        ))
    } else {
        None
    };

    CkbReadiness {
        ready: reason.is_none(),
        mode: ckb_readiness_mode(),
        tip_block_number: Some(tip_block_number),
        indexed_block_number: Some(indexed_block_number),
        lag: Some(lag),
        max_acceptable_lag,
        wait_estimate: None,
        reason,
    }
}

async fn query_ckb_readiness(ckb_config: &CkbConfig) -> CkbReadiness {
    let client = ckb_config.ckb_rpc_client();
    let tip = match client.get_tip_header().await {
        Ok(tip) => tip,
        Err(err) => {
            return CkbReadiness::unavailable(
                None,
                format!("failed to query CKB chain tip: {err}"),
            );
        }
    };
    let tip_block_number = tip.inner.number.value();
    let tip_timestamp_millis = tip.inner.timestamp.value();
    let indexed_tip = match client.get_indexer_tip().await {
        Ok(Some(indexed_tip)) => indexed_tip,
        Ok(None) => {
            return CkbReadiness::unavailable(
                Some(tip_block_number),
                "CKB indexer tip is not available",
            );
        }
        Err(err) => {
            return CkbReadiness::unavailable(
                Some(tip_block_number),
                format!("failed to query CKB indexer tip: {err}"),
            );
        }
    };

    evaluate_ckb_readiness(
        tip_block_number,
        tip_timestamp_millis,
        indexed_tip.block_number.value(),
        unix_time_millis(),
    )
}

fn unix_time_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(crate) async fn current_ckb_readiness(handle: &FiberHandle) -> CkbReadiness {
    #[cfg(feature = "disable-ckb-rpc")]
    let mut readiness = if let Some(local_ckb) = handle.ckb_monitor.as_ref() {
        let (tip_block_number, tip_timestamp_millis, indexed_block_number) =
            local_ckb.sync_snapshot();
        evaluate_ckb_readiness_with_lag_tolerance(
            tip_block_number,
            tip_timestamp_millis,
            indexed_block_number,
            unix_time_millis(),
            local_ckb.operational_lag_tolerance(),
        )
    } else {
        query_ckb_readiness(&handle.ckb_config).await
    };
    #[cfg(not(feature = "disable-ckb-rpc"))]
    let mut readiness = query_ckb_readiness(&handle.ckb_config).await;
    if let Ok(mut estimator) = handle.ckb_sync_estimator.lock() {
        readiness.wait_estimate = estimator.observe(&readiness, Instant::now());
    }
    readiness
}

pub(crate) async fn ensure_ckb_ready(handle: &FiberHandle) -> native::Result<()> {
    let readiness = current_ckb_readiness(handle).await;
    if readiness.ready {
        return Ok(());
    }

    let detail = serde_json::to_string(&readiness)
        .unwrap_or_else(|_| "CKB readiness details are unavailable".to_string());
    Err(native::Error::new(
        native::ErrorKind::NotReady,
        format!("CKB backend is not ready: {detail}"),
    ))
}

fn format_ckb_capacity(shannons: u64) -> String {
    const SHANNONS_PER_CKB: u64 = 100_000_000;
    format!(
        "{}.{:08}",
        shannons / SHANNONS_PER_CKB,
        shannons % SHANNONS_PER_CKB
    )
}

pub(crate) fn ckb_address_network(chain: &str) -> NetworkType {
    match chain {
        "mainnet" | "ckb" => NetworkType::Mainnet,
        "testnet" | "ckb_testnet" => NetworkType::Testnet,
        "staging" | "ckb_staging" => NetworkType::Staging,
        "preview" | "ckb_preview" => NetworkType::Preview,
        "dev" | "ckb_dev" => NetworkType::Dev,
        _ => NetworkType::Dev,
    }
}

pub(crate) fn load_chain_genesis_block(
    chain: &str,
    base_dir: &Path,
) -> std::result::Result<ckb_types::core::BlockView, String> {
    let chain_spec = ChainSpec::load_from(&match chain {
        "mainnet" => Resource::bundled("specs/mainnet.toml".to_string()),
        "testnet" => Resource::bundled("specs/testnet.toml".to_string()),
        path => Resource::file_system(base_dir.join(path)),
    })
    .map_err(|err| format!("failed to load chain spec: {err}"))?;
    chain_spec
        .build_genesis()
        .map_err(|err| format!("failed to build ckb genesis block: {err}"))
}

pub(crate) fn funding_lock_from_genesis(
    ckb_config: &CkbConfig,
    genesis_block: &ckb_types::core::BlockView,
) -> std::result::Result<ckb_types::packed::Script, String> {
    use ckb_types::{core::ScriptHashType, prelude::*};

    let secp256k1_type_script = genesis_block
        .transaction(0)
        .and_then(|transaction| transaction.output(1))
        .and_then(|output| output.type_().to_opt())
        .ok_or_else(|| {
            "failed to derive the CKB funding lock script from the genesis block".to_string()
        })?;
    let secret_key = ckb_config
        .read_secret_key()
        .map_err(|err| format!("failed to read the CKB funding key: {err}"))?;
    let address_payload =
        CkbAddressPayload::from_pubkey(&secret_key.public_key(secp256k1::SECP256K1));
    Ok(ckb_types::packed::Script::new_builder()
        .code_hash(secp256k1_type_script.calc_script_hash())
        .hash_type(ScriptHashType::Type)
        .args(address_payload.args().pack())
        .build())
}

#[cfg(feature = "disable-ckb-rpc")]
fn read_wallet_birthday_metadata(
    path: &Path,
) -> std::result::Result<Option<WalletBirthdayMetadata>, String> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(format!(
                "failed to read wallet birthday {}: {err}",
                path.display()
            ))
        }
    };
    serde_json::from_reader(BufReader::new(file))
        .map(Some)
        .map_err(|err| format!("failed to parse wallet birthday {}: {err}", path.display()))
}

#[cfg(feature = "disable-ckb-rpc")]
pub(crate) fn read_wallet_birthday_height(path: &Path) -> std::result::Result<Option<u64>, String> {
    Ok(read_wallet_birthday_metadata(path)?.map(|metadata| metadata.history_start_block))
}

#[cfg(feature = "disable-ckb-rpc")]
fn write_wallet_birthday_metadata(
    path: &Path,
    metadata: &WalletBirthdayMetadata,
) -> std::result::Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| format!("wallet birthday path {} has no parent", path.display()))?;
    std::fs::create_dir_all(parent).map_err(|err| {
        format!(
            "failed to create wallet birthday directory {}: {err}",
            parent.display()
        )
    })?;
    #[cfg(unix)]
    std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700)).map_err(|err| {
        format!(
            "failed to secure wallet birthday directory {}: {err}",
            parent.display()
        )
    })?;

    let temp_id = NEXT_WALLET_BIRTHDAY_TEMP_ID.fetch_add(1, Ordering::Relaxed);
    let temp_path = parent.join(format!(
        ".{}.{}.{}.tmp",
        ckb_light_client::config::WALLET_BIRTHDAY_FILE,
        std::process::id(),
        temp_id
    ));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)
            .map_err(|err| {
                format!(
                    "failed to create temporary wallet birthday {}: {err}",
                    temp_path.display()
                )
            })?;
        #[cfg(unix)]
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(|err| {
                format!(
                    "failed to secure temporary wallet birthday {}: {err}",
                    temp_path.display()
                )
            })?;
        serde_json::to_writer_pretty(&mut file, metadata).map_err(|err| {
            format!(
                "failed to serialize wallet birthday {}: {err}",
                temp_path.display()
            )
        })?;
        file.write_all(b"\n").map_err(|err| {
            format!(
                "failed to finish wallet birthday {}: {err}",
                temp_path.display()
            )
        })?;
        file.sync_all().map_err(|err| {
            format!(
                "failed to flush wallet birthday {}: {err}",
                temp_path.display()
            )
        })?;
        std::fs::rename(&temp_path, path).map_err(|err| {
            format!(
                "failed to install wallet birthday {}: {err}",
                path.display()
            )
        })?;
        if let Ok(directory) = File::open(parent) {
            let _ = directory.sync_all();
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temp_path);
    }
    result
}

#[cfg(feature = "disable-ckb-rpc")]
pub(crate) fn read_legacy_history_start_block(
    path: &Path,
) -> std::result::Result<Option<u64>, String> {
    let value = match std::fs::read_to_string(path) {
        Ok(value) => value,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(format!(
                "failed to read legacy wallet birthday {}: {err}",
                path.display()
            ))
        }
    };
    let value = value.trim();
    let digits = value.strip_prefix("0x").ok_or_else(|| {
        format!(
            "legacy wallet birthday {} must be a 0x-prefixed hexadecimal height",
            path.display()
        )
    })?;
    if digits.is_empty() {
        return Err(format!(
            "legacy wallet birthday {} has an empty height",
            path.display()
        ));
    }
    u64::from_str_radix(digits, 16)
        .map(Some)
        .map_err(|err| format!("invalid legacy wallet birthday {}: {err}", path.display()))
}

pub(crate) fn select_wallet_history_start_block(
    discovery: &WalletHistoryDiscovery,
    safety_blocks: u64,
) -> u64 {
    discovery
        .earliest_base_ckb_cell_block
        .unwrap_or(discovery.indexer_tip)
        .saturating_sub(safety_blocks)
}

#[cfg(any(feature = "disable-ckb-rpc", test))]
pub(crate) fn select_earliest_history_start_block(
    configured: Option<u64>,
    persisted: Option<u64>,
    discovered: Option<u64>,
    legacy: Option<u64>,
) -> u64 {
    [configured, persisted, discovered, legacy]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or_default()
}

#[cfg(feature = "disable-ckb-rpc")]
fn validate_wallet_birthday_metadata(
    metadata: &WalletBirthdayMetadata,
    network: &str,
    genesis_hash: &str,
    address: &str,
    lock_args: &str,
    path: &Path,
) -> std::result::Result<(), String> {
    if metadata.version != CKB_WALLET_BIRTHDAY_VERSION {
        return Err(format!(
            "wallet birthday {} has unsupported version {}",
            path.display(),
            metadata.version
        ));
    }
    for (field, actual, expected) in [
        ("network", metadata.network.as_str(), network),
        ("genesis_hash", metadata.genesis_hash.as_str(), genesis_hash),
        ("address", metadata.address.as_str(), address),
        ("lock_args", metadata.lock_args.as_str(), lock_args),
    ] {
        if actual != expected {
            return Err(format!(
                "wallet birthday {} belongs to a different {field}: expected {expected}, found {actual}",
                path.display()
            ));
        }
    }
    Ok(())
}

#[cfg(feature = "disable-ckb-rpc")]
pub(crate) fn resolve_wallet_birthday(
    parsed_config: &mut ParsedFfiConfig,
    genesis_block: &ckb_types::core::BlockView,
    discovered_history_start_block: Option<u64>,
    status_reporter: ckb_light_client::CkbPrepareStatusReporter<'_>,
) -> std::result::Result<(), String> {
    use ckb_types::prelude::Unpack;

    let fiber_config = parsed_config
        .fiber
        .fiber
        .as_ref()
        .ok_or_else(|| "fiber service must be enabled in config services".to_string())?;
    let ckb_config = parsed_config
        .fiber
        .ckb
        .as_ref()
        .ok_or_else(|| "service fiber requires service ckb to be enabled".to_string())?;
    let funding_lock = funding_lock_from_genesis(ckb_config, genesis_block)?;
    let address_payload = CkbAddressPayload::from(funding_lock.clone());
    let lock_args = format!("0x{}", hex::encode(address_payload.args()));
    let address = CkbAddress::new(
        ckb_address_network(&fiber_config.chain),
        address_payload,
        true,
    )
    .to_string();
    let expected_genesis_hash: ckb_types::H256 = genesis_block.hash().unpack();
    let genesis_hash = format!("{expected_genesis_hash:#x}");

    let birthday_path = parsed_config.light_client.wallet_birthday_path.clone();
    let legacy_start = read_legacy_history_start_block(
        &parsed_config.light_client.legacy_history_start_block_path,
    )?;

    let persisted = read_wallet_birthday_metadata(&birthday_path)?;
    if let Some(metadata) = persisted.as_ref() {
        validate_wallet_birthday_metadata(
            metadata,
            &fiber_config.chain,
            &genesis_hash,
            &address,
            &lock_args,
            &birthday_path,
        )?;
    }

    let persisted_height = persisted
        .as_ref()
        .map(|metadata| metadata.history_start_block);
    let configured_height = parsed_config
        .light_client
        .history_start_block_is_explicit
        .then_some(parsed_config.light_client.history_start_block);
    let has_history_start_block = [
        configured_height,
        persisted_height,
        discovered_history_start_block,
        legacy_start,
    ]
    .into_iter()
    .any(|height| height.is_some());
    if !has_history_start_block {
        parsed_config.light_client.history_start_block = 0;
        status_reporter(ckb_light_client::CkbPrepareStatus::WalletBirthday {
            address,
            history_start_block: 0,
            source: "default_genesis".to_string(),
        });
        return Ok(());
    }
    let history_start_block = select_earliest_history_start_block(
        configured_height,
        persisted_height,
        discovered_history_start_block,
        legacy_start,
    );

    let source = if persisted_height == Some(history_start_block) {
        "persisted"
    } else if legacy_start == Some(history_start_block)
        && persisted_height != Some(history_start_block)
        && discovered_history_start_block != Some(history_start_block)
    {
        "legacy_floor"
    } else if discovered_history_start_block == Some(history_start_block)
        && persisted_height != Some(history_start_block)
    {
        "external_discovery"
    } else if configured_height == Some(history_start_block) {
        "configured"
    } else {
        "earliest_safe_height"
    };
    if persisted_height != Some(history_start_block) {
        let metadata = WalletBirthdayMetadata {
            version: CKB_WALLET_BIRTHDAY_VERSION,
            network: fiber_config.chain.clone(),
            genesis_hash,
            address: address.clone(),
            lock_args,
            history_start_block,
            source: source.to_string(),
        };
        write_wallet_birthday_metadata(&birthday_path, &metadata)?;
    }
    parsed_config.light_client.history_start_block = history_start_block;
    status_reporter(ckb_light_client::CkbPrepareStatus::WalletBirthday {
        address,
        history_start_block,
        source: source.to_string(),
    });
    Ok(())
}

pub(crate) async fn discover_wallet_history(
    rpc_url: &str,
    funding_lock: ckb_types::packed::Script,
    max_indexer_lag: u64,
) -> std::result::Result<WalletHistoryDiscovery, String> {
    let rpc = ckb_sdk::CkbRpcAsyncClient::new_with_timeout(rpc_url, Duration::from_secs(30))
        .map_err(|err| format!("failed to create wallet discovery RPC client: {err}"))?;
    let node_tip = rpc
        .get_tip_block_number()
        .await
        .map_err(|err| format!("wallet history discovery RPC get_tip_block_number failed: {err}"))?
        .value();
    let indexer_tip = rpc
        .get_indexer_tip()
        .await
        .map_err(|err| format!("wallet history discovery RPC get_indexer_tip failed: {err}"))?
        .ok_or_else(|| "wallet history discovery RPC has no CKB Indexer enabled".to_string())?
        .block_number
        .value();
    if indexer_tip > node_tip {
        return Err(format!(
            "wallet history discovery Indexer tip {indexer_tip} is above its node tip {node_tip}"
        ));
    }
    let indexer_lag = node_tip.saturating_sub(indexer_tip);
    if indexer_lag > max_indexer_lag {
        return Err(format!(
            "wallet history discovery Indexer is {indexer_lag} blocks behind its node; maximum acceptable lag is {max_indexer_lag}"
        ));
    }

    let search_key = CkbIndexerSearchKey {
        script: funding_lock.into(),
        script_type: CkbIndexerScriptType::Lock,
        script_search_mode: Some(CkbIndexerSearchMode::Exact),
        filter: Some(CkbIndexerSearchKeyFilter {
            script: None,
            script_len_range: Some([0u64.into(), 1u64.into()]),
            output_data: None,
            output_data_filter_mode: None,
            output_data_len_range: Some([0u64.into(), 1u64.into()]),
            output_capacity_range: None,
            block_range: None,
        }),
        with_data: Some(false),
        group_by_transaction: Some(false),
    };
    let earliest_base_ckb_cell_block = rpc
        .get_cells(search_key, CkbIndexerOrder::Asc, 1u32.into(), None)
        .await
        .map_err(|err| format!("wallet history discovery RPC get_cells failed: {err}"))?
        .objects
        .first()
        .map(|cell| cell.block_number.value());
    if earliest_base_ckb_cell_block.is_some_and(|height| height > indexer_tip) {
        return Err(
            "wallet history discovery Indexer returned a Cell above its own tip".to_string(),
        );
    }
    Ok(WalletHistoryDiscovery {
        indexer_tip,
        earliest_base_ckb_cell_block,
    })
}

pub(crate) async fn query_ckb_balance(
    ckb_config: &CkbConfig,
    chain: &str,
    readiness: CkbReadiness,
) -> std::result::Result<CkbBalance, String> {
    let funding_lock = ckb_config
        .get_default_funding_lock_script()
        .map_err(|err| format!("failed to derive the CKB funding lock script: {err}"))?;
    let address_payload = CkbAddressPayload::from(funding_lock.clone());
    let lock_args = format!("0x{}", hex::encode(address_payload.args()));
    let address = CkbAddress::new(ckb_address_network(chain), address_payload, true).to_string();
    let search_key = CkbIndexerSearchKey {
        script: funding_lock.into(),
        script_type: CkbIndexerScriptType::Lock,
        script_search_mode: Some(CkbIndexerSearchMode::Exact),
        filter: Some(CkbIndexerSearchKeyFilter {
            script: None,
            script_len_range: Some([0u64.into(), 1u64.into()]),
            output_data: None,
            output_data_filter_mode: None,
            output_data_len_range: Some([0u64.into(), 1u64.into()]),
            output_capacity_range: None,
            block_range: None,
        }),
        with_data: Some(false),
        group_by_transaction: Some(false),
    };
    let client = CkbRpcClient::new(ckb_config);
    let mut after = None;
    let mut cell_count = 0u64;
    let mut capacity_shannons = 0u64;

    loop {
        let page = client
            .get_cells(
                search_key.clone(),
                CkbIndexerOrder::Asc,
                CKB_BALANCE_PAGE_SIZE,
                after.clone(),
            )
            .await
            .map_err(|err| format!("failed to query CKB wallet cells: {err}"))?;
        let page_len = page.objects.len();

        for cell in page.objects {
            cell_count = cell_count
                .checked_add(1)
                .ok_or_else(|| "CKB wallet cell count overflowed u64".to_string())?;
            capacity_shannons = capacity_shannons
                .checked_add(cell.output.capacity.value())
                .ok_or_else(|| "CKB wallet capacity overflowed u64".to_string())?;
        }

        if page_len < CKB_BALANCE_PAGE_SIZE as usize {
            break;
        }
        if after.as_ref() == Some(&page.last_cursor) {
            return Err("CKB wallet cell pagination cursor did not advance".to_string());
        }
        after = Some(page.last_cursor);
    }

    Ok(CkbBalance {
        ready: readiness.ready,
        mode: readiness.mode,
        address,
        lock_args,
        tip_block_number: readiness.tip_block_number,
        indexed_block_number: readiness.indexed_block_number,
        lag: readiness.lag,
        cell_count,
        capacity_shannons: capacity_shannons.to_string(),
        capacity_ckb: format_ckb_capacity(capacity_shannons),
        scope: "base_ckb_only",
    })
}

#[cfg(test)]
mod ckb_readiness_tests {
    use clap_serde_derive::ClapSerde;

    use super::*;

    #[test]
    fn preparation_never_advances_any_known_history_height() {
        assert_eq!(
            select_earliest_history_start_block(Some(80), Some(70), Some(50), Some(60)),
            50
        );
        assert_eq!(
            select_earliest_history_start_block(None, Some(40), Some(90), None),
            40
        );
        assert_eq!(
            select_earliest_history_start_block(None, None, None, None),
            0
        );
    }

    #[test]
    fn ckb_capacity_uses_eight_decimal_places() {
        assert_eq!(format_ckb_capacity(0), "0.00000000");
        assert_eq!(format_ckb_capacity(50_000_000_274), "500.00000274");
    }

    #[test]
    fn ckb_address_network_uses_the_chain_prefix() {
        assert_eq!(ckb_address_network("mainnet"), NetworkType::Mainnet);
        assert_eq!(ckb_address_network("testnet"), NetworkType::Testnet);
        assert_eq!(ckb_address_network("ckb_preview"), NetworkType::Preview);
        assert_eq!(
            ckb_address_network("/tmp/custom-dev.toml"),
            NetworkType::Dev
        );
    }

    #[test]
    fn readiness_rejects_indexer_lag_above_the_operational_limit() {
        let readiness = evaluate_ckb_readiness(120, 10_000, 110, 10_000);

        assert!(!readiness.ready);
        assert_eq!(readiness.tip_block_number, Some(120));
        assert_eq!(readiness.indexed_block_number, Some(110));
        assert_eq!(readiness.lag, Some(10));
        assert_eq!(
            readiness.reason.as_deref(),
            Some("CKB indexer is 10 block(s) behind the chain tip; maximum acceptable lag is 0")
        );
    }

    #[test]
    fn readiness_rejects_one_block_script_index_drift() {
        let readiness = evaluate_ckb_readiness(120, 10_000, 119, 10_000);

        assert!(!readiness.ready);
        assert_eq!(readiness.lag, Some(1));
        assert_eq!(readiness.max_acceptable_lag, 0);
        assert_eq!(
            readiness.reason.as_deref(),
            Some("CKB indexer is 1 block(s) behind the chain tip; maximum acceptable lag is 0")
        );
    }

    #[test]
    fn operational_snapshot_accepts_lag_within_its_explicit_limit() {
        let readiness = evaluate_ckb_readiness_with_lag_tolerance(120, 10_000, 114, 10_000, 6);

        assert!(readiness.ready);
        assert_eq!(readiness.lag, Some(6));
        assert_eq!(readiness.max_acceptable_lag, 6);
        assert_eq!(readiness.reason, None);
    }

    #[test]
    fn readiness_rejects_a_stale_chain_tip() {
        let now = CKB_READINESS_MAX_TIP_AGE_MILLIS + 20_000;
        let readiness = evaluate_ckb_readiness(120, 10_000, 120, now);

        assert!(!readiness.ready);
        assert_eq!(
            readiness.reason.as_deref(),
            Some("CKB chain tip is not current")
        );
        assert!(CkbSyncEstimator::default()
            .observe(&readiness, Instant::now())
            .is_none());
    }

    #[test]
    fn readiness_accepts_a_current_fully_indexed_tip() {
        let readiness = evaluate_ckb_readiness(120, 10_000, 120, 10_000);

        assert!(readiness.ready);
        assert_eq!(readiness.lag, Some(0));
        assert!(readiness.wait_estimate.is_none());
        assert_eq!(readiness.reason, None);
    }

    #[test]
    fn first_lag_sample_returns_a_conservative_protocol_based_range() {
        let readiness = evaluate_ckb_readiness(120, 10_000, 114, 10_000);
        let mut estimator = CkbSyncEstimator::default();
        let estimate = estimator.observe(&readiness, Instant::now()).unwrap();

        assert_eq!(estimate.lower_seconds, 3);
        assert_eq!(estimate.upper_seconds, 60);
        assert_eq!(estimate.retry_after_seconds, 3);
        assert_eq!(estimate.confidence, "low");
    }

    #[test]
    fn repeated_samples_use_observed_indexing_speed() {
        let started = Instant::now();
        let mut estimator = CkbSyncEstimator::default();
        let first = evaluate_ckb_readiness(120, 10_000, 110, 10_000);
        let second = evaluate_ckb_readiness(120, 10_000, 113, 10_000);

        estimator.observe(&first, started).unwrap();
        let estimate = estimator
            .observe(&second, started + Duration::from_secs(3))
            .unwrap();

        assert_eq!(estimate.lower_seconds, 3);
        assert_eq!(estimate.upper_seconds, 17);
        assert_eq!(estimate.confidence, "measured");
    }

    #[test]
    fn catch_up_to_zero_preserves_the_measured_rate_for_the_next_block() {
        let started = Instant::now();
        let mut estimator = CkbSyncEstimator::default();
        let behind = evaluate_ckb_readiness(120, 10_000, 110, 10_000);
        let caught_up = evaluate_ckb_readiness(120, 10_000, 120, 10_000);
        let next_block = evaluate_ckb_readiness(121, 10_000, 120, 10_000);

        estimator.observe(&behind, started).unwrap();
        assert!(estimator
            .observe(&caught_up, started + Duration::from_secs(10))
            .is_none());
        let estimate = estimator
            .observe(&next_block, started + Duration::from_secs(13))
            .unwrap();

        assert_eq!(estimate.confidence, "measured");
        assert_eq!(estimate.lower_seconds, 1);
        assert_eq!(estimate.upper_seconds, 5);
    }

    #[test]
    fn normal_filter_batch_pause_keeps_the_measured_rate() {
        let started = Instant::now();
        let mut estimator = CkbSyncEstimator::default();
        let first = evaluate_ckb_readiness(120, 10_000, 110, 10_000);
        let progressed = evaluate_ckb_readiness(120, 10_000, 115, 10_000);
        let waiting_for_batch = evaluate_ckb_readiness(121, 10_000, 115, 10_000);

        estimator.observe(&first, started).unwrap();
        estimator
            .observe(&progressed, started + Duration::from_secs(5))
            .unwrap();
        let estimate = estimator
            .observe(&waiting_for_batch, started + Duration::from_secs(45))
            .unwrap();

        assert_eq!(estimate.confidence, "measured");
    }

    #[test]
    fn unchanged_progress_is_reported_as_stalled_after_threshold() {
        let started = Instant::now();
        let mut estimator = CkbSyncEstimator::default();
        let readiness = evaluate_ckb_readiness(120, 10_000, 114, 10_000);

        estimator.observe(&readiness, started).unwrap();
        let estimate = estimator
            .observe(
                &readiness,
                started + CKB_SYNC_STALL_THRESHOLD + Duration::from_secs(1),
            )
            .unwrap();

        assert_eq!(estimate.upper_seconds, 120);
        assert_eq!(estimate.confidence, "stalled");
    }

    #[test]
    fn query_ckb_readiness_completes_inside_tokio_runtime() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let mut ckb_config = CkbConfig::from(<CkbConfig as ClapSerde>::Opt::default());
        ckb_config.rpc_url = format!("http://{addr}");

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let readiness = runtime.block_on(query_ckb_readiness(&ckb_config));

        assert!(!readiness.ready);
        assert!(readiness
            .reason
            .as_deref()
            .is_some_and(|reason| reason.contains("failed to query CKB chain tip")));
    }

    #[test]
    fn wallet_history_selection_uses_earliest_cell() {
        let funded = WalletHistoryDiscovery {
            indexer_tip: 9_998,
            earliest_base_ckb_cell_block: Some(7_000),
        };
        assert_eq!(select_wallet_history_start_block(&funded, 1_000), 6_000);

        let empty = WalletHistoryDiscovery {
            indexer_tip: 9_998,
            earliest_base_ckb_cell_block: None,
        };
        assert_eq!(select_wallet_history_start_block(&empty, 1_000), 8_998);
    }

    #[cfg(feature = "disable-ckb-rpc")]
    #[test]
    fn wallet_birthday_metadata_round_trips_and_rejects_another_wallet() {
        let directory = std::env::temp_dir().join(format!(
            "fiber-ffi-wallet-birthday-test-{}-{}",
            std::process::id(),
            NEXT_WALLET_BIRTHDAY_TEMP_ID.fetch_add(1, Ordering::Relaxed)
        ));
        let path = directory.join("wallet-birthday.json");
        let metadata = WalletBirthdayMetadata {
            version: CKB_WALLET_BIRTHDAY_VERSION,
            network: "testnet".to_string(),
            genesis_hash: "0xgenesis".to_string(),
            address: "ckt1wallet".to_string(),
            lock_args: "0x1234".to_string(),
            history_start_block: 42,
            source: "external_discovery".to_string(),
        };

        write_wallet_birthday_metadata(&path, &metadata).unwrap();
        assert_eq!(
            read_wallet_birthday_metadata(&path).unwrap(),
            Some(metadata.clone())
        );
        validate_wallet_birthday_metadata(
            &metadata,
            "testnet",
            "0xgenesis",
            "ckt1wallet",
            "0x1234",
            &path,
        )
        .unwrap();
        let error = validate_wallet_birthday_metadata(
            &metadata,
            "testnet",
            "0xgenesis",
            "ckt1another",
            "0x1234",
            &path,
        )
        .unwrap_err();
        assert!(error.contains("different address"));

        std::fs::remove_dir_all(directory).unwrap();
    }
}
