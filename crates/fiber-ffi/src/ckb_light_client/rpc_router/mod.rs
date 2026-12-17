//! Embedded CKB JSON-RPC router and translation layer backed by Light Client state.

mod convert;
mod handlers;
mod liveness;
mod scripts;
#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use ckb_chain_spec::consensus::Consensus;
use ckb_jsonrpc_types::{BlockNumber, HeaderView};
use ckb_light_client_lib::{
    service::{LightClientChainService, ScriptStatus, ScriptType},
    storage::{Storage, StorageWithChainData},
};
use ckb_types::{packed, prelude::Unpack, H256};
use jsonrpc_core::{Error, Params, Result};
use serde_json::Value;
use tracing::{debug, info};

use self::{
    convert::{indexed_tip_number, not_ready, required_script_target_tip, to_value, unsupported},
    liveness::PeerFundingLivenessRpc,
};

const NOT_READY_ERROR: i64 = -32010;
const UNSUPPORTED_ERROR: i64 = -32011;
const TRANSACTION_FAILED_TO_RESOLVE: i64 = -301;
const TRANSACTION_FAILED_TO_VERIFY: i64 = -302;
const POOL_REJECTED_TRANSACTION_BY_MIN_FEE_RATE: i64 = -1104;
const MAX_QUERY_LIMIT: u32 = 1_000;
const UNKNOWN_TX_INDEX: u32 = u32::MAX;
// Bump the marker when changing subscription semantics. V2 deliberately drops
// scripts discovered by the old, unrestricted get_transaction path once, then
// preserves scripts added by the controlled tracked-transaction expansion.
// Both custom keys start with b'F' (0x46), which must stay disjoint from
// ckb_light_client_lib::storage::KeyPrefix variants.
const REQUIRED_SCRIPTS_MARKER_KEY: &[u8] = b"FIBER_FFI_REQUIRED_SCRIPTS_V2";
const SCRIPT_COVERAGE_KEY_PREFIX: &[u8] = b"FIBER_FFI_SCRIPT_COVERAGE_V2";

const LOCAL_METHODS: &[&str] = &[
    "get_cells",
    "get_transactions",
    "get_tip_header",
    "get_tip_block_number",
    "get_indexer_tip",
    "get_consensus",
    "get_epoch_by_number",
    "get_block_by_number",
    "get_header",
    "get_header_by_number",
    "get_block_median_time",
    "get_transaction",
    "get_live_cell",
    "send_transaction",
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Route {
    Local,
    Unsupported,
}

#[derive(Clone)]
pub(crate) struct RpcRouter {
    storage: Arc<Storage>,
    chain_service: LightClientChainService,
    consensus: Arc<Consensus>,
    pending_inputs: Arc<Mutex<PendingInputReservations>>,
    indexed_script_starts: Arc<Mutex<HashMap<(packed::Script, IndexedScriptType), u64>>>,
    pinned_cell_deps: Arc<HashSet<packed::OutPoint>>,
    peer_funding_liveness_rpc: Option<PeerFundingLivenessRpc>,
    operational_lag_tolerance: u64,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum IndexedScriptType {
    Lock,
    Type,
}

impl IndexedScriptType {
    fn service_type(self) -> ScriptType {
        match self {
            Self::Lock => ScriptType::Lock,
            Self::Type => ScriptType::Type,
        }
    }
}

#[derive(Default)]
struct PendingInputReservations {
    owners: HashMap<packed::OutPoint, packed::Byte32>,
}

impl PendingInputReservations {
    fn retain(&mut self, mut keep: impl FnMut(&packed::Byte32) -> bool) {
        self.owners.retain(|_, owner| keep(owner));
    }

    fn conflicting_owner(
        &self,
        inputs: &[packed::OutPoint],
        tx_hash: &packed::Byte32,
    ) -> Option<(packed::OutPoint, packed::Byte32)> {
        inputs.iter().find_map(|input| {
            self.owners
                .get(input)
                .and_then(|owner| (owner != tx_hash).then(|| (input.clone(), owner.clone())))
        })
    }

    fn reserve(&mut self, inputs: &[packed::OutPoint], tx_hash: &packed::Byte32) {
        for input in inputs {
            self.owners.insert(input.clone(), tx_hash.clone());
        }
    }
}

impl RpcRouter {
    pub(crate) fn new(
        storage: Storage,
        chain_data: StorageWithChainData,
        consensus: Arc<Consensus>,
        pinned_cell_deps: HashSet<packed::OutPoint>,
        peer_funding_liveness_rpc_url: Option<String>,
        operational_lag_tolerance: u64,
    ) -> std::result::Result<Self, String> {
        let chain_service =
            LightClientChainService::new(chain_data.clone(), Arc::clone(&consensus));
        let peer_funding_liveness_rpc = peer_funding_liveness_rpc_url
            .map(|url| PeerFundingLivenessRpc::new(url, consensus.genesis_hash().unpack()))
            .transpose()?;

        Ok(Self {
            storage: Arc::new(storage),
            chain_service,
            consensus,
            pending_inputs: Arc::new(Mutex::new(PendingInputReservations::default())),
            indexed_script_starts: Arc::new(Mutex::new(HashMap::new())),
            pinned_cell_deps: Arc::new(pinned_cell_deps),
            peer_funding_liveness_rpc,
            operational_lag_tolerance,
        })
    }

    pub(crate) fn operational_lag_tolerance(&self) -> u64 {
        self.operational_lag_tolerance
    }

    pub(crate) fn methods() -> impl Iterator<Item = &'static str> {
        LOCAL_METHODS.iter().copied()
    }

    pub(crate) fn tip_header(&self) -> HeaderView {
        self.chain_service.get_tip_header()
    }

    pub(crate) fn script_statuses(&self) -> Vec<ScriptStatus> {
        self.chain_service.get_scripts()
    }

    pub(crate) fn indexed_tip_number(&self) -> u64 {
        indexed_tip_number(
            self.chain_service.get_tip_header().inner.number.value(),
            &self.chain_service.get_scripts(),
        )
    }

    fn required_script_target_tip(&self) -> u64 {
        required_script_target_tip(
            self.chain_service.get_tip_header().inner.number.value(),
            &self.chain_service.get_scripts(),
            self.operational_lag_tolerance,
        )
    }

    fn operational_tip_header(&self) -> Result<HeaderView> {
        let block_number = self.indexed_tip_number();
        let network_tip = self.chain_service.get_tip_header();
        if network_tip.inner.number.value() == block_number {
            return Ok(network_tip);
        }

        let block_hash = self.block_hash_by_number(block_number).ok_or_else(|| {
            not_ready(format!(
                "verified header at operational block {block_number} is not ready"
            ))
        })?;
        let block_hash: H256 = block_hash.unpack();
        self.chain_service.get_header(&block_hash).ok_or_else(|| {
            not_ready(format!(
                "verified header at operational block {block_number} is not stored"
            ))
        })
    }

    pub(crate) fn handle(&self, method: &'static str, params: Params) -> Result<Value> {
        let started = Instant::now();
        let timestamp_ms = unix_timestamp_ms();
        let params_hash = params_hash_hex(&serde_json::to_vec(&params).unwrap_or_default());
        let route = route_method(method);
        let result = match route {
            Route::Local => self.handle_local(method, params),
            Route::Unsupported => Err(unsupported(format!(
                "{method} is not supported by the embedded CKB RPC gateway"
            ))),
        };
        let elapsed_ms = started.elapsed().as_millis() as u64;
        let status = if result.is_ok() { "ok" } else { "error" };
        let error_code = result.as_ref().err().map(|err| err.code.code());
        info!(
            target: "fiber_ffi::ckb_rpc_audit",
            source = "light_client",
            method,
            params_hash = %params_hash,
            timestamp_ms,
            elapsed_ms,
            status,
            error_code,
            "embedded CKB RPC handled"
        );
        debug!(
            method,
            ?route,
            elapsed_ms,
            success = result.is_ok(),
            "handled embedded CKB RPC request"
        );
        result
    }

    fn handle_local(&self, method: &str, params: Params) -> Result<Value> {
        match method {
            "get_cells" => self.get_cells(params),
            "get_transactions" => self.get_transactions(params),
            "get_tip_header" => to_value(self.operational_tip_header()?),
            "get_tip_block_number" => to_value(BlockNumber::from(self.indexed_tip_number())),
            "get_indexer_tip" => self.get_indexer_tip(),
            "get_consensus" => to_value(ckb_jsonrpc_types::Consensus::from(
                (*self.consensus).clone(),
            )),
            "get_epoch_by_number" => self.get_epoch_by_number(params),
            "get_block_by_number" => self.get_block_by_number(params),
            "get_header" => self.get_header(params),
            "get_header_by_number" => self.get_header_by_number(params),
            "get_block_median_time" => self.get_block_median_time(params),
            "get_transaction" => self.get_transaction(params),
            "get_live_cell" => self.get_live_cell(params),
            "send_transaction" => self.send_transaction(params),
            _ => Err(Error::method_not_found()),
        }
    }
}

pub(super) fn unix_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(super) fn params_hash_hex(serialized: &[u8]) -> String {
    hex::encode(ckb_hash::blake2b_256(serialized))
}

fn route_method(method: &str) -> Route {
    if LOCAL_METHODS.contains(&method) {
        Route::Local
    } else {
        Route::Unsupported
    }
}
