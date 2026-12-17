//! Cell liveness proofs, script coverage tracking, and peer-funding liveness RPC.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Instant,
};

use ckb_jsonrpc_types::{BlockNumber, Script};
use ckb_light_client_lib::{
    service::{ScriptStatus, ScriptType, SetScriptsCommand, Status},
    storage::{Key, LightClientStorage, StorageBackend},
};
use ckb_sdk::CkbRpcClient;
use ckb_types::{
    bytes::Bytes,
    packed,
    prelude::{Entity, Unpack},
    H256,
};
use jsonrpc_core::Result;
use tracing::{debug, info};

use super::super::config::REMOTE_DATA_TIMEOUT;
use super::{
    convert::{internal_error, not_ready, same_script_type, transaction_failed_to_resolve},
    params_hash_hex,
    scripts::output_matches_registered_scripts,
    unix_timestamp_ms, IndexedScriptType, RpcRouter, SCRIPT_COVERAGE_KEY_PREFIX,
};

#[derive(Clone)]
pub(super) struct PeerFundingLivenessRpc {
    url: String,
    expected_genesis_hash: H256,
    chain_verified: Arc<AtomicBool>,
}

impl PeerFundingLivenessRpc {
    pub(super) fn new(
        url: String,
        expected_genesis_hash: H256,
    ) -> std::result::Result<Self, String> {
        CkbRpcClient::new_with_timeout(&url, REMOTE_DATA_TIMEOUT)
            .map_err(|_| "invalid ckb_light_client.peer_funding_liveness_rpc_url".to_string())?;
        Ok(Self {
            url,
            expected_genesis_hash,
            chain_verified: Arc::new(AtomicBool::new(false)),
        })
    }

    pub(super) fn cell_is_live(
        &self,
        out_point: &packed::OutPoint,
        deadline: Instant,
    ) -> std::result::Result<bool, String> {
        self.verify_chain(deadline)?;
        let client = self.client(deadline)?;
        let rpc_out_point: ckb_jsonrpc_types::OutPoint = out_point.clone().into();
        let params_hash = params_hash_hex(
            &serde_json::to_vec(&serde_json::json!([rpc_out_point, false])).unwrap_or_default(),
        );
        let timestamp_ms = unix_timestamp_ms();
        let started = Instant::now();
        let response = match client.get_live_cell(rpc_out_point, false) {
            Ok(response) => {
                info!(
                    target: "fiber_ffi::ckb_rpc_audit",
                    source = "external_liveness_rpc",
                    endpoint = %sanitize_endpoint(&self.url),
                    method = "get_live_cell",
                    params_hash = %params_hash,
                    timestamp_ms,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    status = %response.status,
                    "outbound CKB RPC call"
                );
                response
            }
            Err(_) => {
                info!(
                    target: "fiber_ffi::ckb_rpc_audit",
                    source = "external_liveness_rpc",
                    endpoint = %sanitize_endpoint(&self.url),
                    method = "get_live_cell",
                    params_hash = %params_hash,
                    timestamp_ms,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    status = "error",
                    "outbound CKB RPC call"
                );
                return Err("peer funding liveness RPC get_live_cell failed".to_string());
            }
        };
        let is_live = interpret_external_liveness_status(&response.status)?;
        debug!(
            ?out_point,
            status = response.status,
            "used configured external RPC as peer funding input liveness reference"
        );
        Ok(is_live)
    }

    fn verify_chain(&self, deadline: Instant) -> std::result::Result<(), String> {
        if self.chain_verified.load(Ordering::Acquire) {
            return Ok(());
        }
        let client = self.client(deadline)?;
        let params_hash = params_hash_hex(b"[\"0x0\"]");
        let timestamp_ms = unix_timestamp_ms();
        let started = Instant::now();
        let observed = match client.get_block_hash(BlockNumber::from(0u64)) {
            Ok(Some(hash)) => {
                info!(
                    target: "fiber_ffi::ckb_rpc_audit",
                    source = "external_liveness_rpc",
                    endpoint = %sanitize_endpoint(&self.url),
                    method = "get_block_hash",
                    params_hash = %params_hash,
                    timestamp_ms,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    status = "ok",
                    "outbound CKB RPC call"
                );
                hash
            }
            Ok(None) => {
                info!(
                    target: "fiber_ffi::ckb_rpc_audit",
                    source = "external_liveness_rpc",
                    endpoint = %sanitize_endpoint(&self.url),
                    method = "get_block_hash",
                    params_hash = %params_hash,
                    timestamp_ms,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    status = "empty",
                    "outbound CKB RPC call"
                );
                return Err("peer funding liveness RPC returned no genesis block hash".to_string());
            }
            Err(_) => {
                info!(
                    target: "fiber_ffi::ckb_rpc_audit",
                    source = "external_liveness_rpc",
                    endpoint = %sanitize_endpoint(&self.url),
                    method = "get_block_hash",
                    params_hash = %params_hash,
                    timestamp_ms,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    status = "error",
                    "outbound CKB RPC call"
                );
                return Err("peer funding liveness RPC genesis query failed".to_string());
            }
        };
        if observed != self.expected_genesis_hash {
            return Err(format!(
                "peer funding liveness RPC is on the wrong chain: expected genesis {:#x}, got {observed:#x}",
                self.expected_genesis_hash
            ));
        }
        self.chain_verified.store(true, Ordering::Release);
        Ok(())
    }

    fn client(&self, deadline: Instant) -> std::result::Result<CkbRpcClient, String> {
        let timeout = deadline
            .checked_duration_since(Instant::now())
            .ok_or_else(|| {
                "peer funding liveness RPC query exceeded the Light Client data deadline"
                    .to_string()
            })?;
        if timeout.is_zero() {
            return Err(
                "peer funding liveness RPC query exceeded the Light Client data deadline"
                    .to_string(),
            );
        }
        CkbRpcClient::new_with_timeout(&self.url, timeout)
            .map_err(|_| "failed to initialize peer funding liveness RPC".to_string())
    }
}

pub(super) fn sanitize_endpoint(url: &str) -> String {
    let trimmed = url.trim();
    let without_fragment = trimmed.split('#').next().unwrap_or(trimmed);
    let without_query = without_fragment
        .split('?')
        .next()
        .unwrap_or(without_fragment);
    let Some((scheme, rest)) = without_query.split_once("://") else {
        return "(invalid-url)".to_string();
    };
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    let host_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    format!("{scheme}://{host_port}{path}")
}

pub(super) fn interpret_external_liveness_status(
    status: &str,
) -> std::result::Result<bool, String> {
    match status {
        "live" => Ok(true),
        // Modern CKB nodes may report a spent cell as unknown instead of dead.
        // The producing transaction was already verified locally, so neither
        // response is sufficient to let the funding transaction proceed.
        "dead" | "unknown" => Ok(false),
        other => Err(format!(
            "peer funding liveness RPC returned unsupported cell status {other:?}"
        )),
    }
}

#[derive(Clone, Copy)]
pub(super) enum LivenessPolicy {
    LightClientOnly,
    AllowPeerFundingRpc,
}

impl RpcRouter {
    pub(super) fn ensure_out_points_liveness_coverage(
        &self,
        out_points: impl IntoIterator<Item = packed::OutPoint>,
        deadline: Instant,
    ) -> Result<()> {
        let mut registered = self
            .chain_service
            .get_scripts()
            .into_iter()
            .map(|status| {
                let script_type = match status.script_type {
                    ScriptType::Lock => IndexedScriptType::Lock,
                    ScriptType::Type => IndexedScriptType::Type,
                };
                (packed::Script::from(status.script), script_type)
            })
            .collect::<HashSet<_>>();
        let mut additions = Vec::new();

        for out_point in out_points {
            let tx_hash: H256 = out_point.tx_hash().unpack();
            let fetched = self.fetch_transaction_until(&tx_hash, deadline)?;
            if !matches!(fetched.tx_status.status, Status::Committed) {
                continue;
            }
            let Some((block_number, _, transaction)) =
                self.storage.get_transaction(&out_point.tx_hash())
            else {
                continue;
            };
            let output_index: u32 = out_point.index().unpack();
            let Some(output) = transaction.raw().outputs().get(output_index as usize) else {
                continue;
            };

            if output_matches_registered_scripts(&output, &registered) {
                continue;
            }
            let lock = output.lock();
            if registered.insert((lock.clone(), IndexedScriptType::Lock)) {
                additions.push((lock.into(), IndexedScriptType::Lock, block_number));
            }
        }

        if !additions.is_empty() {
            debug!(
                script_count = additions.len(),
                "batched Light Client subscriptions needed for transaction liveness proofs"
            );
            self.ensure_script_coverage(additions)
                .map_err(internal_error)?;
        }
        Ok(())
    }

    pub(super) fn prepare_out_point(
        &self,
        out_point: &packed::OutPoint,
        prepared: &mut HashMap<packed::OutPoint, Bytes>,
        validation_tip: u64,
        deadline: Instant,
        verify_liveness: bool,
        liveness_policy: LivenessPolicy,
    ) -> Result<Bytes> {
        if let Some(data) = prepared.get(out_point) {
            return Ok(data.clone());
        }

        let tx_hash: H256 = out_point.tx_hash().unpack();
        let transaction = self.fetch_transaction_until(&tx_hash, deadline)?;
        let status = transaction.tx_status.status;
        let transaction = transaction.transaction.ok_or_else(|| {
            transaction_failed_to_resolve(format!(
                "Resolve failed Unknown({out_point:?}): producing transaction is not committed or locally pending"
            ))
        })?;
        let transaction: packed::Transaction = transaction.inner.into();
        let output_index: u32 = out_point.index().unpack();
        let output = transaction
            .raw()
            .outputs()
            .get(output_index as usize)
            .ok_or_else(|| {
                transaction_failed_to_resolve(format!(
                    "Resolve failed Unknown({out_point:?}): output index is out of bounds"
                ))
            })?;
        let data = transaction
            .raw()
            .outputs_data()
            .get(output_index as usize)
            .ok_or_else(|| {
                transaction_failed_to_resolve(format!(
                    "Resolve failed Unknown({out_point:?}): output data is missing"
                ))
            })?
            .raw_data();

        match status {
            Status::Pending => {}
            Status::Committed if verify_liveness => self.ensure_committed_cell_live(
                out_point,
                &output,
                validation_tip,
                deadline,
                liveness_policy,
            )?,
            Status::Committed => {
                debug!(?out_point, "using pinned CellDep liveness assertion");
            }
            Status::Unknown => {
                return Err(transaction_failed_to_resolve(format!(
                    "Resolve failed Unknown({out_point:?})"
                )));
            }
        }
        prepared.insert(out_point.clone(), data.clone());
        Ok(data)
    }

    fn ensure_committed_cell_live(
        &self,
        out_point: &packed::OutPoint,
        output: &packed::CellOutput,
        validation_tip: u64,
        deadline: Instant,
        liveness_policy: LivenessPolicy,
    ) -> Result<()> {
        if self.committed_cell_is_live(
            out_point,
            output,
            validation_tip,
            deadline,
            liveness_policy,
        )? {
            Ok(())
        } else {
            Err(transaction_failed_to_resolve(format!(
                "Resolve failed Dead({out_point:?})"
            )))
        }
    }

    pub(super) fn committed_cell_is_live(
        &self,
        out_point: &packed::OutPoint,
        output: &packed::CellOutput,
        validation_tip: u64,
        deadline: Instant,
        liveness_policy: LivenessPolicy,
    ) -> Result<bool> {
        let Some((block_number, _, _)) = self.storage.get_transaction(&out_point.tx_hash()) else {
            return Err(not_ready(format!(
                "producing transaction for {out_point:?} is not stored yet"
            )));
        };
        let output_index: u32 = out_point.index().unpack();
        let lock_script = output.lock();
        let type_script = output.type_().to_opt();
        let statuses = self.chain_service.get_scripts();
        let lock_script_json: Script = lock_script.clone().into();
        let lock_registered = statuses.iter().any(|status| {
            status.script == lock_script_json && matches!(status.script_type, ScriptType::Lock)
        });
        let type_registered = type_script.as_ref().is_some_and(|type_script| {
            let type_script: Script = type_script.clone().into();
            statuses.iter().any(|status| {
                status.script == type_script && matches!(status.script_type, ScriptType::Type)
            })
        });
        let (indexed_script, indexed_script_type) = if !lock_registered && type_registered {
            (
                type_script.expect("registered type script should exist"),
                IndexedScriptType::Type,
            )
        } else if lock_registered {
            (lock_script, IndexedScriptType::Lock)
        } else {
            if matches!(liveness_policy, LivenessPolicy::AllowPeerFundingRpc) {
                if let Some(rpc) = &self.peer_funding_liveness_rpc {
                    // Only the boolean result crosses this boundary. `output`
                    // was extracted above from the Light Client-verified
                    // producing transaction and is never replaced by RPC data.
                    return rpc.cell_is_live(out_point, deadline).map_err(not_ready);
                }
            }
            return Err(not_ready(format!(
                "cannot prove liveness for {out_point:?}: neither output script is in the configured or tracked Light Client subscription set"
            )));
        };
        let script: Script = indexed_script.clone().into();
        let service_script_type = indexed_script_type.service_type();
        let index_covers_creation =
            self.script_index_covers_creation(&indexed_script, indexed_script_type, block_number)?;
        if !index_covers_creation {
            return Err(not_ready(format!(
                "cannot prove liveness for {out_point:?}: its creation at block {block_number} predates the tracked script coverage; lower ckb_light_client.history_start_block and resynchronize"
            )));
        }

        self.wait_script_ready_until(&script, &service_script_type, validation_tip, deadline)?;
        self.cell_index_contains_out_point(
            &indexed_script,
            indexed_script_type,
            block_number,
            output_index,
            out_point,
        )
    }

    fn script_index_covers_creation(
        &self,
        script: &packed::Script,
        script_type: IndexedScriptType,
        block_number: u64,
    ) -> Result<bool> {
        let key = (script.clone(), script_type);
        let mut starts = self
            .indexed_script_starts
            .lock()
            .map_err(|_| internal_error("indexed script coverage lock is poisoned"))?;
        if starts
            .get(&key)
            .is_some_and(|first_indexed_block| *first_indexed_block <= block_number)
        {
            return Ok(true);
        }

        let script_json: Script = script.clone().into();
        let status = self.chain_service.get_scripts().into_iter().find(|status| {
            status.script == script_json
                && same_script_type(&status.script_type, &script_type.service_type())
        });
        let Some(status) = status else {
            return Ok(false);
        };
        let status_block = status.block_number.value();
        if status_block >= block_number {
            return Ok(false);
        }

        // Seeing an in-progress script below the producing block proves that its
        // contiguous scan starts no later than the next block. Record that
        // conservative boundary while script updates are excluded by the lock.
        let first_indexed_block = if status_block == 0 {
            0
        } else {
            status_block.saturating_add(1)
        };
        starts.insert(key, first_indexed_block);
        Ok(true)
    }

    /// Register scripts while holding the coverage lock across `set_scripts`.
    ///
    /// `SetScriptsCommand::Partial` overwrites a script's stored progress. Keeping
    /// the comparison, write, and in-memory update in one critical section makes
    /// the earliest requested start authoritative even when requests race.
    pub(super) fn ensure_script_coverage(
        &self,
        scripts: impl IntoIterator<Item = (Script, IndexedScriptType, u64)>,
    ) -> std::result::Result<(), String> {
        let mut requested = HashMap::<(packed::Script, IndexedScriptType), (Script, u64)>::new();
        for (script, script_type, first_indexed_block) in scripts {
            let key = (script.clone().into(), script_type);
            requested
                .entry(key)
                .and_modify(|(_, start)| *start = (*start).min(first_indexed_block))
                .or_insert((script, first_indexed_block));
        }

        let mut starts = self
            .indexed_script_starts
            .lock()
            .map_err(|_| "indexed script coverage lock is poisoned".to_string())?;
        let updates = requested
            .into_iter()
            .filter_map(|(key, (script, requested_start))| {
                let needs_update = starts
                    .get(&key)
                    .is_none_or(|known_start| requested_start < *known_start);
                needs_update.then_some((key, script, requested_start))
            })
            .collect::<Vec<_>>();
        if updates.is_empty() {
            return Ok(());
        }

        self.chain_service.set_scripts(
            updates
                .iter()
                .map(|(key, script, first_indexed_block)| ScriptStatus {
                    script: script.clone(),
                    script_type: match key.1 {
                        IndexedScriptType::Lock => ScriptType::Lock,
                        IndexedScriptType::Type => ScriptType::Type,
                    },
                    block_number: BlockNumber::from(first_indexed_block.saturating_sub(1)),
                })
                .collect(),
            Some(SetScriptsCommand::Partial),
        );
        for (key, script, requested_start) in updates {
            self.write_script_coverage(&script, key.1, requested_start)?;
            starts.insert(key, requested_start);
        }
        Ok(())
    }

    pub(super) fn read_script_coverage(
        &self,
        script: &Script,
        script_type: IndexedScriptType,
    ) -> std::result::Result<Option<u64>, String> {
        let Some(value) = self
            .storage
            .get(script_coverage_key(script, script_type))
            .map_err(|err| format!("failed to read script coverage: {err}"))?
        else {
            return Ok(None);
        };
        let bytes: [u8; 8] = value
            .as_slice()
            .try_into()
            .map_err(|_| "stored script coverage has an invalid length".to_string())?;
        Ok(Some(u64::from_be_bytes(bytes)))
    }

    pub(super) fn write_script_coverage(
        &self,
        script: &Script,
        script_type: IndexedScriptType,
        first_indexed_block: u64,
    ) -> std::result::Result<(), String> {
        self.storage
            .put(
                script_coverage_key(script, script_type),
                first_indexed_block.to_be_bytes().to_vec(),
            )
            .map_err(|err| format!("failed to persist script coverage: {err}"))
    }

    fn cell_index_contains(
        &self,
        script: &packed::Script,
        script_type: IndexedScriptType,
        block_number: u64,
        tx_index: u32,
        output_index: u32,
        expected_tx_hash: &packed::Byte32,
    ) -> Result<bool> {
        let key = match script_type {
            IndexedScriptType::Lock => {
                Key::CellLockScript(script, block_number, tx_index, output_index)
            }
            IndexedScriptType::Type => {
                Key::CellTypeScript(script, block_number, tx_index, output_index)
            }
        }
        .into_vec();
        let value = self.storage.get(key).map_err(|err| {
            internal_error(format!("failed to read Light Client UTXO index: {err}"))
        })?;
        Ok(value.as_deref() == Some(expected_tx_hash.as_slice()))
    }

    fn cell_index_contains_out_point(
        &self,
        script: &packed::Script,
        script_type: IndexedScriptType,
        block_number: u64,
        output_index: u32,
        out_point: &packed::OutPoint,
    ) -> Result<bool> {
        // A transaction fetched through a transaction proof is initially stored
        // with an unknown tx index. Filtering its complete block replaces that
        // placeholder with the canonical index, so reload it after the script
        // scan rather than retaining the pre-scan value.
        let Some((stored_block_number, tx_index, _)) =
            self.storage.get_transaction(&out_point.tx_hash())
        else {
            return Err(not_ready(format!(
                "producing transaction for {out_point:?} disappeared during script scan"
            )));
        };
        if stored_block_number != block_number {
            return Err(internal_error(format!(
                "producing transaction for {out_point:?} moved from block {block_number} to {stored_block_number}"
            )));
        }
        self.cell_index_contains(
            script,
            script_type,
            block_number,
            tx_index,
            output_index,
            &out_point.tx_hash(),
        )
    }
}

fn script_coverage_key(script: &Script, script_type: IndexedScriptType) -> Vec<u8> {
    let packed: packed::Script = script.clone().into();
    let mut key = Vec::with_capacity(SCRIPT_COVERAGE_KEY_PREFIX.len() + 33);
    key.extend_from_slice(SCRIPT_COVERAGE_KEY_PREFIX);
    key.push(match script_type {
        IndexedScriptType::Lock => 0,
        IndexedScriptType::Type => 1,
    });
    key.extend_from_slice(packed.calc_script_hash().as_slice());
    key
}

pub(super) fn resolved_script_coverage(
    existing_coverage: Option<u64>,
    requested_start: u64,
    preserve_progress: bool,
) -> u64 {
    if preserve_progress {
        existing_coverage
            .map(|known| known.min(requested_start))
            .unwrap_or(requested_start)
    } else {
        requested_start
    }
}
