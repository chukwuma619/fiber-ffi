//! JSON-RPC method handlers and on-demand Light Client network fetches.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use ckb_jsonrpc_types::{
    BlockNumber, CellData, CellInfo, EpochNumber, HeaderView, JsonBytes, OutPoint as JsonOutPoint,
    Transaction, Uint32, Uint64,
};
use ckb_light_client_lib::{
    service::{FetchStatus, LightClientService, SearchKey, Status, TransactionWithStatus},
    storage::{IteratorDirection, IteratorStart, KeyPrefix, LightClientStorage, StorageBackend},
};
use ckb_types::{
    bytes::Bytes,
    core::{DepType, TransactionView as CoreTransactionView},
    packed,
    prelude::{Entity, IntoTransactionView, Pack, Unpack},
    H256,
};
use jsonrpc_core::{Params, Result};
use serde_json::{json, Value};

use super::super::config::REMOTE_DATA_TIMEOUT;
use super::{
    convert::{
        cell_matches_script, cell_with_status, collect_exact_page, copy_script_type, decode,
        filter_exact_transaction, find_recent_block_hash, indexer_transactions_to_value,
        internal_error, invalid_params, map_send_transaction_error, not_ready,
        resolve_epoch_view_for_fiber, search_mode, to_value, transaction_failed_to_resolve,
        transaction_to_full_node_value, unsupported, validate_limit, PositionalParams, SearchMode,
    },
    liveness::LivenessPolicy,
    RpcRouter,
};

impl RpcRouter {
    pub(super) fn get_cells(&self, params: Params) -> Result<Value> {
        let params = PositionalParams::new(params)?;
        let search_value = params.required::<Value>(0, "search_key")?;
        let order_value = params.required::<Value>(1, "order")?;
        let limit = params.required::<Uint32>(2, "limit")?.value();
        let after = params.optional::<JsonBytes>(3)?;
        validate_limit(limit)?;

        let search_mode = search_mode(&search_value)?;
        let search_key = decode::<SearchKey>(search_value.clone(), "search_key")?;
        match search_mode {
            SearchMode::Exact => {
                self.require_script_registered(&search_key)?;
                self.wait_script_ready(&search_key.script, &search_key.script_type)?;
            }
            SearchMode::Prefix => self.wait_all_scripts_ready()?,
            SearchMode::Partial => {
                return Err(unsupported(
                    "partial indexer search is not supported by the embedded Light Client",
                ));
            }
        }

        let service = LightClientService::new(Arc::clone(&self.storage));
        if search_mode == SearchMode::Exact {
            let script = search_key.script.clone();
            let script_type = copy_script_type(&search_key.script_type);
            let page = collect_exact_page(
                limit,
                after,
                |page_limit, cursor| {
                    service
                        .get_cells(
                            decode(search_value.clone(), "search_key")?,
                            decode(order_value.clone(), "order")?,
                            page_limit,
                            cursor,
                        )
                        .map_err(|err| invalid_params(err.to_string()))
                },
                |cell| cell_matches_script(&cell.output, &script, &script_type).then_some(cell),
            )?;
            return to_value(page);
        }

        let page = service
            .get_cells(
                search_key,
                decode(order_value, "order")?,
                Uint32::from(limit),
                after,
            )
            .map_err(|err| invalid_params(err.to_string()))?;
        to_value(page)
    }

    pub(super) fn get_transactions(&self, params: Params) -> Result<Value> {
        let params = PositionalParams::new(params)?;
        let search_value = params.required::<Value>(0, "search_key")?;
        let order_value = params.required::<Value>(1, "order")?;
        let limit = params.required::<Uint32>(2, "limit")?.value();
        let after = params.optional::<JsonBytes>(3)?;
        validate_limit(limit)?;

        let mode = search_mode(&search_value)?;
        let search_key = decode::<SearchKey>(search_value.clone(), "search_key")?;
        let exact_match = (mode == SearchMode::Exact).then(|| {
            (
                search_key.script.clone(),
                copy_script_type(&search_key.script_type),
            )
        });
        match mode {
            SearchMode::Exact => {
                self.require_script_registered(&search_key)?;
                self.wait_script_ready(&search_key.script, &search_key.script_type)?;
            }
            SearchMode::Prefix => self.wait_all_scripts_ready()?,
            SearchMode::Partial => {
                return Err(unsupported(
                    "partial indexer search is not supported by the embedded Light Client",
                ));
            }
        }

        let service = LightClientService::new(Arc::clone(&self.storage));
        let page = if let Some((script, script_type)) = exact_match {
            collect_exact_page(
                limit,
                after,
                |page_limit, cursor| {
                    service
                        .get_transactions(
                            decode(search_value.clone(), "search_key")?,
                            decode(order_value.clone(), "order")?,
                            page_limit,
                            cursor,
                        )
                        .map_err(|err| invalid_params(err.to_string()))
                },
                |transaction| {
                    filter_exact_transaction(transaction, &script, &script_type, &self.storage)
                },
            )?
        } else {
            service
                .get_transactions(
                    search_key,
                    decode(order_value, "order")?,
                    Uint32::from(limit),
                    after,
                )
                .map_err(|err| invalid_params(err.to_string()))?
        };
        indexer_transactions_to_value(page)
    }

    pub(super) fn get_indexer_tip(&self) -> Result<Value> {
        let block_number = self.indexed_tip_number();
        let block_hash = self.block_hash_by_number(block_number).ok_or_else(|| {
            not_ready(format!("block hash at height {block_number} is not ready"))
        })?;
        to_value(json!({
            "block_hash": H256::from(block_hash),
            "block_number": BlockNumber::from(block_number),
        }))
    }

    /// Resolve both matched-block mappings and the verified rolling header
    /// window maintained by the Light Client protocol. Near the chain tip most
    /// blocks do not match a watched script, so they intentionally have no
    /// `BlockNumber` storage entry even though their hashes are already proved.
    pub(super) fn block_hash_by_number(&self, block_number: u64) -> Option<packed::Byte32> {
        if let Some(hash) = self.storage.get_block_hash(block_number) {
            return Some(hash);
        }

        let tip = self.chain_service.get_tip_header();
        if tip.inner.number.value() == block_number {
            return Some(tip.hash.pack());
        }

        find_recent_block_hash(block_number, self.storage.get_last_n_headers())
    }

    pub(super) fn get_epoch_by_number(&self, params: Params) -> Result<Value> {
        let params = PositionalParams::new(params)?;
        if params.len() != 1 {
            return Err(invalid_params(
                "get_epoch_by_number accepts exactly one epoch number",
            ));
        }
        let requested = params.required::<EpochNumber>(0, "epoch_number")?.value();
        let tip = self.chain_service.get_tip_header();
        let mut headers = self.stored_headers()?;
        headers.push(tip.clone());
        headers.push(self.consensus.genesis_block().header().into());

        let epoch = resolve_epoch_view_for_fiber(
            requested,
            &tip,
            self.consensus.cellbase_maturity(),
            &headers,
        )
        .map_err(not_ready)?;
        to_value(epoch)
    }

    /// Return every proved header addressable by block number in the Light
    /// Client store. A block matching a registered script always has such a
    /// mapping, which is the property the Fiber cell collector needs here.
    fn stored_headers(&self) -> Result<Vec<HeaderView>> {
        let prefix = vec![KeyPrefix::BlockNumber as u8];
        let take_prefix = prefix.clone();
        let entries = self.storage.collect_iterator(
            IteratorStart::From(prefix),
            IteratorDirection::Forward,
            Box::new(move |key| key.starts_with(&take_prefix)),
            Box::new(|_key, value| Some(value.to_vec())),
            usize::MAX,
        );

        entries
            .into_iter()
            .map(|entry| {
                let hash = packed::Byte32::from_slice(&entry.value).map_err(|err| {
                    internal_error(format!(
                        "invalid stored block hash while resolving epoch: {err}"
                    ))
                })?;
                self.storage.get_header(&hash).ok_or_else(|| {
                    internal_error(format!(
                        "stored block number mapping has no header for {hash:?}"
                    ))
                })
            })
            .map(|result| result.map(Into::into))
            .collect()
    }

    pub(super) fn get_block_by_number(&self, params: Params) -> Result<Value> {
        let params = PositionalParams::new(params)?;
        let number = params.required::<BlockNumber>(0, "block_number")?.value();
        let verbosity = params
            .optional::<Uint32>(1)?
            .map(|value| value.value())
            .unwrap_or(2);
        if number != 0 {
            return Err(unsupported(
                "the embedded Light Client only stores the complete genesis block",
            ));
        }

        let block = self.chain_service.get_genesis_block();
        match verbosity {
            0 => {
                let block: ckb_types::core::BlockView = block.into();
                to_value(JsonBytes::from_bytes(block.data().as_bytes()))
            }
            1 | 2 => to_value(block),
            _ => Err(invalid_params("verbosity must be 0, 1, or 2")),
        }
    }

    pub(super) fn get_header(&self, params: Params) -> Result<Value> {
        let params = PositionalParams::new(params)?;
        let hash = params.required::<H256>(0, "block_hash")?;
        let verbosity = params
            .optional::<Uint32>(1)?
            .map(|value| value.value())
            .unwrap_or(1);
        let header = self.fetch_header(&hash)?;
        match (header, verbosity) {
            (None, _) => Ok(Value::Null),
            (Some(header), 0) => {
                let header: ckb_types::core::HeaderView = header.into();
                to_value(JsonBytes::from_bytes(header.data().as_bytes()))
            }
            (Some(header), 1 | 2) => to_value(header),
            (_, _) => Err(invalid_params("verbosity must be 0, 1, or 2")),
        }
    }

    pub(super) fn get_header_by_number(&self, params: Params) -> Result<Value> {
        let params = PositionalParams::new(params)?;
        let number = params.required::<BlockNumber>(0, "block_number")?.value();
        let verbosity = params
            .optional::<Uint32>(1)?
            .map(|value| value.value())
            .unwrap_or(1);
        let Some(hash) = self.block_hash_by_number(number) else {
            return Err(not_ready(format!(
                "header at block number {number} is not available locally"
            )));
        };
        let Some(header) = self.chain_service.get_header(&hash.unpack()) else {
            return Err(not_ready(format!(
                "header at block number {number} is not ready"
            )));
        };

        match verbosity {
            0 => {
                let header: ckb_types::core::HeaderView = header.into();
                to_value(JsonBytes::from_bytes(header.data().as_bytes()))
            }
            1 | 2 => to_value(header),
            _ => Err(invalid_params("verbosity must be 0, 1, or 2")),
        }
    }

    pub(super) fn get_block_median_time(&self, params: Params) -> Result<Value> {
        let params = PositionalParams::new(params)?;
        let mut hash = params.required::<H256>(0, "block_hash")?;
        let mut timestamps = Vec::with_capacity(self.consensus.median_time_block_count());

        for _ in 0..self.consensus.median_time_block_count() {
            let header = self
                .chain_service
                .get_header(&hash)
                .ok_or_else(|| not_ready(format!("header {hash:#x} is not ready")))?;
            timestamps.push(header.inner.timestamp.value());
            if header.inner.number.value() == 0 {
                break;
            }
            hash = header.inner.parent_hash;
        }
        timestamps.sort_unstable();
        to_value(Uint64::from(timestamps[timestamps.len() >> 1]))
    }

    pub(super) fn get_transaction(&self, params: Params) -> Result<Value> {
        let params = PositionalParams::new(params)?;
        let hash = params.required::<H256>(0, "tx_hash")?;
        let verbosity = params
            .optional::<Uint32>(1)?
            .map(|value| value.value())
            .unwrap_or(2);
        let only_committed = params.optional::<bool>(2)?.unwrap_or(false);
        if verbosity > 2 {
            return Err(invalid_params("verbosity must be 0, 1, or 2"));
        }

        let transaction = self.fetch_transaction(&hash)?;
        if matches!(transaction.tx_status.status, Status::Committed) {
            if let Some(transaction_view) = transaction.transaction.as_ref() {
                // Follow only descendants of scripts we already track. The old
                // behavior subscribed to every output of every transaction read
                // through this RPC (including ancient CellDeps), repeatedly
                // rewinding the one global block-filter cursor.
                if self.transaction_extends_tracked_chain(&transaction_view.inner) {
                    let packed_hash =
                        packed::Byte32::from_slice(hash.as_bytes()).map_err(|err| {
                            internal_error(format!(
                                "invalid transaction hash from Light Client: {err}"
                            ))
                        })?;
                    if let Some((block_number, _, _)) = self.storage.get_transaction(&packed_hash) {
                        self.register_transaction_output_scripts(
                            &transaction_view.inner,
                            block_number,
                        )?;
                    }
                }
            }
        }
        transaction_to_full_node_value(
            transaction,
            &hash,
            verbosity,
            only_committed,
            &self.storage,
            &self.chain_service,
        )
    }

    pub(super) fn get_live_cell(&self, params: Params) -> Result<Value> {
        let params = PositionalParams::new(params)?;
        if !(2..=3).contains(&params.len()) {
            return Err(invalid_params(
                "get_live_cell accepts out_point, with_data, and optional include_tx_pool",
            ));
        }
        let out_point = params.required::<JsonOutPoint>(0, "out_point")?;
        let with_data = params.required::<bool>(1, "with_data")?;
        let include_tx_pool = params.optional::<bool>(2)?.unwrap_or(false);
        if include_tx_pool {
            return Err(unsupported(
                "get_live_cell include_tx_pool=true is not supported by the embedded Light Client",
            ));
        }

        let validation_tip = self.required_script_target_tip();
        let out_point: packed::OutPoint = out_point.into();
        let tx_hash: H256 = out_point.tx_hash().unpack();
        let deadline = Instant::now() + REMOTE_DATA_TIMEOUT;
        let transaction = self.fetch_transaction_until(&tx_hash, deadline)?;
        if !matches!(transaction.tx_status.status, Status::Committed) {
            return to_value(cell_with_status("unknown", None, None));
        }
        let block_hash = transaction.tx_status.block_hash.clone();
        let transaction = transaction.transaction.ok_or_else(|| {
            not_ready(format!(
                "committed producing transaction for {out_point:?} is not ready"
            ))
        })?;
        let transaction: packed::Transaction = transaction.inner.into();
        let output_index: u32 = out_point.index().unpack();
        let Some(output) = transaction.raw().outputs().get(output_index as usize) else {
            return to_value(cell_with_status("unknown", None, None));
        };
        let Some(data) = transaction
            .raw()
            .outputs_data()
            .get(output_index as usize)
            .map(|data| data.raw_data())
        else {
            return Err(internal_error(format!(
                "producing transaction for {out_point:?} has no matching output data"
            )));
        };

        if !self.pinned_cell_deps.contains(&out_point)
            && !self.committed_cell_is_live(
                &out_point,
                &output,
                validation_tip,
                deadline,
                LivenessPolicy::AllowPeerFundingRpc,
            )?
        {
            return to_value(cell_with_status("dead", None, None));
        }

        let data = with_data.then(|| CellData {
            content: JsonBytes::from_bytes(data.clone()),
            hash: packed::CellOutput::calc_data_hash(&data).into(),
        });
        to_value(cell_with_status(
            "live",
            Some(CellInfo {
                output: output.into(),
                data,
            }),
            block_hash,
        ))
    }

    pub(super) fn send_transaction(&self, params: Params) -> Result<Value> {
        let params = PositionalParams::new(params)?;
        if params.len() > 2 {
            return Err(invalid_params(
                "send_transaction accepts transaction and optional outputs_validator",
            ));
        }
        let transaction = params.required::<Transaction>(0, "transaction")?;
        if let Some(outputs_validator) = params.optional::<String>(1)? {
            if outputs_validator != "passthrough" {
                return Err(unsupported(format!(
                    "outputs_validator {outputs_validator:?} is not supported by the embedded Light Client"
                )));
            }
        }

        let packed_transaction: packed::Transaction = transaction.clone().into();
        let transaction_view = packed_transaction.into_view();
        let tx_hash = transaction_view.hash();
        let inputs = transaction_view.input_pts_iter().collect::<Vec<_>>();
        let mut unique_inputs = HashSet::with_capacity(inputs.len());
        if let Some(duplicated) = inputs
            .iter()
            .find(|input| !unique_inputs.insert((*input).clone()))
        {
            return Err(transaction_failed_to_resolve(format!(
                "Resolve failed Dead({duplicated:?}): the transaction contains a duplicated input"
            )));
        }

        // Fetch and prove all referenced chain data before running the Light Client's
        // contextual verifier. In particular, this compensates for its storage
        // CellProvider treating every stored historical output as live.
        self.prepare_transaction(&transaction_view, Instant::now() + REMOTE_DATA_TIMEOUT)?;

        // Keep conflict detection and insertion into PendingTxs in one critical
        // section. This makes concurrent RPC submissions atomic from the local
        // gateway's point of view.
        let mut pending_inputs = self
            .pending_inputs
            .lock()
            .map_err(|_| internal_error("pending input reservation lock is poisoned"))?;
        pending_inputs.retain(|owner| {
            let owner: H256 = owner.unpack();
            matches!(
                self.chain_service.get_transaction(&owner).tx_status.status,
                Status::Pending
            )
        });
        if let Some((input, owner)) = pending_inputs.conflicting_owner(&inputs, &tx_hash) {
            return Err(transaction_failed_to_resolve(format!(
                "Resolve failed Dead({input:?}): input is reserved by pending transaction {owner:?}"
            )));
        }

        let returned_hash = self
            .chain_service
            .send_transaction(transaction.clone())
            .map_err(map_send_transaction_error)?;
        let returned_hash: packed::Byte32 = returned_hash.pack();
        if returned_hash != tx_hash {
            return Err(internal_error(format!(
                "Light Client returned transaction hash {returned_hash:?}, expected {tx_hash:?}"
            )));
        }
        pending_inputs.reserve(&inputs, &tx_hash);
        drop(pending_inputs);

        let first_required_block = self
            .chain_service
            .get_tip_header()
            .inner
            .number
            .value()
            .saturating_add(1);
        self.register_transaction_output_scripts(&transaction, first_required_block)?;

        to_value(H256::from(tx_hash))
    }

    fn prepare_transaction(
        &self,
        transaction: &CoreTransactionView,
        deadline: Instant,
    ) -> Result<()> {
        // Freeze one already indexed and verified height for the whole
        // validation. Newly verified headers must not keep moving the finish
        // line while transaction scripts are being prepared.
        let validation_tip = self.required_script_target_tip();
        for header_hash in transaction.header_deps().into_iter() {
            let header_hash: H256 = header_hash.unpack();
            if self.fetch_header_until(&header_hash, deadline)?.is_none() {
                return Err(transaction_failed_to_resolve(format!(
                    "Resolve failed InvalidHeader({header_hash:#x})"
                )));
            }
        }

        // Without an external liveness reference, inputs and unpinned deps need
        // complete Light Client script coverage from their creation blocks. If
        // the explicit peer-funding RPC is configured, only unknown transaction
        // inputs may use it; CellDeps always retain Light Client-only coverage.
        let unpinned_deps = || {
            transaction
                .cell_deps()
                .into_iter()
                .map(|cell_dep| cell_dep.out_point())
                .filter(|out_point| !self.pinned_cell_deps.contains(out_point))
        };
        if self.peer_funding_liveness_rpc.is_some() {
            self.ensure_out_points_liveness_coverage(unpinned_deps(), deadline)?;
        } else {
            self.ensure_out_points_liveness_coverage(
                transaction.input_pts_iter().chain(unpinned_deps()),
                deadline,
            )?;
        }

        let mut prepared = HashMap::<packed::OutPoint, Bytes>::new();
        for input in transaction.input_pts_iter() {
            self.prepare_out_point(
                &input,
                &mut prepared,
                validation_tip,
                deadline,
                true,
                LivenessPolicy::AllowPeerFundingRpc,
            )?;
        }
        for cell_dep in transaction.cell_deps().into_iter() {
            let out_point = cell_dep.out_point();
            let verify_liveness = !self.pinned_cell_deps.contains(&out_point);
            let data = self.prepare_out_point(
                &out_point,
                &mut prepared,
                validation_tip,
                deadline,
                verify_liveness,
                LivenessPolicy::LightClientOnly,
            )?;
            if cell_dep.dep_type() == DepType::DepGroup.into() {
                let dep_group = packed::OutPointVec::from_slice(data.as_ref()).map_err(|err| {
                    transaction_failed_to_resolve(format!(
                        "Resolve failed InvalidDepGroup({out_point:?}): {err}"
                    ))
                })?;
                if dep_group.is_empty() {
                    return Err(transaction_failed_to_resolve(format!(
                        "Resolve failed InvalidDepGroup({out_point:?}): dep group is empty"
                    )));
                }
                if verify_liveness {
                    self.ensure_out_points_liveness_coverage(dep_group.clone(), deadline)?;
                }
                for dep_out_point in dep_group.into_iter() {
                    // A trusted pinned dep-group commits to its member list, so
                    // the same explicit trust decision applies transitively.
                    self.prepare_out_point(
                        &dep_out_point,
                        &mut prepared,
                        validation_tip,
                        deadline,
                        verify_liveness,
                        LivenessPolicy::LightClientOnly,
                    )?;
                }
            }
        }
        Ok(())
    }

    fn fetch_header(&self, hash: &H256) -> Result<Option<HeaderView>> {
        self.fetch_header_until(hash, Instant::now() + REMOTE_DATA_TIMEOUT)
    }

    fn fetch_header_until(&self, hash: &H256, deadline: Instant) -> Result<Option<HeaderView>> {
        if let Some(header) = self.chain_service.get_header(hash) {
            return Ok(Some(header));
        }
        loop {
            match self.chain_service.fetch_header(hash) {
                FetchStatus::Fetched { data } => return Ok(Some(data)),
                FetchStatus::NotFound => return Ok(None),
                FetchStatus::Added { .. } | FetchStatus::Fetching { .. } => {}
            }
            if Instant::now() >= deadline {
                return Err(not_ready(format!("header {hash:#x} is not ready")));
            }
            thread::sleep(Duration::from_millis(100));
        }
    }

    fn fetch_transaction(&self, hash: &H256) -> Result<TransactionWithStatus> {
        self.fetch_transaction_until(hash, Instant::now() + REMOTE_DATA_TIMEOUT)
    }

    pub(super) fn fetch_transaction_until(
        &self,
        hash: &H256,
        deadline: Instant,
    ) -> Result<TransactionWithStatus> {
        let transaction = self.chain_service.get_transaction(hash);
        if transaction.transaction.is_some() {
            return Ok(transaction);
        }
        loop {
            match self.chain_service.fetch_transaction(hash) {
                FetchStatus::Fetched { data } => return Ok(data),
                FetchStatus::NotFound => return Ok(self.chain_service.get_transaction(hash)),
                FetchStatus::Added { .. } | FetchStatus::Fetching { .. } => {}
            }
            if Instant::now() >= deadline {
                return Err(not_ready(format!("transaction {hash:#x} is not ready")));
            }
            thread::sleep(Duration::from_millis(100));
        }
    }
}
