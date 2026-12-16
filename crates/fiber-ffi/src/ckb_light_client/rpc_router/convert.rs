//! Parameter parsing, pagination, CKB RPC conversion, and JSON-RPC error helpers.

use ckb_jsonrpc_types::{
    BlockNumber, CellInfo, CellWithStatus, EpochNumber, EpochView, HeaderView, JsonBytes, Script,
    Transaction, TransactionView, Uint32,
};
use ckb_light_client_lib::{
    service::{
        CellType, LightClientChainService, Pagination, ScriptStatus, ScriptType, Status,
        TransactionWithStatus, Tx,
    },
    storage::{LightClientStorage, Storage},
};
use ckb_types::{core::EpochNumberWithFraction, packed, prelude::Entity, H256};
use jsonrpc_core::{Error, ErrorCode, Params, Result};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use tracing::warn;

use super::{
    MAX_QUERY_LIMIT, NOT_READY_ERROR, POOL_REJECTED_TRANSACTION_BY_MIN_FEE_RATE,
    TRANSACTION_FAILED_TO_RESOLVE, TRANSACTION_FAILED_TO_VERIFY, UNKNOWN_TX_INDEX,
    UNSUPPORTED_ERROR,
};

/// Resolve the epoch query used by ckb-sdk's `DefaultCellCollector`.
///
/// If any proved local header belongs to the requested epoch, it contains the
/// exact epoch start and length. Otherwise, the only supported historical
/// query is the maturity target derived from the current tip. For that query a
/// one-block synthetic epoch makes ckb-sdk calculate the greatest block number
/// of a locally indexed mature header. This is selection-equivalent for Fiber:
/// every candidate returned by the Light Client index has its creating block
/// header stored, while an as-yet unindexed candidate is conservatively skipped
/// until the next collection attempt.
pub(super) fn resolve_epoch_view_for_fiber(
    requested: u64,
    tip: &HeaderView,
    cellbase_maturity: EpochNumberWithFraction,
    stored_headers: &[HeaderView],
) -> std::result::Result<Option<EpochView>, String> {
    let tip_epoch = EpochNumberWithFraction::from_full_value(tip.inner.epoch.value());
    if requested > tip_epoch.number() {
        return Ok(None);
    }

    if let Some(header) = stored_headers.iter().find(|header| {
        EpochNumberWithFraction::from_full_value(header.inner.epoch.value()).number() == requested
    }) {
        return Ok(Some(epoch_view_from_header(header)));
    }

    let tip_epoch_rational = tip_epoch.to_rational();
    let maturity_rational = cellbase_maturity.to_rational();
    if tip_epoch_rational < maturity_rational {
        return Err(format!(
            "epoch {requested} is not represented by a proved local header"
        ));
    }
    let mature_epoch = tip_epoch_rational - maturity_rational;
    let mature_epoch_number = u64::from_le_bytes(
        mature_epoch.clone().into_u256().to_le_bytes()[..8]
            .try_into()
            .expect("epoch number fits into u64"),
    );
    if requested != mature_epoch_number {
        return Err(format!(
            "epoch {requested} is not represented by a proved local header"
        ));
    }

    let mature_header = stored_headers
        .iter()
        .filter(|header| {
            EpochNumberWithFraction::from_full_value(header.inner.epoch.value()).to_rational()
                <= mature_epoch
        })
        .max_by_key(|header| header.inner.number.value())
        .ok_or_else(|| {
            format!("no proved local header can establish maturity for epoch {requested}")
        })?;

    Ok(Some(EpochView {
        number: EpochNumber::from(requested),
        start_number: mature_header.inner.number,
        length: BlockNumber::from(1u64),
        compact_target: mature_header.inner.compact_target,
    }))
}

fn epoch_view_from_header(header: &HeaderView) -> EpochView {
    let epoch = EpochNumberWithFraction::from_full_value(header.inner.epoch.value());
    EpochView {
        number: EpochNumber::from(epoch.number()),
        start_number: BlockNumber::from(header.inner.number.value().saturating_sub(epoch.index())),
        length: BlockNumber::from(epoch.length()),
        compact_target: header.inner.compact_target,
    }
}

pub(super) fn cell_with_status(
    status: &str,
    cell: Option<CellInfo>,
    block_hash: Option<H256>,
) -> CellWithStatus {
    CellWithStatus {
        cell,
        status: status.to_string(),
        block_hash,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SearchMode {
    Prefix,
    Exact,
    Partial,
}

pub(super) fn canonical_tx_index(tx_index: u32) -> Option<Uint32> {
    (tx_index != UNKNOWN_TX_INDEX).then_some(Uint32::from(tx_index))
}

pub(super) fn search_mode(search_key: &Value) -> Result<SearchMode> {
    match search_key.get("script_search_mode") {
        None | Some(Value::Null) => Ok(SearchMode::Prefix),
        Some(Value::String(mode)) => match mode.as_str() {
            "prefix" => Ok(SearchMode::Prefix),
            "exact" => Ok(SearchMode::Exact),
            "partial" => Ok(SearchMode::Partial),
            other => Err(invalid_params(format!(
                "unsupported script_search_mode {other:?}"
            ))),
        },
        Some(_) => Err(invalid_params("script_search_mode must be a string")),
    }
}

#[derive(Debug)]
pub(super) struct PositionalParams(Vec<Value>);

impl PositionalParams {
    pub(super) fn new(params: Params) -> Result<Self> {
        match params {
            Params::Array(values) => Ok(Self(values)),
            Params::None => Ok(Self(Vec::new())),
            Params::Map(_) => Err(invalid_params(
                "only positional CKB RPC parameters are supported",
            )),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn required<T: DeserializeOwned>(&self, index: usize, name: &str) -> Result<T> {
        let value = self
            .0
            .get(index)
            .cloned()
            .ok_or_else(|| invalid_params(format!("missing {name}")))?;
        decode(value, name)
    }

    pub(super) fn optional<T: DeserializeOwned>(&self, index: usize) -> Result<Option<T>> {
        match self.0.get(index) {
            None | Some(Value::Null) => Ok(None),
            Some(value) => serde_json::from_value(value.clone())
                .map(Some)
                .map_err(|err| invalid_params(err.to_string())),
        }
    }
}

pub(super) fn decode<T: DeserializeOwned>(value: Value, name: &str) -> Result<T> {
    serde_json::from_value(value).map_err(|err| invalid_params(format!("invalid {name}: {err}")))
}

pub(super) fn to_value(value: impl serde::Serialize) -> Result<Value> {
    serde_json::to_value(value).map_err(|err| internal_error(err.to_string()))
}

pub(super) fn validate_limit(limit: u32) -> Result<()> {
    if limit == 0 || limit > MAX_QUERY_LIMIT {
        return Err(invalid_params(format!(
            "limit must be between 1 and {MAX_QUERY_LIMIT}"
        )));
    }
    Ok(())
}

/// Fill one exact-match page from a source whose primary-script lookup is only
/// prefix-aware. Each source request is capped at the number of exact results
/// still needed, so the returned cursor never skips an unreturned exact match.
pub(super) fn collect_exact_page<T>(
    limit: u32,
    after: Option<JsonBytes>,
    mut fetch: impl FnMut(Uint32, Option<JsonBytes>) -> Result<Pagination<T>>,
    mut exact_match: impl FnMut(T) -> Option<T>,
) -> Result<Pagination<T>> {
    let mut objects = Vec::with_capacity(limit as usize);
    let mut cursor = after;
    let mut last_cursor = cursor
        .clone()
        .unwrap_or_else(|| JsonBytes::from_vec(Vec::new()));

    while objects.len() < limit as usize {
        let remaining = limit - objects.len() as u32;
        let page = fetch(Uint32::from(remaining), cursor.clone())?;
        let source_is_exhausted = page.objects.is_empty();
        let next_cursor = page.last_cursor;
        let cursor_advanced = cursor.as_ref() != Some(&next_cursor);

        if !source_is_exhausted {
            last_cursor = next_cursor.clone();
        }
        objects.extend(page.objects.into_iter().filter_map(&mut exact_match));

        if source_is_exhausted {
            break;
        }
        if !cursor_advanced {
            return Err(internal_error(
                "Light Client prefix pagination cursor did not advance",
            ));
        }
        cursor = Some(next_cursor);
    }

    Ok(Pagination {
        objects,
        last_cursor,
    })
}

pub(super) fn copy_script_type(script_type: &ScriptType) -> ScriptType {
    match script_type {
        ScriptType::Lock => ScriptType::Lock,
        ScriptType::Type => ScriptType::Type,
    }
}

pub(super) fn same_script_type(left: &ScriptType, right: &ScriptType) -> bool {
    matches!(
        (left, right),
        (ScriptType::Lock, ScriptType::Lock) | (ScriptType::Type, ScriptType::Type)
    )
}

pub(super) fn cell_matches_script(
    output: &ckb_jsonrpc_types::CellOutput,
    script: &Script,
    script_type: &ScriptType,
) -> bool {
    match script_type {
        ScriptType::Lock => output.lock == *script,
        ScriptType::Type => output.type_.as_ref() == Some(script),
    }
}

pub(super) fn filter_exact_transaction(
    transaction: Tx,
    script: &Script,
    script_type: &ScriptType,
    storage: &Storage,
) -> Option<Tx> {
    match transaction {
        Tx::Ungrouped(transaction) => transaction_cell_matches(
            &transaction.transaction,
            &transaction.io_type,
            transaction.io_index.value(),
            script,
            script_type,
            storage,
        )
        .then_some(Tx::Ungrouped(transaction)),
        Tx::Grouped(mut transaction) => {
            transaction.cells.retain(|(io_type, io_index)| {
                transaction_cell_matches(
                    &transaction.transaction,
                    io_type,
                    io_index.value(),
                    script,
                    script_type,
                    storage,
                )
            });
            (!transaction.cells.is_empty()).then_some(Tx::Grouped(transaction))
        }
    }
}

fn transaction_cell_matches(
    transaction: &TransactionView,
    io_type: &CellType,
    io_index: u32,
    script: &Script,
    script_type: &ScriptType,
    storage: &Storage,
) -> bool {
    let output = match io_type {
        CellType::Output => transaction.inner.outputs.get(io_index as usize).cloned(),
        CellType::Input => transaction
            .inner
            .inputs
            .get(io_index as usize)
            .and_then(|input| {
                let previous_output = &input.previous_output;
                packed::Byte32::from_slice(previous_output.tx_hash.as_bytes())
                    .ok()
                    .and_then(|tx_hash| storage.get_transaction(&tx_hash))
                    .and_then(|(_, _, transaction)| {
                        Transaction::from(transaction)
                            .outputs
                            .get(previous_output.index.value() as usize)
                            .cloned()
                    })
            }),
    };
    output
        .as_ref()
        .is_some_and(|output| cell_matches_script(output, script, script_type))
}

pub(super) fn indexer_transactions_to_value(page: Pagination<Tx>) -> Result<Value> {
    let objects = page
        .objects
        .into_iter()
        .map(|transaction| {
            let mut value =
                serde_json::to_value(transaction).map_err(|err| internal_error(err.to_string()))?;
            let object = value
                .as_object_mut()
                .ok_or_else(|| internal_error("invalid Light Client transaction response"))?;
            let transaction = object
                .remove("transaction")
                .ok_or_else(|| internal_error("Light Client transaction has no transaction"))?;
            let tx_hash = transaction
                .get("hash")
                .cloned()
                .ok_or_else(|| internal_error("Light Client transaction has no hash"))?;
            object.insert("tx_hash".to_string(), tx_hash);
            Ok(value)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(json!({
        "objects": objects,
        "last_cursor": page.last_cursor,
    }))
}

pub(super) fn transaction_to_full_node_value(
    transaction: TransactionWithStatus,
    tx_hash: &H256,
    verbosity: u32,
    only_committed: bool,
    storage: &Storage,
    chain_service: &LightClientChainService,
) -> Result<Value> {
    let committed = matches!(transaction.tx_status.status, Status::Committed);
    let transaction_json = if only_committed && !committed {
        None
    } else {
        transaction.transaction
    };
    let block_hash = if only_committed && !committed {
        None
    } else {
        transaction.tx_status.block_hash
    };
    let status = if only_committed && !committed {
        "unknown"
    } else {
        match transaction.tx_status.status {
            Status::Pending => "pending",
            Status::Committed => "committed",
            Status::Unknown => "unknown",
        }
    };

    let (block_number, tx_index) = if committed {
        storage
            .get_transaction(
                &packed::Byte32::from_slice(tx_hash.as_bytes()).map_err(|err| {
                    internal_error(format!("invalid transaction hash from Light Client: {err}"))
                })?,
            )
            .map(|(number, index, _)| (Some(BlockNumber::from(number)), canonical_tx_index(index)))
            .unwrap_or((None, None))
    } else {
        (None, None)
    };

    let transaction_value = match (verbosity, transaction_json) {
        (_, None) | (1, _) => Value::Null,
        (0, Some(transaction)) => {
            let packed: packed::Transaction = transaction.inner.into();
            to_value(JsonBytes::from_bytes(packed.as_bytes()))?
        }
        (2, Some(transaction)) => to_value(transaction)?,
        _ => Value::Null,
    };

    if let (Some(block_hash), None) = (&block_hash, &block_number) {
        warn!(
            tx_hash = format_args!("{tx_hash:#x}"),
            block_hash = format_args!("{block_hash:#x}"),
            "committed Light Client transaction is missing its local block number"
        );
        let _ = chain_service.get_header(block_hash);
    }

    Ok(json!({
        "transaction": transaction_value,
        "cycles": transaction.cycles,
        "time_added_to_pool": null,
        "tx_status": {
            "status": status,
            "block_number": block_number,
            "block_hash": block_hash,
            "tx_index": tx_index,
            "reason": null,
        },
        "fee": null,
        "min_replace_fee": null,
    }))
}

pub(super) fn invalid_params(message: impl Into<String>) -> Error {
    Error::invalid_params(message.into())
}

pub(super) fn find_recent_block_hash(
    block_number: u64,
    headers: impl IntoIterator<Item = (u64, packed::Byte32)>,
) -> Option<packed::Byte32> {
    headers
        .into_iter()
        .find_map(|(number, hash)| (number == block_number).then_some(hash))
}

pub(super) fn not_ready(message: impl Into<String>) -> Error {
    Error {
        code: ErrorCode::ServerError(NOT_READY_ERROR),
        message: message.into(),
        data: None,
    }
}

pub(super) fn unsupported(message: impl Into<String>) -> Error {
    Error {
        code: ErrorCode::ServerError(UNSUPPORTED_ERROR),
        message: message.into(),
        data: None,
    }
}

pub(super) fn transaction_failed_to_resolve(message: impl Into<String>) -> Error {
    transaction_error(
        TRANSACTION_FAILED_TO_RESOLVE,
        "TransactionFailedToResolve",
        message,
    )
}

fn transaction_failed_to_verify(message: impl Into<String>) -> Error {
    transaction_error(
        TRANSACTION_FAILED_TO_VERIFY,
        "TransactionFailedToVerify",
        message,
    )
}

pub(super) fn map_send_transaction_error(err: ckb_light_client_lib::error::Error) -> Error {
    let message = err.to_string();
    if message.contains("OutPoint(") {
        transaction_failed_to_resolve(message)
    } else if message.to_ascii_lowercase().contains("low fee rate") {
        transaction_error(
            POOL_REJECTED_TRANSACTION_BY_MIN_FEE_RATE,
            "PoolRejectedTransactionByMinFeeRate",
            message,
        )
    } else {
        transaction_failed_to_verify(message)
    }
}

pub(super) fn indexed_tip_number(network_tip: u64, scripts: &[ScriptStatus]) -> u64 {
    scripts
        .iter()
        .map(|script| script.block_number.value())
        .min()
        .unwrap_or(network_tip)
        .min(network_tip)
}

pub(super) fn required_script_target_tip(
    network_tip: u64,
    scripts: &[ScriptStatus],
    operational_lag_tolerance: u64,
) -> u64 {
    indexed_tip_number(network_tip, scripts)
        .max(network_tip.saturating_sub(operational_lag_tolerance))
}

fn transaction_error(code: i64, name: &'static str, message: impl Into<String>) -> Error {
    let message = message.into();
    Error {
        code: ErrorCode::ServerError(code),
        message: format!("{name}: {message}"),
        data: Some(Value::String(message)),
    }
}

pub(super) fn internal_error(message: impl Into<String>) -> Error {
    Error {
        code: ErrorCode::InternalError,
        message: message.into(),
        data: None,
    }
}
