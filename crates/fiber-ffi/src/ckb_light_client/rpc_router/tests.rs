use std::{collections::HashSet, net::SocketAddr, time::Duration};

use ckb_jsonrpc_types::{BlockNumber, JsonBytes, Script};
use ckb_light_client_lib::service::{Pagination, ScriptStatus, ScriptType};
use ckb_types::{
    core::{EpochNumberWithFraction, HeaderBuilder},
    packed,
    prelude::{Builder, Entity, Pack},
};
use jsonrpc_core::{ErrorCode, IoHandler, Params};
use jsonrpc_http_server::ServerBuilder;

use super::{
    convert::{
        canonical_tx_index, collect_exact_page, find_recent_block_hash, indexed_tip_number,
        map_send_transaction_error, required_script_target_tip, resolve_epoch_view_for_fiber,
        search_mode, PositionalParams, SearchMode,
    },
    liveness::{
        interpret_external_liveness_status, resolved_script_coverage, PeerFundingLivenessRpc,
    },
    route_method,
    scripts::{output_matches_registered_scripts, reconcile_required_scripts},
    IndexedScriptType, PendingInputReservations, Route, POOL_REJECTED_TRANSACTION_BY_MIN_FEE_RATE,
    REQUIRED_SCRIPTS_MARKER_KEY, SCRIPT_COVERAGE_KEY_PREFIX, TRANSACTION_FAILED_TO_RESOLVE,
    TRANSACTION_FAILED_TO_VERIFY, UNKNOWN_TX_INDEX,
};

fn script(tag: u8) -> Script {
    packed::Script::new_builder()
        .code_hash(packed::Byte32::new([tag; 32]))
        .build()
        .into()
}

fn status(script: Script, block_number: u64) -> ScriptStatus {
    ScriptStatus {
        script,
        script_type: ScriptType::Lock,
        block_number: BlockNumber::from(block_number),
    }
}

fn header(
    number: u64,
    epoch_number: u64,
    epoch_index: u64,
    epoch_length: u64,
) -> ckb_jsonrpc_types::HeaderView {
    HeaderBuilder::default()
        .number(number)
        .epoch(EpochNumberWithFraction::new(epoch_number, epoch_index, epoch_length).full_value())
        .compact_target(0x1e08_3126u32)
        .build()
        .into()
}

#[test]
fn routing_is_fixed_before_execution() {
    assert_eq!(route_method("get_cells"), Route::Local);
    assert_eq!(route_method("get_epoch_by_number"), Route::Local);
    assert_eq!(route_method("get_live_cell"), Route::Local);
    assert_eq!(route_method("send_transaction"), Route::Local);
    assert_eq!(route_method("set_scripts"), Route::Unsupported);
}

#[test]
fn positional_parameters_centralize_required_and_optional_decoding() {
    let params = PositionalParams::new(Params::Array(vec![
        serde_json::json!(42),
        serde_json::Value::Null,
    ]))
    .unwrap();

    assert_eq!(params.required::<u64>(0, "height").unwrap(), 42);
    assert_eq!(params.optional::<u64>(1).unwrap(), None);
    assert_eq!(params.optional::<u64>(2).unwrap(), None);
    assert_eq!(
        params.required::<u64>(2, "missing").unwrap_err().code,
        ErrorCode::InvalidParams
    );

    let named = PositionalParams::new(Params::Map(Default::default())).unwrap_err();
    assert_eq!(named.code, ErrorCode::InvalidParams);
}

#[test]
fn external_liveness_reference_only_accepts_live() {
    assert_eq!(interpret_external_liveness_status("live"), Ok(true));
    assert_eq!(interpret_external_liveness_status("dead"), Ok(false));
    assert_eq!(interpret_external_liveness_status("unknown"), Ok(false));
    assert!(interpret_external_liveness_status("pending").is_err());
}

#[test]
fn peer_funding_liveness_rpc_checks_chain_and_only_uses_status() {
    let genesis_hash = ckb_types::H256::from([7u8; 32]);
    let mut handler = IoHandler::new();
    let returned_genesis_hash = genesis_hash.clone();
    handler.add_sync_method("get_block_hash", move |_| {
        Ok(serde_json::json!(returned_genesis_hash))
    });
    handler.add_sync_method("get_live_cell", |_| {
        // A live status without Cell contents is deliberately enough: the
        // production path obtains those contents from the Light Client.
        Ok(serde_json::json!({
            "cell": null,
            "status": "live",
            "block_hash": null
        }))
    });
    let server = ServerBuilder::new(handler)
        .threads(1)
        .start_http(&"127.0.0.1:0".parse::<SocketAddr>().unwrap())
        .unwrap();
    let rpc =
        PeerFundingLivenessRpc::new(format!("http://{}", server.address()), genesis_hash).unwrap();
    let out_point = packed::OutPoint::new_builder()
        .tx_hash(packed::Byte32::new([9u8; 32]))
        .index(0u32)
        .build();

    assert!(rpc
        .cell_is_live(
            &out_point,
            std::time::Instant::now() + Duration::from_secs(2)
        )
        .unwrap());

    let wrong_chain_rpc = PeerFundingLivenessRpc::new(
        format!("http://{}", server.address()),
        ckb_types::H256::from([8u8; 32]),
    )
    .unwrap();
    assert!(wrong_chain_rpc
        .cell_is_live(
            &out_point,
            std::time::Instant::now() + Duration::from_secs(2)
        )
        .unwrap_err()
        .contains("wrong chain"));
    server.close();
}

#[test]
fn recent_verified_headers_resolve_unmatched_block_numbers() {
    let expected = packed::Byte32::new([2; 32]);
    let headers = vec![
        (100, packed::Byte32::new([1; 32])),
        (101, expected.clone()),
        (102, packed::Byte32::new([3; 32])),
    ];

    assert_eq!(find_recent_block_hash(101, headers.clone()), Some(expected));
    assert_eq!(find_recent_block_hash(99, headers), None);
}

#[test]
fn operational_tip_is_the_slowest_complete_script_height() {
    let scripts = vec![status(script(1), 120), status(script(2), 114)];

    assert_eq!(indexed_tip_number(121, &scripts), 114);
    assert_eq!(indexed_tip_number(121, &[]), 121);
    assert_eq!(indexed_tip_number(121, &[status(script(3), 130)]), 121);
}

#[test]
fn required_script_target_tip_enforces_lag_tolerance_instead_of_no_op_self_target() {
    let lagging = vec![status(script(1), 120), status(script(2), 110)];
    assert_eq!(required_script_target_tip(121, &lagging, 0), 121);
    assert_eq!(required_script_target_tip(121, &lagging, 6), 115);

    let within_tolerance = vec![status(script(1), 120), status(script(2), 118)];
    assert_eq!(required_script_target_tip(121, &within_tolerance, 6), 118);

    let near_genesis = vec![status(script(1), 0)];
    assert_eq!(required_script_target_tip(3, &near_genesis, 6), 0);
}

#[test]
fn required_script_reconciliation_keeps_persisted_progress() {
    let required = script(1);
    let requested = [(required.clone(), IndexedScriptType::Lock, 1_000)];
    let (reconciled, replace) =
        reconcile_required_scripts(vec![status(required, 2_000)], requested.iter(), true);

    assert!(!replace);
    assert_eq!(reconciled.len(), 1);
    assert_eq!(reconciled[0].block_number.value(), 2_000);
}

#[test]
fn matching_required_marker_preserves_controlled_discovered_scripts() {
    let required = script(1);
    let discovered = script(2);
    let requested = [(required.clone(), IndexedScriptType::Lock, 1_000)];
    let (reconciled, replace) = reconcile_required_scripts(
        vec![
            status(required.clone(), 2_000),
            status(discovered.clone(), 500),
        ],
        requested.iter(),
        true,
    );

    assert!(!replace);
    assert_eq!(reconciled.len(), 2);
    assert!(reconciled.iter().any(|status| status.script == required));
    assert!(reconciled.iter().any(|status| status.script == discovered));
}

#[test]
fn mismatched_required_marker_discards_old_discovered_scripts() {
    let required = script(1);
    let stale = script(2);
    let requested = [(required.clone(), IndexedScriptType::Lock, 1_000)];
    let (reconciled, replace) = reconcile_required_scripts(
        vec![status(required.clone(), 2_000), status(stale, 500)],
        requested.iter(),
        false,
    );

    assert!(replace);
    assert_eq!(reconciled.len(), 1);
    assert_eq!(reconciled[0].script, required);
    assert_eq!(reconciled[0].block_number.value(), 999);
}

#[test]
fn required_script_reconciliation_adds_missing_scripts_at_requested_start() {
    let required = script(1);
    let requested = [(required.clone(), IndexedScriptType::Lock, 1_000)];
    let (reconciled, replace) = reconcile_required_scripts(Vec::new(), requested.iter(), false);

    assert!(replace);
    assert_eq!(reconciled.len(), 1);
    assert_eq!(reconciled[0].script, required);
    assert_eq!(reconciled[0].block_number.value(), 999);
}

#[test]
fn required_script_reconciliation_rescans_an_unmarked_cache() {
    let required = script(1);
    let requested = [(required.clone(), IndexedScriptType::Lock, 1_000)];
    let (reconciled, replace) =
        reconcile_required_scripts(vec![status(required, 2_000)], requested.iter(), false);

    assert!(!replace);
    assert_eq!(reconciled[0].block_number.value(), 999);
}

#[test]
fn tracked_output_match_accepts_registered_lock_or_type_only() {
    let lock = packed::Script::from(script(1));
    let type_ = packed::Script::from(script(2));
    let output = packed::CellOutput::new_builder()
        .lock(lock.clone())
        .type_(Some(type_.clone()).pack())
        .build();

    assert!(output_matches_registered_scripts(
        &output,
        &HashSet::from([(lock, IndexedScriptType::Lock)])
    ));
    assert!(output_matches_registered_scripts(
        &output,
        &HashSet::from([(type_, IndexedScriptType::Type)])
    ));
    assert!(!output_matches_registered_scripts(&output, &HashSet::new()));
}

#[test]
fn epoch_query_returns_exact_view_from_a_proved_header() {
    let tip = header(105, 10, 5, 10);
    let proved = header(63, 6, 3, 10);

    let epoch =
        resolve_epoch_view_for_fiber(6, &tip, EpochNumberWithFraction::new(4, 0, 1), &[proved])
            .unwrap()
            .unwrap();

    assert_eq!(epoch.number.value(), 6);
    assert_eq!(epoch.start_number.value(), 60);
    assert_eq!(epoch.length.value(), 10);
    assert_eq!(epoch.compact_target.value(), 0x1e08_3126);
}

#[test]
fn maturity_epoch_without_a_header_uses_the_latest_proved_mature_block() {
    let tip = header(105, 10, 5, 10);
    let latest_proved_mature = header(59, 5, 9, 10);
    let proved_but_immature = header(70, 7, 0, 10);

    let epoch = resolve_epoch_view_for_fiber(
        6,
        &tip,
        EpochNumberWithFraction::new(4, 0, 1),
        &[latest_proved_mature, proved_but_immature],
    )
    .unwrap()
    .unwrap();

    // ckb-sdk computes start + floor(fraction * length). A length of one
    // therefore gives exactly the latest proved mature block, 59.
    assert_eq!(epoch.number.value(), 6);
    assert_eq!(epoch.start_number.value(), 59);
    assert_eq!(epoch.length.value(), 1);
}

#[test]
fn epoch_query_does_not_invent_unrelated_history_or_future_epochs() {
    let tip = header(105, 10, 5, 10);
    let proved = header(59, 5, 9, 10);
    let maturity = EpochNumberWithFraction::new(4, 0, 1);

    assert!(
        resolve_epoch_view_for_fiber(4, &tip, maturity, std::slice::from_ref(&proved)).is_err()
    );
    assert_eq!(
        resolve_epoch_view_for_fiber(11, &tip, maturity, &[proved]).unwrap(),
        None
    );
}

#[test]
fn pending_input_reservations_are_idempotent_and_detect_conflicts() {
    let input = packed::OutPoint::new(packed::Byte32::new([1; 32]), 0);
    let first = packed::Byte32::new([2; 32]);
    let second = packed::Byte32::new([3; 32]);
    let mut reservations = PendingInputReservations::default();

    reservations.reserve(std::slice::from_ref(&input), &first);
    assert!(reservations
        .conflicting_owner(std::slice::from_ref(&input), &first)
        .is_none());
    assert_eq!(
        reservations
            .conflicting_owner(std::slice::from_ref(&input), &second)
            .map(|(_, owner)| owner),
        Some(first.clone())
    );

    reservations.retain(|owner| owner != &first);
    assert!(reservations
        .conflicting_owner(std::slice::from_ref(&input), &second)
        .is_none());
}

#[test]
fn exact_pagination_continues_past_prefix_only_results() {
    let source = [1u8, 2, 3, 4];
    let mut requested_limits = Vec::new();
    let page = collect_exact_page(
        2,
        None,
        |limit, after| {
            requested_limits.push(limit.value());
            let start = after
                .as_ref()
                .and_then(|cursor| cursor.as_bytes().first())
                .copied()
                .unwrap_or_default() as usize;
            let end = (start + limit.value() as usize).min(source.len());
            Ok(Pagination {
                objects: source[start..end].to_vec(),
                last_cursor: JsonBytes::from_vec(vec![end as u8]),
            })
        },
        |value| (value % 2 == 0).then_some(value),
    )
    .unwrap();

    assert_eq!(page.objects, vec![2, 4]);
    assert_eq!(page.last_cursor.as_bytes(), &[4]);
    assert_eq!(requested_limits, vec![2, 1, 1]);
}

#[test]
fn light_client_verification_errors_use_ckb_rpc_codes() {
    let resolve = map_send_transaction_error(ckb_light_client_lib::error::Error::runtime(
        "invalid transaction: OutPoint(Unknown(...))",
    ));
    assert_eq!(
        resolve.code,
        ErrorCode::ServerError(TRANSACTION_FAILED_TO_RESOLVE)
    );

    let low_fee = map_send_transaction_error(ckb_light_client_lib::error::Error::runtime(
        "Transaction rejected by low fee rate",
    ));
    assert_eq!(
        low_fee.code,
        ErrorCode::ServerError(POOL_REJECTED_TRANSACTION_BY_MIN_FEE_RATE)
    );

    let verify = map_send_transaction_error(ckb_light_client_lib::error::Error::runtime(
        "invalid transaction: Script(Error {...})",
    ));
    assert_eq!(
        verify.code,
        ErrorCode::ServerError(TRANSACTION_FAILED_TO_VERIFY)
    );
}

#[test]
fn placeholder_tx_index_is_omitted_from_transaction_status() {
    assert_eq!(canonical_tx_index(UNKNOWN_TX_INDEX), None);
    assert_eq!(
        canonical_tx_index(0),
        Some(ckb_jsonrpc_types::Uint32::from(0))
    );
    assert_eq!(
        canonical_tx_index(7),
        Some(ckb_jsonrpc_types::Uint32::from(7))
    );
}

#[test]
fn preserved_script_coverage_keeps_earlier_lower_bound() {
    assert_eq!(resolved_script_coverage(Some(100), 500, true), 100);
    assert_eq!(resolved_script_coverage(Some(600), 500, true), 500);
    assert_eq!(resolved_script_coverage(None, 500, true), 500);
    assert_eq!(resolved_script_coverage(Some(100), 500, false), 500);
}

#[test]
fn search_mode_rejects_unknown_or_non_string_values() {
    assert_eq!(
        search_mode(&serde_json::json!({})).unwrap(),
        SearchMode::Prefix
    );
    assert_eq!(
        search_mode(&serde_json::json!({"script_search_mode": null})).unwrap(),
        SearchMode::Prefix
    );
    assert_eq!(
        search_mode(&serde_json::json!({"script_search_mode": "prefix"})).unwrap(),
        SearchMode::Prefix
    );
    assert_eq!(
        search_mode(&serde_json::json!({"script_search_mode": "exact"})).unwrap(),
        SearchMode::Exact
    );
    assert_eq!(
        search_mode(&serde_json::json!({"script_search_mode": "partial"})).unwrap(),
        SearchMode::Partial
    );
    assert_eq!(
        search_mode(&serde_json::json!({"script_search_mode": "bogus"}))
            .unwrap_err()
            .code,
        ErrorCode::InvalidParams
    );
    assert_eq!(
        search_mode(&serde_json::json!({"script_search_mode": 42}))
            .unwrap_err()
            .code,
        ErrorCode::InvalidParams
    );
}

#[test]
fn custom_storage_keys_do_not_collide_with_light_client_key_prefixes() {
    use ckb_light_client_lib::storage::KeyPrefix;

    let prefixes = [
        KeyPrefix::TxHash as u8,
        KeyPrefix::CellLockScript as u8,
        KeyPrefix::CellTypeScript as u8,
        KeyPrefix::TxLockScript as u8,
        KeyPrefix::TxTypeScript as u8,
        KeyPrefix::BlockHash as u8,
        KeyPrefix::BlockNumber as u8,
        KeyPrefix::CheckPointIndex as u8,
        KeyPrefix::Meta as u8,
    ];
    assert!(!prefixes.contains(&REQUIRED_SCRIPTS_MARKER_KEY[0]));
    assert!(!prefixes.contains(&SCRIPT_COVERAGE_KEY_PREFIX[0]));
}

#[test]
fn audit_logging_helpers_hash_deterministically_and_sanitize_urls() {
    use super::{liveness::sanitize_endpoint, params_hash_hex};

    assert_eq!(params_hash_hex(b"[\"0x0\"]"), params_hash_hex(b"[\"0x0\"]"));
    assert_ne!(params_hash_hex(b"[\"0x0\"]"), params_hash_hex(b"[\"0x1\"]"));

    assert_eq!(
        sanitize_endpoint("https://user:secret@rpc.example.com:8443/ckb?token=abc#frag"),
        "https://rpc.example.com:8443/ckb"
    );
    assert_eq!(
        sanitize_endpoint("https://testnet.ckbapp.dev/"),
        "https://testnet.ckbapp.dev/"
    );
    assert_eq!(
        sanitize_endpoint("http://127.0.0.1:8114"),
        "http://127.0.0.1:8114"
    );
}
