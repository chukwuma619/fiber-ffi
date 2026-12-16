use std::{
    fmt::Write as _,
    fs,
    mem::{align_of, offset_of, size_of},
    path::{Path, PathBuf},
    process::Command,
};

use fiber_ffi::*;

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

macro_rules! check_structs {
    ($c_body:expr, $rust_lines:expr, $( $ty:ident { $($field:ident),* $(,)? } ),* $(,)?) => {
        $(
            writeln!(
                $c_body,
                "  printf(\"type {0} %zu %zu\\n\", sizeof({0}), alignof({0}));",
                stringify!($ty),
            )
            .unwrap();
            writeln!(
                $rust_lines,
                "type {} {} {}",
                stringify!($ty),
                size_of::<$ty>(),
                align_of::<$ty>(),
            )
            .unwrap();
            $(
                writeln!(
                    $c_body,
                    "  printf(\"field {0}.{1} %zu\\n\", offsetof({0}, {1}));",
                    stringify!($ty),
                    stringify!($field),
                )
                .unwrap();
                writeln!(
                    $rust_lines,
                    "field {}.{} {}",
                    stringify!($ty),
                    stringify!($field),
                    offset_of!($ty, $field),
                )
                .unwrap();
            )*
        )*
    };
}

macro_rules! check_init_macros {
    ($c_body:expr, $rust_lines:expr, $( ($ty:ident, $macro_name:ident) ),* $(,)?) => {
        $(
            writeln!(
                $c_body,
                "  {{ {0} init_val = {1}; printf(\"init {1} %zu %u %u\\n\", sizeof({0}), (unsigned)init_val.struct_size, (unsigned)init_val.flags); }}",
                stringify!($ty),
                stringify!($macro_name),
            )
            .unwrap();
            writeln!(
                $rust_lines,
                "init {} {} {} 0",
                stringify!($macro_name),
                size_of::<$ty>(),
                size_of::<$ty>(),
            )
            .unwrap();
        )*
    };
}

macro_rules! check_constants {
    ($c_body:expr, $rust_lines:expr, $( ($c_name:ident, $rust_expr:expr) ),* $(,)?) => {
        $(
            writeln!(
                $c_body,
                "  printf(\"const {0} %lld\\n\", (long long)({0}));",
                stringify!($c_name),
            )
            .unwrap();
            writeln!(
                $rust_lines,
                "const {} {}",
                stringify!($c_name),
                ($rust_expr) as i64,
            )
            .unwrap();
        )*
    };
}

#[test]
fn c_header_matches_rust_abi_layouts_and_constants() {
    let mut c_src = String::from(
        "#include <stdalign.h>\n#include <stddef.h>\n#include <stdio.h>\n#include \"fiber_ffi.h\"\n\nint main(void) {\n",
    );
    let mut expected = String::new();

    check_structs!(
        &mut c_src,
        &mut expected,
        FiberStartOptions {
            config_path,
            database_prefix,
            log_level,
            event_callback,
            event_callback_user_data,
        },
        FiberCkbDiscoverHistoryStartBlockOptions {
            struct_size,
            flags,
            rpc_url,
            lock_args,
            pubkey,
            address,
            safety_blocks,
            has_safety_blocks,
            max_indexer_lag,
            has_max_indexer_lag,
        },
        FiberConnectPeerOptions {
            address,
            pubkey,
            addr_type,
            save,
        },
        FiberU128 { low, high },
        FiberOpenChannelOptions {
            struct_size,
            flags,
            pubkey,
            funding_amount,
            has_public,
            public_,
            has_one_way,
            one_way,
            funding_udt_type_script_json,
            shutdown_script_json,
            commitment_delay_epoch,
            has_commitment_delay_epoch,
            commitment_fee_rate,
            has_commitment_fee_rate,
            funding_fee_rate,
            has_funding_fee_rate,
            tlc_expiry_delta,
            has_tlc_expiry_delta,
            tlc_min_value,
            has_tlc_min_value,
            tlc_fee_proportional_millionths,
            has_tlc_fee_proportional_millionths,
            max_tlc_value_in_flight,
            has_max_tlc_value_in_flight,
            max_tlc_number_in_flight,
            has_max_tlc_number_in_flight,
        },
        FiberAcceptChannelOptions {
            struct_size,
            flags,
            temporary_channel_id,
            funding_amount,
            shutdown_script_json,
            max_tlc_value_in_flight,
            has_max_tlc_value_in_flight,
            max_tlc_number_in_flight,
            has_max_tlc_number_in_flight,
            tlc_min_value,
            has_tlc_min_value,
            tlc_fee_proportional_millionths,
            has_tlc_fee_proportional_millionths,
            tlc_expiry_delta,
            has_tlc_expiry_delta,
        },
        FiberOpenChannelWithExternalFundingOptions {
            struct_size,
            flags,
            pubkey,
            funding_amount,
            has_public,
            public_,
            funding_udt_type_script_json,
            shutdown_script_json,
            funding_lock_script_json,
            funding_lock_script_cell_deps_json,
            commitment_delay_epoch,
            has_commitment_delay_epoch,
            commitment_fee_rate,
            has_commitment_fee_rate,
            funding_fee_rate,
            has_funding_fee_rate,
            tlc_expiry_delta,
            has_tlc_expiry_delta,
            tlc_min_value,
            has_tlc_min_value,
            tlc_fee_proportional_millionths,
            has_tlc_fee_proportional_millionths,
            max_tlc_value_in_flight,
            has_max_tlc_value_in_flight,
            max_tlc_number_in_flight,
            has_max_tlc_number_in_flight,
        },
        FiberSubmitSignedFundingTxOptions {
            struct_size,
            flags,
            channel_id,
            signed_funding_tx_json,
        },
        FiberListChannelsOptions {
            struct_size,
            flags,
            pubkey,
            has_include_closed,
            include_closed,
            has_only_pending,
            only_pending,
        },
        FiberShutdownChannelOptions {
            struct_size,
            flags,
            channel_id,
            close_script_json,
            fee_rate,
            has_fee_rate,
            has_force,
            force,
        },
        FiberUpdateChannelOptions {
            struct_size,
            flags,
            channel_id,
            has_enabled,
            enabled,
            tlc_expiry_delta,
            has_tlc_expiry_delta,
            tlc_minimum_value,
            has_tlc_minimum_value,
            tlc_fee_proportional_millionths,
            has_tlc_fee_proportional_millionths,
        },
        FiberSendPaymentOptions {
            struct_size,
            flags,
            target_pubkey,
            amount,
            has_amount,
            payment_hash,
            final_tlc_expiry_delta,
            has_final_tlc_expiry_delta,
            tlc_expiry_limit,
            has_tlc_expiry_limit,
            invoice,
            timeout,
            has_timeout,
            max_fee_amount,
            has_max_fee_amount,
            max_fee_rate,
            has_max_fee_rate,
            max_parts,
            has_max_parts,
            trampoline_hops_json,
            has_keysend,
            keysend,
            udt_type_script_json,
            has_allow_self_payment,
            allow_self_payment,
            custom_records_json,
            hop_hints_json,
            has_dry_run,
            dry_run,
        },
        FiberBuildRouterOptions {
            struct_size,
            flags,
            amount,
            has_amount,
            udt_type_script_json,
            hops_info_json,
            final_tlc_expiry_delta,
            has_final_tlc_expiry_delta,
        },
        FiberSendPaymentWithRouterOptions {
            struct_size,
            flags,
            payment_hash,
            router_json,
            invoice,
            custom_records_json,
            has_keysend,
            keysend,
            udt_type_script_json,
            has_dry_run,
            dry_run,
        },
        FiberListPaymentsOptions {
            struct_size,
            flags,
            status,
            limit,
            has_limit,
            after,
        },
        FiberNewInvoiceOptions {
            struct_size,
            flags,
            amount,
            description,
            currency,
            payment_preimage,
            payment_hash,
            expiry,
            has_expiry,
            fallback_address,
            final_expiry_delta,
            has_final_expiry_delta,
            udt_type_script_json,
            hash_algorithm,
            has_allow_mpp,
            allow_mpp,
            has_allow_trampoline_routing,
            allow_trampoline_routing,
        },
    );

    writeln!(
        c_src,
        "  printf(\"type FiberFfiStatus %zu %zu\\n\", sizeof(FiberFfiStatus), alignof(FiberFfiStatus));"
    )
    .unwrap();
    writeln!(
        expected,
        "type FiberFfiStatus {} {}",
        size_of::<FiberFfiStatus>(),
        align_of::<FiberFfiStatus>(),
    )
    .unwrap();

    check_constants!(
        &mut c_src,
        &mut expected,
        (FIBER_FFI_STATUS_OK, FiberFfiStatus::Ok),
        (FIBER_FFI_STATUS_NULL_POINTER, FiberFfiStatus::NullPointer),
        (
            FIBER_FFI_STATUS_INVALID_ARGUMENT,
            FiberFfiStatus::InvalidArgument
        ),
        (
            FIBER_FFI_STATUS_STARTUP_FAILED,
            FiberFfiStatus::StartupFailed
        ),
        (
            FIBER_FFI_STATUS_ALREADY_STOPPED,
            FiberFfiStatus::AlreadyStopped
        ),
        (FIBER_FFI_STATUS_PANIC, FiberFfiStatus::Panic),
        (FIBER_FFI_STATUS_NOT_READY, FiberFfiStatus::NotReady),
        (FIBER_FFI_STATUS_RPC_FAILED, FiberFfiStatus::RpcFailed),
        (
            FIBER_INVOICE_CURRENCY_DEFAULT,
            FIBER_INVOICE_CURRENCY_DEFAULT
        ),
        (FIBER_INVOICE_CURRENCY_FIBB, FIBER_INVOICE_CURRENCY_FIBB),
        (FIBER_INVOICE_CURRENCY_FIBT, FIBER_INVOICE_CURRENCY_FIBT),
        (FIBER_INVOICE_CURRENCY_FIBD, FIBER_INVOICE_CURRENCY_FIBD),
        (FIBER_HASH_ALGORITHM_DEFAULT, FIBER_HASH_ALGORITHM_DEFAULT),
        (FIBER_HASH_ALGORITHM_CKB_HASH, FIBER_HASH_ALGORITHM_CKB_HASH),
        (FIBER_HASH_ALGORITHM_SHA256, FIBER_HASH_ALGORITHM_SHA256),
        (
            FIBER_PAYMENT_STATUS_FILTER_ALL,
            FIBER_PAYMENT_STATUS_FILTER_ALL
        ),
        (
            FIBER_PAYMENT_STATUS_FILTER_CREATED,
            FIBER_PAYMENT_STATUS_FILTER_CREATED
        ),
        (
            FIBER_PAYMENT_STATUS_FILTER_INFLIGHT,
            FIBER_PAYMENT_STATUS_FILTER_INFLIGHT
        ),
        (
            FIBER_PAYMENT_STATUS_FILTER_SUCCESS,
            FIBER_PAYMENT_STATUS_FILTER_SUCCESS
        ),
        (
            FIBER_PAYMENT_STATUS_FILTER_FAILED,
            FIBER_PAYMENT_STATUS_FILTER_FAILED
        ),
    );

    check_init_macros!(
        &mut c_src,
        &mut expected,
        (FiberOpenChannelOptions, FIBER_OPEN_CHANNEL_OPTIONS_INIT),
        (
            FiberCkbDiscoverHistoryStartBlockOptions,
            FIBER_CKB_DISCOVER_HISTORY_START_BLOCK_OPTIONS_INIT
        ),
        (FiberAcceptChannelOptions, FIBER_ACCEPT_CHANNEL_OPTIONS_INIT),
        (
            FiberOpenChannelWithExternalFundingOptions,
            FIBER_OPEN_CHANNEL_WITH_EXTERNAL_FUNDING_OPTIONS_INIT
        ),
        (
            FiberSubmitSignedFundingTxOptions,
            FIBER_SUBMIT_SIGNED_FUNDING_TX_OPTIONS_INIT
        ),
        (FiberListChannelsOptions, FIBER_LIST_CHANNELS_OPTIONS_INIT),
        (
            FiberShutdownChannelOptions,
            FIBER_SHUTDOWN_CHANNEL_OPTIONS_INIT
        ),
        (FiberUpdateChannelOptions, FIBER_UPDATE_CHANNEL_OPTIONS_INIT),
        (FiberSendPaymentOptions, FIBER_SEND_PAYMENT_OPTIONS_INIT),
        (FiberBuildRouterOptions, FIBER_BUILD_ROUTER_OPTIONS_INIT),
        (
            FiberSendPaymentWithRouterOptions,
            FIBER_SEND_PAYMENT_WITH_ROUTER_OPTIONS_INIT
        ),
        (FiberListPaymentsOptions, FIBER_LIST_PAYMENTS_OPTIONS_INIT),
        (FiberNewInvoiceOptions, FIBER_NEW_INVOICE_OPTIONS_INIT),
    );

    c_src.push_str("  return 0;\n}\n");

    let temp_dir = TempDirGuard(
        std::env::temp_dir().join(format!("fiber-ffi-abi-layout-{}", std::process::id())),
    );
    fs::create_dir_all(&temp_dir.0).expect("temp directory must be created");
    let c_path = temp_dir.0.join("abi_layout.c");
    let bin_path = temp_dir.0.join("abi_layout");
    fs::write(&c_path, c_src).expect("temp C layout check must be written");

    let cc = std::env::var("CC").unwrap_or_else(|_| "cc".to_string());
    let include_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("include");
    let compile = Command::new(&cc)
        .args([
            "-std=c11",
            "-Wall",
            "-Wextra",
            "-Wpedantic",
            "-Werror",
            "-Wno-missing-field-initializers",
        ])
        .arg(format!("-I{}", include_dir.display()))
        .arg(&c_path)
        .arg("-o")
        .arg(&bin_path)
        .output()
        .expect("C compiler must execute");
    assert!(
        compile.status.success(),
        "C ABI layout probe failed to compile:\n{}",
        String::from_utf8_lossy(&compile.stderr)
    );

    let run = Command::new(&bin_path)
        .output()
        .expect("C ABI layout probe must run");
    assert!(
        run.status.success(),
        "C ABI layout probe exited with failure:\n{}",
        String::from_utf8_lossy(&run.stderr)
    );

    let actual = String::from_utf8(run.stdout).expect("probe output must be UTF-8");
    assert_eq!(actual, expected, "C header and Rust ABI layout diverged");
}
