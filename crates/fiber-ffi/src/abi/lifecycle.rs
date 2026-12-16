//! C ABI entry points for CKB preparation, node lifecycle, readiness, and peers.

use std::{
    os::raw::{c_char, c_void},
    ptr,
    sync::Arc,
};

use fnn::NetworkServiceEvent;

use crate::{
    native,
    runtime::{self, wallet, FiberHandle},
};

use super::{
    checked_handle, checked_options, emit_ffi_ckb_prepare, emit_ffi_event, ffi_boundary, ffi_error,
    optional_string,
    params::{
        funding_lock_from_discovery_options, optional_u64, parse_addr_type, parse_pubkey,
        validate_options_struct,
    },
    prepare_out_string, required_string, write_json_out, write_serializable_out, write_string_out,
    FfiCkbPrepareCallback, FfiError, FfiEventCallback, FiberCkbDiscoverHistoryStartBlockOptions,
    FiberCkbPrepareCallback, FiberConnectPeerOptions, FiberFfiStatus, FiberStartOptions,
};

/// Derive the configured CKB funding address without starting Fiber or using RPC.
///
/// # Safety
///
/// `options` and its referenced strings must be valid for this call. `out_address`
/// must point to writable storage for one owned C string pointer.
#[no_mangle]
pub unsafe extern "C" fn fiber_ckb_funding_address(
    options: *const FiberStartOptions,
    out_address: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let options = checked_options(options)?;
        prepare_out_string(out_address)?;
        let config_path = required_string(options.config_path, "config_path")?;
        let database_prefix = optional_string(options.database_prefix)?;
        let address =
            native::ckb_funding_address(&config_path, database_prefix).map_err(FfiError::from)?;
        write_string_out(out_address, &address)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Query an explicitly supplied external CKB RPC/Indexer for a conservative
/// history start block. This function does not read or mutate Light Client state.
///
/// Exactly one of `lock_args`, `pubkey`, and `address` must be supplied.
///
/// # Safety
///
/// `options` and its referenced strings must be valid for this call. `out_height`
/// must point to writable `u64` storage.
#[no_mangle]
pub unsafe extern "C" fn fiber_ckb_discover_history_start_block(
    options: *const FiberCkbDiscoverHistoryStartBlockOptions,
    out_height: *mut u64,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let options = checked_options(options)?;
        if out_height.is_null() {
            return Err(ffi_error(
                FiberFfiStatus::NullPointer,
                "out_height must be non-null",
            ));
        }
        *out_height = 0;
        validate_options_struct::<FiberCkbDiscoverHistoryStartBlockOptions>(
            options.struct_size,
            options.flags,
            "FiberCkbDiscoverHistoryStartBlockOptions",
        )?;
        let rpc_url = required_string(options.rpc_url, "rpc_url")?;
        let funding_lock = funding_lock_from_discovery_options(options)?;
        let safety_blocks = optional_u64(
            options.has_safety_blocks,
            options.safety_blocks,
            "has_safety_blocks",
        )?
        .unwrap_or(wallet::DEFAULT_CKB_HISTORY_DISCOVERY_SAFETY_BLOCKS);
        let max_indexer_lag = optional_u64(
            options.has_max_indexer_lag,
            options.max_indexer_lag,
            "has_max_indexer_lag",
        )?
        .unwrap_or(wallet::DEFAULT_CKB_HISTORY_DISCOVERY_MAX_INDEXER_LAG);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| {
                ffi_error(
                    FiberFfiStatus::StartupFailed,
                    format!("failed to create wallet discovery runtime: {err}"),
                )
            })?;
        *out_height = runtime
            .block_on(native::discover_ckb_history_start_block(
                native::CkbHistoryDiscoveryOptions {
                    rpc_url,
                    funding_lock,
                    safety_blocks,
                    max_indexer_lag,
                },
            ))
            .map_err(FfiError::from)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Prepare the CKB backend used by the next `fiber_start` call.
///
/// The progress callback is never invoked inline. Its JSON string is borrowed
/// and is only valid for the duration of each callback.
///
/// # Safety
///
/// `options` and its referenced strings must remain valid for this call.
/// `completion_callback_user_data` must remain valid until the terminal
/// `ready` or `failed` callback returns, according to the ownership rules
/// chosen by the caller.
#[no_mangle]
pub unsafe extern "C" fn fiber_prepare_ckb(
    options: *const FiberStartOptions,
    completion_callback: Option<FiberCkbPrepareCallback>,
    completion_callback_user_data: *mut c_void,
) -> FiberFfiStatus {
    fiber_prepare_ckb_inner(
        options,
        None,
        completion_callback,
        completion_callback_user_data,
    )
}

/// Prepare the CKB backend using a caller-discovered history start block.
///
/// # Safety
///
/// The safety requirements are identical to `fiber_prepare_ckb`.
#[no_mangle]
pub unsafe extern "C" fn fiber_prepare_ckb_with_history_start_block(
    options: *const FiberStartOptions,
    history_start_block: u64,
    completion_callback: Option<FiberCkbPrepareCallback>,
    completion_callback_user_data: *mut c_void,
) -> FiberFfiStatus {
    fiber_prepare_ckb_inner(
        options,
        Some(history_start_block),
        completion_callback,
        completion_callback_user_data,
    )
}

/// Cancels any in-progress or prepared-but-unstarted CKB preparation.
///
/// Returns `FIBER_FFI_STATUS_INVALID_ARGUMENT` if the prepared CKB runtime is
/// currently in use by a running Fiber node (`fiber_stop` must be called instead).
#[no_mangle]
pub extern "C" fn fiber_cancel_prepare_ckb() -> FiberFfiStatus {
    ffi_boundary(|| {
        native::cancel_prepare_ckb().map_err(FfiError::from)?;
        Ok(FiberFfiStatus::Ok)
    })
}

unsafe fn fiber_prepare_ckb_inner(
    options: *const FiberStartOptions,
    discovered_history_start_block: Option<u64>,
    completion_callback: Option<FiberCkbPrepareCallback>,
    completion_callback_user_data: *mut c_void,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let options = checked_options(options)?;
        let completion_callback = completion_callback.ok_or_else(|| {
            ffi_error(
                FiberFfiStatus::NullPointer,
                "completion_callback must be non-null",
            )
        })?;
        let config_path = required_string(options.config_path, "config_path")?;
        let database_prefix = optional_string(options.database_prefix)?;
        let log_level = optional_string(options.log_level)?.unwrap_or_else(|| "info".to_string());
        let callback = FfiCkbPrepareCallback {
            callback: completion_callback,
            user_data: completion_callback_user_data as usize,
        };
        let handler = Arc::new(move |result| emit_ffi_ckb_prepare(callback, result))
            as native::CkbPreparationHandler;
        native::prepare_ckb(
            &native::StartOptions {
                config_path,
                database_prefix,
                log_level,
                event_handler: None,
            },
            discovered_history_start_block,
            handler,
        )
        .map_err(FfiError::from)?;

        Ok(FiberFfiStatus::Ok)
    })
}

/// Starts a Fiber node and returns an owning handle.
///
/// # Safety
///
/// `options` and its strings must be valid for this call. `out_handle` must
/// be writable. On success, pass the returned handle to `fiber_stop` exactly once.
#[no_mangle]
pub unsafe extern "C" fn fiber_start(
    options: *const FiberStartOptions,
    out_handle: *mut *mut FiberHandle,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        if options.is_null() || out_handle.is_null() {
            return Err(ffi_error(
                FiberFfiStatus::NullPointer,
                "options and out_handle must be non-null",
            ));
        }

        *out_handle = ptr::null_mut();

        let options = &*options;
        let config_path = required_string(options.config_path, "config_path")?;
        let database_prefix = optional_string(options.database_prefix)?;
        let log_level = optional_string(options.log_level)?.unwrap_or_else(|| "info".to_string());
        let event_handler = options.event_callback.map(|callback| {
            let callback = FfiEventCallback {
                callback,
                user_data: options.event_callback_user_data as usize,
            };
            Arc::new(move |event: &NetworkServiceEvent| emit_ffi_event(callback, event))
                as native::EventHandler
        });
        let handle = FiberHandle::start(native::StartOptions {
            config_path,
            database_prefix,
            log_level,
            event_handler,
        })
        .map_err(FfiError::from)?;
        *out_handle = Box::into_raw(Box::new(handle));
        Ok(FiberFfiStatus::Ok)
    })
}

/// Stops a Fiber node and releases its handle.
///
/// # Safety
///
/// `handle` must be a live pointer returned by `fiber_start`. Prevent concurrent
/// use of the handle, and do not use it after this call.
#[no_mangle]
pub unsafe extern "C" fn fiber_stop(handle: *mut FiberHandle) -> FiberFfiStatus {
    ffi_boundary(|| {
        if handle.is_null() {
            return Err(ffi_error(
                FiberFfiStatus::NullPointer,
                "handle must be non-null",
            ));
        }

        let handle = Box::from_raw(handle);
        handle.stop().map_err(FfiError::from)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Returns information about the running Fiber node as JSON.
///
/// # Safety
///
/// `handle` must be live and `out_json` must be writable. Free the returned
/// string with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_node_info(
    handle: *mut FiberHandle,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        prepare_out_string(out_json)?;

        let response = handle
            .runtime_handle
            .block_on(handle.node_info())
            .map_err(FfiError::from)?;
        write_json_out(out_json, runtime::node_info_to_json(response))?;

        Ok(FiberFfiStatus::Ok)
    })
}

/// Returns the current CKB synchronization readiness as JSON.
///
/// # Safety
///
/// `handle` must be live and `out_json` must be writable. Free the returned
/// string with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_ckb_readiness(
    handle: *mut FiberHandle,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        prepare_out_string(out_json)?;

        let readiness = handle.runtime_handle.block_on(handle.ckb_readiness());
        write_serializable_out(out_json, &readiness)?;

        Ok(FiberFfiStatus::Ok)
    })
}

/// Returns the indexed base-CKB capacity controlled by the configured funding
/// key. The result is a Light Client/indexer snapshot and can include cells
/// that an in-flight transaction has already reserved.
///
/// # Safety
///
/// `handle` must be live and `out_json` must be writable. Free the returned
/// string with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_ckb_balance(
    handle: *mut FiberHandle,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        prepare_out_string(out_json)?;

        let balance = handle
            .runtime_handle
            .block_on(handle.ckb_balance())
            .map_err(FfiError::from)?;
        write_serializable_out(out_json, &balance)?;

        Ok(FiberFfiStatus::Ok)
    })
}

/// Returns the connected peers as JSON.
///
/// # Safety
///
/// `handle` must be live and `out_json` must be writable. Free the returned
/// string with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_list_peers(
    handle: *mut FiberHandle,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        prepare_out_string(out_json)?;

        let response = handle
            .runtime_handle
            .block_on(handle.list_peers())
            .map_err(FfiError::from)?;
        write_json_out(out_json, runtime::peers_to_json(response))?;

        Ok(FiberFfiStatus::Ok)
    })
}

/// Connects the running node to a peer.
///
/// # Safety
///
/// `handle` must be live. `options` and every non-null string it references
/// must remain valid for this call.
#[no_mangle]
pub unsafe extern "C" fn fiber_connect_peer(
    handle: *mut FiberHandle,
    options: *const FiberConnectPeerOptions,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        if options.is_null() {
            return Err(ffi_error(
                FiberFfiStatus::NullPointer,
                "options must be non-null",
            ));
        }

        let options = &*options;
        let address = optional_string(options.address)?;
        let pubkey = optional_string(options.pubkey)?;
        let addr_type = optional_string(options.addr_type)?;
        if address.as_deref().is_some_and(str::is_empty) {
            return Err(ffi_error(
                FiberFfiStatus::InvalidArgument,
                "address must not be empty",
            ));
        }
        if pubkey.as_deref().is_some_and(str::is_empty) {
            return Err(ffi_error(
                FiberFfiStatus::InvalidArgument,
                "pubkey must not be empty",
            ));
        }
        if address.is_some() == pubkey.is_some() {
            return Err(ffi_error(
                FiberFfiStatus::InvalidArgument,
                "exactly one of address or pubkey must be set",
            ));
        }

        let options = if let Some(address) = address {
            let address = address
                .parse::<fnn::fiber_types::Multiaddr>()
                .map_err(|err| ffi_error(FiberFfiStatus::InvalidArgument, err.to_string()))?;
            native::ConnectPeerOptions::Address {
                address,
                save: options.save != 0,
            }
        } else {
            native::ConnectPeerOptions::Pubkey {
                pubkey: parse_pubkey(pubkey.as_deref().expect("checked above"))?,
                address_type: parse_addr_type(addr_type.as_deref())?,
            }
        };

        handle
            .runtime_handle
            .block_on(handle.connect_peer(options))
            .map_err(FfiError::from)?;

        Ok(FiberFfiStatus::Ok)
    })
}

/// Disconnects a peer by public key.
///
/// # Safety
///
/// `handle` must be live. `pubkey` must be a valid, NUL-terminated C string
/// for the duration of this call.
#[no_mangle]
pub unsafe extern "C" fn fiber_disconnect_peer(
    handle: *mut FiberHandle,
    pubkey: *const c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        let pubkey = parse_pubkey(&required_string(pubkey, "pubkey")?)?;

        handle
            .runtime_handle
            .block_on(handle.disconnect_peer(pubkey))
            .map_err(FfiError::from)?;

        Ok(FiberFfiStatus::Ok)
    })
}

#[cfg(all(test, not(feature = "disable-ckb-rpc")))]
mod tests {
    use super::*;
    use serde_json::json;
    use std::{
        ffi::{CStr, CString},
        sync::mpsc as std_mpsc,
        thread,
        time::Duration,
    };

    type PrepareCallbackMessage = (FiberFfiStatus, String, thread::ThreadId);

    unsafe extern "C" fn prepare_callback(
        status: FiberFfiStatus,
        result_json: *const c_char,
        user_data: *mut c_void,
    ) {
        let sender = Box::from_raw(user_data as *mut std_mpsc::Sender<PrepareCallbackMessage>);
        let result_json = CStr::from_ptr(result_json).to_string_lossy().into_owned();
        sender
            .send((status, result_json, thread::current().id()))
            .expect("test receiver must remain alive");
        drop(sender);
    }

    #[test]
    fn prepare_ckb_without_embedded_client_completes_asynchronously() {
        let config_path = CString::new("unused-for-external-rpc-mode").unwrap();
        let options = FiberStartOptions {
            config_path: config_path.as_ptr(),
            database_prefix: ptr::null(),
            log_level: ptr::null(),
            event_callback: None,
            event_callback_user_data: ptr::null_mut(),
        };
        let caller_thread = thread::current().id();
        let (sender, receiver): (
            std_mpsc::Sender<PrepareCallbackMessage>,
            std_mpsc::Receiver<PrepareCallbackMessage>,
        ) = std_mpsc::channel();
        let sender_ptr = Box::into_raw(Box::new(sender)) as *mut c_void;

        let status = unsafe { fiber_prepare_ckb(&options, Some(prepare_callback), sender_ptr) };
        if status != FiberFfiStatus::Ok {
            unsafe {
                drop(Box::from_raw(
                    sender_ptr as *mut std_mpsc::Sender<PrepareCallbackMessage>,
                ));
            }
        }
        assert_eq!(status, FiberFfiStatus::Ok);

        let (callback_status, result_json, callback_thread) = receiver
            .recv_timeout(Duration::from_secs(2))
            .expect("preparation callback must run");
        assert_eq!(
            receiver.recv_timeout(Duration::from_secs(2)),
            Err(std_mpsc::RecvTimeoutError::Disconnected),
            "preparation callback must drop owned sender before test returns"
        );
        assert_eq!(callback_status, FiberFfiStatus::Ok);
        assert_ne!(callback_thread, caller_thread);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&result_json).unwrap(),
            json!({
                "ready": true,
                "mode": "external_rpc",
                "skipped": true,
                "status": "ready",
            })
        );
    }
}
