//! C ABI entry points for channel operations.

use std::os::raw::c_char;

use crate::runtime::FiberHandle;

use super::{
    checked_handle, checked_options, ffi_boundary,
    params::{
        accept_channel_params_from_options, deserialize_value, list_channels_params_from_options,
        open_channel_params_from_options, open_channel_with_external_funding_params_from_options,
        required_hash_param, shutdown_channel_params_from_options,
        submit_signed_funding_tx_params_from_options, update_channel_params_from_options,
    },
    prepare_out_string, write_serializable_field_out, write_serializable_out, FfiError,
    FiberAcceptChannelOptions, FiberFfiStatus, FiberListChannelsOptions, FiberOpenChannelOptions,
    FiberOpenChannelWithExternalFundingOptions, FiberShutdownChannelOptions,
    FiberSubmitSignedFundingTxOptions, FiberUpdateChannelOptions,
};

/// Opens a channel and returns its temporary channel ID.
///
/// # Safety
///
/// `handle` must be live. `options` and its strings must remain valid for this
/// call. The output must be writable; free its string with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_open_channel(
    handle: *mut FiberHandle,
    options: *const FiberOpenChannelOptions,
    out_temporary_channel_id: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        let options = checked_options(options)?;
        prepare_out_string(out_temporary_channel_id)?;

        let params = open_channel_params_from_options(options)?;
        let response = handle
            .runtime_handle
            .block_on(handle.open_channel(params))
            .map_err(FfiError::from)?;
        write_serializable_field_out(out_temporary_channel_id, &response, "temporary_channel_id")?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Accepts a pending channel and returns its channel ID.
///
/// # Safety
///
/// `handle` must be live. `options` and its strings must remain valid for this
/// call. The output must be writable; free its string with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_accept_channel(
    handle: *mut FiberHandle,
    options: *const FiberAcceptChannelOptions,
    out_channel_id: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        let options = checked_options(options)?;
        prepare_out_string(out_channel_id)?;

        let params = accept_channel_params_from_options(options)?;
        let response = handle
            .runtime_handle
            .block_on(handle.accept_channel(params))
            .map_err(FfiError::from)?;
        write_serializable_field_out(out_channel_id, &response, "channel_id")?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Opens a channel whose funding transaction is signed externally.
///
/// # Safety
///
/// `handle` must be live. `options` and its strings must remain valid for this
/// call. `out_json` must be writable; free it with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_open_channel_with_external_funding(
    handle: *mut FiberHandle,
    options: *const FiberOpenChannelWithExternalFundingOptions,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        let options = checked_options(options)?;
        prepare_out_string(out_json)?;

        let params = open_channel_with_external_funding_params_from_options(options)?;
        let response = handle
            .runtime_handle
            .block_on(handle.open_channel_with_external_funding(params))
            .map_err(FfiError::from)?;
        write_serializable_out(out_json, &response)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Submits an externally signed funding transaction.
///
/// # Safety
///
/// `handle` must be live. `options` and its strings must remain valid for this
/// call. `out_json` must be writable; free it with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_submit_signed_funding_tx(
    handle: *mut FiberHandle,
    options: *const FiberSubmitSignedFundingTxOptions,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        let options = checked_options(options)?;
        prepare_out_string(out_json)?;

        let params = submit_signed_funding_tx_params_from_options(options)?;
        let response = handle
            .runtime_handle
            .block_on(handle.submit_signed_funding_tx(params))
            .map_err(FfiError::from)?;
        write_serializable_out(out_json, &response)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Abandons a channel.
///
/// # Safety
///
/// `handle` must be live. `channel_id` must be a valid, NUL-terminated C
/// string for the duration of this call.
#[no_mangle]
pub unsafe extern "C" fn fiber_abandon_channel(
    handle: *mut FiberHandle,
    channel_id: *const c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        let params = required_hash_param("channel_id", channel_id)?;
        let params = deserialize_value::<fnn::rpc::channel::AbandonChannelParams>(params)?;
        handle
            .runtime_handle
            .block_on(handle.abandon_channel(params))
            .map_err(FfiError::from)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Returns channels matching the supplied filters as JSON.
///
/// # Safety
///
/// `handle` must be live. `options` and its strings must remain valid for this
/// call. `out_json` must be writable; free it with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_list_channels(
    handle: *mut FiberHandle,
    options: *const FiberListChannelsOptions,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        let options = checked_options(options)?;
        prepare_out_string(out_json)?;

        let params = list_channels_params_from_options(options)?;
        let response = handle
            .runtime_handle
            .block_on(handle.list_channels(params))
            .map_err(FfiError::from)?;
        write_serializable_out(out_json, &response)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Shuts down a channel.
///
/// # Safety
///
/// `handle` must be live. `options` and its strings must remain valid for
/// the duration of this call.
#[no_mangle]
pub unsafe extern "C" fn fiber_shutdown_channel(
    handle: *mut FiberHandle,
    options: *const FiberShutdownChannelOptions,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        let options = checked_options(options)?;
        let params = shutdown_channel_params_from_options(options)?;
        handle
            .runtime_handle
            .block_on(handle.shutdown_channel(params))
            .map_err(FfiError::from)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Updates channel settings.
///
/// # Safety
///
/// `handle` must be live. `options` and its strings must remain valid for
/// the duration of this call.
#[no_mangle]
pub unsafe extern "C" fn fiber_update_channel(
    handle: *mut FiberHandle,
    options: *const FiberUpdateChannelOptions,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        let options = checked_options(options)?;
        let params = update_channel_params_from_options(options)?;
        handle
            .runtime_handle
            .block_on(handle.update_channel(params))
            .map_err(FfiError::from)?;
        Ok(FiberFfiStatus::Ok)
    })
}
