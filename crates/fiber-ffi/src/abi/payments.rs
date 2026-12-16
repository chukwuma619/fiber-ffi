//! C ABI entry points for payment and routing operations.

use std::os::raw::c_char;

use crate::runtime::FiberHandle;

use super::{
    checked_handle, checked_options, ffi_boundary,
    params::{
        build_router_params_from_options, deserialize_value, list_payments_params_from_options,
        required_hash_param, send_payment_params_from_options,
        send_payment_with_router_params_from_options,
    },
    prepare_out_string, write_serializable_out, FfiError, FiberBuildRouterOptions, FiberFfiStatus,
    FiberListPaymentsOptions, FiberSendPaymentOptions, FiberSendPaymentWithRouterOptions,
};

/// Sends a payment and returns its state as JSON.
///
/// # Safety
///
/// `handle` must be live. `options` and its strings must remain valid for this
/// call. `out_json` must be writable; free it with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_send_payment(
    handle: *mut FiberHandle,
    options: *const FiberSendPaymentOptions,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        let options = checked_options(options)?;
        prepare_out_string(out_json)?;

        let params = send_payment_params_from_options(options)?;
        let response = handle
            .runtime_handle
            .block_on(handle.send_payment(params))
            .map_err(FfiError::from)?;
        write_serializable_out(out_json, &response)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Builds a payment route and returns it as JSON.
///
/// # Safety
///
/// `handle` must be live. `options` and its strings must remain valid for this
/// call. `out_json` must be writable; free it with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_build_router(
    handle: *mut FiberHandle,
    options: *const FiberBuildRouterOptions,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        let options = checked_options(options)?;
        prepare_out_string(out_json)?;

        let params = build_router_params_from_options(options)?;
        let response = handle
            .runtime_handle
            .block_on(handle.build_router(params))
            .map_err(FfiError::from)?;
        write_serializable_out(out_json, &response)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Sends a payment through a caller-provided route.
///
/// # Safety
///
/// `handle` must be live. `options` and its strings must remain valid for this
/// call. `out_json` must be writable; free it with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_send_payment_with_router(
    handle: *mut FiberHandle,
    options: *const FiberSendPaymentWithRouterOptions,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        let options = checked_options(options)?;
        prepare_out_string(out_json)?;

        let params = send_payment_with_router_params_from_options(options)?;
        let response = handle
            .runtime_handle
            .block_on(handle.send_payment_with_router(params))
            .map_err(FfiError::from)?;
        write_serializable_out(out_json, &response)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Returns a payment by hash as JSON.
///
/// # Safety
///
/// `handle` must be live and `payment_hash` must be a valid C string.
/// `out_json` must be writable; free it with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_get_payment(
    handle: *mut FiberHandle,
    payment_hash: *const c_char,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        prepare_out_string(out_json)?;

        let params = required_hash_param("payment_hash", payment_hash)?;
        let params = deserialize_value::<fnn::rpc::payment::GetPaymentCommandParams>(params)?;
        let response = handle
            .runtime_handle
            .block_on(handle.get_payment(params))
            .map_err(FfiError::from)?;
        write_serializable_out(out_json, &response)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Returns payments matching the supplied filters as JSON.
///
/// # Safety
///
/// `handle` must be live. `options` and its strings must remain valid for this
/// call. `out_json` must be writable; free it with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_list_payments(
    handle: *mut FiberHandle,
    options: *const FiberListPaymentsOptions,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        let options = checked_options(options)?;
        prepare_out_string(out_json)?;

        let params = list_payments_params_from_options(options)?;
        let response = handle
            .runtime_handle
            .block_on(handle.list_payments(params))
            .map_err(FfiError::from)?;
        write_serializable_out(out_json, &response)?;
        Ok(FiberFfiStatus::Ok)
    })
}
