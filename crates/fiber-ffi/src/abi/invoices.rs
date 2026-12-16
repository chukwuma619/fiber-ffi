//! C ABI entry points for invoice operations.

use std::os::raw::c_char;

use crate::runtime::FiberHandle;

use super::{
    checked_handle, checked_options, ffi_boundary,
    params::{
        deserialize_object, deserialize_value, new_invoice_params_from_options,
        required_hash_param, string_field,
    },
    prepare_out_string, write_serializable_field_out, write_serializable_out, FfiError,
    FiberFfiStatus, FiberNewInvoiceOptions,
};

/// Creates an invoice and returns its encoded address.
///
/// # Safety
///
/// `handle` must be live. `options` and its strings must remain valid for this
/// call. The output must be writable; free it with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_new_invoice(
    handle: *mut FiberHandle,
    options: *const FiberNewInvoiceOptions,
    out_invoice_address: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        let options = checked_options(options)?;
        prepare_out_string(out_invoice_address)?;

        let params = new_invoice_params_from_options(options, &handle.fiber_config.chain)?;
        let response = handle
            .runtime_handle
            .block_on(handle.new_invoice(params))
            .map_err(FfiError::from)?;
        write_serializable_field_out(out_invoice_address, &response, "invoice_address")?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Parses an encoded invoice and returns it as JSON.
///
/// # Safety
///
/// `handle` must be live and `invoice` must be a valid C string. `out_json`
/// must be writable; free it with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_parse_invoice(
    handle: *mut FiberHandle,
    invoice: *const c_char,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        prepare_out_string(out_json)?;

        let mut value = serde_json::Map::new();
        value.insert("invoice".to_string(), string_field("invoice", invoice)?);
        let params = deserialize_object::<fnn::rpc::invoice::ParseInvoiceParams>(value)?;
        let response = handle
            .runtime_handle
            .block_on(handle.parse_invoice(params))
            .map_err(FfiError::from)?;
        write_serializable_out(out_json, &response)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Returns an invoice by payment hash as JSON.
///
/// # Safety
///
/// `handle` must be live and `payment_hash` must be a valid C string.
/// `out_json` must be writable; free it with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_get_invoice(
    handle: *mut FiberHandle,
    payment_hash: *const c_char,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        prepare_out_string(out_json)?;

        let params = required_hash_param("payment_hash", payment_hash)?;
        let params = deserialize_value::<fnn::rpc::invoice::GetInvoiceParams>(params)?;
        let response = handle
            .runtime_handle
            .block_on(handle.get_invoice(params))
            .map_err(FfiError::from)?;
        write_serializable_out(out_json, &response)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Cancels an invoice and returns its updated state as JSON.
///
/// # Safety
///
/// `handle` must be live and `payment_hash` must be a valid C string.
/// `out_json` must be writable; free it with `fiber_string_free`.
#[no_mangle]
pub unsafe extern "C" fn fiber_cancel_invoice(
    handle: *mut FiberHandle,
    payment_hash: *const c_char,
    out_json: *mut *mut c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;
        prepare_out_string(out_json)?;

        let params = required_hash_param("payment_hash", payment_hash)?;
        let params = deserialize_value::<fnn::rpc::invoice::InvoiceParams>(params)?;
        let response = handle
            .runtime_handle
            .block_on(handle.cancel_invoice(params))
            .map_err(FfiError::from)?;
        write_serializable_out(out_json, &response)?;
        Ok(FiberFfiStatus::Ok)
    })
}

/// Settles an invoice.
///
/// # Safety
///
/// `handle` must be live. `payment_hash` and `payment_preimage` must be
/// valid, NUL-terminated C strings for the duration of this call.
#[no_mangle]
pub unsafe extern "C" fn fiber_settle_invoice(
    handle: *mut FiberHandle,
    payment_hash: *const c_char,
    payment_preimage: *const c_char,
) -> FiberFfiStatus {
    ffi_boundary(|| {
        let handle = checked_handle(handle)?;

        let mut value = serde_json::Map::new();
        value.insert(
            "payment_hash".to_string(),
            string_field("payment_hash", payment_hash)?,
        );
        value.insert(
            "payment_preimage".to_string(),
            string_field("payment_preimage", payment_preimage)?,
        );
        let params = deserialize_object::<fnn::rpc::invoice::SettleInvoiceParams>(value)?;
        handle
            .runtime_handle
            .block_on(handle.settle_invoice(params))
            .map_err(FfiError::from)?;
        Ok(FiberFfiStatus::Ok)
    })
}
