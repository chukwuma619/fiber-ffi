//! C ABI exports, safety boundaries, and error/buffer marshaling.

pub mod types;

mod channels;
mod invoices;
mod lifecycle;
mod params;
mod payments;

use std::{
    cell::RefCell,
    ffi::{CStr, CString},
    os::raw::{c_char, c_void},
    panic::{catch_unwind, AssertUnwindSafe},
    ptr,
};

use fnn::NetworkServiceEvent;
use serde::Serialize;
use serde_json::json;

use crate::{native, runtime};

pub use channels::*;
pub use invoices::*;
pub use lifecycle::*;
pub use payments::*;
pub use types::*;

#[derive(Copy, Clone)]
struct FfiEventCallback {
    callback: FiberEventCallback,
    user_data: usize,
}

// SAFETY: the wrapper stores only a function pointer and an opaque address. It
// never dereferences `user_data`; the foreign caller owns its synchronization.
unsafe impl Send for FfiEventCallback {}
unsafe impl Sync for FfiEventCallback {}

#[derive(Copy, Clone)]
struct FfiCkbPrepareCallback {
    callback: FiberCkbPrepareCallback,
    user_data: usize,
}

// SAFETY: as with `FfiEventCallback`, moving or sharing this value never accesses
// the pointee behind `user_data`; its lifetime is part of the callback contract.
unsafe impl Send for FfiCkbPrepareCallback {}
unsafe impl Sync for FfiCkbPrepareCallback {}

thread_local! {
    static LAST_ERROR: RefCell<Option<String>> = const { RefCell::new(None) };
}

#[no_mangle]
pub extern "C" fn fiber_version() -> *const c_char {
    concat!(env!("CARGO_PKG_VERSION"), "\0").as_ptr() as *const c_char
}

/// Releases a C string returned by this library.
///
/// # Safety
///
/// `string` must be null or returned by a Fiber FFI function. A non-null
/// pointer must be released exactly once and not used afterward.
#[no_mangle]
pub unsafe extern "C" fn fiber_string_free(string: *mut c_char) {
    if !string.is_null() {
        let _ = CString::from_raw(string);
    }
}

/// Copies the calling thread's last FFI error message into `buffer`.
///
/// # Safety
///
/// When non-null and `buffer_len` is non-zero, `buffer` must be valid for
/// writes of `buffer_len` bytes. A null buffer queries the required byte count.
#[no_mangle]
pub unsafe extern "C" fn fiber_last_error_message(buffer: *mut c_char, buffer_len: usize) -> usize {
    LAST_ERROR.with(|last_error| {
        let last_error = last_error.borrow();
        let Some(message) = last_error.as_deref() else {
            if !buffer.is_null() && buffer_len > 0 {
                *buffer = 0;
            }
            return 0;
        };

        let bytes = message.as_bytes();
        if buffer.is_null() || buffer_len == 0 {
            return bytes.len();
        }

        let copy_len = bytes.len().min(buffer_len.saturating_sub(1));
        ptr::copy_nonoverlapping(bytes.as_ptr(), buffer.cast::<u8>(), copy_len);
        *buffer.add(copy_len) = 0;
        bytes.len()
    })
}

fn emit_ffi_event(callback: FfiEventCallback, event: &NetworkServiceEvent) {
    let Ok(event_json) = CString::new(runtime::event_to_json(event).to_string()) else {
        tracing::warn!("failed to convert event json to C string");
        return;
    };
    unsafe {
        (callback.callback)(event_json.as_ptr(), callback.user_data as *mut c_void);
    }
}

fn emit_ffi_ckb_prepare(callback: FfiCkbPrepareCallback, result: native::CkbPreparationResult) {
    let (status, result) = match result {
        Ok(result) => (FiberFfiStatus::Ok, result),
        Err(error) => (
            match error.kind() {
                native::ErrorKind::InvalidArgument => FiberFfiStatus::InvalidArgument,
                native::ErrorKind::StartupFailed => FiberFfiStatus::StartupFailed,
                native::ErrorKind::AlreadyStopped => FiberFfiStatus::AlreadyStopped,
                native::ErrorKind::Panic => FiberFfiStatus::Panic,
                native::ErrorKind::NotReady => FiberFfiStatus::NotReady,
                native::ErrorKind::RpcFailed => FiberFfiStatus::RpcFailed,
            },
            json!({
                "ready": false,
                "mode": "light_client",
                "status": "failed",
                "error": error.message(),
            }),
        ),
    };
    let result = serde_json::to_string(&result).unwrap_or_else(|_| {
        "{\"ready\":false,\"status\":\"failed\",\"error\":\"serialization failed\"}".to_string()
    });
    let result = CString::new(result)
        .expect("CKB preparation completion JSON cannot contain an interior NUL");
    unsafe {
        (callback.callback)(status, result.as_ptr(), callback.user_data as *mut c_void);
    }
}

pub(super) fn required_string(ptr: *const c_char, name: &str) -> FfiCallResult<String> {
    if ptr.is_null() {
        return Err(ffi_error(
            FiberFfiStatus::NullPointer,
            format!("{name} must be non-null"),
        ));
    }
    unsafe {
        CStr::from_ptr(ptr)
            .to_str()
            .map(str::to_owned)
            .map_err(|err| ffi_error(FiberFfiStatus::InvalidArgument, err.to_string()))
    }
}

pub(super) fn optional_string(ptr: *const c_char) -> FfiCallResult<Option<String>> {
    if ptr.is_null() {
        return Ok(None);
    }
    unsafe {
        CStr::from_ptr(ptr)
            .to_str()
            .map(str::to_owned)
            .map(Some)
            .map_err(|err| ffi_error(FiberFfiStatus::InvalidArgument, err.to_string()))
    }
}

pub(super) unsafe fn checked_handle<'a>(
    handle: *mut runtime::FiberHandle,
) -> FfiCallResult<&'a runtime::FiberHandle> {
    if handle.is_null() {
        return Err(ffi_error(
            FiberFfiStatus::NullPointer,
            "handle must be non-null",
        ));
    }
    Ok(&*handle)
}

pub(super) unsafe fn checked_options<'a, T>(options: *const T) -> FfiCallResult<&'a T> {
    if options.is_null() {
        return Err(ffi_error(
            FiberFfiStatus::NullPointer,
            "options must be non-null",
        ));
    }
    Ok(&*options)
}

pub(super) fn prepare_out_string(out_string: *mut *mut c_char) -> FfiCallResult<()> {
    if out_string.is_null() {
        return Err(ffi_error(
            FiberFfiStatus::NullPointer,
            "out_json must be non-null",
        ));
    }
    unsafe {
        *out_string = ptr::null_mut();
    }
    Ok(())
}

pub(super) fn write_string_out(out_string: *mut *mut c_char, value: &str) -> FfiCallResult<()> {
    let string = CString::new(value).map_err(|err| {
        ffi_error(
            FiberFfiStatus::InvalidArgument,
            format!("failed to allocate string: {err}"),
        )
    })?;
    unsafe {
        *out_string = string.into_raw();
    }
    Ok(())
}

pub(super) fn write_json_out(
    out_json: *mut *mut c_char,
    value: serde_json::Value,
) -> FfiCallResult<()> {
    let json = serde_json::to_string(&value).map_err(|err| {
        ffi_error(
            FiberFfiStatus::InvalidArgument,
            format!("failed to serialize json: {err}"),
        )
    })?;
    let json = CString::new(json).map_err(|err| {
        ffi_error(
            FiberFfiStatus::InvalidArgument,
            format!("failed to allocate json string: {err}"),
        )
    })?;
    unsafe {
        *out_json = json.into_raw();
    }
    Ok(())
}

pub(super) fn write_serializable_out<T: Serialize>(
    out_json: *mut *mut c_char,
    value: &T,
) -> FfiCallResult<()> {
    let json = serde_json::to_value(value).map_err(|err| {
        ffi_error(
            FiberFfiStatus::InvalidArgument,
            format!("failed to serialize json: {err}"),
        )
    })?;
    write_json_out(out_json, json)
}

pub(super) fn write_serializable_field_out<T: Serialize>(
    out_string: *mut *mut c_char,
    value: &T,
    field: &str,
) -> FfiCallResult<()> {
    let json = serde_json::to_value(value).map_err(|err| {
        ffi_error(
            FiberFfiStatus::InvalidArgument,
            format!("failed to serialize json: {err}"),
        )
    })?;
    let field_value = json.get(field).ok_or_else(|| {
        ffi_error(
            FiberFfiStatus::InvalidArgument,
            format!("serialized response is missing {field}"),
        )
    })?;
    let Some(field_value) = field_value.as_str() else {
        return Err(ffi_error(
            FiberFfiStatus::InvalidArgument,
            format!("serialized response field {field} is not a string"),
        ));
    };
    let string = CString::new(field_value).map_err(|err| {
        ffi_error(
            FiberFfiStatus::InvalidArgument,
            format!("failed to allocate string: {err}"),
        )
    })?;
    unsafe {
        *out_string = string.into_raw();
    }
    Ok(())
}

pub(super) struct FfiError {
    pub(super) status: FiberFfiStatus,
    pub(super) message: String,
}

impl From<native::Error> for FfiError {
    fn from(error: native::Error) -> Self {
        let status = match error.kind() {
            native::ErrorKind::InvalidArgument => FiberFfiStatus::InvalidArgument,
            native::ErrorKind::StartupFailed => FiberFfiStatus::StartupFailed,
            native::ErrorKind::AlreadyStopped => FiberFfiStatus::AlreadyStopped,
            native::ErrorKind::Panic => FiberFfiStatus::Panic,
            native::ErrorKind::NotReady => FiberFfiStatus::NotReady,
            native::ErrorKind::RpcFailed => FiberFfiStatus::RpcFailed,
        };
        ffi_error(status, error.message())
    }
}

pub(super) type FfiCallResult<T> = Result<T, FfiError>;

pub(super) fn ffi_boundary(f: impl FnOnce() -> FfiCallResult<FiberFfiStatus>) -> FiberFfiStatus {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(status)) => {
            clear_last_error();
            status
        }
        Ok(Err(err)) => {
            set_last_error(err.message);
            err.status
        }
        Err(_) => {
            set_last_error("fiber ffi call panicked");
            FiberFfiStatus::Panic
        }
    }
}

pub(super) fn ffi_error(status: FiberFfiStatus, message: impl Into<String>) -> FfiError {
    FfiError {
        status,
        message: sanitize_error_message(message.into()),
    }
}

fn set_last_error(message: impl Into<String>) {
    let message = sanitize_error_message(message.into());
    LAST_ERROR.with(|last_error| {
        *last_error.borrow_mut() = Some(message);
    });
}

fn clear_last_error() {
    LAST_ERROR.with(|last_error| {
        *last_error.borrow_mut() = None;
    });
}

pub(crate) fn sanitize_error_message(message: String) -> String {
    message.replace('\0', "\\0")
}
