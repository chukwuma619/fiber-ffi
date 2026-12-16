# C API Guide

The canonical C ABI header is [`crates/fiber-ffi/include/fiber_ffi.h`](../crates/fiber-ffi/include/fiber_ffi.h).

## Option Structs and Versioning

Option structs for channel, payment, and invoice operations carry explicit sizing and feature flags:

- Initialize with the provided `FIBER_*_OPTIONS_INIT` macro (or set `struct_size = sizeof(Fiber...Options)` and `flags = 0`).
- Optional scalar fields include a `has_*` `int32_t` flag next to the value; set `has_*` to `0` to use Fiber defaults, or `1` to supply the value.
- `u128` amounts use `FiberU128 { .low = ..., .high = ... }`.
- Small option sets (such as invoice currency and payment status filters) use `int32_t` constants rather than C enums so invalid values return `FIBER_FFI_STATUS_INVALID_ARGUMENT`.
- Complex CKB objects (`Script`, route hints, custom payment records) are passed as JSON sub-objects via dedicated `*_json` fields.

## Memory Ownership and Error Handling

- Every `out_json` / `out_address` / `out_channel_id` / `out_invoice_address` string allocated by the library must be freed once with `fiber_string_free`.
- On any non-`FIBER_FFI_STATUS_OK` return, call `fiber_last_error_message(buffer, buffer_len)` on the same thread to retrieve the error message (pass `NULL, 0` to query the required length).
- Every `FiberHandle *` returned by `fiber_start` must be released once with `fiber_stop`. Do not use the handle concurrently during or after `fiber_stop`.

## Callbacks and Thread Safety

- **Event callback (`FiberEventCallback`)**: Invoked from Fiber's runtime event task. Copy any needed JSON immediately and return quickly without blocking.
- **Prepare callback (`FiberCkbPrepareCallback`)**: Never invoked inline on the calling stack. With `disable-ckb-rpc`, it emits JSON progress updates (`status` = `initializing`, `wallet_birthday`, `connecting`, `syncing_headers`, `syncing_scripts`) followed by a terminal `ready` or `failed` status.
- Keep `user_data` alive until the terminal callback returns. Android and iOS bridges should marshal UI updates onto their main thread/looper.

## Readiness and Balance

- `fiber_ckb_readiness`: Returns current chain tip, indexed height, lag, acceptable lag, and an optional `wait_estimate` (`lower_seconds`, `upper_seconds`, `retry_after_seconds`, `confidence`: `low` / `measured` / `stalled`).
- `fiber_ckb_balance`: Queries base CKB Cells (`scope: "base_ckb_only"`) for the configured funding lock, excluding typed and non-empty-data Cells. Note that in-flight transactions may still reserve listed Cells.
- `fiber_open_channel`: Internally checks readiness and returns `FIBER_FFI_STATUS_NOT_READY` if the CKB tip is stale, the indexer tip is unavailable, or script scanning trails `operational_lag_tolerance`.
