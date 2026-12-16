//! Asynchronous embedded CKB Light Client preparation state machine.

use std::{
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc as std_mpsc, Mutex,
    },
    thread::{self, JoinHandle},
};

use serde_json::json;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::{abi, ckb_light_client, native};

use super::{
    config::parse_config_from_path,
    node::{prepare_local_ckb, run_fiber_node, PreparedCkbStart},
    panic_message,
    wallet::{
        read_legacy_history_start_block, read_wallet_birthday_height,
        select_earliest_history_start_block,
    },
    CkbPrepareCallback, EventCallback, StartupMessage,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CkbPreparationKey {
    config_path: String,
    database_prefix: Option<String>,
    config_contents_hash: String,
    funding_pubkey_hash: String,
    history_start_block: u64,
}

pub(crate) struct PreparedCkbWorker {
    id: u64,
    pub(crate) key: CkbPreparationKey,
    cancel_token: CancellationToken,
    pub(crate) start_tx: oneshot::Sender<PreparedCkbStartCommand>,
    pub(crate) thread: Option<JoinHandle<()>>,
}

struct CkbInUseGuard(CkbPreparationKey);

impl Drop for CkbInUseGuard {
    fn drop(&mut self) {
        clear_ckb_in_use(&self.0);
    }
}

enum CkbPreparationState {
    Idle,
    Preparing(PreparedCkbWorker),
    Ready(PreparedCkbWorker),
    InUse(CkbPreparationKey),
}

pub(crate) struct PreparedCkbStartCommand {
    pub(crate) callback: Option<EventCallback>,
    pub(crate) startup_tx: std_mpsc::Sender<StartupMessage>,
    pub(crate) stop_rx: oneshot::Receiver<()>,
}

static CKB_PREPARATION_STATE: Mutex<CkbPreparationState> = Mutex::new(CkbPreparationState::Idle);
static NEXT_CKB_PREPARATION_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) fn schedule_embedded_ckb_preparation(
    config_path: String,
    database_prefix: Option<String>,
    discovered_history_start_block: Option<u64>,
    callback: CkbPrepareCallback,
) -> native::Result<()> {
    let key = ckb_preparation_key_with_history_floor(
        config_path.clone(),
        database_prefix.clone(),
        discovered_history_start_block,
    )?;
    let mut state = CKB_PREPARATION_STATE.lock().map_err(|_| {
        native::Error::new(native::ErrorKind::Panic, "CKB preparation mutex poisoned")
    })?;

    match &*state {
        CkbPreparationState::Preparing(worker) => {
            let detail = if worker.key == key {
                "CKB preparation is already in progress"
            } else {
                "CKB preparation is already in progress for a different configuration"
            };
            return Err(native::Error::new(
                native::ErrorKind::InvalidArgument,
                detail,
            ));
        }
        CkbPreparationState::Ready(worker) => {
            if worker.key != key {
                return Err(native::Error::new(
                    native::ErrorKind::InvalidArgument,
                    "CKB is already prepared for a different configuration",
                ));
            }
            spawn_embedded_ckb_ready(callback)
                .map_err(|err| native::Error::new(native::ErrorKind::StartupFailed, err))?;
            return Ok(());
        }
        CkbPreparationState::InUse(active_key) => {
            let detail = if active_key == &key {
                "prepared CKB is already in use by Fiber"
            } else {
                "CKB is already in use by Fiber with a different configuration"
            };
            return Err(native::Error::new(
                native::ErrorKind::InvalidArgument,
                detail,
            ));
        }
        CkbPreparationState::Idle => {}
    }

    let id = NEXT_CKB_PREPARATION_ID.fetch_add(1, Ordering::Relaxed);
    let cancel_token = CancellationToken::new();
    let worker_cancel_token = cancel_token.clone();
    let (start_tx, start_rx) = oneshot::channel();
    let (begin_tx, begin_rx) = std_mpsc::sync_channel(0);
    let thread = thread::Builder::new()
        .name("fiber-ffi-prepare-ckb".to_string())
        .spawn(move || {
            if begin_rx.recv().is_err() {
                return;
            }
            run_embedded_ckb_preparation(
                id,
                config_path,
                database_prefix,
                discovered_history_start_block,
                callback,
                worker_cancel_token,
                start_rx,
            );
        })
        .map_err(|err| native::Error::new(native::ErrorKind::StartupFailed, err.to_string()))?;

    *state = CkbPreparationState::Preparing(PreparedCkbWorker {
        id,
        key,
        cancel_token,
        start_tx,
        thread: Some(thread),
    });
    drop(state);
    begin_tx.send(()).map_err(|_| {
        native::Error::new(
            native::ErrorKind::StartupFailed,
            "failed to start CKB preparation runtime",
        )
    })?;
    Ok(())
}

pub(crate) fn cancel_embedded_ckb_preparation() -> native::Result<()> {
    let mut state = CKB_PREPARATION_STATE.lock().map_err(|_| {
        native::Error::new(native::ErrorKind::Panic, "CKB preparation mutex poisoned")
    })?;
    let current = std::mem::replace(&mut *state, CkbPreparationState::Idle);
    match current {
        CkbPreparationState::Idle => Ok(()),
        CkbPreparationState::Preparing(mut worker) => {
            worker.cancel_token.cancel();
            drop(state);
            drop(worker.start_tx);
            if let Some(thread) = worker.thread.take() {
                let _ = thread.join();
            }
            Ok(())
        }
        CkbPreparationState::Ready(mut worker) => {
            drop(state);
            drop(worker.start_tx);
            if let Some(thread) = worker.thread.take() {
                let _ = thread.join();
            }
            Ok(())
        }
        CkbPreparationState::InUse(active_key) => {
            *state = CkbPreparationState::InUse(active_key);
            Err(native::Error::new(
                native::ErrorKind::InvalidArgument,
                "prepared CKB is already in use by Fiber; call stop instead",
            ))
        }
    }
}

fn run_embedded_ckb_preparation(
    id: u64,
    config_path: String,
    database_prefix: Option<String>,
    discovered_history_start_block: Option<u64>,
    callback: CkbPrepareCallback,
    cancel_token: CancellationToken,
    start_rx: oneshot::Receiver<PreparedCkbStartCommand>,
) {
    let completion_sent = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let completion_sent_in_runtime = completion_sent.clone();
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            clear_ckb_preparation(id);
            emit_ckb_prepare_failure(callback, format!("failed to create tokio runtime: {err}"));
            return;
        }
    };
    let runtime_handle = runtime.handle().clone();
    let callback_in_runtime = callback.clone();
    let result = catch_unwind(AssertUnwindSafe(|| {
        runtime.block_on(async move {
            let report_status =
                |status| emit_embedded_ckb_progress(callback_in_runtime.clone(), status);
            match prepare_local_ckb(
                &config_path,
                database_prefix.clone(),
                discovered_history_start_block,
                &report_status,
                cancel_token,
            )
            .await
            {
                Ok(local_ckb) => {
                    let resolved_key =
                        match ckb_preparation_key(config_path.clone(), database_prefix.clone()) {
                            Ok(key) => key,
                            Err(err) => {
                                clear_ckb_preparation(id);
                                local_ckb.shutdown().await;
                                completion_sent_in_runtime.store(true, Ordering::Release);
                                emit_ckb_prepare_failure(
                                    callback_in_runtime.clone(),
                                    err.message(),
                                );
                                return;
                            }
                        };
                    if !mark_ckb_preparation_ready(id, resolved_key.clone()) {
                        local_ckb.shutdown().await;
                        return;
                    }
                    completion_sent_in_runtime.store(true, Ordering::Release);
                    if let Err(err) = spawn_embedded_ckb_ready(callback_in_runtime.clone()) {
                        clear_ckb_preparation(id);
                        local_ckb.shutdown().await;
                        emit_ckb_prepare_failure(
                            callback_in_runtime.clone(),
                            format!("failed to dispatch CKB preparation callback: {err}"),
                        );
                        return;
                    }

                    match start_rx.await {
                        Ok(command) => {
                            let _in_use_guard = CkbInUseGuard(resolved_key);
                            run_fiber_node(
                                runtime_handle,
                                config_path,
                                database_prefix,
                                command.callback,
                                command.startup_tx,
                                command.stop_rx,
                                PreparedCkbStart {
                                    local_ckb: Some(local_ckb),
                                },
                            )
                            .await;
                        }
                        Err(_) => {
                            local_ckb.shutdown().await;
                            clear_ckb_preparation(id);
                        }
                    }
                }
                Err(err) => {
                    clear_ckb_preparation(id);
                    completion_sent_in_runtime.store(true, Ordering::Release);
                    emit_ckb_prepare_failure(callback_in_runtime.clone(), err);
                }
            }
        });
    }));

    if let Err(err) = result {
        clear_ckb_preparation(id);
        if !completion_sent.swap(true, Ordering::AcqRel) {
            emit_ckb_prepare_failure(
                callback,
                format!("CKB preparation runtime panicked: {}", panic_message(err)),
            );
        }
    }
}

fn mark_ckb_preparation_ready(id: u64, resolved_key: CkbPreparationKey) -> bool {
    let Ok(mut state) = CKB_PREPARATION_STATE.lock() else {
        return false;
    };
    let current = std::mem::replace(&mut *state, CkbPreparationState::Idle);
    match current {
        CkbPreparationState::Preparing(mut worker) if worker.id == id => {
            worker.key = resolved_key;
            *state = CkbPreparationState::Ready(worker);
            true
        }
        other => {
            *state = other;
            false
        }
    }
}

fn clear_ckb_preparation(id: u64) {
    let Ok(mut state) = CKB_PREPARATION_STATE.lock() else {
        return;
    };
    let should_clear = matches!(
        &*state,
        CkbPreparationState::Preparing(worker) | CkbPreparationState::Ready(worker)
            if worker.id == id
    );
    if should_clear {
        *state = CkbPreparationState::Idle;
    }
}

pub(crate) fn clear_ckb_in_use(key: &CkbPreparationKey) {
    let Ok(mut state) = CKB_PREPARATION_STATE.lock() else {
        return;
    };
    if matches!(&*state, CkbPreparationState::InUse(active_key) if active_key == key) {
        *state = CkbPreparationState::Idle;
    }
}

pub(crate) fn take_prepared_ckb_worker(
    key: CkbPreparationKey,
) -> native::Result<Option<PreparedCkbWorker>> {
    let mut state = CKB_PREPARATION_STATE.lock().map_err(|_| {
        native::Error::new(native::ErrorKind::Panic, "CKB preparation mutex poisoned")
    })?;
    let current = std::mem::replace(&mut *state, CkbPreparationState::Idle);
    match current {
        CkbPreparationState::Idle => Ok(None),
        CkbPreparationState::Preparing(worker) => {
            *state = CkbPreparationState::Preparing(worker);
            Err(native::Error::new(
                native::ErrorKind::StartupFailed,
                "CKB is still preparing; wait for the preparation callback before starting Fiber",
            ))
        }
        CkbPreparationState::Ready(worker) if worker.key == key => {
            *state = CkbPreparationState::InUse(key);
            Ok(Some(worker))
        }
        CkbPreparationState::Ready(worker) => {
            *state = CkbPreparationState::Ready(worker);
            Err(native::Error::new(
                native::ErrorKind::StartupFailed,
                "CKB was prepared with a different configuration, config_path, database_prefix, or funding key",
            ))
        }
        CkbPreparationState::InUse(active_key) => {
            *state = CkbPreparationState::InUse(active_key);
            Err(native::Error::new(
                native::ErrorKind::StartupFailed,
                "prepared CKB is already in use by Fiber",
            ))
        }
    }
}

pub(crate) fn ckb_preparation_key(
    config_path: String,
    database_prefix: Option<String>,
) -> native::Result<CkbPreparationKey> {
    ckb_preparation_key_with_history_floor(config_path, database_prefix, None)
}

fn ckb_preparation_key_with_history_floor(
    config_path: String,
    database_prefix: Option<String>,
    history_start_block_floor: Option<u64>,
) -> native::Result<CkbPreparationKey> {
    let config_contents = std::fs::read(&config_path).map_err(|err| {
        native::Error::new(
            native::ErrorKind::InvalidArgument,
            format!("failed to read config file {config_path}: {err}"),
        )
    })?;
    let parsed_config = parse_config_from_path(&config_path, database_prefix.clone())
        .map_err(|err| native::Error::new(native::ErrorKind::InvalidArgument, err))?;
    let ckb_config = parsed_config.fiber.ckb.as_ref().ok_or_else(|| {
        native::Error::new(
            native::ErrorKind::InvalidArgument,
            "service fiber requires service ckb to be enabled",
        )
    })?;
    let secret_key = ckb_config.read_secret_key().map_err(|err| {
        native::Error::new(
            native::ErrorKind::InvalidArgument,
            format!("failed to read the CKB funding key: {err}"),
        )
    })?;
    let funding_pubkey_hash = hex::encode(ckb_hash::blake2b_256(
        secret_key.public_key(secp256k1::SECP256K1).serialize(),
    ));
    let configured_height = parsed_config
        .light_client
        .history_start_block_is_explicit
        .then_some(parsed_config.light_client.history_start_block);
    let persisted_height =
        read_wallet_birthday_height(&parsed_config.light_client.wallet_birthday_path)
            .map_err(|err| native::Error::new(native::ErrorKind::InvalidArgument, err))?;
    let legacy_height = read_legacy_history_start_block(
        &parsed_config.light_client.legacy_history_start_block_path,
    )
    .map_err(|err| native::Error::new(native::ErrorKind::InvalidArgument, err))?;
    let history_start_block = select_earliest_history_start_block(
        configured_height,
        persisted_height,
        history_start_block_floor,
        legacy_height,
    );

    Ok(CkbPreparationKey {
        config_path,
        database_prefix,
        config_contents_hash: hex::encode(ckb_hash::blake2b_256(&config_contents)),
        funding_pubkey_hash,
        history_start_block,
    })
}

fn emit_embedded_ckb_ready(callback: CkbPrepareCallback) {
    emit_ckb_prepare_completion(
        callback,
        Ok(json!({
            "ready": true,
            "mode": "light_client",
            "skipped": false,
            "status": "ready",
        })),
    );
}

fn spawn_embedded_ckb_ready(callback: CkbPrepareCallback) -> std::result::Result<(), String> {
    thread::Builder::new()
        .name("fiber-ffi-prepare-ckb-callback".to_string())
        .spawn(move || emit_embedded_ckb_ready(callback))
        .map(|_| ())
        .map_err(|err| err.to_string())
}

fn emit_ckb_prepare_failure(callback: CkbPrepareCallback, error: impl Into<String>) {
    let error = abi::sanitize_error_message(error.into());
    emit_ckb_prepare_completion(
        callback,
        Err(native::Error::new(native::ErrorKind::StartupFailed, error)),
    );
}

fn emit_embedded_ckb_progress(
    callback: CkbPrepareCallback,
    status: ckb_light_client::CkbPrepareStatus,
) {
    let result = embedded_ckb_progress_result(status);
    emit_ckb_prepare_completion(callback, Ok(result));
}

fn embedded_ckb_progress_result(status: ckb_light_client::CkbPrepareStatus) -> serde_json::Value {
    use ckb_light_client::CkbPrepareStatus;

    match status {
        CkbPrepareStatus::Initializing => json!({
            "ready": false,
            "mode": "light_client",
            "status": "initializing",
        }),
        CkbPrepareStatus::WalletBirthday {
            address,
            history_start_block,
            source,
        } => json!({
            "ready": false,
            "mode": "light_client",
            "status": "wallet_birthday",
            "address": address,
            "history_start_block": history_start_block,
            "source": source,
        }),
        CkbPrepareStatus::Connecting {
            connected_peers,
            required_peers,
            tip_block_number,
            tip_is_current,
        } => json!({
            "ready": false,
            "mode": "light_client",
            "status": "connecting",
            "connected_peers": connected_peers,
            "required_peers": required_peers,
            "tip_block_number": tip_block_number,
            "tip_is_current": tip_is_current,
        }),
        CkbPrepareStatus::SyncingHeaders {
            connected_peers,
            required_peers,
            tip_block_number,
            tip_is_current,
        } => json!({
            "ready": false,
            "mode": "light_client",
            "status": "syncing_headers",
            "connected_peers": connected_peers,
            "required_peers": required_peers,
            "tip_block_number": tip_block_number,
            "tip_is_current": tip_is_current,
        }),
        CkbPrepareStatus::SyncingScripts {
            tip_block_number,
            slowest_script_block_number,
            script_count,
        } => json!({
            "ready": false,
            "mode": "light_client",
            "status": "syncing_scripts",
            "tip_block_number": tip_block_number,
            "slowest_script_block_number": slowest_script_block_number,
            "script_count": script_count,
        }),
    }
}

fn emit_ckb_prepare_completion(callback: CkbPrepareCallback, result: native::CkbPreparationResult) {
    callback(result);
}

#[cfg(test)]
mod embedded_prepare_tests {
    use super::*;
    use ckb_light_client::CkbPrepareStatus;

    #[test]
    fn prepare_progress_exposes_distinct_light_client_statuses() {
        let initializing = embedded_ckb_progress_result(CkbPrepareStatus::Initializing);
        assert_eq!(initializing["status"], "initializing");
        assert_eq!(initializing["ready"], false);

        let birthday = embedded_ckb_progress_result(CkbPrepareStatus::WalletBirthday {
            address: "ckt1example".to_string(),
            history_start_block: 900,
            source: "external_discovery".to_string(),
        });
        assert_eq!(birthday["status"], "wallet_birthday");
        assert_eq!(birthday["history_start_block"], 900);
        assert_eq!(birthday["source"], "external_discovery");

        let connecting = embedded_ckb_progress_result(CkbPrepareStatus::Connecting {
            connected_peers: 1,
            required_peers: 2,
            tip_block_number: 42,
            tip_is_current: false,
        });
        assert_eq!(connecting["status"], "connecting");
        assert_eq!(connecting["connected_peers"], 1);
        assert_eq!(connecting["required_peers"], 2);

        let syncing_headers = embedded_ckb_progress_result(CkbPrepareStatus::SyncingHeaders {
            connected_peers: 2,
            required_peers: 2,
            tip_block_number: 43,
            tip_is_current: false,
        });
        assert_eq!(syncing_headers["status"], "syncing_headers");
        assert_eq!(syncing_headers["tip_block_number"], 43);

        let syncing_scripts = embedded_ckb_progress_result(CkbPrepareStatus::SyncingScripts {
            tip_block_number: 50,
            slowest_script_block_number: 47,
            script_count: 3,
        });
        assert_eq!(syncing_scripts["status"], "syncing_scripts");
        assert_eq!(syncing_scripts["slowest_script_block_number"], 47);
        assert_eq!(syncing_scripts["script_count"], 3);
    }

    static CKB_PREPARATION_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn cancel_prepare_ckb_succeeds_when_idle() {
        let _test_guard = CKB_PREPARATION_TEST_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        native::cancel_prepare_ckb().unwrap();
    }

    #[test]
    fn ckb_in_use_guard_clears_in_use_state_on_panic_unwind() {
        let _test_guard = CKB_PREPARATION_TEST_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let key = CkbPreparationKey {
            config_path: "test-guard.yml".to_string(),
            database_prefix: None,
            config_contents_hash: "0x0".to_string(),
            funding_pubkey_hash: "0x1".to_string(),
            history_start_block: 0,
        };
        {
            let mut state = CKB_PREPARATION_STATE.lock().unwrap();
            *state = CkbPreparationState::InUse(key.clone());
        }
        let result = std::panic::catch_unwind(|| {
            let _guard = CkbInUseGuard(key.clone());
            panic!("simulated runtime panic");
        });
        assert!(result.is_err());
        let state = CKB_PREPARATION_STATE.lock().unwrap();
        assert!(matches!(&*state, CkbPreparationState::Idle));
    }
}
