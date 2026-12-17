//! Fiber runtime spawning, actor lifecycle, and internal RPC dispatch.

#[cfg(feature = "watchtower")]
use std::time::Duration;
use std::{
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{mpsc as std_mpsc, Arc},
    thread::{self, JoinHandle},
};

#[cfg(feature = "watchtower")]
use fnn::watchtower::{
    WatchtowerActor, WatchtowerMessage, DEFAULT_WATCHTOWER_CHECK_INTERVAL_SECONDS,
};
use fnn::{
    actors::RootActor,
    ckb::{
        client::CkbRpcClient,
        contracts::{try_init_contracts_context, TypeIDResolver},
        CkbChainActor, CkbConfig,
    },
    fiber::{
        graph::NetworkGraph, network::init_chain_hash, NetworkActorMessage, PublicNetworkCommand,
    },
    rpc::{
        channel::ChannelRpcServer as _,
        invoice::InvoiceRpcServer as _,
        payment::PaymentRpcServer as _,
        server::{start_rpc, RpcConfig},
    },
    start_network,
    store::actor::{StoreActor, StoreActorInitializationParameter},
    FiberConfig,
};
use ractor::{Actor, ActorRef};
use tentacle::utils::TransportType;
use tokio::runtime::Handle as TokioHandle;
use tokio::sync::{mpsc, oneshot, RwLock};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::{debug, info, trace};

#[cfg(feature = "disable-ckb-rpc")]
use crate::ckb_light_client;
use crate::native;

#[cfg(feature = "watchtower")]
use super::forward_event_to_actor;
use super::{
    config::parse_config_with_genesis, emit_event, ffi_confirm, ffi_progress, panic_message,
    EventCallback, FiberHandle, StartupMessage, CHAIN_HASH_STATE,
};
#[cfg(feature = "disable-ckb-rpc")]
use super::{config::required_light_client_dependencies, wallet::resolve_wallet_birthday};

struct RunningNode {
    root_actor: ActorRef<String>,
    root_token: CancellationToken,
    root_tracker: TaskTracker,
    network_actor: ActorRef<NetworkActorMessage>,
    store: fnn::store::Store,
    fiber_config: FiberConfig,
    ckb_config: CkbConfig,
    rpc_stop_tx: Option<oneshot::Sender<()>>,
    #[cfg(feature = "disable-ckb-rpc")]
    local_ckb: Option<ckb_light_client::LocalCkbNodeHandle>,
}

#[derive(Default)]
pub(crate) struct PreparedCkbStart {
    #[cfg(feature = "disable-ckb-rpc")]
    pub(crate) local_ckb: Option<ckb_light_client::LocalCkbNodeHandle>,
}

pub(crate) enum ConnectPeerCommand {
    Address {
        address: fnn::fiber_types::Multiaddr,
        save: bool,
    },
    Pubkey {
        pubkey: fnn::fiber_types::Pubkey,
        addr_type: Option<TransportType>,
    },
}

pub(crate) fn spawn_fiber_runtime(
    config_path: String,
    database_prefix: Option<String>,
    callback: Option<EventCallback>,
    startup_tx: std_mpsc::Sender<StartupMessage>,
    stop_rx: oneshot::Receiver<()>,
) -> native::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name("fiber-ffi-runtime".to_string())
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(err) => {
                    let _ = startup_tx.send(StartupMessage::Failed(format!(
                        "failed to create tokio runtime: {err}"
                    )));
                    return;
                }
            };

            let runtime_handle = runtime.handle().clone();
            let startup_tx_for_panic = startup_tx.clone();
            let startup_result = catch_unwind(AssertUnwindSafe(|| {
                runtime.block_on(run_fiber_node(
                    runtime_handle,
                    config_path,
                    database_prefix,
                    callback,
                    startup_tx,
                    stop_rx,
                    PreparedCkbStart::default(),
                ));
            }));
            if let Err(err) = startup_result {
                let _ = startup_tx_for_panic.send(StartupMessage::Failed(format!(
                    "runtime thread panicked during startup: {}",
                    panic_message(err)
                )));
            }
        })
        .map_err(|err| native::Error::new(native::ErrorKind::StartupFailed, err.to_string()))
}

pub(crate) async fn run_fiber_node(
    runtime_handle: TokioHandle,
    config_path: String,
    database_prefix: Option<String>,
    callback: Option<EventCallback>,
    startup_tx: std_mpsc::Sender<StartupMessage>,
    stop_rx: oneshot::Receiver<()>,
    prepared_ckb: PreparedCkbStart,
) {
    match start_node(config_path, database_prefix, callback, prepared_ckb).await {
        Ok(node) => {
            let network_actor = node.network_actor.clone();
            let store = node.store.clone();
            let fiber_config = node.fiber_config.clone();
            let ckb_config = node.ckb_config.clone();
            #[cfg(feature = "disable-ckb-rpc")]
            let ckb_monitor = node
                .local_ckb
                .as_ref()
                .map(ckb_light_client::LocalCkbNodeHandle::monitor);
            let _ = startup_tx.send(StartupMessage::Started {
                runtime_handle,
                network_actor,
                store,
                fiber_config: Box::new(fiber_config),
                ckb_config: Box::new(ckb_config),
                #[cfg(feature = "disable-ckb-rpc")]
                ckb_monitor,
            });
            stop_node_on_signal(node, stop_rx).await;
        }
        Err(err) => {
            let _ = startup_tx.send(StartupMessage::Failed(err));
        }
    }
}

#[cfg(feature = "disable-ckb-rpc")]
pub(crate) async fn prepare_local_ckb(
    config_path: &str,
    database_prefix: Option<String>,
    discovered_history_start_block: Option<u64>,
    status_reporter: ckb_light_client::CkbPrepareStatusReporter<'_>,
    cancel_token: CancellationToken,
) -> std::result::Result<ckb_light_client::LocalCkbNodeHandle, String> {
    status_reporter(ckb_light_client::CkbPrepareStatus::Initializing);
    let (mut parsed_config, genesis_block) =
        parse_config_with_genesis(config_path, database_prefix)?;
    resolve_wallet_birthday(
        &mut parsed_config,
        &genesis_block,
        discovered_history_start_block,
        status_reporter,
    )?;
    parsed_config.light_client.log_summary();

    let light_client_config = parsed_config.light_client;
    let config = parsed_config.fiber;
    let fiber_config = config
        .fiber
        .as_ref()
        .ok_or_else(|| "fiber service must be enabled in config services".to_string())?;
    let ckb_config = config
        .ckb
        .as_ref()
        .ok_or_else(|| "service fiber requires service ckb to be enabled".to_string())?;
    start_embedded_ckb(
        light_client_config,
        fiber_config,
        ckb_config,
        &genesis_block,
        Some(status_reporter),
        cancel_token,
    )
    .await
}

#[cfg(feature = "disable-ckb-rpc")]
async fn start_embedded_ckb(
    config: ckb_light_client::config::LocalLightClientConfig,
    fiber_config: &FiberConfig,
    ckb_config: &CkbConfig,
    genesis_block: &ckb_types::core::BlockView,
    status_reporter: Option<ckb_light_client::CkbPrepareStatusReporter<'_>>,
    cancel_token: CancellationToken,
) -> std::result::Result<ckb_light_client::LocalCkbNodeHandle, String> {
    let (required_scripts, pinned_cell_deps) = required_light_client_dependencies(
        fiber_config,
        ckb_config,
        genesis_block,
        config.history_start_block,
        config.trust_pinned_cell_deps,
    )?;
    ckb_light_client::LocalCkbNodeHandle::start(
        config,
        required_scripts,
        pinned_cell_deps,
        status_reporter,
        cancel_token,
    )
    .await
}

async fn start_node(
    config_path: String,
    database_prefix: Option<String>,
    callback: Option<EventCallback>,
    prepared_ckb: PreparedCkbStart,
) -> std::result::Result<RunningNode, String> {
    info!(
        "Starting node with git version {} ({})",
        fnn::get_git_version(),
        fnn::get_git_commit_info()
    );

    let (parsed_config, genesis_block) = parse_config_with_genesis(&config_path, database_prefix)?;
    #[cfg(feature = "disable-ckb-rpc")]
    let mut parsed_config = parsed_config;
    #[cfg(feature = "disable-ckb-rpc")]
    resolve_wallet_birthday(&mut parsed_config, &genesis_block, None, &|_| {})?;
    #[cfg(feature = "disable-ckb-rpc")]
    parsed_config.light_client.log_summary();
    #[cfg(feature = "disable-ckb-rpc")]
    let light_client_config = parsed_config.light_client.clone();
    let config = parsed_config.fiber;
    let rpc_config = config.rpc.clone();
    let fiber_config = config
        .fiber
        .clone()
        .ok_or_else(|| "fiber service must be enabled in config services".to_string())?;
    let ckb_config = config
        .ckb
        .clone()
        .ok_or_else(|| "service fiber requires service ckb to be enabled".to_string())?;

    #[cfg(feature = "disable-ckb-rpc")]
    {
        let (ckb_config, local_ckb) = if let Some(local_ckb) = prepared_ckb.local_ckb {
            let mut ckb_config = ckb_config;
            ckb_config.rpc_url = local_ckb.rpc_url().to_string();
            info!(
                rpc_url = %ckb_config.rpc_url,
                "reusing prepared embedded CKB Light Client gateway"
            );
            (ckb_config, Some(local_ckb))
        } else {
            let mut ckb_config = ckb_config;
            let local_ckb = start_embedded_ckb(
                light_client_config,
                &fiber_config,
                &ckb_config,
                &genesis_block,
                None,
                CancellationToken::new(),
            )
            .await?;
            ckb_config.rpc_url = local_ckb.rpc_url().to_string();
            info!(
                rpc_url = %ckb_config.rpc_url,
                "redirected Fiber CKB RPC to the embedded Light Client gateway"
            );
            (ckb_config, Some(local_ckb))
        };

        match start_node_with_ckb(
            ckb_config,
            fiber_config,
            rpc_config,
            genesis_block,
            callback,
        )
        .await
        {
            Ok(mut node) => {
                node.local_ckb = local_ckb;
                Ok(node)
            }
            Err(err) => {
                if let Some(local_ckb) = local_ckb {
                    local_ckb.shutdown().await;
                }
                Err(err)
            }
        }
    }

    #[cfg(not(feature = "disable-ckb-rpc"))]
    {
        let _ = prepared_ckb;
        start_node_with_ckb(
            ckb_config,
            fiber_config,
            rpc_config,
            genesis_block,
            callback,
        )
        .await
    }
}

async fn start_node_with_ckb(
    ckb_config: CkbConfig,
    fiber_config: FiberConfig,
    rpc_config: Option<RpcConfig>,
    genesis_block: ckb_types::core::BlockView,
    callback: Option<EventCallback>,
) -> std::result::Result<RunningNode, String> {
    super::watchtower::validate_watchtower_config(&fiber_config)?;
    let mut watchtower_forwarder = fiber_config
        .standalone_watchtower_rpc_url
        .as_deref()
        .map(|url| {
            super::watchtower::WatchtowerForwarder::new_http(
                url,
                fiber_config.standalone_watchtower_token.as_deref(),
                fiber_config.base_dir(),
            )
        })
        .transpose()?;

    let store = fnn::store::open_store_with_migration(
        fiber_config.store_path(),
        fiber_config.store_sync_writes(),
        fiber_config.store_channel_cache_capacity(),
        Box::new(ffi_confirm),
        Box::new(ffi_progress),
    )
    .map_err(|err| err.to_string())?;

    let root_tracker = TaskTracker::new();
    let root_token = CancellationToken::new();
    let root_actor = RootActor::start(root_tracker.clone(), root_token.clone()).await;

    let store_actor = Actor::spawn_linked(
        Some("store_actor".to_string()),
        StoreActor::new(),
        StoreActorInitializationParameter {
            store: store.clone(),
            backup_path: fiber_config.base_dir().join("backups"),
            ckb_key_path: ckb_config.base_dir().join("key"),
            fiber_key_path: fiber_config.base_dir().join("sk"),
            tenant_store_root: None,
            backup_interval_hours: 24,
        },
        root_actor.get_cell(),
    )
    .await
    .map_err(|err| format!("failed to start store actor: {err}"))?
    .0;

    let chain_hash = genesis_block.hash().into();
    let chain_hash_label = format!("{chain_hash:?}");
    {
        let mut initialized_chain_hash = CHAIN_HASH_STATE
            .lock()
            .map_err(|_| "chain hash state mutex poisoned".to_string())?;
        match initialized_chain_hash.as_ref() {
            Some(existing_chain_hash) if existing_chain_hash != &chain_hash_label => {
                return Err(
                    "cannot restart fiber with a different chain hash in the same process"
                        .to_string(),
                );
            }
            Some(_) => {}
            None => {
                init_chain_hash(chain_hash);
                *initialized_chain_hash = Some(chain_hash_label);
            }
        }
    }
    let type_id_resolver = TypeIDResolver::new(ckb_config.rpc_url.clone());
    try_init_contracts_context(
        genesis_block,
        fiber_config.scripts.clone(),
        ckb_config.udt_whitelist.clone().unwrap_or_default(),
        Some(type_id_resolver),
    )
    .await
    .map_err(|err| format!("failed to init contracts context: {err}"))?;

    let ckb_chain_actor = Actor::spawn_linked(
        Some("ckb".to_string()),
        CkbChainActor {},
        ckb_config.clone(),
        root_actor.get_cell(),
    )
    .await
    .map_err(|err| format!("failed to start ckb actor: {err}"))?
    .0;
    #[cfg(debug_assertions)]
    let ckb_chain_actor_for_rpc = ckb_chain_actor.clone();

    const CHANNEL_SIZE: usize = 4000;
    let (event_sender, mut event_receiver) = mpsc::channel(CHANNEL_SIZE);
    let node_public_key = fiber_config.public_key();
    let network_graph = std::sync::Arc::new(RwLock::new(NetworkGraph::new(
        store.clone(),
        fnn::fiber::types::pubkey_from_tentacle(node_public_key),
        fiber_config.announce_private_addr(),
    )));
    let network_graph_for_rpc = Arc::clone(&network_graph);
    let default_shutdown_script = ckb_config
        .get_default_funding_lock_script()
        .map_err(|err| format!("failed to get default funding lock script: {err}"))?;

    let signing_events = fnn::signing::SigningEvents::default();
    let chain_client = CkbRpcClient::new(&ckb_config);
    let store_actor_for_rpc = store_actor.clone();
    let network_actor = start_network(
        signing_events.channels(None),
        fiber_config.clone(),
        chain_client,
        ckb_chain_actor,
        event_sender,
        root_tracker.clone(),
        root_actor.get_cell(),
        store.clone(),
        Some(store_actor),
        network_graph,
        default_shutdown_script,
    )
    .await;
    let ckb_config_for_handle = ckb_config.clone();

    #[cfg(feature = "watchtower")]
    let watchtower_actor = if fiber_config.disable_built_in_watchtower.unwrap_or_default() {
        None
    } else {
        let actor = Actor::spawn_linked(
            Some("watchtower".to_string()),
            WatchtowerActor::new(store.clone()).with_signing_events(signing_events.clone()),
            ckb_config,
            root_actor.get_cell(),
        )
        .await
        .map_err(|err| format!("failed to start watchtower actor: {err}"))?
        .0;
        actor.send_interval(
            Duration::from_secs(
                fiber_config
                    .watchtower_check_interval_seconds
                    .unwrap_or(DEFAULT_WATCHTOWER_CHECK_INTERVAL_SECONDS),
            ),
            || WatchtowerMessage::PeriodicCheck,
        );
        Some(actor)
    };

    #[cfg(debug_assertions)]
    let rpc_dev_module_commitment_txs = rpc_config.as_ref().and_then(|rpc_config| {
        rpc_config
            .is_module_enabled("dev")
            .then(|| Arc::new(RwLock::new(std::collections::HashMap::new())))
    });
    let rpc_stop_tx = match rpc_config {
        Some(rpc_config) => {
            let rpc_server = start_rpc(
                rpc_config,
                Some(ckb_config_for_handle.clone()),
                Some(fiber_config.clone()),
                Some(network_actor.clone()),
                None,
                None,
                store.clone(),
                Some(store_actor_for_rpc),
                Some(network_graph_for_rpc),
                root_actor.get_cell(),
                None,
                signing_events,
                #[cfg(debug_assertions)]
                Some(ckb_chain_actor_for_rpc),
                #[cfg(debug_assertions)]
                rpc_dev_module_commitment_txs,
            )
            .await
            .map_err(|err| format!("rpc server failed to start: {err}"))?;
            info!(rpc_addr = %rpc_server.http_address, "Fiber RPC server started");

            let (rpc_stop_tx, rpc_stop_rx) = oneshot::channel();
            root_tracker.spawn(async move {
                let _ = rpc_stop_rx.await;
                if let Err(err) = rpc_server.handle.stop() {
                    tracing::warn!(error = %err, "failed to stop Fiber RPC server");
                }
                rpc_server.handle.stopped().await;
                debug!("Fiber RPC server stopped");
            });
            Some(rpc_stop_tx)
        }
        None => None,
    };

    let event_loop_token = root_token.clone();
    root_tracker.spawn(async move {
        if let Some(forwarder) = watchtower_forwarder.as_mut() {
            if forwarder.has_pending() {
                forwarder.flush().await;
            }
        }
        let mut retry_interval =
            tokio::time::interval(super::watchtower::WATCHTOWER_RETRY_INTERVAL);
        retry_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        retry_interval.tick().await;

        loop {
            let has_pending = watchtower_forwarder
                .as_ref()
                .is_some_and(super::watchtower::WatchtowerForwarder::has_pending);
            tokio::select! {
                maybe_event = event_receiver.recv() => {
                    let Some(event) = maybe_event else {
                        break;
                    };
                    emit_event(callback.as_ref(), &event);
                    if let Some(forwarder) = watchtower_forwarder.as_mut() {
                        forwarder.handle_event(&event).await;
                    }
                    #[cfg(feature = "watchtower")]
                    if let Some(watchtower_actor) = watchtower_actor.as_ref() {
                        forward_event_to_actor(event, watchtower_actor);
                    }
                }
                _ = retry_interval.tick(), if has_pending => {
                    if let Some(forwarder) = watchtower_forwarder.as_mut() {
                        forwarder.flush().await;
                    }
                }
                _ = event_loop_token.cancelled() => {
                    break;
                }
            }
        }
        trace!("fiber ffi event loop stopped");
    });

    Ok(RunningNode {
        root_actor,
        root_token,
        root_tracker,
        network_actor,
        store,
        fiber_config,
        ckb_config: ckb_config_for_handle,
        rpc_stop_tx,
        #[cfg(feature = "disable-ckb-rpc")]
        local_ckb: None,
    })
}

async fn stop_node_on_signal(node: RunningNode, stop_rx: oneshot::Receiver<()>) {
    let _ = stop_rx.await;
    if let Some(rpc_stop_tx) = node.rpc_stop_tx {
        let _ = rpc_stop_tx.send(());
    }
    node.root_token.cancel();
    node.root_actor
        .stop(Some("fiber_stop requested".to_string()));
    node.root_tracker.close();
    node.root_tracker.wait().await;
    #[cfg(feature = "disable-ckb-rpc")]
    if let Some(local_ckb) = node.local_ckb {
        local_ckb.shutdown().await;
    }
    debug!("fiber ffi runtime stopped");
}

pub(crate) async fn call_node_info(
    actor: ActorRef<NetworkActorMessage>,
) -> std::result::Result<fnn::fiber::network::NodeInfoResponse, String> {
    let message =
        |reply| NetworkActorMessage::new_command(PublicNetworkCommand::NodeInfo((), reply));
    match ractor::call!(actor, message) {
        Ok(result) => result,
        Err(err) => Err(err.to_string()),
    }
}

pub(crate) async fn call_list_peers(
    actor: ActorRef<NetworkActorMessage>,
) -> std::result::Result<Vec<fnn::fiber::network::PeerInfo>, String> {
    let message =
        |reply| NetworkActorMessage::new_command(PublicNetworkCommand::ListPeers((), reply));
    match ractor::call!(actor, message) {
        Ok(result) => result,
        Err(err) => Err(err.to_string()),
    }
}

pub(crate) async fn call_connect_peer(
    actor: ActorRef<NetworkActorMessage>,
    command: ConnectPeerCommand,
) -> std::result::Result<(), String> {
    match command {
        ConnectPeerCommand::Address { address, save } => {
            let message = |reply| {
                NetworkActorMessage::new_command(PublicNetworkCommand::ConnectPeer(
                    address,
                    save,
                    fnn::fiber::network::PeerConnectSource::Manual,
                    Some(reply),
                ))
            };
            match ractor::call!(actor, message) {
                Ok(result) => result,
                Err(err) => Err(err.to_string()),
            }
        }
        ConnectPeerCommand::Pubkey { pubkey, addr_type } => {
            let message = |reply| {
                NetworkActorMessage::new_command(PublicNetworkCommand::ConnectPeerWithPubkey(
                    pubkey,
                    addr_type,
                    fnn::fiber::network::PeerConnectSource::Manual,
                    reply,
                ))
            };
            match ractor::call!(actor, message) {
                Ok(result) => result,
                Err(err) => Err(err.to_string()),
            }
        }
    }
}

pub(crate) async fn call_disconnect_peer(
    actor: ActorRef<NetworkActorMessage>,
    pubkey: fnn::fiber_types::Pubkey,
) -> std::result::Result<(), String> {
    let message = |reply| {
        NetworkActorMessage::new_command(PublicNetworkCommand::DisconnectPeer(
            pubkey,
            fnn::fiber::network::PeerDisconnectReason::Requested,
            Some(reply),
        ))
    };
    match ractor::call!(actor, message) {
        Ok(result) => result,
        Err(err) => Err(err.to_string()),
    }
}

pub(crate) async fn call_open_channel(
    handle: &FiberHandle,
    params: fnn::rpc::channel::OpenChannelParams,
) -> native::Result<fnn::rpc::channel::OpenChannelResult> {
    channel_rpc(handle)
        .open_channel(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_accept_channel(
    handle: &FiberHandle,
    params: fnn::rpc::channel::AcceptChannelParams,
) -> native::Result<fnn::rpc::channel::AcceptChannelResult> {
    channel_rpc(handle)
        .accept_channel(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_abandon_channel(
    handle: &FiberHandle,
    params: fnn::rpc::channel::AbandonChannelParams,
) -> native::Result<()> {
    channel_rpc(handle)
        .abandon_channel(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_list_channels(
    handle: &FiberHandle,
    params: fnn::rpc::channel::ListChannelsParams,
) -> native::Result<fnn::rpc::channel::ListChannelsResult> {
    channel_rpc(handle)
        .list_channels(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_shutdown_channel(
    handle: &FiberHandle,
    params: fnn::rpc::channel::ShutdownChannelParams,
) -> native::Result<()> {
    channel_rpc(handle)
        .shutdown_channel(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_update_channel(
    handle: &FiberHandle,
    params: fnn::rpc::channel::UpdateChannelParams,
) -> native::Result<()> {
    channel_rpc(handle)
        .update_channel(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_open_channel_with_external_funding(
    handle: &FiberHandle,
    params: fnn::rpc::channel::OpenChannelWithExternalFundingParams,
) -> native::Result<fnn::rpc::channel::OpenChannelWithExternalFundingResult> {
    channel_rpc(handle)
        .open_channel_with_external_funding(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_submit_signed_funding_tx(
    handle: &FiberHandle,
    params: fnn::rpc::channel::SubmitSignedFundingTxParams,
) -> native::Result<fnn::rpc::channel::SubmitSignedFundingTxResult> {
    channel_rpc(handle)
        .submit_signed_funding_tx(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_send_payment(
    handle: &FiberHandle,
    params: fnn::rpc::payment::SendPaymentCommandParams,
) -> native::Result<fnn::rpc::payment::GetPaymentCommandResult> {
    payment_rpc(handle)
        .send_payment(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_get_payment(
    handle: &FiberHandle,
    params: fnn::rpc::payment::GetPaymentCommandParams,
) -> native::Result<fnn::rpc::payment::GetPaymentCommandResult> {
    payment_rpc(handle)
        .get_payment(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_list_payments(
    handle: &FiberHandle,
    params: fnn::rpc::payment::ListPaymentsParams,
) -> native::Result<fnn::rpc::payment::ListPaymentsResult> {
    payment_rpc(handle)
        .list_payments(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_build_router(
    handle: &FiberHandle,
    params: fnn::rpc::payment::BuildRouterParams,
) -> native::Result<fnn::rpc::payment::BuildPaymentRouterResult> {
    payment_rpc(handle)
        .build_router(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_send_payment_with_router(
    handle: &FiberHandle,
    params: fnn::rpc::payment::SendPaymentWithRouterParams,
) -> native::Result<fnn::rpc::payment::GetPaymentCommandResult> {
    payment_rpc(handle)
        .send_payment_with_router(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_new_invoice(
    handle: &FiberHandle,
    params: fnn::rpc::invoice::NewInvoiceParams,
) -> native::Result<fnn::rpc::invoice::InvoiceResult> {
    invoice_rpc(handle)
        .new_invoice(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_parse_invoice(
    handle: &FiberHandle,
    params: fnn::rpc::invoice::ParseInvoiceParams,
) -> native::Result<fnn::rpc::invoice::ParseInvoiceResult> {
    invoice_rpc(handle)
        .parse_invoice(params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_get_invoice(
    handle: &FiberHandle,
    params: fnn::rpc::invoice::GetInvoiceParams,
) -> native::Result<fnn::rpc::invoice::GetInvoiceResult> {
    invoice_rpc(handle)
        .get_invoice(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_cancel_invoice(
    handle: &FiberHandle,
    params: fnn::rpc::invoice::InvoiceParams,
) -> native::Result<fnn::rpc::invoice::GetInvoiceResult> {
    invoice_rpc(handle)
        .cancel_invoice(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

pub(crate) async fn call_settle_invoice(
    handle: &FiberHandle,
    params: fnn::rpc::invoice::SettleInvoiceParams,
) -> native::Result<fnn::rpc::invoice::SettleInvoiceResult> {
    invoice_rpc(handle)
        .settle_invoice(&http::Extensions::new(), params)
        .await
        .map_err(rpc_native_error)
}

fn channel_rpc(handle: &FiberHandle) -> fnn::rpc::channel::ChannelRpcServerImpl<fnn::store::Store> {
    fnn::rpc::channel::ChannelRpcServerImpl::new(handle.network_actor.clone(), handle.store.clone())
}

fn payment_rpc(handle: &FiberHandle) -> fnn::rpc::payment::PaymentRpcServerImpl<fnn::store::Store> {
    fnn::rpc::payment::PaymentRpcServerImpl::new(handle.network_actor.clone(), handle.store.clone())
}

fn invoice_rpc(handle: &FiberHandle) -> fnn::rpc::invoice::InvoiceRpcServerImpl<fnn::store::Store> {
    fnn::rpc::invoice::InvoiceRpcServerImpl::new(
        handle.store.clone(),
        Some(handle.network_actor.clone()),
        Some(handle.fiber_config.clone()),
    )
}

fn rpc_native_error(err: impl std::fmt::Display) -> native::Error {
    native::Error::new(native::ErrorKind::RpcFailed, err.to_string())
}
