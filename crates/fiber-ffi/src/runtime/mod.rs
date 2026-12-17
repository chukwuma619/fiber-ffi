//! Internal Fiber node runtime, configuration, wallet helpers, and CKB preparation.

pub(crate) mod config;
pub(crate) mod node;
#[cfg(feature = "disable-ckb-rpc")]
pub(crate) mod prepare;
pub(crate) mod wallet;
pub(crate) mod watchtower;

use std::{
    fs::OpenOptions,
    sync::{Arc, Mutex, Once},
    thread::JoinHandle,
};

use fnn::{
    ckb::CkbConfig,
    fiber::NetworkActorMessage,
    {FiberConfig, NetworkServiceEvent},
};
use ractor::ActorRef;
use serde_json::json;
use tokio::runtime::Handle as TokioHandle;
use tokio::sync::oneshot;
use tracing::debug;
use tracing_subscriber::EnvFilter;

#[cfg(feature = "watchtower")]
use fnn::watchtower::WatchtowerMessage;

#[cfg(feature = "disable-ckb-rpc")]
use crate::{ckb_light_client, native};

pub use wallet::{CkbBalance, CkbReadiness, CkbWaitEstimate};

pub(crate) type EventCallback = Arc<dyn Fn(&NetworkServiceEvent) + Send + Sync + 'static>;
#[cfg(feature = "disable-ckb-rpc")]
pub(crate) type CkbPrepareCallback = native::CkbPreparationHandler;

pub struct FiberHandle {
    pub(crate) stop_tx: Mutex<Option<oneshot::Sender<()>>>,
    pub(crate) thread: Mutex<Option<JoinHandle<()>>>,
    pub(crate) runtime_handle: TokioHandle,
    pub(crate) network_actor: ActorRef<NetworkActorMessage>,
    pub(crate) store: fnn::store::Store,
    pub(crate) fiber_config: FiberConfig,
    pub(crate) ckb_config: CkbConfig,
    #[cfg(feature = "disable-ckb-rpc")]
    pub(crate) ckb_monitor: Option<ckb_light_client::LocalCkbMonitor>,
    pub(crate) ckb_sync_estimator: Mutex<wallet::CkbSyncEstimator>,
}

pub(crate) enum StartupMessage {
    Started {
        runtime_handle: TokioHandle,
        network_actor: ActorRef<NetworkActorMessage>,
        store: fnn::store::Store,
        fiber_config: Box<FiberConfig>,
        ckb_config: Box<CkbConfig>,
        #[cfg(feature = "disable-ckb-rpc")]
        ckb_monitor: Option<ckb_light_client::LocalCkbMonitor>,
    },
    Failed(String),
}

static INIT_LOGGING: Once = Once::new();
static CHAIN_HASH_STATE: Mutex<Option<String>> = Mutex::new(None);

pub(crate) fn init_logging(log_level: &str) {
    let filter = EnvFilter::try_new(log_level).unwrap_or_else(|_| EnvFilter::new("info"));
    INIT_LOGGING.call_once(|| {
        let builder = tracing_subscriber::fmt().with_env_filter(filter);
        if let Some(path) = std::env::var_os("FIBER_FFI_LOG_FILE") {
            match OpenOptions::new().create(true).append(true).open(path) {
                Ok(file) => {
                    let _ = builder
                        .with_ansi(false)
                        .with_writer(Mutex::new(file))
                        .try_init();
                }
                Err(_) => {
                    let _ = builder.try_init();
                }
            }
        } else {
            let _ = builder.try_init();
        }
        debug!("fiber ffi logging initialized");
    });
}

pub(crate) fn panic_message(err: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = err.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = err.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown panic".to_string()
    }
}

pub(crate) fn node_info_to_json(
    response: fnn::fiber::network::NodeInfoResponse,
) -> serde_json::Value {
    json!({
        "version": env!("CARGO_PKG_VERSION"),
        "commit_hash": fnn::get_git_commit_info(),
        "pubkey": pubkey_to_hex(&response.node_id),
        "features": response.features.enabled_features_names(),
        "node_name": response.node_name.map(|name| name.to_string()),
        "addresses": response.addresses.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "chain_hash": hash_to_hex(&response.chain_hash),
        "open_channel_auto_accept_min_ckb_funding_amount": response.open_channel_auto_accept_min_ckb_funding_amount,
        "auto_accept_channel_ckb_funding_amount": response.auto_accept_channel_ckb_funding_amount,
        "tlc_expiry_delta": response.tlc_expiry_delta,
        "tlc_min_value": response.tlc_min_value,
        "tlc_fee_proportional_millionths": response.tlc_fee_proportional_millionths,
        "channel_count": response.channel_count,
        "pending_channel_count": response.pending_channel_count,
        "peers_count": response.peers_count,
        "udt_cfg_infos": response.udt_cfg_infos,
    })
}

pub(crate) fn peers_to_json(peers: Vec<fnn::fiber::network::PeerInfo>) -> serde_json::Value {
    json!({
        "peers": peers
            .into_iter()
            .map(|peer| json!({
                "pubkey": pubkey_to_hex(&peer.pubkey),
                "address": peer.address.to_string(),
            }))
            .collect::<Vec<_>>(),
    })
}

pub(crate) fn ffi_confirm(plan: fnn::store::MigrationPlan) -> bool {
    tracing::info!("{}", plan.message);
    true
}

pub(crate) fn ffi_progress(progress: fnn::store::MigrationProgress) {
    tracing::info!(
        "[{}/{}] {}",
        progress.current_step,
        progress.total_steps,
        progress.message
    );
}

pub(crate) fn emit_event(callback: Option<&EventCallback>, event: &NetworkServiceEvent) {
    let Some(callback) = callback else {
        return;
    };
    callback(event);
}

pub(crate) fn event_to_json(event: &NetworkServiceEvent) -> serde_json::Value {
    match event {
        NetworkServiceEvent::NetworkStarted(pubkey, listening_addrs, announced_addrs) => json!({
            "kind": "NetworkStarted",
            "pubkey": pubkey_to_hex(pubkey),
            "listening_addrs": listening_addrs.iter().map(ToString::to_string).collect::<Vec<_>>(),
            "announced_addrs": announced_addrs.iter().map(ToString::to_string).collect::<Vec<_>>(),
        }),
        NetworkServiceEvent::NetworkStopped(pubkey) => json!({
            "kind": "NetworkStopped",
            "pubkey": pubkey_to_hex(pubkey),
        }),
        NetworkServiceEvent::PeerConnected(pubkey, addr) => json!({
            "kind": "PeerConnected",
            "pubkey": pubkey_to_hex(pubkey),
            "addr": addr.to_string(),
        }),
        NetworkServiceEvent::PeerDisConnected(pubkey, addr) => json!({
            "kind": "PeerDisConnected",
            "pubkey": pubkey_to_hex(pubkey),
            "addr": addr.to_string(),
        }),
        NetworkServiceEvent::ChannelCreated(pubkey, channel_id) => json!({
            "kind": "ChannelCreated",
            "pubkey": pubkey_to_hex(pubkey),
            "channel_id": hash_to_hex(channel_id),
        }),
        NetworkServiceEvent::ChannelPendingToBeAccepted(pubkey, channel_id) => json!({
            "kind": "ChannelPendingToBeAccepted",
            "pubkey": pubkey_to_hex(pubkey),
            "channel_id": hash_to_hex(channel_id),
        }),
        NetworkServiceEvent::RemoteTxComplete(pubkey, channel_id, ..) => json!({
            "kind": "RemoteTxComplete",
            "pubkey": pubkey_to_hex(pubkey),
            "channel_id": hash_to_hex(channel_id),
            "redacted": true,
        }),
        NetworkServiceEvent::ChannelReady(pubkey, channel_id, out_point) => json!({
            "kind": "ChannelReady",
            "pubkey": pubkey_to_hex(pubkey),
            "channel_id": hash_to_hex(channel_id),
            "out_point": format!("{out_point:?}"),
        }),
        NetworkServiceEvent::ChannelOnline(pubkey, channel_id, out_point) => json!({
            "kind": "ChannelOnline",
            "pubkey": pubkey_to_hex(pubkey),
            "channel_id": hash_to_hex(channel_id),
            "out_point": format!("{out_point:?}"),
        }),
        NetworkServiceEvent::ChannelOffline(pubkey, channel_id, out_point) => json!({
            "kind": "ChannelOffline",
            "pubkey": pubkey_to_hex(pubkey),
            "channel_id": hash_to_hex(channel_id),
            "out_point": format!("{out_point:?}"),
        }),
        NetworkServiceEvent::ChannelClosed(pubkey, channel_id, tx_hash) => json!({
            "kind": "ChannelClosed",
            "pubkey": pubkey_to_hex(pubkey),
            "channel_id": hash_to_hex(channel_id),
            "tx_hash": format!("{tx_hash:?}"),
        }),
        NetworkServiceEvent::ChannelAbandon(channel_id) => json!({
            "kind": "ChannelAbandon",
            "channel_id": hash_to_hex(channel_id),
        }),
        NetworkServiceEvent::PendingChannelOfferExpired(channel_id) => json!({
            "kind": "PendingChannelOfferExpired",
            "channel_id": hash_to_hex(channel_id),
        }),
        NetworkServiceEvent::ChannelFundingAborted(channel_id) => json!({
            "kind": "ChannelFundingAborted",
            "channel_id": hash_to_hex(channel_id),
        }),
        NetworkServiceEvent::RevokeAndAckReceived(pubkey, channel_id, ..) => json!({
            "kind": "RevokeAndAckReceived",
            "pubkey": pubkey_to_hex(pubkey),
            "channel_id": hash_to_hex(channel_id),
            "redacted": true,
        }),
        NetworkServiceEvent::RemoteCommitmentSigned(pubkey, channel_id, ..) => json!({
            "kind": "RemoteCommitmentSigned",
            "pubkey": pubkey_to_hex(pubkey),
            "channel_id": hash_to_hex(channel_id),
            "redacted": true,
        }),
        NetworkServiceEvent::LocalCommitmentSigned(channel_id, ..) => json!({
            "kind": "LocalCommitmentSigned",
            "channel_id": hash_to_hex(channel_id),
            "redacted": true,
        }),
        NetworkServiceEvent::PreimageCreated(payment_hash, _) => json!({
            "kind": "PreimageCreated",
            "payment_hash": hash_to_hex(payment_hash),
            "redacted": true,
        }),
        NetworkServiceEvent::PreimageRemoved(payment_hash) => json!({
            "kind": "PreimageRemoved",
            "payment_hash": hash_to_hex(payment_hash),
        }),
        #[cfg(debug_assertions)]
        NetworkServiceEvent::DebugEvent(debug_event) => json!({
            "kind": "DebugEvent",
            "message": format!("{debug_event:?}"),
        }),
    }
}

fn pubkey_to_hex(pubkey: &fnn::fiber_types::Pubkey) -> String {
    hex::encode(pubkey.serialize())
}

fn hash_to_hex(hash: &fnn::fiber_types::Hash256) -> String {
    format!("{hash:#x}")
}

#[cfg(feature = "watchtower")]
pub(crate) fn forward_event_to_actor(
    event: NetworkServiceEvent,
    watchtower_actor: &ActorRef<WatchtowerMessage>,
) {
    match event {
        NetworkServiceEvent::RemoteTxComplete(
            _peer_id,
            channel_id,
            funding_udt_type_script,
            keys,
            remote_settlement_data,
            channel_features,
        ) => {
            let _ = watchtower_actor.send_message(WatchtowerMessage::CreateChannel(
                channel_id,
                funding_udt_type_script,
                keys,
                remote_settlement_data,
                channel_features,
            ));
        }
        NetworkServiceEvent::ChannelClosed(_, channel_id, _)
        | NetworkServiceEvent::ChannelAbandon(channel_id) => {
            let _ = watchtower_actor.send_message(WatchtowerMessage::RemoveChannel(channel_id));
        }
        NetworkServiceEvent::RevokeAndAckReceived(
            _peer_id,
            channel_id,
            revocation_data,
            settlement_data,
        ) => {
            let _ = watchtower_actor.send_message(WatchtowerMessage::UpdateRevocation(
                channel_id,
                revocation_data,
                settlement_data,
            ));
        }
        NetworkServiceEvent::RemoteCommitmentSigned(
            _peer_id,
            channel_id,
            _commitment_tx,
            settlement_data,
        ) => {
            let _ = watchtower_actor.send_message(WatchtowerMessage::UpdateLocalSettlement(
                channel_id,
                settlement_data,
            ));
        }
        NetworkServiceEvent::LocalCommitmentSigned(channel_id, number, settlement_data) => {
            let _ =
                watchtower_actor.send_message(WatchtowerMessage::UpdatePendingRemoteSettlement(
                    channel_id,
                    number,
                    settlement_data,
                ));
        }
        NetworkServiceEvent::PreimageCreated(payment_hash, preimage) => {
            let _ = watchtower_actor
                .send_message(WatchtowerMessage::CreatePreimage(payment_hash, preimage));
        }
        NetworkServiceEvent::PreimageRemoved(payment_hash) => {
            let _ = watchtower_actor.send_message(WatchtowerMessage::RemovePreimage(payment_hash));
        }
        _ => {}
    }
}
