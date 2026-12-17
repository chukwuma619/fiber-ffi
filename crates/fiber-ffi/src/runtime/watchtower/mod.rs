//! Standalone watchtower HTTP client and persisted FIFO retry queue.

#[cfg(test)]
mod tests;

use std::{
    collections::VecDeque,
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;

use fnn::{
    rpc::watchtower::{
        CreatePreimageParams, CreateWatchChannelParams, RemovePreimageParams,
        RemoveWatchChannelParams, UpdateLocalSettlementParams, UpdatePendingRemoteSettlementParams,
        UpdateRevocationParams,
    },
    FiberConfig, NetworkServiceEvent,
};
use jsonrpsee::{
    core::client::ClientT,
    http_client::{HeaderMap, HeaderValue, HttpClient, HttpClientBuilder},
    rpc_params,
};
use serde::{Deserialize, Serialize};
use tracing::{debug, error, info, warn};

/// Interval between retry flushes when watchtower updates are queued offline.
pub(crate) const WATCHTOWER_RETRY_INTERVAL: Duration = Duration::from_secs(10);

const WATCHTOWER_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const WATCHTOWER_QUEUE_FILE_NAME: &str = "watchtower-retry-queue.json";

/// Validate standalone vs built-in watchtower configuration.
pub(crate) fn validate_watchtower_config(fiber_config: &FiberConfig) -> Result<(), String> {
    let url = fiber_config
        .standalone_watchtower_rpc_url
        .as_deref()
        .map(str::trim);
    if let Some(url) = url {
        if url.is_empty() {
            return Err("fiber.standalone_watchtower_rpc_url cannot be empty".to_string());
        }
        if !url.starts_with("http://") && !url.starts_with("https://") {
            return Err(
                "fiber.standalone_watchtower_rpc_url must start with http:// or https://"
                    .to_string(),
            );
        }
    }

    if fiber_config.disable_built_in_watchtower.unwrap_or(false) && url.is_none() {
        return Err(
            "fiber config requires either standalone_watchtower_rpc_url or built-in watchtower to be enabled"
                .to_string(),
        );
    }

    if cfg!(not(feature = "watchtower")) && url.is_none() {
        warn!(
            "built-in watchtower feature is disabled and standalone_watchtower_rpc_url is not configured; channels will not be watched"
        );
    }

    Ok(())
}

/// Build an async JSON-RPC HTTP client configured with Mozilla WebPKI roots and optional Bearer token.
///
/// Using an explicit `webpki-roots` store instead of `rustls-platform-verifier` avoids requiring
/// Android JNI initialization from Rust on mobile builds while still supporting TLS on every platform.
pub(crate) fn build_watchtower_http_client(
    url: &str,
    token: Option<&str>,
) -> Result<HttpClient, String> {
    let trimmed_url = url.trim();
    if !trimmed_url.starts_with("http://") && !trimmed_url.starts_with("https://") {
        return Err(
            "fiber.standalone_watchtower_rpc_url must start with http:// or https://".to_string(),
        );
    }

    let root_store = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    // Explicitly select `ring` because transitive dependencies also pull `aws-lc-rs` into the
    // workspace; pinning `ring` prevents dual-provider ambiguity and avoids `aws-lc-sys` CMake
    // overhead on mobile cross-compiles.
    #[allow(deprecated)]
    let crypto_provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls_config = rustls::ClientConfig::builder_with_provider(crypto_provider)
        .with_safe_default_protocol_versions()
        .map_err(|err| format!("failed to configure TLS versions for watchtower client: {err}"))?
        .with_root_certificates(root_store)
        .with_no_client_auth();

    let mut builder = HttpClientBuilder::default()
        .with_custom_cert_store(tls_config)
        .request_timeout(WATCHTOWER_REQUEST_TIMEOUT);

    if let Some(token) = token.map(str::trim).filter(|token| !token.is_empty()) {
        let mut headers = HeaderMap::new();
        let value = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|err| format!("invalid standalone_watchtower_token header value: {err}"))?;
        headers.insert("Authorization", value);
        builder = builder.set_headers(headers);
    } else {
        debug!("building standalone watchtower RPC client without bearer token");
    }

    builder
        .build(trimmed_url)
        .map_err(|err| format!("failed to build standalone watchtower RPC client: {err}"))
}

/// Serializable watchtower RPC command mapped from a [`NetworkServiceEvent`].
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "method", content = "params")]
pub(crate) enum WatchtowerCommand {
    #[serde(rename = "create_watch_channel")]
    CreateWatchChannel(CreateWatchChannelParams),
    #[serde(rename = "remove_watch_channel")]
    RemoveWatchChannel(RemoveWatchChannelParams),
    #[serde(rename = "update_revocation")]
    UpdateRevocation(UpdateRevocationParams),
    #[serde(rename = "update_local_settlement")]
    UpdateLocalSettlement(UpdateLocalSettlementParams),
    #[serde(rename = "update_pending_remote_settlement")]
    UpdatePendingRemoteSettlement(UpdatePendingRemoteSettlementParams),
    #[serde(rename = "create_preimage")]
    CreatePreimage(CreatePreimageParams),
    #[serde(rename = "remove_preimage")]
    RemovePreimage(RemovePreimageParams),
}

impl WatchtowerCommand {
    /// Convert a Fiber network event into the corresponding watchtower RPC command, if any.
    pub(crate) fn from_event(event: &NetworkServiceEvent) -> Option<Self> {
        match event {
            NetworkServiceEvent::RemoteTxComplete(
                _peer_id,
                channel_id,
                funding_udt_type_script,
                keys,
                settlement_data,
                channel_features,
            ) => {
                let (local_settlement_key, local_settlement_key_pubkey) =
                    keys.local_settlement.to_parts();
                Some(Self::CreateWatchChannel(CreateWatchChannelParams {
                    channel_id: (*channel_id).into(),
                    funding_udt_type_script: funding_udt_type_script.clone().map(Into::into),
                    local_settlement_key: local_settlement_key
                        .map(|key| key.0.secret_bytes().into()),
                    local_settlement_key_pubkey: local_settlement_key_pubkey.map(Into::into),
                    remote_settlement_key: keys.remote_settlement.into(),
                    local_funding_pubkey: keys.local_funding.into(),
                    remote_funding_pubkey: keys.remote_funding.into(),
                    settlement_data: settlement_data.clone().into(),
                    channel_features: (*channel_features).into(),
                }))
            }
            NetworkServiceEvent::ChannelClosed(_, channel_id, _)
            | NetworkServiceEvent::ChannelAbandon(channel_id)
            | NetworkServiceEvent::ChannelFundingAborted(channel_id) => {
                Some(Self::RemoveWatchChannel(RemoveWatchChannelParams {
                    channel_id: (*channel_id).into(),
                }))
            }
            NetworkServiceEvent::RevokeAndAckReceived(
                _peer_id,
                channel_id,
                revocation_data,
                settlement_data,
            ) => Some(Self::UpdateRevocation(UpdateRevocationParams {
                channel_id: (*channel_id).into(),
                revocation_data: revocation_data.clone().into(),
                settlement_data: settlement_data.clone().into(),
            })),
            NetworkServiceEvent::RemoteCommitmentSigned(
                _peer_id,
                channel_id,
                _commitment_tx,
                settlement_data,
            ) => Some(Self::UpdateLocalSettlement(UpdateLocalSettlementParams {
                channel_id: (*channel_id).into(),
                settlement_data: settlement_data.clone().into(),
            })),
            NetworkServiceEvent::LocalCommitmentSigned(channel_id, number, settlement_data) => {
                Some(Self::UpdatePendingRemoteSettlement(
                    UpdatePendingRemoteSettlementParams {
                        commitment_number: *number,
                        channel_id: (*channel_id).into(),
                        settlement_data: settlement_data.clone().into(),
                    },
                ))
            }
            NetworkServiceEvent::PreimageCreated(payment_hash, preimage) => {
                Some(Self::CreatePreimage(CreatePreimageParams {
                    payment_hash: (*payment_hash).into(),
                    preimage: (*preimage).into(),
                }))
            }
            NetworkServiceEvent::PreimageRemoved(payment_hash) => {
                Some(Self::RemovePreimage(RemovePreimageParams {
                    payment_hash: (*payment_hash).into(),
                }))
            }
            _ => None,
        }
    }

    pub(crate) fn method_name(&self) -> &'static str {
        match self {
            Self::CreateWatchChannel(_) => "create_watch_channel",
            Self::RemoveWatchChannel(_) => "remove_watch_channel",
            Self::UpdateRevocation(_) => "update_revocation",
            Self::UpdateLocalSettlement(_) => "update_local_settlement",
            Self::UpdatePendingRemoteSettlement(_) => "update_pending_remote_settlement",
            Self::CreatePreimage(_) => "create_preimage",
            Self::RemovePreimage(_) => "remove_preimage",
        }
    }

    async fn send<C: ClientT + Sync>(&self, client: &C) -> Result<(), String> {
        let method = self.method_name();
        let res = match self {
            Self::CreateWatchChannel(params) => {
                client.request::<(), _>(method, rpc_params![params]).await
            }
            Self::RemoveWatchChannel(params) => {
                client.request::<(), _>(method, rpc_params![params]).await
            }
            Self::UpdateRevocation(params) => {
                client.request::<(), _>(method, rpc_params![params]).await
            }
            Self::UpdateLocalSettlement(params) => {
                client.request::<(), _>(method, rpc_params![params]).await
            }
            Self::UpdatePendingRemoteSettlement(params) => {
                client.request::<(), _>(method, rpc_params![params]).await
            }
            Self::CreatePreimage(params) => {
                client.request::<(), _>(method, rpc_params![params]).await
            }
            Self::RemovePreimage(params) => {
                client.request::<(), _>(method, rpc_params![params]).await
            }
        };
        res.map_err(|err| format!("{method} RPC failed: {err}"))
    }
}

/// Forwards watchtower updates to a standalone RPC server with a persisted FIFO retry queue.
pub(crate) struct WatchtowerForwarder<C = HttpClient> {
    client: C,
    queue_path: PathBuf,
    pending: VecDeque<WatchtowerCommand>,
}

impl WatchtowerForwarder<HttpClient> {
    /// Create an HTTP watchtower forwarder, loading any persisted retry queue from `base_dir`.
    pub(crate) fn new_http(
        url: &str,
        token: Option<&str>,
        base_dir: &Path,
    ) -> Result<Self, String> {
        let client = build_watchtower_http_client(url, token)?;
        let queue_path = base_dir.join(WATCHTOWER_QUEUE_FILE_NAME);
        Self::with_client(client, queue_path)
    }
}

impl<C: ClientT + Sync> WatchtowerForwarder<C> {
    /// Create a forwarder with an arbitrary [`ClientT`] implementation and queue path.
    pub(crate) fn with_client(client: C, queue_path: PathBuf) -> Result<Self, String> {
        let pending = load_queue(&queue_path)?;
        if !pending.is_empty() {
            info!(
                queued = pending.len(),
                queue_path = %queue_path.display(),
                "loaded pending standalone watchtower updates for retry"
            );
        }
        Ok(Self {
            client,
            queue_path,
            pending,
        })
    }

    /// Return whether any watchtower updates are currently waiting to be flushed.
    pub(crate) fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Forward a network event to the standalone watchtower if applicable.
    pub(crate) async fn handle_event(&mut self, event: &NetworkServiceEvent) {
        let Some(command) = WatchtowerCommand::from_event(event) else {
            return;
        };
        self.enqueue_and_send(command).await;
    }

    /// Send a watchtower command immediately if no backlog exists, or persist and flush FIFO.
    pub(crate) async fn enqueue_and_send(&mut self, command: WatchtowerCommand) {
        if self.pending.is_empty() {
            match command.send(&self.client).await {
                Ok(()) => {
                    debug!(
                        method = command.method_name(),
                        "forwarded watchtower update to standalone watchtower"
                    );
                    return;
                }
                Err(err) => {
                    warn!(
                        method = command.method_name(),
                        error = %err,
                        "standalone watchtower RPC failed; queuing update for retry"
                    );
                    self.pending.push_back(command);
                    self.persist_queue();
                    return;
                }
            }
        }

        self.pending.push_back(command);
        self.persist_queue();
        self.flush().await;
    }

    /// Drain queued updates in strict FIFO order until the queue is empty or an RPC fails.
    pub(crate) async fn flush(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let mut flushed_any = false;
        while let Some(front) = self.pending.front() {
            match front.send(&self.client).await {
                Ok(()) => {
                    let sent = self.pending.pop_front().expect("front exists");
                    flushed_any = true;
                    debug!(
                        method = sent.method_name(),
                        remaining = self.pending.len(),
                        "flushed queued standalone watchtower update"
                    );
                }
                Err(err) => {
                    warn!(
                        method = front.method_name(),
                        queued = self.pending.len(),
                        error = %err,
                        "standalone watchtower retry flush failed; will retry later"
                    );
                    break;
                }
            }
        }
        if flushed_any {
            self.persist_queue();
            if self.pending.is_empty() {
                info!("standalone watchtower retry queue drained");
            }
        }
    }

    fn persist_queue(&self) {
        if let Err(err) = write_queue_atomic(&self.queue_path, &self.pending) {
            error!(
                queue_path = %self.queue_path.display(),
                error = %err,
                "failed to persist standalone watchtower retry queue"
            );
        }
    }
}

fn load_queue(queue_path: &Path) -> Result<VecDeque<WatchtowerCommand>, String> {
    match fs::read(queue_path) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|err| {
            format!(
                "failed to decode persisted watchtower retry queue {}: {err}",
                queue_path.display()
            )
        }),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(VecDeque::new()),
        Err(err) => Err(format!(
            "failed to read persisted watchtower retry queue {}: {err}",
            queue_path.display()
        )),
    }
}

fn write_queue_atomic(
    queue_path: &Path,
    pending: &VecDeque<WatchtowerCommand>,
) -> Result<(), String> {
    if pending.is_empty() {
        return match fs::remove_file(queue_path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(format!(
                "failed to remove drained watchtower queue {}: {err}",
                queue_path.display()
            )),
        };
    }

    if let Some(parent) = queue_path.parent() {
        fs::create_dir_all(parent).map_err(|err| {
            format!(
                "failed to create directory {} for watchtower retry queue: {err}",
                parent.display()
            )
        })?;
    }

    let payload = serde_json::to_vec(pending)
        .map_err(|err| format!("failed to serialize watchtower retry queue: {err}"))?;
    let tmp_path = queue_path.with_extension("json.tmp");

    let mut open_options = OpenOptions::new();
    open_options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    open_options.mode(0o600);

    let mut file = open_options.open(&tmp_path).map_err(|err| {
        format!(
            "failed to open temporary watchtower queue {}: {err}",
            tmp_path.display()
        )
    })?;
    file.write_all(&payload)
        .and_then(|()| file.sync_all())
        .map_err(|err| {
            format!(
                "failed to write temporary watchtower queue {}: {err}",
                tmp_path.display()
            )
        })?;
    drop(file);

    fs::rename(&tmp_path, queue_path).map_err(|err| {
        format!(
            "failed to commit watchtower queue {} -> {}: {err}",
            tmp_path.display(),
            queue_path.display()
        )
    })
}
