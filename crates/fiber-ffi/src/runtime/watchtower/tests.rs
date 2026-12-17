use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

use clap_serde_derive::ClapSerde;
use fnn::{fiber_types::Hash256, FiberConfig, NetworkServiceEvent};
use serde_json::Value;

use super::{
    build_watchtower_http_client, validate_watchtower_config, WatchtowerCommand,
    WatchtowerForwarder,
};

#[derive(Debug)]
struct RecordedRpcCall {
    authorization: Option<String>,
    method: String,
    params: Value,
}

struct MockWatchtowerServer {
    addr: SocketAddr,
    calls: Arc<Mutex<Vec<RecordedRpcCall>>>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MockWatchtowerServer {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock watchtower server");
        listener
            .set_nonblocking(true)
            .expect("set mock listener nonblocking");
        let addr = listener.local_addr().expect("mock server local addr");
        let calls = Arc::new(Mutex::new(Vec::new()));
        let shutdown = Arc::new(AtomicBool::new(false));

        let calls_ref = Arc::clone(&calls);
        let shutdown_ref = Arc::clone(&shutdown);
        let handle = thread::spawn(move || {
            while !shutdown_ref.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let calls = Arc::clone(&calls_ref);
                        let shutdown = Arc::clone(&shutdown_ref);
                        thread::spawn(move || handle_http_connection(stream, calls, shutdown));
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            addr,
            calls,
            shutdown,
            handle: Some(handle),
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn calls(&self) -> Vec<RecordedRpcCall> {
        let guard = self.calls.lock().unwrap();
        guard
            .iter()
            .map(|call| RecordedRpcCall {
                authorization: call.authorization.clone(),
                method: call.method.clone(),
                params: call.params.clone(),
            })
            .collect()
    }
}

impl Drop for MockWatchtowerServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn handle_http_connection(
    stream: TcpStream,
    calls: Arc<Mutex<Vec<RecordedRpcCall>>>,
    shutdown: Arc<AtomicBool>,
) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
    let mut writer = match stream.try_clone() {
        Ok(writer) => writer,
        Err(_) => return,
    };
    let mut reader = BufReader::new(stream);

    while !shutdown.load(Ordering::Acquire) {
        let mut request_line = String::new();
        match reader.read_line(&mut request_line) {
            Ok(0) => break,
            Ok(_) => {}
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(_) => break,
        }

        let mut authorization = None;
        let mut content_length = 0usize;
        loop {
            let mut header_line = String::new();
            if reader.read_line(&mut header_line).unwrap_or(0) == 0 {
                return;
            }
            let trimmed = header_line.trim_end_matches(['\r', '\n']);
            if trimmed.is_empty() {
                break;
            }
            if let Some((name, value)) = trimmed.split_once(':') {
                if name.eq_ignore_ascii_case("authorization") {
                    authorization = Some(value.trim().to_string());
                } else if name.eq_ignore_ascii_case("content-length") {
                    content_length = value.trim().parse::<usize>().unwrap_or(0);
                }
            }
        }

        let mut body = vec![0u8; content_length];
        if reader.read_exact(&mut body).is_err() {
            break;
        }
        let payload: Value = serde_json::from_slice(&body).expect("valid JSON-RPC request");
        let id = payload.get("id").cloned().unwrap_or(Value::Null);
        let method = payload
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let params = payload.get("params").cloned().unwrap_or(Value::Null);

        calls.lock().unwrap().push(RecordedRpcCall {
            authorization,
            method,
            params,
        });

        let response_body = serde_json::json!({
            "jsonrpc": "2.0",
            "result": Value::Null,
            "id": id,
        })
        .to_string();
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            response_body.len(),
            response_body
        );
        if writer.write_all(response.as_bytes()).is_err() || writer.flush().is_err() {
            break;
        }
    }
}

fn temp_test_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "fiber-ffi-watchtower-test-{}-{}-{}",
        label,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).expect("create temp test dir");
    dir
}

fn sample_create_command() -> WatchtowerCommand {
    let pubkey_a = format!("02{}", "11".repeat(32));
    let pubkey_b = format!("03{}", "22".repeat(32));
    serde_json::from_value(serde_json::json!({
        "method": "create_watch_channel",
        "params": {
            "channel_id": format!("0x{}", "11".repeat(32)),
            "funding_udt_type_script": null,
            "local_settlement_key": "22".repeat(32),
            "local_settlement_key_pubkey": pubkey_a,
            "remote_settlement_key": pubkey_b,
            "local_funding_pubkey": pubkey_a,
            "remote_funding_pubkey": pubkey_b,
            "settlement_data": {
                "local_amount": "0x3e8",
                "remote_amount": "0x7d0",
                "tlcs": []
            },
            "channel_features": "0x1"
        }
    }))
    .expect("valid create_watch_channel sample")
}

fn sample_revocation_command() -> WatchtowerCommand {
    use ckb_types::{packed, prelude::Entity};

    let empty_cell_output_hex = format!(
        "0x{}",
        hex::encode(packed::CellOutput::default().as_slice())
    );
    let empty_output_data_hex = format!("0x{}", hex::encode(packed::Bytes::default().as_slice()));
    serde_json::from_value(serde_json::json!({
        "method": "update_revocation",
        "params": {
            "channel_id": format!("0x{}", "11".repeat(32)),
            "revocation_data": {
                "commitment_number": "0x1",
                "aggregated_signature": format!("0x{}", "aa".repeat(64)),
                "output": empty_cell_output_hex,
                "output_data": empty_output_data_hex
            },
            "settlement_data": {
                "local_amount": "0x5dc",
                "remote_amount": "0x5dc",
                "tlcs": []
            }
        }
    }))
    .expect("valid update_revocation sample")
}

fn test_fiber_config() -> FiberConfig {
    FiberConfig::from(<FiberConfig as ClapSerde>::Opt::default())
}

#[test]
fn validate_watchtower_config_rejects_missing_or_invalid_url() {
    let mut cfg = test_fiber_config();
    cfg.disable_built_in_watchtower = Some(true);
    cfg.standalone_watchtower_rpc_url = None;
    let err = validate_watchtower_config(&cfg).unwrap_err();
    assert!(err.contains("standalone_watchtower_rpc_url"));

    cfg.disable_built_in_watchtower = Some(false);
    cfg.standalone_watchtower_rpc_url = Some("   ".to_string());
    let err = validate_watchtower_config(&cfg).unwrap_err();
    assert!(err.contains("cannot be empty"));

    cfg.standalone_watchtower_rpc_url = Some("ftp://watchtower.example.com".to_string());
    let err = validate_watchtower_config(&cfg).unwrap_err();
    assert!(err.contains("http:// or https://"));

    cfg.disable_built_in_watchtower = Some(true);
    cfg.standalone_watchtower_rpc_url = Some("https://watchtower.example.com".to_string());
    cfg.standalone_watchtower_token = Some("secret-token".to_string());
    validate_watchtower_config(&cfg).unwrap();
}

#[test]
fn build_watchtower_http_client_supports_https_with_webpki_roots() {
    build_watchtower_http_client("https://watchtower.example.com", Some("secret-token"))
        .expect("https client with webpki roots must initialize");
}

#[test]
fn watchtower_command_from_event_maps_lifecycle_events() {
    let channel_id = Hash256::from([0x11; 32]);
    let payment_hash = Hash256::from([0x22; 32]);
    let preimage = Hash256::from([0x33; 32]);

    let abandon = WatchtowerCommand::from_event(&NetworkServiceEvent::ChannelAbandon(channel_id))
        .expect("ChannelAbandon maps to remove_watch_channel");
    assert_eq!(abandon.method_name(), "remove_watch_channel");

    let preimage_created = WatchtowerCommand::from_event(&NetworkServiceEvent::PreimageCreated(
        payment_hash,
        preimage,
    ))
    .expect("PreimageCreated maps to create_preimage");
    assert_eq!(preimage_created.method_name(), "create_preimage");

    let preimage_removed =
        WatchtowerCommand::from_event(&NetworkServiceEvent::PreimageRemoved(payment_hash))
            .expect("PreimageRemoved maps to remove_preimage");
    assert_eq!(preimage_removed.method_name(), "remove_preimage");

    assert!(
        WatchtowerCommand::from_event(&NetworkServiceEvent::PendingChannelOfferExpired(channel_id))
            .is_none()
    );
}

#[tokio::test]
async fn forwarder_sends_bearer_token_and_recovers_persisted_fifo_queue_after_restart() {
    let base_dir = temp_test_dir("fifo-recovery");
    let live_server = MockWatchtowerServer::start();

    // Online fast-path sends immediately with Authorization: Bearer header.
    let mut online_forwarder =
        WatchtowerForwarder::new_http(&live_server.url(), Some("watchtower-secret"), &base_dir)
            .unwrap();
    online_forwarder
        .enqueue_and_send(sample_create_command())
        .await;
    online_forwarder
        .enqueue_and_send(sample_revocation_command())
        .await;
    assert!(!online_forwarder.has_pending());
    assert!(!base_dir.join("watchtower-retry-queue.json").exists());

    let calls = live_server.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].method, "create_watch_channel");
    assert_eq!(
        calls[0].authorization.as_deref(),
        Some("Bearer watchtower-secret")
    );
    assert!(calls[0].params.as_array().is_some_and(|arr| arr.len() == 1));
    assert_eq!(calls[1].method, "update_revocation");
    assert_eq!(
        calls[1].authorization.as_deref(),
        Some("Bearer watchtower-secret")
    );
    drop(online_forwarder);
    drop(live_server);

    // Offline path: unreachable port persists strict FIFO queue with 0o600 permissions.
    let dead_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_url = format!("http://{}", dead_listener.local_addr().unwrap());
    drop(dead_listener);

    let mut offline_forwarder =
        WatchtowerForwarder::new_http(&dead_url, Some("watchtower-secret"), &base_dir).unwrap();
    offline_forwarder
        .enqueue_and_send(sample_create_command())
        .await;
    offline_forwarder
        .enqueue_and_send(sample_revocation_command())
        .await;
    assert!(offline_forwarder.has_pending());

    let queue_path = base_dir.join("watchtower-retry-queue.json");
    assert!(queue_path.exists());
    #[cfg(unix)]
    {
        let mode = fs::metadata(&queue_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
    drop(offline_forwarder);

    // Simulated restart: a brand-new forwarder reloads the queue and flushes in FIFO order.
    let restarted_server = MockWatchtowerServer::start();
    let mut restarted_forwarder = WatchtowerForwarder::new_http(
        &restarted_server.url(),
        Some("watchtower-secret"),
        &base_dir,
    )
    .unwrap();
    assert!(restarted_forwarder.has_pending());
    restarted_forwarder.flush().await;
    assert!(!restarted_forwarder.has_pending());
    assert!(!queue_path.exists());

    let replayed = restarted_server.calls();
    assert_eq!(replayed.len(), 2);
    assert_eq!(replayed[0].method, "create_watch_channel");
    assert_eq!(
        replayed[0].authorization.as_deref(),
        Some("Bearer watchtower-secret")
    );
    assert_eq!(replayed[1].method, "update_revocation");
    assert_eq!(
        replayed[1].authorization.as_deref(),
        Some("Bearer watchtower-secret")
    );

    let _ = fs::remove_dir_all(&base_dir);
}
