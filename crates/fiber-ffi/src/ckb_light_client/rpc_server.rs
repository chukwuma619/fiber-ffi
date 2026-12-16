use std::{future::Future, net::SocketAddr, pin::Pin};

use jsonrpc_core::{
    futures_util::future::Either,
    middleware::{NoopCallFuture, NoopFuture},
    MetaIoHandler, Middleware, Output, Request, Response,
};
use jsonrpc_http_server::{Server, ServerBuilder};

use super::rpc_router::RpcRouter;

const MAX_REQUEST_BODY_SIZE: usize = 1024 * 1024;

#[derive(Clone, Copy)]
struct RejectBatchRequests;

impl Middleware<()> for RejectBatchRequests {
    type Future = NoopFuture;
    type CallFuture = NoopCallFuture;

    fn on_request<F, X>(&self, request: Request, metadata: (), next: F) -> Either<Self::Future, X>
    where
        F: Fn(Request, ()) -> X + Send + Sync,
        X: Future<Output = Option<Response>> + Send + 'static,
    {
        if matches!(request, Request::Batch(_)) {
            let response = Response::Single(Output::invalid_request(
                jsonrpc_core::Id::Null,
                Some(jsonrpc_core::Version::V2),
            ));
            Either::Left(Box::pin(std::future::ready(Some(response)))
                as Pin<Box<dyn Future<Output = Option<Response>> + Send>>)
        } else {
            Either::Right(next(request, metadata))
        }
    }
}

pub(crate) fn start(
    address: SocketAddr,
    router: RpcRouter,
    blocking_runtime: tokio::runtime::Handle,
) -> Result<Server, String> {
    let mut handler = MetaIoHandler::with_middleware(RejectBatchRequests);
    for method in RpcRouter::methods() {
        let router = router.clone();
        let blocking_runtime = blocking_runtime.clone();
        handler.add_method(method, move |params| {
            let router = router.clone();
            let blocking_runtime = blocking_runtime.clone();
            async move {
                match blocking_runtime
                    .spawn_blocking(move || router.handle(method, params))
                    .await
                {
                    Ok(result) => result,
                    Err(err) => Err(jsonrpc_core::Error {
                        code: jsonrpc_core::ErrorCode::InternalError,
                        message: format!("embedded CKB RPC worker failed: {err}"),
                        data: None,
                    }),
                }
            }
        });
    }

    ServerBuilder::new(handler)
        .threads(2)
        .max_request_body_size(MAX_REQUEST_BODY_SIZE)
        .start_http(&address)
        .map_err(|err| format!("failed to start embedded CKB RPC gateway on {address}: {err}"))
}

#[cfg(test)]
mod tests {
    use jsonrpc_core::MetaIoHandler;

    use super::RejectBatchRequests;

    #[test]
    fn batch_requests_are_rejected_as_one_invalid_request() {
        let handler = MetaIoHandler::<(), _>::with_middleware(RejectBatchRequests);
        let response = handler
            .handle_request_sync(
                r#"[{"jsonrpc":"2.0","method":"one","id":1},{"jsonrpc":"2.0","method":"two","id":2}]"#,
                (),
            )
            .expect("invalid request response");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&response).unwrap(),
            serde_json::json!({
                "jsonrpc": "2.0",
                "error": {"code": -32600, "message": "Invalid request"},
                "id": null
            })
        );
    }

    #[test]
    fn slow_blocking_rpc_calls_do_not_starve_fast_calls() {
        use jsonrpc_http_server::ServerBuilder;
        use std::{
            io::{Read, Write},
            net::{SocketAddr, TcpStream},
            sync::{Arc, Barrier},
            thread,
            time::{Duration, Instant},
        };

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let blocking_runtime = runtime.handle().clone();
        let barrier = Arc::new(Barrier::new(3));

        let mut handler = MetaIoHandler::with_middleware(RejectBatchRequests);
        for _ in 0..2 {
            let barrier = Arc::clone(&barrier);
            let rt = blocking_runtime.clone();
            handler.add_method("slow", move |_| {
                let barrier = Arc::clone(&barrier);
                let rt = rt.clone();
                async move {
                    rt.spawn_blocking(move || {
                        barrier.wait();
                        Ok(serde_json::json!("slow_done"))
                    })
                    .await
                    .unwrap()
                }
            });
        }
        let rt_fast = blocking_runtime.clone();
        handler.add_method("fast", move |_| {
            let rt = rt_fast.clone();
            async move {
                rt.spawn_blocking(|| Ok(serde_json::json!("fast_done")))
                    .await
                    .unwrap()
            }
        });

        let server = ServerBuilder::new(handler)
            .threads(2)
            .start_http(&"127.0.0.1:0".parse::<SocketAddr>().unwrap())
            .unwrap();
        let addr = *server.address();

        let post = move |method: &str| {
            let mut stream = TcpStream::connect(addr).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let body = format!(r#"{{"jsonrpc":"2.0","method":"{method}","params":[],"id":1}}"#);
            let req = format!(
                "POST / HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(req.as_bytes()).unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).unwrap();
            response
        };

        let slow_1 = thread::spawn(move || post("slow"));
        let slow_2 = thread::spawn(move || post("slow"));
        thread::sleep(Duration::from_millis(50));

        let fast_started = Instant::now();
        let fast_response = post("fast");
        assert!(fast_response.contains("fast_done"));
        assert!(fast_started.elapsed() < Duration::from_secs(2));

        barrier.wait();
        assert!(slow_1.join().unwrap().contains("slow_done"));
        assert!(slow_2.join().unwrap().contains("slow_done"));
        server.close();
    }
}
