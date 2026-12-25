// START_AI_HEADER
// MODULE: src/wake.rs
// PURPOSE: Wake notification for the relay mailbox (docs/relay-mailbox.md §5).
//          When a sealed envelope is deposited for an offline recipient, the relay
//          hook calls wake_push to send an empty POST to the recipient's
//          UnifiedPush endpoint — no content, no room_id, just a wake signal.
//          The client wakes, connects, and catches up via the relay catch-up
//          queryable.
// DEPENDENCIES: reqwest (http-client feature), serde_json, std::time
// PUBLIC_API: wake_push
// END_AI_HEADER

use serde_json::json;
use std::time::Duration;

// wake_push:start
//   purpose: Send an empty POST to a UnifiedPush endpoint to wake a sleeping
//            client that has mail in the relay mailbox. The body is {} — no
//            content, no room_id — per the wake-mailbox contract: the push is a
//            pure wake signal, the client fetches the payload via catch-up.
//   input:  url — the recipient's UnifiedPush endpoint (pusher.data.url)
//   output: Ok(()) on 2xx, Err(reason) otherwise
//   sideEffects: one outbound HTTP POST with a 5s timeout
// wake_push:end
pub async fn wake_push(url: &str) -> Result<(), String> {
    #[cfg(feature = "http-client")]
    {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .no_proxy()
            .build()
            .map_err(|e| format!("wake client: {e}"))?;
        let resp = client
            .post(url)
            .json(&json!({}))
            .send()
            .await
            .map_err(|e| format!("wake POST to {url}: {e}"))?;
        if resp.status().is_success() {
            Ok(())
        } else {
            Err(format!("wake POST to {url} returned {}", resp.status()))
        }
    }
    #[cfg(not(feature = "http-client"))]
    {
        let _ = url;
        Err("wake_push requires http-client feature".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use mrgd_core::sync::Mutex;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // wake_push_sends_empty_body:start
    //   purpose: wake_push POSTs {} to the gateway — body has no content and no
    //            room_id fields. A real TCP listener on loopback acts as the mock
    //            gateway; it records the raw body so the test can assert the wake
    //            contract.
    //   input:  mock gateway on a loopback port
    //   output: asserts only
    //   sideEffects: binds a loopback TCP port for the test's duration
    // wake_push_sends_empty_body:end
    #[tokio::test]
    async fn wake_push_sends_empty_body() {
        let received: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
        let received_clone = received.clone();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock gateway port");
        let port = listener.local_addr().unwrap().port();
        let url = format!("http://127.0.0.1:{port}/wake");

        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let mock_task = tokio::spawn(async move {
            let _ = ready_tx.send(());
            while let Ok((mut stream, _)) = listener.accept().await {
                let received = received_clone.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    if let Ok(req) = std::str::from_utf8(&buf[..n]) {
                        if let Some(body) = req.split("\r\n\r\n").nth(1) {
                            if let Ok(v) = serde_json::from_str::<Value>(body.trim_end()) {
                                let _ = received.lock().unwrap().insert(v);
                            }
                        }
                    }
                    let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").await;
                });
            }
        });

        let _ = ready_rx.await; // wait for mock to be listening

        let result = wake_push(&url).await;
        assert!(result.is_ok(), "wake_push failed: {result:?}");

        // Allow the mock task to process the request.
        tokio::time::sleep(Duration::from_millis(100)).await;

        let body = received.lock().unwrap().clone();
        assert!(body.is_some(), "no body received by mock gateway");
        let body = body.unwrap();
        let obj = body.as_object().expect("wake body is a JSON object");
        assert!(
            !obj.contains_key("content"),
            "wake body must not contain content"
        );
        assert!(
            !obj.contains_key("room_id"),
            "wake body must not contain room_id"
        );

        mock_task.abort();
    }
}
