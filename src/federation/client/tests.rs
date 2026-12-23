use super::*;
use axum::{
    Router,
    response::Redirect,
    routing::{get, post},
};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

#[tokio::test]
async fn document_reads_and_delivery_receipts() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let app = Router::new()
        .route("/actor", get(|| async { "document" }))
        .route("/moved", get(|| async { Redirect::temporary("/actor") }))
        .route(
            "/inbox",
            post(move || async move {
                counter.fetch_add(1, Ordering::Relaxed);
                (StatusCode::ACCEPTED, "Activity accepted")
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let origin = Url::parse(&format!("http://{}/", listener.local_addr()?))?;
    let service = tokio::spawn(axum::serve(listener, app).into_future());
    let client = Client::new(&Network::default());
    let call = |path, body, limit| {
        let req = Request::new(
            &origin.join(path).unwrap(),
            vec![],
            HeaderMap::new(),
            body,
            limit,
        );
        client.send(Traffic::Federation, req, None)
    };
    let moved = call("moved", None, 80).await?;
    assert_eq!(moved.status, StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(moved.location.as_deref(), Some("/actor"));
    assert!(call("actor", None, 4).await.is_err());
    let doc = call("actor", None, 8).await?;
    assert_eq!(doc.body, b"document");
    let receipt = call("inbox", Some(b"{}".to_vec()), 4).await?;
    assert_eq!(receipt.status, StatusCode::ACCEPTED);
    assert!(receipt.body.is_empty());
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    service.abort();
    Ok(())
}

#[tokio::test]
async fn delivery_requires_complete_origin_headers() -> Result<()> {
    for (reply, status) in [
        (
            "HTTP/1.1 202 Accepted\r\nContent-Length: 8\r\n\r\n",
            Some(StatusCode::ACCEPTED),
        ),
        (
            "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n",
            Some(StatusCode::ACCEPTED),
        ),
        (
            "HTTP/1.1 503 Unavailable\r\nContent-Length: 8\r\n\r\n",
            Some(StatusCode::SERVICE_UNAVAILABLE),
        ),
        ("HTTP/1.1 202 Accepted\r\nContent-Length: 8\r\n", None),
        ("HTTP/1.1 100 Continue\r\n\r\n", None),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = Url::parse(&format!("http://{}/inbox", listener.local_addr()?))?;
        let peer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n{}") && request.len() < 4096 {
                let mut buf = [0; 512];
                let n = socket.read(&mut buf).await?;
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&buf[..n]);
            }
            socket.write_all(reply.as_bytes()).await?;
            socket.shutdown().await
        });
        let client = Client::new(&Network::default());
        let result = client
            .request(
                Traffic::Federation,
                &url,
                vec![],
                HeaderMap::new(),
                Some(b"{}".to_vec()),
                64,
            )
            .await;
        peer.await??;
        if let Some(status) = status {
            assert_eq!(result?.status, status);
        } else {
            assert!(result.is_err(), "missing final headers");
        }
    }
    Ok(())
}
