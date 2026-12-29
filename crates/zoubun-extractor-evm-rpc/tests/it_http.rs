//! `HttpTransport` against a server on this machine.

use bytes::Bytes;
use tokio::{
    io::{
        AsyncReadExt as _,
        AsyncWriteExt as _,
    },
    net::TcpListener,
};
use zoubun_extractor_evm_rpc::rpc::{
    HttpTransport,
    HttpTransportError,
    Transport as _,
    TransportError,
};

const BODY: &str = "[1]";

/// Sends one request to a server that answers with `status`. Returns the request and the outcome.
async fn exchange(status: &str) -> (String, Result<Bytes, TransportError>) {
    let listener = TcpListener::bind("127.0.0.1:0").await;
    let listener = listener.expect("a port should be free");
    let address = listener
        .local_addr()
        .expect("the listener should have an address");
    let serve = async {
        let (mut stream, _) = listener.accept().await.expect("a client should connect");
        let mut request = Vec::new();
        while !request.ends_with(BODY.as_bytes()) {
            let read = stream.read_buf(&mut request).await;
            assert_ne!(
                read.expect("the request should arrive"),
                0,
                "it should have a body"
            );
        }
        let reply = format!("HTTP/1.1 {status}\r\ncontent-length: 2\r\n\r\n[]");
        let sent = stream.write_all(reply.as_bytes()).await;
        sent.expect("the reply should be sent");
        String::from_utf8(request).expect("the request should be text")
    };
    let transport = HttpTransport::create(&format!("http://{address}/secret-key"));
    let transport = transport.expect("the URL should be valid");
    tokio::join!(serve, transport.send(Bytes::from(BODY)))
}

fn assert_hides_the_url(err: &TransportError) {
    let causes = std::iter::successors(Some(err as &dyn std::error::Error), |err| err.source());
    let text: String = causes.map(ToString::to_string).collect();
    let text = format!("{text} {err:?}");
    assert!(
        !text.contains("secret-key"),
        "the URL can hold a key: {text}"
    );
}

#[tokio::test]
async fn send_with_a_server_that_answers_returns_the_body() {
    //* Given
    let status = "200 OK";

    //* When
    let (request, result) = exchange(status).await;

    //* Then
    assert_eq!(result.expect("the reply should arrive"), "[]");
    assert!(request.starts_with("POST /secret-key "), "got {request}");
    let request = request.to_lowercase();
    assert!(
        request.contains("content-type: application/json"),
        "got {request}"
    );
}

#[tokio::test]
async fn send_with_a_failing_status_says_whether_to_try_again() {
    //* Given
    let statuses = [
        ("408 Request Timeout", true),
        ("429 Too Many Requests", true),
        ("500 Internal Server Error", true),
        ("503 Service Unavailable", true),
        ("401 Unauthorized", false),
        ("404 Not Found", false),
    ];
    for (status, transient) in statuses {
        //* When
        let (_, result) = exchange(status).await;

        //* Then
        let err = result.expect_err("the status should be a failure");
        assert_eq!(err.is_transient(), transient, "for {status}");
        assert!(err.to_string().contains(status), "got {err}");
        assert_hides_the_url(&err);
    }
}

#[tokio::test]
async fn send_without_a_server_can_be_tried_again() {
    //* Given
    let listener = TcpListener::bind("127.0.0.1:0").await;
    let listener = listener.expect("a port should be free");
    let address = listener
        .local_addr()
        .expect("the listener should have an address");
    drop(listener);
    let transport = HttpTransport::create(&format!("http://{address}/secret-key"));
    let transport = transport.expect("the URL should be valid");

    //* When
    let result = transport.send(Bytes::from(BODY)).await;

    //* Then
    let err = result.expect_err("nobody should answer");
    assert!(err.is_transient(), "the server may come back");
    assert_hides_the_url(&err);
}

#[test]
fn create_with_a_url_of_another_scheme_fails_without_repeating_it() {
    //* Given
    let urls = ["ws://localhost/secret-key", "secret-key"];
    for url in urls {
        //* When
        let result = HttpTransport::create(url);

        //* Then
        let err = result.expect_err("only HTTP should be taken");
        assert!(matches!(err, HttpTransportError::Url), "got {err:?}");
        assert!(
            !format!("{err} {err:?}").contains("secret-key"),
            "it can hold a key"
        );
    }
}
