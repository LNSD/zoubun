//! `WsNewHeads` against a server on this machine.

use std::{
    path::Path,
    sync::Arc,
    time::Duration,
};

use futures::{
    SinkExt as _,
    StreamExt as _,
};
use tokio::{
    io::{
        AsyncRead,
        AsyncReadExt as _,
        AsyncWrite,
        AsyncWriteExt as _,
    },
    net::{
        TcpListener,
        TcpStream,
    },
    time::Instant,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        ServerConfig,
        crypto::aws_lc_rs,
        pki_types::PrivateKeyDer,
    },
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::Message,
};
use zoubun_extractor_evm_rpc::rpc::{
    NewHeads as _,
    Notifications,
    TransportError,
    WsNewHeads,
    WsNewHeadsError,
};
use zoubun_extractor_evm_rpc_testing::logs::Logs;

const ACCEPTED: &str = r#"{"jsonrpc":"2.0","id":0,"result":"0x9"}"#;
const NOTIFICATION: &str = r#"{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x9","result":{"number":"0x1"}}}"#;

/// The part of the URL that must stay hidden.
const KEY: &str = "secret-key";

async fn listener(scheme: &str) -> (TcpListener, WsNewHeads) {
    let listener = TcpListener::bind("127.0.0.1:0").await;
    let listener = listener.expect("a port should be free");
    let address = listener.local_addr();
    let port = address.expect("the listener should have an address").port();
    let url = format!("{scheme}://localhost:{port}/{KEY}?token={KEY}");
    let heads = WsNewHeads::create(&url).expect("the URL should be valid");
    (listener, heads)
}

async fn accept(listener: &TcpListener) -> TcpStream {
    let (stream, _) = listener.accept().await.expect("a client should connect");
    stream
}

async fn say(socket: &mut WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>, text: &str) {
    let sent = socket.send(Message::text(text)).await;
    sent.expect("the message should be sent");
}

/// Completes the handshake, reads the call and answers it with `reply`.
async fn serve<S: AsyncRead + AsyncWrite + Unpin>(stream: S, reply: &str) -> WebSocketStream<S> {
    let socket = tokio_tungstenite::accept_async(stream).await;
    let mut socket = socket.expect("the handshake should be valid");
    let call = socket.next().await.expect("a call should come");
    let call = call.expect("the call should arrive").into_text();
    let call: serde_json::Value =
        serde_json::from_str(&call.expect("it should be text")).expect("the call should be JSON");
    assert_eq!(call["method"], "eth_subscribe");
    assert_eq!(call["params"], serde_json::json!(["newHeads"]));
    say(&mut socket, reply).await;
    socket
}

/// A subscription, and the end of the server.
async fn subscribed() -> (Notifications, WebSocketStream<TcpStream>) {
    let (listener, heads) = listener("ws").await;
    let serve = async { serve(accept(&listener).await, ACCEPTED).await };
    let (socket, notifications) = tokio::join!(serve, heads.subscribe());
    (
        notifications.expect("the subscription should be open"),
        socket,
    )
}

fn describe(err: &TransportError) -> String {
    let causes = std::iter::successors(Some(err as &dyn std::error::Error), |err| err.source());
    let text: Vec<_> = causes.map(ToString::to_string).collect();
    format!("{text:?} {err:?}")
}

fn assert_hides_the_url(text: &str) {
    assert!(!text.contains(KEY), "the URL can hold a key: {text}");
}

#[tokio::test]
async fn subscribe_with_a_node_that_agrees_brings_each_notification() {
    //* Given
    let (logs, _guard) = Logs::record();
    let (listener, heads) = listener("ws").await;
    let serve = async {
        let mut socket = serve(accept(&listener).await, ACCEPTED).await;
        say(&mut socket, "neither JSON nor a notification").await;
        say(&mut socket, NOTIFICATION).await;
        say(&mut socket, NOTIFICATION).await;
        socket.close(None).await.expect("the end should be told");
    };

    //* When
    let ((), notifications) = tokio::join!(serve, heads.subscribe());

    //* Then
    let notifications = notifications.expect("the subscription should be open");
    let items: Vec<_> = notifications.collect().await;
    let [Ok(()), Ok(()), Err(err)] = &items[..] else {
        panic!("two notifications and the end should come, not {items:?}");
    };
    assert!(err.is_transient(), "a polite end is no refusal");
    assert_hides_the_url(&describe(err));
    assert_hides_the_url(&format!("{heads:?}"));
    for library in ["reqwest", "hyper", "tungstenite"] {
        assert!(
            !logs.with(library).is_empty(),
            "{library} should have logged"
        );
    }
    assert_eq!(logs.with(KEY), [""; 0], "the URL can hold a key");
}

#[tokio::test]
async fn subscribe_over_tls_brings_a_notification() {
    //* Given
    let own = rcgen::generate_simple_self_signed(["localhost".to_owned()]);
    let own = own.expect("a certificate should be made");
    let file = Path::new(env!("CARGO_TARGET_TMPDIR")).join("ws.pem");
    std::fs::write(&file, own.cert.pem()).expect("the certificate should be written");
    // SAFETY: nextest gives each test a process of its own, and the runtime of this one has started no
    // other thread yet, so nothing reads the environment meanwhile.
    unsafe { std::env::set_var("SSL_CERT_FILE", &file) };
    let key = PrivateKeyDer::Pkcs8(own.signing_key.serialize_der().into());
    let config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()));
    let config = config.with_safe_default_protocol_versions();
    let config = config.expect("the versions should be supported");
    let config = config.with_no_client_auth();
    let config = config.with_single_cert(vec![own.cert.der().clone()], key);
    let mut config = config.expect("the certificate should fit its key");
    // As a node that would rather speak HTTP/2, which cannot carry the upgrade.
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let tls = TlsAcceptor::from(Arc::new(config));
    let (listener, heads) = listener("wss").await;
    let serve = async {
        let stream = tls.accept(accept(&listener).await).await;
        let mut socket = serve(stream.expect("TLS should be set up"), ACCEPTED).await;
        say(&mut socket, NOTIFICATION).await;
        socket
    };

    //* When
    let (_socket, notifications) = tokio::join!(serve, heads.subscribe());

    //* Then
    let mut notifications = notifications.expect("the subscription should be open");
    let first = notifications.next().await;
    assert!(matches!(first, Some(Ok(()))), "got {first:?}");
}

#[tokio::test]
async fn subscribe_with_a_failing_status_says_whether_the_node_refuses() {
    //* Given
    let statuses = [
        ("200 OK", true),
        ("302 Found\r\nlocation: /elsewhere", true),
        ("401 Unauthorized", true),
        ("404 Not Found", true),
        ("429 Too Many Requests", false),
        ("503 Service Unavailable", false),
    ];
    for (status, refuses) in statuses {
        let (listener, heads) = listener("ws").await;
        let serve = async {
            let mut stream = accept(&listener).await;
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                let read = stream.read_buf(&mut request).await;
                assert_ne!(read.expect("the request should arrive"), 0);
            }
            let reply = format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\n\r\n");
            let sent = stream.write_all(reply.as_bytes()).await;
            sent.expect("the reply should be sent");
        };

        //* When
        let ((), result) = tokio::join!(serve, heads.subscribe());

        //* Then
        let err = result.err().expect("there should be no subscription");
        assert_eq!(err.is_transient(), !refuses, "for {status}");
        assert_hides_the_url(&describe(&err));
    }
}

#[tokio::test]
async fn subscribe_with_an_error_reply_says_whether_the_node_refuses() {
    //* Given
    let error = |code: i64| {
        let message = format!("no access with {KEY}");
        let error = serde_json::json!({ "code": code, "message": message });
        serde_json::json!({ "jsonrpc": "2.0", "id": 0, "error": error }).to_string()
    };
    let replies = [
        (error(-32601), true),
        (error(-32005), false),
        (format!("unknown {KEY}"), false),
        (format!(r#"{{"id":"{KEY}"}}"#), false),
    ];
    for (reply, refuses) in replies {
        let (listener, heads) = listener("ws").await;
        let serve = async { serve(accept(&listener).await, &reply).await };

        //* When
        let (_socket, result) = tokio::join!(serve, heads.subscribe());

        //* Then
        let err = result.err().expect("there should be no subscription");
        assert_eq!(err.is_transient(), !refuses, "for {reply}");
        // Nor what the node says, because it may quote the URL.
        assert_hides_the_url(&describe(&err));
    }
}

#[tokio::test]
async fn subscribe_without_a_server_can_be_tried_again() {
    //* Given
    let (listener, heads) = listener("ws").await;
    drop(listener);

    //* When
    let result = heads.subscribe().await;

    //* Then
    let err = result.err().expect("nobody should answer");
    assert!(err.is_transient(), "the server may come back");
    assert_hides_the_url(&describe(&err));
}

#[tokio::test]
async fn next_with_a_connection_that_breaks_ends_the_subscription() {
    //* Given
    let (mut notifications, socket) = subscribed().await;
    drop(socket);

    //* When
    let item = notifications.next().await;

    //* Then
    let err = item.and_then(Result::err).expect("the end should be told");
    assert!(err.is_transient(), "the server may come back");
    assert_hides_the_url(&describe(&err));
    assert!(notifications.next().await.is_none(), "it is the last item");
}

#[tokio::test]
async fn next_with_a_frozen_connection_ends_the_subscription() {
    //* Given
    // The socket stays open, and nobody reads it.
    let (mut notifications, _socket) = subscribed().await;
    tokio::time::pause();
    let begin = Instant::now();

    //* When
    let item = notifications.next().await;

    //* Then
    let err = item.and_then(Result::err).expect("the end should be told");
    assert!(err.is_transient(), "the server may come back");
    let waited = begin.elapsed().as_secs();
    assert_eq!(waited, 20, "10 seconds of silence and 10 for the ping");
}

#[tokio::test]
async fn next_with_a_quiet_node_that_answers_pings_goes_on() {
    //* Given
    let (mut notifications, mut socket) = subscribed().await;
    tokio::time::pause();
    let serve = async {
        let mut pings = 0;
        while pings < 5 {
            // Reading a ping also answers it.
            let message = socket.next().await.expect("the client should stay");
            pings += usize::from(message.expect("a message should arrive").is_ping());
        }
        say(&mut socket, NOTIFICATION).await;
        // The answer to the last ping goes out with it.
        tokio::time::sleep(Duration::from_secs(1)).await;
    };

    //* When
    let (item, ()) = tokio::join!(notifications.next(), serve);

    //* Then
    assert!(matches!(item, Some(Ok(()))), "got {item:?}");
}

#[test]
fn create_with_a_url_of_another_scheme_fails_without_repeating_it() {
    //* Given
    let urls = ["http://localhost/secret-key", "secret-key"];
    for url in urls {
        //* When
        let result = WsNewHeads::create(url);

        //* Then
        let err = result.expect_err("only WebSocket should be taken");
        assert!(matches!(err, WsNewHeadsError::Url), "got {err:?}");
        assert_hides_the_url(&format!("{err} {err:?}"));
    }
}
