//! A node behind TLS, which offers HTTP/2 or does not.

use std::{
    convert::Infallible,
    path::Path,
    sync::{
        Arc,
        Mutex,
        MutexGuard,
        PoisonError,
    },
    time::Duration,
};

use bytes::Bytes;
use http_body_util::{
    BodyExt as _,
    Full,
};
use hyper::{
    Request,
    Response,
    Version,
    body::Incoming,
    server::conn::{
        http1,
        http2,
    },
    service::service_fn,
};
use hyper_util::rt::{
    TokioExecutor,
    TokioIo,
};
use tokio::{
    net::{
        TcpListener,
        TcpStream,
    },
    sync::Notify,
    task::JoinSet,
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
use zoubun_extractor_evm_rpc::rpc::{
    HttpTransport,
    Transport as _,
};
use zoubun_extractor_evm_rpc_testing::node::ScriptedNode;

use crate::world::World;

/// What the transport documents: 10 seconds of silence, and 10 for the answer to a ping.
const GIVEN_UP: Duration = Duration::from_secs(20);

/// More than the client waits before it repeats a request for the first time.
const REPEATED: Duration = Duration::from_secs(5);

#[derive(Debug, Default)]
struct Seen {
    /// When each connection was made.
    connections: Vec<Instant>,
    /// The protocol of each request.
    versions: Vec<Version>,
    frozen: Option<Instant>,
}

/// An endpoint on this machine in front of a node.
struct Endpoint {
    node: ScriptedNode,
    /// The connection that brings this request is frozen: its socket stays open, and nothing is read
    /// or written on it any more.
    freeze_at: Option<usize>,
    seen: Mutex<Seen>,
}

impl Endpoint {
    fn new(node: &ScriptedNode, freeze_at: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            node: node.clone(),
            freeze_at,
            seen: Mutex::default(),
        })
    }

    fn seen(&self) -> MutexGuard<'_, Seen> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Serves in the background, as long as the tasks are kept. `file` is where the certificate goes,
    /// which the transport is made to trust.
    async fn start(
        self: &Arc<Self>,
        protocols: &[&str],
        file: &str,
    ) -> (HttpTransport, JoinSet<()>) {
        let own = rcgen::generate_simple_self_signed(["localhost".to_owned()]);
        let own = own.expect("a certificate should be made");
        let file = Path::new(env!("CARGO_TARGET_TMPDIR")).join(file);
        std::fs::write(&file, own.cert.pem()).expect("the certificate should be written");
        // SAFETY: nextest gives each test a process of its own, and the runtime of this one has started
        // no other thread yet, so nothing reads the environment meanwhile.
        unsafe { std::env::set_var("SSL_CERT_FILE", &file) };

        let key = PrivateKeyDer::Pkcs8(own.signing_key.serialize_der().into());
        let provider = Arc::new(aws_lc_rs::default_provider());
        let config = ServerConfig::builder_with_provider(provider);
        let config = config.with_safe_default_protocol_versions();
        let config = config.expect("the versions should be supported");
        let config = config.with_no_client_auth();
        let config = config.with_single_cert(vec![own.cert.der().clone()], key);
        let mut config = config.expect("the certificate should fit its key");
        config.alpn_protocols = protocols
            .iter()
            .map(|name| name.as_bytes().to_vec())
            .collect();
        let tls = TlsAcceptor::from(Arc::new(config));

        let listener = TcpListener::bind("127.0.0.1:0").await;
        let listener = listener.expect("a port should be free");
        let address = listener.local_addr().expect("it should have an address");
        let endpoint = Arc::clone(self);
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let mut open = JoinSet::new();
            loop {
                let (stream, _) = listener.accept().await.expect("a client should connect");
                open.spawn(Arc::clone(&endpoint).serve(stream, tls.clone()));
            }
        });
        let transport = HttpTransport::create(&format!("https://localhost:{}", address.port()));
        (transport.expect("the URL should be valid"), tasks)
    }

    async fn serve(self: Arc<Self>, stream: TcpStream, tls: TlsAcceptor) {
        let stream = tls.accept(stream).await;
        let stream = stream.expect("the client should trust the certificate");
        self.seen().connections.push(Instant::now());
        let is_http2 = stream.get_ref().1.alpn_protocol() == Some(b"h2");
        let stream = TokioIo::new(stream);
        let frozen = Arc::new(Notify::new());
        let service = service_fn(|request| Arc::clone(&self).answer(request, Arc::clone(&frozen)));
        // How a connection ends is up to the client, and an error here is one of its ways. The
        // assertions are about what arrived.
        if is_http2 {
            let http = http2::Builder::new(TokioExecutor::new());
            let mut connection = std::pin::pin!(http.serve_connection(stream, service));
            tokio::select! {
                _ = connection.as_mut() => {}
                // It is not polled again, and holds the socket.
                () = frozen.notified() => std::future::pending().await,
            }
        } else {
            let _ = http1::Builder::new()
                .serve_connection(stream, service)
                .await;
        }
    }

    async fn answer(
        self: Arc<Self>,
        request: Request<Incoming>,
        frozen: Arc<Notify>,
    ) -> Result<Response<Full<Bytes>>, Infallible> {
        let count = {
            let mut seen = self.seen();
            seen.versions.push(request.version());
            seen.versions.len()
        };
        if self.freeze_at == Some(count) {
            self.seen().frozen = Some(Instant::now());
            frozen.notify_one();
            std::future::pending::<()>().await;
        }
        let body = request.into_body().collect().await;
        let body = body.expect("the request should arrive").to_bytes();
        let reply = self.node.send(body).await;
        let reply = reply.expect("the node should answer");
        Ok(Response::new(Full::new(reply)))
    }
}

/// Blocks 0 to 12, final up to 8.
fn world() -> World {
    let world = World::new(&[0, 6, 2, 13, 1, 3, 0, 2, 5, 1, 7, 2]);
    world.node.change(|chain| chain.finalize(8));
    world
}

#[tokio::test(start_paused = true)]
async fn run_with_a_node_that_offers_http2_sends_all_over_one_connection() {
    //* Given
    let world = world();
    let endpoint = Endpoint::new(&world.node, None);
    let (transport, _tasks) = endpoint
        .start(&["h2", "http/1.1"], "offers-http2.pem")
        .await;

    //* When
    world.run_through_to(transport, [13; 3]).await;

    //* Then
    world.assert_equals_chain().await;
    let seen = endpoint.seen();
    assert!(
        seen.versions.len() > 13,
        "each block is asked for: {seen:?}"
    );
    assert!(
        seen.versions
            .iter()
            .all(|version| *version == Version::HTTP_2),
        "every request should be HTTP/2: {seen:?}"
    );
    assert_eq!(seen.connections.len(), 1, "they should share a connection");
}

#[tokio::test(start_paused = true)]
async fn send_with_a_node_that_offers_only_http1_returns_the_body() {
    //* Given
    let world = world();
    let endpoint = Endpoint::new(&world.node, None);
    let (transport, _tasks) = endpoint.start(&["http/1.1"], "offers-http1.pem").await;
    let request = r#"[{"jsonrpc":"2.0","id":0,"method":"eth_chainId","params":[]}]"#;

    //* When
    let result = transport.send(Bytes::from(request)).await;

    //* Then
    let reply = result.expect("the reply should arrive");
    let expected = world.node.send(Bytes::from(request)).await;
    assert_eq!(
        reply,
        expected.expect("the node should answer"),
        "it should be what the node says"
    );
    assert_eq!(endpoint.seen().versions, [Version::HTTP_11]);
}

#[tokio::test(start_paused = true)]
async fn run_with_a_frozen_http2_connection_goes_on_over_a_new_one() {
    //* Given
    let world = world();
    let endpoint = Endpoint::new(&world.node, Some(5));
    let (transport, _tasks) = endpoint.start(&["h2", "http/1.1"], "freezes.pem").await;

    //* When
    world.run_through_to(transport, [13; 3]).await;

    //* Then
    world.assert_equals_chain().await;
    let seen = endpoint.seen();
    assert_eq!(seen.connections.len(), 2, "one should replace the other");
    let frozen = seen.frozen.expect("the first connection should be frozen");
    let after = seen.connections[1] - frozen;
    assert!(
        after <= GIVEN_UP + REPEATED,
        "a new connection should come soon, not after {after:?}"
    );
}
