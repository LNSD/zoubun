//! The seam to a subscription: the node says that there is a new head, and nothing else is heard.

use bytes::Bytes;
use futures::{
    SinkExt as _,
    StreamExt as _,
    future::BoxFuture,
    stream::{
        self,
        BoxStream,
    },
};
use reqwest::{
    StatusCode,
    Upgraded,
    Url,
    header::{
        CONNECTION,
        SEC_WEBSOCKET_ACCEPT,
        SEC_WEBSOCKET_KEY,
        SEC_WEBSOCKET_VERSION,
        UPGRADE,
    },
    redirect,
};
use serde_json::json;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        self,
        Message,
        Utf8Bytes,
        handshake::{
            client::generate_key,
            derive_accept_key,
        },
        protocol::Role,
    },
};

use super::{
    Answer,
    Call,
    is_outage_code,
    transport::{
        SIGN_OF_LIFE,
        SILENCE,
        TransportError,
        status_error,
    },
};

const SUBSCRIBE: &str = "eth_subscribe";
const NOTIFICATION: &str = "eth_subscription";

/// One item for each notification, until the subscription ends. An error is the last item.
pub type Notifications = BoxStream<'static, Result<(), TransportError>>;

/// Tells when a node has a new head.
///
/// It neither subscribes again nor limits how long that takes. The extractor does. What the node says
/// of the head is not passed on, because every block is read by number from the
/// [`Transport`](super::Transport).
pub trait NewHeads: std::fmt::Debug + Send + Sync {
    /// Opens one subscription.
    ///
    /// # Errors
    ///
    /// A [permanent](TransportError::permanent) error says that the node refuses to be subscribed to.
    /// Any other failure is [transient](TransportError::transient).
    fn subscribe(&self) -> BoxFuture<'_, Result<Notifications, TransportError>>;
}

/// The `newHeads` subscription over a WebSocket.
///
/// A connection that is silent for 10 seconds, and then does not answer a ping for another 10, has
/// ended.
///
/// The URL often holds a key, so neither an error nor the `Debug` form shows it. For the same reason
/// an error has the code of a refusal and not the text that came with it.
#[derive(Clone)]
pub struct WsNewHeads {
    http: reqwest::Client,
    /// With the scheme of the HTTP request that opens a WebSocket.
    url: Url,
}

impl WsNewHeads {
    /// Reaches the node at `url`. Connects to nothing yet.
    ///
    /// # Errors
    ///
    /// Fails if `url` is not a `ws` or `wss` URL, or if TLS cannot be set up.
    pub fn create(url: &str) -> Result<Self, WsNewHeadsError> {
        // Why it is no URL is of no use without the text, which must not be shown.
        let mut url = url.parse::<Url>().map_err(|_| WsNewHeadsError::Url)?;
        let scheme = match url.scheme() {
            "ws" => "http",
            "wss" => "https",
            _ => return Err(WsNewHeadsError::Url),
        };
        url.set_scheme(scheme).map_err(|()| WsNewHeadsError::Url)?;
        // HTTP/2 has no such upgrade. A redirect would hand the request, and its key, to another host.
        let http = reqwest::Client::builder()
            .http1_only()
            .redirect(redirect::Policy::none())
            .build();
        let http = http.map_err(WsNewHeadsError::Client)?;
        Ok(Self { http, url })
    }

    /// Opens the WebSocket.
    // By hand, because `client_async` of tungstenite logs the whole request at trace level, and the
    // key with it. This way the TLS setup is that of the HTTP client, too.
    async fn connect(&self) -> Result<Connection, TransportError> {
        let failed = |err: reqwest::Error| TransportError::transient(err.without_url());
        let key = generate_key();
        let request = self.http.get(self.url.clone());
        let request = request
            .header(CONNECTION, "Upgrade")
            .header(UPGRADE, "websocket")
            .header(SEC_WEBSOCKET_VERSION, "13")
            .header(SEC_WEBSOCKET_KEY, &key);
        let reply = request.send().await.map_err(failed)?;
        if reply.status() != StatusCode::SWITCHING_PROTOCOLS {
            return Err(status_error(reply.status()));
        }
        let accept = reply.headers().get(SEC_WEBSOCKET_ACCEPT);
        if accept.is_none_or(|accept| *accept != derive_accept_key(key.as_bytes())) {
            return Err(TransportError::transient(WsError::Handshake));
        }
        let stream = reply.upgrade().await.map_err(failed)?;
        let socket = WebSocketStream::from_raw_socket(stream, Role::Client, None).await;
        Ok(Connection(socket))
    }
}

/// Errors returned by [`WsNewHeads::create`].
#[derive(Debug, thiserror::Error)]
pub enum WsNewHeadsError {
    /// The text is not a URL, or one of another scheme
    ///
    /// It is not repeated here, because it may hold a key.
    #[error("the endpoint is not a ws or wss URL")]
    Url,

    /// The HTTP client could not be set up
    #[error("failed to set up the HTTP client")]
    Client(#[source] reqwest::Error),
}

impl std::fmt::Debug for WsNewHeads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WsNewHeads").finish_non_exhaustive()
    }
}

impl NewHeads for WsNewHeads {
    fn subscribe(&self) -> BoxFuture<'_, Result<Notifications, TransportError>> {
        Box::pin(async {
            let mut connection = self.connect().await?;
            connection.subscribe().await.map_err(|err| match err {
                WsError::Refused { code } if !is_outage_code(code) => {
                    TransportError::permanent(err)
                }
                err => TransportError::transient(err),
            })?;
            let notifications = stream::try_unfold(connection, |mut connection| async {
                let notified = connection.notified().await;
                notified.map_err(TransportError::transient)?;
                Ok(Some(((), connection)))
            });
            Ok(notifications.boxed())
        })
    }
}

/// An open WebSocket.
struct Connection(WebSocketStream<Upgraded>);

impl Connection {
    /// Asks for the new heads, and waits until the node agrees.
    async fn subscribe(&mut self) -> Result<(), WsError> {
        let call = Call::new(SUBSCRIBE, json!(["newHeads"])).numbered(0);
        // SAFETY: the call holds strings and a number, which always serialize.
        let call = serde_json::to_string(&call).expect("a request should serialize");
        let sent = self.0.send(Message::text(call)).await;
        sent.map_err(WsError::Socket)?;
        loop {
            let text = self.text().await?;
            // The cause could quote what the node sent.
            let answer: Answer = serde_json::from_str(&text).map_err(|_| WsError::Reply)?;
            if let Some(error) = answer.error {
                return Err(WsError::Refused { code: error.code });
            }
            if answer.id == Some(0) {
                return answer.result.map(|_| ()).ok_or(WsError::Reply);
            }
        }
    }

    /// Waits for the next notification. The connection has no other subscription than the one.
    async fn notified(&mut self) -> Result<(), WsError> {
        loop {
            let text = self.text().await?;
            let request = serde_json::from_str::<Request>(&text);
            if request.is_ok_and(|request| request.method == NOTIFICATION) {
                return Ok(());
            }
        }
    }

    /// Waits for the next text, and makes sure meanwhile that somebody is there to send it.
    async fn text(&mut self) -> Result<Utf8Bytes, WsError> {
        let mut is_asked = false;
        loop {
            let limit = if is_asked { SIGN_OF_LIFE } else { SILENCE };
            match tokio::time::timeout(limit, self.0.next()).await {
                Ok(Some(Ok(Message::Text(text)))) => return Ok(text),
                Ok(Some(Ok(Message::Close(frame)))) => {
                    let code = frame.map(|frame| frame.code.into());
                    return Err(WsError::Closed { code });
                }
                Ok(Some(Ok(_))) => is_asked = false,
                Ok(Some(Err(err))) => return Err(WsError::Socket(err)),
                Ok(None) => return Err(WsError::Closed { code: None }),
                Err(_) if is_asked => return Err(WsError::Silent),
                Err(_) => {
                    let ping = self.0.send(Message::Ping(Bytes::new())).await;
                    ping.map_err(WsError::Socket)?;
                    is_asked = true;
                }
            }
        }
    }
}

/// What a message from the node is, if it is not an answer.
#[derive(serde::Deserialize)]
struct Request {
    method: String,
}

/// Why there is no subscription, or none any more
#[derive(Debug, thiserror::Error)]
enum WsError {
    /// Whoever answered does not speak WebSocket
    #[error("the endpoint did not complete the WebSocket handshake")]
    Handshake,

    /// The node answered with an error
    #[error("the node refused '{SUBSCRIBE}' with code {code}")]
    Refused {
        /// The code
        code: i64,
    },

    /// The reply is not one to the subscription
    #[error("the reply of the node to '{SUBSCRIBE}' makes no sense")]
    Reply,

    /// The node closed the connection
    #[error("the node closed the WebSocket with code {code:?}")]
    Closed {
        /// The code, if it gave one
        code: Option<u16>,
    },

    /// Nothing came, not even the answer to a ping
    #[error("the WebSocket went silent")]
    Silent,

    /// The connection broke
    #[error("the WebSocket failed")]
    Socket(#[source] tungstenite::Error),
}
