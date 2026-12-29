//! The seam to the node: a request goes out as bytes, and a reply comes back as bytes.

use std::time::Duration;

use bytes::Bytes;
use reqwest::{
    StatusCode,
    Url,
    header::CONTENT_TYPE,
};

/// How long a shared connection may be silent, with requests open, until the node is asked for a sign
/// of life.
pub(super) const SILENCE: Duration = Duration::from_secs(10);

/// How long that sign may take. With [`SILENCE`], less than a request may take by default, so that a
/// request which finds the connection dead fails with it and is repeated on a new one.
pub(super) const SIGN_OF_LIFE: Duration = Duration::from_secs(10);

/// Carries one JSON-RPC request to a node.
///
/// It neither repeats a request nor limits how long one takes. The [`Client`](super::Client) does.
pub trait Transport: Send + Sync {
    /// Sends the body of a request, and returns the body of the reply.
    fn send(&self, body: Bytes) -> impl Future<Output = Result<Bytes, TransportError>> + Send;
}

/// Why a [`Transport`] brought no reply, or a [subscription](super::NewHeads) no notification.
///
/// Opaque on purpose: the client reads only whether to try again, and the messages.
// A deliberate exception to the ban on erased errors: no caller above the seam matches on what went
// wrong, and naming its type would put a parameter on every error above it.
pub struct TransportError {
    source: Box<dyn std::error::Error + Send + Sync + 'static>,
    transient: bool,
}

impl TransportError {
    /// A failure that the same request may not meet again.
    pub fn transient(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self {
            source: Box::new(err),
            transient: true,
        }
    }

    /// A failure that every repetition would meet.
    pub fn permanent(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self {
            source: Box::new(err),
            transient: false,
        }
    }

    /// Whether the same request may succeed later.
    pub const fn is_transient(&self) -> bool {
        self.transient
    }
}

impl std::fmt::Debug for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.source, f)
    }
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.source, f)
    }
}

impl std::error::Error for TransportError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.source()
    }
}

/// JSON-RPC over HTTP.
///
/// It accepts compressed replies, and takes plain ones from a node that has no others. Over TLS it
/// uses HTTP/2 if the node does, so all requests share a connection. When that one goes silent for 10
/// seconds and then does not answer a ping for another 10, it is given up, and the next request opens
/// a new one.
///
/// The URL often holds a key, so neither an error nor the `Debug` form shows it.
#[derive(Clone)]
pub struct HttpTransport {
    http: reqwest::Client,
    url: Url,
}

impl HttpTransport {
    /// Reaches the node at `url`. Sends nothing yet.
    ///
    /// # Errors
    ///
    /// Fails if `url` is not an `http` or `https` URL, or if TLS cannot be set up.
    pub fn create(url: &str) -> Result<Self, HttpTransportError> {
        let url = url.parse::<Url>().ok();
        let url = url.filter(|url| matches!(url.scheme(), "http" | "https"));
        let url = url.ok_or(HttpTransportError::Url)?;
        // A request that times out only ends its own stream. Without the pings, every later one would
        // go to the same dead connection.
        let http = reqwest::Client::builder()
            .http2_keep_alive_interval(SILENCE)
            .http2_keep_alive_timeout(SIGN_OF_LIFE)
            .build();
        let http = http.map_err(HttpTransportError::Client)?;
        Ok(Self { http, url })
    }
}

/// Errors returned by [`HttpTransport::create`].
#[derive(Debug, thiserror::Error)]
pub enum HttpTransportError {
    /// The text is not a URL, or one of another scheme
    ///
    /// It is not repeated here, because it may hold a key.
    #[error("the endpoint is not an http or https URL")]
    Url,

    /// The HTTP client could not be set up
    #[error("failed to set up the HTTP client")]
    Client(#[source] reqwest::Error),
}

impl std::fmt::Debug for HttpTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpTransport").finish_non_exhaustive()
    }
}

impl Transport for HttpTransport {
    async fn send(&self, body: Bytes) -> Result<Bytes, TransportError> {
        let request = self.http.post(self.url.clone());
        let request = request.header(CONTENT_TYPE, "application/json").body(body);
        let failed = |err: reqwest::Error| TransportError::transient(err.without_url());
        let reply = request.send().await.map_err(failed)?;
        let status = reply.status();
        if status.is_success() {
            return reply.bytes().await.map_err(failed);
        }
        Err(status_error(status))
    }
}

/// The failure that an HTTP status other than the wanted one is.
pub(super) fn status_error(status: StatusCode) -> TransportError {
    let err = StatusError(status);
    match status {
        StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS => {
            TransportError::transient(err)
        }
        _ if status.is_server_error() => TransportError::transient(err),
        _ => TransportError::permanent(err),
    }
}

/// The node answered with another HTTP status than the one that was needed
#[derive(Debug, thiserror::Error)]
#[error("the node answered with HTTP status {0}")]
struct StatusError(StatusCode);
