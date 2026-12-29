//! The way of one extractor to the node: real HTTP, which can stop between two looks at the chain.

use std::sync::{
    Arc,
    Mutex,
    PoisonError,
};

use bytes::Bytes;
use tokio::sync::watch;
use zoubun_extractor_evm_rpc::rpc::{
    HttpTransport,
    Transport,
    TransportError,
};

/// Every look at the head of the chain asks for this block, and nothing else does.
const LOOK: &str = "[\"latest\",false]";

/// Clones share everything.
#[derive(Debug, Clone)]
pub struct Wire {
    http: HttpTransport,
    state: Arc<State>,
}

#[derive(Debug, Default)]
struct State {
    held: watch::Sender<bool>,
    looks: watch::Sender<Looks>,
    /// The requests that were answered, and the replies.
    exchanges: Mutex<Vec<(String, String)>>,
}

#[derive(Debug, Clone, Copy, Default)]
struct Looks {
    waiting: usize,
    answered: usize,
}

impl Wire {
    pub fn new(url: &str) -> Self {
        Self {
            http: HttpTransport::create(url).expect("the URL should be valid"),
            state: Arc::default(),
        }
    }

    /// Lets no further look at the chain through.
    pub fn hold(&self) {
        self.state.held.send_replace(true);
    }

    /// Goes on, beginning with the looks that wait.
    pub fn release(&self) {
        self.state.held.send_replace(false);
    }

    /// Whether a look waits. The extractor has handed on all that it saw in the one before.
    pub fn is_waiting(&self) -> bool {
        self.state.looks.borrow().waiting > 0
    }

    /// How many looks at the chain were answered.
    pub fn looks(&self) -> usize {
        self.state.looks.borrow().answered
    }

    /// The requests that were answered, and the replies.
    pub fn exchanges(&self) -> Vec<(String, String)> {
        let exchanges = self.state.exchanges.lock();
        exchanges.unwrap_or_else(PoisonError::into_inner).clone()
    }

    async fn pass(&self) {
        self.state.looks.send_modify(|looks| looks.waiting += 1);
        let mut held = self.state.held.subscribe();
        let passed = held.wait_for(|held| !held).await;
        passed.expect("the sender should live as long as this");
        self.state.looks.send_modify(|looks| looks.waiting -= 1);
    }
}

impl Transport for Wire {
    async fn send(&self, body: Bytes) -> Result<Bytes, TransportError> {
        let request = String::from_utf8_lossy(&body).into_owned();
        let is_look = request.contains(LOOK);
        if is_look {
            self.pass().await;
        }
        let reply = self.http.send(body).await?;
        let exchange = (request, String::from_utf8_lossy(&reply).into_owned());
        let exchanges = self.state.exchanges.lock();
        exchanges
            .unwrap_or_else(PoisonError::into_inner)
            .push(exchange);
        if is_look {
            self.state.looks.send_modify(|looks| looks.answered += 1);
        }
        Ok(reply)
    }
}
