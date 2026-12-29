//! The seam to the threads that decode: where the bytes of a block become rows.

/// One decode. It awaits nothing, and touches nothing but the reply that it owns.
pub type Decode = Box<dyn FnOnce() + Send>;

/// Runs the decodes of a [`Client`](super::Client).
///
/// It need not limit how many run at once. The client does, with
/// [`max_decodes`](super::Options::max_decodes).
pub trait DecodePool: std::fmt::Debug + Send + Sync {
    /// Runs `decode`, now or later. One that panics, or is dropped before it has run, ends the
    /// extraction with [`DecodeLost`](super::RpcError::DecodeLost).
    fn run(&self, decode: Decode);
}

/// The blocking threads of tokio, so that nothing else waits for a decode.
#[derive(Debug, Clone, Copy, Default)]
pub struct BlockingPool;

impl DecodePool for BlockingPool {
    fn run(&self, decode: Decode) {
        // Nothing can stop a decode that runs, so there is no use in owning it. The client waits for
        // its result, and a client that is gone needs none.
        drop(tokio::task::spawn_blocking(decode));
    }
}

/// The task that needs the rows. For a runtime whose order of events has to repeat, which no other
/// thread may then decide.
#[derive(Debug, Clone, Copy, Default)]
pub struct Inline;

impl DecodePool for Inline {
    fn run(&self, decode: Decode) {
        decode();
    }
}
