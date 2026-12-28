//! Writing one file in chunks, without holding all of it in memory.
//!
//! The decisions are in [`upload`](super::upload). This module performs them on the backend and
//! keeps what the state machine must not see: the upload handle, the parts in flight and the
//! errors of the backend.

use std::{
    collections::VecDeque,
    future::poll_fn,
    num::NonZeroUsize,
    sync::Arc,
    task::Poll,
};

use bytes::Bytes;
use futures::{
    StreamExt as _,
    stream::FuturesUnordered,
};
use object_store::{
    MultipartUpload,
    ObjectStore,
    ObjectStoreExt as _,
    PutResult,
    UploadPart,
    path::Path,
};

use super::{
    create::{
        self,
        CreateError,
    },
    upload::{
        Action,
        Answer,
        Event,
        Upload,
    },
};

/// One file that is written in chunks and appears whole when it is closed.
///
/// A table format builds its own writer on this trait.
pub trait FileWrite: Send {
    /// Appends `chunk`. Waits while as many parts as allowed are being stored.
    ///
    /// Must be polled to its end. If the future is dropped before, nobody knows how much of the
    /// chunk was taken, and every later call fails.
    ///
    /// # Errors
    ///
    /// After any error the writer has ended, and the file must be written again under a new
    /// [`FileId`](crate::FileId). The failure can belong to an earlier chunk.
    fn write(&mut self, chunk: Bytes) -> impl Future<Output = Result<(), WriteError>> + Send;

    /// Stores what is left and makes the file visible with all of its bytes. Ends the writer.
    ///
    /// # Errors
    ///
    /// Those of [`Files::create`](super::Files::create). None of them says that the file is absent:
    /// after [`Indeterminate`](CreateError::Indeterminate) it may exist, whole. A writer that had
    /// already ended answers `Indeterminate` too.
    fn close(&mut self) -> impl Future<Output = Result<Written, CreateError>> + Send;

    /// Gives the file up and asks the backend to remove the parts it stored. Ends the writer.
    ///
    /// Best effort: a failure is not reported, and parts can stay behind. Does nothing after the
    /// writer has ended.
    fn abort(&mut self) -> impl Future<Output = ()> + Send;
}

/// What the backend stored for a closed file.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Written {
    /// The size of the content in bytes.
    pub size: u64,
    /// The ETag, if the backend reported one.
    pub e_tag: Option<String>,
    /// The version, if the backend reported one.
    pub version: Option<String>,
}

/// How a [`Writer`] cuts a file into parts.
///
/// The writer holds up to `part_size * (max_in_flight + 1)` bytes, and the chunk it was given last.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WriterOptions {
    /// The size of every part but the last, in bytes. A smaller file is stored by one request.
    ///
    /// Real stores refuse a part below 5 MiB that is not the last. They also limit the number of
    /// parts, S3 to 10,000, so this size limits the size of a file.
    pub part_size: NonZeroUsize,
    /// How many parts are stored at once, at most.
    pub max_in_flight: NonZeroUsize,
}

impl Default for WriterOptions {
    /// Parts of 8 MiB, four at once.
    fn default() -> Self {
        Self {
            part_size: const { NonZeroUsize::new(8 * 1024 * 1024).expect("8 MiB is non-zero") },
            max_in_flight: const { NonZeroUsize::new(4).expect("4 is non-zero") },
        }
    }
}

/// Writes one file. Returned by [`Files::writer`](super::Files::writer).
///
/// A file smaller than one part is created by one conditional put when it is closed, exactly as
/// [`Files::create`](super::Files::create) does. A larger one is a multipart upload to the file's
/// own name. In both cases the file appears whole when it is closed, or not at all.
///
/// # One writer per ID
///
/// **It does not arbitrate between two writers of one [`FileId`](crate::FileId).** Object stores
/// complete an upload over whatever has the name. Both writers can return `Ok`, and the file is
/// then the one that was completed last. The caller must use each ID for one upload only, and never
/// for a file that exists.
///
/// # Progress
///
/// The writer spawns no task, so parts are transferred only while one of its calls is polled.
///
/// # Dropping it
///
/// A writer that is dropped before `close` leaves no file. If it had begun an upload, it leaves the
/// parts, which are invisible and still cost storage. [`abort`](FileWrite::abort) asks for their
/// removal; after a crash only a lifecycle rule of the bucket removes them.
#[derive(Debug)]
pub struct Writer {
    backend: Arc<dyn ObjectStore>,
    key: Path,
    state: Upload,
    /// The upload at the backend, while it is open.
    upload: Option<Box<dyn MultipartUpload>>,
    parts: FuturesUnordered<UploadPart>,
}

impl Writer {
    pub(super) fn new(backend: Arc<dyn ObjectStore>, key: Path, options: WriterOptions) -> Self {
        Self {
            backend,
            key,
            state: Upload::new(options.part_size, options.max_in_flight),
            upload: None,
            parts: FuturesUnordered::new(),
        }
    }

    /// Performs one call: every action the state machine asks for, until it answers.
    ///
    /// Returns what the backend said of the stored file, if this call stored it. An error is `None`
    /// when the backend was not at fault: the writer had ended before.
    async fn run(&mut self, call: Event) -> Result<Option<PutResult>, Option<Failure>> {
        let mut stored = None;
        let mut failure = None;
        let mut actions = VecDeque::from(self.state.step(call));
        while let Some(action) = actions.pop_front() {
            let event = match action {
                Action::Put(content) => {
                    let content = content.into_iter().collect();
                    match create::put(self.backend.as_ref(), &self.key, content).await {
                        Ok(result) => {
                            stored = Some(result);
                            Event::Stored
                        }
                        Err(err) => {
                            failure = Some(Failure::Put(err));
                            Event::Failed
                        }
                    }
                }
                Action::Open => match self.backend.put_multipart(&self.key).await {
                    Ok(upload) => {
                        self.upload = Some(upload);
                        Event::Opened
                    }
                    Err(err) => {
                        failure = Some(Failure::Upload(err));
                        Event::Failed
                    }
                },
                Action::StorePart(part) => {
                    let part = part.into_iter().collect();
                    self.parts.push(open(&mut self.upload).put_part(part));
                    continue;
                }
                Action::AwaitPart => part_event(self.parts.next().await, &mut failure),
                Action::PollPart => {
                    let ready = poll_fn(|cx| match self.parts.poll_next_unpin(cx) {
                        Poll::Ready(answer) => Poll::Ready(answer),
                        Poll::Pending => Poll::Ready(None),
                    });
                    part_event(ready.await, &mut failure)
                }
                Action::Complete => match open(&mut self.upload).complete().await {
                    Ok(result) => {
                        stored = Some(result);
                        Event::Stored
                    }
                    Err(err) => {
                        failure = Some(Failure::Upload(err));
                        Event::Failed
                    }
                },
                Action::Abort => {
                    // Dropped first: a part that is still being sent could arrive after the abort.
                    self.parts.clear();
                    // The error is lost on purpose. The caller already gets the failure that led
                    // here, or asked for a best effort, and the parts are left to the bucket's
                    // lifecycle rule either way.
                    let _ = open(&mut self.upload).abort().await;
                    Event::Aborted
                }
                Action::Answer(Answer::Done) => return Ok(stored),
                Action::Answer(Answer::Failed) => return Err(failure),
            };
            actions.extend(self.state.step(event));
        }
        Err(failure)
    }
}

impl FileWrite for Writer {
    async fn write(&mut self, chunk: Bytes) -> Result<(), WriteError> {
        match self.run(Event::Write(chunk)).await {
            Ok(_) => Ok(()),
            Err(Some(Failure::Put(err) | Failure::Upload(err))) => Err(WriteError::Failed(err)),
            Err(None) => Err(WriteError::Ended),
        }
    }

    async fn close(&mut self) -> Result<Written, CreateError> {
        match self.run(Event::Close).await {
            Ok(Some(PutResult { e_tag, version, .. })) => Ok(Written {
                size: self.state.written(),
                e_tag,
                version,
            }),
            Err(Some(Failure::Put(err))) => Err(CreateError::of_put(err)),
            Err(Some(Failure::Upload(err))) => Err(CreateError::Indeterminate(err)),
            Ok(None) | Err(None) => Err(CreateError::Indeterminate(object_store::Error::Generic {
                store: "zoubun-file-store",
                source: Box::new(WriteError::Ended),
            })),
        }
    }

    async fn abort(&mut self) {
        // The state machine answers an abort with success, and has no error to lose.
        let _ = self.run(Event::Abort).await;
    }
}

/// Errors returned by [`FileWrite::write`].
#[derive(Debug, thiserror::Error)]
pub enum WriteError {
    /// The backend refused the upload or one of its parts
    ///
    /// The part can hold bytes of an earlier chunk. The upload was aborted and the file does not
    /// become visible.
    #[error("Failed to store a part of the file")]
    Failed(#[source] object_store::Error),

    /// The writer had failed, or was closed, aborted or cancelled before this call
    ///
    /// Nothing was sent, except the abort of an upload whose last call was cancelled.
    #[error("The writer has already ended")]
    Ended,
}

/// Which request failed. A put that finds a file wrote nothing, but the same answer to a completion
/// says nothing about this file: S3 clients report every conflict as `AlreadyExists`.
#[derive(Debug)]
enum Failure {
    Put(object_store::Error),
    Upload(object_store::Error),
}

fn part_event(answer: Option<object_store::Result<()>>, failure: &mut Option<Failure>) -> Event {
    match answer {
        Some(Ok(())) => Event::PartStored,
        Some(Err(err)) => {
            *failure = Some(Failure::Upload(err));
            Event::Failed
        }
        None => Event::NoPartReady,
    }
}

fn open(upload: &mut Option<Box<dyn MultipartUpload>>) -> &mut dyn MultipartUpload {
    // SAFETY: the state machine asks for a part, a completion or an abort only after
    // `Event::Opened`, which `Writer::run` reports right after it set the upload. Nothing unsets it.
    upload
        .as_deref_mut()
        .expect("the upload should have been opened")
}
