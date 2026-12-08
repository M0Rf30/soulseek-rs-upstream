//! Where a download's bytes go, and where in the file they start.
//!
//! By default a download is streamed into a `.part` file in a directory and
//! renamed when complete. A caller that stores its files some other way —
//! object storage, an archive, a database — hands the client a
//! [`DownloadSink`] instead and receives the bytes as they arrive.

use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use crate::types::DownloadMetadata;

/// A destination for one download's bytes.
///
/// The client calls [`write_at`](Self::write_at) with the absolute offset of
/// each chunk — a transfer started at offset `N` writes first at `N` — and
/// then exactly one of [`finish`](Self::finish) (every byte arrived) or
/// [`abort`](Self::abort) (the transfer failed, was cancelled, or never
/// started). A sink serves one transfer: it is not offered again if the
/// download is retried.
///
/// The methods run on the transfer's thread, `finish` and `abort` sometimes
/// with the client's download list locked: they must return promptly and must
/// not call back into the [`Client`](crate::Client).
pub trait DownloadSink: Send {
    /// Store `buf` at byte `offset` of the file.
    ///
    /// # Errors
    /// Any error fails the download.
    fn write_at(&mut self, offset: u64, buf: &[u8]) -> io::Result<()>;

    /// The whole file has been written.
    ///
    /// # Errors
    /// An error fails the download.
    fn finish(&mut self) -> io::Result<()>;

    /// The transfer ended without completing. Whatever was written is
    /// incomplete.
    fn abort(&mut self);
}

/// Where a download is delivered.
#[non_exhaustive]
pub enum DownloadTarget {
    /// Stream into a `.part` file in this directory (created on demand) and
    /// rename it to the remote file's basename when complete.
    Dir(PathBuf),
    /// Hand the bytes to the caller.
    Sink(Box<dyn DownloadSink>),
}

impl std::fmt::Debug for DownloadTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Dir(dir) => f.debug_tuple("Dir").field(dir).finish(),
            Self::Sink(_) => f.write_str("Sink(..)"),
        }
    }
}

/// What to do with bytes a previous attempt already delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RetryPolicy {
    /// Continue from them: a directory target resumes its `.part` file, a
    /// sink target starts at its `start_offset`.
    #[default]
    Resume,
    /// Discard them and fetch the whole file.
    Overwrite,
}

/// Everything [`Client::download_with_options`](crate::Client::download_with_options)
/// can be told about one download.
#[derive(Debug)]
pub struct DownloadOptions {
    /// Where the bytes go.
    pub target: DownloadTarget,
    /// The byte to start fetching from. A sink target is first written at this
    /// offset (it already holds everything before it); a directory target
    /// resumes from the smaller of this and its `.part` file's length.
    /// `None` leaves it to the target.
    pub start_offset: Option<u64>,
    /// Whether to build on earlier bytes or start over.
    pub retry: RetryPolicy,
    /// What the search result said about the file.
    pub metadata: DownloadMetadata,
}

impl DownloadOptions {
    /// Download into `dir`, resuming a partial file there.
    #[must_use]
    pub fn to_dir(dir: impl Into<PathBuf>) -> Self {
        Self::with_target(DownloadTarget::Dir(dir.into()))
    }

    /// Deliver the download to `sink`.
    #[must_use]
    pub fn to_sink(sink: Box<dyn DownloadSink>) -> Self {
        Self::with_target(DownloadTarget::Sink(sink))
    }

    fn with_target(target: DownloadTarget) -> Self {
        Self {
            target,
            start_offset: None,
            retry: RetryPolicy::default(),
            metadata: DownloadMetadata::default(),
        }
    }
}

/// A sink that aborts itself if the last holder lets go before a transfer
/// took it.
struct SinkCell(Mutex<Option<Box<dyn DownloadSink>>>);

impl Drop for SinkCell {
    fn drop(&mut self) {
        let sink = self.0.get_mut().unwrap_or_else(PoisonError::into_inner);
        if let Some(mut sink) = sink.take() {
            sink.abort();
        }
    }
}

/// How a download is to be delivered.
///
/// Carried by the download itself so that whichever connection ends up
/// carrying it finds it. Built by
/// [`Client::download_with_options`](crate::Client::download_with_options);
/// the default is a download into the download's directory.
#[derive(Clone, Default)]
pub struct Delivery {
    sink: Option<Arc<SinkCell>>,
    pub(crate) start_offset: Option<u64>,
    pub(crate) retry: RetryPolicy,
}

impl std::fmt::Debug for Delivery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Delivery")
            .field("sink", &self.sink.is_some())
            .field("start_offset", &self.start_offset)
            .field("retry", &self.retry)
            .finish()
    }
}

impl Delivery {
    /// The delivery `options` ask for, and the directory a [`DownloadTarget::Dir`]
    /// names (empty for a sink).
    pub(crate) fn from_options(
        options: DownloadOptions,
    ) -> (Self, String, DownloadMetadata) {
        let DownloadOptions {
            target,
            start_offset,
            retry,
            metadata,
        } = options;
        let (sink, directory) = match target {
            DownloadTarget::Dir(dir) => {
                (None, dir.to_string_lossy().into_owned())
            }
            DownloadTarget::Sink(sink) => (
                Some(Arc::new(SinkCell(Mutex::new(Some(sink))))),
                String::new(),
            ),
        };
        (
            Self {
                sink,
                start_offset,
                retry,
            },
            directory,
            metadata,
        )
    }

    /// Whether the bytes go to a sink rather than a file.
    pub(crate) const fn is_sink(&self) -> bool {
        self.sink.is_some()
    }

    /// The sink, for the one transfer that streams into it.
    pub(crate) fn take_sink(&self) -> Option<Box<dyn DownloadSink>> {
        self.sink
            .as_ref()?
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    /// The download is over: tell a sink no transfer used that it never will.
    pub(crate) fn release(&self) {
        if let Some(mut sink) = self.take_sink() {
            sink.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Counting(Arc<AtomicUsize>);

    impl DownloadSink for Counting {
        fn write_at(&mut self, _: u64, _: &[u8]) -> io::Result<()> {
            Ok(())
        }
        fn finish(&mut self) -> io::Result<()> {
            Ok(())
        }
        fn abort(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn delivery(aborts: &Arc<AtomicUsize>) -> Delivery {
        Delivery::from_options(DownloadOptions::to_sink(Box::new(Counting(
            aborts.clone(),
        ))))
        .0
    }

    #[test]
    fn a_sink_nobody_used_is_aborted_once_however_many_copies_there_were() {
        let aborts = Arc::new(AtomicUsize::new(0));
        let delivery = delivery(&aborts);
        let copy = delivery.clone();
        drop(delivery);
        assert_eq!(aborts.load(Ordering::SeqCst), 0, "a copy still holds it");
        drop(copy);
        assert_eq!(aborts.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn releasing_aborts_an_unused_sink_and_a_taken_one_is_the_takers() {
        let aborts = Arc::new(AtomicUsize::new(0));
        let unused = delivery(&aborts);
        unused.release();
        unused.release();
        assert_eq!(aborts.load(Ordering::SeqCst), 1);
        assert!(unused.take_sink().is_none());

        let used = delivery(&aborts);
        let taken = used.take_sink();
        assert!(taken.is_some());
        used.release();
        drop(used);
        assert_eq!(
            aborts.load(Ordering::SeqCst),
            1,
            "the transfer that took it decides its fate"
        );
    }

    #[test]
    fn a_directory_target_carries_its_path_and_no_sink() {
        let (delivery, directory, _) =
            Delivery::from_options(DownloadOptions::to_dir("/tmp/music"));
        assert_eq!(directory, "/tmp/music");
        assert!(!delivery.is_sink());
        assert!(delivery.take_sink().is_none());
    }
}
