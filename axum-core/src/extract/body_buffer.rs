//! Terminal, limit-aware accumulation of a request body.
//!
//! The [`Bytes`](crate::extract::Bytes) and [`BytesMut`] extractors buffer the
//! whole request body. This module is the single driver that pulls frames for
//! those extractors. A read has exactly one terminal outcome:
//!
//! - the body is fully consumed and an [`BodyAccumulator`] with the bytes is
//!   returned (success),
//! - the limit is exceeded or the body fails and the error propagates
//!   (rejection; the underlying stream is dropped by the `?` return),
//! - the read future is cancelled while pending and is dropped (cancellation;
//!   the owned [`Body`] and its stream are dropped with it, so reading stops
//!   and the temporary stream is released).
//!
//! The byte budget is enforced by [`http_body_util::Limited`] while frames are
//! polled, before a frame is copied into the accumulation buffer, so an
//! oversized body cannot drive a large allocation first. The canonical
//! [`http_body_util::LengthLimitError`] source is preserved for rejection
//! classification.

use crate::{body::Body, Error};
use bytes::{BufMut, Bytes, BytesMut};
use http_body_util::{BodyExt as _, Limited};

/// Incremental buffer for the data frames of one request body.
#[derive(Debug, Default)]
pub(crate) struct BodyAccumulator {
    buf: BytesMut,
}

impl BodyAccumulator {
    fn new() -> Self {
        Self {
            buf: BytesMut::new(),
        }
    }

    /// Append one data frame. Non-data frames are filtered by the driver.
    fn push(&mut self, data: Bytes) {
        self.buf.put(data);
    }

    /// Consume the accumulator into a contiguous [`Bytes`] buffer.
    pub(crate) fn into_bytes(self) -> Bytes {
        self.buf.freeze()
    }

    /// Consume the accumulator into the underlying [`BytesMut`] buffer.
    pub(crate) fn into_bytes_mut(self) -> BytesMut {
        self.buf
    }
}

/// Pull every frame from `body` and accumulate its data frames.
///
/// When `limit` is `Some`, the body is wrapped in [`Limited`] so the budget is
/// enforced before any frame reaches the accumulator. When `limit` is `None`
/// the default body limit was explicitly disabled.
pub(crate) async fn accumulate_body(
    body: Body,
    limit: Option<usize>,
) -> Result<BodyAccumulator, Error> {
    let mut acc = BodyAccumulator::new();

    match limit {
        None => read_frames(body, &mut acc).await?,
        Some(limit) => {
            // Re-box the limited body as an axum [`Body`] so its error type is
            // the stable `crate::Error` chain used by rejection mapping.
            let limited = Body::new(Limited::new(body, limit));
            read_frames(limited, &mut acc).await?;
        }
    }

    Ok(acc)
}

async fn read_frames(mut body: Body, acc: &mut BodyAccumulator) -> Result<(), Error> {
    loop {
        // `frame().await` yields `Option<Result<Frame, Error>>`; `transpose`
        // turns it into `Result<Option<Frame>, Error>` so a body error ends the
        // read immediately and the owned body is dropped by the caller.
        let Some(frame) = body.frame().await.transpose()? else {
            break;
        };

        let Ok(data) = frame.into_data() else {
            // Ignore trailers / non-data frames until the body ends, matching
            // the previous `Bytes` behaviour.
            continue;
        };

        acc.push(data);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body::{Frame, SizeHint};
    use std::future::Future as _;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::task::{Context, Poll};

    /// A body that yields controlled frames and records when it is dropped.
    struct ScriptedBody {
        frames: Vec<Result<Frame<Bytes>, Error>>,
        drop_count: Arc<AtomicUsize>,
    }

    impl http_body::Body for ScriptedBody {
        type Data = Bytes;
        type Error = Error;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            if self.frames.is_empty() {
                Poll::Ready(None)
            } else {
                Poll::Ready(Some(self.frames.remove(0)))
            }
        }

        fn size_hint(&self) -> SizeHint {
            SizeHint::default()
        }
    }

    impl Drop for ScriptedBody {
        fn drop(&mut self) {
            self.drop_count.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct PendingBody {
        drop_count: Arc<AtomicUsize>,
    }

    impl http_body::Body for PendingBody {
        type Data = Bytes;
        type Error = Error;

        fn poll_frame(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            Poll::Pending
        }
    }

    impl Drop for PendingBody {
        fn drop(&mut self) {
            self.drop_count.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn data_frame(bytes: &'static [u8]) -> Result<Frame<Bytes>, Error> {
        Ok(Frame::data(Bytes::from_static(bytes)))
    }

    #[test]
    fn accumulator_freezes_and_converts() {
        let mut acc = BodyAccumulator::new();
        acc.push(Bytes::from_static(b"hello"));
        acc.push(Bytes::from_static(b" world"));
        assert_eq!(&acc.into_bytes()[..], b"hello world");

        let mut acc = BodyAccumulator::new();
        acc.push(Bytes::from_static(b"abc"));
        assert_eq!(&acc.into_bytes_mut()[..], b"abc");
    }

    #[tokio::test]
    async fn reads_all_frames_without_limit() {
        let dropped = Arc::new(AtomicUsize::new(0));
        let body = Body::new(ScriptedBody {
            frames: vec![
                data_frame(b"abc"),
                Ok(Frame::trailers(http::HeaderMap::new())),
                data_frame(b"def"),
            ],
            drop_count: dropped.clone(),
        });

        let acc = accumulate_body(body, None).await.unwrap();
        assert_eq!(&acc.into_bytes()[..], b"abcdef");
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn over_limit_terminates_rejected_with_stable_length_source_and_releases_body() {
        let dropped = Arc::new(AtomicUsize::new(0));
        // First frame exactly fills the 4-byte budget; the second frame crosses
        // it. `Limited` rejects the second frame before it is buffered.
        let body = Body::new(ScriptedBody {
            frames: vec![data_frame(b"abcd"), data_frame(b"overflow")],
            drop_count: dropped.clone(),
        });

        let err = accumulate_body(body, Some(4)).await.unwrap_err();
        let source = std::error::Error::source(&err).expect("error has a source chain");
        assert!(
            source.is::<http_body_util::LengthLimitError>(),
            "expected LengthLimitError in source chain, got: {err}"
        );

        // The read terminated and the temporary stream/body was released.
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cancelled_read_drops_and_releases_pending_body() {
        use futures_util::task::noop_waker;

        let dropped = Arc::new(AtomicUsize::new(0));
        let body = Body::new(PendingBody {
            drop_count: dropped.clone(),
        });

        let fut = accumulate_body(body, Some(1024));
        let mut fut = Box::pin(fut);

        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(fut.as_mut().poll(&mut cx).is_pending());

        // Cancellation drops the read future; the owned body/stream is released.
        drop(fut);
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }
}
