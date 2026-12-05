//! Connection-scoped lifecycle shared by every layer of a connection.
//!
//! A [`ConnectionLifecycle`] is created once per accepted connection by
//! [`crate::serve`] and inserted into every request's extensions. Handlers and
//! upgraded sessions can extract it (via the `FromRequestParts` implementation
//! provided for `axum-core`, or via axum's `Extension` extractor) and bind their
//! background work — event sources, heartbeat/ping timers, channel tasks — to
//! its cancellation token.
//!
//! The lifecycle moves through the phases named by [`LifecyclePhase`]:
//!
//! ```text
//! Upgrade -> Open -> Closing -> Closed
//! ```
//!
//! - `Upgrade` is the initial phase: the connection was accepted and the request
//!   (or a WebSocket upgrade) is being negotiated.
//! - `Open` is entered once the connection (or an upgraded session) is serving,
//!   typically when the first response chunk is produced or the WebSocket socket
//!   is ready.
//! - `Closing`/`Closed` are reached when the connection task ends, when an
//!   upgraded session's callback returns, or when the application explicitly
//!   finishes the lifecycle. Closing the lifecycle cancels its
//!   [`CancellationToken`], which wakes every task bound to it.
//!
//! For a WebSocket upgrade the HTTP/1 connection driver finishes as soon as the
//! upgraded socket is handed off, so the upgrade path *claims* the lifecycle
//! ([`ConnectionLifecycle::claim_upgrade`]) and owns its transition to `Closed`
//! for the lifetime of the WebSocket session. The connection task only closes
//! lifecycles that were not claimed by an upgrade.
//!
//! # Terminal states
//!
//! Every session can end in exactly one [`TerminalOutcome`]: [`Success`],
//! [`Failed`], or [`Cancelled`]. The outcome is recorded once (the first call
//! wins) and remains observable via [`ConnectionLifecycle::terminal_outcome`],
//! giving callers a verifiable terminal state even after the connection is gone.
//!
//! # Commitment rule for responses
//!
//! Once the first response chunk has been sent the HTTP response is committed:
//! its status line and headers can no longer be replaced. Errors that occur
//! afterwards must only be recorded as diagnostics (for example via
//! [`tracing`]); the stream is then terminated. Before the first chunk, a handler
//! can still return a clear error response instead of a streaming body.

use std::{
    fmt,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use axum_core::response::{IntoResponse, Response};
use futures_core::Stream;
use http::StatusCode;
use http_body::Frame;
use pin_project_lite::pin_project;
use tokio::sync::watch;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

/// The phase of a [`ConnectionLifecycle`].
///
/// The phases are ordered `Upgrade -> Open -> Closing -> Closed`; transitions
/// are driven by the server and by the session handler.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum LifecyclePhase {
    /// The connection was accepted and the request or upgrade is being negotiated.
    Upgrade,
    /// The connection or upgraded session is open and serving.
    Open,
    /// The session is closing; no new work should be started.
    Closing,
    /// The session has fully terminated and its cancellation token is cancelled.
    Closed,
}

impl fmt::Display for LifecyclePhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Upgrade => "upgrade",
            Self::Open => "open",
            Self::Closing => "closing",
            Self::Closed => "closed",
        };
        f.write_str(name)
    }
}

/// The terminal outcome of a connection/session.
///
/// This is the verifiable terminal state of a session: every lifecycle finishes
/// with exactly one of these outcomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum TerminalOutcome {
    /// The session completed normally (its stream ended or its handler returned
    /// after a clean close).
    Success,
    /// The session terminated because an error occurred (upgrade failure,
    /// event-source error, transport error).
    Failed,
    /// The session was cancelled: the client closed/disconnected, the server
    /// force-closed the connection, or the application cancelled it explicitly.
    Cancelled,
}

impl fmt::Display for TerminalOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Success => "success",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        };
        f.write_str(name)
    }
}

/// Storage for the terminal outcome; `0` means not recorded yet.
const OUTCOME_UNSET: u8 = 0;
const OUTCOME_SUCCESS: u8 = 1;
const OUTCOME_FAILED: u8 = 2;
const OUTCOME_CANCELLED: u8 = 3;

fn outcome_to_bits(outcome: TerminalOutcome) -> u8 {
    match outcome {
        TerminalOutcome::Success => OUTCOME_SUCCESS,
        TerminalOutcome::Failed => OUTCOME_FAILED,
        TerminalOutcome::Cancelled => OUTCOME_CANCELLED,
    }
}

fn bits_to_outcome(bits: u8) -> Option<TerminalOutcome> {
    match bits {
        OUTCOME_SUCCESS => Some(TerminalOutcome::Success),
        OUTCOME_FAILED => Some(TerminalOutcome::Failed),
        OUTCOME_CANCELLED => Some(TerminalOutcome::Cancelled),
        _ => None,
    }
}

#[derive(Debug)]
struct LifecycleInner {
    token: CancellationToken,
    phase_tx: watch::Sender<LifecyclePhase>,
    /// A receiver kept alive for the whole lifecycle. Tokio's `watch::Sender::send`
    /// discards the value when no receivers exist, so the sender alone cannot
    /// reliably track the phase. Additional receivers come from
    /// [`ConnectionLifecycle::subscribe_phase`].
    #[allow(dead_code)]
    phase_rx: watch::Receiver<LifecyclePhase>,
    outcome: std::sync::atomic::AtomicU8,
    upgrade_claimed: std::sync::atomic::AtomicBool,
}

/// A cloneable handle to the lifecycle of one connection (or upgraded session).
///
/// Cloning a [`ConnectionLifecycle`] shares the same underlying state: cancelling
/// or finishing one clone affects every clone, including the one stored in the
/// request extensions.
///
/// The handle is `Send + Sync + 'static` and can be stored in application state,
/// moved into spawned tasks, or extracted from a request.
#[derive(Clone)]
pub struct ConnectionLifecycle {
    inner: std::sync::Arc<LifecycleInner>,
}

impl fmt::Debug for ConnectionLifecycle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionLifecycle")
            .field("phase", &self.phase())
            .field("outcome", &self.terminal_outcome())
            .field("cancelled", &self.is_cancelled())
            .field("upgrade_claimed", &self.upgrade_claimed())
            .finish()
    }
}

impl Default for ConnectionLifecycle {
    fn default() -> Self {
        Self::new()
    }
}

impl ConnectionLifecycle {
    /// Create a new lifecycle in the [`LifecyclePhase::Upgrade`] phase.
    #[must_use]
    pub fn new() -> Self {
        let (phase_tx, phase_rx) = watch::channel(LifecyclePhase::Upgrade);
        Self {
            inner: std::sync::Arc::new(LifecycleInner {
                token: CancellationToken::new(),
                phase_tx,
                phase_rx,
                outcome: std::sync::atomic::AtomicU8::new(OUTCOME_UNSET),
                upgrade_claimed: std::sync::atomic::AtomicBool::new(false),
            }),
        }
    }

    /// The current phase.
    #[must_use]
    pub fn phase(&self) -> LifecyclePhase {
        *self.inner.phase_tx.borrow()
    }

    /// Subscribe to phase changes.
    ///
    /// The receiver always holds the latest phase; transitions that happen
    /// without an await point may be coalesced. Use [`Self::phase`] for the
    /// current value and record transitions in application code if an
    /// exhaustive log is required.
    #[must_use]
    pub fn subscribe_phase(&self) -> watch::Receiver<LifecyclePhase> {
        self.inner.phase_tx.subscribe()
    }

    /// Return the cancellation token bound to this lifecycle.
    ///
    /// Cloning the token is cheap; tasks can await `token.cancelled()` or use
    /// [`CancellationToken::run_until_cancelled`] to bind their work to the
    /// lifecycle. Cancelling the token (directly or via [`Self::finish`]) stops
    /// every task observing it.
    #[must_use]
    pub fn token(&self) -> CancellationToken {
        self.inner.token.clone()
    }

    /// Wait until the lifecycle is cancelled.
    pub async fn cancelled(&self) {
        self.inner.token.cancelled().await;
    }

    /// Whether the lifecycle's cancellation token has been cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.inner.token.is_cancelled()
    }

    /// The recorded terminal outcome, if any.
    ///
    /// The first outcome recorded via [`Self::finish`] or
    /// [`Self::record_outcome`] wins; later calls do not overwrite it.
    #[must_use]
    pub fn terminal_outcome(&self) -> Option<TerminalOutcome> {
        bits_to_outcome(self.inner.outcome.load(std::sync::atomic::Ordering::SeqCst))
    }

    /// Whether the lifecycle has reached [`LifecyclePhase::Closed`].
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.phase() == LifecyclePhase::Closed
    }

    /// Transition from [`LifecyclePhase::Upgrade`] to [`LifecyclePhase::Open`].
    ///
    /// This is a no-op once the lifecycle has moved past `Upgrade`; in
    /// particular it never reopens a closing/closed lifecycle.
    pub fn mark_open(&self) {
        if self.phase() == LifecyclePhase::Upgrade {
            let _ = self.inner.phase_tx.send(LifecyclePhase::Open);
        }
    }

    /// Transition to [`LifecyclePhase::Closing`] unless already closed.
    pub fn begin_closing(&self) {
        if !self.is_closed() {
            let _ = self.inner.phase_tx.send(LifecyclePhase::Closing);
        }
    }

    /// Record a terminal outcome without changing the phase or cancelling.
    ///
    /// The first recorded outcome wins. This is intended for session handlers
    /// that classify their own termination (success / failure / cancellation)
    /// before the server closes the lifecycle.
    pub fn record_outcome(&self, outcome: TerminalOutcome) {
        let bits = outcome_to_bits(outcome);
        let _ = self.inner.outcome.compare_exchange(
            OUTCOME_UNSET,
            bits,
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
        );
    }

    /// Finish the lifecycle: record `outcome` (first wins), move through
    /// [`LifecyclePhase::Closing`] to [`LifecyclePhase::Closed`], and cancel the
    /// token so all bound work stops.
    ///
    /// This is idempotent and safe to call from both the connection task and a
    /// session handler.
    pub fn finish(&self, outcome: TerminalOutcome) {
        self.record_outcome(outcome);
        self.begin_closing();
        self.inner.token.cancel();
        let _ = self.inner.phase_tx.send(LifecyclePhase::Closed);
    }

    /// Mark that an upgraded session (WebSocket) has taken ownership of this
    /// lifecycle.
    ///
    /// After this call the connection task no longer closes the lifecycle when
    /// the HTTP/1 connection driver finishes its upgrade handoff; the upgrade
    /// task drives the lifecycle to `Closed` when the session callback ends.
    pub fn claim_upgrade(&self) {
        self.inner
            .upgrade_claimed
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether [`Self::claim_upgrade`] was called.
    #[must_use]
    pub fn upgrade_claimed(&self) -> bool {
        self.inner
            .upgrade_claimed
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Spawn a background task that is automatically stopped when the lifecycle
    /// is cancelled.
    ///
    /// The task is raced against the lifecycle token: when the lifecycle closes,
    /// the future is dropped (and any cooperative work inside it is aborted at
    /// its next await point). This is the recommended way to run per-connection
    /// event sources and ping/heartbeat timers so that client disconnects or
    /// server shutdown cannot leave them running.
    ///
    /// The spawned task must be `Send + 'static`; callers that need to observe
    /// completion (for example to release a permit or remove a cache entry) can
    /// hold their own guards or use [`Self::token`] directly.
    pub fn spawn<F>(&self, future: F) -> tokio::task::JoinHandle<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let token = self.inner.token.clone();
        // `run_until_cancelled` drops `future` (and its cooperative work) as
        // soon as the lifecycle token is cancelled, without requiring tokio's
        // `macros` feature in this crate's library build.
        tokio::spawn(async move {
            token.run_until_cancelled(future).await;
        })
    }

    /// Wrap a stream so that it terminates (`Poll::Ready(None)`) once the
    /// lifecycle is cancelled.
    ///
    /// Items produced by the inner stream are passed through unchanged,
    /// including errors; cancellation only forces a clean end. This lets plain
    /// text streams, SSE event streams and file streams share the connection
    /// lifecycle without changing their wire format.
    pub fn bind_stream<S>(&self, stream: S) -> LifecycleStream<S> {
        LifecycleStream::new(stream, &self.inner.token)
    }
}

/// Rejection returned when a [`ConnectionLifecycle`] is extracted from a
/// request that was not served by [`crate::serve`] (for example an in-process
/// `Router::oneshot` call).
///
/// Real servers always insert the lifecycle; this error makes the missing
/// context explicit instead of panicking.
#[derive(Debug, Clone, Copy, Default)]
#[non_exhaustive]
pub struct ConnectionLifecycleUnavailable;

impl fmt::Display for ConnectionLifecycleUnavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("connection lifecycle is not available for this request")
    }
}

impl std::error::Error for ConnectionLifecycleUnavailable {}

impl IntoResponse for ConnectionLifecycleUnavailable {
    fn into_response(self) -> Response {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "connection lifecycle is not available",
        )
            .into_response()
    }
}

impl<S> axum_core::extract::FromRequestParts<S> for ConnectionLifecycle
where
    S: Send + Sync,
{
    type Rejection = ConnectionLifecycleUnavailable;

    async fn from_request_parts(
        parts: &mut http::request::Parts,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        parts
            .extensions
            .get::<Self>()
            .cloned()
            .ok_or(ConnectionLifecycleUnavailable)
    }
}

pin_project! {
    /// A stream bound to a [`ConnectionLifecycle`] via
    /// [`ConnectionLifecycle::bind_stream`].
    #[derive(Debug)]
    pub struct LifecycleStream<S> {
        #[pin]
        inner: S,
        #[pin]
        cancel: WaitForCancellationFutureOwned,
    }
}

impl<S> LifecycleStream<S> {
    fn new(inner: S, token: &CancellationToken) -> Self {
        Self {
            inner,
            cancel: token.clone().cancelled_owned(),
        }
    }
}

impl<S> Stream for LifecycleStream<S>
where
    S: Stream,
{
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();

        if this.cancel.poll(cx).is_ready() {
            return Poll::Ready(None);
        }

        this.inner.poll_next(cx)
    }
}

pin_project! {
    /// Response body wrapper that observes the connection lifecycle.
    ///
    /// It drives the lifecycle into [`LifecyclePhase::Open`] when the first data
    /// frame is produced (the response commitment point) and forwards every
    /// frame unchanged. Body errors after the first chunk are recorded as
    /// diagnostics; the error itself is still propagated to hyper so existing
    /// connection/error semantics are preserved.
    #[derive(Debug)]
    pub(crate) struct LifecycleBody<B> {
        #[pin]
        inner: B,
        lifecycle: ConnectionLifecycle,
        opened: bool,
    }
}

impl<B> LifecycleBody<B> {
    /// Wrap `inner` and associate it with `lifecycle`.
    pub(crate) fn new(inner: B, lifecycle: ConnectionLifecycle) -> Self {
        Self {
            inner,
            lifecycle,
            opened: false,
        }
    }
}

impl<B> http_body::Body for LifecycleBody<B>
where
    B: http_body::Body,
    B::Error: fmt::Debug,
{
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.project();

        match this.inner.poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if !*this.opened && frame.is_data() {
                    *this.opened = true;
                    this.lifecycle.mark_open();
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(error))) => {
                if *this.opened {
                    // The response is committed: headers and status are already
                    // on the wire, so the response cannot be replaced. Record
                    // the diagnostic only; hyper handles the broken stream.
                    trace!(
                        "streaming response body failed after the first chunk; \
                         leaving the committed response unchanged: {error:?}"
                    );
                } else {
                    trace!("response body failed before the first chunk was sent: {error:?}");
                }
                Poll::Ready(Some(Err(error)))
            }
            other => other,
        }
    }

    #[inline]
    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }

    #[inline]
    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[test]
    fn phase_starts_at_upgrade_and_transitions_once() {
        let lc = ConnectionLifecycle::new();
        assert_eq!(lc.phase(), LifecyclePhase::Upgrade);
        assert_eq!(lc.terminal_outcome(), None);
        assert!(!lc.is_cancelled());
        assert!(!lc.upgrade_claimed());

        lc.mark_open();
        assert_eq!(lc.phase(), LifecyclePhase::Open);

        // mark_open must not reopen/change a lifecycle past Upgrade.
        lc.begin_closing();
        assert_eq!(lc.phase(), LifecyclePhase::Closing);
        lc.mark_open();
        assert_eq!(lc.phase(), LifecyclePhase::Closing);

        lc.finish(TerminalOutcome::Success);
        assert_eq!(lc.phase(), LifecyclePhase::Closed);
        assert!(lc.is_closed());
        assert!(lc.is_cancelled());
        assert_eq!(lc.terminal_outcome(), Some(TerminalOutcome::Success));
    }

    #[test]
    fn first_outcome_wins_and_finish_is_idempotent() {
        let lc = ConnectionLifecycle::new();
        lc.record_outcome(TerminalOutcome::Cancelled);
        lc.finish(TerminalOutcome::Failed);
        assert_eq!(lc.terminal_outcome(), Some(TerminalOutcome::Cancelled));

        lc.finish(TerminalOutcome::Success);
        assert_eq!(lc.terminal_outcome(), Some(TerminalOutcome::Cancelled));
        assert_eq!(lc.phase(), LifecyclePhase::Closed);
    }

    #[test]
    fn clones_share_state() {
        let lc = ConnectionLifecycle::new();
        let clone = lc.clone();
        clone.claim_upgrade();
        assert!(lc.upgrade_claimed());
        clone.finish(TerminalOutcome::Failed);
        assert!(lc.is_closed());
        assert_eq!(lc.terminal_outcome(), Some(TerminalOutcome::Failed));
    }

    #[tokio::test]
    async fn token_cancellation_wakes_waiters() {
        let lc = ConnectionLifecycle::new();
        let waiter = tokio::spawn({
            let lc = lc.clone();
            async move {
                lc.cancelled().await;
                42
            }
        });

        tokio::time::sleep(Duration::from_millis(10)).await;
        lc.finish(TerminalOutcome::Cancelled);
        assert_eq!(waiter.await.unwrap(), 42);
    }

    #[tokio::test]
    async fn spawned_task_is_stopped_when_lifecycle_closes() {
        let ticks = std::sync::Arc::new(AtomicUsize::new(0));
        let lc = ConnectionLifecycle::new();

        let ticks_for_task = ticks.clone();
        lc.spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(5));
            loop {
                interval.tick().await;
                ticks_for_task.fetch_add(1, Ordering::SeqCst);
            }
        });

        tokio::time::sleep(Duration::from_millis(30)).await;
        let running = ticks.load(Ordering::SeqCst);
        assert!(running >= 2, "task should have ticked: {running}");

        lc.finish(TerminalOutcome::Cancelled);
        // Give cancellation (and any tick already in flight) time to settle.
        tokio::time::sleep(Duration::from_millis(60)).await;
        let settled = ticks.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(
            ticks.load(Ordering::SeqCst),
            settled,
            "spawned task kept ticking after lifecycle closed"
        );
    }

    #[tokio::test]
    async fn bind_stream_ends_on_cancellation_and_passes_items() {
        use futures_util::stream;
        use futures_util::StreamExt as _;

        let lc = ConnectionLifecycle::new();
        let inner = stream::iter(vec![Ok::<_, std::convert::Infallible>(1), Ok(2)]);
        let bound = lc.bind_stream(inner);
        tokio::pin!(bound);
        assert_eq!(bound.next().await, Some(Ok(1)));
        assert_eq!(bound.next().await, Some(Ok(2)));
        assert_eq!(bound.next().await, None);

        // A pending infinite stream ends cleanly once cancelled.
        let lc2 = ConnectionLifecycle::new();
        let inner2 = stream::pending::<Result<u32, std::convert::Infallible>>();
        let bound2 = lc2.bind_stream(inner2);
        let read = tokio::spawn(async move {
            tokio::pin!(bound2);
            bound2.next().await
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        lc2.finish(TerminalOutcome::Cancelled);
        let item = tokio::time::timeout(Duration::from_secs(2), read)
            .await
            .expect("bound stream did not end after cancel")
            .unwrap();
        assert_eq!(item, None);
    }
}
