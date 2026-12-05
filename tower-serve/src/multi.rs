//! Transactional serving of several [`Listener`]s as one group.
//!
//! [`serve`](crate::serve) drives a single listener. This module adds the
//! multi-listener equivalent: every listener's accept loop is activated as one
//! transaction, a readiness signal fires only once *all* listeners are running,
//! and shutdown stops every listener from accepting new connections before
//! draining (or force-closing, after a bounded grace period) the connections
//! already in flight.
//!
//! The entry points are:
//!
//! * [`bind_all`] — bind several TCP addresses as a single transaction. If any
//!   bind fails, the listeners already opened are closed and the original
//!   [`io::Error`] is returned unchanged.
//! * [`serve_many`] — the builder-style entry point, mirroring
//!   [`serve`](crate::serve) but for a collection of listeners. It returns a
//!   [`ServeMany`] future whose [`ServeMany::ready`] signal can be awaited
//!   before the server is considered up.
//! * [`MultiServer`] / [`RunningMultiServer`] — the explicit start/handle API
//!   for callers that need to observe the lifecycle state, wait for readiness,
//!   and choose between an indefinite graceful drain and a bounded
//!   wait-then-force shutdown.
//!
//! All of the per-connection machinery (HTTP/1 and HTTP/2, TLS-shaped custom
//! IO, [`ConnectionLifetimeLimits`], per-connection cancellation tokens) is the
//! same one used by [`serve`](crate::serve); this module only coordinates the
//! listener set and the group-wide lifecycle.
//!
//! # Transactional startup
//!
//! Starting a group has two phases:
//!
//! 1. **Validation** — every listener's local address is read. This cannot open
//!    anything, so an error here (for example a listener whose setup fails) is
//!    returned directly with no group state.
//! 2. **Activation** — one accept-loop task is spawned per listener. Each loop
//!    reports that it has started; the group becomes ready only after every loop
//!    has reported. If activation is cancelled or fails before the commit
//!    point, the rollback guard cancels the shutdown tokens and aborts the
//!    spawned loops, which drops every listener and closes its socket. The
//!    first/original error is never replaced by a cleanup error.
//!
//! Once committed, repeated shutdown calls are idempotent: cancelling a
//! [`CancellationToken`] and waiting for the drain counters are repeatable, and
//! dropping the last handle performs the same rollback.
//!
//! # Shutdown
//!
//! A graceful shutdown (the default, and the same semantics as
//! [`Serve::with_graceful_shutdown`](crate::serve::Serve::with_graceful_shutdown))
//! cancels every accept loop (so no new connections are accepted) and asks each
//! connection to shut down gracefully, waiting for in-flight requests to finish
//! for as long as they take.
//!
//! [`RunningMultiServer::shutdown_with_timeout`] (and
//! [`ServeMany::with_shutdown_timeout`]) additionally bounds the drain: once the
//! grace period elapses, a force signal ends every remaining connection
//! immediately, so the shutdown future resolves deterministically even if a
//! handler is stuck.

use std::{
    convert::Infallible,
    error::Error as StdError,
    fmt,
    future::{Future, IntoFuture, Pending},
    io,
    marker::PhantomData,
    pin::pin,
    sync::{
        atomic::{AtomicU8, AtomicUsize, Ordering},
        Arc, Mutex as StdMutex,
    },
    time::Duration,
};

use axum_core::{extract::Request, response::Response};
use futures_util::future::{select, Either};
use http_body::Body as HttpBody;
use tokio::{
    sync::{watch, Notify},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use tower_service::Service;

use crate::{
    listener::Listener,
    serve::{handle_connection, ConnectionLifetimeLimits, Executor, IncomingStream, TokioExecutor},
};

/// Lifecycle state of a [`RunningMultiServer`].
///
/// The state advances `Starting -> Ready -> ShuttingDown -> Stopped`. A failed
/// [`MultiServer::start`] does not produce a handle; the error is returned to
/// the caller and all started resources are rolled back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum GroupState {
    /// Accept loops are being spawned and the readiness barrier is pending.
    Starting,
    /// Every listener's accept loop has started; the group is serving.
    Ready,
    /// Shutdown has been triggered: listeners no longer accept and connections
    /// are draining (or being force-closed).
    ShuttingDown,
    /// All accept loops and connection tasks have ended and all listeners are
    /// closed.
    Stopped,
}

impl GroupState {
    fn from_u8(value: u8) -> Self {
        match value {
            STATE_STARTING => Self::Starting,
            STATE_READY => Self::Ready,
            STATE_SHUTTING_DOWN => Self::ShuttingDown,
            _ => Self::Stopped,
        }
    }
}

const STATE_STARTING: u8 = 0;
const STATE_READY: u8 = 1;
const STATE_SHUTTING_DOWN: u8 = 2;
const STATE_STOPPED: u8 = 3;

/// How a bounded group shutdown ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DrainOutcome {
    /// Every connection finished within the grace period; the group drained
    /// cleanly.
    Drained,
    /// The grace period elapsed with connections still in flight; those
    /// connections were force-closed.
    Forced,
}

/// A readiness signal for a [`ServeMany`] group.
///
/// The signal is a cheap, cloneable watch receiver: [`Ready::is_ready`] reports
/// the current state without awaiting, and [`Ready::wait`] resolves once every
/// listener's accept loop has started. It never flips early: the sender only
/// marks the group ready after the per-listener barrier reaches zero.
#[derive(Clone, Debug)]
pub struct Ready {
    rx: watch::Receiver<bool>,
}

impl Ready {
    /// Returns `true` once all listeners have started.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        *self.rx.borrow()
    }

    /// Waits until all listeners have started.
    ///
    /// If the server is shut down before readiness is reported (which cannot
    /// happen for a successfully started group unless the sender is dropped),
    /// this returns as soon as the watch channel closes.
    pub async fn wait(&mut self) {
        while !*self.rx.borrow() {
            if self.rx.changed().await.is_err() {
                return;
            }
        }
    }
}

/// Bind several TCP addresses as a single transaction.
///
/// Each address is bound in order. If any bind fails, every listener already
/// created by this call is dropped (which closes its socket) and the original
/// [`io::Error`] from the failed bind is returned unchanged — its
/// [`io::ErrorKind`] and OS error code are preserved so callers can classify
/// the failure exactly as they would for a single [`tokio::net::TcpListener::bind`].
///
/// On success the returned listeners are all open and ready to be passed to
/// [`serve_many`] or [`MultiServer::new`]. Because binding itself is the
/// transaction boundary, a failed call never leaves a sibling listener bound.
///
/// # Example
///
/// ```no_run
/// # async {
/// use tower_serve::bind_all;
///
/// let listeners = bind_all(["127.0.0.1:0", "127.0.0.1:0"])
///     .await
///     .expect("all addresses must bind");
/// assert_eq!(listeners.len(), 2);
/// # };
/// ```
#[cfg(not(target_arch = "wasm32"))]
pub async fn bind_all<A>(
    addrs: impl IntoIterator<Item = A>,
) -> io::Result<Vec<tokio::net::TcpListener>>
where
    A: tokio::net::ToSocketAddrs,
{
    let mut listeners = Vec::new();
    for addr in addrs {
        match tokio::net::TcpListener::bind(addr).await {
            Ok(listener) => listeners.push(listener),
            Err(error) => {
                // Roll back every resource acquired by this transaction before
                // returning the original error. Dropping the vector closes the
                // sockets deterministically.
                drop(listeners);
                return Err(error);
            }
        }
    }
    Ok(listeners)
}

/// Shared coordination state of a running group.
///
/// Held behind an [`Arc`] by every [`RunningMultiServer`] clone. The accept
/// loops and connection tasks only receive clones of the tokens and the drain
/// receiver, so dropping the last handle runs [`Drop`] as the cancellation and
/// rollback path for handles that were abandoned without an explicit shutdown.
#[derive(Debug)]
struct GroupInner {
    /// Cancelled when graceful shutdown begins; accept loops select on it to
    /// stop accepting and per-connection child tokens trigger hyper's
    /// graceful shutdown.
    shutdown: CancellationToken,
    /// Cancelled when the drain grace period expires (or on abrupt drop);
    /// connection tasks select on its child tokens to break immediately.
    force: CancellationToken,
    /// Sender half of the connection-drain watch channel. Each accept loop
    /// holds a receiver clone and each connection task holds one too;
    /// [`watch::Sender::closed`] resolves once all of them are gone.
    close_tx: watch::Sender<()>,
    /// Handles of the per-listener accept-loop tasks, used for deterministic
    /// rollback (abort) and for joining during an explicit shutdown.
    loop_handles: StdMutex<Vec<JoinHandle<()>>>,
    state: AtomicU8,
}

impl Drop for GroupInner {
    fn drop(&mut self) {
        self.state.store(STATE_STOPPED, Ordering::SeqCst);
        // Trigger both paths so spawned loops and connection tasks wind down even
        // if the handle was dropped without an explicit shutdown. `cancel` is
        // idempotent and propagates to every child token.
        self.shutdown.cancel();
        self.force.cancel();
        if let Ok(mut handles) = self.loop_handles.lock() {
            for handle in handles.drain(..) {
                // Aborting the accept loop drops its listener, closing the
                // socket immediately.
                handle.abort();
            }
        }
    }
}

/// Counts how many accept loops have reported started; the last reporter wakes
/// the starter.
struct ReadyBarrier {
    remaining: AtomicUsize,
    notify: Notify,
}

impl ReadyBarrier {
    fn new(count: usize) -> Self {
        Self {
            remaining: AtomicUsize::new(count),
            notify: Notify::new(),
        }
    }

    fn mark_started(&self) {
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.notify.notify_one();
        }
    }

    async fn wait_all_started(&self) {
        while self.remaining.load(Ordering::Acquire) != 0 {
            self.notify.notified().await;
        }
    }
}

/// The running, cloneable handle to a transactionally started listener group.
///
/// Cloning the handle shares the same group state (the [`Arc`] inside); the
/// address list is cheap metadata and is cloned along with the handle when
/// `A: Clone`. Shutdown operations are idempotent and may be called
/// concurrently or repeatedly.
pub struct RunningMultiServer<A> {
    inner: Arc<GroupInner>,
    addrs: Vec<A>,
    ready: Ready,
}

impl<A: Clone> Clone for RunningMultiServer<A> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            addrs: self.addrs.clone(),
            ready: self.ready.clone(),
        }
    }
}

impl<A> RunningMultiServer<A> {
    /// Returns the readiness signal for this group.
    #[must_use]
    pub fn ready(&self) -> Ready {
        self.ready.clone()
    }

    /// Waits until every listener's accept loop has started.
    pub async fn wait_ready(&self) {
        let mut ready = self.ready.clone();
        ready.wait().await;
    }

    /// Returns the local addresses of all listeners in the group, in the same
    /// order the listeners were supplied.
    #[must_use]
    pub fn local_addrs(&self) -> &[A] {
        &self.addrs
    }

    /// Returns the current lifecycle state.
    #[must_use]
    pub fn state(&self) -> GroupState {
        GroupState::from_u8(self.inner.state.load(Ordering::SeqCst))
    }

    /// Stops accepting new connections and gracefully drains all connections.
    ///
    /// This waits for in-flight requests for as long as they take, matching the
    /// semantics of [`crate::serve::Serve::with_graceful_shutdown`]. The call is
    /// idempotent: repeating it (or calling it from several tasks) cancels the
    /// same tokens and waits on the same drain counters.
    pub async fn shutdown(&self) {
        self.inner
            .state
            .store(STATE_SHUTTING_DOWN, Ordering::SeqCst);
        self.inner.shutdown.cancel();
        let _ = self.inner.close_tx.closed().await;
        self.join_loops().await;
        self.inner.state.store(STATE_STOPPED, Ordering::SeqCst);
    }

    /// Stops accepting and waits up to `grace` for in-flight requests.
    ///
    /// If all connections finish within `grace`, returns [`DrainOutcome::Drained`].
    /// Otherwise the force signal is cancelled and every remaining connection
    /// is closed immediately; the call then waits for the tasks to wind down
    /// and returns [`DrainOutcome::Forced`]. This gives a deterministic upper
    /// bound on shutdown time even when a handler never completes.
    pub async fn shutdown_with_timeout(&self, grace: Duration) -> DrainOutcome {
        self.inner
            .state
            .store(STATE_SHUTTING_DOWN, Ordering::SeqCst);
        self.inner.shutdown.cancel();

        let outcome = match tokio::time::timeout(grace, self.inner.close_tx.closed()).await {
            Ok(()) => DrainOutcome::Drained,
            Err(_elapsed) => {
                self.inner.force.cancel();
                DrainOutcome::Forced
            }
        };

        // Wait for the force-close to propagate and all receivers/tasks to end.
        let _ = self.inner.close_tx.closed().await;
        self.join_loops().await;
        self.inner.state.store(STATE_STOPPED, Ordering::SeqCst);
        outcome
    }

    /// Immediately stops accepting and force-closes every connection.
    ///
    /// This triggers the same path as the grace timeout but without waiting.
    /// Use [`RunningMultiServer::closed`] or [`RunningMultiServer::shutdown`]
    /// afterwards to wait for full teardown.
    pub fn force_shutdown(&self) {
        self.inner
            .state
            .store(STATE_SHUTTING_DOWN, Ordering::SeqCst);
        self.inner.shutdown.cancel();
        self.inner.force.cancel();
    }

    /// Waits until every accept loop and every connection task has finished and
    /// every listener is closed.
    ///
    /// Returns immediately if shutdown has already completed.
    pub async fn closed(&self) {
        let _ = self.inner.close_tx.closed().await;
        self.join_loops().await;
    }

    async fn join_loops(&self) {
        let handles = {
            let mut guard = self
                .inner
                .loop_handles
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            std::mem::take(&mut *guard)
        };
        for handle in handles {
            let _ = handle.await;
        }
    }
}

impl<A> fmt::Debug for RunningMultiServer<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunningMultiServer")
            .field("state", &self.state())
            .field("listener_count", &self.addrs.len())
            .field("ready", &self.ready)
            .finish_non_exhaustive()
    }
}

/// Configuration and transactional starter for a group of listeners.
///
/// Construct with [`MultiServer::new`], optionally customize the executor and
/// per-connection lifetime limits, then call [`MultiServer::start`]. The
/// returned [`RunningMultiServer`] is the handle used for readiness, inspection
/// and shutdown.
///
/// For the simpler future-based usage mirroring [`serve`](crate::serve), see
/// [`serve_many`].
pub struct MultiServer<L, M, S, B, E = TokioExecutor> {
    listeners: Vec<L>,
    make_service: M,
    executor: E,
    limits: ConnectionLifetimeLimits,
    _marker: PhantomData<fn(B) -> S>,
}

impl<L, M, S, B> MultiServer<L, M, S, B, TokioExecutor>
where
    L: Listener,
{
    /// Creates a group serving `make_service` on every supplied listener.
    pub fn new<I>(listeners: I, make_service: M) -> Self
    where
        I: IntoIterator<Item = L>,
    {
        Self {
            listeners: listeners.into_iter().collect(),
            make_service,
            executor: TokioExecutor,
            limits: ConnectionLifetimeLimits::default(),
            _marker: PhantomData,
        }
    }
}

impl<L, M, S, B, E> MultiServer<L, M, S, B, E>
where
    L: Listener,
{
    /// Returns the local addresses of the configured listeners.
    ///
    /// This performs the same [`Listener::local_addr`] call that the
    /// transactional start uses as its validation phase.
    pub fn local_addrs(&self) -> io::Result<Vec<L::Addr>> {
        self.listeners.iter().map(Listener::local_addr).collect()
    }

    /// Provide a custom [`Executor`] for accept-loop and connection tasks.
    pub fn with_executor<E2>(self, executor: E2) -> MultiServer<L, M, S, B, E2>
    where
        E2: Executor,
    {
        MultiServer {
            listeners: self.listeners,
            make_service: self.make_service,
            executor,
            limits: self.limits,
            _marker: self._marker,
        }
    }

    /// Apply per-connection [`ConnectionLifetimeLimits`] to every connection in
    /// the group.
    #[must_use]
    pub fn connection_lifetime_limits(mut self, limits: ConnectionLifetimeLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Starts all listeners as one transaction.
    ///
    /// On success the group is ready (the readiness signal is already set) and
    /// the returned handle drives shutdown. On failure every resource opened
    /// during the attempt is rolled back and the original [`io::Error`] is
    /// returned; the caller may build a fresh [`MultiServer`] with new
    /// listeners and retry.
    pub async fn start(self) -> io::Result<RunningMultiServer<L::Addr>>
    where
        L::Addr: fmt::Debug + Send + Sync,
        M: for<'a> Service<IncomingStream<'a, L>, Error = Infallible, Response = S>
            + Send
            + 'static,
        for<'a> <M as Service<IncomingStream<'a, L>>>::Future: Send,
        S: Service<Request, Response = Response<B>, Error = Infallible> + Clone + Send + 'static,
        S::Future: Send,
        B: HttpBody + Send + 'static,
        B::Data: Send,
        B::Error: Into<Box<dyn StdError + Send + Sync>>,
        E: Executor,
    {
        let (ready_tx, ready_rx) = watch::channel(false);
        let runtime = start_group(
            self.listeners,
            self.make_service,
            self.executor,
            self.limits,
            ready_tx,
        )
        .await?;
        Ok(RunningMultiServer {
            inner: runtime.inner,
            addrs: runtime.addrs,
            ready: Ready { rx: ready_rx },
        })
    }
}

impl<L, M, S, B, E> fmt::Debug for MultiServer<L, M, S, B, E>
where
    L: fmt::Debug,
    M: fmt::Debug,
    E: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MultiServer")
            .field("listeners", &self.listeners)
            .field("make_service", &self.make_service)
            .field("executor", &self.executor)
            .field("connection_lifetime_limits", &self.limits)
            .finish()
    }
}

/// Future returned by [`serve_many`], mirroring [`crate::serve::Serve`] but for
/// a group of listeners.
#[must_use = "futures must be awaited or polled"]
pub struct ServeMany<L, M, S, B, E = TokioExecutor, F = Pending<()>> {
    listeners: Vec<L>,
    make_service: M,
    executor: E,
    limits: ConnectionLifetimeLimits,
    signal: Option<F>,
    shutdown_grace: Option<Duration>,
    ready_tx: watch::Sender<bool>,
    ready_rx: watch::Receiver<bool>,
    _marker: PhantomData<fn(B) -> S>,
}

/// Serve `make_service` on every listener in `listeners` as one transactional
/// group.
///
/// This is the multi-listener counterpart of [`crate::serve::serve`]. The
/// returned builder supports the same configuration knobs
/// ([`ServeMany::with_executor`] and
/// [`ServeMany::connection_lifetime_limits`]), plus
/// [`ServeMany::with_graceful_shutdown`] for a shutdown signal and
/// [`ServeMany::with_shutdown_timeout`] for a bounded drain with forced
/// close. Call [`ServeMany::ready`] before awaiting the future to obtain the
/// signal that fires only after every listener is up.
///
/// The future resolves to `io::Result<()>`: a transactional startup failure is
/// returned as the original error (with all opened resources rolled back),
/// while a normal shutdown resolves to `Ok(())`. Without a shutdown signal the
/// future stays pending until it is dropped or cancelled; dropping it tears the
/// whole group down.
///
/// # Example
///
/// ```no_run
/// use axum::{routing::get, Router};
/// use tower_serve::{bind_all, serve_many};
///
/// # async {
/// let app = Router::new().route("/", get(|| async { "Hello, World!" }));
/// let listeners = bind_all(["127.0.0.1:0", "127.0.0.1:0"]).await.unwrap();
///
/// let server = serve_many(listeners, app)
///     .with_graceful_shutdown(std::future::pending::<()>());
/// let mut ready = server.ready();
/// ready.wait().await;
///
/// server.await.unwrap();
/// # };
/// ```
pub fn serve_many<L, I, M, S, B>(
    listeners: I,
    make_service: M,
) -> ServeMany<L, M, S, B, TokioExecutor, Pending<()>>
where
    L: Listener,
    I: IntoIterator<Item = L>,
    M: for<'a> Service<IncomingStream<'a, L>, Error = Infallible, Response = S> + Send + 'static,
    for<'a> <M as Service<IncomingStream<'a, L>>>::Future: Send,
    S: Service<Request, Response = Response<B>, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
    B: HttpBody + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
{
    let (ready_tx, ready_rx) = watch::channel(false);
    ServeMany {
        listeners: listeners.into_iter().collect(),
        make_service,
        executor: TokioExecutor,
        limits: ConnectionLifetimeLimits::default(),
        signal: None,
        shutdown_grace: None,
        ready_tx,
        ready_rx,
        _marker: PhantomData,
    }
}

impl<L, M, S, B, E, F> ServeMany<L, M, S, B, E, F>
where
    L: Listener,
{
    /// Returns the readiness signal for the group.
    ///
    /// Call this before polling/awaiting the server future; the signal flips
    /// only after all listeners have started.
    #[must_use]
    pub fn ready(&self) -> Ready {
        Ready {
            rx: self.ready_rx.clone(),
        }
    }

    /// Returns the local addresses of the configured listeners.
    pub fn local_addrs(&self) -> io::Result<Vec<L::Addr>> {
        self.listeners.iter().map(Listener::local_addr).collect()
    }

    /// Provide a custom [`Executor`] for spawned tasks.
    pub fn with_executor<E2>(self, executor: E2) -> ServeMany<L, M, S, B, E2, F>
    where
        E2: Executor,
    {
        ServeMany {
            listeners: self.listeners,
            make_service: self.make_service,
            executor,
            limits: self.limits,
            signal: self.signal,
            shutdown_grace: self.shutdown_grace,
            ready_tx: self.ready_tx,
            ready_rx: self.ready_rx,
            _marker: self._marker,
        }
    }

    /// Apply per-connection [`ConnectionLifetimeLimits`].
    ///
    /// Can be called before or after [`ServeMany::with_graceful_shutdown`] and
    /// [`ServeMany::with_executor`], in any order.
    pub fn connection_lifetime_limits(mut self, limits: ConnectionLifetimeLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Bound the graceful drain after the shutdown signal.
    ///
    /// After the signal fires, the group waits at most `grace` for in-flight
    /// requests; connections still open afterwards are force-closed. Without
    /// this option the shutdown waits indefinitely, matching the existing
    /// single-listener graceful shutdown behaviour.
    ///
    /// This only affects shutdown triggered via
    /// [`ServeMany::with_graceful_shutdown`].
    pub fn with_shutdown_timeout(mut self, grace: Duration) -> Self {
        self.shutdown_grace = Some(grace);
        self
    }

    /// Arranges graceful shutdown when `signal` completes.
    ///
    /// This mirrors [`crate::serve::Serve::with_graceful_shutdown`]: the signal
    /// stops all accept loops and triggers graceful shutdown of every
    /// connection. Combine with [`ServeMany::with_shutdown_timeout`] to force
    /// close stuck connections after a bound.
    pub fn with_graceful_shutdown<F2>(self, signal: F2) -> ServeMany<L, M, S, B, E, F2>
    where
        F2: Future<Output = ()> + Send + 'static,
    {
        ServeMany {
            listeners: self.listeners,
            make_service: self.make_service,
            executor: self.executor,
            limits: self.limits,
            signal: Some(signal),
            shutdown_grace: self.shutdown_grace,
            ready_tx: self.ready_tx,
            ready_rx: self.ready_rx,
            _marker: self._marker,
        }
    }
}

impl<L, M, S, B, E, F> fmt::Debug for ServeMany<L, M, S, B, E, F>
where
    L: fmt::Debug,
    M: fmt::Debug,
    E: fmt::Debug,
    F: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServeMany")
            .field("listeners", &self.listeners)
            .field("make_service", &self.make_service)
            .field("executor", &self.executor)
            .field("connection_lifetime_limits", &self.limits)
            .field("shutdown_grace", &self.shutdown_grace)
            .finish_non_exhaustive()
    }
}

mod private {
    use std::{
        future::Future,
        pin::Pin,
        task::{Context, Poll},
    };

    use futures_core::future::BoxFuture;

    /// Boxed future returned by [`crate::multi::ServeMany`]'s [`IntoFuture`]
    /// implementation, mirroring the private wrapper in `serve.rs`.
    pub struct ServeManyFuture<T>(pub(super) BoxFuture<'static, T>);

    impl<T> Future for ServeManyFuture<T> {
        type Output = T;

        #[inline]
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            self.0.as_mut().poll(cx)
        }
    }

    impl<T> std::fmt::Debug for ServeManyFuture<T> {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("ServeManyFuture").finish_non_exhaustive()
        }
    }
}

impl<L, M, S, B, E, F> IntoFuture for ServeMany<L, M, S, B, E, F>
where
    L: Listener,
    L::Addr: fmt::Debug + Send + Sync,
    M: for<'a> Service<IncomingStream<'a, L>, Error = Infallible, Response = S> + Send + 'static,
    for<'a> <M as Service<IncomingStream<'a, L>>>::Future: Send,
    S: Service<Request, Response = Response<B>, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
    B: HttpBody + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
    E: Executor,
    F: Future<Output = ()> + Send + 'static,
{
    type Output = io::Result<()>;
    type IntoFuture = private::ServeManyFuture<io::Result<()>>;

    fn into_future(self) -> Self::IntoFuture {
        private::ServeManyFuture(Box::pin(run_serve_many(self)))
    }
}

/// The result of the transactional activation phase.
struct GroupRuntime<A> {
    inner: Arc<GroupInner>,
    addrs: Vec<A>,
}

/// Spawns one accept loop per listener and waits for the readiness barrier.
///
/// The validation of local addresses happens before any task is spawned. Once
/// the loops are spawned, the only remaining fallible-looking step is the
/// barrier; cancellation of this future drops the [`GroupInner`] held here (the
/// loops only hold token/receiver clones), whose [`Drop`] aborts the loops and
/// closes every listener — the rollback path.
async fn start_group<L, M, S, B, E>(
    listeners: Vec<L>,
    make_service: M,
    executor: E,
    limits: ConnectionLifetimeLimits,
    ready_tx: watch::Sender<bool>,
) -> io::Result<GroupRuntime<L::Addr>>
where
    L: Listener,
    L::Addr: fmt::Debug + Send + Sync,
    M: for<'a> Service<IncomingStream<'a, L>, Error = Infallible, Response = S> + Send + 'static,
    for<'a> <M as Service<IncomingStream<'a, L>>>::Future: Send,
    S: Service<Request, Response = Response<B>, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
    B: HttpBody + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
    E: Executor,
{
    if listeners.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "serve_many and MultiServer::start require at least one listener",
        ));
    }

    // Phase 1: validate every listener before activating anything. Returning
    // the `io::Error` from `local_addr` preserves the original error category.
    let mut addrs = Vec::with_capacity(listeners.len());
    for listener in &listeners {
        addrs.push(listener.local_addr()?);
    }

    let (close_tx, close_rx) = watch::channel(());
    let inner = Arc::new(GroupInner {
        shutdown: CancellationToken::new(),
        force: CancellationToken::new(),
        close_tx,
        loop_handles: StdMutex::new(Vec::new()),
        state: AtomicU8::new(STATE_STARTING),
    });
    let barrier = Arc::new(ReadyBarrier::new(listeners.len()));
    let make_service = Arc::new(tokio::sync::Mutex::new(make_service));

    // Phase 2: spawn one accept loop per listener.
    for listener in listeners {
        let loop_executor = executor.clone();
        let make_service = make_service.clone();
        let barrier = barrier.clone();
        let shutdown = inner.shutdown.clone();
        let force = inner.force.clone();
        let close_rx = close_rx.clone();
        let limits = limits.clone();

        // The task owns its executor clone; `execute` is borrowed on the group
        // executor for the call, so the moved clone inside the future does not
        // conflict with the receiver borrow.
        let handle = executor.execute(async move {
            // Mark started before any user code (accept) can run or panic, so
            // the barrier cannot wait on a loop that never reached its task.
            barrier.mark_started();
            run_accept_loop(
                listener,
                make_service,
                shutdown,
                force,
                close_rx,
                limits,
                loop_executor,
            )
            .await;
        });

        inner
            .loop_handles
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(handle);
    }

    // The starter keeps no receiver of its own; the loops each hold a clone.
    drop(close_rx);

    // Commit point: only after every loop has reported do we signal ready and
    // mark the group Ready.
    barrier.wait_all_started().await;
    let _ = ready_tx.send(true);
    inner.state.store(STATE_READY, Ordering::SeqCst);

    Ok(GroupRuntime { inner, addrs })
}

/// The accept loop for one listener in the group.
async fn run_accept_loop<L, M, S, B, E>(
    mut listener: L,
    make_service: Arc<tokio::sync::Mutex<M>>,
    shutdown: CancellationToken,
    force_root: CancellationToken,
    close_rx: watch::Receiver<()>,
    limits: ConnectionLifetimeLimits,
    executor: E,
) where
    L: Listener,
    L::Addr: fmt::Debug,
    M: for<'a> Service<IncomingStream<'a, L>, Error = Infallible, Response = S> + Send + 'static,
    for<'a> <M as Service<IncomingStream<'a, L>>>::Future: Send,
    S: Service<Request, Response = Response<B>, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
    B: HttpBody + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
    E: Executor,
{
    let mut shutdown_signal = pin!(shutdown.cancelled());

    loop {
        let (io, remote_addr) =
            match select(pin!(listener.accept()), shutdown_signal.as_mut()).await {
                Either::Left((accepted, _)) => accepted,
                Either::Right(((), _)) => {
                    trace!("multi-listener accept loop received shutdown, stopping accept");
                    break;
                }
            };

        // Per-connection child tokens avoid contention on the root token state
        // (see the same rationale in `serve.rs`).
        let graceful = shutdown.child_token().cancelled_owned();
        let force = force_root.child_token().cancelled_owned();

        // Make-service preparation is serialized across loops, exactly as the
        // single-listener loop serializes it per accepted connection. The
        // critical section ends before the connection task runs.
        let mut service = make_service.lock().await;
        handle_connection(
            &mut *service,
            graceful,
            force,
            &close_rx,
            io,
            remote_addr,
            &executor,
            &limits,
        )
        .await;
        drop(service);
    }

    // `listener` and `close_rx` drop here: the socket stops accepting and the
    // drain receiver count decreases.
}

/// Drives a [`ServeMany`] future from construction through shutdown.
async fn run_serve_many<L, M, S, B, E, F>(cfg: ServeMany<L, M, S, B, E, F>) -> io::Result<()>
where
    L: Listener,
    L::Addr: fmt::Debug + Send + Sync,
    M: for<'a> Service<IncomingStream<'a, L>, Error = Infallible, Response = S> + Send + 'static,
    for<'a> <M as Service<IncomingStream<'a, L>>>::Future: Send,
    S: Service<Request, Response = Response<B>, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
    B: HttpBody + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn StdError + Send + Sync>>,
    E: Executor,
    F: Future<Output = ()> + Send + 'static,
{
    let ServeMany {
        listeners,
        make_service,
        executor,
        limits,
        signal,
        shutdown_grace,
        ready_tx,
        ready_rx,
        ..
    } = cfg;

    let runtime = start_group(listeners, make_service, executor, limits, ready_tx).await?;
    let group = RunningMultiServer {
        inner: runtime.inner,
        addrs: runtime.addrs,
        ready: Ready { rx: ready_rx },
    };

    match signal {
        Some(signal) => {
            signal.await;
            match shutdown_grace {
                Some(grace) => {
                    group.shutdown_with_timeout(grace).await;
                }
                None => {
                    group.shutdown().await;
                }
            }
            Ok(())
        }
        None => {
            // No shutdown signal was configured: keep serving until this future
            // is dropped or cancelled. Dropping `group` runs the rollback path
            // in [`GroupInner::drop`].
            std::future::pending::<io::Result<()>>().await
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::{
        convert::Infallible,
        net::SocketAddr,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        time::Duration,
    };

    use axum_core::{body::Body, extract::Request};
    use http::StatusCode;
    use http_body_util::BodyExt;
    use hyper_util::rt::TokioIo;
    use tokio::{
        net::{TcpListener, TcpStream},
        sync::Notify,
        time::{sleep, timeout},
    };
    use tower::{make::Shared, service_fn};

    use super::*;

    /// A make-service that always responds with a fixed body, mirroring the
    /// helper in `serve.rs`'s tests.
    fn body_service(
        body: &'static str,
    ) -> Shared<
        impl Service<Request, Response = Response<Body>, Error = Infallible, Future = impl Send> + Clone,
    > {
        Shared::new(service_fn(move |_req: Request| async move {
            Ok::<_, Infallible>(Response::new(Body::from(body)))
        }))
    }

    async fn http_get_status(addr: SocketAddr) -> StatusCode {
        timeout(Duration::from_secs(10), http_get_status_inner(addr))
            .await
            .expect("http_get_status timed out")
    }

    async fn http_get_status_inner(addr: SocketAddr) -> StatusCode {
        let stream = TcpStream::connect(addr).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        let conn_handle = tokio::spawn(conn);

        let request = Request::builder().uri("/").body(Body::empty()).unwrap();
        let response = sender.send_request(request).await.unwrap();
        let status = response.status();
        let _ = Body::new(response.into_body())
            .collect()
            .await
            .unwrap()
            .to_bytes();

        drop(sender);
        let _ = timeout(Duration::from_secs(5), conn_handle).await;
        status
    }

    async fn http_get_body(addr: SocketAddr) -> String {
        timeout(Duration::from_secs(10), http_get_body_inner(addr))
            .await
            .expect("http_get_body timed out")
    }

    async fn http_get_body_inner(addr: SocketAddr) -> String {
        let stream = TcpStream::connect(addr).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        let conn_handle = tokio::spawn(conn);

        let request = Request::builder().uri("/").body(Body::empty()).unwrap();
        let response = sender.send_request(request).await.unwrap();
        let body = Body::new(response.into_body())
            .collect()
            .await
            .unwrap()
            .to_bytes();

        drop(sender);
        let _ = timeout(Duration::from_secs(5), conn_handle).await;
        String::from_utf8(body.to_vec()).unwrap()
    }

    async fn wait_until_refused(addr: SocketAddr) {
        for _ in 0..100 {
            if TcpStream::connect(addr).await.is_err() {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
        panic!("listener at {addr} is still accepting connections after teardown");
    }

    #[tokio::test]
    async fn bind_all_is_transactional_and_preserves_original_error() {
        // A port occupied for the whole test by an unrelated listener.
        let blocker = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let busy = blocker.local_addr().unwrap();

        // A port that is free when the batch starts (probe-bind then release).
        let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let first = probe.local_addr().unwrap();
        drop(probe);

        let error = bind_all([first, busy])
            .await
            .expect_err("the second bind must fail with AddrInUse");
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
        assert!(
            error.raw_os_error().is_some(),
            "original OS error must be preserved: {error:?}",
        );

        // The listener opened for the first address was rolled back.
        wait_until_refused(first).await;

        // The unrelated blocker is unaffected and still accepts TCP.
        TcpStream::connect(busy).await.unwrap();

        // Recovery from the clean state: a fresh batch over the same address
        // plus an ephemeral one succeeds, and the bound listeners can be
        // served by a group.
        let ephemeral: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let listeners = bind_all([first, ephemeral])
            .await
            .expect("recovery bind must succeed");
        let addrs: Vec<SocketAddr> = listeners.iter().map(|l| l.local_addr().unwrap()).collect();

        let recovered = MultiServer::new(listeners, body_service("recovered"))
            .start()
            .await
            .expect("recovered group must start");
        recovered.wait_ready().await;
        for addr in &addrs {
            assert_eq!(http_get_body(*addr).await, "recovered");
        }
        recovered.shutdown().await;
        for addr in &addrs {
            wait_until_refused(*addr).await;
        }

        drop(blocker);
    }

    #[tokio::test]
    async fn multi_server_serves_all_listeners_and_shuts_down_cleanly() {
        let app = body_service("multi-listener");
        let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a1 = l1.local_addr().unwrap();
        let a2 = l2.local_addr().unwrap();

        let group = MultiServer::new(vec![l1, l2], app)
            .start()
            .await
            .expect("group start must succeed");
        group.wait_ready().await;

        assert_eq!(group.state(), GroupState::Ready);
        assert_eq!(group.local_addrs(), &[a1, a2]);
        assert!(group.ready().is_ready());

        assert_eq!(http_get_body(a1).await, "multi-listener");
        assert_eq!(http_get_body(a2).await, "multi-listener");

        // A second clone shares the group and sees the same addresses/state.
        let clone = group.clone();
        assert_eq!(clone.local_addrs().len(), 2);

        group.shutdown().await;
        assert_eq!(group.state(), GroupState::Stopped);

        // Idempotent / repeated operations must not panic or leave state.
        group.shutdown().await;
        group.force_shutdown();
        clone.shutdown().await;
        clone.closed().await;

        wait_until_refused(a1).await;
        wait_until_refused(a2).await;
    }

    #[tokio::test]
    async fn group_shutdown_waits_for_inflight_request() {
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let app = Shared::new(service_fn({
            let started = started.clone();
            let release = release.clone();
            move |_req: Request| {
                let started = started.clone();
                let release = release.clone();
                async move {
                    started.notify_one();
                    release.notified().await;
                    Ok::<_, Infallible>(Response::new(Body::from("done")))
                }
            }
        }));

        let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a1 = l1.local_addr().unwrap();
        let a2 = l2.local_addr().unwrap();

        let group = MultiServer::new(vec![l1, l2], app).start().await.unwrap();
        group.wait_ready().await;

        let stream = TcpStream::connect(a1).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        tokio::spawn(conn);

        let request = Request::builder().uri("/").body(Body::empty()).unwrap();
        let request_fut = tokio::spawn(async move { sender.send_request(request).await });

        started.notified().await;

        let shutdown_group = group.clone();
        let shutdown_task = tokio::spawn(async move { shutdown_group.shutdown().await });

        // Give the shutdown task time to reach the drain wait; the in-flight
        // handler must keep the group alive.
        sleep(Duration::from_millis(50)).await;
        assert!(
            !shutdown_task.is_finished(),
            "group shutdown resolved before the in-flight request completed"
        );

        release.notify_one();

        let response = timeout(Duration::from_secs(5), request_fut)
            .await
            .expect("request task timed out")
            .expect("request task panicked")
            .expect("request failed");
        assert_eq!(response.status(), StatusCode::OK);
        let body = Body::new(response.into_body())
            .collect()
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(&body[..], b"done");

        timeout(Duration::from_secs(5), shutdown_task)
            .await
            .expect("shutdown task timed out")
            .unwrap();
        assert_eq!(group.state(), GroupState::Stopped);

        wait_until_refused(a1).await;
        wait_until_refused(a2).await;
    }

    #[tokio::test]
    async fn group_shutdown_timeout_force_closes_stuck_request() {
        let started = Arc::new(Notify::new());
        let app = Shared::new(service_fn({
            let started = started.clone();
            move |_req: Request| {
                let started = started.clone();
                async move {
                    started.notify_one();
                    std::future::pending::<()>().await;
                    Ok::<_, Infallible>(Response::new(Body::empty()))
                }
            }
        }));

        let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a1 = l1.local_addr().unwrap();

        let group = MultiServer::new(vec![l1], app).start().await.unwrap();
        group.wait_ready().await;

        let stream = TcpStream::connect(a1).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        tokio::spawn(conn);

        let send = tokio::spawn(async move {
            sender
                .send_request(Request::builder().body(Body::empty()).unwrap())
                .await
        });

        started.notified().await;

        let outcome = timeout(
            Duration::from_secs(10),
            group.shutdown_with_timeout(Duration::from_millis(200)),
        )
        .await
        .expect("bounded shutdown hung");
        assert_eq!(outcome, DrainOutcome::Forced);
        assert_eq!(group.state(), GroupState::Stopped);

        // The stuck request is aborted by the force close.
        let result = timeout(Duration::from_secs(5), send)
            .await
            .expect("request task timed out")
            .unwrap();
        assert!(
            result.is_err(),
            "expected the stuck request to fail after force close"
        );

        wait_until_refused(a1).await;
    }

    /// Listener wrapper that can fail the validation-phase `local_addr` call
    /// and counts drops so rollback can be observed.
    struct MaybeBroken<L> {
        inner: L,
        fail_addr: bool,
        dropped: Arc<AtomicUsize>,
    }

    impl<L: Listener> Listener for MaybeBroken<L> {
        type Io = L::Io;
        type Addr = L::Addr;

        async fn accept(&mut self) -> (Self::Io, Self::Addr) {
            self.inner.accept().await
        }

        fn local_addr(&self) -> io::Result<Self::Addr> {
            if self.fail_addr {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "original start failure",
                ))
            } else {
                self.inner.local_addr()
            }
        }
    }

    impl<L> Drop for MaybeBroken<L> {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn start_failure_rolls_back_and_preserves_original_error() {
        let good = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let good_addr = good.local_addr().unwrap();
        let other = TcpListener::bind("127.0.0.1:0").await.unwrap();

        let dropped = Arc::new(AtomicUsize::new(0));
        let first = MaybeBroken {
            inner: good,
            fail_addr: false,
            dropped: dropped.clone(),
        };
        let second = MaybeBroken {
            inner: other,
            fail_addr: true,
            dropped: dropped.clone(),
        };

        let error = MultiServer::new(vec![first, second], body_service("x"))
            .start()
            .await
            .expect_err("start must fail when a listener fails validation");

        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert!(
            error.to_string().contains("original start failure"),
            "original error message must be preserved, got: {error}",
        );

        // Both listeners owned by the failed transaction were released.
        assert_eq!(dropped.load(Ordering::SeqCst), 2);
        wait_until_refused(good_addr).await;
    }

    #[tokio::test]
    async fn empty_group_is_rejected() {
        let error = MultiServer::new(Vec::<TcpListener>::new(), body_service("x"))
            .start()
            .await
            .expect_err("empty listener set must be rejected");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    #[tokio::test]
    async fn cancelling_serve_many_future_closes_all_listeners() {
        let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a1 = l1.local_addr().unwrap();
        let a2 = l2.local_addr().unwrap();

        let server = serve_many(vec![l1, l2], body_service("cancel"));
        let mut ready = server.ready();
        let handle = tokio::spawn(server.into_future());

        timeout(Duration::from_secs(5), ready.wait())
            .await
            .expect("readiness");
        assert_eq!(http_get_status(a1).await, StatusCode::OK);
        assert_eq!(http_get_status(a2).await, StatusCode::OK);

        // Cancelling the serve task must run the group rollback path.
        handle.abort();
        let _ = handle.await;

        wait_until_refused(a1).await;
        wait_until_refused(a2).await;
    }

    #[tokio::test]
    async fn serve_many_with_signal_shuts_down_every_listener() {
        let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a1 = l1.local_addr().unwrap();
        let a2 = l2.local_addr().unwrap();

        let (signal_tx, signal_rx) = tokio::sync::oneshot::channel::<()>();
        let server =
            serve_many(vec![l1, l2], body_service("signal")).with_graceful_shutdown(async move {
                let _ = signal_rx.await;
            });
        let mut ready = server.ready();
        let handle = tokio::spawn(server.into_future());

        timeout(Duration::from_secs(5), ready.wait())
            .await
            .expect("readiness");
        assert_eq!(http_get_body(a1).await, "signal");
        assert_eq!(http_get_body(a2).await, "signal");

        signal_tx.send(()).unwrap();

        let output = timeout(Duration::from_secs(10), handle)
            .await
            .expect("serve_many future did not resolve after signal")
            .expect("spawned task panicked");
        assert!(output.is_ok(), "serve_many returned an error: {output:?}");

        wait_until_refused(a1).await;
        wait_until_refused(a2).await;
    }

    #[tokio::test]
    async fn serve_many_timeout_forces_stuck_request_and_resolves() {
        let started = Arc::new(Notify::new());
        let app = Shared::new(service_fn({
            let started = started.clone();
            move |_req: Request| {
                let started = started.clone();
                async move {
                    started.notify_one();
                    std::future::pending::<()>().await;
                    Ok::<_, Infallible>(Response::new(Body::empty()))
                }
            }
        }));

        let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a1 = l1.local_addr().unwrap();

        let (signal_tx, signal_rx) = tokio::sync::oneshot::channel::<()>();
        let server = serve_many(vec![l1], app)
            .with_graceful_shutdown(async move {
                let _ = signal_rx.await;
            })
            .with_shutdown_timeout(Duration::from_millis(200));
        let mut ready = server.ready();
        let handle = tokio::spawn(server.into_future());
        ready.wait().await;

        let stream = TcpStream::connect(a1).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        tokio::spawn(conn);
        let send = tokio::spawn(async move {
            sender
                .send_request(Request::builder().body(Body::empty()).unwrap())
                .await
        });
        started.notified().await;

        signal_tx.send(()).unwrap();

        let output = timeout(Duration::from_secs(10), handle)
            .await
            .expect("bounded serve_many shutdown hung")
            .expect("spawned task panicked");
        assert!(output.is_ok());

        let result = timeout(Duration::from_secs(5), send)
            .await
            .unwrap()
            .unwrap();
        assert!(result.is_err(), "stuck request should be force-aborted");
        wait_until_refused(a1).await;
    }

    #[tokio::test]
    async fn ready_barrier_completes_only_after_every_loop_marks() {
        let barrier = Arc::new(ReadyBarrier::new(3));
        let waiter_barrier = barrier.clone();
        let waiter = tokio::spawn(async move {
            waiter_barrier.wait_all_started().await;
        });

        sleep(Duration::from_millis(20)).await;
        barrier.mark_started();
        barrier.mark_started();
        assert!(!waiter.is_finished(), "barrier completed before all marks");

        barrier.mark_started();
        timeout(Duration::from_secs(2), waiter)
            .await
            .expect("barrier waiter timed out")
            .unwrap();
    }
}
