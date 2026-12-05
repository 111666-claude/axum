//! End-to-end verification that WebSocket, SSE and plain text streaming share
//! one connection lifecycle.
//!
//! The scenarios instrument every session with:
//! - a shared terminal-state registry (success / failure / cancellation),
//! - a bounded `Semaphore` of session permits,
//! - a cache entry inserted on open and removed on terminal,
//! - two background tasks per session (event source + ping timer) spawned through
//!   the lifecycle so they are stopped on close/cancel,
//! - counters for live background tasks and timer ticks.
//!
//! The tests assert the three terminal states are observable and that repeated
//! cancel rounds never accumulate connections-side state, permits, cache
//! entries or background tasks. They also guard the wire compatibility of
//! plain text streams, WS ping/pong, SSE framing and `FileStream` Range
//! requests.

use std::{
    collections::HashMap,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use axum::{
    body::Bytes,
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::{header, HeaderMap, StatusCode},
    response::{
        sse::{Event, Sse},
        IntoResponse, Response,
    },
    routing::get,
    serve::ConnectionLifecycle,
    Router,
};
use axum_extra::response::FileStream;
use futures_util::{stream, SinkExt as _, StreamExt as _};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, Semaphore},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Success,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone)]
struct Record {
    id: u64,
    route: &'static str,
    outcome: Outcome,
}

/// Shared, externally checkable state for one test server.
struct Registry {
    next_id: std::sync::atomic::AtomicU64,
    records: Mutex<Vec<Record>>,
    active: AtomicUsize,
    tasks_alive: AtomicUsize,
    bg_ticks: AtomicUsize,
    diagnostics: AtomicUsize,
    cache: Mutex<HashMap<u64, u64>>,
    sem: Arc<Semaphore>,
}

impl Registry {
    fn new(permit_limit: usize) -> Arc<Self> {
        Arc::new(Self {
            next_id: std::sync::atomic::AtomicU64::new(1),
            records: Mutex::new(Vec::new()),
            active: AtomicUsize::new(0),
            tasks_alive: AtomicUsize::new(0),
            bg_ticks: AtomicUsize::new(0),
            diagnostics: AtomicUsize::new(0),
            cache: Mutex::new(HashMap::new()),
            sem: Arc::new(Semaphore::new(permit_limit)),
        })
    }

    async fn open(self: &Arc<Self>, route: &'static str) -> Session {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let permit = self
            .sem
            .clone()
            .acquire_owned()
            .await
            .expect("semaphore open");
        self.active.fetch_add(1, Ordering::SeqCst);
        self.cache.lock().unwrap().insert(id, id);
        Session {
            id,
            route,
            reg: self.clone(),
            permit,
            finished: AtomicBool::new(false),
        }
    }

    /// Spawn the per-session event-source and ping-timer tasks, bound to the
    /// connection lifecycle so they are dropped when it closes.
    fn spawn_background(self: &Arc<Self>, lifecycle: &ConnectionLifecycle) {
        for _ in 0..2 {
            let reg = self.clone();
            // The guard is created here and moved into the task, so its Drop
            // runs whenever the task future is dropped — including cancellation
            // before its first poll.
            let guard = TaskGuard::new(reg.clone());
            lifecycle.spawn(async move {
                let _guard = guard;
                let mut interval = tokio::time::interval(Duration::from_millis(6));
                loop {
                    interval.tick().await;
                    reg.bg_ticks.fetch_add(1, Ordering::SeqCst);
                }
            });
        }
    }

    fn outcomes_for(&self, route: &str) -> Vec<Outcome> {
        self.records
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.route == route)
            .map(|r| r.outcome)
            .collect()
    }

    fn record_count_for(&self, route: &str) -> usize {
        self.records
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.route == route)
            .count()
    }
}

struct TaskGuard {
    reg: Arc<Registry>,
}

impl TaskGuard {
    fn new(reg: Arc<Registry>) -> Self {
        reg.tasks_alive.fetch_add(1, Ordering::SeqCst);
        Self { reg }
    }
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.reg.tasks_alive.fetch_sub(1, Ordering::SeqCst);
    }
}

/// One instrumented session. Its permit is held until the session drops and
/// returned to the semaphore then; the cache entry is removed when the terminal
/// state is recorded. A `Drop` fallback records `Cancelled` for sessions whose
/// stream/task was torn down without an explicit terminal call.
struct Session {
    id: u64,
    route: &'static str,
    reg: Arc<Registry>,
    #[allow(dead_code)]
    permit: tokio::sync::OwnedSemaphorePermit,
    finished: AtomicBool,
}

impl Session {
    fn complete(&self, outcome: Outcome) {
        if self.finished.swap(true, Ordering::SeqCst) {
            return;
        }
        self.reg.records.lock().unwrap().push(Record {
            id: self.id,
            route: self.route,
            outcome,
        });
        self.reg.cache.lock().unwrap().remove(&self.id);
        self.reg.active.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        if !self.finished.load(Ordering::SeqCst) {
            self.complete(Outcome::Cancelled);
        }
    }
}

// Stream wrapper that records `Success` when the inner stream ends normally;
// explicit `Session::complete` calls (failure/cancellation) win because
// completion is idempotent.
pin_project_lite::pin_project! {
    struct SessionStream<S> {
        #[pin]
        inner: S,
        session: Arc<Session>,
        ended: bool,
    }
}

impl<S> SessionStream<S> {
    fn new(inner: S, session: Arc<Session>) -> Self {
        Self {
            inner,
            session,
            ended: false,
        }
    }
}

impl<S> futures_core::Stream for SessionStream<S>
where
    S: futures_core::Stream,
{
    type Item = S::Item;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = self.project();
        match this.inner.poll_next(cx) {
            std::task::Poll::Ready(Some(item)) => std::task::Poll::Ready(Some(item)),
            std::task::Poll::Ready(None) => {
                if !*this.ended {
                    *this.ended = true;
                    this.session.complete(Outcome::Success);
                }
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

async fn wait_for<F>(reg: &Registry, mut predicate: F, timeout: Duration) -> bool
where
    F: FnMut(&Registry) -> bool,
{
    let start = Instant::now();
    loop {
        if predicate(reg) {
            return true;
        }
        if start.elapsed() > timeout {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn spawn_server(app: Router) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        use std::future::IntoFuture as _;
        let _ = axum::serve(listener, app).into_future().await;
    });
    addr
}

fn test_app(reg: Arc<Registry>) -> Router {
    Router::new()
        .route("/sse/ok", get(sse_ok))
        .route("/sse/fail-pre", get(sse_fail_pre))
        .route("/sse/fail-post", get(sse_fail_post))
        .route("/sse/cancel", get(sse_cancel))
        .route("/text/cancel", get(text_cancel))
        .route("/ws/echo", get(ws_echo))
        .route("/ws/done", get(ws_done))
        .route("/ws/cancel", get(ws_cancel))
        .with_state(reg)
}

// ---------------------------------------------------------------------------
// SSE scenarios
// ---------------------------------------------------------------------------

async fn sse_ok(State(reg): State<Arc<Registry>>, lifecycle: ConnectionLifecycle) -> Response {
    let session = Arc::new(reg.open("sse-ok").await);
    reg.spawn_background(&lifecycle);

    let events = stream::iter(vec![
        Ok::<Event, std::convert::Infallible>(Event::default().data("one")),
        Ok(Event::default().data("two")),
        Ok(Event::default().data("three")),
    ]);
    let tracked = SessionStream::new(events, session);
    Sse::new(tracked).into_response()
}

async fn sse_fail_pre(
    State(reg): State<Arc<Registry>>,
    lifecycle: ConnectionLifecycle,
) -> Response {
    let session = Arc::new(reg.open("sse-fail-pre").await);
    reg.spawn_background(&lifecycle);

    // The event source cannot start BEFORE the response is committed: return a
    // clear error instead of a streaming body.
    session.complete(Outcome::Failed);
    (StatusCode::SERVICE_UNAVAILABLE, "event source unavailable").into_response()
}

async fn sse_fail_post(
    State(reg): State<Arc<Registry>>,
    lifecycle: ConnectionLifecycle,
) -> Response {
    let session = Arc::new(reg.open("sse-fail-post").await);
    reg.spawn_background(&lifecycle);

    let source = stream::unfold(false, move |sent_first| {
        let reg = reg.clone();
        let session = session.clone();
        async move {
            if !sent_first {
                // First chunk is committed here: the 200 + SSE headers and the
                // first event are already on the wire.
                Some((
                    Ok::<Event, std::convert::Infallible>(Event::default().data("committed")),
                    true,
                ))
            } else {
                // The source fails after commit: record a diagnostic and end
                // the stream. Never replace the response or append an error
                // frame to the committed SSE stream.
                tokio::time::sleep(Duration::from_millis(20)).await;
                reg.diagnostics.fetch_add(1, Ordering::SeqCst);
                session.complete(Outcome::Failed);
                None
            }
        }
    });

    Sse::new(source).into_response()
}

async fn sse_cancel(State(reg): State<Arc<Registry>>, lifecycle: ConnectionLifecycle) -> Response {
    let session = Arc::new(reg.open("sse-cancel").await);
    reg.spawn_background(&lifecycle);

    let interval = tokio::time::interval(Duration::from_millis(8));
    let source = stream::unfold(interval, |mut interval| async move {
        interval.tick().await;
        Some((
            Ok::<Event, std::convert::Infallible>(Event::default().data("live")),
            interval,
        ))
    });
    let tracked = SessionStream::new(source, session);
    let bound = lifecycle.bind_stream(tracked);
    Sse::new(bound).into_response()
}

// ---------------------------------------------------------------------------
// Plain text stream scenario
// ---------------------------------------------------------------------------

async fn text_cancel(State(reg): State<Arc<Registry>>, lifecycle: ConnectionLifecycle) -> Response {
    let session = Arc::new(reg.open("text-cancel").await);
    reg.spawn_background(&lifecycle);

    let source = stream::unfold(0u64, |i| async move {
        tokio::time::sleep(Duration::from_millis(8)).await;
        Some((
            Ok::<Bytes, std::io::Error>(Bytes::from(format!("chunk-{i}\n"))),
            i + 1,
        ))
    });
    let tracked = SessionStream::new(source, session);
    let bound = lifecycle.bind_stream(tracked);

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        axum::body::Body::from_stream(bound),
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// WebSocket scenarios
// ---------------------------------------------------------------------------

async fn ws_echo(
    ws: WebSocketUpgrade,
    lifecycle: ConnectionLifecycle,
    State(reg): State<Arc<Registry>>,
) -> Response {
    ws.on_upgrade(move |socket| ws_echo_session(socket, lifecycle, reg))
}

async fn ws_echo_session(
    mut socket: WebSocket,
    lifecycle: ConnectionLifecycle,
    reg: Arc<Registry>,
) {
    let session = reg.open("ws-echo").await;
    reg.spawn_background(&lifecycle);
    let token = lifecycle.token();

    loop {
        tokio::select! {
            msg = socket.recv() => {
                if let Some(Ok(message)) = msg {
                    let is_close = matches!(message, Message::Close(_));
                    let is_control = matches!(message, Message::Ping(_) | Message::Pong(_));

                    // Echo data and close frames. Ping/Pong are handled
                    // automatically by tungstenite (ping -> pong).
                    if !is_control && socket.send(message).await.is_err() {
                        session.complete(Outcome::Cancelled);
                        break;
                    }
                    if is_close {
                        session.complete(Outcome::Cancelled);
                        break;
                    }
                } else {
                    session.complete(Outcome::Cancelled);
                    break;
                }
            }
            () = token.cancelled() => {
                session.complete(Outcome::Cancelled);
                break;
            }
        }
    }
}

async fn ws_done(
    ws: WebSocketUpgrade,
    lifecycle: ConnectionLifecycle,
    State(reg): State<Arc<Registry>>,
) -> Response {
    ws.on_upgrade(move |mut socket| async move {
        let session = reg.open("ws-done").await;
        reg.spawn_background(&lifecycle);

        for i in 0..3 {
            if socket
                .send(Message::text(format!("done-{i}")))
                .await
                .is_err()
            {
                session.complete(Outcome::Cancelled);
                return;
            }
        }

        // Normal completion: record success and send a close frame. Bound the
        // write so a peer that vanished at the same instant cannot stall the
        // session teardown (and therefore lifecycle cancellation).
        session.complete(Outcome::Success);
        let _ =
            tokio::time::timeout(Duration::from_secs(2), socket.send(Message::Close(None))).await;
    })
}

async fn ws_cancel(
    ws: WebSocketUpgrade,
    lifecycle: ConnectionLifecycle,
    State(reg): State<Arc<Registry>>,
) -> Response {
    ws.on_upgrade(move |mut socket| async move {
        let session = reg.open("ws-cancel").await;
        reg.spawn_background(&lifecycle);

        let _ = socket.send(Message::text("hello")).await;
        let token = lifecycle.token();

        loop {
            tokio::select! {
                msg = socket.recv() => {
                    let control_or_data = matches!(
                        msg,
                        Some(Ok(Message::Text(_) | Message::Binary(_)
                            | Message::Ping(_) | Message::Pong(_)))
                    );
                    if !control_or_data {
                        session.complete(Outcome::Cancelled);
                        break;
                    }
                }
                () = token.cancelled() => {
                    session.complete(Outcome::Cancelled);
                    break;
                }
            }
        }
    })
}

// ---------------------------------------------------------------------------
// Raw TCP client helpers for abrupt-cancel scenarios
// ---------------------------------------------------------------------------

async fn raw_http_first_chunk(addr: SocketAddr, path: &str) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();

    let mut buf = [0u8; 1024];
    let _ = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf)).await;
    // Dropping `stream` here closes the connection from the client side.
}

async fn ws_client(
    addr: SocketAddr,
    path: &str,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let url = format!("ws://{addr}{path}");
    let (ws, _response) = tokio_tungstenite::connect_async(url).await.unwrap();
    ws
}

/// Wait until every session and background task of the registry has settled.
async fn assert_settled(reg: &Registry, permit_limit: usize) {
    // Wait for every observable resource to be released: sessions finished,
    // background tasks stopped (guards dropped), semaphore permits returned
    // and the cache emptied. Polling the whole condition also covers the brief
    // window between lifecycle cancellation and the response bodies dropping.
    let settled = wait_for(
        reg,
        |r| {
            r.active.load(Ordering::SeqCst) == 0
                && r.tasks_alive.load(Ordering::SeqCst) == 0
                && r.sem.available_permits() == permit_limit
                && r.cache.lock().unwrap().is_empty()
        },
        Duration::from_secs(20),
    )
    .await;
    let active = reg.active.load(Ordering::SeqCst);
    let tasks = reg.tasks_alive.load(Ordering::SeqCst);
    let permits = reg.sem.available_permits();
    let cache_len = reg.cache.lock().unwrap().len();
    assert!(
        settled,
        "resources did not settle: active={active}, tasks={tasks}, \
         permits={permits}/{permit_limit}, cache={cache_len}"
    );

    // With no live tasks the tick counter must be frozen.
    let ticks = reg.bg_ticks.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        reg.bg_ticks.load(Ordering::SeqCst),
        ticks,
        "background timer/event tasks kept running after settlement"
    );
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sse_observes_success_failure_and_cancellation() {
    let reg = Registry::new(16);
    let addr = spawn_server(test_app(reg.clone())).await;
    // Disable connection pooling so every scenario rides its own connection and
    // the per-connection lifecycle (and the tasks bound to it) is torn down
    // after the response, instead of being reused by a later scenario.
    let http = reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .build()
        .unwrap();

    // Success: finite SSE stream, exact framing, Success terminal.
    let res = http
        .get(format!("http://{addr}/sse/ok"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers()["content-type"], "text/event-stream");
    assert_eq!(res.headers()["cache-control"], "no-cache");
    let body = res.text().await.unwrap();
    assert_eq!(
        body, "data: one\n\ndata: two\n\ndata: three\n\n",
        "SSE framing must stay byte-compatible"
    );
    assert!(
        wait_for(
            &reg,
            |r| r.record_count_for("sse-ok") == 1,
            Duration::from_secs(5)
        )
        .await
    );
    assert_eq!(reg.outcomes_for("sse-ok"), vec![Outcome::Success]);
    assert_settled(&reg, 16).await;

    // Failure before commit: clear error response, Failed terminal.
    let res = http
        .get(format!("http://{addr}/sse/fail-pre"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(res.text().await.unwrap(), "event source unavailable");
    assert!(
        wait_for(
            &reg,
            |r| r.record_count_for("sse-fail-pre") == 1,
            Duration::from_secs(5)
        )
        .await
    );
    assert_eq!(reg.outcomes_for("sse-fail-pre"), vec![Outcome::Failed]);
    assert_settled(&reg, 16).await;

    // Failure after the first chunk: the committed 200/SSE response is untouched
    // and contains exactly the first event; only a diagnostic is recorded.
    let res = http
        .get(format!("http://{addr}/sse/fail-post"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = res.text().await.unwrap();
    assert_eq!(body, "data: committed\n\n");
    assert!(
        wait_for(
            &reg,
            |r| r.record_count_for("sse-fail-post") == 1,
            Duration::from_secs(5)
        )
        .await
    );
    assert_eq!(reg.outcomes_for("sse-fail-post"), vec![Outcome::Failed]);
    assert_eq!(reg.diagnostics.load(Ordering::SeqCst), 1);
    assert_settled(&reg, 16).await;

    // Cancellation: client closes mid-stream; Cancelled terminal and cleanup.
    raw_http_first_chunk(addr, "/sse/cancel").await;
    assert!(
        wait_for(
            &reg,
            |r| r.record_count_for("sse-cancel") == 1,
            Duration::from_secs(10)
        )
        .await,
        "cancelled SSE session never recorded a terminal state"
    );
    assert_eq!(reg.outcomes_for("sse-cancel"), vec![Outcome::Cancelled]);

    assert_settled(&reg, 16).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn websocket_ping_pong_echo_and_success_terminal() {
    let reg = Registry::new(16);
    let addr = spawn_server(test_app(reg.clone())).await;

    // --- echo + ping/pong compatibility through the lifecycle wiring --------
    let mut ws = ws_client(addr, "/ws/echo").await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        tokio_tungstenite::tungstenite::Utf8Bytes::from_static("echo-me"),
    ))
    .await
    .unwrap();
    let echoed = ws.next().await.unwrap().unwrap();
    assert_eq!(
        echoed,
        tokio_tungstenite::tungstenite::Message::Text(
            tokio_tungstenite::tungstenite::Utf8Bytes::from_static("echo-me")
        )
    );

    ws.send(tokio_tungstenite::tungstenite::Message::Ping(
        Bytes::from_static(b"ping"),
    ))
    .await
    .unwrap();
    let pong = ws.next().await.unwrap().unwrap();
    assert!(
        matches!(pong, tokio_tungstenite::tungstenite::Message::Pong(_)),
        "expected automatic pong, got {pong:?}"
    );

    // Abrupt client close: the reader stops and the bound background tasks and
    // ping timer must stop with the session.
    drop(ws);
    assert!(
        wait_for(
            &reg,
            |r| r.record_count_for("ws-echo") == 1,
            Duration::from_secs(10)
        )
        .await
    );
    assert_eq!(reg.outcomes_for("ws-echo"), vec![Outcome::Cancelled]);
    assert_settled(&reg, 16).await;

    // --- server-driven clean completion: Success terminal ------------------
    let mut done = ws_client(addr, "/ws/done").await;
    for i in 0..3u32 {
        let msg = tokio::time::timeout(Duration::from_secs(5), done.next())
            .await
            .expect("timed out waiting for done message")
            .unwrap()
            .unwrap();
        assert_eq!(
            msg,
            tokio_tungstenite::tungstenite::Message::Text(
                tokio_tungstenite::tungstenite::Utf8Bytes::from(format!("done-{i}"))
            )
        );
    }
    drop(done);
    assert!(
        wait_for(
            &reg,
            |r| r.record_count_for("ws-done") == 1,
            Duration::from_secs(10)
        )
        .await
    );
    assert_eq!(reg.outcomes_for("ws-done"), vec![Outcome::Success]);
    assert_settled(&reg, 16).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repeated_cancel_rounds_do_not_accumulate() {
    const ROUNDS: usize = 10;
    let reg = Registry::new(16);
    let addr = spawn_server(test_app(reg.clone())).await;

    for round in 0..ROUNDS {
        // WebSocket cancel: read the hello frame, then drop without close.
        let mut ws = ws_client(addr, "/ws/cancel").await;
        let hello = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("ws hello timeout")
            .unwrap()
            .unwrap();
        assert!(matches!(
            hello,
            tokio_tungstenite::tungstenite::Message::Text(_)
        ));
        drop(ws);

        // SSE cancel: read the first chunk, then close the raw connection.
        raw_http_first_chunk(addr, "/sse/cancel").await;

        // Plain text stream cancel.
        raw_http_first_chunk(addr, "/text/cancel").await;

        // Every session from this round must reach a terminal state and all
        // resources must be released before the next round.
        let all_recorded = wait_for(
            &reg,
            |r| {
                r.record_count_for("ws-cancel") > round
                    && r.record_count_for("sse-cancel") > round
                    && r.record_count_for("text-cancel") > round
            },
            Duration::from_secs(15),
        )
        .await;
        assert!(all_recorded, "round {round} did not record all terminals");
        assert_settled(&reg, 16).await;
    }

    let ws_outcomes = reg.outcomes_for("ws-cancel");
    let sse_outcomes = reg.outcomes_for("sse-cancel");
    let text_outcomes = reg.outcomes_for("text-cancel");
    assert_eq!(ws_outcomes.len(), ROUNDS);
    assert_eq!(sse_outcomes.len(), ROUNDS);
    assert_eq!(text_outcomes.len(), ROUNDS);
    assert!(ws_outcomes.iter().all(|o| *o == Outcome::Cancelled));
    assert!(sse_outcomes.iter().all(|o| *o == Outcome::Cancelled));
    assert!(text_outcomes.iter().all(|o| *o == Outcome::Cancelled));

    // Terminal ids are unique and every record is accounted for.
    let records = reg.records.lock().unwrap();
    let mut ids: Vec<u64> = records.iter().map(|r| r.id).collect();
    let total = ids.len();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), total, "terminal record ids must be unique");
    assert_eq!(total, 3 * ROUNDS);

    assert_eq!(reg.active.load(Ordering::SeqCst), 0);
    assert_eq!(reg.tasks_alive.load(Ordering::SeqCst), 0);
    assert_eq!(reg.sem.available_permits(), 16);
    assert!(reg.cache.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_stream_range_requests_remain_compatible() {
    const CONTENT: &[u8] = b"0123456789ABCDEF";

    let path = std::env::temp_dir().join(format!(
        "axum-lifecycle-range-{}-{}.bin",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    tokio::fs::write(&path, CONTENT).await.unwrap();
    let _cleanup = TempFile(path.clone());

    async fn file_route(State(path): State<Arc<PathBuf>>, headers: HeaderMap) -> Response {
        if let Some(range) = headers.get(header::RANGE) {
            match FileStream::<tokio_util::io::ReaderStream<tokio::fs::File>>::try_range_response(
                path.as_ref(),
                range,
            )
            .await
            {
                Ok(response) => response,
                Err(err) => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("range error: {err}"),
                )
                    .into_response(),
            }
        } else {
            match FileStream::from_path(path.as_ref()).await {
                Ok(stream) => stream.into_response(),
                Err(err) => (StatusCode::NOT_FOUND, format!("file error: {err}")).into_response(),
            }
        }
    }

    let app = Router::new()
        .route("/file", get(file_route))
        .with_state(Arc::new(path.clone()));
    let addr = spawn_server(app).await;
    let http = reqwest::Client::new();

    // Full GET.
    let res = http
        .get(format!("http://{addr}/file"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        res.headers()[header::CONTENT_LENGTH].to_str().unwrap(),
        "16"
    );
    assert_eq!(res.bytes().await.unwrap().as_ref(), CONTENT);

    // Single bounded range.
    let res = http
        .get(format!("http://{addr}/file"))
        .header(header::RANGE, "bytes=0-3")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(res.headers()["accept-ranges"], "bytes");
    assert_eq!(res.headers()[header::CONTENT_RANGE], "bytes 0-3/16");
    assert_eq!(res.headers()[header::CONTENT_LENGTH], "4");
    assert_eq!(res.bytes().await.unwrap().as_ref(), b"0123");

    // Open-ended range.
    let res = http
        .get(format!("http://{addr}/file"))
        .header(header::RANGE, "bytes=12-")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(res.headers()["accept-ranges"], "bytes");
    assert_eq!(res.headers()[header::CONTENT_RANGE], "bytes 12-15/16");
    assert_eq!(res.bytes().await.unwrap().as_ref(), b"CDEF");
}

struct TempFile(PathBuf);
impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

struct HoldState {
    reg: Arc<Registry>,
    release: Notify,
    started: AtomicUsize,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrency_permits_bound_concurrent_sessions_and_return() {
    const LIMIT: usize = 3;
    const CLIENTS: usize = 6;

    let reg = Registry::new(LIMIT);
    let state = Arc::new(HoldState {
        reg: reg.clone(),
        release: Notify::new(),
        started: AtomicUsize::new(0),
    });

    async fn ws_hold(
        ws: WebSocketUpgrade,
        lifecycle: ConnectionLifecycle,
        State(state): State<Arc<HoldState>>,
    ) -> Response {
        ws.on_upgrade(move |socket| async move {
            let session = state.reg.open("ws-hold").await;
            state.reg.spawn_background(&lifecycle);
            state.started.fetch_add(1, Ordering::SeqCst);
            state.release.notified().await;
            session.complete(Outcome::Success);
            drop(socket);
        })
    }

    let app = Router::new()
        .route("/ws/hold", get(ws_hold))
        .with_state(state.clone());
    let addr = spawn_server(app).await;

    // Open all six WebSockets. The handshake completes immediately; session
    // handlers block on the semaphore beyond `LIMIT`.
    let mut clients = Vec::new();
    for _ in 0..CLIENTS {
        clients.push(ws_client(addr, "/ws/hold").await);
    }

    let at_limit = wait_for(
        &reg,
        |r| {
            r.active.load(Ordering::SeqCst) == LIMIT
                && state.started.load(Ordering::SeqCst) == LIMIT
                && r.sem.available_permits() == 0
        },
        Duration::from_secs(10),
    )
    .await;
    assert!(at_limit, "concurrency limit was not enforced");

    // The remaining clients must still be queued.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(state.started.load(Ordering::SeqCst), LIMIT);
    assert_eq!(reg.active.load(Ordering::SeqCst), LIMIT);

    // Release waiters in waves; keep nudging the Notify so late arrivers wake.
    let release_state = state.clone();
    let release_task = tokio::spawn(async move {
        for _ in 0..60 {
            release_state.release.notify_waiters();
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    });

    let all_done = wait_for(
        &reg,
        |r| r.record_count_for("ws-hold") == CLIENTS,
        Duration::from_secs(15),
    )
    .await;
    assert!(all_done, "not all held sessions completed");
    release_task.abort();

    assert_eq!(reg.outcomes_for("ws-hold").len(), CLIENTS);
    assert!(reg
        .outcomes_for("ws-hold")
        .iter()
        .all(|o| *o == Outcome::Success));
    assert_settled(&reg, LIMIT).await;

    for ws in clients {
        drop(ws);
    }
}
