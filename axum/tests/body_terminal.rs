//! End-to-end regression for body-limit and multipart-disconnect failures.
//!
//! This is the reconstructed "original reproduction path" from the task: a
//! stateful ingest operation whose shared registry is the business state.
//!
//! The contract under test:
//!
//! - a body over the configured limit is rejected *before* any large buffer is
//!   committed and keeps the stable 413 error category/source,
//! - a multipart stream cut mid-parsing is rejected with a stable field error
//!   (400 for an incomplete stream, 413 for a limit), the failed parse is not
//!   committed, and the temporary stream is released,
//! - an abrupt client cancellation leaves no half-updated business state,
//! - every request reaches exactly one terminal ledger entry (success or
//!   rejection); a later successful request only sees its own committed result,
//!   never an intermediate left by an earlier fault,
//! - plain JSON, empty bodies, handler-level `Result<Extractor, Rejection>`
//!   handling and `State` extractors keep working.
//!
//! The library-level terminal-state and stream-release guarantees are covered
//! by the `axum-core::extract::body_buffer` unit tests and the
//! `extract_parts` cancellation test; this file exercises them through the
//! public HTTP stack against a real `axum::serve` listener and raw TCP peers.

#![cfg(feature = "multipart")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::{
    extract::{multipart::MultipartError, DefaultBodyLimit, Multipart, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Tiny limit so oversized fixtures are small and fast.
const BODY_LIMIT: usize = 512;
const BOUNDARY: &str = "----uid1177terminalboundary";
const READ_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EventDto {
    op: String,
    outcome: String,
    status: Option<u16>,
    detail: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Snapshot {
    committed: Vec<String>,
    events: Vec<EventDto>,
}

/// Shared business state. `committed` is mutated only by a fully successful
/// operation; `events` is the per-request terminal ledger.
struct Registry {
    committed: Mutex<Vec<String>>,
    events: Mutex<Vec<EventDto>>,
}

impl Registry {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            committed: Mutex::new(Vec::new()),
            events: Mutex::new(Vec::new()),
        })
    }

    fn commit(&self, entry: String, op: &str, status: u16, detail: String) {
        self.committed.lock().unwrap().push(entry);
        self.events.lock().unwrap().push(EventDto {
            op: op.to_owned(),
            outcome: "success".to_owned(),
            status: Some(status),
            detail,
        });
    }

    fn reject(&self, op: &str, status: u16, detail: String) {
        self.events.lock().unwrap().push(EventDto {
            op: op.to_owned(),
            outcome: "rejected".to_owned(),
            status: Some(status),
            detail,
        });
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot {
            committed: self.committed.lock().unwrap().clone(),
            events: self.events.lock().unwrap().clone(),
        }
    }

    fn committed_contains(&self, needle: &str) -> bool {
        self.committed
            .lock()
            .unwrap()
            .iter()
            .any(|entry| entry.contains(needle))
    }

    fn last_event(&self, op: &str) -> Option<EventDto> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|event| event.op == op)
            .cloned()
    }
}

#[derive(Debug, Deserialize)]
struct JsonPayload {
    value: String,
}

fn op_from_headers(headers: &HeaderMap) -> String {
    headers
        .get("x-op")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("anonymous")
        .to_owned()
}

/// JSON ingest. Using `Result<Json<_>, JsonRejection>` as the body extractor
/// lets the handler record the terminal rejection in the ledger while still
/// returning the exact public rejection response (status and error category
/// unchanged).
async fn json_ingest(
    State(reg): State<Arc<Registry>>,
    headers: HeaderMap,
    result: Result<Json<JsonPayload>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let op = op_from_headers(&headers);
    match result {
        Ok(Json(payload)) => {
            reg.commit(
                format!("json:{op}:{}", payload.value),
                &op,
                StatusCode::OK.as_u16(),
                "json parsed".to_owned(),
            );
            (StatusCode::OK, "json committed").into_response()
        }
        Err(rejection) => {
            let status = rejection.status();
            let detail = rejection.body_text();
            reg.reject(&op, status.as_u16(), detail);
            rejection.into_response()
        }
    }
}

/// Multipart ingest with stage-then-commit semantics: all fields are buffered
/// in a local staging area; the shared registry is touched only after the
/// whole stream parses successfully. A field/stream error records a rejection
/// and returns the stable [`MultipartError`] response.
async fn multipart_ingest(
    State(reg): State<Arc<Registry>>,
    headers: HeaderMap,
    mut multipart: Multipart,
) -> Response {
    let op = op_from_headers(&headers);

    let staged: Result<Vec<(String, Vec<u8>)>, MultipartError> = async {
        let mut fields = Vec::new();
        while let Some(field) = multipart.next_field().await? {
            let name = field.name().unwrap_or("field").to_owned();
            let data = field.bytes().await?;
            fields.push((name, data.to_vec()));
        }
        Ok(fields)
    }
    .await;

    match staged {
        Ok(fields) => {
            let mut committed_entries = Vec::new();
            for (name, data) in &fields {
                let preview = String::from_utf8_lossy(data);
                committed_entries.push(format!("mp:{op}:{name}:{preview}"));
            }
            for entry in committed_entries {
                reg.committed.lock().unwrap().push(entry);
            }
            reg.events.lock().unwrap().push(EventDto {
                op,
                outcome: "success".to_owned(),
                status: Some(StatusCode::OK.as_u16()),
                detail: format!("{} field(s)", fields.len()),
            });
            StatusCode::OK.into_response()
        }
        Err(error) => {
            let status = error.status();
            let detail = error.body_text();
            reg.reject(&op, status.as_u16(), detail);
            error.into_response()
        }
    }
}

/// Empty-body compatibility: a POST with no body extracts as empty `Bytes`.
async fn empty_body(body: axum::body::Bytes) -> String {
    format!("len={}", body.len())
}

async fn state_snapshot(State(reg): State<Arc<Registry>>) -> Json<Snapshot> {
    Json(reg.snapshot())
}

fn build_app(reg: Arc<Registry>) -> Router {
    Router::new()
        .route("/json", post(json_ingest))
        .route("/multipart", post(multipart_ingest))
        .route("/empty", post(empty_body))
        .route("/state", get(state_snapshot))
        .layer(DefaultBodyLimit::max(BODY_LIMIT))
        .with_state(reg)
}

async fn spawn_server(reg: Arc<Registry>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, build_app(reg)).await;
    });
    addr
}

fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .expect("reqwest client")
}

/// Poll the ledger until `op` reaches `outcome`, or time out.
async fn wait_for_event(reg: &Arc<Registry>, op: &str, outcome: &str) -> Option<EventDto> {
    let start = tokio::time::Instant::now();
    loop {
        if let Some(event) = reg.last_event(op) {
            if event.outcome == outcome {
                return Some(event);
            }
        }
        if start.elapsed() > READ_TIMEOUT {
            return reg.last_event(op);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Build a multipart payload whose HTTP framing is complete (Content-Length
/// matches) but whose multipart stream is cut before the closing boundary.
fn truncated_multipart_payload() -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(format!("--{BOUNDARY}\r\n").as_bytes());
    payload.extend_from_slice(
        b"Content-Disposition: form-data; name=\"note\"\r\n\r\nfirst-field-value\r\n",
    );
    payload.extend_from_slice(format!("--{BOUNDARY}\r\n").as_bytes());
    payload.extend_from_slice(
        b"Content-Disposition: form-data; name=\"file\"; filename=\"part.txt\"\r\n",
    );
    payload.extend_from_slice(b"Content-Type: text/plain\r\n\r\n");
    payload.extend_from_slice(b"partial-file-chunks-");
    payload.extend_from_slice(&[b'x'; 48]);
    // Intentionally no CRLF + closing `--BOUNDARY--`.
    payload
}

/// Send raw bytes and read the full response (used for the framed truncation
/// case where a precise status line is asserted).
async fn raw_roundtrip(addr: SocketAddr, request: Vec<u8>) -> Vec<u8> {
    let mut stream = TcpStream::connect(addr).await.expect("connect raw");
    stream.write_all(&request).await.expect("write request");
    stream.flush().await.expect("flush");

    let mut response = Vec::new();
    let mut read = stream.take(1 << 20);
    let _ = tokio::time::timeout(READ_TIMEOUT, read.read_to_end(&mut response)).await;
    response
}

/// Open an upload, send only a prefix of a much larger declared body, then
/// drop the socket abruptly (client cancellation / RST).
async fn abort_upload(addr: SocketAddr, op: &str) {
    let mut stream = TcpStream::connect(addr).await.expect("connect abort");
    let head = format!(
        "POST /multipart HTTP/1.1\r\nHost: {addr}\r\n\
         Content-Type: multipart/form-data; boundary={BOUNDARY}\r\n\
         x-op: {op}\r\nContent-Length: 65536\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.expect("write head");
    stream.write_all(&[b'a'; 64]).await.expect("write prefix");
    stream.flush().await.expect("flush");
    // Dropping without shutdown aborts the connection from the client side.
    drop(stream);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stateful_reproduction_distinguishes_faults_and_success() {
    let reg = Registry::new();
    let addr = spawn_server(reg.clone()).await;
    let client = http_client();
    let base = format!("http://{addr}");

    // 1. Oversized JSON -> 413 with the stable limit message, no commit.
    let res = client
        .post(format!("{base}/json"))
        .header("x-op", "seq-json-big")
        .json(&serde_json::json!({"value": "y".repeat(4096)}))
        .send()
        .await
        .expect("oversized json response");
    assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let text = res.text().await.unwrap();
    assert!(
        text.contains("length limit"),
        "expected stable length-limit body, got: {text}"
    );
    let event = wait_for_event(&reg, "seq-json-big", "rejected")
        .await
        .unwrap();
    assert_eq!(event.status, Some(413));
    assert!(!reg.committed_contains("seq-json-big"));

    // 2. Oversized multipart -> 413 "Request payload is too large", no commit.
    let form = reqwest::multipart::Form::new().part(
        "file",
        reqwest::multipart::Part::bytes(vec![b'z'; 4096]).file_name("big.bin"),
    );
    let res = client
        .post(format!("{base}/multipart"))
        .header("x-op", "seq-mp-big")
        .multipart(form)
        .send()
        .await
        .expect("oversized multipart response");
    assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(res.text().await.unwrap(), "Request payload is too large");
    let event = wait_for_event(&reg, "seq-mp-big", "rejected")
        .await
        .unwrap();
    assert_eq!(event.status, Some(413));
    assert!(!reg.committed_contains("seq-mp-big"));

    // 3. Framed but truncated multipart -> 400 stable field error, no commit.
    let payload = truncated_multipart_payload();
    let raw_request = format!(
        "POST /multipart HTTP/1.1\r\nHost: {addr}\r\n\
         Content-Type: multipart/form-data; boundary={BOUNDARY}\r\n\
         x-op: seq-mp-cut\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    )
    .into_bytes()
    .into_iter()
    .chain(payload)
    .collect::<Vec<u8>>();
    let raw_response = raw_roundtrip(addr, raw_request).await;
    let status_line = String::from_utf8_lossy(&raw_response);
    assert!(
        status_line.starts_with("HTTP/1.1 400"),
        "expected 400 for truncated multipart, raw response: {status_line:?}"
    );
    let event = wait_for_event(&reg, "seq-mp-cut", "rejected")
        .await
        .unwrap();
    assert_eq!(event.status, Some(400), "ledger: {event:?}");
    assert!(!reg.committed_contains("seq-mp-cut"));

    // 4. Abrupt client cancellation mid-upload -> terminal rejection, no half
    //    state. The server observes the broken stream and settles the op.
    abort_upload(addr, "seq-mp-cancel").await;
    let event = wait_for_event(&reg, "seq-mp-cancel", "rejected")
        .await
        .unwrap();
    assert!(
        matches!(event.status, Some(400 | 500)),
        "unexpected cancellation terminal status: {event:?}"
    );
    assert!(!reg.committed_contains("seq-mp-cancel"));

    // 5. A valid JSON request after all the faults succeeds.
    let res = client
        .post(format!("{base}/json"))
        .header("x-op", "seq-json-ok")
        .json(&serde_json::json!({"value": "clean-json"}))
        .send()
        .await
        .expect("valid json response");
    assert_eq!(res.status(), StatusCode::OK);
    wait_for_event(&reg, "seq-json-ok", "success").await;

    // 6. A valid tiny multipart request succeeds and commits its fields.
    let form = reqwest::multipart::Form::new()
        .part("note", reqwest::multipart::Part::text("hello"))
        .part(
            "file",
            reqwest::multipart::Part::bytes(b"abc").file_name("a.txt"),
        );
    let res = client
        .post(format!("{base}/multipart"))
        .header("x-op", "seq-mp-ok")
        .multipart(form)
        .send()
        .await
        .expect("valid multipart response");
    assert_eq!(res.status(), StatusCode::OK);
    wait_for_event(&reg, "seq-mp-ok", "success").await;

    // 7. The ledger/state snapshot proves isolation: every fault op has a
    //    rejected event and zero committed entries; only the two success ops
    //    appear in committed state, each exactly once.
    let snapshot = client
        .get(format!("{base}/state"))
        .send()
        .await
        .unwrap()
        .json::<Snapshot>()
        .await
        .unwrap();

    for bad in ["seq-json-big", "seq-mp-big", "seq-mp-cut", "seq-mp-cancel"] {
        assert!(
            snapshot
                .events
                .iter()
                .any(|e| e.op == bad && e.outcome == "rejected"),
            "missing rejected terminal event for {bad}: {snapshot:?}"
        );
        assert!(
            !snapshot.committed.iter().any(|entry| entry.contains(bad)),
            "fault op {bad} leaked into committed state: {snapshot:?}"
        );
    }

    let json_commits = snapshot
        .committed
        .iter()
        .filter(|entry| entry.contains("seq-json-ok"))
        .count();
    let mp_commits = snapshot
        .committed
        .iter()
        .filter(|entry| entry.contains("seq-mp-ok"))
        .count();
    assert_eq!(json_commits, 1, "one json commit expected: {snapshot:?}");
    // Two fields (note + file) -> two committed entries for the one op.
    assert_eq!(
        mp_commits, 2,
        "two multipart field commits expected: {snapshot:?}"
    );

    // Each op has exactly one terminal event record from this sequence.
    let mut counts = HashMap::new();
    for event in &snapshot.events {
        *counts.entry(event.op.clone()).or_insert(0u32) += 1;
    }
    for op in [
        "seq-json-big",
        "seq-mp-big",
        "seq-mp-cut",
        "seq-mp-cancel",
        "seq-json-ok",
        "seq-mp-ok",
    ] {
        assert_eq!(
            counts.get(op),
            Some(&1),
            "op {op} must have one terminal event"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_body_and_rejection_compatibility() {
    let reg = Registry::new();
    let addr = spawn_server(reg.clone()).await;
    let client = http_client();
    let base = format!("http://{addr}");

    // Empty POST body into `Bytes` stays successful with length 0.
    let res = client
        .post(format!("{base}/empty"))
        .send()
        .await
        .expect("empty body response");
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.text().await.unwrap(), "len=0");

    // Valid JSON still works through the Result-extractor handler.
    let res = client
        .post(format!("{base}/json"))
        .header("x-op", "compat-json-ok")
        .json(&serde_json::json!({"value": "ok"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    wait_for_event(&reg, "compat-json-ok", "success").await;

    // Malformed JSON keeps the existing syntax rejection category (400) and
    // is recorded as a rejection without committing.
    let res = client
        .post(format!("{base}/json"))
        .header("x-op", "compat-json-bad")
        .header("content-type", "application/json")
        .body("{not valid json")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let event = wait_for_event(&reg, "compat-json-bad", "rejected")
        .await
        .unwrap();
    assert_eq!(event.status, Some(400));
    assert!(!reg.committed_contains("compat-json-bad"));

    // State extractor was used by every handler; the snapshot endpoint itself
    // proves the shared state survived across requests on the same server.
    let snapshot = client
        .get(format!("{base}/state"))
        .send()
        .await
        .unwrap()
        .json::<Snapshot>()
        .await
        .unwrap();
    assert!(snapshot
        .committed
        .iter()
        .any(|e| e.contains("compat-json-ok")));
    assert!(!snapshot
        .committed
        .iter()
        .any(|e| e.contains("compat-json-bad")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_failures_do_not_accumulate_intermediate_state() {
    let reg = Registry::new();
    let addr = spawn_server(reg.clone()).await;
    let client = http_client();
    let base = format!("http://{addr}");

    // Five oversized JSON attempts, each a distinct operation.
    for i in 0..5 {
        let op = format!("repeat-bad-{i}");
        let res = client
            .post(format!("{base}/json"))
            .header("x-op", &op)
            .json(&serde_json::json!({"value": "q".repeat(2048)}))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
        wait_for_event(&reg, &op, "rejected").await;
    }

    // A successful request afterwards must see a clean registry.
    let res = client
        .post(format!("{base}/json"))
        .header("x-op", "repeat-good")
        .json(&serde_json::json!({"value": "final"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    wait_for_event(&reg, "repeat-good", "success").await;

    let snapshot = reg.snapshot();
    assert_eq!(
        snapshot.committed.len(),
        1,
        "only the success commits: {snapshot:?}"
    );
    assert!(snapshot.committed[0].contains("repeat-good"));
    assert_eq!(snapshot.events.len(), 6, "five rejections + one success");
    assert!(snapshot.events.iter().all(|e| {
        if e.op.starts_with("repeat-bad") {
            e.outcome == "rejected" && e.status == Some(413)
        } else {
            e.outcome == "success"
        }
    }));
}
