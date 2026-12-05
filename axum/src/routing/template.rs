//! Route-template migration: shared validation/encoding and a runtime
//! dual-stack migration router.
//!
//! The pure, crate-independent rules (template grammar, locatable errors,
//! segment vs catch-all encoding, legacy conversion, version negotiation and
//! the atomic [`MigrationSwitch`]) live in
//! [`axum_core::path_template`] and are re-exported here. This module adds the
//! axum integration:
//!
//! - [`Router::try_route`](crate::Router::try_route), the non-panicking
//!   counterpart of [`Router::route`](crate::Router::route), returning a
//!   locatable [`RouteTemplateError`];
//! - [`MigrationHandle`], a cloneable, runtime-switchable migration state
//!   handle;
//! - [`MigrationRouter`], a [`Service`](tower_service::Service) that routes
//!   each request between a legacy string-template [`Router`] and a new
//!   typed-path [`Router`] according to the negotiated client version and the
//!   committed migration mode. Unknown versions are explicitly degraded to the
//!   legacy stack and marked with a response header.
//!
//! The migration workflow is validate-the-whole-set first
//! ([`validate_migration_templates`]), then
//! [`MigrationHandle::commit_typed_default`]; a failed validation never
//! switches the default, and [`MigrationHandle::rollback`] flips the default
//! back at runtime without restarting the server.

use std::{
    convert::Infallible,
    fmt,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use bytes::Bytes;
use http::header::{HeaderMap, HeaderName, HeaderValue};
use http::StatusCode;
use pin_project_lite::pin_project;
use tower_service::Service;

use axum_core::response::{IntoResponse, Response};

use crate::{
    body::{Body, HttpBody},
    extract::Request,
    routing::future::RouteFuture,
    Router,
};

pub use axum_core::path_template::{
    convert_legacy_template, decode_capture_value, encode_capture, encode_catch_all_value,
    encode_segment_value, render_template, validate_templates, Capture, CaptureDecodeError,
    CaptureKind, ClientTemplateVersion, DegradationReason, MigrationCommitError, MigrationMode,
    MigrationSnapshot, MigrationSwitch, PathTemplate, RenderError, TemplateError,
    TemplateErrorKind, ValidationReport, CATCH_ALL_ENCODE_SET, DEFAULT_DEGRADATION_HEADER,
    DEFAULT_VERSION_HEADER, SEGMENT_ENCODE_SET,
};

/// Validate a mixed set of current templates and legacy (`:param` / `*param`)
/// templates.
///
/// Legacy templates are converted with the shared converter; conversion
/// failures are collected as [`TemplateError`]s in the report instead of
/// aborting the migration. A report with [`ValidationReport::is_valid`] `false`
/// must not be committed as the new default.
#[must_use]
pub fn validate_migration_templates(current: &[&str], legacy: &[&str]) -> ValidationReport {
    let mut report = ValidationReport::default();
    for template in current {
        report.push(PathTemplate::parse(template).map(|_| ()));
    }
    for legacy_template in legacy {
        match convert_legacy_template(legacy_template) {
            Ok(canonical) => report.push(PathTemplate::parse(&canonical).map(|_| ())),
            Err(error) => report.push(Err(error)),
        }
    }
    report
}

/// An error returned by [`Router::try_route`](crate::Router::try_route).
#[derive(Debug)]
pub enum RouteTemplateError {
    /// The template failed the shared grammar/validation rules.
    ///
    /// The inner error is locatable (template, byte offset, segment, capture).
    InvalidTemplate(TemplateError),
    /// The template was syntactically valid but registration with the matcher
    /// failed (for example a route conflict or overlapping method route).
    Registration {
        /// The template that could not be registered.
        path: String,
        /// The matcher/runtime error message.
        message: String,
    },
}

impl fmt::Display for RouteTemplateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidTemplate(error) => error.fmt(f),
            Self::Registration { path, message } => {
                write!(f, "failed to register route template {path:?}: {message}")
            }
        }
    }
}

impl std::error::Error for RouteTemplateError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidTemplate(error) => Some(error),
            Self::Registration { .. } => None,
        }
    }
}

impl From<TemplateError> for RouteTemplateError {
    fn from(error: TemplateError) -> Self {
        Self::InvalidTemplate(error)
    }
}

impl IntoResponse for RouteTemplateError {
    fn into_response(self) -> Response {
        let body = self.to_string();
        (StatusCode::BAD_REQUEST, body).into_response()
    }
}

/// Which stack a request was routed to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteStack {
    /// The legacy string-template router.
    Legacy,
    /// The new typed-path router.
    Typed,
}

/// The routing decision for one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteSelection {
    /// The negotiated client version (`None` when no version header was sent).
    pub client: Option<ClientTemplateVersion>,
    /// The stack that should handle the request.
    pub stack: RouteStack,
    /// `Some` when the request took an explicit degradation path.
    pub degraded: Option<DegradationReason>,
}

/// A cloneable handle to the runtime migration state.
///
/// All clones share the same underlying [`MigrationSwitch`], so a commit or
/// rollback through any handle is visible to every [`MigrationRouter`] using
/// it (and to every request in flight afterwards).
#[derive(Clone)]
pub struct MigrationHandle {
    switch: Arc<MigrationSwitch>,
    version_header: HeaderName,
    degradation_header: HeaderName,
}

impl MigrationHandle {
    /// Create a handle starting in `mode` with the default header names.
    #[must_use]
    pub fn new(mode: MigrationMode) -> Self {
        Self {
            switch: Arc::new(MigrationSwitch::new(mode)),
            version_header: HeaderName::from_static(DEFAULT_VERSION_HEADER),
            degradation_header: HeaderName::from_static(DEFAULT_DEGRADATION_HEADER),
        }
    }

    /// Override the request header used for client version negotiation.
    #[must_use]
    pub fn with_version_header(mut self, header: HeaderName) -> Self {
        self.version_header = header;
        self
    }

    /// Override the response header used to signal degradation.
    #[must_use]
    pub fn with_degradation_header(mut self, header: HeaderName) -> Self {
        self.degradation_header = header;
        self
    }

    /// The underlying atomic switch.
    #[must_use]
    pub fn switch(&self) -> &MigrationSwitch {
        &self.switch
    }

    /// The current migration mode.
    #[must_use]
    pub fn mode(&self) -> MigrationMode {
        self.switch.mode()
    }

    /// The current migration revision.
    #[must_use]
    pub fn revision(&self) -> u64 {
        self.switch.revision()
    }

    /// A point-in-time snapshot of the migration state.
    #[must_use]
    pub fn snapshot(&self) -> MigrationSnapshot {
        self.switch.snapshot()
    }

    /// Validate and, only if the report is fully valid, commit the typed
    /// stack as the default.
    ///
    /// Returns the new revision on success. A failed report leaves the mode
    /// unchanged and returns [`MigrationCommitError`].
    pub fn commit_typed_default(
        &self,
        report: &ValidationReport,
    ) -> Result<u64, MigrationCommitError> {
        self.switch.commit_typed_default(report)
    }

    /// Roll the default back to the pre-commit mode at runtime.
    ///
    /// Takes effect for subsequent requests immediately; no restart required.
    pub fn rollback(&self) -> MigrationMode {
        self.switch.rollback()
    }

    /// Explicitly set the mode at runtime (operational kill switch).
    pub fn set_mode(&self, mode: MigrationMode) -> u64 {
        self.switch.set_mode(mode)
    }

    /// The configured version-header name.
    #[must_use]
    pub fn version_header(&self) -> &HeaderName {
        &self.version_header
    }

    /// The configured degradation-header name.
    #[must_use]
    pub fn degradation_header(&self) -> &HeaderName {
        &self.degradation_header
    }

    /// Negotiate the routing decision from request headers.
    #[must_use]
    pub fn select(&self, headers: &HeaderMap) -> RouteSelection {
        let header_present = headers.contains_key(&self.version_header);
        let client = headers
            .get(&self.version_header)
            .and_then(|value| value.to_str().ok())
            .map(ClientTemplateVersion::parse_header);

        match client {
            // Explicit legacy clients always reach the legacy stack.
            Some(ClientTemplateVersion::LegacyV1) => RouteSelection {
                client,
                stack: RouteStack::Legacy,
                degraded: None,
            },
            // Explicit typed clients always reach the typed stack, even before
            // the default has been committed (new/old clients coexist).
            Some(ClientTemplateVersion::TypedV2) => RouteSelection {
                client,
                stack: RouteStack::Typed,
                degraded: None,
            },
            // A present but unrecognized version is an explicit degradation:
            // serve the legacy behavior and signal why.
            Some(ClientTemplateVersion::Unknown) => RouteSelection {
                client,
                stack: RouteStack::Legacy,
                degraded: Some(DegradationReason::UnknownClientVersion),
            },
            // The marker was sent but could not be decoded as text: treat it as
            // an unknown version rather than silently following the default.
            None if header_present => RouteSelection {
                client: Some(ClientTemplateVersion::Unknown),
                stack: RouteStack::Legacy,
                degraded: Some(DegradationReason::UnknownClientVersion),
            },
            // No version marker: follow the committed default.
            None => RouteSelection {
                client: None,
                stack: if self.switch.mode().defaults_to_typed() {
                    RouteStack::Typed
                } else {
                    RouteStack::Legacy
                },
                degraded: None,
            },
        }
    }
}

impl fmt::Debug for MigrationHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MigrationHandle")
            .field("snapshot", &self.snapshot())
            .field("version_header", &self.version_header)
            .field("degradation_header", &self.degradation_header)
            .finish()
    }
}

/// A [`Service`](tower_service::Service) that runs the legacy string-template
/// router and the new typed-path router side by side.
///
/// Construct with [`MigrationRouter::new`], share a [`MigrationHandle`] via
/// [`MigrationRouter::with_handle`], and either pass the router to
/// [`crate::serve`] / [`crate::test_helpers::TestClient`] or wrap it in
/// [`tower::ServiceBuilder`].
///
/// See the [module docs](self) for the migration workflow.
#[derive(Debug)]
pub struct MigrationRouter<B = Body> {
    legacy: Router<()>,
    typed: Router<()>,
    handle: MigrationHandle,
    _body: PhantomData<fn() -> B>,
}

impl MigrationRouter {
    /// Create a dual-stack router in [`MigrationMode::DualStack`] with the
    /// default header names.
    ///
    /// `legacy` is the router built from old string templates (for example
    /// [`Router::route`](crate::Router::route)); `typed` is the router built
    /// from `TypedPath` routes (for example `RouterExt::typed_get`).
    #[must_use]
    pub fn new(legacy: Router<()>, typed: Router<()>) -> Self {
        Self {
            legacy,
            typed,
            handle: MigrationHandle::new(MigrationMode::DualStack),
            _body: PhantomData,
        }
    }

    /// Replace the migration handle (for example one shared with an admin
    /// endpoint that performs commit/rollback).
    #[must_use]
    pub fn with_handle(mut self, handle: MigrationHandle) -> Self {
        self.handle = handle;
        self
    }

    /// The migration handle driving this router.
    #[must_use]
    pub fn handle(&self) -> &MigrationHandle {
        &self.handle
    }

    /// The legacy string-template router.
    #[must_use]
    pub fn legacy_router(&self) -> &Router<()> {
        &self.legacy
    }

    /// The new typed-path router.
    #[must_use]
    pub fn typed_router(&self) -> &Router<()> {
        &self.typed
    }
}

impl<B> Clone for MigrationRouter<B> {
    fn clone(&self) -> Self {
        Self {
            legacy: self.legacy.clone(),
            typed: self.typed.clone(),
            handle: self.handle.clone(),
            _body: PhantomData,
        }
    }
}

pin_project! {
    /// Future returned by [`MigrationRouter`]'s [`Service::call`].
    pub struct MigrationFuture {
        #[pin]
        inner: RouteFuture<Infallible>,
        degradation_header: HeaderName,
        reason: Option<DegradationReason>,
    }
}

impl Future for MigrationFuture {
    type Output = Result<Response, Infallible>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.inner.poll(cx) {
            Poll::Ready(Ok(mut response)) => {
                if let Some(reason) = this.reason {
                    response.headers_mut().insert(
                        this.degradation_header.clone(),
                        HeaderValue::from_static(reason.as_str()),
                    );
                }
                Poll::Ready(Ok(response))
            }
            Poll::Ready(Err(never)) => match never {},
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<B> Service<Request<B>> for MigrationRouter<B>
where
    B: HttpBody<Data = Bytes> + Send + 'static,
    B::Error: Into<axum_core::BoxError>,
{
    type Response = Response;
    type Error = Infallible;
    type Future = MigrationFuture;

    #[inline]
    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: Request<B>) -> Self::Future {
        let selection = self.handle.select(req.headers());
        if selection.degraded.is_some() {
            self.handle.switch().record_degradation();
        }

        // Routers are cheap to clone (their inner state is `Arc`); clone the
        // chosen stack so the returned future owns its service.
        let mut router = match selection.stack {
            RouteStack::Legacy => self.legacy.clone(),
            RouteStack::Typed => self.typed.clone(),
        };

        let req = req.map(Body::new);
        let inner = router.call(req);

        MigrationFuture {
            inner,
            degradation_header: self.handle.degradation_header.clone(),
            reason: selection.degraded,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        extract::Path,
        routing::{get, Router},
        test_helpers::TestClient,
    };

    fn legacy_router() -> Router {
        Router::new().route(
            "/users/{id}",
            get(|Path(id): Path<String>| async move { format!("legacy:{id}") }),
        )
    }

    fn typed_router() -> Router {
        Router::new().route(
            "/users/{id}",
            get(|Path(id): Path<String>| async move { format!("typed:{id}") }),
        )
    }

    fn migration_client() -> (TestClient, MigrationHandle) {
        let handle = MigrationHandle::new(MigrationMode::DualStack);
        let router =
            MigrationRouter::new(legacy_router(), typed_router()).with_handle(handle.clone());
        let client = TestClient::new(router);
        (client, handle)
    }

    #[tokio::test]
    async fn versioned_clients_are_routed_to_their_stack() {
        let (client, _handle) = migration_client();

        let res = client.get("/users/42").await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.text().await, "legacy:42");

        let res = client
            .get("/users/42")
            .header(DEFAULT_VERSION_HEADER, "v1")
            .await;
        assert_eq!(res.text().await, "legacy:42");

        let res = client
            .get("/users/42")
            .header(DEFAULT_VERSION_HEADER, "v2")
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        assert!(res.headers().get(DEFAULT_DEGRADATION_HEADER).is_none());
        assert_eq!(res.text().await, "typed:42");
    }

    #[tokio::test]
    async fn unknown_version_explicitly_degrades_to_legacy() {
        let (client, handle) = migration_client();

        let res = client
            .get("/users/7")
            .header(DEFAULT_VERSION_HEADER, "v99")
            .await;
        assert_eq!(res.status(), StatusCode::OK);
        let degraded = res
            .headers()
            .get(DEFAULT_DEGRADATION_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        assert_eq!(res.text().await, "legacy:7");
        assert_eq!(
            degraded.as_deref(),
            Some(DegradationReason::UnknownClientVersion.as_str())
        );
        assert_eq!(handle.snapshot().degradation_count, 1);

        // Another unknown spelling degrades the same way.
        let res = client
            .get("/users/8")
            .header(DEFAULT_VERSION_HEADER, "v3-beta")
            .await;
        let degraded = res
            .headers()
            .get(DEFAULT_DEGRADATION_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        assert_eq!(res.text().await, "legacy:8");
        assert_eq!(degraded.as_deref(), Some("unknown-client-version"));
        assert_eq!(handle.snapshot().degradation_count, 2);
    }

    #[test]
    fn select_degrades_present_but_undecodable_version_header() {
        let handle = MigrationHandle::new(MigrationMode::TypedDefault);
        let mut headers = HeaderMap::new();
        // Obs-text byte that is not valid UTF-8 as a header string.
        if let Ok(value) = HeaderValue::from_bytes(&[0xff]) {
            headers.insert(HeaderName::from_static(DEFAULT_VERSION_HEADER), value);
            let selection = handle.select(&headers);
            assert_eq!(selection.stack, RouteStack::Legacy);
            assert_eq!(
                selection.degraded,
                Some(DegradationReason::UnknownClientVersion)
            );
        }
    }

    #[test]
    fn select_follows_committed_default_for_absent_header() {
        let dual = MigrationHandle::new(MigrationMode::DualStack);
        let selection = dual.select(&HeaderMap::new());
        assert_eq!(selection.client, None);
        assert_eq!(selection.stack, RouteStack::Legacy);
        assert_eq!(selection.degraded, None);

        let typed = MigrationHandle::new(MigrationMode::TypedDefault);
        let selection = typed.select(&HeaderMap::new());
        assert_eq!(selection.stack, RouteStack::Typed);
    }

    #[tokio::test]
    async fn commit_then_runtime_rollback_switches_default() {
        let handle = MigrationHandle::new(MigrationMode::DualStack);
        let router =
            MigrationRouter::new(legacy_router(), typed_router()).with_handle(handle.clone());
        let client = TestClient::new(router);

        // Before commit: unversioned default stays on legacy.
        assert_eq!(client.get("/users/1").await.text().await, "legacy:1");

        let report = validate_templates(["/users/{id}"]);
        assert!(report.is_valid());
        let revision = handle.commit_typed_default(&report).unwrap();
        assert_eq!(revision, 1);
        assert_eq!(handle.mode(), MigrationMode::TypedDefault);

        // After commit: the default is the typed stack.
        assert_eq!(client.get("/users/2").await.text().await, "typed:2");

        // Explicit legacy clients keep working on the old stack after commit.
        let res = client
            .get("/users/3")
            .header(DEFAULT_VERSION_HEADER, "1")
            .await;
        assert_eq!(res.text().await, "legacy:3");

        // Rollback is immediate and needs no restart.
        let rolled = handle.rollback();
        assert_eq!(rolled, MigrationMode::DualStack);
        assert_eq!(handle.mode(), MigrationMode::DualStack);
        assert_eq!(client.get("/users/4").await.text().await, "legacy:4");

        // New clients still reach typed after rollback (coexistence preserved).
        let res = client
            .get("/users/5")
            .header(DEFAULT_VERSION_HEADER, "2")
            .await;
        assert_eq!(res.text().await, "typed:5");
    }

    #[tokio::test]
    async fn invalid_report_refuses_commit_and_keeps_legacy_default() {
        let handle = MigrationHandle::new(MigrationMode::DualStack);
        let router =
            MigrationRouter::new(legacy_router(), typed_router()).with_handle(handle.clone());
        let client = TestClient::new(router);

        let report = validate_migration_templates(
            &["/users/{id}", "/bad/{capture"],
            &["/legacy/:id", "/unsafe/:user-id"],
        );
        assert!(!report.is_valid());
        // One unclosed current capture plus one unsafe legacy name; the valid
        // `/legacy/:id` is converted and checked successfully.
        assert_eq!(report.errors.len(), 2);

        let error = handle.commit_typed_default(&report).unwrap_err();
        assert!(matches!(error, MigrationCommitError::ValidationFailed(_)));
        assert_eq!(handle.mode(), MigrationMode::DualStack);
        assert_eq!(handle.revision(), 0);

        // The default never switched, so traffic is still served by legacy.
        assert_eq!(client.get("/users/9").await.text().await, "legacy:9");
    }

    #[test]
    fn shared_grammar_agrees_with_matchit() {
        use matchit::Router as MatchitRouter;

        let valid = [
            "/",
            "/users",
            "/users/{id}",
            "/users/{id}/teams/{team_id}",
            "/files/{name}.json",
            "/@{username}",
            "/users/team-{team_id}",
            "/{*rest}",
            "/files/{*path}",
            "/{{literal}}/{id}",
            "/users/{user-id}",
        ];
        for template in valid {
            assert!(
                PathTemplate::parse(template).is_ok(),
                "shared parser rejected valid template {template:?}"
            );
            let mut matcher = MatchitRouter::<()>::new();
            assert!(
                matcher.insert(template, ()).is_ok(),
                "matchit rejected template {template:?}"
            );
        }

        let invalid = [
            "/{*rest}/foo",
            "/files/{*rest}.txt",
            "/user-{first}-{last}",
            "/users/{",
            "/users/}",
            "/users/{}",
            "/{*}",
            "users/{id}",
        ];
        for template in invalid {
            assert!(
                PathTemplate::parse(template).is_err(),
                "shared parser accepted invalid template {template:?}"
            );
            let mut matcher = MatchitRouter::<()>::new();
            // matchit may reject via insertion; the leading-slash cases are
            // axum-level rules, so only assert matcher disagreement for the
            // grammar-level failures.
            let _ = matcher.insert(template, ());
        }

        // Explicit grammar-level invalid templates must also be rejected by
        // matchit itself (proving the shared rule is the matcher's rule).
        for template in [
            "/{*rest}/foo",
            "/files/{*rest}.txt",
            "/user-{first}-{last}",
            "/users/{",
            "/users/}",
            "/users/{}",
            "/{*}",
        ] {
            let mut matcher = MatchitRouter::<()>::new();
            assert!(
                matcher.insert(template, ()).is_err(),
                "matchit accepted grammar-invalid template {template:?}"
            );
        }
    }

    #[test]
    fn try_route_reports_locatable_template_error() {
        let err = Router::<()>::new()
            .try_route("/users/{bad", get(|| async {}))
            .unwrap_err();
        let RouteTemplateError::InvalidTemplate(template_err) = err else {
            panic!("expected an invalid template error");
        };
        assert_eq!(template_err.offset(), 7);
        assert_eq!(template_err.capture(), Some("bad"));
        let message = template_err.to_string();
        assert!(message.contains("byte offset 7"));
        assert!(message.contains("segment 1"));
    }

    #[tokio::test]
    async fn try_route_valid_router_serves() {
        let router = Router::new()
            .try_route(
                "/users/{id}",
                get(|Path(id): Path<u32>| async move { format!("id={id}") }),
            )
            .unwrap();
        let client = TestClient::new(router);
        let res = client.get("/users/42").await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.text().await, "id=42");

        // Invalid registration returns the structured error instead of panicking.
        let err = Router::<()>::new()
            .try_route("/{*rest}/nope", get(|| async {}))
            .unwrap_err();
        assert!(matches!(err, RouteTemplateError::InvalidTemplate(_)));
    }
}
