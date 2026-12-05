//! Tests for the atomic, non-panicking composition entry points:
//! [`Router::merge_checked`] and [`Router::nest_checked`].

use super::*;
use crate::routing::{MergeConflictKind, RouterMergeError};

async fn body_text(res: Response) -> String {
    let bytes = http_body_util::BodyExt::collect(res.into_body())
        .await
        .unwrap()
        .to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

fn get_request(path: &str) -> Request<Body> {
    Request::builder()
        .method(Method::GET)
        .uri(path)
        .body(Body::empty())
        .unwrap()
}

#[crate::test]
async fn merge_checked_succeeds_and_routes() {
    let one: Router = Router::new().route("/foo", get(|| async { "foo" }));
    let two: Router = Router::new().route("/bar", get(|| async { "bar" }));

    let app = one.merge_checked(two).expect("no conflicts");

    let res = app.clone().oneshot(get_request("/foo")).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(body_text(res).await, "foo");

    let res = app.oneshot(get_request("/bar")).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(body_text(res).await, "bar");
}

#[crate::test]
async fn merge_checked_returns_error_without_panicking() {
    let one: Router = Router::new().route("/foo", get(|| async { "old" }));
    let two: Router = Router::new().route("/foo", get(|| async { "new" }));

    let result = one.clone().merge_checked(two);
    let err = result.expect_err("overlapping GET must be rejected");

    assert_eq!(err.conflicts().len(), 1);
    let conflict = &err.conflicts()[0];
    assert_eq!(conflict.path(), "/foo");
    assert_eq!(conflict.kind(), MergeConflictKind::Method);
}

#[crate::test]
async fn merge_checked_failure_keeps_old_router_serving() {
    // The old handler must keep serving after a rejected composition.
    let one: Router = Router::new().route("/foo", get(|| async { "old" }));
    let two: Router = Router::new().route("/foo", get(|| async { "new" }));

    let err = one.clone().merge_checked(two).unwrap_err();
    assert_eq!(err.conflicts()[0].kind(), MergeConflictKind::Method);

    // The router returned by value on the error side is dropped; the original
    // `one` still answers with the old GET handler and still 405s for POST.
    let res = one.clone().oneshot(get_request("/foo")).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(body_text(res).await, "old");

    let res = one
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/foo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::METHOD_NOT_ALLOWED);
}

#[crate::test]
async fn merge_checked_failure_is_retryable_without_side_effects() {
    // A failed submission must be safe to repeat: it never publishes anything,
    // so retrying the same bad payload keeps producing the same conflict and
    // leaves the router serving exactly what it had before the first attempt.
    let base: Router = Router::new().route("/foo", get(|| async { "old" }));
    let incoming: Router = Router::new().route("/foo", get(|| async { "new" }));

    for _ in 0..3 {
        let err = base
            .clone()
            .merge_checked(incoming.clone())
            .expect_err("overlap must keep being rejected");
        assert_eq!(err.conflicts().len(), 1);
        assert_eq!(err.conflicts()[0].path(), "/foo");
        assert_eq!(err.conflicts()[0].kind(), MergeConflictKind::Method);
    }

    let res = base.oneshot(get_request("/foo")).await.unwrap();
    assert_eq!(body_text(res).await, "old");
}

#[crate::test]
async fn merge_checked_is_all_or_nothing_under_partial_conflict() {
    // `two` contains one good route and one conflicting route. Even the good
    // route must not be visible because the whole combination is rejected.
    let one: Router = Router::new().route("/conflict", get(|| async { "old" }));
    let two: Router = Router::new()
        .route("/conflict", get(|| async { "dup" }))
        .route("/fresh", get(|| async { "fresh" }));

    let err = one.clone().merge_checked(two).unwrap_err();
    // Only the conflicting route is reported; the good route simply isn't added.
    assert_eq!(err.conflicts().len(), 1);
    assert_eq!(err.conflicts()[0].path(), "/conflict");

    let res = one.oneshot(get_request("/fresh")).await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[crate::test]
async fn merge_checked_collects_multiple_conflicts() {
    let one: Router = Router::new()
        .route("/a", get(|| async {}))
        .route("/b", get(|| async {}));
    let two: Router = Router::new()
        .route("/a", get(|| async {}))
        .route("/b", get(|| async {}));

    let err = one.merge_checked(two).unwrap_err();
    let paths: Vec<&str> = err.conflicts().iter().map(|c| c.path()).collect();
    assert!(paths.contains(&"/a"));
    assert!(paths.contains(&"/b"));
    assert_eq!(err.conflicts().len(), 2);
}

#[crate::test]
async fn merge_checked_is_deterministic_and_adds_no_duplicates() {
    // Building the same combination from the same base repeatedly yields the
    // same routing result and never grows the route table: every successful
    // submission merges into a fresh clone of the base rather than mutating it,
    // so a retried (or duplicated) *successful* request cannot double-register
    // a route.
    let base: Router = Router::new().route("/foo", get(|| async { "foo" }));
    let incoming: Router = Router::new().route("/bar", get(|| async { "bar" }));

    let first = base.clone().merge_checked(incoming.clone()).unwrap();
    let second = base.clone().merge_checked(incoming.clone()).unwrap();

    for app in [first, second] {
        let res = app.clone().oneshot(get_request("/foo")).await.unwrap();
        assert_eq!(body_text(res).await, "foo");
        let res = app.clone().oneshot(get_request("/bar")).await.unwrap();
        assert_eq!(body_text(res).await, "bar");
        let res = app.oneshot(get_request("/baz")).await.unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    // The base itself was never mutated by the submissions above.
    let res = base.oneshot(get_request("/bar")).await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[crate::test]
async fn merge_checked_complementary_methods_merge() {
    // Distinct methods on the same path are a valid merge, not a conflict.
    let one: Router = Router::new().route("/foo", get(|| async { "get" }));
    let two: Router = Router::new().route("/foo", post(|| async { "post" }));

    let app = one.merge_checked(two).unwrap();

    let res = app.clone().oneshot(get_request("/foo")).await.unwrap();
    assert_eq!(body_text(res).await, "get");

    let res = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/foo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(body_text(res).await, "post");
}

#[crate::test]
async fn merge_checked_two_custom_fallbacks_conflicts() {
    async fn fallback_a() -> (StatusCode, &'static str) {
        (StatusCode::NOT_FOUND, "a")
    }
    async fn fallback_b() -> (StatusCode, &'static str) {
        (StatusCode::NOT_FOUND, "b")
    }

    let one: Router = Router::new()
        .route("/foo", get(|| async {}))
        .fallback(fallback_a);
    let two: Router = Router::new()
        .route("/bar", get(|| async {}))
        .fallback(fallback_b);

    let err = one.clone().merge_checked(two).unwrap_err();
    assert!(err
        .conflicts()
        .iter()
        .any(|c| c.kind() == MergeConflictKind::Fallback));

    // Old fallback still wins.
    let res = one.oneshot(get_request("/nope")).await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    assert_eq!(body_text(res).await, "a");
}

#[crate::test]
async fn merge_checked_method_router_fallback_conflict_is_classified() {
    // Two `MethodRouter`s at the same path that each carry their own fallback
    // collide on their fallback, reported as a fallback conflict rather than a
    // generic method overlap.
    async fn route_fallback() -> StatusCode {
        StatusCode::IM_A_TEAPOT
    }

    let one: Router = Router::new().route(
        "/foo",
        get(|| async { "get" }).fallback(route_fallback),
    );
    let two: Router = Router::new().route(
        "/foo",
        post(|| async { "post" }).fallback(route_fallback),
    );

    let err = one.merge_checked(two).unwrap_err();
    assert_eq!(err.conflicts().len(), 1);
    assert_eq!(err.conflicts()[0].path(), "/foo");
    assert_eq!(err.conflicts()[0].kind(), MergeConflictKind::Fallback);
}

#[crate::test]
async fn merge_checked_keeps_default_404_when_no_custom_fallback() {
    let one: Router = Router::new().route("/foo", get(|| async {}));
    let two: Router = Router::new().route("/bar", get(|| async {}));

    let app = one.merge_checked(two).unwrap();

    let res = app.oneshot(get_request("/missing")).await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    assert!(body_text(res).await.is_empty());
}

#[crate::test]
async fn nest_checked_succeeds_and_strips_prefix() {
    let inner: Router = Router::new().route("/bar", get(|| async { "bar" }));

    let app = Router::new()
        .nest_checked("/foo", inner)
        .expect("nesting should succeed");

    let res = app.oneshot(get_request("/foo/bar")).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(body_text(res).await, "bar");
}

#[crate::test]
async fn nest_checked_conflict_keeps_old_router() {
    let existing: Router = Router::new().route("/foo/bar", get(|| async { "old" }));
    let inner: Router = Router::new().route("/bar", get(|| async { "new" }));

    let err = existing
        .clone()
        .nest_checked("/foo", inner)
        .expect_err("overlapping nested route must be rejected");

    assert_eq!(err.conflicts().len(), 1);
    assert_eq!(err.conflicts()[0].path(), "/foo/bar");
    // Both sides handle GET on the same path, so this is a method overlap.
    assert_eq!(err.conflicts()[0].kind(), MergeConflictKind::Method);

    let res = existing
        .oneshot(get_request("/foo/bar"))
        .await
        .unwrap();
    assert_eq!(body_text(res).await, "old");
}

#[crate::test]
async fn merge_checked_catch_all_conflict_is_a_path_conflict() {
    // Two catch-all routes overlapping the same prefix is a matchit insertion
    // conflict, reported as a path conflict rather than a method overlap.
    let one: Router = Router::new().nest_service("/x", service_fn(|_: Request| async {
        Ok::<_, Infallible>(Response::new(Body::empty()))
    }));
    // `nest_service` reserves `/x/{*__private__axum_nest_tail_param}`; a second
    // catch-all under the same prefix collides with it.
    let two: Router = Router::new().route(
        "/x/{*other}",
        get(|| async { "other" }),
    );

    let err = one.merge_checked(two).expect_err("catch-alls must collide");

    assert_eq!(err.conflicts()[0].kind(), MergeConflictKind::Path);
    assert!(err.conflicts()[0].path().starts_with("/x"));
}

#[crate::test]
async fn nest_checked_rebuild_is_deterministic() {
    // Nesting the same inner router into fresh copies of the base repeatedly
    // yields identical routing and never double-registers a route.
    let inner: Router = Router::new().route("/bar", get(|| async { "bar" }));

    let first = Router::new().nest_checked("/foo", inner.clone()).unwrap();
    let second = Router::new().nest_checked("/foo", inner).unwrap();

    for app in [first, second] {
        let res = app.clone().oneshot(get_request("/foo/bar")).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(body_text(res).await, "bar");
        let res = app.oneshot(get_request("/foo/missing")).await.unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }
}

#[crate::test]
async fn nest_checked_failure_is_retryable_without_side_effects() {
    let base: Router = Router::new().route("/foo/bar", get(|| async { "old" }));
    let inner: Router = Router::new().route("/bar", get(|| async { "new" }));

    for _ in 0..3 {
        let err = base
            .clone()
            .nest_checked("/foo", inner.clone())
            .expect_err("the same conflict must be reported on every attempt");
        assert_eq!(err.conflicts()[0].kind(), MergeConflictKind::Method);
    }

    let res = base.oneshot(get_request("/foo/bar")).await.unwrap();
    assert_eq!(body_text(res).await, "old");
}

#[crate::test]
async fn nest_checked_rejects_root_prefix_without_panicking() {
    let inner: Router = Router::new().route("/bar", get(|| async {}));

    let err = Router::new()
        .nest_checked("/", inner)
        .expect_err("nesting at root is invalid");

    assert_eq!(err.conflicts()[0].kind(), MergeConflictKind::Path);
}

#[crate::test]
async fn head_requests_still_use_get_handler_with_empty_body() {
    // Preserve the documented GET->HEAD behavior after a checked merge.
    let app = Router::new()
        .merge_checked(Router::new().route("/foo", get(|| async { "body" })))
        .unwrap();

    let res = app
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri("/foo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(res.status(), StatusCode::OK);
    assert!(body_text(res).await.is_empty());
}

#[crate::test]
async fn error_is_send_sync_and_display_lists_conflicts() {
    crate::test_helpers::assert_send::<RouterMergeError>();
    crate::test_helpers::assert_sync::<RouterMergeError>();

    let one: Router = Router::new().route("/foo", get(|| async {}));
    let two: Router = Router::new().route("/foo", get(|| async {}));
    let err = one.merge_checked(two).unwrap_err();

    let rendered = err.to_string();
    assert!(rendered.contains("/foo"));
    assert!(rendered.contains("conflict"));
}

#[crate::test]
async fn checked_merge_and_nest_keep_state_working() {
    // State types are still enforced at compile time: every router below shares
    // `AppState`, and the merged + nested combination serves a handler that
    // reads that state.
    #[derive(Clone)]
    struct AppState {
        value: u32,
    }

    async fn read_state(State(state): State<AppState>) -> String {
        state.value.to_string()
    }

    let state = AppState { value: 42 };

    let merged: Router<AppState> = Router::new()
        .merge_checked(Router::new().route("/merged", get(read_state)))
        .unwrap();

    let inner: Router<AppState> = Router::new().route("/nested", get(read_state));

    let app = merged
        .nest_checked("/api", inner)
        .unwrap()
        .with_state(state);

    let res = app
        .clone()
        .oneshot(get_request("/merged"))
        .await
        .unwrap();
    assert_eq!(body_text(res).await, "42");

    let res = app.oneshot(get_request("/api/nested")).await.unwrap();
    assert_eq!(body_text(res).await, "42");
}
