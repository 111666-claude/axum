use crate::{
    extract::{nested_path::SetNestedPath, Request},
    handler::Handler,
};
use axum_core::response::IntoResponse;
use matchit::MatchError;
use std::{borrow::Cow, collections::HashMap, convert::Infallible, fmt, sync::Arc};
use tower_layer::Layer;
use tower_service::Service;

use super::{
    composite::{MergeConflict, MergeConflictKind, RouteEntry, RouterMergeError},
    future::RouteFuture,
    nested::NestedRootMarker,
    strip_prefix::StripPrefix,
    url_params,
    Endpoint,
    MethodRouter,
    RootNestBehavior,
    Route,
    RouteId,
    NEST_TAIL_PARAM,
};

pub(super) struct PathRouter<S> {
    routes: Vec<Endpoint<S>>,
    node: Arc<Node>,
}

fn validate_path(path: &str) -> Result<(), &'static str> {
    if path.is_empty() {
        return Err("Paths must start with a `/`. Use \"/\" for root routes");
    } else if !path.starts_with('/') {
        return Err("Paths must start with a `/`");
    }

    Ok(())
}

/// Map an internal composition error onto the structured [`MergeConflictKind`].
///
/// The internal errors are plain strings produced by this crate, so matching on
/// their stable prefixes keeps the kind classification in one place.
fn classify_conflict(message: &str) -> MergeConflictKind {
    if message.starts_with("Overlapping method route") {
        MergeConflictKind::Method
    } else if message.starts_with("Cannot merge two") {
        MergeConflictKind::Fallback
    } else {
        MergeConflictKind::Path
    }
}

impl<S> PathRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    pub(super) fn route(
        &mut self,
        path: &str,
        method_router: MethodRouter<S>,
    ) -> Result<(), Cow<'static, str>> {
        validate_path(path)?;

        if let Some((route_id, Endpoint::MethodRouter(prev_method_router))) = self
            .node
            .path_to_route_id
            .get(path)
            .and_then(|route_id| self.routes.get(route_id.0).map(|svc| (*route_id, svc)))
        {
            // if we're adding a new `MethodRouter` to a route that already has one just
            // merge them. This makes `.route("/", get(_)).route("/", post(_))` work
            let service = Endpoint::MethodRouter(
                prev_method_router
                    .clone()
                    .merge_for_path(Some(path), method_router)?,
            );
            self.routes[route_id.0] = service;
        } else {
            let endpoint = Endpoint::MethodRouter(method_router);
            self.new_route(path, endpoint)?;
        }

        Ok(())
    }

    pub(super) fn method_not_allowed_fallback<H, T>(&mut self, handler: &H)
    where
        H: Handler<T, S>,
        T: 'static,
    {
        for endpoint in self.routes.iter_mut() {
            if let Endpoint::MethodRouter(rt) = endpoint {
                *rt = rt.clone().default_fallback(handler.clone());
            }
        }
    }

    pub(super) fn route_service<T>(
        &mut self,
        path: &str,
        service: T,
    ) -> Result<(), Cow<'static, str>>
    where
        T: Service<Request, Error = Infallible> + Clone + Send + Sync + 'static,
        T::Response: IntoResponse,
        T::Future: Send + 'static,
    {
        self.route_endpoint(path, Endpoint::Route(Route::new(service)))
    }

    pub(super) fn route_endpoint(
        &mut self,
        path: &str,
        endpoint: Endpoint<S>,
    ) -> Result<(), Cow<'static, str>> {
        validate_path(path)?;

        self.new_route(path, endpoint)?;

        Ok(())
    }

    fn set_node(&mut self, path: &str, id: RouteId) -> Result<(), String> {
        let node = Arc::make_mut(&mut self.node);

        node.insert(path, id)
            .map_err(|err| format!("Invalid route {path:?}: {err}"))
    }

    fn new_route(&mut self, path: &str, endpoint: Endpoint<S>) -> Result<(), String> {
        let id = RouteId(self.routes.len());
        self.set_node(path, id)?;
        self.routes.push(endpoint);
        Ok(())
    }

    /// Merge the routes of `other`, collecting every conflict instead of
    /// stopping at the first one. `self` is only replaced once all entries
    /// validate, so a failed merge leaves the router untouched.
    pub(super) fn merge_checked(&mut self, other: Self) -> Result<(), RouterMergeError> {
        let entries = self.merge_entries(other);
        self.stage_and_commit(entries)
    }

    /// Collect the routes of `other` into entries that can be replayed onto this
    /// router. This does not mutate `self`; it is the "build" half of an atomic
    /// merge.
    fn merge_entries(&self, other: Self) -> Vec<RouteEntry<S>> {
        let Self { routes, node } = other;

        routes
            .into_iter()
            .enumerate()
            .map(|(id, endpoint)| {
                let route_id = RouteId(id);
                let path = node
                    .route_id_to_path
                    .get(&route_id)
                    .expect("no path for route id. This is a bug in axum. Please file an issue")
                    .clone();

                RouteEntry::Route { path, endpoint }
            })
            .collect()
    }

    /// Nest `router` at `path_to_nest_at`, collecting every conflict and only
    /// publishing once all entries validate, so a failed nest leaves the router
    /// untouched.
    pub(super) fn nest_checked(
        &mut self,
        path_to_nest_at: &str,
        router: Self,
        root_behavior: &RootNestBehavior<S>,
    ) -> Result<(), RouterMergeError> {
        let entries = self
            .nest_entries(path_to_nest_at, router, root_behavior)
            .map_err(|msg| {
                RouterMergeError::new(vec![MergeConflict::new(
                    path_to_nest_at,
                    MergeConflictKind::Path,
                    msg.to_string(),
                )])
            })?;
        self.stage_and_commit(entries)
    }

    /// Collect the routes produced by nesting `router` at `path_to_nest_at` into
    /// entries, applying the prefix-stripping and nested-path layers. This does
    /// not mutate `self`; it is the "build" half of an atomic nest.
    fn nest_entries(
        &self,
        path_to_nest_at: &str,
        router: Self,
        root_behavior: &RootNestBehavior<S>,
    ) -> Result<Vec<RouteEntry<S>>, Cow<'static, str>> {
        /// Like [`RootNestBehavior`] but with the explicit root endpoint handled.
        enum EmptiedRootNestBehavior {
            RootOnly,
            SlashOnly,
            RootAndSlash,
        }

        let prefix = validate_nest_path(path_to_nest_at)?;

        let Self { routes, node } = router;

        let mut entries = Vec::new();

        let root_behavior = match root_behavior {
            RootNestBehavior::ExplicitRoot(endpoint) => {
                entries.push(nested_entry(prefix, path_to_nest_at, "", endpoint.clone()));
                EmptiedRootNestBehavior::SlashOnly
            }
            RootNestBehavior::RootOnly => EmptiedRootNestBehavior::RootOnly,
            RootNestBehavior::SlashOnly => EmptiedRootNestBehavior::SlashOnly,
            RootNestBehavior::RootAndSlash => EmptiedRootNestBehavior::RootAndSlash,
        };

        for (id, endpoint) in routes.into_iter().enumerate() {
            let route_id = RouteId(id);
            let inner_path = node
                .route_id_to_path
                .get(&route_id)
                .expect("no path for route id. This is a bug in axum. Please file an issue");

            if &**inner_path == "/" {
                match &root_behavior {
                    EmptiedRootNestBehavior::RootOnly => {
                        entries.push(nested_entry(prefix, path_to_nest_at, "", endpoint));
                    }
                    EmptiedRootNestBehavior::SlashOnly => {
                        entries.push(nested_entry(prefix, path_to_nest_at, "/", endpoint));
                    }
                    EmptiedRootNestBehavior::RootAndSlash => {
                        entries.push(nested_entry(prefix, path_to_nest_at, "", endpoint.clone()));
                        entries.push(nested_entry(prefix, path_to_nest_at, "/", endpoint));
                    }
                }
                continue;
            }

            entries.push(RouteEntry::Nested {
                prefix: prefix.to_owned(),
                inner_path: inner_path.clone(),
                endpoint: nested_endpoint(prefix, path_to_nest_at, endpoint),
            });
        }

        Ok(entries)
    }

    pub(super) fn nest_service<T>(
        &mut self,
        path_to_nest_at: &str,
        svc: T,
    ) -> Result<(), Cow<'static, str>>
    where
        T: Service<Request, Error = Infallible> + Clone + Send + Sync + 'static,
        T::Response: IntoResponse,
        T::Future: Send + 'static,
    {
        let prefix = validate_nest_path(path_to_nest_at)?;

        let path = format!("{prefix}/{{*{NEST_TAIL_PARAM}}}");

        let layer = (
            StripPrefix::layer(prefix),
            SetNestedPath::layer(path_to_nest_at),
        );
        let endpoint = Endpoint::Route(Route::new(layer.layer(svc)));

        self.route_endpoint(&path, endpoint.clone())?;

        // `/{*rest}` is not matched by `/` so we need to also register a router at the
        // prefix itself. Otherwise if you were to nest at `/foo` then `/foo` itself
        // wouldn't match, which it should
        self.route_endpoint(prefix, endpoint.clone())?;
        // same goes for `/foo/`, that should also match
        self.route_endpoint(&format!("{prefix}/"), endpoint)?;

        Ok(())
    }

    /// Replay every staged entry against a throw-away clone of `self`.
    ///
    /// The live router is not touched until all entries validate, so a conflict
    /// leaves `self` exactly as it was. Every detected conflict is collected.
    fn stage_and_commit(
        &mut self,
        entries: Vec<RouteEntry<S>>,
    ) -> Result<(), RouterMergeError> {
        let mut tentative = self.clone();
        let mut conflicts: Vec<MergeConflict> = Vec::new();

        for entry in entries {
            let path = entry.target_path();
            if let Err(err) = tentative.apply_entry(entry) {
                conflicts.push(MergeConflict::new(
                    path,
                    classify_conflict(&err),
                    err.to_string(),
                ));
            }
        }

        if conflicts.is_empty() {
            *self = tentative;
            Ok(())
        } else {
            // `tentative` is dropped here; `self` was never mutated.
            Err(RouterMergeError::new(conflicts))
        }
    }

    /// Apply a single staged entry to this (tentative) router.
    fn apply_entry(&mut self, entry: RouteEntry<S>) -> Result<(), Cow<'static, str>> {
        match entry {
            RouteEntry::Route { path, endpoint } => match endpoint {
                Endpoint::MethodRouter(method_router) => self.route(&path, method_router),
                // `route_service` would wrap this `Route` in another `Route`
                endpoint @ Endpoint::Route(_) => self.route_endpoint(&path, endpoint),
            },
            RouteEntry::Nested {
                prefix,
                inner_path,
                endpoint,
            } => {
                let path = path_for_nested_route(&prefix, &inner_path);
                match endpoint {
                    Endpoint::MethodRouter(method_router) => {
                        self.route(&path, method_router)
                    }
                    endpoint @ Endpoint::Route(_) => {
                        self.route_endpoint(&path, endpoint)
                    }
                }
            }
        }
    }

    pub(super) fn layer<L>(self, layer: L) -> Self
    where
        L: Layer<Route> + Clone + Send + Sync + 'static,
        L::Service: Service<Request> + Clone + Send + Sync + 'static,
        <L::Service as Service<Request>>::Response: IntoResponse + 'static,
        <L::Service as Service<Request>>::Error: Into<Infallible> + 'static,
        <L::Service as Service<Request>>::Future: Send + 'static,
    {
        let routes = self
            .routes
            .into_iter()
            .map(|endpoint| endpoint.layer(layer.clone()))
            .collect();

        Self {
            routes,
            node: self.node,
        }
    }

    #[track_caller]
    pub(super) fn route_layer<L>(self, layer: L) -> Self
    where
        L: Layer<Route> + Clone + Send + Sync + 'static,
        L::Service: Service<Request> + Clone + Send + Sync + 'static,
        <L::Service as Service<Request>>::Response: IntoResponse + 'static,
        <L::Service as Service<Request>>::Error: Into<Infallible> + 'static,
        <L::Service as Service<Request>>::Future: Send + 'static,
    {
        if self.routes.is_empty() {
            panic!(
                "Adding a route_layer before any routes is a no-op. \
                 Add the routes you want the layer to apply to first."
            );
        }

        let routes = self
            .routes
            .into_iter()
            .map(|endpoint| endpoint.layer(layer.clone()))
            .collect();

        Self {
            routes,
            node: self.node,
        }
    }

    pub(super) fn has_routes(&self) -> bool {
        !self.routes.is_empty()
    }

    pub(super) fn with_state<S2>(self, state: S) -> PathRouter<S2> {
        let routes = self
            .routes
            .into_iter()
            .map(|endpoint| match endpoint {
                Endpoint::MethodRouter(method_router) => {
                    Endpoint::MethodRouter(method_router.with_state(state.clone()))
                }
                Endpoint::Route(route) => Endpoint::Route(route),
            })
            .collect();

        PathRouter {
            routes,
            node: self.node,
        }
    }

    #[allow(clippy::result_large_err)]
    pub(super) fn call_with_state(
        &self,
        #[cfg_attr(not(feature = "original-uri"), allow(unused_mut))] mut req: Request,
        state: S,
    ) -> Result<RouteFuture<Infallible>, (Request, S)> {
        #[cfg(feature = "original-uri")]
        {
            use crate::extract::OriginalUri;

            if req.extensions().get::<OriginalUri>().is_none() {
                let original_uri = OriginalUri(req.uri().clone());
                req.extensions_mut().insert(original_uri);
            }
        }

        if req.uri().path() == "/"
            && matches!(
                req.extensions().get::<NestedRootMarker>(),
                Some(NestedRootMarker::Slash)
            )
        {
            return Err((req, state));
        }

        let (mut parts, body) = req.into_parts();

        match self.node.at(parts.uri.path()) {
            Ok(match_) => {
                let id = *match_.value;

                #[cfg(feature = "matched-path")]
                crate::extract::matched_path::set_matched_path_for_request(
                    id,
                    &self.node.route_id_to_path,
                    &mut parts.extensions,
                );

                url_params::insert_url_params(&mut parts.extensions, &match_.params);

                let endpoint = self
                    .routes
                    .get(id.0)
                    .expect("no route for id. This is a bug in axum. Please file an issue");

                let req = Request::from_parts(parts, body);
                match endpoint {
                    Endpoint::MethodRouter(method_router) => {
                        Ok(method_router.call_with_state(req, state))
                    }
                    Endpoint::Route(route) => Ok(route.call_ref(req)),
                }
            }
            // explicitly handle all variants in case matchit adds
            // new ones we need to handle differently
            Err(MatchError::NotFound) => Err((Request::from_parts(parts, body), state)),
        }
    }
}

impl<S> Default for PathRouter<S> {
    fn default() -> Self {
        Self {
            routes: Default::default(),
            node: Default::default(),
        }
    }
}

impl<S> fmt::Debug for PathRouter<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PathRouter")
            .field("routes", &self.routes)
            .field("node", &self.node)
            .finish()
    }
}

impl<S> Clone for PathRouter<S> {
    fn clone(&self) -> Self {
        Self {
            routes: self.routes.clone(),
            node: self.node.clone(),
        }
    }
}

/// Wrapper around `matchit::Router` that supports merging two `Router`s.
#[derive(Clone, Default)]
struct Node {
    inner: matchit::Router<RouteId>,
    route_id_to_path: HashMap<RouteId, Arc<str>>,
    path_to_route_id: HashMap<Arc<str>, RouteId>,
}

impl Node {
    fn insert(
        &mut self,
        path: impl Into<String>,
        val: RouteId,
    ) -> Result<(), matchit::InsertError> {
        let path = path.into();

        self.inner.insert(&path, val)?;

        let shared_path: Arc<str> = path.into();
        self.route_id_to_path.insert(val, shared_path.clone());
        self.path_to_route_id.insert(shared_path, val);

        Ok(())
    }

    fn at<'n, 'p>(
        &'n self,
        path: &'p str,
    ) -> Result<matchit::Match<'n, 'p, &'n RouteId>, MatchError> {
        self.inner.at(path)
    }
}

impl fmt::Debug for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Node")
            .field("paths", &self.route_id_to_path)
            .finish()
    }
}

fn validate_nest_path(path: &str) -> Result<&str, &'static str> {
    if !path.starts_with('/') {
        return Err("Nesting paths must start with a `/`.");
    }
    if path.len() < 2 {
        return Err("Nesting at `/` is not supported.");
    }
    if path.ends_with("/") {
        return Err("Nesting paths must not end with a `/`.");
    }

    if path.split('/').any(|segment| {
        segment.starts_with("{*") && segment.ends_with('}') && !segment.ends_with("}}")
    }) {
        return Err("Invalid route: nested routes cannot contain wildcards (*)");
    }

    Ok(path)
}

pub(crate) fn path_for_nested_route<'a>(prefix: &'a str, path: &'a str) -> Cow<'a, str> {
    debug_assert!(prefix.starts_with('/'));
    debug_assert!(!prefix.ends_with('/'));

    if path.is_empty() {
        Cow::Borrowed(prefix)
    } else {
        debug_assert!(path.starts_with('/'));
        Cow::Owned(format!("{prefix}{path}"))
    }
}

/// Apply the layers a nested route needs so requests see the stripped prefix
/// and the path they were nested at.
fn nested_endpoint<S>(
    prefix: &str,
    path_to_nest_at: &str,
    endpoint: Endpoint<S>,
) -> Endpoint<S>
where
    S: Clone + Send + Sync + 'static,
{
    let layer = (
        StripPrefix::layer(prefix),
        SetNestedPath::layer(path_to_nest_at),
    );
    endpoint.layer(layer)
}

/// Build a single nested entry for a route at `inner_path` inside the nested
/// router.
fn nested_entry<S>(
    prefix: &str,
    path_to_nest_at: &str,
    inner_path: &str,
    endpoint: Endpoint<S>,
) -> RouteEntry<S>
where
    S: Clone + Send + Sync + 'static,
{
    RouteEntry::Nested {
        prefix: prefix.to_owned(),
        inner_path: inner_path.into(),
        endpoint: nested_endpoint(prefix, path_to_nest_at, endpoint),
    }
}
