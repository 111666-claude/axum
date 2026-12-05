//! Staged, atomic composition of routers.
//!
//! The fallible composition entry points on [`Router`](super::Router) validate an
//! entire combined routing tree *before* publishing any of it. Building the tree
//! is split into two phases:
//!
//! 1. The routes that would be added are collected into [`RouteEntry`] values,
//!    without touching the live router.
//! 2. The entries are replayed against a private, throw-away clone of the router.
//!    Every conflict is collected. Only when there are none is the clone swapped
//!    in as the new router, so a failed composition leaves the original router
//!    untouched.
//!
//! This module only owns the public, recoverable error type and the intermediate
//! route representation. The actual replay logic lives on
//! [`PathRouter`](super::path_router::PathRouter), which can reach its own
//! private fields.

use super::Endpoint;
use std::{error::Error, fmt, sync::Arc};

/// The kind of a [`MergeConflict`].
///
/// This is intentionally non-exhaustive: additional ways in which two routers
/// can fail to combine may be reported in the future without breaking callers
/// that match on the kind.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum MergeConflictKind {
    /// Two routes cannot occupy the same path. This covers both identical paths
    /// registered as raw services and paths whose patterns overlap (for example
    /// `/{id}` and `/static`).
    Path,
    /// The same HTTP method is handled by two handlers at the same path.
    Method,
    /// Both routers define an explicit [fallback](super::Router::fallback), and a
    /// router can only have one.
    Fallback,
}

/// A single conflict that prevented two routers from being combined.
///
/// Returned as part of a [`RouterMergeError`]. Use [`MergeConflict::path`] to
/// learn which route caused the conflict and [`MergeConflict::kind`] to learn
/// what kind of conflict it was. The original, human-readable explanation is
/// available through the [`Display`] implementation of [`RouterMergeError`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeConflict {
    path: String,
    kind: MergeConflictKind,
    detail: String,
}

impl MergeConflict {
    pub(crate) fn new(path: impl Into<String>, kind: MergeConflictKind, detail: String) -> Self {
        Self {
            path: path.into(),
            kind,
            detail,
        }
    }

    /// Build a conflict describing two routers that each define an explicit
    /// fallback. The fallback is registered on `/`.
    pub(crate) fn fallback(detail: impl Into<String>) -> Self {
        Self::new("/", MergeConflictKind::Fallback, detail.into())
    }

    /// The path of the route that could not be combined.
    ///
    /// For fallback conflicts this is `/`, the path the fallback is registered
    /// on.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// What kind of conflict was detected at [`path`](Self::path).
    #[must_use]
    pub fn kind(&self) -> MergeConflictKind {
        self.kind.clone()
    }

    /// The original, human-readable explanation of the conflict.
    #[must_use]
    pub fn detail(&self) -> &str {
        &self.detail
    }
}

impl fmt::Display for MergeConflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "route {:?}: {}", self.path, self.detail)
    }
}

/// Error returned by the non-panicking router composition methods
/// ([`Router::merge_checked`](super::Router::merge_checked) and
/// [`Router::nest_checked`](super::Router::nest_checked)).
///
/// The operation that produced this error did not modify the router it was
/// called on; the previously installed router keeps handling requests. Every
/// detected conflict is available through [`RouterMergeError::conflicts`], so a
/// caller can report all of them at once instead of fixing and resubmitting one
/// at a time.
///
/// # Examples
///
/// ```
/// use axum::{routing::get, Router};
///
/// let existing: Router = Router::new().route("/users", get(|| async { "old" }));
/// let incoming: Router = Router::new().route("/users", get(|| async { "new" }));
///
/// let result = existing.clone().merge_checked(incoming);
/// assert!(result.is_err());
///
/// // The original router is still in place and serving the old handler.
/// let err = result.unwrap_err();
/// assert_eq!(err.conflicts().len(), 1);
/// assert_eq!(err.conflicts()[0].path(), "/users");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouterMergeError {
    conflicts: Vec<MergeConflict>,
}

impl RouterMergeError {
    pub(crate) fn new(conflicts: Vec<MergeConflict>) -> Self {
        Self { conflicts }
    }

    /// Build an error for a nesting request whose prefix is itself invalid,
    /// before any route is staged.
    pub(crate) fn from_nest_path(path: &str, detail: &str) -> Self {
        Self::new(vec![MergeConflict::new(
            path,
            MergeConflictKind::Path,
            detail.to_owned(),
        )])
    }

    /// Every conflict that prevented the routers from being combined.
    ///
    /// The slice is never empty: an error is only produced when at least one
    /// conflict was found.
    #[must_use]
    pub fn conflicts(&self) -> &[MergeConflict] {
        &self.conflicts
    }

    /// Consume the error, taking ownership of its conflicts.
    pub(crate) fn into_conflicts(self) -> Vec<MergeConflict> {
        self.conflicts
    }
}

impl fmt::Display for RouterMergeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "failed to combine routers: {} conflict(s) detected, the original router was left unchanged",
            self.conflicts.len()
        )?;
        for conflict in &self.conflicts {
            writeln!(f, "  - {conflict}")?;
        }
        Ok(())
    }
}

impl Error for RouterMergeError {}

/// One route that has been staged for, but not yet published as part of, an
/// atomic composition.
///
/// Entries are replayed against a throw-away router during validation so that a
/// failed composition never leaves partially written routes behind. All path
/// data is owned so staging entries does not keep a borrow of the live router.
pub(super) enum RouteEntry<S> {
    /// A route merged in directly (via `merge`).
    Route {
        path: Arc<str>,
        endpoint: Endpoint<S>,
    },
    /// A route produced by nesting another router under a prefix.
    Nested {
        /// The validated prefix the inner router is nested at.
        prefix: String,
        /// The path of the route *inside* the nested router (empty for its root).
        inner_path: Arc<str>,
        endpoint: Endpoint<S>,
    },
}

impl<S> RouteEntry<S> {
    /// The path this entry would occupy once the nesting prefix (if any) is
    /// applied.
    pub(super) fn target_path(&self) -> String {
        match self {
            Self::Route { path, .. } => path.to_string(),
            Self::Nested {
                prefix,
                inner_path,
                ..
            } => super::path_router::path_for_nested_route(prefix, inner_path).into_owned(),
        }
    }
}
