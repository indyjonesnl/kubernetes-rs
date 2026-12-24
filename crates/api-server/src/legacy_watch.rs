//! The deprecated `watch/` path prefix.
//!
//! The installer adds a `watch/<collection>` and a `watch/<collection>/{name}`
//! route for every resource that can be watched
//! (`staging/src/k8s.io/apiserver/pkg/endpoints/installer.go:529-541`, `:568-595`).
//! Both run `ListResource` with `forceWatch`, which narrows the item form with
//! a `metadata.name` field selector (`endpoints/handlers/get.go:229-249`).
//! Here such a request is served by the collection's own `?watch=true`
//! handler. The filters have already run by then, so they see the request as
//! it was sent.

use axum::extract::Request;
use axum::http::{Method, Uri};
use axum::response::{IntoResponse, Response};
use tower::ServiceExt;

/// The resource routes, without the filters, that a legacy watch is served by.
#[derive(Clone)]
pub struct Target(pub axum::Router);

/// The collection path and, for the item form, the object's name (still
/// percent-encoded) of a legacy watch path.
fn split(path: &str) -> Option<(String, Option<&str>)> {
    let segments: Vec<&str> = path.strip_prefix('/')?.split('/').collect();
    let root_len = match *segments.first()? {
        "api" => 2,
        "apis" => 3,
        _ => return None,
    };
    let (root, rest) = segments.split_at_checked(root_len)?;
    let ["watch", rest @ ..] = rest else {
        return None;
    };
    let (collection, name) = match rest {
        [_] | ["namespaces", _, _] => (rest, None),
        [collection @ .., name] if matches!(collection, [_] | ["namespaces", _, _]) => {
            (collection, Some(*name))
        }
        _ => return None,
    };
    // Subresources of a namespace, not namespaced resources.
    if matches!(collection, ["namespaces", _, "status" | "finalize"]) {
        return None;
    }
    // Listable but not watchable, so upstream installs no route.
    if collection.last() == Some(&"componentstatuses") {
        return None;
    }
    let path = format!("/{}/{}", root.join("/"), collection.join("/"));
    Some((path, name))
}

/// The `?watch=true` request a legacy watch stands for: `None` if `uri` is not
/// one, an error if its `fieldSelector` names another object.
pub fn rewrite(uri: &Uri) -> Option<Result<Uri, kubernetes_rs_common::Error>> {
    let (path, name) = split(uri.path())?;
    let mut selector = None;
    let mut query: Vec<&str> = Vec::new();
    for pair in uri.query().unwrap_or_default().split('&') {
        match url::form_urlencoded::parse(pair.as_bytes()).next() {
            None => {}
            Some((key, _)) if key == "watch" => {}
            Some((key, value)) => {
                // The first value counts (`DecodeParameters`).
                if key == "fieldSelector" && selector.is_none() {
                    selector = Some((pair, !value.is_empty()));
                }
                query.push(pair);
            }
        }
    }
    let mut name_selector = None;
    if let Some(name) = name {
        let escaped = name.replace('&', "%26").replace('+', "%2B");
        let term = format!("fieldSelector=metadata.name%3D{escaped}");
        let exact = |q: &str| crate::audit::field_selector_exact_match(q, "metadata.name");
        match selector {
            Some((given, true)) => {
                if exact(given) != exact(&term) {
                    return Some(Err(kubernetes_rs_common::Error::BadRequest(
                        "fieldSelector metadata.name doesn't match requested name".to_string(),
                    )));
                }
            }
            _ => {
                query.retain(|p| selector.is_none_or(|(given, _)| *p != given));
                name_selector = Some(term);
            }
        }
    }
    query.extend(name_selector.as_deref());
    query.push("watch=true");
    Some(
        format!("{path}?{}", query.join("&"))
            .parse()
            .map_err(|_| kubernetes_rs_common::Error::BadRequest("invalid watch path".into())),
    )
}

/// Serve `req` if it is a legacy watch, else hand it back.
pub async fn serve(mut req: Request) -> Result<Response, Box<Request>> {
    if req.method() != Method::GET {
        return Err(Box::new(req));
    }
    let Some(target) = req.extensions().get::<Target>().cloned() else {
        return Err(Box::new(req));
    };
    match rewrite(req.uri()) {
        None => Err(Box::new(req)),
        Some(Err(e)) => Ok(e.into_response()),
        Some(Ok(uri)) => {
            *req.uri_mut() = uri;
            Ok(target.0.oneshot(req).await.into_response())
        }
    }
}
