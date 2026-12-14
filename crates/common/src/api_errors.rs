//! Port of the `metav1.Status` constructors in
//! `k8s.io/apimachinery/pkg/api/errors/errors.go` (release-1.35).
//!
//! Each returns [`Error::Status`], the Rust counterpart of
//! `*errors.StatusError`: the reason, code, message and `details` are the
//! constructor's own. `NewInvalid` and `NewGenericServerResponse` live on
//! [`Error`] (`new_invalid`, `generic_server_response`).
//!
//! A qualified resource is `(group, resource)`; its `String()` is `resource`
//! for the core group and `resource.group` otherwise (`schema.GroupResource`).
//! A qualified kind renders the same way.

use crate::error::Error;
use crate::types::{Status, StatusCause, StatusDetails};

/// `GroupResource.String()` / `GroupKind.String()`.
fn qualified(group: &str, name: &str) -> String {
    if group.is_empty() {
        name.to_string()
    } else {
        format!("{name}.{group}")
    }
}

/// Go `%q` for the strings the constructors quote: names and operations.
fn quote(s: &str) -> String {
    crate::authz::reasons::quoted(s)
}

fn nz(s: &str) -> Option<String> {
    Some(s.to_string()).filter(|s| !s.is_empty())
}

fn secs(s: i32) -> Option<i32> {
    Some(s).filter(|s| *s != 0)
}

fn details(group: &str, kind: &str, name: &str) -> StatusDetails {
    StatusDetails {
        name: nz(name),
        group: nz(group),
        kind: nz(kind),
        uid: None,
        causes: None,
        retry_after_seconds: None,
    }
}

fn plain(message: String, reason: &str, code: u16) -> Error {
    Error::Status(Box::new(Status::failure(message, reason, code)))
}

fn with(message: String, reason: &str, code: u16, d: StatusDetails) -> Error {
    Error::Status(Box::new(Status::failure_with_details(
        message, reason, code, d,
    )))
}

/// `NewNotFound` (errors.go:145-158).
pub fn new_not_found(group: &str, resource: &str, name: &str) -> Error {
    with(
        format!("{} {} not found", qualified(group, resource), quote(name)),
        "NotFound",
        404,
        details(group, resource, name),
    )
}

/// `NewAlreadyExists` (errors.go:160-174).
pub fn new_already_exists(group: &str, resource: &str, name: &str) -> Error {
    with(
        format!(
            "{} {} already exists",
            qualified(group, resource),
            quote(name)
        ),
        "AlreadyExists",
        409,
        details(group, resource, name),
    )
}

/// `NewGenerateNameConflict` (errors.go:176-193).
pub fn new_generate_name_conflict(
    group: &str,
    resource: &str,
    name: &str,
    retry_after_seconds: i32,
) -> Error {
    let mut d = details(group, resource, name);
    d.retry_after_seconds = secs(retry_after_seconds);
    with(
        format!(
            "{} {} already exists, the server was not able to generate a unique name for the object",
            qualified(group, resource),
            quote(name)
        ),
        "AlreadyExists",
        409,
        d,
    )
}

/// `NewUnauthorized` (errors.go:195-207).
pub fn new_unauthorized(reason: &str) -> Error {
    let message = if reason.is_empty() {
        "not authorized"
    } else {
        reason
    };
    plain(message.to_string(), "Unauthorized", 401)
}

/// `NewForbidden` (errors.go:209-230).
pub fn new_forbidden(group: &str, resource: &str, name: &str, err: &str) -> Error {
    let q = qualified(group, resource);
    let message = if group.is_empty() && resource.is_empty() {
        format!("forbidden: {err}")
    } else if name.is_empty() {
        format!("{q} is forbidden: {err}")
    } else {
        format!("{q} {} is forbidden: {err}", quote(name))
    };
    with(message, "Forbidden", 403, details(group, resource, name))
}

/// `NewConflict` (errors.go:232-245).
pub fn new_conflict(group: &str, resource: &str, name: &str, err: &str) -> Error {
    with(
        format!(
            "Operation cannot be fulfilled on {} {}: {err}",
            qualified(group, resource),
            quote(name)
        ),
        "Conflict",
        409,
        details(group, resource, name),
    )
}

/// `NewApplyConflict` (errors.go:247-261).
pub fn new_apply_conflict(causes: Vec<StatusCause>, message: &str) -> Error {
    let mut d = details("", "", "");
    d.causes = Some(causes).filter(|c| !c.is_empty());
    with(message.to_string(), "Conflict", 409, d)
}

/// `NewGone` (errors.go:263-272), deprecated upstream in favour of
/// [`new_resource_expired`].
pub fn new_gone(message: &str) -> Error {
    plain(message.to_string(), "Gone", 410)
}

/// `NewResourceExpired` (errors.go:274-282): reason `Expired`, code 410.
pub fn new_resource_expired(message: &str) -> Error {
    plain(message.to_string(), "Expired", 410)
}

/// `NewBadRequest` (errors.go:315-325).
pub fn new_bad_request(reason: &str) -> Error {
    plain(reason.to_string(), "BadRequest", 400)
}

/// `NewTooManyRequests` (errors.go:327-338).
pub fn new_too_many_requests(message: &str, retry_after_seconds: i32) -> Error {
    let mut d = details("", "", "");
    d.retry_after_seconds = secs(retry_after_seconds);
    with(message.to_string(), "TooManyRequests", 429, d)
}

/// `NewServiceUnavailable` (errors.go:340-348).
pub fn new_service_unavailable(reason: &str) -> Error {
    plain(reason.to_string(), "ServiceUnavailable", 503)
}

/// `NewMethodNotSupported` (errors.go:350-363).
pub fn new_method_not_supported(group: &str, resource: &str, action: &str) -> Error {
    with(
        format!(
            "{action} is not supported on resources of kind {}",
            quote(&qualified(group, resource))
        ),
        "MethodNotAllowed",
        405,
        details(group, resource, ""),
    )
}

/// `NewServerTimeout` (errors.go:365-380): the operation is carried in
/// `details.name`.
pub fn new_server_timeout(
    group: &str,
    resource: &str,
    operation: &str,
    retry_after_seconds: i32,
) -> Error {
    let mut d = details(group, resource, operation);
    d.retry_after_seconds = secs(retry_after_seconds);
    with(
        format!(
            "The {operation} operation against {} could not be completed at this time, please try again.",
            qualified(group, resource)
        ),
        "ServerTimeout",
        500,
        d,
    )
}

/// `NewServerTimeoutForKind` (errors.go:382-385).
pub fn new_server_timeout_for_kind(
    group: &str,
    kind: &str,
    operation: &str,
    retry_after_seconds: i32,
) -> Error {
    new_server_timeout(group, kind, operation, retry_after_seconds)
}

/// `NewInternalError` (errors.go:387-399): the cause carries only a message.
pub fn new_internal_error(err: &str) -> Error {
    let mut d = details("", "", "");
    d.causes = Some(vec![StatusCause {
        reason: None,
        message: Some(err.to_string()),
        field: None,
    }]);
    with(
        format!("Internal error occurred: {err}"),
        "InternalError",
        500,
        d,
    )
}

/// `NewTimeoutError` (errors.go:401-414).
pub fn new_timeout_error(message: &str, retry_after_seconds: i32) -> Error {
    let mut d = details("", "", "");
    d.retry_after_seconds = secs(retry_after_seconds);
    with(format!("Timeout: {message}"), "Timeout", 504, d)
}

/// `NewTooManyRequestsError` (errors.go:416-425).
pub fn new_too_many_requests_error(message: &str) -> Error {
    plain(
        format!("Too many requests: {message}"),
        "TooManyRequests",
        429,
    )
}

/// `NewRequestEntityTooLargeError` (errors.go:427-435).
pub fn new_request_entity_too_large_error(message: &str) -> Error {
    plain(
        format!("Request entity too large: {message}"),
        "RequestEntityTooLarge",
        413,
    )
}
