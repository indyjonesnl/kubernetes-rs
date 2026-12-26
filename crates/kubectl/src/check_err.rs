//! `cmdutil.CheckErr` (`staging/src/k8s.io/kubectl/pkg/cmd/util/helpers.go`
//! `checkErr` / `StandardErrorMessage`, release-1.35): the line kubectl prints
//! for the error a command returns.

use crate::resource_builder::Aggregate;
use kubernetes_rs_client::api_status::ApiStatusError;

/// `meta.NoResourceMatchError` of a resource a `RESTMapper` does not know.
#[derive(Debug)]
pub struct NoResourceMatchError {
    pub resource: String,
    /// Empty when none was given.
    pub group: String,
}

impl std::fmt::Display for NoResourceMatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the server doesn't have a resource type \"{}\"",
            self.resource
        )?;
        if !self.group.is_empty() {
            write!(f, " in group \"{}\"", self.group)?;
        }
        Ok(())
    }
}

impl std::error::Error for NoResourceMatchError {}

/// The message for `err`, without the trailing newline.
pub fn message(err: &anyhow::Error) -> String {
    // `isInvalidReasonStatusError`: only the status itself, and only here;
    // `messageForError` prints it as any other status.
    if let Some(status) = err
        .chain()
        .next()
        .and_then(|e| e.downcast_ref::<ApiStatusError>())
        .filter(|s| s.reason == "Invalid")
    {
        return invalid_message(status);
    }
    // `utilerrors.Aggregate`: `MultipleErrors(\`\`, err.Errors())`, one line
    // per error.
    if let Some(Aggregate(errs)) = err
        .chain()
        .next()
        .and_then(|e| e.downcast_ref::<Aggregate>())
    {
        return errs
            .iter()
            .map(message_for_error)
            .collect::<Vec<_>>()
            .join("\n");
    }
    standard_error_message(err).unwrap_or_else(|| {
        // `%v` of a wrapped error holds every cause.
        let message = format!("{err:#}");
        if rendered(&message) {
            message
        } else {
            format!("error: {message}")
        }
    })
}

/// `messageForError`: unlike `checkErr` it adds no `error: `.
fn message_for_error(err: &anyhow::Error) -> String {
    standard_error_message(err).unwrap_or_else(|| format!("{err:#}"))
}

/// `StandardErrorMessage`: a server status or a failed connection.
fn standard_error_message(err: &anyhow::Error) -> Option<String> {
    // The status itself, not one somebody wrapped.
    if let Some(status) = err
        .chain()
        .next()
        .and_then(|e| e.downcast_ref::<ApiStatusError>())
    {
        let message = &status.message;
        if rendered(message) {
            return Some(message.clone());
        }
        return Some(match status.reason.as_str() {
            "Unauthorized" => format!("error: You must be logged in to the server ({message})"),
            "" => format!("Error from server: {message}"),
            reason => format!("Error from server ({reason}): {message}"),
        });
    }
    // `checkErr` prints a `NoResourceMatchError` without `error: `.
    if let Some(e) = err
        .chain()
        .next()
        .and_then(|e| e.downcast_ref::<NoResourceMatchError>())
    {
        return Some(e.to_string());
    }
    // `*url.Error`: the request never got an answer.
    err.chain()
        .find_map(|e| e.downcast_ref::<reqwest::Error>())
        .filter(|e| e.is_connect() || e.is_request() || e.is_timeout())
        .map(connection_message)
}

/// The `isInvalidReasonStatusError` case of `checkErr`.
fn invalid_message(status: &ApiStatusError) -> String {
    // The client has already put `StandardErrorMessage`'s prefix on it.
    let message = status
        .message
        .strip_prefix("Error from server (Invalid): ")
        .unwrap_or(&status.message);
    let mut s = "The request is invalid".to_string();
    // `Details == nil`: the client sets `retry_after_seconds` from the presence
    // of `details` itself (`Some(0)` when it names no delay).
    if status.retry_after_seconds.is_none() {
        if !message.is_empty() {
            s = format!("{s}: {message}");
        }
        return s;
    }
    let details = status.details.as_deref();
    if let Some(d) = details.filter(|d| !d.kind.is_empty() || !d.name.is_empty()) {
        s = format!("The {} {:?} is invalid", d.kind, d.name);
    } else if !message.is_empty() && status.causes.is_empty() {
        s = format!("{s}: {message}");
    }
    // `statusCausesToAggrError`, then `MultilineError`.
    let mut causes: Vec<String> = Vec::new();
    for (i, cause) in status.cause_messages.iter().enumerate() {
        let field = details.and_then(|d| d.cause_fields.get(i));
        let line = format!("{}: {cause}", field.map_or("", String::as_str));
        if !causes.contains(&line) {
            causes.push(line);
        }
    }
    match causes.as_slice() {
        [] => s,
        [cause] => format!("{s}: {cause}"),
        _ => format!("{s}: \n* {}", causes.join("\n* ")),
    }
}

/// Already in the form `checkErr` prints: the client renders a server status
/// when it builds the error.
fn rendered(message: &str) -> bool {
    message.starts_with("error: ") || message.starts_with("Error from server")
}

fn connection_message(e: &reqwest::Error) -> String {
    let mut cause: &dyn std::error::Error = e;
    loop {
        let refused = cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::ConnectionRefused);
        if refused {
            // `url.Parse(t.URL).Host`: the port only when it was given.
            let host = e.url().map_or_else(String::new, |url| {
                let host = url.host_str().unwrap_or_default();
                url.port()
                    .map_or_else(|| host.to_string(), |port| format!("{host}:{port}"))
            });
            return format!(
                "The connection to the server {host} was refused - did you specify the right host or port?"
            );
        }
        match cause.source() {
            Some(source) => cause = source,
            None => return format!("Unable to connect to the server: {cause}"),
        }
    }
}
