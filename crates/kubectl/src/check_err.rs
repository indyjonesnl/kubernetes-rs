//! `cmdutil.CheckErr` (`staging/src/k8s.io/kubectl/pkg/cmd/util/helpers.go`
//! `checkErr` / `StandardErrorMessage`, release-1.35): the line kubectl prints
//! for the error a command returns.

use kubernetes_rs_client::api_status::ApiStatusError;

/// The message for `err`, without the trailing newline.
pub fn message(err: &anyhow::Error) -> String {
    // The status itself, not one somebody wrapped.
    if let Some(status) = err
        .chain()
        .next()
        .and_then(|e| e.downcast_ref::<ApiStatusError>())
    {
        if !rendered(&status.message) {
            let message = &status.message;
            return match status.reason.as_str() {
                "Unauthorized" => format!("error: You must be logged in to the server ({message})"),
                "" => format!("Error from server: {message}"),
                reason => format!("Error from server ({reason}): {message}"),
            };
        }
    }
    // `*url.Error`: the request never got an answer.
    if let Some(e) = err
        .chain()
        .find_map(|e| e.downcast_ref::<reqwest::Error>())
        .filter(|e| e.is_connect() || e.is_request() || e.is_timeout())
    {
        return connection_message(e);
    }
    // `%v` of a wrapped error holds every cause.
    let message = format!("{err:#}");
    if rendered(&message) {
        message
    } else {
        format!("error: {message}")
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
