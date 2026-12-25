//! Ported from `staging/src/k8s.io/apiserver/pkg/cel/library/urls.go`
//! (kubernetes release-1.35): `kubernetes.urls`, and the `kubernetes.URL`
//! value type of `staging/src/k8s.io/apiserver/pkg/cel/url.go`.
//!
//! Functions: `url(string)`, `isURL(string)` and the receiver functions
//! `getScheme`, `getHost`, `getHostname`, `getPort`, `getEscapedPath`,
//! `getQuery`.
//!
//! cel-go delegates to Go's `net/url`; the URL grammar is not WHATWG (the
//! `url` crate would disagree on scheme-less hosts, `a:b:c`, rootless
//! paths and escaping), so the pieces of `net/url/url.go` that upstream
//! reaches are ported in `kubernetes_rs_common::go_url`.
//!
//! Registered through `Context::add_function` as opaque values (the same
//! mechanism as `cel_authz_library`); a function name holds one handler, so
//! each handler dispatches on the receiver's runtime type.
//!
//! Known limitation: `string(url(...))` is not supported. upstream's
//! `ConvertToType` only handles identity and `type()` conversions, so
//! `string(<URL>)` is an error there too ("type conversion error from
//! 'kubernetes.URL' to 'string'"); here the stdlib `string` overload rejects
//! an opaque value with its own message.

use std::collections::HashMap;
use std::sync::Arc;

use cel::extractors::This;
use cel::objects::Opaque;
use cel::{Context, ExecutionError, Value};
use kubernetes_rs_common::go_url::{go_parse, parse_request_uri, GoUrl};

const URL_TYPE: &str = "kubernetes.URL";

/// `apiservercel.URL`; `Equal` compares `URL.String()` (url.go:56-62).
#[derive(Clone, Debug)]
struct UrlVal(GoUrl);

impl PartialEq for UrlVal {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_go_string() == other.0.to_go_string()
    }
}
impl Eq for UrlVal {}

impl Opaque for UrlVal {
    fn runtime_type_name(&self) -> &str {
        URL_TYPE
    }
}

type R = Result<Value, ExecutionError>;

/// Go strings are arbitrary bytes (cel-go `types.String` keeps a decoded
/// `%FF` verbatim, urls.go getHost/getQuery via net/url); the cel crate's
/// `Value::String` is `Arc<String>`, so invalid UTF-8 cannot be represented
/// and is replaced with U+FFFD. Tracked in #5442 (non-UTF-8
/// CEL strings).
fn string_value(b: &[u8]) -> Value {
    Value::String(Arc::new(String::from_utf8_lossy(b).into_owned()))
}

fn no_such_overload() -> ExecutionError {
    ExecutionError::function_error("kubernetes.URL", "no such overload")
}

fn receiver(this: &Value) -> Result<&GoUrl, ExecutionError> {
    match this {
        Value::Opaque(o) => o
            .downcast_ref::<UrlVal>()
            .map(|u| &u.0)
            .ok_or_else(no_such_overload),
        _ => Err(no_such_overload()),
    }
}

/// Registers `kubernetes.urls` on the evaluation context.
pub fn register(ctx: &mut Context<'_, '_>) {
    use crate::cel_struct::add_function;
    // stringToUrl (urls.go:157-173): ParseRequestURI validates, then Parse
    // produces the value (ParseRequestURI mishandles fragments).
    add_function(ctx, "url", |s: Arc<String>| -> R {
        parse_request_uri(&s)
            .and_then(|_| go_parse(&s))
            .map(|u| Value::Opaque(Arc::new(UrlVal(u))))
            .map_err(|e| {
                ExecutionError::function_error(
                    "url",
                    format!("URL parse error during conversion from string: {e}"),
                )
            })
    });
    // isURL (urls.go:231-238)
    add_function(ctx, "isURL", |s: Arc<String>| -> R {
        Ok(Value::Bool(parse_request_uri(&s).is_ok()))
    });
    add_function(ctx, "getScheme", |This(this): This<Value>| -> R {
        Ok(string_value(receiver(&this)?.scheme.as_bytes()))
    });
    add_function(ctx, "getHost", |This(this): This<Value>| -> R {
        Ok(string_value(&receiver(&this)?.host))
    });
    add_function(ctx, "getHostname", |This(this): This<Value>| -> R {
        Ok(string_value(&receiver(&this)?.split_host_port().0))
    });
    add_function(ctx, "getPort", |This(this): This<Value>| -> R {
        Ok(string_value(&receiver(&this)?.split_host_port().1))
    });
    add_function(ctx, "getEscapedPath", |This(this): This<Value>| -> R {
        Ok(string_value(receiver(&this)?.escaped_path().as_bytes()))
    });
    add_function(ctx, "getQuery", |This(this): This<Value>| -> R {
        let u = receiver(&this)?;
        let map: HashMap<String, Value> = u
            .query()
            .into_iter()
            .map(|(k, vs)| {
                (
                    String::from_utf8_lossy(&k).into_owned(),
                    Value::List(Arc::new(vs.iter().map(|v| string_value(v)).collect())),
                )
            })
            .collect();
        Ok(map.into())
    });
}
