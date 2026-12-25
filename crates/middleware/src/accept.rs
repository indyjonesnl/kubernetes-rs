//! `Accept` negotiation, a port of what the apiserver runs for every response:
//!
//! * `goautoneg.ParseAccept` (`github.com/munnerz/goautoneg/autoneg.go`):
//!   split the header into clauses with a `q` and parameters, ordered by `q`
//!   and then by specificity.
//! * `NegotiateMediaTypeOptions` / `acceptMediaTypeOptions`
//!   (`staging/src/k8s.io/apiserver/pkg/endpoints/handlers/negotiation/negotiate.go:119-275`):
//!   the first clause that matches a served media type AND that the endpoint
//!   accepts wins; a clause the endpoint refuses is skipped and the next one
//!   is tried.
//! * `RequestScope.AllowsMediaTypeTransform`
//!   (`staging/src/k8s.io/apiserver/pkg/endpoints/handlers/rest.go:128-157`):
//!   `as=Table` is served for `application/json` and `application/yaml` only,
//!   `as=PartialObjectMetadata[List]` for every media type, and a conversion
//!   must name the `meta.k8s.io` `v1` or `v1beta1` group version.
//!
//! One implementation, so `wants_table`, the response conversion and the 406
//! decision can never disagree about which clause won.

use std::collections::HashMap;

use kubernetes_rs_common::feature_gates;

/// One clause of an `Accept` header (`goautoneg.Accept`).
#[derive(Debug, Clone, PartialEq)]
pub struct AcceptClause {
    pub typ: String,
    pub sub: String,
    pub q: f64,
    pub params: HashMap<String, String>,
}

/// `strings.TrimFunc(s, r == ' ')`.
fn trim_space(s: &str) -> &str {
    s.trim_matches(' ')
}

/// `nextSplitElement`: the text before the first `sep` and the rest after it.
fn next_split(s: &str, sep: char) -> (&str, &str) {
    match s.find(sep) {
        Some(i) => (&s[..i], &s[i + sep.len_utf8()..]),
        None => (s, ""),
    }
}

/// `acceptSlice.Less` (autoneg.go:47-58), quirks included: it is not a strict
/// weak ordering, so the sort below is the same insertion sort Go's
/// `sort.Sort` runs for a header of this size.
fn less(a: &AcceptClause, b: &AcceptClause) -> bool {
    if a.q > b.q {
        return true;
    }
    if a.typ != "*" && b.typ == "*" {
        return true;
    }
    if a.sub != "*" && b.sub == "*" {
        return true;
    }
    false
}

/// `goautoneg.ParseAccept`.
pub fn parse_accept(header: &str) -> Vec<AcceptClause> {
    let mut accept: Vec<AcceptClause> = Vec::new();
    let mut remaining = header;
    while !remaining.is_empty() {
        let (part, rest) = next_split(remaining, ',');
        remaining = rest;
        let part = trim_space(part);

        let mut a = AcceptClause {
            typ: String::new(),
            sub: String::new(),
            q: 1.0,
            params: HashMap::new(),
        };
        let (sp, mut remaining_part) = next_split(part, ';');
        let (sp0, sp_remaining) = next_split(sp, '/');
        a.typ = trim_space(sp0).to_string();
        if sp_remaining.is_empty() {
            if a.typ == "*" {
                a.sub = "*".to_string();
            } else {
                continue;
            }
        } else {
            let (sp1, sp_remaining) = next_split(sp_remaining, '/');
            if !sp_remaining.is_empty() {
                continue;
            }
            a.sub = trim_space(sp1).to_string();
        }
        if remaining_part.is_empty() {
            accept.push(a);
            continue;
        }
        while !remaining_part.is_empty() {
            let (sp, rest) = next_split(remaining_part, ';');
            remaining_part = rest;
            let (sp0, sp_rem) = next_split(sp, '=');
            if sp_rem.is_empty() {
                continue;
            }
            let (sp1, sp_rem) = next_split(sp_rem, '=');
            if !sp_rem.is_empty() {
                continue;
            }
            let token = trim_space(sp0);
            if token == "q" {
                // `a.Q, _ = strconv.ParseFloat(sp1, 32)`: an unparsable q is 0.
                a.q = sp1.parse::<f32>().map(f64::from).unwrap_or(0.0);
            } else {
                a.params
                    .insert(token.to_string(), trim_space(sp1).to_string());
            }
        }
        accept.push(a);
    }
    // `sort.Sort` runs a plain insertion sort for up to 12 elements
    // (`insertionSort` in zsortinterface.go), which is where `less`'s quirks
    // are observable; keep it for those. A larger, client-controlled header
    // gets a stable O(n log n) sort on the same (q desc, concrete type,
    // concrete subtype) ordering, so it cannot burn quadratic CPU.
    if accept.len() <= 12 {
        for i in 1..accept.len() {
            let mut j = i;
            while j > 0 && less(&accept[j], &accept[j - 1]) {
                accept.swap(j, j - 1);
                j -= 1;
            }
        }
    } else {
        accept.sort_by(|a, b| {
            b.q.total_cmp(&a.q)
                .then_with(|| (a.typ == "*").cmp(&(b.typ == "*")))
                .then_with(|| (a.sub == "*").cmp(&(b.sub == "*")))
        });
    }
    accept
}

/// The wire format a served media type uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wire {
    Json,
    Yaml,
    Protobuf,
    /// Served only with the `CBORServingAndStorage` gate (server/config.go).
    Cbor,
}

/// The media types the apiserver serves, in `SupportedMediaTypes()` order.
const SERVED: [(&str, &str, Wire); 4] = [
    ("application", "json", Wire::Json),
    ("application", "yaml", Wire::Yaml),
    ("application", "vnd.kubernetes.protobuf", Wire::Protobuf),
    ("application", "cbor", Wire::Cbor),
];

/// `SupportedMediaTypes()`: CBOR is in it only when the gate is on.
fn supported_media_types() -> impl Iterator<Item = (&'static str, &'static str, Wire)> {
    SERVED.into_iter().filter(|s| {
        s.2 != Wire::Cbor || feature_gates::gate_enabled("CBORServingAndStorage").unwrap_or(false)
    })
}

/// `options.Convert`: the `as`/`g`/`v` parameters of the winning clause.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Convert {
    pub kind: String,
    pub group: String,
    pub version: String,
}

/// What `NegotiateMediaTypeOptions` returns that the middleware acts on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Negotiated {
    pub wire: Wire,
    pub convert: Option<Convert>,
    /// The accepted clause's `pretty=1` (negotiate.go:229-231).
    pub pretty: bool,
}

/// `AllowsMediaTypeTransform` (rest.go:128-157) for an endpoint with no `StandardSerializers` restriction.
fn allows_media_type_transform(
    mime_type: &str,
    mime_sub_type: &str,
    convert: Option<&Convert>,
    table_convertor: bool,
) -> bool {
    let Some(gvk) = convert else {
        return true;
    };
    // `gvk.GroupVersion() == metav1beta1.SchemeGroupVersion || ... metav1.SchemeGroupVersion`.
    if gvk.group != "meta.k8s.io" || !(gvk.version == "v1" || gvk.version == "v1beta1") {
        return false;
    }
    match gvk.kind.as_str() {
        "Table" => {
            table_convertor
                && mime_type == "application"
                && (mime_sub_type == "json" || mime_sub_type == "yaml")
        }
        "PartialObjectMetadata" | "PartialObjectMetadataList" => true,
        _ => false,
    }
}

/// `StreamSerializer != nil`: JSON and protobuf
/// (`serializer/codec_factory.go`) and CBOR (`cbor.NewSerializerInfo`).
fn has_stream_serializer(wire: Wire) -> bool {
    matches!(wire, Wire::Json | Wire::Protobuf | Wire::Cbor)
}

/// The `EndpointRestrictions` a negotiation runs under (negotiate.go:119-181).
#[derive(Debug, Clone, Copy)]
enum Restrictions {
    /// `DefaultEndpointRestrictions` (:137-147): no media type transform and
    /// no server version, as errors are written.
    Default,
    /// A `RequestScope` (rest.go:128-157).
    Scope { table_convertor: bool },
}

/// `acceptMediaTypeOptions` (negotiate.go:184-247): `Some` when the clause's
/// parameters are acceptable for the served media type.
fn accept_media_type_options(
    params: &HashMap<String, String>,
    served: (&str, &str, Wire),
    restrictions: Restrictions,
) -> Option<Option<Convert>> {
    let mut convert: Option<Convert> = None;
    for (k, v) in params {
        match k.as_str() {
            "as" => convert.get_or_insert_with(Convert::default).kind = v.clone(),
            "g" => convert.get_or_insert_with(Convert::default).group = v.clone(),
            "v" => convert.get_or_insert_with(Convert::default).version = v.clone(),
            // `AllowsStreamSchema` is `s == "watch"`; YAML has no stream
            // serializer.
            "stream" if !v.is_empty() && (!has_stream_serializer(served.2) || v != "watch") => {
                return None
            }
            // `AllowsServerVersion` is `version == scope.MetaGroupVersion.Version`.
            "sv" if !v.is_empty() => match restrictions {
                Restrictions::Scope { .. } if v == "v1" => {}
                _ => return None,
            },
            _ => {}
        }
    }
    let allowed = match restrictions {
        // `AllowsMediaTypeTransform(.., gvk) == (gvk == nil)`.
        Restrictions::Default => convert.is_none(),
        Restrictions::Scope { table_convertor } => {
            allows_media_type_transform(served.0, served.1, convert.as_ref(), table_convertor)
        }
    };
    if !allowed {
        return None;
    }
    Some(convert)
}

/// `NegotiateMediaTypeOptions` (negotiate.go:249-275). An empty header
/// accepts the first served media type.
pub fn negotiate(header: &str) -> Option<Negotiated> {
    negotiate_serving(header, |_| true)
}

/// [`negotiate`] for an endpoint whose serializers are restricted to those
/// `serves` allows (`StandardSerializers`).
pub fn negotiate_serving(header: &str, serves: impl Fn(Wire) -> bool) -> Option<Negotiated> {
    negotiate_endpoint(header, serves, true)
}

/// [`negotiate_serving`] for an endpoint that has a `TableConvertor` or not
/// (`scope.TableConvertor != nil`, rest.go:145).
pub fn negotiate_endpoint(
    header: &str,
    serves: impl Fn(Wire) -> bool,
    table_convertor: bool,
) -> Option<Negotiated> {
    negotiate_media_type_options(header, serves, Restrictions::Scope { table_convertor })
}

/// Negotiation under `DefaultEndpointRestrictions`: what
/// `WriteObjectNegotiated` is handed for an error `Status`.
pub(crate) fn negotiate_unrestricted(header: &str) -> Option<Negotiated> {
    negotiate_media_type_options(header, |_| true, Restrictions::Default)
}

/// `NegotiateMediaTypeOptions` (negotiate.go:249-275).
fn negotiate_media_type_options(
    header: &str,
    serves: impl Fn(Wire) -> bool,
    restrictions: Restrictions,
) -> Option<Negotiated> {
    if header.is_empty() {
        return Some(Negotiated {
            wire: SERVED[0].2,
            convert: None,
            pretty: false,
        });
    }
    for clause in parse_accept(header) {
        for served in supported_media_types().filter(|s| serves(s.2)) {
            let matches = (clause.typ == served.0 && clause.sub == served.1)
                || (clause.typ == served.0 && clause.sub == "*")
                || (clause.typ == "*" && clause.sub == "*");
            if matches {
                if let Some(convert) =
                    accept_media_type_options(&clause.params, served, restrictions)
                {
                    return Some(Negotiated {
                        wire: served.2,
                        convert,
                        pretty: clause.params.get("pretty").is_some_and(|v| v == "1"),
                    });
                }
            }
        }
    }
    None
}

/// `NegotiateOutputMediaType` and `NegotiateOutputMediaTypeStream`
/// (negotiation/negotiate.go:51-71) for a resource endpoint: the
/// `NewNotAcceptableError` message (errors.go:37-39) when `header` names no
/// media type the endpoint serves, with the list `MediaTypesForSerializer`
/// builds. `protobuf` says whether the endpoint has a protobuf serializer
/// (custom resources have none); a `watch` needs a stream serializer.
pub fn not_acceptable(
    header: &str,
    watch: bool,
    protobuf: bool,
    table_convertor: bool,
) -> Option<String> {
    let serves =
        |wire| (protobuf || wire != Wire::Protobuf) && (!watch || has_stream_serializer(wire));
    if negotiate_endpoint(header, serves, table_convertor).is_some() {
        return None;
    }
    let supported: Vec<String> = supported_media_types()
        .filter(|s| serves(s.2))
        // `MediaTypesForSerializer`: CBOR streams are `application/cbor-seq`.
        .map(|s| match (watch, s.2) {
            (true, Wire::Cbor) => "application/cbor-seq".to_string(),
            (true, _) => format!("{}/{};stream=watch", s.0, s.1),
            (false, _) => format!("{}/{}", s.0, s.1),
        })
        .collect();
    Some(format!(
        "only the following media types are accepted: {}",
        supported.join(", ")
    ))
}

/// The `application/json` + `as=Table` negotiation the LIST handlers branch on.
pub fn wants_table(header: &str) -> bool {
    negotiate(header)
        .and_then(|n| n.convert)
        .is_some_and(|c| c.kind == "Table")
}

#[cfg(test)]
mod tests {
    use super::*;

    const KUBECTL: &str = "application/json;as=Table;v=v1;g=meta.k8s.io,application/json;as=Table;v=v1beta1;g=meta.k8s.io,application/json";

    #[test]
    fn kubectl_header_negotiates_a_table() {
        let n = negotiate(KUBECTL).unwrap();
        assert_eq!(n.wire, Wire::Json);
        assert_eq!(n.convert.unwrap().kind, "Table");
        assert!(wants_table(KUBECTL));
    }

    #[test]
    fn yaml_table_is_negotiated_with_the_yaml_wire() {
        let n = negotiate("application/yaml;as=Table;v=v1;g=meta.k8s.io").unwrap();
        assert_eq!(n.wire, Wire::Yaml);
        assert!(wants_table("application/yaml;as=Table;v=v1;g=meta.k8s.io"));
    }

    #[test]
    fn a_conversion_needs_the_meta_group_version() {
        // `GroupVersion() == meta.k8s.io/v1[beta1]` (rest.go:132-134).
        assert!(negotiate("application/json;as=Table").is_none());
        assert!(negotiate("application/json;as=Table;v=v1;g=other.io").is_none());
        assert!(negotiate("application/json;as=Table;v=v2;g=meta.k8s.io").is_none());
        assert!(negotiate("application/json;as=Table;v=v1beta1;g=meta.k8s.io").is_some());
    }

    #[test]
    fn table_has_no_protobuf_form_so_the_next_clause_wins() {
        let h = "application/vnd.kubernetes.protobuf;as=Table;v=v1;g=meta.k8s.io,application/json;as=Table;v=v1;g=meta.k8s.io";
        let n = negotiate(h).unwrap();
        assert_eq!(n.wire, Wire::Json);
        assert_eq!(n.convert.unwrap().kind, "Table");
    }

    #[test]
    fn protobuf_partial_object_metadata_is_served() {
        let n = negotiate(
            "application/vnd.kubernetes.protobuf;as=PartialObjectMetadata;v=v1;g=meta.k8s.io",
        )
        .unwrap();
        assert_eq!(n.wire, Wire::Protobuf);
    }

    #[test]
    fn only_protobuf_table_is_refused() {
        let h = "application/vnd.kubernetes.protobuf;as=Table;v=v1;g=meta.k8s.io";
        assert!(negotiate(h).is_none());
    }

    #[test]
    fn the_first_acceptable_clause_wins_not_the_first_as_parameter() {
        // A plain `application/json` clause ahead of the Table one is
        // satisfiable, so no conversion is requested (negotiate.go:262-274).
        let h = "application/json,application/json;as=Table;v=v1;g=meta.k8s.io";
        assert!(negotiate(h).unwrap().convert.is_none());
        assert!(!wants_table(h));
    }

    #[test]
    fn q_values_order_the_clauses() {
        // goautoneg sorts by q: the q=0.9 Table clause is tried before the
        // q=0.5 plain JSON one.
        let h = "application/json;q=0.5,application/json;as=Table;v=v1;g=meta.k8s.io;q=0.9";
        assert!(wants_table(h));
        let h = "application/json;as=Table;v=v1;g=meta.k8s.io;q=0.5,application/json;q=0.9";
        assert!(!wants_table(h));
    }

    #[test]
    fn q_zero_is_not_excluded_upstream() {
        // `ParseAccept` keeps the clause and `NegotiateMediaTypeOptions` never
        // reads `Q`, so `q=0` still negotiates (autoneg.go, negotiate.go:262).
        assert!(wants_table(
            "application/json;as=Table;v=v1;g=meta.k8s.io;q=0"
        ));
    }

    #[test]
    fn wildcards_match_the_first_served_type() {
        let n = negotiate("*/*;as=Table;v=v1;g=meta.k8s.io").unwrap();
        assert_eq!(n.wire, Wire::Json);
        let n = negotiate("application/*;as=PartialObjectMetadata;v=v1;g=meta.k8s.io").unwrap();
        assert_eq!(n.wire, Wire::Json);
    }

    #[test]
    fn the_media_type_is_matched_exactly() {
        assert!(negotiate("application/jsonp;as=Table;v=v1;g=meta.k8s.io").is_none());
        assert!(negotiate("application/yamlx").is_none());
    }

    #[test]
    fn parse_accept_follows_goautoneg() {
        // Clauses without a subtype are dropped unless `*`.
        assert_eq!(parse_accept("json").len(), 0);
        let c = parse_accept("*");
        assert_eq!((c[0].typ.as_str(), c[0].sub.as_str()), ("*", "*"));
        // A parameter without `=` or with two is skipped, `q` is not a param.
        let c = parse_accept("application/json;x;a=b=c;q=0.3;k=v");
        assert_eq!(c[0].params.len(), 1);
        assert_eq!(c[0].params["k"], "v");
        assert!((c[0].q - 0.3).abs() < 1e-6);
        // An unparsable q is 0.
        assert_eq!(parse_accept("application/json;q=abc")[0].q, 0.0);
        // Three path parts: dropped.
        assert_eq!(parse_accept("a/b/c").len(), 0);
    }

    #[test]
    fn a_long_header_is_sorted_by_q_without_quadratic_work() {
        // 5000 clauses; the q=1 Table clause is last and must still win.
        let mut h = String::new();
        for i in 0..5000 {
            h.push_str(&format!("application/json;q=0.{};x=y,", 1 + i % 9));
        }
        h.push_str("application/json;as=Table;v=v1;g=meta.k8s.io");
        assert!(wants_table(&h));
    }

    #[test]
    fn stream_parameter_follows_the_serializer() {
        assert!(negotiate("application/json;stream=watch").is_some());
        assert!(negotiate("application/yaml;stream=watch").is_none());
        assert!(negotiate("application/json;stream=other").is_none());
    }
}
