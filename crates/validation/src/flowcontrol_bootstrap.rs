//! The APF bootstrap objects, ported from
//! `staging/src/k8s.io/apiserver/pkg/apis/flowcontrol/bootstrap/default.go`
//! (`MandatoryPriorityLevelConfigurations`, `MandatoryFlowSchemas`; objects at
//! :104-122 and :126-175, constructors `newFlowSchema`/`newPriorityLevelConfiguration`
//! at :424-457, helpers `groups`/`resourceRule`/`nonResourceRule` at :459-529) as
//! consumed by `pkg/apis/flowcontrol/internalbootstrap/default-internal.go`.
//!
//! The validators compare against the *mandatory* set
//! (`pkg/apis/flowcontrol/validation/validation.go:86-94`, `:364-390`); the
//! config producer (`pkg/registry/flowcontrol/ensurer`) maintains both the
//! mandatory and the *suggested* set in storage.

use kubernetes_rs_resources::flowcontrol::{
    ExemptPriorityLevelConfiguration, FlowDistinguisherMethod, FlowDistinguisherMethodType,
    FlowSchema, FlowSchemaSpec, FlowSchemaSubject, GroupSubject, LimitResponse, LimitResponseType,
    LimitedPriorityLevelConfiguration, NonResourcePolicyRule, PolicyRulesWithSubjects,
    PriorityLevelConfiguration, PriorityLevelConfigurationReference,
    PriorityLevelConfigurationSpec, PriorityLevelType, QueuingConfiguration, ResourcePolicyRule,
    ServiceAccountSubject, SubjectKind, UserSubject,
};
use kubernetes_rs_types::types::ObjectMeta;

/// `MandatoryFlowSchemas` keys.
pub const MANDATORY_FLOW_SCHEMA_NAMES: [&str; 2] = ["exempt", "catch-all"];
/// `MandatoryPriorityLevelConfigurations` keys.
pub const MANDATORY_PRIORITY_LEVEL_NAMES: [&str; 2] = ["catch-all", "exempt"];

const AUTO_UPDATE_ANNOTATION_KEY: &str = "apf.kubernetes.io/autoupdate-spec";
const API_VERSION: &str = "flowcontrol.apiserver.k8s.io/v1";

fn meta(name: &str) -> ObjectMeta {
    let mut m = ObjectMeta {
        name: name.to_string(),
        ..Default::default()
    };
    m.annotations = Some(
        [(AUTO_UPDATE_ANNOTATION_KEY.to_string(), "true".to_string())]
            .into_iter()
            .collect(),
    );
    m
}

fn groups(names: &[&str]) -> Vec<FlowSchemaSubject> {
    names
        .iter()
        .map(|n| FlowSchemaSubject {
            kind: SubjectKind::Group,
            user: None,
            group: Some(GroupSubject {
                name: n.to_string(),
            }),
            service_account: None,
        })
        .collect()
}

/// `resourceRule([*], [*], [*], [*], true)` plus `nonResourceRule([*], [*])`.
fn match_everything_rules(subjects: Vec<FlowSchemaSubject>) -> PolicyRulesWithSubjects {
    let star = || vec!["*".to_string()];
    PolicyRulesWithSubjects {
        subjects,
        resource_rules: Some(vec![ResourcePolicyRule {
            verbs: star(),
            api_groups: star(),
            resources: star(),
            cluster_scope: Some(true),
            namespaces: Some(star()),
        }]),
        non_resource_rules: Some(vec![NonResourcePolicyRule {
            verbs: star(),
            non_resource_urls: star(),
        }]),
    }
}

fn flow_schema(
    name: &str,
    pl_name: &str,
    matching_precedence: i32,
    dm: Option<FlowDistinguisherMethodType>,
    rule: PolicyRulesWithSubjects,
) -> FlowSchema {
    FlowSchema {
        api_version: API_VERSION.to_string(),
        kind: "FlowSchema".to_string(),
        metadata: meta(name),
        spec: FlowSchemaSpec {
            priority_level_configuration: PriorityLevelConfigurationReference {
                name: pl_name.to_string(),
            },
            matching_precedence,
            distinguisher_method: dm.map(|type_| FlowDistinguisherMethod { type_ }),
            rules: Some(vec![rule]),
        },
        status: None,
    }
}

/// `MandatoryFlowSchemas[name]` (default.go:126-175).
pub fn mandatory_flow_schema(name: &str) -> Option<FlowSchema> {
    match name {
        // `user.SystemPrivilegedGroup`
        "exempt" => Some(flow_schema(
            "exempt",
            "exempt",
            1,
            None,
            match_everything_rules(groups(&["system:masters"])),
        )),
        // `user.AllUnauthenticated`, `user.AllAuthenticated`
        "catch-all" => Some(flow_schema(
            "catch-all",
            "catch-all",
            10000,
            Some(FlowDistinguisherMethodType::ByUser),
            match_everything_rules(groups(&["system:unauthenticated", "system:authenticated"])),
        )),
        _ => None,
    }
}

/// `MandatoryPriorityLevelConfigurations[name]` (default.go:104-122).
pub fn mandatory_priority_level_configuration(name: &str) -> Option<PriorityLevelConfiguration> {
    let spec = match name {
        "exempt" => PriorityLevelConfigurationSpec {
            type_: PriorityLevelType::Exempt,
            limited: None,
            exempt: Some(ExemptPriorityLevelConfiguration {
                nominal_concurrency_shares: Some(0),
                lending_concurrency_limit: None,
                lendable_percent: Some(0),
            }),
        },
        "catch-all" => PriorityLevelConfigurationSpec {
            type_: PriorityLevelType::Limited,
            limited: Some(LimitedPriorityLevelConfiguration {
                nominal_concurrency_shares: Some(5),
                lending_concurrency_limit: None,
                lendable_percent: Some(0),
                borrowing_limit_percent: None,
                limit_response: Some(LimitResponse {
                    type_: LimitResponseType::Reject,
                    queuing: None,
                }),
            }),
            exempt: None,
        },
        _ => return None,
    };
    Some(priority_level_configuration(name, spec))
}

fn users(names: &[&str]) -> Vec<FlowSchemaSubject> {
    names
        .iter()
        .map(|n| FlowSchemaSubject {
            kind: SubjectKind::User,
            user: Some(UserSubject {
                name: n.to_string(),
            }),
            group: None,
            service_account: None,
        })
        .collect()
}

/// `kubeSystemServiceAccount(flowcontrol.NameAll)`.
fn kube_system_service_accounts() -> Vec<FlowSchemaSubject> {
    vec![FlowSchemaSubject {
        kind: SubjectKind::ServiceAccount,
        user: None,
        group: None,
        service_account: Some(ServiceAccountSubject {
            namespace: "kube-system".to_string(),
            name: "*".to_string(),
        }),
    }]
}

fn strings(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

/// `resourceRule`; a false `clusterScope` is the Go zero value and omitted.
fn resource_rule(
    verbs: &[&str],
    api_groups: &[&str],
    resources: &[&str],
    cluster_scope: bool,
) -> ResourcePolicyRule {
    ResourcePolicyRule {
        verbs: strings(verbs),
        api_groups: strings(api_groups),
        resources: strings(resources),
        cluster_scope: cluster_scope.then_some(true),
        namespaces: Some(strings(&["*"])),
    }
}

/// `SuggestedFlowSchemas` (default.go:82-94, objects at :235-420).
pub fn suggested_flow_schemas() -> Vec<FlowSchema> {
    use FlowDistinguisherMethodType::{ByNamespace, ByUser};
    // `user.AllUnauthenticated`, `user.AllAuthenticated`
    let everyone = || groups(&["system:unauthenticated", "system:authenticated"]);
    let nodes = || groups(&["system:nodes"]);
    let lease_rule =
        |verbs: &[&str]| resource_rule(verbs, &["coordination.k8s.io"], &["leases"], false);
    let resources_only = |subjects, rules| PolicyRulesWithSubjects {
        subjects,
        resource_rules: Some(rules),
        non_resource_rules: None,
    };
    vec![
        flow_schema(
            "system-nodes",
            "system",
            500,
            Some(ByUser),
            match_everything_rules(nodes()),
        ),
        flow_schema(
            "system-node-high",
            "node-high",
            400,
            Some(ByUser),
            resources_only(
                nodes(),
                vec![
                    resource_rule(&["*"], &[""], &["nodes", "nodes/status"], true),
                    lease_rule(&["*"]),
                ],
            ),
        ),
        flow_schema(
            "probes",
            "exempt",
            2,
            None,
            PolicyRulesWithSubjects {
                subjects: everyone(),
                resource_rules: None,
                non_resource_rules: Some(vec![NonResourcePolicyRule {
                    verbs: strings(&["get"]),
                    non_resource_urls: strings(&["/healthz", "/readyz", "/livez"]),
                }]),
            },
        ),
        flow_schema(
            "system-leader-election",
            "leader-election",
            100,
            Some(ByUser),
            resources_only(
                users(&["system:kube-controller-manager", "system:kube-scheduler"])
                    .into_iter()
                    .chain(kube_system_service_accounts())
                    .collect(),
                vec![lease_rule(&["get", "create", "update"])],
            ),
        ),
        flow_schema(
            "kube-controller-manager",
            "workload-high",
            800,
            Some(ByNamespace),
            match_everything_rules(users(&["system:kube-controller-manager"])),
        ),
        flow_schema(
            "kube-scheduler",
            "workload-high",
            800,
            Some(ByNamespace),
            match_everything_rules(users(&["system:kube-scheduler"])),
        ),
        flow_schema(
            "kube-system-service-accounts",
            "workload-high",
            900,
            Some(ByNamespace),
            match_everything_rules(kube_system_service_accounts()),
        ),
        flow_schema(
            "service-accounts",
            "workload-low",
            9000,
            Some(ByUser),
            match_everything_rules(groups(&["system:serviceaccounts"])),
        ),
        flow_schema(
            "global-default",
            "global-default",
            9900,
            Some(ByUser),
            match_everything_rules(everyone()),
        ),
    ]
}

/// `SuggestedPriorityLevelConfigurations` (default.go:58-81, objects at
/// :178-233).
pub fn suggested_priority_level_configurations() -> Vec<PriorityLevelConfiguration> {
    // (name, nominalConcurrencyShares, lendablePercent, queues, handSize);
    // every queueLengthLimit is 50.
    [
        ("system", 30, 33, 64, 6),
        ("node-high", 40, 25, 64, 6),
        ("leader-election", 10, 0, 16, 4),
        ("workload-high", 40, 50, 128, 6),
        ("workload-low", 100, 90, 128, 6),
        ("global-default", 20, 50, 128, 6),
    ]
    .into_iter()
    .map(|(name, shares, lendable, queues, hand_size)| {
        priority_level_configuration(
            name,
            PriorityLevelConfigurationSpec {
                type_: PriorityLevelType::Limited,
                limited: Some(LimitedPriorityLevelConfiguration {
                    nominal_concurrency_shares: Some(shares),
                    lending_concurrency_limit: None,
                    lendable_percent: Some(lendable),
                    borrowing_limit_percent: None,
                    limit_response: Some(LimitResponse {
                        type_: LimitResponseType::Queue,
                        queuing: Some(QueuingConfiguration {
                            queues,
                            hand_size,
                            queue_length_limit: 50,
                        }),
                    }),
                }),
                exempt: None,
            },
        )
    })
    .collect()
}

fn priority_level_configuration(
    name: &str,
    spec: PriorityLevelConfigurationSpec,
) -> PriorityLevelConfiguration {
    PriorityLevelConfiguration {
        api_version: API_VERSION.to_string(),
        kind: "PriorityLevelConfiguration".to_string(),
        metadata: meta(name),
        spec,
        status: None,
    }
}

/// `apiequality.Semantic.DeepEqual` for two specs: nil and empty slices/maps
/// compare equal, so null and empty collections are dropped before comparing.
pub fn semantic_equal<T: serde::Serialize>(a: &T, b: &T) -> bool {
    use serde_json::Value;
    fn norm(v: Value) -> Option<Value> {
        match v {
            Value::Null => None,
            Value::Array(a) if a.is_empty() => None,
            Value::Array(a) => Some(Value::Array(a.into_iter().filter_map(norm).collect())),
            Value::Object(o) if o.is_empty() => None,
            Value::Object(o) => Some(Value::Object(
                o.into_iter()
                    .filter_map(|(k, v)| norm(v).map(|v| (k, v)))
                    .collect(),
            )),
            other => Some(other),
        }
    }
    let f = |x: &T| serde_json::to_value(x).ok().and_then(norm);
    f(a) == f(b)
}
