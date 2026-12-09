//! Table printers for the in-tree kinds, ported from
//! `pkg/printers/internalversion/printers.go` (release-1.35).
//!
//! Upstream registers one `[]TableColumnDefinition` and one `printXxx` row
//! printer per kind in `AddHandlers`. The apiserver always renders the *wide*
//! variant (`pkg/printers/storage/storage.go:46`,
//! `GenerateOptions{Wide: true}`), so priority-1 cells are always present and
//! kubectl hides them unless `-o wide`.
//!
//! [`columns`] and [`cells`] are the entry points; `crate::table` calls them as
//! the fallback behind the Pod / Node / Namespace / etc. printers it already
//! has. Cells are computed from the serialized object, defensively, so a
//! partially-populated object still renders.
//!
//! Deliberate gap (tracked in #5418): column descriptions for fields whose
//! upstream text is a generated swagger doc are shortened.

use crate::table::{
    humanize_age, ColumnDefinition, OBJECT_META_CREATION_TIMESTAMP_DOC, OBJECT_META_NAME_DOC,
};
use serde_json::Value;

type Spec = (&'static str, &'static str, i32, &'static str);

const AGE: Spec = ("Age", "string", 0, OBJECT_META_CREATION_TIMESTAMP_DOC);
const C_NAMES: &str = "Names of each container in the template.";
const C_IMAGES: &str = "Images referenced by each container in the template.";

fn build(specs: &[Spec]) -> Vec<ColumnDefinition> {
    let mut out = vec![ColumnDefinition {
        name: "Name".into(),
        column_type: "string".into(),
        format: "name".into(),
        description: OBJECT_META_NAME_DOC.into(),
        priority: 0,
    }];
    for (name, ty, priority, desc) in specs {
        out.push(ColumnDefinition {
            name: (*name).into(),
            column_type: (*ty).into(),
            format: String::new(),
            description: (*desc).into(),
            priority: *priority,
        });
    }
    out
}

/// Column definitions for `kind` (`AddHandlers`), without the leading `Name`
/// column handled by [`build`]. `None` when upstream registers no printer.
pub fn columns(kind: &str) -> Option<Vec<ColumnDefinition>> {
    let mut cols = columns_with_local_docs(kind)?;
    // Descriptions come from upstream's generated swagger docs where a
    // column definition references one (`printers_docs`, generated).
    for c in &mut cols {
        if let Some(d) = crate::printers_docs::upstream_description(kind, &c.name) {
            c.description = d.to_string();
        }
    }
    Some(cols)
}

fn columns_with_local_docs(kind: &str) -> Option<Vec<ColumnDefinition>> {
    let specs: Vec<Spec> = match kind {
        "PodTemplate" => vec![
            ("Containers", "string", 0, C_NAMES),
            ("Images", "string", 0, C_IMAGES),
            ("Pod Labels", "string", 0, "The labels for the pod template."),
        ],
        "PodDisruptionBudget" => vec![
            (
                "Min Available",
                "string",
                0,
                "The minimum number of pods that must be available.",
            ),
            (
                "Max Unavailable",
                "string",
                0,
                "The maximum number of pods that may be unavailable.",
            ),
            (
                "Allowed Disruptions",
                "integer",
                0,
                "Calculated number of pods that may be disrupted at this time.",
            ),
            AGE,
        ],
        "ReplicationController" | "ReplicaSet" => vec![
            (
                "Desired",
                "integer",
                0,
                "Number of desired pods.",
            ),
            (
                "Current",
                "integer",
                0,
                "Most recently observed number of replicas.",
            ),
            (
                "Ready",
                "integer",
                0,
                "The number of ready replicas for this replica set.",
            ),
            AGE,
            ("Containers", "string", 1, C_NAMES),
            ("Images", "string", 1, C_IMAGES),
            ("Selector", "string", 1, "Label selector for pods."),
        ],
        "Deployment" => vec![
            ("Ready", "string", 0, "Number of the pod with ready state"),
            (
                "Up-to-date",
                "string",
                0,
                "Total number of non-terminated pods targeted by this deployment that have the desired template spec.",
            ),
            (
                "Available",
                "string",
                0,
                "Total number of available pods (ready for at least minReadySeconds) targeted by this deployment.",
            ),
            AGE,
            ("Containers", "string", 1, C_NAMES),
            ("Images", "string", 1, C_IMAGES),
            ("Selector", "string", 1, "Label selector for pods."),
        ],
        "DaemonSet" => vec![
            (
                "Desired",
                "integer",
                0,
                "The total number of nodes that should be running the daemon pod.",
            ),
            (
                "Current",
                "integer",
                0,
                "The number of nodes that are running at least 1 daemon pod and are supposed to run the daemon pod.",
            ),
            (
                "Ready",
                "integer",
                0,
                "The number of nodes that should be running the daemon pod and have one or more of the daemon pod running and ready.",
            ),
            (
                "Up-to-date",
                "integer",
                0,
                "The total number of nodes that are running updated daemon pod",
            ),
            (
                "Available",
                "integer",
                0,
                "The number of nodes that should be running the daemon pod and have one or more of the daemon pod running and available",
            ),
            (
                "Node Selector",
                "string",
                0,
                "NodeSelector is a selector which must be true for the pod to fit on a node.",
            ),
            AGE,
            ("Containers", "string", 1, C_NAMES),
            ("Images", "string", 1, C_IMAGES),
            ("Selector", "string", 1, "A label query over pods that are managed by the daemon set."),
        ],
        "Job" => vec![
            ("Status", "string", 0, "Status of the job."),
            (
                "Completions",
                "string",
                0,
                "The number of pods which reached phase Succeeded.",
            ),
            ("Duration", "string", 0, "Time required to complete the job."),
            AGE,
            ("Containers", "string", 1, C_NAMES),
            ("Images", "string", 1, C_IMAGES),
            ("Selector", "string", 1, "A label query over pods that should match the pod count."),
        ],
        "CronJob" => vec![
            (
                "Schedule",
                "string",
                0,
                "The schedule in Cron format, see https://en.wikipedia.org/wiki/Cron.",
            ),
            (
                "Timezone",
                "string",
                0,
                "The time zone name for the given schedule.",
            ),
            (
                "Suspend",
                "boolean",
                0,
                "This flag tells the controller to suspend subsequent executions, it does not apply to already started executions.  Defaults to false.",
            ),
            ("Active", "integer", 0, "A list of pointers to currently running jobs."),
            (
                "Last Schedule",
                "string",
                0,
                "Information when was the last time the job was successfully scheduled.",
            ),
            AGE,
            ("Containers", "string", 1, C_NAMES),
            ("Images", "string", 1, C_IMAGES),
            ("Selector", "string", 1, "A label query over pods that should match the pod count."),
        ],
        "Service" => vec![
            (
                "Type",
                "string",
                0,
                "type determines how the Service is exposed.",
            ),
            (
                "Cluster-IP",
                "string",
                0,
                "clusterIP is the IP address of the service and is usually assigned randomly.",
            ),
            (
                "External-IP",
                "string",
                0,
                "externalIPs is a list of IP addresses for which nodes in the cluster will also accept traffic for this service.",
            ),
            (
                "Port(s)",
                "string",
                0,
                "The list of ports that are exposed by this service.",
            ),
            AGE,
            (
                "Selector",
                "string",
                1,
                "Route service traffic to pods with label keys and values matching this selector.",
            ),
        ],
        "Ingress" => vec![
            (
                "Class",
                "string",
                0,
                "The name of the IngressClass resource that should be used for additional configuration",
            ),
            (
                "Hosts",
                "string",
                0,
                "Hosts that incoming requests are matched against before the ingress rule",
            ),
            (
                "Address",
                "string",
                0,
                "Address is a list containing ingress points for the load-balancer",
            ),
            ("Ports", "string", 0, "Ports of TLS configurations that open"),
            AGE,
        ],
        "IngressClass" => vec![
            (
                "Controller",
                "string",
                0,
                "Controller that is responsible for handling this class",
            ),
            (
                "Parameters",
                "string",
                0,
                "A reference to a resource with additional parameters",
            ),
            AGE,
        ],
        "StatefulSet" => vec![
            ("Ready", "string", 0, "Number of the pod with ready state"),
            AGE,
            ("Containers", "string", 1, C_NAMES),
            ("Images", "string", 1, C_IMAGES),
        ],
        "Endpoints" => vec![
            (
                "Endpoints",
                "string",
                0,
                "The set of all endpoints is the union of all subsets.",
            ),
            AGE,
        ],
        "EndpointSlice" => vec![
            (
                "AddressType",
                "string",
                0,
                "addressType specifies the type of address carried by this EndpointSlice.",
            ),
            (
                "Ports",
                "string",
                0,
                "ports specifies the list of network ports exposed by each endpoint in this slice.",
            ),
            (
                "Endpoints",
                "string",
                0,
                "endpoints is a list of unique endpoints in this slice.",
            ),
            AGE,
        ],
        "Secret" => vec![
            (
                "Type",
                "string",
                0,
                "Used to facilitate programmatic handling of secret data.",
            ),
            (
                "Data",
                "string",
                0,
                "Data contains the secret data.",
            ),
            AGE,
        ],
        "ServiceAccount" => vec![AGE],
        "ConfigMap" => vec![
            (
                "Data",
                "string",
                0,
                "Data contains the configuration data.",
            ),
            AGE,
        ],
        "PersistentVolume" => vec![
            (
                "Capacity",
                "string",
                0,
                "capacity is the description of the persistent volume's resources and capacity.",
            ),
            (
                "Access Modes",
                "string",
                0,
                "accessModes contains all ways the volume can be mounted.",
            ),
            (
                "Reclaim Policy",
                "string",
                0,
                "persistentVolumeReclaimPolicy defines what happens to a persistent volume when released from its claim.",
            ),
            (
                "Status",
                "string",
                0,
                "phase indicates if a volume is available, bound to a claim, or released by a claim.",
            ),
            (
                "Claim",
                "string",
                0,
                "claimRef is part of a bi-directional binding between PersistentVolume and PersistentVolumeClaim.",
            ),
            ("StorageClass", "string", 0, "StorageClass of the pv"),
            (
                "VolumeAttributesClass",
                "string",
                0,
                "VolumeAttributesClass of the pv",
            ),
            (
                "Reason",
                "string",
                0,
                "reason is a brief CamelCase string that describes any failure and is meant for machine parsing and tidy display in the CLI.",
            ),
            AGE,
            (
                "VolumeMode",
                "string",
                1,
                "volumeMode defines if a volume is intended to be used with a formatted filesystem or to remain in raw block state.",
            ),
        ],
        "PersistentVolumeClaim" => vec![
            (
                "Status",
                "string",
                0,
                "phase represents the current phase of PersistentVolumeClaim.",
            ),
            (
                "Volume",
                "string",
                0,
                "volumeName is the binding reference to the PersistentVolume backing this claim.",
            ),
            (
                "Capacity",
                "string",
                0,
                "capacity represents the actual resources of the underlying volume.",
            ),
            (
                "Access Modes",
                "string",
                0,
                "accessModes contains the actual access modes the volume backing the PVC has.",
            ),
            ("StorageClass", "string", 0, "StorageClass of the pvc"),
            (
                "VolumeAttributesClass",
                "string",
                0,
                "VolumeAttributesClass of the pvc",
            ),
            AGE,
            (
                "VolumeMode",
                "string",
                1,
                "volumeMode defines what type of volume is required by the claim.",
            ),
        ],
        "StorageClass" => vec![
            (
                "Provisioner",
                "string",
                0,
                "provisioner indicates the type of the provisioner.",
            ),
            (
                "ReclaimPolicy",
                "string",
                0,
                "reclaimPolicy controls the reclaimPolicy for dynamically provisioned PersistentVolumes of this storage class.",
            ),
            (
                "VolumeBindingMode",
                "string",
                0,
                "volumeBindingMode indicates how PersistentVolumeClaims should be provisioned and bound.",
            ),
            (
                "AllowVolumeExpansion",
                "string",
                0,
                "allowVolumeExpansion shows whether the storage class allow volume expand.",
            ),
            AGE,
        ],
        "VolumeAttributesClass" => vec![
            (
                "DriverName",
                "string",
                0,
                "Name of the CSI driver This field is immutable.",
            ),
            AGE,
        ],
        "VolumeAttachment" => vec![
            (
                "Attacher",
                "string",
                0,
                "attacher indicates the name of the volume driver that MUST handle this request.",
            ),
            (
                "PV",
                "string",
                0,
                "persistentVolumeName represents the name of the persistent volume to attach.",
            ),
            (
                "Node",
                "string",
                0,
                "nodeName represents the node that the volume should be attached to.",
            ),
            (
                "Attached",
                "boolean",
                0,
                "attached indicates the volume is successfully attached.",
            ),
            AGE,
        ],
        "CSINode" => vec![
            (
                "Drivers",
                "integer",
                0,
                "Drivers indicates the number of CSI drivers registered on the node",
            ),
            AGE,
        ],
        "CSIDriver" => vec![
            (
                "AttachRequired",
                "boolean",
                0,
                "attachRequired indicates this CSI volume driver requires an attach operation.",
            ),
            (
                "PodInfoOnMount",
                "boolean",
                0,
                "podInfoOnMount indicates this CSI volume driver requires additional pod information during mount operations.",
            ),
            (
                "StorageCapacity",
                "boolean",
                0,
                "storageCapacity indicates that the CSI volume driver wants pod scheduling to consider the storage capacity.",
            ),
            (
                "TokenRequests",
                "string",
                0,
                "tokenRequests indicates the CSI driver needs pods' service account tokens it is mounting volume for to do necessary authentication.",
            ),
            (
                "RequiresRepublish",
                "boolean",
                0,
                "requiresRepublish indicates the CSI driver wants `NodePublishVolume` being periodically called to reflect any possible change in the mounted volume.",
            ),
            (
                "Modes",
                "string",
                0,
                "volumeLifecycleModes defines what kind of volumes this CSI volume driver supports.",
            ),
            AGE,
        ],
        "CSIStorageCapacity" => vec![
            (
                "StorageClassName",
                "string",
                0,
                "storageClassName represents the name of the StorageClass that the reported capacity applies to.",
            ),
            (
                "Capacity",
                "string",
                0,
                "capacity is the value reported by the CSI driver in its GetCapacityResponse for a GetCapacityRequest with topology and parameters that match the previous fields.",
            ),
        ],
        "Lease" => vec![
            (
                "Holder",
                "string",
                0,
                "holderIdentity contains the identity of the holder of a current lease.",
            ),
            AGE,
        ],
        "HorizontalPodAutoscaler" => vec![
            (
                "Reference",
                "string",
                0,
                "reference to scaled resource; horizontal pod autoscaler will learn the current resource consumption and will set the desired number of pods by using its Scale subresource.",
            ),
            (
                "Targets",
                "string",
                0,
                "metrics contains the specifications for which to use to calculate the desired replica count.",
            ),
            (
                "MinPods",
                "string",
                0,
                "minReplicas is the lower limit for the number of replicas to which the autoscaler can scale down.",
            ),
            (
                "MaxPods",
                "string",
                0,
                "maxReplicas is the upper limit for the number of replicas to which the autoscaler can scale up.",
            ),
            (
                "Replicas",
                "string",
                0,
                "currentReplicas is current number of replicas of pods managed by this autoscaler.",
            ),
            AGE,
        ],
        "NetworkPolicy" => vec![
            (
                "Pod-Selector",
                "string",
                0,
                "podSelector selects the pods to which this NetworkPolicy object applies.",
            ),
            AGE,
        ],
        "RoleBinding" | "ClusterRoleBinding" => vec![
            (
                "Role",
                "string",
                0,
                "RoleRef can reference a Role in the current namespace or a ClusterRole in the global namespace.",
            ),
            AGE,
            ("Users", "string", 1, "Users in the binding"),
            ("Groups", "string", 1, "Groups in the binding"),
            ("ServiceAccounts", "string", 1, "ServiceAccounts in the binding"),
        ],
        "PriorityClass" => vec![
            (
                "Value",
                "integer",
                0,
                "value represents the integer value of this priority class.",
            ),
            (
                "Global-Default",
                "boolean",
                0,
                "globalDefault specifies whether this PriorityClass should be considered as the default priority.",
            ),
            AGE,
            (
                "PreemptionPolicy",
                "string",
                0,
                "preemptionPolicy is the Policy for preempting pods with lower priority.",
            ),
        ],
        "RuntimeClass" => vec![
            ("Handler", "string", 0, "Handler specifies the underlying runtime and configuration that the CRI implementation will use to handle pods of this class."),
            AGE,
        ],
        "ResourceQuota" => vec![
            (
                "Request",
                "string",
                0,
                "Request represents a minimum amount of cpu/memory that a container may consume.",
            ),
            (
                "Limit",
                "string",
                0,
                "Limits control the maximum amount of cpu/memory that a container may use independent of contention on the node.",
            ),
            AGE,
        ],
        "ControllerRevision" => vec![
            ("Controller", "string", 0, "Controller of the object"),
            (
                "Revision",
                "string",
                0,
                "Revision indicates the revision of the state represented by Data.",
            ),
            AGE,
        ],
        "MutatingWebhookConfiguration" | "ValidatingWebhookConfiguration" => vec![
            (
                "Webhooks",
                "integer",
                0,
                "Webhooks indicates the number of webhooks registered in this configuration",
            ),
            AGE,
        ],
        "ComponentStatus" => vec![
            ("Status", "string", 0, "Status of the component conditions"),
            ("Message", "string", 0, "Message of the component conditions"),
            ("Error", "string", 0, "Error of the component conditions"),
        ],
        "CertificateSigningRequest" => vec![
            AGE,
            (
                "SignerName",
                "string",
                0,
                "signerName indicates the requested signer, and is a qualified name.",
            ),
            (
                "Requestor",
                "string",
                0,
                "Requesting user, as recorded by the apiserver.",
            ),
            (
                "RequestedDuration",
                "string",
                0,
                "expirationSeconds is the requested duration of validity of the issued certificate.",
            ),
            (
                "Condition",
                "string",
                0,
                "conditions applied to the request.",
            ),
        ],
        "LeaseCandidate" => vec![
            ("LeaseName", "string", 0, "LeaseName is the name of the lease for which this candidate is competing."),
            ("BinaryVersion", "string", 0, "BinaryVersion is the binary version."),
            ("EmulationVersion", "string", 0, "EmulationVersion is the emulation version."),
            AGE,
        ],
        "ValidatingAdmissionPolicy" => vec![
            (
                "Validations",
                "integer",
                0,
                "Validations indicates the number of validation rules defined in this configuration",
            ),
            (
                "ParamKind",
                "string",
                0,
                "ParamKind specifies the kind of resources used to parameterize this policy",
            ),
            AGE,
        ],
        "MutatingAdmissionPolicy" => vec![
            (
                "Mutations",
                "integer",
                0,
                "Mutation indicates the number of mutations rules defined in this configuration",
            ),
            (
                "ParamKind",
                "string",
                0,
                "ParamKind specifies the kind of resources used to parameterize this policy",
            ),
            AGE,
        ],
        "ValidatingAdmissionPolicyBinding" | "MutatingAdmissionPolicyBinding" => vec![
            (
                "PolicyName",
                "string",
                0,
                "PolicyName indicates the policy definition which the policy binding binded to",
            ),
            (
                "ParamRef",
                "string",
                0,
                "ParamRef indicates the param resource which sets the configuration param",
            ),
            AGE,
        ],
        "FlowSchema" => vec![
            (
                "PriorityLevel",
                "string",
                0,
                "`name` is the name of the priority level configuration being referenced Required.",
            ),
            (
                "MatchingPrecedence",
                "string",
                0,
                "`matchingPrecedence` is used to choose among the FlowSchemas that match a given request.",
            ),
            (
                "DistinguisherMethod",
                "string",
                0,
                "`distinguisherMethod` defines how to compute the flow distinguisher for requests that match this schema.",
            ),
            AGE,
            (
                "MissingPL",
                "string",
                0,
                "references a broken or non-existent PriorityLevelConfiguration",
            ),
        ],
        "PriorityLevelConfiguration" => vec![
            (
                "Type",
                "string",
                0,
                "`type` indicates whether this priority level is subject to limitation on request execution.",
            ),
            (
                "NominalConcurrencyShares",
                "string",
                0,
                "`nominalConcurrencyShares` (NCS) contributes to the computation of the NominalConcurrencyLimit (NominalCL) of this level.",
            ),
            (
                "Queues",
                "string",
                0,
                "`queues` is the number of queues for this priority level.",
            ),
            (
                "HandSize",
                "string",
                0,
                "`handSize` is a small positive number that configures the shuffle sharding of requests into queues.",
            ),
            (
                "QueueLengthLimit",
                "string",
                0,
                "`queueLengthLimit` is the maximum number of requests allowed to be waiting in a given queue of this priority level at a time.",
            ),
            AGE,
        ],
        "StorageVersion" => vec![
            (
                "CommonEncodingVersion",
                "string",
                0,
                "If all API server instances agree on the same encoding storage version, then this field is set to that version.",
            ),
            (
                "StorageVersions",
                "string",
                0,
                "The reported versions per API server instance.",
            ),
            AGE,
        ],
        "ServiceCIDR" => vec![
            (
                "CIDRs",
                "string",
                0,
                "CIDRs defines the IP blocks in CIDR notation (e.g. \"192.168.0.0/24\" or \"2001:db8::/64\") from which to assign service cluster IPs.",
            ),
            AGE,
        ],
        "IPAddress" => vec![(
            "ParentRef",
            "string",
            0,
            "ParentRef references the resource that an IPAddress is attached to.",
        )],
        "DeviceClass" | "ResourceClaimTemplate" | "Workload" => vec![AGE],
        "ResourceClaim" => vec![
            (
                "State",
                "string",
                0,
                "A summary of the current state (allocated, pending, reserved, etc.).",
            ),
            AGE,
        ],
        "ResourceSlice" => vec![
            (
                "Node",
                "string",
                0,
                "NodeName identifies the node which provides the resources in this pool.",
            ),
            (
                "Driver",
                "string",
                0,
                "Driver identifies the DRA driver providing the capacity information.",
            ),
            ("Pool", "string", 0, "Name is used to identify the pool."),
            AGE,
        ],
        "StorageVersionMigration" => vec![
            ("Resource", "string", 0, "GroupResource to migrate"),
            ("Status", "string", 0, "Status of the migration"),
        ],
        _ => return None,
    };
    // Event is the one printer whose first column is not `Name`; handled by
    // the callers via `event_columns`.
    Some(build(&specs))
}

/// `eventColumnDefinitions` (printers.go:218-229): no leading `Name` column.
pub fn event_columns() -> Vec<ColumnDefinition> {
    let mut cols = event_columns_local();
    for c in &mut cols {
        if let Some(d) = crate::printers_docs::upstream_description("Event", &c.name) {
            c.description = d.to_string();
        }
    }
    cols
}

fn event_columns_local() -> Vec<ColumnDefinition> {
    let mk = |name: &str, ty: &str, format: &str, priority: i32, desc: &str| ColumnDefinition {
        name: name.into(),
        column_type: ty.into(),
        format: format.into(),
        description: desc.into(),
        priority,
    };
    vec![
        mk(
            "Last Seen",
            "string",
            "",
            0,
            "The time at which the most recent occurrence of this event was recorded.",
        ),
        mk("Type", "string", "", 0, "Type of this event (Normal, Warning), new types could be added in the future"),
        mk("Reason", "string", "", 0, "This should be a short, machine understandable string that gives the reason for the transition into the object's current status."),
        mk("Object", "string", "", 0, "The object that this event is about."),
        mk("Subobject", "string", "", 1, "If referring to a piece of an object instead of an entire object, this string should contain information to identify the sub-object."),
        mk("Source", "string", "", 1, "The component reporting this event. Should be a short machine understandable string."),
        mk("Message", "string", "", 0, "A human-readable description of the status of this operation."),
        mk("First Seen", "string", "", 1, "The time at which the event was first recorded."),
        mk("Count", "string", "", 1, "The number of times this event has occurred."),
        mk("Name", "string", "name", 1, OBJECT_META_NAME_DOC),
    ]
}

// ---------------------------------------------------------------------------
// helpers

fn at<'a>(obj: &'a Value, ptr: &str) -> Option<&'a Value> {
    obj.pointer(ptr).filter(|v| !v.is_null())
}

fn text(obj: &Value, ptr: &str) -> String {
    match at(obj, ptr) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        _ => String::new(),
    }
}

fn int(obj: &Value, ptr: &str) -> i64 {
    at(obj, ptr).and_then(Value::as_i64).unwrap_or(0)
}

fn boolean(obj: &Value, ptr: &str, default: bool) -> bool {
    at(obj, ptr).and_then(Value::as_bool).unwrap_or(default)
}

fn arr<'a>(obj: &'a Value, ptr: &str) -> &'a [Value] {
    at(obj, ptr)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[])
}

fn s(v: impl Into<String>) -> Value {
    Value::String(v.into())
}

fn n(v: i64) -> Value {
    Value::Number(v.into())
}

fn parse_ts(obj: &Value, ptr: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    at(obj, ptr)
        .and_then(Value::as_str)
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .map(|d| d.with_timezone(&chrono::Utc))
}

/// `printBool` / `printBoolPtr` (printers.go:3337-3351).
fn print_bool_ptr(obj: &Value, ptr: &str) -> String {
    match at(obj, ptr).and_then(Value::as_bool) {
        Some(true) => "True".into(),
        Some(false) => "False".into(),
        None => "<unset>".into(),
    }
}

/// `labels.FormatLabels` (labels.go:96): sorted `k=v` joined by `,`, `<none>`
/// when empty.
fn format_labels(map: Option<&Value>) -> String {
    let mut parts: Vec<String> = map
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .map(|(k, v)| format!("{}={}", k, v.as_str().unwrap_or("")))
                .collect()
        })
        .unwrap_or_default();
    parts.sort();
    if parts.is_empty() {
        "<none>".into()
    } else {
        parts.join(",")
    }
}

/// `labels.Selector.String()` of `LabelSelectorAsSelector` (helpers.go:36-74):
/// requirements sorted by key, `k=v` for matchLabels, `k in (a,b)`,
/// `k notin (a,b)`, `k`, `!k` for expressions. A nil or empty selector is "".
fn selector_string(sel: Option<&Value>) -> String {
    let Some(sel) = sel else {
        return String::new();
    };
    let mut reqs: Vec<(String, String)> = Vec::new();
    if let Some(m) = sel.get("matchLabels").and_then(Value::as_object) {
        for (k, v) in m {
            reqs.push((k.clone(), format!("{}={}", k, v.as_str().unwrap_or(""))));
        }
    }
    if let Some(exprs) = sel.get("matchExpressions").and_then(Value::as_array) {
        for e in exprs {
            let key = text(e, "/key");
            let mut vals: Vec<String> = arr(e, "/values")
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect();
            vals.sort();
            let rendered = match text(e, "/operator").as_str() {
                "In" if vals.len() == 1 => format!("{key} in ({})", vals[0]),
                "In" => format!("{key} in ({})", vals.join(",")),
                "NotIn" => format!("{key} notin ({})", vals.join(",")),
                "Exists" => key.clone(),
                "DoesNotExist" => format!("!{key}"),
                _ => return "<error>".into(),
            };
            reqs.push((key, rendered));
        }
    }
    reqs.sort_by(|a, b| a.0.cmp(&b.0));
    reqs.into_iter()
        .map(|(_, r)| r)
        .collect::<Vec<_>>()
        .join(",")
}

/// `metav1.FormatLabelSelector` (helpers.go:171): `<none>` when empty.
fn format_label_selector(sel: Option<&Value>) -> String {
    let r = selector_string(sel);
    if r.is_empty() {
        "<none>".into()
    } else {
        r
    }
}

/// `layoutContainerCells` (printers.go:2759).
fn container_cells(containers: &[Value]) -> (String, String) {
    let names: Vec<&str> = containers
        .iter()
        .map(|c| c.get("name").and_then(Value::as_str).unwrap_or(""))
        .collect();
    let images: Vec<&str> = containers
        .iter()
        .map(|c| c.get("image").and_then(Value::as_str).unwrap_or(""))
        .collect();
    (names.join(","), images.join(","))
}

/// A Quantity / IntOrString JSON value rendered as upstream's `String()`.
fn qty(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::String(x) => Some(x.clone()),
        Value::Number(x) => Some(x.to_string()),
        _ => None,
    }
}

/// A resource.Quantity rendered as upstream's `Quantity.String()`: parsed and
/// re-canonicalised (`1024Mi` -> `1Gi`, `1000m` -> `1`). An unparsable value is
/// returned unchanged.
fn quantity(v: Option<&Value>) -> Option<String> {
    qty(v).map(|s| kubernetes_rs_common::quantity::wire::canonicalize(&s))
}

/// `helper.GetAccessModesAsString` (helpers.go:316).
fn access_modes(modes: &[Value]) -> String {
    let has = |m: &str| modes.iter().any(|v| v.as_str() == Some(m));
    let mut out = Vec::new();
    if has("ReadWriteOnce") {
        out.push("RWO");
    }
    if has("ReadOnlyMany") {
        out.push("ROX");
    }
    if has("ReadWriteMany") {
        out.push("RWX");
    }
    if has("ReadWriteOncePod") {
        out.push("RWOP");
    }
    out.join(",")
}

const BETA_STORAGE_CLASS: &str = "/metadata/annotations/volume.beta.kubernetes.io~1storage-class";

/// `formatEndpoints` (printers.go:750-799) with `ports == nil`.
fn format_endpoints(obj: &Value) -> String {
    let subsets = arr(obj, "/subsets");
    if subsets.is_empty() {
        return "<none>".into();
    }
    let max = 3usize;
    let mut list: Vec<String> = Vec::new();
    let mut more = false;
    let mut count = 0usize;
    for ss in subsets {
        let addrs = arr(ss, "/addresses");
        let ports = arr(ss, "/ports");
        if ports.is_empty() {
            count += addrs.len();
            for a in addrs {
                if list.len() == max {
                    more = true;
                    break;
                }
                list.push(text(a, "/ip"));
            }
            continue;
        }
        for p in ports {
            count += addrs.len();
            for a in addrs {
                if list.len() == max {
                    more = true;
                    break;
                }
                let ip = text(a, "/ip");
                let port = int(p, "/port");
                // net.JoinHostPort brackets IPv6 literals.
                list.push(if ip.contains(':') {
                    format!("[{ip}]:{port}")
                } else {
                    format!("{ip}:{port}")
                });
            }
        }
    }
    let ret = list.join(",");
    if more {
        format!("{ret} + {} more...", count - max)
    } else {
        ret
    }
}

/// `listWithMoreString` (printers.go:841).
fn list_with_more(list: &[String], more: bool, count: usize, max: usize) -> String {
    let ret = list.join(",");
    if more {
        format!("{ret} + {} more...", count - max)
    } else if ret.is_empty() {
        "<unset>".into()
    } else {
        ret
    }
}

/// `formatDiscoveryPorts` (printers.go:801).
fn format_discovery_ports(ports: &[Value]) -> String {
    let max = 3;
    let mut list = Vec::new();
    let mut more = false;
    let mut count = 0;
    for p in ports {
        if list.len() < max {
            list.push(if let Some(n) = at(p, "/port").and_then(Value::as_i64) {
                n.to_string()
            } else if let Some(name) = at(p, "/name").and_then(Value::as_str) {
                name.to_string()
            } else {
                "*".to_string()
            });
        } else if list.len() == max {
            more = true;
        }
        count += 1;
    }
    list_with_more(&list, more, count, max)
}

/// `formatDiscoveryEndpoints` (printers.go:823).
fn format_discovery_endpoints(endpoints: &[Value]) -> String {
    let max = 3;
    let mut list = Vec::new();
    let mut more = false;
    let mut count = 0;
    for e in endpoints {
        for a in arr(e, "/addresses") {
            if list.len() < max {
                list.push(a.as_str().unwrap_or("").to_string());
            } else if list.len() == max {
                more = true;
            }
            count += 1;
        }
    }
    list_with_more(&list, more, count, max)
}

/// `loadBalancerStatusStringer` / `ingressLoadBalancerStatusStringer` with
/// `wide == true` (no clipping): sorted unique IP-or-hostname, comma-joined.
fn lb_ingress(ingress: &[Value]) -> String {
    let mut set: Vec<String> = Vec::new();
    for i in ingress {
        let ip = text(i, "/ip");
        let host = text(i, "/hostname");
        let v = if !ip.is_empty() { ip } else { host };
        if !v.is_empty() && !set.contains(&v) {
            set.push(v);
        }
    }
    set.sort();
    set.join(",")
}

/// `getServiceExternalIP` (printers.go:1344) with `wide == true`.
fn service_external_ip(obj: &Value) -> String {
    let ext: Vec<String> = arr(obj, "/spec/externalIPs")
        .iter()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect();
    let ty = text(obj, "/spec/type");
    match if ty.is_empty() { "ClusterIP" } else { &ty } {
        "ClusterIP" | "NodePort" => {
            if ext.is_empty() {
                "<none>".into()
            } else {
                ext.join(",")
            }
        }
        "LoadBalancer" => {
            let lb = lb_ingress(arr(obj, "/status/loadBalancer/ingress"));
            if !ext.is_empty() {
                let mut r: Vec<String> = if lb.is_empty() {
                    Vec::new()
                } else {
                    lb.split(',').map(str::to_string).collect()
                };
                r.extend(ext);
                r.join(",")
            } else if !lb.is_empty() {
                lb
            } else {
                "<pending>".into()
            }
        }
        "ExternalName" => text(obj, "/spec/externalName"),
        _ => "<unknown>".into(),
    }
}

/// `makePortString` (printers.go:1376).
fn service_ports(obj: &Value) -> String {
    arr(obj, "/spec/ports")
        .iter()
        .map(|p| {
            let proto = {
                let x = text(p, "/protocol");
                if x.is_empty() {
                    "TCP".to_string()
                } else {
                    x
                }
            };
            let port = int(p, "/port");
            let node_port = int(p, "/nodePort");
            if node_port > 0 {
                format!("{port}:{node_port}/{proto}")
            } else {
                format!("{port}/{proto}")
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// `formatHosts` (printers.go:1424).
fn format_hosts(rules: &[Value]) -> String {
    let max = 3;
    let mut list: Vec<String> = Vec::new();
    let mut more = false;
    for r in rules {
        if list.len() == max {
            more = true;
        }
        let host = text(r, "/host");
        if !more && !host.is_empty() {
            list.push(host);
        }
    }
    if list.is_empty() {
        return "*".into();
    }
    let ret = list.join(",");
    if more {
        format!("{ret} + {} more...", rules.len() - max)
    } else {
        ret
    }
}

/// `formatHPAMetrics` (printers.go:2466-2565). The v1 shorthand
/// (`targetCPUUtilizationPercentage`) is what upstream's internal conversion
/// turns into a `Resource` cpu metric.
fn format_hpa_metrics(obj: &Value) -> String {
    let mut specs: Vec<Value> = arr(obj, "/spec/metrics").to_vec();
    let mut statuses: Vec<Value> = arr(obj, "/status/currentMetrics").to_vec();
    if specs.is_empty() {
        if let Some(t) = at(obj, "/spec/targetCPUUtilizationPercentage") {
            specs.push(serde_json::json!({
                "type": "Resource",
                "resource": {"name": "cpu", "target": {"type": "Utilization", "averageUtilization": t}},
            }));
            if let Some(c) = at(obj, "/status/currentCPUUtilizationPercentage") {
                statuses.push(serde_json::json!({
                    "type": "Resource",
                    "resource": {"name": "cpu", "current": {"averageUtilization": c}},
                }));
            }
        }
    }
    if specs.is_empty() {
        return "<none>".into();
    }
    let max = 2usize;
    let nil = || "<nil>".to_string();
    let unknown = || "<unknown>".to_string();
    let mut list: Vec<String> = Vec::new();
    for (i, spec) in specs.iter().enumerate() {
        let st = statuses.get(i);
        let item = match text(spec, "/type").as_str() {
            "External" | "Object" => {
                let key = if text(spec, "/type") == "External" {
                    "external"
                } else {
                    "object"
                };
                let target = spec.get(key).and_then(|v| v.get("target"));
                let cur = st.and_then(|x| x.get(key)).and_then(|v| v.get("current"));
                if let Some(avg) = quantity(target.and_then(|t| t.get("averageValue"))) {
                    let current =
                        quantity(cur.and_then(|c| c.get("averageValue"))).unwrap_or_else(unknown);
                    format!("{current}/{avg} (avg)")
                } else {
                    let current = if cur.is_some() {
                        quantity(cur.and_then(|c| c.get("value"))).unwrap_or_else(nil)
                    } else {
                        unknown()
                    };
                    let tv = quantity(target.and_then(|t| t.get("value"))).unwrap_or_else(nil);
                    format!("{current}/{tv}")
                }
            }
            "Pods" => {
                let current = match st.and_then(|x| x.get("pods")) {
                    Some(p) => quantity(p.pointer("/current/averageValue")).unwrap_or_else(nil),
                    None => unknown(),
                };
                let tv = quantity(spec.pointer("/pods/target/averageValue")).unwrap_or_else(nil);
                format!("{current}/{tv}")
            }
            t @ ("Resource" | "ContainerResource") => {
                let key = if t == "Resource" {
                    "resource"
                } else {
                    "containerResource"
                };
                let name = text(spec, &format!("/{key}/name"));
                let target = spec.get(key).and_then(|v| v.get("target"));
                let cur = st.and_then(|x| x.get(key));
                if let Some(avg) = quantity(target.and_then(|t| t.get("averageValue"))) {
                    let current = match cur {
                        Some(c) => quantity(c.pointer("/current/averageValue")).unwrap_or_else(nil),
                        None => unknown(),
                    };
                    format!("{name}: {current}/{avg}")
                } else {
                    let current = cur
                        .and_then(|c| c.pointer("/current/averageUtilization"))
                        .and_then(Value::as_i64)
                        .map(|u| format!("{u}%"))
                        .unwrap_or_else(unknown);
                    let tgt = target
                        .and_then(|t| t.get("averageUtilization"))
                        .and_then(Value::as_i64)
                        .map(|u| format!("{u}%"))
                        .unwrap_or_else(|| "<auto>".into());
                    format!("{name}: {current}/{tgt}")
                }
            }
            _ => "<unknown type>".into(),
        };
        list.push(item);
    }
    let count = list.len();
    if count > max {
        list.truncate(max);
        format!("{} + {} more...", list.join(", "), count - max)
    } else {
        list.join(", ")
    }
}

/// Go's generated `(*metav1.LabelSelector).String()`
/// (generated.pb.go:3157), which `printValidatingAdmissionPolicyBinding`
/// uses for a selector-based `paramRef`.
fn label_selector_go_string(sel: &Value) -> String {
    let mut labels: Vec<(&String, &str)> = sel
        .get("matchLabels")
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .map(|(k, v)| (k, v.as_str().unwrap_or("")))
                .collect()
        })
        .unwrap_or_default();
    labels.sort();
    let map: String = labels.iter().map(|(k, v)| format!("{k}: {v},")).collect();
    let exprs: String = arr(sel, "/matchExpressions")
        .iter()
        .map(|e| {
            let vals: Vec<&str> = arr(e, "/values").iter().filter_map(Value::as_str).collect();
            format!(
                "LabelSelectorRequirement{{Key:{},Operator:{},Values:[{}],}},",
                text(e, "/key"),
                text(e, "/operator"),
                vals.join(" ")
            )
        })
        .collect();
    format!(
        "&LabelSelector{{MatchLabels:map[string]string{{{map}}},MatchExpressions:[]LabelSelectorRequirement{{{exprs}}},}}"
    )
}

/// `printJob` status (printers.go:1225-1276): a condition counts when its
/// status is True (`hasJobCondition`).
fn has_condition(obj: &Value, ty: &str) -> bool {
    arr(obj, "/status/conditions")
        .iter()
        .any(|c| text(c, "/type") == ty && text(c, "/status") == "True")
}

fn desired_replicas(obj: &Value) -> i64 {
    at(obj, "/spec/replicas")
        .and_then(Value::as_i64)
        .unwrap_or(1)
}

/// Row cells for `kind`, matching [`columns`]. `None` when upstream registers
/// no printer for the kind.
pub fn cells(kind: &str, obj: &Value, name: &str, age: &str) -> Option<Vec<Value>> {
    let tmpl = "/spec/template/spec/containers";
    let out = match kind {
        "PodTemplate" => {
            let (names, images) = container_cells(arr(obj, "/template/spec/containers"));
            vec![
                s(name),
                s(names),
                s(images),
                s(format_labels(at(obj, "/template/metadata/labels"))),
            ]
        }
        "PodDisruptionBudget" => vec![
            s(name),
            s(qty(at(obj, "/spec/minAvailable")).unwrap_or_else(|| "N/A".into())),
            s(qty(at(obj, "/spec/maxUnavailable")).unwrap_or_else(|| "N/A".into())),
            n(int(obj, "/status/disruptionsAllowed")),
            s(age),
        ],
        "ReplicationController" | "ReplicaSet" => {
            let (names, images) = container_cells(arr(obj, tmpl));
            let selector = if kind == "ReplicaSet" {
                format_label_selector(at(obj, "/spec/selector"))
            } else {
                format_labels(at(obj, "/spec/selector"))
            };
            vec![
                s(name),
                n(desired_replicas(obj)),
                n(int(obj, "/status/replicas")),
                n(int(obj, "/status/readyReplicas")),
                s(age),
                s(names),
                s(images),
                s(selector),
            ]
        }
        "Deployment" => {
            let (names, images) = container_cells(arr(obj, tmpl));
            vec![
                s(name),
                s(format!(
                    "{}/{}",
                    int(obj, "/status/readyReplicas"),
                    desired_replicas(obj)
                )),
                n(int(obj, "/status/updatedReplicas")),
                n(int(obj, "/status/availableReplicas")),
                s(age),
                s(names),
                s(images),
                // selector.String(): empty (not `<none>`) for an empty selector.
                s(selector_string(at(obj, "/spec/selector"))),
            ]
        }
        "DaemonSet" => {
            let (names, images) = container_cells(arr(obj, tmpl));
            vec![
                s(name),
                n(int(obj, "/status/desiredNumberScheduled")),
                n(int(obj, "/status/currentNumberScheduled")),
                n(int(obj, "/status/numberReady")),
                n(int(obj, "/status/updatedNumberScheduled")),
                n(int(obj, "/status/numberAvailable")),
                s(format_labels(at(obj, "/spec/template/spec/nodeSelector"))),
                s(age),
                s(names),
                s(images),
                s(format_label_selector(at(obj, "/spec/selector"))),
            ]
        }
        "Job" => {
            let succeeded = int(obj, "/status/succeeded");
            let completions = match at(obj, "/spec/completions").and_then(Value::as_i64) {
                Some(c) => format!("{succeeded}/{c}"),
                None => {
                    let p = int(obj, "/spec/parallelism");
                    if p > 1 {
                        format!("{succeeded}/1 of {p}")
                    } else {
                        format!("{succeeded}/1")
                    }
                }
            };
            let duration = match (
                parse_ts(obj, "/status/startTime"),
                parse_ts(obj, "/status/completionTime"),
            ) {
                (None, _) => String::new(),
                (Some(start), None) => {
                    crate::table::human_duration(chrono::Utc::now().signed_duration_since(start))
                }
                (Some(start), Some(end)) => crate::table::human_duration(end - start),
            };
            let status = if has_condition(obj, "Complete") {
                "Complete"
            } else if has_condition(obj, "Failed") {
                "Failed"
            } else if at(obj, "/metadata/deletionTimestamp").is_some() {
                "Terminating"
            } else if has_condition(obj, "Suspended") {
                "Suspended"
            } else if has_condition(obj, "FailureTarget") {
                "FailureTarget"
            } else if has_condition(obj, "SuccessCriteriaMet") {
                "SuccessCriteriaMet"
            } else {
                "Running"
            };
            let (names, images) = container_cells(arr(obj, tmpl));
            vec![
                s(name),
                s(status),
                s(completions),
                s(duration),
                s(age),
                s(names),
                s(images),
                s(format_label_selector(at(obj, "/spec/selector"))),
            ]
        }
        "CronJob" => {
            let last = match parse_ts(obj, "/status/lastScheduleTime") {
                Some(t) => humanize_age(Some(t)),
                None => "<none>".into(),
            };
            let tz = at(obj, "/spec/timeZone")
                .and_then(Value::as_str)
                .unwrap_or("<none>");
            let jt = "/spec/jobTemplate/spec";
            let (names, images) =
                container_cells(arr(obj, &format!("{jt}/template/spec/containers")));
            vec![
                s(name),
                s(text(obj, "/spec/schedule")),
                s(tz),
                s(print_bool_ptr(obj, "/spec/suspend")),
                n(arr(obj, "/status/active").len() as i64),
                s(last),
                s(age),
                s(names),
                s(images),
                s(format_label_selector(at(obj, &format!("{jt}/selector")))),
            ]
        }
        "Service" => {
            let ips = arr(obj, "/spec/clusterIPs");
            // clusterIPs is the upstream source; fall back to the legacy
            // singular field for objects stored without it.
            let internal = ips
                .first()
                .and_then(Value::as_str)
                .map(str::to_string)
                .or_else(|| Some(text(obj, "/spec/clusterIP")).filter(|v| !v.is_empty()))
                .unwrap_or_else(|| "<none>".into());
            let ports = service_ports(obj);
            let ty = text(obj, "/spec/type");
            vec![
                s(name),
                s(if ty.is_empty() {
                    "ClusterIP".into()
                } else {
                    ty
                }),
                s(internal),
                s(service_external_ip(obj)),
                s(if ports.is_empty() {
                    "<none>".into()
                } else {
                    ports
                }),
                s(age),
                s(format_labels(at(obj, "/spec/selector"))),
            ]
        }
        "Ingress" => {
            let class = at(obj, "/spec/ingressClassName")
                .and_then(Value::as_str)
                .unwrap_or("<none>");
            let ports = if arr(obj, "/spec/tls").is_empty() {
                "80"
            } else {
                "80, 443"
            };
            vec![
                s(name),
                s(class),
                s(format_hosts(arr(obj, "/spec/rules"))),
                s(lb_ingress(arr(obj, "/status/loadBalancer/ingress"))),
                s(ports),
                s(age),
            ]
        }
        "IngressClass" => {
            let params = if at(obj, "/spec/parameters").is_some() {
                let mut p = text(obj, "/spec/parameters/kind");
                if let Some(g) = at(obj, "/spec/parameters/apiGroup").and_then(Value::as_str) {
                    p = format!("{p}.{g}");
                }
                format!("{p}/{}", text(obj, "/spec/parameters/name"))
            } else {
                "<none>".into()
            };
            vec![s(name), s(text(obj, "/spec/controller")), s(params), s(age)]
        }
        "StatefulSet" => {
            let (names, images) = container_cells(arr(obj, tmpl));
            vec![
                s(name),
                s(format!(
                    "{}/{}",
                    int(obj, "/status/readyReplicas"),
                    desired_replicas(obj)
                )),
                s(age),
                s(names),
                s(images),
            ]
        }
        "Endpoints" => vec![s(name), s(format_endpoints(obj)), s(age)],
        "EndpointSlice" => vec![
            s(name),
            s(text(obj, "/addressType")),
            s(format_discovery_ports(arr(obj, "/ports"))),
            s(format_discovery_endpoints(arr(obj, "/endpoints"))),
            s(age),
        ],
        "Secret" => vec![
            s(name),
            s(text(obj, "/type")),
            n(at(obj, "/data")
                .and_then(Value::as_object)
                .map_or(0, |m| m.len() as i64)),
            s(age),
        ],
        "ServiceAccount" => vec![s(name), s(age)],
        "ConfigMap" => {
            let count = |p: &str| at(obj, p).and_then(Value::as_object).map_or(0, |m| m.len());
            vec![
                s(name),
                n((count("/data") + count("/binaryData")) as i64),
                s(age),
            ]
        }
        "PersistentVolume" => {
            let claim = if at(obj, "/spec/claimRef").is_some() {
                format!(
                    "{}/{}",
                    text(obj, "/spec/claimRef/namespace"),
                    text(obj, "/spec/claimRef/name")
                )
            } else {
                String::new()
            };
            let phase = if at(obj, "/metadata/deletionTimestamp").is_some() {
                "Terminating".to_string()
            } else {
                text(obj, "/status/phase")
            };
            // GetPersistentVolumeClass: the beta annotation wins.
            let class = at(obj, BETA_STORAGE_CLASS)
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| text(obj, "/spec/storageClassName"));
            let unset = |p: &str| {
                at(obj, p)
                    .and_then(Value::as_str)
                    .unwrap_or("<unset>")
                    .to_string()
            };
            vec![
                s(name),
                s(quantity(at(obj, "/spec/capacity/storage")).unwrap_or_else(|| "0".into())),
                s(access_modes(arr(obj, "/spec/accessModes"))),
                s(text(obj, "/spec/persistentVolumeReclaimPolicy")),
                s(phase),
                s(claim),
                s(class),
                s(unset("/spec/volumeAttributesClassName")),
                s(text(obj, "/status/reason")),
                s(age),
                s(unset("/spec/volumeMode")),
            ]
        }
        "PersistentVolumeClaim" => {
            let phase = if at(obj, "/metadata/deletionTimestamp").is_some() {
                "Terminating".to_string()
            } else {
                text(obj, "/status/phase")
            };
            let volume = text(obj, "/spec/volumeName");
            let (capacity, modes) = if volume.is_empty() {
                (String::new(), String::new())
            } else {
                (
                    quantity(at(obj, "/status/capacity/storage")).unwrap_or_else(|| "0".into()),
                    access_modes(arr(obj, "/status/accessModes")),
                )
            };
            let class = at(obj, BETA_STORAGE_CLASS)
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| text(obj, "/spec/storageClassName"));
            let unset = |p: &str| {
                at(obj, p)
                    .and_then(Value::as_str)
                    .unwrap_or("<unset>")
                    .to_string()
            };
            vec![
                s(name),
                s(phase),
                s(volume),
                s(capacity),
                s(modes),
                s(class),
                s(unset("/spec/volumeAttributesClassName")),
                s(age),
                s(unset("/spec/volumeMode")),
            ]
        }
        "StorageClass" => {
            let annot = |k: &str| text(obj, &format!("/metadata/annotations/{k}")) == "true";
            let is_default = annot("storageclass.kubernetes.io~1is-default-class")
                || annot("storageclass.beta.kubernetes.io~1is-default-class");
            let d = |p: &str, def: &str| {
                at(obj, p)
                    .and_then(Value::as_str)
                    .unwrap_or(def)
                    .to_string()
            };
            vec![
                s(if is_default {
                    format!("{name} (default)")
                } else {
                    name.to_string()
                }),
                s(text(obj, "/provisioner")),
                s(d("/reclaimPolicy", "Delete")),
                s(d("/volumeBindingMode", "Immediate")),
                Value::Bool(boolean(obj, "/allowVolumeExpansion", false)),
                s(age),
            ]
        }
        "VolumeAttributesClass" => vec![s(name), s(text(obj, "/driverName")), s(age)],
        "VolumeAttachment" => vec![
            s(name),
            s(text(obj, "/spec/attacher")),
            s(text(obj, "/spec/source/persistentVolumeName")),
            s(text(obj, "/spec/nodeName")),
            Value::Bool(boolean(obj, "/status/attached", false)),
            s(age),
        ],
        "CSINode" => vec![s(name), n(arr(obj, "/spec/drivers").len() as i64), s(age)],
        "CSIDriver" => {
            let modes = arr(obj, "/spec/volumeLifecycleModes")
                .iter()
                .filter_map(|m| m.as_str())
                .collect::<Vec<_>>()
                .join(",");
            let tokens = match at(obj, "/spec/tokenRequests").and_then(Value::as_array) {
                Some(t) => t
                    .iter()
                    .map(|r| text(r, "/audience"))
                    .collect::<Vec<_>>()
                    .join(","),
                None => "<unset>".into(),
            };
            vec![
                s(name),
                Value::Bool(boolean(obj, "/spec/attachRequired", true)),
                Value::Bool(boolean(obj, "/spec/podInfoOnMount", false)),
                Value::Bool(boolean(obj, "/spec/storageCapacity", false)),
                s(tokens),
                Value::Bool(boolean(obj, "/spec/requiresRepublish", false)),
                s(if modes.is_empty() {
                    "<none>".into()
                } else {
                    modes
                }),
                s(age),
            ]
        }
        "CSIStorageCapacity" => vec![
            s(name),
            s(text(obj, "/storageClassName")),
            s(quantity(at(obj, "/capacity")).unwrap_or_else(|| "<unset>".into())),
        ],
        "Lease" => vec![s(name), s(text(obj, "/spec/holderIdentity")), s(age)],
        "HorizontalPodAutoscaler" => vec![
            s(name),
            s(format!(
                "{}/{}",
                text(obj, "/spec/scaleTargetRef/kind"),
                text(obj, "/spec/scaleTargetRef/name")
            )),
            s(format_hpa_metrics(obj)),
            s(at(obj, "/spec/minReplicas")
                .and_then(Value::as_i64)
                .map_or_else(|| "<unset>".to_string(), |v| v.to_string())),
            n(int(obj, "/spec/maxReplicas")),
            n(int(obj, "/status/currentReplicas")),
            s(age),
        ],
        "NetworkPolicy" => vec![
            s(name),
            s(format_label_selector(at(obj, "/spec/podSelector"))),
            s(age),
        ],
        "RoleBinding" | "ClusterRoleBinding" => {
            let (mut users, mut groups, mut sas) = (Vec::new(), Vec::new(), Vec::new());
            for sub in arr(obj, "/subjects") {
                match text(sub, "/kind").as_str() {
                    "ServiceAccount" => sas.push(format!(
                        "{}/{}",
                        text(sub, "/namespace"),
                        text(sub, "/name")
                    )),
                    "User" => users.push(text(sub, "/name")),
                    "Group" => groups.push(text(sub, "/name")),
                    _ => {}
                }
            }
            vec![
                s(name),
                s(format!(
                    "{}/{}",
                    text(obj, "/roleRef/kind"),
                    text(obj, "/roleRef/name")
                )),
                s(age),
                s(users.join(", ")),
                s(groups.join(", ")),
                s(sas.join(", ")),
            ]
        }
        "PriorityClass" => vec![
            s(name),
            n(int(obj, "/value")),
            Value::Bool(boolean(obj, "/globalDefault", false)),
            s(age),
            s(text(obj, "/preemptionPolicy")),
        ],
        "RuntimeClass" => vec![s(name), s(text(obj, "/handler")), s(age)],
        "ResourceQuota" => {
            let mut resources: Vec<&String> = at(obj, "/status/hard")
                .and_then(Value::as_object)
                .map(|m| m.keys().collect())
                .unwrap_or_default();
            resources.sort();
            let (mut request, mut limit) = (Vec::new(), Vec::new());
            for r in resources {
                let used =
                    quantity(at(obj, &format!("/status/used/{r}"))).unwrap_or_else(|| "0".into());
                let hard = quantity(at(obj, &format!("/status/hard/{r}"))).unwrap_or_default();
                let line = format!("{r}: {used}/{hard}");
                if r.split('.').next() == Some("limits") && r.contains('.') {
                    limit.push(line);
                } else {
                    request.push(line);
                }
            }
            vec![s(name), s(request.join(", ")), s(limit.join(", ")), s(age)]
        }
        "ControllerRevision" => {
            let controller = arr(obj, "/metadata/ownerReferences")
                .iter()
                .find(|o| boolean(o, "/controller", false))
                .map(|o| {
                    // formatResourceName(withKind): `kind.group/name`, group
                    // lowercased, omitted for the core group.
                    let api_version = text(o, "/apiVersion");
                    let group = api_version.split_once('/').map_or("", |(g, _)| g);
                    let kind = text(o, "/kind").to_lowercase();
                    let n = text(o, "/name");
                    if group.is_empty() {
                        format!("{kind}/{n}")
                    } else {
                        format!("{kind}.{group}/{n}")
                    }
                })
                .unwrap_or_else(|| "<none>".into());
            vec![
                s(name),
                s(controller),
                s(qty(at(obj, "/revision")).unwrap_or_else(|| "0".into())),
                s(age),
            ]
        }
        "MutatingWebhookConfiguration" | "ValidatingWebhookConfiguration" => {
            vec![s(name), n(arr(obj, "/webhooks").len() as i64), s(age)]
        }
        "ComponentStatus" => {
            let healthy = arr(obj, "/conditions")
                .iter()
                .find(|c| text(c, "/type") == "Healthy");
            let (status, message, error) = match healthy {
                Some(c) => (
                    if text(c, "/status") == "True" {
                        "Healthy"
                    } else {
                        "Unhealthy"
                    },
                    text(c, "/message"),
                    text(c, "/error"),
                ),
                None => ("Unknown", String::new(), String::new()),
            };
            vec![s(name), s(status), s(message), s(error)]
        }
        "CertificateSigningRequest" => {
            let has = |t: &str| {
                arr(obj, "/status/conditions")
                    .iter()
                    .any(|c| text(c, "/type") == t)
            };
            let mut status = if has("Denied") {
                "Denied"
            } else if has("Approved") {
                "Approved"
            } else {
                "Pending"
            }
            .to_string();
            if has("Failed") {
                status.push_str(",Failed");
            }
            if !text(obj, "/status/certificate").is_empty() {
                status.push_str(",Issued");
            }
            let signer = Some(text(obj, "/spec/signerName"))
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| "<none>".into());
            let requested = at(obj, "/spec/expirationSeconds")
                .and_then(Value::as_i64)
                .map(|secs| crate::table::human_duration(chrono::Duration::seconds(secs)))
                .unwrap_or_else(|| "<none>".into());
            vec![
                s(name),
                s(age),
                s(signer),
                s(text(obj, "/spec/username")),
                s(requested),
                s(status),
            ]
        }
        "LeaseCandidate" => vec![
            s(name),
            s(text(obj, "/spec/leaseName")),
            s(text(obj, "/spec/binaryVersion")),
            s(text(obj, "/spec/emulationVersion")),
            s(age),
        ],
        "ValidatingAdmissionPolicy" | "MutatingAdmissionPolicy" => {
            let rules = if kind == "ValidatingAdmissionPolicy" {
                "/spec/validations"
            } else {
                "/spec/mutations"
            };
            let param_kind = if at(obj, "/spec/paramKind").is_some() {
                format!(
                    "{}/{}",
                    text(obj, "/spec/paramKind/apiVersion"),
                    text(obj, "/spec/paramKind/kind")
                )
            } else {
                "<unset>".into()
            };
            vec![
                s(name),
                n(arr(obj, rules).len() as i64),
                s(param_kind),
                s(age),
            ]
        }
        "ValidatingAdmissionPolicyBinding" | "MutatingAdmissionPolicyBinding" => {
            let mut param = "<unset>".to_string();
            if at(obj, "/spec/paramRef").is_some() {
                let pname = text(obj, "/spec/paramRef/name");
                if !pname.is_empty() {
                    let ns = text(obj, "/spec/paramRef/namespace");
                    param = if ns.is_empty() {
                        format!("*/{pname}")
                    } else {
                        format!("{ns}/{pname}")
                    };
                } else if let Some(sel) = at(obj, "/spec/paramRef/selector") {
                    param = label_selector_go_string(sel);
                }
            }
            vec![s(name), s(text(obj, "/spec/policyName")), s(param), s(age)]
        }
        "FlowSchema" => {
            let dist = at(obj, "/spec/distinguisherMethod")
                .map(|_| text(obj, "/spec/distinguisherMethod/type"))
                .unwrap_or_else(|| "<none>".into());
            let bad_pl = arr(obj, "/status/conditions")
                .iter()
                .find(|c| text(c, "/type") == "Dangling")
                .map(|c| text(c, "/status"))
                .unwrap_or_else(|| "?".into());
            vec![
                s(name),
                s(text(obj, "/spec/priorityLevelConfiguration/name")),
                n(int(obj, "/spec/matchingPrecedence")),
                s(dist),
                s(age),
                s(bad_pl),
            ]
        }
        "PriorityLevelConfiguration" => {
            let cell = |p: &str| at(obj, p).cloned().unwrap_or_else(|| s("<none>"));
            let limited = at(obj, "/spec/limited").is_some();
            let queuing = at(obj, "/spec/limited/limitResponse/queuing").is_some();
            let none = || s("<none>");
            vec![
                s(name),
                s(text(obj, "/spec/type")),
                if limited {
                    n(int(obj, "/spec/limited/nominalConcurrencyShares"))
                } else {
                    none()
                },
                if queuing {
                    cell("/spec/limited/limitResponse/queuing/queues")
                } else {
                    none()
                },
                if queuing {
                    cell("/spec/limited/limitResponse/queuing/handSize")
                } else {
                    none()
                },
                if queuing {
                    cell("/spec/limited/limitResponse/queuing/queueLengthLimit")
                } else {
                    none()
                },
                s(age),
            ]
        }
        "StorageVersion" => {
            let max = 3;
            let mut list = Vec::new();
            let mut more = false;
            let mut count = 0;
            for sv in arr(obj, "/status/storageVersions") {
                if list.len() < max {
                    list.push(format!(
                        "{}={}",
                        text(sv, "/apiServerID"),
                        text(sv, "/encodingVersion")
                    ));
                } else if list.len() == max {
                    more = true;
                }
                count += 1;
            }
            vec![
                s(name),
                s(at(obj, "/status/commonEncodingVersion")
                    .and_then(Value::as_str)
                    .unwrap_or("<unset>")),
                s(list_with_more(&list, more, count, max)),
                s(age),
            ]
        }
        "ServiceCIDR" => {
            let cidrs: Vec<&str> = arr(obj, "/spec/cidrs")
                .iter()
                .filter_map(Value::as_str)
                .collect();
            vec![s(name), s(cidrs.join(",")), s(age)]
        }
        "IPAddress" => {
            let parent = if at(obj, "/spec/parentRef").is_some() {
                let group = text(obj, "/spec/parentRef/group");
                let resource = text(obj, "/spec/parentRef/resource");
                // GroupResource.String(): `resource.group`, or just `resource`.
                let mut p = if group.is_empty() {
                    resource
                } else {
                    format!("{resource}.{group}")
                }
                .to_lowercase();
                let ns = text(obj, "/spec/parentRef/namespace");
                if !ns.is_empty() {
                    p = format!("{p}/{ns}");
                }
                format!("{p}/{}", text(obj, "/spec/parentRef/name"))
            } else {
                "<none>".into()
            };
            // printIPAddress (printers.go:3106-3127) appends name, parentRef AND
            // age, although ipAddressColumnDefinitions (:724-727) lists only the
            // first two columns. Ported as-is.
            vec![s(name), s(parent), s(age)]
        }
        "DeviceClass" | "ResourceClaimTemplate" | "Workload" => vec![s(name), s(age)],
        "ResourceClaim" => {
            let deleted = at(obj, "/metadata/deletionTimestamp").is_some();
            let mut states: Vec<&str> = Vec::new();
            if deleted {
                states.push("deleted");
            }
            if at(obj, "/status/allocation").is_none() {
                if !deleted {
                    states.push("pending");
                }
            } else {
                states.push("allocated");
                if !arr(obj, "/status/reservedFor").is_empty() {
                    states.push("reserved");
                }
            }
            vec![s(name), s(states.join(",")), s(age)]
        }
        "ResourceSlice" => vec![
            s(name),
            s(text(obj, "/spec/nodeName")),
            s(text(obj, "/spec/driver")),
            s(text(obj, "/spec/pool/name")),
            s(age),
        ],
        "StorageVersionMigration" => {
            let group = text(obj, "/spec/resource/group");
            let resource = text(obj, "/spec/resource/resource");
            let gr = if group.is_empty() {
                resource
            } else {
                format!("{resource}.{group}")
            };
            let status = arr(obj, "/status/conditions")
                .iter()
                .filter(|c| text(c, "/status") == "True")
                .map(|c| text(c, "/type"))
                .rfind(|t| matches!(t.as_str(), "Running" | "Failed" | "Succeeded"))
                .unwrap_or_else(|| "Unknown".into());
            vec![s(name), s(gr), s(status)]
        }
        _ => return None,
    };
    Some(out)
}

/// `printEvent` (printers.go:2150) in its wide form. Reads the core/v1 field
/// names and falls back to the events.k8s.io/v1 ones (`regarding`, `note`),
/// which upstream converts to the internal core Event.
pub fn event_cells(obj: &Value) -> Vec<Value> {
    let first_ts =
        parse_ts(obj, "/firstTimestamp").or_else(|| parse_ts(obj, "/deprecatedFirstTimestamp"));
    let first = match first_ts {
        Some(t) => humanize_age(Some(t)),
        None => humanize_age(parse_ts(obj, "/eventTime")),
    };
    let last_ts =
        parse_ts(obj, "/lastTimestamp").or_else(|| parse_ts(obj, "/deprecatedLastTimestamp"));
    let mut last = match last_ts {
        Some(t) => humanize_age(Some(t)),
        None => first.clone(),
    };
    let mut count = int(obj, "/count").max(int(obj, "/deprecatedCount"));
    if at(obj, "/series").is_some() {
        last = humanize_age(parse_ts(obj, "/series/lastObservedTime"));
        count = int(obj, "/series/count");
    } else if count == 0 {
        count = 1;
    }
    let involved = if at(obj, "/involvedObject").is_some() {
        "/involvedObject"
    } else {
        "/regarding"
    };
    let kind = text(obj, &format!("{involved}/kind")).to_lowercase();
    let target = match text(obj, &format!("{involved}/name")) {
        n if !n.is_empty() => format!("{kind}/{n}"),
        _ => kind,
    };
    let first_non_empty = |a: String, b: String| if a.is_empty() { b } else { a };
    let component = first_non_empty(
        text(obj, "/source/component"),
        first_non_empty(
            text(obj, "/reportingController"),
            text(obj, "/deprecatedSource/component"),
        ),
    );
    let instance = first_non_empty(
        text(obj, "/source/host"),
        first_non_empty(
            text(obj, "/reportingInstance"),
            text(obj, "/deprecatedSource/host"),
        ),
    );
    let source = if instance.is_empty() {
        component
    } else {
        format!("{component}, {instance}")
    };
    let message = first_non_empty(text(obj, "/message"), text(obj, "/note"));
    vec![
        s(last),
        s(text(obj, "/type")),
        s(text(obj, "/reason")),
        s(target),
        s(text(obj, &format!("{involved}/fieldPath"))),
        s(source),
        s(message.trim()),
        s(first),
        n(count),
        s(text(obj, "/metadata/name")),
    ]
}
