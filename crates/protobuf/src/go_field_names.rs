//! Go struct field names, for the `proto: wrong wireType = N for field X`
//! errors of the generated `Unmarshal` methods. Only the fields whose Go name
//! is not the JSON name with its first letter upper-cased are listed; taken
//! from the `types.go` struct tags of `k8s.io/api`, apimachinery `meta/v1`,
//! apiextensions `v1` and apiregistration `v1` (release-1.35).

/// Names that hold in every message that has the JSON field.
const ANY_MESSAGE: &[(&str, &str)] = &[
    ("apiGroup", "APIGroup"),
    ("apiGroups", "APIGroups"),
    ("apiServerID", "APIServerID"),
    ("apiVersion", "APIVersion"),
    ("apiVersions", "APIVersions"),
    ("awsElasticBlockStore", "AWSElasticBlockStore"),
    ("bool", "BoolValue"),
    ("caBundle", "CABundle"),
    ("cel", "CEL"),
    ("cephfs", "CephFS"),
    ("chapAuthDiscovery", "DiscoveryCHAPAuth"),
    ("chapAuthSession", "SessionCHAPAuth"),
    ("cidr", "CIDR"),
    ("cidrs", "CIDRs"),
    ("csi", "CSI"),
    ("diskURI", "DataDiskURI"),
    ("dnsConfig", "DNSConfig"),
    ("dnsPolicy", "DNSPolicy"),
    ("externalID", "DoNotUseExternalID"),
    ("fc", "FC"),
    ("fsGroup", "FSGroup"),
    ("fsGroupChangePolicy", "FSGroupChangePolicy"),
    ("fsGroupPolicy", "FSGroupPolicy"),
    ("fsType", "FSType"),
    ("gcePersistentDisk", "GCEPersistentDisk"),
    ("gid", "GID"),
    ("gmsaCredentialSpec", "GMSACredentialSpec"),
    ("gmsaCredentialSpecName", "GMSACredentialSpecName"),
    ("grpc", "GRPC"),
    ("http", "HTTP"),
    ("httpGet", "HTTPGet"),
    ("httpHeaders", "HTTPHeaders"),
    ("id", "ID"),
    ("int", "IntValue"),
    ("ip", "IP"),
    ("ipBlock", "IPBlock"),
    ("ipFamilies", "IPFamilies"),
    ("ipFamilyPolicy", "IPFamilyPolicy"),
    ("ipMode", "IPMode"),
    ("ips", "IPs"),
    ("iqn", "IQN"),
    ("iscsi", "ISCSI"),
    ("iscsiInterface", "ISCSIInterface"),
    ("jsonPatch", "JSONPatch"),
    ("jsonPath", "JSONPath"),
    ("lastState", "LastTerminationState"),
    ("nfs", "NFS"),
    ("os", "OS"),
    ("osImage", "OSImage"),
    ("pdName", "PDName"),
    ("pkixPublicKey", "PKIXPublicKey"),
    ("qosClass", "QOSClass"),
    ("rbd", "RBD"),
    ("reportingComponent", "ReportingController"),
    ("seLinuxChangePolicy", "SELinuxChangePolicy"),
    ("seLinuxMount", "SELinuxMount"),
    ("seLinuxOptions", "SELinuxOptions"),
    ("sslEnabled", "SSLEnabled"),
    ("storageos", "StorageOS"),
    ("string", "StringValue"),
    ("tcpSocket", "TCPSocket"),
    ("tls", "TLS"),
    ("ttlSecondsAfterFinished", "TTLSecondsAfterFinished"),
    ("tty", "TTY"),
    ("uid", "UID"),
    ("url", "URL"),
    ("wwids", "WWIDs"),
];

/// Names that depend on the message: `(message, JSON name, Go name)`.
const BY_MESSAGE: &[(&str, &str, &str)] = &[
    ("APIResourceList", "resources", "APIResources"),
    ("AdmissionResponse", "status", "Result"),
    ("DeviceAttribute", "version", "VersionValue"),
    (
        "GlusterfsPersistentVolumeSource",
        "endpoints",
        "EndpointsName",
    ),
    ("GlusterfsVolumeSource", "endpoints", "EndpointsName"),
    ("JSONSchemaProps", "$ref", "Ref"),
    ("JSONSchemaProps", "$schema", "Schema"),
    (
        "JSONSchemaProps",
        "x-kubernetes-embedded-resource",
        "XEmbeddedResource",
    ),
    (
        "JSONSchemaProps",
        "x-kubernetes-int-or-string",
        "XIntOrString",
    ),
    (
        "JSONSchemaProps",
        "x-kubernetes-list-map-keys",
        "XListMapKeys",
    ),
    ("JSONSchemaProps", "x-kubernetes-list-type", "XListType"),
    ("JSONSchemaProps", "x-kubernetes-map-type", "XMapType"),
    (
        "JSONSchemaProps",
        "x-kubernetes-preserve-unknown-fields",
        "XPreserveUnknownFields",
    ),
    (
        "JSONSchemaProps",
        "x-kubernetes-validations",
        "XValidations",
    ),
    ("PodSpec", "serviceAccount", "DeprecatedServiceAccount"),
    ("RBDPersistentVolumeSource", "image", "RBDImage"),
    ("RBDPersistentVolumeSource", "monitors", "CephMonitors"),
    ("RBDPersistentVolumeSource", "pool", "RBDPool"),
    ("RBDPersistentVolumeSource", "user", "RadosUser"),
    ("RBDVolumeSource", "image", "RBDImage"),
    ("RBDVolumeSource", "monitors", "CephMonitors"),
    ("RBDVolumeSource", "pool", "RBDPool"),
    ("RBDVolumeSource", "user", "RadosUser"),
    ("StatusCause", "reason", "Type"),
    ("SubjectAccessReviewSpec", "group", "Groups"),
];

/// The Go field name of `json_name` in `message` (a bare message name).
pub(crate) fn go_field_name(message: &str, json_name: &str) -> String {
    if let Some((_, _, go)) = BY_MESSAGE
        .iter()
        .find(|(m, j, _)| *m == message && *j == json_name)
    {
        return (*go).to_string();
    }
    if let Some((_, go)) = ANY_MESSAGE.iter().find(|(j, _)| *j == json_name) {
        return (*go).to_string();
    }
    let mut c = json_name.chars();
    match c.next() {
        Some(f) => f.to_uppercase().collect::<String>() + c.as_str(),
        None => String::new(),
    }
}
