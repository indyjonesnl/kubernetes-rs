//! What a live api-server's discovery answers: `ServerPreferredResources`
//! (`staging/src/k8s.io/client-go/discovery/discovery_client.go`).

/// One resource at the version `ServerPreferredResources` picks for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerResource {
    pub group: String,
    pub version: String,
    pub name: String,
    pub namespaced: bool,
    pub verbs: Vec<String>,
}

/// The resources read, and the group/versions that could not be
/// (`ErrGroupDiscoveryFailed`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServerResources {
    pub resources: Vec<ServerResource>,
    /// Each as `(group, version, error)`.
    pub failed_group_versions: Vec<(String, String, String)>,
}

/// The answer to [`crate::Storage::discovery_document`].
#[derive(Debug, Clone, PartialEq)]
pub enum DiscoveryDocument {
    /// The backend has no api-server, hence no discovery.
    Unsupported,
    /// The api-server answered 404.
    NotFound,
    Found(serde_json::Value),
}
