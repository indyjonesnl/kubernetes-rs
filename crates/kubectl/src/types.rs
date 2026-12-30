use clap::Subcommand;

/// The flags every `kubectl create <subcommand>` carries
/// (`staging/src/k8s.io/kubectl/pkg/cmd/create/create_subcommand.go`
/// `CreateSubcommandOptions`, `cmdutil.AddDryRunFlag`, `AddValidateFlags`,
/// `AddFieldManagerFlagVar`, `PrintFlags.AddFlags`).
///
/// Global within `create`: cobra parses every flag with the subcommand's flag
/// set wherever it stands, and clap only does that for global arguments (the
/// later of two values wins, as in pflag).
#[derive(clap::Args, Debug, Clone)]
pub struct CreateFlags {
    /// Must be "none", "server", or "client". If client strategy, only print
    /// the object that would be sent, without sending it. If server strategy,
    /// submit server-side request without persisting the resource.
    #[arg(
        long,
        global = true,
        num_args = 0..=1,
        require_equals = true,
        default_value = "none",
        default_missing_value = "unchanged"
    )]
    pub dry_run: String,
    /// Output format. One of: (json, yaml, name).
    #[arg(short = 'o', long, global = true)]
    pub output: Option<String>,
    /// If true, the configuration of current object will be saved in its
    /// annotation.
    #[arg(long, global = true)]
    pub save_config: bool,
    /// Must be one of: strict (or true), warn, ignore (or false).
    #[arg(
        long,
        global = true,
        num_args = 0..=1,
        require_equals = true,
        default_value = "strict",
        default_missing_value = "strict"
    )]
    pub validate: String,
    /// Name of the manager used to track field ownership.
    #[arg(long, global = true, default_value = "kubectl-create")]
    pub field_manager: String,
}

impl Default for CreateFlags {
    /// The flag defaults, for callers that build a subcommand without a command line.
    fn default() -> Self {
        Self {
            dry_run: "none".to_string(),
            output: None,
            save_config: false,
            validate: "strict".to_string(),
            field_manager: "kubectl-create".to_string(),
        }
    }
}

#[derive(Subcommand)]
pub enum CreateCommands {
    /// Create a ClusterRole
    #[command(name = "clusterrole")]
    ClusterRole {
        /// Name of the ClusterRole
        name: String,
        /// Verbs that apply to the resources (e.g., get,list,watch)
        #[arg(long, value_delimiter = ',')]
        verb: Vec<String>,
        /// Resources the rule applies to (e.g., pods, deployments.apps)
        #[arg(long, value_delimiter = ',')]
        resource: Vec<String>,
        /// Resource names to include in the rule
        #[arg(long)]
        resource_name: Vec<String>,
        /// Non-resource URLs to include in the rule
        #[arg(long, value_delimiter = ',')]
        non_resource_url: Vec<String>,
        /// Aggregation rule label selectors (key=value)
        #[arg(long, value_delimiter = ',')]
        aggregation_rule: Vec<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a ClusterRoleBinding
    #[command(name = "clusterrolebinding")]
    ClusterRoleBinding {
        /// Name of the ClusterRoleBinding
        name: String,
        /// ClusterRole to reference
        #[arg(long)]
        clusterrole: String,
        /// Users to bind
        #[arg(long)]
        user: Vec<String>,
        /// Groups to bind
        #[arg(long)]
        group: Vec<String>,
        /// Service accounts to bind (namespace:name)
        #[arg(long)]
        serviceaccount: Vec<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a ConfigMap
    #[command(name = "configmap", alias = "cm")]
    ConfigMap {
        /// Name of the ConfigMap
        name: String,
        /// Literal key=value pairs
        #[arg(long)]
        from_literal: Vec<String>,
        /// Files to read (key=filepath or filepath)
        #[arg(long, value_delimiter = ',')]
        from_file: Vec<String>,
        /// Files of key=value lines
        #[arg(long, value_delimiter = ',')]
        from_env_file: Vec<String>,
        /// Append a hash of the data to the name
        #[arg(long)]
        append_hash: bool,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a CronJob
    #[command(name = "cronjob", alias = "cj")]
    CronJob {
        /// Name of the CronJob
        name: String,
        /// Image name to run
        #[arg(long)]
        image: String,
        /// Cron schedule (e.g., "*/1 * * * *")
        #[arg(long)]
        schedule: String,
        /// Restart policy (OnFailure, Never)
        #[arg(long, default_value = "OnFailure")]
        restart: String,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        /// Command to run
        #[arg(last = true)]
        command: Vec<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create an Ingress
    #[command(name = "ingress", alias = "ing")]
    Ingress {
        /// Name of the Ingress
        name: String,
        /// Ingress class
        #[arg(long = "class")]
        ingress_class: Option<String>,
        /// Rules in format host/path=service:port[,tls[=secret]]
        #[arg(long)]
        rule: Vec<String>,
        /// Default backend (service:port)
        #[arg(long)]
        default_backend: Option<String>,
        /// Annotations (key=value)
        #[arg(long)]
        annotation: Vec<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a Job
    #[command(name = "job")]
    Job {
        /// Name of the Job
        name: String,
        /// Image name to run
        #[arg(long)]
        image: Option<String>,
        /// Create from a CronJob (cronjob/name)
        #[arg(long)]
        from: Option<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        /// Command to run
        #[arg(last = true)]
        command: Vec<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a PodDisruptionBudget
    #[command(name = "poddisruptionbudget", alias = "pdb")]
    Pdb {
        /// Name of the PDB
        name: String,
        /// Label selector
        #[arg(long, default_value = "")]
        selector: String,
        /// Minimum available pods (number or percentage)
        #[arg(long)]
        min_available: Option<String>,
        /// Maximum unavailable pods (number or percentage)
        #[arg(long)]
        max_unavailable: Option<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a Role
    #[command(name = "role")]
    Role {
        /// Name of the Role
        name: String,
        /// Verbs that apply to the resources
        #[arg(long, value_delimiter = ',')]
        verb: Vec<String>,
        /// Resources the rule applies to
        #[arg(long, value_delimiter = ',')]
        resource: Vec<String>,
        /// Resource names to include
        #[arg(long)]
        resource_name: Vec<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a RoleBinding
    #[command(name = "rolebinding")]
    RoleBinding {
        /// Name of the RoleBinding
        name: String,
        /// ClusterRole to reference
        #[arg(long)]
        clusterrole: Option<String>,
        /// Role to reference
        #[arg(long)]
        role: Option<String>,
        /// Users to bind
        #[arg(long)]
        user: Vec<String>,
        /// Groups to bind
        #[arg(long)]
        group: Vec<String>,
        /// Service accounts to bind (namespace:name)
        #[arg(long)]
        serviceaccount: Vec<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a Secret
    #[command(name = "secret")]
    Secret {
        #[command(subcommand)]
        subcommand: SecretCommands,
    },
    /// Create a Namespace
    #[command(name = "namespace", alias = "ns")]
    Namespace {
        /// Name of the Namespace
        name: String,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a Deployment
    #[command(name = "deployment")]
    Deployment {
        /// Name of the Deployment
        name: String,
        /// Image names to run, one container each
        #[arg(long, required = true, value_delimiter = ',')]
        image: Vec<String>,
        /// Number of replicas
        #[arg(long, short = 'r', default_value = "1")]
        replicas: i32,
        /// Container port to expose
        #[arg(long, allow_negative_numbers = true)]
        port: Option<i32>,
        /// Command to run
        #[arg(last = true)]
        command: Vec<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a Service
    #[command(name = "service", alias = "svc")]
    Service {
        #[command(subcommand)]
        subcommand: ServiceCommands,
    },
    /// Create a PriorityClass
    #[command(name = "priorityclass", alias = "pc")]
    PriorityClass {
        /// Name of the PriorityClass
        name: String,
        /// Priority value
        #[arg(long)]
        value: i32,
        /// Whether this is the global default
        #[arg(long)]
        global_default: bool,
        /// Preemption policy (PreemptLowerPriority or Never)
        #[arg(long, default_value = "PreemptLowerPriority")]
        preemption_policy: String,
        /// Description of the PriorityClass
        #[arg(long)]
        description: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a ResourceQuota
    #[command(name = "quota", alias = "resourcequota")]
    Quota {
        /// Name of the ResourceQuota
        name: String,
        /// Hard resource limits (e.g., pods=10,services=5)
        #[arg(long)]
        hard: Option<String>,
        /// Scopes that must all match each object the quota tracks
        #[arg(long)]
        scopes: Option<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a ServiceAccount
    #[command(name = "serviceaccount", alias = "sa")]
    ServiceAccount {
        /// Name of the ServiceAccount
        name: String,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Request a service account token
    #[command(name = "token")]
    Token {
        /// Name of the ServiceAccount
        name: String,
        /// Audiences for the token
        #[arg(long)]
        audience: Vec<String>,
        /// Token lifetime (e.g., 10m, 1h30m)
        #[arg(long, allow_hyphen_values = true)]
        duration: Option<String>,
        /// Kind of object to bind the token to (Pod, Secret, Node)
        #[arg(long)]
        bound_object_kind: Option<String>,
        /// Name of object to bind the token to
        #[arg(long)]
        bound_object_name: Option<String>,
        /// UID of object to bind the token to
        #[arg(long)]
        bound_object_uid: Option<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        /// Print the TokenRequest in this format instead of the token
        #[arg(short = 'o', long)]
        output: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum SecretCommands {
    /// Create a generic secret
    #[command(name = "generic")]
    Generic {
        /// Name of the Secret
        name: String,
        /// Literal key=value pairs
        #[arg(long)]
        from_literal: Vec<String>,
        /// Files to read (key=filepath or filepath)
        #[arg(long, value_delimiter = ',')]
        from_file: Vec<String>,
        /// Secret type
        #[arg(long = "type")]
        secret_type: Option<String>,
        /// Files of key=value lines
        #[arg(long, value_delimiter = ',')]
        from_env_file: Vec<String>,
        /// Append a hash of the data to the name
        #[arg(long)]
        append_hash: bool,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a docker-registry secret
    #[command(name = "docker-registry")]
    DockerRegistry {
        /// Name of the Secret
        name: String,
        /// Docker registry server
        #[arg(long, default_value = "https://index.docker.io/v1/")]
        docker_server: String,
        /// Docker registry username
        #[arg(long)]
        docker_username: Option<String>,
        /// Docker registry password
        #[arg(long)]
        docker_password: Option<String>,
        /// Docker registry email
        #[arg(long)]
        docker_email: Option<String>,
        /// Files to read instead of the credentials (key=filepath or filepath)
        #[arg(long, value_delimiter = ',')]
        from_file: Vec<String>,
        /// Append a hash of the data to the name
        #[arg(long)]
        append_hash: bool,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a TLS secret
    #[command(name = "tls")]
    Tls {
        /// Name of the Secret
        name: String,
        /// Path to PEM encoded public key certificate
        #[arg(long)]
        cert: String,
        /// Path to private key
        #[arg(long)]
        key: String,
        /// Append a hash of the data to the name
        #[arg(long)]
        append_hash: bool,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
}

#[derive(Subcommand)]
pub enum ServiceCommands {
    /// Create a ClusterIP service
    #[command(name = "clusterip")]
    ClusterIP {
        /// Name of the Service
        name: String,
        /// Port mappings (port:targetPort)
        #[arg(long, value_delimiter = ',')]
        tcp: Vec<String>,
        /// Assign your own ClusterIP or set to 'None' for a 'headless'
        /// service (no loadbalancing).
        #[arg(long = "clusterip")]
        cluster_ip: Option<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a NodePort service
    #[command(name = "nodeport")]
    NodePort {
        /// Name of the Service
        name: String,
        /// Port mappings (port:targetPort)
        #[arg(long, value_delimiter = ',')]
        tcp: Vec<String>,
        /// Port on each node, 0 to have one allocated
        #[arg(long, default_value_t = 0)]
        node_port: i32,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create a LoadBalancer service
    #[command(name = "loadbalancer")]
    LoadBalancer {
        /// Name of the Service
        name: String,
        /// Port mappings (port:targetPort)
        #[arg(long, value_delimiter = ',')]
        tcp: Vec<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
    /// Create an ExternalName service
    #[command(name = "externalname")]
    ExternalName {
        /// Name of the Service
        name: String,
        /// External name (DNS name)
        #[arg(long)]
        external_name: String,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        #[command(flatten)]
        flags: CreateFlags,
    },
}

#[derive(Subcommand)]
pub enum AlphaCommands {
    /// Manage kuberc configuration files
    Kuberc {
        #[command(subcommand)]
        command: Option<KubercCommands>,
    },
}

#[derive(Subcommand)]
pub enum KubercCommands {
    /// Display the current kuberc configuration
    View {
        /// Output format. One of: (json, yaml, name, go-template, go-template-file, template, templatefile, jsonpath, jsonpath-as-json, jsonpath-file)
        #[arg(short, long)]
        output: Option<String>,
        /// If true, keep the managedFields when printing objects in JSON or YAML format
        #[arg(long)]
        show_managed_fields: bool,
    },
    /// Set values in the kuberc configuration
    Set(KubercSetArgs),
}

#[derive(clap::Args)]
pub struct KubercSetArgs {
    /// Section to modify: 'defaults' or 'aliases'
    #[arg(long)]
    pub section: String,
    /// Command to configure (e.g., 'get', 'create', 'set env')
    #[arg(long)]
    pub command: String,
    /// Alias name (required for --section=aliases)
    #[arg(long)]
    pub name: Option<String>,
    /// Flag option in the form flag=value (can be specified multiple times)
    #[arg(long, allow_hyphen_values = true)]
    pub option: Vec<String>,
    /// Argument to prepend to the command (can be specified multiple times, for aliases only)
    #[arg(long, allow_hyphen_values = true)]
    pub prependarg: Vec<String>,
    /// Argument to append to the command (can be specified multiple times, for aliases only)
    #[arg(long, allow_hyphen_values = true)]
    pub appendarg: Vec<String>,
    /// Allow overwriting existing entries
    #[arg(long)]
    pub overwrite: bool,
}

#[derive(Subcommand)]
pub enum CertificateCommands {
    /// Approve a certificate signing request
    Approve(crate::commands::certificate::CertificateArgs),
    /// Deny a certificate signing request
    Deny(crate::commands::certificate::CertificateArgs),
}

#[derive(Subcommand)]
pub enum RolloutCommands {
    /// Show rollout status
    Status {
        /// TYPE NAME | TYPE/NAME
        args: Vec<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        /// Filename identifying the resource to get from a server
        #[arg(short = 'f', long = "filename", value_delimiter = ',')]
        filename: Vec<String>,
        /// Process the directory used in -f, --filename recursively
        #[arg(short = 'R', long)]
        recursive: bool,
        /// Process the kustomization directory
        #[arg(short = 'k', long)]
        kustomize: Option<String>,
        /// Watch the status of the rollout until it's done
        #[arg(
            short = 'w',
            long,
            num_args = 0..=1,
            require_equals = true,
            default_value_t = true,
            default_missing_value = "true"
        )]
        watch: bool,
        /// Pin to a specific revision for showing its status. Defaults to 0 (last revision)
        #[arg(long, default_value_t = 0)]
        revision: i64,
        /// The length of time to wait before ending watch, zero means never
        #[arg(long, default_value = "0s")]
        timeout: String,
        /// Selector (label query) to filter on
        #[arg(short = 'l', long)]
        selector: Option<String>,
    },
    /// View rollout history
    History {
        #[command(flatten)]
        resources: RolloutResourceArgs,
        /// See the details, including podTemplate of the revision specified
        #[arg(long, default_value_t = 0)]
        revision: i64,
    },
    /// Rollback to a previous revision
    Undo {
        #[command(flatten)]
        resources: RolloutResourceArgs,
        /// The revision to rollback to. Default to 0 (last revision)
        #[arg(long, default_value_t = 0)]
        to_revision: i64,
        /// Must be "none", "server", or "client"
        #[arg(long, default_value = "none", num_args = 0..=1, require_equals = true, default_missing_value = "unchanged")]
        dry_run: String,
    },
    /// Restart a resource
    Restart {
        #[command(flatten)]
        resources: RolloutResourceArgs,
        /// Name of the manager used to track field ownership
        #[arg(long, default_value = "kubectl-rollout")]
        field_manager: String,
    },
    /// Pause a resource rollout
    Pause {
        #[command(flatten)]
        resources: RolloutResourceArgs,
        /// Name of the manager used to track field ownership
        #[arg(long, default_value = "kubectl-rollout")]
        field_manager: String,
    },
    /// Resume a paused resource
    Resume {
        #[command(flatten)]
        resources: RolloutResourceArgs,
        /// Name of the manager used to track field ownership
        #[arg(long, default_value = "kubectl-rollout")]
        field_manager: String,
    },
}

/// The resource arguments and print flags `rollout history`, `undo`, `restart`,
/// `pause` and `resume` share.
#[derive(clap::Args, Debug, Clone, Default)]
pub struct RolloutResourceArgs {
    /// TYPE NAME | TYPE/NAME
    pub args: Vec<String>,
    /// Namespace
    #[arg(short = 'n', long)]
    pub namespace: Option<String>,
    /// Filename identifying the resource to get from a server
    #[arg(short = 'f', long = "filename", value_delimiter = ',')]
    pub filename: Vec<String>,
    /// Process the directory used in -f, --filename recursively
    #[arg(short = 'R', long)]
    pub recursive: bool,
    /// Process the kustomization directory
    #[arg(short = 'k', long)]
    pub kustomize: Option<String>,
    /// Selector (label query) to filter on
    #[arg(short = 'l', long)]
    pub selector: Option<String>,
    /// Output format: json, yaml, name, jsonpath
    #[arg(short = 'o', long)]
    pub output: Option<String>,
    /// Keep the managedFields when printing objects in JSON or YAML
    #[arg(long)]
    pub show_managed_fields: bool,
}

#[derive(Subcommand)]
pub enum TopCommands {
    /// Display resource usage of nodes
    Node {
        /// Node name (optional)
        name: Option<String>,
        /// Label selector
        #[arg(short = 'l', long)]
        selector: Option<String>,
        /// If non-empty, sort nodes list using specified field. The field can be either 'cpu' or 'memory'.
        #[arg(long)]
        sort_by: Option<String>,
        /// If present, print output without headers.
        #[arg(long)]
        no_headers: bool,
        /// Print node resources based on Capacity instead of Allocatable (default) of the nodes.
        #[arg(long)]
        show_capacity: bool,
        /// Print node resources related to swap memory.
        #[arg(long)]
        show_swap: bool,
        /// Enables using protocol-buffers to access Metrics API.
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        use_protocol_buffers: bool,
    },
    /// Display resource usage of pods
    Pod {
        /// Pod name (optional)
        name: Option<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        /// List pods in all namespaces
        #[arg(short = 'A', long)]
        all_namespaces: bool,
        /// Label selector
        #[arg(short = 'l', long)]
        selector: Option<String>,
        /// If present, print usage of containers within a pod.
        #[arg(long)]
        containers: bool,
        /// Selector (field query) to filter on, supports '=', '==', and '!='.
        #[arg(long)]
        field_selector: Option<String>,
        /// If non-empty, sort pods list using specified field. The field can be either 'cpu' or 'memory'.
        #[arg(long)]
        sort_by: Option<String>,
        /// If present, print output without headers.
        #[arg(long)]
        no_headers: bool,
        /// Print the sum of the resource usage
        #[arg(long)]
        sum: bool,
        /// Print pod resources related to swap memory.
        #[arg(long)]
        show_swap: bool,
        /// Enables using protocol-buffers to access Metrics API.
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        use_protocol_buffers: bool,
    },
}

#[derive(Subcommand)]
pub enum AuthCommands {
    /// Check whether an action is allowed
    CanI {
        /// VERB [TYPE | TYPE/NAME | NONRESOURCEURL]
        args: Vec<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        /// If true, check the specified action in all namespaces.
        #[arg(short = 'A', long)]
        all_namespaces: bool,
        /// If true, suppress output and just return the exit code.
        #[arg(short = 'q', long)]
        quiet: bool,
        /// SubResource such as pod/log or deployment/scale
        #[arg(long, default_value = "")]
        subresource: String,
        /// If true, prints all allowed actions.
        #[arg(long)]
        list: bool,
        /// If true, prints allowed actions without headers
        #[arg(long)]
        no_headers: bool,
    },
    /// Experimental: Check who you are
    Whoami {
        /// Output format (json, yaml)
        #[arg(short = 'o', long)]
        output: Option<String>,
    },
    /// Reconciles rules for RBAC Role, RoleBinding, ClusterRole, and ClusterRoleBinding objects
    Reconcile(crate::commands::auth_reconcile::ReconcileArgs),
}

#[derive(Subcommand)]
pub enum SetCommands {
    /// Update container images in a resource
    Image {
        /// TYPE NAME | TYPE/NAME, then CONTAINER=IMAGE pairs
        args: Vec<String>,
        #[command(flatten)]
        flags: SetFlags,
        #[command(flatten)]
        files: SetFileArgs,
        /// Selector (label query) to filter on
        #[arg(short = 'l', long)]
        selector: Option<String>,
        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,
    },
    /// Update environment variables on a resource
    Env {
        /// TYPE NAME | TYPE/NAME, then KEY=VALUE, KEY- or `-` to read stdin
        args: Vec<String>,
        /// Specify a key-value pair for an environment variable to set into each container
        #[arg(short = 'e', long = "env")]
        env: Vec<String>,
        /// The name of a resource (configmap/NAME or secret/NAME) from which to inject environment variables
        #[arg(long)]
        from: Option<String>,
        /// Prefix to append to variable names
        #[arg(long)]
        prefix: Option<String>,
        /// Comma-separated list of keys to import from specified resource
        #[arg(long, value_delimiter = ',')]
        keys: Vec<String>,
        /// If true, allow environment to be overwritten, otherwise reject updates that overwrite existing environment
        #[arg(
            long,
            num_args = 0..=1,
            require_equals = true,
            default_value_t = true,
            default_missing_value = "true",
            action = clap::ArgAction::Set
        )]
        overwrite: bool,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        /// The names of containers in the selected pod templates to change, `*` wildcards allowed
        #[arg(short = 'c', long, visible_alias = "containers", default_value = "*")]
        container: String,
        /// List environment variables
        #[arg(long)]
        list: bool,
        /// Show the values secret or configmap references resolve to when listing variables
        #[arg(long)]
        resolve: bool,
        /// Filename, directory, or URL to files identifying the resource to update
        #[arg(short = 'f', long = "filename", value_delimiter = ',')]
        filename: Vec<String>,
        /// Process the directory used in -f, --filename recursively
        #[arg(short = 'R', long)]
        recursive: bool,
        /// Process the kustomization directory
        #[arg(short = 'k', long)]
        kustomize: Option<String>,
        /// Selector (label query) to filter on
        #[arg(short = 'l', long)]
        selector: Option<String>,
        /// Select all resources in the namespace of the specified resource types
        #[arg(long)]
        all: bool,
        /// Do not contact the api-server but run locally
        #[arg(long)]
        local: bool,
        /// Must be "none", "server", or "client"
        #[arg(long, default_value = "none", num_args = 0..=1, require_equals = true, default_missing_value = "unchanged")]
        dry_run: String,
        /// Output format: json, yaml, name, jsonpath
        #[arg(short = 'o', long)]
        output: Option<String>,
        /// Keep the managedFields when printing objects in JSON or YAML
        #[arg(long)]
        show_managed_fields: bool,
        /// Name of the manager used to track field ownership
        #[arg(long, default_value = "kubectl-set")]
        field_manager: String,
    },
    /// Update resource requests/limits on a resource
    Resources {
        /// TYPE NAME | TYPE/NAME
        args: Vec<String>,
        #[command(flatten)]
        flags: SetFlags,
        #[command(flatten)]
        files: SetFileArgs,
        /// Selector (label query) to filter on
        #[arg(short = 'l', long)]
        selector: Option<String>,
        /// The names of containers in the selected pod templates to change, `*` wildcards allowed
        #[arg(
            short = 'c',
            long = "containers",
            visible_alias = "container",
            default_value = "*"
        )]
        containers: String,
        /// Resource limits (cpu=200m,memory=512Mi)
        #[arg(long)]
        limits: Option<String>,
        /// Resource requests (cpu=100m,memory=256Mi)
        #[arg(long)]
        requests: Option<String>,
        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,
    },
    /// Set the selector on a resource
    Selector {
        /// TYPE NAME | TYPE/NAME, then the selector (key=value,...)
        args: Vec<String>,
        #[command(flatten)]
        flags: SetFlags,
        /// Process the directory used in -f, --filename recursively
        #[arg(
            short = 'R',
            long,
            num_args = 0..=1,
            require_equals = true,
            default_value_t = true,
            default_missing_value = "true",
            action = clap::ArgAction::Set
        )]
        recursive: bool,
        /// Only update if this is the current resource version
        #[arg(long)]
        resource_version: Option<String>,
        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,
    },
    /// Update ServiceAccountName of a resource
    #[command(name = "serviceaccount", visible_alias = "sa")]
    ServiceAccount {
        /// TYPE NAME | TYPE/NAME, then the service account name
        args: Vec<String>,
        #[command(flatten)]
        flags: SetFlags,
        #[command(flatten)]
        files: SetFileArgs,
        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,
    },
    /// Update User, Group, or ServiceAccount in a RoleBinding/ClusterRoleBinding
    Subject {
        /// TYPE NAME | TYPE/NAME
        args: Vec<String>,
        #[command(flatten)]
        flags: SetFlags,
        #[command(flatten)]
        files: SetFileArgs,
        /// Selector (label query) to filter on
        #[arg(short = 'l', long)]
        selector: Option<String>,
        /// ServiceAccount to add (namespace:name), repeatable
        #[arg(long)]
        serviceaccount: Vec<String>,
        /// User to add, repeatable
        #[arg(long)]
        user: Vec<String>,
        /// Group to add, repeatable
        #[arg(long)]
        group: Vec<String>,
    },
}

/// The flags `set image`, `resources`, `selector`, `serviceaccount` and
/// `subject` share.
#[derive(clap::Args, Debug, Clone)]
pub struct SetFlags {
    /// Namespace
    #[arg(short = 'n', long)]
    pub namespace: Option<String>,
    /// Filename, directory, or URL to files identifying the resource to update
    #[arg(short = 'f', long = "filename", value_delimiter = ',')]
    pub filename: Vec<String>,
    /// Select all resources in the namespace of the specified resource types
    #[arg(long)]
    pub all: bool,
    /// Do not contact the api-server but run locally
    #[arg(long)]
    pub local: bool,
    /// Must be "none", "server", or "client"
    #[arg(long, default_value = "none", num_args = 0..=1, require_equals = true, default_missing_value = "unchanged")]
    pub dry_run: String,
    /// Output format: json, yaml, name, jsonpath
    #[arg(short = 'o', long)]
    pub output: Option<String>,
    /// Keep the managedFields when printing objects in JSON or YAML
    #[arg(long)]
    pub show_managed_fields: bool,
    /// Name of the manager used to track field ownership
    #[arg(long, default_value = "kubectl-set")]
    pub field_manager: String,
}

impl Default for SetFlags {
    fn default() -> Self {
        Self {
            namespace: None,
            filename: Vec::new(),
            all: false,
            local: false,
            dry_run: "none".into(),
            output: None,
            show_managed_fields: false,
            field_manager: "kubectl-set".into(),
        }
    }
}

/// `-R` and `-k` of `AddFilenameOptionFlags`.
#[derive(clap::Args, Debug, Clone, Default)]
pub struct SetFileArgs {
    /// Process the directory used in -f, --filename recursively
    #[arg(short = 'R', long)]
    pub recursive: bool,
    /// Process the kustomization directory
    #[arg(short = 'k', long)]
    pub kustomize: Option<String>,
}

impl SetCommands {
    /// `--record`, on the subcommands that have `RecordFlags` upstream.
    pub fn record(&self) -> Option<bool> {
        match self {
            Self::Image { record, .. }
            | Self::Resources { record, .. }
            | Self::Selector { record, .. }
            | Self::ServiceAccount { record, .. } => *record,
            Self::Env { .. } | Self::Subject { .. } => None,
        }
    }
}

#[derive(Subcommand)]
#[allow(clippy::enum_variant_names)]
pub enum ApplyCommands {
    /// Edit the latest last-applied-configuration annotation of a resource
    EditLastApplied {
        /// RESOURCE/NAME
        args: Vec<String>,
        /// Filename, directory, or URL to files to use to edit the resource
        #[arg(short = 'f', long = "filename", value_delimiter = ',')]
        filename: Vec<String>,
        /// Process the directory used in -f recursively
        #[arg(short = 'R', long)]
        recursive: bool,
        /// Process the kustomization directory
        #[arg(short = 'k', long)]
        kustomize: Option<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        /// Output format: json, yaml or kyaml
        #[arg(short = 'o', long)]
        output: Option<String>,
        /// If true, keep the managedFields when printing objects in JSON or YAML format.
        #[arg(long)]
        show_managed_fields: bool,
        /// Defaults to the line ending native to your platform.
        #[arg(long, default_value_t = cfg!(windows), num_args = 0..=1, default_missing_value = "true", require_equals = true)]
        windows_line_endings: bool,
        /// Name of the manager used to track field ownership.
        #[arg(long, default_value = "kubectl-client-side-apply")]
        field_manager: String,
        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,
        /// Validation directive: strict (or true), warn, ignore (or false)
        #[arg(long, num_args = 0..=1, default_missing_value = "strict")]
        validate: Option<String>,
    },
    /// Set the last-applied-configuration annotation on a resource to match the contents of a file
    SetLastApplied {
        /// Filename, directory, or URL to files that contains the
        /// last-applied-configuration annotations
        #[arg(short = 'f', long = "filename", required = true, num_args = 1..)]
        filename: Vec<String>,
        /// Process the directory used in -f recursively
        #[arg(short = 'R', long)]
        recursive: bool,
        /// Output format: json, yaml or name
        #[arg(short = 'o', long)]
        output: Option<String>,
        /// Will create 'last-applied-configuration' annotations if current
        /// objects doesn't have one
        #[arg(long)]
        create_annotation: bool,
        /// Must be "none", "server", or "client".
        #[arg(long = "dry-run", num_args = 0..=1, default_missing_value = "unchanged", require_equals = true)]
        dry_run: Option<String>,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
    },
    /// View the latest last-applied-configuration annotation of a resource
    ViewLastApplied {
        /// (TYPE [NAME | -l label] | TYPE/NAME)
        args: Vec<String>,
        /// Filename, directory, or URL to files that contains the
        /// last-applied-configuration annotations
        #[arg(short = 'f', long = "filename", value_delimiter = ',')]
        filename: Vec<String>,
        /// Process the directory used in -f recursively
        #[arg(short = 'R', long)]
        recursive: bool,
        /// Process the kustomization directory
        #[arg(short = 'k', long)]
        kustomize: Option<String>,
        /// Selector (label query) to filter on
        #[arg(short = 'l', long)]
        selector: Option<String>,
        /// Select all resources in the namespace of the specified resource types
        #[arg(long)]
        all: bool,
        /// Namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
        /// Output format. Must be one of (yaml, json)
        #[arg(short = 'o', long, default_value = "yaml")]
        output: String,
    },
}

#[derive(Subcommand)]
pub enum PluginCommands {
    /// List all available plugin files on a user's PATH
    List {
        /// If true, display only the binary name of each plugin, rather than its full path
        #[arg(long)]
        name_only: bool,
    },
}

#[derive(Subcommand)]
pub enum ConfigCommands {
    /// Display current context
    CurrentContext {},
    /// Display merged kubeconfig
    View {
        /// Minify output
        #[arg(long)]
        minify: bool,
        /// Flatten output
        #[arg(long)]
        flatten: bool,
        /// Display raw byte data and sensitive data
        #[arg(long)]
        raw: bool,
        /// Merge the full hierarchy of kubeconfig files (default: true, false
        /// with --kubeconfig)
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        merge: Option<bool>,
        /// Output format: yaml, json, jsonpath
        #[arg(short = 'o', long)]
        output: Option<String>,
    },
    /// Set a context
    #[command(alias = "use")]
    UseContext {
        /// Context name
        name: String,
    },
    /// Get contexts
    GetContexts {
        /// Contexts to show (all when none are given)
        names: Vec<String>,
        /// Output format. One of: (name)
        #[arg(short = 'o', long)]
        output: Option<String>,
        /// Don't print headers
        #[arg(long)]
        no_headers: bool,
    },
    /// Get clusters
    GetClusters {},
    /// Get users defined in kubeconfig
    GetUsers {},
    /// Set a property in kubeconfig
    Set {
        /// Property path
        property: String,
        /// Value
        value: String,
        /// Write a []byte value as given instead of base64 decoding it
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        set_raw_bytes: Option<bool>,
    },
    /// Unset a property in kubeconfig
    Unset {
        /// Property path
        property: String,
    },
    /// Delete a cluster from kubeconfig
    DeleteCluster {
        /// Cluster name to delete
        name: String,
    },
    /// Delete a context from kubeconfig
    DeleteContext {
        /// Context name to delete
        name: String,
    },
    /// Delete a user from kubeconfig
    DeleteUser {
        /// User name to delete
        name: String,
    },
    /// Rename a context in kubeconfig
    RenameContext {
        /// Current context name
        old_name: String,
        /// New context name
        new_name: String,
    },
    /// Set cluster info in kubeconfig
    SetCluster {
        /// Cluster name
        name: String,
        /// Server URL
        #[arg(long)]
        server: Option<String>,
        /// Path to certificate authority file
        #[arg(long)]
        certificate_authority: Option<String>,
        /// Base64-encoded certificate authority data
        #[arg(long)]
        certificate_authority_data: Option<String>,
        /// Skip TLS verification
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        insecure_skip_tls_verify: Option<bool>,
        /// Server name to use for server certificate validation
        #[arg(long)]
        tls_server_name: Option<String>,
        /// Embed the --certificate-authority file in the kubeconfig
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        embed_certs: Option<bool>,
        /// Proxy URL for the cluster
        #[arg(long)]
        proxy_url: Option<String>,
    },
    /// Set context info in kubeconfig
    SetContext {
        /// Context name
        name: Option<String>,
        /// Modify the current context
        #[arg(long)]
        current: bool,
        /// Cluster name
        #[arg(long)]
        cluster: Option<String>,
        /// User name
        #[arg(long)]
        user: Option<String>,
        /// Default namespace
        #[arg(short = 'n', long)]
        namespace: Option<String>,
    },
    /// Set user credentials in kubeconfig
    SetCredentials(Box<crate::commands::config_credentials::SetCredentialsArgs>),
}
