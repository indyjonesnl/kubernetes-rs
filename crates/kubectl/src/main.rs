// mimalloc as the global allocator (off by default; `--features mimalloc`).
// Required for the musl static builds — musl's default allocator is ~10x
// slower under multi-threaded lock contention — and lowers idle RSS (#1041).
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL_ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod sigpipe;

use kubernetes_rs_kubectl::record::{parse_command_arguments, Recorder};
use kubernetes_rs_kubectl::{commands, log_flags, types};

use anyhow::Result;
use clap::{FromArgMatches, Parser, Subcommand};
use kubernetes_rs_kubectl::config_flags::{
    build_api_client, loading_rules_for, resolve, ConfigFlags,
};
use types::{
    AlphaCommands, ApplyCommands, AuthCommands, CertificateCommands, ConfigCommands,
    CreateCommands, PluginCommands, RolloutCommands, SetCommands, TopCommands,
};

#[derive(Parser)]
#[command(name = "kubectl", disable_help_subcommand = true)]
#[command(about = "kubernetes-rs kubectl - Command line tool for kubernetes-rs")]
struct Cli {
    #[command(flatten)]
    config_flags: ConfigFlags,

    /// Treat warnings received from the server as errors and exit with a non-zero exit code
    #[arg(long, global = true)]
    warnings_as_errors: bool,

    /// Require server version to match client version
    #[arg(long, global = true)]
    match_server_version: bool,

    /// number for the log level verbosity
    #[arg(
        short = 'v',
        long = "v",
        global = true,
        default_value_t = 0,
        value_name = "Level"
    )]
    verbosity: i32,

    /// comma-separated list of pattern=N settings for file-filtered logging (only works for the default text log format)
    #[arg(
        long,
        global = true,
        value_name = "pattern=N,...",
        value_parser = log_flags::parse_vmodule,
        action = clap::ArgAction::Append
    )]
    vmodule: Vec<log_flags::VModule>,

    /// Maximum number of seconds between log flushes
    // Accepted and checked only: every log line is flushed as it is written.
    #[arg(
        long,
        global = true,
        default_value = "5s",
        value_name = "duration",
        value_parser = kubernetes_rs_common::go_duration::parse_go_duration
    )]
    log_flush_frequency: Vec<i64>,

    /// If true, ignore any errors in templates when a field or map key is
    /// missing in the template. Only applies to golang and jsonpath output
    /// formats.
    #[arg(
        long,
        global = true,
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        require_equals = true,
        default_value_t = true,
        default_missing_value = "true"
    )]
    allow_missing_template_keys: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum ClusterInfoCommands {
    /// Dump relevant information for debugging and diagnosis
    Dump {
        /// Output format: json, yaml, name, jsonpath
        #[arg(short = 'o', long)]
        output: Option<String>,

        /// Where to output the files. If empty or '-' uses stdout, otherwise
        /// creates a directory hierarchy in that directory
        #[arg(long, default_value = "")]
        output_directory: String,

        /// A comma separated list of namespaces to dump.
        #[arg(long, value_delimiter = ',')]
        namespaces: Vec<String>,

        /// If true, dump all namespaces. If true, --namespaces is ignored.
        #[arg(short = 'A', long)]
        all_namespaces: bool,

        /// If true, keep the managedFields when printing objects in JSON or YAML format.
        #[arg(long)]
        show_managed_fields: bool,

        /// The length of time to wait until at least one pod is running
        #[arg(long, default_value = "20s")]
        pod_running_timeout: String,
    },
}

#[derive(Subcommand)]
enum Commands {
    /// Get resources
    Get {
        /// Resource type (pod, service, deployment, node, namespace)
        #[arg(required_unless_present_any = ["raw", "filename", "kustomize"])]
        resource_type: Option<String>,

        /// Resource names (TYPE NAME...; TYPE/NAME arguments are accepted too)
        names: Vec<String>,

        /// Namespace (for namespaced resources)
        #[arg(skip)]
        namespace: Option<String>,

        /// List resources in all namespaces
        #[arg(short = 'A', long)]
        all_namespaces: bool,

        /// Output format (json, yaml, wide, name, custom-columns, jsonpath, go-template)
        #[arg(short = 'o', long)]
        output: Option<String>,

        /// Don't print headers (for table output)
        #[arg(long)]
        no_headers: bool,

        /// Label selector to filter on
        #[arg(short = 'l', long)]
        selector: Option<String>,

        /// Field selector to filter on
        #[arg(long)]
        field_selector: Option<String>,

        /// Watch for changes
        #[arg(short = 'w', long)]
        watch: bool,

        /// Show resource details in additional columns (wider output)
        #[arg(long)]
        show_labels: bool,

        /// Sort output by JSONPath expression (e.g. .metadata.name, .status.startTime)
        #[arg(long)]
        sort_by: Option<String>,

        /// Accepts a comma separated list of labels that are going to be
        /// presented as columns. Names are case-sensitive. You can also use
        /// multiple flag options like -L label1 -L label2...
        #[arg(short = 'L', long = "label-columns", value_delimiter = ',')]
        label_columns: Vec<String>,

        /// If present, list the resource type for the requested object(s).
        #[arg(long)]
        show_kind: bool,

        /// If the requested object does not exist the command will return exit code 0
        #[arg(long = "ignore-not-found")]
        ignore_not_found: bool,

        /// Return large lists in chunks rather than listing all resources at
        /// once. Pass 0 to disable. This flag is beta and may change in the
        /// future.
        #[arg(long, default_value_t = 500)]
        chunk_size: i64,

        /// Watch for changes to the requested object(s), without listing
        /// them first.
        #[arg(long)]
        watch_only: bool,

        /// Output watch event objects when --watch or --watch-only is used.
        /// Existing objects are output as initial ADDED events.
        #[arg(long)]
        output_watch_events: bool,

        /// If true, keep the managedFields when printing objects in JSON or
        /// YAML format.
        #[arg(long)]
        show_managed_fields: bool,

        /// Template string or path to template file to use when
        /// -o=go-template, -o=go-template-file. The template format is golang
        /// templates.
        #[arg(long)]
        template: Option<String>,

        /// Filename, directory, or URL to files identifying the resource to
        /// get from the server.
        #[arg(short = 'f', long = "filename", value_delimiter = ',')]
        filename: Vec<String>,

        /// Process the directory used in -f, --filename recursively
        #[arg(short = 'R', long)]
        recursive: bool,

        /// Process the kustomization directory. This flag can't be used
        /// together with -f or -R.
        #[arg(short = 'k', long)]
        kustomize: Option<String>,

        /// Raw URI to request from the server. Uses the transport specified by
        /// the kubeconfig file.
        #[arg(long)]
        raw: Option<String>,

        /// If specified, gets the subresource of the requested object.
        #[arg(long)]
        subresource: Option<String>,
    },

    /// Create a resource from a file or using subcommands
    Create {
        /// Filename, directory, or URL to files to use to create the resource
        #[arg(short = 'f', long = "filename", alias = "file", value_delimiter = ',')]
        file: Vec<String>,

        /// Process the directory used in -f, --filename recursively
        #[arg(short = 'R', long)]
        recursive: bool,

        /// Process the kustomization directory
        #[arg(short = 'k', long)]
        kustomize: Option<String>,

        /// Selector (label query) to filter on
        #[arg(short = 'l', long)]
        selector: Option<String>,

        /// --dry-run, -o, --save-config, --validate and --field-manager
        #[command(flatten)]
        flags: Box<types::CreateFlags>,

        /// Edit the API resource before creating
        #[arg(long, num_args = 0..=1, require_equals = true, default_value_t = false, default_missing_value = "true", action = clap::ArgAction::Set)]
        edit: bool,

        /// Only relevant if --edit=true. Defaults to the line ending native to
        /// your platform.
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        windows_line_endings: Option<bool>,

        /// Raw URI to POST to the server.  Uses the transport specified by the
        /// kubeconfig file.
        #[arg(long)]
        raw: Option<String>,

        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,

        /// Namespace for the resource
        #[arg(skip)]
        namespace: Option<String>,

        /// Subcommand for specific resource creation
        #[command(subcommand)]
        subcommand: Option<CreateCommands>,

        /// Inline resource type and name (e.g., kubectl create namespace foo)
        // No `allow_hyphen_values`: with it clap takes an attached shorthand
        // value (`-oname`) for a positional.
        #[arg(trailing_var_arg = true)]
        args: Vec<String>,
    },

    /// Delete a resource
    Delete {
        /// Resource type (TYPE, TYPE/NAME or TYPE1,TYPE2)
        resource_type: Option<String>,

        /// Resource name(s)
        names: Vec<String>,

        /// Filename, directory, or URL to files containing the resource to delete
        #[arg(short = 'f', long = "filename", alias = "file", value_delimiter = ',')]
        filename: Vec<String>,

        /// Process the directory used in -f, --filename recursively
        #[arg(short = 'R', long)]
        recursive: bool,

        /// Process a kustomization directory
        #[arg(short = 'k', long)]
        kustomize: Option<String>,

        /// Delete only when the user confirms
        #[arg(short = 'i', long)]
        interactive: bool,

        /// Raw URI to DELETE to the server
        #[arg(long)]
        raw: Option<String>,

        /// Namespace (for namespaced resources)
        #[arg(skip)]
        namespace: Option<String>,

        /// Label selector to filter resources to delete
        #[arg(short = 'l', long)]
        selector: Option<String>,

        /// Selector (field query) to filter on
        #[arg(long)]
        field_selector: Option<String>,

        /// Delete all resources of the specified type
        #[arg(long)]
        all: bool,

        /// If present, delete the requested resource(s) across all namespaces
        #[arg(short = 'A', long = "all-namespaces")]
        all_namespaces: bool,

        /// Treat "resource not found" as a successful delete. Defaults to "true" when --all, -l or --field-selector is specified
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        ignore_not_found: Option<bool>,

        /// Immediate shutdown (--grace-period=1)
        #[arg(long)]
        now: bool,

        /// Force deletion (grace-period=0 + cascade=Background)
        #[arg(long)]
        force: bool,

        /// Grace period in seconds before forceful termination
        #[arg(long, allow_hyphen_values = true)]
        grace_period: Option<i64>,

        /// Cascade strategy: background, foreground, or orphan
        #[arg(long, default_value = "background")]
        cascade: String,

        /// Must be "none", "server", or "client"
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "unchanged")]
        dry_run: Option<String>,

        /// If true, wait for resources to be gone before returning
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true", default_value_t = true)]
        wait: bool,

        /// The length of time to wait before giving up on a delete, zero means determine a timeout from the size of the object
        #[arg(long, default_value = "0s")]
        timeout: String,

        /// Output format (only 'name' is supported: prints resource/name)
        #[arg(short = 'o', long)]
        output: Option<String>,
    },

    /// Apply a configuration to a resource
    Apply {
        /// Path to YAML/JSON file(s) or directory. Can be specified multiple times.
        #[arg(short = 'f', long = "filename", num_args = 1..)]
        file: Vec<String>,

        /// Process a kustomization directory. This flag can't be used
        /// together with -f or -R.
        #[arg(short = 'k', long = "kustomize")]
        kustomize: Option<String>,

        /// Namespace for the resource
        #[arg(skip)]
        namespace: Option<String>,

        /// Perform a dry run
        #[arg(long)]
        dry_run: Option<String>,

        /// Use server-side apply
        #[arg(long)]
        server_side: bool,

        /// If true, immediately remove resources from API and bypass graceful deletion, then recreate them (client-side apply)
        #[arg(long)]
        force: bool,

        /// Must be "background", "orphan", or "foreground": how --force and
        /// --prune cascade to dependents
        #[arg(long, default_value = "background", num_args = 0..=1, require_equals = true, default_missing_value = "background")]
        cascade: String,

        /// Seconds given to the resources --force and --prune delete to
        /// terminate. Ignored if negative.
        #[arg(long, default_value_t = -1, allow_hyphen_values = true)]
        grace_period: i64,

        /// The length of time to wait for the delete of --force
        #[arg(long, default_value = "0s")]
        timeout: String,

        /// Accepted for the shared delete flags; apply does not read it
        #[arg(long, default_value_t = false, num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
        wait: bool,

        /// Resolve conflicts between the modified and live configuration with
        /// the values of the modified one
        #[arg(long, default_value_t = true, num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
        overwrite: bool,

        /// Use OpenAPI to calculate the patch; otherwise the built-in types
        #[arg(long, default_value_t = true, num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
        openapi_patch: bool,

        /// If true, server-side apply will force the changes against conflicts
        #[arg(long = "force-conflicts")]
        force_conflicts: bool,

        /// Selector (label query) to filter on.
        #[arg(short = 'l', long)]
        selector: Option<String>,

        /// Select all resources in the namespace of the specified resource types.
        #[arg(long)]
        all: bool,

        /// Delete resource objects that do not appear in the configs and are created by apply or create --save-config. Should be used with either -l or --all.
        #[arg(long)]
        prune: bool,

        /// Overwrite the default allowlist with <group/version/kind> for --prune
        #[arg(long, value_delimiter = ',')]
        prune_allowlist: Vec<String>,

        /// Process the directory used in -f recursively
        #[arg(short = 'R', long)]
        recursive: bool,

        /// Name of the manager used to track field ownership [default: kubectl with
        /// --server-side, else kubectl-client-side-apply]
        #[arg(long)]
        field_manager: Option<String>,

        /// If specified, apply will operate on the subresource of the requested
        /// object. Only allowed when using --server-side
        #[arg(long)]
        subresource: Option<String>,

        /// Output format: json, yaml, or name
        #[arg(short = 'o', long)]
        output: Option<String>,

        /// Validation mode: true, false, strict, warn, ignore
        #[arg(long)]
        validate: Option<String>,

        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,

        /// Apply subcommands
        #[command(subcommand)]
        subcommand: Option<ApplyCommands>,
    },

    /// Replace a resource by file name or stdin
    Replace {
        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,

        /// The files that contain the configurations to replace (use - for stdin)
        #[arg(short = 'f', long = "filename", alias = "file")]
        file: Vec<String>,

        /// Process the directory used in -f recursively
        #[arg(short = 'R', long)]
        recursive: bool,

        /// Process a kustomization directory (cannot be used with -f or -R)
        #[arg(short = 'k', long)]
        kustomize: Option<String>,

        /// Output format: json, yaml, kyaml, name, jsonpath, go-template
        #[arg(short = 'o', long)]
        output: Option<String>,

        /// Keep managedFields when printing objects in JSON or YAML format
        #[arg(long)]
        show_managed_fields: bool,

        /// Replace this subresource of the object
        #[arg(long, default_value = "")]
        subresource: String,

        /// Namespace for the resource
        #[arg(skip)]
        namespace: Option<String>,

        /// Must be "none", "server", or "client"
        #[arg(long = "dry-run", default_value = "none")]
        dry_run: String,

        /// If true, immediately remove resources from API and bypass graceful deletion, then recreate them
        #[arg(long)]
        force: bool,

        /// The length of time to wait before giving up on a delete with --force (0 = 5 minutes)
        #[arg(long)]
        timeout: Option<String>,

        /// Period of time in seconds given to the resource to terminate
        /// gracefully. Ignored if negative. Set to 1 for immediate shutdown.
        /// Can only be set to 0 when --force is true (force deletion)
        #[arg(long, default_value_t = -1, allow_hyphen_values = true)]
        grace_period: i64,

        /// Must be "background", "orphan", or "foreground"
        #[arg(long, default_value = "background", num_args = 0..=1, require_equals = true, default_missing_value = "background")]
        cascade: String,

        /// If true, wait for resources to be gone before returning
        #[arg(long, default_value_t = false, num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
        wait: bool,

        /// Raw URI to PUT to the server
        #[arg(long)]
        raw: Option<String>,

        /// If true, the configuration of current object will be saved in its
        /// annotation. Otherwise, the annotation will be unchanged.
        #[arg(long)]
        save_config: bool,

        /// Name of the manager used to track field ownership.
        #[arg(long, default_value = "kubectl-replace")]
        field_manager: String,

        /// Validation mode: true, false, strict, warn, ignore
        #[arg(long, default_value = "strict", num_args = 0..=1, require_equals = false, default_missing_value = "strict")]
        validate: String,
    },

    /// Run a particular image on the cluster
    Run {
        /// Name for the pod
        name: String,

        /// Container image to run
        #[arg(long, default_value = "")]
        image: String,

        /// Container port to expose
        #[arg(long)]
        port: Option<u16>,

        /// Environment variables (KEY=VALUE)
        #[arg(long = "env")]
        env: Vec<String>,

        /// Labels to apply (key=value,key=value)
        #[arg(short = 'l', long)]
        labels: Option<String>,

        /// Restart policy (Always, OnFailure, Never). Defaults to OnFailure
        /// with -i/--stdin, else Always.
        #[arg(long, default_value = "")]
        restart: String,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,

        /// If true, use extra arguments as command instead of args
        #[arg(long)]
        command: bool,

        /// Perform a dry run (client or server)
        #[arg(long)]
        dry_run: Option<String>,

        /// Annotations to apply to the pod.
        #[arg(long = "annotations", action = clap::ArgAction::Append)]
        annotations: Vec<String>,

        /// The image pull policy for the container.
        #[arg(long = "image-pull-policy", default_value = "")]
        image_pull_policy: String,

        /// If true, run the container in privileged mode.
        #[arg(long)]
        privileged: bool,

        /// An inline JSON override for the generated object. If this is non-empty, it is used to override the generated object. Requires that the object supply a valid apiVersion field.
        #[arg(long, default_value = "")]
        overrides: String,

        /// The method used to override the generated object: json, merge, or strategic.
        #[arg(long, default_value = "merge")]
        override_type: String,

        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,

        /// Keep stdin open on the container in the pod, even if nothing is attached.
        #[arg(short = 'i', long)]
        stdin: bool,

        /// Allocate a TTY for the container in the pod.
        #[arg(short = 't', long)]
        tty: bool,

        /// If true, wait for the Pod to start running, and then attach to the Pod. Default false, unless -i/--stdin is set.
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        attach: Option<bool>,

        /// If the pod is started in interactive mode or with stdin, leave stdin open after the first attach completes.
        #[arg(long)]
        leave_stdin_open: bool,

        /// If true, delete the pod after it exits. Only valid when attaching to the container.
        #[arg(long)]
        rm: bool,

        /// If true, create a ClusterIP service associated with the pod. Requires --port.
        #[arg(long)]
        expose: bool,

        /// If true, suppress prompt messages.
        #[arg(short = 'q', long)]
        quiet: bool,

        /// The length of time to wait until at least one pod is running.
        #[arg(long = "pod-running-timeout", default_value = "1m0s")]
        pod_running_timeout: String,

        /// Extra arguments (command or args for the container)
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        extra_args: Vec<String>,
    },

    /// Describe a resource
    Describe {
        /// TYPE [NAME_PREFIX... | -l label] | TYPE/NAME
        resources: Vec<String>,

        /// Namespace (for namespaced resources)
        #[arg(skip)]
        namespace: Option<String>,

        /// Label selector to filter resources
        #[arg(short = 'l', long)]
        selector: Option<String>,

        /// List resources in all namespaces
        #[arg(short = 'A', long)]
        all_namespaces: bool,

        /// If true, display events related to the described object
        #[arg(
            long,
            action = clap::ArgAction::Set,
            num_args = 0..=1,
            require_equals = true,
            default_value_t = true,
            default_missing_value = "true"
        )]
        show_events: bool,

        /// Return large lists in chunks rather than all at once; 0 disables
        #[arg(long, default_value_t = 500)]
        chunk_size: i64,

        /// Filename, directory, or URL to files containing the resource to
        /// describe
        #[arg(short = 'f', long = "filename", value_delimiter = ',')]
        filename: Vec<String>,

        /// Process the directory used in -f, --filename recursively
        #[arg(short = 'R', long)]
        recursive: bool,

        /// Process a kustomization directory; not usable with -f or -R
        #[arg(short = 'k', long)]
        kustomize: Option<String>,
    },

    /// Get logs from a pod
    Logs {
        /// [POD | TYPE/NAME] [CONTAINER]
        resources: Vec<String>,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,

        /// Print the logs of this container
        #[arg(short = 'c', long)]
        container: Option<String>,

        /// Specify if the logs should be streamed
        #[arg(short = 'f', long)]
        follow: bool,

        /// Lines of recent log file to display. Defaults to -1 with no selector, showing all log lines otherwise 10, if a selector is provided
        #[arg(long, allow_hyphen_values = true)]
        tail: Option<i64>,

        /// Include timestamps on each line in the log output
        #[arg(long)]
        timestamps: bool,

        /// Only return logs after a specific date (RFC3339)
        #[arg(long)]
        since_time: Option<String>,

        /// Only return logs newer than a relative duration like 5s, 2m, or 3h
        #[arg(long)]
        since: Option<String>,

        /// Print the logs for the previous instance of the container in a pod if it exists
        #[arg(short = 'p', long)]
        previous: bool,

        /// Selector (label query) to filter on
        #[arg(short = 'l', long)]
        selector: Option<String>,

        /// Get all containers' logs in the pod(s)
        #[arg(long)]
        all_containers: bool,

        /// Get logs from all pod(s). Sets prefix to true
        #[arg(long)]
        all_pods: bool,

        /// Prefix each log line with the log source (pod name and container name)
        #[arg(long)]
        prefix: bool,

        /// Maximum bytes of logs to return. Defaults to no limit
        #[arg(long, default_value_t = 0)]
        limit_bytes: i64,

        /// If watching / following pod logs, allow for any errors that occur to be non-fatal
        #[arg(long)]
        ignore_errors: bool,

        /// Specify maximum number of concurrent logs to follow when using by a selector
        #[arg(long, default_value_t = 5)]
        max_log_requests: usize,

        /// The length of time (like 5s, 2m, or 3h, higher than zero) to wait until at least one pod is running
        #[arg(long = "pod-running-timeout", default_value = "20s")]
        pod_running_timeout: String,

        /// Skip verifying the identity of the kubelet that logs are requested from
        #[arg(long)]
        insecure_skip_tls_verify_backend: bool,
    },

    /// Execute a command in a container
    Exec {
        /// Pod name, or TYPE/NAME (deployment, replicaset, statefulset, daemonset, job, service, ...)
        pod_name: Option<String>,

        /// Filename to use to exec into the resource
        #[arg(short = 'f', long = "filename")]
        filename: Vec<String>,

        /// The length of time (like 5s, 2m, or 3h, higher than zero) to wait until at least one pod is running
        #[arg(long = "pod-running-timeout", default_value = commands::exec::DEFAULT_POD_EXEC_TIMEOUT)]
        pod_running_timeout: String,

        /// Only print output from the remote session
        #[arg(short = 'q', long)]
        quiet: bool,

        /// Container name (optional, for multi-container pods)
        #[arg(short = 'c', long)]
        container: Option<String>,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,

        /// Allocate a TTY
        #[arg(short = 't', long)]
        tty: bool,

        /// Pass stdin to the container
        #[arg(short = 'i', long)]
        stdin: bool,

        /// Command to execute (after `--`)
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },

    /// Forward one or more local ports to a pod
    PortForward {
        /// Pod name, or TYPE/NAME
        pod_name: Option<String>,

        /// Port mappings (e.g., 8080:80 or 8080)
        ports: Vec<String>,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,

        /// Addresses to listen on (comma separated). Only accepts IP
        /// addresses or localhost, which binds both 127.0.0.1 and ::1
        #[arg(long, default_value = "localhost", value_delimiter = ',')]
        address: Vec<String>,

        /// The length of time (like 5s, 2m, or 3h, higher than zero) to wait
        /// until at least one pod is running
        #[arg(long, default_value = "1m", value_parser = commands::drain::parse_go_duration)]
        pod_running_timeout: std::time::Duration,
    },

    /// Copy files to/from containers
    Cp {
        /// Source (pod:path or local path)
        source: String,

        /// Destination (pod:path or local path)
        destination: String,

        /// Container name
        #[arg(short = 'c', long)]
        container: Option<String>,

        /// The copied file/directory's ownership and permissions will not be preserved in the container
        #[arg(long = "no-preserve")]
        no_preserve: bool,

        /// Set number of retries to complete a copy operation from a container. Specify 0 to
        /// disable or any negative value for infinite retrying
        #[arg(long, default_value_t = 0, allow_negative_numbers = true)]
        retries: i64,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,
    },

    /// Edit a resource
    Edit {
        /// TYPE NAME..., or TYPE/NAME...
        args: Vec<String>,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,

        /// Filename, directory, or URL to files to use to edit the resource
        #[arg(short = 'f', long = "filename", value_delimiter = ',')]
        filename: Vec<String>,

        /// Process the directory used in -f, --filename recursively
        #[arg(short = 'R', long)]
        recursive: bool,

        /// Process the kustomization directory
        #[arg(short = 'k', long)]
        kustomize: Option<String>,

        /// Output format: json, yaml or kyaml
        #[arg(short = 'o', long)]
        output: Option<String>,

        /// If true, keep the managedFields when printing objects in JSON or YAML format.
        #[arg(long)]
        show_managed_fields: bool,

        /// Output the patch if the resource is edited.
        #[arg(long)]
        output_patch: bool,

        /// Name of the manager used to track field ownership.
        #[arg(long, default_value = "kubectl-edit")]
        field_manager: String,

        /// Defaults to the line ending native to your platform.
        #[arg(long, default_value_t = cfg!(windows), num_args = 0..=1, default_missing_value = "true", require_equals = true)]
        windows_line_endings: bool,

        /// If specified, edit will operate on the subresource of the
        /// requested object.
        #[arg(long)]
        subresource: Option<String>,

        /// Validation directive: strict (or true), warn, ignore (or false)
        #[arg(long, num_args = 0..=1, default_missing_value = "strict")]
        validate: Option<String>,

        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,
        /// If true, the configuration of current object will be saved in its
        /// annotation
        #[arg(long)]
        save_config: bool,
    },

    /// Update fields of a resource
    Patch {
        /// TYPE NAME, or TYPE/NAME
        args: Vec<String>,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,

        /// The patch to be applied to the resource JSON file.
        #[arg(short = 'p', long)]
        patch: Option<String>,

        /// A file containing a patch to be applied to the resource.
        #[arg(long)]
        patch_file: Option<String>,

        /// The type of patch being provided; one of [json merge strategic]
        #[arg(long = "type", default_value = "strategic")]
        patch_type: String,

        /// Must be "none", "server", or "client"
        #[arg(long, default_value = "none", num_args = 0..=1, require_equals = true, default_missing_value = "unchanged")]
        dry_run: String,

        /// Filename, directory, or URL to files identifying the resource to update
        #[arg(short = 'f', long = "filename", value_delimiter = ',')]
        filename: Vec<String>,

        /// Process the directory used in -f, --filename recursively
        #[arg(short = 'R', long)]
        recursive: bool,

        /// Process the kustomization directory
        #[arg(short = 'k', long)]
        kustomize: Option<String>,

        /// If true, patch will operate on the content of the file, not the server-side resource.
        #[arg(long)]
        local: bool,

        /// Output format: json, yaml, name, jsonpath
        #[arg(short = 'o', long)]
        output: Option<String>,

        /// If true, keep the managedFields when printing objects in JSON or YAML format.
        #[arg(long)]
        show_managed_fields: bool,

        /// Name of the manager used to track field ownership.
        #[arg(long, default_value = "kubectl-patch")]
        field_manager: String,

        /// If specified, patch will operate on the subresource of the requested object.
        #[arg(long)]
        subresource: Option<String>,

        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,
    },

    /// Scale a resource
    Scale {
        /// TYPE NAME, or TYPE/NAME
        args: Vec<String>,

        /// The new desired number of replicas. Required
        #[arg(long)]
        replicas: i32,

        /// Precondition for current size. -1 (default) for no condition
        #[arg(long, default_value_t = -1, allow_hyphen_values = true)]
        current_replicas: i32,

        /// Precondition for resource version
        #[arg(long, default_value = "")]
        resource_version: String,

        /// Select all resources in the namespace of the specified resource types
        #[arg(long)]
        all: bool,

        /// Selector (label query) to filter on
        #[arg(short = 'l', long)]
        selector: Option<String>,

        /// The length of time to wait before giving up on a scale operation, zero means don't wait
        #[arg(long, default_value = "0s")]
        timeout: String,

        /// Must be "none", "server", or "client"
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "client")]
        dry_run: Option<String>,

        /// Filename, directory, or URL to files identifying the resource to set a new size
        #[arg(short = 'f', long = "filename", value_delimiter = ',')]
        filename: Vec<String>,

        /// Process the directory used in -f, --filename recursively
        #[arg(short = 'R', long)]
        recursive: bool,

        /// Process the kustomization directory
        #[arg(short = 'k', long)]
        kustomize: Option<String>,

        /// Output format. One of: json|yaml|name|jsonpath=...
        #[arg(short = 'o', long)]
        output: Option<String>,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,

        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,
    },

    /// Expose a resource as a new Kubernetes service
    Expose {
        /// TYPE NAME | TYPE/NAME (pod, service, replicationcontroller, deployment, replicaset)
        args: Vec<String>,

        /// Filename, directory, or URL to files identifying the resource to expose
        #[arg(short = 'f', long = "filename", value_delimiter = ',')]
        filename: Vec<String>,

        /// Process the directory used in -f, --filename recursively
        #[arg(short = 'R', long)]
        recursive: bool,

        /// Process the kustomization directory
        #[arg(short = 'k', long)]
        kustomize: Option<String>,

        /// The port that the service should serve on
        #[arg(long)]
        port: Option<String>,

        /// Name or number for the port on the container that the service should direct traffic to
        #[arg(long)]
        target_port: Option<String>,

        /// The network protocol for the service (TCP, UDP, SCTP)
        #[arg(long)]
        protocol: Option<String>,

        /// The name for the newly created service
        #[arg(long)]
        name: Option<String>,

        /// Type for this service: ClusterIP, NodePort, LoadBalancer, or ExternalName
        #[arg(long, name = "type")]
        service_type: Option<String>,

        /// A label selector to use for this service (equality-based). If empty, infer it from the resource being exposed
        #[arg(long)]
        selector: Option<String>,

        /// Labels to apply to the service created by this call
        #[arg(short = 'l', long)]
        labels: Option<String>,

        /// Additional external IP address (not managed by Kubernetes) to accept for the service
        #[arg(long = "external-ip")]
        external_ip: Option<String>,

        /// IP to assign to the LoadBalancer (only with --type=LoadBalancer)
        #[arg(long = "load-balancer-ip")]
        load_balancer_ip: Option<String>,

        /// Service session affinity: None or ClientIP
        #[arg(long = "session-affinity")]
        session_affinity: Option<String>,

        /// ClusterIP to be assigned to the service. Leave empty to auto-allocate, or set to 'None' to create a headless service
        #[arg(long = "cluster-ip")]
        cluster_ip: Option<String>,

        /// An inline JSON override for the generated object. If this is non-empty, it is used to override the generated object. Requires that the object supply a valid apiVersion field.
        #[arg(long, default_value = "")]
        overrides: String,

        /// The method used to override the generated object: json, merge, or strategic.
        #[arg(long, default_value = "merge")]
        override_type: String,

        /// Output format: json, yaml, kyaml, name, jsonpath, go-template
        #[arg(short = 'o', long)]
        output: Option<String>,

        /// Keep the managedFields when printing objects in JSON or YAML
        #[arg(long)]
        show_managed_fields: bool,

        /// Save the configuration in the object's annotation
        #[arg(long, num_args = 0..=1, require_equals = true, default_value_t = false, default_missing_value = "true", action = clap::ArgAction::Set)]
        save_config: bool,

        /// Must be "none", "server", or "client".
        #[arg(long = "dry-run", num_args = 0..=1, default_missing_value = "unchanged", default_value = "none")]
        dry_run: String,

        /// Name of the manager used to track field ownership.
        #[arg(long = "field-manager", default_value = "kubectl-expose")]
        field_manager: String,

        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,
    },

    /// Attach to a running container
    Attach {
        /// Pod name, TYPE/NAME, or TYPE NAME
        resources: Vec<String>,

        /// The length of time (like 5s, 2m, or 3h, higher than zero) to wait until at least one pod is running
        #[arg(long = "pod-running-timeout", default_value = commands::attach::DEFAULT_POD_ATTACH_TIMEOUT)]
        pod_running_timeout: String,

        /// Only print output from the remote session
        #[arg(short = 'q', long)]
        quiet: bool,

        /// Container name (optional, for multi-container pods)
        #[arg(short = 'c', long)]
        container: Option<String>,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,

        /// Allocate a TTY
        #[arg(short = 't', long)]
        tty: bool,

        /// Pass stdin to the container
        #[arg(short = 'i', long)]
        stdin: bool,
    },

    /// Set specific features on objects
    Set {
        #[command(subcommand)]
        command: SetCommands,
    },

    /// Update the taints on one or more nodes
    Taint {
        /// TYPE NAME... KEY=VAL:EFFECT... KEY-
        args: Vec<String>,

        /// Selector (label query) to filter on
        #[arg(short = 'l', long)]
        selector: Option<String>,

        /// Select all nodes in the cluster
        #[arg(long)]
        all: bool,

        /// Allow existing taints to be overwritten
        #[arg(long)]
        overwrite: bool,

        /// Must be "none", "server", or "client"
        #[arg(long, default_value = "none", num_args = 0..=1, require_equals = true, default_missing_value = "unchanged")]
        dry_run: String,

        /// Output format (json, yaml, name, jsonpath, go-template)
        #[arg(short = 'o', long)]
        output: Option<String>,

        /// Name of the manager used to track field ownership
        #[arg(long, default_value = "kubectl-taint")]
        field_manager: String,

        /// Validation directive: strict (or true), warn, ignore (or false)
        #[arg(long, default_value = "strict", num_args = 0..=1, default_missing_value = "strict")]
        validate: String,

        /// Keep the managedFields when printing objects in JSON or YAML
        #[arg(long)]
        show_managed_fields: bool,
    },

    /// Drain node in preparation for maintenance
    ///
    /// The given node will be marked unschedulable to prevent new pods from
    /// arriving. 'drain' evicts the pods if the API server supports eviction.
    /// Otherwise, it will use normal DELETE to delete the pods. The 'drain'
    /// evicts or deletes all pods except mirror pods (which cannot be deleted
    /// through the API server). If there are daemon set-managed pods, drain
    /// will not proceed without --ignore-daemonsets, and regardless it will not
    /// delete any daemon set-managed pods, because those pods would be
    /// immediately replaced by the daemon set controller, which ignores
    /// unschedulable markings. If there are any pods that are neither mirror
    /// pods nor managed by a replication controller, replica set, daemon set,
    /// stateful set, or job, then drain will not delete any pods unless you use
    /// --force. --force will also allow deletion to proceed if the managing
    /// resource of one or more pods is missing.
    ///
    /// 'drain' waits for graceful termination. You should not operate on the
    /// machine until the command completes.
    ///
    /// When you are ready to put the node back into service, use kubectl
    /// uncordon, which will make the node schedulable again.
    Drain {
        /// Node name(s)
        nodes: Vec<String>,

        /// Continue even if there are pods that do not declare a controller.
        #[arg(long)]
        force: bool,

        /// Ignore DaemonSet-managed pods.
        #[arg(long)]
        ignore_daemonsets: bool,

        /// Continue even if there are pods using emptyDir (local data that
        /// will be deleted when the node is drained).
        #[arg(long)]
        delete_emptydir_data: bool,

        /// Period of time in seconds given to each pod to terminate
        /// gracefully. If negative, the default value specified in the pod
        /// will be used.
        #[arg(long, default_value_t = -1, allow_hyphen_values = true)]
        grace_period: i64,

        /// The length of time to wait before giving up, zero means infinite
        #[arg(long, default_value = "0s", value_parser = commands::drain::parse_go_duration)]
        timeout: std::time::Duration,

        /// Label selector to filter pods on the node
        #[arg(long, default_value = "")]
        pod_selector: String,

        /// Force drain to use delete, even if eviction is supported. This will
        /// bypass checking PodDisruptionBudgets, use with caution.
        #[arg(long)]
        disable_eviction: bool,

        /// If pod DeletionTimestamp older than N seconds, skip waiting for the
        /// pod. Seconds must be greater than 0 to skip.
        #[arg(long, default_value_t = 0)]
        skip_wait_for_delete_timeout: i64,

        /// Return large lists in chunks rather than all at once. Pass 0 to
        /// disable.
        #[arg(long, default_value_t = 500)]
        chunk_size: i64,

        /// Must be "none", "server", or "client". If client strategy, only
        /// print the object that would be sent, without sending it. If server
        /// strategy, submit server-side request without persisting the
        /// resource.
        #[arg(long, default_value = "none", num_args = 0..=1, default_missing_value = "unchanged", require_equals = true)]
        dry_run: String,

        /// Selector (label query) to filter on, supports '=', '==', '!=',
        /// 'in', 'notin'.
        #[arg(short = 'l', long)]
        selector: Option<String>,
    },

    /// Mark node as unschedulable
    Cordon {
        /// Node name(s)
        nodes: Vec<String>,

        /// Must be "none", "server", or "client".
        #[arg(long, default_value = "none", num_args = 0..=1, default_missing_value = "unchanged", require_equals = true)]
        dry_run: String,

        /// Selector (label query) to filter on, supports '=', '==', '!=',
        /// 'in', 'notin'.
        #[arg(short = 'l', long)]
        selector: Option<String>,
    },

    /// Mark node as schedulable
    Uncordon {
        /// Node name(s)
        nodes: Vec<String>,

        /// Must be "none", "server", or "client".
        #[arg(long, default_value = "none", num_args = 0..=1, default_missing_value = "unchanged", require_equals = true)]
        dry_run: String,

        /// Selector (label query) to filter on, supports '=', '==', '!=',
        /// 'in', 'notin'.
        #[arg(short = 'l', long)]
        selector: Option<String>,
    },

    /// Rollout management commands
    Rollout {
        #[command(subcommand)]
        command: RolloutCommands,
    },

    /// Display resource usage (CPU/memory)
    Top {
        #[command(subcommand)]
        command: TopCommands,
    },

    /// Update labels on a resource
    Label {
        /// `(TYPE NAME... | TYPE/NAME...) KEY_1=VAL_1 ... KEY_N=VAL_N KEY-...`
        args: Vec<String>,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,

        /// Filename, directory, or URL to files identifying the resource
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

        /// Selector (field query) to filter on
        #[arg(long)]
        field_selector: Option<String>,

        /// Select all resources, in the namespace of the specified resource types
        #[arg(long)]
        all: bool,

        /// If true, check the specified action in all namespaces
        #[arg(short = 'A', long)]
        all_namespaces: bool,

        /// If true, label will NOT contact api-server but run locally
        #[arg(long)]
        local: bool,

        /// Overwrite existing labels
        #[arg(long)]
        overwrite: bool,

        /// If non-empty, the label update will only succeed if this is the current resource-version for the object
        #[arg(long = "resource-version", default_value = "")]
        resource_version: String,

        /// Must be "none", "server", or "client"
        #[arg(long = "dry-run", default_value = "none", num_args = 0..=1, require_equals = true, default_missing_value = "unchanged")]
        dry_run: String,

        /// If true, display the labels of a given resource
        #[arg(long)]
        list: bool,

        /// Name of the manager used to track field ownership
        #[arg(long = "field-manager", default_value = "kubectl-label")]
        field_manager: String,

        /// Output format: json, yaml, name, jsonpath
        #[arg(short = 'o', long)]
        output: Option<String>,

        /// If true, keep the managedFields when printing objects in JSON or YAML format
        #[arg(long)]
        show_managed_fields: bool,

        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,
    },

    /// Update annotations on a resource
    Annotate {
        /// `(TYPE NAME... | TYPE/NAME...) KEY_1=VAL_1 ... KEY_N=VAL_N KEY-...`
        args: Vec<String>,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,

        /// Filename, directory, or URL to files identifying the resource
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

        /// Selector (field query) to filter on
        #[arg(long)]
        field_selector: Option<String>,

        /// Select all resources, in the namespace of the specified resource types
        #[arg(long)]
        all: bool,

        /// If true, check the specified action in all namespaces
        #[arg(short = 'A', long)]
        all_namespaces: bool,

        /// If true, annotate will NOT contact api-server but run locally
        #[arg(long)]
        local: bool,

        /// Overwrite existing annotations
        #[arg(long)]
        overwrite: bool,

        /// If non-empty, the annotate update will only succeed if this is the current resource-version for the object
        #[arg(long = "resource-version", default_value = "")]
        resource_version: String,

        /// Must be "none", "server", or "client"
        #[arg(long = "dry-run", default_value = "none", num_args = 0..=1, require_equals = true, default_missing_value = "unchanged")]
        dry_run: String,

        /// If true, display the annotations of a given resource
        #[arg(long)]
        list: bool,

        /// Name of the manager used to track field ownership
        #[arg(long = "field-manager", default_value = "kubectl-annotate")]
        field_manager: String,

        /// Output format: json, yaml, name, jsonpath
        #[arg(short = 'o', long)]
        output: Option<String>,

        /// If true, keep the managedFields when printing objects in JSON or YAML format
        #[arg(long)]
        show_managed_fields: bool,

        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,
    },

    /// Explain resource documentation
    Explain {
        /// Resource type (e.g., pod, pod.spec, pod.spec.containers)
        resource: Vec<String>,

        /// API version to use
        #[arg(long)]
        api_version: Option<String>,

        /// Show recursive schema
        #[arg(long)]
        recursive: bool,

        /// Format in which to render the schema: plaintext or plaintext-openapiv2
        #[arg(short = 'o', long, default_value = "plaintext")]
        output: String,
    },

    /// Wait for a specific condition on resources
    Wait {
        /// Resource type and name (e.g., pod/mypod)
        resource: Vec<String>,

        /// Files that identify the resources to wait for
        #[arg(short = 'f', long = "filename", value_delimiter = ',')]
        filename: Vec<String>,

        /// Process the directory used in -f, --filename recursively
        #[arg(short = 'R', long, action = clap::ArgAction::Set, default_value_t = true,
              num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        recursive: bool,

        /// Selector (field query) to filter on
        #[arg(long)]
        field_selector: Option<String>,

        /// The condition to wait on: [create|delete|condition=condition-name[=condition-value]|jsonpath='{JSONPath expression}'=[JSONPath value]].
        /// The default condition-value is true.
        #[arg(long = "for")]
        for_condition: Option<String>,

        /// Select all resources of the given type in the namespace
        #[arg(long)]
        all: bool,

        /// If present, wait across all namespaces
        #[arg(short = 'A', long = "all-namespaces")]
        all_namespaces: bool,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,

        /// Timeout duration
        #[arg(long, default_value = "30s")]
        timeout: String,

        /// Label selector
        #[arg(short = 'l', long)]
        selector: Option<String>,

        /// Output format. One of: (json, yaml, kyaml, name, go-template, go-template-file,
        /// template, templatefile, jsonpath, jsonpath-as-json, jsonpath-file).
        #[arg(short = 'o', long = "output")]
        output: Option<String>,

        /// If true, keep the managedFields when printing objects in JSON or YAML format.
        #[arg(long)]
        show_managed_fields: bool,
    },

    /// Show difference between current and applied configuration
    Diff {
        /// Files that contain the configuration to diff
        #[arg(short = 'f', long = "filename")]
        file: Vec<String>,

        /// Process a kustomization directory. This flag can't be used
        /// together with -f or -R.
        #[arg(short = 'k', long)]
        kustomize: Option<String>,

        /// Selector (label query) to filter on.
        #[arg(short = 'l', long)]
        selector: Option<String>,

        /// Include resources that would be deleted by pruning
        #[arg(long)]
        prune: bool,

        /// Overwrite the default allowlist with <group/version/kind> for --prune
        #[arg(long)]
        prune_allowlist: Vec<String>,

        /// Number of objects to diff in parallel
        #[arg(long, default_value_t = 1, allow_hyphen_values = true)]
        concurrency: i64,

        /// Process the directory used in -f, --filename recursively
        #[arg(short = 'R', long)]
        recursive: bool,

        /// If true, apply runs in the server instead of the client.
        #[arg(long)]
        server_side: bool,

        /// If true, server-side apply will force the changes against conflicts.
        #[arg(long)]
        force_conflicts: bool,

        /// Name of the manager used to track field ownership.
        #[arg(long)]
        field_manager: Option<String>,

        /// If true, include managed fields in the diff.
        #[arg(long)]
        show_managed_fields: bool,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,
    },

    /// Authentication commands
    Auth {
        #[command(subcommand)]
        command: AuthCommands,
    },

    /// Display available API resources
    ApiResources {
        /// Show namespaced resources
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        namespaced: Option<bool>,

        /// API group to filter
        #[arg(long)]
        api_group: Option<String>,

        /// Don't print headers
        #[arg(long)]
        no_headers: bool,

        /// Output format: wide, name, json or yaml
        #[arg(short = 'o', long)]
        output: Option<String>,

        /// Limit to resources that support the specified verbs
        #[arg(long, value_delimiter = ',')]
        verbs: Vec<String>,

        /// Sort by 'name' or 'kind'
        #[arg(long)]
        sort_by: Option<String>,

        /// Use the cached list of resources if available
        #[arg(long)]
        cached: bool,

        /// Limit to resources that belong to the specified categories
        #[arg(long, value_delimiter = ',')]
        categories: Vec<String>,

        /// None are accepted; taken so that `Complete` can name them.
        #[arg(hide = true)]
        args: Vec<String>,
    },

    /// Print supported API versions
    ApiVersions {
        /// None are accepted; taken so that `Complete` can name them.
        #[arg(hide = true)]
        args: Vec<String>,
    },

    /// Manage kubeconfig files
    Config {
        #[command(subcommand)]
        command: ConfigCommands,
    },

    /// Display cluster information
    ClusterInfo {
        #[command(subcommand)]
        command: Option<ClusterInfoCommands>,
    },

    /// Run a proxy to the Kubernetes API server
    Proxy {
        /// The port on which to run the proxy (0 = random available port)
        #[arg(short = 'p', long, default_value = "8001")]
        port: u16,

        /// The IP address on which to serve
        #[arg(long, default_value = "127.0.0.1")]
        address: String,

        /// Regular expression for paths that the proxy should accept
        #[arg(long = "accept-paths", default_value = commands::proxy::DEFAULT_PATH_ACCEPT_RE)]
        accept_paths: String,

        /// Regular expression for paths that the proxy should reject. Paths specified here will be rejected even accepted by --accept-paths
        #[arg(long = "reject-paths", default_value = commands::proxy::DEFAULT_PATH_REJECT_RE)]
        reject_paths: String,

        /// Regular expression for hosts that the proxy should accept
        #[arg(long = "accept-hosts", default_value = commands::proxy::DEFAULT_HOST_ACCEPT_RE)]
        accept_hosts: String,

        /// Regular expression for HTTP methods that the proxy should reject (example --reject-methods='POST,PUT,PATCH')
        #[arg(long = "reject-methods", default_value = commands::proxy::DEFAULT_METHOD_REJECT_RE)]
        reject_methods: String,

        /// If true, disable request filtering in the proxy. This is dangerous, and can leave you vulnerable to XSRF attacks, when used with an accessible port
        #[arg(long = "disable-filter")]
        disable_filter: bool,

        /// Prefix to serve the proxied API under
        #[arg(long = "api-prefix", default_value = commands::proxy::DEFAULT_API_PREFIX)]
        api_prefix: String,

        /// If true, enables automatic path appending of the kube context server path to each request
        #[arg(long = "append-server-path")]
        append_server_path: bool,

        /// Unix socket on which to run the proxy
        #[arg(short = 'u', long = "unix-socket")]
        unix_socket: Option<String>,

        /// Also serve static files from the given directory under the specified prefix
        #[arg(short = 'w', long)]
        www: Option<String>,

        /// Prefix to serve static files under, if static file directory is specified
        #[arg(short = 'P', long = "www-prefix", default_value = commands::proxy::DEFAULT_STATIC_PREFIX)]
        www_prefix: String,

        /// The keep-alive period for an active network connection. Set to 0 to disable keepalive
        #[arg(long, default_value = "0s", allow_hyphen_values = true,
              value_parser = kubernetes_rs_common::go_duration::parse_go_duration)]
        keepalive: i64,
    },

    /// Auto-scale a deployment, replica set, stateful set, or replication controller
    Autoscale {
        /// TYPE NAME | TYPE/NAME
        args: Vec<String>,

        /// Filename, directory, or URL to files identifying the resource to autoscale
        #[arg(short = 'f', long = "filename", value_delimiter = ',')]
        filename: Vec<String>,

        /// Process the directory used in -f, --filename recursively
        #[arg(short = 'R', long)]
        recursive: bool,

        /// Process the kustomization directory
        #[arg(short = 'k', long)]
        kustomize: Option<String>,

        /// Output format: json, yaml, name, jsonpath
        #[arg(short = 'o', long)]
        output: Option<String>,

        /// Keep the managedFields when printing objects in JSON or YAML
        #[arg(long)]
        show_managed_fields: bool,

        /// Save the configuration in the object's annotation
        #[arg(long, num_args = 0..=1, require_equals = true, default_value_t = false, default_missing_value = "true", action = clap::ArgAction::Set)]
        save_config: bool,

        /// Target CPU: a percentage (70%) or a quantity (500m)
        #[arg(long)]
        cpu: Option<String>,

        /// Target memory: a percentage (60%) or a quantity (200Mi)
        #[arg(long)]
        memory: Option<String>,

        /// The upper limit for the number of pods that can be set by the autoscaler (required)
        #[arg(long)]
        max: i32,

        /// The lower limit for the number of pods that can be set by the autoscaler
        #[arg(long, allow_hyphen_values = true)]
        min: Option<i32>,

        /// The target average CPU utilization (represented as a percent of requested CPU)
        #[arg(long)]
        cpu_percent: Option<i32>,

        /// The name for the newly created HPA (defaults to resource name)
        #[arg(long = "name")]
        hpa_name: Option<String>,

        /// Must be "none", "server", or "client".
        #[arg(long = "dry-run", num_args = 0..=1, default_missing_value = "unchanged", default_value = "none")]
        dry_run: String,

        /// Name of the manager used to track field ownership.
        #[arg(long = "field-manager", default_value = "kubectl-autoscale")]
        field_manager: String,

        /// Record current kubectl command in the resource annotation
        /// (deprecated).
        #[arg(long, hide = true, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        record: Option<bool>,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,
    },

    /// Create debugging sessions for troubleshooting workloads and nodes
    Debug {
        /// Targets to debug (pod name or type/name, e.g., pod/nginx or node/mynode)
        #[arg(value_name = "NAME")]
        targets: Vec<String>,

        /// Filename, directory, or URL to files identifying the resource to debug
        #[arg(short = 'f', long = "filename", value_delimiter = ',')]
        filename: Vec<String>,

        /// Path to a JSON or YAML file containing a partial container spec to
        /// customize built-in debug profiles
        #[arg(long, default_value = "")]
        custom: String,

        /// Container image to use for debug container
        #[arg(long, default_value = "")]
        image: String,

        /// Create a copy of the target Pod with this name
        #[arg(long, default_value = "")]
        copy_to: String,

        /// When used with '--copy-to', delete the original Pod
        #[arg(long)]
        replace: bool,

        /// When used with '--copy-to', schedule the copy on the same node
        #[arg(long)]
        same_node: bool,

        /// When used with '--copy-to', name=image pairs for changing container
        /// images
        #[arg(long, action = clap::ArgAction::Append)]
        set_image: Vec<String>,

        /// When used with '--copy-to', enable process namespace sharing
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        share_processes: Option<bool>,

        /// "legacy", "general", "baseline", "netadmin", "restricted" or
        /// "sysadmin"
        #[arg(long, default_value = "legacy")]
        profile: String,

        /// Keep the original pod labels (with '--copy-to')
        #[arg(long)]
        keep_labels: bool,

        /// Keep the original pod annotations (with '--copy-to')
        #[arg(long)]
        keep_annotations: bool,

        /// Keep the original pod liveness probes (with '--copy-to')
        #[arg(long)]
        keep_liveness: bool,

        /// Keep the original pod readiness probes (with '--copy-to')
        #[arg(long)]
        keep_readiness: bool,

        /// Keep the original startup probes (with '--copy-to')
        #[arg(long)]
        keep_startup: bool,

        /// Run the init containers of the pod (with '--copy-to')
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set,
              num_args = 0..=1, require_equals = true, default_missing_value = "true")]
        keep_init_containers: bool,

        /// Suppress informational messages
        #[arg(short = 'q', long)]
        quiet: bool,

        /// Container name to use for debug container
        #[arg(short = 'c', long)]
        container: Option<String>,

        /// Wait for the debug container to run, then attach to it. Default
        /// false, or true with -i/--stdin
        #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
        attach: Option<bool>,

        /// Keep stdin open on the container
        #[arg(short = 'i', long)]
        stdin: bool,

        /// Allocate a TTY for the debugging container
        #[arg(short = 't', long)]
        tty: bool,

        /// When using an ephemeral container, target processes in this container name
        #[arg(long = "target", alias = "target-container")]
        target_container: Option<String>,

        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,

        /// If specified, everything after -- will be passed to the new container as Args instead of Command
        #[arg(long = "arguments-only")]
        arguments_only: bool,

        /// Environment variables to set in the container (comma-separated KEY=VALUE pairs, repeatable)
        #[arg(long = "env", action = clap::ArgAction::Append)]
        env: Vec<String>,

        /// The image pull policy for the container
        #[arg(long = "image-pull-policy", default_value = "")]
        image_pull_policy: String,

        /// Command to run in the debug container
        #[arg(last = true)]
        command: Vec<String>,
    },

    /// List events
    Events {
        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,

        /// List events in all namespaces
        #[arg(short = 'A', long)]
        all_namespaces: bool,

        /// Filter events to only those pertaining to the specified resource (e.g., pod/nginx)
        #[arg(long = "for")]
        for_object: Option<String>,

        /// Output only events of given types (Normal, Warning)
        #[arg(long)]
        types: Vec<String>,

        /// Accepted as upstream does; events are listed 500 at a time
        #[arg(long, default_value_t = 500, allow_negative_numbers = true)]
        chunk_size: i64,

        /// Watch for new events after listing
        #[arg(short = 'w', long)]
        watch: bool,

        /// Don't print headers
        #[arg(long)]
        no_headers: bool,

        /// Output format (json, yaml, kyaml, name, go-template, jsonpath)
        #[arg(short = 'o', long)]
        output: Option<String>,

        /// If true, keep the managedFields when printing objects in JSON or YAML format.
        #[arg(long)]
        show_managed_fields: bool,
    },

    /// Modify certificate resources (approve/deny CSRs)
    Certificate {
        #[command(subcommand)]
        command: CertificateCommands,
    },

    /// Output shell completion code for the specified shell
    Completion {
        /// Shell type (bash, zsh, fish, powershell)
        shell: Vec<String>,
    },

    /// Print help for a command
    Help {
        /// Command to get help for
        command: Option<String>,
    },

    /// Print the list of flags inherited by all commands
    Options {},

    /// Build a kustomization target from a directory or URL
    Kustomize {
        /// Path to a directory containing a kustomization.yaml file, or a URL
        #[arg(default_value = ".")]
        dir: String,

        #[command(flatten)]
        options: commands::kustomize::BuildOptions,
    },

    /// Provides utilities for interacting with plugins
    Plugin {
        #[command(subcommand)]
        command: PluginCommands,
    },

    /// Commands for features in alpha
    Alpha {
        #[command(subcommand)]
        command: Option<AlphaCommands>,
    },

    /// Display Kubernetes version
    Version {
        /// Show client version only
        #[arg(long)]
        client: bool,

        /// Output format (json, yaml)
        #[arg(short = 'o', long)]
        output: Option<String>,
    },
}

// Rollout, Top, Auth, and Config commands are now in types.rs

/*
#[derive(Subcommand)]
enum RolloutCommands {
    /// Show rollout status
    Status {
        /// Resource type
        resource_type: String,
        /// Resource name
        name: String,
        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,
    },
    /// View rollout history
    History {
        /// Resource type
        resource_type: String,
        /// Resource name
        name: String,
        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,
        /// Show details of a specific revision
        #[arg(long)]
        revision: Option<i32>,
    },
    /// Rollback to a previous revision
    Undo {
        /// Resource type
        resource_type: String,
        /// Resource name
        name: String,
        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,
        /// Revision to rollback to
        #[arg(long)]
        to_revision: Option<i32>,
    },
    /// Restart a resource
    Restart {
        /// Resource type
        resource_type: String,
        /// Resource name
        name: String,
        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,
    },
    /// Pause a resource rollout
    Pause {
        /// Resource type
        resource_type: String,
        /// Resource name
        name: String,
        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,
    },
    /// Resume a paused resource
    Resume {
        /// Resource type
        resource_type: String,
        /// Resource name
        name: String,
        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,
    },
}

#[derive(Subcommand)]
enum TopCommands {
    /// Display resource usage of nodes
    Node {
        /// Node name (optional)
        name: Option<String>,
        /// Label selector
        #[arg(short = 'l', long)]
        selector: Option<String>,
    },
    /// Display resource usage of pods
    Pod {
        /// Pod name (optional)
        name: Option<String>,
        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,
        /// List pods in all namespaces
        #[arg(short = 'A', long)]
        all_namespaces: bool,
        /// Label selector
        #[arg(short = 'l', long)]
        selector: Option<String>,
        /// Show containers
        #[arg(long)]
        containers: bool,
    },
}

#[derive(Subcommand)]
enum AuthCommands {
    /// Check if an action is allowed
    CanI {
        /// Verb (e.g., get, list, create, delete)
        verb: String,
        /// Resource (e.g., pods, deployments)
        resource: String,
        /// Resource name
        name: Option<String>,
        /// Namespace
        #[arg(skip)]
        namespace: Option<String>,
        /// Check all namespaces
        #[arg(short = 'A', long)]
        all_namespaces: bool,
    },
    /// Experimental: Check who you are
    Whoami {
        /// Output format (json, yaml)
        #[arg(short = 'o', long)]
        output: Option<String>,
    },
}

#[derive(Subcommand)]
enum ConfigCommands {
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
    },
    /// Set a context
    UseContext {
        /// Context name
        name: String,
    },
    /// Get contexts
    GetContexts {
        /// Output format
        #[arg(short = 'o', long)]
        output: Option<String>,
    },
    /// Get clusters
    GetClusters {},
    /// Set a property in kubeconfig
    Set {
        /// Property path
        property: String,
        /// Value
        value: String,
    },
    /// Unset a property in kubeconfig
    Unset {
        /// Property path
        property: String,
    },
}
*/

/// cobra: the leaf command parses every flag, and its own `--user` shadows the
/// persistent one (`AddFlagSet` skips a defined name). So `set subject` and
/// `create (cluster)rolebinding` take every `--user` of the command line, and
/// none of them names the kubeconfig user.
fn shadow_user_flag(cli: &mut Cli, argv: &[String]) {
    let user = match &mut cli.command {
        Commands::Set {
            command: SetCommands::Subject { user, .. },
        }
        | Commands::Create {
            subcommand:
                Some(
                    CreateCommands::RoleBinding { user, .. }
                    | CreateCommands::ClusterRoleBinding { user, .. },
                ),
            ..
        } => user,
        _ => return,
    };
    let mut values = Vec::new();
    let mut args = argv.iter().take_while(|a| *a != "--");
    while let Some(arg) = args.next() {
        if arg == "--user" {
            values.extend(args.next().cloned());
        } else if let Some(value) = arg.strip_prefix("--user=") {
            values.push(value.to_string());
        }
    }
    *user = values;
    cli.config_flags.user = None;
}

/// `NewDefaultKubectlCommandWithArgs` (cmd.go:107-163): before executing a
/// built-in command, look for a `kubectl-<name>` plugin on PATH. An unknown
/// subcommand is cobra's `Find` error (plugin lookup, else the parse error);
/// `kubectl create <unknown>` is the one allowed subcommand-plugin case
/// (`IsSubcommandPluginAllowed`).
fn parse_cli_or_plugin() -> (Cli, kubernetes_rs_kubectl::kuberc::Applied) {
    use clap::error::ErrorKind;
    use clap::CommandFactory;
    use kubernetes_rs_kubectl::plugin_handler::{
        dispatch_plugin, DefaultPluginHandler, FoundCommand,
    };
    let applied = apply_kuberc();
    let arguments = applied.args.clone();
    let handler = DefaultPluginHandler::default();
    let run = |found: Option<&FoundCommand>| {
        // execute() replaces the process on success; only errors return.
        if let Err(e) = dispatch_plugin(&handler, &arguments, found) {
            eprintln!("Error: {e}");
            std::process::exit(1);
        }
    };
    let parsed = cli_command()
        .try_get_matches_from(&arguments)
        .and_then(|matches| {
            let matches = match kubernetes_rs_kubectl::template_flag::fold_into_output(
                &matches, &arguments,
            ) {
                Ok(Some(argv)) => cli_command()
                    .args_override_self(true)
                    .try_get_matches_from(argv)?,
                Ok(None) => matches,
                Err(e) => {
                    eprintln!("error: {e}");
                    std::process::exit(1);
                }
            };
            Cli::from_arg_matches(&matches)
        });
    match parsed {
        Ok(mut cli) => {
            shadow_user_flag(&mut cli, &arguments);
            if let Commands::Create {
                file,
                kustomize: None,
                subcommand: None,
                args,
                ..
            } = &cli.command
            {
                if !file.is_empty() {
                    return (cli, applied);
                }
                let subcommands = Cli::command()
                    .find_subcommand("create")
                    .map(|c| {
                        c.get_subcommands()
                            .map(|s| s.get_name().to_string())
                            .collect()
                    })
                    .unwrap_or_default();
                run(Some(&FoundCommand {
                    name: "create".into(),
                    args: args.clone(),
                    subcommands,
                }));
            }
            (cli, applied)
        }
        Err(e) => {
            if e.kind() == ErrorKind::InvalidSubcommand {
                run(None);
            }
            e.exit()
        }
    }
}

/// `pref.Apply` (cmd.go): kuberc rewrites the command line.
fn apply_kuberc() -> kubernetes_rs_kubectl::kuberc::Applied {
    let getenv = |key: &str| std::env::var(key).ok();
    kubernetes_rs_kubectl::kuberc::apply(
        &cli_command(),
        std::env::args().collect(),
        &getenv,
        kubernetes_rs_kubectl::homedir::home_dir(&getenv),
        &mut std::io::stderr(),
    )
    .unwrap_or_else(|e| {
        eprintln!("error occurred while applying preferences {e}");
        std::process::exit(1);
    })
}

/// The command line's flags and subcommands, `--template` included.
fn cli_command() -> clap::Command {
    use clap::CommandFactory;
    let command = kubernetes_rs_kubectl::template_flag::add(Cli::command());
    // `pref.AddFlags`, unless `KUBECTL_KUBERC=false`.
    if std::env::var("KUBECTL_KUBERC").is_ok_and(|v| v.to_lowercase() == "false") {
        return command;
    }
    command.arg(
        clap::Arg::new("kuberc")
            .long("kuberc")
            .global(true)
            .value_name("string")
            .help("Path to the kuberc file to use for preferences. This can be disabled by exporting KUBECTL_KUBERC=false feature gate or turning off the feature KUBERC=off."),
    )
}

/// `cmdutil.checkErr` for `utilexec.ExitError` (`kubectl/pkg/cmd/util/helpers.go:208`):
/// a remote command that exited non-zero prints
/// `command terminated with exit code N` and `kubectl` exits with N.
fn remote_command_exit(err: anyhow::Error) -> anyhow::Error {
    if let Some(exit) = err.downcast_ref::<kubernetes_rs_kubectl::websocket::RemoteCommandExit>() {
        eprintln!("{exit}");
        std::process::exit(exit.0);
    }
    // `CheckErr` prints a `utilexec.ExitError` as is and exits with its code.
    if let Some(exit) = err.downcast_ref::<kubernetes_rs_kubectl::commands::run_attach::PodExit>() {
        eprintln!("{}", exit.message.trim_end());
        std::process::exit(exit.code);
    }
    err
}

/// `RecordFlags.Complete` + `ToRecorder`; `record` is `None` when the flag was
/// not given. pflag prints the `MarkDeprecated` notice whenever it is.
fn recorder(record: Option<bool>) -> Recorder {
    if record.is_some() {
        eprintln!("Flag --record has been deprecated, --record will be removed in the future");
    }
    if record != Some(true) {
        return Recorder::default();
    }
    let argv: Vec<String> = std::env::args().collect();
    Recorder::change_cause(parse_command_arguments(&cli_command(), &argv))
}

/// `kubectl config`.
/// Whether upstream's command calls `ToRESTConfig`; the local ones do not.
fn builds_rest_config(command: &Commands) -> bool {
    !matches!(
        command,
        Commands::Version { client: true, .. }
            | Commands::Completion { .. }
            | Commands::Options {}
            | Commands::Kustomize { .. }
            | Commands::Plugin { .. }
            | Commands::Alpha { .. }
    )
}

/// `kubectl alpha` (`cmd/alpha.go`).
fn alpha_command(command: Option<AlphaCommands>) -> Result<()> {
    use kubernetes_rs_kubectl::commands::kuberc;
    // `alpha.go`: without `KUBECTL_KUBERC` there is no alpha command.
    if std::env::var("KUBECTL_KUBERC").is_ok_and(|v| v.to_lowercase() == "false") {
        println!("No alpha commands are available in this version of kubectl");
        return Ok(());
    }
    let Some(AlphaCommands::Kuberc { command }) = command else {
        return print_help(&["alpha"]);
    };
    let Some(command) = command else {
        return print_help(&["alpha", "kuberc"]);
    };
    let getenv = |key: &str| std::env::var(key).ok();
    // `--kuberc` is added to the root command, so clap does not hand it to
    // `Cli`.
    let matches = cli_command().get_matches_from(apply_kuberc().args);
    let mut env = kuberc::Env {
        kuberc: matches
            .get_one::<String>("kuberc")
            .cloned()
            .unwrap_or_default(),
        getenv: &getenv,
        home: kubernetes_rs_kubectl::homedir::home_dir(&getenv),
        input: &mut std::io::stdin().lock(),
        out: &mut std::io::stdout(),
    };
    if let Err(e) = kuberc::execute(&command, &mut env) {
        eprintln!("error: {e:#}");
        std::process::exit(1);
    }
    Ok(())
}

/// A command group run on its own prints its help.
fn print_help(path: &[&str]) -> Result<()> {
    let mut command = cli_command();
    command.build();
    let mut command = &mut command;
    for name in path {
        command = command
            .find_subcommand_mut(name)
            .expect("a command of this CLI");
    }
    command.print_help()?;
    Ok(())
}

async fn config_command(command: ConfigCommands, flags: &ConfigFlags) -> Result<()> {
    match command {
        // `config view --minify` honours `--context` (view.go:`Run`).
        ConfigCommands::View {
            minify,
            flatten,
            raw,
            merge,
            output,
        } => {
            let a = commands::config_view::ViewArgs {
                kubeconfig: flags.kubeconfig.clone(),
                context: flags.context.clone(),
                minify,
                flatten,
                raw,
                merge,
                output,
            };
            commands::config_view::view(&a, &mut std::io::stdout())
        }
        command => commands::config::execute(command, flags.kubeconfig.as_deref()).await,
    }
}

#[tokio::main]
async fn main() {
    // `cmdutil.CheckErr`
    if let Err(e) = run().await {
        eprintln!("{}", kubernetes_rs_kubectl::check_err::message(&e));
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    // cobra's hidden `__complete` / `__completeNoDesc` command
    // (completions.go:231): the rest of argv is the command line being
    // completed.
    if let Some(name @ ("__complete" | "__completeNoDesc")) = std::env::args().nth(1).as_deref() {
        use commands::complete as comp;
        let kuberc = apply_kuberc();
        let words: Vec<String> = kuberc.args.iter().skip(2).cloned().collect();
        let getenv = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        // `getEnvConfig` + `ParseBool`: KUBECTL_COMPLETION_DESCRIPTIONS, then
        // COBRA_COMPLETION_DESCRIPTIONS.
        let descriptions = name == comp::REQUEST_CMD
            && comp::descriptions_from_env("kubectl", &getenv).unwrap_or(true);
        let env = comp::env::ClusterEnv {
            plugin_policy: kuberc.plugin_policy,
        };
        match comp::run(&cli_command(), &words, &env, descriptions) {
            Ok(out) => {
                print!("{}", out.stdout);
                eprint!("{}", out.stderr);
                return Ok(());
            }
            Err(e) => {
                eprintln!("Error: {e}");
                std::process::exit(1);
            }
        }
    }
    let (cli, kuberc) = parse_cli_or_plugin();
    // NewKubectlCommand (cmd.go:166, :182): a deduplicating warning writer on
    // stderr is the default handler for every request.
    let warning_writer = std::sync::Arc::new(kubernetes_rs_client::warnings::WarningWriter::new(
        std::io::stderr(),
        kubernetes_rs_client::warnings::WarningWriterOptions {
            deduplicate: true,
            color: std::io::IsTerminal::is_terminal(&std::io::stderr()),
        },
    ));
    kubernetes_rs_client::warnings::set_default_warning_handler(Some(warning_writer.clone()));

    // `cmd.go`: the `PersistentPreRunE` that traces what kuberc rewrote.
    // klog's `Set` replaces the filter: the last `--vmodule` wins.
    let vmodule = cli.vmodule.last().cloned().unwrap_or_default();
    // cmd.go logs the line, so `--vmodule=cmd=1` enables it too.
    if vmodule.verbosity(cli.verbosity, "cmd") >= 1 {
        if let Some(original) = &kuberc.original_command {
            eprintln!(
                "{}",
                kubernetes_rs_kubectl::kuberc::original_command_line(original)
            );
        }
    }

    // The `config` subcommands read and write kubeconfig files themselves: no
    // client, and their flags that share a name with a global one
    // (`--server`, `--certificate-authority`) are not connection overrides.
    let command = match cli.command {
        Commands::Config { command } => {
            return config_command(command, &cli.config_flags).await;
        }
        // Like `config`, `alpha kuberc` only touches its own file.
        Commands::Alpha { command } => return alpha_command(command),
        command => command,
    };

    // `ConfigFlags.ToRESTConfig`: kubeconfig chain (or --kubeconfig) plus the
    // global flag overrides. The namespace is the global `-n/--namespace`, else
    // the context's, else "default".
    let config = loading_rules_for(&cli.config_flags)
        .load()
        .map_err(anyhow::Error::msg)?;
    let mut resolved =
        resolve(&config, &cli.config_flags.to_overrides()).map_err(anyhow::Error::msg)?;
    // `applyPluginPolicy` (kuberc.go).
    if let Some(exec) = resolved.auth_info.exec.as_mut() {
        exec.plugin_policy = kuberc.plugin_policy.clone();
    }
    let default_namespace = resolved.namespace.clone();
    // `ToDiscoveryClient` (config_flags.go:302-315): always cached; `--cache-dir`
    // beats `$KUBECACHEDIR`, which beats `~/.kube/cache`.
    if let Some(dir) = cli
        .config_flags
        .cache_dir
        .clone()
        .filter(|d| !d.is_empty())
        .map(std::path::PathBuf::from)
        .or_else(kubernetes_rs_kubectl::discovery::default_cache_dir)
    {
        kubernetes_rs_kubectl::discovery::enable_disk_cache(&dir, &resolved.cluster.server);
    }
    // `Namespace()`'s second return: true when `--namespace` was passed.
    let enforce_namespace = cli
        .config_flags
        .namespace
        .as_deref()
        .is_some_and(|n| !n.is_empty());
    let client = build_api_client(&resolved)
        .map_err(anyhow::Error::msg)?
        // `rest.SetKubernetesDefaults`: the component's default User-Agent.
        .with_default_user_agent(
            kubernetes_rs_common::compatibility::default_kubernetes_user_agent(),
        )
        // klog's `-v` and `-vmodule`, which `cli.Run` adds to kubectl's root
        // flags (component-base/logs/klogflags).
        .with_file_debugging(
            vmodule.verbosity(cli.verbosity, "round_trippers"),
            vmodule.verbosity(cli.verbosity, "request"),
            Box::new(std::io::stderr()),
        )?;

    // `addCmdHeaderHooks`; `proxy` is incompatible with these headers.
    let client = match command {
        Commands::Proxy { .. } => client,
        _ => {
            let matches = cli_command().get_matches_from(&kuberc.args);
            client.with_extra_headers(kubernetes_rs_kubectl::command_headers::command_headers(
                &matches,
                kuberc.alias.as_deref(),
            ))
        }
    };

    let cli_warnings_as_errors = cli.warnings_as_errors;
    commands::get::set_allow_missing_template_keys(cli.allow_missing_template_keys);
    // `matchVersionKubeConfigFlags.ToRESTConfig`: every command that talks to
    // the server checks first.
    if cli.match_server_version && builds_rest_config(&command) {
        commands::version::matches_server_version(&client).await?;
    }
    match command {
        // get.go `Complete` and `Run`: --raw takes no arguments and returns
        // before the resource builder is involved.
        Commands::Get {
            raw: Some(uri),
            resource_type,
            watch,
            watch_only,
            selector,
            output,
            ..
        } if !uri.is_empty() => {
            if resource_type.is_some() {
                anyhow::bail!("arguments may not be passed when --raw is specified");
            }
            commands::get::raw(
                &client,
                &uri,
                &commands::get::RawConflicts {
                    watch: watch || watch_only,
                    selector: selector.as_deref(),
                    output: output.as_deref(),
                },
                &mut std::io::stdout(),
            )
            .await?;
        }
        Commands::Get {
            resource_type,
            names,
            namespace,
            all_namespaces,
            output,
            no_headers,
            selector,
            field_selector,
            watch,
            show_labels,
            sort_by,
            label_columns,
            show_kind,
            ignore_not_found,
            chunk_size,
            watch_only,
            output_watch_events,
            show_managed_fields,
            raw: _,
            subresource,
            filename,
            recursive,
            kustomize,
            template,
        } => {
            let output = commands::get::template_output(output, template)?;
            // Without `-f`/`-k`, only an empty --raw gets here without one.
            if resource_type.is_none() && filename.is_empty() && kustomize.is_none() {
                anyhow::bail!("You must specify the type of resource to get.");
            }
            let resource_type = resource_type.unwrap_or_default();
            let ns = if all_namespaces {
                None
            } else {
                Some(namespace.as_deref().unwrap_or(&default_namespace))
            };
            commands::get::execute_enhanced_with(
                &client,
                &resource_type,
                &names,
                ns,
                all_namespaces,
                output.as_deref(),
                no_headers,
                selector.as_deref(),
                field_selector.as_deref(),
                watch,
                show_labels,
                sort_by.as_deref(),
                ignore_not_found,
                &commands::get::GetPrintExtras {
                    label_columns,
                    show_kind,
                    chunk_size,
                    watch_only,
                    output_watch_events,
                    show_managed_fields,
                    subresource,
                    filenames: filename,
                    recursive,
                    kustomize,
                    // `ToRawKubeConfigLoader().Namespace()`.
                    enforce_namespace: cli.config_flags.namespace.is_some(),
                },
            )
            .await?;
            // --ignore-not-found is applied per resource inside execute_enhanced
            // (get.go `r.IgnoreErrors(apierrors.IsNotFound)`), not here.
        }
        Commands::Create {
            file,
            recursive,
            kustomize,
            selector,
            flags,
            edit,
            windows_line_endings,
            raw,
            record,
            namespace,
            subcommand,
            args,
        } => {
            // `-n` after `create` is this command's own field.
            let enforce_namespace = enforce_namespace || namespace.is_some();
            let namespace = namespace.unwrap_or_else(|| default_namespace.clone());
            // The subcommands have none of these flags (create.go), so cobra
            // reports them as unknown. The rest of `flags` are global, and
            // were parsed with the subcommand's.
            if subcommand.is_some() {
                let unknown = [
                    ("filename", !file.is_empty()),
                    ("kustomize", kustomize.is_some()),
                    ("recursive", recursive),
                    ("selector", selector.is_some()),
                    ("record", record.is_some()),
                    ("edit", edit),
                    ("windows-line-endings", windows_line_endings.is_some()),
                    ("raw", raw.is_some()),
                ];
                if let Some((name, _)) = unknown.iter().find(|(_, given)| *given) {
                    anyhow::bail!("unknown flag: --{name}");
                }
            }
            if !file.is_empty() || kustomize.is_some() {
                // create.go Complete.
                if !args.is_empty() {
                    anyhow::bail!("Unexpected args: [{}]", args.join(" "));
                }
                let a = commands::create::CreateFileArgs {
                    files: file,
                    recursive,
                    kustomize,
                    selector,
                    namespace,
                    enforce_namespace,
                    flags: *flags,
                    recorder: recorder(record),
                };
                let out = &mut std::io::stdout();
                if let Some(uri) = raw.as_deref().filter(|r| !r.is_empty()) {
                    commands::create_edit::raw(&client, &a, uri, edit, out).await?;
                } else if edit {
                    // `editorEnvs`.
                    let editor = commands::edit::Editor::new_default(&["KUBE_EDITOR", "EDITOR"]);
                    commands::create_edit::edit_on_create(
                        &client,
                        &a,
                        &editor,
                        windows_line_endings.unwrap_or(cfg!(windows)),
                        out,
                    )
                    .await?;
                } else {
                    commands::create::execute(&client, &a, out).await?;
                }
            } else {
                // The inline form takes no flags; refuse rather than drop them.
                let defaults = types::CreateFlags::default();
                if subcommand.is_none()
                    && !args.is_empty()
                    && (recursive
                        || selector.is_some()
                        || record.is_some()
                        || edit
                        || windows_line_endings.is_some()
                        || raw.is_some()
                        || flags.dry_run != defaults.dry_run
                        || flags.output != defaults.output
                        || flags.save_config != defaults.save_config
                        || flags.validate != defaults.validate
                        || flags.field_manager != defaults.field_manager)
                {
                    anyhow::bail!("flags must follow the arguments of `kubectl create`");
                }
                if let Some(ref sub) = subcommand {
                    commands::create::execute_subcommand(
                        &client,
                        sub,
                        &namespace,
                        enforce_namespace,
                    )
                    .await?;
                } else if !args.is_empty() {
                    commands::create::execute_inline(&client, &args, &namespace, enforce_namespace)
                        .await?;
                } else {
                    // create.go Validate -> RequireFilenameOrKustomize
                    anyhow::bail!("must specify one of -f and -k");
                }
            }
        }
        Commands::Delete {
            resource_type,
            names,
            filename,
            recursive,
            kustomize,
            interactive,
            raw,
            namespace,
            selector,
            field_selector,
            all,
            all_namespaces,
            ignore_not_found,
            now,
            force,
            grace_period,
            cascade,
            dry_run,
            wait,
            timeout,
            output,
        } => {
            // `cmdutil.GetDryRunStrategy`: an invalid value is an error,
            // never a real delete.
            use commands::drain::DryRunStrategy;
            let dry_run = DryRunStrategy::parse(dry_run.as_deref().unwrap_or("none"))?;
            let mut opts = commands::delete::DeleteOptions {
                grace_period: commands::delete::DeleteOptions::complete_grace(
                    now,
                    force,
                    grace_period,
                )?,
                force,
                cascade: commands::delete::CascadeStrategy::from_str_value(&cascade)?,
                dry_run: dry_run == DryRunStrategy::Server,
                client_dry_run: dry_run == DryRunStrategy::Client,
                wait,
                output,
                ignore_not_found: false,
                timeout: Some(commands::exec::parse_go_duration(&timeout)?),
            };
            opts.resolve();
            let args = commands::delete::DeleteArgs {
                resource_type,
                names,
                filenames: filename,
                recursive,
                kustomize,
                enforce_namespace: enforce_namespace || namespace.is_some(),
                namespace: namespace.unwrap_or_else(|| default_namespace.clone()),
                all_namespaces,
                selector,
                field_selector,
                all,
                ignore_not_found,
            };
            commands::delete::validate_selectors(&args)?;
            if let Some(raw) = raw.as_deref().filter(|r| !r.is_empty()) {
                commands::delete::validate_raw(
                    raw,
                    &args.filenames,
                    args.recursive,
                    opts.output.as_deref(),
                    interactive,
                )?;
                let file = args.filenames.first().map(String::as_str);
                let mut out = std::io::stdout();
                commands::delete::raw(&client, raw, file, &mut out).await?;
            } else {
                let mut input = std::io::BufReader::new(std::io::stdin());
                let mut out = std::io::stdout();
                let prompt = interactive.then_some(commands::delete::Prompt {
                    input: &mut input,
                    out: &mut out,
                });
                commands::delete::run_with_prompt(&client, &args, &opts, prompt).await?;
            }
        }
        Commands::Apply {
            mut file,
            kustomize,
            namespace,
            dry_run,
            server_side,
            force,
            cascade,
            grace_period,
            timeout,
            wait: _,
            overwrite,
            openapi_patch,
            force_conflicts,
            selector,
            all,
            prune,
            prune_allowlist,
            recursive,
            field_manager,
            subresource,
            output,
            validate,
            record,
            subcommand,
        } => {
            // `-k` (builder.go:153): apply the built kustomization (apply.go uses
            // `FilenameOptions.Kustomize`); the result is staged in a temp
            // file that lives until the apply finishes.
            let _kustomized;
            if let Some(dir) = kustomize.as_deref() {
                if !file.is_empty() || recursive {
                    anyhow::bail!("only one of -f or -k can be specified");
                }
                let yaml =
                    commands::kustomize::build_yaml_preferring_external(std::path::Path::new(dir))?;
                let mut tmp = tempfile::Builder::new()
                    .prefix("kustomize-")
                    .suffix(".yaml")
                    .tempfile()?;
                std::io::Write::write_all(&mut tmp, yaml.as_bytes())?;
                file.push(tmp.path().to_string_lossy().to_string());
                _kustomized = tmp;
            }
            if let Some(sub) = subcommand {
                let record = match &sub {
                    ApplyCommands::EditLastApplied { record, .. } => *record,
                    _ => None,
                };
                commands::apply::execute_subcommand(
                    &client,
                    sub,
                    namespace.as_deref().unwrap_or(&default_namespace),
                    enforce_namespace,
                    &recorder(record),
                )
                .await?;
            } else if !file.is_empty() {
                let options = commands::apply::ApplyOptions {
                    files: file,
                    namespace: namespace.clone(),
                    dry_run: dry_run.clone(),
                    server_side,
                    force,
                    delete: commands::apply_patcher::DeleteSettings {
                        cascade: commands::delete::CascadeStrategy::from_str_value(&cascade)?,
                        grace_period: Some(grace_period),
                    },
                    timeout: kubernetes_rs_kubectl::config_flags::parse_timeout(&timeout)
                        .map_err(anyhow::Error::msg)?,
                    overwrite,
                    openapi_patch,
                    force_conflicts,
                    recursive,
                    subresource: subresource.clone().unwrap_or_default(),
                    // `GetApplyFieldManagerFlag` (apply.go).
                    field_manager: field_manager.unwrap_or_else(|| {
                        if server_side {
                            "kubectl".to_string()
                        } else {
                            "kubectl-client-side-apply".to_string()
                        }
                    }),
                    output: output.clone(),
                    // `cmdutil.GetValidationDirective`: `--validate` defaults to strict.
                    validate: validate.clone().or_else(|| Some("strict".to_string())),
                    recorder: recorder(record),
                    selector,
                    all,
                    prune,
                    prune_allowlist,
                };
                commands::apply::execute_with_options(&client, &options).await?;
            } else {
                anyhow::bail!("Either --filename/-f or a subcommand must be provided");
            }
        }
        Commands::Replace {
            file,
            recursive,
            kustomize,
            output,
            show_managed_fields,
            subresource,
            namespace: _namespace,
            dry_run,
            force,
            timeout,
            grace_period,
            cascade,
            wait,
            raw,
            save_config,
            field_manager,
            validate,
            record,
        } => {
            let opts = commands::replace::ReplaceOptions {
                validate: commands::create_common::get_validation_directive(&validate)?.into(),
                grace_period: Some(grace_period),
                cascade: commands::delete::CascadeStrategy::from_str_value(&cascade)?,
                wait,
                raw,
                dry_run,
                force,
                save_config,
                field_manager,
                timeout: match timeout.as_deref() {
                    Some(t) => kubernetes_rs_kubectl::config_flags::parse_timeout(t)
                        .map_err(anyhow::Error::msg)?,
                    None => std::time::Duration::ZERO,
                },
                // `ToRawKubeConfigLoader().Namespace()`: enforce only when `-n` was passed.
                namespace: default_namespace.clone(),
                enforce_namespace: cli.config_flags.namespace.is_some(),
                recorder: recorder(record),
                recursive,
                kustomize,
                output,
                show_managed_fields,
                subresource,
            }
            .complete();
            commands::replace::validate_filenames(&file, &opts).map_err(anyhow::Error::msg)?;
            commands::replace::validate_options(&opts).map_err(anyhow::Error::msg)?;
            commands::replace::execute_with(&client, &file, &opts).await?;
        }
        Commands::Run {
            name,
            image,
            port,
            env,
            labels,
            restart,
            namespace,
            command,
            dry_run,
            annotations,
            image_pull_policy,
            privileged,
            overrides,
            override_type,
            extra_args,
            record,
            stdin,
            tty,
            attach,
            leave_stdin_open,
            rm,
            expose,
            quiet,
            pod_running_timeout,
        } => {
            // run.go:222-224: -i attaches unless --attach says otherwise.
            let options = commands::run_attach::RunOptions {
                attach: attach.unwrap_or(stdin),
                expose,
                remove: rm,
                quiet,
                timeout: commands::exec::pod_running_timeout(&pod_running_timeout)?,
            };
            // `DirectClientConfig.Namespace()` (client_config.go:399-406): enforce
            // only for a non-empty `-n` override.
            let enforce_namespace = namespace.as_deref().is_some_and(|ns| !ns.is_empty())
                || cli
                    .config_flags
                    .namespace
                    .as_deref()
                    .is_some_and(|ns| !ns.is_empty());
            commands::run::execute(
                &client,
                namespace.as_deref().unwrap_or(&default_namespace),
                enforce_namespace,
                commands::run::RunPodParams {
                    name,
                    image,
                    port,
                    env,
                    labels,
                    annotations,
                    restart,
                    image_pull_policy,
                    privileged,
                    overrides,
                    override_type,
                    command,
                    args: extra_args,
                    recorder: recorder(record),
                    stdin,
                    tty,
                    leave_stdin_open,
                    ..Default::default()
                },
                dry_run.as_deref(),
                options,
            )
            .await
            .map_err(remote_command_exit)?;
        }
        Commands::Describe {
            resources,
            namespace,
            selector,
            all_namespaces,
            show_events,
            chunk_size,
            filename,
            recursive,
            kustomize,
        } => {
            if resources.is_empty() && filename.is_empty() && kustomize.is_none() {
                anyhow::bail!("You must specify the type of resource to describe.");
            }
            let options = commands::describe::DescribeOptions {
                args: resources,
                namespace: namespace.unwrap_or_else(|| default_namespace.clone()),
                // describe.go:114: -A ignores an explicit namespace.
                enforce_namespace: enforce_namespace && !all_namespaces,
                filenames: filename,
                recursive,
                kustomize,
                selector,
                all_namespaces,
                settings: commands::describe::DescriberSettings {
                    show_events,
                    chunk_size,
                },
            };
            commands::describe::run(&client, &options).await?;
        }
        Commands::Logs {
            resources,
            namespace,
            container,
            follow,
            tail,
            timestamps,
            since_time,
            since,
            previous,
            selector,
            all_containers,
            all_pods,
            prefix,
            limit_bytes,
            ignore_errors,
            max_log_requests,
            pod_running_timeout,
            insecure_skip_tls_verify_backend,
        } => {
            let mut args = commands::logs::LogsArgs {
                resources,
                namespace: namespace.unwrap_or_else(|| default_namespace.clone()),
                selector,
                container,
                all_containers,
                all_pods,
                prefix,
                follow,
                previous,
                timestamps,
                limit_bytes,
                tail,
                since_time,
                since,
                ignore_errors,
                max_log_requests,
                pod_running_timeout: commands::exec::pod_running_timeout(&pod_running_timeout)?,
                insecure_skip_tls_verify_backend,
            };
            commands::logs::execute(&client, &mut args).await?;
        }
        Commands::Exec {
            pod_name,
            filename,
            pod_running_timeout,
            quiet,
            container,
            namespace,
            tty,
            stdin,
            command,
        } => {
            // ExecOptions.Validate
            if pod_name.is_none() && filename.is_empty() {
                anyhow::bail!("pod, type/name or --filename must be specified");
            }
            let timeout = commands::exec::pod_running_timeout(&pod_running_timeout)?;
            let target = commands::exec::Target {
                resource_name: pod_name.as_deref(),
                filenames: &filename,
                namespace: namespace.as_deref().unwrap_or(&default_namespace),
                timeout,
                enforce_namespace: enforce_namespace || namespace.is_some(),
            };
            commands::exec::execute(
                &client,
                &target,
                container.as_deref(),
                &command,
                tty,
                stdin,
                quiet,
            )
            .await
            .map_err(remote_command_exit)?;
        }
        Commands::PortForward {
            pod_name,
            ports,
            namespace,
            address,
            pod_running_timeout,
        } => {
            // `len(args) < 2` (portforward.go `Complete`), before any request.
            let Some(pod_name) = pod_name.filter(|_| !ports.is_empty()) else {
                anyhow::bail!("TYPE/NAME and list of ports are required for port-forward\nSee 'kubectl port-forward -h' for help and examples");
            };
            commands::port_forward::execute_target(
                &client,
                &pod_name,
                namespace.as_deref().unwrap_or(&default_namespace),
                &ports,
                &address,
                pod_running_timeout,
            )
            .await?;
        }
        Commands::Cp {
            source,
            destination,
            container,
            no_preserve,
            retries,
            namespace,
        } => {
            commands::cp::execute_with(
                &client,
                &source,
                &destination,
                namespace.as_deref().unwrap_or(&default_namespace),
                container.as_deref(),
                no_preserve,
                retries,
            )
            .await
            .map_err(remote_command_exit)?;
        }
        Commands::Edit {
            args,
            namespace,
            filename,
            recursive,
            kustomize,
            output,
            show_managed_fields,
            output_patch,
            field_manager,
            windows_line_endings,
            subresource,
            record,
            save_config,
            validate,
        } => {
            let a = commands::edit::EditArgs {
                args,
                namespace: namespace.unwrap_or_else(|| default_namespace.clone()),
                enforce_namespace,
                filenames: filename,
                recursive,
                kustomize,
                output,
                show_managed_fields,
                output_patch,
                windows_line_endings,
                subresource,
                recorder: recorder(record),
                save_config,
                validate,
                field_manager,
                apply_mode: false,
            };
            if !commands::edit::execute(&client, &a, &mut std::io::stdout()).await? {
                std::process::exit(1);
            }
        }
        Commands::Patch {
            args,
            namespace,
            patch,
            patch_file,
            patch_type,
            dry_run,
            filename,
            recursive,
            kustomize,
            local,
            output,
            show_managed_fields,
            field_manager,
            subresource,
            record,
        } => {
            let a = commands::patch::PatchArgs {
                recorder: recorder(record),
                args,
                namespace: namespace.unwrap_or_else(|| default_namespace.clone()),
                enforce_namespace,
                patch,
                patch_file,
                patch_type,
                dry_run: commands::label::validate_dry_run(&dry_run)
                    .map_err(anyhow::Error::msg)?
                    .to_string(),
                filenames: filename,
                recursive,
                kustomize,
                local,
                output,
                show_managed_fields,
                field_manager,
                subresource: subresource.unwrap_or_default(),
            };
            commands::patch::execute(&client, &a, &mut std::io::stdout()).await?;
        }
        Commands::Scale {
            args,
            replicas,
            current_replicas,
            resource_version,
            all,
            selector,
            timeout,
            dry_run,
            filename,
            recursive,
            kustomize,
            output,
            namespace,
            record,
        } => {
            let a = commands::scale::ScaleArgs {
                recorder: recorder(record),
                filenames: filename,
                recursive,
                kustomize,
                output,
                args,
                namespace: namespace.unwrap_or_else(|| default_namespace.clone()),
                replicas,
                current_replicas,
                resource_version,
                all,
                selector,
                timeout: commands::exec::parse_go_duration(&timeout)?,
                // `cmdutil.GetDryRunStrategy`: an invalid value is an error,
                // never a real scale; true/unchanged mean client.
                dry_run: match dry_run {
                    None => None,
                    Some(d) => match commands::drain::DryRunStrategy::parse(&d)? {
                        commands::drain::DryRunStrategy::None => None,
                        commands::drain::DryRunStrategy::Client => Some("client".to_string()),
                        commands::drain::DryRunStrategy::Server => Some("server".to_string()),
                    },
                },
            };
            commands::scale::execute(&client, &a).await?;
        }
        Commands::Expose {
            args,
            filename,
            recursive,
            kustomize,
            port,
            target_port,
            protocol,
            name,
            service_type,
            selector,
            labels,
            external_ip,
            load_balancer_ip,
            session_affinity,
            cluster_ip,
            overrides,
            override_type,
            output,
            show_managed_fields,
            save_config,
            dry_run,
            field_manager,
            record,
            namespace,
        } => {
            let options = commands::expose::ExposeOptions {
                args,
                enforce_namespace: cli.config_flags.namespace.is_some(),
                namespace: namespace.unwrap_or_else(|| default_namespace.clone()),
                filenames: filename,
                recursive,
                kustomize,
                port: port.unwrap_or_default(),
                target_port: target_port.unwrap_or_default(),
                protocol: protocol.unwrap_or_default(),
                name: name.unwrap_or_default(),
                service_type: service_type.unwrap_or_default(),
                selector: selector.unwrap_or_default(),
                labels: labels.unwrap_or_default(),
                external_ip: external_ip.unwrap_or_default(),
                load_balancer_ip: load_balancer_ip.unwrap_or_default(),
                session_affinity: session_affinity.unwrap_or_default(),
                cluster_ip: cluster_ip.unwrap_or_default(),
                overrides,
                override_type,
                dry_run: commands::create_common::get_dry_run_strategy(&dry_run)?,
                output,
                save_config,
                show_managed_fields,
                field_manager,
                recorder: recorder(record),
            };
            commands::expose::execute(&client, &options, &mut std::io::stdout()).await?;
        }
        Commands::Attach {
            resources,
            pod_running_timeout,
            quiet,
            container,
            namespace,
            tty,
            stdin,
        } => {
            let timeout = commands::exec::pod_running_timeout(&pod_running_timeout)?;
            let resource_name = commands::attach::resource_name(&resources)?;
            let target = commands::exec::Target {
                resource_name: Some(&resource_name),
                filenames: &[],
                namespace: namespace.as_deref().unwrap_or(&default_namespace),
                timeout,
                enforce_namespace: false,
            };
            commands::attach::execute(&client, &target, container.as_deref(), tty, stdin, quiet)
                .await
                .map_err(remote_command_exit)?;
        }
        Commands::Set { command } => {
            let recorder = recorder(command.record());
            commands::set::execute_set(
                &client,
                command,
                &default_namespace,
                enforce_namespace,
                &recorder,
            )
            .await?;
        }
        Commands::Taint {
            args,
            selector,
            all,
            overwrite,
            dry_run,
            output,
            field_manager,
            validate,
            show_managed_fields,
        } => {
            let dry_run =
                commands::label::validate_dry_run(&dry_run).map_err(anyhow::Error::msg)?;
            let taint = commands::taint::TaintArgs {
                args,
                selector,
                all,
                overwrite,
                dry_run: dry_run.to_string(),
                output,
                field_manager,
                validate,
                show_managed_fields,
            };
            commands::taint::execute(&client, &default_namespace, &taint, &mut std::io::stdout())
                .await?;
        }
        Commands::Drain {
            nodes,
            force,
            ignore_daemonsets,
            delete_emptydir_data,
            grace_period,
            timeout,
            pod_selector,
            disable_eviction,
            skip_wait_for_delete_timeout,
            chunk_size,
            dry_run,
            selector,
        } => {
            let flags = commands::drain::DrainFlags {
                force,
                ignore_daemonsets,
                delete_emptydir_data,
                grace_period,
                timeout,
                pod_selector,
                disable_eviction,
                skip_wait_for_delete_timeout,
                chunk_size,
                dry_run,
                selector,
                namespace: default_namespace.clone(),
                verbosity: vmodule.verbosity(cli.verbosity, "drain"),
            };
            commands::drain::execute_drain(&client, &nodes, &flags).await?;
        }
        Commands::Cordon {
            nodes,
            dry_run,
            selector,
        } => {
            let flags = commands::drain::DrainFlags {
                dry_run,
                selector,
                namespace: default_namespace.clone(),
                ..Default::default()
            };
            commands::drain::execute_cordon(&client, &nodes, &flags).await?;
        }
        Commands::Uncordon {
            nodes,
            dry_run,
            selector,
        } => {
            let flags = commands::drain::DrainFlags {
                dry_run,
                selector,
                namespace: default_namespace.clone(),
                ..Default::default()
            };
            commands::drain::execute_uncordon(&client, &nodes, &flags).await?;
        }
        Commands::Rollout { command } => {
            commands::rollout::execute(&client, command, &default_namespace, enforce_namespace)
                .await?;
        }
        Commands::Top { command } => {
            commands::top::execute(&client, command, &default_namespace).await?;
        }
        Commands::Label {
            args,
            namespace,
            filename,
            recursive,
            kustomize,
            selector,
            field_selector,
            all,
            all_namespaces,
            local,
            overwrite,
            resource_version,
            dry_run,
            list,
            field_manager,
            output,
            show_managed_fields,
            record,
        } => {
            let a = commands::pair_command::PairArgs {
                args,
                namespace: namespace.unwrap_or_else(|| default_namespace.clone()),
                enforce_namespace,
                filenames: filename,
                recursive,
                kustomize,
                selector,
                field_selector,
                all,
                all_namespaces,
                local,
                overwrite,
                resource_version,
                dry_run,
                list,
                field_manager,
                output,
                show_managed_fields,
                recorder: recorder(record),
            };
            commands::label::execute(&client, &a, &mut std::io::stdout()).await?;
        }
        Commands::Annotate {
            args,
            namespace,
            filename,
            recursive,
            kustomize,
            selector,
            field_selector,
            all,
            all_namespaces,
            local,
            overwrite,
            resource_version,
            dry_run,
            list,
            field_manager,
            output,
            show_managed_fields,
            record,
        } => {
            let a = commands::pair_command::PairArgs {
                args,
                namespace: namespace.unwrap_or_else(|| default_namespace.clone()),
                enforce_namespace,
                filenames: filename,
                recursive,
                kustomize,
                selector,
                field_selector,
                all,
                all_namespaces,
                local,
                overwrite,
                resource_version,
                dry_run,
                list,
                field_manager,
                output,
                show_managed_fields,
                recorder: recorder(record),
            };
            commands::annotate::execute(&client, &a, &mut std::io::stdout()).await?;
        }
        Commands::Explain {
            output,
            resource,
            api_version,
            recursive,
        } => {
            let resource = match commands::explain::validate(&resource) {
                Ok(resource) => resource,
                Err(e) => {
                    eprintln!("error: {e}");
                    std::process::exit(1);
                }
            };
            commands::explain::run_explain(
                &client,
                resource,
                api_version.as_deref(),
                recursive,
                &output,
            )
            .await?;
        }
        Commands::Wait {
            resource,
            filename,
            recursive,
            field_selector,
            for_condition,
            all,
            all_namespaces,
            namespace,
            timeout,
            selector,
            output,
            show_managed_fields,
        } => {
            commands::wait::execute(
                &client,
                &commands::wait::WaitArgs {
                    resources: &resource,
                    for_condition: for_condition.as_deref().unwrap_or(""),
                    namespace: namespace.as_deref().unwrap_or(&default_namespace),
                    enforce_namespace: cli.config_flags.namespace.is_some(),
                    filenames: &filename,
                    recursive,
                    field_selector: field_selector.as_deref(),
                    all_namespaces,
                    all,
                    timeout: &timeout,
                    selector: selector.as_deref(),
                    output: output.as_deref().unwrap_or(""),
                    show_managed_fields,
                },
            )
            .await?;
        }
        Commands::Diff {
            mut file,
            kustomize,
            selector,
            prune,
            prune_allowlist,
            concurrency,
            recursive,
            server_side,
            force_conflicts,
            field_manager,
            show_managed_fields,
            namespace,
        } => {
            let failed = |err: anyhow::Error| -> ! {
                eprintln!("error: {err}");
                std::process::exit(2);
            };
            // `-k` (builder.go): diff the built kustomization.
            let mut _kustomized = None;
            if let Some(dir) = kustomize.as_deref() {
                if !file.is_empty() || recursive {
                    failed(anyhow::anyhow!("only one of -f or -k can be specified"));
                }
                match commands::diff::build_kustomization(std::path::Path::new(dir)) {
                    Ok(built) => {
                        file.push(built.path().to_string_lossy().into_owned());
                        _kustomized = Some(built);
                    }
                    Err(e) => failed(e),
                }
            }
            let opts = commands::diff::DiffOptions {
                files: file,
                recursive,
                server_side,
                field_manager: commands::diff::apply_field_manager(
                    field_manager.as_deref(),
                    server_side,
                ),
                force_conflicts,
                show_managed_fields,
                selector,
                prune,
                prune_allowlist,
                concurrency: usize::try_from(concurrency).unwrap_or(0),
            };
            let mut program = commands::diff::DiffProgram {
                out: Box::new(std::io::stdout()),
                err_out: Box::new(std::io::stderr()),
            };
            let ns = namespace.as_deref().unwrap_or(&default_namespace);
            if let Err(err) = commands::diff::execute(&client, &opts, ns, &mut program).await {
                // `kubectl diff` propagates the exit status of diff: 1 means
                // differences were found (no message), anything else is an
                // error, exit status 2 (NewCmdDiff Run, CheckDiffErr).
                if commands::diff::diff_error(&err).is_some() {
                    std::process::exit(1);
                }
                eprintln!("error: {err}");
                std::process::exit(2);
            }
        }
        Commands::Auth { command } => {
            commands::auth::execute(&client, command, &default_namespace, enforce_namespace)
                .await?;
        }
        Commands::ApiResources {
            namespaced,
            api_group,
            no_headers,
            output,
            verbs,
            sort_by,
            cached,
            categories,
            args,
        } => {
            // `APIResourceOptions.Complete`
            if !args.is_empty() {
                eprintln!(
                    "error: unexpected arguments: [{}]\nSee 'kubectl api-resources -h' for help and examples",
                    args.join(" ")
                );
                std::process::exit(1);
            }
            let options = commands::api_resources::ApiResourceOptions {
                namespaced: namespaced.unwrap_or(true),
                ns_changed: namespaced.is_some(),
                group_changed: api_group.is_some(),
                api_group: api_group.unwrap_or_default(),
                no_headers,
                output: output.unwrap_or_default(),
                verbs,
                sort_by: sort_by.unwrap_or_default(),
                cached,
                categories,
            };
            commands::api_resources::execute_with_options(&client, &options).await?;
        }
        Commands::ApiVersions { args } => {
            // `CheckErr`
            let out = &mut std::io::stdout();
            if let Err(e) = commands::api_versions::execute(&client, &args, out).await {
                eprintln!("error: {e}");
                std::process::exit(1);
            }
        }
        Commands::Config { .. } => unreachable!("handled before the client is built"),
        Commands::ClusterInfo { command: None } => {
            commands::cluster_info::execute(
                &client,
                cli.config_flags.namespace.as_deref(),
                &mut std::io::stdout(),
            )
            .await?;
        }
        Commands::ClusterInfo {
            command:
                Some(ClusterInfoCommands::Dump {
                    output,
                    output_directory,
                    namespaces,
                    all_namespaces,
                    show_managed_fields,
                    pod_running_timeout,
                }),
        } => {
            // Upstream parses `--pod-running-timeout` and then hands the log
            // requests its fixed `timeout`, so only the value is checked.
            commands::exec::pod_running_timeout(&pod_running_timeout)?;
            let a = commands::cluster_info::DumpArgs {
                output,
                output_directory,
                namespaces,
                all_namespaces,
                namespace: default_namespace.clone(),
                show_managed_fields,
            };
            commands::cluster_info::dump(&client, &a, &mut std::io::stdout()).await?;
        }
        Commands::Proxy {
            port,
            address,
            accept_paths,
            reject_paths,
            accept_hosts,
            reject_methods,
            disable_filter,
            api_prefix,
            append_server_path,
            unix_socket,
            www,
            www_prefix,
            keepalive,
        } => {
            commands::proxy::validate(port, unix_socket.as_deref())?;
            if let Some(warning) = www.as_deref().and_then(commands::proxy::static_dir_warning) {
                eprintln!("{warning}");
            }
            if let Some(warning) =
                commands::proxy::server_path_warning(client.base_url(), append_server_path)
            {
                eprintln!("{warning}");
            }
            let on_unix_socket = unix_socket.as_deref().is_some_and(|s| !s.is_empty());
            let proxy_config = commands::proxy::ProxyConfig {
                address,
                port,
                client: client.shared(),
                append_server_path,
                api_prefix,
                unix_socket,
                static_dir: www,
                static_prefix: www_prefix,
                keepalive,
            };
            // proxy.go `Complete` (:166-182): --disable-filter drops the
            // filter (with a warning); otherwise it is built from the flags
            // (`MakeRegexpArrayOrDie`).
            let filter = if disable_filter {
                if !on_unix_socket {
                    eprintln!(
                        "Request filter disabled, your proxy is vulnerable to XSRF attacks, please be cautious"
                    );
                }
                None
            } else {
                Some(
                    commands::proxy::FilterServer::new(
                        &accept_paths,
                        &reject_paths,
                        &accept_hosts,
                        &reject_methods,
                    )
                    .map_err(|e| anyhow::anyhow!("Invalid regular expression: {e}"))?,
                )
            };
            commands::proxy::execute_with_filter(proxy_config, filter).await?;
        }
        Commands::Autoscale {
            args,
            filename,
            recursive,
            kustomize,
            output,
            show_managed_fields,
            save_config,
            cpu,
            memory,
            max,
            min,
            cpu_percent,
            hpa_name,
            dry_run,
            field_manager,
            record,
            namespace,
        } => {
            let options = commands::autoscale::AutoscaleOptions {
                args,
                enforce_namespace: cli.config_flags.namespace.is_some(),
                namespace: namespace.unwrap_or_else(|| default_namespace.clone()),
                filenames: filename,
                recursive,
                kustomize,
                min: min.unwrap_or(-1),
                max,
                cpu_percent: cpu_percent.unwrap_or(-1),
                cpu: cpu.unwrap_or_default(),
                memory: memory.unwrap_or_default(),
                name: hpa_name.unwrap_or_default(),
                dry_run: commands::create_common::get_dry_run_strategy(&dry_run)?,
                output,
                save_config,
                show_managed_fields,
                field_manager,
                recorder: recorder(record),
            };
            commands::autoscale::execute(&client, &options).await?;
        }
        Commands::Debug {
            targets,
            filename,
            custom,
            image,
            container,
            stdin,
            attach,
            tty,
            target_container,
            namespace,
            arguments_only,
            env,
            image_pull_policy,
            command,
            copy_to,
            replace,
            same_node,
            set_image,
            share_processes,
            profile,
            keep_labels,
            keep_annotations,
            keep_liveness,
            keep_readiness,
            keep_startup,
            keep_init_containers,
            quiet,
        } => {
            // `explicitNamespace`: only a non-empty `-n` override.
            let enforce_namespace = namespace.as_deref().is_some_and(|ns| !ns.is_empty())
                || cli
                    .config_flags
                    .namespace
                    .as_deref()
                    .is_some_and(|ns| !ns.is_empty());
            commands::debug::execute_with(
                &client,
                &targets,
                namespace.as_deref().unwrap_or(&default_namespace),
                &image,
                container.as_deref(),
                &command,
                &commands::debug::DebugContainerOptions {
                    interactive: stdin,
                    attach,
                    tty,
                    target_container,
                    args_only: arguments_only,
                    env,
                    pull_policy: image_pull_policy,
                    container: String::new(),
                    copy_to,
                    replace,
                    same_node,
                    set_images: set_image,
                    share_processes,
                    profile,
                    keep: Some(commands::debug::profiles::KeepFlags {
                        labels: keep_labels,
                        annotations: keep_annotations,
                        liveness: keep_liveness,
                        readiness: keep_readiness,
                        startup: keep_startup,
                        init_containers: keep_init_containers,
                    }),
                    quiet,
                    custom,
                    filenames: filename,
                    enforce_namespace,
                },
            )
            .await?;
        }
        Commands::Events {
            namespace,
            all_namespaces,
            for_object,
            types,
            // `EventsOptions.Run` uses `DefaultChunkSize` whatever the flag says.
            chunk_size: _,
            watch,
            no_headers,
            output,
            show_managed_fields,
        } => {
            let ns = namespace.as_deref().unwrap_or(&default_namespace);
            commands::events::execute(
                &client,
                ns,
                all_namespaces,
                for_object.as_deref(),
                &types,
                watch,
                no_headers,
                output.as_deref(),
                show_managed_fields,
            )
            .await?;
        }
        Commands::Certificate { command } => {
            let (decision, args) = match command {
                CertificateCommands::Approve(args) => {
                    (commands::certificate::Decision::Approve, args)
                }
                CertificateCommands::Deny(args) => (commands::certificate::Decision::Deny, args),
            };
            let mut out = std::io::stdout();
            commands::certificate::execute(&client, decision, &args, &mut out).await?;
        }
        Commands::Completion { shell } => {
            commands::completion::execute(&shell)?;
        }
        Commands::Help { command } => {
            commands::help::execute::<Cli>(command.as_deref())?;
        }
        Commands::Options {} => {
            commands::options::execute(
                &cli_command(),
                kubernetes_rs_kubectl::term::stdout_width(),
                &mut std::io::stdout(),
            )?;
        }
        Commands::Kustomize { dir, options } => {
            commands::kustomize::execute(&dir, &options)?;
        }
        Commands::Plugin { command } => match command {
            PluginCommands::List { name_only } => {
                use clap::CommandFactory;
                let path = std::env::var("PATH").unwrap_or_default();
                // `cmdutil.CheckErr`: the error text as is, then exit 1.
                if let Err(e) = commands::plugin::PluginListOptions::new(name_only, &path).run(
                    &Cli::command(),
                    &mut std::io::stdout().lock(),
                    &mut std::io::stderr(),
                ) {
                    eprint!("{e}");
                    std::process::exit(1);
                }
            }
        },
        Commands::Alpha { .. } => unreachable!("handled before the client is built"),
        Commands::Version {
            client: client_only,
            output,
        } => {
            commands::version::execute(
                &client,
                client_only,
                output.as_deref(),
                cli_warnings_as_errors,
            )
            .await?;
        }
    }

    // PersistentPostRunE (cmd.go:200-212)
    if cli_warnings_as_errors {
        match warning_writer.warning_count() {
            0 => {}
            1 => anyhow::bail!("1 warning received"),
            n => anyhow::bail!("{n} warnings received"),
        }
    }
    Ok(())
}

#[cfg(test)]
mod proxy_flag_tests {
    use super::*;
    use clap::CommandFactory;

    /// The clap tree is large; build it on a bigger stack than the 2 MiB
    /// default test thread.
    fn big_stack(f: impl FnOnce() + Send + 'static) {
        std::thread::Builder::new()
            .stack_size(32 * 1024 * 1024)
            .spawn(f)
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn record_is_accepted_and_records_the_command_line() {
        big_stack(|| {
            let argv: Vec<String> = [
                "kubectl",
                "scale",
                "deploy/web",
                "--replicas=2",
                "--record",
                "-n",
                "ns",
            ]
            .map(String::from)
            .to_vec();
            let cli = Cli::try_parse_from(&argv).unwrap();
            assert!(matches!(
                cli.command,
                Commands::Scale {
                    record: Some(true),
                    ..
                }
            ));
            assert_eq!(
                parse_command_arguments(&Cli::command(), &argv),
                "kubectl scale deploy/web --replicas=2 --record=true --namespace=ns"
            );
        });
    }

    #[test]
    fn proxy_filter_flags_default_to_upstream_values() {
        big_stack(|| {
            let cli = Cli::try_parse_from(["kubectl", "proxy"]).unwrap();
            let Commands::Proxy {
                accept_paths,
                reject_paths,
                accept_hosts,
                reject_methods,
                disable_filter,
                ..
            } = cli.command
            else {
                panic!("not proxy");
            };
            assert_eq!(accept_paths, "^.*");
            assert_eq!(
                reject_paths,
                "^/api/.*/pods/.*/exec,^/api/.*/pods/.*/attach,^/api/.*/nodes/.*/proxy/run"
            );
            assert_eq!(accept_hosts, "^localhost$,^127\\.0\\.0\\.1$,^\\[::1\\]$");
            assert_eq!(reject_methods, "^$");
            assert!(!disable_filter);
        });
    }

    #[test]
    fn proxy_keepalive_is_a_go_duration() {
        big_stack(|| {
            for (args, nanos) in [
                (&["kubectl", "proxy"][..], 0),
                (&["kubectl", "proxy", "--keepalive", "1m"], 60_000_000_000),
                (&["kubectl", "proxy", "--keepalive", "-1s"], -1_000_000_000),
            ] {
                let cli = Cli::try_parse_from(args).unwrap();
                let Commands::Proxy { keepalive, .. } = cli.command else {
                    panic!("not proxy");
                };
                assert_eq!(keepalive, nanos);
            }
        });
    }

    #[test]
    fn proxy_filter_flags_parse_all_five() {
        big_stack(|| {
            let cli = Cli::try_parse_from([
                "kubectl",
                "proxy",
                "--accept-paths=^/api/",
                "--reject-paths=^/api/v1/secrets",
                "--accept-hosts=^example\\.com$",
                "--reject-methods=^POST$,^PUT$",
                "--disable-filter",
            ])
            .unwrap();
            let Commands::Proxy {
                accept_paths,
                reject_paths,
                accept_hosts,
                reject_methods,
                disable_filter,
                ..
            } = cli.command
            else {
                panic!("not proxy");
            };
            assert_eq!(accept_paths, "^/api/");
            assert_eq!(reject_paths, "^/api/v1/secrets");
            assert_eq!(accept_hosts, "^example\\.com$");
            assert_eq!(reject_methods, "^POST$,^PUT$");
            assert!(disable_filter);
        });
    }

    #[test]
    fn proxy_help_lists_filter_flags() {
        big_stack(|| {
            let mut cmd = Cli::command();
            let help = cmd
                .find_subcommand_mut("proxy")
                .unwrap()
                .render_long_help()
                .to_string();
            for f in [
                "--accept-paths",
                "--reject-paths",
                "--accept-hosts",
                "--reject-methods",
                "--disable-filter",
            ] {
                assert!(help.contains(f), "{f} missing:\n{help}");
            }
        });
    }
}
