//! The `KubeletConfiguration` flags of `AddKubeletConfigFlags`
//! (cmd/kubelet/app/options/options.go:324-500, release-1.35) whose settings
//! the kubelet reads from the merged configuration.
//!
//! They are applied over the config file, or over the defaults without one, as
//! `kubeletConfigFlagPrecedence` does (cmd/kubelet/app/server.go:405-431).

use crate::config::KubeletConfiguration;
use crate::eviction::parse_map_string_string;
use kubernetes_rs_common::go_duration::parse_go_duration;
use kubernetes_rs_common::resources::Taint;
use kubernetes_rs_validation_base::metav1::{is_qualified_name, is_valid_label_value};
use std::collections::{BTreeMap, HashMap, HashSet};

/// Each field is unset unless the flag was given, so that only an explicit flag
/// overrides the file.
#[derive(clap::Args, Debug, Clone, Default, PartialEq)]
pub struct ConfigFlags {
    /// Max period between synchronizing running containers and config
    /// (upstream `--sync-frequency`).
    #[arg(long, value_parser = parse_go_duration, allow_hyphen_values = true)]
    pub sync_frequency: Option<i64>,

    /// Duration between checking config files for new data.
    #[arg(long, value_parser = parse_go_duration, allow_hyphen_values = true)]
    pub file_check_frequency: Option<i64>,

    /// Duration between checking http for new data.
    #[arg(long, value_parser = parse_go_duration, allow_hyphen_values = true)]
    pub http_check_frequency: Option<i64>,

    /// URL for accessing additional Pod specifications to run.
    #[arg(long, value_name = "URL")]
    pub manifest_url: Option<String>,

    /// Comma-separated `header:value` pairs sent to `--manifest-url`. May be
    /// repeated.
    #[arg(long, value_name = "header:value", value_parser = header_pairs_flag)]
    pub manifest_url_header: Vec<String>,

    /// How often the kubelet posts the node status.
    #[arg(long, value_parser = parse_go_duration, allow_hyphen_values = true)]
    pub node_status_update_frequency: Option<i64>,

    /// The maximum number of images in `Node.Status.Images`; -1 for no cap.
    #[arg(long, allow_negative_numbers = true)]
    pub node_status_max_images: Option<i32>,

    /// Timeout of all runtime requests except pull, logs, exec and attach.
    #[arg(long, value_parser = parse_go_duration, allow_hyphen_values = true)]
    pub runtime_request_timeout: Option<i64>,

    /// Interval of the volume disk usage calculation; negative to disable.
    #[arg(long, value_parser = parse_go_duration, allow_hyphen_values = true)]
    pub volume_stats_agg_period: Option<i64>,

    /// Number of Pods that can run on this kubelet.
    #[arg(long, allow_negative_numbers = true)]
    pub max_pods: Option<i32>,

    /// Number of Pods per core that can run on this kubelet; 0 for no limit.
    #[arg(long, allow_negative_numbers = true)]
    pub pods_per_core: Option<i32>,

    /// `resource=quantity` pairs reserved for non-kubernetes components. May be
    /// repeated.
    #[arg(long, value_name = "resource=quantity", value_parser = string_pairs_flag)]
    pub system_reserved: Vec<String>,

    /// `resource=quantity` pairs reserved for kubernetes system components. May
    /// be repeated.
    #[arg(long, value_name = "resource=quantity", value_parser = string_pairs_flag)]
    pub kube_reserved: Vec<String>,

    /// Disk usage percentage above which image garbage collection always runs.
    #[arg(long, allow_negative_numbers = true)]
    pub image_gc_high_threshold: Option<i32>,

    /// Disk usage percentage below which image garbage collection never runs.
    #[arg(long, allow_negative_numbers = true)]
    pub image_gc_low_threshold: Option<i32>,

    /// Minimum age for an unused image before it is garbage collected.
    #[arg(long, value_parser = parse_go_duration, allow_hyphen_values = true)]
    pub minimum_image_ttl_duration: Option<i64>,

    /// Size (e.g. 10Mi) at which a container log file is rotated.
    #[arg(long)]
    pub container_log_max_size: Option<String>,

    /// Maximum number of log files per container; at least 2.
    #[arg(long, allow_negative_numbers = true)]
    pub container_log_max_files: Option<i32>,

    /// Comma-separated `key=value:Effect` taints the node registers with.
    #[arg(long, value_name = "taints", value_parser = taints_flag)]
    pub register_with_taints: Vec<String>,

    /// Serve the endpoints for log collection and running commands.
    #[arg(long, value_name = "BOOL", num_args = 0..=1, default_missing_value = "true",
          require_equals = true, action = clap::ArgAction::Set)]
    pub enable_debugging_handlers: Option<bool>,

    /// Block profiling, when profiling is enabled.
    #[arg(long, value_name = "BOOL", num_args = 0..=1, default_missing_value = "true",
          require_equals = true, action = clap::ArgAction::Set)]
    pub contention_profiling: Option<bool>,
}

impl ConfigFlags {
    /// Whether no flag of this set was given.
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// Overwrite the fields of the explicitly set flags.
    pub fn apply(&self, config: &mut KubeletConfiguration) {
        fn set<T: Clone>(field: &mut Option<T>, flag: &Option<T>) {
            if flag.is_some() {
                field.clone_from(flag);
            }
        }
        // `SetDefaults_KubeletConfiguration` (v1beta1/defaults.go:139-148)
        // derives the report frequency from the file's update frequency before
        // the flags are parsed again: the flag must not move it.
        if self.node_status_update_frequency.is_some() {
            let report = config.effective_node_status_report_frequency();
            config.node_status_report_frequency =
                Some(i64::try_from(report.as_nanos()).unwrap_or(i64::MAX));
        }
        set(&mut config.sync_frequency, &self.sync_frequency);
        set(&mut config.file_check_frequency, &self.file_check_frequency);
        set(&mut config.http_check_frequency, &self.http_check_frequency);
        set(&mut config.static_pod_url, &self.manifest_url);
        set(
            &mut config.node_status_update_frequency,
            &self.node_status_update_frequency,
        );
        set(
            &mut config.node_status_max_images,
            &self.node_status_max_images,
        );
        set(
            &mut config.runtime_request_timeout,
            &self.runtime_request_timeout,
        );
        set(
            &mut config.volume_stats_agg_period,
            &self.volume_stats_agg_period,
        );
        set(&mut config.max_pods, &self.max_pods);
        set(&mut config.pods_per_core, &self.pods_per_core);
        set(
            &mut config.image_gc_high_threshold_percent,
            &self.image_gc_high_threshold,
        );
        set(
            &mut config.image_gc_low_threshold_percent,
            &self.image_gc_low_threshold,
        );
        set(
            &mut config.image_minimum_gc_age,
            &self.minimum_image_ttl_duration,
        );
        set(
            &mut config.container_log_max_size,
            &self.container_log_max_size,
        );
        set(
            &mut config.container_log_max_files,
            &self.container_log_max_files,
        );
        set(
            &mut config.enable_debugging_handlers,
            &self.enable_debugging_handlers,
        );
        set(
            &mut config.enable_contention_profiling,
            &self.contention_profiling,
        );
        if !self.manifest_url_header.is_empty() {
            let mut headers = BTreeMap::<String, Vec<String>>::new();
            for (name, value) in self
                .manifest_url_header
                .iter()
                .flat_map(|raw| header_pairs(raw).unwrap_or_default())
            {
                headers.entry(name).or_default().push(value);
            }
            config.static_pod_url_header = Some(headers);
        }
        if let Some(reserved) = merged_pairs(&self.system_reserved) {
            config.system_reserved = Some(reserved);
        }
        if let Some(reserved) = merged_pairs(&self.kube_reserved) {
            config.kube_reserved = Some(reserved);
        }
        // `RegisterWithTaintsVar.Set` replaces the list: the last use wins.
        if let Some(raw) = self.register_with_taints.last() {
            config.register_with_taints = Some(parse_taints(raw).unwrap_or_default());
        }
    }
}

/// `MapStringString` (component-base/cli/flag/map_string_string.go): the uses of
/// the flag accumulate into one map.
fn merged_pairs(uses: &[String]) -> Option<HashMap<String, String>> {
    (!uses.is_empty()).then(|| {
        uses.iter()
            .flat_map(|raw| parse_map_string_string(raw).unwrap_or_default())
            .collect()
    })
}

fn string_pairs_flag(raw: &str) -> Result<String, String> {
    parse_map_string_string(raw)
        .map(|_| raw.to_string())
        .map_err(|e| e.to_string())
}

/// `ColonSeparatedMultimapStringString.Set`
/// (component-base/cli/flag/colon_separated_multimap_string_string.go).
fn header_pairs(raw: &str) -> Result<Vec<(String, String)>, String> {
    raw.split(',')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            pair.split_once(':')
                .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
                .ok_or_else(|| "malformed pair, expect string:string".to_string())
        })
        .collect()
}

fn header_pairs_flag(raw: &str) -> Result<String, String> {
    header_pairs(raw).map(|_| raw.to_string())
}

/// `RegisterWithTaintsVar.Set` (pkg/util/flag/flags.go:266-286) over
/// `ParseTaints` (pkg/util/taints/taints.go:38-125). A `key-` removal spec is
/// parsed and dropped.
fn parse_taints(raw: &str) -> Result<Vec<Taint>, String> {
    let mut taints = Vec::new();
    let mut unique = HashSet::new();
    if raw.is_empty() {
        return Ok(taints);
    }
    for spec in raw.split(',') {
        if let Some(removal) = spec.strip_suffix('-') {
            parse_taint(removal)?;
            continue;
        }
        let taint = parse_taint(spec)?;
        // A taint to add needs an effect.
        if taint.effect.is_empty() {
            return Err(format!("invalid taint spec: {spec}"));
        }
        if !unique.insert((taint.key.clone(), taint.effect.clone())) {
            return Err(format!(
                "duplicated taints with the same key and effect: {spec}"
            ));
        }
        taints.push(taint);
    }
    Ok(taints)
}

/// `parseTaint` (pkg/util/taints/taints.go:38-79): the value is only read in the
/// `key=value:effect` form.
fn parse_taint(spec: &str) -> Result<Taint, String> {
    let invalid = || format!("invalid taint spec: {spec}");
    let parts: Vec<&str> = spec.split(':').collect();
    let (key, value, effect) = match parts.as_slice() {
        [key] => (*key, None, ""),
        [key_value, effect] => {
            if !matches!(*effect, "NoSchedule" | "PreferNoSchedule" | "NoExecute") {
                return Err(format!(
                    "invalid taint effect: {effect}, unsupported taint effect"
                ));
            }
            match key_value.split('=').collect::<Vec<_>>().as_slice() {
                [key] => (*key, None, *effect),
                [key, value] if is_valid_label_value(value).is_empty() => {
                    (*key, Some(*value), *effect)
                }
                _ => return Err(invalid()),
            }
        }
        _ => return Err(invalid()),
    };
    if !is_qualified_name(key).is_empty() {
        return Err(invalid());
    }
    Ok(Taint {
        key: key.to_string(),
        value: value.filter(|v| !v.is_empty()).map(str::to_string),
        effect: effect.to_string(),
        time_added: None,
    })
}

fn taints_flag(raw: &str) -> Result<String, String> {
    parse_taints(raw).map(|_| raw.to_string())
}
