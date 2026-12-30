//! The device half of `containerManager.GetResources`
//! (`pkg/kubelet/cm/container_manager_linux.go:722-745`), which
//! `GenerateRunContainerOptions` (`kubelet_pods.go:643`) asks before a
//! container is created, and `generateContainerConfig`
//! (`kuberuntime/kuberuntime_container.go:345-400`) folds into the CRI config.

use std::collections::HashMap;

use async_trait::async_trait;
use kubernetes_rs_common::resources::{Container, Pod};
use kubernetes_rs_cri::v1;

use super::translate::expand;

/// `DeviceRunContainerOptions` (`cm/devicemanager/types.go`).
#[derive(Debug, Default, Clone, PartialEq)]
pub struct DeviceRunContainerOptions {
    pub envs: Vec<v1::KeyValue>,
    pub mounts: Vec<v1::Mount>,
    pub devices: Vec<v1::Device>,
    pub annotations: Vec<(String, String)>,
    pub cdi_devices: Vec<v1::CdiDevice>,
}

/// What the container manager adds to a container.
#[async_trait]
pub trait ContainerResources: Send + Sync {
    async fn get_resources(
        &self,
        pod: &Pod,
        container: &Container,
    ) -> Result<Option<DeviceRunContainerOptions>, String>;
}

/// Add `options` to `config`. The device environment comes first
/// (`opts.Envs = append(opts.Envs, envs...)`, `kubelet_pods.go:667`), so the
/// container's own variables win, and command and args expand against both
/// (`kuberuntime_container.go:360`). Call before the kubelet's own
/// annotations, which override the plugin's (`labels.go:112-115`).
pub fn apply_run_container_options(
    config: &mut v1::ContainerConfig,
    container: &Container,
    options: DeviceRunContainerOptions,
) {
    if !options.envs.is_empty() {
        let mut envs = options.envs;
        envs.append(&mut config.envs);
        let mapping: HashMap<String, String> = envs
            .iter()
            .map(|kv| {
                (
                    kv.key.clone(),
                    String::from_utf8_lossy(&kv.value).into_owned(),
                )
            })
            .collect();
        let expanded = |items: &Option<Vec<String>>| {
            items
                .iter()
                .flatten()
                .map(|item| expand(item, &mapping))
                .collect()
        };
        config.command = expanded(&container.command);
        config.args = expanded(&container.args);
        config.envs = envs;
    }
    // `makeDevices` and `makeMounts` list the manager's entries first.
    let mut devices = options.devices;
    devices.append(&mut config.devices);
    config.devices = devices;
    let mut mounts = options.mounts;
    mounts.append(&mut config.mounts);
    config.mounts = mounts;
    // "Kubelet always overrides device plugin annotations if they are
    // conflicting" (`newContainerAnnotations`).
    let mut annotations: HashMap<_, _> = options.annotations.into_iter().collect();
    annotations.extend(config.annotations.drain());
    config.annotations = annotations;
    config.cdi_devices.extend(options.cdi_devices);
}
