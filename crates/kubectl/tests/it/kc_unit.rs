//! Unit tests moved out of `src/` so the lib is not compiled a second time as a test target.
#![allow(non_snake_case)]
mod commands;
mod commands__annotate;
mod commands__api_resources;
mod commands__apply;
mod commands__attach;
mod commands__auth;
mod commands__autoscale;
mod commands__cluster_info;
mod commands__complete;
mod commands__completion;
mod commands__config;
mod commands__convert;
mod commands__cp;
mod commands__create;
mod commands__create_common;
mod commands__debug;
mod commands__debug_profiles;
mod commands__delete;
mod commands__describe;
mod commands__diff;
mod commands__edit;
mod commands__events;
mod commands__exec;
mod commands__explain;
mod commands__explain_openapi;
mod commands__expose;
mod commands__get;
mod commands__help;
mod commands__kustomize;
mod commands__label;
mod commands__label_annotate;
mod commands__logs;
mod commands__patch;
mod commands__plugin;
mod commands__port_forward;
mod commands__proxy;
mod commands__replace;
mod commands__run;
mod commands__scale;
mod commands__set;
mod commands__taint;
mod commands__top;
mod commands__version;
mod commands__wait;
mod discovery;
mod manifest;
mod ops;

/// A mapper serving pods and apps deployments.
fn rbac_mapper() -> kubernetes_rs_kubectl::discovery::RestMapper {
    let mapping =
        |group: &str, kind: &str, plural: &str| kubernetes_rs_kubectl::discovery::ResourceMapping {
            group: group.into(),
            version: "v1".into(),
            kind: kind.into(),
            plural: plural.into(),
            singular: kind.to_lowercase(),
            namespaced: true,
            verbs: Vec::new(),
            short_names: Vec::new(),
        };
    kubernetes_rs_kubectl::discovery::RestMapper::new(vec![
        mapping("", "Pod", "pods"),
        mapping("apps", "Deployment", "deployments"),
    ])
}
