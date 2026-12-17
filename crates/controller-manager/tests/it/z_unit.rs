//! Unit tests moved out of `src/` so the lib is not compiled a second time as a test target.
#![allow(non_snake_case)]
mod controllers;
mod controllers__ingress;
mod controllers__job;
mod controllers__limitrange;
mod controllers__network_policy;
mod controllers__pcr_cleaner;
mod controllers__pod_disruption_budget;
mod controllers__priorityclass;
mod controllers__pv_binder;
mod controllers__pv_protection;
mod controllers__pv_recycler;
mod controllers__pvc_protection;
mod controllers__selinux_warning;
mod controllers__selinux_warning__cache;
mod controllers__selinux_warning__events;
mod controllers__selinux_warning__metrics;
mod controllers__selinux_warning__translator;
mod controllers__service;
mod controllers__servicecidr;
mod controllers__storageversiongc;
mod controllers__vac_protection;
mod controllers__volume_data_source_validator;
mod controllers__volume_expansion;
mod controllers__volume_snapshot;
mod controllers__vpa;
mod lib;
