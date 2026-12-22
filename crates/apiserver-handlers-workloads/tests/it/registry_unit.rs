//! Unit tests moved out of `src/` so the lib is not compiled a second time as a test target.
#![allow(non_snake_case)]
mod registry__apps__controllerrevision;
mod registry__apps__daemonset;
mod registry__apps__deployment;
mod registry__apps__replicaset;
mod registry__apps__statefulset;
mod registry__batch__cronjob;
mod registry__batch__job;
