//! Unit tests of the CEL engine, moved out of `src/` so the lib is not compiled a second time as a test target.
#![allow(non_snake_case)]
mod cel;
mod cel_authz;
mod cel_cost;
mod cel_dra;
mod cel_env;
mod cel_metrics;
mod cel_versions;
