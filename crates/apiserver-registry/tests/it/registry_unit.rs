//! Unit tests moved out of `src/` so the lib is not compiled a second time as a test target.
#![allow(non_snake_case)]
mod registry__generic__managed_fields_timestamps;
mod registry__generic__store;
mod registry__metadata;
mod registry__policy__poddisruptionbudget;
mod registry__rbac__escalation_check;
mod registry__rbac__policy_compact;
mod registry__rbac__policy_comparator;
mod registry__rbac__reconciliation;
mod registry__rbac__rule;
mod registry__rest;
