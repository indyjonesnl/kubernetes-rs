//! Unit tests moved out of `src/` so the lib is not compiled a second time as a test target.
#![allow(non_snake_case)]
mod abac;
mod apiservice_registration;
mod audit;
mod autoregister;
mod bootstrap;
mod crdregistration;
mod legacy_token_tracking;
mod lib;
mod server_debug;
mod startup;
mod state;
mod zpages;
