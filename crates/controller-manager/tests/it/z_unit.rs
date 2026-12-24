//! Unit tests moved out of `src/` so the lib is not compiled a second time as a test target.
#![allow(non_snake_case)]
mod controllers;
mod controllers__pcr_cleaner;
mod controllers__priorityclass;
mod controllers__service;
mod controllers__servicecidr;
mod controllers__storageversiongc;
mod controllers__volume_data_source_validator;
mod lib;
