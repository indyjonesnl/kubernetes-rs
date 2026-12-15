//! Source files of the api-server resource handlers, for the guard tests that read them as text.
//!
//! The handlers live in `src/handlers` and, since the api-server split (#5497), in the `apiserver-handlers-*` crates
//! next to it. A guard that only read `src/handlers` would silently cover fewer handlers with every extraction, so
//! they all scan through here. Top-level `*.rs` files only, as the guards always did.

use std::path::{Path, PathBuf};

pub fn handler_source_files() -> Vec<PathBuf> {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut dirs = vec![manifest.join("src/handlers")];
    let crates = manifest.parent().expect("crates dir");
    for entry in std::fs::read_dir(crates).expect("crates dir").flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with("apiserver-handlers-") {
            dirs.push(entry.path().join("src"));
        }
    }
    let mut files: Vec<PathBuf> = dirs
        .iter()
        .flat_map(|dir| {
            std::fs::read_dir(dir)
                .unwrap_or_else(|e| panic!("read {}: {e}", dir.display()))
                .filter_map(|e| e.ok().map(|e| e.path()))
        })
        .filter(|p| p.extension().is_some_and(|e| e == "rs"))
        .collect();
    files.sort();
    files
}
