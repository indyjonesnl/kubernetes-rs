//! `component-base/version/verflag`: the values of `--version`.

use clap::Parser;
use kubernetes_rs_logging::{VersionArgs, VersionValue};

#[derive(Parser)]
struct Cli {
    #[command(flatten)]
    version: VersionArgs,
}

fn parse(args: &[&str]) -> Result<VersionArgs, clap::Error> {
    Cli::try_parse_from(std::iter::once("x").chain(args.iter().copied())).map(|c| c.version)
}

/// One test: `--version=vX.Y.Z` changes a process-wide value.
#[test]
fn version_flag_values() {
    assert_eq!(parse(&[]).unwrap().output(), None);
    assert_eq!(parse(&["--version=false"]).unwrap().output(), None);
    assert_eq!(
        parse(&["--version"]).unwrap().output().unwrap(),
        "Kubernetes v1.35.0"
    );
    let raw = parse(&["--version=raw"]).unwrap().output().unwrap();
    assert!(raw.starts_with(r#"version.Info{Major:"1", Minor:"35", EmulationMajor:"", "#));
    assert!(raw.contains(r#"GitVersion:"v1.35.0", "#));

    for bad in ["--version=yes", "--version=v1.36.0", "--version=v1.35"] {
        assert!(parse(&[bad]).is_err(), "{bad}");
    }

    let set = parse(&["--version=v1.35.0-mine+1"]).unwrap();
    assert_eq!(set.version, VersionValue::Dynamic("v1.35.0-mine+1".into()));
    assert_eq!(set.output(), None);
    assert_eq!(
        parse(&["--version"]).unwrap().output().unwrap(),
        "Kubernetes v1.35.0-mine+1"
    );
}
