//! `kubectl-convert`: the standalone binary of `cmd/kubectl-convert`.

#[path = "../sigpipe.rs"]
mod sigpipe;

use clap::Parser;
use kubernetes_rs_kubectl::commands::apply::collect_files;
use kubernetes_rs_kubectl::commands::convert::{convert_all, flatten};
use kubernetes_rs_kubectl::resource_builder::{read_objects, Selection};
use std::path::Path;

/// Convert config files between different API versions. Both YAML and JSON
/// formats are accepted.
#[derive(Parser)]
#[command(name = "kubectl-convert")]
struct Args {
    /// Filename, directory, or URL to files to need to get converted.
    #[arg(short = 'f', long = "filename")]
    filename: Vec<String>,

    /// Process a kustomization directory. This flag can't be used together
    /// with -f or -R.
    #[arg(short = 'k', long)]
    kustomize: Option<String>,

    /// Output the formatted object with the given group version (for ex:
    /// 'extensions/v1beta1').
    #[arg(long = "output-version", default_value = "")]
    output_version: String,

    /// Process the directory used in -f, --filename recursively.
    #[arg(short = 'R', long)]
    recursive: bool,

    /// Output format. One of: json|yaml.
    #[arg(short = 'o', long = "output", default_value = "yaml")]
    output: String,

    /// If true, convert will NOT try to contact api-server but run locally.
    /// (`--local=false` validates against the server's schema upstream.)
    #[arg(long, default_value_t = true, num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    local: bool,
}

fn main() {
    if let Err(e) = run() {
        eprintln!("error: {e:#}");
        std::process::exit(1);
    }
}

fn run() -> anyhow::Result<()> {
    let args = Args::parse();
    if !args.local {
        // RunConvert builds a validator from the cluster (convert.go:121-127);
        // this binary has no cluster connection.
        anyhow::bail!("--local=false requires a connection to the api-server for schema validation, which kubectl-convert does not support");
    }
    // `RequireFilenameOrKustomize`.
    if args.filename.is_empty() && args.kustomize.is_none() {
        anyhow::bail!("must specify one of -f and -k");
    }
    // singleItemImplied (cli-runtime builder.go:1122): one path that is
    // neither a directory nor stdin; a kustomization is one path.
    let single_item_implied = args.kustomize.is_some()
        || (args.filename.len() == 1
            && args.filename[0] != "-"
            && !Path::new(&args.filename[0]).is_dir());
    let mut objs = Vec::new();
    if let Some(dir) = &args.kustomize {
        // Also refuses -f and -R next to -k.
        let selection = Selection {
            filenames: &args.filename,
            recursive: args.recursive,
            kustomize: Some(dir),
            ..Selection::default()
        };
        objs = read_objects(&selection, &mut Vec::new())?;
    } else {
        for f in collect_files(&args.filename, args.recursive)? {
            for d in kubernetes_rs_kubectl::manifest::read_documents(&f)? {
                objs.push(serde_json::to_value(d)?);
            }
        }
    }
    let objs = flatten(objs);
    let out = convert_all(
        &objs,
        &args.output_version,
        !single_item_implied,
        &mut std::io::stderr(),
    )?;
    match args.output.as_str() {
        "json" => println!("{}", serde_json::to_string_pretty(&out)?),
        "yaml" => print!("{}", kubernetes_rs_kubectl::printers::go_yaml::marshal(&out)?),
        o => anyhow::bail!("unable to match a printer suitable for the output format {o:?}, allowed formats are: json,yaml"),
    }
    Ok(())
}
