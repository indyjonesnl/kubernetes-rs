//! `CleanupLeftovers` of the nftables proxier
//! (`pkg/proxy/nftables/proxier.go:721-740`, release-1.35): delete the
//! `kube-proxy` tables an nftables-mode kube-proxy left behind. The proxier
//! itself is not ported (#4455).
//!
//! `knftables.New` (`sigs.k8s.io/knftables/nftables.go:131-192`) refuses a
//! missing, too old or unusable `nft`, and such a family is skipped.

use std::io::Write as _;
use std::process::{Command, Stdio};

/// `kubeProxyTable` (proxier.go:62).
const KUBE_PROXY_TABLE: &str = "kube-proxy";

/// `nftablesError` (knftables error.go:29-53).
#[derive(Debug)]
struct NftError {
    message: String,
    /// `errno == ENOENT`.
    not_found: bool,
}

impl NftError {
    /// An `nft` that ran and failed. `wrapError` (error.go:34-51) reads the
    /// errno from the first line of its stderr.
    fn exit(stderr: String) -> Self {
        let not_found = stderr
            .lines()
            .next()
            .is_some_and(|line| line.contains("No such file or directory"));
        Self {
            message: stderr,
            not_found,
        }
    }

    /// Any other failure has no errno, whatever its text says.
    fn other(message: String) -> Self {
        Self {
            message,
            not_found: false,
        }
    }
}

/// Run `nft args`, feeding it `input`: its stdout, or why it failed.
fn run_nft(args: &[&str], input: &str) -> Result<String, NftError> {
    let mut child = Command::new("nft")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| NftError::other(format!("could not run nft: {e}")))?;
    if let Some(mut stdin) = child.stdin.take() {
        // A write failure shows up as the command's own failure.
        let _ = stdin.write_all(input.as_bytes());
    }
    let out = child
        .wait_with_output()
        .map_err(|e| NftError::other(format!("could not run nft: {e}")))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        Err(NftError::exit(
            String::from_utf8_lossy(&out.stderr).into_owned(),
        ))
    }
}

/// The checks of `knftables.New` for `family` (nftables.go:147-192).
fn usable(family: &str, nft: &mut impl FnMut(&[&str], &str) -> Result<String, NftError>) -> bool {
    let Ok(version) = nft(&["--version"], "") else {
        return false;
    };
    if version.starts_with("nftables v0.") || version.starts_with("nftables v1.0.0 ") {
        return false;
    }
    let check = ["--check", "-f", "-"];
    let table = format!("add table {family} {KUBE_PROXY_TABLE}");
    // With object comments, then without for an older kernel.
    nft(&check, &format!("{table} {{ comment \"test\" ; }}\n")).is_ok()
        || nft(&check, &format!("{table}\n")).is_ok()
}

fn cleanup_leftovers_with(mut nft: impl FnMut(&[&str], &str) -> Result<String, NftError>) -> bool {
    let mut encountered_error = false;
    for family in ["ip", "ip6"] {
        if !usable(family, &mut nft) {
            continue;
        }
        let delete = format!("delete table {family} {KUBE_PROXY_TABLE}\n");
        match nft(&["-f", "-"], &delete) {
            Err(e) if !e.not_found => {
                tracing::error!("Error cleaning up nftables rules: {}", e.message);
                encountered_error = true;
            }
            _ => {}
        }
    }
    encountered_error
}

/// `nftables.CleanupLeftovers`: true when an error was encountered.
pub fn cleanup_leftovers() -> bool {
    cleanup_leftovers_with(run_nft)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Run the cleanup against an `nft` that answers each call with `answer`;
    /// returns the result and the calls as (arguments, input).
    fn cleanup(
        answer: impl Fn(&str, &str) -> Result<String, NftError>,
    ) -> (bool, Vec<(String, String)>) {
        let mut calls = Vec::new();
        let failed = cleanup_leftovers_with(|args, input| {
            let args = args.join(" ");
            calls.push((args.clone(), input.to_string()));
            answer(&args, input)
        });
        (failed, calls)
    }

    fn ok(args: &str, _: &str) -> Result<String, NftError> {
        Ok(match args {
            "--version" => "nftables v1.0.9 (Old Doc Yak #3)\n".to_string(),
            _ => String::new(),
        })
    }

    fn deletions(calls: &[(String, String)]) -> Vec<&str> {
        calls
            .iter()
            .filter(|(args, _)| args == "-f -")
            .map(|(_, input)| input.as_str())
            .collect()
    }

    #[test]
    fn deletes_the_kube_proxy_table_of_both_families() {
        let (failed, calls) = cleanup(ok);
        assert!(!failed);
        assert_eq!(
            deletions(&calls),
            [
                "delete table ip kube-proxy\n",
                "delete table ip6 kube-proxy\n"
            ]
        );
        assert_eq!(
            calls[1],
            (
                "--check -f -".to_string(),
                "add table ip kube-proxy { comment \"test\" ; }\n".to_string()
            )
        );
    }

    #[test]
    fn a_missing_table_is_not_an_error() {
        let (failed, calls) = cleanup(|args, input| match args {
            "-f -" => Err(NftError::exit(
                "Error: No such file or directory\ndelete table".to_string(),
            )),
            _ => ok(args, input),
        });
        assert!(!failed);
        assert_eq!(deletions(&calls).len(), 2);
    }

    #[test]
    fn another_failure_is_reported_after_trying_both_families() {
        let (failed, calls) = cleanup(|args, input| match args {
            "-f -" => Err(NftError::exit(
                "Error: Device or resource busy\n".to_string(),
            )),
            _ => ok(args, input),
        });
        assert!(failed);
        assert_eq!(deletions(&calls).len(), 2);
    }

    /// error.go:36-46: only an `nft` exit sets an errno, so a failure to run
    /// it is not "not found" even when its text says so.
    #[test]
    fn a_failure_to_run_nft_is_not_a_missing_table() {
        let (failed, _) = cleanup(|args, input| match args {
            "-f -" => Err(NftError::other(
                "could not run nft: No such file or directory".to_string(),
            )),
            _ => ok(args, input),
        });
        assert!(failed);
    }

    #[test]
    fn an_unusable_nft_deletes_nothing() {
        for (version, check_fails) in [
            (Err("could not run nft: not found"), false),
            (Ok("nftables v0.9.8 (E.D.S.)\n"), false),
            (Ok("nftables v1.0.0 (Fearless Fosdick)\n"), false),
            (Ok("nftables v1.0.9 (Old Doc Yak #3)\n"), true),
        ] {
            let (failed, calls) = cleanup(|args, _| match args {
                "--version" => version
                    .map(String::from)
                    .map_err(|e: &str| NftError::other(e.to_string())),
                "--check -f -" if check_fails => {
                    Err(NftError::exit("Operation not permitted".to_string()))
                }
                _ => Ok(String::new()),
            });
            assert!(!failed);
            assert!(deletions(&calls).is_empty(), "{version:?}: {calls:?}");
        }
    }

    #[test]
    fn a_kernel_without_object_comments_is_still_cleaned() {
        let (failed, calls) = cleanup(|args, input| match args {
            "--check -f -" if input.contains("comment") => {
                Err(NftError::exit("syntax error".to_string()))
            }
            _ => ok(args, input),
        });
        assert!(!failed);
        assert_eq!(deletions(&calls).len(), 2);
    }
}
