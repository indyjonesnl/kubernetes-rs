//! `kubectl apply view-last-applied`
//! (`kubectl/pkg/cmd/apply/apply_view_last_applied.go`, release-1.35).

use crate::discovery::RestMapper;
use crate::ops::build_path;
use crate::resource_builder::{build_targets, normalize_multiple_resources_args, Selection};
use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::http::{ApiClient, GetError};
use serde_json::Value;

/// `ViewLastAppliedOptions`.
pub struct ViewLastApplied<'a> {
    /// The resource builder's input, before `ResourceTypeOrNameArgs`.
    pub selection: Selection<'a>,
    /// `-o`; validated only when something is printed.
    pub output: &'a str,
}

/// The builder's `allowEmptySelector`, `SelectAllParam` and
/// `LabelSelectorParam` (cli-runtime builder.go:493-503, :587-642), in the
/// order `Complete` calls them: whether every object of the type is selected.
/// `Complete` passes `enforceNamespace` as `allowEmptySelector`, so with an
/// explicit namespace a type alone has set the selector before
/// `SelectAllParam` runs, and `--all` is then refused.
fn select_all(s: &Selection<'_>) -> Result<bool> {
    let selector = s.selector.map(str::trim).filter(|v| !v.is_empty());
    let args = normalize_multiple_resources_args(s.args);
    let empty_selector = s.enforce_namespace && args.len() == 1 && !args[0].contains('/');
    if s.all && empty_selector {
        bail!("setting 'all' parameter but found a non empty selector. ");
    }
    if let (true, Some(selector)) = (s.all, selector) {
        bail!(
            "found non-empty label selector \"{selector}\" with previously set 'all' parameter. "
        );
    }
    Ok(s.all || (empty_selector && selector.is_none()))
}

/// `Complete`'s visit of one builder: the annotation of every object, read from
/// the server (`Latest`). `source` is `info.Source`, empty for an object the
/// arguments named.
async fn collect(
    client: &ApiClient,
    mapper: &mut RestMapper,
    selection: &Selection<'_>,
    source: &str,
    found: &mut Vec<String>,
) -> Result<()> {
    let (targets, errs) = build_targets(client, selection, mapper).await?;
    if let Some(e) = errs.into_iter().next() {
        return Err(e);
    }
    for t in targets {
        let object = match t.object {
            Some(o) if !selection.from_files() => o,
            _ => client
                .get::<Value>(&build_path(&t.mapping, Some(&t.namespace), Some(&t.name)))
                .await
                .map_err(|e| match e {
                    GetError::NotFound(s) => anyhow::Error::from(s),
                    GetError::Other(e) => e,
                })?,
        };
        let annotation = object
            .pointer("/metadata/annotations")
            .and_then(|a| a.get(super::apply::LAST_APPLIED_ANNOTATION))
            .and_then(Value::as_str);
        match annotation {
            Some(config) => found.push(config.to_string()),
            // `cmdutil.AddSourceToErr(..., info.Source, err)` with a nil
            // `err` (apply_view_last_applied.go:131): without a source it is
            // nil, and the object is skipped.
            None if source.is_empty() => {}
            None => return Err(anyhow!(
                "error when no last-applied-configuration annotation found on resource: {}\n \"{source}\": <nil>",
                t.name
            )),
        }
    }
    Ok(())
}

/// `json.Indent(dst, src, "", "  ")`: the bytes of `src` re-indented, so key
/// order and number spelling stay, as does trailing white space.
fn json_indent(src: &str) -> Result<String> {
    serde_json::from_str::<serde::de::IgnoredAny>(src)?;
    let body = src.trim_end_matches([' ', '\t', '\r', '\n']);
    let mut out = String::new();
    let mut depth = 0usize;
    let (mut in_string, mut escaped, mut opened) = (false, false, false);
    let newline = |out: &mut String, depth: usize| {
        out.push('\n');
        out.push_str(&"  ".repeat(depth));
    };
    for c in body.chars() {
        if in_string {
            out.push(c);
            in_string = escaped || c != '"';
            escaped = !escaped && c == '\\';
            continue;
        }
        if matches!(c, ' ' | '\t' | '\r' | '\n') {
            continue;
        }
        // The indent of a first member waits, so `{}` and `[]` stay closed up.
        if opened && !matches!(c, '}' | ']') {
            depth += 1;
            newline(&mut out, depth);
        }
        let empty = opened;
        opened = false;
        match c {
            '{' | '[' => {
                opened = true;
                out.push(c);
            }
            '}' | ']' => {
                if !empty {
                    depth = depth.saturating_sub(1);
                    newline(&mut out, depth);
                }
                out.push(c);
            }
            ',' => {
                out.push(c);
                newline(&mut out, depth);
            }
            ':' => out.push_str(": "),
            _ => {
                in_string = c == '"';
                out.push(c);
            }
        }
    }
    out.push_str(&src[body.len()..]);
    Ok(out)
}

/// `Complete` and `RunApplyViewLastApplied`.
pub async fn execute(client: &ApiClient, o: &ViewLastApplied<'_>) -> Result<()> {
    let mut selection = o.selection;
    selection.all = select_all(&selection)?;
    let mut mapper = RestMapper::from_server(client).await?;
    let mut found = Vec::new();
    if selection.filenames.is_empty() {
        let source = selection.kustomize.unwrap_or_default();
        collect(client, &mut mapper, &selection, source, &mut found).await?;
    } else {
        // One builder per file, so each object keeps its `info.Source`.
        crate::resource_builder::check_selection(&selection)?;
        for file in super::apply::collect_files(selection.filenames, selection.recursive)? {
            let one = [file.clone()];
            let selection = Selection {
                filenames: &one,
                ..selection
            };
            let source = if file == "-" { "STDIN" } else { &file };
            collect(client, &mut mapper, &selection, source, &mut found).await?;
        }
    }
    for config in found {
        match o.output {
            "json" => print!("{}", json_indent(&config)?),
            "yaml" => {
                let parsed: Value = serde_json::from_str(&config)?;
                print!("{}", crate::printers::go_yaml::marshal(&parsed)?);
            }
            other => bail!(
                "Unexpected -o output mode: {other}, the flag 'output' must be one of yaml|json\nSee 'kubectl apply view-last-applied -h' for help and examples"
            ),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::json_indent;

    /// Expected values are what Go's `json.Indent` prints.
    #[test]
    fn json_indent_keeps_empty_containers_and_strings() {
        assert_eq!(
            json_indent("{\"b\":{},\"a\":[ ],\"s\":\"x\\\"{,:\\\\\",\"n\":[1.50,null]}").unwrap(),
            "{\n  \"b\": {},\n  \"a\": [],\n  \"s\": \"x\\\"{,:\\\\\",\n  \"n\": [\n    1.50,\n    null\n  ]\n}"
        );
        assert!(json_indent("{").is_err());
    }
}
