//! `-o go-template`: Go's `text/template` as kubectl runs it
//! (`k8s.io/cli-runtime/pkg/printers/template.go`, release-1.35), with the
//! `template` package ported in the submodules.

mod exec;
mod format;
mod funcs;
mod lex;
mod parse;
mod value;

use std::collections::HashMap;

/// `GoTemplatePrinter`.
#[derive(Debug, Clone)]
pub struct GoTemplatePrinter {
    source: String,
    templates: HashMap<String, Vec<parse::Node>>,
    allow_missing_keys: bool,
}

/// The parsed templates follow from the source.
impl PartialEq for GoTemplatePrinter {
    fn eq(&self, other: &Self) -> bool {
        self.source == other.source && self.allow_missing_keys == other.allow_missing_keys
    }
}

/// A failed execution: what was written before the failure, followed by the
/// debugging dump upstream writes to stdout, and the error.
#[derive(Debug)]
pub struct ExecError {
    pub output: String,
    pub message: String,
}

impl GoTemplatePrinter {
    /// `NewGoTemplatePrinter`; missing keys are allowed by default
    /// (`--allow-missing-template-keys`).
    pub fn new(template: &str) -> Result<Self, String> {
        Ok(Self {
            templates: parse::parse(template)?,
            source: template.to_string(),
            allow_missing_keys: true,
        })
    }

    pub fn allow_missing_keys(mut self, allow: bool) -> Self {
        self.allow_missing_keys = allow;
        self
    }

    /// `PrintObj`.
    pub fn execute(&self, object: &serde_json::Value) -> Result<String, ExecError> {
        let data = value::Value::from(object);
        let mut state = exec::State {
            source: &self.source,
            templates: &self.templates,
            missing_key_error: !self.allow_missing_keys,
            out: String::new(),
            vars: vec![("$".to_string(), data.clone())],
            name: parse::ROOT,
            depth: 0,
            node: None,
        };
        let root = self
            .templates
            .get(parse::ROOT)
            .map_or(&[][..], Vec::as_slice);
        let Err(error) = state.walk_list(&data, root) else {
            return Ok(state.out);
        };
        let mut output = state.out;
        output.push_str(&format!(
            "Error executing template: {error}. Printing more information for debugging the template:\n\
             \ttemplate was:\n\t\t{}\n\
             \traw data was:\n\t\t{object}\n\
             \tobject given to template engine was:\n\t\t{}\n\n",
            self.source,
            format::sprint_one(&data),
        ));
        Err(ExecError {
            output,
            message: format!("error executing template {:?}: {error}", self.source),
        })
    }
}
