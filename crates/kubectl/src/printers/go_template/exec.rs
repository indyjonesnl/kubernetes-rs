//! Port of Go's `text/template/exec.go`.

use super::format::sprint_one;
use super::funcs;
use super::parse::{Arg, Command, Expr, Node, Number, Pipe, ROOT};
use super::value::Value;
use std::collections::HashMap;

/// `maxExecDepth` is 100000 upstream, where the stack grows on demand.
const MAX_EXEC_DEPTH: usize = 1000;

type Result<T> = std::result::Result<T, String>;

enum Flow {
    Normal,
    Break,
    Continue,
}

/// The last node visited, which is where an error is reported (`state.at`).
#[derive(Clone, Copy)]
pub(super) enum At<'a> {
    Arg(&'a Arg),
    Pipe(&'a Pipe),
    Command(&'a Command),
    Template(usize, &'a str),
}

pub(super) struct State<'a> {
    pub source: &'a str,
    pub templates: &'a HashMap<String, Vec<Node>>,
    pub missing_key_error: bool,
    pub out: String,
    pub vars: Vec<(String, Value)>,
    /// The template being executed.
    pub name: &'a str,
    pub depth: usize,
    pub node: Option<At<'a>>,
}

impl<'a> State<'a> {
    fn at(&mut self, node: At<'a>) {
        self.node = Some(node);
    }

    /// `errorf` with `Tree.ErrorContext`.
    fn error<T>(&self, message: impl std::fmt::Display) -> Result<T> {
        let Some(node) = self.node else {
            return Err(format!("template: {ROOT}: {message}"));
        };
        let (pos, context) = match node {
            At::Arg(arg) => (arg.pos, arg.to_string()),
            At::Pipe(pipe) => (pipe.pos, pipe.to_string()),
            At::Command(command) => (command.args[0].pos, command.to_string()),
            At::Template(pos, name) => (pos, format!("{{{{template {name:?}}}}}")),
        };
        let before = &self.source[..pos.min(self.source.len())];
        let line = 1 + before.matches('\n').count();
        let column = before.len() - before.rfind('\n').map_or(0, |i| i + 1);
        Err(format!(
            "template: {ROOT}:{line}:{column}: executing {:?} at <{context}>: {message}",
            self.name
        ))
    }

    fn variable(&self, name: &str) -> Value {
        self.vars
            .iter()
            .rev()
            .find(|(n, _)| n == name)
            .map_or(Value::Missing, |(_, v)| v.clone())
    }

    fn set_variable(&mut self, name: &str, value: Value) {
        if let Some(slot) = self.vars.iter_mut().rev().find(|(n, _)| n == name) {
            slot.1 = value;
        }
    }

    pub(super) fn walk_list(&mut self, dot: &Value, nodes: &'a [Node]) -> Result<()> {
        self.walk(dot, nodes).map(drop)
    }

    fn walk(&mut self, dot: &Value, nodes: &'a [Node]) -> Result<Flow> {
        for node in nodes {
            let flow = match node {
                Node::Text(text) => {
                    self.out.push_str(text);
                    Flow::Normal
                }
                Node::Action(pipe) => {
                    let value = self.pipeline(dot, pipe)?;
                    if pipe.decl.is_empty() {
                        match value {
                            v if v.is_invalid() => self.out.push_str("<no value>"),
                            v => self.out.push_str(&sprint_one(&v)),
                        }
                    }
                    Flow::Normal
                }
                Node::Break => Flow::Break,
                Node::Continue => Flow::Continue,
                Node::If(pipe, list, other) => self.branch(dot, pipe, list, other, false)?,
                Node::With(pipe, list, other) => self.branch(dot, pipe, list, other, true)?,
                Node::Range(pipe, list, other) => self.range(dot, pipe, list, other)?,
                Node::Template(pos, name, pipe) => {
                    self.template(dot, *pos, name, pipe.as_ref())?;
                    Flow::Normal
                }
            };
            if !matches!(flow, Flow::Normal) {
                return Ok(flow);
            }
        }
        Ok(Flow::Normal)
    }

    /// `walkIfOrWith`.
    fn branch(
        &mut self,
        dot: &Value,
        pipe: &'a Pipe,
        list: &'a [Node],
        other: &'a Option<Vec<Node>>,
        with: bool,
    ) -> Result<Flow> {
        let mark = self.vars.len();
        let value = self.pipeline(dot, pipe)?;
        let flow = if value.truth() {
            self.walk(if with { &value } else { dot }, list)
        } else if let Some(other) = other {
            self.walk(dot, other)
        } else {
            Ok(Flow::Normal)
        };
        self.vars.truncate(mark);
        flow
    }

    /// `walkRange`.
    fn range(
        &mut self,
        dot: &Value,
        pipe: &'a Pipe,
        list: &'a [Node],
        other: &'a Option<Vec<Node>>,
    ) -> Result<Flow> {
        let outer = self.vars.len();
        let value = self.pipeline(dot, pipe)?;
        let mark = self.vars.len();
        let items: Box<dyn Iterator<Item = (Value, Value)> + '_> = match &value {
            Value::List(l) => Box::new((0..l.len()).map(|i| (Value::Int(i as i64), l[i].clone()))),
            Value::Map(m) => Box::new(
                m.iter()
                    .map(|(k, v)| (Value::string(k.as_str()), v.clone())),
            ),
            Value::Int(n) | Value::Int64(n) => {
                if pipe.decl.len() > 1 {
                    return self.error(format!(
                        "can't use {n} to iterate over more than one variable"
                    ));
                }
                let element = match value {
                    Value::Int64(_) => Value::Int64,
                    _ => Value::Int,
                };
                Box::new((0..*n).map(move |i| (Value::Missing, element(i))))
            }
            v if v.is_invalid() => Box::new(std::iter::empty()),
            v => return self.error(format!("range can't iterate over {}", sprint_one(v))),
        };
        let mut ran = false;
        for (index, element) in items {
            ran = true;
            if let Some(first) = pipe.decl.first() {
                if pipe.is_assign {
                    let v = if pipe.decl.len() > 1 {
                        &index
                    } else {
                        &element
                    };
                    self.set_variable(first, v.clone());
                    if let Some(second) = pipe.decl.get(1) {
                        self.set_variable(second, element.clone());
                    }
                } else {
                    // The declarations are the newest variables.
                    let top = self.vars.len();
                    self.vars[top - 1].1 = element.clone();
                    if pipe.decl.len() > 1 {
                        self.vars[top - 2].1 = index;
                    }
                }
            }
            let iteration = self.walk(&element, list)?;
            self.vars.truncate(mark);
            if matches!(iteration, Flow::Break) {
                break;
            }
        }
        let flow = match other {
            Some(other) if !ran => self.walk(dot, other)?,
            _ => Flow::Normal,
        };
        self.vars.truncate(outer);
        Ok(flow)
    }

    /// `walkTemplate`.
    fn template(
        &mut self,
        dot: &Value,
        pos: usize,
        name: &'a str,
        pipe: Option<&'a Pipe>,
    ) -> Result<()> {
        self.at(At::Template(pos, name));
        let templates = self.templates;
        let Some(body) = templates.get(name) else {
            return self.error(format!("template {name:?} not defined"));
        };
        if self.depth == MAX_EXEC_DEPTH {
            return self.error(format!(
                "exceeded maximum template depth ({MAX_EXEC_DEPTH})"
            ));
        }
        let dot = match pipe {
            Some(pipe) => self.pipeline(dot, pipe)?,
            None => Value::Missing,
        };
        let vars = std::mem::replace(&mut self.vars, vec![("$".to_string(), dot.clone())]);
        let caller = std::mem::replace(&mut self.name, name);
        self.depth += 1;
        self.walk(&dot, body)?;
        self.depth -= 1;
        self.name = caller;
        self.vars = vars;
        Ok(())
    }

    /// `evalPipeline`.
    fn pipeline(&mut self, dot: &Value, pipe: &'a Pipe) -> Result<Value> {
        self.at(At::Pipe(pipe));
        let mut value = None;
        for command in &pipe.cmds {
            let result = self.command(dot, command, value)?;
            // A nil interface becomes no value.
            value = Some(match result {
                Value::Null => Value::Missing,
                v => v,
            });
        }
        let value = value.unwrap_or(Value::Missing);
        for name in &pipe.decl {
            if pipe.is_assign {
                self.set_variable(name, value.clone());
            } else {
                self.vars.push((name.clone(), value.clone()));
            }
        }
        Ok(value)
    }

    /// `evalCommand`.
    fn command(&mut self, dot: &Value, command: &'a Command, last: Option<Value>) -> Result<Value> {
        let first = &command.args[0];
        let has_args = command.args.len() > 1 || last.is_some();
        match &first.expr {
            Expr::Field(_) | Expr::Chain(..) => self.operand(dot, first, has_args),
            Expr::Variable(idents) if idents.len() > 1 => self.operand(dot, first, has_args),
            Expr::Identifier(name) => {
                let args = &command.args[1..];
                self.function(dot, name, first, args, last, At::Command(command))
            }
            _ => {
                if !matches!(first.expr, Expr::Pipe(_)) {
                    self.at(At::Arg(first));
                }
                if has_args {
                    return self.error(format!("can't give argument to non-function {first}"));
                }
                if matches!(first.expr, Expr::Nil) {
                    return self.error("nil is not a command");
                }
                self.operand(dot, first, false)
            }
        }
    }

    /// `evalEmptyInterface` and the field, chain and variable evaluators.
    fn operand(&mut self, dot: &Value, arg: &'a Arg, has_args: bool) -> Result<Value> {
        self.at(At::Arg(arg));
        match &arg.expr {
            Expr::Bool(b) => Ok(Value::Bool(*b)),
            Expr::Dot => Ok(dot.clone()),
            Expr::Field(fields) => self.fields(dot.clone(), fields, has_args),
            Expr::Chain(base, fields) => {
                if matches!(base.expr, Expr::Nil) {
                    return self.error(format!("indirection through explicit nil in {arg}"));
                }
                let receiver = self.operand(dot, base, false)?;
                self.fields(receiver, fields, has_args)
            }
            Expr::Nil => Ok(Value::Missing),
            Expr::Number(number, text) => self.constant(*number, text),
            Expr::String(text, _) => Ok(Value::string(text.as_str())),
            Expr::Variable(idents) => {
                let value = self.variable(&idents[0]);
                self.fields(value, &idents[1..], has_args)
            }
            Expr::Pipe(pipe) => self.pipeline(dot, pipe),
            Expr::Identifier(name) => self.function(dot, name, arg, &[], None, At::Arg(arg)),
        }
    }

    /// `evalFieldChain`. The data holds no methods, so arguments are an error.
    fn fields(&self, mut receiver: Value, fields: &[String], has_args: bool) -> Result<Value> {
        for (i, field) in fields.iter().enumerate() {
            let has_args = has_args && i + 1 == fields.len();
            receiver = match &receiver {
                Value::Missing => {
                    if self.missing_key_error {
                        return self.error(format!("nil data; no entry for key {field:?}"));
                    }
                    Value::Missing
                }
                Value::Null => {
                    return self.error(format!("nil pointer evaluating interface {{}}.{field}"))
                }
                Value::Map(map) => {
                    if has_args {
                        return self.error(format!("{field} is not a method but has arguments"));
                    }
                    match map.get(field) {
                        Some(v) => v.clone(),
                        None if self.missing_key_error => {
                            return self.error(format!("map has no entry for key {field:?}"))
                        }
                        None => Value::Missing,
                    }
                }
                _ => {
                    return self.error(format!(
                        "can't evaluate field {field} in type interface {{}}"
                    ))
                }
            };
        }
        Ok(receiver)
    }

    /// `idealConstant`.
    fn constant(&self, number: Number, text: &str) -> Result<Value> {
        let hex = text.starts_with("0x") || text.starts_with("0X");
        let is_float = !text.starts_with('\'')
            && !(hex && !text.contains(['p', 'P']))
            && text.contains(['.', 'e', 'E', 'p', 'P']);
        match number.int {
            _ if is_float => Ok(Value::Float(number.float)),
            Some(i) => Ok(Value::Int(i)),
            None if number.uint => self.error(format!("{text} overflows int")),
            None => Ok(Value::Missing),
        }
    }

    /// `evalCall` for the builtin functions; `call` is the node a failure of
    /// the function itself is reported at.
    fn function(
        &mut self,
        dot: &Value,
        name: &str,
        identifier: &'a Arg,
        args: &'a [Arg],
        last: Option<Value>,
        call: At<'a>,
    ) -> Result<Value> {
        self.at(At::Arg(identifier));
        let count = args.len() + usize::from(last.is_some());
        let (fixed, variadic) = funcs::arity(name);
        if variadic && count < fixed {
            return self.error(format!(
                "wrong number of args for {name}: want at least {fixed} got {}",
                args.len()
            ));
        }
        if !variadic && count != fixed {
            return self.error(format!(
                "wrong number of args for {name}: want {fixed} got {count}"
            ));
        }
        if matches!(name, "and" | "or") {
            let mut value = Value::Missing;
            for arg in args {
                value = self.operand(dot, arg, false)?;
                if value.truth() == (name == "or") {
                    return Ok(value);
                }
            }
            return Ok(last.unwrap_or(value));
        }
        let mut values = Vec::with_capacity(count);
        for (i, arg) in args.iter().enumerate() {
            self.at(At::Arg(arg));
            if funcs::wants_string(name, i)
                && matches!(arg.expr, Expr::Bool(_) | Expr::Number(..) | Expr::Nil)
            {
                return self.error(format!("expected string; found {arg}"));
            }
            let value = self.operand(dot, arg, false)?;
            self.check_type(name, i, &value)?;
            values.push(value);
        }
        if let Some(last) = last {
            self.check_type(name, values.len(), &last)?;
            values.push(last);
        }
        match funcs::call(name, &values) {
            Ok(value) => Ok(value),
            Err(e) => {
                self.at(call);
                self.error(format!("error calling {name}: {e}"))
            }
        }
    }

    /// `validateType` for `string` parameters.
    fn check_type(&self, name: &str, index: usize, value: &Value) -> Result<()> {
        match value {
            Value::String(_) => Ok(()),
            _ if !funcs::wants_string(name, index) => Ok(()),
            v if v.is_invalid() => self.error("invalid value; expected string"),
            v => self.error(format!(
                "wrong type for value; expected string; got {}",
                v.type_name()
            )),
        }
    }
}
