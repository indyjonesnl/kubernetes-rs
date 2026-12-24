//! Port of Go's `text/template/parse/parse.go` and `node.go`.

use super::funcs;
use super::lex::{lex, Item, Kind};
use std::collections::HashMap;

type Result<T> = std::result::Result<T, String>;

#[derive(Debug, Clone)]
pub(super) struct Pipe {
    pub pos: usize,
    pub is_assign: bool,
    pub decl: Vec<String>,
    pub cmds: Vec<Command>,
}

#[derive(Debug, Clone)]
pub(super) struct Command {
    pub args: Vec<Arg>,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Number {
    pub int: Option<i64>,
    pub uint: bool,
    pub float: f64,
}

#[derive(Debug, Clone)]
pub(super) struct Arg {
    pub pos: usize,
    pub expr: Expr,
}

#[derive(Debug, Clone)]
pub(super) enum Expr {
    Bool(bool),
    Chain(Box<Arg>, Vec<String>),
    Dot,
    Field(Vec<String>),
    Identifier(String),
    Nil,
    Number(Number, String),
    Pipe(Pipe),
    /// Unquoted text and the original quoted form.
    String(String, String),
    /// `$name` followed by any field names.
    Variable(Vec<String>),
}

#[derive(Debug, Clone)]
pub(super) enum Node {
    Text(String),
    Action(Pipe),
    Break,
    Continue,
    If(Pipe, Vec<Node>, Option<Vec<Node>>),
    Range(Pipe, Vec<Node>, Option<Vec<Node>>),
    With(Pipe, Vec<Node>, Option<Vec<Node>>),
    Template(usize, String, Option<Pipe>),
}

/// `PipeNode.writeTo`.
impl std::fmt::Display for Pipe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if !self.decl.is_empty() {
            let op = if self.is_assign { "=" } else { ":=" };
            write!(f, "{} {op} ", self.decl.join(", "))?;
        }
        for (i, cmd) in self.cmds.iter().enumerate() {
            if i > 0 {
                write!(f, " | ")?;
            }
            write!(f, "{cmd}")?;
        }
        Ok(())
    }
}

/// `CommandNode.writeTo`.
impl std::fmt::Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (i, arg) in self.args.iter().enumerate() {
            if i > 0 {
                write!(f, " ")?;
            }
            write!(f, "{arg}")?;
        }
        Ok(())
    }
}

impl std::fmt::Display for Arg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.expr {
            Expr::Bool(b) => write!(f, "{b}"),
            Expr::Chain(base, fields) => {
                write!(f, "{base}")?;
                fields.iter().try_for_each(|x| write!(f, ".{x}"))
            }
            Expr::Dot => write!(f, "."),
            Expr::Field(fields) => fields.iter().try_for_each(|x| write!(f, ".{x}")),
            Expr::Identifier(name) => write!(f, "{name}"),
            Expr::Nil => write!(f, "nil"),
            Expr::Number(_, text) => write!(f, "{text}"),
            Expr::Pipe(pipe) => write!(f, "({pipe})"),
            Expr::String(_, quoted) => write!(f, "{quoted}"),
            Expr::Variable(idents) => write!(f, "{}", idents.join(".")),
        }
    }
}

/// `strconv.UnquoteChar`: the value (a byte for `\x`/octal escapes) and the
/// remaining input.
fn unquote_char(s: &str, quote: char) -> Option<(u32, bool, &str)> {
    let mut chars = s.chars();
    let c = chars.next()?;
    if c != '\\' {
        return (c != quote).then_some((c as u32, false, chars.as_str()));
    }
    let e = chars.next()?;
    let rest = chars.as_str();
    let digits = |s: &str, n: usize, radix: u32| {
        let d = s.get(..n)?;
        d.chars()
            .all(|c| c.is_digit(radix))
            .then(|| u32::from_str_radix(d, radix).ok())?
    };
    let simple = |v: u8| Some((u32::from(v), false, rest));
    match e {
        'a' => simple(7),
        'b' => simple(8),
        'f' => simple(12),
        'n' => simple(b'\n'),
        'r' => simple(b'\r'),
        't' => simple(b'\t'),
        'v' => simple(11),
        '\\' => simple(b'\\'),
        '\'' | '"' if e == quote => simple(e as u8),
        'x' => Some((digits(rest, 2, 16)?, true, &rest[2..])),
        'u' => Some((digits(rest, 4, 16)?, false, &rest[4..])),
        'U' => Some((digits(rest, 8, 16)?, false, &rest[8..])),
        '0'..='7' => {
            let tail = &s[1..];
            let v = digits(tail, 3, 8)?;
            (v <= 255).then_some((v, true, &tail[3..]))
        }
        _ => None,
    }
}

/// `strconv.Unquote` for string and raw string tokens.
fn unquote(token: &str) -> Result<String> {
    let invalid = || "invalid syntax".to_string();
    let inner = &token[1..token.len() - 1];
    if token.starts_with('`') {
        return Ok(inner.replace('\r', ""));
    }
    let mut out = Vec::new();
    let mut rest = inner;
    while !rest.is_empty() {
        let (value, byte, tail) = unquote_char(rest, '"').ok_or_else(invalid)?;
        if byte {
            out.push(value as u8);
        } else {
            let c = char::from_u32(value).ok_or_else(invalid)?;
            out.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
        }
        rest = tail;
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

/// `newNumber`, without complex constants.
fn new_number(item: &Item) -> Result<Number> {
    let text = item.val.as_str();
    let illegal = || format!("illegal number syntax: {text:?}");
    if item.kind == Kind::CharConstant {
        return match unquote_char(&text[1..], '\'') {
            Some((value, _, "'")) => Ok(Number {
                int: Some(i64::from(value)),
                uint: true,
                float: f64::from(value),
            }),
            _ => Err(format!("malformed character constant: {text}")),
        };
    }
    let plain = text.replace('_', "");
    let (negative, unsigned) = match plain.as_bytes().first() {
        Some(b'-') => (true, &plain[1..]),
        Some(b'+') => (false, &plain[1..]),
        _ => (false, plain.as_str()),
    };
    let lower = unsigned.to_ascii_lowercase();
    let (digits, radix) = if let Some(d) = lower.strip_prefix("0x") {
        (d, 16)
    } else if let Some(d) = lower.strip_prefix("0o") {
        (d, 8)
    } else if let Some(d) = lower.strip_prefix("0b") {
        (d, 2)
    } else if lower.len() > 1 && lower.starts_with('0') && lower.bytes().all(|b| b.is_ascii_digit())
    {
        (&lower[1..], 8)
    } else {
        (lower.as_str(), 10)
    };
    if let Ok(u) = u64::from_str_radix(digits, radix) {
        let int = if negative {
            0i64.checked_sub_unsigned(u)
        } else {
            i64::try_from(u).ok()
        };
        let float = if negative { -(u as f64) } else { u as f64 };
        if negative && int.is_none() {
            return Err(format!("integer overflow: {text:?}"));
        }
        return Ok(Number {
            int,
            uint: !negative || u == 0,
            float,
        });
    }
    if radix != 10 {
        return Err(illegal());
    }
    let float: f64 = plain.parse().map_err(|_| illegal())?;
    if !plain.contains(['.', 'e', 'E']) {
        return Err(format!("integer overflow: {text:?}"));
    }
    let integral = float == float.trunc() && float.abs() < i64::MAX as f64;
    Ok(Number {
        int: integral.then_some(float as i64),
        uint: integral && float >= 0.0,
        float,
    })
}

/// How an item list ended.
enum End {
    End,
    /// `{{else}}`; with `else if` / `else with` the keyword is still pending.
    Else,
}

enum Parsed {
    Node(Node),
    End(End),
}

/// Upstream has no nesting limit; this keeps a hostile template from
/// overflowing the stack.
const MAX_PARSE_DEPTH: usize = 1000;

struct Parser<'a> {
    items: Vec<Item>,
    at: usize,
    vars: Vec<String>,
    range_depth: usize,
    depth: usize,
    action_line: usize,
    templates: &'a mut HashMap<String, Vec<Node>>,
}

impl Parser<'_> {
    fn peek(&self) -> &Item {
        &self.items[self.at.min(self.items.len() - 1)]
    }

    fn next(&mut self) -> Item {
        let item = self.peek().clone();
        self.at += 1;
        item
    }

    fn peek_non_space(&mut self) -> &Item {
        while self.peek().kind == Kind::Space {
            self.at += 1;
        }
        self.peek()
    }

    fn next_non_space(&mut self) -> Item {
        self.peek_non_space();
        self.next()
    }

    fn error<T>(&self, message: impl std::fmt::Display) -> Result<T> {
        let last = self.at.saturating_sub(1).min(self.items.len() - 1);
        Err(format!(
            "template: output:{}: {message}",
            self.items[last].line
        ))
    }

    fn unexpected<T>(&self, item: &Item, context: &str) -> Result<T> {
        if item.kind == Kind::Error {
            let mut extra = String::new();
            if self.action_line != 0 && self.action_line != item.line {
                extra = format!(" in action started at output:{}", self.action_line);
                if item.val.ends_with(" action") {
                    extra = extra[" in action".len()..].to_string();
                }
            }
            return self.error(format!("{}{extra}", item.val));
        }
        let shown = match item.kind {
            Kind::Eof => "EOF".to_string(),
            k if k >= Kind::Block => format!("<{}>", item.val),
            _ if item.val.len() > 10 => {
                let head: String = item.val.chars().take(10).collect();
                format!("{head:?}...")
            }
            _ => format!("{:?}", item.val),
        };
        self.error(format!("unexpected {shown} in {context}"))
    }

    fn expect(&mut self, kind: Kind, context: &str) -> Result<Item> {
        let item = self.next_non_space();
        if item.kind != kind {
            return self.unexpected(&item, context);
        }
        Ok(item)
    }

    /// `Tree.add`.
    fn add(&mut self, name: String, root: Vec<Node>) -> Result<()> {
        let empty = |nodes: &[Node]| {
            nodes
                .iter()
                .all(|n| matches!(n, Node::Text(t) if t.trim().is_empty()))
        };
        match self.templates.get(&name) {
            Some(old) if !empty(old) => {
                if !empty(&root) {
                    return self.error(format!(
                        "template: multiple definition of template {name:?}"
                    ));
                }
            }
            _ => {
                self.templates.insert(name, root);
            }
        }
        Ok(())
    }

    fn parse(&mut self) -> Result<Vec<Node>> {
        let mut root = Vec::new();
        while self.peek().kind != Kind::Eof {
            if self.peek().kind == Kind::LeftDelim {
                let mark = self.at;
                self.at += 1;
                if self.next_non_space().kind == Kind::Define {
                    self.definition()?;
                    continue;
                }
                self.at = mark;
            }
            match self.text_or_action()? {
                Parsed::Node(node) => root.push(node),
                Parsed::End(End::End) => return self.error("unexpected {{end}}"),
                Parsed::End(End::Else) => return self.error("unexpected {{else}}"),
            }
        }
        Ok(root)
    }

    /// A `define` or `block` body has its own variable scope.
    fn body(&mut self, context: &str) -> Result<Vec<Node>> {
        let vars = std::mem::replace(&mut self.vars, vec!["$".to_string()]);
        let range_depth = std::mem::take(&mut self.range_depth);
        let (list, end) = self.item_list()?;
        self.vars = vars;
        self.range_depth = range_depth;
        match end {
            End::End => Ok(list),
            End::Else => self.error(format!("unexpected {{{{else}}}} in {context}")),
        }
    }

    fn template_name(&mut self, context: &str) -> Result<String> {
        let item = self.next_non_space();
        if !matches!(item.kind, Kind::String | Kind::RawString) {
            return self.unexpected(&item, context);
        }
        unquote(&item.val).or_else(|e| self.error(e))
    }

    fn definition(&mut self) -> Result<()> {
        let context = "define clause";
        let name = self.template_name(context)?;
        self.expect(Kind::RightDelim, context)?;
        let root = self.body(context)?;
        self.add(name, root)
    }

    fn item_list(&mut self) -> Result<(Vec<Node>, End)> {
        let mut list = Vec::new();
        while self.peek_non_space().kind != Kind::Eof {
            match self.text_or_action()? {
                Parsed::Node(node) => list.push(node),
                Parsed::End(end) => return Ok((list, end)),
            }
        }
        self.error("unexpected EOF")
    }

    fn text_or_action(&mut self) -> Result<Parsed> {
        let item = self.next_non_space();
        match item.kind {
            Kind::Text => Ok(Parsed::Node(Node::Text(item.val))),
            Kind::LeftDelim => {
                self.action_line = item.line;
                self.depth += 1;
                if self.depth > MAX_PARSE_DEPTH {
                    return self.error("max nesting depth exceeded");
                }
                let parsed = self.action();
                self.depth -= 1;
                self.action_line = 0;
                parsed
            }
            _ => self.unexpected(&item, "input"),
        }
    }

    fn action(&mut self) -> Result<Parsed> {
        let item = self.next_non_space();
        let node = match item.kind {
            Kind::Block => {
                let context = "block clause";
                let pos = self.peek_non_space().pos;
                let name = self.template_name(context)?;
                let pipe = self.pipeline(context, Kind::RightDelim)?;
                let root = self.body(context)?;
                self.add(name.clone(), root)?;
                Node::Template(pos, name, Some(pipe))
            }
            Kind::Break | Kind::Continue => {
                let context = format!("{{{{{}}}}}", item.val);
                self.expect(Kind::RightDelim, &context)?;
                if self.range_depth == 0 {
                    return self.error(format!("{context} outside {{{{range}}}}"));
                }
                if item.kind == Kind::Break {
                    Node::Break
                } else {
                    Node::Continue
                }
            }
            Kind::Else => {
                if !matches!(self.peek_non_space().kind, Kind::If | Kind::With) {
                    self.expect(Kind::RightDelim, "else")?;
                }
                return Ok(Parsed::End(End::Else));
            }
            Kind::End => {
                self.expect(Kind::RightDelim, "end")?;
                return Ok(Parsed::End(End::End));
            }
            Kind::If => {
                let (pipe, list, other) = self.control("if")?;
                Node::If(pipe, list, other)
            }
            Kind::Range => {
                let (pipe, list, other) = self.control("range")?;
                Node::Range(pipe, list, other)
            }
            Kind::With => {
                let (pipe, list, other) = self.control("with")?;
                Node::With(pipe, list, other)
            }
            Kind::Template => {
                let context = "template clause";
                let pos = self.peek_non_space().pos;
                let name = self.template_name(context)?;
                let pipe = if self.peek_non_space().kind == Kind::RightDelim {
                    self.at += 1;
                    None
                } else {
                    Some(self.pipeline(context, Kind::RightDelim)?)
                };
                Node::Template(pos, name, pipe)
            }
            _ => {
                self.at -= 1;
                Node::Action(self.pipeline("command", Kind::RightDelim)?)
            }
        };
        Ok(Parsed::Node(node))
    }

    /// `parseControl`.
    #[allow(clippy::type_complexity)]
    fn control(&mut self, context: &str) -> Result<(Pipe, Vec<Node>, Option<Vec<Node>>)> {
        let vars = self.vars.len();
        let pipe = self.pipeline(context, Kind::RightDelim)?;
        if context == "range" {
            self.range_depth += 1;
        }
        let (list, end) = self.item_list()?;
        if context == "range" {
            self.range_depth -= 1;
        }
        let mut other = None;
        if matches!(end, End::Else) {
            let chained = match self.peek().kind {
                Kind::If => context == "if",
                Kind::With => context == "with",
                _ => false,
            };
            if chained {
                self.at += 1;
                let (pipe, list, rest) = self.control(context)?;
                other = Some(vec![if context == "if" {
                    Node::If(pipe, list, rest)
                } else {
                    Node::With(pipe, list, rest)
                }]);
            } else {
                let (list, end) = self.item_list()?;
                if matches!(end, End::Else) {
                    return self.error("expected end; found {{else}}");
                }
                other = Some(list);
            }
        }
        self.vars.truncate(vars);
        Ok((pipe, list, other))
    }

    fn pipeline(&mut self, context: &str, end: Kind) -> Result<Pipe> {
        let mut pipe = Pipe {
            pos: self.peek_non_space().pos,
            is_assign: false,
            decl: Vec::new(),
            cmds: Vec::new(),
        };
        // Declarations or assignments.
        while self.peek_non_space().kind == Kind::Variable {
            let mark = self.at;
            let variable = self.next();
            let next = self.peek_non_space().clone();
            if matches!(next.kind, Kind::Assign | Kind::Declare) {
                pipe.is_assign = next.kind == Kind::Assign;
                self.at += 1;
                pipe.decl.push(variable.val.clone());
                self.vars.push(variable.val);
            } else if next.kind == Kind::Char && next.val == "," {
                self.at += 1;
                pipe.decl.push(variable.val.clone());
                self.vars.push(variable.val);
                if context == "range" && pipe.decl.len() < 2 {
                    match self.peek_non_space().kind {
                        Kind::Variable | Kind::RightDelim | Kind::RightParen => continue,
                        _ => return self.error("range can only initialize variables"),
                    }
                }
                return self.error(format!("too many declarations in {context}"));
            } else {
                self.at = mark;
            }
            break;
        }
        loop {
            let item = self.next_non_space();
            if item.kind == end {
                self.check_pipeline(&pipe, context)?;
                return Ok(pipe);
            }
            match item.kind {
                Kind::Bool
                | Kind::CharConstant
                | Kind::Complex
                | Kind::Dot
                | Kind::Field
                | Kind::Identifier
                | Kind::Number
                | Kind::Nil
                | Kind::RawString
                | Kind::String
                | Kind::Variable
                | Kind::LeftParen => {
                    self.at -= 1;
                    let command = self.command()?;
                    pipe.cmds.push(command);
                }
                _ => return self.unexpected(&item, context),
            }
        }
    }

    fn check_pipeline(&self, pipe: &Pipe, context: &str) -> Result<()> {
        if pipe.cmds.is_empty() {
            return self.error(format!("missing value for {context}"));
        }
        for (i, cmd) in pipe.cmds.iter().enumerate().skip(1) {
            if matches!(
                cmd.args[0].expr,
                Expr::Bool(_) | Expr::Dot | Expr::Nil | Expr::Number(..) | Expr::String(..)
            ) {
                return self.error(format!(
                    "non executable command in pipeline stage {}",
                    i + 1
                ));
            }
        }
        Ok(())
    }

    fn command(&mut self) -> Result<Command> {
        let mut args = Vec::new();
        loop {
            self.peek_non_space();
            if let Some(arg) = self.operand()? {
                args.push(arg);
            }
            let item = self.next();
            match item.kind {
                Kind::Space => continue,
                Kind::RightDelim | Kind::RightParen => self.at -= 1,
                Kind::Pipe => {}
                _ => return self.unexpected(&item, "operand"),
            }
            break;
        }
        if args.is_empty() {
            return self.error("empty command");
        }
        Ok(Command { args })
    }

    fn operand(&mut self) -> Result<Option<Arg>> {
        let Some(mut arg) = self.term()? else {
            return Ok(None);
        };
        if self.peek().kind == Kind::Field {
            let pos = self.peek().pos;
            let mut fields = Vec::new();
            while self.peek().kind == Kind::Field {
                fields.push(self.next().val[1..].to_string());
            }
            arg = match arg.expr {
                Expr::Field(mut head) => {
                    head.extend(fields);
                    Arg {
                        pos,
                        expr: Expr::Field(head),
                    }
                }
                Expr::Variable(mut head) => {
                    head.extend(fields);
                    Arg {
                        pos,
                        expr: Expr::Variable(head),
                    }
                }
                Expr::Bool(_) | Expr::String(..) | Expr::Number(..) | Expr::Nil | Expr::Dot => {
                    return self.error(format!("unexpected . after term {:?}", arg.to_string()))
                }
                _ => Arg {
                    pos,
                    expr: Expr::Chain(Box::new(arg), fields),
                },
            };
        }
        Ok(Some(arg))
    }

    fn term(&mut self) -> Result<Option<Arg>> {
        let item = self.next_non_space();
        let expr = match item.kind {
            Kind::Identifier => {
                if !funcs::is_function(&item.val) {
                    return self.error(format!("function {:?} not defined", item.val));
                }
                Expr::Identifier(item.val.clone())
            }
            Kind::Dot => Expr::Dot,
            Kind::Nil => Expr::Nil,
            Kind::Variable => {
                if !self.vars.contains(&item.val) {
                    return self.error(format!("undefined variable {:?}", item.val));
                }
                Expr::Variable(vec![item.val.clone()])
            }
            Kind::Field => Expr::Field(vec![item.val[1..].to_string()]),
            Kind::Bool => Expr::Bool(item.val == "true"),
            Kind::CharConstant | Kind::Number => {
                let number = new_number(&item).or_else(|e| self.error(e))?;
                Expr::Number(number, item.val.clone())
            }
            Kind::Complex => {
                return self.error(format!("complex constants are not supported: {}", item.val))
            }
            Kind::LeftParen => {
                self.depth += 1;
                if self.depth > MAX_PARSE_DEPTH {
                    return self.error("max expression depth exceeded");
                }
                let pipe = self.pipeline("parenthesized pipeline", Kind::RightParen)?;
                self.depth -= 1;
                Expr::Pipe(pipe)
            }
            Kind::String | Kind::RawString => {
                let text = unquote(&item.val).or_else(|e| self.error(e))?;
                Expr::String(text, item.val.clone())
            }
            _ => {
                self.at -= 1;
                return Ok(None);
            }
        };
        Ok(Some(Arg {
            pos: item.pos,
            expr,
        }))
    }
}

/// The root template's name (`template.New("output")`).
pub(super) const ROOT: &str = "output";

/// `Tree.Parse`: the root template and every `define`/`block`.
pub(super) fn parse(text: &str) -> Result<HashMap<String, Vec<Node>>> {
    let mut templates = HashMap::new();
    let mut parser = Parser {
        items: lex(text),
        at: 0,
        vars: vec!["$".to_string()],
        range_depth: 0,
        depth: 0,
        action_line: 0,
        templates: &mut templates,
    };
    let root = parser.parse()?;
    parser.add(ROOT.to_string(), root)?;
    Ok(templates)
}
