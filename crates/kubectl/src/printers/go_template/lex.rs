//! Port of Go's `text/template/parse/lex.go` with the default `{{ }}`
//! delimiters. The whole input is lexed up front; a lexical error ends the
//! item list with an [`Kind::Error`] item, which the parser reports when it
//! reaches it.

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Kind {
    Error,
    Bool,
    Char,
    CharConstant,
    Complex,
    Assign,
    Declare,
    Eof,
    Field,
    Identifier,
    LeftDelim,
    LeftParen,
    Number,
    Pipe,
    RawString,
    RightDelim,
    RightParen,
    Space,
    String,
    Text,
    Variable,
    // Keywords.
    Block,
    Break,
    Continue,
    Dot,
    Define,
    Else,
    End,
    If,
    Nil,
    Range,
    Template,
    With,
}

#[derive(Debug, Clone)]
pub(super) struct Item {
    pub kind: Kind,
    pub pos: usize,
    pub val: String,
    pub line: usize,
}

const LEFT: &str = "{{";
const RIGHT: &str = "}}";
const LEFT_COMMENT: &str = "/*";
const RIGHT_COMMENT: &str = "*/";

fn is_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\r' | '\n')
}

fn is_alphanumeric(c: char) -> bool {
    c == '_' || c.is_alphabetic() || c.is_numeric()
}

fn has_left_trim_marker(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() >= 2 && b[0] == b'-' && is_space(b[1] as char)
}

fn has_right_trim_marker(s: &[u8]) -> bool {
    s.len() >= 2 && is_space(s[0] as char) && s[1] == b'-'
}

fn left_trim_len(s: &str) -> usize {
    s.len() - s.trim_start_matches(is_space).len()
}

/// Go's `%#U`.
fn unicode_name(c: Option<char>) -> String {
    match c {
        Some(c) if !c.is_control() => format!("U+{:04X} '{c}'", c as u32),
        Some(c) => format!("U+{:04X}", c as u32),
        None => "EOF".to_string(),
    }
}

struct Lexer<'a> {
    input: &'a str,
    start: usize,
    pos: usize,
    paren_depth: i32,
    inside_action: bool,
    items: Vec<Item>,
}

impl Lexer<'_> {
    fn rest(&self) -> &str {
        &self.input[self.pos..]
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn next(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.pos += c.len_utf8();
        Some(c)
    }

    fn line_at(&self, pos: usize) -> usize {
        1 + self.input[..pos].matches('\n').count()
    }

    fn emit(&mut self, kind: Kind) {
        self.items.push(Item {
            kind,
            pos: self.start,
            val: self.input[self.start..self.pos].to_string(),
            line: self.line_at(self.start),
        });
        self.start = self.pos;
    }

    fn error(&mut self, message: impl Into<String>) {
        self.items.push(Item {
            kind: Kind::Error,
            pos: self.start,
            val: message.into(),
            line: self.line_at(self.start),
        });
    }

    fn accept(&mut self, valid: &str) -> bool {
        match self.peek() {
            Some(c) if valid.contains(c) => {
                self.pos += c.len_utf8();
                true
            }
            _ => false,
        }
    }

    fn accept_run(&mut self, valid: &str) {
        while self.accept(valid) {}
    }

    /// `atRightDelim`: (at the delimiter, preceded by a trim marker).
    fn at_right_delim(&self) -> (bool, bool) {
        let bytes = &self.input.as_bytes()[self.pos..];
        if has_right_trim_marker(bytes) && bytes[2..].starts_with(RIGHT.as_bytes()) {
            return (true, true);
        }
        (self.rest().starts_with(RIGHT), false)
    }

    fn at_terminator(&self) -> bool {
        match self.peek() {
            None => true,
            Some(c) if is_space(c) => true,
            Some('.' | ',' | '|' | ':' | ')' | '(') => true,
            Some(_) => self.rest().starts_with(RIGHT),
        }
    }

    /// `lexText`; false once the input is consumed.
    fn text(&mut self) -> bool {
        let Some(x) = self.rest().find(LEFT) else {
            self.pos = self.input.len();
            if self.pos > self.start {
                self.emit(Kind::Text);
            }
            self.emit(Kind::Eof);
            return false;
        };
        self.pos += x;
        let delim_pos = self.pos;
        if x > 0 {
            if has_left_trim_marker(&self.input[delim_pos + LEFT.len()..]) {
                self.pos = self.start
                    + self.input[self.start..delim_pos]
                        .trim_end_matches(is_space)
                        .len();
            }
            if self.pos > self.start {
                self.emit(Kind::Text);
            }
            self.pos = delim_pos;
            self.start = delim_pos;
        }
        self.left_delim()
    }

    fn left_delim(&mut self) -> bool {
        self.pos += LEFT.len();
        let after_marker = if has_left_trim_marker(self.rest()) {
            2
        } else {
            0
        };
        if self.input[self.pos + after_marker..].starts_with(LEFT_COMMENT) {
            self.pos += after_marker;
            self.start = self.pos;
            return self.comment();
        }
        self.emit(Kind::LeftDelim);
        self.inside_action = true;
        self.pos += after_marker;
        self.start = self.pos;
        self.paren_depth = 0;
        true
    }

    fn comment(&mut self) -> bool {
        self.pos += LEFT_COMMENT.len();
        let Some(x) = self.rest().find(RIGHT_COMMENT) else {
            self.error("unclosed comment");
            return false;
        };
        self.pos += x + RIGHT_COMMENT.len();
        let (delim, trim) = self.at_right_delim();
        if !delim {
            self.error("comment ends before closing delimiter");
            return false;
        }
        if trim {
            self.pos += 2;
        }
        self.pos += RIGHT.len();
        if trim {
            self.pos += left_trim_len(self.rest());
        }
        self.start = self.pos;
        true
    }

    fn right_delim(&mut self) {
        let (_, trim) = self.at_right_delim();
        if trim {
            self.pos += 2;
            self.start = self.pos;
        }
        self.pos += RIGHT.len();
        self.emit(Kind::RightDelim);
        if trim {
            self.pos += left_trim_len(self.rest());
            self.start = self.pos;
        }
        self.inside_action = false;
    }

    /// `lexInsideAction`; false on a lexical error.
    fn inside(&mut self) -> bool {
        if self.at_right_delim().0 {
            if self.paren_depth == 0 {
                self.right_delim();
                return true;
            }
            self.error("unclosed left paren");
            return false;
        }
        let Some(c) = self.next() else {
            self.error("unclosed action");
            return false;
        };
        match c {
            c if is_space(c) => {
                self.pos -= 1;
                self.space();
            }
            '=' => self.emit(Kind::Assign),
            ':' => {
                if self.next() != Some('=') {
                    self.error("expected :=");
                    return false;
                }
                self.emit(Kind::Declare);
            }
            '|' => self.emit(Kind::Pipe),
            '"' => return self.quoted('"', Kind::String, "unterminated quoted string"),
            '`' => {
                let Some(x) = self.rest().find('`') else {
                    self.error("unterminated raw quoted string");
                    return false;
                };
                self.pos += x + 1;
                self.emit(Kind::RawString);
            }
            '$' => return self.field_or_variable(Kind::Variable),
            '\'' => {
                return self.quoted('\'', Kind::CharConstant, "unterminated character constant")
            }
            '.' if !self.peek().is_some_and(|c| c.is_ascii_digit()) => {
                return self.field_or_variable(Kind::Field)
            }
            '.' | '+' | '-' | '0'..='9' => {
                self.pos -= 1;
                return self.number();
            }
            c if is_alphanumeric(c) => {
                self.pos -= c.len_utf8();
                return self.identifier();
            }
            '(' => {
                self.paren_depth += 1;
                self.emit(Kind::LeftParen);
            }
            ')' => {
                self.paren_depth -= 1;
                if self.paren_depth < 0 {
                    self.error("unexpected right paren");
                    return false;
                }
                self.emit(Kind::RightParen);
            }
            c if c.is_ascii_graphic() => self.emit(Kind::Char),
            c => {
                self.error(format!(
                    "unrecognized character in action: {}",
                    unicode_name(Some(c))
                ));
                return false;
            }
        }
        true
    }

    fn space(&mut self) {
        let mut spaces = 0;
        while self.peek().is_some_and(is_space) {
            self.pos += 1;
            spaces += 1;
        }
        // A trim-marked closing delimiter owns the last space.
        let bytes = &self.input.as_bytes()[self.pos - 1..];
        if has_right_trim_marker(bytes) && bytes[2..].starts_with(RIGHT.as_bytes()) {
            self.pos -= 1;
            if spaces == 1 {
                self.right_delim();
                return;
            }
        }
        self.emit(Kind::Space);
    }

    fn quoted(&mut self, quote: char, kind: Kind, unterminated: &str) -> bool {
        loop {
            match self.next() {
                Some('\\') => {
                    if matches!(self.next(), None | Some('\n')) {
                        break;
                    }
                }
                None | Some('\n') => break,
                Some(c) if c == quote => {
                    self.emit(kind);
                    return true;
                }
                Some(_) => {}
            }
        }
        self.error(unterminated);
        false
    }

    fn identifier(&mut self) -> bool {
        while self.peek().is_some_and(is_alphanumeric) {
            self.next();
        }
        if !self.at_terminator() {
            let c = self.peek();
            self.error(format!("bad character {}", unicode_name(c)));
            return false;
        }
        let kind = match &self.input[self.start..self.pos] {
            "block" => Kind::Block,
            "break" => Kind::Break,
            "continue" => Kind::Continue,
            "define" => Kind::Define,
            "else" => Kind::Else,
            "end" => Kind::End,
            "if" => Kind::If,
            "nil" => Kind::Nil,
            "range" => Kind::Range,
            "template" => Kind::Template,
            "with" => Kind::With,
            "true" | "false" => Kind::Bool,
            _ => Kind::Identifier,
        };
        self.emit(kind);
        true
    }

    fn field_or_variable(&mut self, kind: Kind) -> bool {
        if self.at_terminator() {
            // Nothing interesting follows: "." or "$".
            self.emit(if kind == Kind::Variable {
                Kind::Variable
            } else {
                Kind::Dot
            });
            return true;
        }
        while self.peek().is_some_and(is_alphanumeric) {
            self.next();
        }
        if !self.at_terminator() {
            let c = self.peek();
            self.error(format!("bad character {}", unicode_name(c)));
            return false;
        }
        self.emit(kind);
        true
    }

    fn scan_number(&mut self) -> bool {
        self.accept("+-");
        let mut digits = "0123456789_";
        let mut decimal = true;
        let mut hex = false;
        if self.accept("0") {
            if self.accept("xX") {
                digits = "0123456789abcdefABCDEF_";
                (decimal, hex) = (false, true);
            } else if self.accept("oO") {
                digits = "01234567_";
                decimal = false;
            } else if self.accept("bB") {
                digits = "01_";
                decimal = false;
            }
        }
        self.accept_run(digits);
        if self.accept(".") {
            self.accept_run(digits);
        }
        if decimal && self.accept("eE") {
            self.accept("+-");
            self.accept_run("0123456789_");
        }
        if hex && self.accept("pP") {
            self.accept("+-");
            self.accept_run("0123456789_");
        }
        self.accept("i");
        if self.peek().is_some_and(is_alphanumeric) {
            self.next();
            return false;
        }
        true
    }

    fn number(&mut self) -> bool {
        let mut ok = self.scan_number();
        let mut kind = Kind::Number;
        if ok && matches!(self.peek(), Some('+' | '-')) {
            ok = self.scan_number() && self.input[..self.pos].ends_with('i');
            kind = Kind::Complex;
        }
        if !ok {
            let text = &self.input[self.start..self.pos];
            let message = format!("bad number syntax: {text:?}");
            self.error(message);
            return false;
        }
        self.emit(kind);
        true
    }
}

pub(super) fn lex(input: &str) -> Vec<Item> {
    let mut lexer = Lexer {
        input,
        start: 0,
        pos: 0,
        paren_depth: 0,
        inside_action: false,
        items: Vec::new(),
    };
    loop {
        let more = if lexer.inside_action {
            lexer.inside()
        } else {
            lexer.text()
        };
        if !more {
            return lexer.items;
        }
    }
}
