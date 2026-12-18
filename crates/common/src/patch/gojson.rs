//! The syntax errors of Go's `encoding/json`: the text a body that is not
//! valid JSON is rejected with (`checkValid`, `SyntaxError`).
//!
//! Port of the scanner state machine in `encoding/json/scanner.go` (Go 1.24;
//! `sigs.k8s.io/json` and `json-patch` share these messages): the same
//! states, the same `error(c, context)` strings, `quoteChar`, the
//! `maxNestingDepth` of 10000 and the `unexpected end of JSON input` of
//! `scanner.eof`. Only the first error is produced; Rust's `serde_json` is
//! used to decide validity elsewhere, this supplies Go's wording.

#[derive(Clone, Copy, PartialEq)]
enum Step {
    BeginValue,
    BeginValueOrEmpty,
    BeginStringOrEmpty,
    BeginString,
    EndValue,
    EndTop,
    InString,
    InStringEsc,
    InStringEscU(u8),
    Neg,
    Zero,
    One,
    Dot,
    Dot0,
    E,
    ESign,
    E0,
    /// A literal being spelled: the word and how many bytes are matched.
    Literal(&'static str, usize),
}

#[derive(Clone, Copy, PartialEq)]
enum Parse {
    ObjectKey,
    ObjectValue,
    ArrayValue,
}

const MAX_NESTING_DEPTH: usize = 10000;

struct Scanner {
    step: Step,
    end_top: bool,
    parse_state: Vec<Parse>,
}

fn is_space(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\r' | b'\n')
}

/// `quoteChar` (scanner.go): `strconv.Quote` of the byte read as a rune.
fn quote_char(c: u8) -> String {
    match c {
        b'\'' => return "'\\''".to_string(),
        b'"' => return "'\"'".to_string(),
        _ => {}
    }
    let body = match c {
        0x07 => "\\a".to_string(),
        0x08 => "\\b".to_string(),
        0x0c => "\\f".to_string(),
        b'\n' => "\\n".to_string(),
        b'\r' => "\\r".to_string(),
        b'\t' => "\\t".to_string(),
        0x0b => "\\v".to_string(),
        b'\\' => "\\\\".to_string(),
        0x00..=0x1f | 0x7f => format!("\\x{c:02x}"),
        0x20..=0x7e => (c as char).to_string(),
        // U+0080..U+00FF: printable (Go's IsPrint) except the C1 controls,
        // NBSP and the soft hyphen.
        0x80..=0x9f | 0xa0 | 0xad => format!("\\u{c:04x}"),
        _ => (c as char).to_string(),
    };
    format!("'{body}'")
}

impl Scanner {
    fn err(c: u8, context: &str) -> String {
        format!("invalid character {} {}", quote_char(c), context)
    }

    fn push(&mut self, c: u8, state: Parse) -> Result<(), String> {
        self.parse_state.push(state);
        if self.parse_state.len() <= MAX_NESTING_DEPTH {
            Ok(())
        } else {
            Err(Self::err(c, "exceeded max depth"))
        }
    }

    fn pop(&mut self) {
        self.parse_state.pop();
        if self.parse_state.is_empty() {
            self.step = Step::EndTop;
            self.end_top = true;
        } else {
            self.step = Step::EndValue;
        }
    }

    fn state_end_value(&mut self, c: u8) -> Result<(), String> {
        let Some(&ps) = self.parse_state.last() else {
            self.step = Step::EndTop;
            self.end_top = true;
            return self.state_end_top(c);
        };
        if is_space(c) {
            self.step = Step::EndValue;
            return Ok(());
        }
        let n = self.parse_state.len();
        match ps {
            Parse::ObjectKey => {
                if c == b':' {
                    self.parse_state[n - 1] = Parse::ObjectValue;
                    self.step = Step::BeginValue;
                    return Ok(());
                }
                Err(Self::err(c, "after object key"))
            }
            Parse::ObjectValue => {
                if c == b',' {
                    self.parse_state[n - 1] = Parse::ObjectKey;
                    self.step = Step::BeginString;
                    return Ok(());
                }
                if c == b'}' {
                    self.pop();
                    return Ok(());
                }
                Err(Self::err(c, "after object key:value pair"))
            }
            Parse::ArrayValue => {
                if c == b',' {
                    self.step = Step::BeginValue;
                    return Ok(());
                }
                if c == b']' {
                    self.pop();
                    return Ok(());
                }
                Err(Self::err(c, "after array element"))
            }
        }
    }

    fn state_end_top(&mut self, c: u8) -> Result<(), String> {
        if !is_space(c) {
            return Err(Self::err(c, "after top-level value"));
        }
        Ok(())
    }

    fn state_begin_value(&mut self, c: u8) -> Result<(), String> {
        if is_space(c) {
            return Ok(());
        }
        match c {
            b'{' => {
                self.step = Step::BeginStringOrEmpty;
                self.push(c, Parse::ObjectKey)
            }
            b'[' => {
                self.step = Step::BeginValueOrEmpty;
                self.push(c, Parse::ArrayValue)
            }
            b'"' => {
                self.step = Step::InString;
                Ok(())
            }
            b'-' => {
                self.step = Step::Neg;
                Ok(())
            }
            b'0' => {
                self.step = Step::Zero;
                Ok(())
            }
            b't' => {
                self.step = Step::Literal("true", 1);
                Ok(())
            }
            b'f' => {
                self.step = Step::Literal("false", 1);
                Ok(())
            }
            b'n' => {
                self.step = Step::Literal("null", 1);
                Ok(())
            }
            b'1'..=b'9' => {
                self.step = Step::One;
                Ok(())
            }
            _ => Err(Self::err(c, "looking for beginning of value")),
        }
    }

    fn step(&mut self, c: u8) -> Result<(), String> {
        let hex = |c: u8| c.is_ascii_hexdigit();
        match self.step {
            Step::BeginValue => self.state_begin_value(c),
            Step::BeginValueOrEmpty => {
                if is_space(c) {
                    return Ok(());
                }
                if c == b']' {
                    return self.state_end_value(c);
                }
                self.state_begin_value(c)
            }
            Step::BeginStringOrEmpty => {
                if is_space(c) {
                    return Ok(());
                }
                if c == b'}' {
                    let n = self.parse_state.len();
                    self.parse_state[n - 1] = Parse::ObjectValue;
                    return self.state_end_value(c);
                }
                self.begin_string(c)
            }
            Step::BeginString => self.begin_string(c),
            Step::EndValue => self.state_end_value(c),
            Step::EndTop => self.state_end_top(c),
            Step::InString => {
                match c {
                    b'"' => self.step = Step::EndValue,
                    b'\\' => self.step = Step::InStringEsc,
                    c if c < 0x20 => return Err(Self::err(c, "in string literal")),
                    _ => {}
                }
                Ok(())
            }
            Step::InStringEsc => match c {
                b'b' | b'f' | b'n' | b'r' | b't' | b'\\' | b'/' | b'"' => {
                    self.step = Step::InString;
                    Ok(())
                }
                b'u' => {
                    self.step = Step::InStringEscU(0);
                    Ok(())
                }
                _ => Err(Self::err(c, "in string escape code")),
            },
            Step::InStringEscU(n) => {
                if !hex(c) {
                    return Err(Self::err(c, "in \\u hexadecimal character escape"));
                }
                self.step = if n == 3 {
                    Step::InString
                } else {
                    Step::InStringEscU(n + 1)
                };
                Ok(())
            }
            Step::Neg => {
                if c == b'0' {
                    self.step = Step::Zero;
                    return Ok(());
                }
                if (b'1'..=b'9').contains(&c) {
                    self.step = Step::One;
                    return Ok(());
                }
                Err(Self::err(c, "in numeric literal"))
            }
            Step::One => {
                if c.is_ascii_digit() {
                    return Ok(());
                }
                self.state0(c)
            }
            Step::Zero => self.state0(c),
            Step::Dot => {
                if c.is_ascii_digit() {
                    self.step = Step::Dot0;
                    return Ok(());
                }
                Err(Self::err(c, "after decimal point in numeric literal"))
            }
            Step::Dot0 => {
                if c.is_ascii_digit() {
                    return Ok(());
                }
                if c == b'e' || c == b'E' {
                    self.step = Step::E;
                    return Ok(());
                }
                self.state_end_value(c)
            }
            Step::E => {
                if c == b'+' || c == b'-' {
                    self.step = Step::ESign;
                    return Ok(());
                }
                self.e_sign(c)
            }
            Step::ESign => self.e_sign(c),
            Step::E0 => {
                if c.is_ascii_digit() {
                    return Ok(());
                }
                self.state_end_value(c)
            }
            Step::Literal(word, matched) => {
                if c == word.as_bytes()[matched] {
                    self.step = if matched + 1 == word.len() {
                        Step::EndValue
                    } else {
                        Step::Literal(word, matched + 1)
                    };
                    return Ok(());
                }
                Err(Self::err(
                    c,
                    &format!(
                        "in literal {word} (expecting {})",
                        quote_char(word.as_bytes()[matched])
                    ),
                ))
            }
        }
    }

    fn begin_string(&mut self, c: u8) -> Result<(), String> {
        if is_space(c) {
            return Ok(());
        }
        if c == b'"' {
            self.step = Step::InString;
            return Ok(());
        }
        Err(Self::err(c, "looking for beginning of object key string"))
    }

    fn state0(&mut self, c: u8) -> Result<(), String> {
        if c == b'.' {
            self.step = Step::Dot;
            return Ok(());
        }
        if c == b'e' || c == b'E' {
            self.step = Step::E;
            return Ok(());
        }
        self.state_end_value(c)
    }

    fn e_sign(&mut self, c: u8) -> Result<(), String> {
        if c.is_ascii_digit() {
            self.step = Step::E0;
            return Ok(());
        }
        Err(Self::err(c, "in exponent of numeric literal"))
    }
}

/// `checkValid(data, scan)` (scanner.go): the `SyntaxError` message Go's
/// `json.Unmarshal` reports for `data`, or `None` when it is syntactically
/// valid JSON.
pub fn syntax_error(data: &[u8]) -> Option<String> {
    let mut s = Scanner {
        step: Step::BeginValue,
        end_top: false,
        parse_state: Vec::new(),
    };
    for &c in data {
        if let Err(e) = s.step(c) {
            return Some(e);
        }
    }
    // scanner.eof: feed a space; a complete top-level value ends here.
    if s.end_top {
        return None;
    }
    if let Err(e) = s.step(b' ') {
        return Some(e);
    }
    if s.end_top {
        return None;
    }
    Some("unexpected end of JSON input".to_string())
}
