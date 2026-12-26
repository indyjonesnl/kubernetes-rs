//! `yaml.Marshal` of go.yaml.in/yaml/v2, which `sigs.k8s.io/yaml.JSONToYAML`
//! writes: the scalar styles of `encoder.stringv` (encode.go) and `resolve`
//! (resolve.go). The emitter is libyaml's, of which go-yaml's is a port.

use anyhow::{bail, Result};
use regex::Regex;
use serde::Serialize;
use serde_yaml::{Number, Value};
use std::cmp::Ordering;
use std::ffi::c_void;
use std::mem::MaybeUninit;
use std::sync::LazyLock;
#[allow(clippy::unsafe_removed_from_name)]
use unsafe_libyaml as sys;

/// `sigs.k8s.io/yaml.Marshal`, what every YAML printer of kubectl calls
/// (cli-runtime/pkg/printers/yaml.go, `YAMLPrinter.PrintObj`): the value as
/// JSON, then `yaml.Marshal` of that, which sorts the keys.
pub fn marshal<T: Serialize + ?Sized>(value: &T) -> Result<String> {
    let mut value = serde_yaml::to_value(serde_json::to_value(value)?)?;
    sort_keys(&mut value)?;
    to_go_yaml(&value)
}

/// One YAML document for `value`.
pub fn to_go_yaml(value: &Value) -> Result<String> {
    let mut emitter = Emitter::new()?;
    emitter.event(|e| unsafe {
        sys::yaml_stream_start_event_initialize(e, sys::YAML_UTF8_ENCODING).fail
    })?;
    emitter.event(|e| unsafe {
        sys::yaml_document_start_event_initialize(
            e,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            true,
        )
        .fail
    })?;
    emitter.value(value)?;
    emitter.event(|e| unsafe { sys::yaml_document_end_event_initialize(e, true).fail })?;
    emitter.event(|e| unsafe { sys::yaml_stream_end_event_initialize(e).fail })?;
    Ok(String::from_utf8(std::mem::take(&mut *emitter.output))?)
}

/// A Unicode general category, as Go's `unicode` package tests it.
struct Category(LazyLock<Regex>);

impl Category {
    fn has(&self, c: char) -> bool {
        self.0.is_match(c.encode_utf8(&mut [0; 4]))
    }
}

/// `unicode.IsLetter`.
static LETTER: Category = Category(LazyLock::new(|| Regex::new(r"^\p{L}$").unwrap()));
/// `unicode.IsDigit`.
static DIGIT: Category = Category(LazyLock::new(|| Regex::new(r"^\p{Nd}$").unwrap()));

/// `keyList.Less` (go.yaml.in/yaml/v2/sorter.go) on two string keys: letters
/// after other characters, and runs of digits by their value.
fn go_key_order(a: &str, b: &str) -> Ordering {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    for i in 0..a.len().min(b.len()) {
        if a[i] == b[i] {
            continue;
        }
        match (LETTER.has(a[i]), LETTER.has(b[i])) {
            (true, true) => return a[i].cmp(&b[i]),
            (true, false) => return Ordering::Greater,
            (false, true) => return Ordering::Less,
            (false, false) => {}
        }
        // A leading zero counts only after a non-zero digit.
        let zero = (a[i] == '0' || b[i] == '0')
            && a[..i]
                .iter()
                .rev()
                .take_while(|c| DIGIT.has(**c))
                .any(|c| *c != '0');
        let number = |s: &[char]| {
            let digits = s[i..].iter().take_while(|c| DIGIT.has(**c));
            digits.fold((i64::from(zero), 0usize), |(n, len), c| {
                // `int64(r - '0')`, for digits of any script.
                let d = i64::from(u32::from(*c)) - i64::from(b'0');
                (n.wrapping_mul(10).wrapping_add(d), len + 1)
            })
        };
        return number(&a).cmp(&number(&b)).then(a[i].cmp(&b[i]));
    }
    a.len().cmp(&b.len())
}

/// The mappings of `value` in the order of `keyList.Less`. A key that is not
/// a string cannot be encoded as JSON.
pub(crate) fn sort_keys(value: &mut Value) -> Result<()> {
    match value {
        Value::Mapping(map) => {
            let mut entries = std::mem::take(map)
                .into_iter()
                .map(|(key, value)| match key {
                    Value::String(key) => Ok((key, value)),
                    _ => bail!("json: unsupported type: map[interface {{}}]interface {{}}"),
                })
                .collect::<Result<Vec<_>>>()?;
            // `keyList.Less` is not transitive ("a1b2" < "a9" < "a10" <
            // "a1b2"), which `slice::sort_by` may panic on. Insertion sort is
            // what Go's `sort.Sort` runs on up to 12 keys; above that upstream's
            // order for such keys follows its random map iteration.
            for i in 1..entries.len() {
                let mut j = i;
                while j > 0 && go_key_order(&entries[j].0, &entries[j - 1].0).is_lt() {
                    entries.swap(j, j - 1);
                    j -= 1;
                }
            }
            for (key, mut child) in entries {
                sort_keys(&mut child)?;
                map.insert(Value::String(key), child);
            }
        }
        Value::Sequence(items) => items.iter_mut().try_for_each(sort_keys)?,
        _ => {}
    }
    Ok(())
}

/// A libyaml emitter writing into `output`. Both are boxed: libyaml keeps
/// pointers to them.
struct Emitter {
    sys: Box<MaybeUninit<sys::yaml_emitter_t>>,
    // Boxed so that the pointer libyaml holds stays valid when `Emitter` moves.
    #[allow(clippy::box_collection)]
    output: Box<Vec<u8>>,
}

unsafe fn write(data: *mut c_void, buffer: *mut u8, size: u64) -> i32 {
    // SAFETY: `data` is the boxed vector set in `Emitter::new`, and libyaml
    // passes `size` readable bytes.
    unsafe {
        (*data.cast::<Vec<u8>>())
            .extend_from_slice(std::slice::from_raw_parts(buffer, size as usize));
    }
    1
}

impl Emitter {
    fn new() -> Result<Self> {
        let mut sys = Box::new(MaybeUninit::<sys::yaml_emitter_t>::uninit());
        let mut output = Box::new(Vec::new());
        // SAFETY: the emitter is initialised before any other use, and the
        // output outlives it.
        unsafe {
            let emitter = sys.as_mut_ptr();
            if sys::yaml_emitter_initialize(emitter).fail {
                bail!("yaml: cannot initialize the emitter");
            }
            sys::yaml_emitter_set_unicode(emitter, true);
            let data: *mut Vec<u8> = &mut *output;
            sys::yaml_emitter_set_output(emitter, write, data.cast());
        }
        Ok(Self { sys, output })
    }

    /// Initialise an event and emit it; the emitter takes ownership of it.
    fn event(&mut self, init: impl FnOnce(*mut sys::yaml_event_t) -> bool) -> Result<()> {
        let mut event = MaybeUninit::<sys::yaml_event_t>::uninit();
        if init(event.as_mut_ptr()) {
            bail!("yaml: cannot initialize an event");
        }
        // SAFETY: both are initialised.
        if unsafe { sys::yaml_emitter_emit(self.sys.as_mut_ptr(), event.as_mut_ptr()) }.fail {
            bail!("yaml: cannot emit");
        }
        Ok(())
    }

    fn scalar(&mut self, text: &str, style: sys::yaml_scalar_style_t) -> Result<()> {
        let length = i32::try_from(text.len())?;
        // SAFETY: libyaml copies the `length` bytes.
        self.event(|e| unsafe {
            sys::yaml_scalar_event_initialize(
                e,
                std::ptr::null(),
                std::ptr::null(),
                text.as_ptr(),
                length,
                true,
                true,
                style,
            )
            .fail
        })
    }

    fn value(&mut self, value: &Value) -> Result<()> {
        match value {
            Value::Null => self.scalar("null", sys::YAML_PLAIN_SCALAR_STYLE),
            Value::Bool(b) => self.scalar(&b.to_string(), sys::YAML_PLAIN_SCALAR_STYLE),
            Value::Number(n) => self.scalar(&number(n)?, sys::YAML_PLAIN_SCALAR_STYLE),
            Value::String(s) => self.scalar(s, string_style(s)),
            Value::Sequence(items) => {
                // SAFETY: no anchor and no tag.
                self.event(|e| unsafe {
                    sys::yaml_sequence_start_event_initialize(
                        e,
                        std::ptr::null(),
                        std::ptr::null(),
                        true,
                        sys::YAML_BLOCK_SEQUENCE_STYLE,
                    )
                    .fail
                })?;
                items.iter().try_for_each(|item| self.value(item))?;
                self.event(|e| unsafe { sys::yaml_sequence_end_event_initialize(e).fail })
            }
            Value::Mapping(map) => {
                // SAFETY: no anchor and no tag.
                self.event(|e| unsafe {
                    sys::yaml_mapping_start_event_initialize(
                        e,
                        std::ptr::null(),
                        std::ptr::null(),
                        true,
                        sys::YAML_BLOCK_MAPPING_STYLE,
                    )
                    .fail
                })?;
                // The caller has ordered the keys (`keyList.Less`).
                for (key, item) in map {
                    self.value(key)?;
                    self.value(item)?;
                }
                self.event(|e| unsafe { sys::yaml_mapping_end_event_initialize(e).fail })
            }
            Value::Tagged(tagged) => self.value(&tagged.value),
        }
    }
}

impl Drop for Emitter {
    fn drop(&mut self) {
        // SAFETY: `new` returns only initialised emitters.
        unsafe { sys::yaml_emitter_delete(self.sys.as_mut_ptr()) }
    }
}

/// A number that went through JSON: Go writes an integral float below 1e21 as
/// an integer, and `strconv.FormatFloat(f, 'g', -1, 64)` formats the others.
fn number(n: &Number) -> Result<String> {
    if n.is_i64() || n.is_u64() {
        return Ok(n.to_string());
    }
    let Some(f) = n.as_f64().filter(|f| f.is_finite()) else {
        bail!("json: unsupported value: {n}");
    };
    // JSON writes an integral float as digits, which read back as an integer
    // if it fits `int64` or `uint64` and as a float otherwise.
    if f.fract() == 0.0 && f >= i64::MIN as f64 && f < u64::MAX as f64 {
        // `-0` reads back as the integer 0.
        return Ok(if f == 0.0 { "0".into() } else { f.to_string() });
    }
    let scientific = format!("{f:e}");
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let exponent: i32 = exponent.parse()?;
    // The shortest form switches to an exponent below 1e-4 and from 1e6.
    if (-4..6).contains(&exponent) {
        return Ok(f.to_string());
    }
    let sign = if exponent < 0 { '-' } else { '+' };
    Ok(format!("{mantissa}e{sign}{:02}", exponent.abs()))
}

/// `stringv`: a string that would be read as something else is double quoted,
/// one with a newline is a literal block. libyaml single-quotes a plain scalar
/// it cannot write, as go-yaml does.
fn string_style(s: &str) -> sys::yaml_scalar_style_t {
    if s.contains('\n') {
        sys::YAML_LITERAL_SCALAR_STYLE
    } else if resolves_to_string(s) && !is_base60_float(s) {
        sys::YAML_PLAIN_SCALAR_STYLE
    } else {
        sys::YAML_DOUBLE_QUOTED_SCALAR_STYLE
    }
}

fn regex(pattern: &str) -> Regex {
    Regex::new(pattern).expect("constant pattern")
}

/// `isBase60Float` (resolve.go).
fn is_base60_float(s: &str) -> bool {
    static BASE60: LazyLock<Regex> =
        LazyLock::new(|| regex(r"^[-+]?[0-9][0-9_]*(?::[0-5]?[0-9])+(?:\.[0-9_]*)?$"));
    BASE60.is_match(s)
}

/// Whether `resolve("", s)` is `!!str`.
fn resolves_to_string(s: &str) -> bool {
    /// `resolveMapList`.
    const WORDS: [&str; 39] = [
        "y", "Y", "yes", "Yes", "YES", "true", "True", "TRUE", "on", "On", "ON", "n", "N", "no",
        "No", "NO", "false", "False", "FALSE", "off", "Off", "OFF", "", "~", "null", "Null",
        "NULL", ".nan", ".NaN", ".NAN", ".inf", ".Inf", ".INF", "+.inf", "+.Inf", "+.INF", "-.inf",
        "-.Inf", "-.INF",
    ];
    if WORDS.contains(&s) {
        return false;
    }
    match s.chars().next() {
        Some('.') => s.parse::<f64>().is_err(),
        Some('+' | '-' | '0'..='9') => !is_timestamp(s) && !is_number(&s.replace('_', "")),
        _ => true,
    }
}

/// The integer and float forms of `resolve`, `_` removed.
fn is_number(plain: &str) -> bool {
    static FLOAT: LazyLock<Regex> =
        LazyLock::new(|| regex(r"^[-+]?(\.[0-9]+|[0-9]+(\.[0-9]*)?)([eE][-+]?[0-9]+)?$"));
    if is_go_integer(plain) {
        return true;
    }
    // `ParseFloat` fails on a value out of range.
    if FLOAT.is_match(plain) && plain.parse::<f64>().is_ok_and(f64::is_finite) {
        return true;
    }
    // `0b` followed by a signed number.
    plain
        .strip_prefix("0b")
        .is_some_and(|d| i64::from_str_radix(d, 2).is_ok())
}

/// `strconv.ParseInt(s, 0, 64)` or `strconv.ParseUint(s, 0, 64)` succeeds.
fn is_go_integer(s: &str) -> bool {
    let unsigned = s.strip_prefix(['+', '-']).unwrap_or(s);
    let (radix, digits) = match unsigned.get(..2) {
        Some("0x" | "0X") => (16, &unsigned[2..]),
        Some("0o" | "0O") => (8, &unsigned[2..]),
        Some("0b" | "0B") => (2, &unsigned[2..]),
        _ if unsigned.len() > 1 && unsigned.starts_with('0') => (8, &unsigned[1..]),
        _ => (10, unsigned),
    };
    if digits.starts_with('+') {
        return false;
    }
    let Ok(magnitude) = u64::from_str_radix(digits, radix) else {
        return false;
    };
    // Only `ParseInt` takes a sign, and its range is that of `int64`.
    match s.chars().next() {
        Some('-') => magnitude <= i64::MIN.unsigned_abs(),
        Some('+') => i64::try_from(magnitude).is_ok(),
        _ => true,
    }
}

/// `parseTimestamp`: `allowedTimestampFormats` (resolve.go).
fn is_timestamp(s: &str) -> bool {
    static TIMESTAMP: LazyLock<Regex> = LazyLock::new(|| {
        regex(concat!(
            r"^([0-9]{4})-([0-9]{1,2})-([0-9]{1,2})",
            r"(?:(?:[Tt]([0-9]{1,2}):([0-9]{1,2}):([0-9]{1,2})(?:[.,][0-9]+)?(?:Z|[+-]([0-9]{2}):([0-9]{2})))",
            r"|(?: ([0-9]{1,2}):([0-9]{1,2}):([0-9]{1,2})(?:[.,][0-9]+)?))?$",
        ))
    });
    let Some(found) = TIMESTAMP.captures(s) else {
        return false;
    };
    let part = |i: usize, j: usize| {
        let text = found.get(i).or_else(|| found.get(j));
        text.and_then(|m| m.as_str().parse::<u32>().ok())
            .unwrap_or(0)
    };
    // `time.Parse` bounds the zone offset too.
    if part(7, 7) > 24 || part(8, 8) > 60 {
        return false;
    }
    let year = found[1].parse().unwrap_or(0);
    chrono::NaiveDate::from_ymd_opt(year, part(2, 2), part(3, 3))
        .and_then(|date| date.and_hms_opt(part(4, 9), part(5, 10), part(6, 11)))
        .is_some()
}
