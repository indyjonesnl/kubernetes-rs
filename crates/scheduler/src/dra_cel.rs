//! Port of `CompilationResult.DeviceMatches`, `getAttributeValue` and
//! `parseQualifiedName` from
//! `staging/src/k8s.io/dynamic-resource-allocation/cel/compile.go:225-292,
//! :383-395`: evaluating a DRA `CELDeviceSelector` expression against one
//! device.
//!
//! Slice 3a of #4928. The `device` variable carries `driver`,
//! `allowMultipleAllocations`, and `attributes[domain][id]` for int, bool and
//! string attributes; looking up a domain that has no attribute yields an
//! empty map (`newStringInterfaceMapWithDefault`, compile.go:262-285).
//!
//! Not yet: `version` attributes (`apiservercel.Semver`, the `semver()`
//! library) and `capacity` (`apiservercel.Quantity`, the `quantity()`
//! library) need those CEL libraries at runtime, which the `cel` crate lacks.
//! A device carrying either returns an explicit error instead of a wrong
//! answer; compile-time checking lives in `kubernetes_rs_cel::cel_dra`.
//!
//! Deviation (Rust `cel` crate): it has no `ext.Bindings`, so
//! `cel.bind(v, init, body)` (enabled by compile.go:174-186) is rewritten to
//! the equivalent `[init].map(v, body)[0]` before parsing. It also has no
//! map-with-default, so every string
//! literal of the expression gets an empty `attributes` entry unless the
//! device has attributes in that domain. That covers `device.attributes["d"]`
//! and `cel.bind(x, device.attributes["d"], ..)`; a domain built at runtime
//! from a non-literal still errors with "no such key".

use cel::common::ast::{EntryExpr, Expr, LiteralValue};
use cel::{IdedExpr, Value};
use kubernetes_rs_cel::cel_struct::{self, CompiledExpression, OBJECT_ITERABLE_FN};
use kubernetes_rs_common::resources::dra::DeviceAttribute;
use std::collections::{BTreeMap, HashSet};

/// `cel.Device` (cel/compile.go): the input of `DeviceMatches`.
pub struct Device<'a> {
    pub driver: &'a str,
    pub attributes: &'a BTreeMap<String, DeviceAttribute>,
    pub allow_multiple_allocations: Option<bool>,
    /// Whether the device has capacities; not evaluable yet, see module docs.
    pub has_capacity: bool,
}

/// `CompilationResult`: a parsed selector expression.
pub struct CompilationResult {
    program: CompiledExpression,
    literals: HashSet<String>,
    /// The expression mentions `capacity`, so it needs the `quantity()`
    /// library, which is not ported (see module docs). Only then does a
    /// device that advertises capacity make evaluation an error.
    uses_capacity: bool,
}

/// `parseQualifiedName` (compile.go:383-390): split into domain and id,
/// using the default domain if the name does not contain one.
pub fn parse_qualified_name<'a>(name: &'a str, default_domain: &'a str) -> (&'a str, &'a str) {
    match name.find('/') {
        None => (default_domain, name),
        Some(sep) => (&name[..sep], &name[sep + 1..]),
    }
}

/// `getAttributeValue` (compile.go:225-243) as a JSON value.
fn get_attribute_value(attr: &DeviceAttribute) -> Result<serde_json::Value, String> {
    if let Some(v) = attr.int_value {
        Ok(v.into())
    } else if let Some(v) = attr.bool_value {
        Ok(v.into())
    } else if let Some(v) = &attr.string_value {
        Ok(v.clone().into())
    } else if attr.version_value.is_some() {
        Err("version attributes need the semver() CEL library, which is not ported yet".into())
    } else {
        Err("unsupported attribute value".into())
    }
}

/// The string literals of the expression, used to give unknown domains an
/// empty map (see the module deviation note).
fn string_literals(expression: &str) -> HashSet<String> {
    let mut out = HashSet::new();
    let mut chars = expression.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '"' || c == '\'' {
            let mut s = String::new();
            let mut escaped = false;
            for d in chars.by_ref() {
                if escaped {
                    s.push(d);
                    escaped = false;
                } else if d == '\\' {
                    escaped = true;
                } else if d == c {
                    break;
                } else {
                    s.push(d);
                }
            }
            out.insert(s);
        }
    }
    out
}

/// Whether the parsed expression reads the `capacity` member of the device:
/// `x.capacity` or `x["capacity"]` where `x` is the `device` variable or
/// an alias of it. `cel.bind(d, device, ..)` is rewritten to
/// `[device].map(d, ..)`, so a comprehension variable ranging over a list
/// whose element is the device is an alias; anything else (for example
/// `device.attributes["capacity"]` or a bound attribute map) is not.
/// An AST walk, as the `cel` crate keeps variable, not member, references.
fn references_capacity(expr: &IdedExpr) -> bool {
    walk_capacity(expr, &mut vec!["device".to_owned()])
}

fn is_device(e: &IdedExpr, aliases: &[String]) -> bool {
    matches!(&e.expr, Expr::Ident(n) if aliases.iter().any(|a| a == n))
}

/// `e` without the guard `cel_struct::compile` puts around a range.
fn unguarded(e: &IdedExpr) -> &IdedExpr {
    match &e.expr {
        Expr::Call(c) if c.func_name == OBJECT_ITERABLE_FN && c.args.len() == 1 => &c.args[0],
        _ => e,
    }
}

fn walk_capacity(expr: &IdedExpr, aliases: &mut Vec<String>) -> bool {
    fn entries(es: &[cel::common::ast::IdedEntryExpr], al: &mut Vec<String>) -> bool {
        es.iter().any(|e| match &e.expr {
            EntryExpr::StructField(f) => walk_capacity(&f.value, al),
            EntryExpr::MapEntry(m) => walk_capacity(&m.key, al) || walk_capacity(&m.value, al),
        })
    }
    match &expr.expr {
        Expr::Select(s) => {
            (s.field == "capacity" && is_device(&s.operand, aliases))
                || walk_capacity(&s.operand, aliases)
        }
        Expr::Call(c) => {
            if c.func_name == INDEX_OP || c.func_name == OPT_INDEX_OP {
                if let [operand, key] = c.args.as_slice() {
                    let is_cap = matches!(&key.expr,
                        Expr::Literal(LiteralValue::String(k)) if k.as_ref() as &str == "capacity");
                    if is_cap && is_device(operand, aliases) {
                        return true;
                    }
                }
            }
            c.target
                .as_deref()
                .is_some_and(|t| walk_capacity(t, aliases))
                || c.args.iter().any(|a| walk_capacity(a, aliases))
        }
        Expr::Comprehension(c) => {
            if walk_capacity(&c.iter_range, aliases) || walk_capacity(&c.accu_init, aliases) {
                return true;
            }
            let aliased = matches!(&unguarded(&c.iter_range).expr, Expr::List(l)
                if l.elements.iter().any(|e| is_device(e, aliases)));
            // Lexical scope: the loop variables shadow an outer alias of the
            // same name inside the body, and alias the device only when the
            // iteration ranges over it.
            let saved = aliases.clone();
            aliases.retain(|a| {
                a != &c.iter_var && Some(a) != c.iter_var2.as_ref() && a != &c.accu_var
            });
            if aliased {
                aliases.push(c.iter_var.clone());
            }
            let found = [&c.loop_cond, &c.loop_step, &c.result]
                .into_iter()
                .any(|e| walk_capacity(e, aliases));
            *aliases = saved;
            found
        }
        Expr::List(l) => l.elements.iter().any(|e| walk_capacity(e, aliases)),
        Expr::Map(m) => entries(&m.entries, aliases),
        Expr::Struct(st) => entries(&st.entries, aliases),
        Expr::Ident(_) | Expr::Literal(_) | Expr::Unspecified => false,
    }
}

const INDEX_OP: &str = "_[_]";
const OPT_INDEX_OP: &str = "_[?_]";

/// Rewrite every `cel.bind(v, init, body)` to `[init].map(v, body)[0]`
/// (`ext.Bindings`, compile.go:174-186): `bind` is `let`, and a one-element
/// `map` binds the variable the same way. Arguments are split at top-level
/// commas, ignoring string literals.
fn rewrite_bind(expr: &str) -> String {
    const NEEDLE: &str = "cel.bind(";
    let Some(start) = expr.find(NEEDLE) else {
        return expr.to_owned();
    };
    let args_start = start + NEEDLE.len();
    let bytes = expr.as_bytes();
    let (mut depth, mut quote, mut i) = (1usize, None::<u8>, args_start);
    let mut commas = Vec::new();
    while i < bytes.len() {
        let c = bytes[i];
        match quote {
            Some(q) => {
                if c == b'\\' {
                    i += 1;
                } else if c == q {
                    quote = None;
                }
            }
            None => match c {
                b'"' | b'\'' => quote = Some(c),
                b'(' | b'[' | b'{' => depth += 1,
                b')' | b']' | b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                }
                b',' if depth == 1 => commas.push(i),
                _ => {}
            },
        }
        i += 1;
    }
    if depth != 0 || commas.len() != 2 {
        // Malformed: leave it for the parser to reject.
        return expr.to_owned();
    }
    let var = expr[args_start..commas[0]].trim();
    let init = rewrite_bind(&expr[commas[0] + 1..commas[1]]);
    let body = rewrite_bind(&expr[commas[1] + 1..i]);
    let rest = rewrite_bind(&expr[i + 1..]);
    format!(
        "{}[{}].map({}, {})[0]{}",
        &expr[..start],
        init.trim(),
        var,
        body.trim(),
        rest
    )
}

impl CompilationResult {
    /// Parse `expression`.
    pub fn compile(expression: &str) -> Result<Self, String> {
        // `StoredExpressions` of the base environment (compile.go:174-186).
        let program = cel_struct::compile(&rewrite_bind(expression))?;
        let uses_capacity = references_capacity(program.expression());
        Ok(Self {
            program,
            literals: string_literals(expression),
            uses_capacity,
        })
    }

    /// `DeviceMatches` (compile.go:245-292). An error means the selector is
    /// invalid for this device: the caller aborts instead of trying other
    /// nodes (allocator.go `Allocate` doc).
    pub fn device_matches(&self, input: &Device<'_>) -> Result<bool, String> {
        if input.has_capacity && self.uses_capacity {
            return Err(
                "device capacity needs the quantity() CEL library, which is not ported yet".into(),
            );
        }
        let mut attributes: BTreeMap<String, serde_json::Map<String, serde_json::Value>> =
            BTreeMap::new();
        for (name, attr) in input.attributes {
            let value = get_attribute_value(attr).map_err(|e| format!("attribute {name}: {e}"))?;
            let (domain, id) = parse_qualified_name(name, input.driver);
            attributes
                .entry(domain.to_owned())
                .or_default()
                .insert(id.to_owned(), value);
        }
        // `newStringInterfaceMapWithDefault`: unknown domains are empty maps.
        for lit in &self.literals {
            attributes.entry(lit.clone()).or_default();
        }
        let device = serde_json::json!({
            "driver": input.driver,
            "allowMultipleAllocations": input.allow_multiple_allocations.unwrap_or(false),
            "attributes": attributes,
            "capacity": {},
        });
        let mut ctx = cel_struct::new_context_for(&self.program);
        ctx.add_variable("device", device)
            .map_err(|e| e.to_string())?;
        match cel_struct::execute(&self.program, &ctx) {
            Ok(Value::Bool(b)) => Ok(b),
            Ok(other) => Err(format!(
                "CEL result of type {:?} could not be converted to bool",
                other.type_of()
            )),
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attr(v: serde_json::Value) -> DeviceAttribute {
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn base_environment_libraries_and_two_variable_macros() {
        let attrs = [("model", serde_json::json!({"string": "GPU"}))];
        for expr in [
            "device.attributes['dra.example.com'].exists(k, v, k == 'model' && v == 'GPU')",
            "device.attributes['dra.example.com'].transformList(k, v, k) == ['model']",
            "device.attributes['dra.example.com'].model.lowerAscii() == 'gpu'",
        ] {
            assert_eq!(eval(expr, &attrs), Ok(true), "{expr}");
        }
    }

    fn eval(expr: &str, attrs: &[(&str, serde_json::Value)]) -> Result<bool, String> {
        let attributes: BTreeMap<String, DeviceAttribute> = attrs
            .iter()
            .map(|(k, v)| (k.to_string(), attr(v.clone())))
            .collect();
        CompilationResult::compile(expr)?.device_matches(&Device {
            driver: "dra.example.com",
            attributes: &attributes,
            allow_multiple_allocations: None,
            has_capacity: false,
        })
    }

    #[test]
    fn capacity_only_errors_when_the_selector_references_it() {
        let attributes = BTreeMap::new();
        let dev = Device {
            driver: "dra.example.com",
            attributes: &attributes,
            allow_multiple_allocations: None,
            has_capacity: true,
        };
        let driver_only = CompilationResult::compile("device.driver == 'dra.example.com'").unwrap();
        assert_eq!(driver_only.device_matches(&dev), Ok(true));
        let uses_cap =
            CompilationResult::compile("device.capacity['x'].memory.isGreaterThan(quantity('1'))")
                .unwrap();
        assert!(uses_cap.device_matches(&dev).is_err());
        let indexed = CompilationResult::compile("device['capacity'].size() == 0").unwrap();
        assert!(indexed.device_matches(&dev).is_err());
        // A string literal that only says "capacity" is not an access.
        let literal = CompilationResult::compile("'capacity' == 'capacity'").unwrap();
        assert_eq!(literal.device_matches(&dev), Ok(true));
        // An attribute domain called "capacity" is not device capacity.
        let attr_dom =
            CompilationResult::compile("device.attributes['capacity'].memory == 'gpu'").unwrap();
        let e = attr_dom.device_matches(&dev).unwrap_err();
        assert!(!e.contains("quantity()"), "{e}");
        let attr_dom2 =
            CompilationResult::compile("device.attributes.capacity.memory == 'gpu'").unwrap();
        let e = attr_dom2.device_matches(&dev).unwrap_err();
        assert!(!e.contains("quantity()"), "{e}");
        // cel.bind of an attribute map: .capacity is an attribute, not device capacity.
        let bound_attr = CompilationResult::compile(
            "cel.bind(attrs, device.attributes['example.com'], attrs.capacity == 'gpu')",
        )
        .unwrap();
        let e = bound_attr.device_matches(&dev).unwrap_err();
        assert!(!e.contains("quantity()"), "{e}");
        // cel.bind of the device itself aliases it.
        let bound_dev =
            CompilationResult::compile("cel.bind(d, device, d.capacity.size() == 0)").unwrap();
        assert!(bound_dev
            .device_matches(&dev)
            .unwrap_err()
            .contains("quantity()"));
        // A nested binding that reuses the alias name shadows it.
        let shadow = CompilationResult::compile(
            "cel.bind(d, device, [{'capacity': 'gpu'}].exists(d, d.capacity == 'gpu'))",
        )
        .unwrap();
        assert_eq!(shadow.device_matches(&dev), Ok(true));
        let lit2 = CompilationResult::compile("device.driver != \"capacity\"").unwrap();
        assert_eq!(lit2.device_matches(&dev), Ok(true));
    }

    #[test]
    fn qualified_names_default_to_the_driver() {
        assert_eq!(parse_qualified_name("model", "d.io"), ("d.io", "model"));
        assert_eq!(
            parse_qualified_name("a.io/model", "d.io"),
            ("a.io", "model")
        );
    }

    #[test]
    fn driver_and_typed_attributes() {
        let a = [
            ("model", serde_json::json!({"string": "gpu-a"})),
            ("count", serde_json::json!({"int": 4})),
            ("other.io/fast", serde_json::json!({"bool": true})),
        ];
        assert_eq!(eval(r#"device.driver == "dra.example.com""#, &a), Ok(true));
        // Unqualified names live in the driver's domain.
        assert_eq!(
            eval(
                r#"device.attributes["dra.example.com"].model == "gpu-a""#,
                &a
            ),
            Ok(true)
        );
        assert_eq!(
            eval(r#"device.attributes["dra.example.com"].count >= 8"#, &a),
            Ok(false)
        );
        assert_eq!(eval(r#"device.attributes["other.io"].fast"#, &a), Ok(true));
        assert_eq!(eval("device.allowMultipleAllocations", &a), Ok(false));
    }

    #[test]
    fn unknown_domain_is_an_empty_map() {
        // `"missing" in device.attributes["nope.io"]` does not error.
        assert_eq!(
            eval(r#""x" in device.attributes["nope.io"]"#, &[]),
            Ok(false)
        );
        // A missing id inside an existing domain is an error, as upstream.
        let a = [("model", serde_json::json!({"string": "m"}))];
        assert!(eval(r#"device.attributes["dra.example.com"].nope == "x""#, &a).is_err());
    }

    #[test]
    fn non_bool_result_and_unsupported_values_are_errors() {
        assert!(eval("1 + 1", &[]).is_err());
        let v = [("v", serde_json::json!({"version": "1.2.3"}))];
        assert!(eval("true", &v).unwrap_err().contains("attribute v"));
    }

    #[test]
    fn cel_bind_over_a_domain() {
        let a = [("model", serde_json::json!({"string": "m"}))];
        assert_eq!(
            eval(
                r#"cel.bind(dra, device.attributes["dra.example.com"], dra.model == "m")"#,
                &a
            ),
            Ok(true)
        );
    }

    #[test]
    fn nested_binds_and_commas_in_strings() {
        let a = [("model", serde_json::json!({"string": "a,b)"}))];
        assert_eq!(
            eval(
                r#"cel.bind(d, device.attributes["dra.example.com"], cel.bind(m, d.model, m == "a,b)"))"#,
                &a
            ),
            Ok(true)
        );
    }
}
