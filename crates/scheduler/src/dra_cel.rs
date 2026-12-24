//! Port of `CompilationResult.DeviceMatches`, `getAttributeValue` and
//! `parseQualifiedName` from
//! `staging/src/k8s.io/dynamic-resource-allocation/cel/compile.go:225-292,
//! :383-395`: evaluating a DRA `CELDeviceSelector` expression against one
//! device.
//!
//! Slice 3a of #4928. The `device` variable carries `driver`,
//! `allowMultipleAllocations`, `attributes[domain][id]` (int, bool, string and
//! semver) and `capacity[domain][id]` (quantity); looking up a domain that has
//! no entry yields an empty map (`newStringInterfaceMapWithDefault`,
//! compile.go:262-285). The environment is built once per compiled selector
//! and each device is bound in a child scope, as upstream reuses its program.
//! Compile-time checking lives in `kubernetes_rs_cel::cel_dra`.
//!
//! Deviation (Rust `cel` crate): it has no `ext.Bindings`, so
//! `cel.bind(v, init, body)` (enabled by compile.go:174-186) is rewritten to
//! the equivalent `[init].map(v, body)[0]` before parsing.

use cel::common::traits::{Container, Indexer, Iterable, Sizer};
use cel::common::types::{CelMap, CelMapKey, Type, MAP_TYPE};
use cel::common::value::{CowVal, Val};
use cel::{Context, ExecutionError, Value};
use kubernetes_rs_cel::cel_k8s_libs::quantity_value;
use kubernetes_rs_cel::cel_semver::semver_value;
use kubernetes_rs_cel::cel_struct::{self, CompiledExpression};
use kubernetes_rs_common::resources::dra::{DeviceAttribute, DeviceCapacity};
use std::collections::{BTreeMap, HashMap};

/// `cel.Device` (cel/compile.go): the input of `DeviceMatches`.
pub struct Device<'a> {
    pub driver: &'a str,
    pub attributes: &'a BTreeMap<String, DeviceAttribute>,
    pub allow_multiple_allocations: Option<bool>,
    pub capacity: &'a BTreeMap<String, DeviceCapacity>,
}

/// `CompilationResult`: a parsed selector expression and its environment.
pub struct CompilationResult {
    program: CompiledExpression,
    context: Context<'static, 'static>,
}

/// `parseQualifiedName` (compile.go:383-390): split into domain and id,
/// using the default domain if the name does not contain one.
pub fn parse_qualified_name<'a>(name: &'a str, default_domain: &'a str) -> (&'a str, &'a str) {
    match name.find('/') {
        None => (default_domain, name),
        Some(sep) => (&name[..sep], &name[sep + 1..]),
    }
}

/// `getAttributeValue` (compile.go:225-243).
fn get_attribute_value(attr: &DeviceAttribute) -> Result<Value, String> {
    if let Some(v) = attr.int_value {
        Ok(Value::Int(v))
    } else if let Some(v) = attr.bool_value {
        Ok(Value::Bool(v))
    } else if let Some(v) = &attr.string_value {
        Ok(Value::from(v.clone()))
    } else if let Some(v) = &attr.version_value {
        semver_value(v).map_err(|e| format!("parse semantic version: {e}"))
    } else {
        Err("unsupported attribute value".into())
    }
}

/// `mapper` of `newStringInterfaceMapWithDefault` (compile.go:398-422): a map
/// whose lookup of an unknown key yields an empty map. `in`, `size()` and
/// iteration see only the real entries, because only `Find` is overridden.
#[derive(Debug)]
struct MapWithDefault {
    map: CelMap<'static>,
    empty: CelMap<'static>,
}

impl Val for MapWithDefault {
    fn get_type(&self) -> &Type {
        &MAP_TYPE
    }

    fn cel_type() -> &'static Type {
        &MAP_TYPE
    }

    fn as_container(&self) -> Option<&dyn Container> {
        self.map.as_container()
    }

    fn as_indexer<'b, 'v>(&'b self) -> Option<&'b (dyn Indexer + 'v)>
    where
        Self: 'v,
    {
        Some(self)
    }

    fn as_iterable<'b, 'v>(&'b self) -> Option<&'b (dyn Iterable + 'v)>
    where
        Self: 'v,
    {
        self.map.as_iterable()
    }

    fn as_sizer(&self) -> Option<&dyn Sizer> {
        self.map.as_sizer()
    }

    fn equals(&self, other: &dyn Val) -> bool {
        self.map.equals(other)
    }

    fn clone_as_boxed<'v>(&self) -> Box<dyn Val + 'v> {
        Box::new(Self {
            map: self.map.clone(),
            empty: self.empty.clone(),
        })
    }
}

impl Indexer for MapWithDefault {
    fn get<'b, 'v>(&'b self, key: &dyn Val) -> Result<CowVal<'b, 'v>, ExecutionError>
    where
        Self: 'v,
    {
        let found = self.map.as_indexer().and_then(|map| map.get(key).ok());
        Ok(found.unwrap_or(CowVal::Borrowed(&self.empty)))
    }

    fn steal<'v>(self: Box<Self>, key: &dyn Val) -> Result<Box<dyn Val + 'v>, ExecutionError>
    where
        Self: 'v,
    {
        self.get(key).map(CowVal::into_owned)
    }
}

fn cel_value(value: Value) -> Result<Box<dyn Val>, String> {
    Box::<dyn Val>::try_from(value).map_err(|e| e.to_string())
}

fn cel_map(entries: impl IntoIterator<Item = (String, Box<dyn Val>)>) -> CelMap<'static> {
    let entries: HashMap<CelMapKey<'static>, Box<dyn Val>> = entries
        .into_iter()
        .map(|(k, v)| (CelMapKey::from(k), v))
        .collect();
    CelMap::from(entries)
}

/// The `map[domain]map[id]value` of `DeviceMatches` (compile.go:246-267).
fn by_domain<'a>(
    entries: impl Iterator<Item = Result<(&'a str, Value), String>>,
    driver: &str,
) -> Result<Box<dyn Val>, String> {
    let mut domains: HashMap<String, HashMap<String, Value>> = HashMap::new();
    for entry in entries {
        let (name, value) = entry?;
        let (domain, id) = parse_qualified_name(name, driver);
        domains
            .entry(domain.to_owned())
            .or_default()
            .insert(id.to_owned(), value);
    }
    let domains = domains
        .into_iter()
        .map(|(domain, ids)| Ok((domain, cel_value(Value::from(ids))?)))
        .collect::<Result<Vec<_>, String>>()?;
    Ok(Box::new(MapWithDefault {
        map: cel_map(domains),
        empty: cel_map([]),
    }))
}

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
        Ok(Self {
            context: cel_struct::new_context_for(&program),
            program,
        })
    }

    /// `DeviceMatches` (compile.go:245-292). An error means the selector is
    /// invalid for this device: the caller aborts instead of trying other
    /// nodes (allocator.go `Allocate` doc).
    pub fn device_matches(&self, input: &Device<'_>) -> Result<bool, String> {
        let attributes = by_domain(
            input.attributes.iter().map(|(name, attr)| {
                let value =
                    get_attribute_value(attr).map_err(|e| format!("attribute {name}: {e}"))?;
                Ok((name.as_str(), value))
            }),
            input.driver,
        )?;
        let capacity = by_domain(
            input.capacity.iter().map(|(name, cap)| {
                let value =
                    quantity_value(&cap.value).map_err(|e| format!("capacity {name}: {e}"))?;
                Ok((name.as_str(), value))
            }),
            input.driver,
        )?;
        let multiple = input.allow_multiple_allocations.unwrap_or(false);
        let device = cel_map([
            (
                "driver".into(),
                cel_value(Value::from(input.driver.to_owned()))?,
            ),
            (
                "allowMultipleAllocations".into(),
                cel_value(Value::Bool(multiple))?,
            ),
            ("attributes".into(), attributes),
            ("capacity".into(), capacity),
        ]);
        let mut ctx = self.context.new_inner_scope();
        ctx.add_variable_as_val("device", Box::new(device));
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
            capacity: &BTreeMap::new(),
        })
    }

    fn eval_capacity(expr: &str, capacity: &[(&str, &str)]) -> Result<bool, String> {
        let capacity: BTreeMap<String, DeviceCapacity> = capacity
            .iter()
            .map(|(k, v)| {
                let cap = serde_json::from_value(serde_json::json!({"value": v})).unwrap();
                (k.to_string(), cap)
            })
            .collect();
        CompilationResult::compile(expr)?.device_matches(&Device {
            driver: "dra.example.com",
            attributes: &BTreeMap::new(),
            allow_multiple_allocations: None,
            capacity: &capacity,
        })
    }

    // cel/compile_test.go "version", "version_v".
    #[test]
    fn version_attributes_are_semvers() {
        let a = [("name", serde_json::json!({"version": "1.0.0"}))];
        for expr in [
            r#"device.attributes["dra.example.com"].name.isGreaterThan(semver("0.0.1"))"#,
            r#"device.attributes["dra.example.com"].name.isGreaterThan(semver("v0.0.1", true)) && isSemver("v1.0.0", true)"#,
            r#"device.attributes["dra.example.com"].name == semver("1.0.0")"#,
        ] {
            assert_eq!(eval(expr, &a), Ok(true), "{expr}");
        }
        let bad = [("v", serde_json::json!({"version": "1.0"}))];
        let e = eval("true", &bad).unwrap_err();
        assert!(e.contains("attribute v: parse semantic version"), "{e}");
    }

    // cel/compile_test.go "quantity", "check-positive", "check-negative",
    // "check_capacity_domains", "check_capacity_ids".
    #[test]
    fn capacity_values_are_quantities() {
        for expr in [
            r#"device.capacity["dra.example.com"].name.isGreaterThan(quantity("1Ki"))"#,
            r#""name" in device.capacity["dra.example.com"] && device.capacity["dra.example.com"].name.isGreaterThan(quantity("1Ki"))"#,
            r#"device.capacity.exists_one(x, x == "dra.example.com")"#,
            r#"device.capacity["dra.example.com"].exists_one(x, x == "name")"#,
            r#"cel.bind(d, device, d.capacity["dra.example.com"].name == quantity("1Mi"))"#,
            r#"!("name" in device.capacity["other.example.com"])"#,
        ] {
            assert_eq!(eval_capacity(expr, &[("name", "1Mi")]), Ok(true), "{expr}");
        }
        assert_eq!(
            eval_capacity(
                r#"!("name" in device.capacity["dra.example.com"]) || device.capacity["dra.example.com"].name.isGreaterThan(quantity("1Ki"))"#,
                &[]
            ),
            Ok(true)
        );
    }

    // `newStringInterfaceMapWithDefault`: a missing domain reads as an empty
    // map without becoming an entry of the map.
    #[test]
    fn unknown_domains_are_not_entries() {
        for expr in [
            r#"device.capacity.size() == 1 && !("other.io" in device.capacity)"#,
            r#"device.capacity["other.io"].size() == 0 && device.capacity.size() == 1"#,
            r#"device.capacity.all(d, d == "dra.example.com")"#,
            r#"device.capacity.all(d, ids, d != "other.io" && "name" in ids)"#,
            r#"device.attributes.size() == 0 && !("other.io" in device.attributes)"#,
            r#"device.attributes["dra." + "example.com"].size() == 0"#,
            r#"cel.bind(c, device.capacity, c["other.io"].size() == 0 && c.size() == 1)"#,
        ] {
            assert_eq!(eval_capacity(expr, &[("name", "1Mi")]), Ok(true), "{expr}");
        }
    }

    #[test]
    fn a_compiled_selector_keeps_no_state_between_devices() {
        let selector = CompilationResult::compile(
            r#"device.capacity["dra.example.com"].name.isGreaterThan(quantity("1Ki"))"#,
        )
        .unwrap();
        for (value, expected) in [("1Mi", true), ("1", false), ("2Ki", true)] {
            let capacity = BTreeMap::from([(
                "name".to_string(),
                serde_json::from_value(serde_json::json!({"value": value})).unwrap(),
            )]);
            let matches = selector.device_matches(&Device {
                driver: "dra.example.com",
                attributes: &BTreeMap::new(),
                allow_multiple_allocations: None,
                capacity: &capacity,
            });
            assert_eq!(matches, Ok(expected), "{value}");
        }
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
        let v = [("v", serde_json::json!({}))];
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
