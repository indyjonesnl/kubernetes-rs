//! The data a template runs over: what `apimachinery/pkg/util/json` unmarshals
//! into `map[string]interface{}` (integers stay `int64`).

use std::collections::BTreeMap;
use std::rc::Rc;

#[derive(Debug, Clone)]
pub(super) enum Value {
    /// No value: a missing key, or a nil that left a pipeline.
    Missing,
    /// A nil interface held by the data (JSON `null`).
    Null,
    Bool(bool),
    /// Go `int`: constants, `len`, list indexes.
    Int(i64),
    /// Go `int64`: the integers in the data.
    Int64(i64),
    Float(f64),
    String(Rc<str>),
    List(Rc<Vec<Value>>),
    /// Ordered, as `range` and `fmt` sort map keys.
    Map(Rc<BTreeMap<String, Value>>),
}

impl Value {
    pub fn string(s: impl Into<Rc<str>>) -> Self {
        Self::String(s.into())
    }

    pub fn list(items: Vec<Value>) -> Self {
        Self::List(Rc::new(items))
    }

    pub fn as_int(&self) -> Option<i64> {
        match self {
            Self::Int(i) | Self::Int64(i) => Some(*i),
            _ => None,
        }
    }

    pub fn is_invalid(&self) -> bool {
        matches!(self, Self::Missing | Self::Null)
    }

    /// `isTrue`.
    pub fn truth(&self) -> bool {
        match self {
            Self::Missing | Self::Null => false,
            Self::Bool(b) => *b,
            Self::Int(i) | Self::Int64(i) => *i != 0,
            Self::Float(f) => *f != 0.0,
            Self::String(s) => !s.is_empty(),
            Self::List(l) => !l.is_empty(),
            Self::Map(m) => !m.is_empty(),
        }
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Missing | Self::Null => "<nil>",
            Self::Bool(_) => "bool",
            Self::Int(_) => "int",
            Self::Int64(_) => "int64",
            Self::Float(_) => "float64",
            Self::String(_) => "string",
            Self::List(_) => "[]interface {}",
            Self::Map(_) => "map[string]interface {}",
        }
    }
}

impl From<&serde_json::Value> for Value {
    fn from(v: &serde_json::Value) -> Self {
        use serde_json::Value as Json;
        match v {
            Json::Null => Self::Null,
            Json::Bool(b) => Self::Bool(*b),
            Json::Number(n) => match n.as_i64() {
                Some(i) => Self::Int64(i),
                None => Self::Float(n.as_f64().unwrap_or_default()),
            },
            Json::String(s) => Self::string(s.as_str()),
            Json::Array(a) => Self::list(a.iter().map(Self::from).collect()),
            Json::Object(o) => Self::Map(Rc::new(
                o.iter().map(|(k, v)| (k.clone(), Self::from(v))).collect(),
            )),
        }
    }
}
