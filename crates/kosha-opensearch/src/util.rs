//! Small helpers shared by the translators, mirroring the Python client's
//! value coercions (`str()`, `int()`, `_as_list`, `_scalar`).

use serde_json::{Map, Value};

/// A request Kosha cannot answer exactly: a 400 whose message names the
/// construct.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsupported(pub String);

impl Unsupported {
    pub fn new(what: impl AsRef<str>) -> Self {
        Unsupported(format!(
            "unsupported by Kosha: {}. The clause was not sent; dropping it would change which documents match",
            what.as_ref()
        ))
    }
}

impl std::fmt::Display for Unsupported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Unsupported {}

pub type Res<T> = Result<T, Unsupported>;

pub fn unsupported<T>(what: impl AsRef<str>) -> Res<T> {
    Err(Unsupported::new(what))
}

/// `None` → `[]`, a list → its items, anything else → `[it]`.
pub fn as_list(value: Option<&Value>) -> Vec<Value> {
    match value {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(items)) => items.clone(),
        Some(v) => vec![v.clone()],
    }
}

/// Python's `str()` of a JSON value.
pub fn py_str(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Null => "None".into(),
        Value::Number(n) => n.to_string(),
        other => other.to_string(),
    }
}

/// Python's `repr()`-ish rendering, for error messages.
/// Python's `repr()` of a JSON value, so refusals read as the Python
/// client's did.
pub fn repr(value: &Value) -> String {
    match value {
        Value::Null => "None".into(),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => repr_str(s),
        Value::Array(a) => format!("[{}]", a.iter().map(repr).collect::<Vec<_>>().join(", ")),
        Value::Object(m) => format!(
            "{{{}}}",
            m.iter()
                .map(|(k, v)| format!("{}: {}", repr_str(k), repr(v)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

pub fn repr_str(s: &str) -> String {
    let quote = if s.contains('\'') && !s.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::from(quote);
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}

/// Python's `int()`: integers, floats (truncated), numeric strings.
pub fn py_int(value: &Value, what: &str) -> Res<i64> {
    match value {
        Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_f64().map(|f| f.trunc() as i64))
            .ok_or_else(|| Unsupported::new(format!("{what} {n}"))),
        Value::Bool(b) => Ok(*b as i64),
        Value::String(s) => s
            .trim()
            .parse::<i64>()
            .map_err(|_| Unsupported::new(format!("{what} {}", repr_str(s)))),
        Value::Null => Ok(0),
        other => unsupported(format!("{what} {}", repr(other))),
    }
}

/// Python's `float()`.
pub fn py_float(value: &Value, what: &str) -> Res<f64> {
    match value {
        Value::Number(n) => Ok(n.as_f64().unwrap_or(0.0)),
        Value::Bool(b) => Ok(*b as i64 as f64),
        Value::String(s) => s
            .trim()
            .parse::<f64>()
            .map_err(|_| Unsupported::new(format!("{what} {}", repr_str(s)))),
        other => unsupported(format!("{what} {}", repr(other))),
    }
}

/// Python truthiness.
pub fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64() != Some(0.0),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
    }
}

/// A filter value as Kosha compares it: always a string. Booleans are
/// stored as `"true"`/`"false"`.
pub fn scalar(value: &Value) -> Res<String> {
    match value {
        Value::Bool(b) => Ok(if *b { "true" } else { "false" }.into()),
        Value::Null => unsupported("a null filter value"),
        Value::Object(_) | Value::Array(_) => {
            unsupported(format!("a non-scalar filter value {}", repr(value)))
        }
        other => Ok(py_str(other)),
    }
}

/// The only `(key, value)` of a one-key object.
pub fn one(value: &Value) -> Option<(&String, &Value)> {
    match value {
        Value::Object(m) if m.len() == 1 => m.iter().next(),
        _ => None,
    }
}

/// An object's map, or an empty one for anything else (Python's
/// `spec or {}` / `spec if isinstance(spec, dict) else {}`).
pub fn obj(value: &Value) -> Map<String, Value> {
    match value {
        Value::Object(m) => m.clone(),
        _ => Map::new(),
    }
}

/// The keys of `spec` outside `allowed`, sorted, as Python's
/// `sorted(set(spec) - allowed)` renders them.
pub fn unknown_keys(spec: &Map<String, Value>, allowed: &[&str]) -> Option<String> {
    let mut extra: Vec<&str> = spec
        .keys()
        .map(String::as_str)
        .filter(|k| !allowed.contains(k))
        .collect();
    if extra.is_empty() {
        return None;
    }
    extra.sort_unstable();
    Some(format!(
        "[{}]",
        extra
            .iter()
            .map(|k| format!("'{k}'"))
            .collect::<Vec<_>>()
            .join(", ")
    ))
}

/// Python's `f"{x:g}"` for a boost.
pub fn fmt_g(x: f64) -> String {
    if x.fract() == 0.0 && x.abs() < 1e16 {
        format!("{}", x as i64)
    } else {
        let s = format!("{x}");
        s
    }
}
