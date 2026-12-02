//! `function_score`, `script_score` and `knn` → Kosha's `rank_by` and
//! `knn` (#212). Mirrors `KoshaClient._function_score`, `_script_score_knn`
//! and `_knn`.

use serde_json::{Map, Value};

use crate::util::{unsupported, Res};

/// `rank_by` modifiers for a `function_score`; `None` when it has no
/// functions.
pub fn function_score(spec: &Map<String, Value>) -> Res<Option<Value>> {
    let has_functions = spec.contains_key("functions")
        || [
            "field_value_factor",
            "gauss",
            "exp",
            "linear",
            "script_score",
            "random_score",
            "weight",
        ]
        .iter()
        .any(|k| spec.contains_key(*k));
    if has_functions {
        return unsupported("function_score functions (not yet on the server)");
    }
    Ok(None)
}

pub fn script_score_knn(_spec: &Map<String, Value>) -> Res<Value> {
    unsupported("script_score (not yet on the server)")
}

pub fn knn(_spec: &Value) -> Res<Value> {
    unsupported("knn (not yet on the server)")
}
