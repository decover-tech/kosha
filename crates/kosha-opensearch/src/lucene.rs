//! Lucene `query_string` and `simple_query_string` parser → OpenSearch DSL
//! clauses (#706).
//!
//! Grafana's Elasticsearch/OpenSearch datasource sends `query_string` by
//! default for every Explore / Logs / Time-Series query (often `"*"` or a
//! Lucene filter expression such as `service:api AND status:[500 TO 599]` or
//! `level:error -host:canary "connection refused"`).
//!
//! Translating the parsed AST into standard OpenSearch DSL JSON (`match_all`,
//! `bool`, `term`, `match`, `match_phrase`, `prefix`, `wildcard`, `range`,
//! `exists`) lets it flow through the existing planner, `tree_filter`,
//! `rank_clauses`, and `filters` aggregations cleanly.

use serde_json::{json, Map, Value};

use crate::util::{as_list, obj, py_str, unknown_keys, unsupported, Res};

const QUERY_STRING_KEYS: &[&str] = &[
    "query",
    "default_field",
    "fields",
    "default_operator",
    "analyze_wildcard",
    "allow_leading_wildcard",
    "lenient",
    "time_zone",
    "boost",
    "escape",
    "phrase_slop",
    "auto_generate_synonyms_phrase_query",
    "enable_position_increments",
    "fuzziness",
    "fuzzy_max_expansions",
    "fuzzy_prefix_length",
    "fuzzy_transpositions",
    "max_determinized_states",
    "minimum_should_match",
    "quote_analyzer",
    "quote_field_suffix",
    "rewrite",
    "tie_breaker",
    "type",
    "analyzer",
    "all_fields",
    "_name",
];

const SIMPLE_QUERY_STRING_KEYS: &[&str] = &[
    "query",
    "fields",
    "default_operator",
    "flags",
    "analyze_wildcard",
    "lenient",
    "minimum_should_match",
    "quote_field_suffix",
    "auto_generate_synonyms_phrase_query",
    "fuzzy_max_expansions",
    "fuzzy_prefix_length",
    "fuzzy_transpositions",
    "analyzer",
    "boost",
    "_name",
];

#[derive(Debug, Clone)]
struct Options {
    default_field: Option<String>,
    fields: Vec<String>,
    default_and: bool,
    time_zone: Option<String>,
    phrase_slop: Option<i64>,
    simple: bool,
}

/// Translate an OpenSearch `query_string` spec into an OpenSearch DSL query
/// clause.
pub fn translate_query_string(spec: &Value) -> Res<Value> {
    let m = obj(spec);
    if let Some(extra) = unknown_keys(&m, QUERY_STRING_KEYS) {
        return unsupported(format!("query_string option(s) {extra}"));
    }
    let query = match m.get("query") {
        Some(v) if !v.is_null() => py_str(v),
        _ => return Ok(json!({"match_all": {}})),
    };
    let default_field = m
        .get("default_field")
        .and_then(Value::as_str)
        .filter(|s| !matches!(*s, "" | "*" | "_all"))
        .map(str::to_string);
    let fields: Vec<String> = as_list(m.get("fields"))
        .iter()
        .map(py_str)
        .filter(|s| !matches!(s.as_str(), "" | "*" | "_all"))
        .collect();
    let default_and = m
        .get("default_operator")
        .and_then(Value::as_str)
        .is_some_and(|op| op.eq_ignore_ascii_case("and"));
    let time_zone = m
        .get("time_zone")
        .and_then(Value::as_str)
        .map(str::to_string);
    let phrase_slop = m.get("phrase_slop").and_then(Value::as_i64);

    let opts = Options {
        default_field,
        fields,
        default_and,
        time_zone,
        phrase_slop,
        simple: false,
    };
    parse_lucene(&query, &opts)
}

/// Translate an OpenSearch `simple_query_string` spec into an OpenSearch DSL
/// query clause.
pub fn translate_simple_query_string(spec: &Value) -> Res<Value> {
    let m = obj(spec);
    if let Some(extra) = unknown_keys(&m, SIMPLE_QUERY_STRING_KEYS) {
        return unsupported(format!("simple_query_string option(s) {extra}"));
    }
    let query = match m.get("query") {
        Some(v) if !v.is_null() => py_str(v),
        _ => return Ok(json!({"match_all": {}})),
    };
    let fields: Vec<String> = as_list(m.get("fields"))
        .iter()
        .map(py_str)
        .filter(|s| !matches!(s.as_str(), "" | "*" | "_all"))
        .collect();
    let default_and = m
        .get("default_operator")
        .and_then(Value::as_str)
        .is_some_and(|op| op.eq_ignore_ascii_case("and"));
    let opts = Options {
        default_field: None,
        fields,
        default_and,
        time_zone: None,
        phrase_slop: None,
        simple: true,
    };
    parse_lucene(&query, &opts)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    LParen,
    RParen,
    LBracket, // [
    RBracket, // ]
    LBrace,   // {
    RBrace,   // }
    Colon,
    Plus,
    Minus,
    Bang,
    Pipe,
    And,
    Or,
    Not,
    To,
    Quoted(String),
    Word(String),
}

fn tokenize(input: &str, simple: bool) -> Res<Vec<Token>> {
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let mut tokens = Vec::new();
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        if c == '"' {
            i += 1;
            let mut s = String::new();
            let mut closed = false;
            while i < chars.len() {
                if chars[i] == '\\' && i + 1 < chars.len() {
                    s.push(chars[i + 1]);
                    i += 2;
                } else if chars[i] == '"' {
                    i += 1;
                    closed = true;
                    break;
                } else {
                    s.push(chars[i]);
                    i += 1;
                }
            }
            if !closed && !simple {
                return unsupported("unterminated quoted string in query_string");
            }
            tokens.push(Token::Quoted(s));
            continue;
        }
        if !simple {
            match c {
                '(' => {
                    tokens.push(Token::LParen);
                    i += 1;
                    continue;
                }
                ')' => {
                    tokens.push(Token::RParen);
                    i += 1;
                    continue;
                }
                '[' => {
                    tokens.push(Token::LBracket);
                    i += 1;
                    continue;
                }
                ']' => {
                    tokens.push(Token::RBracket);
                    i += 1;
                    continue;
                }
                '{' => {
                    tokens.push(Token::LBrace);
                    i += 1;
                    continue;
                }
                '}' => {
                    tokens.push(Token::RBrace);
                    i += 1;
                    continue;
                }
                ':' => {
                    tokens.push(Token::Colon);
                    i += 1;
                    continue;
                }
                '!' => {
                    tokens.push(Token::Bang);
                    i += 1;
                    continue;
                }
                '&' if i + 1 < chars.len() && chars[i + 1] == '&' => {
                    tokens.push(Token::And);
                    i += 2;
                    continue;
                }
                '|' if i + 1 < chars.len() && chars[i + 1] == '|' => {
                    tokens.push(Token::Or);
                    i += 2;
                    continue;
                }
                '+' if is_prefix_modifier(&tokens, &chars, i) => {
                    tokens.push(Token::Plus);
                    i += 1;
                    continue;
                }
                '-' if is_prefix_modifier(&tokens, &chars, i) => {
                    tokens.push(Token::Minus);
                    i += 1;
                    continue;
                }
                _ => {}
            }
        } else {
            match c {
                '(' => {
                    tokens.push(Token::LParen);
                    i += 1;
                    continue;
                }
                ')' => {
                    tokens.push(Token::RParen);
                    i += 1;
                    continue;
                }
                '+' if i + 1 == chars.len() || chars[i + 1].is_whitespace() => {
                    tokens.push(Token::And);
                    i += 1;
                    continue;
                }
                '|' => {
                    tokens.push(Token::Pipe);
                    i += 1;
                    continue;
                }
                '-' if i + 1 < chars.len() && !chars[i + 1].is_whitespace() => {
                    tokens.push(Token::Minus);
                    i += 1;
                    continue;
                }
                _ => {}
            }
        }

        // Read a word (allowing backslash escapes, e.g. `foo\:bar`, and
        // preserving hyphens/dots/slashes inside identifiers like `api-gw` or
        // `2026-01-01T00:00:00Z`).
        let mut word = String::new();
        while i < chars.len() {
            let ch = chars[i];
            if ch == '\\' && i + 1 < chars.len() {
                word.push(chars[i + 1]);
                i += 2;
                continue;
            }
            if ch.is_whitespace() || ch == '"' || ch == '(' || ch == ')' {
                break;
            }
            if !simple && matches!(ch, '[' | ']' | '{' | '}') {
                break;
            }
            if !simple && ch == ':' {
                // Keep colons inside ISO timestamps (`2026-01-01T00:00:00Z`) or
                // URLs once we're already reading a value right after a colon
                // or inside a range bracket; otherwise terminate the field name.
                if matches!(
                    tokens.last(),
                    Some(Token::Colon | Token::LBracket | Token::LBrace | Token::To)
                ) {
                    word.push(ch);
                    i += 1;
                    continue;
                }
                break;
            }
            if simple && ch == '|' {
                break;
            }
            word.push(ch);
            i += 1;
        }
        if word.is_empty() {
            i += 1;
            continue;
        }
        if !simple {
            match word.as_str() {
                "AND" => tokens.push(Token::And),
                "OR" => tokens.push(Token::Or),
                "NOT" => tokens.push(Token::Not),
                "TO" => tokens.push(Token::To),
                _ => tokens.push(Token::Word(word)),
            }
        } else {
            tokens.push(Token::Word(word));
        }
    }
    Ok(tokens)
}

/// `+` / `-` is a Lucene prefix modifier when at the start of a clause (not
/// inside a value immediately after `:` or `[` / `{` / `TO`, where `-5` is a
/// negative number!).
fn is_prefix_modifier(tokens: &[Token], chars: &[char], idx: usize) -> bool {
    let next_is_non_ws = idx + 1 < chars.len() && !chars[idx + 1].is_whitespace();
    if !next_is_non_ws {
        return false;
    }
    !matches!(
        tokens.last(),
        Some(Token::Colon | Token::LBracket | Token::LBrace | Token::To)
    )
}

struct Parser<'a> {
    tokens: Vec<Token>,
    pos: usize,
    opts: &'a Options,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Occur {
    Must,
    MustNot,
}

impl<'a> Parser<'a> {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn peek_at(&self, offset: usize) -> Option<&Token> {
        self.tokens.get(self.pos + offset)
    }

    fn next(&mut self) -> Option<Token> {
        let tok = self.tokens.get(self.pos).cloned();
        if tok.is_some() {
            self.pos += 1;
        }
        tok
    }

    fn parse_expr(&mut self, scoped_field: Option<&str>) -> Res<Value> {
        self.parse_or(scoped_field)
    }

    fn parse_or(&mut self, scoped_field: Option<&str>) -> Res<Value> {
        let mut branches = vec![self.parse_and(scoped_field)?];
        while matches!(self.peek(), Some(Token::Or | Token::Pipe)) {
            self.next();
            if self.peek().is_none() || matches!(self.peek(), Some(Token::RParen)) {
                break;
            }
            branches.push(self.parse_and(scoped_field)?);
        }
        if branches.len() == 1 {
            return Ok(branches.remove(0));
        }
        if branches.iter().any(is_match_all) {
            return Ok(json!({"match_all": {}}));
        }
        Ok(json!({"bool": {"should": branches, "minimum_should_match": 1}}))
    }

    fn parse_and(&mut self, scoped_field: Option<&str>) -> Res<Value> {
        let mut must = Vec::new();
        let mut must_not = Vec::new();
        let mut should = Vec::new();

        while let Some(tok) = self.peek() {
            if matches!(tok, Token::RParen | Token::Or | Token::Pipe) {
                break;
            }
            if matches!(tok, Token::And) {
                self.next();
                continue;
            }
            let explicit_and = self.pos > 0 && matches!(self.tokens[self.pos - 1], Token::And);
            let (occur, clause) = self.parse_clause(scoped_field)?;
            match occur {
                Some(Occur::Must) => {
                    if !is_match_all(&clause) {
                        must.push(clause);
                    }
                }
                Some(Occur::MustNot) => must_not.push(clause),
                None => {
                    // Check if the NEXT token is `AND` (so this clause is the LHS of `A AND B`).
                    let followed_by_and = matches!(self.peek(), Some(Token::And));
                    if explicit_and || followed_by_and || self.opts.default_and {
                        if !is_match_all(&clause) {
                            must.push(clause);
                        }
                    } else {
                        should.push(clause);
                    }
                }
            }
        }

        // If every clause was a match_all (or nothing), return match_all.
        if must.is_empty() && must_not.is_empty() && should.is_empty() {
            return Ok(json!({"match_all": {}}));
        }
        if must.len() == 1 && must_not.is_empty() && should.is_empty() {
            return Ok(must.remove(0));
        }
        if should.len() == 1 && must.is_empty() && must_not.is_empty() {
            return Ok(should.remove(0));
        }
        let mut bool_map = Map::new();
        if !must.is_empty() {
            bool_map.insert("must".into(), Value::Array(must));
        }
        if !must_not.is_empty() {
            bool_map.insert("must_not".into(), Value::Array(must_not));
        }
        if !should.is_empty() {
            let need = if bool_map.contains_key("must") { 0 } else { 1 };
            bool_map.insert("should".into(), Value::Array(should));
            if need > 0 {
                bool_map.insert("minimum_should_match".into(), json!(need));
            }
        }
        Ok(json!({"bool": bool_map}))
    }

    fn parse_clause(&mut self, scoped_field: Option<&str>) -> Res<(Option<Occur>, Value)> {
        match self.peek() {
            Some(Token::Plus) => {
                self.next();
                let node = self.parse_primary(scoped_field)?;
                Ok((Some(Occur::Must), node))
            }
            Some(Token::Minus | Token::Not | Token::Bang) => {
                self.next();
                let node = self.parse_primary(scoped_field)?;
                Ok((Some(Occur::MustNot), node))
            }
            _ => {
                let node = self.parse_primary(scoped_field)?;
                Ok((None, node))
            }
        }
    }

    fn parse_primary(&mut self, scoped_field: Option<&str>) -> Res<Value> {
        match self.peek() {
            Some(Token::LParen) => {
                self.next();
                let inner = self.parse_expr(scoped_field)?;
                if matches!(self.peek(), Some(Token::RParen)) {
                    self.next();
                } else if !self.opts.simple {
                    return unsupported("unclosed '(' in query_string");
                }
                Ok(inner)
            }
            Some(Token::Quoted(_)) => {
                let Some(Token::Quoted(phrase)) = self.next() else {
                    unreachable!()
                };
                Ok(self.make_phrase(scoped_field, &phrase))
            }
            Some(Token::Word(_)) => {
                // Check for `field:value` / `field:(...)` / `field:[a TO b]`.
                if !self.opts.simple && matches!(self.peek_at(1), Some(Token::Colon)) {
                    let Some(Token::Word(field)) = self.next() else {
                        unreachable!()
                    };
                    self.next(); // consume ':'
                    return self.parse_field_value(&field);
                }
                let Some(Token::Word(word)) = self.next() else {
                    unreachable!()
                };
                Ok(self.make_term_or_op(scoped_field, &word))
            }
            Some(Token::LBracket | Token::LBrace) if scoped_field.is_some() => {
                self.parse_range(scoped_field.unwrap())
            }
            Some(other) => {
                let tok = other.clone();
                self.next();
                if self.opts.simple {
                    Ok(json!({"match_all": {}}))
                } else {
                    unsupported(format!("unexpected token {tok:?} in query_string"))
                }
            }
            None => Ok(json!({"match_all": {}})),
        }
    }

    fn parse_field_value(&mut self, field: &str) -> Res<Value> {
        if field == "*" {
            if matches!(self.peek(), Some(Token::Word(w)) if w == "*") {
                self.next();
                return Ok(json!({"match_all": {}}));
            }
            return self.parse_primary(None);
        }
        if field == "_exists_" {
            let target = match self.next() {
                Some(Token::Word(w)) | Some(Token::Quoted(w)) => w,
                _ => return unsupported("_exists_ requires a field name"),
            };
            return Ok(json!({"exists": {"field": target}}));
        }
        match self.peek() {
            Some(Token::LParen) => {
                self.next();
                let inner = self.parse_expr(Some(field))?;
                if matches!(self.peek(), Some(Token::RParen)) {
                    self.next();
                } else {
                    return unsupported("unclosed '(' in query_string");
                }
                Ok(inner)
            }
            Some(Token::LBracket | Token::LBrace) => self.parse_range(field),
            Some(Token::Quoted(_)) => {
                let Some(Token::Quoted(phrase)) = self.next() else {
                    unreachable!()
                };
                Ok(self.make_phrase(Some(field), &phrase))
            }
            Some(Token::Word(_)) => {
                let Some(Token::Word(val)) = self.next() else {
                    unreachable!()
                };
                Ok(self.make_term_or_op(Some(field), &val))
            }
            _ => unsupported(format!("missing value after '{field}:' in query_string")),
        }
    }

    fn parse_range(&mut self, field: &str) -> Res<Value> {
        let lower_inc = match self.next() {
            Some(Token::LBracket) => true,
            Some(Token::LBrace) => false,
            _ => return unsupported("expected range '[' or '{'"),
        };
        let low = match self.next() {
            Some(Token::Word(w)) | Some(Token::Quoted(w)) => w,
            _ => return unsupported("expected range lower bound in query_string"),
        };
        if !matches!(self.next(), Some(Token::To)) {
            return unsupported("expected 'TO' in range expression in query_string");
        }
        let high = match self.next() {
            Some(Token::Word(w)) | Some(Token::Quoted(w)) => w,
            _ => return unsupported("expected range upper bound in query_string"),
        };
        let upper_inc = match self.next() {
            Some(Token::RBracket) => true,
            Some(Token::RBrace) => false,
            _ => return unsupported("expected closing ']' or '}' in range expression"),
        };
        let mut bounds = Map::new();
        if low != "*" {
            bounds.insert(
                if lower_inc { "gte" } else { "gt" }.into(),
                Value::String(low),
            );
        }
        if high != "*" {
            bounds.insert(
                if upper_inc { "lte" } else { "lt" }.into(),
                Value::String(high),
            );
        }
        if let Some(tz) = &self.opts.time_zone {
            bounds.insert("time_zone".into(), Value::String(tz.clone()));
        }
        if bounds.is_empty() || (bounds.len() == 1 && bounds.contains_key("time_zone")) {
            return Ok(json!({"exists": {"field": field}}));
        }
        Ok(json!({"range": {field: Value::Object(bounds)}}))
    }

    fn make_phrase(&self, field: Option<&str>, phrase: &str) -> Value {
        let build = |f: &str| {
            if let Some(slop) = self.opts.phrase_slop.filter(|s| *s != 0) {
                json!({"match_phrase": {f: {"query": phrase, "slop": slop}}})
            } else {
                json!({"match_phrase": {f: phrase}})
            }
        };
        if let Some(f) = field {
            return build(f);
        }
        if !self.opts.fields.is_empty() {
            if self.opts.fields.len() == 1 {
                return build(strip_boost(&self.opts.fields[0]));
            }
            let clauses: Vec<Value> = self
                .opts
                .fields
                .iter()
                .map(|f| build(strip_boost(f)))
                .collect();
            return json!({"bool": {"should": clauses, "minimum_should_match": 1}});
        }
        if let Some(df) = &self.opts.default_field {
            return build(df);
        }
        build("_all")
    }

    fn make_term_or_op(&self, field: Option<&str>, raw: &str) -> Value {
        let raw = strip_term_boost(raw);
        if raw == "*" {
            return match field {
                Some(f) => json!({"exists": {"field": f}}),
                None => json!({"match_all": {}}),
            };
        }
        // Comparison shorthands on a field: `status:>=500`, `latency:>100`, etc.
        if let Some(f) = field {
            for (prefix, key) in [(">=", "gte"), ("<=", "lte"), (">", "gt"), ("<", "lt")] {
                if let Some(bound) = raw.strip_prefix(prefix) {
                    if !bound.is_empty() {
                        let mut b = Map::new();
                        b.insert(key.into(), Value::String(bound.to_string()));
                        if let Some(tz) = &self.opts.time_zone {
                            b.insert("time_zone".into(), Value::String(tz.clone()));
                        }
                        return json!({"range": {f: Value::Object(b)}});
                    }
                }
            }
        }
        // Prefix / wildcard handling.
        if raw.contains('*') || raw.contains('?') {
            let target_field = field
                .or(self.opts.default_field.as_deref())
                .or_else(|| self.opts.fields.first().map(|f| strip_boost(f)));
            if let Some(prefix) = raw.strip_suffix('*') {
                if !prefix.is_empty() && !prefix.contains('*') && !prefix.contains('?') {
                    if let Some(f) = target_field {
                        return json!({"prefix": {f: prefix}});
                    }
                }
            }
            let f = target_field.unwrap_or("_all");
            return json!({"wildcard": {f: {"value": raw, "case_insensitive": true}}});
        }

        // Field-qualified scalar term (`service:api`, `status:500`, `level:error`).
        if let Some(f) = field {
            if is_numeric_or_bool(raw) {
                return json!({"term": {f: raw}});
            }
            // Match either exact filter column (Keyword / short Text) OR
            // analyzed inverted index (Text), so `level:error` and
            // `message:timeout` both work regardless of schema.
            return json!({
                "bool": {
                    "should": [
                        {"term": {f: raw}},
                        {"match": {f: raw}}
                    ],
                    "minimum_should_match": 1
                }
            });
        }

        // Unqualified term: search `fields`, `default_field`, or all fields (`*`).
        if !self.opts.fields.is_empty() {
            return json!({"multi_match": {"query": raw, "fields": self.opts.fields}});
        }
        if let Some(df) = &self.opts.default_field {
            return json!({"match": {df: raw}});
        }
        json!({"match": {"*": raw}})
    }
}

fn parse_lucene(query: &str, opts: &Options) -> Res<Value> {
    let trimmed = query.trim();
    if trimmed.is_empty() || trimmed == "*" || trimmed == "*:*" {
        return Ok(json!({"match_all": {}}));
    }
    let tokens = tokenize(trimmed, opts.simple)?;
    if tokens.is_empty() {
        return Ok(json!({"match_all": {}}));
    }
    let mut parser = Parser {
        tokens,
        pos: 0,
        opts,
    };
    parser.parse_expr(None)
}

fn is_match_all(v: &Value) -> bool {
    *v == json!({"match_all": {}})
}

fn strip_boost(spec: &str) -> &str {
    spec.split('^').next().unwrap_or(spec)
}

fn strip_term_boost(raw: &str) -> &str {
    if let Some((head, tail)) = raw.rsplit_once('^') {
        if !head.is_empty() && tail.parse::<f64>().is_ok() {
            return head;
        }
    }
    raw
}

fn is_numeric_or_bool(s: &str) -> bool {
    matches!(s, "true" | "false") || s.parse::<i64>().is_ok() || s.parse::<f64>().is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_and_empty_become_match_all() {
        assert_eq!(
            translate_query_string(&json!({"query": "*", "analyze_wildcard": true})).unwrap(),
            json!({"match_all": {}})
        );
        assert_eq!(
            translate_query_string(&json!({"query": "*:*"})).unwrap(),
            json!({"match_all": {}})
        );
        assert_eq!(
            translate_query_string(&json!({"query": "   "})).unwrap(),
            json!({"match_all": {}})
        );
    }

    #[test]
    fn field_terms_ranges_booleans_and_phrases() {
        let q = translate_query_string(&json!({
            "query": "service:api AND status:[500 TO 599] AND NOT host:canary AND \"connection refused\""
        }))
        .unwrap();
        let must = q["bool"]["must"].as_array().unwrap();
        assert_eq!(must.len(), 3, "{q}");
        assert_eq!(
            must[1],
            json!({"range": {"status": {"gte": "500", "lte": "599"}}})
        );
        assert_eq!(
            must[2],
            json!({"match_phrase": {"_all": "connection refused"}})
        );
        assert_eq!(q["bool"]["must_not"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn grouped_field_values_exists_and_comparisons() {
        let q = translate_query_string(&json!({
            "query": "status:(500 OR 502) AND _exists_:trace_id AND latency:>=250 AND path:api*"
        }))
        .unwrap();
        let must = q["bool"]["must"].as_array().unwrap();
        assert_eq!(must.len(), 4, "{q}");
        assert_eq!(
            must[0],
            json!({"bool": {"should": [{"term": {"status": "500"}}, {"term": {"status": "502"}}], "minimum_should_match": 1}})
        );
        assert_eq!(must[1], json!({"exists": {"field": "trace_id"}}));
        assert_eq!(must[2], json!({"range": {"latency": {"gte": "250"}}}));
        assert_eq!(must[3], json!({"prefix": {"path": "api"}}));
    }

    #[test]
    fn simple_query_string_operators() {
        let q = translate_simple_query_string(&json!({
            "query": "timeout | refused -debug",
            "fields": ["message"]
        }))
        .unwrap();
        assert!(q.get("bool").is_some(), "{q}");
    }
}
