//! A sandboxed subset of Painless for scripted updates (#719): the update
//! API's `script`, `update_by_query` and scripted upserts.
//!
//! A script is compiled before any document is touched, so a construct
//! outside the subset is refused by name and nothing is applied. It runs on
//! one document's `ctx` (`ctx._source`, `ctx.op`, `ctx._id`) and `params`,
//! with no I/O, no reflection and a step budget. Lists and maps are shared
//! references, as in Painless: `def t = ctx._source.tags; t.add(x)` changes
//! the document.
//!
//! Supported: `def`/typed declarations, assignment and compound assignment,
//! `++`/`--`, `if`/`else`, `for`/`for-each`/`while` (bounded), `return`,
//! `break`, `continue`, arithmetic, comparison, boolean and ternary
//! operators, `?.`, list and map literals, `new ArrayList`/`HashMap`/
//! `HashSet`, casts to number and string types, single-expression lambdas,
//! and the methods in [`METHODS`].

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::{Rc, Weak};

use serde_json::Value;

/// Steps (statements, loop iterations, calls) one execution may take.
const STEP_BUDGET: u64 = 1_000_000;

/// How deep a value may nest (a list that contains itself never ends). As
/// deep as `serde_json` parses, so any stored `_source` round-trips.
const MAX_DEPTH: usize = 128;

/// The methods a script may call. Any other is refused at compile time.
pub const METHODS: &[&str] = &[
    // String
    "length",
    "substring",
    "replace",
    "startsWith",
    "endsWith",
    "indexOf",
    "lastIndexOf",
    "toLowerCase",
    "toUpperCase",
    "trim",
    "equalsIgnoreCase",
    "concat",
    "splitOnToken",
    "charAt",
    // List / Set
    "add",
    "addAll",
    "remove",
    "removeIf",
    "removeAll",
    "contains",
    "containsAll",
    "size",
    "isEmpty",
    "get",
    "set",
    "clear",
    "sort",
    "stream",
    "distinct",
    "filter",
    "map",
    "collect",
    "anyMatch",
    "allMatch",
    "noneMatch",
    "count",
    "toList",
    "join",
    // Map
    "containsKey",
    "put",
    "putAll",
    "keySet",
    "values",
    "getOrDefault",
    "putIfAbsent",
    // Any
    "equals",
    "toString",
];

// ─── Values ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
enum Val {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(Rc<str>),
    List(Rc<RefCell<ListObj>>),
    Map(Rc<RefCell<Vec<(String, Val)>>>),
    Lambda(Rc<(String, Expr)>),
    /// A static class used as a call receiver (`Math`, `Collectors`).
    Class(&'static str),
}

#[derive(Debug, Clone, Default)]
struct ListObj {
    items: Vec<Val>,
    set: bool,
}

type MapEntries = Vec<(String, Val)>;

#[derive(Default)]
struct Containers {
    lists: Vec<Weak<RefCell<ListObj>>>,
    maps: Vec<Weak<RefCell<MapEntries>>>,
}

impl Containers {
    fn list(&mut self, items: Vec<Val>, set: bool) -> Val {
        let mut obj = ListObj {
            items: Vec::new(),
            set,
        };
        for i in items {
            obj.push(i);
        }
        let rc = Rc::new(RefCell::new(obj));
        self.lists.push(Rc::downgrade(&rc));
        Val::List(rc)
    }

    fn map(&mut self, entries: Vec<(String, Val)>) -> Val {
        let rc = Rc::new(RefCell::new(entries));
        self.maps.push(Rc::downgrade(&rc));
        Val::Map(rc)
    }

    fn import_json(&mut self, v: &Value) -> Val {
        match v {
            Value::Null => Val::Null,
            Value::Bool(b) => Val::Bool(*b),
            Value::Number(n) => match n.as_i64() {
                Some(i) => Val::Int(i),
                None => Val::Float(n.as_f64().unwrap_or(f64::NAN)),
            },
            Value::String(s) => Val::Str(s.as_str().into()),
            Value::Array(items) => {
                let items = items.iter().map(|i| self.import_json(i)).collect();
                self.list(items, false)
            }
            Value::Object(m) => {
                let entries = m
                    .iter()
                    .map(|(k, v)| (k.clone(), self.import_json(v)))
                    .collect();
                self.map(entries)
            }
        }
    }
}

impl Drop for Containers {
    fn drop(&mut self) {
        // Break any reference cycles created by scripts (e.g. `a.add(a)` or
        // `m.put('self', m)`) so cyclic Rc containers are freed when execution ends.
        for weak in self.lists.drain(..) {
            if let Some(rc) = weak.upgrade() {
                if let Ok(mut b) = rc.try_borrow_mut() {
                    b.items.clear();
                }
            }
        }
        for weak in self.maps.drain(..) {
            if let Some(rc) = weak.upgrade() {
                if let Ok(mut b) = rc.try_borrow_mut() {
                    b.clear();
                }
            }
        }
    }
}

impl ListObj {
    fn push(&mut self, v: Val) -> bool {
        if self.set && self.items.iter().any(|i| equal(i, &v)) {
            return false;
        }
        self.items.push(v);
        true
    }
}

fn type_name(v: &Val) -> &'static str {
    match v {
        Val::Null => "null",
        Val::Bool(_) => "boolean",
        Val::Int(_) => "int",
        Val::Float(_) => "double",
        Val::Str(_) => "String",
        Val::List(l) if l.borrow().set => "Set",
        Val::List(_) => "List",
        Val::Map(_) => "Map",
        Val::Lambda(_) => "lambda",
        Val::Class(_) => "class",
    }
}

fn to_json(v: &Val) -> Result<Value, String> {
    to_json_at(v, 0)
}

fn to_json_at(v: &Val, depth: usize) -> Result<Value, String> {
    if depth > MAX_DEPTH {
        return Err(format!("a value nested deeper than {MAX_DEPTH} levels (a list or map that contains itself?) cannot be stored"));
    }
    Ok(match v {
        Val::Null => Value::Null,
        Val::Bool(b) => Value::Bool(*b),
        Val::Int(i) => Value::from(*i),
        Val::Float(f) => serde_json::Number::from_f64(*f)
            .map(Value::Number)
            .ok_or_else(|| format!("a non-finite number ({f}) cannot be stored"))?,
        Val::Str(s) => Value::String(s.to_string()),
        Val::List(l) => Value::Array(
            l.borrow()
                .items
                .iter()
                .map(|i| to_json_at(i, depth + 1))
                .collect::<Result<_, _>>()?,
        ),
        Val::Map(m) => {
            let mut out = serde_json::Map::new();
            for (k, v) in m.borrow().iter() {
                out.insert(k.clone(), to_json_at(v, depth + 1)?);
            }
            Value::Object(out)
        }
        Val::Lambda(_) | Val::Class(_) => {
            return Err(format!("a {} cannot be stored", type_name(v)))
        }
    })
}

fn equal(a: &Val, b: &Val) -> bool {
    equal_at(a, b, 0)
}

fn equal_at(a: &Val, b: &Val, depth: usize) -> bool {
    if depth > MAX_DEPTH {
        return false;
    }
    match (a, b) {
        (Val::Null, Val::Null) => true,
        (Val::Bool(x), Val::Bool(y)) => x == y,
        (Val::Int(x), Val::Int(y)) => x == y,
        (Val::Int(_) | Val::Float(_), Val::Int(_) | Val::Float(_)) => as_f64(a) == as_f64(b),
        (Val::Str(x), Val::Str(y)) => x == y,
        (Val::List(x), Val::List(y)) => {
            let (x, y) = (x.borrow(), y.borrow());
            if x.set || y.set {
                x.items.len() == y.items.len()
                    && x.items
                        .iter()
                        .all(|i| y.items.iter().any(|j| equal_at(i, j, depth + 1)))
            } else {
                x.items.len() == y.items.len()
                    && x.items
                        .iter()
                        .zip(&y.items)
                        .all(|(i, j)| equal_at(i, j, depth + 1))
            }
        }
        (Val::Map(x), Val::Map(y)) => {
            let (x, y) = (x.borrow(), y.borrow());
            x.len() == y.len()
                && x.iter().all(|(k, v)| {
                    y.iter()
                        .any(|(k2, v2)| k == k2 && equal_at(v, v2, depth + 1))
                })
        }
        _ => false,
    }
}

fn as_f64(v: &Val) -> Option<f64> {
    match v {
        Val::Int(i) => Some(*i as f64),
        Val::Float(f) => Some(*f),
        _ => None,
    }
}

fn display(v: &Val) -> String {
    display_at(v, 0)
}

fn display_at(v: &Val, depth: usize) -> String {
    if depth > MAX_DEPTH {
        return "...".into();
    }
    match v {
        Val::Null => "null".into(),
        Val::Bool(b) => b.to_string(),
        Val::Int(i) => i.to_string(),
        Val::Float(f) if f.fract() == 0.0 && f.is_finite() && f.abs() < 1e16 => format!("{f:.1}"),
        Val::Float(f) => f.to_string(),
        Val::Str(s) => s.to_string(),
        Val::List(l) => format!(
            "[{}]",
            l.borrow()
                .items
                .iter()
                .map(|i| display_at(i, depth + 1))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Val::Map(m) => format!(
            "{{{}}}",
            m.borrow()
                .iter()
                .map(|(k, v)| format!("{k}={}", display_at(v, depth + 1)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Val::Lambda(_) => "lambda".into(),
        Val::Class(c) => (*c).into(),
    }
}

fn map_get(m: &[(String, Val)], key: &str) -> Option<Val> {
    m.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone())
}

fn map_put(m: &mut Vec<(String, Val)>, key: String, v: Val) -> Val {
    if let Some(slot) = m.iter_mut().find(|(k, _)| *k == key) {
        return std::mem::replace(&mut slot.1, v);
    }
    m.push((key, v));
    Val::Null
}

fn map_key(v: &Val) -> Result<String, String> {
    match v {
        Val::Str(s) => Ok(s.to_string()),
        Val::Int(_) | Val::Float(_) | Val::Bool(_) => Ok(display(v)),
        other => Err(format!("a {} cannot be a map key", type_name(other))),
    }
}

// ─── Lexer ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Ident(String),
    Int(i64),
    Float(f64),
    Str(String),
    Op(&'static str),
}

const OPS: &[&str] = &[
    "?.", "==", "!=", "<=", ">=", "&&", "||", "++", "--", "+=", "-=", "*=", "/=", "%=", "->", "(",
    ")", "{", "}", "[", "]", ".", ",", ";", ":", "?", "!", "<", ">", "=", "+", "-", "*", "/", "%",
];

fn lex(src: &str) -> Result<Vec<Tok>, String> {
    let b: Vec<char> = src.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c.is_whitespace() {
            i += 1;
        } else if c == '/' && b.get(i + 1) == Some(&'/') {
            while i < b.len() && b[i] != '\n' {
                i += 1;
            }
        } else if c == '/' && b.get(i + 1) == Some(&'*') {
            i += 2;
            while i + 1 < b.len() && !(b[i] == '*' && b[i + 1] == '/') {
                i += 1;
            }
            i += 2;
        } else if c.is_ascii_alphabetic() || c == '_' || c == '$' {
            let start = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == '_' || b[i] == '$') {
                i += 1;
            }
            out.push(Tok::Ident(b[start..i].iter().collect()));
        } else if c.is_ascii_digit() {
            let start = i;
            let mut float = false;
            while i < b.len()
                && (b[i].is_ascii_digit()
                    || (b[i] == '.' && !float && b.get(i + 1).is_some_and(|d| d.is_ascii_digit())))
            {
                float |= b[i] == '.';
                i += 1;
            }
            let text: String = b[start..i].iter().collect();
            match b.get(i) {
                Some('L' | 'l') => i += 1,
                Some('d' | 'D' | 'f' | 'F') => {
                    float = true;
                    i += 1;
                }
                _ => {}
            }
            out.push(if float {
                Tok::Float(text.parse().map_err(|_| format!("bad number {text}"))?)
            } else {
                Tok::Int(text.parse().map_err(|_| format!("bad number {text}"))?)
            });
        } else if c == '\'' || c == '"' {
            let mut s = String::new();
            i += 1;
            loop {
                match b.get(i) {
                    None => return Err("unterminated string".into()),
                    Some(&q) if q == c => break,
                    Some('\\') => {
                        i += 1;
                        s.push(match b.get(i) {
                            Some('n') => '\n',
                            Some('t') => '\t',
                            Some('r') => '\r',
                            Some(&other) => other,
                            None => return Err("unterminated string".into()),
                        });
                    }
                    Some(&ch) => s.push(ch),
                }
                i += 1;
            }
            i += 1;
            out.push(Tok::Str(s));
        } else {
            let rest: String = b[i..(i + 2).min(b.len())].iter().collect();
            let op = OPS
                .iter()
                .find(|op| rest.starts_with(**op))
                .ok_or_else(|| format!("unsupported character `{c}`"))?;
            i += op.chars().count();
            out.push(Tok::Op(op));
        }
    }
    Ok(out)
}

// ─── AST and parser ────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
enum Expr {
    Lit(Val),
    Var(String),
    Field(Box<Expr>, String, bool),
    Index(Box<Expr>, Box<Expr>),
    Call(Box<Expr>, String, Vec<Expr>, bool),
    New(String, Vec<Expr>),
    ListLit(Vec<Expr>),
    MapLit(Vec<(Expr, Expr)>),
    Unary(&'static str, Box<Expr>),
    Binary(&'static str, Box<Expr>, Box<Expr>),
    Ternary(Box<Expr>, Box<Expr>, Box<Expr>),
    Cast(String, Box<Expr>),
    Lambda(Rc<(String, Expr)>),
}

#[derive(Debug, Clone)]
enum Stmt {
    Expr(Expr),
    /// A declaration: type, name, initial value.
    Decl(String, String, Option<Expr>),
    Assign(Expr, &'static str, Expr),
    If(Expr, Vec<Stmt>, Vec<Stmt>),
    ForEach(String, Expr, Vec<Stmt>),
    For(Vec<Stmt>, Option<Expr>, Vec<Stmt>, Vec<Stmt>),
    While(Expr, Vec<Stmt>),
    Return,
    Break,
    Continue,
}

const TYPES: &[&str] = &[
    "def",
    "var",
    "String",
    "int",
    "long",
    "double",
    "float",
    "boolean",
    "short",
    "byte",
    "char",
    "Object",
    "List",
    "ArrayList",
    "Map",
    "HashMap",
    "Set",
    "HashSet",
    "Integer",
    "Long",
    "Double",
    "Float",
    "Boolean",
    "Number",
    "Collection",
];
const CLASSES: &[&str] = &[
    "Math",
    "Collectors",
    "Integer",
    "Long",
    "Double",
    "String",
    "Objects",
];

/// How deeply expressions and blocks may nest in a script.
const MAX_PARSE_DEPTH: usize = 64;

struct Parser {
    toks: Vec<Tok>,
    pos: usize,
    depth: usize,
}

type PResult<T> = Result<T, String>;

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }
    fn peek_at(&self, n: usize) -> Option<&Tok> {
        self.toks.get(self.pos + n)
    }
    fn is_op(&self, op: &str) -> bool {
        matches!(self.peek(), Some(Tok::Op(o)) if *o == op)
    }
    fn is_ident(&self, name: &str) -> bool {
        matches!(self.peek(), Some(Tok::Ident(i)) if i == name)
    }
    fn eat(&mut self, op: &str) -> bool {
        if self.is_op(op) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn expect(&mut self, op: &str) -> PResult<()> {
        if self.eat(op) {
            Ok(())
        } else {
            Err(format!("expected `{op}`, found {}", self.describe()))
        }
    }
    fn describe(&self) -> String {
        match self.peek() {
            None => "the end of the script".into(),
            Some(Tok::Ident(i)) => format!("`{i}`"),
            Some(Tok::Int(n)) => format!("`{n}`"),
            Some(Tok::Float(n)) => format!("`{n}`"),
            Some(Tok::Str(s)) => format!("'{s}'"),
            Some(Tok::Op(o)) => format!("`{o}`"),
        }
    }
    fn ident(&mut self) -> PResult<String> {
        match self.peek().cloned() {
            Some(Tok::Ident(i)) => {
                self.pos += 1;
                Ok(i)
            }
            _ => Err(format!("expected a name, found {}", self.describe())),
        }
    }

    /// Skips `<...>` generic arguments after a type name.
    fn skip_generics(&mut self) -> PResult<()> {
        if !self.is_op("<") {
            return Ok(());
        }
        let mut depth = 0;
        loop {
            match self.peek() {
                Some(Tok::Op("<")) => depth += 1,
                Some(Tok::Op(">")) => depth -= 1,
                Some(Tok::Ident(_) | Tok::Op(",")) => {}
                _ => return Err(format!("unsupported generic type near {}", self.describe())),
            }
            self.pos += 1;
            if depth == 0 {
                return Ok(());
            }
        }
    }

    /// Whether a declaration starts here: a type (with generics) then a name.
    fn at_declaration(&self) -> bool {
        let Some(Tok::Ident(t)) = self.peek() else {
            return false;
        };
        if !TYPES.contains(&t.as_str()) {
            return false;
        }
        let mut n = 1;
        if matches!(self.peek_at(1), Some(Tok::Op("<"))) {
            let mut depth = 0;
            loop {
                match self.peek_at(n) {
                    Some(Tok::Op("<")) => depth += 1,
                    Some(Tok::Op(">")) => depth -= 1,
                    Some(Tok::Ident(_) | Tok::Op(",")) => {}
                    _ => return false,
                }
                n += 1;
                if depth == 0 {
                    break;
                }
            }
        }
        matches!(self.peek_at(n), Some(Tok::Ident(_)))
    }

    fn nested<T>(&mut self, f: impl FnOnce(&mut Self) -> PResult<T>) -> PResult<T> {
        if self.depth >= MAX_PARSE_DEPTH {
            return Err(format!(
                "the script nests deeper than {MAX_PARSE_DEPTH} levels"
            ));
        }
        self.depth += 1;
        let out = f(self);
        self.depth -= 1;
        out
    }

    fn block(&mut self) -> PResult<Vec<Stmt>> {
        if self.eat("{") {
            let mut out = Vec::new();
            while !self.eat("}") {
                if self.peek().is_none() {
                    return Err("expected `}`, found the end of the script".into());
                }
                if self.eat(";") {
                    continue;
                }
                out.push(self.statement()?);
            }
            Ok(out)
        } else {
            Ok(vec![self.statement()?])
        }
    }

    fn statement(&mut self) -> PResult<Stmt> {
        self.nested(Self::statement_at)
    }

    fn statement_at(&mut self) -> PResult<Stmt> {
        if self.is_ident("if") {
            self.pos += 1;
            self.expect("(")?;
            let cond = self.expr()?;
            self.expect(")")?;
            let then = self.block()?;
            let otherwise = if self.is_ident("else") {
                self.pos += 1;
                self.block()?
            } else {
                Vec::new()
            };
            return Ok(Stmt::If(cond, then, otherwise));
        }
        if self.is_ident("for") {
            self.pos += 1;
            self.expect("(")?;
            // for-each: `for (def x : xs)` / `for (x in xs)`
            let save = self.pos;
            if self.at_declaration() {
                self.pos += 1;
                self.skip_generics()?;
            }
            if let Some(Tok::Ident(name)) = self.peek().cloned() {
                if matches!(self.peek_at(1), Some(Tok::Op(":")))
                    || matches!(self.peek_at(1), Some(Tok::Ident(i)) if i == "in")
                {
                    self.pos += 2;
                    let items = self.expr()?;
                    self.expect(")")?;
                    let body = self.block()?;
                    return Ok(Stmt::ForEach(name, items, body));
                }
            }
            self.pos = save;
            let init = if self.is_op(";") {
                Vec::new()
            } else {
                vec![self.simple()?]
            };
            self.expect(";")?;
            let cond = if self.is_op(";") {
                None
            } else {
                Some(self.expr()?)
            };
            self.expect(";")?;
            let step = if self.is_op(")") {
                Vec::new()
            } else {
                vec![self.simple()?]
            };
            self.expect(")")?;
            let body = self.block()?;
            return Ok(Stmt::For(init, cond, step, body));
        }
        if self.is_ident("while") {
            self.pos += 1;
            self.expect("(")?;
            let cond = self.expr()?;
            self.expect(")")?;
            return Ok(Stmt::While(cond, self.block()?));
        }
        if self.is_ident("return") {
            self.pos += 1;
            if !self.is_op(";") && !self.is_op("}") && self.peek().is_some() {
                // A return value is ignored by update scripts.
                self.expr()?;
            }
            self.end()?;
            return Ok(Stmt::Return);
        }
        for (word, stmt) in [("break", Stmt::Break), ("continue", Stmt::Continue)] {
            if self.is_ident(word) {
                self.pos += 1;
                self.end()?;
                return Ok(stmt);
            }
        }
        for word in [
            "do",
            "try",
            "throw",
            "switch",
            "class",
            "import",
            "synchronized",
        ] {
            if self.is_ident(word) {
                return Err(format!("`{word}` is not supported"));
            }
        }
        let s = self.simple()?;
        self.end()?;
        Ok(s)
    }

    fn end(&mut self) -> PResult<()> {
        if self.eat(";") || self.is_op("}") || self.peek().is_none() {
            Ok(())
        } else {
            Err(format!("expected `;`, found {}", self.describe()))
        }
    }

    /// A declaration, assignment, `++`/`--` or expression statement.
    fn simple(&mut self) -> PResult<Stmt> {
        if self.at_declaration() {
            let ty = self.ident()?;
            self.skip_generics()?;
            let name = self.ident()?;
            let init = if self.eat("=") {
                Some(self.expr()?)
            } else {
                None
            };
            return Ok(Stmt::Decl(ty, name, init));
        }
        for op in ["++", "--"] {
            if self.eat(op) {
                let target = self.unary()?;
                check_lvalue(&target)?;
                let one = Expr::Lit(Val::Int(1));
                return Ok(Stmt::Assign(
                    target,
                    if op == "++" { "+=" } else { "-=" },
                    one,
                ));
            }
        }
        let target = self.expr()?;
        for op in ["=", "+=", "-=", "*=", "/=", "%="] {
            if self.eat(op) {
                check_lvalue(&target)?;
                let value = self.expr()?;
                return Ok(Stmt::Assign(target, op, value));
            }
        }
        for op in ["++", "--"] {
            if self.eat(op) {
                check_lvalue(&target)?;
                let one = Expr::Lit(Val::Int(1));
                return Ok(Stmt::Assign(
                    target,
                    if op == "++" { "+=" } else { "-=" },
                    one,
                ));
            }
        }
        Ok(Stmt::Expr(target))
    }

    fn expr(&mut self) -> PResult<Expr> {
        self.nested(Self::expr_at)
    }

    fn expr_at(&mut self) -> PResult<Expr> {
        // A single-parameter lambda: `x -> expr` or `(x) -> expr`.
        if let (Some(Tok::Ident(p)), Some(Tok::Op("->"))) = (self.peek().cloned(), self.peek_at(1))
        {
            self.pos += 2;
            return Ok(Expr::Lambda(Rc::new((p, self.expr()?))));
        }
        if let (Some(Tok::Op("(")), Some(Tok::Ident(p)), Some(Tok::Op(")")), Some(Tok::Op("->"))) = (
            self.peek(),
            self.peek_at(1).cloned(),
            self.peek_at(2),
            self.peek_at(3),
        ) {
            self.pos += 4;
            return Ok(Expr::Lambda(Rc::new((p, self.expr()?))));
        }
        self.ternary()
    }

    fn ternary(&mut self) -> PResult<Expr> {
        let cond = self.binary(0)?;
        if self.eat("?") {
            let a = self.expr()?;
            self.expect(":")?;
            let b = self.expr()?;
            return Ok(Expr::Ternary(Box::new(cond), Box::new(a), Box::new(b)));
        }
        Ok(cond)
    }

    fn binary(&mut self, level: usize) -> PResult<Expr> {
        const LEVELS: &[&[&str]] = &[
            &["||"],
            &["&&"],
            &["==", "!="],
            &["<", "<=", ">", ">="],
            &["+", "-"],
            &["*", "/", "%"],
        ];
        if level == LEVELS.len() {
            return self.unary();
        }
        let mut left = self.binary(level + 1)?;
        loop {
            if level == 3 && self.is_ident("instanceof") {
                return Err("`instanceof` is not supported".into());
            }
            let Some(op) = LEVELS[level].iter().find(|op| self.is_op(op)).copied() else {
                return Ok(left);
            };
            self.pos += 1;
            let right = self.binary(level + 1)?;
            left = Expr::Binary(op, Box::new(left), Box::new(right));
        }
    }

    fn unary(&mut self) -> PResult<Expr> {
        self.nested(Self::unary_at)
    }

    fn unary_at(&mut self) -> PResult<Expr> {
        for op in ["!", "-", "+"] {
            if self.eat(op) {
                return Ok(Expr::Unary(op, Box::new(self.unary()?)));
            }
        }
        // A cast: `(int) x`.
        if let (Some(Tok::Op("(")), Some(Tok::Ident(t)), Some(Tok::Op(")"))) =
            (self.peek(), self.peek_at(1).cloned(), self.peek_at(2))
        {
            if TYPES.contains(&t.as_str()) {
                self.pos += 3;
                return Ok(Expr::Cast(t, Box::new(self.unary()?)));
            }
        }
        self.postfix()
    }

    fn args(&mut self) -> PResult<Vec<Expr>> {
        self.expect("(")?;
        let mut out = Vec::new();
        if !self.eat(")") {
            loop {
                out.push(self.expr()?);
                if self.eat(")") {
                    break;
                }
                self.expect(",")?;
            }
        }
        Ok(out)
    }

    fn postfix(&mut self) -> PResult<Expr> {
        let mut e = self.primary()?;
        loop {
            let null_safe = self.is_op("?.");
            if self.eat(".") || self.eat("?.") {
                let name = self.ident()?;
                if self.is_op("(") {
                    if !METHODS.contains(&name.as_str()) && !matches!(e, Expr::Lit(Val::Class(_))) {
                        return Err(format!("method `{name}` is not supported"));
                    }
                    let args = self.args()?;
                    e = Expr::Call(Box::new(e), name, args, null_safe);
                } else {
                    e = Expr::Field(Box::new(e), name, null_safe);
                }
            } else if self.eat("[") {
                let index = self.expr()?;
                self.expect("]")?;
                e = Expr::Index(Box::new(e), Box::new(index));
            } else {
                return Ok(e);
            }
        }
    }

    fn primary(&mut self) -> PResult<Expr> {
        match self.peek().cloned() {
            Some(Tok::Int(n)) => {
                self.pos += 1;
                Ok(Expr::Lit(Val::Int(n)))
            }
            Some(Tok::Float(n)) => {
                self.pos += 1;
                Ok(Expr::Lit(Val::Float(n)))
            }
            Some(Tok::Str(s)) => {
                self.pos += 1;
                Ok(Expr::Lit(Val::Str(s.into())))
            }
            Some(Tok::Op("(")) => {
                self.pos += 1;
                let e = self.expr()?;
                self.expect(")")?;
                Ok(e)
            }
            Some(Tok::Op("[")) => {
                self.pos += 1;
                if self.eat(":") {
                    self.expect("]")?;
                    return Ok(Expr::MapLit(Vec::new()));
                }
                if self.eat("]") {
                    return Ok(Expr::ListLit(Vec::new()));
                }
                let first = self.expr()?;
                if self.eat(":") {
                    let mut entries = vec![(first, self.expr()?)];
                    while self.eat(",") {
                        let k = self.expr()?;
                        self.expect(":")?;
                        entries.push((k, self.expr()?));
                    }
                    self.expect("]")?;
                    return Ok(Expr::MapLit(entries));
                }
                let mut items = vec![first];
                while self.eat(",") {
                    items.push(self.expr()?);
                }
                self.expect("]")?;
                Ok(Expr::ListLit(items))
            }
            Some(Tok::Ident(name)) => {
                self.pos += 1;
                match name.as_str() {
                    "true" => Ok(Expr::Lit(Val::Bool(true))),
                    "false" => Ok(Expr::Lit(Val::Bool(false))),
                    "null" => Ok(Expr::Lit(Val::Null)),
                    "new" => {
                        let class = self.ident()?;
                        if ![
                            "ArrayList",
                            "HashMap",
                            "HashSet",
                            "LinkedHashSet",
                            "LinkedHashMap",
                        ]
                        .contains(&class.as_str())
                        {
                            return Err(format!("`new {class}` is not supported"));
                        }
                        self.skip_generics()?;
                        Ok(Expr::New(class, self.args()?))
                    }
                    _ if CLASSES.contains(&name.as_str()) && self.is_op(".") => {
                        let class = CLASSES.iter().find(|c| **c == name).copied().unwrap_or("");
                        Ok(Expr::Lit(Val::Class(class)))
                    }
                    _ => Ok(Expr::Var(name)),
                }
            }
            _ => Err(format!("unexpected {}", self.describe())),
        }
    }
}

fn check_lvalue(e: &Expr) -> PResult<()> {
    match e {
        Expr::Var(_) | Expr::Field(_, _, false) | Expr::Index(..) => Ok(()),
        _ => Err("the left side of an assignment must be a variable, field or element".into()),
    }
}

// ─── Execution ─────────────────────────────────────────────────────────────

/// A compiled update script.
#[derive(Debug, Clone)]
pub struct Script {
    body: Vec<Stmt>,
}

/// What a script did to one document.
#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    /// The document's `_source` after the script.
    pub source: Value,
    /// `ctx.op`: `index` (the default), `create` (an upsert), `noop`,
    /// `none` (as `noop`) or `delete`.
    pub op: String,
}

/// Compile `source`. An error names the construct the subset lacks.
pub fn compile(source: &str) -> Result<Script, String> {
    let mut p = Parser {
        toks: lex(source)?,
        pos: 0,
        depth: 0,
    };
    let mut body = Vec::new();
    while p.peek().is_some() {
        if p.eat(";") {
            continue;
        }
        body.push(p.statement()?);
    }
    Ok(Script { body })
}

/// An assignment target, its base and index already evaluated.
enum Place {
    Var(String),
    Field(Val, String),
    Index(Val, Val),
}

enum Flow {
    Normal,
    Break,
    Continue,
    Return,
}

struct Exec {
    scopes: Vec<HashMap<String, Val>>,
    steps: u64,
    containers: Containers,
}

type RResult<T> = Result<T, String>;

impl Script {
    /// Run the script on a document. `op` is the starting `ctx.op` (`index`
    /// for an update, `create` for a scripted upsert's insert).
    pub fn execute(&self, id: &str, source: &Value, params: &Value, op: &str) -> RResult<Outcome> {
        let mut exec = Exec {
            scopes: Vec::new(),
            steps: 0,
            containers: Containers::default(),
        };
        let source_val = exec.containers.import_json(source);
        let ctx = exec.containers.map(vec![
            ("_source".into(), source_val),
            ("op".into(), Val::Str(op.into())),
            ("_id".into(), Val::Str(id.into())),
        ]);
        let params_val = exec.containers.import_json(params);
        let mut globals = HashMap::new();
        globals.insert("ctx".to_string(), ctx.clone());
        globals.insert("params".to_string(), params_val);
        exec.scopes.push(globals);
        exec.block(&self.body)?;
        let Val::Map(ctx) = ctx else { unreachable!() };
        let outcome = {
            let ctx = ctx.borrow();
            let source = match map_get(&ctx, "_source") {
                Some(v @ Val::Map(_)) => to_json(&v)?,
                Some(other) => {
                    return Err(format!(
                        "ctx._source must stay a map, not a {}",
                        type_name(&other)
                    ))
                }
                None => return Err("ctx._source was removed".into()),
            };
            let op = match map_get(&ctx, "op") {
                Some(Val::Str(s)) => s.to_string(),
                _ => return Err("ctx.op must be a string".into()),
            };
            if !["index", "create", "noop", "none", "delete"].contains(&op.as_str()) {
                return Err(format!(
                    "ctx.op '{op}' is not one of index, noop, none, delete"
                ));
            }
            Outcome { source, op }
        };
        Ok(outcome)
    }
}

impl Exec {
    fn step(&mut self) -> RResult<()> {
        self.charge(1)
    }

    /// Charge `n` steps: work and allocation proportional to a collection's
    /// size count against the budget, so a script cannot grow memory or
    /// loop over large collections for free.
    fn charge(&mut self, n: u64) -> RResult<()> {
        self.steps = self.steps.saturating_add(n);
        if self.steps > STEP_BUDGET {
            return Err(format!(
                "the script exceeded its budget of {STEP_BUDGET} steps"
            ));
        }
        Ok(())
    }

    fn block(&mut self, stmts: &[Stmt]) -> RResult<Flow> {
        self.scopes.push(HashMap::new());
        let mut flow = Flow::Normal;
        for s in stmts {
            match self.stmt(s) {
                Ok(Flow::Normal) => {}
                Ok(other) => {
                    flow = other;
                    break;
                }
                Err(e) => {
                    self.scopes.pop();
                    return Err(e);
                }
            }
        }
        self.scopes.pop();
        Ok(flow)
    }

    fn lookup(&self, name: &str) -> RResult<Val> {
        self.scopes
            .iter()
            .rev()
            .find_map(|s| s.get(name).cloned())
            .ok_or_else(|| format!("variable `{name}` is not defined"))
    }

    fn truthy(&mut self, e: &Expr) -> RResult<bool> {
        match self.eval(e)? {
            Val::Bool(b) => Ok(b),
            other => Err(format!(
                "a condition must be a boolean, not a {}",
                type_name(&other)
            )),
        }
    }

    fn stmt(&mut self, s: &Stmt) -> RResult<Flow> {
        self.step()?;
        match s {
            Stmt::Expr(e) => {
                self.eval(e)?;
            }
            Stmt::Decl(ty, name, init) => {
                let v = match init {
                    Some(e) => self.eval(e)?,
                    None => Val::Null,
                };
                // `double n = 3` holds 3.0; `int i = 2.5` needs an explicit
                // cast in Painless.
                let v = match (ty.as_str(), &v) {
                    ("double" | "float" | "Double" | "Float", Val::Int(_)) => cast(ty, v)?,
                    ("int" | "long" | "short" | "byte" | "Integer" | "Long", Val::Float(_)) => {
                        return Err(format!(
                            "cannot assign a double to `{ty} {name}` without a cast"
                        ))
                    }
                    _ => v,
                };
                self.scopes
                    .last_mut()
                    .expect("a scope")
                    .insert(name.clone(), v);
            }
            Stmt::Assign(target, op, value) => {
                // The target's base and index are evaluated once, first.
                let place = self.place(target)?;
                let v = self.eval(value)?;
                let v = if *op == "=" {
                    v
                } else {
                    binary(&op[..1], &self.read(&place)?, &v)?
                };
                self.write(place, v)?;
            }
            Stmt::If(cond, then, otherwise) => {
                let branch = if self.truthy(cond)? { then } else { otherwise };
                return self.block(branch);
            }
            Stmt::ForEach(name, items, body) => {
                let items = match self.eval(items)? {
                    Val::List(l) => l.borrow().items.clone(),
                    Val::Map(m) => m
                        .borrow()
                        .iter()
                        .map(|(k, _)| Val::Str(k.as_str().into()))
                        .collect(),
                    other => return Err(format!("cannot iterate over a {}", type_name(&other))),
                };
                for item in items {
                    self.step()?;
                    self.scopes.push(HashMap::from([(name.clone(), item)]));
                    let flow = self.block(body);
                    self.scopes.pop();
                    match flow? {
                        Flow::Break => break,
                        Flow::Return => return Ok(Flow::Return),
                        Flow::Normal | Flow::Continue => {}
                    }
                }
            }
            Stmt::For(init, cond, step, body) => {
                self.scopes.push(HashMap::new());
                let result = self.run_for(init, cond.as_ref(), step, body);
                self.scopes.pop();
                return result;
            }
            Stmt::While(cond, body) => loop {
                self.step()?;
                if !self.truthy(cond)? {
                    break;
                }
                match self.block(body)? {
                    Flow::Break => break,
                    Flow::Return => return Ok(Flow::Return),
                    Flow::Normal | Flow::Continue => {}
                }
            },
            Stmt::Return => return Ok(Flow::Return),
            Stmt::Break => return Ok(Flow::Break),
            Stmt::Continue => return Ok(Flow::Continue),
        }
        Ok(Flow::Normal)
    }

    fn run_for(
        &mut self,
        init: &[Stmt],
        cond: Option<&Expr>,
        step: &[Stmt],
        body: &[Stmt],
    ) -> RResult<Flow> {
        for s in init {
            self.stmt(s)?;
        }
        loop {
            self.step()?;
            if let Some(c) = cond {
                if !self.truthy(c)? {
                    return Ok(Flow::Normal);
                }
            }
            match self.block(body)? {
                Flow::Break => return Ok(Flow::Normal),
                Flow::Return => return Ok(Flow::Return),
                Flow::Normal | Flow::Continue => {}
            }
            for s in step {
                self.stmt(s)?;
            }
        }
    }

    fn place(&mut self, target: &Expr) -> RResult<Place> {
        Ok(match target {
            Expr::Var(name) => Place::Var(name.clone()),
            Expr::Field(base, name, _) => Place::Field(self.eval(base)?, name.clone()),
            Expr::Index(base, index) => Place::Index(self.eval(base)?, self.eval(index)?),
            _ => return Err("not assignable".into()),
        })
    }

    fn read(&self, place: &Place) -> RResult<Val> {
        match place {
            Place::Var(name) => self.lookup(name),
            Place::Field(Val::Map(m), name) => Ok(map_get(&m.borrow(), name).unwrap_or(Val::Null)),
            Place::Field(other, name) => {
                Err(format!("cannot read `{name}` of a {}", type_name(other)))
            }
            Place::Index(Val::Map(m), index) => {
                Ok(map_get(&m.borrow(), &map_key(index)?).unwrap_or(Val::Null))
            }
            Place::Index(Val::List(l), index) => {
                let l = l.borrow();
                Ok(l.items[list_index(index, l.items.len())?].clone())
            }
            Place::Index(other, _) => Err(format!("cannot index a {}", type_name(other))),
        }
    }

    fn write(&mut self, place: Place, v: Val) -> RResult<()> {
        match place {
            Place::Var(name) => {
                for scope in self.scopes.iter_mut().rev() {
                    if let Some(slot) = scope.get_mut(&name) {
                        *slot = v;
                        return Ok(());
                    }
                }
                Err(format!("variable `{name}` is not defined"))
            }
            Place::Field(Val::Map(m), name) => {
                map_put(&mut m.borrow_mut(), name, v);
                Ok(())
            }
            Place::Field(Val::Null, name) => Err(format!("cannot set `{name}` on null")),
            Place::Field(other, name) => {
                Err(format!("cannot set `{name}` on a {}", type_name(&other)))
            }
            Place::Index(Val::Map(m), index) => {
                map_put(&mut m.borrow_mut(), map_key(&index)?, v);
                Ok(())
            }
            Place::Index(Val::List(l), index) => {
                let mut l = l.borrow_mut();
                let i = list_index(&index, l.items.len())?;
                l.items[i] = v;
                Ok(())
            }
            Place::Index(other, _) => Err(format!("cannot index a {}", type_name(&other))),
        }
    }

    fn call_lambda(&mut self, f: &Val, arg: Val) -> RResult<Val> {
        let Val::Lambda(l) = f else {
            return Err(format!("expected a lambda, not a {}", type_name(f)));
        };
        self.step()?;
        self.scopes.push(HashMap::from([(l.0.clone(), arg)]));
        let out = self.eval(&l.1);
        self.scopes.pop();
        out
    }

    fn predicate(&mut self, f: &Val, arg: Val) -> RResult<bool> {
        match self.call_lambda(f, arg)? {
            Val::Bool(b) => Ok(b),
            other => Err(format!(
                "a predicate must return a boolean, not a {}",
                type_name(&other)
            )),
        }
    }

    fn eval(&mut self, e: &Expr) -> RResult<Val> {
        Ok(match e {
            Expr::Lit(v) => v.clone(),
            Expr::Var(name) => self.lookup(name)?,
            Expr::Lambda(l) => Val::Lambda(l.clone()),
            Expr::Field(base, name, null_safe) => match self.eval(base)? {
                Val::Map(m) => map_get(&m.borrow(), name).unwrap_or(Val::Null),
                Val::Null if *null_safe => Val::Null,
                Val::Null => return Err(format!("cannot read `{name}` of null")),
                Val::List(l) if name == "length" => Val::Int(l.borrow().items.len() as i64),
                other => return Err(format!("a {} has no field `{name}`", type_name(&other))),
            },
            Expr::Index(base, index) => {
                let base = self.eval(base)?;
                let index = self.eval(index)?;
                match base {
                    Val::Map(m) => map_get(&m.borrow(), &map_key(&index)?).unwrap_or(Val::Null),
                    Val::List(l) => {
                        let l = l.borrow();
                        l.items[list_index(&index, l.items.len())?].clone()
                    }
                    Val::Null => return Err("cannot index null".into()),
                    other => return Err(format!("cannot index a {}", type_name(&other))),
                }
            }
            Expr::ListLit(items) => {
                let items = items.iter().map(|i| self.eval(i)).collect::<RResult<_>>()?;
                self.containers.list(items, false)
            }
            Expr::MapLit(entries) => {
                let mut out = Vec::new();
                for (k, v) in entries {
                    let k = map_key(&self.eval(k)?)?;
                    let v = self.eval(v)?;
                    map_put(&mut out, k, v);
                }
                self.containers.map(out)
            }
            Expr::New(class, args) => {
                let args = args
                    .iter()
                    .map(|a| self.eval(a))
                    .collect::<RResult<Vec<_>>>()?;
                self.charge(args.iter().map(size).sum())?;
                let set = class.ends_with("Set");
                match (class.as_str(), args.as_slice()) {
                    ("HashMap" | "LinkedHashMap", []) => self.containers.map(Vec::new()),
                    ("HashMap" | "LinkedHashMap", [Val::Map(m)]) => {
                        self.containers.map(m.borrow().clone())
                    }
                    (_, []) if !class.ends_with("Map") => self.containers.list(Vec::new(), set),
                    (_, [Val::List(l)]) if !class.ends_with("Map") => {
                        self.containers.list(l.borrow().items.clone(), set)
                    }
                    (_, [Val::Int(_)]) if !class.ends_with("Map") => {
                        self.containers.list(Vec::new(), set)
                    }
                    _ => return Err(format!("unsupported arguments to `new {class}`")),
                }
            }
            Expr::Unary(op, inner) => {
                let v = self.eval(inner)?;
                match (*op, v) {
                    ("!", Val::Bool(b)) => Val::Bool(!b),
                    ("-", Val::Int(i)) => Val::Int(i.checked_neg().ok_or("integer overflow")?),
                    ("-", Val::Float(f)) => Val::Float(-f),
                    ("+", v @ (Val::Int(_) | Val::Float(_))) => v,
                    (op, v) => return Err(format!("`{op}` does not apply to a {}", type_name(&v))),
                }
            }
            Expr::Binary("&&", a, b) => Val::Bool(self.truthy(a)? && self.truthy(b)?),
            Expr::Binary("||", a, b) => Val::Bool(self.truthy(a)? || self.truthy(b)?),
            Expr::Binary(op, a, b) => {
                let a = self.eval(a)?;
                let b = self.eval(b)?;
                let out = binary(op, &a, &b)?;
                self.charge(size(&a) + size(&b) + size(&out))?;
                out
            }
            Expr::Ternary(c, a, b) => {
                if self.truthy(c)? {
                    self.eval(a)?
                } else {
                    self.eval(b)?
                }
            }
            Expr::Cast(t, inner) => cast(t, self.eval(inner)?)?,
            Expr::Call(recv, name, args, null_safe) => {
                self.step()?;
                let recv = self.eval(recv)?;
                if matches!(recv, Val::Null) && *null_safe {
                    return Ok(Val::Null);
                }
                let args = args
                    .iter()
                    .map(|a| self.eval(a))
                    .collect::<RResult<Vec<_>>>()?;
                let constant =
                    matches!(name.as_str(), "size" | "isEmpty" | "get" | "set" | "length")
                        || (name == "add" && !matches!(&recv, Val::List(l) if l.borrow().set));
                let mut cost = args.iter().map(size).sum::<u64>();
                if !constant {
                    cost += size(&recv);
                }
                self.charge(cost)?;
                let out = self.call(recv, name, args)?;
                self.charge(size(&out))?;
                out
            }
        })
    }

    fn call(&mut self, recv: Val, name: &str, args: Vec<Val>) -> RResult<Val> {
        let unsupported = |recv: &Val| {
            Err(format!(
                "method `{name}` with {} argument(s) is not supported on a {}",
                args.len(),
                type_name(recv)
            ))
        };
        match (&recv, name, args.as_slice()) {
            (_, "equals", [other]) => return Ok(Val::Bool(equal(&recv, other))),
            (_, "toString", []) => return Ok(Val::Str(display(&recv).into())),
            _ => {}
        }
        Ok(match recv {
            Val::Null => return Err(format!("cannot call `{name}` on null")),
            Val::Class(class) => return static_call(class, name, &args),
            Val::Str(ref s) => string_method(s, name, &args, &mut self.containers)
                .unwrap_or_else(|| unsupported(&recv))?,
            Val::List(ref l) => {
                let is_set = l.borrow().set;
                match (name, args.as_slice()) {
                    ("add", [v]) => Val::Bool(l.borrow_mut().push(v.clone())),
                    ("add", [i, v]) if !is_set => {
                        let mut l = l.borrow_mut();
                        let len = l.items.len();
                        let i = list_index(i, len + 1)?;
                        l.items.insert(i, v.clone());
                        Val::Null
                    }
                    ("addAll", [Val::List(other)]) => {
                        let items = other.borrow().items.clone();
                        let mut l = l.borrow_mut();
                        let mut changed = false;
                        for i in items {
                            changed |= l.push(i);
                        }
                        Val::Bool(changed)
                    }
                    ("remove", [Val::Int(i)]) if !is_set => {
                        let mut l = l.borrow_mut();
                        let len = l.items.len();
                        l.items.remove(list_index(&Val::Int(*i), len)?)
                    }
                    ("remove", [v]) => {
                        let mut l = l.borrow_mut();
                        match l.items.iter().position(|i| equal(i, v)) {
                            Some(p) => {
                                l.items.remove(p);
                                Val::Bool(true)
                            }
                            None => Val::Bool(false),
                        }
                    }
                    ("removeAll", [Val::List(other)]) => {
                        let other = other.borrow().items.clone();
                        let mut l = l.borrow_mut();
                        let before = l.items.len();
                        l.items.retain(|i| !other.iter().any(|o| equal(i, o)));
                        Val::Bool(l.items.len() != before)
                    }
                    ("removeIf", [f]) => {
                        let items = l.borrow().items.clone();
                        let mut keep = Vec::with_capacity(items.len());
                        for i in items {
                            if !self.predicate(f, i.clone())? {
                                keep.push(i);
                            }
                        }
                        let mut l = l.borrow_mut();
                        let changed = keep.len() != l.items.len();
                        l.items = keep;
                        Val::Bool(changed)
                    }
                    ("contains", [v]) => Val::Bool(l.borrow().items.iter().any(|i| equal(i, v))),
                    ("containsAll", [Val::List(other)]) => {
                        let other = other.borrow().items.clone();
                        let l = l.borrow();
                        Val::Bool(other.iter().all(|o| l.items.iter().any(|i| equal(i, o))))
                    }
                    ("indexOf", [v]) => Val::Int(
                        l.borrow()
                            .items
                            .iter()
                            .position(|i| equal(i, v))
                            .map_or(-1, |p| p as i64),
                    ),
                    ("size", []) | ("count", []) => Val::Int(l.borrow().items.len() as i64),
                    ("isEmpty", []) => Val::Bool(l.borrow().items.is_empty()),
                    ("get", [i]) if !is_set => {
                        let l = l.borrow();
                        l.items[list_index(i, l.items.len())?].clone()
                    }
                    ("set", [i, v]) if !is_set => {
                        let mut l = l.borrow_mut();
                        let len = l.items.len();
                        let i = list_index(i, len)?;
                        std::mem::replace(&mut l.items[i], v.clone())
                    }
                    ("clear", []) => {
                        l.borrow_mut().items.clear();
                        Val::Null
                    }
                    ("sort", [Val::Null]) | ("sort", []) => {
                        let mut l = l.borrow_mut();
                        let mut err = None;
                        l.items.sort_by(|a, b| {
                            compare(a, b).unwrap_or_else(|e| {
                                err = Some(e);
                                std::cmp::Ordering::Equal
                            })
                        });
                        if let Some(e) = err {
                            return Err(e);
                        }
                        Val::Null
                    }
                    // Streams are evaluated eagerly as lists.
                    ("stream", []) => self.containers.list(l.borrow().items.clone(), false),
                    ("distinct", []) => self.containers.list(l.borrow().items.clone(), true),
                    ("filter", [f]) => {
                        let items = l.borrow().items.clone();
                        let mut out = Vec::new();
                        for i in items {
                            if self.predicate(f, i.clone())? {
                                out.push(i);
                            }
                        }
                        self.containers.list(out, false)
                    }
                    ("map", [f]) => {
                        let items = l.borrow().items.clone();
                        let out = items
                            .into_iter()
                            .map(|i| self.call_lambda(f, i))
                            .collect::<RResult<_>>()?;
                        self.containers.list(out, false)
                    }
                    ("anyMatch" | "allMatch" | "noneMatch", [f]) => {
                        let items = l.borrow().items.clone();
                        let mut any = false;
                        let mut all = true;
                        for i in items {
                            let hit = self.predicate(f, i)?;
                            any |= hit;
                            all &= hit;
                        }
                        Val::Bool(match name {
                            "anyMatch" => any,
                            "allMatch" => all,
                            _ => !any,
                        })
                    }
                    ("collect", [Val::Str(kind)]) => self
                        .containers
                        .list(l.borrow().items.clone(), kind.as_ref() == "set"),
                    ("toList", []) => self.containers.list(l.borrow().items.clone(), false),
                    ("join", [Val::Str(sep)]) => Val::Str(
                        l.borrow()
                            .items
                            .iter()
                            .map(display)
                            .collect::<Vec<_>>()
                            .join(sep)
                            .into(),
                    ),
                    _ => return unsupported(&recv),
                }
            }
            Val::Map(ref m) => match (name, args.as_slice()) {
                ("containsKey", [k]) => Val::Bool(map_get(&m.borrow(), &map_key(k)?).is_some()),
                ("get", [k]) => map_get(&m.borrow(), &map_key(k)?).unwrap_or(Val::Null),
                ("getOrDefault", [k, d]) => {
                    map_get(&m.borrow(), &map_key(k)?).unwrap_or_else(|| d.clone())
                }
                ("put", [k, v]) => map_put(&mut m.borrow_mut(), map_key(k)?, v.clone()),
                ("putIfAbsent", [k, v]) => {
                    let k = map_key(k)?;
                    let existing = map_get(&m.borrow(), &k);
                    match existing {
                        Some(e) if !matches!(e, Val::Null) => e,
                        _ => map_put(&mut m.borrow_mut(), k, v.clone()),
                    }
                }
                ("putAll", [Val::Map(other)]) => {
                    let other = other.borrow().clone();
                    let mut m = m.borrow_mut();
                    for (k, v) in other {
                        map_put(&mut m, k, v);
                    }
                    Val::Null
                }
                ("remove", [k]) => {
                    let k = map_key(k)?;
                    let mut m = m.borrow_mut();
                    match m.iter().position(|(key, _)| *key == k) {
                        Some(p) => m.remove(p).1,
                        None => Val::Null,
                    }
                }
                ("keySet", []) => self.containers.list(
                    m.borrow()
                        .iter()
                        .map(|(k, _)| Val::Str(k.as_str().into()))
                        .collect(),
                    true,
                ),
                ("values", []) => self
                    .containers
                    .list(m.borrow().iter().map(|(_, v)| v.clone()).collect(), false),
                ("size", []) => Val::Int(m.borrow().len() as i64),
                ("isEmpty", []) => Val::Bool(m.borrow().is_empty()),
                ("clear", []) => {
                    m.borrow_mut().clear();
                    Val::Null
                }
                _ => return unsupported(&recv),
            },
            _ => return unsupported(&recv),
        })
    }
}

/// The step cost of handling a value: a collection's length, a string's
/// length in 16-byte units.
fn size(v: &Val) -> u64 {
    match v {
        Val::List(l) => l.borrow().items.len() as u64,
        Val::Map(m) => m.borrow().len() as u64,
        Val::Str(s) => s.len() as u64 / 16,
        _ => 0,
    }
}

fn list_index(i: &Val, len: usize) -> RResult<usize> {
    match i {
        Val::Int(i) if *i >= 0 && (*i as usize) < len => Ok(*i as usize),
        Val::Int(i) => Err(format!("index {i} is out of bounds for length {len}")),
        other => Err(format!(
            "a list index must be an int, not a {}",
            type_name(other)
        )),
    }
}

fn string_method(
    s: &str,
    name: &str,
    args: &[Val],
    containers: &mut Containers,
) -> Option<RResult<Val>> {
    let chars: Vec<char> = s.chars().collect();
    let substring = |from: i64, to: i64| -> RResult<Val> {
        if from < 0 || to < from || to as usize > chars.len() {
            return Err(format!(
                "substring({from}, {to}) is out of bounds for length {}",
                chars.len()
            ));
        }
        Ok(Val::Str(
            chars[from as usize..to as usize]
                .iter()
                .collect::<String>()
                .into(),
        ))
    };
    let char_index = |needle: &str, last: bool| -> i64 {
        let found = if last {
            s.rfind(needle)
        } else {
            s.find(needle)
        };
        found.map_or(-1, |b| s[..b].chars().count() as i64)
    };
    Some(match (name, args) {
        ("length", []) => Ok(Val::Int(chars.len() as i64)),
        ("isEmpty", []) => Ok(Val::Bool(s.is_empty())),
        ("substring", [Val::Int(a)]) => substring(*a, chars.len() as i64),
        ("substring", [Val::Int(a), Val::Int(b)]) => substring(*a, *b),
        ("replace", [Val::Str(a), Val::Str(b)]) => Ok(Val::Str(s.replace(&**a, b).into())),
        ("startsWith", [Val::Str(p)]) => Ok(Val::Bool(s.starts_with(&**p))),
        ("endsWith", [Val::Str(p)]) => Ok(Val::Bool(s.ends_with(&**p))),
        ("contains", [Val::Str(p)]) => Ok(Val::Bool(s.contains(&**p))),
        ("indexOf", [Val::Str(p)]) => Ok(Val::Int(char_index(p, false))),
        ("lastIndexOf", [Val::Str(p)]) => Ok(Val::Int(char_index(p, true))),
        ("toLowerCase", []) => Ok(Val::Str(s.to_lowercase().into())),
        ("toUpperCase", []) => Ok(Val::Str(s.to_uppercase().into())),
        ("trim", []) => Ok(Val::Str(s.trim().into())),
        ("equalsIgnoreCase", [Val::Str(o)]) => Ok(Val::Bool(s.to_lowercase() == o.to_lowercase())),
        ("concat", [Val::Str(o)]) => Ok(Val::Str(format!("{s}{o}").into())),
        ("charAt", [Val::Int(i)]) => substring(*i, i.saturating_add(1)),
        ("splitOnToken", [Val::Str(t)]) if !t.is_empty() => {
            Ok(containers.list(s.split(&**t).map(|p| Val::Str(p.into())).collect(), false))
        }
        _ => return None,
    })
}

fn static_call(class: &str, name: &str, args: &[Val]) -> RResult<Val> {
    Ok(match (class, name, args) {
        ("Collectors", "toList", []) => Val::Str("list".into()),
        ("Collectors", "toSet", []) => Val::Str("set".into()),
        ("Math", "max" | "min", [a, b]) => {
            let less = compare(a, b)? == std::cmp::Ordering::Less;
            if (name == "max") == less {
                b.clone()
            } else {
                a.clone()
            }
        }
        ("Math", "abs", [Val::Int(i)]) => Val::Int(i.checked_abs().ok_or("integer overflow")?),
        ("Math", "abs", [Val::Float(f)]) => Val::Float(f.abs()),
        ("Math", "floor", [v]) => Val::Float(as_f64(v).ok_or("Math.floor needs a number")?.floor()),
        ("Math", "ceil", [v]) => Val::Float(as_f64(v).ok_or("Math.ceil needs a number")?.ceil()),
        ("Math", "round", [v]) => {
            Val::Int(as_f64(v).ok_or("Math.round needs a number")?.round() as i64)
        }
        ("Integer" | "Long", "parseInt" | "parseLong" | "valueOf", [Val::Str(s)]) => Val::Int(
            s.trim()
                .parse()
                .map_err(|_| format!("'{s}' is not an integer"))?,
        ),
        ("Double", "parseDouble" | "valueOf", [Val::Str(s)]) => Val::Float(
            s.trim()
                .parse()
                .map_err(|_| format!("'{s}' is not a number"))?,
        ),
        ("String", "valueOf", [v]) => Val::Str(display(v).into()),
        ("String", "join", [Val::Str(sep), Val::List(l)]) => Val::Str(
            l.borrow()
                .items
                .iter()
                .map(display)
                .collect::<Vec<_>>()
                .join(sep)
                .into(),
        ),
        ("Objects", "equals", [a, b]) => Val::Bool(equal(a, b)),
        ("Objects", "isNull", [a]) => Val::Bool(matches!(a, Val::Null)),
        ("Objects", "nonNull", [a]) => Val::Bool(!matches!(a, Val::Null)),
        _ => {
            return Err(format!(
                "`{class}.{name}` with {} argument(s) is not supported",
                args.len()
            ))
        }
    })
}

fn cast(t: &str, v: Val) -> RResult<Val> {
    Ok(match (t, &v) {
        ("int" | "long" | "short" | "byte" | "Integer" | "Long", Val::Int(_)) => v,
        ("int" | "long" | "short" | "byte" | "Integer" | "Long", Val::Float(f)) => {
            Val::Int(f.trunc() as i64)
        }
        ("double" | "float" | "Double" | "Float" | "Number", Val::Int(i)) => Val::Float(*i as f64),
        ("double" | "float" | "Double" | "Float" | "Number", Val::Float(_)) => v,
        ("String", Val::Str(_) | Val::Null) => v,
        ("def" | "var" | "Object", _) => v,
        ("List" | "ArrayList" | "Collection", Val::List(_) | Val::Null) => v,
        ("Map" | "HashMap", Val::Map(_) | Val::Null) => v,
        ("boolean" | "Boolean", Val::Bool(_)) => v,
        _ => return Err(format!("cannot cast a {} to {t}", type_name(&v))),
    })
}

fn compare(a: &Val, b: &Val) -> RResult<std::cmp::Ordering> {
    match (a, b) {
        (Val::Int(x), Val::Int(y)) => Ok(x.cmp(y)),
        (Val::Str(x), Val::Str(y)) => Ok(x.cmp(y)),
        _ => match (as_f64(a), as_f64(b)) {
            (Some(x), Some(y)) => x
                .partial_cmp(&y)
                .ok_or_else(|| "cannot compare NaN".to_string()),
            _ => Err(format!(
                "cannot compare a {} with a {}",
                type_name(a),
                type_name(b)
            )),
        },
    }
}

fn binary(op: &str, a: &Val, b: &Val) -> RResult<Val> {
    use std::cmp::Ordering::*;
    Ok(match op {
        "==" => Val::Bool(equal(a, b)),
        "!=" => Val::Bool(!equal(a, b)),
        "<" | "<=" | ">" | ">=" => {
            if matches!(a, Val::Str(_)) || matches!(b, Val::Str(_)) {
                return Err(format!("`{op}` does not apply to strings; use compareTo"));
            }
            let o = compare(a, b)?;
            Val::Bool(match op {
                "<" => o == Less,
                "<=" => o != Greater,
                ">" => o == Greater,
                _ => o != Less,
            })
        }
        "+" if matches!(a, Val::Str(_)) || matches!(b, Val::Str(_)) => {
            Val::Str(format!("{}{}", display(a), display(b)).into())
        }
        "+" | "-" | "*" | "/" | "%" => match (a, b) {
            (Val::Int(x), Val::Int(y)) => Val::Int(
                match op {
                    "+" => x.checked_add(*y),
                    "-" => x.checked_sub(*y),
                    "*" => x.checked_mul(*y),
                    "/" if *y == 0 => return Err("division by zero".into()),
                    "/" => x.checked_div(*y),
                    _ if *y == 0 => return Err("division by zero".into()),
                    _ => x.checked_rem(*y),
                }
                .ok_or("integer overflow")?,
            ),
            _ => match (as_f64(a), as_f64(b)) {
                (Some(x), Some(y)) => Val::Float(match op {
                    "+" => x + y,
                    "-" => x - y,
                    "*" => x * y,
                    "/" => x / y,
                    _ => x % y,
                }),
                _ => {
                    return Err(format!(
                        "`{op}` does not apply to a {} and a {}",
                        type_name(a),
                        type_name(b)
                    ))
                }
            },
        },
        _ => return Err(format!("operator `{op}` is not supported")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn run(src: &str, source: Value, params: Value) -> RResult<Outcome> {
        compile(src)?.execute("d1", &source, &params, "index")
    }

    #[test]
    fn array_add_remove_dedupe() {
        let out = run(
            "if (!ctx._source.tags.contains(params.t)) { ctx._source.tags.add(params.t) }
             ctx._source.tags.removeIf(x -> x == 'old');
             ctx._source.dups = ctx._source.dups.stream().distinct().collect(Collectors.toList());",
            json!({"tags": ["a", "old"], "dups": [1, 2, 1, 3, 2]}),
            json!({"t": "b"}),
        )
        .unwrap();
        assert_eq!(out.source, json!({"tags": ["a", "b"], "dups": [1, 2, 3]}));
        assert_eq!(out.op, "index");
    }

    #[test]
    fn shared_references_like_painless() {
        let out = run(
            "def t = ctx._source.tags; if (t == null) { t = new ArrayList(); ctx._source.tags = t; } t.add('x');",
            json!({}),
            json!({}),
        )
        .unwrap();
        assert_eq!(out.source, json!({"tags": ["x"]}));
    }

    #[test]
    fn conditional_noop() {
        let src =
            "if (ctx._source.n >= params.max) { ctx.op = 'noop' } else { ctx._source.n += 1 }";
        let out = run(src, json!({"n": 5}), json!({"max": 5})).unwrap();
        assert_eq!(out.op, "noop");
        let out = run(src, json!({"n": 1}), json!({"max": 5})).unwrap();
        assert_eq!((out.op.as_str(), out.source), ("index", json!({"n": 2})));
    }

    #[test]
    fn string_methods() {
        let out = run(
            "String p = ctx._source.path; if (p.startsWith('/old/')) { ctx._source.path = '/new/' + p.substring(5).replace('_', '-'); }",
            json!({"path": "/old/a_b"}),
            json!({}),
        )
        .unwrap();
        assert_eq!(out.source, json!({"path": "/new/a-b"}));
    }

    #[test]
    fn merge_objects_from_params() {
        let out = run(
            "for (def c : params.contacts) {
               boolean found = false;
               for (def e : ctx._source.contacts) { if (e.id == c.id) { e.putAll(c); found = true; } }
               if (!found) { ctx._source.contacts.add(c); }
             }",
            json!({"contacts": [{"id": 1, "name": "a"}]}),
            json!({"contacts": [{"id": 1, "role": "x"}, {"id": 2, "name": "b"}]}),
        )
        .unwrap();
        assert_eq!(
            out.source,
            json!({"contacts": [{"id": 1, "name": "a", "role": "x"}, {"id": 2, "name": "b"}]})
        );
    }

    #[test]
    fn parameter_map_lookup_and_remove() {
        let out = run(
            "String _did = ctx._source.documentId; if (params.m.containsKey(_did)) { ctx._source.p = params.m[_did]; } ctx._source.remove('tmp');",
            json!({"documentId": "f1", "tmp": 1}),
            json!({"m": {"f1": "2026"}}),
        )
        .unwrap();
        assert_eq!(out.source, json!({"documentId": "f1", "p": "2026"}));
    }

    #[test]
    fn unsupported_constructs_are_named_at_compile_time() {
        for (src, needle) in [
            ("ctx._source.x = ctx._source.y.getClass()", "getClass"),
            ("new java.io.File('x')", "new java"),
            ("try { } catch (Exception e) { }", "try"),
            ("ctx._source.a instanceof String", "instanceof"),
            ("System.exit(0)", "exit"),
        ] {
            let err = compile(src).map(|_| ()).unwrap_err();
            assert!(err.contains(needle), "{src}: {err}");
        }
    }

    #[test]
    fn runtime_errors_and_budget() {
        assert!(run("ctx._source.a.b = 1", json!({}), json!({}))
            .unwrap_err()
            .contains("null"));
        assert!(run("while (true) { }", json!({}), json!({}))
            .unwrap_err()
            .contains("budget"));
        assert!(run("ctx.op = 'bogus'", json!({}), json!({})).is_err());
        assert!(run("ctx._source.n = 1 / 0", json!({}), json!({})).is_err());
    }
    #[test]
    fn a_list_that_contains_itself_is_an_error() {
        let err = run(
            "def a = []; a.add(a); ctx._source.x = a",
            json!({}),
            json!({}),
        )
        .unwrap_err();
        assert!(err.contains("nested deeper"), "{err}");
        assert!(run(
            "def a = []; a.add(a); ctx._source.y = (a == a) + a.toString()",
            json!({}),
            json!({})
        )
        .is_ok());
    }

    #[test]
    fn deep_nesting_is_refused_at_compile_time() {
        for src in [
            "(".repeat(10_000),
            "!".repeat(10_000) + "true",
            "if (true) ".repeat(10_000) + "ctx.op = 'noop'",
        ] {
            let err = compile(&src).map(|_| ()).unwrap_err();
            assert!(err.contains("nests deeper"), "{err}");
        }
    }
    #[test]
    fn growing_collections_and_strings_exhaust_the_budget() {
        for src in [
            "def a = [1]; for (int i = 0; i < 64; i++) { a.addAll(a) }",
            "String s = 'x'; for (int i = 0; i < 64; i++) { s = s + s }",
            "def a = []; for (int i = 0; i < 2000; i++) { a.add(i) } for (int i = 0; i < 2000; i++) { a.contains(-1) }",
        ] {
            let err = run(src, json!({}), json!({})).unwrap_err();
            assert!(err.contains("budget"), "{src}: {err}");
        }
    }
    #[test]
    fn a_double_declaration_holds_a_double() {
        let out = run("double n = 3; ctx._source.x = n / 2", json!({}), json!({})).unwrap();
        assert_eq!(out.source, json!({"x": 1.5}));
    }
    #[test]
    fn a_compound_assignment_evaluates_its_index_once() {
        let out = run(
            "def q = [0, 1]; def l = [10, 20]; l[q.remove(0)] += 1; ctx._source.l = l; ctx._source.q = q",
            json!({}),
            json!({}),
        )
        .unwrap();
        assert_eq!(out.source, json!({"l": [11, 20], "q": [1]}));
    }
    #[test]
    fn an_int_declaration_refuses_a_double() {
        let err = run("int n = 2.5; ctx._source.x = n", json!({}), json!({})).unwrap_err();
        assert!(err.contains("without a cast"), "{err}");
        let out = run("int n = (int) 2.5; ctx._source.x = n", json!({}), json!({})).unwrap();
        assert_eq!(out.source, json!({"x": 2}));
    }
    #[test]
    fn a_deep_stored_source_round_trips() {
        let mut deep = json!(1);
        for _ in 0..120 {
            deep = json!({ "a": deep });
        }
        let out = run(
            "ctx._source.n = 1",
            json!({ "deep": deep.clone() }),
            json!({}),
        )
        .unwrap();
        assert_eq!(out.source, json!({ "deep": deep, "n": 1 }));
    }

    #[test]
    fn cyclic_containers_are_freed_on_drop() {
        let weak_list;
        let weak_map;
        {
            let mut containers = Containers::default();
            let Val::List(a) = containers.list(Vec::new(), false) else {
                unreachable!()
            };
            a.borrow_mut().push(Val::List(Rc::clone(&a)));
            weak_list = Rc::downgrade(&a);

            let Val::Map(m) = containers.map(Vec::new()) else {
                unreachable!()
            };
            m.borrow_mut()
                .push(("self".into(), Val::Map(Rc::clone(&m))));
            weak_map = Rc::downgrade(&m);
        }
        assert!(weak_list.upgrade().is_none());
        assert!(weak_map.upgrade().is_none());

        // End-to-end through Script::execute (both local cycle and ctx._source cycle).
        let out = run(
            "def a = []; a.add(a); ctx._source.ok = true",
            json!({}),
            json!({}),
        )
        .unwrap();
        assert_eq!(out.source, json!({"ok": true}));
        let err = run(
            "def m = [:]; m.put('self', m); ctx._source.m = m",
            json!({}),
            json!({}),
        )
        .unwrap_err();
        assert!(err.contains("nested deeper"), "{err}");
    }
}
