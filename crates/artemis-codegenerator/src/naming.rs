//! GraphQL names to idiomatic Rust identifiers.
//!
//! | GraphQL | Rust | Function |
//! |---|---|---|
//! | `ProductVariant`, `user_profile`, `HTTPStatus` (types) | `ProductVariant`, `UserProfile`, `HttpStatus` | [`pascal_case`] |
//! | `IN_STOCK` (enum values) | `InStock` | [`pascal_case`] |
//! | `updatedAt`, `domain0List` (fields, arguments) | `updated_at`, `domain0_list` | [`snake_case`] |
//!
//! Identifiers that are Rust keywords are escaped ([`rust_field_ident`],
//! [`rust_type_ident`]), and a [`Namer`] gives names that collide after
//! conversion distinct, deterministic suffixes.

use std::fmt::Write as _;

use crate::arena::{StrArena, Sym};
use crate::hash::SymSet;

/// Keywords that cannot be raw identifiers; they get a trailing `_`.
const NOT_RAW: &[&str] = &["self", "Self", "super", "crate"];

/// Is `word` a Rust keyword?
///
/// ```
/// assert!(artemis_codegenerator::naming::is_keyword("type"));
/// assert!(!artemis_codegenerator::naming::is_keyword("kind"));
/// ```
pub fn is_keyword(word: &str) -> bool {
    matches!(
        word,
        "abstract"
            | "as"
            | "async"
            | "await"
            | "become"
            | "box"
            | "break"
            | "const"
            | "continue"
            | "crate"
            | "do"
            | "dyn"
            | "else"
            | "enum"
            | "extern"
            | "false"
            | "final"
            | "fn"
            | "for"
            | "gen"
            | "if"
            | "impl"
            | "in"
            | "let"
            | "loop"
            | "macro"
            | "match"
            | "mod"
            | "move"
            | "mut"
            | "override"
            | "priv"
            | "pub"
            | "ref"
            | "return"
            | "self"
            | "Self"
            | "static"
            | "struct"
            | "super"
            | "trait"
            | "true"
            | "try"
            | "type"
            | "typeof"
            | "unsafe"
            | "unsized"
            | "use"
            | "virtual"
            | "where"
            | "while"
            | "yield"
    )
}

/// Call `emit` for each word of `name` without intermediate allocations:
/// splits at underscores, at a lower-case letter or digit followed by an
/// upper-case letter, and before the last capital of an acronym followed
/// by a lower-case letter (`HTTPStatus` → `HTTP`, `Status`).
fn for_each_word(name: &str, mut emit: impl FnMut(&str)) {
    let rest = name.trim_start_matches('_');
    if rest.is_ascii() {
        let bytes = rest.as_bytes();
        let mut start = 0;
        let mut i = 0;
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'_' {
                if start < i {
                    emit(&rest[start..i]);
                }
                i += 1;
                start = i;
                continue;
            }
            if b.is_ascii_uppercase() && start < i {
                let prev = bytes[i - 1];
                let next_lower = bytes.get(i + 1).is_some_and(u8::is_ascii_lowercase);
                if prev.is_ascii_lowercase()
                    || prev.is_ascii_digit()
                    || (prev.is_ascii_uppercase() && next_lower)
                {
                    emit(&rest[start..i]);
                    start = i;
                }
            }
            i += 1;
        }
        if start < bytes.len() {
            emit(&rest[start..]);
        }
        return;
    }
    let chars: Vec<(usize, char)> = rest.char_indices().collect();
    let mut start = 0;
    for (idx, &(byte_pos, c)) in chars.iter().enumerate() {
        if c == '_' {
            if start < byte_pos {
                emit(&rest[start..byte_pos]);
            }
            start = byte_pos + c.len_utf8();
            continue;
        }
        if c.is_uppercase() && start < byte_pos {
            let prev = chars[idx - 1].1;
            let next_lower = chars.get(idx + 1).is_some_and(|&(_, n)| n.is_lowercase());
            if prev.is_lowercase() || prev.is_ascii_digit() || (prev.is_uppercase() && next_lower) {
                emit(&rest[start..byte_pos]);
                start = byte_pos;
            }
        }
    }
    if start < rest.len() {
        emit(&rest[start..]);
    }
}

/// Write `pascal_case(name)` into `out` (appending to `out`).
pub(crate) fn push_pascal_case(name: &str, out: &mut String) {
    let bytes = name.as_bytes();
    // Fast path: non-empty ASCII alphanumeric starting with an uppercase letter
    // with no consecutive uppercase letters (e.g. `Product`, `Domain123Entity`)
    // is already in exact `PascalCase`.
    if let Some(&first) = bytes.first()
        && first.is_ascii_uppercase()
        && bytes[1..].iter().all(u8::is_ascii_alphanumeric)
        && !bytes
            .windows(2)
            .any(|w| w[0].is_ascii_uppercase() && w[1].is_ascii_uppercase())
    {
        out.push_str(name);
        return;
    }
    let start = out.len();
    out.reserve(name.len());
    for_each_word(name, |word| {
        if word.is_ascii() {
            let bytes = word.as_bytes();
            if let Some((&first, tail)) = bytes.split_first() {
                out.push(first.to_ascii_uppercase() as char);
                for &b in tail {
                    out.push(b.to_ascii_lowercase() as char);
                }
            }
        } else {
            let mut chars = word.chars();
            if let Some(first) = chars.next() {
                out.extend(first.to_uppercase());
                out.extend(chars.flat_map(char::to_lowercase));
            }
        }
    });
    if out.len() == start {
        out.push_str("Value");
    } else if out.as_bytes()[start].is_ascii_digit() {
        out.insert(start, 'N');
    }
}

/// `PascalCase` for types and enum variants.
///
/// ```
/// use artemis_codegenerator::naming::pascal_case;
/// assert_eq!(pascal_case("Product"), "Product");
/// assert_eq!(pascal_case("user_profile"), "UserProfile");
/// assert_eq!(pascal_case("IN_STOCK"), "InStock");
/// assert_eq!(pascal_case("HTTPStatus"), "HttpStatus");
/// assert_eq!(pascal_case("Domain0Entity"), "Domain0Entity");
/// ```
pub fn pascal_case(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    push_pascal_case(name, &mut out);
    out
}

/// Write `snake_case(name)` into `out` (appending to `out`).
pub(crate) fn push_snake_case(name: &str, out: &mut String) {
    let bytes = name.as_bytes();
    // Fast path: non-empty single-word lowercase ASCII identifier (e.g. `id`,
    // `name`, `price`, `field0`) is already in exact `snake_case`.
    if let Some(&first) = bytes.first()
        && first.is_ascii_lowercase()
        && bytes[1..]
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit())
    {
        out.push_str(name);
        return;
    }
    let start = out.len();
    out.reserve(name.len() + 4);
    for_each_word(name, |word| {
        if out.len() > start {
            out.push('_');
        }
        if word.is_ascii() {
            for &b in word.as_bytes() {
                out.push(b.to_ascii_lowercase() as char);
            }
        } else {
            out.extend(word.chars().flat_map(char::to_lowercase));
        }
    });
    if out.len() == start {
        out.push_str("value");
    } else if out.as_bytes()[start].is_ascii_digit() {
        out.insert(start, '_');
    }
}

/// `snake_case` for fields, arguments and methods. Leading underscores are
/// dropped (`_internal` becomes `internal`): in Rust they mark an unused
/// binding, and a [`Namer`] keeps the result distinct from an `internal`
/// field.
///
/// ```
/// use artemis_codegenerator::naming::snake_case;
/// assert_eq!(snake_case("updatedAt"), "updated_at");
/// assert_eq!(snake_case("domain0List"), "domain0_list");
/// assert_eq!(snake_case("HTTPStatus"), "http_status");
/// assert_eq!(snake_case("_internal"), "internal");
/// ```
pub fn snake_case(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 4);
    push_snake_case(name, &mut out);
    out
}

/// Escape `buf` in place as a field, argument or method identifier.
pub(crate) fn escape_field_ident_in_place(buf: &mut String) {
    if NOT_RAW.contains(&buf.as_str()) {
        buf.push('_');
    } else if is_keyword(buf.as_str()) {
        buf.insert_str(0, "r#");
    }
}

/// Escape `buf` in place as a type or variant identifier.
pub(crate) fn escape_type_ident_in_place(buf: &mut String) {
    if NOT_RAW.contains(&buf.as_str()) || is_keyword(buf.as_str()) {
        buf.push('_');
    }
}

/// A snake-case name as a usable field, argument or method identifier:
/// keywords become raw identifiers (`r#type`), and the keywords that
/// cannot be raw get a trailing underscore (`self_`).
///
/// ```
/// use artemis_codegenerator::naming::rust_field_ident;
/// assert_eq!(rust_field_ident("type"), "r#type");
/// assert_eq!(rust_field_ident("self"), "self_");
/// assert_eq!(rust_field_ident("name"), "name");
/// ```
pub fn rust_field_ident(snake: &str) -> String {
    if NOT_RAW.contains(&snake) {
        format!("{snake}_")
    } else if is_keyword(snake) {
        format!("r#{snake}")
    } else {
        snake.to_owned()
    }
}

/// A Pascal-case name as a usable type or variant identifier (`Self` is
/// the only keyword in Pascal case; it becomes `Self_`).
///
/// ```
/// use artemis_codegenerator::naming::rust_type_ident;
/// assert_eq!(rust_type_ident("Self"), "Self_");
/// assert_eq!(rust_type_ident("Product"), "Product");
/// ```
pub fn rust_type_ident(pascal: &str) -> String {
    if NOT_RAW.contains(&pascal) || is_keyword(pascal) {
        format!("{pascal}_")
    } else {
        pascal.to_owned()
    }
}

/// Hands out unique names within one namespace (a module's types, a
/// struct's fields, an enum's variants): a name already taken gets the
/// first free numeric suffix (`Product2`, `name_2`). Deterministic for a
/// deterministic claim order.
///
/// ```
/// use artemis_codegenerator::naming::Namer;
/// let mut types = Namer::pascal();
/// assert_eq!(types.claim("UserProfile"), "UserProfile");
/// assert_eq!(types.claim("UserProfile"), "UserProfile2");
/// let mut fields = Namer::snake();
/// assert_eq!(fields.claim("foo_bar"), "foo_bar");
/// assert_eq!(fields.claim("foo_bar"), "foo_bar_2");
/// ```
#[derive(Debug, Clone)]
pub struct Namer {
    arena: StrArena,
    taken: SymSet,
    separator: &'static str,
}

impl Namer {
    /// A namer for `PascalCase` names (suffix `2`, `3`, ...).
    ///
    /// ```
    /// let mut types = artemis_codegenerator::naming::Namer::pascal();
    /// assert_eq!(types.claim("Product"), "Product");
    /// assert_eq!(types.claim("Product"), "Product2");
    /// ```
    pub fn pascal() -> Self {
        Self {
            arena: StrArena::default(),
            taken: SymSet::default(),
            separator: "",
        }
    }

    /// A namer for `snake_case` names (suffix `_2`, `_3`, ...).
    ///
    /// ```
    /// let mut fields = artemis_codegenerator::naming::Namer::snake();
    /// assert_eq!(fields.claim("name"), "name");
    /// assert_eq!(fields.claim("name"), "name_2");
    /// ```
    pub fn snake() -> Self {
        Self {
            arena: StrArena::default(),
            taken: SymSet::default(),
            separator: "_",
        }
    }

    pub(crate) fn pascal_with_capacity(cap: usize) -> Self {
        Self {
            arena: StrArena::with_capacity(cap.saturating_mul(20)),
            taken: SymSet::with_capacity(cap),
            separator: "",
        }
    }

    pub(crate) fn snake_with_capacity(cap: usize) -> Self {
        Self {
            arena: StrArena::with_capacity(cap.saturating_mul(24)),
            taken: SymSet::with_capacity(cap),
            separator: "_",
        }
    }

    /// Reserve `name` without returning it (for names the generated code
    /// uses itself).
    ///
    /// ```
    /// let mut types = artemis_codegenerator::naming::Namer::pascal();
    /// types.reserve("Resolvers");
    /// assert_eq!(types.claim("Resolvers"), "Resolvers2");
    /// ```
    pub fn reserve(&mut self, name: &str) {
        self.taken.insert_str(strip_raw(name), &mut self.arena);
    }

    /// Is `name` taken?
    ///
    /// ```
    /// let mut fields = artemis_codegenerator::naming::Namer::snake();
    /// fields.claim("r#type");
    /// assert!(fields.is_taken("type"));
    /// assert!(!fields.is_taken("kind"));
    /// ```
    pub fn is_taken(&self, name: &str) -> bool {
        self.taken.contains(strip_raw(name), &self.arena)
    }

    /// Claim `name`, or the first free suffixed variant of it.
    ///
    /// ```
    /// let mut fields = artemis_codegenerator::naming::Namer::snake();
    /// assert_eq!(fields.claim("foo_bar"), "foo_bar");
    /// assert_eq!(fields.claim("foo_bar"), "foo_bar_2");
    /// assert_eq!(fields.claim("foo_bar"), "foo_bar_3");
    /// ```
    pub fn claim(&mut self, name: &str) -> String {
        let base = strip_raw(name);
        if self.taken.insert_str(base, &mut self.arena) {
            return name.to_owned();
        }
        let stem = base.trim_end_matches('_');
        let mut candidate = String::with_capacity(stem.len() + self.separator.len() + 4);
        for n in 2u32.. {
            candidate.clear();
            candidate.push_str(stem);
            candidate.push_str(self.separator);
            let _ = write!(candidate, "{n}");
            if self.taken.insert_str(&candidate, &mut self.arena) {
                return candidate;
            }
        }
        unreachable!("an unbounded range always yields a free name")
    }

    /// Like [`claim`](Self::claim), returning a [`Sym`] interned in `arena`.
    pub(crate) fn claim_sym(&mut self, name: &str, arena: &mut StrArena) -> Sym {
        let base = strip_raw(name);
        if self.taken.insert_str(base, &mut self.arena) {
            return arena.push(name);
        }
        let stem = base.trim_end_matches('_');
        let mut candidate = String::with_capacity(stem.len() + self.separator.len() + 4);
        for n in 2u32.. {
            candidate.clear();
            candidate.push_str(stem);
            candidate.push_str(self.separator);
            let _ = write!(candidate, "{n}");
            if self.taken.insert_str(&candidate, &mut self.arena) {
                return arena.push(&candidate);
            }
        }
        unreachable!("an unbounded range always yields a free name")
    }
}

/// Inline-first namer for per-item namespaces (struct fields, enum variants,
/// method lists, argument structs): stores 8-byte [`Sym`]s in a stack array
/// and writes claimed strings straight into a [`StrArena`], avoiding both
/// per-struct `HashSet` allocations and UTF-8 re-validation.
pub(crate) struct LocalNamer {
    taken: LocalTaken,
    separator: &'static str,
}

const LOCAL_INLINE_CAP: usize = 16;

enum LocalTaken {
    Inline {
        items: [Sym; LOCAL_INLINE_CAP],
        len: usize,
    },
    Set(SymSet),
}

impl LocalTaken {
    const fn new() -> Self {
        Self::Inline {
            items: [Sym::EMPTY; LOCAL_INLINE_CAP],
            len: 0,
        }
    }

    /// Insert `base` (un-rawed) if absent; if inserted, pushes `full` into
    /// `arena` and returns `Some(full_sym)`.
    fn try_insert(&mut self, full: &str, base: &str, arena: &mut StrArena) -> Option<Sym> {
        match self {
            Self::Inline { items, len } => {
                if items[..*len].iter().any(|&s| arena.get(s) == base) {
                    return None;
                }
                let full_sym = arena.push(full);
                let base_sym = if full.len() == base.len() {
                    full_sym
                } else {
                    // `full` is `"r#" + base`
                    full_sym.strip_prefix_bytes(2)
                };
                if *len < LOCAL_INLINE_CAP {
                    items[*len] = base_sym;
                    *len += 1;
                } else {
                    let mut set = SymSet::with_capacity(LOCAL_INLINE_CAP * 2);
                    for &sym in &items[..*len] {
                        set.insert_sym(sym, arena);
                    }
                    set.insert_sym(base_sym, arena);
                    *self = Self::Set(set);
                }
                Some(full_sym)
            }
            Self::Set(set) => {
                if set.contains(base, arena) {
                    return None;
                }
                let full_sym = arena.push(full);
                let base_sym = if full.len() == base.len() {
                    full_sym
                } else {
                    full_sym.strip_prefix_bytes(2)
                };
                set.insert_sym(base_sym, arena);
                Some(full_sym)
            }
        }
    }
}

impl LocalNamer {
    pub(crate) const fn pascal() -> Self {
        Self {
            taken: LocalTaken::new(),
            separator: "",
        }
    }

    pub(crate) const fn snake() -> Self {
        Self {
            taken: LocalTaken::new(),
            separator: "_",
        }
    }

    pub(crate) fn claim(&mut self, name: &str, arena: &mut StrArena) -> Sym {
        let base = strip_raw(name);
        if let Some(sym) = self.taken.try_insert(name, base, arena) {
            return sym;
        }
        let stem = base.trim_end_matches('_');
        let mut candidate = String::with_capacity(stem.len() + self.separator.len() + 4);
        for n in 2u32.. {
            candidate.clear();
            candidate.push_str(stem);
            candidate.push_str(self.separator);
            let _ = write!(candidate, "{n}");
            if let Some(sym) = self.taken.try_insert(&candidate, &candidate, arena) {
                return sym;
            }
        }
        unreachable!("an unbounded range always yields a free name")
    }

    /// Convert a GraphQL field/argument/method name to an escaped, unique
    /// Rust identifier using `scratch` to avoid temporary `String` allocations.
    pub(crate) fn claim_field(
        &mut self,
        graphql_name: &str,
        scratch: &mut String,
        arena: &mut StrArena,
    ) -> Sym {
        scratch.clear();
        push_snake_case(graphql_name, scratch);
        escape_field_ident_in_place(scratch);
        self.claim(scratch, arena)
    }

    /// Convert a GraphQL enum value / `oneOf` variant name to an escaped,
    /// unique Rust identifier using `scratch`.
    pub(crate) fn claim_variant(
        &mut self,
        graphql_name: &str,
        scratch: &mut String,
        arena: &mut StrArena,
    ) -> Sym {
        scratch.clear();
        push_pascal_case(graphql_name, scratch);
        escape_type_ident_in_place(scratch);
        self.claim(scratch, arena)
    }
}

fn strip_raw(name: &str) -> &str {
    name.strip_prefix("r#").unwrap_or(name)
}

/// A schema type to name: its generated `PascalCase` name and its
/// `Config::rename_type` name, if any.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TypeName<'a> {
    pub(crate) generated: &'a str,
    pub(crate) rename: Option<&'a str>,
}

/// Why a rename cannot be used, with the index of the other type involved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RenameConflict {
    /// A Rust keyword (`type`, `Self`, ...).
    Keyword,
    /// The name of an item the generator always emits (`Resolvers`).
    Reserved,
    /// Another type's rename.
    Rename(usize),
    /// The generated name of a type that is not renamed.
    Generated(usize),
}

/// Name every schema type, `types` in GraphQL-name order, with `namer`
/// holding the reserved names (see `spec/Naming.tla`).
///
/// The names the user chose are decided first, so that neither whether a
/// configuration is accepted nor any chosen name depends on how GraphQL
/// names happen to sort: a rename that is a keyword, a reserved name,
/// another type's rename or the generated name of a type that is not
/// renamed is a conflict. Then the renames are claimed, and the other
/// types claim their generated names in order, a name that is taken getting
/// a numeric suffix ([`Namer::claim`]).
pub(crate) fn decide_type_names(
    namer: &mut Namer,
    types: &[TypeName<'_>],
    arena: &mut StrArena,
) -> Result<Vec<Sym>, Vec<(usize, RenameConflict)>> {
    let want = |j: usize| types[j].rename.unwrap_or(types[j].generated);
    let mut conflicts = Vec::new();
    for (i, t) in types.iter().enumerate() {
        let Some(rename) = t.rename else {
            continue;
        };
        if is_keyword(rename) {
            conflicts.push((i, RenameConflict::Keyword));
        } else if namer.is_taken(rename) {
            conflicts.push((i, RenameConflict::Reserved));
        } else if let Some(j) = (0..types.len()).find(|&j| j != i && want(j) == rename) {
            conflicts.push((
                i,
                if types[j].rename.is_some() {
                    RenameConflict::Rename(j)
                } else {
                    RenameConflict::Generated(j)
                },
            ));
        }
    }
    if !conflicts.is_empty() {
        return Err(conflicts);
    }
    for rename in types.iter().filter_map(|t| t.rename) {
        namer.reserve(rename);
    }
    Ok(types
        .iter()
        .map(|t| match t.rename {
            Some(rename) => arena.push(rename),
            None => namer.claim_sym(t.generated, arena),
        })
        .collect())
}
