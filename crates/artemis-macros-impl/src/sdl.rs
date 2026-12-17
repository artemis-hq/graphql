//! The SDL as the macros see it: loading schema files at expansion time
//! (from a `schema = "..."` argument or the crate's
//! `[package.metadata.artemis]`), parsing them with `artemis-parser`, and
//! an index of types, fields, arguments and enum values to check Rust code
//! against.

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::SystemTime;

use artemis_parser::{self as ast, CompactStr};
use proc_macro2::{Delimiter, Spacing, Span, TokenStream};

use crate::args::{Args, Value};
use crate::emit;

/// The kind of a named type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// `type`.
    Object,
    /// `interface`.
    Interface,
    /// `union`.
    Union,
    /// `scalar` (built-in or custom).
    Scalar,
    /// `enum`.
    Enum,
    /// `input`.
    InputObject,
}

impl Kind {
    /// "an object type", "an enum", ...
    pub const fn describe(self) -> &'static str {
        match self {
            Self::Object => "an object type",
            Self::Interface => "an interface",
            Self::Union => "a union",
            Self::Scalar => "a scalar",
            Self::Enum => "an enum",
            Self::InputObject => "an input object type",
        }
    }
}

/// A GraphQL type reference (`[Product!]!`), wrapping the parsed AST node
/// directly so indexing moves it without re-allocating boxes or strings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeRef(ast::Type);

impl TypeRef {
    #[inline]
    pub(crate) const fn from_ast(ty: ast::Type) -> Self {
        Self(ty)
    }

    #[inline]
    pub(crate) const fn as_ast(&self) -> &ast::Type {
        &self.0
    }

    /// The innermost named type.
    pub fn named(&self) -> &str {
        self.0.type_name().as_str()
    }

    /// Whether the type is non-null at the top level.
    pub const fn is_non_null(&self) -> bool {
        self.0.is_non_null()
    }

    /// The item type of a list type (`[T]`, `[T]!`), `None` if it is not a
    /// list.
    pub(crate) fn list_item_ast(&self) -> Option<&ast::Type> {
        self.0.list_item()
    }
}

impl fmt::Display for TypeRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// An argument or input field.
#[derive(Debug, Clone)]
pub struct InputInfo {
    /// Its name.
    pub name: CompactStr,
    /// Its type.
    pub ty: TypeRef,
    /// Whether it declares a default value.
    pub has_default: bool,
}

impl InputInfo {
    fn from_ast(v: ast::InputValueDefinition) -> Self {
        Self {
            name: v.name.value,
            ty: TypeRef::from_ast(v.ty),
            has_default: v.default_value.is_some(),
        }
    }

    /// Non-null without a default: callers must provide it.
    pub const fn is_required(&self) -> bool {
        self.ty.is_non_null() && !self.has_default
    }
}

/// An object or interface field.
#[derive(Debug, Clone)]
pub struct FieldInfo {
    /// Its name.
    pub name: CompactStr,
    /// Its arguments.
    pub args: Vec<InputInfo>,
    /// Its type.
    pub ty: TypeRef,
    /// Whether the field carries `@external` (federation).
    pub is_external: bool,
}

/// A named type.
#[derive(Debug, Clone)]
pub struct TypeInfo {
    /// Its kind.
    pub kind: Kind,
    /// Fields of an object or interface.
    pub fields: Vec<FieldInfo>,
    /// Fields of an input object.
    pub input_fields: Vec<InputInfo>,
    /// Values of an enum.
    pub values: Vec<CompactStr>,
    /// Member object types of a union.
    pub members: Vec<CompactStr>,
    /// Interfaces implemented by an object or interface (`implements A & B`).
    pub interfaces: Vec<CompactStr>,
    /// Whether it carries a federation `@key`.
    pub has_key: bool,
    /// Top-level field names of each `@key(fields: "...")` directive.
    pub keys: Vec<Vec<CompactStr>>,
}

impl TypeInfo {
    const fn new(kind: Kind) -> Self {
        Self {
            kind,
            fields: Vec::new(),
            input_fields: Vec::new(),
            values: Vec::new(),
            members: Vec::new(),
            interfaces: Vec::new(),
            has_key: false,
            keys: Vec::new(),
        }
    }

    /// Whether `name` appears in at least one `@key(fields: ...)` on this type.
    pub fn has_key_field(&self, name: &str) -> bool {
        self.keys.iter().any(|k| k.iter().any(|f| f == name))
    }

    /// Whether some single `@key(fields: ...)` on this type contains every field in `names`.
    pub fn has_key_covering(&self, names: &[&str]) -> bool {
        self.keys
            .iter()
            .any(|k| names.iter().all(|n| k.iter().any(|f| f == *n)))
    }

    /// Format declared `@key(fields: "...")` directives for diagnostics.
    pub fn format_keys(&self) -> String {
        self.keys
            .iter()
            .map(|k| {
                let fields: Vec<&str> = k.iter().map(CompactStr::as_str).collect();
                format!("@key(fields: \"{}\")", fields.join(" "))
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Field `name`.
    pub fn field(&self, name: &str) -> Option<&FieldInfo> {
        self.fields.iter().find(|f| f.name == name)
    }

    /// Input field `name`.
    pub fn input_field(&self, name: &str) -> Option<&InputInfo> {
        self.input_fields.iter().find(|f| f.name == name)
    }
}

/// The root operation types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Root {
    /// `query`.
    Query,
    /// `mutation`.
    Mutation,
    /// `subscription`.
    Subscription,
}

impl Root {
    /// `"query"` / `"mutation"` / `"subscription"`.
    pub const fn keyword(self) -> &'static str {
        match self {
            Self::Query => "query",
            Self::Mutation => "mutation",
            Self::Subscription => "subscription",
        }
    }
}

/// Types, fields and roots of one or more SDL documents (definitions and
/// extensions merged).
#[derive(Debug, Default)]
pub struct SchemaIndex {
    types: Vec<(CompactStr, TypeInfo)>,
    by_name: HashMap<CompactStr, usize>,
    query: Option<CompactStr>,
    mutation: Option<CompactStr>,
    subscription: Option<CompactStr>,
}

const BUILTIN_SCALARS: [&str; 5] = ["Int", "Float", "String", "Boolean", "ID"];

/// Extract top-level field names from a `@key(fields: "...")` field set.
/// Fast-paths flat space-separated field lists (the common case) and falls
/// back to `artemis_parser::parse_executable` when nested selections (`{`) or
/// fragments (`...`) are present.
fn parse_key_top_fields(source: &str) -> Option<Vec<CompactStr>> {
    if !source.contains(['{', '}', '.', '(', ')', '@', ':', '#', ',']) {
        let mut fields = Vec::new();
        for tok in source.split_ascii_whitespace() {
            let mut bytes = tok.bytes();
            let first = bytes.next()?;
            if !(first.is_ascii_alphabetic() || first == b'_') {
                return None;
            }
            if !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                return None;
            }
            fields.push(CompactStr::new(tok));
        }
        return Some(fields);
    }
    let wrapped = format!("{{{source}}}");
    let doc = ast::parse_executable(&wrapped).into_result().ok()?;
    let [ast::Definition::Operation(op)] = doc.definitions.as_slice() else {
        return None;
    };
    let mut fields = Vec::new();
    collect_top_fields(&op.selection_set.selections, &mut fields);
    Some(fields)
}

fn collect_top_fields(selections: &[ast::Selection], out: &mut Vec<CompactStr>) {
    for sel in selections {
        match sel {
            ast::Selection::Field(f) => out.push(f.name.value.clone()),
            ast::Selection::InlineFragment(frag) => {
                collect_top_fields(&frag.selection_set.selections, out);
            }
            ast::Selection::FragmentSpread(_) => {}
        }
    }
}

impl SchemaIndex {
    /// Parse and index SDL `sources` (`(name, text)` pairs; the name is
    /// used in errors).
    ///
    /// ```
    /// use artemis_macros_impl::sdl::{Kind, SchemaIndex};
    /// let index = SchemaIndex::parse(&[("s.graphql", "type Query { hello(name: String!): String }")]).unwrap();
    /// let query = index.get("Query").unwrap();
    /// assert_eq!(query.kind, Kind::Object);
    /// assert_eq!(query.field("hello").unwrap().args[0].ty.to_string(), "String!");
    /// assert_eq!(index.root(artemis_macros_impl::sdl::Root::Query), Some("Query"));
    /// ```
    pub fn parse(sources: &[(&str, &str)]) -> Result<Self, String> {
        if let [(name, text)] = sources {
            let doc = ast::parse_type_system(text).into_result().map_err(|errs| {
                errs.into_iter()
                    .map(|e| {
                        format!(
                            "{name}:{}:{}: {}",
                            e.location.line, e.location.column, e.message
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("; ")
            })?;
            return Ok(Self::index_one(doc));
        }
        let mut docs = Vec::with_capacity(sources.len());
        let mut errors = Vec::new();
        for (name, text) in sources {
            match ast::parse_type_system(text).into_result() {
                Ok(doc) => docs.push(doc),
                Err(errs) => errors.extend(errs.into_iter().map(|e| {
                    format!(
                        "{name}:{}:{}: {}",
                        e.location.line, e.location.column, e.message
                    )
                })),
            }
        }
        if !errors.is_empty() {
            return Err(errors.join("; "));
        }
        Ok(Self::index(docs))
    }

    fn new_with_capacity(def_count: usize) -> Self {
        let cap = BUILTIN_SCALARS.len() + def_count;
        let mut index = Self {
            types: Vec::with_capacity(cap),
            by_name: HashMap::with_capacity(cap),
            query: None,
            mutation: None,
            subscription: None,
        };
        for name in BUILTIN_SCALARS {
            index.entry(CompactStr::new(name), Kind::Scalar);
        }
        index
    }

    fn finish_roots(&mut self) {
        if self.query.is_none() && self.by_name.contains_key("Query") {
            self.query = Some(CompactStr::new("Query"));
        }
        if self.mutation.is_none() && self.by_name.contains_key("Mutation") {
            self.mutation = Some(CompactStr::new("Mutation"));
        }
        if self.subscription.is_none() && self.by_name.contains_key("Subscription") {
            self.subscription = Some(CompactStr::new("Subscription"));
        }
    }

    fn add_definitions(&mut self, definitions: Vec<ast::Definition>) {
        for def in definitions {
            match def {
                ast::Definition::Schema(s) => self.roots(s.root_operation_types),
                ast::Definition::SchemaExtension(s) => self.roots(s.root_operation_types),
                ast::Definition::Type(t) => self.add_type(t),
                ast::Definition::TypeExtension(t) => self.add_extension(t),
                _ => {}
            }
        }
    }

    fn index_one(doc: ast::Document) -> Self {
        let mut index = Self::new_with_capacity(doc.definitions.len());
        index.add_definitions(doc.definitions);
        index.finish_roots();
        index
    }

    fn index(docs: Vec<ast::Document>) -> Self {
        let def_count: usize = docs.iter().map(|d| d.definitions.len()).sum();
        let mut index = Self::new_with_capacity(def_count);
        for doc in docs {
            index.add_definitions(doc.definitions);
        }
        index.finish_roots();
        index
    }

    fn roots(&mut self, roots: Vec<ast::RootOperationTypeDefinition>) {
        for r in roots {
            let name = Some(r.type_name.value);
            match r.operation_type {
                ast::OperationType::Query => self.query = name,
                ast::OperationType::Mutation => self.mutation = name,
                ast::OperationType::Subscription => self.subscription = name,
            }
        }
    }

    fn entry(&mut self, name: CompactStr, kind: Kind) -> &mut TypeInfo {
        if let Some(&idx) = self.by_name.get(name.as_str()) {
            return &mut self.types[idx].1;
        }
        let idx = self.types.len();
        self.types.push((name.clone(), TypeInfo::new(kind)));
        self.by_name.insert(name, idx);
        &mut self.types[idx].1
    }

    fn fields(info: &mut TypeInfo, fields: Vec<ast::FieldDefinition>) {
        info.fields.extend(fields.into_iter().map(|f| FieldInfo {
            name: f.name.value,
            args: f.arguments.into_iter().map(InputInfo::from_ast).collect(),
            ty: TypeRef::from_ast(f.ty),
            is_external: f.directives.iter().any(|d| d.name.as_str() == "external"),
        }));
    }

    fn keyed(info: &mut TypeInfo, directives: &[ast::Directive]) {
        for d in directives {
            if d.name.as_str() != "key" {
                continue;
            }
            info.has_key = true;
            if let Some(arg) = d.arguments.iter().find(|a| a.name.as_str() == "fields")
                && let ast::ValueKind::String(s) = &arg.value.kind
                && let Some(fields) = parse_key_top_fields(s.value.as_str())
                && !fields.is_empty()
            {
                info.keys.push(fields);
            }
        }
    }

    fn add_type(&mut self, t: ast::TypeDefinition) {
        use ast::TypeDefinition as T;
        match t {
            T::Scalar(s) => {
                self.entry(s.name.value, Kind::Scalar);
            }
            T::Object(o) => {
                let info = self.entry(o.name.value, Kind::Object);
                info.kind = Kind::Object;
                info.interfaces
                    .extend(o.interfaces.into_iter().map(|n| n.value));
                Self::fields(info, o.fields);
                Self::keyed(info, &o.directives);
            }
            T::Interface(i) => {
                let info = self.entry(i.name.value, Kind::Interface);
                info.kind = Kind::Interface;
                info.interfaces
                    .extend(i.interfaces.into_iter().map(|n| n.value));
                Self::fields(info, i.fields);
                Self::keyed(info, &i.directives);
            }
            T::Union(u) => {
                let info = self.entry(u.name.value, Kind::Union);
                info.kind = Kind::Union;
                info.members
                    .extend(u.member_types.into_iter().map(|n| n.value));
            }
            T::Enum(e) => {
                let info = self.entry(e.name.value, Kind::Enum);
                info.kind = Kind::Enum;
                info.values
                    .extend(e.values.into_iter().map(|v| v.name.value));
            }
            T::InputObject(i) => {
                let info = self.entry(i.name.value, Kind::InputObject);
                info.kind = Kind::InputObject;
                info.input_fields
                    .extend(i.fields.into_iter().map(InputInfo::from_ast));
            }
        }
    }

    fn add_extension(&mut self, t: ast::TypeExtension) {
        use ast::TypeExtension as T;
        match t {
            T::Scalar(s) => {
                self.entry(s.name.value, Kind::Scalar);
            }
            T::Object(o) => {
                let info = self.entry(o.name.value, Kind::Object);
                info.interfaces
                    .extend(o.interfaces.into_iter().map(|n| n.value));
                Self::fields(info, o.fields);
                Self::keyed(info, &o.directives);
            }
            T::Interface(i) => {
                let info = self.entry(i.name.value, Kind::Interface);
                info.interfaces
                    .extend(i.interfaces.into_iter().map(|n| n.value));
                Self::fields(info, i.fields);
                Self::keyed(info, &i.directives);
            }
            T::Union(u) => {
                self.entry(u.name.value, Kind::Union)
                    .members
                    .extend(u.member_types.into_iter().map(|n| n.value));
            }
            T::Enum(e) => {
                self.entry(e.name.value, Kind::Enum)
                    .values
                    .extend(e.values.into_iter().map(|v| v.name.value));
            }
            T::InputObject(i) => {
                self.entry(i.name.value, Kind::InputObject)
                    .input_fields
                    .extend(i.fields.into_iter().map(InputInfo::from_ast));
            }
        }
    }

    /// Type `name`.
    pub fn get(&self, name: &str) -> Option<&TypeInfo> {
        self.by_name.get(name).map(|&idx| &self.types[idx].1)
    }

    /// Every type name, in definition order (built-in scalars first).
    pub fn type_names(&self) -> impl Iterator<Item = &str> {
        self.types.iter().map(|(n, _)| n.as_str())
    }

    /// The name of a root operation type.
    pub fn root(&self, root: Root) -> Option<&str> {
        match root {
            Root::Query => self.query.as_deref(),
            Root::Mutation => self.mutation.as_deref(),
            Root::Subscription => self.subscription.as_deref(),
        }
    }

    /// The name of the subscription root type, if the schema has one. Its
    /// fields need subscribe resolvers (`ServerBuilder::subscription`,
    /// generated by `#[subscription]`), not field resolvers.
    pub fn subscription_root(&self) -> Option<&str> {
        self.subscription.as_deref()
    }

    /// Whether `name` is a built-in scalar.
    pub fn is_builtin_scalar(name: &str) -> bool {
        BUILTIN_SCALARS.contains(&name)
    }

    /// Whether `type_info` directly or transitively implements `iface`.
    fn implements_interface(&self, type_info: &TypeInfo, iface: &str, depth: usize) -> bool {
        if depth > 16 {
            return false;
        }
        for implemented in &type_info.interfaces {
            if implemented == iface {
                return true;
            }
            if let Some(parent) = self.get(implemented.as_str())
                && self.implements_interface(parent, iface, depth + 1)
            {
                return true;
            }
        }
        false
    }

    /// Every object type in the schema implementing `iface` (directly or
    /// transitively), in definition order.
    pub fn interface_implementors(&self, iface: &str) -> Vec<&str> {
        self.types
            .iter()
            .filter_map(|(name, info)| {
                (info.kind == Kind::Object && self.implements_interface(info, iface, 0))
                    .then_some(name.as_str())
            })
            .collect()
    }

    /// Every object or sub-interface type implementing `iface` (used for
    /// allowed output types of fields returning `iface`).
    pub fn interface_subtypes(&self, iface: &str) -> Vec<&str> {
        self.types
            .iter()
            .filter_map(|(name, info)| {
                (matches!(info.kind, Kind::Object | Kind::Interface)
                    && self.implements_interface(info, iface, 0))
                .then_some(name.as_str())
            })
            .collect()
    }
}

/// A loaded schema: its index plus the files it came from (which the
/// expansion `include_str!`s so that Cargo rebuilds when they change).
#[derive(Clone)]
pub(crate) struct Schema {
    pub(crate) index: Arc<SchemaIndex>,
    pub(crate) files: Arc<Vec<PathBuf>>,
}

/// What one expansion checks against, and the files it read to decide:
/// the schema (if any) plus the Cargo.toml its location came from.
#[derive(Default)]
pub(crate) struct Loaded {
    /// The schema, when one is configured.
    pub(crate) schema: Option<Schema>,
    /// The crate's Cargo.toml, when the expansion consulted its
    /// `[package.metadata.artemis]` (found or not).
    manifest: Option<Arc<PathBuf>>,
}

impl Loaded {
    /// Emit `const _: &str = ::core::include_str!("...");` directly into `out`
    /// for every file the expansion depends on, so that changing one re-runs
    /// the macros (proc macros have no other way to declare file dependencies
    /// on stable Rust, and Cargo does not rebuild a crate when only its
    /// `[package.metadata]` changes).
    pub(crate) fn emit_tracking(&self, out: &mut TokenStream) {
        let span = Span::call_site();
        let files = self
            .manifest
            .iter()
            .map(Arc::as_ref)
            .chain(self.schema.iter().flat_map(|s| s.files.iter()))
            .filter_map(|f| f.to_str());
        for file in files {
            emit::ident(out, "const", span);
            emit::ident(out, "_", span);
            emit::punct(out, ':', Spacing::Alone, span);
            emit::punct(out, '&', Spacing::Alone, span);
            emit::ident(out, "str", span);
            emit::punct(out, '=', Spacing::Alone, span);
            emit::path(out, &["core", "include_str"], span);
            emit::punct(out, '!', Spacing::Alone, span);
            emit::group(out, Delimiter::Parenthesis, span, |g| {
                emit::str_lit(g, file, span);
            });
            emit::punct(out, ';', Spacing::Alone, span);
        }
    }
}

/// Where the schema comes from (`spec/SchemaSource.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Origin {
    /// `schema = ...` on the macro.
    Explicit,
    /// The crate's `[package.metadata.artemis] schema`.
    Crate,
}

/// What the crate's Cargo.toml says about the schema.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Config {
    /// No `[package.metadata.artemis] schema`.
    Absent,
    /// A schema path list.
    Present,
    /// Unreadable, or a `schema` that is not a path or list of paths.
    Invalid,
}

/// How an expansion gets its schema: `Decide` in `spec/SchemaSource.tla`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Resolution {
    /// No SDL checks.
    Unchecked {
        /// Track Cargo.toml (adding a schema there must re-run the macro).
        track_manifest: bool,
    },
    /// Load the paths of `origin`.
    Load {
        /// Where the paths come from.
        origin: Origin,
        /// Track Cargo.toml (changing the paths there must re-run it).
        track_manifest: bool,
    },
    /// A compile error: the configuration of `Origin`.
    Error(ResolveError),
}

/// Why the schema cannot be located.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ResolveError {
    /// `schema = ...` without `CARGO_MANIFEST_DIR` to resolve it against.
    NoManifestDir,
    /// Cargo.toml's `[package.metadata.artemis]` is invalid.
    Config,
}

/// `Decide` in `spec/SchemaSource.tla`: `config` is read only when the
/// crate's configuration is consulted.
pub(crate) fn decide_source(
    origin: Origin,
    manifest_dir: bool,
    config: impl FnOnce() -> Config,
) -> Resolution {
    match (origin, manifest_dir) {
        // An explicit schema is never silently skipped.
        (Origin::Explicit, false) => Resolution::Error(ResolveError::NoManifestDir),
        (Origin::Explicit, true) => Resolution::Load {
            origin,
            track_manifest: false,
        },
        (Origin::Crate, false) => Resolution::Unchecked {
            track_manifest: false,
        },
        (Origin::Crate, true) => match config() {
            Config::Absent => Resolution::Unchecked {
                track_manifest: true,
            },
            Config::Present => Resolution::Load {
                origin,
                track_manifest: true,
            },
            Config::Invalid => Resolution::Error(ResolveError::Config),
        },
    }
}

/// Where a macro gets its schema from.
pub(crate) enum SchemaSource {
    /// `schema = "..."` (the common single-path case, avoiding a `Vec` alloc).
    ExplicitOne(String, Span),
    /// `schema = [..]` on the macro (paths relative to `CARGO_MANIFEST_DIR`).
    Explicit(Vec<String>, Span),
    /// No argument: the crate's `[package.metadata.artemis] schema`, if
    /// any.
    Crate(Span),
}

impl SchemaSource {
    /// The schema source of macro arguments `args` (`schema = ...`).
    pub(crate) fn from_args(args: &Args, default_span: Span) -> syn::Result<Self> {
        match args.get("schema") {
            None => Ok(Self::Crate(default_span)),
            Some(n) => match &n.value {
                Value::Str(s) => Ok(Self::ExplicitOne(s.value(), s.span())),
                Value::StrList(items, span) if !items.is_empty() => Ok(Self::Explicit(
                    items.iter().map(syn::LitStr::value).collect(),
                    *span,
                )),
                other => Err(syn::Error::new(
                    other.span(),
                    "`schema` takes a path or a list of paths (files or directories, \
                     relative to the crate's Cargo.toml), e.g. schema = \"schema/app.graphql\"",
                )),
            },
        }
    }

    /// Load the schema (`schema: None` when no schema is configured).
    pub(crate) fn load(&self) -> syn::Result<Loaded> {
        let manifest_dir = std::env::var_os("CARGO_MANIFEST_DIR").map(PathBuf::from);
        self.load_from(manifest_dir.as_deref())
    }

    /// [`load`](Self::load) with the crate directory given.
    pub(crate) fn load_from(&self, manifest_dir: Option<&Path>) -> syn::Result<Loaded> {
        let (origin, span) = match self {
            Self::ExplicitOne(_, span) | Self::Explicit(_, span) => (Origin::Explicit, *span),
            Self::Crate(span) => (Origin::Crate, *span),
        };
        let mut config: Result<CrateConfig, String> = Err(String::new());
        let resolution = decide_source(origin, manifest_dir.is_some(), || {
            config = crate_schema(manifest_dir.expect("consulted with a directory"));
            match &config {
                Ok((None, _)) => Config::Absent,
                Ok((Some(_), _)) => Config::Present,
                Err(_) => Config::Invalid,
            }
        });
        let (origin, track_manifest) = match resolution {
            Resolution::Unchecked { track_manifest } => {
                let manifest = if track_manifest {
                    config
                        .ok()
                        .map(|(_, path)| path)
                        .or_else(|| manifest_dir.map(|d| Arc::new(d.join("Cargo.toml"))))
                } else {
                    None
                };
                return Ok(Loaded {
                    schema: None,
                    manifest,
                });
            }
            Resolution::Error(ResolveError::NoManifestDir) => {
                return Err(syn::Error::new(
                    span,
                    "`schema`: CARGO_MANIFEST_DIR is not set, so the path cannot be resolved \
                     (paths are relative to the crate's Cargo.toml; build with Cargo)",
                ));
            }
            Resolution::Error(ResolveError::Config) => {
                let e = config.err().unwrap_or_default();
                return Err(syn::Error::new(span, e));
            }
            Resolution::Load {
                origin,
                track_manifest,
            } => (origin, track_manifest),
        };
        let manifest_dir = manifest_dir.expect("decided with a directory");
        let (crate_paths, cached_manifest) = match config {
            Ok((paths, manifest_path)) => (paths, Some(manifest_path)),
            Err(_) => (None, None),
        };
        let (paths, what): (&[String], &str) = match (origin, self) {
            (Origin::Explicit, Self::ExplicitOne(path, _)) => {
                (std::slice::from_ref(path), "`schema`")
            }
            (Origin::Explicit, Self::Explicit(paths, _)) => (paths.as_slice(), "`schema`"),
            _ => (
                crate_paths.as_deref().unwrap_or(&[]),
                "[package.metadata.artemis] schema",
            ),
        };
        let schema = load_cached(manifest_dir, paths)
            .map_err(|e| syn::Error::new(span, format!("{what}: {e}")))?;
        let manifest = if track_manifest {
            cached_manifest.or_else(|| Some(Arc::new(manifest_dir.join("Cargo.toml"))))
        } else {
            None
        };
        Ok(Loaded {
            schema: Some(schema),
            manifest,
        })
    }
}

/// A file's (mtime, size): the same staleness test as Cargo's own
/// fingerprints.
type FileStamp = (Option<SystemTime>, u64);

fn stamp_of(meta: &std::fs::Metadata) -> FileStamp {
    (meta.modified().ok(), meta.len())
}

fn file_stamp(path: &Path) -> FileStamp {
    std::fs::metadata(path).map_or((None, 0), |m| stamp_of(&m))
}

/// `Some(stamp)` if `path` exists and is a regular (non-directory) file.
fn regular_file_stamp(path: &Path) -> Option<FileStamp> {
    let meta = std::fs::metadata(path).ok()?;
    (!meta.is_dir()).then(|| stamp_of(&meta))
}

struct ConfigEntry {
    manifest_dir: PathBuf,
    manifest_path: Arc<PathBuf>,
    stamp: FileStamp,
    found: Option<Arc<[String]>>,
}

type ConfigCache = Mutex<Vec<ConfigEntry>>;

type CrateConfig = (Option<Arc<[String]>>, Arc<PathBuf>);

/// `schema` from `[package.metadata.artemis]` in `<dir>/Cargo.toml`: a
/// string or a single-line array of strings. Cached per process while
/// Cargo.toml's stamp is unchanged (a long-lived proc-macro server, such
/// as rust-analyzer's, sees edits).
fn crate_schema(manifest_dir: &Path) -> Result<CrateConfig, String> {
    static CONFIG: OnceLock<ConfigCache> = OnceLock::new();
    let cache = CONFIG.get_or_init(Mutex::default);
    // Fast path: reuse the cached `<dir>/Cargo.toml` PathBuf and check its
    // stamp with a single `stat` and zero path allocations.
    let cached = cache.lock().ok().and_then(|entries| {
        entries
            .iter()
            .find(|e| e.manifest_dir == manifest_dir)
            .map(|e| (Arc::clone(&e.manifest_path), e.stamp, e.found.clone()))
    });
    let (manifest_path, stamp) = if let Some((path, cached_stamp, found)) = cached {
        let stamp = file_stamp(&path);
        if stamp == cached_stamp {
            return Ok((found, path));
        }
        (path, stamp)
    } else {
        let path = Arc::new(manifest_dir.join("Cargo.toml"));
        let stamp = file_stamp(&path);
        (path, stamp)
    };
    let text = std::fs::read_to_string(&*manifest_path)
        .map_err(|e| format!("cannot read {}: {e}", manifest_path.display()))?;
    let found: Option<Arc<[String]>> = parse_crate_config(&text)?.map(Arc::from);
    if let Ok(mut entries) = cache.lock() {
        if let Some(entry) = entries.iter_mut().find(|e| e.manifest_dir == manifest_dir) {
            entry.stamp = stamp;
            entry.found.clone_from(&found);
        } else {
            entries.push(ConfigEntry {
                manifest_dir: manifest_dir.to_owned(),
                manifest_path: Arc::clone(&manifest_path),
                stamp,
                found: found.clone(),
            });
        }
    }
    Ok((found, manifest_path))
}

/// The `schema` key of the `[package.metadata.artemis]` table of a
/// Cargo.toml (a deliberately small reader: a basic string or a one-line
/// array of basic strings).
///
/// ```
/// use artemis_macros_impl::sdl::parse_crate_config;
/// let toml = "[package]\nname = \"x\"\n\n[package.metadata.artemis]\nschema = \"schema/app.graphql\"\n";
/// assert_eq!(parse_crate_config(toml).unwrap(), Some(vec!["schema/app.graphql".to_owned()]));
/// let toml = "[package.metadata.artemis]\nschema = [\"a.graphql\", \"b/\"] # two\n";
/// assert_eq!(parse_crate_config(toml).unwrap().unwrap().len(), 2);
/// assert_eq!(parse_crate_config("[package]\n").unwrap(), None);
/// ```
pub fn parse_crate_config(toml: &str) -> Result<Option<Vec<String>>, String> {
    let mut in_table = false;
    for line in toml.lines() {
        let line = line.trim();
        if line.starts_with('[') {
            in_table = line.trim_end_matches(|c: char| c != ']') == "[package.metadata.artemis]";
            continue;
        }
        if !in_table {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        if key.trim() != "schema" {
            continue;
        }
        let value = value.trim();
        let bad = || {
            format!(
                "[package.metadata.artemis] schema must be a string or a one-line array of \
                 strings, found `{value}`"
            )
        };
        let strings = |s: &str| -> Option<Vec<String>> {
            let mut out = Vec::new();
            let mut rest = s.trim();
            while let Some(r) = rest.strip_prefix('"') {
                let end = r.find('"')?;
                out.push(r[..end].to_owned());
                rest = r[end + 1..]
                    .trim_start()
                    .trim_start_matches(',')
                    .trim_start();
            }
            (rest.is_empty() || rest.starts_with('#')).then_some(out)
        };
        if let Some(inner) = value.strip_prefix('[') {
            let end = inner.rfind(']').ok_or_else(bad)?;
            let items = strings(&inner[..end]).ok_or_else(bad)?;
            if items.is_empty() {
                return Err(bad());
            }
            return Ok(Some(items));
        }
        let items = strings(value).ok_or_else(bad)?;
        return match items.len() {
            1 => Ok(Some(items)),
            _ => Err(bad()),
        };
    }
    Ok(None)
}

/// Files of `path`: itself, or every `.graphql` / `.graphqls` / `.gql`
/// file under a directory (recursively, in path order), like
/// `ServerBuilder::sdl_path`, collecting each file's `(mtime, size)` stamp
/// from the same `metadata` call.
fn collect_files(
    path: &Path,
    out: &mut Vec<(PathBuf, FileStamp)>,
    saw_dir: &mut bool,
) -> Result<(), String> {
    let Ok(meta) = std::fs::metadata(path) else {
        return Err(format!(
            "schema file {} does not exist (paths are relative to the crate's Cargo.toml)",
            path.display()
        ));
    };
    collect_with_meta(path, &meta, out, saw_dir)
}

fn collect_with_meta(
    path: &Path,
    meta: &std::fs::Metadata,
    out: &mut Vec<(PathBuf, FileStamp)>,
    saw_dir: &mut bool,
) -> Result<(), String> {
    if meta.is_dir() {
        *saw_dir = true;
        let mut entries: Vec<PathBuf> = std::fs::read_dir(path)
            .map_err(|e| format!("cannot read directory {}: {e}", path.display()))?
            .filter_map(Result::ok)
            .map(|e| e.path())
            .collect();
        entries.sort();
        for entry in entries {
            let is_sdl = entry
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| matches!(e, "graphql" | "graphqls" | "gql"));
            if let Ok(entry_meta) = std::fs::metadata(&entry)
                && (entry_meta.is_dir() || is_sdl)
            {
                collect_with_meta(&entry, &entry_meta, out, saw_dir)?;
            }
        }
        Ok(())
    } else {
        out.push((path.to_owned(), stamp_of(meta)));
        Ok(())
    }
}

type Stamp = Arc<[(PathBuf, FileStamp)]>;

struct SchemaCacheEntry {
    manifest_dir: PathBuf,
    paths: Vec<String>,
    has_dir: bool,
    stamp: Stamp,
    schema: Schema,
}

type SchemaCache = Mutex<Vec<SchemaCacheEntry>>;

/// Load and index `paths` (relative to `manifest_dir`), reusing the index
/// of an earlier expansion in the same compilation while no file changed.
fn load_cached(manifest_dir: &Path, paths: &[String]) -> Result<Schema, String> {
    static CACHE: OnceLock<SchemaCache> = OnceLock::new();
    let cache = CACHE.get_or_init(Mutex::default);

    // Fast path: for file-only entries, verify each cached file's stamp
    // with one `metadata` call and zero path/Vec/String allocations.
    let cached = cache.lock().ok().and_then(|entries| {
        entries
            .iter()
            .find(|e| e.manifest_dir == manifest_dir && e.paths.as_slice() == paths)
            .map(|e| (e.has_dir, Arc::clone(&e.stamp), e.schema.clone()))
    });
    if let Some((false, ref stamp, ref schema)) = cached
        && stamp.iter().all(|(p, s)| regular_file_stamp(p) == Some(*s))
    {
        return Ok(schema.clone());
    }

    let roots: Vec<PathBuf> = paths.iter().map(|p| manifest_dir.join(p)).collect();
    let mut stamped = Vec::new();
    let mut saw_dir = false;
    // Errors name files the way the user wrote their paths.
    let mut root_ranges = Vec::with_capacity(roots.len());
    for (given, root) in paths.iter().zip(&roots) {
        let before = stamped.len();
        collect_files(root, &mut stamped, &mut saw_dir).map_err(|e| {
            e.replace(
                &root.display().to_string(),
                &format!("`{given}` ({})", root.display()),
            )
        })?;
        root_ranges.push(before..stamped.len());
    }
    if stamped.is_empty() {
        return Err(format!(
            "no .graphql files found in {}",
            roots
                .iter()
                .map(|r| r.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if let Some((_, ref cached_stamp, ref schema)) = cached
        && cached_stamp.as_ref() == stamped.as_slice()
    {
        return Ok(schema.clone());
    }
    let mut texts = Vec::with_capacity(stamped.len());
    for ((given, root), range) in paths.iter().zip(&roots).zip(root_ranges) {
        for (f, _) in &stamped[range] {
            let name = match f.strip_prefix(root) {
                Ok(rest) if !rest.as_os_str().is_empty() => {
                    format!("{}/{}", given.trim_end_matches('/'), rest.display())
                }
                _ => given.clone(),
            };
            let text = std::fs::read_to_string(f)
                .map_err(|e| format!("cannot read schema file {name}: {e}"))?;
            texts.push((name, text));
        }
    }
    let sources: Vec<(&str, &str)> = texts
        .iter()
        .map(|(n, t)| (n.as_str(), t.as_str()))
        .collect();
    let index = SchemaIndex::parse(&sources).map_err(|e| format!("invalid SDL: {e}"))?;
    let files: Vec<PathBuf> = stamped.iter().map(|(p, _)| p.clone()).collect();
    let stamp: Stamp = Arc::from(stamped);
    let schema = Schema {
        index: Arc::new(index),
        files: Arc::new(files),
    };
    if let Ok(mut entries) = cache.lock() {
        if let Some(entry) = entries
            .iter_mut()
            .find(|e| e.manifest_dir == manifest_dir && e.paths.as_slice() == paths)
        {
            entry.has_dir = saw_dir;
            entry.stamp = stamp;
            entry.schema = schema.clone();
        } else {
            entries.push(SchemaCacheEntry {
                manifest_dir: manifest_dir.to_owned(),
                paths: paths.to_vec(),
                has_dir: saw_dir,
                stamp,
                schema: schema.clone(),
            });
        }
    }
    Ok(schema)
}
