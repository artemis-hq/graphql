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

/// A file's `(mtime, size)`: the same staleness fingerprint as Cargo's own
/// fingerprints. Only constructible when both `metadata()` and
/// `Metadata::modified()` succeed, so missing/unreadable files and
/// filesystems without mtime are represented as `Option<FileStamp>::None`
/// and can never produce a false cache hit.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct FileStamp {
    modified: SystemTime,
    len: u64,
}

fn stamp_of(meta: &std::fs::Metadata) -> Option<FileStamp> {
    Some(FileStamp {
        modified: meta.modified().ok()?,
        len: meta.len(),
    })
}

/// `Some(stamp)` if `path` exists and its mtime is readable.
fn file_stamp(path: &Path) -> Option<FileStamp> {
    let meta = std::fs::metadata(path).ok()?;
    stamp_of(&meta)
}

/// `Some(stamp)` if `path` exists, is a regular (non-directory) file, and
/// its mtime is readable.
fn regular_file_stamp(path: &Path) -> Option<FileStamp> {
    let meta = std::fs::metadata(path).ok()?;
    (!meta.is_dir()).then(|| stamp_of(&meta)).flatten()
}

/// Maximum number of entries retained in each process-global proc-macro
/// cache (`CONFIG` and `CACHE`), preventing unbounded growth in long-lived
/// proc-macro servers such as `rust-analyzer`.
const MAX_CACHE_ENTRIES: usize = 256;

/// Lifecycle state of a single cache slot (`spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SlotStatus {
    /// No valid value cached (absent or invalidated after an error or
    /// uncacheable read).
    Empty,
    /// A verified `(stamp, value)` pair is cached.
    Ready,
}

/// Result of comparing a live filesystem stamp against a cached stamp
/// (`spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum StampMatch {
    /// Live stamp was readable and equaled the cached stamp.
    Matched,
    /// Live stamp was readable and differed from the cached stamp.
    Mismatched,
    /// `metadata()` or `Metadata::modified()` failed (file missing,
    /// unreadable, or filesystem has no mtime).
    Unavailable,
}

/// Decision for a cache lookup (`CheckHit` in `spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum LookupOutcome {
    /// Reuse the cached value without reading disk.
    Hit,
    /// Proceed to read and parse from disk.
    Reload,
}

/// Pure `const fn` hit/reload rule (`CheckHit` in `spec/MacroSdlCache.tla`).
/// A hit requires both a `Ready` slot and a readable, matching live stamp.
const fn check_cached_hit(status: SlotStatus, stamp_match: StampMatch) -> LookupOutcome {
    match (status, stamp_match) {
        (SlotStatus::Ready, StampMatch::Matched) => LookupOutcome::Hit,
        (SlotStatus::Ready, StampMatch::Mismatched | StampMatch::Unavailable)
        | (
            SlotStatus::Empty,
            StampMatch::Matched | StampMatch::Mismatched | StampMatch::Unavailable,
        ) => LookupOutcome::Reload,
    }
}

/// Whether a completed read produced a consistent, cacheable stamp
/// (`VerifyReadStamp` in `spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum StampVerdict {
    /// Pre-read and post-read stamps were both available and equal.
    Consistent,
    /// Pre-read or post-read stamp was unavailable, or the file changed
    /// between pre-read stat and post-read stat (TOCTOU).
    Uncacheable,
}

/// Pure `const fn` post-read stamp verification (`VerifyReadStamp` in
/// `spec/MacroSdlCache.tla`).
const fn verify_read_stamp(pre_valid: bool, post_valid: bool, stamps_equal: bool) -> StampVerdict {
    match (pre_valid, post_valid, stamps_equal) {
        (true, true, true) => StampVerdict::Consistent,
        _ => StampVerdict::Uncacheable,
    }
}

/// Event sent to a cache slot after a reload finishes (`spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum CommitEvent {
    /// Read + parse succeeded and `verify_read_stamp` returned `Consistent`.
    StoreConsistent,
    /// Read + parse succeeded, but `verify_read_stamp` returned `Uncacheable`.
    StoreUncacheable,
    /// Stat/collect, read, or parse failed with an error.
    LoadFailed,
}

/// Effect of applying a `CommitEvent` to a cache slot (`spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SlotAction {
    /// Store the verified `(stamp, value)` and advance `generation`.
    WriteAndBump,
    /// Clear the cached `(stamp, value)` (transitioning to `Empty`) and
    /// advance `generation`.
    InvalidateAndBump,
    /// Leave the slot and `generation` untouched.
    Ignore,
}

/// Result of `transition_slot` (`TransitionSlot` in `spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct SlotTransition {
    next_status: SlotStatus,
    action: SlotAction,
}

/// Pure `const fn` transition table for cache slot commits
/// (`TransitionSlot` in `spec/MacroSdlCache.tla`).
const fn transition_slot(
    status: SlotStatus,
    gen_matches: bool,
    event: CommitEvent,
) -> SlotTransition {
    match (status, gen_matches, event) {
        (SlotStatus::Empty | SlotStatus::Ready, true, CommitEvent::StoreConsistent) => {
            SlotTransition {
                next_status: SlotStatus::Ready,
                action: SlotAction::WriteAndBump,
            }
        }
        (SlotStatus::Ready, true, CommitEvent::StoreUncacheable | CommitEvent::LoadFailed) => {
            SlotTransition {
                next_status: SlotStatus::Empty,
                action: SlotAction::InvalidateAndBump,
            }
        }
        (SlotStatus::Empty, true, CommitEvent::StoreUncacheable | CommitEvent::LoadFailed) => {
            SlotTransition {
                next_status: SlotStatus::Empty,
                action: SlotAction::Ignore,
            }
        }
        (status, false, _) => SlotTransition {
            next_status: status,
            action: SlotAction::Ignore,
        },
    }
}

/// Concrete payload of a cache slot: data only exists in `Ready`, making
/// invalid combinations (such as a cached value without a verified stamp)
/// unrepresentable.
#[derive(Clone)]
enum SlotState<S, V> {
    Empty,
    Ready { stamp: S, value: V },
}

impl<S, V> SlotState<S, V> {
    const fn status(&self) -> SlotStatus {
        match self {
            Self::Empty => SlotStatus::Empty,
            Self::Ready { .. } => SlotStatus::Ready,
        }
    }
}

struct CacheSlot<K, S, V> {
    key: K,
    generation: u64,
    state: SlotState<S, V>,
}

struct CacheTable<K, S, V> {
    entries: Vec<CacheSlot<K, S, V>>,
    next_gen: u64,
    absent_gen: u64,
    max_entries: usize,
}

impl<K, S, V> CacheTable<K, S, V> {
    const fn new(max_entries: usize) -> Self {
        Self {
            entries: Vec::new(),
            next_gen: 1,
            absent_gen: 0,
            max_entries,
        }
    }

    fn alloc_gen(&mut self) -> u64 {
        let g = self.next_gen;
        self.next_gen = self.next_gen.wrapping_add(1).max(1);
        g
    }

    fn evict_one_if_full(&mut self) {
        if self.max_entries == 0 || self.entries.len() < self.max_entries {
            return;
        }
        let idx = self
            .entries
            .iter()
            .position(|e| matches!(e.state, SlotState::Empty))
            .unwrap_or(0);
        self.entries.remove(idx);
        self.absent_gen = self.alloc_gen();
    }

    fn apply_commit(
        &mut self,
        find: impl Fn(&K) -> bool,
        make_key: impl FnOnce() -> K,
        observed_gen: u64,
        event: CommitEvent,
        payload: Option<(S, V)>,
    ) {
        if let Some(slot_idx) = self.entries.iter().position(|e| find(&e.key)) {
            let status = self.entries[slot_idx].state.status();
            let gen_matches = observed_gen == self.entries[slot_idx].generation;
            let tr = transition_slot(status, gen_matches, event);
            match tr.action {
                SlotAction::WriteAndBump => {
                    let (stamp, value) = payload.expect("StoreConsistent supplies payload");
                    let new_gen = self.alloc_gen();
                    let slot = &mut self.entries[slot_idx];
                    slot.generation = new_gen;
                    slot.state = SlotState::Ready { stamp, value };
                }
                SlotAction::InvalidateAndBump => {
                    let new_gen = self.alloc_gen();
                    let slot = &mut self.entries[slot_idx];
                    slot.generation = new_gen;
                    slot.state = SlotState::Empty;
                }
                SlotAction::Ignore => {}
            }
            debug_assert_eq!(self.entries[slot_idx].state.status(), tr.next_status);
        } else {
            let gen_matches = observed_gen == self.absent_gen;
            let tr = transition_slot(SlotStatus::Empty, gen_matches, event);
            match tr.action {
                SlotAction::WriteAndBump => {
                    if self.max_entries == 0 {
                        return;
                    }
                    let (stamp, value) = payload.expect("StoreConsistent supplies payload");
                    self.evict_one_if_full();
                    let new_gen = self.alloc_gen();
                    self.entries.push(CacheSlot {
                        key: make_key(),
                        generation: new_gen,
                        state: SlotState::Ready { stamp, value },
                    });
                }
                SlotAction::InvalidateAndBump | SlotAction::Ignore => {}
            }
        }
    }
}

impl<K, S, V> Default for CacheTable<K, S, V> {
    fn default() -> Self {
        Self::new(MAX_CACHE_ENTRIES)
    }
}

/// Lock a process-global cache mutex, recovering cleanly if a prior panic
/// poisoned it rather than disabling caching for the life of the process.
fn lock_cache<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct ConfigKey {
    manifest_dir: PathBuf,
    manifest_path: Arc<PathBuf>,
}

type ConfigCache = Mutex<CacheTable<ConfigKey, FileStamp, Option<Arc<[String]>>>>;

type CrateConfig = (Option<Arc<[String]>>, Arc<PathBuf>);

/// `schema` from `[package.metadata.artemis]` in `<dir>/Cargo.toml`: a
/// string or a single-line array of strings. Cached per process while
/// Cargo.toml's stamp is unchanged (a long-lived proc-macro server, such
/// as rust-analyzer's, sees edits).
fn crate_schema(manifest_dir: &Path) -> Result<CrateConfig, String> {
    static CONFIG: OnceLock<ConfigCache> = OnceLock::new();
    let cache = CONFIG.get_or_init(Mutex::default);
    crate_schema_with(cache, manifest_dir, file_stamp, |path| {
        std::fs::read_to_string(path).map_err(|e| format!("cannot read {}: {e}", path.display()))
    })
}

fn crate_schema_with(
    cache: &ConfigCache,
    manifest_dir: &Path,
    mut stat: impl FnMut(&Path) -> Option<FileStamp>,
    mut read: impl FnMut(&Path) -> Result<String, String>,
) -> Result<CrateConfig, String> {
    // Fast path: reuse the cached `<dir>/Cargo.toml` PathBuf and check its
    // stamp with a single `stat` and zero path allocations.
    let (observed_gen, manifest_path, cached) = {
        let table = lock_cache(cache);
        if let Some(slot) = table
            .entries
            .iter()
            .find(|e| e.key.manifest_dir == manifest_dir)
        {
            let cached = match &slot.state {
                SlotState::Empty => None,
                SlotState::Ready { stamp, value } => Some((*stamp, value.clone())),
            };
            (slot.generation, Arc::clone(&slot.key.manifest_path), cached)
        } else {
            (
                table.absent_gen,
                Arc::new(manifest_dir.join("Cargo.toml")),
                None,
            )
        }
    };

    let pre_stamp = stat(&manifest_path);
    let (status, stamp_match) = match (&cached, pre_stamp) {
        (Some((cached_stamp, _)), Some(live)) if live == *cached_stamp => {
            (SlotStatus::Ready, StampMatch::Matched)
        }
        (Some(_), Some(_)) => (SlotStatus::Ready, StampMatch::Mismatched),
        (Some(_), None) => (SlotStatus::Ready, StampMatch::Unavailable),
        (None, Some(_)) => (SlotStatus::Empty, StampMatch::Mismatched),
        (None, None) => (SlotStatus::Empty, StampMatch::Unavailable),
    };
    if check_cached_hit(status, stamp_match) == LookupOutcome::Hit {
        let (_, found) = cached.expect("Hit only when Ready");
        return Ok((found, manifest_path));
    }

    let commit_err = |cache: &ConfigCache| {
        let mut table = lock_cache(cache);
        table.apply_commit(
            |k| k.manifest_dir == manifest_dir,
            || ConfigKey {
                manifest_dir: manifest_dir.to_owned(),
                manifest_path: Arc::clone(&manifest_path),
            },
            observed_gen,
            CommitEvent::LoadFailed,
            None,
        );
    };

    let text = match read(&manifest_path) {
        Ok(t) => t,
        Err(e) => {
            commit_err(cache);
            return Err(e);
        }
    };
    let found: Option<Arc<[String]>> = match parse_crate_config(&text) {
        Ok(parsed) => parsed.map(Arc::from),
        Err(e) => {
            commit_err(cache);
            return Err(e);
        }
    };

    let post_stamp = stat(&manifest_path);
    let verdict = verify_read_stamp(
        pre_stamp.is_some(),
        post_stamp.is_some(),
        pre_stamp == post_stamp,
    );
    let (event, payload) = match (verdict, pre_stamp) {
        (StampVerdict::Consistent, Some(verified)) => (
            CommitEvent::StoreConsistent,
            Some((verified, found.clone())),
        ),
        _ => (CommitEvent::StoreUncacheable, None),
    };
    {
        let mut table = lock_cache(cache);
        table.apply_commit(
            |k| k.manifest_dir == manifest_dir,
            || ConfigKey {
                manifest_dir: manifest_dir.to_owned(),
                manifest_path: Arc::clone(&manifest_path),
            },
            observed_gen,
            event,
            payload,
        );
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
    out: &mut Vec<(PathBuf, Option<FileStamp>)>,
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
    out: &mut Vec<(PathBuf, Option<FileStamp>)>,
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

struct SchemaKey {
    manifest_dir: PathBuf,
    paths: Vec<String>,
}

#[derive(Clone)]
struct SchemaValue {
    has_dir: bool,
    schema: Schema,
}

type SchemaCache = Mutex<CacheTable<SchemaKey, Stamp, SchemaValue>>;

/// Load and index `paths` (relative to `manifest_dir`), reusing the index
/// of an earlier expansion in the same compilation while no file changed.
fn load_cached(manifest_dir: &Path, paths: &[String]) -> Result<Schema, String> {
    static CACHE: OnceLock<SchemaCache> = OnceLock::new();
    let cache = CACHE.get_or_init(Mutex::default);
    load_cached_with(
        cache,
        manifest_dir,
        paths,
        regular_file_stamp,
        collect_files,
        |f, name| {
            std::fs::read_to_string(f).map_err(|e| format!("cannot read schema file {name}: {e}"))
        },
    )
}

fn lookup_schema_slot(
    cache: &SchemaCache,
    manifest_dir: &Path,
    paths: &[String],
) -> (u64, Option<(bool, Stamp, Schema)>) {
    let table = lock_cache(cache);
    if let Some(slot) = table
        .entries
        .iter()
        .find(|e| e.key.manifest_dir == manifest_dir && e.key.paths.as_slice() == paths)
    {
        let cached = match &slot.state {
            SlotState::Empty => None,
            SlotState::Ready { stamp, value } => {
                Some((value.has_dir, Arc::clone(stamp), value.schema.clone()))
            }
        };
        (slot.generation, cached)
    } else {
        (table.absent_gen, None)
    }
}

fn commit_schema_slot(
    cache: &SchemaCache,
    manifest_dir: &Path,
    paths: &[String],
    observed_gen: u64,
    event: CommitEvent,
    payload: Option<(Stamp, SchemaValue)>,
) {
    let mut table = lock_cache(cache);
    table.apply_commit(
        |k| k.manifest_dir == manifest_dir && k.paths.as_slice() == paths,
        || SchemaKey {
            manifest_dir: manifest_dir.to_owned(),
            paths: paths.to_vec(),
        },
        observed_gen,
        event,
        payload,
    );
}

fn check_file_only_stamp_hit(
    stamp: &[(PathBuf, FileStamp)],
    regular_stat: &mut impl FnMut(&Path) -> Option<FileStamp>,
) -> LookupOutcome {
    let mut stamp_match = StampMatch::Matched;
    for (p, expected) in stamp {
        match regular_stat(p) {
            None => {
                stamp_match = StampMatch::Unavailable;
                break;
            }
            Some(actual) if actual != *expected => {
                stamp_match = StampMatch::Mismatched;
                break;
            }
            Some(_) => {}
        }
    }
    check_cached_hit(SlotStatus::Ready, stamp_match)
}

struct CollectedSchemaFiles {
    roots: Vec<PathBuf>,
    root_ranges: Vec<std::ops::Range<usize>>,
    stamped: Vec<(PathBuf, Option<FileStamp>)>,
    saw_dir: bool,
}

fn collect_schema_files(
    manifest_dir: &Path,
    paths: &[String],
    collect: &mut impl FnMut(
        &Path,
        &mut Vec<(PathBuf, Option<FileStamp>)>,
        &mut bool,
    ) -> Result<(), String>,
) -> Result<CollectedSchemaFiles, String> {
    let roots: Vec<PathBuf> = paths.iter().map(|p| manifest_dir.join(p)).collect();
    let mut stamped = Vec::new();
    let mut saw_dir = false;
    // Errors name files the way the user wrote their paths.
    let mut root_ranges = Vec::with_capacity(roots.len());
    for (given, root) in paths.iter().zip(&roots) {
        let before = stamped.len();
        collect(root, &mut stamped, &mut saw_dir).map_err(|e| {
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
    Ok(CollectedSchemaFiles {
        roots,
        root_ranges,
        stamped,
        saw_dir,
    })
}

fn read_and_parse_schema_files(
    paths: &[String],
    collected: &CollectedSchemaFiles,
    read: &mut impl FnMut(&Path, &str) -> Result<String, String>,
) -> Result<SchemaIndex, String> {
    let mut texts = Vec::with_capacity(collected.stamped.len());
    for ((given, root), range) in paths
        .iter()
        .zip(&collected.roots)
        .zip(&collected.root_ranges)
    {
        for (f, _) in &collected.stamped[range.clone()] {
            let name = match f.strip_prefix(root) {
                Ok(rest) if !rest.as_os_str().is_empty() => {
                    format!("{}/{}", given.trim_end_matches('/'), rest.display())
                }
                _ => given.clone(),
            };
            let text = read(f, &name)?;
            texts.push((name, text));
        }
    }
    let sources: Vec<(&str, &str)> = texts
        .iter()
        .map(|(n, t)| (n.as_str(), t.as_str()))
        .collect();
    SchemaIndex::parse(&sources).map_err(|e| format!("invalid SDL: {e}"))
}

fn load_cached_with(
    cache: &SchemaCache,
    manifest_dir: &Path,
    paths: &[String],
    mut regular_stat: impl FnMut(&Path) -> Option<FileStamp>,
    mut collect: impl FnMut(
        &Path,
        &mut Vec<(PathBuf, Option<FileStamp>)>,
        &mut bool,
    ) -> Result<(), String>,
    mut read: impl FnMut(&Path, &str) -> Result<String, String>,
) -> Result<Schema, String> {
    // Fast path: for file-only entries, verify each cached file's stamp
    // with one `metadata` call and zero path/Vec/String allocations.
    let (observed_gen, cached) = lookup_schema_slot(cache, manifest_dir, paths);
    if let Some((false, ref stamp, ref schema)) = cached
        && check_file_only_stamp_hit(stamp, &mut regular_stat) == LookupOutcome::Hit
    {
        return Ok(schema.clone());
    }

    let collected = match collect_schema_files(manifest_dir, paths, &mut collect) {
        Ok(c) => c,
        Err(e) => {
            commit_schema_slot(
                cache,
                manifest_dir,
                paths,
                observed_gen,
                CommitEvent::LoadFailed,
                None,
            );
            return Err(e);
        }
    };

    let pre_stamps: Option<Vec<(PathBuf, FileStamp)>> = collected
        .stamped
        .iter()
        .map(|(p, s)| s.map(|fs| (p.clone(), fs)))
        .collect();
    if let Some((_, ref cached_stamp, ref schema)) = cached {
        let stamp_match = match &pre_stamps {
            None => StampMatch::Unavailable,
            Some(ps) if cached_stamp.as_ref() == ps.as_slice() => StampMatch::Matched,
            Some(_) => StampMatch::Mismatched,
        };
        if check_cached_hit(SlotStatus::Ready, stamp_match) == LookupOutcome::Hit {
            return Ok(schema.clone());
        }
    }

    let index = match read_and_parse_schema_files(paths, &collected, &mut read) {
        Ok(idx) => idx,
        Err(e) => {
            commit_schema_slot(
                cache,
                manifest_dir,
                paths,
                observed_gen,
                CommitEvent::LoadFailed,
                None,
            );
            return Err(e);
        }
    };

    // Post-read stamp verification: only cache if every read file still has
    // the exact same valid stamp as before reading (prevents TOCTOU pairs).
    let post_stamps: Option<Vec<(PathBuf, FileStamp)>> = collected
        .stamped
        .iter()
        .map(|(p, _)| regular_stat(p).map(|fs| (p.clone(), fs)))
        .collect();
    let stamps_equal = match (&pre_stamps, &post_stamps) {
        (Some(pre), Some(post)) => pre == post,
        _ => false,
    };
    let verdict = verify_read_stamp(pre_stamps.is_some(), post_stamps.is_some(), stamps_equal);

    let files: Vec<PathBuf> = collected.stamped.into_iter().map(|(p, _)| p).collect();
    let schema = Schema {
        index: Arc::new(index),
        files: Arc::new(files),
    };
    let (event, payload) = match (verdict, pre_stamps) {
        (StampVerdict::Consistent, Some(verified)) => (
            CommitEvent::StoreConsistent,
            Some((
                Arc::from(verified),
                SchemaValue {
                    has_dir: collected.saw_dir,
                    schema: schema.clone(),
                },
            )),
        ),
        _ => (CommitEvent::StoreUncacheable, None),
    };
    commit_schema_slot(cache, manifest_dir, paths, observed_gen, event, payload);
    Ok(schema)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    fn stamp(secs: u64, len: u64) -> FileStamp {
        FileStamp {
            modified: SystemTime::UNIX_EPOCH + Duration::from_secs(secs),
            len,
        }
    }

    /// Exhaustive table-driven pinning test asserting that `check_cached_hit`
    /// (6 rows), `verify_read_stamp` (8 rows), and `transition_slot` (12 rows)
    /// agree row-for-row with `spec/MacroSdlCache.tla`.
    #[test]
    fn cache_state_machine_tables_agree_with_model() {
        let statuses = [SlotStatus::Empty, SlotStatus::Ready];
        let matches = [
            StampMatch::Matched,
            StampMatch::Mismatched,
            StampMatch::Unavailable,
        ];
        let mut hit_rows = 0;
        for status in statuses {
            for stamp_match in matches {
                hit_rows += 1;
                let expected = if status == SlotStatus::Ready && stamp_match == StampMatch::Matched
                {
                    LookupOutcome::Hit
                } else {
                    LookupOutcome::Reload
                };
                assert_eq!(
                    check_cached_hit(status, stamp_match),
                    expected,
                    "check_cached_hit({status:?}, {stamp_match:?})"
                );
            }
        }
        assert_eq!(hit_rows, 6);

        let mut verify_rows = 0;
        for pre_valid in [false, true] {
            for post_valid in [false, true] {
                for stamps_equal in [false, true] {
                    verify_rows += 1;
                    let expected = if pre_valid && post_valid && stamps_equal {
                        StampVerdict::Consistent
                    } else {
                        StampVerdict::Uncacheable
                    };
                    assert_eq!(
                        verify_read_stamp(pre_valid, post_valid, stamps_equal),
                        expected,
                        "verify_read_stamp({pre_valid}, {post_valid}, {stamps_equal})"
                    );
                }
            }
        }
        assert_eq!(verify_rows, 8);

        let events = [
            CommitEvent::StoreConsistent,
            CommitEvent::StoreUncacheable,
            CommitEvent::LoadFailed,
        ];
        let mut slot_rows = 0;
        for status in statuses {
            for gen_matches in [false, true] {
                for event in events {
                    slot_rows += 1;
                    let expected = match (status, gen_matches, event) {
                        (_, false, _) => SlotTransition {
                            next_status: status,
                            action: SlotAction::Ignore,
                        },
                        (
                            SlotStatus::Empty | SlotStatus::Ready,
                            true,
                            CommitEvent::StoreConsistent,
                        ) => SlotTransition {
                            next_status: SlotStatus::Ready,
                            action: SlotAction::WriteAndBump,
                        },
                        (
                            SlotStatus::Ready,
                            true,
                            CommitEvent::StoreUncacheable | CommitEvent::LoadFailed,
                        ) => SlotTransition {
                            next_status: SlotStatus::Empty,
                            action: SlotAction::InvalidateAndBump,
                        },
                        (
                            SlotStatus::Empty,
                            true,
                            CommitEvent::StoreUncacheable | CommitEvent::LoadFailed,
                        ) => SlotTransition {
                            next_status: SlotStatus::Empty,
                            action: SlotAction::Ignore,
                        },
                    };
                    assert_eq!(
                        transition_slot(status, gen_matches, event),
                        expected,
                        "transition_slot({status:?}, {gen_matches}, {event:?})"
                    );
                }
            }
        }
        assert_eq!(slot_rows, 12);
    }

    /// Bug 1 (`NoStaleOverwrite`): a slower thread reading v1 must not overwrite
    /// a newer v2 entry committed by a concurrent thread in `CONFIG`.
    #[test]
    fn config_concurrent_stale_overwrite_does_not_regress() {
        let cache = Arc::new(ConfigCache::default());
        let dir = PathBuf::from("/virtual/crate");
        let (t1_read_done_tx, t1_read_done_rx) = mpsc::channel();
        let (t2_done_tx, t2_done_rx) = mpsc::channel();

        let c1 = Arc::clone(&cache);
        let d1 = dir.clone();
        let t1 = std::thread::spawn(move || {
            crate_schema_with(
                &c1,
                &d1,
                |_| Some(stamp(1, 10)),
                |_| {
                    t1_read_done_tx.send(()).unwrap();
                    t2_done_rx.recv().unwrap();
                    Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned())
                },
            )
            .unwrap()
        });

        t1_read_done_rx.recv().unwrap();

        // Thread 2 reads newer v2 and commits it first.
        let (found2, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(2, 20)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v2.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found2.as_deref(), Some(&["v2.graphql".to_owned()][..]));

        // Let thread 1 finish its stale commit.
        t2_done_tx.send(()).unwrap();
        let _ = t1.join().unwrap();

        // A subsequent lookup at v2 must be a cache HIT returning v2 (not regressed to v1).
        let reads = AtomicUsize::new(0);
        let (found3, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(2, 20)),
            |_| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("[package.metadata.artemis]\nschema = \"v2.graphql\"\n".to_owned())
            },
        )
        .unwrap();
        assert_eq!(found3.as_deref(), Some(&["v2.graphql".to_owned()][..]));
        assert_eq!(
            reads.load(Ordering::SeqCst),
            0,
            "stale thread overwrote v2 cache entry with v1"
        );
    }

    /// Bug 1 (`NoStaleOverwrite`): a slower thread reading v1 must not overwrite
    /// a newer v2 entry committed by a concurrent thread in `CACHE`.
    #[test]
    fn schema_concurrent_stale_overwrite_does_not_regress() {
        let cache = Arc::new(SchemaCache::default());
        let dir = PathBuf::from("/virtual/crate");
        let paths = vec!["schema.graphql".to_owned()];
        let (t1_read_done_tx, t1_read_done_rx) = mpsc::channel();
        let (t2_done_tx, t2_done_rx) = mpsc::channel();

        let c1 = Arc::clone(&cache);
        let d1 = dir.clone();
        let p1 = paths.clone();
        let t1 = std::thread::spawn(move || {
            load_cached_with(
                &c1,
                &d1,
                &p1,
                |_| Some(stamp(1, 10)),
                |root, out, _| {
                    out.push((root.to_owned(), Some(stamp(1, 10))));
                    Ok(())
                },
                |_, _| {
                    t1_read_done_tx.send(()).unwrap();
                    t2_done_rx.recv().unwrap();
                    Ok("type Query { v1: Int }".to_owned())
                },
            )
            .unwrap()
        });

        t1_read_done_rx.recv().unwrap();

        // Thread 2 loads and commits newer v2 first.
        let s2 = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(2, 20)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(2, 20))));
                Ok(())
            },
            |_, _| Ok("type Query { v2: Int }".to_owned()),
        )
        .unwrap();
        assert!(s2.index.get("Query").unwrap().field("v2").is_some());

        // Let thread 1 finish its stale commit.
        t2_done_tx.send(()).unwrap();
        let _ = t1.join().unwrap();

        // Subsequent lookup at v2 must HIT cached v2 (no reload, no regression).
        let reads = AtomicUsize::new(0);
        let s3 = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(2, 20)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(2, 20))));
                Ok(())
            },
            |_, _| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("type Query { v2: Int }".to_owned())
            },
        )
        .unwrap();
        assert!(s3.index.get("Query").unwrap().field("v2").is_some());
        assert_eq!(
            reads.load(Ordering::SeqCst),
            0,
            "stale thread overwrote v2 schema cache entry with v1"
        );
    }

    /// Bug 2 (`CacheStampMatchesContent`): concurrent edit between stat and read
    /// must not cache `(old_stamp, new_content)` in `CONFIG`.
    #[test]
    fn config_stat_before_read_toctou_does_not_cache_mismatched_pair() {
        let cache = ConfigCache::default();
        let dir = PathBuf::from("/virtual/crate");
        let stat_calls = AtomicUsize::new(0);
        // Pre-read stat sees stamp 1; disk mutates to stamp 2 before read_to_string.
        let (found, _) = crate_schema_with(
            &cache,
            &dir,
            |_| {
                let n = stat_calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    Some(stamp(1, 10))
                } else {
                    Some(stamp(2, 20))
                }
            },
            |_| Ok("[package.metadata.artemis]\nschema = \"v2.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found.as_deref(), Some(&["v2.graphql".to_owned()][..]));

        // If `(stamp 1, v2)` was mistakenly cached, a lookup observing stamp 1 would
        // get a false hit returning `v2`!
        let (found2, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(1, 10)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(
            found2.as_deref(),
            Some(&["v1.graphql".to_owned()][..]),
            "TOCTOU cached mismatched (stamp 1, v2) pair"
        );
    }

    /// Bug 2 (`CacheStampMatchesContent`): concurrent edit between `collect_files`
    /// and `read_to_string` must not cache `(old_stamp, new_content)` in `CACHE`.
    #[test]
    fn schema_stat_before_read_toctou_does_not_cache_mismatched_pair() {
        let cache = SchemaCache::default();
        let dir = PathBuf::from("/virtual/crate");
        let paths = vec!["schema.graphql".to_owned()];

        // collect_files captures stamp 1; disk mutates to stamp 2 before read_to_string.
        let s = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(2, 20)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(1, 10))));
                Ok(())
            },
            |_, _| Ok("type Query { v2: Int }".to_owned()),
        )
        .unwrap();
        assert!(s.index.get("Query").unwrap().field("v2").is_some());

        // A lookup observing stamp 1 must NOT get a false hit returning v2!
        let s2 = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(1, 10)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(1, 10))));
                Ok(())
            },
            |_, _| Ok("type Query { v1: Int }".to_owned()),
        )
        .unwrap();
        assert!(
            s2.index.get("Query").unwrap().field("v1").is_some(),
            "TOCTOU cached mismatched (stamp 1, v2) schema pair"
        );
    }

    /// Bug 3 (`NoSentinelStampCached` + `NoFalseHitOnMissingOrUnreadable`):
    /// transient `metadata()` failure producing `None` followed by successful
    /// read must not cache a sentinel and cause a false hit when the file is later deleted.
    #[test]
    fn config_failed_metadata_never_caches_sentinel_or_false_hits_on_delete() {
        let cache = ConfigCache::default();
        let dir = PathBuf::from("/virtual/crate");

        // Call 1: metadata() transiently fails -> None, read_to_string succeeds.
        let (found1, _) = crate_schema_with(
            &cache,
            &dir,
            |_| None,
            |_| Ok("[package.metadata.artemis]\nschema = \"a.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found1.as_deref(), Some(&["a.graphql".to_owned()][..]));

        // Call 2: file is deleted (metadata() fails -> None, read fails).
        let res2 = crate_schema_with(
            &cache,
            &dir,
            |_| None,
            |_| Err("cannot read Cargo.toml: not found".to_owned()),
        );
        assert!(
            res2.is_err(),
            "deleted Cargo.toml got a false cache hit via unavailable stamp"
        );
    }

    /// Bug 4a (`NoStaleEntryRetainedOnError`): an error reloading a previously
    /// cached `CONFIG` entry must invalidate the stale entry.
    #[test]
    fn config_error_evicts_stale_entry() {
        let cache = ConfigCache::default();
        let dir = PathBuf::from("/virtual/crate");

        // Populate cache at stamp 1.
        let (found1, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(1, 10)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found1.as_deref(), Some(&["v1.graphql".to_owned()][..]));

        // Disk is edited to invalid config (stamp 2) -> reload fails.
        let err = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(2, 20)),
            |_| Ok("[package.metadata.artemis]\nschema = 123\n".to_owned()),
        );
        assert!(err.is_err());

        // Even if a subsequent check sees stamp 1 again (e.g. coarse mtime / revert),
        // the stale entry must have been evicted so read is invoked.
        let reads = AtomicUsize::new(0);
        let _ = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(1, 10)),
            |_| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned())
            },
        )
        .unwrap();
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "stale CONFIG entry was retained after an error"
        );
    }

    /// Bug 4a (`NoStaleEntryRetainedOnError`): an error reloading a previously
    /// cached `CACHE` entry must invalidate the stale entry.
    #[test]
    fn schema_error_evicts_stale_entry() {
        let cache = SchemaCache::default();
        let dir = PathBuf::from("/virtual/crate");
        let paths = vec!["schema.graphql".to_owned()];

        // Populate cache at stamp 1.
        let _ = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(1, 10)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(1, 10))));
                Ok(())
            },
            |_, _| Ok("type Query { v1: Int }".to_owned()),
        )
        .unwrap();

        // Disk is edited to invalid SDL (stamp 2) -> reload fails.
        let err = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(2, 20)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(2, 20))));
                Ok(())
            },
            |_, _| Ok("type Query { broken".to_owned()),
        );
        assert!(err.is_err());

        // Subsequent check seeing stamp 1 must reload (stale entry evicted).
        let reads = AtomicUsize::new(0);
        let _ = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(1, 10)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(1, 10))));
                Ok(())
            },
            |_, _| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("type Query { v1: Int }".to_owned())
            },
        )
        .unwrap();
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "stale CACHE entry was retained after an error"
        );
    }

    /// A stale thread whose reload fails after another thread already committed
    /// a newer valid entry must NOT evict the newer valid entry.
    #[test]
    fn stale_error_does_not_evict_newer_commit() {
        let cache = Arc::new(ConfigCache::default());
        let dir = PathBuf::from("/virtual/crate");
        let _ = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(1, 10)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned()),
        )
        .unwrap();

        let (t1_started_tx, t1_started_rx) = mpsc::channel();
        let (t2_done_tx, t2_done_rx) = mpsc::channel();
        let c1 = Arc::clone(&cache);
        let d1 = dir.clone();
        let t1 = std::thread::spawn(move || {
            crate_schema_with(
                &c1,
                &d1,
                |_| Some(stamp(2, 20)),
                |_| {
                    t1_started_tx.send(()).unwrap();
                    t2_done_rx.recv().unwrap();
                    Err("transient read error on v2".to_owned())
                },
            )
        });

        t1_started_rx.recv().unwrap();

        // Thread 2 commits valid v3 while thread 1 is paused before failing.
        let (found3, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(3, 30)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v3.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found3.as_deref(), Some(&["v3.graphql".to_owned()][..]));

        t2_done_tx.send(()).unwrap();
        assert!(t1.join().unwrap().is_err());

        // Cached v3 must still be intact (HIT, 0 reads).
        let reads = AtomicUsize::new(0);
        let (found_hit, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(3, 30)),
            |_| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("[package.metadata.artemis]\nschema = \"v3.graphql\"\n".to_owned())
            },
        )
        .unwrap();
        assert_eq!(found_hit.as_deref(), Some(&["v3.graphql".to_owned()][..]));
        assert_eq!(reads.load(Ordering::SeqCst), 0);
    }

    /// Bug 4b (`PoisonDoesNotDisableCache`): a poisoned `CONFIG` mutex must
    /// recover instead of silently disabling caching forever.
    #[test]
    fn config_poisoned_mutex_recovers_and_caches() {
        let cache = Arc::new(ConfigCache::default());
        let poison_ref = Arc::clone(&cache);
        let _ = std::thread::spawn(move || {
            let _guard = poison_ref.lock().unwrap();
            panic!("intentional poison");
        })
        .join();
        assert!(cache.is_poisoned());

        let dir = PathBuf::from("/virtual/crate");
        let reads = AtomicUsize::new(0);
        for _ in 0..2 {
            let _ = crate_schema_with(
                &cache,
                &dir,
                |_| Some(stamp(1, 10)),
                |_| {
                    reads.fetch_add(1, Ordering::SeqCst);
                    Ok("[package.metadata.artemis]\nschema = \"a.graphql\"\n".to_owned())
                },
            )
            .unwrap();
        }
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "poisoned CONFIG mutex disabled caching permanently"
        );
    }

    /// Bug 4b (`PoisonDoesNotDisableCache`): a poisoned `CACHE` mutex must
    /// recover instead of silently disabling caching forever.
    #[test]
    fn schema_poisoned_mutex_recovers_and_caches() {
        let cache = Arc::new(SchemaCache::default());
        let poison_ref = Arc::clone(&cache);
        let _ = std::thread::spawn(move || {
            let _guard = poison_ref.lock().unwrap();
            panic!("intentional poison");
        })
        .join();
        assert!(cache.is_poisoned());

        let dir = PathBuf::from("/virtual/crate");
        let paths = vec!["schema.graphql".to_owned()];
        let reads = AtomicUsize::new(0);
        for _ in 0..2 {
            let _ = load_cached_with(
                &cache,
                &dir,
                &paths,
                |_| Some(stamp(1, 10)),
                |root, out, _| {
                    out.push((root.to_owned(), Some(stamp(1, 10))));
                    Ok(())
                },
                |_, _| {
                    reads.fetch_add(1, Ordering::SeqCst);
                    Ok("type Query { ok: Int }".to_owned())
                },
            )
            .unwrap();
        }
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "poisoned CACHE mutex disabled caching permanently"
        );
    }

    /// Cache table respects `max_entries` bound and rejects pre-eviction stale
    /// commits via `absent_gen`.
    #[test]
    fn cache_table_eviction_bounds_growth_and_rejects_pre_eviction_commit() {
        let mut table: CacheTable<usize, u64, u64> = CacheTable::new(2);
        let gen0 = table.absent_gen;

        table.apply_commit(
            |&k| k == 1,
            || 1,
            gen0,
            CommitEvent::StoreConsistent,
            Some((1, 10)),
        );
        table.apply_commit(
            |&k| k == 2,
            || 2,
            gen0,
            CommitEvent::StoreConsistent,
            Some((2, 20)),
        );
        assert_eq!(table.entries.len(), 2);
        let key1_gen = table.entries[0].generation;

        // Inserting key 3 evicts key 1 and bumps absent_gen.
        table.apply_commit(
            |&k| k == 3,
            || 3,
            gen0,
            CommitEvent::StoreConsistent,
            Some((3, 30)),
        );
        assert_eq!(table.entries.len(), 2);
        assert!(table.entries.iter().all(|e| e.key != 1));

        // A stale commit for evicted key 1 (carrying key1_gen or gen0) is ignored.
        table.apply_commit(
            |&k| k == 1,
            || 1,
            key1_gen,
            CommitEvent::StoreConsistent,
            Some((1, 99)),
        );
        table.apply_commit(
            |&k| k == 1,
            || 1,
            gen0,
            CommitEvent::StoreConsistent,
            Some((1, 99)),
        );
        assert!(table.entries.iter().all(|e| e.key != 1));
    }
}
