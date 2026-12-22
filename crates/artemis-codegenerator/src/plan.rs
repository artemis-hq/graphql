//! From the merged schema and the configuration to a plan of every Rust
//! item to emit: names (with keyword escaping and collision suffixes),
//! Rust types (nullability, lists, boxes that break recursive types),
//! which fields are struct fields and which are resolver methods, entity
//! keys, argument structs and traits.

use std::fmt::Write as _;

use artemis_core::Value;
use artemis_parser::{self as ast, OperationType};

use crate::arena::{IdxRange, StrArena, Sym};
use crate::classify::{FieldFacts, FieldRole, classify};
use crate::config::{Config, FieldMode, Layout};
use crate::error::Diagnostic;
use crate::hash::{FxBuildHasher, FxHashMap, FxHashSet};
use crate::model::{self, Kind, Model, Pos, TypeDef, TypeRef};
use crate::naming::{
    LocalNamer, Namer, RenameConflict, TypeName, decide_type_names, escape_field_ident_in_place,
    escape_type_ident_in_place, push_pascal_case, push_snake_case,
};
use crate::paths::{Paths, Rt};
use crate::source::Source;

/// How an input field's default value is emitted in `FromValue`.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DefaultExpr<'a> {
    /// Direct Rust expression of the field's type, passed to
    /// `artemis_server::input_field_or_else` with zero `Value` round-trip.
    Typed(Sym),
    /// Fallback GraphQL `Value` decoded through `FromValue` (for custom
    /// scalars or mapped types whose Rust constructor is unknown).
    Value(&'a Value),
}

/// How a generated object struct field converts in `TypedObject::field` and
/// `TypedObject::take_field`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FieldValueKind {
    /// Known to implement both `AsFieldValue` and `TakeFieldValue`.
    AsAndTake,
    /// Known to implement `AsFieldValue` only (e.g. a direct generated struct
    /// or abstract enum).
    AsOnly,
    /// Custom scalar or mapped type wrapped in `Option` or `Vec`
    /// (`TakeFieldValue` moves it without cloning; `field` clones).
    CloneAsTake,
    /// Custom scalar or mapped type without a guaranteed `AsFieldValue` /
    /// `TakeFieldValue` implementation.
    CloneOnly,
}

/// How a field of a generated object struct can be moved out in a generated
/// `impl TakeFieldValue for Object`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FieldTakeKind {
    /// Copyable primitive or `Copy` generated enum (`self.field`).
    Copy,
    /// `Default`-movable container (`String`, `Id`, `Vec`, `Option`,
    /// `OrderedMap`): `::core::mem::take(&mut self.field)`.
    MemTake,
    /// `artemis_server::Value`: `::core::mem::replace(&mut self.field, Value::Null)`.
    ReplaceNull,
    /// Not known to be trivially movable/copyable (disables `impl TakeFieldValue`
    /// on the enclosing struct).
    Unsupported,
}

/// A struct field (or a `oneOf` variant): its GraphQL name, Rust name and
/// type, docs and default.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FieldItem<'a> {
    pub(crate) key: &'a str,
    pub(crate) rust: Sym,
    pub(crate) ty: Sym,
    /// How this field converts in `TypedObject::field` / `take_field`.
    pub(crate) value_kind: FieldValueKind,
    /// How this field moves out in `impl TakeFieldValue for EnclosingStruct`.
    pub(crate) take_kind: FieldTakeKind,
    pub(crate) description: Option<&'a str>,
    pub(crate) default_text: Option<&'a str>,
    /// `true` for fields added via `Config::extra_field`.
    pub(crate) extra_doc: bool,
    pub(crate) deprecated: Option<&'a str>,
    pub(crate) default: Option<DefaultExpr<'a>>,
}

#[derive(Debug)]
pub(crate) struct ScalarItem<'a> {
    pub(crate) name: &'a str,
    pub(crate) kind: Kind,
    pub(crate) mapped: bool,
    pub(crate) rust: Sym,
    pub(crate) target: &'a str,
    pub(crate) description: Option<&'a str>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct EnumValueItem<'a> {
    pub(crate) name: &'a str,
    pub(crate) rust: Sym,
    pub(crate) description: Option<&'a str>,
    pub(crate) deprecated: Option<&'a str>,
}

#[derive(Debug)]
pub(crate) struct EnumItem<'a> {
    pub(crate) name: &'a str,
    pub(crate) rust: Sym,
    pub(crate) description: Option<&'a str>,
    pub(crate) attrs: Vec<&'a str>,
    pub(crate) values: IdxRange,
}

/// The role of a generated struct or `@oneOf` input enum.
///
/// Replaces the former `one_of: bool`, `resolved_by: Option<...>`, and the
/// external `input: bool` flag in `emit.rs`, making illegal combinations
/// unrepresentable.
#[derive(Debug, Clone, Copy)]
pub(crate) enum StructKind {
    /// A regular GraphQL input object (`pub struct`).
    Input,
    /// A `@oneOf` GraphQL input object (`pub enum`).
    OneOfInput,
    /// A GraphQL object type (`pub struct`), with its resolver trait and
    /// resolved field names if any.
    Object {
        resolved_by: Option<(Sym, IdxRange)>,
    },
}

/// An input object (struct), `@oneOf` input object (enum), or object type's
/// struct.
#[derive(Debug)]
pub(crate) struct StructItem<'a> {
    pub(crate) name: &'a str,
    pub(crate) rust: Sym,
    pub(crate) description: Option<&'a str>,
    pub(crate) attrs: Vec<&'a str>,
    pub(crate) fields: IdxRange,
    pub(crate) kind: StructKind,
    /// `Box<Self>` appears in a recursive type: implement the conversions
    /// for it.
    pub(crate) boxed: bool,
    /// Embedded as a non-null, non-list field of another generated object and
    /// all of its fields can be moved out without cloning: emit `impl
    /// TakeFieldValue`.
    pub(crate) takeable: bool,
}

#[derive(Debug)]
pub(crate) struct AbstractItem<'a> {
    pub(crate) name: &'a str,
    pub(crate) rust: Sym,
    pub(crate) is_union: bool,
    pub(crate) description: Option<&'a str>,
    pub(crate) attrs: Vec<&'a str>,
    /// Range into `Plan::abstract_members`: `(GraphQL type, Rust variant/type)`.
    pub(crate) members: IdxRange,
    /// `Box<Self>` appears in a recursive type (see [`StructItem::boxed`]).
    pub(crate) boxed: bool,
    /// Every concrete member is a generated `TypedObject` (not `Config::map_type`),
    /// so `IntoValue` already carries `__typename` without `with_typename`.
    pub(crate) all_typed: bool,
}

#[derive(Debug)]
pub(crate) enum KeyShape<'a> {
    /// Range into `Plan::all_fields`.
    Struct(IdxRange),
    /// One variant per resolvable `@key`: (variant, the key's `fields`
    /// selection, range into `Plan::all_fields`).
    Enum(Vec<(Sym, &'a str, IdxRange)>),
}

#[derive(Debug)]
pub(crate) enum KeyDoc<'a> {
    Single(&'a str),
    Multiple(Vec<&'a str>),
    Nested { owner: &'a str, field: &'a str },
}

#[derive(Debug)]
pub(crate) struct KeyItem<'a> {
    /// The GraphQL type whose fields the key reads (for error messages).
    pub(crate) type_name: &'a str,
    pub(crate) rust: Sym,
    pub(crate) doc: KeyDoc<'a>,
    /// Every leaf field of this key is `Eq + Hash` (so the key can derive
    /// `Eq, Hash` when `PartialEq` is derived).
    pub(crate) hashable: bool,
    pub(crate) shape: KeyShape<'a>,
    /// The entity's top-level key (read from a representation), not a
    /// nested selection.
    pub(crate) top_level: bool,
}

#[derive(Debug)]
pub(crate) struct ArgsItem<'a> {
    pub(crate) type_name: &'a str,
    pub(crate) field_name: &'a str,
    pub(crate) rust: Sym,
    pub(crate) description: Option<&'a str>,
    pub(crate) attrs: Vec<&'a str>,
    pub(crate) fields: IdxRange,
}

/// The execution role of a generated resolver trait method.
///
/// Replaces the former four independent fields (`subscription`, `stream`,
/// `item_ty`, `event`), making illegal combinations unrepresentable.
#[derive(Debug)]
pub(crate) enum MethodKind<'a> {
    /// A regular field resolver returning `ret` (sync or async).
    Plain,
    /// A list-stream resolver (`Config::list_stream` / `list_stream_async`):
    /// the method returns `impl Stream<Item: StreamItem<ret>>`, `ret` being
    /// the Rust type of `item_ty`, and is registered with `resolver` (or
    /// `list_stream_impl` when async).
    ListStream { item_ty: TypeRef },
    /// A field of the subscription root: the method returns the field's
    /// event stream (`impl Stream<Item: StreamItem<item>>`) and is registered
    /// as a subscribe resolver (plus `.subscription_event*` when `event` is
    /// `Some`).
    Subscription { event: Option<EventMethod<'a>> },
}

impl<'a> MethodKind<'a> {
    #[inline]
    pub(crate) const fn is_stream(&self) -> bool {
        matches!(self, Self::ListStream { .. } | Self::Subscription { .. })
    }

    #[inline]
    pub(crate) const fn event(&self) -> Option<EventMethod<'a>> {
        match *self {
            Self::Subscription { event } => event,
            Self::Plain | Self::ListStream { .. } => None,
        }
    }
}

#[derive(Debug)]
pub(crate) struct Method<'a> {
    pub(crate) field: &'a str,
    pub(crate) rust: Sym,
    pub(crate) description: Option<&'a str>,
    pub(crate) graphql_ty: &'a TypeRef,
    pub(crate) deprecated: Option<&'a str>,
    pub(crate) args: Option<Sym>,
    pub(crate) ret: Sym,
    pub(crate) is_async: bool,
    pub(crate) kind: MethodKind<'a>,
}

/// The per-event method of a subscription field.
#[derive(Debug, Clone, Copy)]
pub(crate) struct EventMethod<'a> {
    /// The method's name (`{field}_event`).
    pub(crate) rust: Sym,
    /// The Rust type of the source events.
    pub(crate) ty: &'a str,
    pub(crate) is_async: bool,
}

#[derive(Debug)]
pub(crate) enum TraitKind {
    /// Field resolvers; `parent` is `None` for roots and `Some(rust_type)`
    /// (`parent: &T`, read via `Ctx::parent::<T>()`) for non-root objects.
    Fields {
        is_root: bool,
        parent: Option<Sym>,
        methods: IdxRange,
    },
    /// The reference resolver of an entity.
    Entity {
        key: Sym,
        ret: Sym,
        is_async: bool,
        /// The type has `@external` fields: the method also gets the
        /// representation, which carries the ones `@requires` asks for.
        representation: bool,
    },
}

#[derive(Debug)]
pub(crate) struct TraitItem<'a> {
    pub(crate) type_name: &'a str,
    pub(crate) rust: Sym,
    pub(crate) register_fn: Sym,
    pub(crate) kind: TraitKind,
}

/// An SDL source as the generated registration embeds it.
#[derive(Debug, Clone)]
pub(crate) enum SdlEmbed<'a> {
    /// `include_str!(path)`.
    File { name: &'a str, include: String },
    /// A string literal.
    Text { name: &'a str, text: &'a str },
}

/// Everything to emit.
#[derive(Debug)]
pub(crate) struct Plan<'a> {
    pub(crate) arena: StrArena,
    pub(crate) model_arena: &'a StrArena,
    pub(crate) paths: Paths,
    pub(crate) layout: Layout,
    pub(crate) derives: &'a [String],
    pub(crate) enum_derives: &'a [String],
    pub(crate) scalars: Vec<ScalarItem<'a>>,
    pub(crate) enums: Vec<EnumItem<'a>>,
    pub(crate) inputs: Vec<StructItem<'a>>,
    pub(crate) objects: Vec<StructItem<'a>>,
    pub(crate) abstracts: Vec<AbstractItem<'a>>,
    pub(crate) keys: Vec<KeyItem<'a>>,
    pub(crate) args: Vec<ArgsItem<'a>>,
    pub(crate) traits: Vec<TraitItem<'a>>,
    pub(crate) coercions: Vec<(&'a str, &'a str, &'a str)>,
    pub(crate) properties: Vec<(&'a str, &'a str)>,
    pub(crate) sdl: Vec<SdlEmbed<'a>>,
    // Flat arena pools indexed by `IdxRange` on the items above.
    pub(crate) all_fields: Vec<FieldItem<'a>>,
    pub(crate) all_enum_values: Vec<EnumValueItem<'a>>,
    pub(crate) all_methods: Vec<Method<'a>>,
    pub(crate) all_members: Vec<(&'a str, Sym)>,
    pub(crate) all_resolved: Vec<&'a str>,
}

impl<'a> Plan<'a> {
    #[inline]
    pub(crate) fn str(&self, sym: Sym) -> &str {
        self.arena.get(sym)
    }

    #[inline]
    pub(crate) fn fields(&self, range: IdxRange) -> &[FieldItem<'a>] {
        &self.all_fields[range.range()]
    }

    #[inline]
    pub(crate) fn enum_values(&self, range: IdxRange) -> &[EnumValueItem<'a>] {
        &self.all_enum_values[range.range()]
    }

    #[inline]
    pub(crate) fn methods(&self, range: IdxRange) -> &[Method<'a>] {
        &self.all_methods[range.range()]
    }

    #[inline]
    pub(crate) fn members(&self, range: IdxRange) -> &[(&'a str, Sym)] {
        &self.all_members[range.range()]
    }

    #[inline]
    pub(crate) fn resolved(&self, range: IdxRange) -> &[&'a str] {
        &self.all_resolved[range.range()]
    }
}

/// Edit distance, for "did you mean" hints.
fn distance(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.chars().enumerate() {
        let mut cur = vec![i + 1; b.len() + 1];
        for (j, cb) in b.iter().enumerate() {
            let cost = usize::from(ca != *cb);
            cur[j + 1] = (prev[j] + cost).min(prev[j + 1] + 1).min(cur[j] + 1);
        }
        prev = cur;
    }
    prev[b.len()]
}

/// "did you mean `x`?" for the closest candidate within a small distance.
pub(crate) fn did_you_mean<'a>(
    name: &str,
    candidates: impl Iterator<Item = &'a str>,
) -> Option<String> {
    let lower = name.to_lowercase();
    candidates
        .map(|c| (distance(&lower, &c.to_lowercase()), c))
        .filter(|(d, c)| *d <= 2.max(name.len() / 4) && *c != name)
        .min()
        .map(|(_, c)| format!("did you mean `{c}`?"))
}

struct Planner<'a> {
    model: &'a Model,
    sources: &'a [Source<'a>],
    config: &'a Config,
    sorted: Vec<&'a TypeDef>,
    implementers: FxHashMap<&'a str, Vec<&'a TypeDef>>,
    diags: Vec<Diagnostic>,
    /// Contiguous string arena moved into `Plan` at the end.
    arena: StrArena,
    /// GraphQL type name → Rust name of the generated item or alias.
    names: FxHashMap<&'a str, Sym>,
    types: Namer,
    fns: Namer,
    /// Edges `(type, field)` whose struct field is boxed.
    boxed_edges: FxHashSet<(&'a str, &'a str)>,
    boxed_types: FxHashSet<&'a str>,
    /// `Config::field_type` coordinates consumed during `build` (for `NoOptionIgnored`).
    used_field_types: FxHashSet<String>,
    paths: Option<Paths>,
    /// Reusable formatting buffer for type names, identifiers and lookups.
    scratch: String,
    /// Secondary scratch buffer so `role()` lookups don't collide with `scratch`.
    coord_buf: String,
    /// Reusable buffer for rendering typed default expressions.
    default_buf: String,
    /// Reusable scratch arena for `LocalNamer` inside `write_typed_default`.
    tmp_arena: StrArena,
    /// `true` when `config.scalars` overrides any built-in GraphQL scalar.
    has_builtin_scalar_override: bool,
}

/// Plan the code for `model`, or return every problem found.
#[allow(clippy::too_many_lines)]
pub(crate) fn plan<'a>(
    model: &'a Model,
    sources: &'a [Source<'a>],
    config: &'a Config,
    sdl: Vec<SdlEmbed<'a>>,
) -> Result<Plan<'a>, Vec<Diagnostic>> {
    let mut sorted: Vec<&'a TypeDef> = model.types.iter().filter(|t| !t.builtin).collect();
    sorted.sort_unstable_by(|a, b| model.str(a.name).cmp(model.str(b.name)));
    let n = sorted.len();

    let mut implementers: FxHashMap<&'a str, Vec<&'a TypeDef>> = FxHashMap::default();
    let mut total_fields = 0usize;
    let mut total_values = 0usize;
    let mut total_members = 0usize;
    let mut n_objects = 0usize;
    let mut n_inputs = 0usize;
    let mut n_enums = 0usize;
    let mut n_abstracts = 0usize;
    let mut n_scalars = 0usize;
    let mut n_keys = 0usize;
    let mut n_arg_fields = 0usize;
    for &t in &sorted {
        match t.kind {
            Kind::Object => {
                n_objects += 1;
                total_fields += t.fields.len();
                for f in &t.fields {
                    if !f.args.is_empty() {
                        n_arg_fields += 1;
                        total_fields += f.args.len();
                    }
                }
                for &(iface, _) in &t.implements {
                    implementers.entry(model.str(iface)).or_default().push(t);
                    total_members += 1;
                }
                if t.is_resolvable_entity() {
                    n_keys += 1;
                }
            }
            Kind::InputObject => {
                n_inputs += 1;
                total_fields += t.input_fields.len();
            }
            Kind::Enum => {
                n_enums += 1;
                total_values += t.values.len();
            }
            Kind::Union => {
                n_abstracts += 1;
                total_members += t.members.len();
            }
            Kind::Interface => {
                n_abstracts += 1;
                if t.is_resolvable_entity() {
                    n_keys += 1;
                }
            }
            Kind::Scalar => n_scalars += 1,
        }
    }

    let has_builtin_scalar_override = config
        .scalars
        .keys()
        .any(|k| matches!(k.as_str(), "Int" | "Float" | "String" | "Boolean" | "ID"));

    let mut p = Planner {
        model,
        sources,
        config,
        sorted,
        implementers,
        diags: Vec::new(),
        arena: StrArena::with_capacity((n * 48 + total_fields * 24 + total_values * 16).max(1024)),
        names: FxHashMap::with_capacity_and_hasher(n, FxBuildHasher::default()),
        types: Namer::pascal_with_capacity(n * 2 + 8),
        fns: Namer::snake_with_capacity(n / 2 + 16),
        boxed_edges: FxHashSet::default(),
        boxed_types: FxHashSet::default(),
        used_field_types: FxHashSet::default(),
        paths: None,
        scratch: String::with_capacity(64),
        coord_buf: String::with_capacity(64),
        default_buf: String::new(),
        tmp_arena: StrArena::default(),
        has_builtin_scalar_override,
    };
    p.validate_config();
    p.check_scalars();
    if !p.diags.is_empty() {
        return Err(p.diags);
    }
    p.name_types();
    if !p.diags.is_empty() {
        return Err(p.diags);
    }
    p.find_boxes();
    // Aux names: argument structs, keys and traits, claimed after every
    // schema type so schema names never get suffixes because of them.
    let mut plan = Plan {
        arena: StrArena::default(),
        model_arena: &model.arena,
        paths: Paths::new(|_| false),
        layout: config.layout,
        derives: &config.derives,
        enum_derives: &config.enum_derives,
        scalars: Vec::with_capacity(n_scalars + config.mapped_types.len()),
        enums: Vec::with_capacity(n_enums),
        inputs: Vec::with_capacity(n_inputs),
        objects: Vec::with_capacity(n_objects),
        abstracts: Vec::with_capacity(n_abstracts),
        keys: Vec::with_capacity(n_keys),
        args: Vec::with_capacity(n_arg_fields),
        traits: Vec::with_capacity(n_objects / 2 + n_keys),
        coercions: Vec::new(),
        properties: Vec::new(),
        sdl,
        all_fields: Vec::with_capacity(total_fields + n_keys),
        all_enum_values: Vec::with_capacity(total_values),
        all_methods: Vec::with_capacity(n),
        all_members: Vec::with_capacity(total_members),
        all_resolved: Vec::new(),
    };
    let aux_plan = p.claim_aux_names(n_arg_fields, n_keys);
    let types = &p.types;
    let fns = &p.fns;
    p.paths = Some(Paths::new(|n| types.is_taken(n) || fns.is_taken(n)));
    p.build(&mut plan, &aux_plan);
    p.check_attribute_targets(&plan);
    p.check_field_type_targets();
    if !p.diags.is_empty() {
        return Err(p.diags);
    }
    plan.paths = p.paths.take().expect("paths are set");
    plan.arena = p.arena;
    Ok(plan)
}

/// Parsed `@key(fields: ...)` selection set.
enum ParsedKey<'a> {
    /// One or more plain GraphQL field names separated by ASCII whitespace or
    /// commas (no sub-selections, aliases, arguments, fragments, or comments).
    Flat(&'a str),
    /// General parsed executable selection set (nested selections or complex syntax).
    Ast(ast::SelectionSet),
    /// Parsing failed; diagnostic already recorded.
    Invalid,
}

/// Aux names claimed for one type (indexed parallel to `Planner::sorted`).
#[derive(Default, Clone, Copy)]
struct Aux {
    args: IdxRange,
    fields_trait: Option<(Sym, Sym)>,
    entity_trait: Option<(Sym, Sym)>,
    key: Option<Sym>,
    nested_keys: IdxRange,
    parsed_keys: IdxRange,
}

/// Flat pools produced by `claim_aux_names`.
struct AuxPlan<'a> {
    aux: Vec<Aux>,
    args: Vec<(&'a str, Sym)>,
    nested_keys: Vec<Sym>,
    parsed_keys: Vec<ParsedKey<'a>>,
}

impl<'a> Planner<'a> {
    #[inline]
    fn ms(&self, sym: Sym) -> &'a str {
        self.model.str(sym)
    }

    #[inline]
    fn ms_opt(&self, sym: Option<Sym>) -> Option<&'a str> {
        sym.map(|s| self.model.str(s))
    }

    fn loc(&self, pos: Pos) -> crate::error::Location {
        model::location(self.sources, pos)
    }

    fn type_names(&self) -> impl Iterator<Item = &str> {
        self.model.types.iter().map(|t| self.model.str(t.name))
    }

    // ------------------------------------------------------------------
    // Configuration and scalars
    // ------------------------------------------------------------------

    fn config_error(&mut self, message: String, help: Option<String>) {
        let mut d = Diagnostic::config(message);
        d.help = help;
        self.diags.push(d);
    }

    fn unknown_type(&mut self, option: &str, name: &str) {
        let help = did_you_mean(name, self.type_names());
        self.config_error(format!("{option}: the schema has no type `{name}`"), help);
    }

    #[allow(clippy::too_many_lines)]
    fn validate_config(&mut self) {
        let config = self.config;
        for (name, scalar) in &config.scalars {
            match self.model.get(name) {
                Some(t) if t.kind == Kind::Scalar => {
                    if t.builtin && scalar.coercion.is_some() {
                        self.config_error(
                            format!("scalar(\"{name}\"): built-in scalars cannot have a coercion"),
                            Some("remove `.coercion(..)`; only the Rust type of a built-in scalar can be changed".into()),
                        );
                    }
                }
                Some(t) => self.config_error(
                    format!(
                        "scalar(\"{name}\"): `{name}` is {}, not a scalar",
                        t.kind.describe()
                    ),
                    Some(format!(
                        "map it with `Config::map_type(\"{name}\", ..)` instead"
                    )),
                ),
                None => self.unknown_type(&format!("scalar(\"{name}\")"), name),
            }
        }
        for name in config.mapped_types.keys() {
            match self.model.get(name) {
                Some(t) if t.kind == Kind::Scalar => self.config_error(
                    format!("map_type(\"{name}\"): `{name}` is a scalar"),
                    Some(format!(
                        "map scalars with `Config::scalar(\"{name}\", ScalarType::new(..))`"
                    )),
                ),
                Some(_) => {}
                None => self.unknown_type(&format!("map_type(\"{name}\")"), name),
            }
        }
        for (name, rust) in &config.renamed_types {
            let valid = rust
                .chars()
                .next()
                .is_some_and(|c| c.is_alphabetic() || c == '_')
                && rust.chars().all(|c| c.is_alphanumeric() || c == '_');
            match self.model.get(name) {
                Some(t) if t.builtin => self.config_error(
                    format!("rename_type(\"{name}\"): built-in scalars have no generated type"),
                    None,
                ),
                Some(_) if !valid => self.config_error(
                    format!(
                        "rename_type(\"{name}\", \"{rust}\"): `{rust}` is not a Rust identifier"
                    ),
                    None,
                ),
                Some(_) => {}
                None => self.unknown_type(&format!("rename_type(\"{name}\")"), name),
            }
        }
        for (coordinate, mode) in &config.field_modes {
            let option = format!("{}(\"{coordinate}\")", mode.option());
            let Some((type_name, field)) = coordinate.split_once('.') else {
                self.config_error(
                    format!("{option}: expected a field coordinate `Type.field` or `Type.*`"),
                    None,
                );
                continue;
            };
            if mode.is_stream() && field == "*" {
                self.config_error(
                    format!("{option}: expected a field coordinate `Type.field`"),
                    Some("name each list field: a list-stream resolver streams one list field's items".into()),
                );
                continue;
            }
            let Some(t) = self.model.get(type_name) else {
                self.unknown_type(&option, type_name);
                continue;
            };
            if t.kind != Kind::Object {
                self.config_error(
                    format!(
                        "{option}: `{type_name}` is {}; resolvers are registered on object types",
                        t.kind.describe()
                    ),
                    None,
                );
                continue;
            }
            if field != "*" && t.field(field, &self.model.arena).is_none() {
                let help = did_you_mean(field, t.fields.iter().map(|f| self.model.str(f.name)));
                self.config_error(
                    format!("{option}: type `{type_name}` has no field `{field}`"),
                    help,
                );
                continue;
            }
            if *mode == FieldMode::Property && self.model.is_root(type_name) {
                self.config_error(
                    format!("{option}: root fields have no parent value for the property resolver to read"),
                    None,
                );
            }
            if mode.is_stream()
                && let Some(f) = t.field(field, &self.model.arena)
            {
                if self
                    .model
                    .is_root_op(type_name, OperationType::Subscription)
                {
                    self.diags.push(
                        Diagnostic::new(
                            self.loc(f.pos),
                            format!(
                                "{option}: `{type_name}.{field}` is a subscription root field, whose values come from its subscribe method's event stream; a list-stream resolver streams the items of a list field of a query, mutation or object type"
                            ),
                        )
                        .help("remove the option (each subscription field is a stream already; `Config::subscription_event` maps its events)"),
                    );
                } else if f.ty.list_item().is_none() {
                    self.diags.push(
                        Diagnostic::new(
                            self.loc(f.ty_pos),
                            format!(
                                "{option}: `{type_name}.{field}` is `{}`, not a list; a list-stream resolver streams the items of a list field",
                                f.ty.display(&self.model.arena)
                            ),
                        )
                        .help(format!(
                            "make the field a list in the SDL, or resolve it with `Config::resolver(\"{coordinate}\")`"
                        )),
                    );
                }
            }
        }
        for coordinate in config.subscription_events.keys() {
            let option = format!("subscription_event(\"{coordinate}\")");
            let Some((type_name, field)) = coordinate.split_once('.') else {
                self.config_error(
                    format!("{option}: expected a field coordinate `Subscription.field`"),
                    None,
                );
                continue;
            };
            let Some(t) = self.model.get(type_name) else {
                self.unknown_type(&option, type_name);
                continue;
            };
            if !self
                .model
                .is_root_op(type_name, OperationType::Subscription)
            {
                self.config_error(
                    format!(
                        "{option}: `{type_name}` is not the subscription root; only subscription fields have a per-event step"
                    ),
                    None,
                );
                continue;
            }
            if t.field(field, &self.model.arena).is_none() {
                let help = did_you_mean(field, t.fields.iter().map(|f| self.model.str(f.name)));
                self.config_error(
                    format!("{option}: type `{type_name}` has no field `{field}`"),
                    help,
                );
            }
        }
        for name in &config.async_entities {
            match self.model.get(name) {
                Some(t) if t.is_resolvable_entity() => {}
                Some(_) => self.config_error(
                    format!(
                        "entity_async(\"{name}\"): `{name}` is not an entity with a resolvable @key"
                    ),
                    None,
                ),
                None => self.unknown_type(&format!("entity_async(\"{name}\")"), name),
            }
        }
        let mut attribute_targets: Vec<&String> = config
            .type_attributes
            .iter()
            .map(|(t, _)| t)
            .filter(|t| *t != "*")
            .collect();
        attribute_targets.dedup();
        for name in attribute_targets {
            if self.model.get(name).is_none() {
                self.unknown_type(&format!("type_attribute(\"{name}\")"), name);
            }
        }
        for extra in &config.extra_fields {
            let option = format!("extra_field(\"{}\", \"{}\")", extra.type_name, extra.name);
            match self.model.get(&extra.type_name) {
                Some(t) if t.kind != Kind::Object => self.config_error(
                    format!(
                        "{option}: `{}` is {}, not an object type",
                        self.ms(t.name),
                        t.kind.describe()
                    ),
                    None,
                ),
                Some(_) if config.mapped_types.contains_key(&extra.type_name) => self.config_error(
                    format!(
                        "{option}: `{}` is mapped to an existing Rust type",
                        extra.type_name
                    ),
                    Some("add the field to that type instead".into()),
                ),
                Some(t) if t.field(&extra.name, &self.model.arena).is_some() => self.config_error(
                    format!(
                        "{option}: `{}` already has a field `{}` in the schema",
                        self.ms(t.name),
                        extra.name
                    ),
                    None,
                ),
                Some(_) => {}
                None => self.unknown_type(&option, &extra.type_name),
            }
        }
        for coordinate in config.field_types.keys() {
            let option = format!("field_type(\"{coordinate}\")");
            let Some((type_name, field)) = coordinate.split_once('.') else {
                self.config_error(
                    format!("{option}: expected a field coordinate `Type.field`"),
                    None,
                );
                continue;
            };
            if field == "*" {
                self.config_error(
                    format!("{option}: expected a field coordinate `Type.field`"),
                    Some("name each field individually, or use `Config::scalar` to remap a scalar schema-wide".into()),
                );
                continue;
            }
            let Some(t) = self.model.get(type_name) else {
                self.unknown_type(&option, type_name);
                continue;
            };
            match t.kind {
                Kind::Object => {
                    if t.field(field, &self.model.arena).is_none() {
                        let help =
                            did_you_mean(field, t.fields.iter().map(|f| self.model.str(f.name)));
                        self.config_error(
                            format!("{option}: type `{type_name}` has no field `{field}`"),
                            help,
                        );
                    }
                }
                Kind::InputObject => {
                    if !t
                        .input_fields
                        .iter()
                        .any(|f| self.model.str(f.name) == field)
                    {
                        let help = did_you_mean(
                            field,
                            t.input_fields.iter().map(|f| self.model.str(f.name)),
                        );
                        self.config_error(
                            format!("{option}: input object `{type_name}` has no field `{field}`"),
                            help,
                        );
                    } else if let Some(target) = config.mapped_types.get(type_name) {
                        self.config_error(
                            format!(
                                "{option}: `{type_name}` is mapped to `{target}` so it has no generated fields"
                            ),
                            None,
                        );
                    }
                }
                _ => self.config_error(
                    format!(
                        "{option}: `{type_name}` is {}, not an object or input object",
                        t.kind.describe()
                    ),
                    None,
                ),
            }
        }
        for (coordinate, args) in &config.arg_types {
            for arg in args.keys() {
                let option = format!("arg_type(\"{coordinate}\", \"{arg}\")");
                let Some((type_name, field)) = coordinate.split_once('.') else {
                    self.config_error(
                        format!("{option}: expected a field coordinate `Type.field`"),
                        None,
                    );
                    continue;
                };
                if field == "*" {
                    self.config_error(
                        format!("{option}: expected a field coordinate `Type.field`"),
                        None,
                    );
                    continue;
                }
                let Some(t) = self.model.get(type_name) else {
                    self.unknown_type(&option, type_name);
                    continue;
                };
                if t.kind != Kind::Object {
                    self.config_error(
                        format!(
                            "{option}: `{type_name}` is {}; only object fields have arguments",
                            t.kind.describe()
                        ),
                        None,
                    );
                    continue;
                }
                let Some(f) = t.field(field, &self.model.arena) else {
                    let help = did_you_mean(field, t.fields.iter().map(|f| self.model.str(f.name)));
                    self.config_error(
                        format!("{option}: type `{type_name}` has no field `{field}`"),
                        help,
                    );
                    continue;
                };
                let field_args = self.model.field_args(f);
                if !field_args.iter().any(|a| self.model.str(a.name) == arg) {
                    let help = did_you_mean(arg, field_args.iter().map(|a| self.model.str(a.name)));
                    self.config_error(
                        format!("{option}: field `{coordinate}` has no argument `{arg}`"),
                        help,
                    );
                    continue;
                }
                if self.is_property(t, f) {
                    self.config_error(
                        format!(
                            "{option}: `{coordinate}` is served by the default property resolver and has no argument struct"
                        ),
                        None,
                    );
                }
            }
        }
    }

    /// Every `field_type` coordinate was applied (spec/Options.tla `NoOptionIgnored`).
    fn check_field_type_targets(&mut self) {
        if self.config.field_types.is_empty() {
            return;
        }
        for coordinate in self.config.field_types.keys() {
            if self.used_field_types.contains(coordinate.as_str()) {
                continue;
            }
            let Some((type_name, _)) = coordinate.split_once('.') else {
                continue;
            };
            let Some(target) = self.config.mapped_types.get(type_name) else {
                continue;
            };
            let Some(t) = self.model.get(type_name) else {
                continue;
            };
            if t.kind != Kind::Object {
                continue;
            }
            self.config_error(
                format!(
                    "field_type(\"{coordinate}\"): `{type_name}` is mapped to `{target}` and `{coordinate}` is neither a resolver method nor an entity key field"
                ),
                None,
            );
        }
    }

    /// Every type named by `type_attribute` has a generated struct or enum
    /// to put the attribute on (spec/Options.tla `NoOptionIgnored`).
    fn check_attribute_targets(&mut self, plan: &Plan<'_>) {
        if !self
            .config
            .type_attributes
            .iter()
            .any(|(name, _)| name != "*")
        {
            return;
        }
        let emitted: FxHashSet<&str> = plan
            .enums
            .iter()
            .map(|e| e.name)
            .chain(plan.inputs.iter().map(|s| s.name))
            .chain(plan.objects.iter().map(|s| s.name))
            .chain(plan.abstracts.iter().map(|a| a.name))
            .collect();
        let mut reported = FxHashSet::default();
        for (name, _) in &self.config.type_attributes {
            if name == "*" || emitted.contains(name.as_str()) || !reported.insert(name.as_str()) {
                continue;
            }
            let Some(t) = self.model.get(name) else {
                continue; // reported by validate_config
            };
            let why = if let Some(target) = self.config.mapped_types.get(name) {
                format!("it is mapped to `{target}`")
            } else if t.kind == Kind::Scalar {
                "it is a scalar".to_owned()
            } else {
                "every field is a resolver method".to_owned()
            };
            self.config_error(
                format!(
                    "type_attribute(\"{name}\"): `{name}` has no generated type to put an attribute on: {why}"
                ),
                None,
            );
        }
    }

    /// Every custom scalar a field, argument or input field uses must have
    /// a Rust type.
    fn check_scalars(&mut self) {
        let mut unmapped: Vec<&TypeDef> = self
            .model
            .types
            .iter()
            .filter(|t| {
                t.kind == Kind::Scalar
                    && !t.builtin
                    && !self.config.scalars.contains_key(self.model.str(t.name))
            })
            .collect();
        if unmapped.is_empty() {
            return;
        }
        let mut used: FxHashSet<&str> = FxHashSet::default();
        for t in &self.model.types {
            for f in &t.fields {
                used.insert(f.ty.base(&self.model.arena));
                used.extend(
                    self.model
                        .field_args(f)
                        .iter()
                        .map(|a| a.ty.base(&self.model.arena)),
                );
            }
            used.extend(t.input_fields.iter().map(|f| f.ty.base(&self.model.arena)));
        }
        unmapped.retain(|t| used.contains(self.model.str(t.name)));
        unmapped.sort_by_key(|t| (t.pos.source, t.pos.offset));
        for t in unmapped {
            let name = self.ms(t.name);
            let d = Diagnostic::new(
                self.loc(t.pos),
                format!("custom scalar `{name}` has no Rust type"),
            )
            .help(format!(
                "configure one: `Config::scalar(\"{name}\", ScalarType::new(\"path::to::Type\"))` \
                 (`artemis_server::Value` passes any value through)",
            ));
            self.diags.push(d);
        }
    }

    // ------------------------------------------------------------------
    // Names and boxes
    // ------------------------------------------------------------------

    fn name_types(&mut self) {
        self.types.reserve("Resolvers");
        for name in [
            "register",
            "register_schema",
            "input_field_or_default",
            "with_typename",
            "unknown_abstract_type",
            "key_field",
            "missing_key",
            "one_of_error",
        ] {
            self.fns.reserve(name);
        }
        // Build all candidate PascalCase names into a single contiguous string
        // so we do one allocation instead of `sorted.len()`.
        let mut gen_buf = String::with_capacity(self.sorted.len() * 20);
        let mut spans: Vec<(usize, usize)> = Vec::with_capacity(self.sorted.len());
        for &t in &self.sorted {
            self.scratch.clear();
            push_pascal_case(self.model.str(t.name), &mut self.scratch);
            escape_type_ident_in_place(&mut self.scratch);
            let start = gen_buf.len();
            gen_buf.push_str(&self.scratch);
            spans.push((start, gen_buf.len()));
        }
        let types: Vec<TypeName<'_>> = self
            .sorted
            .iter()
            .zip(&spans)
            .map(|(t, &(s, e))| TypeName {
                generated: &gen_buf[s..e],
                rename: self
                    .config
                    .renamed_types
                    .get(self.model.str(t.name))
                    .map(String::as_str),
            })
            .collect();
        match decide_type_names(&mut self.types, &types, &mut self.arena) {
            Ok(names) => {
                for (t, rust) in self.sorted.iter().zip(names) {
                    self.names.insert(self.model.str(t.name), rust);
                }
            }
            Err(conflicts) => {
                for (i, conflict) in conflicts {
                    let name = self.ms(self.sorted[i].name);
                    let rename = types[i].rename.unwrap_or_default();
                    let option = format!("rename_type(\"{name}\", \"{rename}\")");
                    let d = match conflict {
                        RenameConflict::Keyword => {
                            Diagnostic::config(format!("{option}: `{rename}` is a Rust keyword"))
                        }
                        RenameConflict::Reserved => Diagnostic::config(format!(
                            "{option}: `{rename}` is the name of an item the generator emits"
                        ))
                        .help("choose another name"),
                        RenameConflict::Rename(j) => Diagnostic::config(format!(
                            "{option}: `rename_type(\"{}\", \"{rename}\")` gives another type the same name",
                            self.ms(self.sorted[j].name)
                        )),
                        RenameConflict::Generated(j) => Diagnostic::config(format!(
                            "{option}: `{rename}` is the generated name of type `{}`",
                            self.ms(self.sorted[j].name)
                        ))
                        .help(format!(
                            "choose another name, or rename `{}` too",
                            self.ms(self.sorted[j].name)
                        )),
                    };
                    self.diags.push(d);
                }
            }
        }
    }

    fn mapped(&self, name: &str) -> bool {
        self.config.mapped_types.contains_key(name)
    }

    /// What `t.field` becomes (see [`classify`]).
    #[inline]
    fn role(&mut self, t: &TypeDef, field: &model::Field) -> FieldRole {
        let tname = self.model.str(t.name);
        let is_root = self.model.is_root(tname);
        self.role_with_root(tname, is_root, field)
    }

    #[inline]
    fn role_with_root(&mut self, tname: &str, is_root: bool, field: &model::Field) -> FieldRole {
        let mode =
            self.config
                .field_mode_with_buf(tname, self.model.str(field.name), &mut self.coord_buf);
        classify(
            FieldFacts {
                root: is_root,
                args: !field.args.is_empty(),
                external: field.external,
            },
            mode,
        )
    }

    /// Is `t.field` a struct field (not a resolver method)?
    #[inline]
    fn is_property(&mut self, t: &TypeDef, field: &model::Field) -> bool {
        self.role(t, field).is_property()
    }

    #[inline]
    fn is_property_with_root(&mut self, tname: &str, is_root: bool, field: &model::Field) -> bool {
        self.role_with_root(tname, is_root, field).is_property()
    }

    /// Strongly connected components over by-value containment (struct
    /// fields and `oneOf` variants that are not lists, and abstract enums'
    /// members); a containment edge inside a component is boxed.
    fn find_boxes(&mut self) {
        let nodes: Vec<&'a TypeDef> = self
            .model
            .types
            .iter()
            .filter(|t| {
                matches!(
                    t.kind,
                    Kind::Object | Kind::InputObject | Kind::Interface | Kind::Union
                ) && !self.mapped(self.model.str(t.name))
            })
            .collect();
        let mut index: FxHashMap<&'a str, usize> =
            FxHashMap::with_capacity_and_hasher(nodes.len(), FxBuildHasher::default());
        for (i, &t) in nodes.iter().enumerate() {
            index.insert(self.model.str(t.name), i);
        }
        // Flat CSR-style edge storage: avoids allocating a `Vec` per node.
        let mut edge_starts: Vec<usize> = Vec::with_capacity(nodes.len() + 1);
        let mut edge_targets: Vec<(usize, Option<&'a str>)> = Vec::with_capacity(nodes.len() * 3);
        for &t in &nodes {
            edge_starts.push(edge_targets.len());
            match t.kind {
                Kind::Object => {
                    let tname = self.model.str(t.name);
                    let is_root = self.model.is_root(tname);
                    for f in &t.fields {
                        if self.is_property_with_root(tname, is_root, f)
                            && !f.ty.has_list()
                            && let Some(&j) = index.get(f.ty.base(&self.model.arena))
                        {
                            edge_targets.push((j, Some(self.model.str(f.name))));
                        }
                    }
                }
                Kind::InputObject => {
                    for f in &t.input_fields {
                        if !f.ty.has_list()
                            && let Some(&j) = index.get(f.ty.base(&self.model.arena))
                        {
                            edge_targets.push((j, Some(self.model.str(f.name))));
                        }
                    }
                }
                Kind::Union => {
                    for &(m, _) in &t.members {
                        if let Some(&j) = index.get(self.model.str(m)) {
                            edge_targets.push((j, None));
                        }
                    }
                }
                Kind::Interface => {
                    if let Some(impls) = self.implementers.get(self.model.str(t.name)) {
                        for m in impls {
                            if let Some(&j) = index.get(self.model.str(m.name)) {
                                edge_targets.push((j, None));
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        edge_starts.push(edge_targets.len());
        let component = tarjan(nodes.len(), &edge_starts, &edge_targets);
        for i in 0..nodes.len() {
            for &(j, field) in &edge_targets[edge_starts[i]..edge_starts[i + 1]] {
                if let Some(field) = field
                    && component[i] == component[j]
                {
                    self.boxed_edges
                        .insert((self.model.str(nodes[i].name), field));
                    self.boxed_types.insert(self.model.str(nodes[j].name));
                }
            }
        }
    }

    fn claim_aux_names(&mut self, n_arg_fields: usize, n_keys: usize) -> AuxPlan<'a> {
        let mut aux: Vec<Aux> = Vec::with_capacity(self.sorted.len());
        let mut aux_args: Vec<(&'a str, Sym)> = Vec::with_capacity(n_arg_fields);
        for idx in 0..self.sorted.len() {
            let t = self.sorted[idx];
            let tname = self.ms(t.name);
            let rust_sym = self.names[tname];
            let mut entry = Aux::default();
            if t.kind == Kind::Object {
                let is_root = self.model.is_root(tname);
                let args_start = aux_args.len();
                let mut any_method = false;
                for f in &t.fields {
                    if !self.is_property_with_root(tname, is_root, f) {
                        any_method = true;
                        if !f.args.is_empty() {
                            let fname = self.ms(f.name);
                            self.scratch.clear();
                            self.scratch.push_str(self.arena.get(rust_sym));
                            push_pascal_case(fname, &mut self.scratch);
                            self.scratch.push_str("Args");
                            let name = self.types.claim_sym(&self.scratch, &mut self.arena);
                            aux_args.push((fname, name));
                        }
                    }
                }
                entry.args = IdxRange::new(args_start, aux_args.len());
                if any_method {
                    self.scratch.clear();
                    self.scratch.push_str(self.arena.get(rust_sym));
                    self.scratch.push_str("Resolvers");
                    let name = self.types.claim_sym(&self.scratch, &mut self.arena);

                    self.scratch.clear();
                    self.scratch.push_str("register_");
                    push_snake_case(self.arena.get(rust_sym), &mut self.scratch);
                    let func = self.fns.claim_sym(&self.scratch, &mut self.arena);

                    entry.fields_trait = Some((name, func));
                }
            }
            if matches!(t.kind, Kind::Object | Kind::Interface) && t.is_resolvable_entity() {
                self.scratch.clear();
                self.scratch.push_str(self.arena.get(rust_sym));
                self.scratch.push_str("Key");
                entry.key = Some(self.types.claim_sym(&self.scratch, &mut self.arena));

                self.scratch.clear();
                self.scratch.push_str(self.arena.get(rust_sym));
                self.scratch.push_str("Entity");
                let name = self.types.claim_sym(&self.scratch, &mut self.arena);

                self.scratch.clear();
                self.scratch.push_str("register_");
                push_snake_case(self.arena.get(rust_sym), &mut self.scratch);
                self.scratch.push_str("_entity");
                let func = self.fns.claim_sym(&self.scratch, &mut self.arena);

                entry.entity_trait = Some((name, func));
            }
            aux.push(entry);
        }
        // Claim nested entity key names before `Paths::new` snapshots
        // `self.types` and `self.fns`, preserving the exact claiming order
        // (after all top-level aux names, in `sorted` entity order).
        let mut aux_nested_keys: Vec<Sym> = Vec::new();
        let mut aux_parsed_keys: Vec<ParsedKey<'a>> = Vec::with_capacity(n_keys);
        for (idx, entry) in aux.iter_mut().enumerate() {
            let Some(entity_key) = entry.key else {
                continue;
            };
            let t = self.sorted[idx];
            let nested_start = aux_nested_keys.len();
            let parsed_start = aux_parsed_keys.len();
            for k in &t.keys {
                if !k.resolvable {
                    continue;
                }
                let parsed = self.parse_key(t, k);
                if let ParsedKey::Ast(ref selection) = parsed {
                    self.claim_nested_key_names(t, entity_key, selection, &mut aux_nested_keys);
                }
                aux_parsed_keys.push(parsed);
            }
            entry.nested_keys = IdxRange::new(nested_start, aux_nested_keys.len());
            entry.parsed_keys = IdxRange::new(parsed_start, aux_parsed_keys.len());
        }
        AuxPlan {
            aux,
            args: aux_args,
            nested_keys: aux_nested_keys,
            parsed_keys: aux_parsed_keys,
        }
    }

    fn claim_nested_key_names(
        &mut self,
        owner: &'a TypeDef,
        entity_key: Sym,
        selection: &ast::SelectionSet,
        out: &mut Vec<Sym>,
    ) {
        for s in &selection.selections {
            let ast::Selection::Field(f) = s else {
                continue;
            };
            let name = f.name.value.as_str();
            if name == "__typename" {
                continue;
            }
            let Some(field) = owner.field(name, &self.model.arena) else {
                continue;
            };
            let base_name = field.ty.base(&self.model.arena);
            let base_def = self.model.get(base_name);
            if let (Some(sub), Some(Kind::Object | Kind::Interface)) =
                (&f.selection_set, base_def.map(|d| d.kind))
            {
                let nested_def = base_def.expect("checked");
                self.scratch.clear();
                self.scratch.push_str(self.arena.get(entity_key));
                push_pascal_case(name, &mut self.scratch);
                let nested = self.types.claim_sym(&self.scratch, &mut self.arena);
                out.push(nested);
                self.claim_nested_key_names(nested_def, entity_key, sub, out);
            }
        }
    }

    // ------------------------------------------------------------------
    // Rust types
    // ------------------------------------------------------------------

    fn paths(&self) -> &Paths {
        self.paths
            .as_ref()
            .expect("paths are set before types are written")
    }

    /// The Rust type of named type `name`.
    #[inline]
    fn base(&self, name: &str) -> &str {
        match name {
            "Int" => {
                if self.has_builtin_scalar_override
                    && let Some(scalar) = self.config.scalars.get(name)
                {
                    return scalar.rust_type.as_str();
                }
                "i32"
            }
            "Float" => {
                if self.has_builtin_scalar_override
                    && let Some(scalar) = self.config.scalars.get(name)
                {
                    return scalar.rust_type.as_str();
                }
                "f64"
            }
            "Boolean" => {
                if self.has_builtin_scalar_override
                    && let Some(scalar) = self.config.scalars.get(name)
                {
                    return scalar.rust_type.as_str();
                }
                "bool"
            }
            "String" | "ID" => {
                if self.has_builtin_scalar_override
                    && let Some(scalar) = self.config.scalars.get(name)
                {
                    return scalar.rust_type.as_str();
                }
                self.paths().get(Rt::String)
            }
            _ => self.arena.get(self.names[name]),
        }
    }

    fn write_ty_inner(
        &self,
        ty: &TypeRef,
        boxed: bool,
        force_non_null: bool,
        override_base: Option<&str>,
        out: &mut String,
    ) {
        let non_null = force_non_null || ty.is_non_null();
        if !non_null {
            out.push_str(self.paths().get(Rt::Option));
            out.push('<');
        }
        match ty {
            TypeRef::Named(n) | TypeRef::NonNullNamed(n) => {
                let base = override_base.unwrap_or_else(|| self.base(self.model.str(*n)));
                if boxed {
                    out.push_str(self.paths().get(Rt::Box));
                    out.push('<');
                    out.push_str(base);
                    out.push('>');
                } else {
                    out.push_str(base);
                }
            }
            TypeRef::ListNamed(n) | TypeRef::NonNullListNamed(n) => {
                out.push_str(self.paths().get(Rt::Vec));
                out.push('<');
                out.push_str(self.paths().get(Rt::Option));
                out.push('<');
                out.push_str(override_base.unwrap_or_else(|| self.base(self.model.str(*n))));
                out.push_str(">>");
            }
            TypeRef::ListNonNullNamed(n) | TypeRef::NonNullListNonNullNamed(n) => {
                out.push_str(self.paths().get(Rt::Vec));
                out.push('<');
                out.push_str(override_base.unwrap_or_else(|| self.base(self.model.str(*n))));
                out.push('>');
            }
            TypeRef::List(inner) | TypeRef::NonNullList(inner) => {
                out.push_str(self.paths().get(Rt::Vec));
                out.push('<');
                self.write_ty_inner(inner, false, false, override_base, out);
                out.push('>');
            }
        }
        if !non_null {
            out.push('>');
        }
    }

    fn has_field_type_override(&mut self, type_name: &str, field: &str) -> bool {
        if self.config.field_types.is_empty() {
            return false;
        }
        self.coord_buf.clear();
        self.coord_buf.push_str(type_name);
        self.coord_buf.push('.');
        self.coord_buf.push_str(field);
        self.config
            .field_types
            .contains_key(self.coord_buf.as_str())
    }

    fn field_type_override(&mut self, type_name: &str, field: &str) -> Option<&'a str> {
        if self.config.field_types.is_empty() {
            return None;
        }
        self.coord_buf.clear();
        self.coord_buf.push_str(type_name);
        self.coord_buf.push('.');
        self.coord_buf.push_str(field);
        let target = self
            .config
            .field_types
            .get(self.coord_buf.as_str())
            .map(String::as_str);
        if target.is_some() {
            self.used_field_types.insert(self.coord_buf.clone());
        }
        target
    }

    fn arg_type_override(&mut self, type_name: &str, field: &str, arg: &str) -> Option<&'a str> {
        if self.config.arg_types.is_empty() {
            return None;
        }
        self.coord_buf.clear();
        self.coord_buf.push_str(type_name);
        self.coord_buf.push('.');
        self.coord_buf.push_str(field);
        self.config
            .arg_types
            .get(self.coord_buf.as_str())
            .and_then(|args| args.get(arg))
            .map(String::as_str)
    }

    fn ty_with_override(
        &mut self,
        ty: &TypeRef,
        boxed: bool,
        force_non_null: bool,
        override_base: Option<&str>,
    ) -> Sym {
        let mut buf = std::mem::take(&mut self.scratch);
        buf.clear();
        self.write_ty_inner(ty, boxed, force_non_null, override_base, &mut buf);
        let out = self.arena.push(&buf);
        self.scratch = buf;
        out
    }

    fn ty_override(&mut self, ty: &TypeRef, base: &str) -> Sym {
        self.ty_with_override(ty, false, false, Some(base))
    }

    /// Classify how an object struct field converts in `TypedObject::field`
    /// and `TypedObject::take_field`.
    fn field_value_kind(
        &self,
        ty: &TypeRef,
        override_base: Option<&str>,
        takeable_objects: &FxHashSet<&str>,
    ) -> FieldValueKind {
        let base_name = ty.base(&self.model.arena);
        let (inner_as, inner_take) = if let Some(rust_type) = override_base {
            let builtin = is_builtin_field_value_rust_type(rust_type);
            (builtin, builtin)
        } else if !self.has_builtin_scalar_override
            && matches!(base_name, "Int" | "Float" | "String" | "Boolean" | "ID")
        {
            (true, true)
        } else if !self.config.mapped_types.is_empty()
            && let Some(mapped) = self.config.mapped_types.get(base_name)
        {
            let builtin = is_builtin_field_value_rust_type(mapped);
            (builtin, builtin)
        } else if !self.config.scalars.is_empty()
            && let Some(scalar) = self.config.scalars.get(base_name)
        {
            let builtin = is_builtin_field_value_rust_type(&scalar.rust_type);
            (builtin, builtin)
        } else if matches!(base_name, "Int" | "Float" | "String" | "Boolean" | "ID") {
            (true, true)
        } else {
            match self.model.get(base_name).map(|t| t.kind) {
                Some(Kind::Enum) => (true, true),
                Some(Kind::Object) => (true, takeable_objects.contains(base_name)),
                Some(Kind::Interface | Kind::Union) => (true, false),
                _ => (false, false),
            }
        };
        let outer_is_option_or_vec = !matches!(ty, TypeRef::NonNullNamed(_));
        if outer_is_option_or_vec {
            if inner_as {
                FieldValueKind::AsAndTake
            } else {
                FieldValueKind::CloneAsTake
            }
        } else {
            match (inner_as, inner_take) {
                (true, true) => FieldValueKind::AsAndTake,
                (true, false) => FieldValueKind::AsOnly,
                (false, _) => FieldValueKind::CloneOnly,
            }
        }
    }

    /// Classify how a field of a generated object struct can be moved out in
    /// `impl TakeFieldValue for Object`.
    fn field_take_kind(
        &self,
        ty: &TypeRef,
        boxed: bool,
        override_base: Option<&str>,
        enums_are_copy: bool,
    ) -> FieldTakeKind {
        if !matches!(ty, TypeRef::NonNullNamed(_)) {
            return FieldTakeKind::MemTake;
        }
        if boxed {
            return FieldTakeKind::Unsupported;
        }
        if let Some(rust_type) = override_base {
            return rust_type_take_kind(rust_type);
        }
        let base_name = ty.base(&self.model.arena);
        if !self.has_builtin_scalar_override {
            match base_name {
                "Int" | "Float" | "Boolean" => return FieldTakeKind::Copy,
                "String" | "ID" => return FieldTakeKind::MemTake,
                _ => {}
            }
        }
        if !self.config.mapped_types.is_empty()
            && let Some(mapped) = self.config.mapped_types.get(base_name)
        {
            return rust_type_take_kind(mapped);
        }
        if !self.config.scalars.is_empty()
            && let Some(scalar) = self.config.scalars.get(base_name)
        {
            return rust_type_take_kind(&scalar.rust_type);
        }
        match base_name {
            "Int" | "Float" | "Boolean" => FieldTakeKind::Copy,
            "String" | "ID" => FieldTakeKind::MemTake,
            _ => match self.model.get(base_name).map(|t| t.kind) {
                Some(Kind::Enum) if enums_are_copy => FieldTakeKind::Copy,
                _ => FieldTakeKind::Unsupported,
            },
        }
    }

    /// Collect generated object types that appear as a non-null, non-list
    /// property field of another generated object and whose own fields are all
    /// movable/copyable without cloning.
    fn find_takeable_objects(&mut self, enums_are_copy: bool) -> FxHashSet<&'a str> {
        let mut embedded: FxHashSet<&'a str> = FxHashSet::default();
        for idx in 0..self.sorted.len() {
            let t = self.sorted[idx];
            if t.kind != Kind::Object {
                continue;
            }
            let tname = self.ms(t.name);
            if self.mapped(tname) {
                continue;
            }
            let is_root = self.model.is_root(tname);
            for f in &t.fields {
                if !self.is_property_with_root(tname, is_root, f) {
                    continue;
                }
                if let TypeRef::NonNullNamed(base_sym) = f.ty {
                    let base = self.ms(base_sym);
                    if !self.mapped(base)
                        && self.model.get(base).is_some_and(|d| d.kind == Kind::Object)
                        && !self.has_field_type_override(tname, self.ms(f.name))
                    {
                        embedded.insert(base);
                    }
                }
            }
        }
        if embedded.is_empty() {
            return embedded;
        }
        let mut takeable =
            FxHashSet::with_capacity_and_hasher(embedded.len(), FxBuildHasher::default());
        for &name in &embedded {
            let Some(t) = self.model.get(name) else {
                continue;
            };
            let is_root = self.model.is_root(name);
            let mut ok = true;
            for f in &t.fields {
                if !self.is_property_with_root(name, is_root, f) {
                    continue;
                }
                let fname = self.ms(f.name);
                let boxed =
                    !self.boxed_edges.is_empty() && self.boxed_edges.contains(&(name, fname));
                let ov = if self.config.field_types.is_empty() {
                    None
                } else {
                    self.coord_buf.clear();
                    self.coord_buf.push_str(name);
                    self.coord_buf.push('.');
                    self.coord_buf.push_str(fname);
                    self.config
                        .field_types
                        .get(self.coord_buf.as_str())
                        .map(String::as_str)
                };
                if self.field_take_kind(&f.ty, boxed, ov, enums_are_copy)
                    == FieldTakeKind::Unsupported
                {
                    ok = false;
                    break;
                }
            }
            if ok && !self.config.extra_fields.is_empty() {
                for extra in &self.config.extra_fields {
                    if extra.type_name == name
                        && rust_type_take_kind(&extra.rust_type) == FieldTakeKind::Unsupported
                    {
                        ok = false;
                        break;
                    }
                }
            }
            if ok {
                takeable.insert(name);
            }
        }
        takeable
    }

    // ------------------------------------------------------------------
    // Items
    // ------------------------------------------------------------------

    fn attrs(&self, name: &str) -> Vec<&'a str> {
        if self.config.type_attributes.is_empty() {
            return Vec::new();
        }
        self.config
            .type_attributes
            .iter()
            .filter(|(t, _)| t == name || t == "*")
            .map(|(_, a)| a.as_str())
            .collect()
    }

    /// Write a direct Rust expression for `value` of GraphQL type `ty` into
    /// `out` (for `input_field_or_else`), avoiding a temporary `Value` +
    /// `FromValue` round-trip. Returns `false` for custom scalars, mapped
    /// types, `@oneOf` inputs, or deprecated enum variants / fields (which
    /// fall back to `input_field_or_default`).
    #[allow(clippy::too_many_lines)]
    fn write_typed_default(
        &mut self,
        ty: &TypeRef,
        boxed: bool,
        force_non_null: bool,
        value: &Value,
        out: &mut String,
    ) -> bool {
        let start = out.len();
        let non_null = force_non_null || ty.is_non_null();
        if matches!(value, Value::Null) {
            if non_null {
                return false;
            }
            out.push_str("None");
            return true;
        }
        if !non_null {
            out.push_str("Some(");
        }
        let ok = match ty {
            TypeRef::List(elem) | TypeRef::NonNullList(elem) => {
                let items: &[Value] = match value {
                    Value::List(items) => items.as_slice(),
                    other => std::slice::from_ref(other),
                };
                if items.is_empty() {
                    out.push_str(self.paths().get(Rt::Vec));
                    out.push_str("::new()");
                    true
                } else {
                    out.push_str("vec![");
                    let mut all_ok = true;
                    for (i, item) in items.iter().enumerate() {
                        if i > 0 {
                            out.push_str(", ");
                        }
                        if !self.write_typed_default(elem, false, false, item, out) {
                            all_ok = false;
                            break;
                        }
                    }
                    if all_ok {
                        out.push(']');
                    }
                    all_ok
                }
            }
            TypeRef::ListNamed(n)
            | TypeRef::NonNullListNamed(n)
            | TypeRef::ListNonNullNamed(n)
            | TypeRef::NonNullListNonNullNamed(n) => {
                let elem = if matches!(
                    ty,
                    TypeRef::ListNonNullNamed(_) | TypeRef::NonNullListNonNullNamed(_)
                ) {
                    TypeRef::NonNullNamed(*n)
                } else {
                    TypeRef::Named(*n)
                };
                let items: &[Value] = match value {
                    Value::List(items) => items.as_slice(),
                    other => std::slice::from_ref(other),
                };
                if items.is_empty() {
                    out.push_str(self.paths().get(Rt::Vec));
                    out.push_str("::new()");
                    true
                } else {
                    out.push_str("vec![");
                    let mut all_ok = true;
                    for (i, item) in items.iter().enumerate() {
                        if i > 0 {
                            out.push_str(", ");
                        }
                        if !self.write_typed_default(&elem, false, false, item, out) {
                            all_ok = false;
                            break;
                        }
                    }
                    if all_ok {
                        out.push(']');
                    }
                    all_ok
                }
            }
            TypeRef::Named(name_sym) | TypeRef::NonNullNamed(name_sym) => {
                if boxed {
                    out.push_str(self.paths().get(Rt::Box));
                    out.push_str("::new(");
                }
                let name = self.model.str(*name_sym);
                let inner_ok = match name {
                    "Int"
                        if !self.has_builtin_scalar_override
                            || !self.config.scalars.contains_key(name) =>
                    {
                        if let Some(i) = value.as_i64().and_then(|v| i32::try_from(v).ok()) {
                            let _ = write!(out, "{i}");
                            true
                        } else {
                            false
                        }
                    }
                    "Float"
                        if !self.has_builtin_scalar_override
                            || !self.config.scalars.contains_key(name) =>
                    {
                        if let Some(f) = value.as_f64() {
                            let _ = write!(out, "{f:?}");
                            true
                        } else {
                            false
                        }
                    }
                    "Boolean"
                        if !self.has_builtin_scalar_override
                            || !self.config.scalars.contains_key(name) =>
                    {
                        if let Some(b) = value.as_bool() {
                            out.push_str(if b { "true" } else { "false" });
                            true
                        } else {
                            false
                        }
                    }
                    "String" | "ID"
                        if !self.has_builtin_scalar_override
                            || !self.config.scalars.contains_key(name) =>
                    {
                        if let Value::String(s) = value {
                            let _ = write!(out, "{s:?}.to_owned()");
                            true
                        } else {
                            false
                        }
                    }
                    _ => {
                        if self.mapped(name) {
                            false
                        } else if let Some(def) = self.model.get(name) {
                            match def.kind {
                                Kind::Enum => {
                                    if let Value::Enum(vname) = value {
                                        let arena_mark = self.tmp_arena.len();
                                        let mut namer = LocalNamer::pascal();
                                        let mut variant = None;
                                        let mut deprecated = false;
                                        for v in &def.values {
                                            let vn = self.model.str(v.name);
                                            let rust = namer.claim_variant(
                                                vn,
                                                &mut self.scratch,
                                                &mut self.tmp_arena,
                                            );
                                            if vn == vname.as_str() {
                                                if v.deprecated.is_some() {
                                                    deprecated = true;
                                                } else {
                                                    variant = Some(rust);
                                                }
                                                break;
                                            }
                                        }
                                        let res = if !deprecated && let Some(variant) = variant {
                                            out.push_str(self.arena.get(self.names[name]));
                                            out.push_str("::");
                                            out.push_str(self.tmp_arena.get(variant));
                                            true
                                        } else {
                                            false
                                        };
                                        self.tmp_arena.truncate(arena_mark);
                                        res
                                    } else {
                                        false
                                    }
                                }
                                Kind::InputObject if !def.one_of => {
                                    if let Value::Object(map) = value {
                                        let arena_mark = self.tmp_arena.len();
                                        let mut namer = LocalNamer::snake();
                                        let def_name = self.model.str(def.name);
                                        let ty_name = self.arena.get(self.names[name]);
                                        out.push_str(ty_name);
                                        if def.input_fields.is_empty() {
                                            out.push_str(" {}");
                                            self.tmp_arena.truncate(arena_mark);
                                            true
                                        } else {
                                            out.push_str(" { ");
                                            let mut all_ok = true;
                                            for (i, f) in def.input_fields.iter().enumerate() {
                                                if f.deprecated.is_some() {
                                                    all_ok = false;
                                                    break;
                                                }
                                                let fn_str = self.model.str(f.name);
                                                if self.has_field_type_override(def_name, fn_str) {
                                                    all_ok = false;
                                                    break;
                                                }
                                                if i > 0 {
                                                    out.push_str(", ");
                                                }
                                                let rust = namer.claim_field(
                                                    fn_str,
                                                    &mut self.scratch,
                                                    &mut self.tmp_arena,
                                                );
                                                out.push_str(self.tmp_arena.get(rust));
                                                out.push_str(": ");
                                                let f_boxed = !self.boxed_edges.is_empty()
                                                    && self
                                                        .boxed_edges
                                                        .contains(&(def_name, fn_str));
                                                if let Some(v) = map.get(fn_str) {
                                                    if !self.write_typed_default(
                                                        &f.ty, f_boxed, false, v, out,
                                                    ) {
                                                        all_ok = false;
                                                        break;
                                                    }
                                                } else if let Some((def_val, _)) = &f.default {
                                                    if !self.write_typed_default(
                                                        &f.ty, f_boxed, false, def_val, out,
                                                    ) {
                                                        all_ok = false;
                                                        break;
                                                    }
                                                } else if !f.ty.is_non_null() {
                                                    out.push_str("None");
                                                } else {
                                                    all_ok = false;
                                                    break;
                                                }
                                            }
                                            if all_ok {
                                                out.push_str(" }");
                                            }
                                            self.tmp_arena.truncate(arena_mark);
                                            all_ok
                                        }
                                    } else {
                                        false
                                    }
                                }
                                _ => false,
                            }
                        } else {
                            false
                        }
                    }
                };
                if inner_ok && boxed {
                    out.push(')');
                }
                inner_ok
            }
        };
        if ok {
            if !non_null {
                out.push(')');
            }
            true
        } else {
            out.truncate(start);
            false
        }
    }

    /// Push the fields of an input object (or arguments of a field) into
    /// `plan.all_fields` and return their range.
    fn push_input_fields(
        &mut self,
        plan: &mut Plan<'a>,
        t: &'a TypeDef,
        values: &'a [model::InputValue],
        one_of: bool,
        arg_field: Option<&str>,
    ) -> IdxRange {
        let for_input = arg_field.is_none();
        let mut namer = if one_of {
            LocalNamer::pascal()
        } else {
            LocalNamer::snake()
        };
        let start = plan.all_fields.len();
        let tname = self.ms(t.name);
        for v in values {
            let vname = self.ms(v.name);
            let rust = if one_of {
                namer.claim_variant(vname, &mut self.scratch, &mut self.arena)
            } else {
                namer.claim_field(vname, &mut self.scratch, &mut self.arena)
            };
            let boxed = !self.boxed_edges.is_empty() && self.boxed_edges.contains(&(tname, vname));
            let override_base = match arg_field {
                Some(fname) => self.arg_type_override(tname, fname, vname),
                None => self.field_type_override(tname, vname),
            };
            let default = v.default.as_ref().map(|(value, _)| {
                if for_input && !one_of && override_base.is_none() {
                    let mut buf = std::mem::take(&mut self.default_buf);
                    buf.clear();
                    let ok = self.write_typed_default(&v.ty, boxed, one_of, value, &mut buf);
                    let expr = if ok {
                        DefaultExpr::Typed(self.arena.push(&buf))
                    } else {
                        DefaultExpr::Value(value)
                    };
                    self.default_buf = buf;
                    expr
                } else {
                    DefaultExpr::Value(value)
                }
            });
            let ty = self.ty_with_override(&v.ty, boxed, one_of, override_base);
            plan.all_fields.push(FieldItem {
                key: vname,
                rust,
                ty,
                value_kind: FieldValueKind::CloneOnly,
                take_kind: FieldTakeKind::Unsupported,
                description: self.ms_opt(v.description),
                default_text: v.default.as_ref().map(|&(_, text)| self.ms(text)),
                extra_doc: false,
                deprecated: self.ms_opt(v.deprecated),
                default,
            });
        }
        IdxRange::new(start, plan.all_fields.len())
    }

    #[allow(clippy::too_many_lines)]
    fn build(&mut self, plan: &mut Plan<'a>, aux_plan: &AuxPlan<'a>) {
        let aux = &aux_plan.aux;
        let aux_args = &aux_plan.args;
        let aux_nested_keys = &aux_plan.nested_keys;
        let aux_parsed_keys = &aux_plan.parsed_keys;
        let enums_are_copy = self.config.enum_derives.iter().any(|d| d == "Copy");
        let takeable_objects = self.find_takeable_objects(enums_are_copy);
        // Track whether each of the 3 root types (Query/Mutation/Subscription)
        // is referenced as a field type anywhere in the schema.
        let roots = [
            self.model.root(OperationType::Query),
            self.model.root(OperationType::Mutation),
            self.model.root(OperationType::Subscription),
        ];
        let mut root_referenced = [false; 3];
        for t in &self.model.types {
            for f in &t.fields {
                let base = f.ty.base(&self.model.arena);
                for (i, &root) in roots.iter().enumerate() {
                    if root == Some(base) {
                        root_referenced[i] = true;
                    }
                }
            }
        }
        for (idx, entry) in aux.iter().enumerate() {
            let t = self.sorted[idx];
            let tname = self.ms(t.name);
            let rust = self.names[tname];
            if let Some(target) = self.config.mapped_types.get(tname) {
                plan.scalars.push(ScalarItem {
                    name: tname,
                    kind: t.kind,
                    mapped: true,
                    rust,
                    target: target.as_str(),
                    description: self.ms_opt(t.description),
                });
            } else {
                match t.kind {
                    Kind::Scalar => {
                        if let Some(scalar) = self.config.scalars.get(tname) {
                            plan.scalars.push(ScalarItem {
                                name: tname,
                                kind: t.kind,
                                mapped: false,
                                rust,
                                target: scalar.rust_type.as_str(),
                                description: self.ms_opt(t.description),
                            });
                            if let Some((ser, parse)) = &scalar.coercion {
                                plan.coercions.push((tname, ser.as_str(), parse.as_str()));
                            }
                        }
                    }
                    Kind::Enum => {
                        let mut namer = LocalNamer::pascal();
                        let start = plan.all_enum_values.len();
                        for v in &t.values {
                            let vname = self.ms(v.name);
                            let rust_v =
                                namer.claim_variant(vname, &mut self.scratch, &mut self.arena);
                            plan.all_enum_values.push(EnumValueItem {
                                name: vname,
                                rust: rust_v,
                                description: self.ms_opt(v.description),
                                deprecated: self.ms_opt(v.deprecated),
                            });
                        }
                        plan.enums.push(EnumItem {
                            name: tname,
                            rust,
                            description: self.ms_opt(t.description),
                            attrs: self.attrs(tname),
                            values: IdxRange::new(start, plan.all_enum_values.len()),
                        });
                    }
                    Kind::InputObject => {
                        let fields =
                            self.push_input_fields(plan, t, &t.input_fields, t.one_of, None);
                        let kind = if t.one_of {
                            StructKind::OneOfInput
                        } else {
                            StructKind::Input
                        };
                        plan.inputs.push(StructItem {
                            name: tname,
                            rust,
                            description: self.ms_opt(t.description),
                            attrs: self.attrs(tname),
                            fields,
                            kind,
                            boxed: self.boxed_types.contains(tname),
                            takeable: false,
                        });
                    }
                    Kind::Object => {
                        let is_root = self.model.is_root(tname);
                        let mut namer = LocalNamer::snake();
                        let fields_start = plan.all_fields.len();
                        let resolved_start = plan.all_resolved.len();
                        for f in &t.fields {
                            let fname = self.ms(f.name);
                            let role = self.role_with_root(tname, is_root, f);
                            if role.is_property() {
                                if role
                                    == (FieldRole::Property {
                                        default_resolver: true,
                                    })
                                {
                                    plan.properties.push((tname, fname));
                                }
                                let boxed = !self.boxed_edges.is_empty()
                                    && self.boxed_edges.contains(&(tname, fname));
                                let rust_f =
                                    namer.claim_field(fname, &mut self.scratch, &mut self.arena);
                                let field_ov = self.field_type_override(tname, fname);
                                let ty = self.ty_with_override(&f.ty, boxed, false, field_ov);
                                let value_kind =
                                    self.field_value_kind(&f.ty, field_ov, &takeable_objects);
                                let take_kind =
                                    self.field_take_kind(&f.ty, boxed, field_ov, enums_are_copy);
                                plan.all_fields.push(FieldItem {
                                    key: fname,
                                    rust: rust_f,
                                    ty,
                                    value_kind,
                                    take_kind,
                                    description: self.ms_opt(f.description),
                                    default_text: None,
                                    extra_doc: false,
                                    deprecated: self.ms_opt(f.deprecated),
                                    default: None,
                                });
                            } else if entry.fields_trait.is_some() {
                                plan.all_resolved.push(fname);
                            }
                        }
                        if !self.config.extra_fields.is_empty() {
                            for extra in &self.config.extra_fields {
                                if extra.type_name == tname {
                                    let rust_f = namer.claim_field(
                                        &extra.name,
                                        &mut self.scratch,
                                        &mut self.arena,
                                    );
                                    let ty = self.arena.push(&extra.rust_type);
                                    plan.all_fields.push(FieldItem {
                                        key: extra.name.as_str(),
                                        rust: rust_f,
                                        ty,
                                        value_kind: FieldValueKind::CloneOnly,
                                        take_kind: rust_type_take_kind(&extra.rust_type),
                                        description: None,
                                        default_text: None,
                                        extra_doc: true,
                                        deprecated: None,
                                        default: None,
                                    });
                                }
                            }
                        }
                        let fields_range = IdxRange::new(fields_start, plan.all_fields.len());
                        let resolved_range = IdxRange::new(resolved_start, plan.all_resolved.len());
                        let root_ref = is_root
                            && roots
                                .iter()
                                .enumerate()
                                .any(|(i, &r)| root_referenced[i] && r == Some(tname));
                        if !(is_root && fields_range.is_empty() && !root_ref) {
                            let resolved_by = entry
                                .fields_trait
                                .map(|(trait_name, _)| (trait_name, resolved_range));
                            plan.objects.push(StructItem {
                                name: tname,
                                rust,
                                description: self.ms_opt(t.description),
                                attrs: self.attrs(tname),
                                fields: fields_range,
                                kind: StructKind::Object { resolved_by },
                                boxed: self.boxed_types.contains(tname),
                                takeable: takeable_objects.contains(tname),
                            });
                        }
                    }
                    Kind::Interface | Kind::Union => {
                        let is_union = t.kind == Kind::Union;
                        let members_start = plan.all_members.len();
                        if is_union {
                            let mut seen = FxHashSet::default();
                            for &(name_sym, _) in &t.members {
                                if let Some(m) = self.model.get(self.ms(name_sym)) {
                                    let mname = self.ms(m.name);
                                    if seen.insert(mname) {
                                        plan.all_members.push((mname, self.names[mname]));
                                    }
                                }
                            }
                        } else if let Some(impls) = self.implementers.get(tname) {
                            let mut prev: Option<&str> = None;
                            for &m in impls {
                                let mname = self.ms(m.name);
                                if prev != Some(mname) {
                                    prev = Some(mname);
                                    plan.all_members.push((mname, self.names[mname]));
                                }
                            }
                        }
                        let members_range = IdxRange::new(members_start, plan.all_members.len());
                        let all_typed = plan
                            .members(members_range)
                            .iter()
                            .all(|&(mname, _)| !self.mapped(mname));
                        plan.abstracts.push(AbstractItem {
                            name: tname,
                            rust,
                            is_union,
                            description: self.ms_opt(t.description),
                            attrs: self.attrs(tname),
                            members: members_range,
                            boxed: self.boxed_types.contains(tname),
                            all_typed,
                        });
                    }
                }
            }
            if t.kind == Kind::Object {
                self.plan_methods(plan, t, entry, &aux_args[entry.args.range()]);
            }
            if let (Some(key), Some((trait_name, func))) = (entry.key, entry.entity_trait) {
                self.plan_entity(
                    plan,
                    t,
                    key,
                    trait_name,
                    func,
                    &aux_parsed_keys[entry.parsed_keys.range()],
                    &aux_nested_keys[entry.nested_keys.range()],
                );
            }
        }
    }

    fn plan_methods(
        &mut self,
        plan: &mut Plan<'a>,
        t: &'a TypeDef,
        aux: &Aux,
        arg_names: &[(&'a str, Sym)],
    ) {
        let Some((trait_name, register_fn)) = aux.fields_trait else {
            return;
        };
        let tname = self.ms(t.name);
        let rust = self.names[tname];
        let is_root = self.model.is_root(tname);
        let subscription = self.model.is_root_op(tname, OperationType::Subscription);
        let mut namer = LocalNamer::snake();
        let methods_start = plan.all_methods.len();
        let mut arg_cursor = 0usize;
        for f in &t.fields {
            let role = self.role_with_root(tname, is_root, f);
            let FieldRole::Method { is_async, stream } = role else {
                continue;
            };
            let fname = self.ms(f.name);
            let args = if f.args.is_empty() {
                None
            } else {
                // `arg_names` was collected in the exact same traversal order.
                debug_assert_eq!(arg_names[arg_cursor].0, fname);
                let sym = arg_names[arg_cursor].1;
                arg_cursor += 1;
                let fields =
                    self.push_input_fields(plan, t, self.model.field_args(f), false, Some(fname));
                plan.args.push(ArgsItem {
                    type_name: tname,
                    field_name: fname,
                    rust: sym,
                    description: self.ms_opt(f.description),
                    attrs: self.attrs("*"),
                    fields,
                });
                Some(sym)
            };
            let rust_name = namer.claim_field(fname, &mut self.scratch, &mut self.arena);
            let ret_ov = self.field_type_override(tname, fname);
            let (kind, ret) = if subscription {
                let event = if self.config.subscription_events.is_empty() {
                    None
                } else {
                    self.coord_buf.clear();
                    self.coord_buf.push_str(tname);
                    self.coord_buf.push('.');
                    self.coord_buf.push_str(fname);
                    self.config
                        .subscription_events
                        .get(self.coord_buf.as_str())
                        .map(|step| {
                            self.scratch.clear();
                            push_snake_case(fname, &mut self.scratch);
                            self.scratch.push_str("_event");
                            escape_field_ident_in_place(&mut self.scratch);
                            EventMethod {
                                rust: namer.claim(&self.scratch, &mut self.arena),
                                ty: step.rust_type.as_str(),
                                is_async: step.is_async,
                            }
                        })
                };
                let ret = self.ty_with_override(&f.ty, false, false, ret_ov);
                (MethodKind::Subscription { event }, ret)
            } else if stream {
                let item_ty =
                    f.ty.list_item()
                        .expect("validate_config rejects list_stream on non-list fields");
                let ret = self.ty_with_override(&item_ty, false, false, ret_ov);
                (MethodKind::ListStream { item_ty }, ret)
            } else {
                let ret = self.ty_with_override(&f.ty, false, false, ret_ov);
                (MethodKind::Plain, ret)
            };
            plan.all_methods.push(Method {
                field: fname,
                rust: rust_name,
                description: self.ms_opt(f.description),
                graphql_ty: &f.ty,
                deprecated: self.ms_opt(f.deprecated),
                args,
                ret,
                is_async,
                kind,
            });
        }
        plan.traits.push(TraitItem {
            type_name: tname,
            rust: trait_name,
            register_fn,
            kind: TraitKind::Fields {
                is_root,
                parent: (!is_root).then_some(rust),
                methods: IdxRange::new(methods_start, plan.all_methods.len()),
            },
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn plan_entity(
        &mut self,
        plan: &mut Plan<'a>,
        t: &'a TypeDef,
        key: Sym,
        trait_name: Sym,
        func: Sym,
        parsed_keys: &[ParsedKey<'a>],
        nested_keys: &[Sym],
    ) {
        let tname = self.ms(t.name);
        let mut hashable = true;
        let mut nested_cursor = 0usize;
        let (doc, shape) = if parsed_keys.len() == 1 {
            let k = t
                .keys
                .iter()
                .find(|k| k.resolvable)
                .expect("one resolvable key");
            let doc = KeyDoc::Single(self.ms(k.fields));
            let shape = match &parsed_keys[0] {
                ParsedKey::Flat(s) => {
                    let range = self.flat_key_fields(plan, t, s, &mut hashable, k.pos);
                    KeyShape::Struct(range)
                }
                ParsedKey::Ast(selection) => {
                    let range = self.ast_key_fields_range(
                        plan,
                        t,
                        selection,
                        nested_keys,
                        &mut nested_cursor,
                        &mut hashable,
                        k.pos,
                    );
                    KeyShape::Struct(range)
                }
                ParsedKey::Invalid => KeyShape::Enum(Vec::new()),
            };
            (doc, shape)
        } else {
            let mut selections = Vec::with_capacity(parsed_keys.len());
            let mut variants = Vec::with_capacity(parsed_keys.len());
            let mut variant_names = LocalNamer::pascal();
            let mut join_buf = String::new();
            for (k, parsed) in t.keys.iter().filter(|k| k.resolvable).zip(parsed_keys) {
                let k_fields = self.ms(k.fields);
                selections.push(k_fields);
                let range = match parsed {
                    ParsedKey::Flat(s) => self.flat_key_fields(plan, t, s, &mut hashable, k.pos),
                    ParsedKey::Ast(selection) => self.ast_key_fields_range(
                        plan,
                        t,
                        selection,
                        nested_keys,
                        &mut nested_cursor,
                        &mut hashable,
                        k.pos,
                    ),
                    ParsedKey::Invalid => continue,
                };
                join_buf.clear();
                for (i, f) in plan.fields(range).iter().enumerate() {
                    if i > 0 {
                        join_buf.push('_');
                    }
                    join_buf.push_str(f.key);
                }
                let variant =
                    variant_names.claim_variant(&join_buf, &mut self.scratch, &mut self.arena);
                variants.push((variant, k_fields, range));
            }
            let shape = if variants.len() == 1 {
                KeyShape::Struct(variants.pop().expect("one variant").2)
            } else {
                KeyShape::Enum(variants)
            };
            (KeyDoc::Multiple(selections), shape)
        };
        debug_assert_eq!(nested_cursor, nested_keys.len());
        plan.keys.push(KeyItem {
            type_name: tname,
            rust: key,
            doc,
            hashable,
            shape,
            top_level: true,
        });
        self.scratch.clear();
        self.scratch.push_str(self.paths().get(Rt::Option));
        self.scratch.push('<');
        self.scratch.push_str(self.arena.get(self.names[tname]));
        self.scratch.push('>');
        let ret = self.arena.push(&self.scratch);
        let representation = t.fields.iter().any(|f| f.external);
        plan.traits.push(TraitItem {
            type_name: tname,
            rust: trait_name,
            register_fn: func,
            kind: TraitKind::Entity {
                key,
                ret,
                is_async: self.config.async_entities.contains(tname),
                representation,
            },
        });
    }

    fn parse_key(&mut self, t: &TypeDef, key: &model::Key) -> ParsedKey<'a> {
        let key_fields = self.ms(key.fields);
        if is_flat_key_fields(key_fields) {
            return ParsedKey::Flat(key_fields);
        }
        let parsed = ast::parse_executable(&format!("{{{key_fields}}}"));
        let doc = match parsed.into_result() {
            Ok(doc) => doc,
            Err(errors) => {
                let message = format!(
                    "invalid `@key(fields: {key_fields:?})` on `{}`: {}",
                    self.ms(t.name),
                    errors[0].message
                );
                self.diags.push(Diagnostic::new(self.loc(key.pos), message));
                return ParsedKey::Invalid;
            }
        };
        match doc.definitions.into_iter().next() {
            Some(ast::Definition::Operation(op)) => ParsedKey::Ast(op.selection_set),
            _ => ParsedKey::Invalid,
        }
    }

    /// Resolve a leaf `@key` field on `owner` and push it to `out` (or record
    /// the diagnostic if missing or non-leaf).
    fn push_leaf_key_field(
        &mut self,
        owner: &'a TypeDef,
        name: &str,
        namer: &mut LocalNamer,
        out: &mut Vec<FieldItem<'a>>,
        hashable: &mut bool,
        pos: Pos,
    ) {
        if name == "__typename" {
            return;
        }
        let owner_name = self.ms(owner.name);
        let Some(field) = owner.field(name, &self.model.arena) else {
            let help = did_you_mean(name, owner.fields.iter().map(|f| self.model.str(f.name)));
            let mut d = Diagnostic::new(
                self.loc(pos),
                format!("`@key` selects `{owner_name}.{name}`, which does not exist"),
            );
            d.help = help;
            self.diags.push(d);
            return;
        };
        let fname = self.ms(field.name);
        let base_name = field.ty.base(&self.model.arena);
        let base_def = self.model.get(base_name);
        if !matches!(base_def.map(|d| d.kind), Some(Kind::Scalar | Kind::Enum)) {
            let message = format!(
                "`@key` of `{owner_name}` selects `{name}` without the subfields its type `{base_name}` needs",
            );
            self.diags.push(Diagnostic::new(self.loc(pos), message));
            return;
        }
        let field_ov = self.field_type_override(owner_name, fname);
        let leaf_hashable = if let Some(rust) = field_ov {
            is_hashable_rust_scalar(rust)
        } else if !self.config.scalars.is_empty()
            && let Some(scalar) = self.config.scalars.get(base_name)
        {
            is_hashable_rust_scalar(&scalar.rust_type)
        } else {
            matches!(base_name, "Int" | "String" | "ID" | "Boolean")
                || base_def.is_some_and(|d| d.kind == Kind::Enum && !self.mapped(base_name))
        };
        *hashable &= leaf_hashable;
        let ty = self.ty_with_override(&field.ty, false, false, field_ov);
        let rust = namer.claim_field(fname, &mut self.scratch, &mut self.arena);
        out.push(FieldItem {
            key: fname,
            rust,
            ty,
            value_kind: FieldValueKind::CloneOnly,
            take_kind: FieldTakeKind::Unsupported,
            description: None,
            default_text: None,
            extra_doc: false,
            deprecated: None,
            default: None,
        });
    }

    fn flat_key_fields(
        &mut self,
        plan: &mut Plan<'a>,
        owner: &'a TypeDef,
        fields_str: &'a str,
        hashable: &mut bool,
        pos: Pos,
    ) -> IdxRange {
        let mut namer = LocalNamer::snake();
        let start = plan.all_fields.len();
        for name in flat_key_field_names(fields_str) {
            self.push_leaf_key_field(owner, name, &mut namer, &mut plan.all_fields, hashable, pos);
        }
        IdxRange::new(start, plan.all_fields.len())
    }

    #[allow(clippy::too_many_arguments)]
    fn ast_key_fields_range(
        &mut self,
        plan: &mut Plan<'a>,
        owner: &'a TypeDef,
        selection: &ast::SelectionSet,
        nested_keys: &[Sym],
        nested_cursor: &mut usize,
        hashable: &mut bool,
        pos: Pos,
    ) -> IdxRange {
        let mut fields = Vec::with_capacity(selection.selections.len());
        self.key_fields(
            plan,
            owner,
            selection,
            nested_keys,
            nested_cursor,
            &mut fields,
            hashable,
            pos,
        );
        let start = plan.all_fields.len();
        plan.all_fields.extend(fields);
        IdxRange::new(start, plan.all_fields.len())
    }

    #[allow(clippy::too_many_arguments)]
    fn key_fields(
        &mut self,
        plan: &mut Plan<'a>,
        owner: &'a TypeDef,
        selection: &ast::SelectionSet,
        nested_keys: &[Sym],
        nested_cursor: &mut usize,
        out: &mut Vec<FieldItem<'a>>,
        hashable: &mut bool,
        pos: Pos,
    ) {
        let owner_name = self.ms(owner.name);
        let mut namer = LocalNamer::snake();
        for s in &selection.selections {
            let ast::Selection::Field(f) = s else {
                let message = format!(
                    "`@key` of `{owner_name}` uses a fragment, which code generation does not support",
                );
                self.diags.push(Diagnostic::new(self.loc(pos), message));
                continue;
            };
            let name = f.name.value.as_str();
            if f.selection_set.is_none() {
                self.push_leaf_key_field(owner, name, &mut namer, out, hashable, pos);
                continue;
            }
            if name == "__typename" {
                continue;
            }
            let Some(field) = owner.field(name, &self.model.arena) else {
                let help = did_you_mean(name, owner.fields.iter().map(|f| self.model.str(f.name)));
                let mut d = Diagnostic::new(
                    self.loc(pos),
                    format!("`@key` selects `{owner_name}.{name}`, which does not exist"),
                );
                d.help = help;
                self.diags.push(d);
                continue;
            };
            let fname = self.ms(field.name);
            let base_name = field.ty.base(&self.model.arena);
            let base_def = self.model.get(base_name);
            let ty = if let (Some(sub), Some(Kind::Object | Kind::Interface)) =
                (&f.selection_set, base_def.map(|d| d.kind))
            {
                let nested_def = base_def.expect("checked");
                // `nested_keys` was claimed in the exact same traversal order.
                let nested = nested_keys[*nested_cursor];
                *nested_cursor += 1;
                let mut nested_hashable = true;
                let nested_range = self.ast_key_fields_range(
                    plan,
                    nested_def,
                    sub,
                    nested_keys,
                    nested_cursor,
                    &mut nested_hashable,
                    pos,
                );
                *hashable &= nested_hashable;
                let nested_name = self.arena.get(nested).to_owned();
                let nested_ty = self.ty_override(&field.ty, &nested_name);
                plan.keys.push(KeyItem {
                    type_name: self.ms(nested_def.name),
                    rust: nested,
                    doc: KeyDoc::Nested {
                        owner: owner_name,
                        field: fname,
                    },
                    hashable: nested_hashable,
                    shape: KeyShape::Struct(nested_range),
                    top_level: false,
                });
                nested_ty
            } else {
                let message = format!(
                    "`@key` of `{owner_name}` selects `{name}` without the subfields its type `{base_name}` needs",
                );
                self.diags.push(Diagnostic::new(self.loc(pos), message));
                continue;
            };
            let rust = namer.claim_field(fname, &mut self.scratch, &mut self.arena);
            out.push(FieldItem {
                key: fname,
                rust,
                ty,
                value_kind: FieldValueKind::CloneOnly,
                take_kind: FieldTakeKind::Unsupported,
                description: None,
                default_text: None,
                extra_doc: false,
                deprecated: None,
                default: None,
            });
        }
    }
}

/// True when `s` is one or more plain GraphQL field names separated only by
/// ASCII whitespace or commas, so `ast::parse_executable(&format!("{{{s}}}"))`
/// would produce a flat list of plain `Field` selections with no sub-selections.
fn is_flat_key_fields(s: &str) -> bool {
    let mut any = false;
    let mut in_tok = false;
    for b in s.bytes() {
        match b {
            b' ' | b'\t' | b'\n' | b'\r' | b',' => {
                in_tok = false;
            }
            b'a'..=b'z' | b'A'..=b'Z' | b'_' => {
                any = true;
                in_tok = true;
            }
            b'0'..=b'9' if in_tok => {}
            _ => return false,
        }
    }
    any
}

#[inline]
fn flat_key_field_names(s: &str) -> impl Iterator<Item = &str> {
    s.split([' ', '\t', '\n', '\r', ','])
        .filter(|tok| !tok.is_empty())
}

fn rust_type_take_kind(rust: &str) -> FieldTakeKind {
    match rust.trim() {
        "bool" | "i32" | "i64" | "u32" | "u64" | "usize" | "f64" => FieldTakeKind::Copy,
        "String"
        | "::std::string::String"
        | "Id"
        | "artemis_server::Id"
        | "::artemis_server::Id" => FieldTakeKind::MemTake,
        "Value" | "artemis_server::Value" | "::artemis_server::Value" => FieldTakeKind::ReplaceNull,
        _ => FieldTakeKind::Unsupported,
    }
}

fn is_builtin_field_value_rust_type(rust: &str) -> bool {
    matches!(
        rust.trim(),
        "bool"
            | "i32"
            | "i64"
            | "u32"
            | "u64"
            | "usize"
            | "f64"
            | "String"
            | "::std::string::String"
            | "Id"
            | "artemis_server::Id"
            | "::artemis_server::Id"
            | "Value"
            | "artemis_server::Value"
            | "::artemis_server::Value"
    )
}

fn is_hashable_rust_scalar(rust: &str) -> bool {
    matches!(
        rust.trim(),
        "i32"
            | "i64"
            | "u32"
            | "u64"
            | "usize"
            | "bool"
            | "String"
            | "::std::string::String"
            | "Id"
            | "artemis_server::Id"
            | "::artemis_server::Id"
    )
}

pub(crate) const fn kind_word(kind: Kind) -> &'static str {
    match kind {
        Kind::Scalar => "scalar",
        Kind::Object => "object type",
        Kind::Interface => "interface",
        Kind::Union => "union",
        Kind::Enum => "enum",
        Kind::InputObject => "input object",
    }
}

/// Tarjan's strongly connected components over a flat CSR adjacency list;
/// returns each node's component id.
fn tarjan(n: usize, starts: &[usize], targets: &[(usize, Option<&str>)]) -> Vec<usize> {
    struct State<'a> {
        starts: &'a [usize],
        targets: &'a [(usize, Option<&'a str>)],
        index: Vec<Option<usize>>,
        low: Vec<usize>,
        on_stack: Vec<bool>,
        stack: Vec<usize>,
        next: usize,
        component: Vec<usize>,
        components: usize,
    }
    fn visit(s: &mut State<'_>, v: usize) {
        s.index[v] = Some(s.next);
        s.low[v] = s.next;
        s.next += 1;
        s.stack.push(v);
        s.on_stack[v] = true;
        for &(w, _) in &s.targets[s.starts[v]..s.starts[v + 1]] {
            match s.index[w] {
                None => {
                    visit(s, w);
                    s.low[v] = s.low[v].min(s.low[w]);
                }
                Some(iw) if s.on_stack[w] => s.low[v] = s.low[v].min(iw),
                Some(_) => {}
            }
        }
        if Some(s.low[v]) == s.index[v] {
            while let Some(w) = s.stack.pop() {
                s.on_stack[w] = false;
                s.component[w] = s.components;
                if w == v {
                    break;
                }
            }
            s.components += 1;
        }
    }
    let mut s = State {
        starts,
        targets,
        index: vec![None; n],
        low: vec![0; n],
        on_stack: vec![false; n],
        stack: Vec::new(),
        next: 0,
        component: vec![0; n],
        components: 0,
    };
    for v in 0..n {
        if s.index[v].is_none() {
            visit(&mut s, v);
        }
    }
    s.component
}
