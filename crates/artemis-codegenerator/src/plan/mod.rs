//! From the merged schema and the configuration to a plan of every Rust
//! item to emit: names (with keyword escaping and collision suffixes),
//! Rust types (nullability, lists, boxes that break recursive types),
//! which fields are struct fields and which are resolver methods, entity
//! keys, argument structs and traits.

mod defaults;
mod emit_plan;
mod validate;

use artemis_core::Value;
use artemis_parser as ast;

use crate::arena::{IdxRange, StrArena, Sym};
use crate::classify::{FieldFacts, FieldRole, classify};
use crate::config::{Config, Layout};
use crate::error::Diagnostic;
use crate::hash::{FxBuildHasher, FxHashMap, FxHashSet};
use crate::model::{self, Kind, Model, Pos, TypeDef, TypeRef};
use crate::naming::{
    Namer, RenameConflict, TypeName, decide_type_names, escape_type_ident_in_place,
    push_pascal_case, push_snake_case,
};
use crate::paths::Paths;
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

/// A struct field (or a `oneOf` variant): its GraphQL name, Rust name and
/// type, docs and default.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FieldItem<'a> {
    pub(crate) key: &'a str,
    pub(crate) rust: Sym,
    pub(crate) ty: Sym,
    /// How this field converts in `TypedObject::field` / `take_field`.
    pub(crate) value_kind: FieldValueKind,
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
}

#[derive(Debug)]
pub(crate) struct AbstractItem<'a> {
    pub(crate) name: &'a str,
    pub(crate) rust: Sym,
    pub(crate) is_union: bool,
    pub(crate) description: Option<&'a str>,
    pub(crate) attrs: Vec<&'a str>,
    /// Range into `Plan::all_members`: `(GraphQL type, Rust variant/type)`.
    pub(crate) members: IdxRange,
    /// `Box<Self>` appears in a recursive type (see [`StructItem::boxed`]).
    pub(crate) boxed: bool,
}

#[derive(Debug)]
pub(crate) enum KeyShape<'a> {
    Struct(Vec<FieldItem<'a>>),
    /// One variant per resolvable `@key`: (variant, the key's `fields`
    /// selection, its fields).
    Enum(Vec<(Sym, &'a str, Vec<FieldItem<'a>>)>),
}

#[derive(Debug)]
pub(crate) enum KeyDoc<'a> {
    TopLevel(Vec<&'a str>),
    Nested { owner: &'a str, field: &'a str },
}

#[derive(Debug)]
pub(crate) struct KeyItem<'a> {
    /// The GraphQL type whose fields the key reads (for error messages).
    pub(crate) type_name: &'a str,
    pub(crate) rust: Sym,
    pub(crate) doc: KeyDoc<'a>,
    pub(crate) derives: Vec<&'a str>,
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

/// Phase 1: validates configuration, claims schema type names and auxiliary
/// names, and computes recursive boxing edges. `Paths` does not exist yet.
pub(super) struct NamingPhase {
    pub(super) types: Namer,
    pub(super) fns: Namer,
}

/// Phase 2: `Paths` has been snapshotted from all claimed type and function
/// names (the `Namer`s are dropped), and Rust types / plan items are built.
pub(super) struct TypedPhase {
    pub(super) paths: Paths,
    /// `Config::field_type` coordinates consumed during `build` (for `NoOptionIgnored`).
    pub(super) used_field_types: FxHashSet<String>,
}

pub(super) struct Planner<'a, Phase> {
    pub(super) model: &'a Model,
    pub(super) sources: &'a [Source<'a>],
    pub(super) config: &'a Config,
    pub(super) sorted: Vec<&'a TypeDef>,
    pub(super) implementers: FxHashMap<&'a str, Vec<&'a TypeDef>>,
    pub(super) diags: Vec<Diagnostic>,
    /// Contiguous string arena moved into `Plan` at the end.
    pub(super) arena: StrArena,
    /// GraphQL type name → Rust name of the generated item or alias.
    pub(super) names: FxHashMap<&'a str, Sym>,
    /// Edges `(type, field)` whose struct field is boxed.
    pub(super) boxed_edges: FxHashSet<(&'a str, &'a str)>,
    pub(super) boxed_types: FxHashSet<&'a str>,
    /// Reusable formatting buffer for type names, identifiers and lookups.
    pub(super) scratch: String,
    /// Secondary scratch buffer so `role()` lookups don't collide with `scratch`.
    pub(super) coord_buf: String,
    pub(super) phase: Phase,
}

/// Output item collections populated during [`TypedPhase`] and moved into
/// [`Plan`] alongside `arena` and `paths` in [`Planner::finish`].
pub(super) struct PlanItems<'a> {
    pub(super) scalars: Vec<ScalarItem<'a>>,
    pub(super) enums: Vec<EnumItem<'a>>,
    pub(super) inputs: Vec<StructItem<'a>>,
    pub(super) objects: Vec<StructItem<'a>>,
    pub(super) abstracts: Vec<AbstractItem<'a>>,
    pub(super) keys: Vec<KeyItem<'a>>,
    pub(super) args: Vec<ArgsItem<'a>>,
    pub(super) traits: Vec<TraitItem<'a>>,
    pub(super) coercions: Vec<(&'a str, &'a str, &'a str)>,
    pub(super) properties: Vec<(&'a str, &'a str)>,
    pub(super) all_fields: Vec<FieldItem<'a>>,
    pub(super) all_enum_values: Vec<EnumValueItem<'a>>,
    pub(super) all_methods: Vec<Method<'a>>,
    pub(super) all_members: Vec<(&'a str, Sym)>,
    pub(super) all_resolved: Vec<&'a str>,
}

impl PlanItems<'_> {
    pub(super) fn with_capacities(
        total_fields: usize,
        total_values: usize,
        total_types: usize,
        total_members: usize,
    ) -> Self {
        Self {
            scalars: Vec::new(),
            enums: Vec::new(),
            inputs: Vec::new(),
            objects: Vec::new(),
            abstracts: Vec::new(),
            keys: Vec::new(),
            args: Vec::new(),
            traits: Vec::new(),
            coercions: Vec::new(),
            properties: Vec::new(),
            all_fields: Vec::with_capacity(total_fields),
            all_enum_values: Vec::with_capacity(total_values),
            all_methods: Vec::with_capacity(total_types),
            all_members: Vec::with_capacity(total_members),
            all_resolved: Vec::new(),
        }
    }
}

/// Aux names claimed for one type (indexed parallel to `Planner::sorted`).
#[derive(Default)]
pub(super) struct Aux {
    pub(super) args: IdxRange,
    pub(super) fields_trait: Option<(Sym, Sym)>,
    pub(super) entity_trait: Option<(Sym, Sym)>,
    pub(super) key: Option<Sym>,
    pub(super) nested_keys: IdxRange,
    pub(super) parsed_keys: Vec<Option<ast::SelectionSet>>,
}

/// Auxiliary names claimed during [`NamingPhase`] and consumed during [`TypedPhase`].
pub(super) struct AuxNames<'a> {
    pub(super) aux: Vec<Aux>,
    pub(super) args: Vec<(&'a str, Sym)>,
    pub(super) nested_keys: Vec<Sym>,
}

/// Plan the code for `model`, or return every problem found.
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
    for &t in &sorted {
        match t.kind {
            Kind::Object => {
                total_fields += t.fields.len();
                for f in &t.fields {
                    total_fields += f.args.len();
                }
                for &(iface, _) in &t.implements {
                    implementers.entry(model.str(iface)).or_default().push(t);
                    total_members += 1;
                }
            }
            Kind::InputObject => total_fields += t.input_fields.len(),
            Kind::Enum => total_values += t.values.len(),
            Kind::Union => total_members += t.members.len(),
            _ => {}
        }
    }

    let arena_cap = (n * 48 + total_fields * 24 + total_values * 16).max(1024);
    let naming = Planner::new(model, sources, config, sorted, implementers, arena_cap);
    let (typed, aux) = naming.into_typed()?;
    let items = PlanItems::with_capacities(total_fields, total_values, n, total_members);
    typed.finish(items, &aux, sdl)
}

impl<'a, Phase> Planner<'a, Phase> {
    #[inline]
    pub(super) fn ms(&self, sym: Sym) -> &'a str {
        self.model.str(sym)
    }

    #[inline]
    pub(super) fn ms_opt(&self, sym: Option<Sym>) -> Option<&'a str> {
        sym.map(|s| self.model.str(s))
    }

    pub(super) fn loc(&self, pos: Pos) -> crate::error::Location {
        model::location(self.sources, pos)
    }

    pub(super) fn type_names(&self) -> impl Iterator<Item = &str> {
        self.model.types.iter().map(|t| self.model.str(t.name))
    }

    pub(super) fn config_error(&mut self, message: String, help: Option<String>) {
        let mut d = Diagnostic::config(message);
        d.help = help;
        self.diags.push(d);
    }

    pub(super) fn unknown_type(&mut self, option: &str, name: &str) {
        let help = did_you_mean(name, self.type_names());
        self.config_error(format!("{option}: the schema has no type `{name}`"), help);
    }

    pub(super) fn mapped(&self, name: &str) -> bool {
        self.config.mapped_types.contains_key(name)
    }

    /// What `t.field` becomes (see [`classify`]).
    #[inline]
    pub(super) fn role(&mut self, t: &TypeDef, field: &model::Field) -> FieldRole {
        let tname = self.model.str(t.name);
        let mode =
            self.config
                .field_mode_with_buf(tname, self.model.str(field.name), &mut self.coord_buf);
        classify(
            FieldFacts {
                root: self.model.is_root(tname),
                args: !field.args.is_empty(),
                external: field.external,
            },
            mode,
        )
    }

    /// Is `t.field` a struct field (not a resolver method)?
    #[inline]
    pub(super) fn is_property(&mut self, t: &TypeDef, field: &model::Field) -> bool {
        self.role(t, field).is_property()
    }
}

impl<'a> Planner<'a, NamingPhase> {
    fn new(
        model: &'a Model,
        sources: &'a [Source<'a>],
        config: &'a Config,
        sorted: Vec<&'a TypeDef>,
        implementers: FxHashMap<&'a str, Vec<&'a TypeDef>>,
        arena_cap: usize,
    ) -> Self {
        let n = sorted.len();
        Self {
            model,
            sources,
            config,
            sorted,
            implementers,
            diags: Vec::new(),
            arena: StrArena::with_capacity(arena_cap),
            names: FxHashMap::with_capacity_and_hasher(n, FxBuildHasher::default()),
            boxed_edges: FxHashSet::default(),
            boxed_types: FxHashSet::default(),
            scratch: String::with_capacity(64),
            coord_buf: String::with_capacity(64),
            phase: NamingPhase {
                types: Namer::pascal_with_capacity(n * 2 + 8),
                fns: Namer::snake_with_capacity(n / 2 + 16),
            },
        }
    }

    fn name_types(&mut self) {
        self.phase.types.reserve("Resolvers");
        for name in [
            "register",
            "register_schema",
            "input_field_or_default",
            "with_typename",
            "unknown_abstract_type",
            "key_field",
            "try_key_field",
            "missing_key",
            "one_of_error",
        ] {
            self.phase.fns.reserve(name);
        }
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
        match decide_type_names(&mut self.phase.types, &types, &mut self.arena) {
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
        let mut edge_starts: Vec<usize> = Vec::with_capacity(nodes.len() + 1);
        let mut edge_targets: Vec<(usize, Option<&'a str>)> = Vec::with_capacity(nodes.len() * 3);
        for &t in &nodes {
            edge_starts.push(edge_targets.len());
            match t.kind {
                Kind::Object => {
                    for f in &t.fields {
                        if self.is_property(t, f)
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

    fn claim_aux_names(&mut self) -> AuxNames<'a> {
        let mut aux: Vec<Aux> = Vec::with_capacity(self.sorted.len());
        let mut aux_args: Vec<(&'a str, Sym)> = Vec::new();
        for idx in 0..self.sorted.len() {
            let t = self.sorted[idx];
            let tname = self.ms(t.name);
            let rust_sym = self.names[tname];
            let mut entry = Aux::default();
            if t.kind == Kind::Object {
                let args_start = aux_args.len();
                let mut any_method = false;
                for f in &t.fields {
                    if !self.is_property(t, f) {
                        any_method = true;
                        if !f.args.is_empty() {
                            let fname = self.ms(f.name);
                            self.scratch.clear();
                            self.scratch.push_str(self.arena.get(rust_sym));
                            push_pascal_case(fname, &mut self.scratch);
                            self.scratch.push_str("Args");
                            let name = self.phase.types.claim_sym(&self.scratch, &mut self.arena);
                            aux_args.push((fname, name));
                        }
                    }
                }
                entry.args = IdxRange::new(args_start, aux_args.len());
                if any_method {
                    self.scratch.clear();
                    self.scratch.push_str(self.arena.get(rust_sym));
                    self.scratch.push_str("Resolvers");
                    let name = self.phase.types.claim_sym(&self.scratch, &mut self.arena);

                    self.scratch.clear();
                    self.scratch.push_str("register_");
                    push_snake_case(self.arena.get(rust_sym), &mut self.scratch);
                    let func = self.phase.fns.claim_sym(&self.scratch, &mut self.arena);

                    entry.fields_trait = Some((name, func));
                }
            }
            if matches!(t.kind, Kind::Object | Kind::Interface) && t.is_resolvable_entity() {
                self.scratch.clear();
                self.scratch.push_str(self.arena.get(rust_sym));
                self.scratch.push_str("Key");
                entry.key = Some(self.phase.types.claim_sym(&self.scratch, &mut self.arena));

                self.scratch.clear();
                self.scratch.push_str(self.arena.get(rust_sym));
                self.scratch.push_str("Entity");
                let name = self.phase.types.claim_sym(&self.scratch, &mut self.arena);

                self.scratch.clear();
                self.scratch.push_str("register_");
                push_snake_case(self.arena.get(rust_sym), &mut self.scratch);
                self.scratch.push_str("_entity");
                let func = self.phase.fns.claim_sym(&self.scratch, &mut self.arena);

                entry.entity_trait = Some((name, func));
            }
            aux.push(entry);
        }
        let mut aux_nested_keys: Vec<Sym> = Vec::new();
        for (idx, entry) in aux.iter_mut().enumerate() {
            let Some(entity_key) = entry.key else {
                continue;
            };
            let t = self.sorted[idx];
            let nested_start = aux_nested_keys.len();
            let keys: Vec<&'a model::Key> = t.keys.iter().filter(|k| k.resolvable).collect();
            let mut parsed_keys = Vec::with_capacity(keys.len());
            for k in keys {
                let parsed = self.parse_key(t, k);
                if let Some(ref selection) = parsed {
                    self.claim_nested_key_names(t, entity_key, selection, &mut aux_nested_keys);
                }
                parsed_keys.push(parsed);
            }
            entry.nested_keys = IdxRange::new(nested_start, aux_nested_keys.len());
            entry.parsed_keys = parsed_keys;
        }
        AuxNames {
            aux,
            args: aux_args,
            nested_keys: aux_nested_keys,
        }
    }

    fn parse_key(&mut self, t: &TypeDef, key: &model::Key) -> Option<ast::SelectionSet> {
        let key_fields = self.ms(key.fields);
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
                return None;
            }
        };
        match doc.definitions.into_iter().next() {
            Some(ast::Definition::Operation(op)) => Some(op.selection_set),
            _ => None,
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
            if let (Some(sub), Some(nested_def)) = (&f.selection_set, base_def)
                && matches!(nested_def.kind, Kind::Object | Kind::Interface)
            {
                self.scratch.clear();
                self.scratch.push_str(self.arena.get(entity_key));
                push_pascal_case(name, &mut self.scratch);
                let nested = self.phase.types.claim_sym(&self.scratch, &mut self.arena);
                out.push(nested);
                self.claim_nested_key_names(nested_def, entity_key, sub, out);
            }
        }
    }

    /// Run the whole naming phase in its only valid order and move into
    /// [`TypedPhase`], or return the problems found.
    fn into_typed(mut self) -> Result<(Planner<'a, TypedPhase>, AuxNames<'a>), Vec<Diagnostic>> {
        self.validate_config();
        self.check_scalars();
        if !self.diags.is_empty() {
            return Err(self.diags);
        }
        self.name_types();
        if !self.diags.is_empty() {
            return Err(self.diags);
        }
        self.find_boxes();
        let aux = self.claim_aux_names();
        let paths = Paths::new(|n| self.phase.types.is_taken(n) || self.phase.fns.is_taken(n));
        let typed = Planner {
            model: self.model,
            sources: self.sources,
            config: self.config,
            sorted: self.sorted,
            implementers: self.implementers,
            diags: self.diags,
            arena: self.arena,
            names: self.names,
            boxed_edges: self.boxed_edges,
            boxed_types: self.boxed_types,
            scratch: self.scratch,
            coord_buf: self.coord_buf,
            phase: TypedPhase {
                paths,
                used_field_types: FxHashSet::default(),
            },
        };
        Ok((typed, aux))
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

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use super::*;
    use crate::paths::Rt;

    #[test]
    fn phase_typed_planner_snapshots_paths_and_transfers_into_plan() {
        let sdl = "
            type Query {
                string: String!
                value: Value
                option: Option
            }
            type Value { id: ID! }
            type Option { label: String }
        ";
        let sources = [Source {
            name: Cow::Borrowed("test.graphql"),
            text: Cow::Borrowed(sdl),
            path: None,
        }];
        let (model, diags) = Model::build(&sources);
        assert!(diags.is_empty(), "{diags:?}");
        let config = Config::new();

        let mut sorted: Vec<&TypeDef> = model.types.iter().filter(|t| !t.builtin).collect();
        sorted.sort_unstable_by(|a, b| model.str(a.name).cmp(model.str(b.name)));
        let n = sorted.len();
        let naming: Planner<'_, NamingPhase> = Planner::new(
            &model,
            &sources,
            &config,
            sorted,
            FxHashMap::default(),
            1024,
        );
        let (typed, aux): (Planner<'_, TypedPhase>, AuxNames<'_>) = naming.into_typed().unwrap();
        assert_eq!(typed.paths().uses(), [] as [String; 0]);
        typed.paths().mark(Rt::Arc);

        let items = PlanItems::with_capacities(8, 0, n, 0);
        let plan = typed.finish(items, &aux, Vec::new()).unwrap();
        assert_eq!(plan.paths.uses(), ["use std::sync::Arc;"]);
        assert_eq!(plan.paths.get(Rt::Option), "::core::option::Option");
        assert_eq!(plan.paths.get(Rt::Value), "::artemis_server::Value");
        assert_eq!(plan.paths.get(Rt::String), "String");
        assert!(
            plan.all_fields
                .iter()
                .any(|f| plan.str(f.ty) == "::core::option::Option<String>"),
            "Option.label must use qualified ::core::option::Option<String>"
        );
    }

    #[test]
    fn phase_typed_planner_claims_aux_names_after_schema_types() {
        let sdl = "
            type Query {
                stream(x: Int): String
            }
            type QueryResolvers {
                code: Int!
            }
            type QueryStreamArgs {
                code: Int!
            }
        ";
        let sources = [Source {
            name: Cow::Borrowed("aux.graphql"),
            text: Cow::Borrowed(sdl),
            path: None,
        }];
        let (model, diags) = Model::build(&sources);
        assert!(diags.is_empty(), "{diags:?}");
        let config = Config::new();
        let plan = plan(&model, &sources, &config, Vec::new()).unwrap();
        let objects: Vec<_> = plan.objects.iter().map(|o| plan.str(o.rust)).collect();
        assert_eq!(objects, ["QueryResolvers", "QueryStreamArgs"]);
        let traits: Vec<_> = plan.traits.iter().map(|t| plan.str(t.rust)).collect();
        assert_eq!(traits, ["QueryResolvers2"]);
        let args: Vec<_> = plan.args.iter().map(|a| plan.str(a.rust)).collect();
        assert_eq!(args, ["QueryStreamArgs2"]);
    }
}
