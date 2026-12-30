//! The model of an annotated function — its parameters' roles and its
//! return type — shared by resolvers, subscribe resolvers and entity
//! resolvers.
//!
//! Every parameter has one role, given by a parameter attribute or inferred
//! from its type:
//!
//! | Parameter | Role | Extracted with |
//! |---|---|---|
//! | `name: T` (no attribute), `#[arg("gqlName")]` | GraphQL argument | `ctx.arg::<T>("name")` |
//! | `name: T` in `#[entity]`, `#[field("field")]` | representation field | `input_field::<T>(rep.fields(), ..)` |
//! | `#[data] x: &T` / `Option<&T>` / `Arc<T>` / `Option<Arc<T>>` / `T` / `Option<T>` | app or request data | `ctx.data` / `data_opt` / `data_arc` / `data_arc_opt` / `.cloned()` |
//! | `data: ContextData` (with or without `#[data]` / `#[extract]`) | owned request + app data handle | `ctx.context_data()` |
//! | `#[extract] x: T` / `Option<T>` | custom `FromRequestCtx` / `FromCtx` / `FromEntityCtx` extractor (sync + `async fn`) | `Extract1::<T>::new().__artemis_extract[_entity]_ctx(&ctx)` |
//! | `#[local] x: &T` / `Option<&T>` / `Arc<T>` / `Option<Arc<T>>` / `T` / `Option<T>` | subtree local context | `ctx.local` / `local_opt` / `local_arc` / `.cloned()` |
//! | `local: &LocalContext` / `LocalContext` (with or without `#[local]`) | the local context map | `ctx.local_context()` / `.clone()` |
//! | `x: DataLoader<L>`, `#[loader("name")]` | this request's dataloader | `ctx.loader::<L>()` |
//! | `#[parent] p: &T` / `Arc<T>` / `T` / `&Value` / `Value`, `#[parent("field")] f: T` | the typed parent / raw parent value / one of its fields | `ctx.parent` / `parent_arc` / `parent_value` / `parent_field` |
//! | `ctx: &Ctx<'_>` / `Ctx<'_>`, `ctx: EntityCtx<'_>` | the context itself | — |
//! | `rep: Representation`, `reps: Vec<Representation>` | the raw representation(s) | — |
//! | `#[rep] key: T`, `#[rep] keys: Vec<T>` in `#[entity]` / `#[entity_key]` | typed representation(s) | `T::from_representation` / `entity_batch_typed` |

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::{ToTokens, TokenStreamExt, format_ident};
use syn::spanned::Spanned;
use syn::{FnArg, Ident, LitStr, Pat, ReturnType, Signature, Type};

use crate::args::Args;
use crate::diag::Errors;
use crate::emit::{self, Callee, CratePath};
use crate::names::to_camel_case_owned;
use crate::types::{is_named, named_or_ref, unwrap_first_arg, unwrap_named, unwrap_ref};

/// Where a function is registered.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Site {
    /// A field resolver (`#[query]`, `#[mutation]`, `#[resolver]`).
    Resolver,
    /// A subscribe resolver (`#[subscription]`): like a resolver, but there
    /// is no parent value.
    Subscription,
    /// A list-stream resolver (`stream` on `#[query]`, `#[mutation]`,
    /// `#[resolver]`): like a resolver (with a parent value), returning a
    /// stream of the list's items.
    ListStream,
    /// `#[entity]`, one representation per call.
    EntitySingle,
    /// `#[entity(batch)]`.
    EntityBatch,
    /// `#[entity_key(loader = L)]`: maps key fields to a dataloader key.
    EntityKey,
}

impl Site {
    const fn is_entity(self) -> bool {
        !matches!(self, Self::Resolver | Self::Subscription | Self::ListStream)
    }

    /// Whether the function returns a stream (of events or of items).
    const fn streams(self) -> bool {
        matches!(self, Self::Subscription | Self::ListStream)
    }

    const fn what(self) -> &'static str {
        match self {
            Self::Resolver => "a resolver",
            Self::Subscription => "a #[subscription] function",
            Self::ListStream => "a list-stream resolver",
            Self::EntitySingle | Self::EntityBatch => "an #[entity] function",
            Self::EntityKey => "an #[entity_key] function",
        }
    }
}

impl Site {
    /// Whether the generated call passes a parameter of role `role` at
    /// this site (`Supplied` in `spec/Params.tla`). An `#[entity_key]`
    /// closure only receives the representation's key fields (or
    /// `&Representation`); a subscribe resolver has no parent value.
    pub(crate) const fn admits(self, role: &Role<'_>) -> bool {
        match self {
            Self::EntityKey => {
                matches!(
                    role,
                    Role::Input { .. } | Role::Representation { by_ref: true } | Role::TypedRep
                )
            }
            Self::Subscription => !matches!(role, Role::Parent { .. }),
            Self::Resolver | Self::ListStream | Self::EntitySingle | Self::EntityBatch => true,
        }
    }
}

/// What a parameter does with the closure's context or representation(s)
/// in the generated call. `Ctx`, `Representation` and
/// `Vec<Representation>` are not `Copy`: a by-value parameter moves them
/// (`EntityCtx` is `Copy` and every extraction borrows, so neither counts).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Use {
    /// Neither.
    None,
    /// `ctx: Ctx<'_>`.
    MoveCtx,
    /// `ctx: &Ctx<'_>`.
    BorrowCtx,
    /// `rep: Representation` / `reps: Vec<Representation>`.
    MoveRep,
    /// `rep: &Representation`.
    BorrowRep,
}

impl Use {
    pub(crate) const fn of(role: &Role<'_>) -> Self {
        match role {
            Role::Ctx { by_ref: false } => Self::MoveCtx,
            Role::Ctx { by_ref: true } => Self::BorrowCtx,
            Role::Representation { by_ref: false }
            | Role::Representations
            | Role::TypedReps { .. } => Self::MoveRep,
            Role::Representation { by_ref: true } => Self::BorrowRep,
            _ => Self::None,
        }
    }
}

/// How the parameters so far use one value (the context, or the
/// representation(s)).
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub(crate) enum Taken {
    /// Not used.
    #[default]
    Unused,
    /// Borrowed (any number of times).
    Borrowed,
    /// Moved (once).
    Moved,
}

impl Taken {
    /// `Step` in `spec/Params.tla`: a value is moved only if unused, and
    /// used only if not moved.
    #[deny(clippy::wildcard_enum_match_arm)]
    const fn step(self, moves: bool) -> Option<Self> {
        match self {
            Self::Unused => {
                if moves {
                    Some(Self::Moved)
                } else {
                    Some(Self::Borrowed)
                }
            }
            Self::Borrowed => {
                if moves {
                    None
                } else {
                    Some(Self::Borrowed)
                }
            }
            Self::Moved => None,
        }
    }
}

/// The uses made so far by a function's parameters: the state of the
/// `MovedAtMostOnce` rule of `spec/Params.tla`, one step per parameter.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub(crate) struct Uses {
    ctx: Taken,
    rep: Taken,
}

/// A parameter that would use a moved value.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Conflict {
    /// The context is moved by one parameter and used by another.
    Ctx,
    /// The representation is moved by one parameter and used by another.
    Rep,
}

impl Uses {
    /// The next parameter's use.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn take(self, u: Use) -> Result<Self, Conflict> {
        match u {
            Use::None => Ok(self),
            Use::MoveCtx | Use::BorrowCtx => match self.ctx.step(matches!(u, Use::MoveCtx)) {
                Some(ctx) => Ok(Self { ctx, ..self }),
                None => Err(Conflict::Ctx),
            },
            Use::MoveRep | Use::BorrowRep => match self.rep.step(matches!(u, Use::MoveRep)) {
                Some(rep) => Ok(Self { rep, ..self }),
                None => Err(Conflict::Rep),
            },
        }
    }
}

/// How injected data is taken.
#[derive(Clone, Copy)]
pub(crate) enum Data<'a> {
    Ref(&'a Type),
    OptRef(&'a Type),
    Arc(&'a Type),
    OptArc(&'a Type),
    Owned(&'a Type),
    OptOwned(&'a Type),
}

impl<'a> Data<'a> {
    const fn inner(self) -> &'a Type {
        match self {
            Self::Ref(t)
            | Self::OptRef(t)
            | Self::Arc(t)
            | Self::OptArc(t)
            | Self::Owned(t)
            | Self::OptOwned(t) => t,
        }
    }
}

/// A parameter's role.
#[derive(Clone)]
pub(crate) enum Role<'a> {
    /// A GraphQL argument (resolvers) or representation field (entities).
    Input {
        name: String,
        span: Span,
        /// Named explicitly with `#[arg]` / `#[field]`.
        explicit: bool,
    },
    Ctx {
        by_ref: bool,
    },
    EntityCtx {
        by_ref: bool,
    },
    Representation {
        by_ref: bool,
    },
    Representations,
    /// `#[rep] key: T` in `#[entity]` / `#[entity_key]` (`T: FromRepresentation`).
    TypedRep,
    /// `#[rep] keys: Vec<T>` in `#[entity(batch)]` (`T: FromRepresentation`).
    TypedReps {
        elem: &'a Type,
    },
    Data(Data<'a>),
    ContextData,
    Extract,
    Local(Data<'a>),
    LocalContext {
        by_ref: bool,
    },
    Loader {
        loader: &'a Type,
        name: Option<LitStr>,
    },
    Parent {
        field: Option<LitStr>,
    },
}

/// A parameter.
#[derive(Clone)]
pub(crate) struct Param<'a> {
    pub(crate) input_idx: usize,
    pub(crate) ty: &'a Type,
    pub(crate) role: Role<'a>,
}

/// The return type.
#[derive(Clone, Copy)]
pub(crate) enum Output<'a> {
    /// No return type (`()`).
    Unit,
    /// `T`.
    Plain(&'a Type),
    /// `Result<T, E>`: `T`.
    Result(&'a Type),
}

impl<'a> Output<'a> {
    /// The success type (what the SDL type is checked against).
    pub(crate) const fn value_type(self) -> Option<&'a Type> {
        match self {
            Self::Unit => None,
            Self::Plain(t) | Self::Result(t) => Some(t),
        }
    }
}

/// How a parsed function receives `&self`, if at all.
///
/// Replaces the previous dual booleans (`receiver`, `parent_receiver`) so an
/// impossible `(true, true)` combination cannot be represented and every codegen
/// branch matches exhaustively (`spec/Params.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub(crate) enum Receiver {
    /// Free function or associated function without `self`.
    #[default]
    None,
    /// `&self` on a stateful container moved into `Arc<Self>` at registration
    /// (`#[resolvers]`, `#[object]`, `#[object(extends)]`, `#[object(subscription)]`).
    SelfArc,
    /// `&self` extracted from the GraphQL parent object (`ctx.parent::<Self>()` /
    /// `ctx.parent_arc::<Self>()`) on `#[object(complex)]` field resolvers.
    Parent,
}

/// How the enclosing container supplies `&self` to a function (`spec/Params.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ReceiverMode {
    /// Free function outside any `impl` block (no `self` available).
    FreeFn,
    /// Stateful `impl` block moved into `Arc<Self>` at registration.
    SelfArc,
    /// `#[object(complex)]` `impl` block where `&self` is the parent object
    /// (available on field/stream resolvers, never on entity resolvers).
    Parent,
}

/// Why a `self` receiver on a function is rejected (`spec/Params.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ReceiverError {
    /// Receiver is not `&self` (`self`, `mut self`, `&mut self`).
    NotSharedRef,
    /// `#[entity_key]` only projects key fields to a loader key and cannot take `self`.
    EntityKey,
    /// Free function outside `#[resolvers]` cannot take `self`.
    FreeFn,
    /// `#[object(complex)]` entity resolver constructs `Self` and has no `self` instance.
    ComplexNoSelf,
}

/// Pure decision table for receiver classification (`spec/Params.tla` `DecideReceiver`).
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn decide_receiver(
    site: Site,
    mode: ReceiverMode,
    has_receiver: bool,
    is_shared_ref: bool,
) -> Result<Receiver, ReceiverError> {
    if !has_receiver {
        return Ok(Receiver::None);
    }
    if !is_shared_ref {
        return Err(ReceiverError::NotSharedRef);
    }
    if matches!(site, Site::EntityKey) {
        return Err(ReceiverError::EntityKey);
    }
    match mode {
        ReceiverMode::FreeFn => Err(ReceiverError::FreeFn),
        ReceiverMode::SelfArc => Ok(Receiver::SelfArc),
        ReceiverMode::Parent => match site {
            Site::Resolver | Site::ListStream => Ok(Receiver::Parent),
            Site::Subscription | Site::EntitySingle | Site::EntityBatch | Site::EntityKey => {
                Err(ReceiverError::ComplexNoSelf)
            }
        },
    }
}

/// A parsed function borrowing its identifier and types from its `Signature`.
#[derive(Clone)]
pub(crate) struct Func<'a> {
    pub(crate) ident: &'a Ident,
    pub(crate) is_async: bool,
    pub(crate) receiver: Receiver,
    pub(crate) params: Vec<Param<'a>>,
    pub(crate) output: Output<'a>,
}

impl<'a> Func<'a> {
    /// Whether the function receives `&self` via a registered `Arc<Self>`.
    pub(crate) const fn is_self_arc(&self) -> bool {
        matches!(self.receiver, Receiver::SelfArc)
    }

    /// Whether the function receives `&self` from `ctx.parent::<Self>()` / `parent_arc`.
    pub(crate) const fn is_parent_receiver(&self) -> bool {
        matches!(self.receiver, Receiver::Parent)
    }

    /// Whether any parameter moves `Ctx` or `Representation` by value (in
    /// which case extractions must bind locals before the call so borrows of
    /// `ctx`/`rep` finish before the move).
    fn moves_ctx_or_rep(&self) -> bool {
        self.params
            .iter()
            .any(|p| matches!(Use::of(&p.role), Use::MoveCtx | Use::MoveRep))
    }

    /// Number of fallible extractions (including `Receiver::Parent`).
    fn fallible_count(&self) -> usize {
        usize::from(self.is_parent_receiver())
            + self
                .params
                .iter()
                .filter(|p| matches!(param_kind(p), ParamKind::Bound { fallible: true }))
                .count()
    }

    /// Whether the function reads the context itself (and may read
    /// arguments the macro cannot see).
    pub(crate) fn takes_ctx(&self) -> bool {
        self.params
            .iter()
            .any(|p| matches!(p.role, Role::Ctx { .. }))
    }

    /// The `impl Stream` a field resolver returns (`#[query]` /
    /// `#[mutation]` / `#[resolver]` without `stream`): reported by
    /// `item::misplaced_stream`, which knows what the field is.
    pub(crate) fn misplaced_stream(&self) -> Option<&'a syn::TypeImplTrait> {
        match self.output.value_type() {
            Some(Type::ImplTrait(t)) if bounds_name(&t.bounds, "Stream") => Some(t),
            _ => None,
        }
    }

    /// The input (argument / representation field) parameters.
    pub(crate) fn inputs(&self) -> impl Iterator<Item = (&Param<'a>, &str, Span)> {
        self.params.iter().filter_map(|p| match &p.role {
            Role::Input { name, span, .. } => Some((p, name.as_str(), *span)),
            _ => None,
        })
    }

    /// Element type `T` when a batch entity function takes `#[rep] keys: Vec<T>`.
    pub(crate) fn typed_reps_elem(&self) -> Option<&'a Type> {
        self.params.iter().find_map(|p| match p.role {
            Role::TypedReps { elem } => Some(elem),
            _ => None,
        })
    }

    /// Whether the function has a `#[rep] key: T` parameter.
    pub(crate) fn has_typed_rep(&self) -> bool {
        self.params.iter().any(|p| matches!(p.role, Role::TypedRep))
    }

    /// Count of batch keys parameters (`Role::Input`, `Role::Representations`,
    /// or `Role::TypedReps`).
    pub(crate) fn batch_keys_count(&self) -> usize {
        self.params
            .iter()
            .filter(|p| {
                matches!(
                    p.role,
                    Role::Input { .. } | Role::Representations | Role::TypedReps { .. }
                )
            })
            .count()
    }
}

fn helper_name(attr: &syn::Attribute) -> Option<&'static str> {
    let path = attr.path();
    if path.segments.len() != 1 {
        return None;
    }
    let ident = &path.segments[0].ident;
    if ident == "arg" {
        Some("arg")
    } else if ident == "field" {
        Some("field")
    } else if ident == "data" {
        Some("data")
    } else if ident == "extract" {
        Some("extract")
    } else if ident == "local" {
        Some("local")
    } else if ident == "loader" {
        Some("loader")
    } else if ident == "parent" {
        Some("parent")
    } else if ident == "rep" {
        Some("rep")
    } else {
        None
    }
}

/// A parameter attribute stripped from `sig.inputs[input_idx]` prior to
/// borrowed analysis (`func::parse`).
pub(crate) struct StrippedHelper {
    pub(crate) input_idx: usize,
    pub(crate) name: &'static str,
    pub(crate) attr: syn::Attribute,
}

/// Remove parameter attributes (`#[arg]`, `#[field]`, `#[data]`, `#[extract]`,
/// `#[local]`, `#[loader]`, `#[parent]`, `#[rep]`) from `sig.inputs` in place, returning
/// the first parameter attribute found per parameter (and reporting duplicates
/// in `errors`).
pub(crate) fn strip_helpers(sig: &mut Signature, errors: &mut Errors) -> Vec<StrippedHelper> {
    let mut helpers = Vec::new();
    for (input_idx, input) in sig.inputs.iter_mut().enumerate() {
        let FnArg::Typed(pt) = input else {
            continue;
        };
        if pt.attrs.is_empty() {
            continue;
        }
        let mut found = false;
        let mut i = 0;
        while i < pt.attrs.len() {
            if let Some(name) = helper_name(&pt.attrs[i]) {
                let attr = pt.attrs.remove(i);
                if found {
                    errors.spanned(
                        &attr,
                        format!("`#[{name}]`: a parameter takes one parameter attribute"),
                    );
                } else {
                    found = true;
                    helpers.push(StrippedHelper {
                        input_idx,
                        name,
                        attr,
                    });
                }
            } else {
                i += 1;
            }
        }
    }
    helpers
}

/// Analyse `sig` for `site` and `receiver_mode` using parameter attributes
/// previously stripped by [`strip_helpers`], borrowing identifiers and types
/// directly from `sig` without cloning AST nodes.
#[allow(clippy::too_many_lines)]
pub(crate) fn parse<'a>(
    sig: &'a Signature,
    helpers: &[StrippedHelper],
    site: Site,
    receiver_mode: ReceiverMode,
    errors: &mut Errors,
) -> Func<'a> {
    if let Some(param) = sig
        .generics
        .params
        .iter()
        .find(|p| !matches!(p, syn::GenericParam::Lifetime(_)))
    {
        errors.spanned(
            param,
            format!(
                "{} cannot be generic: the macro must name every argument type",
                site.what()
            ),
        );
    }
    let mut receiver = Receiver::None;
    let mut params = Vec::with_capacity(sig.inputs.len());
    let mut uses = Uses::default();
    let mut h_pos = 0usize;
    for (input_idx, input) in sig.inputs.iter().enumerate() {
        match input {
            FnArg::Receiver(r) => {
                let is_shared_ref = r.reference.is_some() && r.mutability.is_none();
                match decide_receiver(site, receiver_mode, true, is_shared_ref) {
                    Ok(rec) => receiver = rec,
                    Err(ReceiverError::NotSharedRef) => {
                        errors.spanned(
                            r,
                            "take `&self`: the value is shared by every request (registration \
                             moves it into an `Arc`)",
                        );
                    }
                    Err(ReceiverError::EntityKey) => {
                        errors.spanned(
                            r,
                            "an #[entity_key] function only maps key fields to a loader key; it \
                             cannot take `self`",
                        );
                    }
                    Err(ReceiverError::FreeFn) => {
                        errors.at(
                            sig.ident.span(),
                            "functions taking `self` must be in a #[resolvers] impl block",
                        );
                    }
                    Err(ReceiverError::ComplexNoSelf) => {
                        errors.spanned(
                            r,
                            "an #[entity] method on #[object(complex)] constructs the object from \
                             a representation and cannot take `self`",
                        );
                    }
                }
            }
            FnArg::Typed(pt) => {
                let helper = if helpers.get(h_pos).is_some_and(|h| h.input_idx == input_idx) {
                    let h = &helpers[h_pos];
                    h_pos += 1;
                    Some((h.name, &h.attr))
                } else {
                    None
                };
                let ident_ref = match &*pt.pat {
                    Pat::Ident(p) if p.by_ref.is_none() && p.subpat.is_none() => Some(&p.ident),
                    other => {
                        errors.spanned(
                            other,
                            "use a plain identifier here: the macro derives the GraphQL name from it",
                        );
                        None
                    }
                };
                let Some(role) = role(
                    ident_ref,
                    &pt.ty,
                    helper,
                    site,
                    sig.asyncness.is_some(),
                    errors,
                ) else {
                    continue;
                };
                if !admit(site, &role, &pt.ty, &mut uses, errors) {
                    continue;
                }
                params.push(Param {
                    input_idx,
                    ty: &pt.ty,
                    role,
                });
            }
        }
    }
    let output = output_of(&sig.output);
    check_impl_return(output, site, errors);
    Func {
        ident: &sig.ident,
        is_async: sig.asyncness.is_some(),
        receiver,
        params,
        output,
    }
}

/// An `impl Trait` return: only a subscription or a list-stream resolver
/// returns one (`impl Stream`); elsewhere an `async fn` replaces `impl
/// Future`, and a stream belongs to `#[subscription]` or `stream`.
fn check_impl_return(output: Output<'_>, site: Site, errors: &mut Errors) {
    if let Some(Type::ImplTrait(t)) = output.value_type() {
        if site == Site::Resolver && bounds_name(&t.bounds, "Stream") {
            // `Func::misplaced_stream`: reported with what the field is
            // (a list field may stream; a subscription field takes
            // `#[subscription]`).
        } else if !site.streams() && bounds_name(&t.bounds, "Stream") {
            errors.spanned(
                t,
                format!(
                    "{} returns one value, not a stream: a stream of events is returned by a \
                 `#[subscription]` function, on a subscription root field",
                    site.what()
                ),
            );
        } else if !site.streams() || bounds_name(&t.bounds, "Future") {
            errors.spanned(t, "write an `async fn` instead of returning `impl Future`");
        }
    }
}

/// Whether one of `bounds` is a trait named `name` (by its last segment).
fn bounds_name<'a>(bounds: impl IntoIterator<Item = &'a syn::TypeParamBound>, name: &str) -> bool {
    bounds.into_iter().any(|b| match b {
        syn::TypeParamBound::Trait(t) => t.path.segments.last().is_some_and(|s| s.ident == name),
        _ => false,
    })
}

/// The item type of a subscription's stream type, when the macro can see
/// it: `impl Stream<Item = T>`, `dyn Stream<Item = T>` behind `Box` /
/// `Pin<Box<..>>`, or `BoxStream<'_, T>`. `None` for a named stream type
/// (only rustc knows its item).
pub(crate) fn stream_item(ty: &Type) -> Option<&Type> {
    match ty {
        Type::ImplTrait(t) => stream_bound_item(&t.bounds),
        Type::TraitObject(t) => stream_bound_item(&t.bounds),
        Type::Paren(p) => stream_item(&p.elem),
        Type::Group(g) => stream_item(&g.elem),
        Type::Path(p) => {
            let last = p.path.segments.last()?;
            let syn::PathArguments::AngleBracketed(args) = &last.arguments else {
                return None;
            };
            let mut types = args.args.iter().filter_map(|a| match a {
                syn::GenericArgument::Type(t) => Some(t),
                _ => None,
            });
            if last.ident == "BoxStream" || last.ident == "LocalBoxStream" {
                types.next()
            } else if last.ident == "Box" || last.ident == "Pin" {
                types.next().and_then(stream_item)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// `Item` of a `Stream<Item = T>` bound among `bounds`.
fn stream_bound_item(
    bounds: &syn::punctuated::Punctuated<syn::TypeParamBound, syn::Token![+]>,
) -> Option<&Type> {
    bounds.iter().find_map(|b| {
        let syn::TypeParamBound::Trait(t) = b else {
            return None;
        };
        let last = t.path.segments.last()?;
        if last.ident != "Stream" {
            return None;
        }
        let syn::PathArguments::AngleBracketed(args) = &last.arguments else {
            return None;
        };
        args.args.iter().find_map(|a| match a {
            syn::GenericArgument::AssocType(at) if at.ident == "Item" => Some(&at.ty),
            _ => None,
        })
    })
}

/// The return type: `()`, `T` or `Result<T, E>`.
fn output_of(output: &ReturnType) -> Output<'_> {
    match output {
        ReturnType::Default => Output::Unit,
        ReturnType::Type(_, ty) => match unwrap_first_arg(ty, "Result") {
            Some(ok) => Output::Result(ok),
            None => Output::Plain(ty),
        },
    }
}

/// Whether a classified parameter is kept: the site's call passes it
/// (`Site::admits`) and it does not conflict with the uses of the
/// parameters before it (`Uses::take`); else an error spanned on `ty`.
fn admit(site: Site, role: &Role<'_>, ty: &Type, uses: &mut Uses, errors: &mut Errors) -> bool {
    if !site.admits(role) {
        errors.spanned(
            ty,
            if site == Site::Subscription {
                "a subscribe resolver has no parent value (it runs on the subscription root); \
                 map each event with `ServerBuilder::subscription_event` instead"
            } else if matches!(role, Role::Representation { by_ref: false }) {
                "an #[entity_key] function borrows the representation: take `&Representation`"
            } else {
                "an #[entity_key] function only takes key fields, `#[rep] key: T`, or `&Representation`: move \
                 this parameter to a resolver"
            },
        );
        return false;
    }
    match uses.take(Use::of(role)) {
        Ok(next) => {
            *uses = next;
            true
        }
        Err(Conflict::Ctx) => {
            errors.spanned(
                ty,
                "the context is taken by another parameter: a function takes `Ctx<'_>` by \
                 value once, or `&Ctx<'_>` any number of times",
            );
            false
        }
        Err(Conflict::Rep) => {
            errors.spanned(
                ty,
                "the representation is taken by another parameter: a function takes it by \
                 value once, or by reference any number of times",
            );
            false
        }
    }
}

#[allow(clippy::too_many_lines, clippy::single_match_else)]
fn role<'a>(
    ident: Option<&Ident>,
    ty: &'a Type,
    helper: Option<(&'static str, &syn::Attribute)>,
    site: Site,
    is_async: bool,
    errors: &mut Errors,
) -> Option<Role<'a>> {
    let borrow_hint = "async functions return a `'static` future, so they cannot borrow from \
                       the request context";
    if let Type::ImplTrait(_) = ty {
        errors.spanned(ty, "parameters cannot be `impl Trait`: name the type");
        return None;
    }
    if site == Site::EntityKey {
        match helper {
            None | Some(("field" | "rep", _)) => {}
            Some((name, attr)) => {
                errors.spanned(
                    attr,
                    format!(
                        "`#[{name}]` is not available here: an #[entity_key] function only takes \
                         key fields, `#[rep] key: T`, or `&Representation`"
                    ),
                );
                return None;
            }
        }
    }
    let input = |name: Option<&LitStr>, errors: &mut Errors| -> Option<Role<'a>> {
        if let Some(inner) = unwrap_ref(ty) {
            let owned = if is_named(inner, "str") {
                "String".to_owned()
            } else {
                inner.to_token_stream().to_string()
            };
            errors.spanned(
                ty,
                format!(
                    "{} are converted into owned values; take `{owned}`",
                    if site.is_entity() {
                        "representation fields"
                    } else {
                        "arguments"
                    }
                ),
            );
            return None;
        }
        let explicit = name.is_some();
        let (name, span) = match name {
            Some(n) => (n.value(), n.span()),
            None => match ident {
                Some(id) => (to_camel_case_owned(id.to_string()), id.span()),
                None => ("__artemisUnnamed".to_owned(), Span::call_site()),
            },
        };
        Some(Role::Input {
            name,
            span,
            explicit,
        })
    };
    match helper {
        Some((kind, attr)) => {
            let args = errors.take(Args::from_attr(attr))?;
            match kind {
                "arg" | "field" => {
                    let wrong = match (kind, site.is_entity()) {
                        ("arg", true) => {
                            Some("#[entity] functions take representation fields: use `#[field]`")
                        }
                        ("field", false) => Some(
                            "`#[field]` is for #[entity] functions; use `#[arg]` for arguments",
                        ),
                        _ => None,
                    };
                    if let Some(msg) = wrong {
                        errors.spanned(attr, msg);
                        return None;
                    }
                    let what = if kind == "arg" { "#[arg]" } else { "#[field]" };
                    let name = errors.take(args.name(what))?;
                    if site == Site::EntityBatch {
                        return batch_input(ident, ty, name, true, errors);
                    }
                    input(name.as_ref(), errors)
                }
                "data" => {
                    errors.take(args.check("#[data]", &[], 0))?;
                    let data = data_form(ty);
                    if is_named(data.inner(), "ContextData") || wraps_context_data(data.inner()) {
                        if matches!(data, Data::Owned(t) if is_named(t, "ContextData")) {
                            return Some(Role::ContextData);
                        }
                        errors.spanned(
                            ty,
                            "`ContextData` is always available and cheap to clone; take \
                             `ContextData` directly by value (not behind `&`, `Option`, or `Arc`)",
                        );
                        return None;
                    }
                    if is_async && matches!(data, Data::Ref(_) | Data::OptRef(_)) {
                        errors.spanned(
                            ty,
                            format!("{borrow_hint}: take `Arc<T>` or an owned `T: Clone` instead"),
                        );
                        return None;
                    }
                    Some(Role::Data(data))
                }
                "extract" => {
                    errors.take(args.check("#[extract]", &[], 0))?;
                    if let Some(inner) = unwrap_ref(ty) {
                        errors.spanned(
                            ty,
                            format!(
                                "`#[extract]` produces an owned value; take `{}` by value",
                                inner.to_token_stream()
                            ),
                        );
                        return None;
                    }
                    if let Some(opt_inner) = unwrap_named(ty, "Option")
                        && let Some(inner) = unwrap_ref(opt_inner)
                    {
                        errors.spanned(
                            ty,
                            format!(
                                "`#[extract]` produces an owned value; take `Option<{}>` by value",
                                inner.to_token_stream()
                            ),
                        );
                        return None;
                    }
                    Some(Role::Extract)
                }
                "local" => {
                    errors.take(args.check("#[local]", &[], 0))?;
                    let data = data_form(ty);
                    if wraps_local_context(data.inner()) {
                        // `&Arc<LocalContext>`, `Option<&Arc<LocalContext>>`,
                        // `Option<Option<LocalContext>>`, ...: still a wrapped
                        // `LocalContext`, never a nested lookup.
                        errors.spanned(
                            ty,
                            "`LocalContext` is always available and cheap to clone; take \
                             `LocalContext` directly (not wrapped in `Option` or `Arc`)",
                        );
                        return None;
                    }
                    if is_named(data.inner(), "LocalContext") {
                        return match data {
                            Data::Owned(_) => Some(Role::LocalContext { by_ref: false }),
                            Data::Ref(_) => {
                                if is_async {
                                    errors.spanned(
                                        ty,
                                        format!("{borrow_hint}: take `LocalContext` by value"),
                                    );
                                    None
                                } else {
                                    Some(Role::LocalContext { by_ref: true })
                                }
                            }
                            Data::OptRef(_)
                            | Data::Arc(_)
                            | Data::OptArc(_)
                            | Data::OptOwned(_) => {
                                errors.spanned(
                                    ty,
                                    if is_async {
                                        "`LocalContext` is always available and cheap to clone; \
                                         take `LocalContext` directly (not wrapped in `Option` or \
                                         `Arc`)"
                                    } else {
                                        "`LocalContext` is always available and cheap to clone; \
                                         take `&LocalContext` or `LocalContext` directly (not \
                                         wrapped in `Option` or `Arc`)"
                                    },
                                );
                                None
                            }
                        };
                    }
                    if is_async && matches!(data, Data::Ref(_) | Data::OptRef(_)) {
                        errors.spanned(
                            ty,
                            format!("{borrow_hint}: take `Arc<T>` or an owned `T: Clone` instead"),
                        );
                        return None;
                    }
                    Some(Role::Local(data))
                }
                "loader" => {
                    let name = errors.take(args.name("#[loader]"))?;
                    loader(ty, name, errors)
                }
                "parent" => {
                    if site.is_entity() {
                        errors.spanned(attr, "#[entity] functions have no parent value; use `#[field]` for representation fields");
                        return None;
                    }
                    let field = errors.take(args.name("#[parent]"))?;
                    if is_async
                        && let Some(inner) = unwrap_ref(ty)
                        && (field.is_some() || is_named(inner, "Value"))
                    {
                        errors.spanned(ty, format!("{borrow_hint}: take an owned value"));
                        return None;
                    }
                    Some(Role::Parent { field })
                }
                "rep" => {
                    if !site.is_entity() {
                        errors.spanned(
                            attr,
                            "`#[rep]` is only available in #[entity] and #[entity_key] functions",
                        );
                        return None;
                    }
                    errors.take(args.check("#[rep]", &[], 0))?;
                    if site == Site::EntityBatch {
                        let Some(elem) = unwrap_named(ty, "Vec") else {
                            errors.spanned(
                                ty,
                                "a batch #[entity] function takes typed representations as \
                                 `#[rep] keys: Vec<T>` where `T: FromRepresentation`",
                            );
                            return None;
                        };
                        if let Some(inner) = unwrap_ref(elem) {
                            errors.spanned(
                                ty,
                                format!(
                                    "`#[rep]` deserializes owned values via `FromRepresentation`; \
                                     take `Vec<{}>`",
                                    inner.to_token_stream()
                                ),
                            );
                            return None;
                        }
                        return Some(Role::TypedReps { elem });
                    }
                    if let Some(inner) = unwrap_ref(ty) {
                        if is_named(inner, "Representation") {
                            errors.spanned(
                                ty,
                                "`#[rep]` deserializes an owned value via `FromRepresentation`; \
                                 take `Representation` by value (or drop `#[rep]` to borrow \
                                 `&Representation`)",
                            );
                        } else {
                            errors.spanned(
                                ty,
                                format!(
                                    "`#[rep]` deserializes an owned value via `FromRepresentation`; \
                                     take `{}` by value",
                                    inner.to_token_stream()
                                ),
                            );
                        }
                        return None;
                    }
                    Some(Role::TypedRep)
                }
                _ => unreachable!("unknown parameter attribute `{kind}`"),
            }
        }
        None => {
            if named_or_ref(ty, "Ctx").is_some() || named_or_ref(ty, "EntityCtx").is_some() {
                return context(ty, site, is_async, errors);
            }
            if let Some(by_ref) = named_or_ref(ty, "LocalContext") {
                if is_async && by_ref {
                    errors.spanned(ty, format!("{borrow_hint}: take `LocalContext` by value"));
                    return None;
                }
                return Some(Role::LocalContext { by_ref });
            }
            if let Some(by_ref) = named_or_ref(ty, "ContextData") {
                if by_ref {
                    errors.spanned(
                        ty,
                        "`ContextData` is always available and cheap to clone; take `ContextData` \
                         directly by value",
                    );
                    return None;
                }
                return Some(Role::ContextData);
            }
            if is_named(ty, "DataLoader") {
                return loader(ty, None, errors);
            }
            if site.is_entity() {
                if let Some(by_ref) = named_or_ref(ty, "Representation") {
                    if site == Site::EntityBatch {
                        errors
                            .spanned(ty, "a batch #[entity] function takes `Vec<Representation>`");
                        return None;
                    }
                    if is_async && by_ref {
                        errors
                            .spanned(ty, format!("{borrow_hint}: take `Representation` by value"));
                        return None;
                    }
                    return Some(Role::Representation { by_ref });
                }
                if site == Site::EntityBatch {
                    if unwrap_named(ty, "Vec").is_some_and(|t| is_named(t, "Representation")) {
                        return Some(Role::Representations);
                    }
                    return batch_input(ident, ty, None, false, errors);
                }
            }
            input(None, errors)
        }
    }
}

/// The keys parameter of a batch entity function: `Vec<K>`.
fn batch_input<'a>(
    ident: Option<&Ident>,
    ty: &'a Type,
    name: Option<LitStr>,
    has_field_attr: bool,
    errors: &mut Errors,
) -> Option<Role<'a>> {
    let Some(elem) = unwrap_named(ty, "Vec") else {
        errors.spanned(
            ty,
            "a batch #[entity] function takes its keys as `Vec<K>`: `#[field(\"field\")] ids: \
             Vec<String>` for one field, or `Vec<K>` with `K: FromValue` built from each \
             whole representation",
        );
        return None;
    };
    if !has_field_attr
        && matches!(
            crate::types::Shape::of(elem),
            crate::types::Shape::Scalar(_) | crate::types::Shape::List(_)
        )
    {
        errors.spanned(
            ty,
            format!(
                "a representation is an object, so `Vec<{}>` cannot deserialize whole \
                 representations: add `#[field(\"field\")]` to extract one field, or use \
                 `Vec<KeyStruct>` with `#[derive(InputObject)]`",
                elem.to_token_stream()
            ),
        );
        return None;
    }
    let (name, span) = match name {
        Some(n) => (n.value(), n.span()),
        None => match ident {
            Some(id) => (to_camel_case_owned(id.to_string()), id.span()),
            None => ("__artemisUnnamed".to_owned(), Span::call_site()),
        },
    };
    Some(Role::Input {
        name,
        span,
        explicit: has_field_attr,
    })
}

fn context<'a>(ty: &'a Type, site: Site, is_async: bool, errors: &mut Errors) -> Option<Role<'a>> {
    let (by_ref, entity) = match (named_or_ref(ty, "Ctx"), named_or_ref(ty, "EntityCtx")) {
        (Some(r), _) => (r, false),
        (_, Some(r)) => (r, true),
        _ => return None,
    };
    if entity != site.is_entity() {
        errors.spanned(
            ty,
            if entity {
                "resolvers receive `Ctx<'_>`; `EntityCtx` is for #[entity] functions"
            } else {
                "#[entity] functions receive `EntityCtx<'_>`; `Ctx` is for resolvers"
            },
        );
        return None;
    }
    if is_async {
        errors.spanned(
            ty,
            "async functions return a `'static` future, so they cannot take the context: \
             take what you need as parameters (`#[data] x: Arc<T>`, `#[extract] x: T`, \
             `ContextData`, `DataLoader<L>`, arguments)",
        );
        return None;
    }
    Some(if entity {
        Role::EntityCtx { by_ref }
    } else {
        Role::Ctx { by_ref }
    })
}

fn loader<'a>(ty: &'a Type, name: Option<LitStr>, errors: &mut Errors) -> Option<Role<'a>> {
    if let Some(loader) = unwrap_named(ty, "DataLoader") {
        Some(Role::Loader { loader, name })
    } else {
        errors.spanned(ty, "dataloader parameters must be `DataLoader<L>`");
        None
    }
}

/// Whether `ty` is `LocalContext` behind at least one `&`, `Option` or `Arc`.
fn wraps_local_context(ty: &Type) -> bool {
    let inner = unwrap_ref(ty)
        .or_else(|| unwrap_named(ty, "Option"))
        .or_else(|| unwrap_named(ty, "Arc"));
    inner.is_some_and(|t| is_named(t, "LocalContext") || wraps_local_context(t))
}

/// Whether `ty` is `ContextData` behind at least one `&`, `Option` or `Arc`.
fn wraps_context_data(ty: &Type) -> bool {
    let inner = unwrap_ref(ty)
        .or_else(|| unwrap_named(ty, "Option"))
        .or_else(|| unwrap_named(ty, "Arc"));
    inner.is_some_and(|t| is_named(t, "ContextData") || wraps_context_data(t))
}

fn data_form(ty: &Type) -> Data<'_> {
    if let Some(inner) = unwrap_ref(ty) {
        return Data::Ref(inner);
    }
    if let Some(inner) = unwrap_named(ty, "Option") {
        if let Some(t) = unwrap_ref(inner) {
            return Data::OptRef(t);
        }
        if let Some(t) = unwrap_named(inner, "Arc") {
            return Data::OptArc(t);
        }
        return Data::OptOwned(inner);
    }
    if let Some(t) = unwrap_named(ty, "Arc") {
        return Data::Arc(t);
    }
    Data::Owned(ty)
}

// ---------------------------------------------------------------------------
// Code generation
// ---------------------------------------------------------------------------

/// What the generated closure works with.
pub(crate) struct Gen<'a> {
    /// Path of `artemis_server`.
    pub(crate) krate: CratePath<'a>,
    /// How to call the function (`name`, `Self::name`).
    pub(crate) callee: Callee<'a>,
    /// The GraphQL type (for entity representation errors).
    pub(crate) type_name: &'a str,
    /// What the function is registered as.
    pub(crate) site: Site,
    /// Reusable empty `TokenStream` for `()` groups (zero heap alloc per empty call).
    pub(crate) empty: &'a TokenStream,
}

#[derive(Clone, Copy)]
enum ParamKind {
    Direct,
    Bound { fallible: bool },
}

/// Whether `p` is `#[parent] p: &T` where `T` is a typed parent (not `&Value`).
fn is_typed_parent_ref<'a>(p: &'a Param<'a>) -> Option<&'a Type> {
    if !matches!(p.role, Role::Parent { field: None }) {
        return None;
    }
    let inner = unwrap_ref(p.ty)?;
    if is_named(inner, "Value") {
        None
    } else {
        Some(inner)
    }
}

fn param_kind(p: &Param<'_>) -> ParamKind {
    match &p.role {
        Role::Ctx { .. }
        | Role::EntityCtx { .. }
        | Role::Representation { .. }
        | Role::Representations
        | Role::TypedReps { .. } => ParamKind::Direct,
        Role::Data(d) | Role::Local(d)
            if matches!(d, Data::OptRef(_) | Data::OptArc(_) | Data::OptOwned(_)) =>
        {
            ParamKind::Bound { fallible: false }
        }
        Role::LocalContext { .. } | Role::ContextData => ParamKind::Bound { fallible: false },
        Role::Parent { field: None }
            if unwrap_ref(p.ty).is_some_and(|inner| is_named(inner, "Value"))
                || is_named(p.ty, "Value") =>
        {
            ParamKind::Bound { fallible: false }
        }
        _ => ParamKind::Bound { fallible: true },
    }
}

const LOCAL_NAMES: [&str; 16] = [
    "__artemis_0",
    "__artemis_1",
    "__artemis_2",
    "__artemis_3",
    "__artemis_4",
    "__artemis_5",
    "__artemis_6",
    "__artemis_7",
    "__artemis_8",
    "__artemis_9",
    "__artemis_10",
    "__artemis_11",
    "__artemis_12",
    "__artemis_13",
    "__artemis_14",
    "__artemis_15",
];

fn emit_local(out: &mut TokenStream, i: usize, span: Span) {
    if let Some(&name) = LOCAL_NAMES.get(i) {
        emit::ident(out, name, span);
    } else {
        out.append(format_ident!("__artemis_{i}", span = span));
    }
}

/// Emit `method::<T>(args)` on `receiver` at `span`.
fn emit_method_turbo1(
    out: &mut TokenStream,
    receiver: &str,
    method: &str,
    ty: &Type,
    span: Span,
    args: impl FnOnce(&mut TokenStream),
) {
    emit::ident(out, receiver, span);
    emit::punct(out, '.', Spacing::Alone, span);
    emit::ident(out, method, span);
    emit::colon2(out, span);
    emit::punct(out, '<', Spacing::Alone, span);
    ty.to_tokens(out);
    emit::punct(out, '>', Spacing::Alone, span);
    emit::group(out, Delimiter::Parenthesis, span, args);
}

/// Emit `receiver.method::<T>()` at `span` with empty parens (reusing `empty`).
fn emit_method_turbo1_empty(
    out: &mut TokenStream,
    receiver: &str,
    method: &str,
    ty: &Type,
    empty: &TokenStream,
    span: Span,
) {
    emit::ident(out, receiver, span);
    emit::punct(out, '.', Spacing::Alone, span);
    emit::ident(out, method, span);
    emit::colon2(out, span);
    emit::punct(out, '<', Spacing::Alone, span);
    ty.to_tokens(out);
    emit::punct(out, '>', Spacing::Alone, span);
    emit::empty_parens(out, empty, span);
}

/// Emit `<T as krate::FromRepresentation>::from_representation([&]rep)` at `span`.
fn emit_from_representation(
    out: &mut TokenStream,
    krate: CratePath<'_>,
    ty: &Type,
    rep_ident: &str,
    borrow_rep: bool,
    span: Span,
) {
    emit::punct(out, '<', Spacing::Alone, span);
    ty.to_tokens(out);
    emit::ident(out, "as", span);
    krate.emit(out, span);
    emit::colon2(out, span);
    emit::ident(out, "FromRepresentation", span);
    emit::punct(out, '>', Spacing::Alone, span);
    emit::colon2(out, span);
    emit::ident(out, "from_representation", span);
    emit::group(out, Delimiter::Parenthesis, span, |a| {
        if borrow_rep {
            emit::punct(a, '&', Spacing::Alone, span);
        }
        emit::ident(a, rep_ident, span);
    });
}

/// Emit `krate::input_field::<T>(rep.fields(), type_name, name)` at `span`.
#[allow(clippy::too_many_arguments)]
fn emit_input_field(
    out: &mut TokenStream,
    krate: CratePath<'_>,
    ty: &Type,
    rep_ident: &str,
    type_name: &str,
    field_name: &str,
    empty: &TokenStream,
    span: Span,
) {
    krate.emit(out, span);
    emit::colon2(out, span);
    emit::ident(out, "input_field", span);
    emit::colon2(out, span);
    emit::punct(out, '<', Spacing::Alone, span);
    ty.to_tokens(out);
    emit::punct(out, '>', Spacing::Alone, span);
    emit::group(out, Delimiter::Parenthesis, span, |g| {
        emit::ident(g, rep_ident, span);
        emit::punct(g, '.', Spacing::Alone, span);
        emit::ident(g, "fields", span);
        emit::empty_parens(g, empty, span);
        emit::punct(g, ',', Spacing::Alone, span);
        emit::str_lit(g, type_name, span);
        emit::punct(g, ',', Spacing::Alone, span);
        emit::str_lit(g, field_name, span);
    });
}

#[allow(clippy::too_many_lines)]
fn emit_extraction_expr(
    g: &Gen<'_>,
    f_is_async: bool,
    p: &Param<'_>,
    ctx: &str,
    rep: &str,
    out: &mut TokenStream,
) {
    let krate = g.krate;
    let empty = g.empty;
    let ty = p.ty;
    let span = ty.span();
    let type_name = g.type_name;
    match &p.role {
        Role::Input { name, explicit, .. } => match (g.site, unwrap_named(ty, "Vec")) {
            (Site::EntityBatch, Some(k)) => {
                emit::ident(out, rep, span);
                emit::punct(out, '.', Spacing::Alone, span);
                emit::ident(out, if *explicit { "iter" } else { "into_iter" }, span);
                emit::empty_parens(out, empty, span);
                emit::punct(out, '.', Spacing::Alone, span);
                emit::ident(out, "map", span);
                emit::group(out, Delimiter::Parenthesis, span, |g| {
                    emit::punct(g, '|', Spacing::Alone, span);
                    emit::ident(g, "__artemis_rep", span);
                    emit::punct(g, '|', Spacing::Alone, span);
                    if *explicit {
                        emit_input_field(
                            g,
                            krate,
                            k,
                            "__artemis_rep",
                            type_name,
                            name,
                            empty,
                            span,
                        );
                    } else {
                        emit::punct(g, '<', Spacing::Alone, span);
                        k.to_tokens(g);
                        emit::ident(g, "as", span);
                        krate.emit(g, span);
                        emit::colon2(g, span);
                        emit::ident(g, "FromValue", span);
                        emit::punct(g, '>', Spacing::Alone, span);
                        emit::colon2(g, span);
                        emit::ident(g, "from_value", span);
                        emit::group(g, Delimiter::Parenthesis, span, |a| {
                            emit::punct(a, '&', Spacing::Alone, span);
                            emit::ident(a, "__artemis_rep", span);
                            emit::punct(a, '.', Spacing::Alone, span);
                            emit::ident(a, "into_value", span);
                            emit::empty_parens(a, empty, span);
                        });
                    }
                });
                emit::punct(out, '.', Spacing::Alone, span);
                emit::ident(out, "collect", span);
                emit::colon2(out, span);
                emit::punct(out, '<', Spacing::Alone, span);
                emit::path(out, &["core", "result", "Result"], span);
                emit::punct(out, '<', Spacing::Alone, span);
                emit::path(out, &["std", "vec", "Vec"], span);
                emit::punct(out, '<', Spacing::Alone, span);
                k.to_tokens(out);
                emit::punct(out, '>', Spacing::Alone, span);
                emit::punct(out, ',', Spacing::Alone, span);
                krate.emit(out, span);
                emit::colon2(out, span);
                emit::ident(out, "Error", span);
                emit::punct(out, '>', Spacing::Alone, span);
                emit::punct(out, '>', Spacing::Alone, span);
                emit::empty_parens(out, empty, span);
            }
            (Site::EntitySingle | Site::EntityKey, _) => {
                emit_input_field(out, krate, ty, rep, type_name, name, empty, span);
            }
            _ => {
                emit_method_turbo1(out, ctx, "arg", ty, span, |a| {
                    emit::str_lit(a, name, span);
                });
            }
        },
        Role::Data(d) => match *d {
            Data::Ref(t) => emit_method_turbo1_empty(out, ctx, "data", t, empty, span),
            Data::OptRef(t) => emit_method_turbo1_empty(out, ctx, "data_opt", t, empty, span),
            Data::Arc(t) => emit_method_turbo1_empty(out, ctx, "data_arc", t, empty, span),
            Data::OptArc(t) => emit_method_turbo1_empty(out, ctx, "data_arc_opt", t, empty, span),
            Data::Owned(t) => {
                let cs = Span::call_site();
                emit_method_turbo1_empty(out, ctx, "data", t, empty, span);
                emit::punct(out, '.', Spacing::Alone, cs);
                emit::ident(out, "map", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |a| {
                    emit::path(a, &["core", "clone", "Clone", "clone"], cs);
                });
            }
            Data::OptOwned(t) => {
                emit_method_turbo1_empty(out, ctx, "data_opt", t, empty, span);
                emit::punct(out, '.', Spacing::Alone, span);
                emit::ident(out, "cloned", span);
                emit::empty_parens(out, empty, span);
            }
        },
        Role::ContextData => {
            emit::ident(out, ctx, span);
            emit::punct(out, '.', Spacing::Alone, span);
            emit::ident(out, "context_data", span);
            emit::empty_parens(out, empty, span);
        }
        Role::Extract => {
            let cs = Span::call_site();
            let (tier1, tier2, method) = if g.site.is_entity() {
                (
                    "ExtractEntityCtxTier1",
                    "ExtractEntityCtxTier2",
                    "__artemis_extract_entity_ctx",
                )
            } else {
                (
                    "ExtractCtxTier1",
                    "ExtractCtxTier2",
                    "__artemis_extract_ctx",
                )
            };
            emit::group(out, Delimiter::Brace, span, |blk| {
                emit::ident(blk, "use", cs);
                krate.emit(blk, cs);
                emit::colon2(blk, cs);
                emit::ident(blk, "__private", cs);
                emit::colon2(blk, cs);
                emit::group(blk, Delimiter::Brace, cs, |u| {
                    emit::ident(u, tier1, cs);
                    emit::ident(u, "as", cs);
                    emit::ident(u, "_", cs);
                    emit::punct(u, ',', Spacing::Alone, cs);
                    emit::ident(u, tier2, cs);
                    emit::ident(u, "as", cs);
                    emit::ident(u, "_", cs);
                });
                emit::punct(blk, ';', Spacing::Alone, cs);
                krate.emit(blk, span);
                emit::colon2(blk, span);
                emit::ident(blk, "__private", span);
                emit::colon2(blk, span);
                emit::ident(blk, "Extract1", span);
                emit::colon2(blk, span);
                emit::punct(blk, '<', Spacing::Alone, span);
                ty.to_tokens(blk);
                emit::punct(blk, '>', Spacing::Alone, span);
                emit::colon2(blk, span);
                emit::ident(blk, "new", span);
                emit::empty_parens(blk, empty, span);
                emit::punct(blk, '.', Spacing::Alone, span);
                emit::ident(blk, method, span);
                emit::group(blk, Delimiter::Parenthesis, span, |a| {
                    emit::punct(a, '&', Spacing::Alone, span);
                    emit::ident(a, ctx, span);
                });
            });
        }
        Role::Local(d) => match *d {
            Data::Ref(t) => emit_method_turbo1_empty(out, ctx, "local", t, empty, span),
            Data::OptRef(t) => emit_method_turbo1_empty(out, ctx, "local_opt", t, empty, span),
            Data::Arc(t) => emit_method_turbo1_empty(out, ctx, "local_arc", t, empty, span),
            Data::OptArc(t) => {
                emit::ident(out, ctx, span);
                emit::punct(out, '.', Spacing::Alone, span);
                emit::ident(out, "local_context", span);
                emit::empty_parens(out, empty, span);
                emit::punct(out, '.', Spacing::Alone, span);
                emit::ident(out, "get_arc", span);
                emit::colon2(out, span);
                emit::punct(out, '<', Spacing::Alone, span);
                t.to_tokens(out);
                emit::punct(out, '>', Spacing::Alone, span);
                emit::empty_parens(out, empty, span);
            }
            Data::Owned(t) => {
                let cs = Span::call_site();
                emit_method_turbo1_empty(out, ctx, "local", t, empty, span);
                emit::punct(out, '.', Spacing::Alone, cs);
                emit::ident(out, "map", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |a| {
                    emit::path(a, &["core", "clone", "Clone", "clone"], cs);
                });
            }
            Data::OptOwned(t) => {
                emit_method_turbo1_empty(out, ctx, "local_opt", t, empty, span);
                emit::punct(out, '.', Spacing::Alone, span);
                emit::ident(out, "cloned", span);
                emit::empty_parens(out, empty, span);
            }
        },
        Role::LocalContext { by_ref } => {
            if *by_ref {
                emit::ident(out, ctx, span);
                emit::punct(out, '.', Spacing::Alone, span);
                emit::ident(out, "local_context", span);
                emit::empty_parens(out, empty, span);
            } else {
                emit::path(out, &["core", "clone", "Clone", "clone"], span);
                emit::group(out, Delimiter::Parenthesis, span, |a| {
                    emit::ident(a, ctx, span);
                    emit::punct(a, '.', Spacing::Alone, span);
                    emit::ident(a, "local_context", span);
                    emit::empty_parens(a, empty, span);
                });
            }
        }
        Role::Loader { loader, name } => {
            emit::ident(out, ctx, span);
            emit::punct(out, '.', Spacing::Alone, span);
            emit::ident(
                out,
                if name.is_some() {
                    "loader_named"
                } else {
                    "loader"
                },
                span,
            );
            emit::colon2(out, span);
            emit::punct(out, '<', Spacing::Alone, span);
            loader.to_tokens(out);
            emit::punct(out, '>', Spacing::Alone, span);
            if let Some(n) = name {
                emit::group(out, Delimiter::Parenthesis, span, |a| {
                    n.to_tokens(a);
                });
            } else {
                emit::empty_parens(out, empty, span);
            }
        }
        Role::Parent { field: Some(f) } => {
            emit_method_turbo1(out, ctx, "parent_field", ty, span, |a| {
                f.to_tokens(a);
            });
        }
        Role::Parent { field: None } => {
            let cs = Span::call_site();
            if let Some(inner) = unwrap_ref(ty) {
                if is_named(inner, "Value") {
                    emit::ident(out, ctx, cs);
                    emit::punct(out, '.', Spacing::Alone, cs);
                    emit::ident(out, "parent_value", cs);
                    emit::empty_parens(out, empty, cs);
                } else if f_is_async {
                    emit_method_turbo1_empty(out, ctx, "parent_arc", inner, empty, span);
                } else {
                    emit_method_turbo1_empty(out, ctx, "parent", inner, empty, span);
                }
            } else if is_named(ty, "Value") {
                emit::path(out, &["core", "clone", "Clone", "clone"], cs);
                emit::group(out, Delimiter::Parenthesis, cs, |a| {
                    emit::ident(a, ctx, cs);
                    emit::punct(a, '.', Spacing::Alone, cs);
                    emit::ident(a, "parent_value", cs);
                    emit::empty_parens(a, empty, cs);
                });
            } else if let Some(inner) = unwrap_named(ty, "Arc") {
                emit_method_turbo1_empty(out, ctx, "parent_arc", inner, empty, span);
            } else {
                // Owned typed parent (`T: TypedObject + Clone`) or `T: FromValue`.
                emit::group(out, Delimiter::Brace, span, |blk| {
                    emit::ident(blk, "use", cs);
                    krate.emit(blk, cs);
                    emit::colon2(blk, cs);
                    emit::ident(blk, "__private", cs);
                    emit::colon2(blk, cs);
                    emit::group(blk, Delimiter::Brace, cs, |u| {
                        emit::ident(u, "ParentOwnedTier1", cs);
                        emit::ident(u, "as", cs);
                        emit::ident(u, "_", cs);
                        emit::punct(u, ',', Spacing::Alone, cs);
                        emit::ident(u, "ParentOwnedTier2", cs);
                        emit::ident(u, "as", cs);
                        emit::ident(u, "_", cs);
                    });
                    emit::punct(blk, ';', Spacing::Alone, cs);
                    krate.emit(blk, span);
                    emit::colon2(blk, span);
                    emit::ident(blk, "__private", span);
                    emit::colon2(blk, span);
                    emit::ident(blk, "ParentOwned1", span);
                    emit::colon2(blk, span);
                    emit::punct(blk, '<', Spacing::Alone, span);
                    ty.to_tokens(blk);
                    emit::punct(blk, '>', Spacing::Alone, span);
                    emit::colon2(blk, span);
                    emit::ident(blk, "new", span);
                    emit::empty_parens(blk, empty, span);
                    emit::punct(blk, '.', Spacing::Alone, span);
                    emit::ident(blk, "__artemis_parent_owned", span);
                    emit::group(blk, Delimiter::Parenthesis, span, |a| {
                        emit::punct(a, '&', Spacing::Alone, span);
                        emit::ident(a, ctx, span);
                    });
                });
            }
        }
        Role::TypedRep => {
            emit_from_representation(out, krate, ty, rep, g.site != Site::EntityKey, span);
        }
        Role::Ctx { .. }
        | Role::EntityCtx { .. }
        | Role::Representation { .. }
        | Role::Representations
        | Role::TypedReps { .. } => unreachable!("direct parameter"),
    }
}

fn emit_pre(
    g: &Gen<'_>,
    f: &Func<'_>,
    ctx: &str,
    rep: &str,
    defer_errors: bool,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    if f.is_parent_receiver() {
        emit::ident(out, "let", cs);
        emit::ident(out, "__artemis_this", cs);
        emit::punct(out, '=', Spacing::Alone, cs);
        emit::ident(out, ctx, cs);
        emit::punct(out, '.', Spacing::Alone, cs);
        emit::ident(out, if f.is_async { "parent_arc" } else { "parent" }, cs);
        emit::colon2(out, cs);
        emit::punct(out, '<', Spacing::Alone, cs);
        emit::ident(out, "Self", cs);
        emit::punct(out, '>', Spacing::Alone, cs);
        emit::empty_parens(out, g.empty, cs);
        if !defer_errors {
            emit::punct(out, '?', Spacing::Alone, cs);
        }
        emit::punct(out, ';', Spacing::Alone, cs);
    }
    for (i, p) in f.params.iter().enumerate() {
        let ParamKind::Bound { fallible } = param_kind(p) else {
            continue;
        };
        emit::ident(out, "let", cs);
        emit_local(out, i, cs);
        emit::punct(out, '=', Spacing::Alone, cs);
        emit_extraction_expr(g, f.is_async, p, ctx, rep, out);
        if fallible && !defer_errors {
            emit::punct(out, '?', Spacing::Alone, cs);
        }
        emit::punct(out, ';', Spacing::Alone, cs);
    }
}

fn emit_post(f: &Func<'_>, out: &mut TokenStream) {
    let cs = Span::call_site();
    if f.is_parent_receiver() {
        emit::ident(out, "let", cs);
        emit::ident(out, "__artemis_this", cs);
        emit::punct(out, '=', Spacing::Alone, cs);
        emit::ident(out, "__artemis_this", cs);
        emit::punct(out, '?', Spacing::Alone, cs);
        emit::punct(out, ';', Spacing::Alone, cs);
    }
    for (i, p) in f.params.iter().enumerate() {
        if matches!(param_kind(p), ParamKind::Bound { fallible: true }) {
            emit::ident(out, "let", cs);
            emit_local(out, i, cs);
            emit::punct(out, '=', Spacing::Alone, cs);
            emit_local(out, i, cs);
            emit::punct(out, '?', Spacing::Alone, cs);
            emit::punct(out, ';', Spacing::Alone, cs);
        }
    }
}

fn emit_call(
    g: &Gen<'_>,
    f: &Func<'_>,
    ctx: &str,
    rep: &str,
    inline_extractions: bool,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    g.callee.to_tokens(out);
    emit::group(out, Delimiter::Parenthesis, cs, |args| {
        let mut first = true;
        match f.receiver {
            Receiver::None => {}
            Receiver::SelfArc => {
                emit::punct(args, '&', Spacing::Alone, cs);
                emit::ident(args, "__artemis_this", cs);
                first = false;
            }
            Receiver::Parent => {
                if f.is_async {
                    emit::punct(args, '&', Spacing::Alone, cs);
                }
                emit::ident(args, "__artemis_this", cs);
                first = false;
            }
        }
        for (i, p) in f.params.iter().enumerate() {
            if !first {
                emit::punct(args, ',', Spacing::Alone, cs);
            }
            first = false;
            match &p.role {
                Role::Ctx { by_ref } | Role::EntityCtx { by_ref } => {
                    if *by_ref {
                        emit::punct(args, '&', Spacing::Alone, cs);
                    }
                    emit::ident(args, ctx, cs);
                }
                Role::Representation { by_ref } => {
                    if *by_ref {
                        emit::punct(args, '&', Spacing::Alone, cs);
                    }
                    emit::ident(args, rep, cs);
                }
                Role::Representations | Role::TypedReps { .. } => emit::ident(args, rep, cs),
                _ if inline_extractions => {
                    emit_extraction_expr(g, f.is_async, p, ctx, rep, args);
                    if matches!(param_kind(p), ParamKind::Bound { fallible: true }) {
                        emit::punct(args, '?', Spacing::Alone, cs);
                    }
                }
                _ if f.is_async && is_typed_parent_ref(p).is_some() => {
                    emit::punct(args, '&', Spacing::Alone, cs);
                    emit_local(args, i, cs);
                }
                _ => emit_local(args, i, cs),
            }
        }
    });
}

fn emit_this_clone(f: &Func<'_>, out: &mut TokenStream) {
    if f.is_self_arc() {
        let cs = Span::call_site();
        emit::ident(out, "let", cs);
        emit::ident(out, "__artemis_this", cs);
        emit::punct(out, '=', Spacing::Alone, cs);
        emit::path(out, &["std", "sync", "Arc", "clone"], cs);
        emit::group(out, Delimiter::Parenthesis, cs, |a| {
            emit::punct(a, '&', Spacing::Alone, cs);
            emit::ident(a, "__artemis_this", cs);
        });
        emit::punct(out, ';', Spacing::Alone, cs);
    }
}

/// Emit `Ok(<call>[.await])` or `<call>[.await].map_err(Error::from)`.
fn emit_wrapped_call(
    g: &Gen<'_>,
    f: &Func<'_>,
    ctx: &str,
    rep: &str,
    inline_extractions: bool,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    if let Output::Result(_) = f.output {
        emit_call(g, f, ctx, rep, inline_extractions, out);
        if f.is_async {
            emit::punct(out, '.', Spacing::Alone, cs);
            emit::ident(out, "await", cs);
        }
        emit::punct(out, '.', Spacing::Alone, cs);
        emit::ident(out, "map_err", cs);
        emit::group(out, Delimiter::Parenthesis, cs, |a| {
            g.krate.emit(a, cs);
            emit::colon2(a, cs);
            emit::ident(a, "Error", cs);
            emit::colon2(a, cs);
            emit::ident(a, "from", cs);
        });
    } else {
        emit::path(out, &["core", "result", "Result", "Ok"], cs);
        emit::group(out, Delimiter::Parenthesis, cs, |a| {
            emit_call(g, f, ctx, rep, inline_extractions, a);
            if f.is_async {
                emit::punct(a, '.', Spacing::Alone, cs);
                emit::ident(a, "await", cs);
            }
        });
    }
}

/// Emit `let __artemis_args = (|| -> Result<_, Error> { Ok((...)) })();`
/// collapsing 2+ fallible extractions into one `Result` so the `async move`
/// future holds one `Error` slot instead of one per fallible parameter.
fn emit_pre_collapsed(g: &Gen<'_>, f: &Func<'_>, ctx: &str, rep: &str, out: &mut TokenStream) {
    let cs = Span::call_site();
    let krate = g.krate;
    // Extract infallible locals directly outside the Result closure.
    for (i, p) in f.params.iter().enumerate() {
        if matches!(param_kind(p), ParamKind::Bound { fallible: false }) {
            emit::ident(out, "let", cs);
            emit_local(out, i, cs);
            emit::punct(out, '=', Spacing::Alone, cs);
            emit_extraction_expr(g, f.is_async, p, ctx, rep, out);
            emit::punct(out, ';', Spacing::Alone, cs);
        }
    }
    emit::ident(out, "let", cs);
    emit::ident(out, "__artemis_args", cs);
    emit::punct(out, '=', Spacing::Alone, cs);
    emit::group(out, Delimiter::Parenthesis, cs, |cl| {
        emit::punct(cl, '|', Spacing::Joint, cs);
        emit::punct(cl, '|', Spacing::Alone, cs);
        emit::punct(cl, '-', Spacing::Joint, cs);
        emit::punct(cl, '>', Spacing::Alone, cs);
        emit::path(cl, &["core", "result", "Result"], cs);
        emit::punct(cl, '<', Spacing::Alone, cs);
        emit::ident(cl, "_", cs);
        emit::punct(cl, ',', Spacing::Alone, cs);
        krate.emit(cl, cs);
        emit::colon2(cl, cs);
        emit::ident(cl, "Error", cs);
        emit::punct(cl, '>', Spacing::Alone, cs);
        emit::group(cl, Delimiter::Brace, cs, |blk| {
            emit::path(blk, &["core", "result", "Result", "Ok"], cs);
            emit::group(blk, Delimiter::Parenthesis, cs, |ok| {
                emit::group(ok, Delimiter::Parenthesis, cs, |tup| {
                    if f.is_parent_receiver() {
                        emit::ident(tup, ctx, cs);
                        emit::punct(tup, '.', Spacing::Alone, cs);
                        emit::ident(tup, if f.is_async { "parent_arc" } else { "parent" }, cs);
                        emit::colon2(tup, cs);
                        emit::punct(tup, '<', Spacing::Alone, cs);
                        emit::ident(tup, "Self", cs);
                        emit::punct(tup, '>', Spacing::Alone, cs);
                        emit::empty_parens(tup, g.empty, cs);
                        emit::punct(tup, '?', Spacing::Alone, cs);
                        emit::punct(tup, ',', Spacing::Alone, cs);
                    }
                    for p in &f.params {
                        if matches!(param_kind(p), ParamKind::Bound { fallible: true }) {
                            emit_extraction_expr(g, f.is_async, p, ctx, rep, tup);
                            emit::punct(tup, '?', Spacing::Alone, cs);
                            emit::punct(tup, ',', Spacing::Alone, cs);
                        }
                    }
                });
            });
        });
    });
    emit::empty_parens(out, g.empty, cs);
    emit::punct(out, ';', Spacing::Alone, cs);
}

fn emit_post_collapsed(f: &Func<'_>, out: &mut TokenStream) {
    let cs = Span::call_site();
    emit::ident(out, "let", cs);
    emit::group(out, Delimiter::Parenthesis, cs, |tup| {
        if f.is_parent_receiver() {
            emit::ident(tup, "__artemis_this", cs);
            emit::punct(tup, ',', Spacing::Alone, cs);
        }
        for (i, p) in f.params.iter().enumerate() {
            if matches!(param_kind(p), ParamKind::Bound { fallible: true }) {
                emit_local(tup, i, cs);
                emit::punct(tup, ',', Spacing::Alone, cs);
            }
        }
    });
    emit::punct(out, '=', Spacing::Alone, cs);
    emit::ident(out, "__artemis_args", cs);
    emit::punct(out, '?', Spacing::Alone, cs);
    emit::punct(out, ';', Spacing::Alone, cs);
}

/// Emit the body of a resolver or single-entity closure (sync or async).
fn emit_closure_body(g: &Gen<'_>, f: &Func<'_>, ctx: &str, rep: &str, body: &mut TokenStream) {
    let cs = Span::call_site();
    let has_async_parent_ref =
        f.is_async && f.params.iter().any(|p| is_typed_parent_ref(p).is_some());
    let direct_async = f.is_async && matches!(f.receiver, Receiver::None) && !has_async_parent_ref;
    let inline = (!f.is_async || direct_async) && !f.moves_ctx_or_rep() && !f.is_parent_receiver();
    if !inline {
        emit_pre(g, f, ctx, rep, false, body);
    }
    if !f.is_async {
        emit_wrapped_call(g, f, ctx, rep, inline, body);
        return;
    }
    emit_this_clone(f, body);
    emit::path(body, &["core", "result", "Result", "Ok"], cs);
    emit::group(body, Delimiter::Parenthesis, cs, |ok| {
        if direct_async {
            // Return the async fn's future directly (through a zero-state-machine
            // map combinator) — no outer `async move` wrapper.
            g.krate.emit(ok, cs);
            emit::colon2(ok, cs);
            emit::ident(
                ok,
                if matches!(f.output, Output::Result(_)) {
                    "map_future_err"
                } else {
                    "map_future_ok"
                },
                cs,
            );
            emit::group(ok, Delimiter::Parenthesis, cs, |inner| {
                emit_call(g, f, ctx, rep, inline, inner);
            });
        } else {
            emit::ident(ok, "async", cs);
            emit::ident(ok, "move", cs);
            emit::group(ok, Delimiter::Brace, cs, |fut| {
                if matches!(f.output, Output::Result(_)) {
                    emit_call(g, f, ctx, rep, false, fut);
                    emit::punct(fut, '.', Spacing::Alone, cs);
                    emit::ident(fut, "await", cs);
                    emit::punct(fut, '.', Spacing::Alone, cs);
                    emit::ident(fut, "map_err", cs);
                    emit::group(fut, Delimiter::Parenthesis, cs, |a| {
                        g.krate.emit(a, cs);
                        emit::colon2(a, cs);
                        emit::ident(a, "Error", cs);
                        emit::colon2(a, cs);
                        emit::ident(a, "from", cs);
                    });
                } else {
                    emit::path(fut, &["core", "result", "Result"], cs);
                    emit::colon2(fut, cs);
                    emit::punct(fut, '<', Spacing::Alone, cs);
                    emit::ident(fut, "_", cs);
                    emit::punct(fut, ',', Spacing::Alone, cs);
                    g.krate.emit(fut, cs);
                    emit::colon2(fut, cs);
                    emit::ident(fut, "Error", cs);
                    emit::punct(fut, '>', Spacing::Alone, cs);
                    emit::colon2(fut, cs);
                    emit::ident(fut, "Ok", cs);
                    emit::group(fut, Delimiter::Parenthesis, cs, |a| {
                        emit_call(g, f, ctx, rep, false, a);
                        emit::punct(a, '.', Spacing::Alone, cs);
                        emit::ident(a, "await", cs);
                    });
                }
            });
        }
    });
}

/// Emit the resolver closure for `ServerBuilder::{resolver, query, mutation,
/// subscription}` (sync or async, single value or list stream).
pub(crate) fn emit_resolver_closure(g: &Gen<'_>, f: &Func<'_>, out: &mut TokenStream) {
    let cs = Span::call_site();
    let ctx = "__artemis_ctx";
    let rep = "__artemis_none";
    emit::ident(out, "move", cs);
    emit::punct(out, '|', Spacing::Alone, cs);
    emit::ident(out, ctx, cs);
    emit::punct(out, ':', Spacing::Alone, cs);
    g.krate.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, "Ctx", cs);
    emit::punct(out, '<', Spacing::Alone, cs);
    emit::punct(out, '\'', Spacing::Joint, cs);
    emit::ident(out, "_", cs);
    emit::punct(out, '>', Spacing::Alone, cs);
    emit::punct(out, '|', Spacing::Alone, cs);
    emit::group(out, Delimiter::Brace, cs, |body| {
        emit_closure_body(g, f, ctx, rep, body);
    });
}

/// Emit the closure for `ServerBuilder::entity` (sync or async).
pub(crate) fn emit_entity_single_closure(g: &Gen<'_>, f: &Func<'_>, out: &mut TokenStream) {
    let cs = Span::call_site();
    let ctx = "__artemis_ctx";
    let rep = "__artemis_rep";
    emit::ident(out, "move", cs);
    emit::punct(out, '|', Spacing::Alone, cs);
    emit::ident(out, ctx, cs);
    emit::punct(out, ':', Spacing::Alone, cs);
    g.krate.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, "EntityCtx", cs);
    emit::punct(out, '<', Spacing::Alone, cs);
    emit::punct(out, '\'', Spacing::Joint, cs);
    emit::ident(out, "_", cs);
    emit::punct(out, '>', Spacing::Alone, cs);
    emit::punct(out, ',', Spacing::Alone, cs);
    emit::ident(out, rep, cs);
    emit::punct(out, ':', Spacing::Alone, cs);
    g.krate.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, "Representation", cs);
    emit::punct(out, '|', Spacing::Alone, cs);
    emit::group(out, Delimiter::Brace, cs, |body| {
        emit_closure_body(g, f, ctx, rep, body);
    });
}

/// How a batch entity function's output maps to per-representation
/// results.
#[derive(Clone, Copy)]
pub(crate) struct BatchOutput {
    /// `Result<Vec<_>, E>` rather than `Vec<_>`.
    pub(crate) outer_result: bool,
    /// `Vec<Result<T, E>>` rather than `Vec<T>`.
    pub(crate) item_result: bool,
}

/// Analyse a batch entity function's return type.
pub(crate) fn batch_output(f: &Func<'_>) -> Option<BatchOutput> {
    let (outer_result, ty) = match f.output {
        Output::Result(t) => (true, t),
        Output::Plain(t) => (false, t),
        Output::Unit => return None,
    };
    let item = unwrap_named(ty, "Vec")?;
    Some(BatchOutput {
        outer_result,
        item_result: is_named(item, "Result"),
    })
}

/// Emit the closure for `ServerBuilder::entity_batch`.
#[allow(clippy::too_many_lines)]
pub(crate) fn emit_entity_batch_closure(
    g: &Gen<'_>,
    f: &Func<'_>,
    out_kind: BatchOutput,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    let krate = g.krate;
    let ctx = "__artemis_ctx";
    let reps = "__artemis_reps";
    let collapse = f.is_async && f.fallible_count() >= 2;
    let emit_tail = |t: &mut TokenStream| {
        emit::ident(t, "let", cs);
        emit::ident(t, "__artemis_out", cs);
        emit::punct(t, '=', Spacing::Alone, cs);
        emit_call(g, f, ctx, reps, false, t);
        if f.is_async {
            emit::punct(t, '.', Spacing::Alone, cs);
            emit::ident(t, "await", cs);
        }
        if out_kind.outer_result {
            emit::punct(t, '.', Spacing::Alone, cs);
            emit::ident(t, "map_err", cs);
            emit::group(t, Delimiter::Parenthesis, cs, |a| {
                krate.emit(a, cs);
                emit::colon2(a, cs);
                emit::ident(a, "Error", cs);
                emit::colon2(a, cs);
                emit::ident(a, "from", cs);
            });
            emit::punct(t, '?', Spacing::Alone, cs);
        }
        emit::punct(t, ';', Spacing::Alone, cs);
        emit::path(t, &["core", "result", "Result", "Ok"], cs);
        emit::group(t, Delimiter::Parenthesis, cs, |ok| {
            emit::ident(ok, "__artemis_out", cs);
            emit::punct(ok, '.', Spacing::Alone, cs);
            emit::ident(ok, "into_iter", cs);
            emit::empty_parens(ok, g.empty, cs);
            emit::punct(ok, '.', Spacing::Alone, cs);
            emit::ident(ok, "map", cs);
            emit::group(ok, Delimiter::Parenthesis, cs, |m| {
                if out_kind.item_result {
                    emit::punct(m, '|', Spacing::Alone, cs);
                    emit::ident(m, "__artemis_item", cs);
                    emit::punct(m, '|', Spacing::Alone, cs);
                    emit::ident(m, "__artemis_item", cs);
                    emit::punct(m, '.', Spacing::Alone, cs);
                    emit::ident(m, "map_err", cs);
                    emit::group(m, Delimiter::Parenthesis, cs, |a| {
                        krate.emit(a, cs);
                        emit::colon2(a, cs);
                        emit::ident(a, "Error", cs);
                        emit::colon2(a, cs);
                        emit::ident(a, "from", cs);
                    });
                } else {
                    emit::path(m, &["core", "result", "Result", "Ok"], cs);
                }
            });
            emit::punct(ok, '.', Spacing::Alone, cs);
            emit::ident(ok, "collect", cs);
            emit::empty_parens(ok, g.empty, cs);
        });
    };
    emit::ident(out, "move", cs);
    emit::punct(out, '|', Spacing::Alone, cs);
    emit::ident(out, ctx, cs);
    emit::punct(out, ':', Spacing::Alone, cs);
    krate.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, "EntityCtx", cs);
    emit::punct(out, '<', Spacing::Alone, cs);
    emit::punct(out, '\'', Spacing::Joint, cs);
    emit::ident(out, "_", cs);
    emit::punct(out, '>', Spacing::Alone, cs);
    emit::punct(out, ',', Spacing::Alone, cs);
    emit::ident(out, reps, cs);
    emit::punct(out, ':', Spacing::Alone, cs);
    emit::path(out, &["std", "vec", "Vec"], cs);
    emit::punct(out, '<', Spacing::Alone, cs);
    if let Some(elem) = f.typed_reps_elem() {
        elem.to_tokens(out);
    } else {
        krate.emit(out, cs);
        emit::colon2(out, cs);
        emit::ident(out, "Representation", cs);
    }
    emit::punct(out, '>', Spacing::Alone, cs);
    emit::punct(out, '|', Spacing::Alone, cs);
    emit::group(out, Delimiter::Brace, cs, |body| {
        if f.is_async {
            if collapse {
                emit_pre_collapsed(g, f, ctx, reps, body);
            } else {
                emit_pre(g, f, ctx, reps, true, body);
            }
            emit_this_clone(f, body);
            emit::ident(body, "async", cs);
            emit::ident(body, "move", cs);
            emit::group(body, Delimiter::Brace, cs, |fut| {
                if collapse {
                    emit_post_collapsed(f, fut);
                } else {
                    emit_post(f, fut);
                }
                emit_tail(fut);
            });
        } else {
            emit::ident(body, "let", cs);
            emit::ident(body, "__artemis_result", cs);
            emit::punct(body, '=', Spacing::Alone, cs);
            emit::group(body, Delimiter::Parenthesis, cs, |cl| {
                emit::punct(cl, '|', Spacing::Joint, cs);
                emit::punct(cl, '|', Spacing::Alone, cs);
                emit::punct(cl, '-', Spacing::Joint, cs);
                emit::punct(cl, '>', Spacing::Alone, cs);
                krate.emit(cl, cs);
                emit::colon2(cl, cs);
                emit::ident(cl, "Result", cs);
                emit::punct(cl, '<', Spacing::Alone, cs);
                emit::path(cl, &["std", "vec", "Vec"], cs);
                emit::punct(cl, '<', Spacing::Alone, cs);
                krate.emit(cl, cs);
                emit::colon2(cl, cs);
                emit::ident(cl, "Result", cs);
                emit::punct(cl, '<', Spacing::Alone, cs);
                emit::ident(cl, "_", cs);
                emit::punct(cl, '>', Spacing::Alone, cs);
                emit::punct(cl, '>', Spacing::Alone, cs);
                emit::punct(cl, '>', Spacing::Alone, cs);
                emit::group(cl, Delimiter::Brace, cs, |blk| {
                    emit_pre(g, f, ctx, reps, false, blk);
                    emit_tail(blk);
                });
            });
            emit::empty_parens(body, g.empty, cs);
            emit::punct(body, ';', Spacing::Alone, cs);
            emit::path(body, &["core", "future", "ready"], cs);
            emit::group(body, Delimiter::Parenthesis, cs, |a| {
                emit::ident(a, "__artemis_result", cs);
            });
        }
    });
}

/// Emit `krate::input_field(rep.fields(), type_name, name)` (type inferred) at `span`.
fn emit_inferred_input_field(
    out: &mut TokenStream,
    krate: CratePath<'_>,
    rep_ident: &str,
    type_name: &str,
    field_name: &str,
    empty: &TokenStream,
    span: Span,
) {
    krate.emit(out, span);
    emit::colon2(out, span);
    emit::ident(out, "input_field", span);
    emit::group(out, Delimiter::Parenthesis, span, |g| {
        emit::ident(g, rep_ident, span);
        emit::punct(g, '.', Spacing::Alone, span);
        emit::ident(g, "fields", span);
        emit::empty_parens(g, empty, span);
        emit::punct(g, ',', Spacing::Alone, span);
        emit::str_lit(g, type_name, span);
        emit::punct(g, ',', Spacing::Alone, span);
        emit::str_lit(g, field_name, span);
    });
}

/// Emit the key closure for a declarative compound-key
/// `#[entity(Type, key = ["a", "b"], loader = L)]`: reads the named key fields
/// into a tuple loader key without a user function.
///
/// Single-key `#[entity(Type, key = "a", loader = L)]` does not call this; it
/// emits `ServerBuilder::entity_loader` / `entity_loader_named` directly.
pub(crate) fn emit_declared_key_closure(
    krate: CratePath<'_>,
    type_name: &str,
    keys: &[LitStr],
    empty: &TokenStream,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    let rep = "__artemis_rep";
    emit::ident(out, "move", cs);
    emit::punct(out, '|', Spacing::Alone, cs);
    emit::ident(out, rep, cs);
    emit::punct(out, ':', Spacing::Alone, cs);
    emit::punct(out, '&', Spacing::Alone, cs);
    krate.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, "Representation", cs);
    emit::punct(out, '|', Spacing::Alone, cs);
    emit::group(out, Delimiter::Brace, cs, |body| {
        emit::path(body, &["core", "option", "Option", "Some"], cs);
        emit::group(body, Delimiter::Parenthesis, cs, |some_arg| {
            emit::group(some_arg, Delimiter::Parenthesis, cs, |tup| {
                for (i, key) in keys.iter().enumerate() {
                    if i > 0 {
                        emit::punct(tup, ',', Spacing::Alone, cs);
                    }
                    let span = key.span();
                    emit_inferred_input_field(
                        tup,
                        krate,
                        rep,
                        type_name,
                        &key.value(),
                        empty,
                        span,
                    );
                    emit::punct(tup, '.', Spacing::Alone, span);
                    emit::ident(tup, "ok", span);
                    emit::empty_parens(tup, empty, span);
                    emit::punct(tup, '?', Spacing::Alone, span);
                }
            });
        });
    });
}

/// Emit the key closure for `ServerBuilder::entity_loader_with_key`: key fields (and/or
/// `&Representation`) → the loader key (`None` when a field is missing or malformed).
pub(crate) fn emit_entity_key_closure(
    g: &Gen<'_>,
    f: &Func<'_>,
    returns_option: bool,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    let rep = "__artemis_rep";
    emit::ident(out, "move", cs);
    emit::punct(out, '|', Spacing::Alone, cs);
    emit::ident(out, rep, cs);
    emit::punct(out, ':', Spacing::Alone, cs);
    emit::punct(out, '&', Spacing::Alone, cs);
    g.krate.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, "Representation", cs);
    emit::punct(out, '|', Spacing::Alone, cs);
    emit::group(out, Delimiter::Brace, cs, |body| {
        let emit_call_inner = |target: &mut TokenStream| {
            g.callee.to_tokens(target);
            emit::group(target, Delimiter::Parenthesis, cs, |args| {
                let mut first = true;
                for p in &f.params {
                    match &p.role {
                        Role::Input { name, .. } => {
                            if !first {
                                emit::punct(args, ',', Spacing::Alone, cs);
                            }
                            first = false;
                            let span = p.ty.span();
                            emit_input_field(
                                args,
                                g.krate,
                                p.ty,
                                rep,
                                g.type_name,
                                name,
                                g.empty,
                                span,
                            );
                            emit::punct(args, '.', Spacing::Alone, span);
                            emit::ident(args, "ok", span);
                            emit::empty_parens(args, g.empty, span);
                            emit::punct(args, '?', Spacing::Alone, span);
                        }
                        Role::Representation { by_ref: true } => {
                            if !first {
                                emit::punct(args, ',', Spacing::Alone, cs);
                            }
                            first = false;
                            emit::ident(args, rep, p.ty.span());
                        }
                        _ => {}
                    }
                }
            });
        };
        if returns_option {
            emit_call_inner(body);
        } else {
            emit::path(body, &["core", "option", "Option", "Some"], cs);
            emit::group(body, Delimiter::Parenthesis, cs, emit_call_inner);
        }
    });
}

/// Emit the fallible key closure for `ServerBuilder::entity_loader_try_with_key`
/// when an `#[entity_key]` function uses `#[rep]`.
pub(crate) fn emit_entity_key_try_closure(
    g: &Gen<'_>,
    f: &Func<'_>,
    returns_option: bool,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    let rep = "__artemis_rep";
    emit::ident(out, "move", cs);
    emit::punct(out, '|', Spacing::Alone, cs);
    emit::ident(out, rep, cs);
    emit::punct(out, ':', Spacing::Alone, cs);
    emit::punct(out, '&', Spacing::Alone, cs);
    g.krate.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, "Representation", cs);
    emit::punct(out, '|', Spacing::Alone, cs);
    emit::group(out, Delimiter::Brace, cs, |body| {
        let emit_call_inner = |target: &mut TokenStream| {
            g.callee.to_tokens(target);
            emit::group(target, Delimiter::Parenthesis, cs, |args| {
                let mut first = true;
                for p in &f.params {
                    match &p.role {
                        Role::Input { name, .. } => {
                            if !first {
                                emit::punct(args, ',', Spacing::Alone, cs);
                            }
                            first = false;
                            let span = p.ty.span();
                            emit_input_field(
                                args,
                                g.krate,
                                p.ty,
                                rep,
                                g.type_name,
                                name,
                                g.empty,
                                span,
                            );
                            emit::punct(args, '?', Spacing::Alone, span);
                        }
                        Role::TypedRep => {
                            if !first {
                                emit::punct(args, ',', Spacing::Alone, cs);
                            }
                            first = false;
                            let span = p.ty.span();
                            emit_from_representation(args, g.krate, p.ty, rep, false, span);
                            emit::punct(args, '?', Spacing::Alone, span);
                        }
                        Role::Representation { by_ref: true } => {
                            if !first {
                                emit::punct(args, ',', Spacing::Alone, cs);
                            }
                            first = false;
                            emit::ident(args, rep, p.ty.span());
                        }
                        _ => {}
                    }
                }
            });
        };
        if returns_option {
            let missing_msg = format!(
                "representation of {} does not contain its key fields",
                g.type_name
            );
            emit_call_inner(body);
            emit::punct(body, '.', Spacing::Alone, cs);
            emit::ident(body, "ok_or_else", cs);
            emit::group(body, Delimiter::Parenthesis, cs, |a| {
                emit::punct(a, '|', Spacing::Joint, cs);
                emit::punct(a, '|', Spacing::Alone, cs);
                g.krate.emit(a, cs);
                emit::colon2(a, cs);
                emit::ident(a, "Error", cs);
                emit::colon2(a, cs);
                emit::ident(a, "new", cs);
                emit::group(a, Delimiter::Parenthesis, cs, |m| {
                    emit::str_lit(m, &missing_msg, cs);
                });
                emit::punct(a, '.', Spacing::Alone, cs);
                emit::ident(a, "with_code", cs);
                emit::group(a, Delimiter::Parenthesis, cs, |c| {
                    g.krate.emit(c, cs);
                    emit::colon2(c, cs);
                    emit::ident(c, "codes", cs);
                    emit::colon2(c, cs);
                    emit::ident(c, "BAD_USER_INPUT", cs);
                });
            });
        } else {
            emit::path(body, &["core", "result", "Result", "Ok"], cs);
            emit::group(body, Delimiter::Parenthesis, cs, emit_call_inner);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use quote::quote;
    use syn::parse_quote;

    fn err(site: Site, mut f: syn::ItemFn) -> String {
        let mut errors = Errors::default();
        let helpers = strip_helpers(&mut f.sig, &mut errors);
        let _ = parse(&f.sig, &helpers, site, ReceiverMode::SelfArc, &mut errors);
        errors
            .finish()
            .expect_err("expected parameter error")
            .to_string()
    }

    #[test]
    fn local_context_wrapped_under_local_attr_is_rejected() {
        for (site, f) in [
            (
                Site::Resolver,
                parse_quote! { fn f(#[local] x: Option<&LocalContext>) {} },
            ),
            (
                Site::Resolver,
                parse_quote! { fn f(#[local] x: Option<LocalContext>) {} },
            ),
            (
                Site::Resolver,
                parse_quote! { fn f(#[local] x: Arc<LocalContext>) {} },
            ),
            (
                Site::Resolver,
                parse_quote! { fn f(#[local] x: Option<Arc<LocalContext>>) {} },
            ),
            (
                Site::Resolver,
                parse_quote! { async fn f(#[local] x: Option<&LocalContext>) {} },
            ),
            (
                Site::Resolver,
                parse_quote! { async fn f(#[local] x: Option<LocalContext>) {} },
            ),
            (
                Site::Resolver,
                parse_quote! { async fn f(#[local] x: Arc<LocalContext>) {} },
            ),
            (
                Site::Resolver,
                parse_quote! { async fn f(#[local] x: Option<Arc<LocalContext>>) {} },
            ),
            (
                Site::EntitySingle,
                parse_quote! { fn f(#[local] x: Arc<LocalContext>, id: String) {} },
            ),
            (
                Site::Resolver,
                parse_quote! { fn f(#[local] x: &Arc<LocalContext>) {} },
            ),
            (
                Site::Resolver,
                parse_quote! { fn f(#[local] x: Option<&Arc<LocalContext>>) {} },
            ),
            (
                Site::Resolver,
                parse_quote! { fn f(#[local] x: Option<Option<LocalContext>>) {} },
            ),
        ] {
            let msg = err(site, f);
            assert!(
                msg.contains("LocalContext") && !msg.contains("take `Arc<T>`"),
                "unexpected diagnostic: {msg}"
            );
        }
    }

    #[test]
    fn local_and_local_context_diagnostics() {
        let e = err(
            Site::Resolver,
            parse_quote! { async fn f(#[local] x: &Tenant) {} },
        );
        assert!(e.contains("take `Arc<T>`"), "{e}");

        let e = err(
            Site::Resolver,
            parse_quote! { async fn f(#[local] x: Option<&Tenant>) {} },
        );
        assert!(e.contains("take `Arc<T>`"), "{e}");

        let e = err(
            Site::Resolver,
            parse_quote! { async fn f(x: &LocalContext) {} },
        );
        assert!(e.contains("take `LocalContext` by value"), "{e}");

        let e = err(
            Site::Resolver,
            parse_quote! { async fn f(#[local] x: &LocalContext) {} },
        );
        assert!(e.contains("take `LocalContext` by value"), "{e}");

        let e = err(
            Site::Resolver,
            parse_quote! { fn f(#[local("tenant")] x: &Tenant) {} },
        );
        assert!(e.contains("unexpected argument for #[local]"), "{e}");

        // Duplicate parameter attributes are rejected and both stripped.
        for mut f in [
            parse_quote! { fn f(#[local] #[data] x: &Tenant) {} },
            parse_quote! { fn f(#[data] #[local] x: &Tenant) {} },
            parse_quote! { fn f(#[local] #[local] x: &Tenant) {} },
            parse_quote! { fn f(#[arg] #[local] x: String) {} },
        ] as [syn::ItemFn; 4]
        {
            let mut errors = Errors::default();
            let helpers = strip_helpers(&mut f.sig, &mut errors);
            let _ = parse(
                &f.sig,
                &helpers,
                Site::Resolver,
                ReceiverMode::SelfArc,
                &mut errors,
            );
            let msg = errors.finish().unwrap_err().to_string();
            assert!(msg.contains("one parameter attribute"), "{msg}");
            assert!(f.sig.inputs.iter().all(|i| match i {
                FnArg::Typed(t) => t.attrs.is_empty(),
                FnArg::Receiver(_) => true,
            }));
        }

        // EntityKey rejects both #[local] and bare LocalContext / &LocalContext.
        let e = err(
            Site::EntityKey,
            parse_quote! { fn f(#[local] t: &Tenant, id: String) -> String { id } },
        );
        assert!(e.contains("`#[local]` is not available here"), "{e}");

        let e = err(
            Site::EntityKey,
            parse_quote! { fn f(lc: LocalContext, id: String) -> String { id } },
        );
        assert!(e.contains("only takes key fields"), "{e}");

        let e = err(
            Site::EntityKey,
            parse_quote! { fn f(lc: &LocalContext, id: String) -> String { id } },
        );
        assert!(e.contains("only takes key fields"), "{e}");

        // Subscription admits #[local] and LocalContext (async; sync is
        // covered by the model-agreement tests).
        let mut f: syn::ItemFn = parse_quote! {
            async fn f(#[local] t: Arc<Tenant>, lc: LocalContext) -> impl Stream<Item = i32> {
                todo!()
            }
        };
        let mut errors = Errors::default();
        let helpers = strip_helpers(&mut f.sig, &mut errors);
        let func = parse(
            &f.sig,
            &helpers,
            Site::Subscription,
            ReceiverMode::SelfArc,
            &mut errors,
        );
        assert!(errors.is_empty());
        assert_eq!(func.params.len(), 2);
        assert!(matches!(func.params[0].role, Role::Local(_)));
        assert!(matches!(
            func.params[1].role,
            Role::LocalContext { by_ref: false }
        ));
    }

    // -----------------------------------------------------------------------
    // Model-agreement tests pinning `spec/Params.tla`
    // -----------------------------------------------------------------------

    const SITES: [(&str, Site); 6] = [
        ("resolver", Site::Resolver),
        ("subscription", Site::Subscription),
        ("stream", Site::ListStream),
        ("single", Site::EntitySingle),
        ("batch", Site::EntityBatch),
        ("loader", Site::EntityKey),
    ];

    const HELPERS: [&str; 9] = [
        "none", "arg", "field", "data", "extract", "local", "loader", "parent", "rep",
    ];

    const TYPES: [&str; 18] = [
        "CtxV",
        "CtxR",
        "ECtx",
        "RepV",
        "RepR",
        "VecRep",
        "DL",
        "VecK",
        "Plain",
        "RefPlain",
        "OptRefPlain",
        "LCtxV",
        "LCtxR",
        "OptLCtxR",
        "ArcLCtx",
        "CDatV",
        "CDatR",
        "ArcCDat",
    ];

    fn is_ref(t: &str) -> bool {
        matches!(t, "CtxR" | "RepR" | "RefPlain" | "LCtxR" | "CDatR")
    }

    fn is_data_ref(t: &str) -> bool {
        is_ref(t) || matches!(t, "OptRefPlain" | "OptLCtxR")
    }

    fn is_wrapped_lctx(t: &str) -> bool {
        matches!(t, "OptLCtxR" | "ArcLCtx")
    }

    fn is_wrapped_cdat(t: &str) -> bool {
        matches!(t, "CDatR" | "ArcCDat")
    }

    fn is_entity_site(s: &str) -> bool {
        !matches!(s, "resolver" | "subscription" | "stream")
    }

    /// `Classify` in `spec/Params.tla`, transcribed.
    fn model_classify(s: &str, is_async: bool, h: &str, t: &str) -> &'static str {
        let context = |s: &str, a: bool, t: &str| match t {
            "CtxV" if !is_entity_site(s) && !a => "CtxV",
            "CtxR" if !is_entity_site(s) && !a => "CtxR",
            "ECtx" if is_entity_site(s) && !a => "ECtx",
            _ => "err",
        };
        let input = |t: &str| if is_ref(t) { "err" } else { "Input" };
        let batch_input = |t: &str| {
            if matches!(t, "VecK" | "VecRep") {
                "Input"
            } else {
                "err"
            }
        };
        if s == "loader" && !matches!(h, "none" | "field" | "rep") {
            return "err";
        }
        match h {
            "arg" | "field" => {
                if (h == "arg" && is_entity_site(s)) || (h == "field" && !is_entity_site(s)) {
                    "err"
                } else if s == "batch" {
                    batch_input(t)
                } else {
                    input(t)
                }
            }
            "data" => match t {
                "CDatV" => "CDat",
                _ if is_wrapped_cdat(t) => "err",
                _ if is_async && is_data_ref(t) => "err",
                _ if is_data_ref(t) => "DataRef",
                _ => "DataOwned",
            },
            "extract" => {
                if is_data_ref(t) {
                    "err"
                } else {
                    "Extract"
                }
            }
            "local" => match t {
                "LCtxV" => "LCtxV",
                "LCtxR" if !is_async => "LCtxR",
                "LCtxR" => "err",
                _ if is_wrapped_lctx(t) || (is_async && is_data_ref(t)) => "err",
                _ if is_data_ref(t) => "LocalRef",
                _ => "LocalOwned",
            },
            "loader" if t == "DL" => "Loader",
            "loader" => "err",
            "parent" => {
                if is_entity_site(s) {
                    "err"
                } else if is_ref(t) {
                    "ParentRef"
                } else {
                    "ParentOwned"
                }
            }
            "rep" => {
                if !is_entity_site(s) {
                    "err"
                } else if s == "batch" {
                    if matches!(t, "VecK" | "VecRep") {
                        "TypedReps"
                    } else {
                        "err"
                    }
                } else if is_ref(t) {
                    "err"
                } else {
                    "TypedRep"
                }
            }
            "none" => match t {
                "CtxV" | "CtxR" | "ECtx" => context(s, is_async, t),
                "LCtxV" => "LCtxV",
                "LCtxR" if !is_async => "LCtxR",
                "LCtxR" | "CDatR" => "err",
                "CDatV" => "CDat",
                "DL" => "Loader",
                "RepV" if is_entity_site(s) && s != "batch" => "RepV",
                "RepR" if is_entity_site(s) && s != "batch" && !is_async => "RepR",
                "RepV" | "RepR" if is_entity_site(s) => "err",
                "VecRep" if s == "batch" => "Reps",
                _ if s == "batch" => batch_input(t),
                _ => input(t),
            },
            _ => unreachable!(),
        }
    }

    fn model_admit(s: &str, r: &'static str) -> &'static str {
        if r == "err"
            || (s == "loader" && !matches!(r, "Input" | "RepR" | "TypedRep"))
            || (s == "subscription" && matches!(r, "ParentRef" | "ParentOwned"))
        {
            "err"
        } else {
            r
        }
    }

    fn model_use(r: &str) -> Use {
        match r {
            "CtxV" => Use::MoveCtx,
            "CtxR" => Use::BorrowCtx,
            "RepV" | "Reps" | "TypedReps" => Use::MoveRep,
            "RepR" => Use::BorrowRep,
            _ => Use::None,
        }
    }

    fn model_keep(s: &str, r1: &'static str, r2: &'static str) -> (&'static str, &'static str) {
        let k1 = model_admit(s, r1);
        let u1 = if k1 == "err" {
            Uses::default()
        } else {
            Uses::default().take(model_use(k1)).unwrap()
        };
        let a2 = model_admit(s, r2);
        let k2 = if a2 == "err" || u1.take(model_use(a2)).is_err() {
            "err"
        } else {
            a2
        };
        (k1, k2)
    }

    fn abstract_role(p: &Param<'_>) -> &'static str {
        match &p.role {
            Role::Input { .. } => "Input",
            Role::Ctx { by_ref: false } => "CtxV",
            Role::Ctx { by_ref: true } => "CtxR",
            Role::EntityCtx { .. } => "ECtx",
            Role::Representation { by_ref: false } => "RepV",
            Role::Representation { by_ref: true } => "RepR",
            Role::Representations => "Reps",
            Role::TypedRep => "TypedRep",
            Role::TypedReps { .. } => "TypedReps",
            Role::Data(d) => match d {
                Data::Ref(_) | Data::OptRef(_) => "DataRef",
                Data::Arc(_) | Data::OptArc(_) | Data::Owned(_) | Data::OptOwned(_) => "DataOwned",
            },
            Role::ContextData => "CDat",
            Role::Extract => "Extract",
            Role::Local(d) => match d {
                Data::Ref(_) | Data::OptRef(_) => "LocalRef",
                Data::Arc(_) | Data::OptArc(_) | Data::Owned(_) | Data::OptOwned(_) => "LocalOwned",
            },
            Role::LocalContext { by_ref: false } => "LCtxV",
            Role::LocalContext { by_ref: true } => "LCtxR",
            Role::Loader { .. } => "Loader",
            Role::Parent { .. } => {
                if unwrap_ref(p.ty).is_some() {
                    "ParentRef"
                } else {
                    "ParentOwned"
                }
            }
        }
    }

    fn build_fn_arg(idx: usize, helper: &str, ty: &str) -> FnArg {
        let name = format_ident!("p{idx}");
        let attr: TokenStream = match helper {
            "none" => quote!(),
            "arg" => quote!(#[arg]),
            "field" => quote!(#[field]),
            "data" => quote!(#[data]),
            "extract" => quote!(#[extract]),
            "local" => quote!(#[local]),
            "loader" => quote!(#[loader]),
            "parent" => quote!(#[parent]),
            "rep" => quote!(#[rep]),
            _ => unreachable!(),
        };
        let ty_tok: TokenStream = match ty {
            "CtxV" => quote!(Ctx<'_>),
            "CtxR" => quote!(&Ctx<'_>),
            "ECtx" => quote!(EntityCtx<'_>),
            "RepV" => quote!(Representation),
            "RepR" => quote!(&Representation),
            "VecRep" => quote!(Vec<Representation>),
            "DL" => quote!(DataLoader<L>),
            "VecK" => quote!(Vec<K>),
            "Plain" => quote!(T),
            "RefPlain" => quote!(&T),
            "OptRefPlain" => quote!(Option<&T>),
            "LCtxV" => quote!(LocalContext),
            "LCtxR" => quote!(&LocalContext),
            "OptLCtxR" => quote!(Option<&LocalContext>),
            "ArcLCtx" => quote!(Arc<LocalContext>),
            "CDatV" => quote!(ContextData),
            "CDatR" => quote!(&ContextData),
            "ArcCDat" => quote!(Arc<ContextData>),
            _ => unreachable!(),
        };
        parse_quote!(#attr #name: #ty_tok)
    }

    fn empty_sig(is_async: bool) -> Signature {
        let f: syn::ItemFn = if is_async {
            parse_quote!(
                async fn f() {}
            )
        } else {
            parse_quote!(
                fn f() {}
            )
        };
        f.sig
    }

    #[test]
    fn classification_agrees_with_the_model() {
        let mut rows = 0;
        for (site_name, site) in SITES {
            for is_async in [false, true] {
                let template = empty_sig(is_async);
                for h in HELPERS {
                    for t in TYPES {
                        let mut sig = template.clone();
                        sig.inputs.push(build_fn_arg(1, h, t));
                        let mut errors = Errors::default();
                        let helpers = strip_helpers(&mut sig, &mut errors);
                        let func = parse(&sig, &helpers, site, ReceiverMode::SelfArc, &mut errors);
                        let got = func.params.first().map_or("err", abstract_role);
                        let want =
                            model_admit(site_name, model_classify(site_name, is_async, h, t));
                        assert_eq!(got, want, "{site_name} async={is_async} {h} {t}");
                        assert_eq!(
                            got == "err",
                            !errors.is_empty(),
                            "{site_name} async={is_async} {h} {t}"
                        );
                        rows += 1;
                    }
                }
            }
        }
        assert_eq!(rows, 6 * 2 * 9 * 18);
    }

    /// Exhaustively pins `decide_receiver` and `parse` against `spec/Params.tla`
    /// (`DecideReceiver` / `EveryReceiverSupplied`).
    #[test]
    fn receiver_decision_table_agrees_with_the_model() {
        let modes = [
            ("free_fn", ReceiverMode::FreeFn),
            ("self_arc", ReceiverMode::SelfArc),
            ("parent", ReceiverMode::Parent),
        ];
        let mut rows = 0usize;
        for (site_name, site) in SITES {
            for (mode_name, mode) in modes {
                for has_recv in [false, true] {
                    for is_shared_ref in [false, true] {
                        let got = decide_receiver(site, mode, has_recv, is_shared_ref);
                        let want = if !has_recv {
                            Ok(Receiver::None)
                        } else if !is_shared_ref {
                            Err(ReceiverError::NotSharedRef)
                        } else if site == Site::EntityKey {
                            Err(ReceiverError::EntityKey)
                        } else {
                            match mode {
                                ReceiverMode::FreeFn => Err(ReceiverError::FreeFn),
                                ReceiverMode::SelfArc => Ok(Receiver::SelfArc),
                                ReceiverMode::Parent => match site {
                                    Site::Resolver | Site::ListStream => Ok(Receiver::Parent),
                                    _ => Err(ReceiverError::ComplexNoSelf),
                                },
                            }
                        };
                        assert_eq!(
                            got, want,
                            "{site_name} {mode_name} has_recv={has_recv} shared={is_shared_ref}"
                        );

                        // Also verify through real `func::parse`.
                        let mut sig: Signature = if !has_recv {
                            parse_quote!(fn f())
                        } else if is_shared_ref {
                            parse_quote!(fn f(&self))
                        } else {
                            parse_quote!(fn f(&mut self))
                        };
                        let mut errors = Errors::default();
                        let helpers = strip_helpers(&mut sig, &mut errors);
                        let parsed = parse(&sig, &helpers, site, mode, &mut errors);
                        if let Ok(rec) = want {
                            assert!(errors.is_empty(), "{site_name} {mode_name}");
                            assert_eq!(parsed.receiver, rec);
                        } else {
                            assert!(!errors.is_empty(), "{site_name} {mode_name}");
                            assert_eq!(parsed.receiver, Receiver::None);
                        }
                        rows += 1;
                    }
                }
            }
        }
        assert_eq!(rows, 6 * 3 * 2 * 2);
    }

    /// Every pairwise abstract-role interaction of `spec/Params.tla`
    /// (`6 sites x 2 async x distinct classified roles^2`): `parse` keeps
    /// exactly the roles the model keeps, and reports an error exactly when it
    /// drops one. Individual `(helper, type)` classification is already
    /// exhaustively checked by `classification_agrees_with_the_model`.
    #[test]
    fn pairs_agree_with_the_model() {
        let params: Vec<(&str, &str, FnArg, FnArg)> = HELPERS
            .iter()
            .flat_map(|h| {
                TYPES
                    .iter()
                    .map(move |t| (*h, *t, build_fn_arg(1, h, t), build_fn_arg(2, h, t)))
            })
            .collect();
        let mut rows = 0;
        for (site_name, site) in SITES {
            for is_async in [false, true] {
                let template = empty_sig(is_async);
                let mut seen = std::collections::HashSet::new();
                let reps: Vec<(&str, &str, &FnArg, &FnArg, &'static str)> = params
                    .iter()
                    .filter_map(|(h, t, a1, a2)| {
                        let r = model_classify(site_name, is_async, h, t);
                        seen.insert(r).then_some((*h, *t, a1, a2, r))
                    })
                    .collect();
                for &(h1, t1, a1, _, r1) in &reps {
                    for &(h2, t2, _, a2, r2) in &reps {
                        rows += 1;
                        let mut sig = template.clone();
                        sig.inputs.push(a1.clone());
                        sig.inputs.push(a2.clone());
                        let mut errors = Errors::default();
                        let helpers = strip_helpers(&mut sig, &mut errors);
                        let func = parse(&sig, &helpers, site, ReceiverMode::SelfArc, &mut errors);
                        let got: Vec<&str> = func.params.iter().map(abstract_role).collect();
                        let (k1, k2) = model_keep(site_name, r1, r2);
                        let want: Vec<&str> =
                            [k1, k2].into_iter().filter(|k| *k != "err").collect();
                        assert_eq!(
                            got, want,
                            "{site_name} async={is_async} ({h1} {t1}) ({h2} {t2})"
                        );
                        assert_eq!(
                            errors.is_empty(),
                            want.len() == 2,
                            "{site_name} async={is_async} ({h1} {t1}) ({h2} {t2})"
                        );
                        assert!(func.params.iter().all(|p| site.admits(&p.role)));
                        assert!(
                            func.params
                                .iter()
                                .map(|p| Use::of(&p.role))
                                .try_fold(Uses::default(), Uses::take)
                                .is_ok(),
                            "{site_name} async={is_async} ({h1} {t1}) ({h2} {t2})"
                        );
                    }
                }
            }
        }
        assert!(rows > 1_000, "unexpectedly few pairwise rows: {rows}");
    }

    #[test]
    fn extract_emits_two_tier_dispatch_for_ctx_and_entity_sites() {
        let empty = TokenStream::new();
        let custom_krate: syn::Type = parse_quote!(::my_server);
        let krate = CratePath::Custom(&custom_krate);

        // Resolver site (Ctx): ExtractCtxTier1 / ExtractCtxTier2
        let mut sig: Signature = parse_quote!(fn f(#[extract] m: Market) -> String);
        let mut errors = Errors::default();
        let helpers = strip_helpers(&mut sig, &mut errors);
        let func = parse(
            &sig,
            &helpers,
            Site::Resolver,
            ReceiverMode::FreeFn,
            &mut errors,
        );
        assert!(errors.is_empty());
        let g = Gen {
            krate,
            callee: Callee::Free(func.ident),
            type_name: "Query",
            site: Site::Resolver,
            empty: &empty,
        };
        let mut out = TokenStream::new();
        emit_resolver_closure(&g, &func, &mut out);
        let code = out.to_string();
        assert!(
            code.contains("ExtractCtxTier1 as _")
                && code.contains("ExtractCtxTier2 as _")
                && code.contains(":: my_server :: __private :: Extract1 :: < Market > :: new () . __artemis_extract_ctx (& __artemis_ctx)"),
            "unexpected resolver expansion: {code}"
        );

        // Single entity site (EntityCtx): ExtractEntityCtxTier1 / ExtractEntityCtxTier2
        let mut sig: Signature = parse_quote!(fn e(id: String, #[extract] m: Market) -> Value);
        let mut errors = Errors::default();
        let helpers = strip_helpers(&mut sig, &mut errors);
        let func = parse(
            &sig,
            &helpers,
            Site::EntitySingle,
            ReceiverMode::FreeFn,
            &mut errors,
        );
        assert!(errors.is_empty());
        let g = Gen {
            krate,
            callee: Callee::Free(func.ident),
            type_name: "Item",
            site: Site::EntitySingle,
            empty: &empty,
        };
        let mut out = TokenStream::new();
        emit_entity_single_closure(&g, &func, &mut out);
        let code = out.to_string();
        assert!(
            code.contains("ExtractEntityCtxTier1 as _")
                && code.contains("ExtractEntityCtxTier2 as _")
                && code.contains(":: my_server :: __private :: Extract1 :: < Market > :: new () . __artemis_extract_entity_ctx (& __artemis_ctx)"),
            "unexpected entity single expansion: {code}"
        );

        // Batch entity site (EntityCtx): ExtractEntityCtxTier1 / ExtractEntityCtxTier2
        let mut sig: Signature = parse_quote!(fn eb(#[field("id")] ids: Vec<String>, #[extract] m: Option<Market>) -> Vec<Value>);
        let mut errors = Errors::default();
        let helpers = strip_helpers(&mut sig, &mut errors);
        let func = parse(
            &sig,
            &helpers,
            Site::EntityBatch,
            ReceiverMode::FreeFn,
            &mut errors,
        );
        assert!(errors.is_empty());
        let out_kind = batch_output(&func).expect("batch output");
        let g = Gen {
            krate,
            callee: Callee::Free(func.ident),
            type_name: "Item",
            site: Site::EntityBatch,
            empty: &empty,
        };
        let mut out = TokenStream::new();
        emit_entity_batch_closure(&g, &func, out_kind, &mut out);
        let code = out.to_string();
        assert!(
            code.contains("ExtractEntityCtxTier1 as _")
                && code.contains("ExtractEntityCtxTier2 as _")
                && code.contains(":: my_server :: __private :: Extract1 :: < Option < Market > > :: new () . __artemis_extract_entity_ctx (& __artemis_ctx)"),
            "unexpected entity batch expansion: {code}"
        );
    }
}
