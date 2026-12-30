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

mod emit;
mod parse;

use proc_macro2::{Span, TokenStream};
use syn::{Ident, LitStr, Type};

use crate::emit::{Callee, CratePath};
use crate::types::{is_named, unwrap_ref};

pub(crate) use emit::{
    emit_declared_key_closure, emit_entity_batch_closure, emit_entity_key_closure,
    emit_entity_key_try_closure, emit_entity_single_closure, emit_resolver_closure,
};
pub(crate) use parse::{batch_output, parse, stream_item, strip_helpers};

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
    pub(super) const fn is_entity(self) -> bool {
        !matches!(self, Self::Resolver | Self::Subscription | Self::ListStream)
    }

    /// Whether the function returns a stream (of events or of items).
    pub(super) const fn streams(self) -> bool {
        matches!(self, Self::Subscription | Self::ListStream)
    }

    pub(super) const fn what(self) -> &'static str {
        match self {
            Self::Resolver => "a resolver",
            Self::Subscription => "a #[subscription] function",
            Self::ListStream => "a list-stream resolver",
            Self::EntitySingle | Self::EntityBatch => "an #[entity] function",
            Self::EntityKey => "an #[entity_key] function",
        }
    }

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
    pub(super) const fn inner(self) -> &'a Type {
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

/// A parameter attribute stripped from `sig.inputs[input_idx]` prior to
/// borrowed analysis (`func::parse`).
pub(crate) struct StrippedHelper {
    pub(crate) input_idx: usize,
    pub(crate) name: &'static str,
    pub(crate) attr: syn::Attribute,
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
    pub(super) fn moves_ctx_or_rep(&self) -> bool {
        self.params
            .iter()
            .any(|p| matches!(Use::of(&p.role), Use::MoveCtx | Use::MoveRep))
    }

    /// Number of fallible extractions (including `Receiver::Parent`).
    pub(super) fn fallible_count(&self) -> usize {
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

/// How a batch entity function's output maps to per-representation
/// results.
#[derive(Clone, Copy)]
pub(crate) struct BatchOutput {
    /// `Result<Vec<_>, E>` rather than `Vec<_>`.
    pub(crate) outer_result: bool,
    /// `Vec<Result<T, E>>` rather than `Vec<T>`.
    pub(crate) item_result: bool,
}

#[derive(Clone, Copy)]
pub(super) enum ParamKind {
    Direct,
    Bound { fallible: bool },
}

pub(super) fn param_kind(p: &Param<'_>) -> ParamKind {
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

/// Whether one of `bounds` is a trait named `name` (by its last segment).
pub(super) fn bounds_name<'a>(
    bounds: impl IntoIterator<Item = &'a syn::TypeParamBound>,
    name: &str,
) -> bool {
    bounds.into_iter().any(|b| match b {
        syn::TypeParamBound::Trait(t) => t.path.segments.last().is_some_and(|s| s.ident == name),
        _ => false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::{FnArg, Signature, parse_quote};

    use crate::diag::Errors;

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

    #[test]
    fn uses_rejects_move_conflicts_and_allows_repeated_borrows() {
        let borrowed = Uses::default()
            .take(Use::BorrowCtx)
            .unwrap()
            .take(Use::BorrowCtx)
            .unwrap();
        assert_eq!(borrowed.take(Use::MoveCtx), Err(Conflict::Ctx));

        let moved = Uses::default().take(Use::MoveCtx).unwrap();
        assert_eq!(moved.take(Use::BorrowCtx), Err(Conflict::Ctx));
        assert_eq!(moved.take(Use::MoveCtx), Err(Conflict::Ctx));

        let rep_moved = Uses::default().take(Use::MoveRep).unwrap();
        assert_eq!(rep_moved.take(Use::BorrowRep), Err(Conflict::Rep));
        assert_eq!(rep_moved.take(Use::MoveRep), Err(Conflict::Rep));
    }

    #[test]
    fn receiver_hostile_cases() {
        assert_eq!(
            decide_receiver(Site::Resolver, ReceiverMode::SelfArc, true, false),
            Err(ReceiverError::NotSharedRef)
        );
        assert_eq!(
            decide_receiver(Site::EntityKey, ReceiverMode::SelfArc, true, true),
            Err(ReceiverError::EntityKey)
        );
        assert_eq!(
            decide_receiver(Site::Resolver, ReceiverMode::FreeFn, true, true),
            Err(ReceiverError::FreeFn)
        );
        assert_eq!(
            decide_receiver(Site::EntitySingle, ReceiverMode::Parent, true, true),
            Err(ReceiverError::ComplexNoSelf)
        );
        assert_eq!(
            decide_receiver(Site::Resolver, ReceiverMode::Parent, true, true),
            Ok(Receiver::Parent)
        );
        assert_eq!(
            decide_receiver(Site::ListStream, ReceiverMode::Parent, true, true),
            Ok(Receiver::Parent)
        );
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
