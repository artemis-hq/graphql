//! Signature parsing and parameter role classification for annotated
//! functions (`func::parse`).

use proc_macro2::Span;
use quote::ToTokens;
use syn::{FnArg, Ident, LitStr, Pat, ReturnType, Signature, Type};

use crate::args::Args;
use crate::diag::Errors;
use crate::names::to_camel_case_owned;
use crate::types::{is_named, named_or_ref, unwrap_first_arg, unwrap_named, unwrap_ref};

use super::{
    BatchOutput, Conflict, Data, Func, Output, Param, Receiver, ReceiverError, ReceiverMode, Role,
    Site, StrippedHelper, Use, Uses, bounds_name, decide_receiver,
};

const BORROW_HINT: &str =
    "async functions return a `'static` future, so they cannot borrow from the request context";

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

fn parse_receiver(
    r: &syn::Receiver,
    sig: &Signature,
    site: Site,
    receiver_mode: ReceiverMode,
    errors: &mut Errors,
) -> Option<Receiver> {
    let is_shared_ref = r.reference.is_some() && r.mutability.is_none();
    match decide_receiver(site, receiver_mode, true, is_shared_ref) {
        Ok(rec) => Some(rec),
        Err(ReceiverError::NotSharedRef) => {
            errors.spanned(
                r,
                "take `&self`: the value is shared by every request (registration \
                 moves it into an `Arc`)",
            );
            None
        }
        Err(ReceiverError::EntityKey) => {
            errors.spanned(
                r,
                "an #[entity_key] function only maps key fields to a loader key; it \
                 cannot take `self`",
            );
            None
        }
        Err(ReceiverError::FreeFn) => {
            errors.at(
                sig.ident.span(),
                "functions taking `self` must be in a #[resolvers] impl block",
            );
            None
        }
        Err(ReceiverError::ComplexNoSelf) => {
            errors.spanned(
                r,
                "an #[entity] method on #[object(complex)] constructs the object from \
                 a representation and cannot take `self`",
            );
            None
        }
    }
}

/// Analyse `sig` for `site` and `receiver_mode` using parameter attributes
/// previously stripped by [`strip_helpers`], borrowing identifiers and types
/// directly from `sig` without cloning AST nodes.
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
                if let Some(rec) = parse_receiver(r, sig, site, receiver_mode, errors) {
                    receiver = rec;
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
                let Some(role) = classify_role(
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

fn classify_input<'a>(
    ident: Option<&Ident>,
    ty: &'a Type,
    name: Option<&LitStr>,
    site: Site,
    errors: &mut Errors,
) -> Option<Role<'a>> {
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
}

fn classify_arg_or_field<'a>(
    kind: &'static str,
    attr: &syn::Attribute,
    args: &Args,
    ident: Option<&Ident>,
    ty: &'a Type,
    site: Site,
    errors: &mut Errors,
) -> Option<Role<'a>> {
    let wrong = match (kind, site.is_entity()) {
        ("arg", true) => Some("#[entity] functions take representation fields: use `#[field]`"),
        ("field", false) => {
            Some("`#[field]` is for #[entity] functions; use `#[arg]` for arguments")
        }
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
    classify_input(ident, ty, name.as_ref(), site, errors)
}

fn classify_data<'a>(
    args: &Args,
    ty: &'a Type,
    is_async: bool,
    errors: &mut Errors,
) -> Option<Role<'a>> {
    errors.take(args.check("#[data]", &[], 0))?;
    let data = data_form(ty);
    if is_named(data.inner(), "ContextData") || wraps_named(data.inner(), "ContextData") {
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
            format!("{BORROW_HINT}: take `Arc<T>` or an owned `T: Clone` instead"),
        );
        return None;
    }
    Some(Role::Data(data))
}

fn classify_extract<'a>(args: &Args, ty: &'a Type, errors: &mut Errors) -> Option<Role<'a>> {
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

fn classify_local<'a>(
    args: &Args,
    ty: &'a Type,
    is_async: bool,
    errors: &mut Errors,
) -> Option<Role<'a>> {
    errors.take(args.check("#[local]", &[], 0))?;
    let data = data_form(ty);
    if wraps_named(data.inner(), "LocalContext") {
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
                    errors.spanned(ty, format!("{BORROW_HINT}: take `LocalContext` by value"));
                    None
                } else {
                    Some(Role::LocalContext { by_ref: true })
                }
            }
            Data::OptRef(_) | Data::Arc(_) | Data::OptArc(_) | Data::OptOwned(_) => {
                errors.spanned(
                    ty,
                    if is_async {
                        "`LocalContext` is always available and cheap to clone; \
                         take `LocalContext` directly (not wrapped in `Option` or `Arc`)"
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
            format!("{BORROW_HINT}: take `Arc<T>` or an owned `T: Clone` instead"),
        );
        return None;
    }
    Some(Role::Local(data))
}

fn classify_parent<'a>(
    attr: &syn::Attribute,
    args: &Args,
    ty: &'a Type,
    site: Site,
    is_async: bool,
    errors: &mut Errors,
) -> Option<Role<'a>> {
    if site.is_entity() {
        errors.spanned(
            attr,
            "#[entity] functions have no parent value; use `#[field]` for representation fields",
        );
        return None;
    }
    let field = errors.take(args.name("#[parent]"))?;
    if is_async
        && let Some(inner) = unwrap_ref(ty)
        && (field.is_some() || is_named(inner, "Value"))
    {
        errors.spanned(ty, format!("{BORROW_HINT}: take an owned value"));
        return None;
    }
    Some(Role::Parent { field })
}

fn classify_rep<'a>(
    attr: &syn::Attribute,
    args: &Args,
    ty: &'a Type,
    site: Site,
    errors: &mut Errors,
) -> Option<Role<'a>> {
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

fn classify_inferred<'a>(
    ident: Option<&Ident>,
    ty: &'a Type,
    site: Site,
    is_async: bool,
    errors: &mut Errors,
) -> Option<Role<'a>> {
    if named_or_ref(ty, "Ctx").is_some() || named_or_ref(ty, "EntityCtx").is_some() {
        return context(ty, site, is_async, errors);
    }
    if let Some(by_ref) = named_or_ref(ty, "LocalContext") {
        if is_async && by_ref {
            errors.spanned(ty, format!("{BORROW_HINT}: take `LocalContext` by value"));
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
                errors.spanned(ty, "a batch #[entity] function takes `Vec<Representation>`");
                return None;
            }
            if is_async && by_ref {
                errors.spanned(ty, format!("{BORROW_HINT}: take `Representation` by value"));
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
    classify_input(ident, ty, None, site, errors)
}

fn classify_role<'a>(
    ident: Option<&Ident>,
    ty: &'a Type,
    helper: Option<(&'static str, &syn::Attribute)>,
    site: Site,
    is_async: bool,
    errors: &mut Errors,
) -> Option<Role<'a>> {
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
    let Some((kind, attr)) = helper else {
        return classify_inferred(ident, ty, site, is_async, errors);
    };
    let args = errors.take(Args::from_attr(attr))?;
    match kind {
        "arg" | "field" => classify_arg_or_field(kind, attr, &args, ident, ty, site, errors),
        "data" => classify_data(&args, ty, is_async, errors),
        "extract" => classify_extract(&args, ty, errors),
        "local" => classify_local(&args, ty, is_async, errors),
        "loader" => {
            let name = errors.take(args.name("#[loader]"))?;
            loader(ty, name, errors)
        }
        "parent" => classify_parent(attr, &args, ty, site, is_async, errors),
        "rep" => classify_rep(attr, &args, ty, site, errors),
        _ => unreachable!("unknown parameter attribute `{kind}`"),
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

/// Whether `ty` is `name` behind at least one `&`, `Option`, or `Arc`.
fn wraps_named(ty: &Type, name: &str) -> bool {
    let inner = unwrap_ref(ty)
        .or_else(|| unwrap_named(ty, "Option"))
        .or_else(|| unwrap_named(ty, "Arc"));
    inner.is_some_and(|t| is_named(t, name) || wraps_named(t, name))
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
