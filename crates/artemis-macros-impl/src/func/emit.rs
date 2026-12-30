//! Closure code generation for resolvers, subscriptions, list streams, and
//! entity resolvers (`func::emit`).

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::{ToTokens, TokenStreamExt, format_ident};
use syn::spanned::Spanned;
use syn::{LitStr, Type};

use crate::emit::{self, CratePath};
use crate::types::{is_named, unwrap_named, unwrap_ref};

use super::{
    BatchOutput, Data, Func, Gen, Output, Param, ParamKind, Receiver, Role, Site, param_kind,
};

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
fn emit_input_field(
    g: &Gen<'_>,
    ty: &Type,
    rep_ident: &str,
    field_name: &str,
    span: Span,
    out: &mut TokenStream,
) {
    g.krate.emit(out, span);
    emit::colon2(out, span);
    emit::ident(out, "input_field", span);
    emit::colon2(out, span);
    emit::punct(out, '<', Spacing::Alone, span);
    ty.to_tokens(out);
    emit::punct(out, '>', Spacing::Alone, span);
    emit::group(out, Delimiter::Parenthesis, span, |args| {
        emit::ident(args, rep_ident, span);
        emit::punct(args, '.', Spacing::Alone, span);
        emit::ident(args, "fields", span);
        emit::empty_parens(args, g.empty, span);
        emit::punct(args, ',', Spacing::Alone, span);
        emit::str_lit(args, g.type_name, span);
        emit::punct(args, ',', Spacing::Alone, span);
        emit::str_lit(args, field_name, span);
    });
}

#[derive(Clone, Copy)]
struct TierDispatch {
    tier1: &'static str,
    tier2: &'static str,
    wrapper: &'static str,
    method: &'static str,
}

/// Emit a two-tier autoref dispatch block:
/// `{ use krate::__private::{tier1 as _, tier2 as _}; krate::__private::wrapper::<ty>::new().method(&ctx) }`.
fn emit_two_tier_dispatch(
    krate: CratePath<'_>,
    empty: &TokenStream,
    ty: &Type,
    ctx: &str,
    dispatch: TierDispatch,
    span: Span,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    emit::group(out, Delimiter::Brace, span, |blk| {
        emit::ident(blk, "use", cs);
        krate.emit(blk, cs);
        emit::colon2(blk, cs);
        emit::ident(blk, "__private", cs);
        emit::colon2(blk, cs);
        emit::group(blk, Delimiter::Brace, cs, |u| {
            emit::ident(u, dispatch.tier1, cs);
            emit::ident(u, "as", cs);
            emit::ident(u, "_", cs);
            emit::punct(u, ',', Spacing::Alone, cs);
            emit::ident(u, dispatch.tier2, cs);
            emit::ident(u, "as", cs);
            emit::ident(u, "_", cs);
        });
        emit::punct(blk, ';', Spacing::Alone, cs);
        krate.emit(blk, span);
        emit::colon2(blk, span);
        emit::ident(blk, "__private", span);
        emit::colon2(blk, span);
        emit::ident(blk, dispatch.wrapper, span);
        emit::colon2(blk, span);
        emit::punct(blk, '<', Spacing::Alone, span);
        ty.to_tokens(blk);
        emit::punct(blk, '>', Spacing::Alone, span);
        emit::colon2(blk, span);
        emit::ident(blk, "new", span);
        emit::empty_parens(blk, empty, span);
        emit::punct(blk, '.', Spacing::Alone, span);
        emit::ident(blk, dispatch.method, span);
        emit::group(blk, Delimiter::Parenthesis, span, |a| {
            emit::punct(a, '&', Spacing::Alone, span);
            emit::ident(a, ctx, span);
        });
    });
}

fn emit_batch_input_expr(
    g: &Gen<'_>,
    k: &Type,
    rep: &str,
    name: &str,
    explicit: bool,
    span: Span,
    out: &mut TokenStream,
) {
    let krate = g.krate;
    let empty = g.empty;
    emit::ident(out, rep, span);
    emit::punct(out, '.', Spacing::Alone, span);
    emit::ident(out, if explicit { "iter" } else { "into_iter" }, span);
    emit::empty_parens(out, empty, span);
    emit::punct(out, '.', Spacing::Alone, span);
    emit::ident(out, "map", span);
    emit::group(out, Delimiter::Parenthesis, span, |m| {
        emit::punct(m, '|', Spacing::Alone, span);
        emit::ident(m, "__artemis_rep", span);
        emit::punct(m, '|', Spacing::Alone, span);
        if explicit {
            emit_input_field(g, k, "__artemis_rep", name, span, m);
        } else {
            emit::punct(m, '<', Spacing::Alone, span);
            k.to_tokens(m);
            emit::ident(m, "as", span);
            krate.emit(m, span);
            emit::colon2(m, span);
            emit::ident(m, "FromValue", span);
            emit::punct(m, '>', Spacing::Alone, span);
            emit::colon2(m, span);
            emit::ident(m, "from_value", span);
            emit::group(m, Delimiter::Parenthesis, span, |a| {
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

fn emit_data_expr(d: Data<'_>, ctx: &str, empty: &TokenStream, span: Span, out: &mut TokenStream) {
    match d {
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
    }
}

fn emit_local_expr(d: Data<'_>, ctx: &str, empty: &TokenStream, span: Span, out: &mut TokenStream) {
    match d {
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
    }
}

fn emit_parent_expr(
    g: &Gen<'_>,
    f_is_async: bool,
    ty: &Type,
    field: Option<&LitStr>,
    ctx: &str,
    span: Span,
    out: &mut TokenStream,
) {
    if let Some(f) = field {
        emit_method_turbo1(out, ctx, "parent_field", ty, span, |a| {
            f.to_tokens(a);
        });
        return;
    }
    let cs = Span::call_site();
    let empty = g.empty;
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
        emit_two_tier_dispatch(
            g.krate,
            empty,
            ty,
            ctx,
            TierDispatch {
                tier1: "ParentOwnedTier1",
                tier2: "ParentOwnedTier2",
                wrapper: "ParentOwned1",
                method: "__artemis_parent_owned",
            },
            span,
            out,
        );
    }
}

fn emit_extraction_expr(
    g: &Gen<'_>,
    f_is_async: bool,
    p: &Param<'_>,
    ctx: &str,
    rep: &str,
    out: &mut TokenStream,
) {
    let empty = g.empty;
    let ty = p.ty;
    let span = ty.span();
    match &p.role {
        Role::Input { name, explicit, .. } => match (g.site, unwrap_named(ty, "Vec")) {
            (Site::EntityBatch, Some(k)) => {
                emit_batch_input_expr(g, k, rep, name, *explicit, span, out);
            }
            (Site::EntitySingle | Site::EntityKey, _) => {
                emit_input_field(g, ty, rep, name, span, out);
            }
            _ => {
                emit_method_turbo1(out, ctx, "arg", ty, span, |a| {
                    emit::str_lit(a, name, span);
                });
            }
        },
        Role::Data(d) => emit_data_expr(*d, ctx, empty, span, out),
        Role::ContextData => {
            emit::ident(out, ctx, span);
            emit::punct(out, '.', Spacing::Alone, span);
            emit::ident(out, "context_data", span);
            emit::empty_parens(out, empty, span);
        }
        Role::Extract => {
            let dispatch = if g.site.is_entity() {
                TierDispatch {
                    tier1: "ExtractEntityCtxTier1",
                    tier2: "ExtractEntityCtxTier2",
                    wrapper: "Extract1",
                    method: "__artemis_extract_entity_ctx",
                }
            } else {
                TierDispatch {
                    tier1: "ExtractCtxTier1",
                    tier2: "ExtractCtxTier2",
                    wrapper: "Extract1",
                    method: "__artemis_extract_ctx",
                }
            };
            emit_two_tier_dispatch(g.krate, empty, ty, ctx, dispatch, span, out);
        }
        Role::Local(d) => emit_local_expr(*d, ctx, empty, span, out),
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
        Role::Parent { field } => {
            emit_parent_expr(g, f_is_async, ty, field.as_ref(), ctx, span, out);
        }
        Role::TypedRep => {
            emit_from_representation(out, g.krate, ty, rep, g.site != Site::EntityKey, span);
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

fn emit_batch_tail(
    g: &Gen<'_>,
    f: &Func<'_>,
    out_kind: BatchOutput,
    ctx: &str,
    reps: &str,
    t: &mut TokenStream,
) {
    let cs = Span::call_site();
    let krate = g.krate;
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
}

/// Emit the closure for `ServerBuilder::entity_batch`.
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
                emit_batch_tail(g, f, out_kind, ctx, reps, fut);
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
                    emit_batch_tail(g, f, out_kind, ctx, reps, blk);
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

fn emit_rep_closure_header(krate: CratePath<'_>, rep: &str, out: &mut TokenStream) {
    let cs = Span::call_site();
    emit::ident(out, "move", cs);
    emit::punct(out, '|', Spacing::Alone, cs);
    emit::ident(out, rep, cs);
    emit::punct(out, ':', Spacing::Alone, cs);
    emit::punct(out, '&', Spacing::Alone, cs);
    krate.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, "Representation", cs);
    emit::punct(out, '|', Spacing::Alone, cs);
}

/// Emit the key closure for a declarative compound-key
/// `#[entity(Type, key = ["a", "b"], loader = L)]`: reads the named key fields
/// into a tuple loader key without a user function.
pub(crate) fn emit_declared_key_closure(
    krate: CratePath<'_>,
    type_name: &str,
    keys: &[LitStr],
    empty: &TokenStream,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    let rep = "__artemis_rep";
    emit_rep_closure_header(krate, rep, out);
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

fn emit_entity_key_call(
    g: &Gen<'_>,
    f: &Func<'_>,
    rep: &str,
    fallible_result: bool,
    target: &mut TokenStream,
) {
    let cs = Span::call_site();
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
                    emit_input_field(g, p.ty, rep, name, span, args);
                    if !fallible_result {
                        emit::punct(args, '.', Spacing::Alone, span);
                        emit::ident(args, "ok", span);
                        emit::empty_parens(args, g.empty, span);
                    }
                    emit::punct(args, '?', Spacing::Alone, span);
                }
                Role::TypedRep if fallible_result => {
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
    emit_rep_closure_header(g.krate, rep, out);
    emit::group(out, Delimiter::Brace, cs, |body| {
        if returns_option {
            emit_entity_key_call(g, f, rep, false, body);
        } else {
            emit::path(body, &["core", "option", "Option", "Some"], cs);
            emit::group(body, Delimiter::Parenthesis, cs, |inner| {
                emit_entity_key_call(g, f, rep, false, inner);
            });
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
    emit_rep_closure_header(g.krate, rep, out);
    emit::group(out, Delimiter::Brace, cs, |body| {
        if returns_option {
            let missing_msg = format!(
                "representation of {} does not contain its key fields",
                g.type_name
            );
            emit_entity_key_call(g, f, rep, true, body);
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
            emit::group(body, Delimiter::Parenthesis, cs, |inner| {
                emit_entity_key_call(g, f, rep, true, inner);
            });
        }
    });
}
