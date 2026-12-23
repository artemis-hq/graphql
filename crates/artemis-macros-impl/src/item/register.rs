//! Registration planning and `ServerBuilder` method-chain token emission.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::ToTokens;

use crate::diag::Errors;
use crate::emit::{self, Callee, CratePath};
use crate::func::{self, Func, Gen, Role};
use crate::sdl::Root;
use crate::types::unwrap_named;

use super::{Context, EntityMode, Target};

/// Extra validated metadata needed to emit a registration without
/// re-validating or building intermediate `TokenStream`s.
pub(super) enum RegistrationPlan {
    Standard,
    Batch(func::BatchOutput),
    EntityKey { returns_option: bool },
}

/// Validate registration-specific constraints for `target` and `f` before
/// emitting tokens.
pub(super) fn plan_registration(
    target: &Target,
    f: &Func<'_>,
    errors: &mut Errors,
    ret_span: Span,
) -> Option<RegistrationPlan> {
    match target {
        Target::Root {
            root: Root::Subscription,
            ..
        } if matches!(f.output, func::Output::Unit) => {
            errors.at(
                ret_span,
                "a #[subscription] function returns the subscription's source stream: \
                 `impl Stream<Item = T>` (or `Result<impl Stream<Item = T>, E>`), whose items \
                 are the events (`T`, or `Result<T, E>` to end with an error)",
            );
            None
        }
        Target::Root {
            stream: Some(_), ..
        }
        | Target::Field {
            stream: Some(_), ..
        } if matches!(f.output, func::Output::Unit) => {
            errors.at(
                ret_span,
                "a list-stream resolver (`stream`) returns a stream of the list's items: \
                 `impl Stream<Item = T>` (or `Result<impl Stream<Item = T>, E>`), whose items are \
                 the list's items (`T`, or `Result<T, E>` to end the list with an error)",
            );
            None
        }
        Target::Root { .. } | Target::Field { .. } => Some(RegistrationPlan::Standard),
        Target::Entity { mode, .. } => match mode {
            EntityMode::Single => Some(RegistrationPlan::Standard),
            EntityMode::Batch => {
                let inputs = f
                    .params
                    .iter()
                    .filter(|p| matches!(p.role, Role::Input { .. } | Role::Representations))
                    .count();
                if inputs != 1 {
                    errors.at(
                        f.ident.span(),
                        "a batch #[entity] function takes exactly one keys parameter (`Vec<K>` or `Vec<Representation>`)",
                    );
                    return None;
                }
                let Some(out) = func::batch_output(f) else {
                    errors.at(ret_span, "a batch #[entity] function returns one value per key, in order: `Vec<T>` or `Result<Vec<T>, E>`");
                    return None;
                };
                Some(RegistrationPlan::Batch(out))
            }
            EntityMode::LoaderKey { .. } => {
                let returns_option = match f.output {
                    func::Output::Plain(t) => unwrap_named(t, "Option").is_some(),
                    func::Output::Result(_) | func::Output::Unit => {
                        errors.at(
                            ret_span,
                            "an #[entity_key] function returns the loader key `K` (or `Option<K>` \
                             to reject a representation with `BAD_USER_INPUT`)",
                        );
                        return None;
                    }
                };
                if f.is_async {
                    errors.at(
                        f.ident.span(),
                        "an #[entity_key] function projects key fields to a loader key \
                         synchronously; remove `async`",
                    );
                    return None;
                }
                Some(RegistrationPlan::EntityKey { returns_option })
            }
            EntityMode::LoaderDirect { .. } | EntityMode::FromRepresentation => {
                unreachable!("declarative entity has no function plan")
            }
        },
    }
}

fn emit_closure_arg(
    is_self_arc: bool,
    args: &mut TokenStream,
    emit_inner: impl FnOnce(&mut TokenStream),
) {
    let cs = Span::call_site();
    if is_self_arc {
        emit::group(args, Delimiter::Brace, cs, |blk| {
            emit::ident(blk, "let", cs);
            emit::ident(blk, "__artemis_this", cs);
            emit::punct(blk, '=', Spacing::Alone, cs);
            emit::path(blk, &["std", "sync", "Arc", "clone"], cs);
            emit::group(blk, Delimiter::Parenthesis, cs, |a| {
                emit::punct(a, '&', Spacing::Alone, cs);
                emit::ident(a, "__artemis_this", cs);
            });
            emit::punct(blk, ';', Spacing::Alone, cs);
            emit_inner(blk);
        });
    } else {
        emit_inner(args);
    }
}

/// Emit `.method(...)` chained onto the builder expression directly into `out`.
/// When `f.is_self_arc()` is true, the closure argument is wrapped in
/// `{ let __artemis_this = Arc::clone(&__artemis_this); <closure> }` so every
/// registration chains cleanly without per-method `let __artemis_builder` bindings.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn emit_registration_chain(
    target: &Target,
    f: &Func<'_>,
    plan: &RegistrationPlan,
    cx: &Context<'_>,
    callee: Callee<'_>,
    self_ty: Option<&syn::Type>,
    empty: &TokenStream,
    hoisted_fe: bool,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    let type_name: &str = match target {
        Target::Root { .. } => "",
        Target::Field { ty, .. } | Target::Entity { ty, .. } => ty.as_str(),
    };
    let g = Gen {
        krate: cx.krate,
        callee,
        type_name,
        site: target.site(),
        empty,
        hoisted_fe,
    };
    let is_self_arc = f.is_self_arc();
    let detached_self = func::can_emit_detached_self_resolver(f, g.site, self_ty);
    emit::punct(out, '.', Spacing::Alone, cs);
    match target {
        Target::Root { root, field, .. } => {
            let method = match (root, detached_self) {
                (Root::Query, true) => "query_impl",
                (Root::Query, false) => "query",
                (Root::Mutation, true) => "mutation_impl",
                (Root::Mutation, false) => "mutation",
                (Root::Subscription, _) => "subscription",
            };
            emit::ident(out, method, cs);
            emit::group(out, Delimiter::Parenthesis, cs, |args| {
                emit::str_lit(args, field, cs);
                emit::punct(args, ',', Spacing::Alone, cs);
                if detached_self {
                    func::emit_detached_self_resolver(
                        &g,
                        f,
                        self_ty.expect("checked by can_emit_detached_self_resolver"),
                        args,
                    );
                } else {
                    emit_closure_arg(is_self_arc, args, |a| {
                        func::emit_resolver_closure(&g, f, a);
                    });
                }
            });
        }
        Target::Field { ty, field, .. } => {
            emit::ident(
                out,
                if detached_self {
                    "resolver_impl"
                } else {
                    "resolver"
                },
                cs,
            );
            emit::group(out, Delimiter::Parenthesis, cs, |args| {
                emit::str_lit(args, ty, cs);
                emit::punct(args, ',', Spacing::Alone, cs);
                emit::str_lit(args, field, cs);
                emit::punct(args, ',', Spacing::Alone, cs);
                if detached_self {
                    func::emit_detached_self_resolver(
                        &g,
                        f,
                        self_ty.expect("checked by can_emit_detached_self_resolver"),
                        args,
                    );
                } else {
                    emit_closure_arg(is_self_arc, args, |a| {
                        func::emit_resolver_closure(&g, f, a);
                    });
                }
            });
        }
        Target::Entity { ty, mode, .. } => match (mode, plan) {
            (EntityMode::Single, _) => {
                emit::ident(out, "entity", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |args| {
                    emit::str_lit(args, ty, cs);
                    emit::punct(args, ',', Spacing::Alone, cs);
                    emit_closure_arg(is_self_arc, args, |a| {
                        func::emit_entity_single_closure(&g, f, a);
                    });
                });
            }
            (EntityMode::Batch, RegistrationPlan::Batch(batch_out)) => {
                emit::ident(out, "entity_batch", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |args| {
                    emit::str_lit(args, ty, cs);
                    emit::punct(args, ',', Spacing::Alone, cs);
                    emit_closure_arg(is_self_arc, args, |a| {
                        func::emit_entity_batch_closure(&g, f, *batch_out, a);
                    });
                });
            }
            (
                EntityMode::LoaderKey { loader, name },
                RegistrationPlan::EntityKey { returns_option },
            ) => {
                emit::ident(
                    out,
                    if name.is_some() {
                        "entity_loader_named_with_key"
                    } else {
                        "entity_loader_with_key"
                    },
                    cs,
                );
                emit::colon2(out, cs);
                emit::punct(out, '<', Spacing::Alone, cs);
                loader.to_tokens(out);
                emit::punct(out, '>', Spacing::Alone, cs);
                emit::group(out, Delimiter::Parenthesis, cs, |args| {
                    emit::str_lit(args, ty, cs);
                    emit::punct(args, ',', Spacing::Alone, cs);
                    if let Some(n) = name {
                        n.to_tokens(args);
                        emit::punct(args, ',', Spacing::Alone, cs);
                    }
                    func::emit_entity_key_closure(&g, f, *returns_option, args);
                });
            }
            _ => unreachable!("mismatched entity plan"),
        },
    }
}

/// Emit `.entity_loader(...)` / `.entity_loader_named(...)` /
/// `.entity_from_representation(...)` for a declarative `#[entity(...)]` on a
/// `#[resolvers]` or `#[object]` impl block or unit struct.
pub(crate) fn emit_declared_entity_chain(
    krate: CratePath<'_>,
    ty: &str,
    mode: &EntityMode,
    empty: &TokenStream,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    emit::punct(out, '.', Spacing::Alone, cs);
    match mode {
        EntityMode::LoaderDirect { loader, name, keys } => {
            let single = match keys.as_slice() {
                [only] => Some(only),
                _ => None,
            };
            let method = match (name.is_some(), single.is_some()) {
                (false, true) => "entity_loader",
                (true, true) => "entity_loader_named",
                (false, false) => "entity_loader_with_key",
                (true, false) => "entity_loader_named_with_key",
            };
            emit::ident(out, method, cs);
            emit::colon2(out, cs);
            emit::punct(out, '<', Spacing::Alone, cs);
            loader.to_tokens(out);
            emit::punct(out, '>', Spacing::Alone, cs);
            emit::group(out, Delimiter::Parenthesis, cs, |args| {
                emit::str_lit(args, ty, cs);
                emit::punct(args, ',', Spacing::Alone, cs);
                if let Some(n) = name {
                    n.to_tokens(args);
                    emit::punct(args, ',', Spacing::Alone, cs);
                }
                if let Some(key) = single {
                    key.to_tokens(args);
                } else {
                    func::emit_declared_key_closure(krate, ty, keys, empty, args);
                }
            });
        }
        EntityMode::FromRepresentation => {
            emit::ident(out, "entity_from_representation", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |args| {
                emit::str_lit(args, ty, cs);
            });
        }
        _ => unreachable!("declarative entity mode"),
    }
}

pub(super) fn emit_item_entity_chain(
    target: &Target,
    krate: CratePath<'_>,
    empty: &TokenStream,
    out: &mut TokenStream,
) {
    let Target::Entity { ty, mode, .. } = target else {
        unreachable!("declarative target is always an entity");
    };
    emit_declared_entity_chain(krate, ty, mode, empty, out);
}
