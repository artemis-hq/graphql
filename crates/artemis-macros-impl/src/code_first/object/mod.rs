//! `#[object]` on inherent `impl` blocks:
//!
//! - `#[object]` — standalone object type (`Query`, `Mutation`, or any object),
//!   implementing `GraphQLType` and `ObjectType`.
//! - `#[object(complex)]` — computed fields and/or federation entity resolvers
//!   for a `#[derive(SimpleObject)]` type, implementing `ComplexObject`.
//!   `&self` reads the typed parent object via `ctx.parent::<Self>()` (or
//!   `ctx.parent_arc::<Self>()` in `async fn`).
//! - `#[object(extends)]` — `extend type Name { ... }` for hybrid subgraphs,
//!   implementing `ObjectExtension`.
//! - `#[object(subscription)]` — `Subscription` root object type, implementing
//!   `GraphQLType` and `SubscriptionType`.

mod emit;
mod parse;

use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::{LitStr, Type};

use crate::diag::Errors;
use crate::emit::lazy;
use crate::func::{self, Func, ReceiverMode, Site, StrippedHelper};
use crate::item::{EntityMode, RawImplItem, RawItemImpl};
use crate::meta::{ArgDefault, AttrSlot, Directives, extract_doc_comment};
use crate::names::{RenameRule, strip_raw_owned};
use crate::types::last_path_segment;

use super::CfCrate;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ObjectMode {
    Object,
    Complex,
    Extends,
    Subscription,
}

/// An explicit mode flag on `#[object(...)]` (`complex`, `extends`, or
/// `subscription`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ModeFlag {
    Complex,
    Extends,
    Subscription,
}

impl ModeFlag {
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn into_object_mode(self) -> ObjectMode {
        match self {
            Self::Complex => ObjectMode::Complex,
            Self::Extends => ObjectMode::Extends,
            Self::Subscription => ObjectMode::Subscription,
        }
    }
}

/// Explicit state machine for `#[object(...)]` container mode selection
/// (`spec/ObjectAttrs.tla`).
///
/// Conflicting flags transition to a single order-independent `Conflict` state
/// rather than letting the last flag overwrite `mode`.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub(crate) enum ContainerMode {
    #[default]
    Default,
    Single(ModeFlag),
    Conflict,
}

impl ContainerMode {
    /// Pure transition function over `(ContainerMode, ModeFlag)`
    /// (`spec/ObjectAttrs.tla`).
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn apply(self, flag: ModeFlag) -> Self {
        match self {
            Self::Default => match flag {
                ModeFlag::Complex => Self::Single(ModeFlag::Complex),
                ModeFlag::Extends => Self::Single(ModeFlag::Extends),
                ModeFlag::Subscription => Self::Single(ModeFlag::Subscription),
            },
            Self::Single(_) => match flag {
                ModeFlag::Complex | ModeFlag::Extends | ModeFlag::Subscription => Self::Conflict,
            },
            Self::Conflict => match flag {
                ModeFlag::Complex | ModeFlag::Extends | ModeFlag::Subscription => Self::Conflict,
            },
        }
    }

    /// Resolve an unambiguous mode (`Default` or `Single`), or `None` on `Conflict`.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn resolve(self) -> Option<ObjectMode> {
        match self {
            Self::Default => Some(ObjectMode::Object),
            Self::Single(flag) => Some(flag.into_object_mode()),
            Self::Conflict => None,
        }
    }
}

/// Explicit classification of a method inside `#[object]` (`spec/ObjectAttrs.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum MethodKind {
    Skip,
    Entity,
    Field(Site),
}

#[derive(Default)]
pub(super) struct ParamMeta {
    pub(super) attr_span: Option<Span>,
    pub(super) desc: Option<String>,
    pub(super) default: Option<ArgDefault>,
    pub(super) directives: Directives,
}

/// Parameter metadata table indexed by `sig.inputs` position (`Param::input_idx`),
/// so dropped invalid parameters or leading `&self` receivers can never shift
/// `#[graphql(...)]` metadata onto the wrong parameter.
pub(super) struct ParamMetaTable(pub(super) Vec<Option<ParamMeta>>);

impl ParamMetaTable {
    pub(super) fn get(&self, param: &func::Param<'_>) -> Option<&ParamMeta> {
        self.0.get(param.input_idx).and_then(Option::as_ref)
    }
}

pub(super) struct FieldEntry<'a> {
    pub(super) gql_name: String,
    pub(super) desc: Option<String>,
    pub(super) directives: Directives,
    pub(super) site: Site,
    pub(super) func: Func<'a>,
    pub(super) param_metas: ParamMetaTable,
    pub(super) ty_override: Option<Box<Type>>,
}

pub(super) struct EntityEntry<'a> {
    pub(super) mode: EntityMode,
    pub(super) func: Func<'a>,
}

pub(super) enum PreparedMethod {
    Entity {
        item_idx: usize,
        mode: EntityMode,
        site: Site,
        helpers: Vec<StrippedHelper>,
    },
    Field {
        item_idx: usize,
        gql_name: String,
        desc: Option<String>,
        directives: Directives,
        site: Site,
        param_metas: ParamMetaTable,
        ty_override: AttrSlot<Box<Type>>,
        helpers: Vec<StrippedHelper>,
    },
}

pub(super) struct ContainerAttrs {
    pub(super) name_override: Option<String>,
    pub(super) container_mode: ContainerMode,
    pub(super) rename_fields: RenameRule,
    pub(super) cf: CfCrate,
    pub(super) server_override: Option<Type>,
    pub(super) directives: Directives,
    pub(super) sub_disallowed_dir_span: Option<Span>,
    pub(super) implements: Vec<LitStr>,
    pub(super) desc_override: Option<(String, Span)>,
    pub(super) attr_parsed_ok: bool,
}

fn prepare_all_methods(
    items: &mut [RawImplItem],
    effective_mode: ObjectMode,
    rename_fields: RenameRule,
    gql_name: &str,
    receiver_mode: ReceiverMode,
    errors: &mut Errors,
) -> Vec<PreparedMethod> {
    let mut prepared = Vec::with_capacity(items.len());
    for (item_idx, impl_item) in items.iter_mut().enumerate() {
        let RawImplItem::Fn(method) = impl_item else {
            continue;
        };
        if let Some(prep) = parse::prepare_method(
            item_idx,
            method,
            effective_mode,
            rename_fields,
            gql_name,
            receiver_mode,
            errors,
        ) {
            prepared.push(prep);
        }
    }
    prepared
}

fn resolve_self_name(
    self_ty: &Type,
    name_override: Option<String>,
    errors: &mut Errors,
) -> (String, bool) {
    if let Some(seg) = last_path_segment(self_ty) {
        (
            name_override.unwrap_or_else(|| strip_raw_owned(seg.ident.to_string())),
            true,
        )
    } else {
        errors.spanned(
            self_ty,
            "`#[object]` requires a named type (or pass `name = \"...\"`)",
        );
        (name_override.unwrap_or_default(), false)
    }
}

pub(super) fn expand(attr: TokenStream, input: TokenStream) -> TokenStream {
    let mut item: RawItemImpl = match syn::parse2(input) {
        Ok(i) => i,
        Err(e) => return e.to_compile_error(),
    };
    let mut errors = Errors::default();

    if let Some((_, trait_path, _)) = &item.trait_ {
        errors.spanned(
            trait_path,
            "`#[object]` can only be placed on an inherent `impl` block, not a trait impl",
        );
        return errors.to_compile_errors();
    }

    let container = parse::parse_container_attrs(attr, &mut errors);
    let (gql_name, has_named_self_ty) =
        resolve_self_name(&item.self_ty, container.name_override, &mut errors);
    let fallback_mode = (container.attr_parsed_ok && has_named_self_ty)
        .then(|| container.container_mode.resolve())
        .flatten();
    let is_subscription_container = matches!(
        container.container_mode,
        ContainerMode::Single(ModeFlag::Subscription)
    );
    let (item_entities, first_item_entity_span) = parse::drain_item_entities(
        &mut item.attrs,
        &gql_name,
        is_subscription_container,
        &mut errors,
    );
    parse::validate_container(
        container.container_mode,
        container.desc_override.as_ref().map(|(_, s)| *s),
        container.implements.first().map(LitStr::span),
        first_item_entity_span,
        container.sub_disallowed_dir_span,
        &mut errors,
    );

    let container_desc = container
        .desc_override
        .map(|(s, _)| s)
        .or_else(|| extract_doc_comment(&item.attrs));
    let effective_mode = container
        .container_mode
        .resolve()
        .unwrap_or(ObjectMode::Object);
    let receiver_mode = if effective_mode == ObjectMode::Complex {
        ReceiverMode::Parent
    } else {
        ReceiverMode::SelfArc
    };

    let prepared = prepare_all_methods(
        &mut item.items,
        effective_mode,
        container.rename_fields,
        &gql_name,
        receiver_mode,
        &mut errors,
    );
    let (fields, entities) = parse::finalize_methods(
        &item.items,
        prepared,
        container.container_mode,
        &gql_name,
        receiver_mode,
        !item_entities.is_empty(),
        &mut errors,
    );

    let Some(mode) = container
        .container_mode
        .resolve()
        .filter(|_| errors.is_empty())
    else {
        let errs = lazy(|out| errors.emit(out));
        let fallback = fallback_mode
            .map(|resolved_mode| emit::emit_object_fallback(resolved_mode, &container.cf, &item))
            .unwrap_or_default();
        return quote! {
            #item
            #fallback
            #errs
        };
    };

    let trait_impls = emit::emit_object_impls(&emit::ObjectEmitCtx {
        mode,
        cf: &container.cf,
        server_override: container.server_override.as_ref(),
        item: &item,
        gql_name: &gql_name,
        container_desc: container_desc.as_deref(),
        directives: &container.directives,
        implements: &container.implements,
        fields: &fields,
        entities: &entities,
        item_entities: &item_entities,
    });

    quote! {
        #item
        #trait_impls
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::collect_compile_errors;

    /// `stream` next to `skip` is reported, not silently dropped.
    #[test]
    fn skip_rejects_stream() {
        let errs = collect_compile_errors(expand(
            quote!(),
            quote! {
                impl Query {
                    #[graphql(skip, stream)]
                    fn ticks() -> i64 {
                        1
                    }
                }
            },
        ));
        assert!(
            errs.iter().any(|m| m.contains("`#[graphql(skip)]`")),
            "expected skip + stream conflict error, got: {errs:?}"
        );
    }

    /// `#[subscription]` next to `#[entity]` is reported, not silently dropped.
    #[test]
    fn entity_rejects_subscription_attr() {
        let errs = collect_compile_errors(expand(
            quote!(),
            quote! {
                impl User {
                    #[entity]
                    #[subscription]
                    fn resolve(id: String) -> User {
                        let _ = id;
                        todo!()
                    }
                }
            },
        ));
        assert!(
            errs.iter()
                .any(|m| m.contains("`#[subscription]` cannot be combined with `#[entity]`")),
            "expected entity + subscription conflict error, got: {errs:?}"
        );
    }

    #[test]
    fn param_metas_index_shift_does_not_drop_or_misattribute_graphql_attr() {
        let out_a = expand(
            quote!(),
            quote! {
                impl Query {
                    fn broken(bad: &String, #[data] #[graphql(default = 1)] db: &Db) -> i64 {
                        let _ = (bad, db);
                        1
                    }
                }
            },
        );
        let errs_a = collect_compile_errors(out_a);
        assert!(
            errs_a
                .iter()
                .any(|m| m.contains("only applies to GraphQL arguments")),
            "dropped earlier param must not suppress non-input `#[graphql]` error, got: {errs_a:?}"
        );

        let out_b = expand(
            quote!(),
            quote! {
                impl Query {
                    fn broken(#[graphql(default = 1)] bad: &String, #[data] db: &Db) -> i64 {
                        let _ = (bad, db);
                        1
                    }
                }
            },
        );
        let errs_b = collect_compile_errors(out_b);
        assert!(
            !errs_b
                .iter()
                .any(|m| m.contains("only applies to GraphQL arguments")),
            "dropped input param's `#[graphql]` must not be misattributed to later `#[data]`, got: {errs_b:?}"
        );

        let out_c = expand(
            quote!(),
            quote! {
                impl Query {
                    fn broken(&self, bad: &String, #[data] #[graphql(default = 1)] db: &Db) -> i64 {
                        let _ = (bad, db);
                        1
                    }
                }
            },
        );
        let errs_c = collect_compile_errors(out_c);
        assert!(
            errs_c
                .iter()
                .any(|m| m.contains("only applies to GraphQL arguments")),
            "receiver + dropped param must not suppress non-input `#[graphql]` error, got: {errs_c:?}"
        );
    }

    #[test]
    fn conflicting_object_modes_are_order_independent() {
        let item = quote! {
            #[entity(from_representation)]
            impl Mixed {
                fn ping(&self) -> i64 {
                    1
                }
            }
        };
        let errs_a = collect_compile_errors(expand(
            quote!(
                complex,
                subscription,
                implements = "Node",
                desc = "d",
                key = "id"
            ),
            item.clone(),
        ));
        let errs_b = collect_compile_errors(expand(
            quote!(
                subscription,
                complex,
                implements = "Node",
                desc = "d",
                key = "id"
            ),
            item,
        ));
        assert_eq!(
            errs_a, errs_b,
            "conflicting #[object] modes must produce identical diagnostics regardless of flag order"
        );
        assert!(
            errs_a
                .iter()
                .any(|m| m
                    .contains("accepts at most one of `complex`, `extends`, or `subscription`")),
            "expected multiple-modes error, got: {errs_a:?}"
        );
    }

    #[test]
    fn object_rename_all_invalid_followed_by_valid_reports_duplicate() {
        let errs = collect_compile_errors(expand(
            quote!(rename_all = "bogus", rename_all = "snake_case"),
            quote! {
                impl Query {
                    fn my_field() -> i64 {
                        1
                    }
                }
            },
        ));
        assert!(
            errs.iter().any(|m| m.contains("unknown rename rule")),
            "expected invalid rename_all error, got: {errs:?}"
        );
        assert!(
            errs.iter()
                .any(|m| m.contains("`rename_all` cannot be specified more than once")),
            "expected duplicate rename_all error after invalid first `rename_all`, got: {errs:?}"
        );
    }

    #[test]
    fn object_method_error_emits_fallback_trait_impls() {
        let bad_impl = quote! {
            impl Query {
                fn bad(x: &String) -> i64 {
                    let _ = x;
                    1
                }
            }
        };

        let obj = expand(quote!(), bad_impl.clone()).to_string();
        assert!(
            obj.contains("GraphQLType for Query") && obj.contains("ObjectType for Query"),
            "#[object] error must emit fallback GraphQLType + ObjectType impls, got:\n{obj}"
        );

        let complex = expand(quote!(complex), bad_impl.clone()).to_string();
        assert!(
            complex.contains("ComplexObject for Query"),
            "#[object(complex)] error must emit fallback ComplexObject impl, got:\n{complex}"
        );

        let extends = expand(quote!(extends), bad_impl.clone()).to_string();
        assert!(
            extends.contains("ObjectExtension for Query"),
            "#[object(extends)] error must emit fallback ObjectExtension impl, got:\n{extends}"
        );

        let sub = expand(quote!(subscription), bad_impl).to_string();
        assert!(
            sub.contains("GraphQLType for Query") && sub.contains("SubscriptionType for Query"),
            "#[object(subscription)] error must emit fallback GraphQLType + SubscriptionType impls, got:\n{sub}"
        );
    }

    #[test]
    fn object_method_invalid_ty_does_not_emit_spurious_unit_return_error() {
        let errs = collect_compile_errors(expand(
            quote!(),
            quote! {
                impl Query {
                    #[graphql(ty = "123 not a type")]
                    fn f() {}
                }
            },
        ));
        assert!(!errs.is_empty(), "expected type parse error");
        assert!(
            !errs
                .iter()
                .any(|m| m.contains("must declare a return type")),
            "invalid `ty` must not emit spurious unit-return error, got: {errs:?}"
        );

        let dup_errs = collect_compile_errors(expand(
            quote!(),
            quote! {
                impl Query {
                    #[graphql(ty = "123 not a type", ty = "i64")]
                    fn f() {}
                }
            },
        ));
        assert!(
            dup_errs
                .iter()
                .any(|m| m.contains("`ty` cannot be specified more than once")),
            "expected duplicate `ty` after invalid first `ty`, got: {dup_errs:?}"
        );
    }

    #[test]
    fn conflicting_object_modes_do_not_suggest_subscription_for_streams() {
        for attr in [
            quote!(complex, subscription),
            quote!(subscription, complex),
            quote!(subscription, extends),
        ] {
            let errs = collect_compile_errors(expand(
                attr,
                quote! {
                    impl Events {
                        fn ticks() -> impl Stream<Item = i64> {
                            iter(0..1)
                        }
                    }
                },
            ));
            assert_eq!(
                errs,
                ["`#[object]` accepts at most one of `complex`, `extends`, or `subscription`"],
                "conflicting modes must not add a mode-specific stream error"
            );
        }
    }

    #[test]
    fn object_non_string_ty_and_rename_all_are_invalid_not_unset() {
        let errs = collect_compile_errors(expand(
            quote!(),
            quote! {
                impl Query {
                    #[graphql(ty = 123, ty = "i64")]
                    fn f() {}
                }
            },
        ));
        assert!(
            errs.iter().any(|m| m.contains("expected string literal"))
                && errs
                    .iter()
                    .any(|m| m.contains("`ty` cannot be specified more than once")),
            "expected value and duplicate errors, got: {errs:?}"
        );
        assert!(
            !errs
                .iter()
                .any(|m| m.contains("must declare a return type")),
            "a non-string `ty` must not emit a spurious unit-return error, got: {errs:?}"
        );

        let errs = collect_compile_errors(expand(
            quote!(rename_all = 123, rename_all = "snake_case"),
            quote! {
                impl Query {
                    fn f() -> i64 {
                        1
                    }
                }
            },
        ));
        assert!(
            errs.iter()
                .any(|m| m.contains("`rename_all` cannot be specified more than once")),
            "expected duplicate rename_all error, got: {errs:?}"
        );
    }

    #[test]
    fn unknown_container_emits_no_fallback_trait_impls() {
        let method = quote!(
            fn bad(x: &String) -> i64 {
                1
            }
        );
        for (attr, self_ty) in [
            (quote!(complex, subscription), quote!(Query)),
            (quote!(subscription, bogus), quote!(Query)),
            (quote!(name = 123), quote!(Query)),
            (quote!(name = "Query"), quote!((Query, i64))),
        ] {
            let out = expand(attr.clone(), quote!(impl #self_ty { #method }));
            assert!(
                !out.to_string().contains("automatically_derived"),
                "`{attr}` on `{self_ty}` must not emit fallback impls, got:\n{out}"
            );
            let errs = collect_compile_errors(out);
            assert!(
                errs.iter().any(|m| m.contains("take `String`")),
                "`{attr}` on `{self_ty}`: methods are still checked, got: {errs:?}"
            );
        }
    }
}
