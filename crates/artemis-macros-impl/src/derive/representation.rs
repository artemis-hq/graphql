//! `#[derive(Representation)]`.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::{ToTokens, quote};
use syn::spanned::Spanned;
use syn::{Expr, Fields, LitStr, Token, Type};

use super::attrs::{
    Trait, check_dup, fallback, finish_errors, for_each_graphql_attr, report_unknown_attr,
    skip_meta_rest,
};
use super::shared::{check_duplicate_field_name, parse_struct_item};
use crate::diag::Errors;
use crate::emit::{self, lazy};
use crate::meta::{AttrSlot, ident_name, parse_rename_rule};
use crate::names::{RenameRule, strip_raw_owned};

/// Explicit per-field extraction mode for `#[derive(Representation)]`.
///
/// Tracks `#[graphql(typename)]` and `#[graphql(skip)]` as a single enum so
/// combining them transitions to an explicit `Conflict` state rather than
/// relying on paired booleans.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub(super) enum RepFieldMode {
    #[default]
    Regular,
    Typename,
    Skip,
    Conflict,
}

/// Incoming mode attribute on a `#[derive(Representation)]` field.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum RepFieldModeEvent {
    Typename,
    Skip,
}

/// Result of applying a [`RepFieldModeEvent`] to a [`RepFieldMode`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum RepFieldModeOutcome {
    Accepted,
    DuplicateTypename,
    DuplicateSkip,
    Conflict,
    AlreadyConflict,
}

/// Pure transition function for `#[derive(Representation)]` field modes.
#[deny(clippy::wildcard_enum_match_arm)]
pub(super) const fn transition_field_mode(
    mode: RepFieldMode,
    event: RepFieldModeEvent,
) -> (RepFieldMode, RepFieldModeOutcome) {
    match mode {
        RepFieldMode::Regular => match event {
            RepFieldModeEvent::Typename => (RepFieldMode::Typename, RepFieldModeOutcome::Accepted),
            RepFieldModeEvent::Skip => (RepFieldMode::Skip, RepFieldModeOutcome::Accepted),
        },
        RepFieldMode::Typename => match event {
            RepFieldModeEvent::Typename => (
                RepFieldMode::Typename,
                RepFieldModeOutcome::DuplicateTypename,
            ),
            RepFieldModeEvent::Skip => (RepFieldMode::Conflict, RepFieldModeOutcome::Conflict),
        },
        RepFieldMode::Skip => match event {
            RepFieldModeEvent::Typename => (RepFieldMode::Conflict, RepFieldModeOutcome::Conflict),
            RepFieldModeEvent::Skip => (RepFieldMode::Skip, RepFieldModeOutcome::DuplicateSkip),
        },
        RepFieldMode::Conflict => match event {
            RepFieldModeEvent::Typename | RepFieldModeEvent::Skip => {
                (RepFieldMode::Conflict, RepFieldModeOutcome::AlreadyConflict)
            }
        },
    }
}

/// Explicit per-field default for `#[derive(Representation)]`.
enum RepFieldDefault {
    Trait,
    Expr(Box<Expr>),
}

enum RepFieldKind {
    Regular {
        name: String,
        default: Option<RepFieldDefault>,
    },
    Typename,
    Skip,
}

struct RepField<'a> {
    ident: &'a syn::Ident,
    ty: &'a Type,
    kind: RepFieldKind,
}

/// `#[derive(Representation)]`.
#[expect(clippy::too_many_lines)]
pub(crate) fn representation(item: TokenStream) -> TokenStream {
    const FALLBACK_TRAITS: &[Trait] = &[Trait::FromRepresentation];
    const CONTAINER_ALLOWED: &[&str] = &["name", "rename_all", "crate", "deny_unknown_fields"];
    const FIELD_ALLOWED: &[&str] = &["name", "default", "typename", "skip"];

    let mut errors = Errors::default();
    let s = match parse_struct_item(item, "Representation", FALLBACK_TRAITS, &mut errors) {
        Ok(s) => s,
        Err(ts) => return ts,
    };

    let mut name_override: Option<String> = None;
    let mut rename_all: AttrSlot<RenameRule> = AttrSlot::Unset;
    let mut crate_override: Option<Type> = None;
    let mut deny_unknown_fields = false;

    for_each_graphql_attr(&s.attrs, &mut errors, |meta, errors| {
        if meta.path.is_ident("name") {
            let lit: LitStr = meta.value()?.parse()?;
            if !check_dup(name_override.is_some(), meta.path.span(), "name", errors) {
                name_override = Some(lit.value());
            }
        } else if meta.path.is_ident("rename_all") {
            rename_all.parse_lit(
                meta,
                "`rename_all` is given twice",
                errors,
                |lit, errors| parse_rename_rule(&lit, errors),
            );
        } else if meta.path.is_ident("crate") {
            let ty: Type = meta.value()?.parse()?;
            if !check_dup(crate_override.is_some(), meta.path.span(), "crate", errors) {
                crate_override = Some(ty);
            }
        } else if meta.path.is_ident("deny_unknown_fields") {
            if meta.input.peek(Token![=]) || meta.input.peek(syn::token::Paren) {
                skip_meta_rest(meta);
                errors.at(meta.path.span(), "`deny_unknown_fields` takes no value");
            } else if !check_dup(
                deny_unknown_fields,
                meta.path.span(),
                "deny_unknown_fields",
                errors,
            ) {
                deny_unknown_fields = true;
            }
        } else {
            report_unknown_attr(
                meta,
                "#[graphql] on a representation",
                CONTAINER_ALLOWED,
                errors,
            );
        }
        Ok(())
    });

    let type_name = name_override.unwrap_or_else(|| ident_name(&s.ident));
    let krate = crate_override.as_ref().map_or(
        crate::emit::CratePath::Default,
        crate::emit::CratePath::Custom,
    );
    let rule = match rename_all {
        AttrSlot::Valid(rule) => rule,
        AttrSlot::Unset | AttrSlot::Invalid => RenameRule::CamelCase,
    };

    let named = if let Fields::Named(named) = &s.fields {
        Some(named)
    } else {
        errors.spanned(
            &s.fields,
            "`Representation` needs named fields: each one is read from the representation (camelCased)",
        );
        None
    };

    let mut fields: Vec<RepField<'_>> = Vec::with_capacity(named.map_or(0, |n| n.named.len()));
    if let Some(named) = named {
        for field in &named.named {
            let ident = field.ident.as_ref().expect("named field");
            let mut field_name: Option<(String, Span, Span)> = None;
            let mut default: Option<(RepFieldDefault, Span)> = None;
            let mut mode = RepFieldMode::Regular;

            for_each_graphql_attr(&field.attrs, &mut errors, |meta, errors| {
                if meta.path.is_ident("name") {
                    let lit: LitStr = meta.value()?.parse()?;
                    if !check_dup(field_name.is_some(), meta.path.span(), "name", errors) {
                        field_name = Some((lit.value(), lit.span(), meta.path.span()));
                    }
                } else if meta.path.is_ident("default") {
                    let parsed = if meta.input.peek(Token![=]) {
                        RepFieldDefault::Expr(Box::new(meta.value()?.parse()?))
                    } else {
                        RepFieldDefault::Trait
                    };
                    if default.is_some() {
                        errors.at(
                            meta.path.span(),
                            "`default` is given twice: keep `default` (for `Default::default()`) or `default = <expr>`",
                        );
                    } else {
                        default = Some((parsed, meta.path.span()));
                    }
                } else if meta.path.is_ident("typename") || meta.path.is_ident("skip") {
                    let is_typename = meta.path.is_ident("typename");
                    let key = if is_typename { "typename" } else { "skip" };
                    if meta.input.peek(Token![=]) || meta.input.peek(syn::token::Paren) {
                        skip_meta_rest(meta);
                        errors.at(meta.path.span(), format!("`{key}` takes no value"));
                    } else {
                        let ev = if is_typename {
                            RepFieldModeEvent::Typename
                        } else {
                            RepFieldModeEvent::Skip
                        };
                        let (next, outcome) = transition_field_mode(mode, ev);
                        mode = next;
                        match outcome {
                            RepFieldModeOutcome::Accepted
                            | RepFieldModeOutcome::AlreadyConflict => {}
                            RepFieldModeOutcome::DuplicateTypename => {
                                errors.at(meta.path.span(), "`typename` is given twice");
                            }
                            RepFieldModeOutcome::DuplicateSkip => {
                                errors.at(meta.path.span(), "`skip` is given twice");
                            }
                            RepFieldModeOutcome::Conflict => {
                                errors.at(
                                    meta.path.span(),
                                    "`typename` and `skip` cannot be combined",
                                );
                            }
                        }
                    }
                } else {
                    report_unknown_attr(
                        meta,
                        "#[graphql] on a representation field",
                        FIELD_ALLOWED,
                        errors,
                    );
                }
                Ok(())
            });

            let kind = match mode {
                RepFieldMode::Regular => {
                    let (name, span) = match field_name {
                        Some((n, s, _)) => (n, s),
                        None => (
                            rule.apply_owned(strip_raw_owned(ident.to_string())),
                            ident.span(),
                        ),
                    };
                    check_duplicate_field_name(
                        fields.iter().filter_map(|prev| match &prev.kind {
                            RepFieldKind::Regular { name, .. } => Some((prev.ident, name.as_str())),
                            RepFieldKind::Typename | RepFieldKind::Skip => None,
                        }),
                        &name,
                        span,
                        &mut errors,
                    );
                    RepFieldKind::Regular {
                        name,
                        default: default.map(|(d, _)| d),
                    }
                }
                RepFieldMode::Typename => {
                    if let Some((_, _, key_span)) = field_name {
                        errors.at(
                            key_span,
                            "`typename` always binds \"__typename\"; remove `name`",
                        );
                    }
                    if let Some((_, def_span)) = &default {
                        errors.at(
                            *def_span,
                            "`typename` is always present on a representation; remove `default`",
                        );
                    }
                    RepFieldKind::Typename
                }
                RepFieldMode::Skip => {
                    if let Some((_, _, key_span)) = field_name {
                        errors.at(
                            key_span,
                            "`skip` fields are not read from the representation; remove `name`",
                        );
                    }
                    if let Some((_, def_span)) = &default {
                        errors.at(
                            *def_span,
                            "`skip` fields always use `Default::default()`; remove `default`",
                        );
                    }
                    RepFieldKind::Skip
                }
                RepFieldMode::Conflict => continue,
            };

            fields.push(RepField {
                ident,
                ty: &field.ty,
                kind,
            });
        }
    }

    let ident = &s.ident;
    if !errors.is_empty() {
        return finish_errors(
            &errors,
            fallback(krate, ident, &s.generics, FALLBACK_TRAITS),
        );
    }

    let deny_check = if deny_unknown_fields {
        let allowed = lazy(|out| {
            let cs = Span::call_site();
            let mut first = true;
            for f in &fields {
                if let RepFieldKind::Regular { name, .. } = &f.kind {
                    if !first {
                        emit::punct(out, ',', Spacing::Alone, cs);
                    }
                    first = false;
                    emit::str_lit(out, name, cs);
                }
            }
        });
        quote! {
            #krate::representation_deny_unknown_fields(__artemis_rep, #type_name, &[#allowed])?;
        }
    } else {
        TokenStream::new()
    };

    let empty = TokenStream::new();
    let inits = lazy(|out| {
        let cs = Span::call_site();
        for f in &fields {
            f.ident.to_tokens(out);
            emit::punct(out, ':', Spacing::Alone, cs);
            match &f.kind {
                RepFieldKind::Typename => {
                    emit::path(out, &["core", "convert", "From", "from"], cs);
                    emit::group(out, Delimiter::Parenthesis, cs, |a| {
                        emit::ident(a, "__artemis_rep", cs);
                        emit::punct(a, '.', Spacing::Alone, cs);
                        emit::ident(a, "type_name", cs);
                        emit::empty_parens(a, &empty, cs);
                    });
                }
                RepFieldKind::Skip => {
                    emit::path(out, &["core", "default", "Default", "default"], cs);
                    emit::empty_parens(out, &empty, cs);
                }
                RepFieldKind::Regular { name, default, .. } => {
                    krate.emit(out, cs);
                    emit::colon2(out, cs);
                    let helper = if default.is_some() {
                        "representation_field_or_else"
                    } else {
                        "representation_field"
                    };
                    emit::ident(out, helper, cs);
                    emit::colon2(out, cs);
                    emit::punct(out, '<', Spacing::Alone, cs);
                    f.ty.to_tokens(out);
                    emit::punct(out, '>', Spacing::Alone, cs);
                    emit::group(out, Delimiter::Parenthesis, cs, |a| {
                        emit::ident(a, "__artemis_rep", cs);
                        emit::punct(a, ',', Spacing::Alone, cs);
                        emit::str_lit(a, &type_name, cs);
                        emit::punct(a, ',', Spacing::Alone, cs);
                        emit::str_lit(a, name, cs);
                        match default {
                            None => {}
                            Some(RepFieldDefault::Trait) => {
                                emit::punct(a, ',', Spacing::Alone, cs);
                                emit::path(a, &["core", "default", "Default", "default"], cs);
                            }
                            Some(RepFieldDefault::Expr(expr)) => {
                                emit::punct(a, ',', Spacing::Alone, cs);
                                emit::punct(a, '|', Spacing::Joint, cs);
                                emit::punct(a, '|', Spacing::Alone, cs);
                                expr.to_tokens(a);
                            }
                        }
                    });
                    emit::punct(out, '?', Spacing::Alone, cs);
                }
            }
            emit::punct(out, ',', Spacing::Alone, cs);
        }
    });

    quote! {
        #[automatically_derived]
        #[allow(deprecated)]
        impl #krate::FromRepresentation for #ident {
            fn from_representation(
                __artemis_rep: &#krate::Representation,
            ) -> ::core::result::Result<Self, #krate::Error> {
                #deny_check
                ::core::result::Result::Ok(Self { #inits })
            }
        }
    }
}
