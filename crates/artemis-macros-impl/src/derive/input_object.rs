//! `#[derive(InputObject)]`.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::{ToTokens, quote};
use syn::spanned::Spanned;
use syn::{Expr, Fields, Item, ItemStruct, LitStr, Token, Type};

use super::attrs::{
    Trait, check_dup, fallback, finish_errors, for_each_graphql_attr, load_schema_source,
    parse_schema_attr, reject_generics, report_unknown_attr, sdl_type, wrong_item,
};
use crate::check;
use crate::diag::Errors;
use crate::emit::{self, CratePath, lazy};
use crate::meta::{
    ArgDefault, DirectiveMask, Directives, MetaPath, emit_opt_desc, emit_type_fn,
    extract_doc_comment, ident_name, parse_rename_rule, push_syn_err,
};
use crate::names::{RenameRule, did_you_mean, strip_raw_owned};
use crate::sdl::{Kind, SchemaSource};
use crate::types::Shape;

// ---------------------------------------------------------------------------
// InputObject
// ---------------------------------------------------------------------------

/// Explicit per-field default state for `#[derive(InputObject)]`.
///
/// `default` (`Default::default()`), `default = <expr>`, and
/// `default_sdl = "..."` are mutually exclusive: combining a Rust fallback
/// with `default_sdl` would let runtime deserialization (`FromValue`) and
/// SDL metadata (`GraphQLType::register`) disagree.
pub(super) enum FieldDefault {
    Trait,
    Explicit(ArgDefault),
}

/// An incoming default-related option on an `InputObject` field.
pub(super) enum FieldDefaultEvent {
    Trait,
    Expr(Expr),
    Sdl(LitStr),
}

impl FieldDefault {
    /// Transition the per-field default state on `default`, `default = <expr>`,
    /// or `default_sdl = "..."`, reporting duplicates and cross-form conflicts
    /// on `span` without aborting remaining attribute parsing.
    pub(super) fn apply(
        slot: &mut Option<(Self, Span)>,
        event: FieldDefaultEvent,
        span: Span,
        errors: &mut Errors,
    ) {
        match (&slot, event) {
            (None, FieldDefaultEvent::Trait) => {
                *slot = Some((Self::Trait, span));
            }
            (None, FieldDefaultEvent::Expr(expr)) => {
                let mut arg = None;
                match ArgDefault::set_expr(&mut arg, expr, span) {
                    Ok(()) => {
                        *slot = Some((Self::Explicit(arg.expect("set_expr populates slot")), span));
                    }
                    Err(e) => push_syn_err(errors, e),
                }
            }
            (None, FieldDefaultEvent::Sdl(lit)) => {
                if let Err(e) = crate::meta::validate_const_value(&lit) {
                    push_syn_err(errors, e);
                }
                // Record `Sdl` even if validation failed so subsequent
                // duplicate `default_sdl`, conflicting `default`, or `skip`
                // diagnostics still fire.
                *slot = Some((Self::Explicit(ArgDefault::Sdl(lit)), span));
            }
            (
                Some((Self::Trait | Self::Explicit(ArgDefault::Expr(_)), _)),
                FieldDefaultEvent::Trait | FieldDefaultEvent::Expr(_),
            ) => {
                errors.at(
                    span,
                    "`default` is given twice: keep `default` (for `Default::default()`) or `default = <expr>`",
                );
            }
            (Some((Self::Explicit(ArgDefault::Sdl(_)), _)), FieldDefaultEvent::Sdl(_)) => {
                errors.at(span, "`default_sdl` cannot be specified more than once");
            }
            (
                Some((Self::Explicit(ArgDefault::Sdl(_)), _)),
                FieldDefaultEvent::Trait | FieldDefaultEvent::Expr(_),
            )
            | (
                Some((Self::Trait | Self::Explicit(ArgDefault::Expr(_)), _)),
                FieldDefaultEvent::Sdl(_),
            ) => {
                errors.at(
                    span,
                    "`default` and `default_sdl` cannot be combined; keep one",
                );
            }
        }
    }

    pub(super) const fn has_runtime_default(&self) -> bool {
        matches!(self, Self::Trait | Self::Explicit(ArgDefault::Expr(_)))
    }

    pub(super) const fn skip_conflict_message(&self) -> &'static str {
        match self {
            Self::Trait | Self::Explicit(ArgDefault::Expr(_)) => {
                "`skip` fields always use `Default::default()`; remove `default`"
            }
            Self::Explicit(ArgDefault::Sdl(_)) => {
                "`skip` fields are not read from the input; remove `default_sdl`"
            }
        }
    }
}

/// `#[derive(InputObject)]`.
#[expect(clippy::too_many_lines, clippy::items_after_statements)]
pub(crate) fn input_object(item: TokenStream) -> TokenStream {
    const FALLBACK_TRAITS: &[Trait] = &[
        Trait::FromValue,
        Trait::BoxFromValue,
        Trait::GraphQLType,
        Trait::InputType,
    ];
    const CONTAINER_ALLOWED: &[&str] = &[
        "name",
        "rename_all",
        "schema",
        "crate",
        "one_of",
        "inaccessible",
        "tag",
        "directive",
    ];
    const FIELD_ALLOWED: &[&str] = &[
        "name",
        "default",
        "default_sdl",
        "skip",
        "unchecked",
        "deprecation",
        "inaccessible",
        "tag",
        "directive",
    ];

    let mut errors = Errors::default();
    let s: ItemStruct = match syn::parse2::<Item>(item) {
        Ok(Item::Struct(s)) => s,
        Ok(other) => {
            return wrong_item(
                &other,
                "`InputObject` can only be derived for structs with named fields",
                FALLBACK_TRAITS,
            );
        }
        Err(e) => return e.to_compile_error(),
    };
    reject_generics(&s.generics, "InputObject", &mut errors);

    let mut name_override: Option<(String, Span)> = None;
    let mut rename_all: Option<RenameRule> = None;
    let mut schema_source: Option<SchemaSource> = None;
    let mut crate_override: Option<Type> = None;
    let mut directives = Directives::default();

    for_each_graphql_attr(&s.attrs, &mut errors, |meta, errors| {
        if meta.path.is_ident("name") {
            let s: LitStr = meta.value()?.parse()?;
            if !check_dup(name_override.is_some(), meta.path.span(), "name", errors) {
                name_override = Some((s.value(), s.span()));
            }
        } else if meta.path.is_ident("rename_all") {
            let s: LitStr = meta.value()?.parse()?;
            if !check_dup(rename_all.is_some(), meta.path.span(), "rename_all", errors) {
                rename_all = parse_rename_rule(&s, errors);
            }
        } else if meta.path.is_ident("schema") {
            let parsed = parse_schema_attr(meta, errors);
            if !check_dup(schema_source.is_some(), meta.path.span(), "schema", errors) {
                schema_source = parsed;
            }
        } else if meta.path.is_ident("crate") {
            let ty: Type = meta.value()?.parse()?;
            if !check_dup(crate_override.is_some(), meta.path.span(), "crate", errors) {
                crate_override = Some(ty);
            }
        } else if directives.try_parse_meta_masked(meta, DirectiveMask::INPUT_OBJECT)? {
            // handled
        } else {
            report_unknown_attr(
                meta,
                "#[graphql] on an input object",
                CONTAINER_ALLOWED,
                errors,
            );
        }
        Ok(())
    });

    let krate = crate_override
        .as_ref()
        .map_or(CratePath::Default, CratePath::Custom);
    let (type_name, name_span) =
        name_override.unwrap_or_else(|| (ident_name(&s.ident), s.ident.span()));
    let container_desc = extract_doc_comment(&s.attrs);

    let named = if let Fields::Named(named) = &s.fields {
        Some(named)
    } else {
        errors.spanned(
            &s.fields,
            "`InputObject` needs named fields: each one is an input field of the same name (camelCased)",
        );
        None
    };

    let rule = rename_all.unwrap_or(RenameRule::CamelCase);

    struct F<'a> {
        ident: &'a syn::Ident,
        ty: &'a Type,
        name: String,
        span: Span,
        desc: Option<String>,
        default: Option<FieldDefault>,
        skip: bool,
        unchecked: bool,
        directives: Directives,
    }

    let mut fields = Vec::with_capacity(named.map_or(0, |n| n.named.len()));
    if let Some(named) = named {
        for field in &named.named {
            let ident = field.ident.as_ref().expect("named field");
            let mut f_name: Option<(String, Span, Span)> = None;
            let mut default: Option<(FieldDefault, Span)> = None;
            let mut skip = false;
            let mut unchecked: Option<Span> = None;
            let mut f_dirs = Directives::default();

            for_each_graphql_attr(&field.attrs, &mut errors, |meta, errors| {
                if meta.path.is_ident("name") {
                    let lit: LitStr = meta.value()?.parse()?;
                    if !check_dup(f_name.is_some(), meta.path.span(), "name", errors) {
                        f_name = Some((lit.value(), lit.span(), meta.path.span()));
                    }
                } else if meta.path.is_ident("default") {
                    let event = if meta.input.peek(Token![=]) {
                        FieldDefaultEvent::Expr(meta.value()?.parse()?)
                    } else {
                        FieldDefaultEvent::Trait
                    };
                    FieldDefault::apply(&mut default, event, meta.path.span(), errors);
                } else if meta.path.is_ident("default_sdl") {
                    let lit: LitStr = meta.value()?.parse()?;
                    FieldDefault::apply(
                        &mut default,
                        FieldDefaultEvent::Sdl(lit),
                        meta.path.span(),
                        errors,
                    );
                } else if meta.path.is_ident("skip") {
                    if !check_dup(skip, meta.path.span(), "skip", errors) {
                        skip = true;
                    }
                } else if meta.path.is_ident("unchecked") {
                    if !check_dup(unchecked.is_some(), meta.path.span(), "unchecked", errors) {
                        unchecked = Some(meta.path.span());
                    }
                } else if !f_dirs.try_parse_meta_masked(meta, DirectiveMask::INPUT_VALUE)? {
                    report_unknown_attr(
                        meta,
                        "#[graphql] on an input field",
                        FIELD_ALLOWED,
                        errors,
                    );
                }
                Ok(())
            });

            let name_key_span = f_name.as_ref().map(|(_, _, k)| *k);
            let (name, span) = match f_name {
                Some((n, s, _)) => (n, s),
                None => (
                    rule.apply_owned(strip_raw_owned(ident.to_string())),
                    ident.span(),
                ),
            };
            if skip {
                if let Some((def, def_span)) = &default {
                    errors.at(*def_span, def.skip_conflict_message());
                }
                if let Some(key_span) = name_key_span {
                    errors.at(
                        key_span,
                        "`skip` fields are not read from the input; remove `name`",
                    );
                }
                if let Some(unchecked_span) = unchecked {
                    errors.at(
                        unchecked_span,
                        "`skip` fields are not read from the input; remove `unchecked`",
                    );
                }
                if !f_dirs.items.is_empty() {
                    errors.at(
                        ident.span(),
                        "`skip` fields are hidden from GraphQL; remove field directives",
                    );
                }
            } else {
                f_dirs.add_rust_deprecated(&field.attrs);
                if let Some(prev) = fields
                    .iter()
                    .find(|prev: &&F<'_>| !prev.skip && prev.name == name)
                {
                    errors.at(
                        span,
                        format!(
                            "`{name}` is already the GraphQL name of field `{}`",
                            prev.ident
                        ),
                    );
                }
            }

            fields.push(F {
                ident,
                ty: &field.ty,
                name,
                span,
                desc: extract_doc_comment(&field.attrs),
                default: default.map(|(def, _)| def),
                skip,
                unchecked: unchecked.is_some(),
                directives: f_dirs,
            });
        }
    }

    let loaded = load_schema_source(schema_source, name_span, &mut errors);
    let mut sdl_asserts = TokenStream::new();
    if let Some(schema) = &loaded.schema
        && let Some(info) = sdl_type(
            schema,
            &type_name,
            name_span,
            Kind::InputObject,
            "InputObject",
            &mut errors,
        )
        && named.is_some()
    {
        for f in fields.iter().filter(|f| !f.skip) {
            match info.input_field(&f.name) {
                None => errors.at(
                    f.span,
                    format!(
                        "input type `{type_name}` has no field `{}`{}",
                        f.name,
                        did_you_mean(&f.name, info.input_fields.iter().map(|i| i.name.as_str()))
                    ),
                ),
                Some(i) => {
                    if let Err(e) = check::input(
                        &schema.index,
                        &i.ty,
                        &Shape::of(f.ty),
                        i.has_default
                            || f.default
                                .as_ref()
                                .is_some_and(FieldDefault::has_runtime_default),
                    ) {
                        errors.spanned(f.ty, format!("input field `{type_name}.{}`: {e}", f.name));
                    } else if !f.unchecked {
                        let coord = format!("input field `{type_name}.{}`", f.name);
                        check::emit_input_assert(
                            krate,
                            &schema.index,
                            i.ty.as_ast(),
                            f.ty,
                            &coord,
                            &mut sdl_asserts,
                        );
                    }
                }
            }
        }
        for i in info.input_fields.iter().filter(|i| i.is_required()) {
            if !fields.iter().any(|f| !f.skip && f.name == i.name) {
                errors.at(
                    s.ident.span(),
                    format!(
                        "input type `{type_name}` has a required field `{}: {}` and the struct has no field for it",
                        i.name, i.ty
                    ),
                );
            }
        }
    }

    let ident = &s.ident;
    // Nested `const _: ()` items cannot name `Self` (E0401).
    let sdl_asserts = check::replace_self(sdl_asserts, ident);
    if !errors.is_empty() {
        return finish_errors(
            &errors,
            fallback(krate, ident, &s.generics, FALLBACK_TRAITS),
        );
    }

    let empty = TokenStream::new();
    let inits = lazy(|out| {
        let cs = Span::call_site();
        for f in &fields {
            f.ident.to_tokens(out);
            emit::punct(out, ':', Spacing::Alone, cs);
            if f.skip {
                emit::path(out, &["core", "default", "Default", "default"], cs);
                emit::empty_parens(out, &empty, cs);
            } else {
                krate.emit(out, cs);
                emit::colon2(out, cs);
                let helper = if f
                    .default
                    .as_ref()
                    .is_some_and(FieldDefault::has_runtime_default)
                {
                    "input_field_or_else"
                } else {
                    "input_field"
                };
                emit::ident(out, helper, cs);
                emit::colon2(out, cs);
                emit::punct(out, '<', Spacing::Alone, cs);
                f.ty.to_tokens(out);
                emit::punct(out, '>', Spacing::Alone, cs);
                emit::group(out, Delimiter::Parenthesis, cs, |a| {
                    emit::ident(a, "__artemis_object", cs);
                    emit::punct(a, ',', Spacing::Alone, cs);
                    emit::str_lit(a, &type_name, cs);
                    emit::punct(a, ',', Spacing::Alone, cs);
                    emit::str_lit(a, &f.name, cs);
                    match &f.default {
                        None | Some(FieldDefault::Explicit(ArgDefault::Sdl(_))) => {}
                        Some(FieldDefault::Trait) => {
                            emit::punct(a, ',', Spacing::Alone, cs);
                            emit::punct(a, '|', Spacing::Joint, cs);
                            emit::punct(a, '|', Spacing::Alone, cs);
                            emit::path(a, &["core", "default", "Default", "default"], cs);
                            emit::empty_parens(a, &empty, cs);
                        }
                        Some(FieldDefault::Explicit(ArgDefault::Expr(expr))) => {
                            emit::punct(a, ',', Spacing::Alone, cs);
                            emit::punct(a, '|', Spacing::Joint, cs);
                            emit::punct(a, '|', Spacing::Alone, cs);
                            expr.to_tokens(a);
                        }
                    }
                });
                emit::punct(out, '?', Spacing::Alone, cs);
            }
            emit::punct(out, ',', Spacing::Alone, cs);
        }
    });

    let meta = MetaPath::ServerSchema(krate);
    let register_field_types = lazy(|out| {
        for f in fields.iter().filter(|f| !f.skip && !f.unchecked) {
            emit_type_fn(
                meta,
                "register_input",
                f.ty,
                Some("__artemis_registry"),
                true,
                out,
            );
        }
    });
    let field_meta_exprs = lazy(|out| {
        let cs = Span::call_site();
        for f in fields.iter().filter(|f| !f.skip && !f.unchecked) {
            emit::punct(out, '.', Spacing::Alone, cs);
            emit::ident(out, "field", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                meta.emit(a, cs);
                emit::colon2(a, cs);
                emit::ident(a, "InputValueMeta", cs);
                emit::colon2(a, cs);
                emit::ident(a, "new", cs);
                emit::group(a, Delimiter::Parenthesis, cs, |n| {
                    emit::str_lit(n, &f.name, cs);
                    emit::punct(n, ',', Spacing::Alone, cs);
                    emit_type_fn(meta, "input_type_ref", f.ty, None, false, n);
                });
                emit_opt_desc(f.desc.as_deref(), a);
                if let Some(FieldDefault::Explicit(arg_def)) = &f.default {
                    arg_def.emit_call(meta, krate, a);
                }
                f.directives.emit_calls(meta, a);
            });
        }
    });
    let container_desc_call = lazy(|out| emit_opt_desc(container_desc.as_deref(), out));
    let container_dir_calls = lazy(|out| directives.emit_calls(meta, out));
    let tracking = lazy(|out| loaded.emit_tracking(out));

    quote! {
        #[automatically_derived]
        #[allow(deprecated)]
        impl #krate::FromValue for #ident {
            fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                let __artemis_object = #krate::input_object(__artemis_value, #type_name)?;
                ::core::result::Result::Ok(Self { #inits })
            }
        }

        #[automatically_derived]
        impl #krate::FromValue for ::std::boxed::Box<#ident> {
            #[inline]
            fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                <#ident as #krate::FromValue>::from_value(__artemis_value)
                    .map(::std::boxed::Box::new)
            }
        }

        #[automatically_derived]
        impl #meta::GraphQLType for #ident {
            const SDL_TYPE_NAME: ::core::option::Option<&'static str> =
                ::core::option::Option::Some(#type_name);

            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#type_name)
            }

            fn register(__artemis_registry: &mut #meta::TypeRegistry) {
                #sdl_asserts
                if !__artemis_registry.begin_type(#type_name) {
                    return;
                }
                #register_field_types
                __artemis_registry.register_input_object(
                    #meta::InputObjectMeta::new(#type_name)
                        #container_desc_call
                        #container_dir_calls
                        #field_meta_exprs
                );
            }
        }

        #[automatically_derived]
        impl #meta::InputType for #ident {}

        #tracking
    }
}
