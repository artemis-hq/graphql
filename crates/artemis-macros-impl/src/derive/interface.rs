//! `#[derive(Interface)]`.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::{ToTokens, quote};
use syn::spanned::Spanned;
use syn::{Expr, Item, ItemEnum, LitStr, Type};

use super::attrs::{
    Trait, check_dup, emit_abstract_into_value_body, fallback, finish_errors,
    for_each_graphql_attr, load_schema_source, parse_member_variants, parse_schema_attr,
    reject_generics, sdl_type, skip_meta_rest, wrong_item,
};
use crate::check;
use crate::diag::Errors;
use crate::emit::{self, CratePath, lazy};
use crate::meta::{
    ArgDefault, DirectiveMask, Directives, MetaPath, emit_implements_calls, emit_opt_desc,
    emit_type_fn, extract_doc_comment, ident_name, push_syn_err,
};
use crate::names::did_you_mean;
use crate::sdl::{Kind, SchemaSource};
use crate::types::Shape;

// ---------------------------------------------------------------------------
// Interface
// ---------------------------------------------------------------------------

struct InterfaceArg {
    name: String,
    name_span: Span,
    ty: Type,
    desc: Option<String>,
    default: Option<ArgDefault>,
    directives: Directives,
}

struct InterfaceField {
    name: String,
    name_span: Span,
    ty: Type,
    desc: Option<String>,
    args: Vec<InterfaceArg>,
    directives: Directives,
}

/// `#[derive(Interface)]`.
#[expect(clippy::too_many_lines)]
pub(crate) fn interface(item: TokenStream) -> TokenStream {
    const FALLBACK_TRAITS: &[Trait] = &[
        Trait::IntoValue,
        Trait::BoxIntoValue,
        Trait::GraphQLType,
        Trait::OutputType,
    ];

    let mut errors = Errors::default();
    let e: ItemEnum = match syn::parse2::<Item>(item) {
        Ok(Item::Enum(e)) => e,
        Ok(other) => {
            return wrong_item(
                &other,
                "`Interface` can only be derived for enums with single-field tuple variants",
                FALLBACK_TRAITS,
            );
        }
        Err(e) => return e.to_compile_error(),
    };
    reject_generics(&e.generics, "Interface", &mut errors);

    let mut name_override: Option<(String, Span)> = None;
    let mut schema_source: Option<SchemaSource> = None;
    let mut crate_override: Option<Type> = None;
    let mut directives = Directives::default();
    let mut implements: Vec<LitStr> = Vec::new();
    let mut iface_fields: Vec<InterfaceField> = Vec::new();

    for_each_graphql_attr(&e.attrs, &mut errors, |meta, errors| {
        if meta.path.is_ident("name") {
            let s: LitStr = meta.value()?.parse()?;
            if !check_dup(name_override.is_some(), meta.path.span(), "name", errors) {
                name_override = Some((s.value(), s.span()));
            }
        } else if meta.path.is_ident("schema") {
            let parsed = parse_schema_attr(meta, errors);
            if !check_dup(schema_source.is_some(), meta.path.span(), "schema", errors) {
                schema_source = parsed;
            }
        } else if meta.path.is_ident("implements") {
            let s: LitStr = meta.value()?.parse()?;
            implements.push(s);
        } else if meta.path.is_ident("crate") {
            let ty: Type = meta.value()?.parse()?;
            if !check_dup(crate_override.is_some(), meta.path.span(), "crate", errors) {
                crate_override = Some(ty);
            }
        } else if meta.path.is_ident("server_crate") {
            skip_meta_rest(meta);
            errors.spanned(&meta.path, "use `crate` instead of `server_crate`");
        } else if meta.path.is_ident("field") {
            let mut f_name: Option<LitStr> = None;
            let mut f_ty: Option<Type> = None;
            let mut f_desc: Option<String> = None;
            let mut f_args: Vec<InterfaceArg> = Vec::new();
            let mut f_dirs = Directives::default();

            if let Err(e) = meta.parse_nested_meta(|nested| {
                if nested.path.is_ident("name") {
                    let s: LitStr = nested.value()?.parse()?;
                    if f_name.is_some() {
                        errors.spanned(&nested.path, "`name` cannot be specified more than once");
                    } else {
                        f_name = Some(s);
                    }
                    Ok(())
                } else if nested.path.is_ident("ty") {
                    let s: LitStr = nested.value()?.parse()?;
                    if f_ty.is_some() {
                        errors.spanned(&nested.path, "`ty` cannot be specified more than once");
                    } else {
                        match s.parse() {
                            Ok(ty) => f_ty = Some(ty),
                            Err(e) => push_syn_err(errors, e),
                        }
                    }
                    Ok(())
                } else if nested.path.is_ident("desc") {
                    let s: LitStr = nested.value()?.parse()?;
                    if f_desc.is_some() {
                        errors.spanned(&nested.path, "`desc` cannot be specified more than once");
                    } else {
                        f_desc = Some(s.value());
                    }
                    Ok(())
                } else if nested.path.is_ident("arg") {
                    let mut a_name: Option<LitStr> = None;
                    let mut a_ty: Option<Type> = None;
                    let mut a_desc: Option<String> = None;
                    let mut a_default: Option<ArgDefault> = None;
                    let mut a_dirs = Directives::default();

                    if let Err(e) = nested.parse_nested_meta(|am| {
                        if am.path.is_ident("name") {
                            let s: LitStr = am.value()?.parse()?;
                            if a_name.is_some() {
                                errors
                                    .spanned(&am.path, "`name` cannot be specified more than once");
                            } else {
                                a_name = Some(s);
                            }
                            Ok(())
                        } else if am.path.is_ident("ty") {
                            let s: LitStr = am.value()?.parse()?;
                            if a_ty.is_some() {
                                errors.spanned(&am.path, "`ty` cannot be specified more than once");
                            } else {
                                match s.parse() {
                                    Ok(ty) => a_ty = Some(ty),
                                    Err(e) => push_syn_err(errors, e),
                                }
                            }
                            Ok(())
                        } else if am.path.is_ident("desc") {
                            let s: LitStr = am.value()?.parse()?;
                            if a_desc.is_some() {
                                errors
                                    .spanned(&am.path, "`desc` cannot be specified more than once");
                            } else {
                                a_desc = Some(s.value());
                            }
                            Ok(())
                        } else if am.path.is_ident("default") {
                            let expr: Expr = am.value()?.parse()?;
                            if let Err(e) =
                                ArgDefault::set_expr(&mut a_default, expr, am.path.span())
                            {
                                push_syn_err(errors, e);
                            }
                            Ok(())
                        } else if am.path.is_ident("default_sdl") {
                            let lit: LitStr = am.value()?.parse()?;
                            if let Err(e) = ArgDefault::set_sdl(&mut a_default, lit, am.path.span())
                            {
                                push_syn_err(errors, e);
                            }
                            Ok(())
                        } else if a_dirs.try_parse_meta_masked(&am, DirectiveMask::INPUT_VALUE)? {
                            Ok(())
                        } else {
                            skip_meta_rest(&am);
                            errors.spanned(&am.path, "unknown attribute inside `arg(...)`");
                            Ok(())
                        }
                    }) {
                        push_syn_err(errors, e);
                    }

                    if a_name.is_none() {
                        errors.spanned(&nested.path, "`arg(...)` requires `name = \"...\"`");
                    }
                    if a_ty.is_none() {
                        errors.spanned(&nested.path, "`arg(...)` requires `ty = \"...\"`");
                    }
                    if let (Some(a_name), Some(a_ty)) = (a_name, a_ty) {
                        let name = a_name.value();
                        if f_args.iter().any(|prev| prev.name == name) {
                            errors.at(
                                a_name.span(),
                                format!("duplicate argument `{name}` on interface field"),
                            );
                        } else {
                            f_args.push(InterfaceArg {
                                name_span: a_name.span(),
                                name,
                                ty: a_ty,
                                desc: a_desc,
                                default: a_default,
                                directives: a_dirs,
                            });
                        }
                    }
                    Ok(())
                } else if f_dirs.try_parse_meta_masked(&nested, DirectiveMask::FIELD)? {
                    Ok(())
                } else {
                    skip_meta_rest(&nested);
                    errors.spanned(&nested.path, "unknown attribute inside `field(...)`");
                    Ok(())
                }
            }) {
                push_syn_err(errors, e);
            }

            if f_name.is_none() {
                errors.spanned(&meta.path, "`field(...)` requires `name = \"...\"`");
            }
            if f_ty.is_none() {
                errors.spanned(&meta.path, "`field(...)` requires `ty = \"...\"`");
            }
            if let (Some(f_name), Some(f_ty)) = (f_name, f_ty) {
                let name = f_name.value();
                if iface_fields.iter().any(|prev| prev.name == name) {
                    errors.at(
                        f_name.span(),
                        format!("duplicate field `{name}` on `Interface`"),
                    );
                } else {
                    iface_fields.push(InterfaceField {
                        name_span: f_name.span(),
                        name,
                        ty: f_ty,
                        desc: f_desc,
                        args: f_args,
                        directives: f_dirs,
                    });
                }
            }
        } else if directives.try_parse_meta_masked(meta, DirectiveMask::INTERFACE)? {
            // handled
        } else {
            skip_meta_rest(meta);
            errors.spanned(&meta.path, "unknown attribute on `Interface`");
        }
        Ok(())
    });

    let krate = crate_override
        .as_ref()
        .map_or(CratePath::Default, CratePath::Custom);
    let (type_name, name_span) =
        name_override.unwrap_or_else(|| (ident_name(&e.ident), e.ident.span()));
    let container_desc = extract_doc_comment(&e.attrs);
    let members = parse_member_variants(&e, "Interface", &mut errors);

    let loaded = load_schema_source(schema_source, name_span, &mut errors);
    let mut sdl_asserts = TokenStream::new();
    if let Some(schema) = &loaded.schema
        && let Some(info) = sdl_type(
            schema,
            &type_name,
            name_span,
            Kind::Interface,
            "Interface",
            &mut errors,
        )
    {
        let implementors = schema.index.interface_implementors(&type_name);
        for m in &members {
            if !m.unchecked {
                check::emit_interface_member_assert(
                    krate,
                    &type_name,
                    &implementors,
                    &m.ident.to_string(),
                    m.inner_ty,
                    &mut sdl_asserts,
                );
            }
        }
        for imp_lit in &implements {
            let parent = imp_lit.value();
            if !info.interfaces.iter().any(|i| i == &parent) {
                errors.at(
                    imp_lit.span(),
                    format!("interface `{type_name}` does not implement `{parent}` in the schema"),
                );
            }
        }
        for f in &iface_fields {
            match info.field(&f.name) {
                None => errors.at(
                    f.name_span,
                    format!(
                        "interface `{type_name}` has no field `{}`{}",
                        f.name,
                        did_you_mean(&f.name, info.fields.iter().map(|s| s.name.as_str()))
                    ),
                ),
                Some(sdl_field) => {
                    if let Err(err) = check::output(&schema.index, &sdl_field.ty, &Shape::of(&f.ty))
                    {
                        errors.spanned(
                            &f.ty,
                            format!("interface field `{type_name}.{}`: {err}", f.name),
                        );
                    } else {
                        let coord = format!("interface field `{type_name}.{}`", f.name);
                        check::emit_output_assert(
                            krate,
                            &schema.index,
                            sdl_field.ty.as_ast(),
                            &f.ty,
                            &coord,
                            &mut sdl_asserts,
                        );
                    }
                    for arg in &f.args {
                        match sdl_field.args.iter().find(|a| a.name == arg.name) {
                            None => errors.at(
                                arg.name_span,
                                format!(
                                    "interface field `{type_name}.{}` has no argument `{}`{}",
                                    f.name,
                                    arg.name,
                                    did_you_mean(
                                        &arg.name,
                                        sdl_field.args.iter().map(|a| a.name.as_str()),
                                    )
                                ),
                            ),
                            Some(sdl_arg) => {
                                if let Err(err) = check::input(
                                    &schema.index,
                                    &sdl_arg.ty,
                                    &Shape::of(&arg.ty),
                                    sdl_arg.has_default || arg.default.is_some(),
                                ) {
                                    errors.spanned(
                                        &arg.ty,
                                        format!(
                                            "argument `{}` of interface field `{type_name}.{}`: {err}",
                                            arg.name, f.name
                                        ),
                                    );
                                } else {
                                    let coord = format!(
                                        "argument `{}` of interface field `{type_name}.{}`",
                                        arg.name, f.name
                                    );
                                    check::emit_input_assert(
                                        krate,
                                        &schema.index,
                                        sdl_arg.ty.as_ast(),
                                        &arg.ty,
                                        &coord,
                                        &mut sdl_asserts,
                                    );
                                }
                            }
                        }
                    }
                    for sdl_arg in sdl_field.args.iter().filter(|a| a.is_required()) {
                        if !f.args.iter().any(|a| a.name == sdl_arg.name) {
                            errors.at(
                                f.name_span,
                                format!(
                                    "interface field `{type_name}.{}` has a required argument `{}: {}` missing from `field(...)`",
                                    f.name, sdl_arg.name, sdl_arg.ty
                                ),
                            );
                        }
                    }
                }
            }
        }
    }

    let ident = &e.ident;
    // Nested `const _: ()` items cannot name `Self` (E0401).
    let sdl_asserts = check::replace_self(sdl_asserts, ident);
    if !errors.is_empty() {
        return finish_errors(
            &errors,
            fallback(krate, ident, &e.generics, FALLBACK_TRAITS),
        );
    }

    let meta = MetaPath::ServerSchema(krate);
    let into_value_body = emit_abstract_into_value_body(&members, meta, krate);

    let register_members = lazy(|out| {
        let cs = Span::call_site();
        for m in members.iter().filter(|m| !m.unchecked) {
            emit_type_fn(
                meta,
                "register_output",
                m.inner_ty,
                Some("__artemis_registry"),
                true,
                out,
            );
            emit::ident(out, "__artemis_registry", cs);
            emit::punct(out, '.', Spacing::Alone, cs);
            emit::ident(out, "add_interface_impl", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit::punct(a, '<', Spacing::Alone, cs);
                m.inner_ty.to_tokens(a);
                emit::ident(a, "as", cs);
                meta.emit(a, cs);
                emit::colon2(a, cs);
                emit::ident(a, "GraphQLType", cs);
                emit::punct(a, '>', Spacing::Alone, cs);
                emit::colon2(a, cs);
                emit::ident(a, "type_name", cs);
                emit::group(a, Delimiter::Parenthesis, cs, |_| {});
                emit::punct(a, ',', Spacing::Alone, cs);
                emit::str_lit(a, &type_name, cs);
            });
            emit::punct(out, ';', Spacing::Alone, cs);
        }
    });

    let register_field_types = lazy(|out| {
        for f in &iface_fields {
            emit_type_fn(
                meta,
                "register_output",
                &f.ty,
                Some("__artemis_registry"),
                true,
                out,
            );
            for a in &f.args {
                emit_type_fn(
                    meta,
                    "register_input",
                    &a.ty,
                    Some("__artemis_registry"),
                    true,
                    out,
                );
            }
        }
    });

    let field_meta_exprs = lazy(|out| {
        let cs = Span::call_site();
        for f in &iface_fields {
            emit::punct(out, '.', Spacing::Alone, cs);
            emit::ident(out, "field", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                meta.emit(a, cs);
                emit::colon2(a, cs);
                emit::ident(a, "FieldMeta", cs);
                emit::colon2(a, cs);
                emit::ident(a, "new", cs);
                emit::group(a, Delimiter::Parenthesis, cs, |n| {
                    emit::str_lit(n, &f.name, cs);
                    emit::punct(n, ',', Spacing::Alone, cs);
                    emit_type_fn(meta, "output_type_ref", &f.ty, None, false, n);
                });
                emit_opt_desc(f.desc.as_deref(), a);
                for arg in &f.args {
                    emit::punct(a, '.', Spacing::Alone, cs);
                    emit::ident(a, "arg", cs);
                    emit::group(a, Delimiter::Parenthesis, cs, |aa| {
                        meta.emit(aa, cs);
                        emit::colon2(aa, cs);
                        emit::ident(aa, "InputValueMeta", cs);
                        emit::colon2(aa, cs);
                        emit::ident(aa, "new", cs);
                        emit::group(aa, Delimiter::Parenthesis, cs, |an| {
                            emit::str_lit(an, &arg.name, cs);
                            emit::punct(an, ',', Spacing::Alone, cs);
                            emit_type_fn(meta, "input_type_ref", &arg.ty, None, false, an);
                        });
                        emit_opt_desc(arg.desc.as_deref(), aa);
                        if let Some(def) = &arg.default {
                            def.emit_call(meta, krate, aa);
                        }
                        arg.directives.emit_calls(meta, aa);
                    });
                }
                f.directives.emit_calls(meta, a);
            });
        }
    });

    let container_desc_call = lazy(|out| emit_opt_desc(container_desc.as_deref(), out));
    let container_dir_calls = lazy(|out| directives.emit_calls(meta, out));
    let implements_calls = lazy(|out| emit_implements_calls(&implements, out));
    let tracking = lazy(|out| loaded.emit_tracking(out));

    quote! {
        #[automatically_derived]
        #[allow(deprecated)]
        impl #krate::IntoValue for #ident {
            fn into_value(self) -> #krate::Value {
                #into_value_body
            }
        }

        #[automatically_derived]
        impl #krate::IntoValue for ::std::boxed::Box<#ident> {
            #[inline]
            fn into_value(self) -> #krate::Value {
                (*self).into_value()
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
                __artemis_registry.register_interface(
                    #meta::InterfaceMeta::new(#type_name)
                        #container_desc_call
                        #implements_calls
                        #container_dir_calls
                        #field_meta_exprs
                );
                #register_members
            }
        }

        #[automatically_derived]
        impl #meta::OutputType for #ident {}

        #tracking
    }
}
