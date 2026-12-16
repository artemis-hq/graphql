//! Code-first-only derives: `Union` and `Interface`.
//!
//! `SimpleObject`, `InputObject`, `Enum`, and `Scalar` are unified in
//! [`crate::derive`].

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::{ToTokens, quote};
use syn::spanned::Spanned;
use syn::{Expr, Fields, ItemEnum, LitStr, Type};

use crate::diag::Errors;
use crate::emit::{self, CratePath, lazy};
use crate::meta::{
    ArgDefault, DirectiveMask, Directives, MetaPath, emit_opt_str, emit_static_str_slice,
    emit_str_slice, emit_type_fn, extract_doc_comment, ident_name, push_syn_err,
};

use super::{CfCrate, parse_crate_type};

struct MemberVariant<'a> {
    ident: &'a syn::Ident,
    inner_ty: &'a Type,
}

fn parse_member_variants<'a>(
    item: &'a ItemEnum,
    derive_name: &str,
    errors: &mut Errors,
) -> Vec<MemberVariant<'a>> {
    let mut members = Vec::with_capacity(item.variants.len());
    for v in &item.variants {
        match &v.fields {
            Fields::Unnamed(u) if u.unnamed.len() == 1 => {
                members.push(MemberVariant {
                    ident: &v.ident,
                    inner_ty: &u.unnamed[0].ty,
                });
            }
            _ => {
                errors.spanned(
                    v,
                    format!("`{derive_name}` variants must be single-field tuple variants like `Variant(Type)`"),
                );
            }
        }
    }
    members
}

fn emit_member_into_arms(
    members: &[MemberVariant<'_>],
    cf: &CfCrate,
    server: CratePath<'_>,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    for m in members {
        emit::ident(out, "Self", cs);
        emit::colon2(out, cs);
        m.ident.to_tokens(out);
        emit::group(out, Delimiter::Parenthesis, cs, |p| {
            emit::ident(p, "__artemis_inner", cs);
        });
        emit::punct(out, '=', Spacing::Joint, cs);
        emit::punct(out, '>', Spacing::Alone, cs);
        emit::group(out, Delimiter::Parenthesis, cs, |tup| {
            server.emit(tup, cs);
            emit::colon2(tup, cs);
            emit::ident(tup, "IntoValue", cs);
            emit::colon2(tup, cs);
            emit::ident(tup, "into_value", cs);
            emit::group(tup, Delimiter::Parenthesis, cs, |a| {
                emit::ident(a, "__artemis_inner", cs);
            });
            emit::punct(tup, ',', Spacing::Alone, cs);
            emit::punct(tup, '<', Spacing::Alone, cs);
            m.inner_ty.to_tokens(tup);
            emit::ident(tup, "as", cs);
            cf.emit(tup, cs);
            emit::colon2(tup, cs);
            emit::ident(tup, "GraphQLType", cs);
            emit::punct(tup, '>', Spacing::Alone, cs);
            emit::colon2(tup, cs);
            emit::ident(tup, "type_name", cs);
            emit::group(tup, Delimiter::Parenthesis, cs, |_| {});
        });
        emit::punct(out, ',', Spacing::Alone, cs);
    }
}

/// Placeholder `IntoValue`, `GraphQLType`, and `OutputType` impls emitted
/// alongside compile errors so uses of a broken `Union` or `Interface` do not
/// cascade into secondary trait-bound errors (`spec/Expansion.tla::ImplEmitted`).
fn emit_fallback_output_impls(
    item: &ItemEnum,
    cf: &CfCrate,
    server: CratePath<'_>,
    gql_name: &str,
    errors: &Errors,
) -> TokenStream {
    let ident = &item.ident;
    let (impl_generics, ty_generics, where_clause) = item.generics.split_for_impl();
    let errs = lazy(|out| errors.emit(out));
    quote! {
        #errs
        #[automatically_derived]
        impl #impl_generics #server::IntoValue for #ident #ty_generics #where_clause {
            fn into_value(self) -> #server::Value {
                ::core::unreachable!()
            }
        }
        impl #impl_generics #cf::GraphQLType for #ident #ty_generics #where_clause {
            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#gql_name)
            }
            fn register(_: &mut #cf::TypeRegistry) {}
        }
        impl #impl_generics #cf::OutputType for #ident #ty_generics #where_clause {}
    }
}

// ---------------------------------------------------------------------------
// Union
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_lines)]
pub(super) fn union(input: TokenStream) -> TokenStream {
    let item: ItemEnum = match syn::parse2(input) {
        Ok(e) => e,
        Err(e) => return e.to_compile_error(),
    };
    let mut errors = Errors::default();

    let mut name_override: Option<String> = None;
    let mut cf = CfCrate::default_path();
    let mut has_crate = false;
    let mut server_override: Option<Type> = None;
    let mut directives = Directives::default();

    for attr in item.attrs.iter().filter(|a| a.path().is_ident("graphql")) {
        if let Err(e) = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("name") {
                let s: LitStr = meta.value()?.parse()?;
                if name_override.is_some() {
                    return Err(meta.error("`name` cannot be specified more than once"));
                }
                name_override = Some(s.value());
                Ok(())
            } else if meta.path.is_ident("crate") {
                let ty = parse_crate_type(&meta)?;
                if has_crate {
                    return Err(meta.error("`crate` cannot be specified more than once"));
                }
                has_crate = true;
                cf.set(ty);
                Ok(())
            } else if meta.path.is_ident("server_crate") {
                let ty = parse_crate_type(&meta)?;
                if server_override.is_some() {
                    return Err(meta.error("`server_crate` cannot be specified more than once"));
                }
                server_override = Some(ty);
                Ok(())
            } else if directives.try_parse_meta_masked(&meta, DirectiveMask::UNION)? {
                Ok(())
            } else {
                Err(meta.error("unknown attribute on `Union`"))
            }
        }) {
            push_syn_err(&mut errors, e);
        }
    }

    let gql_name = name_override.unwrap_or_else(|| ident_name(&item.ident));
    let container_desc = extract_doc_comment(&item.attrs);
    let members = parse_member_variants(&item, "Union", &mut errors);

    let server = cf.server(server_override.as_ref());
    if !errors.is_empty() {
        return emit_fallback_output_impls(&item, &cf, server, &gql_name, &errors);
    }

    let ident = &item.ident;
    let (impl_generics, ty_generics, where_clause) = item.generics.split_for_impl();

    let into_value_body = if members.is_empty() {
        quote!(match self {})
    } else {
        let into_arms = lazy(|out| emit_member_into_arms(&members, &cf, server, out));
        quote! {
            let (mut __artemis_value, __artemis_typename) = match self {
                #into_arms
            };
            if let #server::Value::Object(ref mut __artemis_map) = __artemis_value {
                __artemis_map.insert(
                    ::std::string::String::from("__typename"),
                    #server::Value::String(__artemis_typename.into_owned()),
                );
            }
            __artemis_value
        }
    };

    let m_alias = MetaPath::Alias("__artemis_m");
    let needs_alias = !members.is_empty() || !directives.items.is_empty();
    let alias_stmt = lazy(|out| {
        if needs_alias {
            let cs = Span::call_site();
            emit::ident(out, "use", cs);
            cf.emit(out, cs);
            emit::ident(out, "as", cs);
            emit::ident(out, "__artemis_m", cs);
            emit::punct(out, ';', Spacing::Alone, cs);
        }
    });
    let register_members = lazy(|out| {
        for m in &members {
            emit_type_fn(
                m_alias,
                "register_output",
                m.inner_ty,
                Some("__artemis_registry"),
                true,
                out,
            );
        }
    });

    let member_names = lazy(|out| {
        let cs = Span::call_site();
        emit::punct(out, '&', Spacing::Alone, cs);
        emit::group(out, Delimiter::Bracket, cs, |arr| {
            for (i, m) in members.iter().enumerate() {
                if i > 0 {
                    emit::punct(arr, ',', Spacing::Alone, cs);
                }
                emit::punct(arr, '&', Spacing::Alone, cs);
                emit::punct(arr, '<', Spacing::Alone, cs);
                m.inner_ty.to_tokens(arr);
                emit::ident(arr, "as", cs);
                m_alias.emit(arr, cs);
                emit::colon2(arr, cs);
                emit::ident(arr, "GraphQLType", cs);
                emit::punct(arr, '>', Spacing::Alone, cs);
                emit::colon2(arr, cs);
                emit::ident(arr, "type_name", cs);
                emit::group(arr, Delimiter::Parenthesis, cs, |_| {});
            }
        });
    });

    let mut fed_imports: Vec<&'static str> = Vec::new();
    directives.collect_fed_imports(&mut fed_imports);
    let fed_imports_expr = lazy(|out| emit_static_str_slice(&fed_imports, out));
    let container_desc_expr = lazy(|out| emit_opt_str(container_desc.as_deref(), out));
    let container_dir_expr = lazy(|out| directives.emit_ast_vec(m_alias, out));

    quote! {
        #[automatically_derived]
        #[allow(deprecated)]
        impl #impl_generics #server::IntoValue for #ident #ty_generics #where_clause {
            fn into_value(self) -> #server::Value {
                #into_value_body
            }
        }

        impl #impl_generics #cf::GraphQLType for #ident #ty_generics #where_clause {
            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#gql_name)
            }

            fn register(__artemis_registry: &mut #cf::TypeRegistry) {
                if !__artemis_registry.begin_type(#gql_name) {
                    return;
                }
                #alias_stmt
                #register_members
                __artemis_registry.__register_union(
                    #gql_name,
                    #container_desc_expr,
                    #container_dir_expr,
                    #member_names,
                    #fed_imports_expr,
                );
            }
        }

        impl #impl_generics #cf::OutputType for #ident #ty_generics #where_clause {}
    }
}

// ---------------------------------------------------------------------------
// Interface
// ---------------------------------------------------------------------------

struct InterfaceArg {
    name: String,
    ty: Type,
    desc: Option<String>,
    default: Option<ArgDefault>,
    directives: Directives,
}

struct InterfaceField {
    name: String,
    ty: Type,
    desc: Option<String>,
    args: Vec<InterfaceArg>,
    directives: Directives,
}

#[allow(clippy::too_many_lines)]
pub(super) fn interface(input: TokenStream) -> TokenStream {
    let item: ItemEnum = match syn::parse2(input) {
        Ok(e) => e,
        Err(e) => return e.to_compile_error(),
    };
    let mut errors = Errors::default();

    let mut name_override: Option<String> = None;
    let mut cf = CfCrate::default_path();
    let mut has_crate = false;
    let mut server_override: Option<Type> = None;
    let mut directives = Directives::default();
    let mut implements: Vec<LitStr> = Vec::new();
    let mut iface_fields: Vec<InterfaceField> = Vec::new();

    for attr in item.attrs.iter().filter(|a| a.path().is_ident("graphql")) {
        if let Err(e) = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("name") {
                let s: LitStr = meta.value()?.parse()?;
                if name_override.is_some() {
                    return Err(meta.error("`name` cannot be specified more than once"));
                }
                name_override = Some(s.value());
                Ok(())
            } else if meta.path.is_ident("implements") {
                let s: LitStr = meta.value()?.parse()?;
                implements.push(s);
                Ok(())
            } else if meta.path.is_ident("crate") {
                let ty = parse_crate_type(&meta)?;
                if has_crate {
                    return Err(meta.error("`crate` cannot be specified more than once"));
                }
                has_crate = true;
                cf.set(ty);
                Ok(())
            } else if meta.path.is_ident("server_crate") {
                let ty = parse_crate_type(&meta)?;
                if server_override.is_some() {
                    return Err(meta.error("`server_crate` cannot be specified more than once"));
                }
                server_override = Some(ty);
                Ok(())
            } else if meta.path.is_ident("field") {
                let mut f_name: Option<LitStr> = None;
                let mut f_ty: Option<Type> = None;
                let mut f_desc: Option<String> = None;
                let mut f_args: Vec<InterfaceArg> = Vec::new();
                let mut f_dirs = Directives::default();

                meta.parse_nested_meta(|nested| {
                    if nested.path.is_ident("name") {
                        let s: LitStr = nested.value()?.parse()?;
                        if f_name.is_some() {
                            return Err(nested.error("`name` cannot be specified more than once"));
                        }
                        f_name = Some(s);
                        Ok(())
                    } else if nested.path.is_ident("ty") {
                        let s: LitStr = nested.value()?.parse()?;
                        if f_ty.is_some() {
                            return Err(nested.error("`ty` cannot be specified more than once"));
                        }
                        f_ty = Some(s.parse()?);
                        Ok(())
                    } else if nested.path.is_ident("desc") {
                        let s: LitStr = nested.value()?.parse()?;
                        if f_desc.is_some() {
                            return Err(nested.error("`desc` cannot be specified more than once"));
                        }
                        f_desc = Some(s.value());
                        Ok(())
                    } else if nested.path.is_ident("arg") {
                        let mut a_name: Option<LitStr> = None;
                        let mut a_ty: Option<Type> = None;
                        let mut a_desc: Option<String> = None;
                        let mut a_default: Option<ArgDefault> = None;
                        let mut a_dirs = Directives::default();

                        nested.parse_nested_meta(|am| {
                            if am.path.is_ident("name") {
                                let s: LitStr = am.value()?.parse()?;
                                if a_name.is_some() {
                                    return Err(
                                        am.error("`name` cannot be specified more than once")
                                    );
                                }
                                a_name = Some(s);
                                Ok(())
                            } else if am.path.is_ident("ty") {
                                let s: LitStr = am.value()?.parse()?;
                                if a_ty.is_some() {
                                    return Err(am.error("`ty` cannot be specified more than once"));
                                }
                                a_ty = Some(s.parse()?);
                                Ok(())
                            } else if am.path.is_ident("desc") {
                                let s: LitStr = am.value()?.parse()?;
                                if a_desc.is_some() {
                                    return Err(
                                        am.error("`desc` cannot be specified more than once")
                                    );
                                }
                                a_desc = Some(s.value());
                                Ok(())
                            } else if am.path.is_ident("default") {
                                let expr: Expr = am.value()?.parse()?;
                                ArgDefault::set_expr(&mut a_default, expr, am.path.span())
                            } else if am.path.is_ident("default_sdl") {
                                let lit: LitStr = am.value()?.parse()?;
                                ArgDefault::set_sdl(&mut a_default, lit, am.path.span())
                            } else if a_dirs
                                .try_parse_meta_masked(&am, DirectiveMask::INPUT_VALUE)?
                            {
                                Ok(())
                            } else {
                                Err(am.error("unknown attribute inside `arg(...)`"))
                            }
                        })?;

                        let a_name = a_name
                            .ok_or_else(|| nested.error("`arg(...)` requires `name = \"...\"`"))?;
                        let a_ty =
                            a_ty.ok_or_else(|| nested.error("`arg(...)` requires `ty = \"...\"`"))?;
                        f_args.push(InterfaceArg {
                            name: a_name.value(),
                            ty: a_ty,
                            desc: a_desc,
                            default: a_default,
                            directives: a_dirs,
                        });
                        Ok(())
                    } else if f_dirs.try_parse_meta_masked(&nested, DirectiveMask::FIELD)? {
                        Ok(())
                    } else {
                        Err(nested.error("unknown attribute inside `field(...)`"))
                    }
                })?;

                let f_name =
                    f_name.ok_or_else(|| meta.error("`field(...)` requires `name = \"...\"`"))?;
                let f_ty =
                    f_ty.ok_or_else(|| meta.error("`field(...)` requires `ty = \"...\"`"))?;
                iface_fields.push(InterfaceField {
                    name: f_name.value(),
                    ty: f_ty,
                    desc: f_desc,
                    args: f_args,
                    directives: f_dirs,
                });
                Ok(())
            } else if directives.try_parse_meta_masked(&meta, DirectiveMask::INTERFACE)? {
                Ok(())
            } else {
                Err(meta.error("unknown attribute on `Interface`"))
            }
        }) {
            push_syn_err(&mut errors, e);
        }
    }

    let gql_name = name_override.unwrap_or_else(|| ident_name(&item.ident));
    let container_desc = extract_doc_comment(&item.attrs);
    let members = parse_member_variants(&item, "Interface", &mut errors);

    let server = cf.server(server_override.as_ref());
    if !errors.is_empty() {
        return emit_fallback_output_impls(&item, &cf, server, &gql_name, &errors);
    }

    let ident = &item.ident;
    let (impl_generics, ty_generics, where_clause) = item.generics.split_for_impl();

    let into_value_body = if members.is_empty() {
        quote!(match self {})
    } else {
        let into_arms = lazy(|out| emit_member_into_arms(&members, &cf, server, out));
        quote! {
            let (mut __artemis_value, __artemis_typename) = match self {
                #into_arms
            };
            if let #server::Value::Object(ref mut __artemis_map) = __artemis_value {
                __artemis_map.insert(
                    ::std::string::String::from("__typename"),
                    #server::Value::String(__artemis_typename.into_owned()),
                );
            }
            __artemis_value
        }
    };

    let m_alias = MetaPath::Alias("__artemis_m");
    let needs_alias =
        !iface_fields.is_empty() || !members.is_empty() || !directives.items.is_empty();
    let alias_stmt = lazy(|out| {
        if needs_alias {
            let cs = Span::call_site();
            emit::ident(out, "use", cs);
            cf.emit(out, cs);
            emit::ident(out, "as", cs);
            emit::ident(out, "__artemis_m", cs);
            emit::punct(out, ';', Spacing::Alone, cs);
        }
    });

    let register_members = lazy(|out| {
        let cs = Span::call_site();
        for m in &members {
            emit_type_fn(
                m_alias,
                "register_output",
                m.inner_ty,
                Some("__artemis_registry"),
                true,
                out,
            );
            emit::ident(out, "__artemis_registry", cs);
            emit::punct(out, '.', Spacing::Alone, cs);
            emit::ident(out, "__add_interface_impl", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit::punct(a, '&', Spacing::Alone, cs);
                emit::punct(a, '<', Spacing::Alone, cs);
                m.inner_ty.to_tokens(a);
                emit::ident(a, "as", cs);
                m_alias.emit(a, cs);
                emit::colon2(a, cs);
                emit::ident(a, "GraphQLType", cs);
                emit::punct(a, '>', Spacing::Alone, cs);
                emit::colon2(a, cs);
                emit::ident(a, "type_name", cs);
                emit::group(a, Delimiter::Parenthesis, cs, |_| {});
                emit::punct(a, ',', Spacing::Alone, cs);
                emit::str_lit(a, &gql_name, cs);
            });
            emit::punct(out, ';', Spacing::Alone, cs);
        }
    });

    let fields_expr = lazy(|out| {
        let cs = Span::call_site();
        if iface_fields.is_empty() {
            emit::path(out, &["std", "vec", "Vec", "new"], cs);
            emit::group(out, Delimiter::Parenthesis, cs, |_| {});
            return;
        }
        emit::path(out, &["std", "vec"], cs);
        emit::punct(out, '!', Spacing::Alone, cs);
        emit::group(out, Delimiter::Bracket, cs, |items| {
            for (i, f) in iface_fields.iter().enumerate() {
                if i > 0 {
                    emit::punct(items, ',', Spacing::Alone, cs);
                }
                if f.args.is_empty() && f.desc.is_none() && f.directives.items.is_empty() {
                    m_alias.emit(items, cs);
                    emit::colon2(items, cs);
                    emit::ident(items, "ast_simple_field", cs);
                    emit::group(items, Delimiter::Parenthesis, cs, |a| {
                        emit::str_lit(a, &f.name, cs);
                        emit::punct(a, ',', Spacing::Alone, cs);
                        emit_type_fn(
                            m_alias,
                            "reg_output",
                            &f.ty,
                            Some("__artemis_registry"),
                            false,
                            a,
                        );
                    });
                    continue;
                }
                m_alias.emit(items, cs);
                emit::colon2(items, cs);
                emit::ident(items, "ast_field", cs);
                emit::group(items, Delimiter::Parenthesis, cs, |a| {
                    emit::str_lit(a, &f.name, cs);
                    emit::punct(a, ',', Spacing::Alone, cs);
                    if f.args.is_empty() {
                        emit::path(a, &["std", "vec", "Vec", "new"], cs);
                        emit::group(a, Delimiter::Parenthesis, cs, |_| {});
                    } else {
                        emit::path(a, &["std", "vec"], cs);
                        emit::punct(a, '!', Spacing::Alone, cs);
                        emit::group(a, Delimiter::Bracket, cs, |args_vec| {
                            for (j, arg) in f.args.iter().enumerate() {
                                if j > 0 {
                                    emit::punct(args_vec, ',', Spacing::Alone, cs);
                                }
                                if arg.desc.is_none()
                                    && arg.default.is_none()
                                    && arg.directives.items.is_empty()
                                {
                                    m_alias.emit(args_vec, cs);
                                    emit::colon2(args_vec, cs);
                                    emit::ident(args_vec, "ast_simple_input", cs);
                                    emit::group(args_vec, Delimiter::Parenthesis, cs, |aa| {
                                        emit::str_lit(aa, &arg.name, cs);
                                        emit::punct(aa, ',', Spacing::Alone, cs);
                                        emit_type_fn(
                                            m_alias,
                                            "reg_input",
                                            &arg.ty,
                                            Some("__artemis_registry"),
                                            false,
                                            aa,
                                        );
                                    });
                                } else {
                                    m_alias.emit(args_vec, cs);
                                    emit::colon2(args_vec, cs);
                                    emit::ident(args_vec, "ast_input_value", cs);
                                    emit::group(args_vec, Delimiter::Parenthesis, cs, |aa| {
                                        emit::str_lit(aa, &arg.name, cs);
                                        emit::punct(aa, ',', Spacing::Alone, cs);
                                        emit_type_fn(
                                            m_alias,
                                            "reg_input",
                                            &arg.ty,
                                            Some("__artemis_registry"),
                                            false,
                                            aa,
                                        );
                                        emit::punct(aa, ',', Spacing::Alone, cs);
                                        emit_opt_str(arg.desc.as_deref(), aa);
                                        emit::punct(aa, ',', Spacing::Alone, cs);
                                        ArgDefault::emit_opt_ast(
                                            arg.default.as_ref(),
                                            m_alias,
                                            server,
                                            aa,
                                        );
                                        emit::punct(aa, ',', Spacing::Alone, cs);
                                        arg.directives.emit_ast_vec(m_alias, aa);
                                    });
                                }
                            }
                        });
                    }
                    emit::punct(a, ',', Spacing::Alone, cs);
                    emit_type_fn(
                        m_alias,
                        "reg_output",
                        &f.ty,
                        Some("__artemis_registry"),
                        false,
                        a,
                    );
                    emit::punct(a, ',', Spacing::Alone, cs);
                    emit_opt_str(f.desc.as_deref(), a);
                    emit::punct(a, ',', Spacing::Alone, cs);
                    f.directives.emit_ast_vec(m_alias, a);
                });
            }
        });
    });

    let mut fed_imports: Vec<&'static str> = Vec::new();
    directives.collect_fed_imports(&mut fed_imports);
    for f in &iface_fields {
        f.directives.collect_fed_imports(&mut fed_imports);
        for a in &f.args {
            a.directives.collect_fed_imports(&mut fed_imports);
        }
    }
    let fed_imports_expr = lazy(|out| emit_static_str_slice(&fed_imports, out));
    let container_desc_expr = lazy(|out| emit_opt_str(container_desc.as_deref(), out));
    let container_dir_expr = lazy(|out| directives.emit_ast_vec(m_alias, out));
    let implements_expr = lazy(|out| emit_str_slice(&implements, out));

    quote! {
        #[automatically_derived]
        #[allow(deprecated)]
        impl #impl_generics #server::IntoValue for #ident #ty_generics #where_clause {
            fn into_value(self) -> #server::Value {
                #into_value_body
            }
        }

        impl #impl_generics #cf::GraphQLType for #ident #ty_generics #where_clause {
            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#gql_name)
            }

            fn register(__artemis_registry: &mut #cf::TypeRegistry) {
                if !__artemis_registry.begin_type(#gql_name) {
                    return;
                }
                #alias_stmt
                let __artemis_fields = #fields_expr;
                __artemis_registry.__register_interface(
                    #gql_name,
                    #container_desc_expr,
                    #implements_expr,
                    #container_dir_expr,
                    __artemis_fields,
                    #fed_imports_expr,
                );
                #register_members
            }
        }

        impl #impl_generics #cf::OutputType for #ident #ty_generics #where_clause {}
    }
}
