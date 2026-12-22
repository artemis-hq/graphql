//! Compatibility of Rust types with SDL types:
//! - token-level checks (`output`, `output_ast`, `input`) for nullability
//!   (`Option`), list-ness (`Vec`), and built-in primitive scalar kinds;
//! - zero-cost `const _: ()` assertion emitters (`emit_output_assert`,
//!   `emit_input_assert`, `emit_stream_output_assert`, `emit_named_output_assert`,
//!   `emit_union_member_assert`, `emit_interface_member_assert`) so rustc verifies
//!   user-defined Rust types, custom scalars, and input/output direction via
//!   `artemis_server::schema::{GraphQLType, SdlOutput, SdlInput, SdlStreamOutput}`.

use std::borrow::Cow;

use artemis_parser as ast;
use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::ToTokens;
use syn::spanned::Spanned;
use syn::{GenericArgument, Lifetime, PathArguments, Type, TypeParamBound};

use crate::emit::{self, CratePath};
use crate::sdl::{Kind, SchemaIndex, TypeRef};
use crate::types::{ScalarKind, Shape};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Direction {
    Output,
    Input,
}

/// Whether a resolver returning a Rust value of `shape` can serve a field
/// of type `ty`. The error completes "… but …".
pub(crate) fn output(index: &SchemaIndex, ty: &TypeRef, shape: &Shape) -> Result<(), String> {
    output_ast(index, ty.as_ast(), shape)
}

/// Same as [`output`] over a borrowed `artemis_parser::Type` (for list items).
pub(crate) fn output_ast(index: &SchemaIndex, ty: &ast::Type, shape: &Shape) -> Result<(), String> {
    match (ty.is_non_null(), shape) {
        (_, Shape::Any | Shape::Unknown) => Ok(()),
        (true, Shape::Option(_)) => Err(format!(
            "the field is non-null (`{ty}`) and the Rust type is an `Option`: return the \
             value itself, or make the field nullable in the SDL",
        )),
        (false, Shape::Option(inner)) => base(index, ty.as_nullable(), inner, Direction::Output),
        _ => base(index, ty.as_nullable(), shape, Direction::Output),
    }
}

/// Whether a Rust parameter of `shape` can receive an argument (or input
/// field) of type `ty`; `has_default` allows a non-`Option` Rust type for
/// a nullable argument with a default value.
pub(crate) fn input(
    index: &SchemaIndex,
    ty: &TypeRef,
    shape: &Shape,
    has_default: bool,
) -> Result<(), String> {
    input_ast(index, ty.as_ast(), shape, has_default)
}

fn input_ast(
    index: &SchemaIndex,
    ty: &ast::Type,
    shape: &Shape,
    has_default: bool,
) -> Result<(), String> {
    match (ty.is_non_null() || has_default, shape) {
        (_, Shape::Any | Shape::Unknown) => Ok(()),
        // An `Option` for a non-null argument is pointless but harmless.
        (_, Shape::Option(s)) => base(index, ty.as_nullable(), s, Direction::Input),
        (true, _) => base(index, ty.as_nullable(), shape, Direction::Input),
        (false, _) => Err(format!(
            "it is nullable (`{ty}`), so the Rust type must be an `Option` (or the SDL type \
             non-null, or given a default value)",
        )),
    }
}

/// `ty` without its top-level `!`, against `shape` without its top-level
/// `Option`.
fn base(
    index: &SchemaIndex,
    ty: ast::NullableType<'_>,
    shape: &Shape,
    dir: Direction,
) -> Result<(), String> {
    match (ty, shape) {
        (_, Shape::Any | Shape::Unknown) | (ast::NullableType::Named(_), Shape::Option(_)) => {
            Ok(())
        }
        (ast::NullableType::List(item), Shape::List(s)) => match dir {
            Direction::Output => output_ast(index, item, s),
            Direction::Input => input_ast(index, item, s, false),
        }
        .map_err(|e| format!("list item: {e}")),
        (ast::NullableType::List(_), _) => Err(format!(
            "the SDL type `{ty}` is a list and the Rust type is not a `Vec`"
        )),
        (ast::NullableType::Named(_), Shape::List(_)) => Err(format!(
            "the SDL type `{ty}` is not a list and the Rust type is a `Vec`"
        )),
        (ast::NullableType::Named(name), Shape::Scalar(kind)) => {
            scalar(index, name.as_str(), *kind, dir)
        }
    }
}

fn scalar(index: &SchemaIndex, name: &str, kind: ScalarKind, dir: Direction) -> Result<(), String> {
    use ScalarKind as K;
    let Some(info) = index.get(name) else {
        return Ok(());
    };
    let ok = match info.kind {
        Kind::Scalar => match (name, dir) {
            ("Int", _) => kind == K::Int,
            ("Float", Direction::Output) => matches!(kind, K::Float | K::Int),
            ("Float", Direction::Input) => kind == K::Float,
            ("String", _) => kind == K::String,
            ("Boolean", _) => kind == K::Boolean,
            ("ID", Direction::Input) => matches!(kind, K::Id | K::String),
            ("ID", Direction::Output) => matches!(kind, K::Id | K::String | K::Int),
            // A custom scalar's representation is up to its implementation.
            _ => true,
        },
        Kind::Enum => kind == K::String,
        Kind::Object | Kind::Interface | Kind::Union | Kind::InputObject => false,
    };
    if ok {
        return Ok(());
    }
    let expected = match (info.kind, name) {
        (Kind::Scalar, "Int") => "`i32`, `i64`, `u32`, `u64`, or `usize`",
        (Kind::Scalar, "Float") if dir == Direction::Output => "`f64` (or an integer)",
        (Kind::Scalar, "Float") => "`f64`",
        (Kind::Scalar, "Boolean") => "`bool`",
        (Kind::Scalar, "ID") if dir == Direction::Output => "`Id`, `String`, or an integer",
        (Kind::Scalar, "ID") => "`Id` or `String`",
        (Kind::Scalar, "String") => "`String`",
        (Kind::Enum, _) => "a type deriving `Enum` (or `String`)",
        (Kind::InputObject, _) => "a type deriving `InputObject` (or `Value`)",
        _ => "a type deriving `SimpleObject` (or `Value`)",
    };
    Err(format!(
        "`{name}` is {} and the Rust type is {}; use {expected}",
        if SchemaIndex::is_builtin_scalar(name) {
            "a built-in scalar".to_owned()
        } else {
            info.kind.describe().to_owned()
        },
        kind.describe()
    ))
}

// ---------------------------------------------------------------------------
// Compile-time `const _: ()` assertions for user-defined types & scalars
// ---------------------------------------------------------------------------

fn sdl_kind_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Scalar => "Scalar",
        Kind::Enum => "Enum",
        Kind::Object => "Object",
        Kind::Interface => "Interface",
        Kind::Union => "Union",
        Kind::InputObject => "InputObject",
    }
}

/// Whether `ty` can appear as a turbofish type argument in a `const _: ()`
/// assertion (i.e. contains no `impl Trait`, `_`, or `!`).
fn is_assertable_type(ty: &Type) -> bool {
    match ty {
        Type::ImplTrait(_) | Type::Infer(_) | Type::Never(_) => false,
        Type::Reference(r) => is_assertable_type(&r.elem),
        Type::Paren(p) => is_assertable_type(&p.elem),
        Type::Group(g) => is_assertable_type(&g.elem),
        Type::Slice(s) => is_assertable_type(&s.elem),
        Type::Array(a) => is_assertable_type(&a.elem),
        Type::Tuple(t) => t.elems.iter().all(is_assertable_type),
        Type::Path(p) => p.path.segments.iter().all(|seg| match &seg.arguments {
            PathArguments::AngleBracketed(a) => a.args.iter().all(|arg| match arg {
                GenericArgument::Type(t) => is_assertable_type(t),
                GenericArgument::AssocType(a) => is_assertable_type(&a.ty),
                _ => true,
            }),
            _ => true,
        }),
        _ => true,
    }
}

/// Whether `ty` contains any reference or generic lifetime parameter.
fn has_lifetime(ty: &Type) -> bool {
    match ty {
        Type::Reference(_) => true,
        Type::Paren(p) => has_lifetime(&p.elem),
        Type::Group(g) => has_lifetime(&g.elem),
        Type::Slice(s) => has_lifetime(&s.elem),
        Type::Array(a) => has_lifetime(&a.elem),
        Type::Tuple(t) => t.elems.iter().any(has_lifetime),
        Type::TraitObject(o) => o.bounds.iter().any(|b| match b {
            TypeParamBound::Lifetime(_) => true,
            TypeParamBound::Trait(t) => path_has_lifetime(&t.path),
            _ => false,
        }),
        Type::Path(p) => {
            p.qself.as_ref().is_some_and(|q| has_lifetime(&q.ty)) || path_has_lifetime(&p.path)
        }
        _ => false,
    }
}

fn path_has_lifetime(path: &syn::Path) -> bool {
    path.segments.iter().any(|seg| {
        if let PathArguments::AngleBracketed(args) = &seg.arguments {
            args.args.iter().any(|arg| match arg {
                GenericArgument::Lifetime(_) => true,
                GenericArgument::Type(t) => has_lifetime(t),
                GenericArgument::AssocType(a) => has_lifetime(&a.ty),
                _ => false,
            })
        } else {
            false
        }
    })
}

/// Borrow `ty` unchanged when it contains no lifetimes; otherwise clone it
/// with every elided or named lifetime replaced by `'static`, so types such
/// as `&str` or `Cow<'_, str>` are valid inside `const _: ()`.
fn erase_lifetimes(ty: &Type) -> Cow<'_, Type> {
    if !has_lifetime(ty) {
        return Cow::Borrowed(ty);
    }
    let mut owned = ty.clone();
    erase_lifetimes_in_place(&mut owned);
    Cow::Owned(owned)
}

fn static_lifetime(span: Span) -> Lifetime {
    Lifetime::new("'static", span)
}

fn erase_lifetimes_in_place(ty: &mut Type) {
    match ty {
        Type::Reference(r) => {
            let span = r.lifetime.as_ref().map_or(r.and_token.span, Lifetime::span);
            r.lifetime = Some(static_lifetime(span));
            erase_lifetimes_in_place(&mut r.elem);
        }
        Type::Paren(p) => erase_lifetimes_in_place(&mut p.elem),
        Type::Group(g) => erase_lifetimes_in_place(&mut g.elem),
        Type::Slice(s) => erase_lifetimes_in_place(&mut s.elem),
        Type::Array(a) => erase_lifetimes_in_place(&mut a.elem),
        Type::Tuple(t) => {
            for elem in &mut t.elems {
                erase_lifetimes_in_place(elem);
            }
        }
        Type::TraitObject(o) => {
            for bound in &mut o.bounds {
                match bound {
                    TypeParamBound::Lifetime(lt) => *lt = static_lifetime(lt.span()),
                    TypeParamBound::Trait(t) => erase_lifetimes_in_path(&mut t.path),
                    _ => {}
                }
            }
        }
        Type::Path(p) => {
            if let Some(qself) = &mut p.qself {
                erase_lifetimes_in_place(&mut qself.ty);
            }
            erase_lifetimes_in_path(&mut p.path);
        }
        _ => {}
    }
}

fn erase_lifetimes_in_path(path: &mut syn::Path) {
    for seg in &mut path.segments {
        if let PathArguments::AngleBracketed(args) = &mut seg.arguments {
            for arg in &mut args.args {
                match arg {
                    GenericArgument::Lifetime(lt) => *lt = static_lifetime(lt.span()),
                    GenericArgument::Type(t) => erase_lifetimes_in_place(t),
                    GenericArgument::AssocType(a) => erase_lifetimes_in_place(&mut a.ty),
                    _ => {}
                }
            }
        }
    }
}

fn allowed_concrete_for<'a>(
    index: &'a SchemaIndex,
    name: &str,
    info: &'a crate::sdl::TypeInfo,
) -> Vec<&'a str> {
    match info.kind {
        Kind::Union => info
            .members
            .iter()
            .map(artemis_parser::CompactStr::as_str)
            .collect(),
        Kind::Interface => index.interface_subtypes(name),
        _ => Vec::new(),
    }
}

/// Emit `const _: () = #krate::schema::#fn_name::<#ty>(...);` directly into
/// `out` with every emitted token carrying `span` so both trait-bound errors
/// and const-eval panics underline the offending Rust type directly.
fn emit_schema_const_call(
    krate: CratePath<'_>,
    fn_name: &str,
    ty: &Type,
    span: Span,
    out: &mut TokenStream,
    emit_args: impl FnOnce(&mut TokenStream),
) {
    emit::ident(out, "const", span);
    emit::ident(out, "_", span);
    emit::punct(out, ':', Spacing::Alone, span);
    emit::group(out, Delimiter::Parenthesis, span, |_| {});
    emit::punct(out, '=', Spacing::Alone, span);
    krate.emit(out, span);
    emit::colon2(out, span);
    emit::ident(out, "schema", span);
    emit::colon2(out, span);
    emit::ident(out, fn_name, span);
    emit::colon2(out, span);
    emit::punct(out, '<', Spacing::Alone, span);
    ty.to_tokens(out);
    emit::punct(out, '>', Spacing::Alone, span);
    emit::group(out, Delimiter::Parenthesis, span, emit_args);
    emit::punct(out, ';', Spacing::Alone, span);
}

fn emit_sdl_kind(krate: CratePath<'_>, kind: Kind, span: Span, out: &mut TokenStream) {
    krate.emit(out, span);
    emit::colon2(out, span);
    emit::ident(out, "schema", span);
    emit::colon2(out, span);
    emit::ident(out, "SdlTypeKind", span);
    emit::colon2(out, span);
    emit::ident(out, sdl_kind_name(kind), span);
}

fn emit_str_slice(items: &[&str], span: Span, out: &mut TokenStream) {
    emit::punct(out, '&', Spacing::Alone, span);
    emit::group(out, Delimiter::Bracket, span, |g| {
        for (i, item) in items.iter().enumerate() {
            if i > 0 {
                emit::punct(g, ',', Spacing::Alone, span);
            }
            emit::str_lit(g, item, span);
        }
    });
}

/// Emit a compile-time `const _: ()` assertion that output type `rust_ty`
/// matches the named GraphQL type of `sdl_ty`.
pub(crate) fn emit_output_assert(
    krate: CratePath<'_>,
    index: &SchemaIndex,
    sdl_ty: &ast::Type,
    rust_ty: &Type,
    coord: &str,
    out: &mut TokenStream,
) {
    emit_named_output_assert(
        krate,
        index,
        sdl_ty.type_name().as_str(),
        rust_ty,
        coord,
        out,
    );
}

/// Emit a compile-time `const _: ()` assertion that output type `rust_ty`
/// matches the named GraphQL type `sdl_type_name`.
pub(crate) fn emit_named_output_assert(
    krate: CratePath<'_>,
    index: &SchemaIndex,
    sdl_type_name: &str,
    rust_ty: &Type,
    coord: &str,
    out: &mut TokenStream,
) {
    if !is_assertable_type(rust_ty) {
        return;
    }
    let Some(info) = index.get(sdl_type_name) else {
        return;
    };
    let span = rust_ty.span();
    let clean_ty = erase_lifetimes(rust_ty);
    let allowed = allowed_concrete_for(index, sdl_type_name, info);
    emit_schema_const_call(krate, "assert_sdl_output", &clean_ty, span, out, |a| {
        emit::str_lit(a, coord, span);
        emit::punct(a, ',', Spacing::Alone, span);
        emit::str_lit(a, sdl_type_name, span);
        emit::punct(a, ',', Spacing::Alone, span);
        emit_sdl_kind(krate, info.kind, span, a);
        emit::punct(a, ',', Spacing::Alone, span);
        emit_str_slice(&allowed, span, a);
    });
}

/// Emit a compile-time `const _: ()` assertion that input type `rust_ty`
/// matches the named GraphQL type of `sdl_ty`.
pub(crate) fn emit_input_assert(
    krate: CratePath<'_>,
    index: &SchemaIndex,
    sdl_ty: &ast::Type,
    rust_ty: &Type,
    coord: &str,
    out: &mut TokenStream,
) {
    if !is_assertable_type(rust_ty) {
        return;
    }
    let sdl_type_name = sdl_ty.type_name().as_str();
    let Some(info) = index.get(sdl_type_name) else {
        return;
    };
    let span = rust_ty.span();
    let clean_ty = erase_lifetimes(rust_ty);
    emit_schema_const_call(krate, "assert_sdl_input", &clean_ty, span, out, |a| {
        emit::str_lit(a, coord, span);
        emit::punct(a, ',', Spacing::Alone, span);
        emit::str_lit(a, sdl_type_name, span);
        emit::punct(a, ',', Spacing::Alone, span);
        emit_sdl_kind(krate, info.kind, span, a);
    });
}

/// Emit a compile-time `const _: ()` assertion that concrete stream type
/// `stream_ty`'s items match the named GraphQL type of `sdl_ty`.
pub(crate) fn emit_stream_output_assert(
    krate: CratePath<'_>,
    index: &SchemaIndex,
    sdl_ty: &ast::Type,
    stream_ty: &Type,
    coord: &str,
    out: &mut TokenStream,
) {
    if !is_assertable_type(stream_ty) {
        return;
    }
    let sdl_type_name = sdl_ty.type_name().as_str();
    let Some(info) = index.get(sdl_type_name) else {
        return;
    };
    let span = stream_ty.span();
    let clean_ty = erase_lifetimes(stream_ty);
    let allowed = allowed_concrete_for(index, sdl_type_name, info);
    emit_schema_const_call(
        krate,
        "assert_sdl_stream_output",
        &clean_ty,
        span,
        out,
        |a| {
            emit::str_lit(a, coord, span);
            emit::punct(a, ',', Spacing::Alone, span);
            emit::str_lit(a, sdl_type_name, span);
            emit::punct(a, ',', Spacing::Alone, span);
            emit_sdl_kind(krate, info.kind, span, a);
            emit::punct(a, ',', Spacing::Alone, span);
            emit_str_slice(&allowed, span, a);
        },
    );
}

/// Emit a compile-time `const _: ()` assertion that a `#[derive(Union)]`
/// variant's inner type is a member of `union_name` in the SDL.
pub(crate) fn emit_union_member_assert(
    krate: CratePath<'_>,
    union_name: &str,
    members: &[&str],
    variant_name: &str,
    inner_ty: &Type,
    out: &mut TokenStream,
) {
    if !is_assertable_type(inner_ty) {
        return;
    }
    let span = inner_ty.span();
    let clean_ty = erase_lifetimes(inner_ty);
    let coord = format!("union `{union_name}` variant `{variant_name}`");
    emit_schema_const_call(
        krate,
        "assert_sdl_union_member",
        &clean_ty,
        span,
        out,
        |a| {
            emit::str_lit(a, &coord, span);
            emit::punct(a, ',', Spacing::Alone, span);
            emit::str_lit(a, union_name, span);
            emit::punct(a, ',', Spacing::Alone, span);
            emit_str_slice(members, span, a);
        },
    );
}

/// Emit a compile-time `const _: ()` assertion that a `#[derive(Interface)]`
/// variant's inner type is an object type implementing `interface_name` in the
/// SDL.
pub(crate) fn emit_interface_member_assert(
    krate: CratePath<'_>,
    interface_name: &str,
    implementors: &[&str],
    variant_name: &str,
    inner_ty: &Type,
    out: &mut TokenStream,
) {
    if !is_assertable_type(inner_ty) {
        return;
    }
    let span = inner_ty.span();
    let clean_ty = erase_lifetimes(inner_ty);
    let coord = format!("interface `{interface_name}` variant `{variant_name}`");
    emit_schema_const_call(
        krate,
        "assert_sdl_interface_member",
        &clean_ty,
        span,
        out,
        |a| {
            emit::str_lit(a, &coord, span);
            emit::punct(a, ',', Spacing::Alone, span);
            emit::str_lit(a, interface_name, span);
            emit::punct(a, ',', Spacing::Alone, span);
            emit_str_slice(implementors, span, a);
        },
    );
}

/// Whether `ts` mentions `Self` at any nesting depth.
pub(crate) fn contains_self(ts: &TokenStream) -> bool {
    use proc_macro2::TokenTree;
    for tt in ts.clone() {
        match tt {
            TokenTree::Ident(id) if id == "Self" => return true,
            TokenTree::Group(g) if contains_self(&g.stream()) => return true,
            _ => {}
        }
    }
    false
}

/// Replace every `Self` in emitted `const _: ()` assertions with `self_ty`
/// (the `#[resolvers]` impl's self type, or a derive's type): the assertions
/// are nested items, which cannot name `Self` of the enclosing impl (E0401). The substituted tokens
/// take the span of the `Self` they replace so diagnostics stay on the user's
/// type.
pub(crate) fn replace_self(ts: TokenStream, self_ty: &impl quote::ToTokens) -> TokenStream {
    use proc_macro2::{Group, TokenTree};

    fn respan(ts: TokenStream, span: Span) -> TokenStream {
        ts.into_iter()
            .map(|mut tt| {
                if let TokenTree::Group(g) = &tt {
                    let mut ng = Group::new(g.delimiter(), respan(g.stream(), span));
                    ng.set_span(span);
                    tt = TokenTree::Group(ng);
                } else {
                    tt.set_span(span);
                }
                tt
            })
            .collect()
    }

    if ts.is_empty() || !contains_self(&ts) {
        return ts;
    }

    let mut out = TokenStream::new();
    for tt in ts {
        match tt {
            TokenTree::Ident(id) if id == "Self" => {
                out.extend(respan(self_ty.to_token_stream(), id.span()));
            }
            TokenTree::Group(g) => {
                let mut ng = Group::new(g.delimiter(), replace_self(g.stream(), self_ty));
                ng.set_span(g.span());
                out.extend([TokenTree::Group(ng)]);
            }
            other => out.extend([other]),
        }
    }
    out
}
