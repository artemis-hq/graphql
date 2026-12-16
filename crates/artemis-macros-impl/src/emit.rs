//! Zero-copy token emission helpers: append tokens directly into the
//! target `TokenStream` instead of building nested throwaway `quote!`
//! streams and deep-cloning them via `ToTokens`.

use proc_macro2::{Delimiter, Group, Ident, Literal, Punct, Spacing, Span, TokenStream, TokenTree};
use quote::{ToTokens, TokenStreamExt};
use syn::Type;

/// Defer token emission into a `quote!` interpolation so tokens are
/// appended directly to the enclosing `TokenStream` without allocating an
/// intermediate one.
pub(crate) struct Lazy<F>(F);

pub(crate) fn lazy<F: Fn(&mut TokenStream)>(f: F) -> Lazy<F> {
    Lazy(f)
}

impl<F: Fn(&mut TokenStream)> ToTokens for Lazy<F> {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        (self.0)(tokens);
    }
}

/// Path to `artemis_server` (`::artemis_server`, `::artemis_code_first::__private::artemis_server`,
/// or a user-supplied `crate = ...` / `server_crate = ...`).
#[derive(Clone, Copy)]
pub(crate) enum CratePath<'a> {
    Default,
    Custom(&'a Type),
    CodeFirst(Option<&'a Type>),
    /// A local `use ... as <alias>;` bound inside a generated function body.
    Alias(&'static str),
}

impl<'a> CratePath<'a> {
    pub(crate) fn from_args(args: &'a crate::args::Args) -> Self {
        args.ty("crate").map_or(Self::Default, Self::Custom)
    }

    pub(crate) fn emit(self, out: &mut TokenStream, span: Span) {
        match self {
            Self::Default => {
                colon2(out, span);
                ident(out, "artemis_server", span);
            }
            Self::Custom(ty) => ty.to_tokens(out),
            Self::CodeFirst(cf) => {
                if let Some(ty) = cf {
                    ty.to_tokens(out);
                } else {
                    colon2(out, span);
                    ident(out, "artemis_code_first", span);
                }
                colon2(out, span);
                ident(out, "__private", span);
                colon2(out, span);
                ident(out, "artemis_server", span);
            }
            Self::Alias(name) => ident(out, name, span),
        }
    }
}

impl ToTokens for CratePath<'_> {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        self.emit(tokens, Span::call_site());
    }
}

/// Target function of a generated call (`name` or `Self::name`).
#[derive(Clone, Copy)]
pub(crate) enum Callee<'a> {
    Free(&'a Ident),
    Method(&'a Ident),
}

impl ToTokens for Callee<'_> {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        match self {
            Self::Free(id) => id.to_tokens(tokens),
            Self::Method(id) => {
                let span = Span::call_site();
                ident(tokens, "Self", span);
                colon2(tokens, span);
                id.to_tokens(tokens);
            }
        }
    }
}

#[inline]
pub(crate) fn ident(out: &mut TokenStream, s: &str, span: Span) {
    out.append(Ident::new(s, span));
}

#[inline]
pub(crate) fn punct(out: &mut TokenStream, ch: char, spacing: Spacing, span: Span) {
    let mut p = Punct::new(ch, spacing);
    p.set_span(span);
    out.append(p);
}

#[inline]
pub(crate) fn colon2(out: &mut TokenStream, span: Span) {
    punct(out, ':', Spacing::Joint, span);
    punct(out, ':', Spacing::Alone, span);
}

#[inline]
pub(crate) fn str_lit(out: &mut TokenStream, s: &str, span: Span) {
    let mut lit = Literal::string(s);
    lit.set_span(span);
    out.append(lit);
}

#[inline]
pub(crate) fn group(
    out: &mut TokenStream,
    delim: Delimiter,
    span: Span,
    f: impl FnOnce(&mut TokenStream),
) {
    let mut inner = TokenStream::new();
    f(&mut inner);
    let mut g = Group::new(delim, inner);
    g.set_span(span);
    out.append(TokenTree::Group(g));
}

#[inline]
pub(crate) fn empty_parens(out: &mut TokenStream, empty: &TokenStream, span: Span) {
    let mut g = Group::new(Delimiter::Parenthesis, empty.clone());
    g.set_span(span);
    out.append(TokenTree::Group(g));
}

/// Build the `[allow(clippy::needless_pass_by_value)]` bracket group once so
/// a `#[resolvers]` or `#[object]` block can reuse it via cheap `Group::clone`
/// across every method instead of rebuilding 3 `Ident`s and 2 `TokenStream`s
/// per method.
pub(crate) fn allow_needless_pass_by_value_group() -> Group {
    let span = Span::call_site();
    let mut g = TokenStream::new();
    ident(&mut g, "allow", span);
    group(&mut g, Delimiter::Parenthesis, span, |inner| {
        ident(inner, "clippy", span);
        colon2(inner, span);
        ident(inner, "needless_pass_by_value", span);
    });
    let mut grp = Group::new(Delimiter::Bracket, g);
    grp.set_span(span);
    grp
}

/// Emit `#[allow(clippy::needless_pass_by_value)]` reusing a prebuilt bracket group.
#[inline]
pub(crate) fn emit_allow_needless_pass_by_value(out: &mut TokenStream, group: &Group) {
    punct(out, '#', Spacing::Alone, Span::call_site());
    out.append(TokenTree::Group(group.clone()));
}

/// Emit `#[allow(clippy::needless_pass_by_value)]` directly.
pub(crate) fn allow_needless_pass_by_value(out: &mut TokenStream) {
    let group = allow_needless_pass_by_value_group();
    emit_allow_needless_pass_by_value(out, &group);
}

/// Emit a leading-`::` path from `segments` (e.g. `::core::result::Result::Ok`).
pub(crate) fn path(out: &mut TokenStream, segments: &[&str], span: Span) {
    for seg in segments {
        colon2(out, span);
        ident(out, seg, span);
    }
}
