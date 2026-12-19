//! Lightweight `syn` AST types for functions and `impl` blocks that keep
//! function/method bodies as raw `{ ... }` [`Group`]s without parsing them.

use proc_macro2::{Delimiter, Group, TokenStream, TokenTree};
use quote::{ToTokens, TokenStreamExt};
use syn::parse::{Parse, ParseStream};
use syn::{Attribute, Generics, ImplItem, Path, Signature, Token, Type, Visibility};

use crate::emit;

/// Grab a `{ ... }` block as an unparsed `proc_macro2::Group` so the macro
/// never parses or re-tokenizes function bodies it only emits verbatim.
pub(crate) fn parse_braced_group(input: ParseStream<'_>) -> syn::Result<Group> {
    if !input.peek(syn::token::Brace) {
        return Err(input.error("expected `{`"));
    }
    input.step(|cursor| match cursor.token_tree() {
        Some((TokenTree::Group(g), rest)) if g.delimiter() == Delimiter::Brace => Ok((g, rest)),
        _ => Err(cursor.error("expected `{`")),
    })
}

/// Lightweight `ItemFn` that keeps the function body as a raw `{ ... }` group.
pub(super) struct RawItemFn {
    pub(super) attrs: Vec<Attribute>,
    pub(super) vis: Visibility,
    pub(super) sig: Signature,
    pub(super) body: Group,
    pub(super) add_allow_lint: bool,
}

impl Parse for RawItemFn {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let attrs = input.call(Attribute::parse_outer)?;
        let vis: Visibility = input.parse()?;
        let sig: Signature = input.parse()?;
        let body = parse_braced_group(input)?;
        Ok(Self {
            attrs,
            vis,
            sig,
            body,
            add_allow_lint: false,
        })
    }
}

impl ToTokens for RawItemFn {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        for attr in &self.attrs {
            attr.to_tokens(tokens);
        }
        if self.add_allow_lint {
            emit::allow_needless_pass_by_value(tokens);
        }
        self.vis.to_tokens(tokens);
        self.sig.to_tokens(tokens);
        tokens.append(TokenTree::Group(self.body.clone()));
    }
}

/// A method inside an impl block whose body is kept unparsed.
pub(crate) struct RawImplFn {
    pub(crate) attrs: Vec<Attribute>,
    pub(crate) vis: Visibility,
    pub(crate) defaultness: Option<Token![default]>,
    pub(crate) sig: Signature,
    pub(crate) body: Group,
    pub(crate) add_allow_lint: bool,
}

impl RawImplFn {
    fn to_tokens_with_allow(&self, tokens: &mut TokenStream, allow_group: Option<&Group>) {
        for attr in &self.attrs {
            attr.to_tokens(tokens);
        }
        if self.add_allow_lint {
            if let Some(group) = allow_group {
                emit::emit_allow_needless_pass_by_value(tokens, group);
            } else {
                emit::allow_needless_pass_by_value(tokens);
            }
        }
        self.vis.to_tokens(tokens);
        self.defaultness.to_tokens(tokens);
        self.sig.to_tokens(tokens);
        tokens.append(TokenTree::Group(self.body.clone()));
    }
}

impl ToTokens for RawImplFn {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        self.to_tokens_with_allow(tokens, None);
    }
}

// Nearly every item in a `#[resolvers]` or `#[object]` block is a method;
// keeping `Fn` inline avoids a Box allocation per method while still boxing
// the rare `Other` case.
#[allow(clippy::large_enum_variant)]
pub(crate) enum RawImplItem {
    Fn(RawImplFn),
    Other(Box<ImplItem>),
}

impl RawImplItem {
    fn to_tokens_with_allow(&self, tokens: &mut TokenStream, allow_group: Option<&Group>) {
        match self {
            Self::Fn(f) => f.to_tokens_with_allow(tokens, allow_group),
            Self::Other(item) => item.to_tokens(tokens),
        }
    }
}

impl ToTokens for RawImplItem {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        self.to_tokens_with_allow(tokens, None);
    }
}

/// Peek via `syn::buffer::Cursor` (without forking or cloning attribute
/// groups) whether the next item in an `impl` block is a method
/// (`[attrs] [vis] [default] [const] [async] [unsafe] [extern ...] fn`).
pub(crate) fn peek_impl_fn(input: ParseStream<'_>) -> bool {
    let mut c = input.cursor();
    while let Some((p, rest)) = c.punct() {
        if p.as_char() != '#' {
            break;
        }
        let Some((_, _, after)) = rest.group(Delimiter::Bracket) else {
            return false;
        };
        c = after;
    }
    let Some((mut id, mut rest)) = c.ident() else {
        return false;
    };
    if id == "pub" {
        c = rest;
        if let Some((_, _, after)) = c.group(Delimiter::Parenthesis) {
            c = after;
        }
        let Some((next_id, next_rest)) = c.ident() else {
            return false;
        };
        id = next_id;
        rest = next_rest;
    }
    for kw in ["default", "const", "async", "unsafe"] {
        if id == kw {
            c = rest;
            let Some((next_id, next_rest)) = c.ident() else {
                return false;
            };
            id = next_id;
            rest = next_rest;
        }
    }
    if id == "extern" {
        c = rest;
        if let Some((_, after_lit)) = c.literal() {
            c = after_lit;
        }
        let Some((next_id, _)) = c.ident() else {
            return false;
        };
        return next_id == "fn";
    }
    id == "fn"
}

/// Lightweight `ItemImpl` that keeps every method body as a raw `{ ... }` group.
pub(crate) struct RawItemImpl {
    pub(crate) attrs: Vec<Attribute>,
    pub(crate) defaultness: Option<Token![default]>,
    pub(crate) unsafety: Option<Token![unsafe]>,
    pub(crate) impl_token: Token![impl],
    pub(crate) generics: Generics,
    pub(crate) trait_: Option<(Option<Token![!]>, Path, Token![for])>,
    pub(crate) self_ty: Box<Type>,
    pub(crate) brace_token: syn::token::Brace,
    pub(crate) inner_attrs: Vec<Attribute>,
    pub(crate) items: Vec<RawImplItem>,
}

impl Parse for RawItemImpl {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let attrs = input.call(Attribute::parse_outer)?;
        let defaultness: Option<Token![default]> = input.parse()?;
        let unsafety: Option<Token![unsafe]> = input.parse()?;
        let impl_token: Token![impl] = input.parse()?;
        let mut generics: Generics = input.parse()?;
        let polarity = if input.peek(Token![!]) && !input.peek2(syn::token::Brace) {
            Some(input.parse::<Token![!]>()?)
        } else {
            None
        };
        let mut first_ty: Type = input.parse()?;
        let trait_ = if input.peek(Token![for]) {
            let for_token: Token![for] = input.parse()?;
            let Type::Path(tp) = first_ty else {
                return Err(syn::Error::new_spanned(first_ty, "expected trait path"));
            };
            if tp.qself.is_some() {
                return Err(syn::Error::new_spanned(tp, "expected trait path"));
            }
            first_ty = input.parse()?;
            Some((polarity, tp.path, for_token))
        } else {
            if let Some(bang) = polarity {
                return Err(syn::Error::new_spanned(bang, "expected `for` after `!`"));
            }
            None
        };
        generics.where_clause = input.parse()?;
        let content;
        let brace_token = syn::braced!(content in input);
        let inner_attrs = content.call(Attribute::parse_inner)?;
        let mut items = Vec::new();
        while !content.is_empty() {
            if peek_impl_fn(&content) {
                let fn_attrs = content.call(Attribute::parse_outer)?;
                let vis: Visibility = content.parse()?;
                let fn_default: Option<Token![default]> = content.parse()?;
                let sig: Signature = content.parse()?;
                let body = parse_braced_group(&content)?;
                items.push(RawImplItem::Fn(RawImplFn {
                    attrs: fn_attrs,
                    vis,
                    defaultness: fn_default,
                    sig,
                    body,
                    add_allow_lint: false,
                }));
            } else {
                items.push(RawImplItem::Other(Box::new(content.parse()?)));
            }
        }
        Ok(Self {
            attrs,
            defaultness,
            unsafety,
            impl_token,
            generics,
            trait_,
            self_ty: Box::new(first_ty),
            brace_token,
            inner_attrs,
            items,
        })
    }
}

impl ToTokens for RawItemImpl {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        for attr in &self.attrs {
            attr.to_tokens(tokens);
        }
        self.defaultness.to_tokens(tokens);
        self.unsafety.to_tokens(tokens);
        self.impl_token.to_tokens(tokens);
        self.generics.to_tokens(tokens);
        if let Some((polarity, path, for_token)) = &self.trait_ {
            polarity.to_tokens(tokens);
            path.to_tokens(tokens);
            for_token.to_tokens(tokens);
        }
        self.self_ty.to_tokens(tokens);
        self.generics.where_clause.to_tokens(tokens);
        let allow_group = self
            .items
            .iter()
            .any(|it| matches!(it, RawImplItem::Fn(f) if f.add_allow_lint))
            .then(emit::allow_needless_pass_by_value_group);
        self.brace_token.surround(tokens, |tokens| {
            for attr in &self.inner_attrs {
                attr.to_tokens(tokens);
            }
            for item in &self.items {
                item.to_tokens_with_allow(tokens, allow_group.as_ref());
            }
        });
    }
}
