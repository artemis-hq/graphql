//! Shared schema-metadata emission helpers used by both the unified derives
//! (`SimpleObject`, `InputObject`, `Enum`, `Scalar`) and the code-first-only
//! macros (`#[object]`, `Union`, `Interface`).

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::ToTokens;
use syn::meta::ParseNestedMeta;
use syn::spanned::Spanned;
use syn::{Attribute, Expr, Lit, LitBool, LitStr, Meta, Type};

use crate::diag::Errors;
use crate::emit::{self, CratePath};
use crate::names::RenameRule;

/// Explicit 3-state slot for a single-occurrence macro attribute whose value
/// can fail validation (`Unset | Valid(T) | Invalid`).
///
/// Distinguishing `Invalid` from `Unset` prevents:
/// - falling back to a crate/default source after an invalid explicit value
///   (e.g., `#[graphql(schema = 123)]` falling back to `[package.metadata.artemis]`),
/// - missing duplicate-key errors after an invalid first occurrence, and
/// - emitting spurious "required attribute missing" errors after an invalid value.
#[derive(Debug, Default)]
pub(crate) enum AttrSlot<T> {
    #[default]
    Unset,
    Valid(T),
    Invalid,
}

/// Parsed outcome for one occurrence of a single-valued attribute.
pub(crate) enum AttrEvent<T> {
    Valid(T),
    Invalid,
}

/// Outcome of applying an [`AttrEvent`] to an [`AttrSlot`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum AttrTransition {
    /// First occurrence accepted (`Unset -> Valid`).
    Accepted,
    /// First occurrence failed validation (`Unset -> Invalid`).
    Rejected,
    /// Attribute was already specified (`Valid` or `Invalid`).
    Duplicate,
}

impl<T> AttrSlot<T> {
    /// Pure transition function over `(AttrSlot, AttrEvent)`.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) fn transition(self, event: AttrEvent<T>) -> (Self, AttrTransition) {
        match self {
            Self::Unset => match event {
                AttrEvent::Valid(v) => (Self::Valid(v), AttrTransition::Accepted),
                AttrEvent::Invalid => (Self::Invalid, AttrTransition::Rejected),
            },
            Self::Valid(prev) => match event {
                AttrEvent::Valid(_) | AttrEvent::Invalid => {
                    (Self::Valid(prev), AttrTransition::Duplicate)
                }
            },
            Self::Invalid => match event {
                AttrEvent::Valid(_) | AttrEvent::Invalid => {
                    (Self::Invalid, AttrTransition::Duplicate)
                }
            },
        }
    }

    /// Apply `event` to `self`, reporting `dup_msg` on `span` if the attribute
    /// was already specified.
    pub(crate) fn apply(
        &mut self,
        event: AttrEvent<T>,
        span: Span,
        dup_msg: &str,
        errors: &mut Errors,
    ) -> AttrTransition {
        let prev = std::mem::take(self);
        let (next, outcome) = prev.transition(event);
        *self = next;
        if matches!(outcome, AttrTransition::Duplicate) {
            errors.at(span, dup_msg);
        }
        outcome
    }

    /// Parse one `key = "..."` occurrence into the slot, converting its string
    /// with `convert` (which reports its own errors). A value that is missing,
    /// is not a string, or fails `convert` leaves the slot `Invalid`; a repeated
    /// key is reported as `dup_msg` and its value skipped.
    pub(crate) fn parse_lit(
        &mut self,
        meta: &ParseNestedMeta<'_>,
        dup_msg: &str,
        errors: &mut Errors,
        convert: impl FnOnce(LitStr, &mut Errors) -> Option<T>,
    ) {
        let event = if self.is_unset() {
            parse_lit_str_or_recover(meta, errors)
                .and_then(|lit| convert(lit, errors))
                .map_or(AttrEvent::Invalid, AttrEvent::Valid)
        } else {
            skip_meta_rest(meta);
            AttrEvent::Invalid
        };
        self.apply(event, meta.path.span(), dup_msg, errors);
    }

    #[inline]
    pub(crate) const fn is_unset(&self) -> bool {
        matches!(self, Self::Unset)
    }

    #[inline]
    pub(crate) fn take_valid(self) -> Option<T> {
        match self {
            Self::Valid(v) => Some(v),
            Self::Unset | Self::Invalid => None,
        }
    }
}

/// Target module path for schema metadata types (`DirectiveMeta`, `ObjectMeta`,
/// `GraphQLType`, `TypeRegistry`, etc.).
#[derive(Clone, Copy)]
pub(crate) enum MetaPath<'a> {
    /// `#server::schema` (used by the unified derives `SimpleObject`,
    /// `InputObject`, `Enum`, `Scalar`, which depend only on `artemis-server`).
    ServerSchema(CratePath<'a>),
    /// `#cf` (used by `artemis-code-first` macros `#[object]`, `Union`,
    /// `Interface`, which re-export `artemis_server::schema::*`).
    CodeFirst(Option<&'a Type>),
}

impl MetaPath<'_> {
    pub(crate) fn emit(self, out: &mut TokenStream, span: Span) {
        match self {
            Self::ServerSchema(server) => {
                server.emit(out, span);
                emit::colon2(out, span);
                emit::ident(out, "schema", span);
            }
            Self::CodeFirst(cf) => {
                if let Some(ty) = cf {
                    ty.to_tokens(out);
                } else {
                    emit::colon2(out, span);
                    emit::ident(out, "artemis_code_first", span);
                }
            }
        }
    }
}

impl ToTokens for MetaPath<'_> {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        self.emit(tokens, Span::call_site());
    }
}

/// Which directives are valid at a given GraphQL schema site.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct DirectiveMask(u16);

impl DirectiveMask {
    const DEPRECATION: u16 = 1 << 0;
    const KEY: u16 = 1 << 1;
    const SHAREABLE: u16 = 1 << 2;
    const EXTERNAL: u16 = 1 << 3;
    const REQUIRES: u16 = 1 << 4;
    const PROVIDES: u16 = 1 << 5;
    const OVERRIDE_FROM: u16 = 1 << 6;
    const INACCESSIBLE: u16 = 1 << 7;
    const TAG: u16 = 1 << 8;
    const INTERFACE_OBJECT: u16 = 1 << 9;
    const ONE_OF: u16 = 1 << 10;
    const SPECIFIED_BY: u16 = 1 << 11;
    const RAW: u16 = 1 << 12;

    const COMMON: u16 = Self::INACCESSIBLE | Self::TAG | Self::RAW;

    pub(crate) const OBJECT: Self =
        Self(Self::COMMON | Self::KEY | Self::SHAREABLE | Self::INTERFACE_OBJECT);

    pub(crate) const FIELD: Self = Self(
        Self::COMMON
            | Self::DEPRECATION
            | Self::SHAREABLE
            | Self::EXTERNAL
            | Self::REQUIRES
            | Self::PROVIDES
            | Self::OVERRIDE_FROM,
    );

    pub(crate) const INPUT_OBJECT: Self = Self(Self::COMMON | Self::ONE_OF);

    pub(crate) const INPUT_VALUE: Self = Self(Self::COMMON | Self::DEPRECATION);

    pub(crate) const ENUM: Self = Self(Self::COMMON);

    pub(crate) const ENUM_VALUE: Self = Self(Self::COMMON | Self::DEPRECATION);

    pub(crate) const SCALAR: Self = Self(Self::COMMON | Self::SPECIFIED_BY);

    pub(crate) const SUBSCRIPTION: Self = Self(Self::COMMON);

    pub(crate) const UNION: Self = Self(Self::COMMON);

    pub(crate) const INTERFACE: Self = Self(Self::COMMON | Self::KEY);

    #[inline]
    const fn has(self, bit: u16) -> bool {
        (self.0 & bit) != 0
    }

    /// Whether this mask permits a parsed [`Directive`].
    pub(crate) const fn allows(self, d: &Directive) -> bool {
        let bit = match d {
            Directive::Deprecated(_) => Self::DEPRECATION,
            Directive::Key { .. } => Self::KEY,
            Directive::Shareable => Self::SHAREABLE,
            Directive::External => Self::EXTERNAL,
            Directive::Requires(_) => Self::REQUIRES,
            Directive::Provides(_) => Self::PROVIDES,
            Directive::OverrideFrom { .. } => Self::OVERRIDE_FROM,
            Directive::Inaccessible => Self::INACCESSIBLE,
            Directive::Tag(_) => Self::TAG,
            Directive::InterfaceObject => Self::INTERFACE_OBJECT,
            Directive::OneOf => Self::ONE_OF,
            Directive::SpecifiedBy(_) => Self::SPECIFIED_BY,
            Directive::Raw(_) => Self::RAW,
        };
        self.has(bit)
    }
}

/// An explicit SDL default value for a GraphQL argument (`default = <expr>` or
/// `default_sdl = "..."`). The two forms are mutually exclusive.
#[derive(Clone)]
pub(crate) enum ArgDefault {
    Expr(Box<Expr>),
    Sdl(LitStr),
}

impl ArgDefault {
    /// Set `default = <expr>`, rejecting duplicates or combination with `default_sdl`.
    pub(crate) fn set_expr(slot: &mut Option<Self>, expr: Expr, span: Span) -> syn::Result<()> {
        match slot {
            None => {
                *slot = Some(Self::Expr(Box::new(expr)));
                Ok(())
            }
            Some(Self::Expr(_)) => Err(syn::Error::new(
                span,
                "`default` cannot be specified more than once",
            )),
            Some(Self::Sdl(_)) => Err(syn::Error::new(
                span,
                "`default` and `default_sdl` cannot be combined; keep one",
            )),
        }
    }

    /// Set `default_sdl = "..."`, rejecting invalid GraphQL constant values,
    /// duplicates, or combination with `default`.
    pub(crate) fn set_sdl(slot: &mut Option<Self>, lit: LitStr, span: Span) -> syn::Result<()> {
        match slot {
            None => {
                validate_const_value(&lit)?;
                *slot = Some(Self::Sdl(lit));
                Ok(())
            }
            Some(Self::Sdl(_)) => Err(syn::Error::new(
                span,
                "`default_sdl` cannot be specified more than once",
            )),
            Some(Self::Expr(_)) => Err(syn::Error::new(
                span,
                "`default` and `default_sdl` cannot be combined; keep one",
            )),
        }
    }

    /// Emit `.default_value(...)` directly into `out`.
    pub(crate) fn emit_call(
        &self,
        meta: MetaPath<'_>,
        server: CratePath<'_>,
        out: &mut TokenStream,
    ) {
        let cs = Span::call_site();
        emit::punct(out, '.', Spacing::Alone, cs);
        emit::ident(out, "default_value", cs);
        emit::group(out, Delimiter::Parenthesis, cs, |d| match self {
            Self::Sdl(sdl) => {
                meta.emit(d, cs);
                emit::colon2(d, cs);
                emit::ident(d, "parse_const_value", cs);
                emit::group(d, Delimiter::Parenthesis, cs, |s| sdl.to_tokens(s));
            }
            Self::Expr(expr) => {
                emit_default_expr_to_ast(expr, meta, server, d);
            }
        });
    }
}

/// Validate a `default_sdl = "..."` GraphQL constant value literal at macro
/// expansion time so invalid input fails to compile on the literal's span
/// instead of panicking at startup.
pub(crate) fn validate_const_value(lit: &LitStr) -> syn::Result<()> {
    let sdl = lit.value();
    if let Err(errs) = artemis_parser::parse_const_value(&sdl) {
        let detail = errs
            .first()
            .map_or("invalid constant value", |e| e.message.as_str());
        return Err(syn::Error::new(
            lit.span(),
            format!("invalid GraphQL constant value `{sdl}`: {detail}"),
        ));
    }
    Ok(())
}

/// Validate a `directive = "..."` raw SDL directive application at macro
/// expansion time so invalid input fails to compile on the literal's span
/// instead of panicking at startup.
pub(crate) fn validate_raw_directive(lit: &LitStr) -> syn::Result<()> {
    let sdl = lit.value();
    let trimmed = sdl.trim();
    let with_at = if trimmed.starts_with('@') {
        trimmed.to_owned()
    } else {
        format!("@{trimmed}")
    };
    let snippet = format!("scalar _ArtemisDirectiveHost {with_at}");
    let doc = match artemis_parser::parse_type_system(&snippet).into_result() {
        Ok(doc) => doc,
        Err(errs) => {
            let detail = errs
                .first()
                .map_or("invalid directive syntax", |e| e.message.as_str());
            return Err(syn::Error::new(
                lit.span(),
                format!("invalid GraphQL directive `{sdl}`: {detail}"),
            ));
        }
    };
    if doc.definitions.len() != 1 {
        return Err(syn::Error::new(
            lit.span(),
            format!("invalid GraphQL directive `{sdl}`: unexpected trailing definition"),
        ));
    }
    let Some(artemis_parser::Definition::Type(artemis_parser::TypeDefinition::Scalar(s))) =
        doc.definitions.first()
    else {
        return Err(syn::Error::new(
            lit.span(),
            format!("invalid GraphQL directive `{sdl}`: expected a single directive application"),
        ));
    };
    if s.directives.len() != 1 {
        return Err(syn::Error::new(
            lit.span(),
            format!(
                "invalid GraphQL directive `{sdl}`: expected exactly one directive (found {})",
                s.directives.len()
            ),
        ));
    }
    Ok(())
}

/// A parsed federation or standard directive attached to a GraphQL item.
#[derive(Clone)]
pub(crate) enum Directive {
    Deprecated(Option<String>),
    Key {
        fields: LitStr,
        resolvable: Option<bool>,
    },
    Shareable,
    External,
    Requires(LitStr),
    Provides(LitStr),
    OverrideFrom {
        from: LitStr,
        label: Option<LitStr>,
    },
    Inaccessible,
    Tag(LitStr),
    InterfaceObject,
    OneOf,
    SpecifiedBy(LitStr),
    Raw(LitStr),
}

impl Directive {
    #[allow(clippy::too_many_lines)]
    pub(crate) fn emit(&self, meta: MetaPath<'_>, out: &mut TokenStream) {
        let cs = Span::call_site();
        meta.emit(out, cs);
        emit::colon2(out, cs);
        emit::ident(out, "DirectiveMeta", cs);
        emit::colon2(out, cs);
        match self {
            Self::Deprecated(reason) => {
                emit::ident(out, "deprecated", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |a| {
                    if let Some(r) = reason {
                        emit::path(a, &["core", "option", "Option", "Some"], cs);
                        emit::group(a, Delimiter::Parenthesis, cs, |s| emit::str_lit(s, r, cs));
                    } else {
                        emit::path(a, &["core", "option", "Option"], cs);
                        emit::colon2(a, cs);
                        emit::punct(a, '<', Spacing::Alone, cs);
                        emit::punct(a, '&', Spacing::Alone, cs);
                        emit::ident(a, "str", cs);
                        emit::punct(a, '>', Spacing::Alone, cs);
                        emit::colon2(a, cs);
                        emit::ident(a, "None", cs);
                    }
                });
            }
            Self::Key { fields, resolvable } => {
                emit::ident(out, "key", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |a| {
                    fields.to_tokens(a);
                    emit::punct(a, ',', Spacing::Alone, cs);
                    match resolvable {
                        Some(b) => {
                            emit::path(a, &["core", "option", "Option", "Some"], cs);
                            emit::group(a, Delimiter::Parenthesis, cs, |s| {
                                emit::ident(s, if *b { "true" } else { "false" }, cs);
                            });
                        }
                        None => emit::path(a, &["core", "option", "Option", "None"], cs),
                    }
                });
            }
            Self::Shareable => {
                emit::ident(out, "shareable", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |_| {});
            }
            Self::External => {
                emit::ident(out, "external", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |_| {});
            }
            Self::Requires(fields) => {
                emit::ident(out, "requires", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |a| fields.to_tokens(a));
            }
            Self::Provides(fields) => {
                emit::ident(out, "provides", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |a| fields.to_tokens(a));
            }
            Self::OverrideFrom { from, label } => {
                emit::ident(out, "override_from", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |a| {
                    from.to_tokens(a);
                    emit::punct(a, ',', Spacing::Alone, cs);
                    if let Some(l) = label {
                        emit::path(a, &["core", "option", "Option", "Some"], cs);
                        emit::group(a, Delimiter::Parenthesis, cs, |s| l.to_tokens(s));
                    } else {
                        emit::path(a, &["core", "option", "Option"], cs);
                        emit::colon2(a, cs);
                        emit::punct(a, '<', Spacing::Alone, cs);
                        emit::punct(a, '&', Spacing::Alone, cs);
                        emit::ident(a, "str", cs);
                        emit::punct(a, '>', Spacing::Alone, cs);
                        emit::colon2(a, cs);
                        emit::ident(a, "None", cs);
                    }
                });
            }
            Self::Inaccessible => {
                emit::ident(out, "inaccessible", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |_| {});
            }
            Self::Tag(name) => {
                emit::ident(out, "tag", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |a| name.to_tokens(a));
            }
            Self::InterfaceObject => {
                emit::ident(out, "interface_object", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |_| {});
            }
            Self::OneOf => {
                emit::ident(out, "one_of", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |_| {});
            }
            Self::SpecifiedBy(url) => {
                emit::ident(out, "specified_by", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |a| url.to_tokens(a));
            }
            Self::Raw(raw) => {
                emit::ident(out, "parse_raw", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |a| raw.to_tokens(a));
            }
        }
    }
}

/// Collected directives from `#[graphql(...)]` and `#[deprecated]`.
#[derive(Default, Clone)]
pub(crate) struct Directives {
    pub(crate) items: Vec<Directive>,
}

impl Directives {
    fn reject_duplicate(
        &self,
        meta: &ParseNestedMeta<'_>,
        key: &str,
        pred: impl Fn(&Directive) -> bool,
    ) -> syn::Result<()> {
        if self.items.iter().any(pred) {
            return Err(meta.error(format!("`{key}` cannot be specified more than once")));
        }
        Ok(())
    }

    /// Parse a federation or standard directive meta item if recognized and
    /// allowed by `mask`. Returns `Ok(true)` if consumed, `Ok(false)` if not a
    /// directive key allowed by `mask`.
    #[allow(clippy::too_many_lines)]
    pub(crate) fn try_parse_meta_masked(
        &mut self,
        meta: &ParseNestedMeta<'_>,
        mask: DirectiveMask,
    ) -> syn::Result<bool> {
        let Some(id) = meta.path.get_ident() else {
            return Ok(false);
        };
        if mask.has(DirectiveMask::DEPRECATION) && id == "deprecation" {
            let reason = if meta.input.peek(syn::Token![=]) {
                let s: LitStr = meta.value()?.parse()?;
                Some(s.value())
            } else {
                None
            };
            if self.has_deprecation() {
                return Err(meta.error("`deprecation` cannot be specified more than once"));
            }
            self.items.push(Directive::Deprecated(reason));
            Ok(true)
        } else if mask.has(DirectiveMask::KEY) && id == "key" {
            if meta.input.peek(syn::Token![=]) {
                let fields: LitStr = meta.value()?.parse()?;
                self.items.push(Directive::Key {
                    fields,
                    resolvable: None,
                });
            } else {
                let mut fields: Option<LitStr> = None;
                let mut resolvable: Option<bool> = None;
                meta.parse_nested_meta(|nested| {
                    if nested.path.is_ident("fields") {
                        let s: LitStr = nested.value()?.parse()?;
                        if fields.is_some() {
                            return Err(nested.error("`fields` cannot be specified more than once"));
                        }
                        fields = Some(s);
                        Ok(())
                    } else if nested.path.is_ident("resolvable") {
                        let b: LitBool = nested.value()?.parse()?;
                        if resolvable.is_some() {
                            return Err(
                                nested.error("`resolvable` cannot be specified more than once")
                            );
                        }
                        resolvable = Some(b.value);
                        Ok(())
                    } else {
                        Err(nested.error("expected `fields` or `resolvable` inside `key(...)`"))
                    }
                })?;
                let fields =
                    fields.ok_or_else(|| meta.error("`key(...)` requires `fields = \"...\"`"))?;
                self.items.push(Directive::Key { fields, resolvable });
            }
            Ok(true)
        } else if mask.has(DirectiveMask::SHAREABLE) && id == "shareable" {
            self.reject_duplicate(meta, "shareable", |d| matches!(d, Directive::Shareable))?;
            self.items.push(Directive::Shareable);
            Ok(true)
        } else if mask.has(DirectiveMask::EXTERNAL) && id == "external" {
            self.reject_duplicate(meta, "external", |d| matches!(d, Directive::External))?;
            self.items.push(Directive::External);
            Ok(true)
        } else if mask.has(DirectiveMask::REQUIRES) && id == "requires" {
            self.reject_duplicate(meta, "requires", |d| matches!(d, Directive::Requires(_)))?;
            self.items.push(Directive::Requires(meta.value()?.parse()?));
            Ok(true)
        } else if mask.has(DirectiveMask::PROVIDES) && id == "provides" {
            self.reject_duplicate(meta, "provides", |d| matches!(d, Directive::Provides(_)))?;
            self.items.push(Directive::Provides(meta.value()?.parse()?));
            Ok(true)
        } else if mask.has(DirectiveMask::OVERRIDE_FROM) && id == "override_from" {
            self.reject_duplicate(meta, "override_from", |d| {
                matches!(d, Directive::OverrideFrom { .. })
            })?;
            if meta.input.peek(syn::Token![=]) {
                let from: LitStr = meta.value()?.parse()?;
                self.items
                    .push(Directive::OverrideFrom { from, label: None });
            } else {
                let mut from: Option<LitStr> = None;
                let mut label: Option<LitStr> = None;
                meta.parse_nested_meta(|nested| {
                    if nested.path.is_ident("from") {
                        let s: LitStr = nested.value()?.parse()?;
                        if from.is_some() {
                            return Err(nested.error("`from` cannot be specified more than once"));
                        }
                        from = Some(s);
                        Ok(())
                    } else if nested.path.is_ident("label") {
                        let s: LitStr = nested.value()?.parse()?;
                        if label.is_some() {
                            return Err(nested.error("`label` cannot be specified more than once"));
                        }
                        label = Some(s);
                        Ok(())
                    } else {
                        Err(nested.error("expected `from` or `label` inside `override_from(...)`"))
                    }
                })?;
                let from = from
                    .ok_or_else(|| meta.error("`override_from(...)` requires `from = \"...\"`"))?;
                self.items.push(Directive::OverrideFrom { from, label });
            }
            Ok(true)
        } else if mask.has(DirectiveMask::INACCESSIBLE) && id == "inaccessible" {
            self.reject_duplicate(meta, "inaccessible", |d| {
                matches!(d, Directive::Inaccessible)
            })?;
            self.items.push(Directive::Inaccessible);
            Ok(true)
        } else if mask.has(DirectiveMask::TAG) && id == "tag" {
            self.items.push(Directive::Tag(meta.value()?.parse()?));
            Ok(true)
        } else if mask.has(DirectiveMask::INTERFACE_OBJECT) && id == "interface_object" {
            self.reject_duplicate(meta, "interface_object", |d| {
                matches!(d, Directive::InterfaceObject)
            })?;
            self.items.push(Directive::InterfaceObject);
            Ok(true)
        } else if mask.has(DirectiveMask::ONE_OF) && id == "one_of" {
            self.reject_duplicate(meta, "one_of", |d| matches!(d, Directive::OneOf))?;
            self.items.push(Directive::OneOf);
            Ok(true)
        } else if mask.has(DirectiveMask::SPECIFIED_BY) && id == "specified_by" {
            self.reject_duplicate(meta, "specified_by", |d| {
                matches!(d, Directive::SpecifiedBy(_))
            })?;
            self.items
                .push(Directive::SpecifiedBy(meta.value()?.parse()?));
            Ok(true)
        } else if mask.has(DirectiveMask::RAW) && id == "directive" {
            let lit: LitStr = meta.value()?.parse()?;
            validate_raw_directive(&lit)?;
            self.items.push(Directive::Raw(lit));
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Whether an explicit or Rust-derived `@deprecated` directive is already present.
    pub(crate) fn has_deprecation(&self) -> bool {
        self.items
            .iter()
            .any(|d| matches!(d, Directive::Deprecated(_)))
    }

    /// Add `@deprecated` if a standard Rust `#[deprecated]` attribute is present
    /// and no explicit `deprecation` was already added.
    pub(crate) fn add_rust_deprecated(&mut self, attrs: &[Attribute]) {
        if self.has_deprecation() {
            return;
        }
        match extract_rust_deprecated(attrs) {
            RustDeprecation::None => {}
            RustDeprecation::Bare => self.items.push(Directive::Deprecated(None)),
            RustDeprecation::Reason(r) => self.items.push(Directive::Deprecated(Some(r))),
        }
    }

    /// Emit `.directive(...)` builder calls directly into `out`.
    pub(crate) fn emit_calls(&self, meta: MetaPath<'_>, out: &mut TokenStream) {
        let cs = Span::call_site();
        for d in &self.items {
            emit::punct(out, '.', Spacing::Alone, cs);
            emit::ident(out, "directive", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| d.emit(meta, a));
        }
    }

    /// Emit comma-separated `DirectiveMeta` expressions directly into `out`.
    pub(crate) fn emit_vec_items(&self, meta: MetaPath<'_>, out: &mut TokenStream) {
        let cs = Span::call_site();
        for (i, d) in self.items.iter().enumerate() {
            if i > 0 {
                emit::punct(out, ',', Spacing::Alone, cs);
            }
            d.emit(meta, out);
        }
    }
}

/// Extract concatenated `///` / `#[doc = "..."]` doc comments, trimmed cleanly.
pub(crate) fn extract_doc_comment(attrs: &[Attribute]) -> Option<String> {
    let mut out = String::new();
    let mut any = false;
    for attr in attrs {
        if !attr.path().is_ident("doc") {
            continue;
        }
        if let Meta::NameValue(nv) = &attr.meta
            && let Expr::Lit(expr_lit) = &nv.value
            && let Lit::Str(s) = &expr_lit.lit
        {
            let mut val = s.value();
            if any {
                out.push('\n');
                out.push_str(val.strip_prefix(' ').unwrap_or(&val));
            } else {
                any = true;
                if val.starts_with(' ') {
                    val.remove(0);
                }
                out = val;
            }
        }
    }
    if !any {
        return None;
    }
    let end = out.trim_end().len();
    out.truncate(end);
    let start = out.len() - out.trim_start().len();
    if start > 0 {
        out.drain(..start);
    }
    if out.is_empty() { None } else { Some(out) }
}

/// Parsed Rust `#[deprecated]` state.
pub(crate) enum RustDeprecation {
    None,
    Bare,
    Reason(String),
}

/// Extract Rust's standard `#[deprecated]` / `#[deprecated = "..."]` / `#[deprecated(note = "...")]`.
pub(crate) fn extract_rust_deprecated(attrs: &[Attribute]) -> RustDeprecation {
    for attr in attrs {
        if !attr.path().is_ident("deprecated") {
            continue;
        }
        match &attr.meta {
            Meta::Path(_) => return RustDeprecation::Bare,
            Meta::NameValue(nv) => {
                if let Expr::Lit(expr_lit) = &nv.value
                    && let Lit::Str(s) = &expr_lit.lit
                {
                    return RustDeprecation::Reason(s.value());
                }
                return RustDeprecation::Bare;
            }
            Meta::List(_) => {
                let mut note = None;
                let _ = attr.parse_nested_meta(|meta| {
                    if meta.path.is_ident("note") {
                        let s: LitStr = meta.value()?.parse()?;
                        note = Some(s.value());
                    } else if meta.input.peek(syn::Token![=]) {
                        let _: Expr = meta.value()?.parse()?;
                    }
                    Ok(())
                });
                return note.map_or(RustDeprecation::Bare, RustDeprecation::Reason);
            }
        }
    }
    RustDeprecation::None
}

/// Emit an `artemis_parser::Value` AST expression for a `default = <expr>`
/// attribute directly into `out`.
pub(crate) fn emit_default_expr_to_ast(
    expr: &Expr,
    meta: MetaPath<'_>,
    server: CratePath<'_>,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    let emit_parse = |s: &str, out: &mut TokenStream| {
        meta.emit(out, cs);
        emit::colon2(out, cs);
        emit::ident(out, "parse_const_value", cs);
        emit::group(out, Delimiter::Parenthesis, cs, |a| emit::str_lit(a, s, cs));
    };
    let emit_fallback = |out: &mut TokenStream| {
        meta.emit(out, cs);
        emit::colon2(out, cs);
        emit::ident(out, "value_to_ast", cs);
        emit::group(out, Delimiter::Parenthesis, cs, |a| {
            emit::punct(a, '&', Spacing::Alone, cs);
            server.emit(a, cs);
            emit::colon2(a, cs);
            emit::ident(a, "IntoValue", cs);
            emit::colon2(a, cs);
            emit::ident(a, "into_value", cs);
            emit::group(a, Delimiter::Parenthesis, cs, |e| expr.to_tokens(e));
        });
    };
    match expr {
        Expr::Lit(el) => match &el.lit {
            Lit::Int(i) => emit_parse(i.base10_digits(), out),
            Lit::Float(f) => emit_parse(f.base10_digits(), out),
            Lit::Bool(b) => emit_parse(if b.value { "true" } else { "false" }, out),
            Lit::Str(s) => {
                meta.emit(out, cs);
                emit::colon2(out, cs);
                emit::ident(out, "ast_string", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |a| s.to_tokens(a));
            }
            _ => emit_fallback(out),
        },
        Expr::Unary(u) if matches!(u.op, syn::UnOp::Neg(_)) => {
            if let Expr::Lit(el) = u.expr.as_ref() {
                match &el.lit {
                    Lit::Int(i) => {
                        let s = format!("-{}", i.base10_digits());
                        emit_parse(&s, out);
                    }
                    Lit::Float(f) => {
                        let s = format!("-{}", f.base10_digits());
                        emit_parse(&s, out);
                    }
                    _ => emit_fallback(out),
                }
            } else {
                emit_fallback(out);
            }
        }
        _ => emit_fallback(out),
    }
}

/// Emit `meta::fn_name::<ty>(arg);` directly into `out`.
pub(crate) fn emit_type_fn(
    meta: MetaPath<'_>,
    fn_name: &str,
    ty: &Type,
    arg: Option<&str>,
    semi: bool,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    meta.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, fn_name, cs);
    emit::colon2(out, cs);
    emit::punct(out, '<', Spacing::Alone, cs);
    ty.to_tokens(out);
    emit::punct(out, '>', Spacing::Alone, cs);
    emit::group(out, Delimiter::Parenthesis, cs, |a| {
        if let Some(arg_name) = arg {
            emit::ident(a, arg_name, cs);
        }
    });
    if semi {
        emit::punct(out, ';', Spacing::Alone, cs);
    }
}

/// Emit `.implements("...")` builder calls directly into `out`.
pub(crate) fn emit_implements_calls(implements: &[LitStr], out: &mut TokenStream) {
    let cs = Span::call_site();
    for i in implements {
        emit::punct(out, '.', Spacing::Alone, cs);
        emit::ident(out, "implements", cs);
        emit::group(out, Delimiter::Parenthesis, cs, |a| i.to_tokens(a));
    }
}

/// Emit `.description("...")` directly into `out` when `desc` is `Some`.
pub(crate) fn emit_opt_desc(desc: Option<&str>, out: &mut TokenStream) {
    if let Some(d) = desc {
        let cs = Span::call_site();
        emit::punct(out, '.', Spacing::Alone, cs);
        emit::ident(out, "description", cs);
        emit::group(out, Delimiter::Parenthesis, cs, |a| emit::str_lit(a, d, cs));
    }
}

/// Helper to push a `syn::Error` into `Errors`.
pub(crate) fn push_syn_err(errors: &mut Errors, err: syn::Error) {
    for e in err {
        errors.at(e.span(), e.to_string());
    }
}

/// Consume the rest of an already rejected meta item (`= ...`, `(...)`, or any
/// other tokens up to the next comma) so `parse_nested_meta` can keep scanning
/// subsequent items without emitting a cascading syntax error.
///
/// Groups are skipped as single token trees: entering one with
/// `ParseNestedMeta::parse_nested_meta` and leaving tokens unread makes `syn`
/// report an extra "unexpected token" error for the whole attribute.
pub(crate) fn skip_meta_rest(meta: &ParseNestedMeta<'_>) {
    let _: Result<TokenStream, _> = parse_until_comma(meta.input);
}

pub(crate) fn parse_until_comma(input: syn::parse::ParseStream<'_>) -> syn::Result<TokenStream> {
    let mut out = TokenStream::new();
    while !input.is_empty() && !input.peek(syn::Token![,]) {
        let tt: proc_macro2::TokenTree = input.parse()?;
        out.extend(std::iter::once(tt));
    }
    Ok(out)
}

/// Parse the string literal of `key = "..."`. A missing or non-string value is
/// reported and skipped, so later items on the same attribute still parse.
fn parse_lit_str_or_recover(meta: &ParseNestedMeta<'_>, errors: &mut Errors) -> Option<LitStr> {
    match meta.value() {
        Ok(val) => match val.parse::<LitStr>() {
            Ok(s) => Some(s),
            Err(e) => {
                let _ = parse_until_comma(val);
                push_syn_err(errors, e);
                None
            }
        },
        Err(e) => {
            skip_meta_rest(meta);
            push_syn_err(errors, e);
            None
        }
    }
}

/// Parse a string literal's contents as a type, reporting a syntax error.
pub(crate) fn parse_lit_type(lit: &LitStr, errors: &mut Errors) -> Option<Type> {
    match lit.parse() {
        Ok(ty) => Some(ty),
        Err(e) => {
            push_syn_err(errors, e);
            None
        }
    }
}

/// Validate a `rename_all` rule name.
pub(crate) fn parse_rename_rule(lit: &LitStr, errors: &mut Errors) -> Option<RenameRule> {
    let val = lit.value();
    RenameRule::parse(&val).or_else(|| {
        errors.at(
            lit.span(),
            format!(
                "unknown rename rule; expected one of: {}",
                RenameRule::ALL
                    .iter()
                    .map(|(n, _)| format!("\"{n}\""))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        );
        None
    })
}

/// Helper to extract a raw-prefix-stripped identifier name without extra clones.
pub(crate) fn ident_name(ident: &syn::Ident) -> String {
    crate::names::strip_raw_owned(ident.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::parse_quote;

    #[test]
    fn add_rust_deprecated_is_noop_when_explicit_deprecation_exists() {
        let mut dirs = Directives::default();
        dirs.items
            .push(Directive::Deprecated(Some("use newField".to_owned())));
        let item: syn::ItemFn = parse_quote! {
            #[deprecated(note = "rust note")]
            fn old() {}
        };
        dirs.add_rust_deprecated(&item.attrs);
        let dep_count = dirs
            .items
            .iter()
            .filter(|d| matches!(d, Directive::Deprecated(_)))
            .count();
        assert_eq!(dep_count, 1, "add_rust_deprecated must not add a duplicate");
    }

    #[test]
    fn arg_default_transitions_reject_duplicates_and_combinations() {
        let span = Span::call_site();
        let expr: Expr = parse_quote!(1);
        let lit: LitStr = parse_quote!("1");

        // Setting expr then expr -> error; expr then sdl -> error.
        let mut slot = None;
        assert!(ArgDefault::set_expr(&mut slot, expr.clone(), span).is_ok());
        assert!(matches!(slot, Some(ArgDefault::Expr(_))));
        assert!(ArgDefault::set_expr(&mut slot, expr.clone(), span).is_err());
        assert!(ArgDefault::set_sdl(&mut slot, lit.clone(), span).is_err());

        // Setting sdl then sdl -> error; sdl then expr -> error.
        let mut slot = None;
        assert!(ArgDefault::set_sdl(&mut slot, lit.clone(), span).is_ok());
        assert!(matches!(slot, Some(ArgDefault::Sdl(_))));
        assert!(ArgDefault::set_sdl(&mut slot, lit, span).is_err());
        assert!(ArgDefault::set_expr(&mut slot, expr, span).is_err());
    }

    #[test]
    fn duplicate_deprecation_directive_is_rejected() {
        let attr: Attribute = parse_quote!(#[graphql(deprecation = "a", deprecation = "b")]);
        let mut dirs = Directives::default();
        let res = attr.parse_nested_meta(|meta| {
            assert!(dirs.try_parse_meta_masked(&meta, DirectiveMask::FIELD)?);
            Ok(())
        });
        assert!(res.is_err(), "duplicate deprecation must be rejected");
        assert!(dirs.has_deprecation());
        assert_eq!(dirs.items.len(), 1);
    }

    /// Exhaustively pins `AttrSlot::transition` against `spec/Expansion.tla`
    /// Table 4 (`AttrSlotStep`, 3 states x 2 events = 6 rows).
    #[test]
    fn attr_slot_transition_table_agrees_with_model() {
        #[derive(Clone, Copy, PartialEq, Eq, Debug)]
        enum StateKind {
            Unset,
            Valid,
            Invalid,
        }
        #[derive(Clone, Copy, PartialEq, Eq, Debug)]
        enum EventKind {
            Valid,
            Invalid,
        }
        let make_state = |k: StateKind| match k {
            StateKind::Unset => AttrSlot::Unset,
            StateKind::Valid => AttrSlot::Valid(1u8),
            StateKind::Invalid => AttrSlot::Invalid,
        };
        let state_kind = |s: &AttrSlot<u8>| match s {
            AttrSlot::Unset => StateKind::Unset,
            AttrSlot::Valid(_) => StateKind::Valid,
            AttrSlot::Invalid => StateKind::Invalid,
        };
        let make_event = |e: EventKind| match e {
            EventKind::Valid => AttrEvent::Valid(2u8),
            EventKind::Invalid => AttrEvent::Invalid,
        };

        let mut rows = 0usize;
        for st in [StateKind::Unset, StateKind::Valid, StateKind::Invalid] {
            for ev in [EventKind::Valid, EventKind::Invalid] {
                let (next, outcome) = make_state(st).transition(make_event(ev));
                let (want_state, want_outcome) = match (st, ev) {
                    (StateKind::Unset, EventKind::Valid) => {
                        (StateKind::Valid, AttrTransition::Accepted)
                    }
                    (StateKind::Unset, EventKind::Invalid) => {
                        (StateKind::Invalid, AttrTransition::Rejected)
                    }
                    (StateKind::Valid, _) => (StateKind::Valid, AttrTransition::Duplicate),
                    (StateKind::Invalid, _) => (StateKind::Invalid, AttrTransition::Duplicate),
                };
                assert_eq!(state_kind(&next), want_state, "({st:?}, {ev:?})");
                assert_eq!(outcome, want_outcome, "({st:?}, {ev:?})");
                if st == StateKind::Valid {
                    assert_eq!(next.take_valid(), Some(1u8), "first valid value preserved");
                }
                rows += 1;
            }
        }
        assert_eq!(rows, 6);
    }
}
