//! The core schemas [`@link` spec](https://specs.apollo.dev/link/v1.0):
//! parsing `@link` applications, link URLs, versions, and imports, and
//! mapping a linked spec's element names to the names they have locally
//! (imported, renamed with `as`, or namespaced as `namespace__name`).

use std::borrow::Borrow;
use std::collections::BTreeSet;
use std::fmt;

use artemis_parser as ast;

use crate::error::{Diagnostic, DiagnosticCode};
use crate::spec::FederationDirective;

/// The link spec's own identity URL (without version).
pub const LINK_SPEC_IDENTITY: &str = "https://specs.apollo.dev/link";

/// A `vMAJOR.MINOR` spec version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    /// Major version.
    pub major: u32,
    /// Minor version.
    pub minor: u32,
}

impl Version {
    /// Create a version.
    pub const fn new(major: u32, minor: u32) -> Self {
        Self { major, minor }
    }

    /// Parse `v2.3` (the leading `v` is required).
    pub fn parse(s: &str) -> Option<Self> {
        let rest = s.strip_prefix('v')?;
        let (major, minor) = rest.split_once('.')?;
        let valid = |p: &str| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit());
        if !valid(major) || !valid(minor) {
            return None;
        }
        Some(Self {
            major: major.parse().ok()?,
            minor: minor.parse().ok()?,
        })
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "v{}.{}", self.major, self.minor)
    }
}

/// A parsed link URL such as `https://specs.apollo.dev/federation/v2.3`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkUrl {
    /// The full URL as written.
    pub url: String,
    /// The URL without its version segment, query, or fragment
    /// (`https://specs.apollo.dev/federation`).
    pub identity: String,
    /// The spec name: the path segment before the version, if it is a valid
    /// GraphQL name (`federation`).
    pub name: Option<String>,
    /// The spec version (`v2.3`), if the last path segment is a version.
    pub version: Option<Version>,
}

impl LinkUrl {
    /// Parse a link URL.
    pub fn parse(url: &str) -> Result<Self, Diagnostic> {
        let (identity, name, version) = split_link_url(url).map_err(|why| {
            Diagnostic::new(
                DiagnosticCode::InvalidLinkIdentifier,
                format!("Invalid @link url \"{url}\": {why}"),
            )
        })?;
        Ok(Self {
            url: url.to_owned(),
            identity: identity.to_owned(),
            name: name.map(str::to_owned),
            version,
        })
    }
}

/// Split a link URL into its identity (the URL without its version segment,
/// query, or fragment), its spec name segment, and its version, borrowing
/// from `url`. Shared by [`LinkUrl::parse`] and the allocation-free
/// [`UrlKind`] classification, so the two always agree.
fn split_link_url(url: &str) -> Result<(&str, Option<&str>, Option<Version>), &'static str> {
    let Some((scheme, rest)) = url.split_once("://") else {
        return Err("expected an absolute URL");
    };
    if scheme.is_empty()
        || !scheme
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'+')
    {
        return Err("invalid scheme");
    }
    let rest = rest.split(['?', '#']).next().unwrap_or_default();
    let rest = rest.trim_end_matches('/');
    if rest.split('/').next().is_none_or(str::is_empty) {
        return Err("missing host");
    }
    let (path, version) = match rest.rsplit_once('/') {
        Some((before, last)) => match Version::parse(last) {
            Some(v) => (before, Some(v)),
            None => (rest, None),
        },
        None => (rest, None),
    };
    let name = path
        .rsplit_once('/')
        .map(|(_, last)| last)
        .filter(|s| is_graphql_name(s));
    Ok((&url[..scheme.len() + 3 + path.len()], name, version))
}

/// One `@link(import:)` entry: a directive (`@key`) or type (`FieldSet`)
/// name, optionally renamed with `as`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkImport {
    /// The element name in the linked spec, with `@` for directives.
    pub name: String,
    /// The local name, with `@` for directives, if renamed.
    pub alias: Option<String>,
}

impl LinkImport {
    /// `true` if this imports a directive.
    pub fn is_directive(&self) -> bool {
        self.name.starts_with('@')
    }

    /// The local name (alias or name), including `@` for directives.
    pub fn local_name(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.name)
    }
}

/// `@link(for:)` purpose.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkPurpose {
    /// `SECURITY`.
    Security,
    /// `EXECUTION`.
    Execution,
}

impl LinkPurpose {
    /// The GraphQL enum value name (`"SECURITY"` or `"EXECUTION"`).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Security => "SECURITY",
            Self::Execution => "EXECUTION",
        }
    }
}

/// A parsed `@link` application.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Link {
    /// The linked URL.
    pub url: LinkUrl,
    /// `as:` namespace override.
    pub alias: Option<String>,
    /// `import:` entries.
    pub imports: Vec<LinkImport>,
    /// `for:` purpose.
    pub purpose: Option<LinkPurpose>,
}

impl Link {
    /// Parse a `@link` application from its AST directive.
    pub fn from_directive(directive: &ast::Directive) -> Result<Self, Diagnostic> {
        let usage = |msg: String| Diagnostic::new(DiagnosticCode::InvalidLinkDirectiveUsage, msg);
        let mut url = None;
        let mut alias = None;
        let mut imports = Vec::new();
        let mut purpose = None;
        for arg in &directive.arguments {
            match arg.name.as_str() {
                "url" => match &arg.value.kind {
                    ast::ValueKind::String(s) => url = Some(LinkUrl::parse(s.value.as_str())?),
                    _ => return Err(usage("@link(url:) must be a string".to_owned())),
                },
                "as" => match &arg.value.kind {
                    ast::ValueKind::String(s) => {
                        let s = s.value.as_str();
                        if !is_graphql_name(s) || s.contains("__") {
                            return Err(usage(format!(
                                "@link(as: \"{s}\") must be a valid GraphQL name without \"__\""
                            )));
                        }
                        alias = Some(s.to_owned());
                    }
                    ast::ValueKind::Null => {}
                    _ => return Err(usage("@link(as:) must be a string".to_owned())),
                },
                "import" => imports = parse_imports(&arg.value).map_err(usage)?,
                "for" => {
                    purpose = match &arg.value.kind {
                        ast::ValueKind::Enum(n) => match n.as_str() {
                            "SECURITY" => Some(LinkPurpose::Security),
                            "EXECUTION" => Some(LinkPurpose::Execution),
                            other => {
                                return Err(usage(format!("Unknown @link(for:) purpose {other}")));
                            }
                        },
                        ast::ValueKind::Null => None,
                        _ => return Err(usage("@link(for:) must be a link__Purpose".to_owned())),
                    };
                }
                other => return Err(usage(format!("Unknown @link argument \"{other}\""))),
            }
        }
        let Some(url) = url else {
            return Err(usage(
                "@link is missing its required url argument".to_owned(),
            ));
        };
        Ok(Self {
            url,
            alias,
            imports,
            purpose,
        })
    }

    /// The namespace used for non-imported elements: `as:` or the spec name.
    pub fn namespace(&self) -> Option<&str> {
        self.alias.as_deref().or(self.url.name.as_deref())
    }

    /// The local name of the spec directive `name` (given without `@`).
    ///
    /// Imported directives keep their (possibly renamed) import name; the
    /// spec's eponymous directive (`@link` in the link spec) is named after
    /// the namespace; everything else is `namespace__name`.
    pub fn directive_name(&self, name: &str) -> String {
        for imp in &self.imports {
            if let Some(n) = imp.name.strip_prefix('@')
                && n == name
            {
                return imp.local_name().trim_start_matches('@').to_owned();
            }
        }
        let ns = self.namespace().unwrap_or(name);
        if self.url.name.as_deref() == Some(name) {
            return ns.to_owned();
        }
        format!("{ns}__{name}")
    }

    /// The local name of the spec type `name`.
    pub fn type_name(&self, name: &str) -> String {
        for imp in &self.imports {
            if imp.name == name {
                return imp.local_name().to_owned();
            }
        }
        let ns = self.namespace().unwrap_or(name);
        format!("{ns}__{name}")
    }

    /// Build an AST `@<directive_name>(...)` application representing this link.
    pub fn to_directive(&self, directive_name: &str) -> ast::Directive {
        const SPAN: ast::Span = ast::Span::new(0, 0);
        let mut arguments = Vec::with_capacity(4);
        arguments.push(ast::Argument {
            name: ast::Name::new("url", SPAN),
            value: ast::Value::new(
                ast::ValueKind::String(ast::StringValue::new(self.url.url.as_str(), false, SPAN)),
                SPAN,
            ),
            span: SPAN,
        });
        if let Some(alias) = &self.alias {
            arguments.push(ast::Argument {
                name: ast::Name::new("as", SPAN),
                value: ast::Value::new(
                    ast::ValueKind::String(ast::StringValue::new(alias.as_str(), false, SPAN)),
                    SPAN,
                ),
                span: SPAN,
            });
        }
        if let Some(purpose) = self.purpose {
            arguments.push(ast::Argument {
                name: ast::Name::new("for", SPAN),
                value: ast::Value::new(
                    ast::ValueKind::Enum(ast::Name::new(purpose.as_str(), SPAN)),
                    SPAN,
                ),
                span: SPAN,
            });
        }
        if !self.imports.is_empty() {
            let items = self
                .imports
                .iter()
                .map(|imp| match &imp.alias {
                    Some(alias) if alias != &imp.name => ast::Value::new(
                        ast::ValueKind::Object(vec![
                            ast::ObjectField {
                                name: ast::Name::new("name", SPAN),
                                value: ast::Value::new(
                                    ast::ValueKind::String(ast::StringValue::new(
                                        imp.name.as_str(),
                                        false,
                                        SPAN,
                                    )),
                                    SPAN,
                                ),
                                span: SPAN,
                            },
                            ast::ObjectField {
                                name: ast::Name::new("as", SPAN),
                                value: ast::Value::new(
                                    ast::ValueKind::String(ast::StringValue::new(
                                        alias.as_str(),
                                        false,
                                        SPAN,
                                    )),
                                    SPAN,
                                ),
                                span: SPAN,
                            },
                        ]),
                        SPAN,
                    ),
                    _ => ast::Value::new(
                        ast::ValueKind::String(ast::StringValue::new(
                            imp.name.as_str(),
                            false,
                            SPAN,
                        )),
                        SPAN,
                    ),
                })
                .collect();
            arguments.push(ast::Argument {
                name: ast::Name::new("import", SPAN),
                value: ast::Value::new(ast::ValueKind::List(items), SPAN),
                span: SPAN,
            });
        }
        ast::Directive {
            name: ast::Name::new(directive_name, SPAN),
            arguments,
            span: SPAN,
        }
    }

    /// Scan `docs` for bare applications of Federation v2 directives that exist
    /// in `version`, are not declared as user `directive @...` definitions in
    /// `docs`, are not already imported (or aliased to that local name) in
    /// `self.imports`, and are not claimed by another (non-federation) `@link`
    /// in `docs` (through an import, or as that spec's eponymous directive).
    ///
    /// Newly discovered directives are appended to `self.imports` in
    /// deterministic lexicographical order (as `"@<name>"`) and returned.
    ///
    /// - Namespaced applications (`@federation__tag`, or `@fed__tag` under
    ///   `as: "fed"`) already resolve through the namespace and are never
    ///   imported.
    /// - A directive introduced after `version` (for example `@context`, new in
    ///   v2.8, under a v2.3 link) is **not** imported and the link version is
    ///   never raised: the application stays unresolved, so building the
    ///   schema reports it as an unknown directive.
    /// - A directive imported under an alias (`{ name: "@tag", as: "@myTag" }`)
    ///   is not imported a second time for a bare `@tag` application.
    pub fn import_used_federation_directives(
        &mut self,
        docs: &[ast::Document],
        version: Version,
    ) -> Vec<String> {
        let links = Links::collect(docs, &mut Vec::new());
        self.import_used_federation_directives_with_links(docs, version, &links)
    }

    pub(crate) fn import_used_federation_directives_with_links(
        &mut self,
        docs: &[ast::Document],
        version: Version,
        links: &Links,
    ) -> Vec<String> {
        let mut applied_mask = 0u32;
        let mut declared_mask = 0u32;
        visit_sdl_directives(
            docs,
            &mut |name| {
                if let Some(dir) = FederationDirective::from_spec_name(name) {
                    applied_mask |= dir.bit();
                }
            },
            &mut |name| {
                if let Some(dir) = FederationDirective::from_spec_name(name) {
                    declared_mask |= dir.bit();
                }
            },
        );
        let mut candidate_mask = applied_mask & !declared_mask;
        if candidate_mask == 0 {
            return Vec::new();
        }
        for imp in &self.imports {
            if let Some(n) = imp.name.strip_prefix('@')
                && let Some(dir) = FederationDirective::from_spec_name(n)
            {
                candidate_mask &= !dir.bit();
            }
            if let Some(alias) = &imp.alias
                && let Some(n) = alias.strip_prefix('@')
                && let Some(dir) = FederationDirective::from_spec_name(n)
            {
                candidate_mask &= !dir.bit();
            }
        }
        if candidate_mask == 0 {
            return Vec::new();
        }
        let mut added = Vec::new();
        for fed_dir in FederationDirective::LEX_SORTED {
            if (candidate_mask & fed_dir.bit()) == 0 {
                continue;
            }
            let name = fed_dir.spec_name();
            if fed_dir.min_version() > version || is_claimed_by_other_links(name, links) {
                continue;
            }
            let mut import_name = String::with_capacity(name.len() + 1);
            import_name.push('@');
            import_name.push_str(name);
            self.imports.push(LinkImport {
                name: import_name.clone(),
                alias: None,
            });
            added.push(import_name);
        }
        added
    }

    /// Borrowed local name of this spec's eponymous directive (without `@`),
    /// if the link URL carries a valid GraphQL spec name.
    fn eponymous_directive_name(&self) -> Option<&str> {
        let spec_name = self.url.name.as_deref()?;
        for imp in &self.imports {
            if let Some(n) = imp.name.strip_prefix('@')
                && n == spec_name
            {
                return Some(imp.local_name().trim_start_matches('@'));
            }
        }
        Some(self.namespace().unwrap_or(spec_name))
    }
}

/// Whether `name` (without `@`) is owned by a `@link` in `links` that does not
/// link the federation spec: the link directive itself, every directive they
/// import, and each spec's eponymous directive.
fn is_claimed_by_other_links(name: &str, links: &Links) -> bool {
    if name == links.link_directive_name {
        return true;
    }
    for link in &links.links {
        if link.url.identity == crate::spec::FEDERATION_SPEC_IDENTITY {
            continue;
        }
        if link.eponymous_directive_name() == Some(name) {
            return true;
        }
        for imp in &link.imports {
            if imp.local_name().strip_prefix('@') == Some(name) {
                return true;
            }
        }
    }
    false
}

fn parse_imports(value: &ast::Value) -> Result<Vec<LinkImport>, String> {
    let items: &[ast::Value] = match &value.kind {
        ast::ValueKind::List(items) => items,
        ast::ValueKind::Null => return Ok(Vec::new()),
        // Input coercion: a single value is a one-element list.
        _ => std::slice::from_ref(value),
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let import = match &item.kind {
            ast::ValueKind::String(s) => LinkImport {
                name: s.value.as_str().to_owned(),
                alias: None,
            },
            ast::ValueKind::Object(fields) => {
                let mut name = None;
                let mut alias = None;
                for f in fields {
                    let ast::ValueKind::String(s) = &f.value.kind else {
                        return Err(format!(
                            "@link(import:) field \"{}\" must be a string",
                            f.name.as_str()
                        ));
                    };
                    match f.name.as_str() {
                        "name" => name = Some(s.value.as_str().to_owned()),
                        "as" => alias = Some(s.value.as_str().to_owned()),
                        other => return Err(format!("Unknown @link(import:) field \"{other}\"")),
                    }
                }
                let Some(name) = name else {
                    return Err("@link(import:) object is missing \"name\"".to_owned());
                };
                LinkImport { name, alias }
            }
            _ => return Err("@link(import:) entries must be strings or objects".to_owned()),
        };
        let bare = import.name.strip_prefix('@').unwrap_or(&import.name);
        if !is_graphql_name(bare) {
            return Err(format!("Invalid @link import \"{}\"", import.name));
        }
        if let Some(alias) = &import.alias {
            if alias.starts_with('@') != import.is_directive() {
                return Err(format!(
                    "Invalid @link import renaming of \"{}\" to \"{alias}\": directives must be \
                     renamed to directives (starting with \"@\") and types to types",
                    import.name
                ));
            }
            if !is_graphql_name(alias.trim_start_matches('@')) {
                return Err(format!("Invalid @link import alias \"{alias}\""));
            }
        }
        out.push(import);
    }
    Ok(out)
}

/// Which spec a schema-level directive application's `url:` argument names.
///
/// Only the link and federation specs matter to `@link` resolution: an
/// application of either must be a link, while any other directive with a
/// `url:` argument may be the user's own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UrlKind {
    /// `https://specs.apollo.dev/link/vX.Y`.
    LinkSpec,
    /// `https://specs.apollo.dev/federation/vX.Y`.
    Federation,
    /// Any other URL, a non-string `url:`, or none.
    Other,
}

impl UrlKind {
    fn of(directive: &ast::Directive) -> (Self, Option<&str>) {
        let url = directive
            .arguments
            .iter()
            .find_map(|a| match &a.value.kind {
                ast::ValueKind::String(s) if a.name.as_str() == "url" => Some(s.value.as_str()),
                _ => None,
            });
        let kind = match url.and_then(|u| split_link_url(u).ok()) {
            Some((LINK_SPEC_IDENTITY, ..)) => Self::LinkSpec,
            Some((crate::spec::FEDERATION_SPEC_IDENTITY, ..)) => Self::Federation,
            _ => Self::Other,
        };
        (kind, url)
    }
}

/// What one schema-level directive application is, once the link directive's
/// name is known: the transition table of the collection pass of
/// [`Links::collect`] (`Classify` in `spec/LinkResolution.tla`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ApplicationRole {
    /// An application of the link directive: parse it as a [`Link`].
    Link,
    /// An application of the link or federation spec under another name: an
    /// error, never skipped (it would silently turn a federation v2 subgraph
    /// into a v1 one).
    Misnamed,
    /// Some other schema directive.
    Other,
}

/// Classify an application named `is_link_name ? <link directive> : <other>`
/// whose `url:` names `url`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn classify_application(is_link_name: bool, url: UrlKind) -> ApplicationRole {
    if is_link_name {
        match url {
            UrlKind::LinkSpec | UrlKind::Federation | UrlKind::Other => ApplicationRole::Link,
        }
    } else {
        match url {
            UrlKind::LinkSpec | UrlKind::Federation => ApplicationRole::Misnamed,
            UrlKind::Other => ApplicationRole::Other,
        }
    }
}

/// Every `@link` applied to `schema` definitions and extensions in `docs`,
/// plus the local name of the `@link` directive itself.
#[derive(Debug, Clone, Default)]
pub struct Links {
    /// The local name of the link directive (normally `link`).
    pub link_directive_name: String,
    /// The parsed links in source order.
    pub links: Vec<Link>,
}

impl Links {
    /// Collect links from the schema definitions/extensions of `docs`.
    ///
    /// The link directive is `@link` unless the link spec is itself linked
    /// with `as:` (`@mylink(url: ".../link/v1.0", as: "mylink")`); the
    /// application that links the link spec must already use that name.
    /// An application of the link or federation spec under any other name is
    /// reported as [`DiagnosticCode::InvalidLinkDirectiveUsage`].
    pub fn collect(docs: &[ast::Document], diagnostics: &mut Vec<Diagnostic>) -> Self {
        let schema_directives = || {
            docs.iter().flat_map(|doc| {
                doc.definitions.iter().flat_map(|def| match def {
                    ast::Definition::Schema(s) => s.directives.as_slice(),
                    ast::Definition::SchemaExtension(s) => s.directives.as_slice(),
                    _ => &[],
                })
            })
        };

        // Single pass over the AST: cache up to 8 schema-level directives on
        // the stack alongside their `UrlKind` while bootstrapping the link
        // directive name, so the common case avoids scanning every definition
        // and parsing `@link` URLs twice.
        let mut cached: [Option<(&ast::Directive, UrlKind, Option<&str>)>; 8] = [None; 8];
        let mut cached_len = 0usize;
        let mut overflowed = false;
        let mut bootstrapped = false;
        let mut directive_name = "link".to_owned();

        for dir in schema_directives() {
            let (url_kind, url) = UrlKind::of(dir);
            if !bootstrapped && url_kind == UrlKind::LinkSpec {
                bootstrap_name(dir).clone_into(&mut directive_name);
                bootstrapped = true;
            }
            if cached_len < cached.len() {
                cached[cached_len] = Some((dir, url_kind, url));
                cached_len += 1;
            } else {
                overflowed = true;
            }
        }

        let mut links = Vec::new();
        let mut process = |dir: &ast::Directive, url_kind: UrlKind, url: Option<&str>| {
            match classify_application(dir.name.as_str() == directive_name, url_kind) {
                ApplicationRole::Link => match Link::from_directive(dir) {
                    Ok(link) => links.push(link),
                    Err(d) => diagnostics.push(d),
                },
                ApplicationRole::Misnamed => diagnostics.push(misnamed(
                    dir,
                    url.unwrap_or_default(),
                    url_kind,
                    &directive_name,
                )),
                ApplicationRole::Other => {}
            }
        };

        if overflowed {
            for dir in schema_directives() {
                let (url_kind, url) = UrlKind::of(dir);
                process(dir, url_kind, url);
            }
        } else {
            for (dir, url_kind, url) in cached[..cached_len].iter().flatten() {
                process(dir, *url_kind, *url);
            }
        }

        Self {
            link_directive_name: directive_name,
            links,
        }
    }

    /// Return an iterator over all links matching `identity`, in source order.
    pub fn links_for(&self, identity: &str) -> impl Iterator<Item = &Link> {
        self.links
            .iter()
            .filter(move |l| l.url.identity == identity)
    }
}

/// The link directive's name according to the application that links the
/// link spec: its `as:` argument, or `link`.
fn bootstrap_name(dir: &ast::Directive) -> &str {
    dir.arguments
        .iter()
        .find_map(|a| match &a.value.kind {
            ast::ValueKind::String(s) if a.name.as_str() == "as" => Some(s.value.as_str()),
            _ => None,
        })
        .unwrap_or("link")
}

#[cold]
fn misnamed(dir: &ast::Directive, url: &str, kind: UrlKind, link_name: &str) -> Diagnostic {
    let name = dir.name.as_str();
    let message = if kind == UrlKind::LinkSpec && link_name == bootstrap_name(dir) {
        if link_name == "link" {
            format!(
                "@{name}(url: \"{url}\") must be applied as @link: without an as: argument \
                 the link directive keeps its name"
            )
        } else {
            format!(
                "@{name}(url: \"{url}\", as: \"{link_name}\") must be applied as \
                 @{link_name}: its as: argument renames the link directive"
            )
        }
    } else {
        format!(
            "@{name}(url: \"{url}\") links a spec, but the link directive of this schema is \
             @{link_name}"
        )
    };
    Diagnostic::new(DiagnosticCode::InvalidLinkDirectiveUsage, message)
}

/// `true` if `s` is a valid GraphQL name (`/[_A-Za-z][_0-9A-Za-z]*/`).
pub fn is_graphql_name(s: &str) -> bool {
    let mut bytes = s.bytes();
    matches!(bytes.next(), Some(b'_' | b'a'..=b'z' | b'A'..=b'Z'))
        && bytes.all(|b| b == b'_' || b.is_ascii_alphanumeric())
}

/// Merge one or more Apollo Federation `@link` applications targeting
/// `https://specs.apollo.dev/federation/v*` into a single canonical [`Link`].
///
/// - Selects the highest compatible Federation v2.x version (rejecting missing,
///   unsupported, or incompatible major versions such as v1 vs v2).
/// - Requires all links to agree on their effective namespace (`as:`) and
///   compatible `for:` purpose.
/// - Unions and deduplicates `import:` entries in first-appearance order while
///   preserving import aliases (`{ name: "@key", as: "@primaryKey" }`) and
///   rejecting conflicting aliases or duplicate local names.
///
/// Returns `Ok(None)` when `links` is empty.
pub fn merge_federation_links(links: &[Link]) -> Result<Option<Link>, Vec<Diagnostic>> {
    merge_federation_links_slice(links)
}

#[allow(clippy::too_many_lines)]
pub(crate) fn merge_federation_links_slice<L: Borrow<Link>>(
    links: &[L],
) -> Result<Option<Link>, Vec<Diagnostic>> {
    use crate::spec::{FEDERATION_SPEC_IDENTITY, MAX_FEDERATION_VERSION, MIN_FEDERATION_VERSION};

    if links.is_empty() {
        return Ok(None);
    }

    let mut diagnostics = Vec::new();
    let mut best_url: Option<&LinkUrl> = None;
    let mut best_version: Option<Version> = None;
    let mut seen_major: Option<u32> = None;
    let mut has_mixed_majors = false;
    let mut total_imports = 0usize;

    for link in links {
        let link = link.borrow();
        total_imports += link.imports.len();
        if link.url.identity != FEDERATION_SPEC_IDENTITY {
            diagnostics.push(Diagnostic::new(
                DiagnosticCode::InvalidLinkDirectiveUsage,
                format!(
                    "Cannot merge non-federation @link url \"{}\": expected \"{FEDERATION_SPEC_IDENTITY}\"",
                    link.url.url
                ),
            ));
            continue;
        }
        if let Some(v) = link.url.version {
            match seen_major {
                None => seen_major = Some(v.major),
                Some(m) if m != v.major => has_mixed_majors = true,
                Some(_) => {}
            }
        }
    }

    for link in links {
        let link = link.borrow();
        if link.url.identity != FEDERATION_SPEC_IDENTITY {
            continue;
        }
        match link.url.version {
            Some(v) if v.major == 2 && v <= MAX_FEDERATION_VERSION => {
                if best_version.is_none_or(|cur| v > cur) {
                    best_version = Some(v);
                    best_url = Some(&link.url);
                }
            }
            Some(v) => {
                let message = if has_mixed_majors && v.major != 2 {
                    format!(
                        "Incompatible federation @link version {v}: cannot merge across major \
                         versions (supported versions are {MIN_FEDERATION_VERSION} to \
                         {MAX_FEDERATION_VERSION})"
                    )
                } else {
                    format!(
                        "Unsupported federation version {v}: supported versions are \
                         {MIN_FEDERATION_VERSION} to {MAX_FEDERATION_VERSION}"
                    )
                };
                diagnostics.push(Diagnostic::new(
                    DiagnosticCode::UnknownFederationLinkVersion,
                    message,
                ));
            }
            None => {
                diagnostics.push(Diagnostic::new(
                    DiagnosticCode::UnknownFederationLinkVersion,
                    format!("Federation @link url \"{}\" has no version", link.url.url),
                ));
            }
        }
    }

    let first_link = links[0].borrow();
    let base_ns = first_link.namespace().unwrap_or("federation");
    let mut all_explicit_default_alias = first_link.alias.as_deref() == Some("federation");
    for link in &links[1..] {
        let link = link.borrow();
        let ns = link.namespace().unwrap_or("federation");
        if ns != base_ns {
            diagnostics.push(Diagnostic::new(
                DiagnosticCode::InvalidLinkDirectiveUsage,
                format!(
                    "Conflicting federation @link(as:) namespace aliases: \"{base_ns}\" and \"{ns}\""
                ),
            ));
        }
        all_explicit_default_alias &= link.alias.as_deref() == Some("federation");
    }
    let merged_alias = if base_ns != "federation" {
        Some(base_ns.to_owned())
    } else if all_explicit_default_alias {
        Some("federation".to_owned())
    } else {
        None
    };

    let mut merged_purpose: Option<LinkPurpose> = None;
    for link in links {
        let link = link.borrow();
        if let Some(purpose) = link.purpose {
            match merged_purpose {
                None => merged_purpose = Some(purpose),
                Some(prev) if prev == purpose => {}
                Some(prev) => {
                    diagnostics.push(Diagnostic::new(
                        DiagnosticCode::InvalidLinkDirectiveUsage,
                        format!(
                            "Conflicting federation @link(for:) purposes: {} and {}",
                            prev.as_str(),
                            purpose.as_str()
                        ),
                    ));
                }
            }
        }
    }

    let mut merged_imports: Vec<LinkImport> = Vec::with_capacity(total_imports);
    for link in links {
        let link = link.borrow();
        for imp in &link.imports {
            let local = imp.local_name();
            if let Some(existing) = merged_imports.iter_mut().find(|e| e.name == imp.name) {
                if existing.local_name() != local {
                    diagnostics.push(Diagnostic::new(
                        DiagnosticCode::InvalidLinkDirectiveUsage,
                        format!(
                            "Conflicting @link(import:) aliases for \"{}\": \"{}\" and \"{local}\"",
                            imp.name,
                            existing.local_name()
                        ),
                    ));
                } else if existing.alias.is_some() && imp.alias.is_none() {
                    existing.alias = None;
                }
                continue;
            }
            if let Some(existing) = merged_imports.iter().find(|e| e.local_name() == local) {
                diagnostics.push(Diagnostic::new(
                    DiagnosticCode::InvalidLinkDirectiveUsage,
                    format!(
                        "Conflicting @link(import:) local name \"{local}\": imported for both \
                         \"{}\" and \"{}\"",
                        existing.name, imp.name
                    ),
                ));
                continue;
            }
            let normalized_alias = imp
                .alias
                .as_ref()
                .filter(|a| a.as_str() != imp.name)
                .cloned();
            merged_imports.push(LinkImport {
                name: imp.name.clone(),
                alias: normalized_alias,
            });
        }
    }

    if !diagnostics.is_empty() {
        return Err(diagnostics);
    }

    let url = best_url
        .expect("validated non-empty federation links have a winning url")
        .clone();
    Ok(Some(Link {
        url,
        alias: merged_alias,
        imports: merged_imports,
        purpose: merged_purpose,
    }))
}

/// Merge multiple Apollo Federation `@link` directives across `docs` in place.
///
/// When `docs` contains two or more `@link` applications targeting
/// `https://specs.apollo.dev/federation/v*`, this validates version
/// compatibility, `as:` namespaces, `for:` purposes, and import aliases,
/// replaces the first federation `@link` with the merged directive, removes
/// subsequent federation `@link` directives, and drops any `extend schema`
/// definitions that become empty.
///
/// Returns `Ok(None)` when `docs` contains no federation `@link`, or
/// `Ok(Some(link))` with the resolved federation [`Link`]. When `docs` contains
/// at most one federation `@link`, `docs` is left untouched.
pub fn merge_federation_links_in_documents(
    docs: &mut [ast::Document],
) -> Result<Option<Link>, Vec<Diagnostic>> {
    merge_federation_links_in_documents_with(docs, LinkMerge::MergeOnly)
}

/// What [`merge_federation_links_in_documents_with`] does after merging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LinkMerge {
    /// Only merge multiple federation `@link`s.
    MergeOnly,
    /// Merge, then import every bare federation directive applied in `docs`.
    AutoImport,
}

/// Shared implementation of [`merge_federation_links_in_documents`] and
/// [`auto_import_federation_directives`].
#[deny(clippy::wildcard_enum_match_arm)]
fn merge_federation_links_in_documents_with(
    docs: &mut [ast::Document],
    mode: LinkMerge,
) -> Result<Option<Link>, Vec<Diagnostic>> {
    let mut diagnostics = Vec::new();
    let links = Links::collect(docs, &mut diagnostics);
    let mut fed_iter = links.links_for(crate::spec::FEDERATION_SPEC_IDENTITY);
    let Some(first) = fed_iter.next() else {
        return if diagnostics.is_empty() {
            Ok(None)
        } else {
            Err(diagnostics)
        };
    };
    let (multiple_fed_links, merged_res) = match fed_iter.next() {
        None => (false, merge_federation_links_slice(&[first])),
        Some(second) => {
            let mut refs = vec![first, second];
            refs.extend(fed_iter);
            (true, merge_federation_links_slice(&refs))
        }
    };
    let merged = match merged_res {
        Ok(merged) => merged,
        Err(errs) => {
            diagnostics.extend(errs);
            None
        }
    };
    if !diagnostics.is_empty() {
        return Err(diagnostics);
    }
    // `merge_federation_links_slice` returns `Some` with a validated v2.x version
    // for a non-empty set of federation links; the fallbacks keep this total.
    let Some(mut merged) = merged else {
        return Ok(None);
    };
    let Some(version) = merged.url.version else {
        return Err(vec![Diagnostic::new(
            DiagnosticCode::UnknownFederationLinkVersion,
            format!("Federation @link url \"{}\" has no version", merged.url.url),
        )]);
    };
    let added = match mode {
        LinkMerge::MergeOnly => false,
        LinkMerge::AutoImport => !merged
            .import_used_federation_directives_with_links(docs, version, &links)
            .is_empty(),
    };
    if multiple_fed_links || added {
        rewrite_federation_links_in_docs(docs, &links.link_directive_name, &merged);
    }
    Ok(Some(merged))
}

/// Collect the bare names (without `@`) of all directives applied anywhere in
/// the type-system definitions and extensions of `docs`, returned in
/// deterministic sorted order.
///
/// Walks every SDL location: `schema` definitions and extensions, `scalar`,
/// `type`, `interface`, `union`, `enum`, and `input` definitions and
/// extensions, object/interface fields, field and directive arguments, input
/// object fields, enum values, and `directive` definitions and extensions.
pub fn collect_applied_directives(docs: &[ast::Document]) -> BTreeSet<String> {
    let mut refs = BTreeSet::new();
    visit_sdl_directives(
        docs,
        &mut |name| {
            refs.insert(name);
        },
        &mut |_| {},
    );
    refs.into_iter().map(str::to_owned).collect()
}

/// Single-pass borrowed AST scan invoking `on_applied` for every applied
/// directive name and `on_declared` for every `directive @...` definition name.
#[deny(clippy::wildcard_enum_match_arm)]
fn visit_sdl_directives<'a>(
    docs: &'a [ast::Document],
    on_applied: &mut impl FnMut(&'a str),
    on_declared: &mut impl FnMut(&'a str),
) {
    for doc in docs {
        for def in &doc.definitions {
            match def {
                ast::Definition::Schema(s) => visit_directives(&s.directives, on_applied),
                ast::Definition::SchemaExtension(s) => {
                    visit_directives(&s.directives, on_applied);
                }
                ast::Definition::Type(td) => visit_type_def_directives(td, on_applied),
                ast::Definition::TypeExtension(te) => visit_type_ext_directives(te, on_applied),
                ast::Definition::Directive(dd) => {
                    on_declared(dd.name.as_str());
                    visit_directives(&dd.directives, on_applied);
                    visit_input_value_directives(&dd.arguments, on_applied);
                }
                ast::Definition::DirectiveExtension(de) => {
                    visit_directives(&de.directives, on_applied);
                }
                ast::Definition::Operation(_) | ast::Definition::Fragment(_) => {}
            }
        }
    }
}

#[inline]
fn visit_directives<'a>(directives: &'a [ast::Directive], on_applied: &mut impl FnMut(&'a str)) {
    for dir in directives {
        on_applied(dir.name.as_str());
    }
}

#[inline]
fn visit_input_value_directives<'a>(
    values: &'a [ast::InputValueDefinition],
    on_applied: &mut impl FnMut(&'a str),
) {
    for val in values {
        visit_directives(&val.directives, on_applied);
    }
}

#[inline]
fn visit_field_directives<'a>(
    fields: &'a [ast::FieldDefinition],
    on_applied: &mut impl FnMut(&'a str),
) {
    for field in fields {
        visit_directives(&field.directives, on_applied);
        visit_input_value_directives(&field.arguments, on_applied);
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn visit_type_def_directives<'a>(
    td: &'a ast::TypeDefinition,
    on_applied: &mut impl FnMut(&'a str),
) {
    match td {
        ast::TypeDefinition::Scalar(s) => visit_directives(&s.directives, on_applied),
        ast::TypeDefinition::Object(o) => {
            visit_directives(&o.directives, on_applied);
            visit_field_directives(&o.fields, on_applied);
        }
        ast::TypeDefinition::Interface(i) => {
            visit_directives(&i.directives, on_applied);
            visit_field_directives(&i.fields, on_applied);
        }
        ast::TypeDefinition::Union(u) => visit_directives(&u.directives, on_applied),
        ast::TypeDefinition::Enum(e) => {
            visit_directives(&e.directives, on_applied);
            for val in &e.values {
                visit_directives(&val.directives, on_applied);
            }
        }
        ast::TypeDefinition::InputObject(io) => {
            visit_directives(&io.directives, on_applied);
            visit_input_value_directives(&io.fields, on_applied);
        }
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn visit_type_ext_directives<'a>(te: &'a ast::TypeExtension, on_applied: &mut impl FnMut(&'a str)) {
    match te {
        ast::TypeExtension::Scalar(s) => visit_directives(&s.directives, on_applied),
        ast::TypeExtension::Object(o) => {
            visit_directives(&o.directives, on_applied);
            visit_field_directives(&o.fields, on_applied);
        }
        ast::TypeExtension::Interface(i) => {
            visit_directives(&i.directives, on_applied);
            visit_field_directives(&i.fields, on_applied);
        }
        ast::TypeExtension::Union(u) => visit_directives(&u.directives, on_applied),
        ast::TypeExtension::Enum(e) => {
            visit_directives(&e.directives, on_applied);
            for val in &e.values {
                visit_directives(&val.directives, on_applied);
            }
        }
        ast::TypeExtension::InputObject(io) => {
            visit_directives(&io.directives, on_applied);
            visit_input_value_directives(&io.fields, on_applied);
        }
    }
}

/// Merge federation `@link` directives in `docs` and automatically add missing
/// `import: [...]` entries for every bare Federation v2 directive applied in
/// `docs`.
///
/// - When `docs` contains no federation `@link`, returns `Ok(None)` and leaves
///   `docs` untouched.
/// - Merges multiple federation `@link` directives via
///   [`merge_federation_links`], selecting the highest compatible v2.x version
///   and validating namespace/purpose/alias compatibility.
/// - Walks all SDL locations via [`collect_applied_directives`] and appends
///   missing Federation directives belonging to the resolved v2.x catalog
///   ([`Link::import_used_federation_directives`]) in deterministic sorted
///   order, skipping any directive already declared as a user `directive @...`
///   definition in `docs` or already imported/aliased in `@link(import: [...])`.
/// - Rewrites `docs` in place whenever multiple federation `@link`s were
///   merged or new imports were added (dropping any `extend schema` definition
///   that becomes empty).
pub fn auto_import_federation_directives(
    docs: &mut [ast::Document],
) -> Result<Option<Link>, Vec<Diagnostic>> {
    merge_federation_links_in_documents_with(docs, LinkMerge::AutoImport)
}

pub(crate) fn rewrite_federation_links_in_docs(
    docs: &mut [ast::Document],
    link_directive_name: &str,
    merged: &Link,
) {
    let mut replaced_first = false;
    for doc in docs {
        let mut def_idx = 0;
        while def_idx < doc.definitions.len() {
            let mut drop_empty_ext = false;
            match &mut doc.definitions[def_idx] {
                ast::Definition::Schema(schema) => {
                    rewrite_schema_directives(
                        &mut schema.directives,
                        link_directive_name,
                        merged,
                        &mut replaced_first,
                    );
                }
                ast::Definition::SchemaExtension(ext) => {
                    let removed = rewrite_schema_directives(
                        &mut ext.directives,
                        link_directive_name,
                        merged,
                        &mut replaced_first,
                    );
                    if removed && ext.directives.is_empty() && ext.root_operation_types.is_empty() {
                        drop_empty_ext = true;
                    }
                }
                _ => {}
            }
            if drop_empty_ext {
                doc.definitions.remove(def_idx);
            } else {
                def_idx += 1;
            }
        }
    }
}

fn rewrite_schema_directives(
    directives: &mut Vec<ast::Directive>,
    link_directive_name: &str,
    merged: &Link,
    replaced_first: &mut bool,
) -> bool {
    let mut removed_any = false;
    let mut i = 0;
    while i < directives.len() {
        let is_fed_link = directives[i].name.as_str() == link_directive_name
            && UrlKind::of(&directives[i]).0 == UrlKind::Federation;
        if is_fed_link {
            if *replaced_first {
                directives.remove(i);
                removed_any = true;
            } else {
                directives[i] = merged.to_directive(link_directive_name);
                *replaced_first = true;
                i += 1;
            }
        } else {
            i += 1;
        }
    }
    removed_any
}
