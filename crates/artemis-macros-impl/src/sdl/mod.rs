//! The SDL as the macros see it: loading schema files at expansion time
//! (from a `schema = "..."` argument or the crate's
//! `[package.metadata.artemis]`), parsing them with `artemis-parser`, and
//! an index of types, fields, arguments and enum values to check Rust code
//! against.

mod cache;
mod index;
mod manifest_toml;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};

use crate::args::{Args, Value};
use crate::emit;

use cache::{CrateConfig, crate_schema, load_cached};

pub(crate) use index::ResolvedRoot;
pub use index::{FieldInfo, InputInfo, Kind, Root, SchemaIndex, TypeInfo, TypeRef};
pub use manifest_toml::parse_crate_config;

/// A loaded schema: its index plus the files it came from (which the
/// expansion `include_str!`s so that Cargo rebuilds when they change).
#[derive(Clone)]
pub(crate) struct Schema {
    pub(crate) index: Arc<SchemaIndex>,
    pub(crate) files: Arc<Vec<PathBuf>>,
}

/// What one expansion checks against, and the files it read to decide:
/// the schema (if any) plus the Cargo.toml its location came from.
#[derive(Default)]
pub(crate) struct Loaded {
    /// The schema, when one is configured.
    pub(crate) schema: Option<Schema>,
    /// The crate's Cargo.toml, when the expansion consulted its
    /// `[package.metadata.artemis]` (found or not).
    manifest: Option<Arc<PathBuf>>,
}

impl Loaded {
    /// Emit `const _: &str = ::core::include_str!("...");` directly into `out`
    /// for every file the expansion depends on, so that changing one re-runs
    /// the macros (proc macros have no other way to declare file dependencies
    /// on stable Rust, and Cargo does not rebuild a crate when only its
    /// `[package.metadata]` changes).
    pub(crate) fn emit_tracking(&self, out: &mut TokenStream) {
        let span = Span::call_site();
        let files = self
            .manifest
            .iter()
            .map(Arc::as_ref)
            .chain(self.schema.iter().flat_map(|s| s.files.iter()))
            .filter_map(|f| f.to_str());
        for file in files {
            emit::ident(out, "const", span);
            emit::ident(out, "_", span);
            emit::punct(out, ':', Spacing::Alone, span);
            emit::punct(out, '&', Spacing::Alone, span);
            emit::ident(out, "str", span);
            emit::punct(out, '=', Spacing::Alone, span);
            emit::path(out, &["core", "include_str"], span);
            emit::punct(out, '!', Spacing::Alone, span);
            emit::group(out, Delimiter::Parenthesis, span, |g| {
                emit::str_lit(g, file, span);
            });
            emit::punct(out, ';', Spacing::Alone, span);
        }
    }
}

/// Where the schema comes from (`spec/SchemaSource.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Origin {
    /// `schema = ...` on the macro.
    Explicit,
    /// The crate's `[package.metadata.artemis] schema`.
    Crate,
}

/// How an expansion gets its schema: `Decide` in `spec/SchemaSource.tla`.
/// Carries the validated directory and crate config payload directly so
/// callers never unwrap `Option`s.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum Resolution<'a> {
    /// No SDL checks.
    Unchecked {
        /// Track Cargo.toml (adding a schema there must re-run the macro).
        manifest: Option<Arc<PathBuf>>,
    },
    /// Load the paths declared explicitly on the macro.
    LoadExplicit { manifest_dir: &'a Path },
    /// Load the paths configured in `[package.metadata.artemis] schema`.
    LoadCrate {
        manifest_dir: &'a Path,
        paths: Arc<[String]>,
        manifest: Arc<PathBuf>,
    },
    /// A compile error: the configuration of `Origin`.
    Error(ResolveError),
}

/// Why the schema cannot be located.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum ResolveError {
    /// `schema = ...` without `CARGO_MANIFEST_DIR` to resolve it against.
    NoManifestDir,
    /// Cargo.toml's `[package.metadata.artemis]` is invalid.
    Config(String),
}

/// `Decide` in `spec/SchemaSource.tla`: `read_config` is invoked only when
/// `Origin::Crate` has a `manifest_dir`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) fn decide_source<'a>(
    origin: Origin,
    manifest_dir: Option<&'a Path>,
    read_config: impl FnOnce(&'a Path) -> Result<CrateConfig, String>,
) -> Resolution<'a> {
    match origin {
        // An explicit schema is never silently skipped.
        Origin::Explicit => match manifest_dir {
            Some(dir) => Resolution::LoadExplicit { manifest_dir: dir },
            None => Resolution::Error(ResolveError::NoManifestDir),
        },
        Origin::Crate => match manifest_dir {
            Some(dir) => match read_config(dir) {
                Ok((None, manifest)) => Resolution::Unchecked {
                    manifest: Some(manifest),
                },
                Ok((Some(paths), manifest)) => Resolution::LoadCrate {
                    manifest_dir: dir,
                    paths,
                    manifest,
                },
                Err(err) => Resolution::Error(ResolveError::Config(err)),
            },
            None => Resolution::Unchecked { manifest: None },
        },
    }
}

/// Where a macro gets its schema from.
pub(crate) enum SchemaSource {
    /// `schema = "..."` (the common single-path case, avoiding a `Vec` alloc).
    ExplicitOne(String, Span),
    /// `schema = [..]` on the macro (paths relative to `CARGO_MANIFEST_DIR`).
    Explicit(Vec<String>, Span),
    /// No argument: the crate's `[package.metadata.artemis] schema`, if
    /// any.
    Crate(Span),
}

impl SchemaSource {
    /// The schema source of macro arguments `args` (`schema = ...`).
    pub(crate) fn from_args(args: &Args, default_span: Span) -> syn::Result<Self> {
        match args.get("schema") {
            None => Ok(Self::Crate(default_span)),
            Some(n) => match &n.value {
                Value::Str(s) => Ok(Self::ExplicitOne(s.value(), s.span())),
                Value::StrList(items, span) if !items.is_empty() => Ok(Self::Explicit(
                    items.iter().map(syn::LitStr::value).collect(),
                    *span,
                )),
                other => Err(syn::Error::new(
                    other.span(),
                    "`schema` takes a path or a list of paths (files or directories, \
                     relative to the crate's Cargo.toml), e.g. schema = \"schema/app.graphql\"",
                )),
            },
        }
    }

    /// Load the schema (`schema: None` when no schema is configured).
    pub(crate) fn load(&self) -> syn::Result<Loaded> {
        let manifest_dir = std::env::var_os("CARGO_MANIFEST_DIR").map(PathBuf::from);
        self.load_from(manifest_dir.as_deref())
    }

    /// [`load`](Self::load) with the crate directory given.
    pub(crate) fn load_from(&self, manifest_dir: Option<&Path>) -> syn::Result<Loaded> {
        let (origin, span) = match self {
            Self::ExplicitOne(_, span) | Self::Explicit(_, span) => (Origin::Explicit, *span),
            Self::Crate(span) => (Origin::Crate, *span),
        };
        match decide_source(origin, manifest_dir, crate_schema) {
            Resolution::Unchecked { manifest } => Ok(Loaded {
                schema: None,
                manifest,
            }),
            Resolution::Error(ResolveError::NoManifestDir) => Err(syn::Error::new(
                span,
                "`schema`: CARGO_MANIFEST_DIR is not set, so the path cannot be resolved \
                 (paths are relative to the crate's Cargo.toml; build with Cargo)",
            )),
            Resolution::Error(ResolveError::Config(err)) => Err(syn::Error::new(span, err)),
            Resolution::LoadExplicit { manifest_dir } => {
                let paths: &[String] = match self {
                    Self::ExplicitOne(path, _) => std::slice::from_ref(path),
                    Self::Explicit(paths, _) => paths.as_slice(),
                    Self::Crate(_) => &[],
                };
                let schema = load_cached(manifest_dir, paths)
                    .map_err(|e| syn::Error::new(span, format!("`schema`: {e}")))?;
                Ok(Loaded {
                    schema: Some(schema),
                    manifest: None,
                })
            }
            Resolution::LoadCrate {
                manifest_dir,
                paths,
                manifest,
            } => {
                let schema = load_cached(manifest_dir, &paths).map_err(|e| {
                    syn::Error::new(span, format!("[package.metadata.artemis] schema: {e}"))
                })?;
                Ok(Loaded {
                    schema: Some(schema),
                    manifest: Some(manifest),
                })
            }
        }
    }
}
