//! Schema directive wiring (the graphql-java `SchemaDirectiveWiring`
//! analog).
//!
//! A [`DirectiveWiring`] registered for `@name` is called once at build time
//! for every object field site the directive applies to:
//!
//! - fields carrying `@name` directly (`FIELD_DEFINITION`),
//! - arguments on those fields carrying `@name` (`ARGUMENT_DEFINITION`), and
//! - every field of an object type carrying `@name` (`OBJECT`).
//!
//! Each call receives the current [`FieldResolver`] (for fields without a
//! registered resolver, [`crate::PropertyResolver`]) and returns the resolver
//! to use, usually wrapping the inner one (see [`crate::MapResult`]).
//!
//! # Execution order
//!
//! Sites wrap from innermost to outermost in deterministic order:
//! `FIELD_DEFINITION` (in directive declaration order) ->
//! `ARGUMENT_DEFINITION` (in reverse argument and directive declaration order)
//! -> `OBJECT` (in directive declaration order).
//!
//! At runtime, wrapping flips the entry order, so requests enter from
//! outermost to innermost and exit in reverse:
//!
//! - **Request entry:** `Object` -> `Argument` (in argument declaration order,
//!   and directive declaration order per argument) -> `Field` ->
//!   `FieldResolver`
//! - **Response exit:** `FieldResolver` -> `Field` -> `Argument` -> `Object`
//!
//! Within the `OBJECT` and `FIELD_DEFINITION` groups the first-declared
//! directive wraps innermost, so on entry those run in *reverse* declaration
//! order (`@a @b` enters `@b` then `@a`); `ARGUMENT_DEFINITION` directives
//! enter in declaration order.
//!
//! As a result, an object-level authorization check runs before argument
//! rewriting, and both field-level directives and the field resolver see the
//! rewritten `ctx.arguments`. On a root subscription field the wrapped
//! resolver is the per-event resolver: the subscribe (source-stream) resolver
//! still sees the arguments as requested.
//!
//! # Async argument-rewriting example
//!
//! ```
//! use std::sync::Arc;
//!
//! use artemis_core::{FieldResolver, ResolveContext, ResolveFuture};
//! use artemis_server::{DirectiveSite, DirectiveTarget, Request, Server, Value};
//!
//! struct SkuRewriter {
//!     arg_name: String,
//!     inner: Arc<dyn FieldResolver>,
//! }
//!
//! impl FieldResolver for SkuRewriter {
//!     fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
//!         ResolveFuture::pending(async move {
//!             std::future::ready(()).await;
//!             let mut rewritten = ctx.arguments.clone();
//!             if let Some(display_sku) = rewritten.get(&self.arg_name).and_then(Value::as_str) {
//!                 let internal = format!("internal:{display_sku}");
//!                 rewritten.insert(self.arg_name.clone(), Value::from(internal));
//!             }
//!             self.inner.resolve(ctx.with_arguments(&rewritten)).await
//!         })
//!     }
//! }
//!
//! let server = Server::builder()
//!     .sdl(r#"
//!         directive @sku on ARGUMENT_DEFINITION
//!         type Query { productExperience(displaySku: String! @sku): String! }
//!     "#)
//!     .directive("sku", |site: &DirectiveSite<'_>, inner| {
//!         let arg = match site.location {
//!             DirectiveTarget::ArgumentDefinition => site.argument.expect("argument metadata"),
//!             _ => return Err(format!("@sku only supports arguments, not {}", site.coordinate())),
//!         };
//!         Ok(Arc::new(SkuRewriter {
//!             arg_name: arg.name.clone(),
//!             inner,
//!         }) as Arc<dyn FieldResolver>)
//!     })
//!     .query("productExperience", |ctx| ctx.arg::<String>("displaySku"))
//!     .build()
//!     .unwrap();
//!
//! let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
//! let resp = rt.block_on(
//!     server.execute(Request::new(r#"{ productExperience(displaySku: "ABC-1") }"#)),
//! );
//! assert_eq!(
//!     resp.data.unwrap().to_json_string(),
//!     r#"{"productExperience":"internal:ABC-1"}"#
//! );
//! ```

use std::sync::Arc;

use artemis_core::{AppliedDirective, FieldDef, FieldResolver, InputValueDef, Schema, Value};

use crate::context::{bad_arg_value, missing_arg};
use crate::error::Error;
use crate::value::FromValue;

/// Where a directive was applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectiveTarget {
    /// On the field definition itself (`FIELD_DEFINITION`).
    FieldDefinition,
    /// On an argument of the field definition (`ARGUMENT_DEFINITION`).
    ArgumentDefinition,
    /// On the object type that owns the field (`OBJECT`).
    Object,
}

/// One schema site a directive applies to, passed to [`DirectiveWiring`].
#[derive(Clone, Copy)]
pub struct DirectiveSite<'a> {
    /// The executable schema.
    pub schema: &'a Schema,
    /// The object type owning the field.
    pub type_name: &'a str,
    /// The field.
    pub field: &'a FieldDef,
    /// The argument carrying the directive when `location` is
    /// [`DirectiveTarget::ArgumentDefinition`]; `None` for
    /// [`DirectiveTarget::FieldDefinition`] and [`DirectiveTarget::Object`].
    pub argument: Option<&'a InputValueDef>,
    /// The directive application (name and arguments as written).
    pub directive: &'a AppliedDirective,
    /// Whether the directive is on the field, on one of its arguments, or on
    /// its owning object type.
    pub location: DirectiveTarget,
}

impl<'a> DirectiveSite<'a> {
    /// An argument of the directive application, as written in the SDL
    /// (directive defaults are not applied), as a raw [`Value`].
    pub fn arg_value(&self, name: &str) -> Option<&'a Value> {
        self.directive.arguments.get(name)
    }

    /// An argument of the directive application converted to `T` (directive
    /// defaults are not applied). An absent nullable argument converts to
    /// `None` for `Option<T>`.
    ///
    /// Public conversion errors (such as built-in type mismatches or
    /// [`Error::new`]) are wrapped with the argument name and
    /// `BAD_USER_INPUT`. Internal errors returned via `?` (where
    /// [`Error::is_internal`] is `true`) pass through unchanged so they flow
    /// through [`crate::ErrorPolicy`] if mapped later.
    pub fn arg<T: FromValue>(&self, name: &str) -> Result<T, Error> {
        match self.directive.arguments.get(name) {
            Some(v) => T::from_value(v).map_err(|e| bad_arg_value(name, e)),
            None => T::absent().ok_or_else(|| missing_arg(name)),
        }
    }

    /// Schema coordinate of this site: `Type.field` for field and object
    /// sites, or `Type.field(arg:)` for [`DirectiveTarget::ArgumentDefinition`]
    /// sites.
    pub fn coordinate(&self) -> String {
        match self.argument {
            Some(arg) => format!("{}.{}({}:)", self.type_name, self.field.name, arg.name),
            None => format!("{}.{}", self.type_name, self.field.name),
        }
    }
}

/// Wires a schema directive into the resolvers of the fields it applies to.
///
/// Return `Err(message)` to reject a site (bad arguments, unsupported
/// field type); the server then fails to build with a
/// `DIRECTIVE_WIRING_FAILED` diagnostic per rejected site.
///
/// Closures `Fn(&DirectiveSite, Arc<dyn FieldResolver>) -> Result<Arc<dyn
/// FieldResolver>, String>` implement this trait.
pub trait DirectiveWiring: Send + Sync + 'static {
    /// The resolver for `site`, given the one it would otherwise use.
    fn wire_field(
        &self,
        site: &DirectiveSite<'_>,
        resolver: Arc<dyn FieldResolver>,
    ) -> Result<Arc<dyn FieldResolver>, String>;
}

impl<F> DirectiveWiring for F
where
    F: Fn(&DirectiveSite<'_>, Arc<dyn FieldResolver>) -> Result<Arc<dyn FieldResolver>, String>
        + Send
        + Sync
        + 'static,
{
    fn wire_field(
        &self,
        site: &DirectiveSite<'_>,
        resolver: Arc<dyn FieldResolver>,
    ) -> Result<Arc<dyn FieldResolver>, String> {
        self(site, resolver)
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use artemis_core::SchemaBuilder;

    use super::*;
    use crate::error::{ErrorPolicy, INTERNAL_ERROR_MESSAGE, codes};

    #[derive(Debug)]
    struct DirectiveInput;

    impl FromValue for DirectiveInput {
        fn from_value(value: &Value) -> Result<Self, Error> {
            match value.as_str() {
                Some("io") => Err(io::Error::other("secret directive io").into()),
                Some("io_ext") => Err(Error::from(io::Error::other("secret directive ext"))
                    .with_extension("tag", Value::from("dir"))),
                Some("pub") => Err(Error::new("invalid directive input")),
                _ => Ok(Self),
            }
        }
    }

    #[test]
    fn directive_site_arg_preserves_internal_errors_and_formats_public_errors() {
        let schema = SchemaBuilder::new()
            .add_sdl(
                r#"
                directive @check(v: String) on FIELD_DEFINITION
                type Query {
                    a: String @check(v: "io")
                    b: String @check(v: "io_ext")
                    c: String @check(v: "pub")
                    d: String @check
                }
                "#,
            )
            .build()
            .unwrap();
        let query = schema.object_type("Query").unwrap();

        let make_site = |field_name: &str| {
            let field = query.fields.get(field_name).unwrap();
            DirectiveSite {
                schema: &schema,
                type_name: "Query",
                field,
                argument: None,
                directive: &field.directives[0],
                location: DirectiveTarget::FieldDefinition,
            }
        };

        let err_io = make_site("a").arg::<DirectiveInput>("v").unwrap_err();
        assert!(err_io.is_internal());
        assert_eq!(
            err_io.downcast_ref::<io::Error>().map(ToString::to_string),
            Some("secret directive io".to_owned())
        );

        let err_ext = make_site("b").arg::<DirectiveInput>("v").unwrap_err();
        assert!(err_ext.is_internal());
        let fe_ext = ErrorPolicy::default().map(err_ext);
        assert_eq!(fe_ext.message, INTERNAL_ERROR_MESSAGE);
        assert_eq!(
            fe_ext.extensions.get("code"),
            Some(&Value::from(codes::INTERNAL_SERVER_ERROR))
        );
        assert_eq!(fe_ext.extensions.get("tag"), Some(&Value::from("dir")));

        let err_pub = make_site("c").arg::<DirectiveInput>("v").unwrap_err();
        assert!(!err_pub.is_internal());
        let fe_pub = ErrorPolicy::default().map(err_pub);
        assert_eq!(fe_pub.message, "argument \"v\": invalid directive input");
        assert_eq!(
            fe_pub.extensions.get("code"),
            Some(&Value::from(codes::BAD_USER_INPUT))
        );

        let err_missing = make_site("d").arg::<DirectiveInput>("v").unwrap_err();
        assert!(!err_missing.is_internal());
        let fe_missing = ErrorPolicy::default().map(err_missing);
        assert_eq!(fe_missing.message, "missing argument \"v\"");
        assert_eq!(
            fe_missing.extensions.get("code"),
            Some(&Value::from(codes::BAD_USER_INPUT))
        );
    }
}
