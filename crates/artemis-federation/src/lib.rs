//! Apollo Federation v2 subgraph support for Artemis (the `federation-jvm`
//! analog).
//!
//! Given a subgraph's SDL, `artemis-federation`:
//!
//! - resolves [`@link`](link) applications: the federation version, imports,
//!   renames (`{ name: "@key", as: "@primaryKey" }`) and namespaces
//!   (`@federation__shareable`, `@link(as: "fed")`); a schema without a
//!   federation `@link` is treated as a federation v1 subgraph;
//! - adds the federation directive and scalar definitions of the linked
//!   version ([`spec`]), plus `_Any`, `_Service`, `_Entity` (only when there
//!   are resolvable entities — `@key(resolvable: false)` types are excluded),
//!   `Query._service`, and `Query._entities` ([`transform`]);
//! - validates `@key`, `@requires` and `@provides` field sets against the
//!   schema ([`FieldSet`]), unknown directives, and `@composeDirective`;
//! - routes `_entities` representations by `__typename` to per-type
//!   [`EntityResolver`]s, one batch per type, returning results in
//!   representation order with per-representation errors.
//!
//! The result is a plain [`artemis_core::Schema`], executed with
//! [`artemis_core::execute`]. Composition and query planning are the
//! router's job and out of scope.
//!
//! # Example
//!
//! ```
//! use artemis_core::{ExecutionRequest, Value, execute};
//! use artemis_federation::SubgraphBuilder;
//!
//! let subgraph = SubgraphBuilder::new()
//!     .add_sdl(r#"
//!         extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
//!         type Query { me: User }
//!         type User @key(fields: "id") { id: ID! name: String }
//!     "#)
//!     .sync_entity_resolver("User", |_ctx, rep| {
//!         let id = rep.get("id").cloned().unwrap_or(Value::Null);
//!         Ok(Value::object([("id", id), ("name", Value::from("Ada"))]))
//!     })
//!     .build()
//!     .expect("valid subgraph");
//!
//! let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
//! let run = |query: &str| rt.block_on(execute(subgraph.schema(), ExecutionRequest::new(query)));
//! assert_eq!(
//!     run(r#"{ _entities(representations: [{ __typename: "User", id: "1" }]) { ... on User { name } } }"#)
//!         .data.unwrap().to_json_string(),
//!     r#"{"_entities":[{"name":"Ada"}]}"#
//! );
//! // `_service { sdl }` serves the subgraph's own SDL for composition.
//! let data = run("{ _service { sdl } }").data.unwrap();
//! let service = data.as_object().and_then(|d| d.get("_service")).and_then(Value::as_object);
//! let sdl = service.and_then(|s| s.get("sdl")).and_then(Value::as_str).unwrap();
//! assert!(sdl.contains(r#"type User @key(fields: "id")"#), "{sdl}");
//! ```
//!
//! Most subgraphs are built through `artemis-server`, which uses this crate
//! when the SDL is a federation subgraph.

pub mod entity;
pub mod error;
pub mod field_set;
pub mod link;
pub mod metadata;
pub mod spec;
pub mod subgraph;
pub mod tracing;
pub mod transform;
mod validate;

pub use artemis_core::{
    CacheHint, FieldError, FnTypeResolver, RequestData, ResolveContext, SchemaValidationOptions,
    SelectedField, SelectionSetLookahead, SyncFieldResolver, SyncFieldResolverAdapter,
    TypeResolver, Value,
};
pub use entity::{
    AnyCoercer, AsyncBatchEntityResolver, EntityBatchResult, EntityContext, EntityResolver,
    EntityResolverRegistry, Representation, RepresentationEntityResolver, SyncEntityResolver,
    SyncScopedEntityResolver, coerce_any,
};
pub use error::{Diagnostic, DiagnosticCode, FederationError};
pub use field_set::{FederationValidationOptions, FieldSet, FieldSetSelection, FieldSetUsage};
pub use link::{
    Link, LinkImport, LinkPurpose, LinkUrl, Links, Version, auto_import_federation_directives,
    collect_applied_directives, merge_federation_links, merge_federation_links_in_documents,
};
pub use metadata::{EntityKey, EntityKind, EntityType, SubgraphMetadata};
pub use spec::{FederationDirective, FederationSpec, FederationType};
pub use subgraph::{Subgraph, SubgraphBuilder};
pub use tracing::{
    ErrorTransformFn, FEDERATED_TRACING_EXTENSION_KEY, FEDERATED_TRACING_HEADER_NAME,
    FEDERATED_TRACING_HEADER_VALUE, FederatedTracingErrorPolicy, FederatedTracingInstrumentation,
    FederatedTracingOptions, FederatedTracingRequest, Ftv1DecodeError, Ftv1Error, Ftv1Location,
    Ftv1Node, Ftv1NodeId, Ftv1Timestamp, Ftv1Trace, ShouldTraceFieldFn, ShouldTraceFn, decode_ftv1,
    decode_ftv1_bytes,
};
pub use transform::TransformedSubgraph;
