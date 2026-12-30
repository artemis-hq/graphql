//! The repository's documentation, compiled: every Rust code block of the
//! root `README.md` and of `docs/*.md` is a doc test of this unpublished
//! crate. Run them with `cargo test -p artemis-docs --doc`.

// The guides are prose: names in them are not always code.
#![allow(clippy::doc_markdown)]

// Only the doc tests use the dependencies.
use artemis_axum as _;
use artemis_code_first as _;
use artemis_codegenerator as _;
use artemis_core as _;
use artemis_dataloader as _;
use artemis_federation as _;
use artemis_opentelemetry as _;
use artemis_parser as _;
use artemis_schema_first as _;
use artemis_server as _;
use artemis_test as _;
use axum as _;
use opentelemetry as _;
use opentelemetry_sdk as _;
use tokio as _;

#[doc = include_str!("../../README.md")]
pub mod readme {}
#[doc = include_str!("../README.md")]
pub mod index {}
#[doc = include_str!("../getting-started.md")]
pub mod getting_started {}
#[doc = include_str!("../resolvers.md")]
pub mod resolvers {}
#[doc = include_str!("../code-first.md")]
pub mod code_first {}
#[doc = include_str!("../http-and-context.md")]
pub mod http_and_context {}
#[doc = include_str!("../dataloaders.md")]
pub mod dataloaders {}
#[doc = include_str!("../federation.md")]
pub mod federation {}
#[doc = include_str!("../errors.md")]
pub mod errors {}
#[doc = include_str!("../scalars-and-directives.md")]
pub mod scalars_and_directives {}
#[doc = include_str!("../subscriptions.md")]
pub mod subscriptions {}
#[doc = include_str!("../incremental-delivery.md")]
pub mod incremental_delivery {}
#[doc = include_str!("../limits.md")]
pub mod limits {}
#[doc = include_str!("../document-cache.md")]
pub mod document_cache {}
#[doc = include_str!("../opentelemetry.md")]
pub mod opentelemetry_guide {}
#[doc = include_str!("../persisted-operations.md")]
pub mod persisted_operations {}
#[doc = include_str!("../testing.md")]
pub mod testing {}
#[doc = include_str!("../performance.md")]
pub mod performance {}
#[doc = include_str!("../specs.md")]
pub mod specs {}
#[doc = include_str!("../known-limitations.md")]
pub mod known_limitations {}
