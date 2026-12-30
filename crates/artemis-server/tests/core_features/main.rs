//! Core server features: registration, verification, context/DI, dataloaders,
//! errors, custom scalars/directives, local context, end-to-end, and build
//! lifecycle states.

#[path = "../common/mod.rs"]
mod common;

mod composite_dispatcher;
mod context;
mod dataloader;
mod dataloader_try_observer;
mod end_to_end;
mod errors;
mod implicit_states;
mod local_context;
mod local_context_states;
mod registration;
mod request_scope_states;
mod scalars_directives;
mod sdl_export_and_default_sdl;
mod sdl_index_states;
mod verification;
mod wire_schema;
