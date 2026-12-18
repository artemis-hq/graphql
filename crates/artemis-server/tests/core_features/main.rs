//! Core server features: registration, verification, context/DI, dataloaders,
//! errors, custom scalars/directives, local context, end-to-end, and build
//! lifecycle states.

#[path = "../common/mod.rs"]
mod common;

mod context;
mod dataloader;
mod end_to_end;
mod errors;
mod implicit_states;
mod local_context;
mod local_context_states;
mod registration;
mod scalars_directives;
mod verification;
