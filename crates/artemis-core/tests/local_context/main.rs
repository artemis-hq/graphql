//! Subtree-scoped `LocalContext` suites: propagation, state machine, `@stream`,
//! and subscriptions.

#[path = "../common/mod.rs"]
mod common;

use artemis_core::{OrderedMap, Value};

pub(crate) use common::block_on;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Tenant(pub(crate) String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Locale(pub(crate) String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ItemTag(pub(crate) String);

pub(crate) fn empty_obj() -> Value {
    Value::Object(OrderedMap::new())
}

mod propagation;
mod states;
mod stream;
mod subscription;
