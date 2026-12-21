//! Persisted operations, document cache, cache control, instrumentation,
//! parse/depth guards, and pipeline state suites.

#[path = "../common/mod.rs"]
mod common;

use artemis_server::{OrderedMap, Value, sha256_hex};

/// An instrumentation that observes nothing: installing it only moves
/// `Server::execute` off the persisted fast path onto the full chain.
pub(crate) struct Observer;

impl artemis_core::Instrumentation for Observer {
    fn phases(&self) -> artemis_core::InstrumentationPhases {
        artemis_core::InstrumentationPhases::NONE
    }
}

/// Build `extensions.persistedQuery` from raw `Value`s.
pub(crate) fn apq_exts_values(version: Value, hash: Value) -> OrderedMap<String, Value> {
    let mut pq = OrderedMap::new();
    pq.insert("version".to_owned(), version);
    pq.insert("sha256Hash".to_owned(), hash);
    let mut ext = OrderedMap::new();
    ext.insert("persistedQuery".to_owned(), Value::Object(pq));
    ext
}

/// Build `extensions.persistedQuery` with an explicit version and hex hash.
pub(crate) fn apq_exts(version: i64, hash: &str) -> OrderedMap<String, Value> {
    apq_exts_values(Value::Int(version), Value::from(hash))
}

/// Build v1 `extensions.persistedQuery` from a hex hash.
pub(crate) fn apq_hash_only(hash: &str) -> OrderedMap<String, Value> {
    apq_exts(1, hash)
}

/// Build v1 `extensions.persistedQuery` by hashing `query`.
pub(crate) fn apq(query: &str) -> OrderedMap<String, Value> {
    apq_hash_only(&sha256_hex(query.as_bytes()))
}

mod allowed_operations;
mod cache_control;
mod depth_guard;
mod document_cache;
mod instrumentation;
mod introspection;
mod parse_options;
mod persisted_operations;
mod pipeline_states;
