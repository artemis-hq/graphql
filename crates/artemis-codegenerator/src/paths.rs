//! How generated code names the runtime items it uses.
//!
//! Generated code imports `artemis_server`'s items by their short names
//! (`Value`, `Error`, `Ctx`, ...) for readability. When a generated type
//! takes one of those names — a GraphQL type called `Value`, `Error` or
//! `Option` — the item is written with its full path instead, so schema
//! names never break the generated code.

use std::cell::Cell;
use std::collections::BTreeSet;

/// A runtime item generated code refers to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Rt {
    Option,
    Vec,
    String,
    Box,
    Result,
    Send,
    Sync,
    Any,
    Future,
    Arc,
    Value,
    Error,
    Ctx,
    EntityCtx,
    AsyncFieldResolver,
    AsyncStreamResolver,
    AsyncEntityResolver,
    TypedObject,
    ObjectField,
    AsFieldValue,
    TakeFieldValue,
    FromValue,
    IntoValue,
    IntoEvent,
    Stream,
    StreamItem,
    Registration,
    Representation,
    ServerBuilder,
    OrderedMap,
    InputField,
    InputFieldOrElse,
    InputObject,
    ObjectFieldHelper,
    EnumValue,
    UnknownEnumValue,
    Codegen,
}

impl Rt {
    const ALL: [Self; 37] = [
        Self::Option,
        Self::Vec,
        Self::String,
        Self::Box,
        Self::Result,
        Self::Send,
        Self::Sync,
        Self::Any,
        Self::Future,
        Self::Arc,
        Self::Value,
        Self::Error,
        Self::Ctx,
        Self::EntityCtx,
        Self::AsyncFieldResolver,
        Self::AsyncStreamResolver,
        Self::AsyncEntityResolver,
        Self::TypedObject,
        Self::ObjectField,
        Self::AsFieldValue,
        Self::TakeFieldValue,
        Self::FromValue,
        Self::IntoValue,
        Self::IntoEvent,
        Self::Stream,
        Self::StreamItem,
        Self::Registration,
        Self::Representation,
        Self::ServerBuilder,
        Self::OrderedMap,
        Self::InputField,
        Self::InputFieldOrElse,
        Self::InputObject,
        Self::ObjectFieldHelper,
        Self::EnumValue,
        Self::UnknownEnumValue,
        Self::Codegen,
    ];

    /// The short name, the full path, and whether the short name needs a
    /// `use` (prelude items do not).
    const fn spec(self) -> (&'static str, &'static str, bool) {
        match self {
            Self::Option => ("Option", "::core::option::Option", false),
            Self::Vec => ("Vec", "::std::vec::Vec", false),
            Self::String => ("String", "::std::string::String", false),
            Self::Box => ("Box", "::std::boxed::Box", false),
            Self::Result => ("Result", "::core::result::Result", false),
            Self::Send => ("Send", "::core::marker::Send", false),
            Self::Sync => ("Sync", "::core::marker::Sync", false),
            Self::Any => ("Any", "::std::any::Any", true),
            Self::Future => ("Future", "::std::future::Future", true),
            Self::Arc => ("Arc", "::std::sync::Arc", true),
            Self::Value => ("Value", "::artemis_server::Value", true),
            Self::Error => ("Error", "::artemis_server::Error", true),
            Self::Ctx => ("Ctx", "::artemis_server::Ctx", true),
            Self::EntityCtx => ("EntityCtx", "::artemis_server::EntityCtx", true),
            Self::AsyncFieldResolver => (
                "AsyncFieldResolver",
                "::artemis_server::AsyncFieldResolver",
                true,
            ),
            Self::AsyncStreamResolver => (
                "AsyncStreamResolver",
                "::artemis_server::AsyncStreamResolver",
                true,
            ),
            Self::AsyncEntityResolver => (
                "AsyncEntityResolver",
                "::artemis_server::AsyncEntityResolver",
                true,
            ),
            Self::TypedObject => ("TypedObject", "::artemis_server::TypedObject", true),
            Self::ObjectField => ("ObjectField", "::artemis_server::ObjectField", true),
            Self::AsFieldValue => ("AsFieldValue", "::artemis_server::AsFieldValue", true),
            Self::TakeFieldValue => ("TakeFieldValue", "::artemis_server::TakeFieldValue", true),
            Self::FromValue => ("FromValue", "::artemis_server::FromValue", true),
            Self::IntoValue => ("IntoValue", "::artemis_server::IntoValue", true),
            Self::IntoEvent => ("IntoEvent", "::artemis_server::IntoEvent", true),
            Self::Stream => ("Stream", "::artemis_server::stream::Stream", true),
            Self::StreamItem => ("StreamItem", "::artemis_server::StreamItem", true),
            Self::Registration => ("Registration", "::artemis_server::Registration", true),
            Self::Representation => ("Representation", "::artemis_server::Representation", true),
            Self::ServerBuilder => ("ServerBuilder", "::artemis_server::ServerBuilder", true),
            Self::OrderedMap => ("OrderedMap", "::artemis_server::OrderedMap", true),
            Self::InputField => ("input_field", "::artemis_server::input_field", true),
            Self::InputFieldOrElse => (
                "input_field_or_else",
                "::artemis_server::input_field_or_else",
                true,
            ),
            Self::InputObject => ("input_object", "::artemis_server::input_object", true),
            Self::ObjectFieldHelper => ("object_field", "::artemis_server::object_field", true),
            Self::EnumValue => ("enum_value", "::artemis_server::enum_value", true),
            Self::UnknownEnumValue => (
                "unknown_enum_value",
                "::artemis_server::unknown_enum_value",
                true,
            ),
            Self::Codegen => ("__cg", "::artemis_server::__codegen", true),
        }
    }
}

/// Runtime item names for one generated module, recording which ones the
/// code used so only those are imported.
#[derive(Debug)]
pub(crate) struct Paths {
    qualified: u64,
    used: Cell<u64>,
}

impl Paths {
    /// Short names unless `taken` (the generated type and function names)
    /// contains them.
    pub(crate) fn new(taken: impl Fn(&str) -> bool) -> Self {
        let mut qualified = 0u64;
        for rt in Rt::ALL {
            if taken(rt.spec().0) {
                qualified |= 1u64 << (rt as usize);
            }
        }
        Self {
            qualified,
            used: Cell::new(0),
        }
    }

    /// The name to write for `rt` (and record that it is used).
    pub(crate) fn get(&self, rt: Rt) -> &'static str {
        let bit = 1u64 << (rt as usize);
        self.used.set(self.used.get() | bit);
        let (short, full, _) = rt.spec();
        if self.qualified & bit != 0 {
            full
        } else {
            short
        }
    }

    /// Record that `rt` will be used by the emitter.
    #[inline]
    pub(crate) fn mark(&self, rt: Rt) {
        self.used.set(self.used.get() | (1u64 << (rt as usize)));
    }

    #[cfg(debug_assertions)]
    pub(crate) fn used_bits(&self) -> u64 {
        self.used.get()
    }

    /// The `use` lines for the short names used.
    pub(crate) fn uses(&self) -> Vec<String> {
        let used = self.used.get();
        let mut server = BTreeSet::new();
        let mut std = Vec::new();
        for rt in Rt::ALL {
            let bit = 1u64 << (rt as usize);
            let (short, full, import) = rt.spec();
            if used & bit == 0 || !import {
                continue;
            }
            if self.qualified & bit != 0 {
                // Conversion traits are used with method syntax, so they
                // must be in scope even when their name is taken.
                if matches!(rt, Rt::FromValue | Rt::IntoValue) {
                    std.push(format!("use artemis_server::{short} as _;"));
                }
                continue;
            }
            if matches!(rt, Rt::Codegen) {
                std.push("use artemis_server::__codegen as __cg;".to_owned());
            } else if let Some(name) = full.strip_prefix("::artemis_server::") {
                server.insert(name);
            } else {
                std.push(format!("use {};", full.trim_start_matches("::")));
            }
        }
        std.sort();
        if !server.is_empty() {
            let items: Vec<_> = server.into_iter().collect();
            std.push(format!("use artemis_server::{{{}}};", items.join(", ")));
        }
        std
    }
}
