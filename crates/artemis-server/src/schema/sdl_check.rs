//! Compile-time SDL type checking support for `artemis-schema-first`.
//!
//! When a macro has a schema configured (`schema = "..."` or
//! `[package.metadata.artemis] schema`), it emits zero-cost `const _: ()`
//! assertions calling [`assert_sdl_output`], [`assert_sdl_input`],
//! [`assert_sdl_stream_output`], [`assert_sdl_union_member`], or
//! [`assert_sdl_interface_member`]. Rust's type checker verifies input/output
//! direction via [`SdlInput`] / [`SdlOutput`] / [`SdlStreamOutput`], and const
//! evaluation verifies that user-defined Rust types (including custom scalars,
//! objects, input objects, enums, unions, and interfaces) match the SDL's
//! named GraphQL type.

use artemis_core::{OrderedMap, ResolvedValue, Stream, Value};

use crate::WithLocal;

use super::types::{InputType, ResolverOutput};

/// The kind of a GraphQL named type in the SDL, used by compile-time SDL
/// assertions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SdlTypeKind {
    /// Built-in or custom `scalar`.
    Scalar,
    /// `enum`.
    Enum,
    /// `type` (object).
    Object,
    /// `interface`.
    Interface,
    /// `union`.
    Union,
    /// `input` (input object).
    InputObject,
}

/// Compile-time SDL output-type metadata for a Rust type.
///
/// Implemented automatically for every [`ResolverOutput`] (all
/// [`OutputType`](super::OutputType) types and [`WithLocal`] combinations),
/// `Result<T, E>` where `T: SdlOutput`, and the dynamic wildcard types
/// ([`Value`], [`OrderedMap<String, Value>`], [`ResolvedValue`]) plus standard
/// container wrappers around them.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be used as a GraphQL output type",
    label = "expected a GraphQL output type (`OutputType`, `ResolverOutput`, or `Value`)",
    note = "derive `SimpleObject`, `Enum`, `Scalar`, `Union`, or `Interface`, implement `GraphQLType + OutputType`, or opt out with `#[graphql(unchecked)]`"
)]
pub trait SdlOutput {
    /// The named GraphQL type at compile time, when statically known.
    const SDL_TYPE_NAME: Option<&'static str>;

    /// Whether this type is a dynamic wildcard (`Value`, `OrderedMap`,
    /// `ResolvedValue`) that matches any GraphQL output type.
    const IS_WILDCARD: bool = false;
}

/// Compile-time SDL input-type metadata for a Rust type.
///
/// Implemented automatically for every [`InputType`] and the dynamic wildcard
/// types ([`Value`], [`OrderedMap<String, Value>`]) plus standard container
/// wrappers around them.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be used as a GraphQL input type",
    label = "expected a GraphQL input type (`InputType`, or `Value`)",
    note = "derive `InputObject`, `Enum`, or `Scalar`, implement `GraphQLType + InputType`, or opt out with `#[graphql(unchecked)]`"
)]
pub trait SdlInput {
    /// The named GraphQL type at compile time, when statically known.
    const SDL_TYPE_NAME: Option<&'static str>;

    /// Whether this type is a dynamic wildcard (`Value`, `OrderedMap`) that
    /// matches any GraphQL input type.
    const IS_WILDCARD: bool = false;
}

/// Compile-time SDL output-type metadata for a [`Stream`] type, inspecting
/// `S::Item` (including unwrapping `Result<T, E>`).
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be used as a GraphQL output stream",
    label = "expected a `Stream` whose item implements `SdlOutput` (or `Result<T, E>` where `T: SdlOutput`)",
    note = "derive `SimpleObject`, `Enum`, `Scalar`, `Union`, or `Interface` for the item type, implement `GraphQLType + OutputType`, or opt out with `#[graphql(unchecked)]`"
)]
pub trait SdlStreamOutput {
    /// The named GraphQL type of each stream item at compile time, when
    /// statically known.
    const SDL_TYPE_NAME: Option<&'static str>;

    /// Whether each stream item is a dynamic wildcard (`Value`, `OrderedMap`,
    /// `ResolvedValue`).
    const IS_WILDCARD: bool;
}

impl<T: ResolverOutput> SdlOutput for T {
    const SDL_TYPE_NAME: Option<&'static str> = T::SDL_TYPE_NAME;
}

impl<T: SdlOutput, E> SdlOutput for Result<T, E> {
    const SDL_TYPE_NAME: Option<&'static str> = T::SDL_TYPE_NAME;
    const IS_WILDCARD: bool = T::IS_WILDCARD;
}

impl<T: InputType> SdlInput for T {
    const SDL_TYPE_NAME: Option<&'static str> = T::SDL_TYPE_NAME;
}

impl<S> SdlStreamOutput for S
where
    S: Stream,
    S::Item: SdlOutput,
{
    const SDL_TYPE_NAME: Option<&'static str> = <S::Item as SdlOutput>::SDL_TYPE_NAME;
    const IS_WILDCARD: bool = <S::Item as SdlOutput>::IS_WILDCARD;
}

macro_rules! impl_wildcard_output {
    ($($ty:ty),* $(,)?) => {
        $(
            impl SdlOutput for $ty {
                const SDL_TYPE_NAME: Option<&'static str> = None;
                const IS_WILDCARD: bool = true;
            }
        )*
    };
}

macro_rules! impl_wildcard_input {
    ($($ty:ty),* $(,)?) => {
        $(
            impl SdlInput for $ty {
                const SDL_TYPE_NAME: Option<&'static str> = None;
                const IS_WILDCARD: bool = true;
            }
        )*
    };
}

macro_rules! impl_wildcard_containers_output {
    ($base:ty) => {
        impl_wildcard_output!(
            $base,
            Option<$base>,
            Vec<$base>,
            Option<Vec<$base>>,
            Vec<Option<$base>>,
            Option<Vec<Option<$base>>>,
            Vec<Vec<$base>>,
            Option<Vec<Vec<$base>>>,
            Box<$base>,
            Option<Box<$base>>,
            WithLocal<$base>,
            Option<WithLocal<$base>>,
            Vec<WithLocal<$base>>,
            Option<Vec<WithLocal<$base>>>,
            Vec<Option<WithLocal<$base>>>,
            Option<Vec<Option<WithLocal<$base>>>>,
            Vec<Vec<WithLocal<$base>>>,
            Option<Vec<Vec<WithLocal<$base>>>>,
        );
    };
}

macro_rules! impl_wildcard_containers_input {
    ($base:ty) => {
        impl_wildcard_input!(
            $base,
            Option<$base>,
            Vec<$base>,
            Option<Vec<$base>>,
            Vec<Option<$base>>,
            Option<Vec<Option<$base>>>,
            Vec<Vec<$base>>,
            Option<Vec<Vec<$base>>>,
            Box<$base>,
            Option<Box<$base>>,
        );
    };
}

impl_wildcard_containers_output!(Value);
impl_wildcard_containers_output!(OrderedMap<String, Value>);
impl_wildcard_containers_output!(ResolvedValue);

impl_wildcard_containers_input!(Value);
impl_wildcard_containers_input!(OrderedMap<String, Value>);

// ---------------------------------------------------------------------------
// Compile-time string comparison & diagnostic buffer (no `unsafe`)
// ---------------------------------------------------------------------------

const fn str_eq(a: &str, b: &str) -> bool {
    let a = a.as_bytes();
    let b = b.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

const fn is_builtin_scalar(name: &str) -> bool {
    str_eq(name, "Int")
        || str_eq(name, "Float")
        || str_eq(name, "String")
        || str_eq(name, "Boolean")
        || str_eq(name, "ID")
}

const fn matches_any(actual: &str, allowed: &[&str]) -> bool {
    let mut i = 0;
    while i < allowed.len() {
        if str_eq(actual, allowed[i]) {
            return true;
        }
        i += 1;
    }
    false
}

const fn is_compatible(
    actual: &str,
    expected: &str,
    kind: SdlTypeKind,
    is_output: bool,
    allowed_concrete: &[&str],
) -> bool {
    if str_eq(actual, expected) {
        return true;
    }
    match kind {
        SdlTypeKind::Scalar => {
            if str_eq(expected, "ID") {
                if is_output {
                    str_eq(actual, "String") || str_eq(actual, "Int")
                } else {
                    str_eq(actual, "String")
                }
            } else if str_eq(expected, "Float") {
                is_output && str_eq(actual, "Int")
            } else if is_builtin_scalar(expected) {
                false
            } else {
                // Custom scalar: allow Rust built-in scalar primitives (the
                // schema-first escape hatch), while rejecting other named
                // GraphQL types (e.g. `DateTime` where `Decimal` is expected).
                is_builtin_scalar(actual)
            }
        }
        SdlTypeKind::Enum => str_eq(actual, "String"),
        SdlTypeKind::Union | SdlTypeKind::Interface => {
            is_output && matches_any(actual, allowed_concrete)
        }
        SdlTypeKind::Object | SdlTypeKind::InputObject => false,
    }
}

struct ConstBuf {
    bytes: [u8; 1024],
    len: usize,
}

impl ConstBuf {
    const fn new() -> Self {
        Self {
            bytes: [0; 1024],
            len: 0,
        }
    }

    const fn push_str(&mut self, s: &str) {
        let b = s.as_bytes();
        if self.len + b.len() > self.bytes.len() {
            return;
        }
        let mut i = 0;
        while i < b.len() {
            self.bytes[self.len] = b[i];
            self.len += 1;
            i += 1;
        }
    }

    const fn push_list(&mut self, items: &[&str]) {
        let mut i = 0;
        while i < items.len() {
            if i > 0 {
                self.push_str(", ");
            }
            self.push_str("`");
            self.push_str(items[i]);
            self.push_str("`");
            i += 1;
        }
    }

    const fn as_str(&self) -> &str {
        let (head, _) = self.bytes.split_at(self.len);
        match core::str::from_utf8(head) {
            Ok(s) => s,
            Err(_) => "SDL type mismatch",
        }
    }
}

const fn check_named(
    actual_opt: Option<&str>,
    is_wildcard: bool,
    coord: &str,
    expected: &str,
    kind: SdlTypeKind,
    is_output: bool,
    allowed_concrete: &[&str],
) {
    if is_wildcard {
        return;
    }
    let Some(actual) = actual_opt else {
        return;
    };
    if is_compatible(actual, expected, kind, is_output, allowed_concrete) {
        return;
    }
    let mut buf = ConstBuf::new();
    buf.push_str("SDL type mismatch on ");
    buf.push_str(coord);
    buf.push_str(": expected GraphQL type `");
    buf.push_str(expected);
    buf.push_str("`");
    if is_output && !allowed_concrete.is_empty() {
        match kind {
            SdlTypeKind::Union => {
                buf.push_str(" (or union member: ");
                buf.push_list(allowed_concrete);
                buf.push_str(")");
            }
            SdlTypeKind::Interface => {
                buf.push_str(" (or implementing type: ");
                buf.push_list(allowed_concrete);
                buf.push_str(")");
            }
            _ => {}
        }
    }
    buf.push_str(", found `");
    buf.push_str(actual);
    buf.push_str("`");
    panic!("{}", buf.as_str());
}

/// Compile-time assertion that output type `T` matches the SDL named type
/// `expected` (of kind `kind`).
pub const fn assert_sdl_output<T: SdlOutput>(
    coord: &str,
    expected: &str,
    kind: SdlTypeKind,
    allowed_concrete: &[&str],
) {
    check_named(
        T::SDL_TYPE_NAME,
        T::IS_WILDCARD,
        coord,
        expected,
        kind,
        true,
        allowed_concrete,
    );
}

/// Compile-time assertion that input type `T` matches the SDL named type
/// `expected` (of kind `kind`).
pub const fn assert_sdl_input<T: SdlInput>(coord: &str, expected: &str, kind: SdlTypeKind) {
    check_named(
        T::SDL_TYPE_NAME,
        T::IS_WILDCARD,
        coord,
        expected,
        kind,
        false,
        &[],
    );
}

/// Compile-time assertion that stream `S`'s item type matches the SDL named
/// output type `expected` (of kind `kind`).
pub const fn assert_sdl_stream_output<S: SdlStreamOutput>(
    coord: &str,
    expected: &str,
    kind: SdlTypeKind,
    allowed_concrete: &[&str],
) {
    check_named(
        S::SDL_TYPE_NAME,
        S::IS_WILDCARD,
        coord,
        expected,
        kind,
        true,
        allowed_concrete,
    );
}

/// Compile-time assertion that `T` (a `#[derive(Union)]` variant's inner type)
/// is an output type whose GraphQL name is one of `members` of `union_name`.
pub const fn assert_sdl_union_member<T: SdlOutput>(
    coord: &str,
    union_name: &str,
    members: &[&str],
) {
    if T::IS_WILDCARD {
        return;
    }
    let Some(actual) = T::SDL_TYPE_NAME else {
        return;
    };
    if matches_any(actual, members) {
        return;
    }
    let mut buf = ConstBuf::new();
    buf.push_str("SDL union mismatch on ");
    buf.push_str(coord);
    buf.push_str(": GraphQL type `");
    buf.push_str(actual);
    buf.push_str("` is not a member of union `");
    buf.push_str(union_name);
    buf.push_str("`");
    if members.is_empty() {
        buf.push_str(" (the union has no members in the schema)");
    } else {
        buf.push_str(" (expected one of: ");
        buf.push_list(members);
        buf.push_str(")");
    }
    panic!("{}", buf.as_str());
}

/// Compile-time assertion that `T` (a `#[derive(Interface)]` variant's inner
/// type) is an output type whose GraphQL object type implements
/// `interface_name` in the SDL.
pub const fn assert_sdl_interface_member<T: SdlOutput>(
    coord: &str,
    interface_name: &str,
    implementors: &[&str],
) {
    if T::IS_WILDCARD {
        return;
    }
    let Some(actual) = T::SDL_TYPE_NAME else {
        return;
    };
    if matches_any(actual, implementors) {
        return;
    }
    let mut buf = ConstBuf::new();
    buf.push_str("SDL interface mismatch on ");
    buf.push_str(coord);
    buf.push_str(": GraphQL type `");
    buf.push_str(actual);
    buf.push_str("` does not implement interface `");
    buf.push_str(interface_name);
    buf.push_str("`");
    if implementors.is_empty() {
        buf.push_str(" (no object type in the schema implements this interface)");
    } else {
        buf.push_str(" (expected one of: ");
        buf.push_list(implementors);
        buf.push_str(")");
    }
    panic!("{}", buf.as_str());
}
