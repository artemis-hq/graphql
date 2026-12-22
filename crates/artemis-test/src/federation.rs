//! Federation helpers: `_entities` with representations, `_service { sdl }`
//! and a check that the served SDL is the loaded one.

use std::fmt;

use artemis_core::{TypeDef, Value};
use artemis_server::{FEDERATED_TRACING_EXTENSION_KEY, Ftv1DecodeError, Ftv1Trace, decode_ftv1};

use crate::response::TestResponse;
use crate::tester::{TestRequest, Tester};

const INLINE_FIELDS: usize = 4;
type FieldEntry = (String, Value);

#[allow(clippy::large_enum_variant)]
#[derive(Clone)]
enum RepFields {
    Inline {
        buf: [Option<FieldEntry>; INLINE_FIELDS],
        len: u8,
    },
    Heap(Vec<FieldEntry>),
}

impl RepFields {
    fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => usize::from(*len),
            Self::Heap(v) => v.len(),
        }
    }

    fn iter(&self) -> impl Iterator<Item = &FieldEntry> {
        let (inline, heap): (&[Option<FieldEntry>], &[FieldEntry]) = match self {
            Self::Inline { buf, len } => (&buf[..usize::from(*len)], &[]),
            Self::Heap(v) => (&[], v.as_slice()),
        };
        inline.iter().flatten().chain(heap.iter())
    }
}

/// An entity representation (`_Any`): `__typename` and key fields, as the
/// router sends them to `_entities`.
///
/// ```
/// use artemis_test::EntityRepresentation;
///
/// let rep = EntityRepresentation::new("Product").field("sku", "apollo-1");
/// assert_eq!(
///     rep.into_value().to_json_string(),
///     r#"{"__typename":"Product","sku":"apollo-1"}"#
/// );
/// ```
#[derive(Clone)]
#[must_use]
pub struct EntityRepresentation {
    /// In the order added, repeats included (`Debug` and `==` show them;
    /// `into_value` keeps a repeated key's first position and last value).
    fields: RepFields,
}

impl fmt::Debug for EntityRepresentation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        struct Fields<'a>(&'a RepFields);
        impl fmt::Debug for Fields<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_list().entries(self.0.iter()).finish()
            }
        }
        f.debug_struct("EntityRepresentation")
            .field("fields", &Fields(&self.fields))
            .finish()
    }
}

impl PartialEq for EntityRepresentation {
    fn eq(&self, other: &Self) -> bool {
        self.fields.len() == other.fields.len() && self.fields.iter().eq(other.fields.iter())
    }
}

impl EntityRepresentation {
    /// A representation of the entity type `typename`.
    pub fn new(typename: &str) -> Self {
        Self {
            fields: RepFields::Inline {
                buf: [
                    Some(("__typename".to_owned(), Value::from(typename))),
                    None,
                    None,
                    None,
                ],
                len: 1,
            },
        }
    }

    /// Add a key (or `@requires`d) field; nested keys take a
    /// [`Value::object`].
    pub fn field(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        let entry = (name.into(), value.into());
        match &mut self.fields {
            RepFields::Inline { buf, len } if usize::from(*len) < INLINE_FIELDS => {
                buf[usize::from(*len)] = Some(entry);
                *len += 1;
            }
            RepFields::Inline { buf, len } => {
                let mut vec = Vec::with_capacity(INLINE_FIELDS * 2);
                for slot in &mut buf[..usize::from(*len)] {
                    if let Some(pair) = slot.take() {
                        vec.push(pair);
                    }
                }
                vec.push(entry);
                self.fields = RepFields::Heap(vec);
            }
            RepFields::Heap(vec) => vec.push(entry),
        }
        self
    }

    /// The representation as a GraphQL value.
    pub fn into_value(self) -> Value {
        match self.fields {
            RepFields::Inline { buf, len } => Value::object(
                buf.into_iter()
                    .take(usize::from(len))
                    .map(|slot| slot.expect("within len")),
            ),
            RepFields::Heap(vec) => Value::object(vec),
        }
    }
}

impl From<EntityRepresentation> for Value {
    fn from(rep: EntityRepresentation) -> Self {
        rep.into_value()
    }
}

/// The `_service { sdl }` query.
pub const SERVICE_SDL_QUERY: &str = "{ _service { sdl } }";

impl Tester {
    /// An `_entities` request for `representations`, selecting `selection`
    /// on each entity (`"... on Product { sku name }"`), with the
    /// representations as the `$representations` variable — the request a
    /// router sends.
    ///
    /// ```
    /// use artemis_server::{Server, Value};
    /// use artemis_test::{EntityRepresentation, Tester};
    ///
    /// let server = Server::builder()
    ///     .sdl(r#"
    ///         extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
    ///         type Query { ok: Boolean }
    ///         type Product @key(fields: "sku") { sku: ID! name: String }
    ///     "#)
    ///     .query("ok", |_| Ok(true))
    ///     .entity("Product", |_ctx, rep| {
    ///         let sku = rep.get("sku").cloned().unwrap_or(Value::Null);
    ///         Ok(Value::object([("sku", sku), ("name", Value::from("Lunar Module"))]))
    ///     })
    ///     .build()
    ///     .unwrap();
    /// let tester = Tester::new(server);
    ///
    /// let response = tester
    ///     .entities(
    ///         [EntityRepresentation::new("Product").field("sku", "apollo-1")],
    ///         "... on Product { name }",
    ///     )
    ///     .execute_blocking();
    /// response.assert_ok().assert_data(r#"{"_entities":[{"name":"Lunar Module"}]}"#);
    /// ```
    pub fn entities(
        &self,
        representations: impl IntoIterator<Item = EntityRepresentation>,
        selection: &str,
    ) -> TestRequest<'_> {
        let reps: Vec<Value> = representations
            .into_iter()
            .map(EntityRepresentation::into_value)
            .collect();
        self.entities_with_values(reps, selection)
    }

    fn entities_with_values(&self, reps: Vec<Value>, selection: &str) -> TestRequest<'_> {
        const PREFIX: &str =
            "query($representations: [_Any!]!) { _entities(representations: $representations) { ";
        const SUFFIX: &str = " } }";
        let mut query = String::with_capacity(PREFIX.len() + selection.len() + SUFFIX.len());
        query.push_str(PREFIX);
        query.push_str(selection);
        query.push_str(SUFFIX);
        self.query(query)
            .variable("representations", Value::List(reps))
    }

    /// The SDL the subgraph serves, queried through `_service { sdl }`.
    ///
    /// # Panics
    ///
    /// If the query fails (for example, the server is not a federation
    /// subgraph).
    #[track_caller]
    pub fn service_sdl(&self) -> impl Future<Output = String> + '_ {
        let location = std::panic::Location::caller();
        async move {
            let response = self.execute(SERVICE_SDL_QUERY).await;
            match response.try_get::<String>("_service.sdl") {
                Ok(sdl) if response.errors().is_empty() => sdl,
                _ => panic!("`_service {{ sdl }}` failed (at {location})\nresponse: {response:?}"),
            }
        }
    }

    /// Assert that the subgraph serves the SDL it was loaded from, and that
    /// its executable schema has the federation additions.
    ///
    /// - `_service { sdl }` is exactly the `loaded` documents (in load
    ///   order), each parsed and printed by `artemis-parser` — the user's
    ///   SDL, normalised, with none of the additions. Comparing printed
    ///   documents makes formatting and comments irrelevant.
    /// - The executable schema defines `_Any`, `_Service` and
    ///   `Query._service`, and — when the subgraph has a resolvable entity —
    ///   `_Entity` (with exactly those entities as members) and
    ///   `Query._entities`.
    ///
    /// # Panics
    ///
    /// On the first difference: the first line where the SDL differs, or
    /// the missing addition.
    #[track_caller]
    pub fn assert_subgraph_sdl<'a>(
        &'a self,
        loaded: &'a [&'a str],
    ) -> impl Future<Output = ()> + 'a {
        let location = std::panic::Location::caller();
        async move {
            let served = self.service_sdl().await;
            self.check_subgraph_sdl(&served, loaded, location);
        }
    }

    fn check_subgraph_sdl(
        &self,
        sdl_served: &str,
        loaded: &[&str],
        location: &std::panic::Location<'_>,
    ) {
        let mut expected = String::new();
        for (i, sdl) in loaded.iter().enumerate() {
            let doc = match artemis_parser::parse_type_system(sdl).into_result() {
                Ok(doc) => doc,
                Err(errors) => panic!(
                    "loaded document {i} does not parse (at {location}): {}",
                    errors[0].message
                ),
            };
            if i > 0 {
                expected.push('\n');
            }
            expected.push_str(&artemis_parser::print_document(&doc));
        }
        if sdl_served != expected {
            let line = sdl_served
                .lines()
                .zip(expected.lines())
                .position(|(a, b)| a != b)
                .unwrap_or_else(|| sdl_served.lines().count().min(expected.lines().count()));
            panic!(
                "`_service {{ sdl }}` differs from the loaded SDL at line {} (at {location})\n  expected: {:?}\n    served: {:?}\n--- served ---\n{sdl_served}\n--- expected ---\n{expected}",
                line + 1,
                expected.lines().nth(line).unwrap_or("<end>"),
                sdl_served.lines().nth(line).unwrap_or("<end>"),
            );
        }
        let server = self.server();
        let schema = server.schema();
        let missing = |what: &str| -> ! {
            panic!("the executable schema has no {what} (at {location})");
        };
        if !matches!(schema.type_def("_Any"), Some(TypeDef::Scalar(_))) {
            missing("`scalar _Any`");
        }
        if schema.type_def("_Service").is_none() {
            missing("`type _Service`");
        }
        let query = schema.query_type();
        if query.fields.get("_service").is_none() {
            missing("`Query._service`");
        }
        let metadata = server
            .federation_metadata()
            .unwrap_or_else(|| panic!("the server is not a federation subgraph (at {location})"));
        let mut entities: Vec<&str> = metadata
            .entity_union_members()
            .map(|e| e.name.as_str())
            .collect();
        entities.sort_unstable();
        if entities.is_empty() {
            if schema.type_def("_Entity").is_some() || query.fields.get("_entities").is_some() {
                panic!("`_Entity` / `_entities` exist without resolvable entities (at {location})");
            }
            return;
        }
        let Some(TypeDef::Union(union)) = schema.type_def("_Entity") else {
            missing("`union _Entity`");
        };
        let mut members: Vec<&str> = union.possible_types.iter().map(String::as_str).collect();
        members.sort_unstable();
        if members != entities {
            panic!(
                "`_Entity` members {members:?} are not the resolvable entities {entities:?} (at {location})"
            );
        }
        if query.fields.get("_entities").is_none() {
            missing("`Query._entities`");
        }
    }
}

impl TestResponse {
    /// The `_entities` list of an [`entities`](Tester::entities) response.
    ///
    /// # Panics
    ///
    /// If there is no `_entities` list in `data`.
    #[track_caller]
    pub fn entities(&self) -> &[Value] {
        self.get_ref("_entities")
    }

    /// Decode `extensions.ftv1` from this response if present.
    ///
    /// Returns `Ok(None)` when `extensions.ftv1` is absent.
    pub fn try_ftv1_trace(&self) -> Result<Option<Ftv1Trace>, Ftv1DecodeError> {
        let Some(value) = self
            .response()
            .extensions
            .get(FEDERATED_TRACING_EXTENSION_KEY)
        else {
            return Ok(None);
        };
        let encoded = value.as_str().ok_or(Ftv1DecodeError::InvalidBase64(
            "extensions.ftv1 must be a string",
        ))?;
        decode_ftv1(encoded).map(Some)
    }

    /// Decode `extensions.ftv1` from this response.
    ///
    /// # Panics
    ///
    /// If `extensions.ftv1` is missing, not a string, or cannot be decoded.
    #[track_caller]
    pub fn ftv1_trace(&self) -> Ftv1Trace {
        match self.try_ftv1_trace() {
            Ok(Some(trace)) => trace,
            Ok(None) => panic!(
                "the response has no `extensions.{FEDERATED_TRACING_EXTENSION_KEY}` trace\nresponse: {self:?}"
            ),
            Err(err) => panic!(
                "failed to decode `extensions.{FEDERATED_TRACING_EXTENSION_KEY}`: {err}\nresponse: {self:?}"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entity_representation_inline_and_heap_spill_preserve_debug_eq_and_dedup() {
        // Inline path (<= 4 fields) with duplicate key.
        let inline_dup = EntityRepresentation::new("Product")
            .field("sku", "a")
            .field("sku", "b");
        assert_eq!(
            format!("{inline_dup:?}"),
            r#"EntityRepresentation { fields: [("__typename", String("Product")), ("sku", String("a")), ("sku", String("b"))] }"#
        );
        assert_ne!(
            inline_dup,
            EntityRepresentation::new("Product").field("sku", "b")
        );
        assert_eq!(
            inline_dup.clone().into_value().to_json_string(),
            r#"{"__typename":"Product","sku":"b"}"#
        );

        // Heap spill path (> 4 fields).
        let spilled = EntityRepresentation::new("User")
            .field("a", 1)
            .field("b", 2)
            .field("c", 3)
            .field("d", 4)
            .field("a", 5);
        assert_eq!(
            spilled.clone().into_value().to_json_string(),
            r#"{"__typename":"User","a":5,"b":2,"c":3,"d":4}"#
        );
        assert_eq!(spilled, spilled.clone());
    }
}
