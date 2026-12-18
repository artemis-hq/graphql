//! The incremental delivery response format: the one place that knows how
//! deferred and streamed results look on the wire.
//!
//! Implemented revision: the **current** format of the incremental delivery
//! proposal as graphql-js 17 (`experimentalExecuteIncrementally`) produces it,
//! with `pending` / `incremental` / `completed` / `hasNext`:
//!
//! ```json
//! {"data":{"hero":{"id":"1"}},"pending":[{"id":"0","path":["hero"],"label":"D"}],"hasNext":true}
//! {"incremental":[{"id":"0","data":{"name":"Luke"}}],"completed":[{"id":"0"}],"hasNext":false}
//! ```
//!
//! - The **initial payload** carries `data` (and `errors`), the `pending`
//!   deferred fragments and streams it announces, and `hasNext: true`.
//! - Every **subsequent payload** carries any of `pending` (newly announced
//!   work, e.g. a fragment nested in one that just completed), `incremental`
//!   (results: `data` + optional `subPath` for a deferred fragment, `items`
//!   for a stream, each with the `id` of a pending entry and its own
//!   `errors`), `completed` (finished ids, with `errors` when the fragment or
//!   stream failed as a whole), and `hasNext`; `hasNext: false` marks the
//!   last payload.
//! - `extensions` may appear on any payload.
//!
//! The executor and publisher never build these shapes directly: they hand
//! `PayloadBuilder` abstract events (announce, deliver data, deliver items,
//! complete), and this module turns a batch of events into one
//! [`ExecutionResponse`](crate::ExecutionResponse) and serializes it. If the
//! proposal's format changes again, this module is what changes.
//!
//! Key order within objects (not specified by the proposal) follows the
//! existing response serializer: `errors` before `data`, then `pending`,
//! `incremental`, `completed`, `hasNext`, `extensions`; entries start with
//! their `id`.

use crate::error::{GraphQLError, PathSegment};
use crate::map::OrderedMap;
use crate::value::{JsonOut, JsonSink, Value};

/// The incremental delivery parts of one payload of an incremental response
/// (see the [module docs](self) for the format).
///
/// Present on every payload of a response that delivers deferred or streamed
/// results ([`ExecutionResponse::incremental`](crate::ExecutionResponse::incremental)),
/// absent on a complete, single result.
#[derive(Debug, Clone, PartialEq)]
pub struct IncrementalParts {
    /// Deferred fragments and streams announced by this payload.
    pub pending: Vec<PendingResult>,
    /// Results delivered by this payload (always empty on the initial one).
    pub incremental: Vec<IncrementalResult>,
    /// Ids finished by this payload (always empty on the initial one).
    pub completed: Vec<CompletedResult>,
    /// `false` on the last payload of the response.
    pub has_next: bool,
}

/// An announced deferred fragment or stream: later payloads refer to it by
/// `id`.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingResult {
    /// Identifier unique within the response.
    pub id: String,
    /// Response path of the deferred fragment's object or the streamed list.
    pub path: Vec<PathSegment>,
    /// The directive's `label`, if any.
    pub label: Option<String>,
}

/// A result for a pending deferred fragment or stream.
#[derive(Debug, Clone, PartialEq)]
pub enum IncrementalResult {
    /// Fields of a deferred fragment, merged into the object at the pending
    /// entry's path extended by `sub_path`.
    Defer {
        /// Id of the pending entry the data belongs under.
        id: String,
        /// The deferred fields (a GraphQL object).
        data: Value,
        /// Path below the pending entry's path (empty: the entry's object).
        sub_path: Vec<PathSegment>,
        /// Field errors raised while executing these fields.
        errors: Vec<GraphQLError>,
    },
    /// Further items of a streamed list, appended in order.
    Stream {
        /// Id of the pending stream.
        id: String,
        /// The items.
        items: Vec<Value>,
        /// Field errors raised while completing these items.
        errors: Vec<GraphQLError>,
    },
}

/// A deferred fragment or stream that has finished: no more results will
/// refer to its id.
#[derive(Debug, Clone, PartialEq)]
pub struct CompletedResult {
    /// Id of the finished pending entry.
    pub id: String,
    /// Present when it failed as a whole: a non-null error reached the
    /// fragment boundary (its data was dropped) or the stream ended with an
    /// error.
    pub errors: Vec<GraphQLError>,
}

/// Collects the events of one payload and builds it.
#[derive(Debug, Default)]
pub(crate) struct PayloadBuilder {
    pending: Vec<PendingResult>,
    incremental: Vec<IncrementalResult>,
    completed: Vec<CompletedResult>,
    extensions: OrderedMap<String, Value>,
}

impl PayloadBuilder {
    pub(crate) fn announce(&mut self, id: String, path: Vec<PathSegment>, label: Option<String>) {
        if self.pending.is_empty() {
            self.pending.reserve_exact(1);
        }
        self.pending.push(PendingResult { id, path, label });
    }

    pub(crate) fn deliver_data(
        &mut self,
        id: String,
        data: Value,
        sub_path: Vec<PathSegment>,
        errors: Vec<GraphQLError>,
    ) {
        if self.incremental.is_empty() {
            self.incremental.reserve_exact(1);
        }
        self.incremental.push(IncrementalResult::Defer {
            id,
            data,
            sub_path,
            errors,
        });
    }

    pub(crate) fn deliver_items(
        &mut self,
        id: String,
        items: Vec<Value>,
        errors: Vec<GraphQLError>,
    ) {
        if self.incremental.is_empty() {
            self.incremental.reserve_exact(1);
        }
        self.incremental
            .push(IncrementalResult::Stream { id, items, errors });
    }

    pub(crate) fn complete(&mut self, id: String, errors: Vec<GraphQLError>) {
        if self.completed.is_empty() {
            self.completed.reserve_exact(1);
        }
        self.completed.push(CompletedResult { id, errors });
    }

    #[inline]
    pub(crate) fn extend_extensions(&mut self, extensions: OrderedMap<String, Value>) {
        if extensions.is_empty() {
            return;
        }
        for (k, v) in extensions {
            self.extensions.insert(k, v);
        }
    }

    pub(crate) fn has_entries(&self) -> bool {
        !(self.pending.is_empty() && self.incremental.is_empty() && self.completed.is_empty())
    }

    /// The initial payload: the initial result plus the announced work.
    pub(crate) fn initial(
        self,
        mut initial: crate::ExecutionResponse,
        has_next: bool,
    ) -> crate::ExecutionResponse {
        for (k, v) in self.extensions {
            initial.extensions.insert(k, v);
        }
        initial.headers.clear();
        initial.incremental = Some(Box::new(IncrementalParts {
            pending: self.pending,
            incremental: Vec::new(),
            completed: Vec::new(),
            has_next,
        }));
        initial
    }

    /// A subsequent payload.
    pub(crate) fn subsequent(self, has_next: bool) -> crate::ExecutionResponse {
        crate::ExecutionResponse {
            data: None,
            errors: Vec::new(),
            extensions: self.extensions,
            incremental: Some(Box::new(IncrementalParts {
                pending: self.pending,
                incremental: self.incremental,
                completed: self.completed,
                has_next,
            })),
            headers: crate::ResponseHeaders::new(),
        }
    }
}

fn path_value(path: &[PathSegment]) -> Value {
    Value::List(
        path.iter()
            .map(|seg| match seg {
                PathSegment::Field(name) => Value::String(name.clone()),
                PathSegment::Index(idx) => Value::Int(i64::try_from(*idx).unwrap_or(i64::MAX)),
            })
            .collect(),
    )
}

fn errors_value(errors: &[GraphQLError]) -> Value {
    Value::List(errors.iter().map(GraphQLError::to_value).collect())
}

impl IncrementalParts {
    /// Add this payload's incremental keys to a response object being built
    /// by [`ExecutionResponse::to_value`](crate::ExecutionResponse::to_value).
    pub(crate) fn push_values(&self, obj: &mut OrderedMap<String, Value>) {
        if !self.pending.is_empty() {
            let pending = self
                .pending
                .iter()
                .map(|p| {
                    let mut entry = OrderedMap::with_capacity(3);
                    entry.push_unique("id".to_owned(), Value::String(p.id.clone()));
                    entry.push_unique("path".to_owned(), path_value(&p.path));
                    if let Some(label) = &p.label {
                        entry.push_unique("label".to_owned(), Value::String(label.clone()));
                    }
                    Value::Object(entry)
                })
                .collect();
            obj.push_unique("pending".to_owned(), Value::List(pending));
        }
        if !self.incremental.is_empty() {
            let incremental = self
                .incremental
                .iter()
                .map(|r| {
                    let mut entry = OrderedMap::with_capacity(4);
                    match r {
                        IncrementalResult::Defer {
                            id,
                            data,
                            sub_path,
                            errors,
                        } => {
                            entry.push_unique("id".to_owned(), Value::String(id.clone()));
                            entry.push_unique("data".to_owned(), data.clone());
                            if !sub_path.is_empty() {
                                entry.push_unique("subPath".to_owned(), path_value(sub_path));
                            }
                            if !errors.is_empty() {
                                entry.push_unique("errors".to_owned(), errors_value(errors));
                            }
                        }
                        IncrementalResult::Stream { id, items, errors } => {
                            entry.push_unique("id".to_owned(), Value::String(id.clone()));
                            entry.push_unique("items".to_owned(), Value::List(items.clone()));
                            if !errors.is_empty() {
                                entry.push_unique("errors".to_owned(), errors_value(errors));
                            }
                        }
                    }
                    Value::Object(entry)
                })
                .collect();
            obj.push_unique("incremental".to_owned(), Value::List(incremental));
        }
        if !self.completed.is_empty() {
            let completed = self
                .completed
                .iter()
                .map(|c| {
                    let mut entry = OrderedMap::with_capacity(2);
                    entry.push_unique("id".to_owned(), Value::String(c.id.clone()));
                    if !c.errors.is_empty() {
                        entry.push_unique("errors".to_owned(), errors_value(&c.errors));
                    }
                    Value::Object(entry)
                })
                .collect();
            obj.push_unique("completed".to_owned(), Value::List(completed));
        }
        obj.push_unique("hasNext".to_owned(), Value::Boolean(self.has_next));
    }

    /// Estimated serialized length of this payload's incremental keys.
    pub(crate) fn estimate_json_size(&self) -> usize {
        let mut est = 16;
        for p in &self.pending {
            est += 32 + p.id.len() + p.path.len() * 12 + p.label.as_ref().map_or(0, String::len);
        }
        for r in &self.incremental {
            est += 24
                + match r {
                    IncrementalResult::Defer {
                        data,
                        sub_path,
                        errors,
                        ..
                    } => data.estimate_json_size() + sub_path.len() * 12 + errors.len() * 64,
                    IncrementalResult::Stream { items, errors, .. } => {
                        items.iter().map(Value::estimate_json_size).sum::<usize>()
                            + items.len()
                            + errors.len() * 64
                    }
                };
        }
        est + self.completed.len() * 24
    }

    /// Serialize this payload's incremental keys, each preceded by a comma
    /// unless `first`.
    pub(crate) fn write_json<O: JsonOut>(&self, sink: &mut JsonSink<'_, O>, mut first: bool) {
        let mut sep = |sink: &mut JsonSink<'_, O>| {
            if !first {
                sink.push_ascii(b',');
            }
            first = false;
        };
        if !self.pending.is_empty() {
            sep(sink);
            sink.push_str("\"pending\":[");
            for (i, p) in self.pending.iter().enumerate() {
                if i > 0 {
                    sink.push_ascii(b',');
                }
                sink.push_str("{\"id\":");
                sink.write_json_string(&p.id);
                sink.push_str(",\"path\":");
                write_path(sink, &p.path);
                if let Some(label) = &p.label {
                    sink.push_str(",\"label\":");
                    sink.write_json_string(label);
                }
                sink.push_ascii(b'}');
            }
            sink.push_ascii(b']');
        }
        if !self.incremental.is_empty() {
            sep(sink);
            sink.push_str("\"incremental\":[");
            for (i, r) in self.incremental.iter().enumerate() {
                if i > 0 {
                    sink.push_ascii(b',');
                }
                match r {
                    IncrementalResult::Defer {
                        id,
                        data,
                        sub_path,
                        errors,
                    } => {
                        sink.push_str("{\"id\":");
                        sink.write_json_string(id);
                        sink.push_str(",\"data\":");
                        sink.write_value(data);
                        if !sub_path.is_empty() {
                            sink.push_str(",\"subPath\":");
                            write_path(sink, sub_path);
                        }
                        write_errors(sink, errors);
                    }
                    IncrementalResult::Stream { id, items, errors } => {
                        sink.push_str("{\"id\":");
                        sink.write_json_string(id);
                        sink.push_str(",\"items\":[");
                        for (j, item) in items.iter().enumerate() {
                            if j > 0 {
                                sink.push_ascii(b',');
                            }
                            sink.write_value(item);
                        }
                        sink.push_ascii(b']');
                        write_errors(sink, errors);
                    }
                }
                sink.push_ascii(b'}');
            }
            sink.push_ascii(b']');
        }
        if !self.completed.is_empty() {
            sep(sink);
            sink.push_str("\"completed\":[");
            for (i, c) in self.completed.iter().enumerate() {
                if i > 0 {
                    sink.push_ascii(b',');
                }
                sink.push_str("{\"id\":");
                sink.write_json_string(&c.id);
                write_errors(sink, &c.errors);
                sink.push_ascii(b'}');
            }
            sink.push_ascii(b']');
        }
        sep(sink);
        sink.push_str(if self.has_next {
            "\"hasNext\":true"
        } else {
            "\"hasNext\":false"
        });
    }
}

fn write_path<O: JsonOut>(sink: &mut JsonSink<'_, O>, path: &[PathSegment]) {
    sink.push_ascii(b'[');
    for (i, seg) in path.iter().enumerate() {
        if i > 0 {
            sink.push_ascii(b',');
        }
        match seg {
            PathSegment::Field(name) => sink.write_json_string(name),
            PathSegment::Index(idx) => sink.write_usize(*idx),
        }
    }
    sink.push_ascii(b']');
}

fn write_errors<O: JsonOut>(sink: &mut JsonSink<'_, O>, errors: &[GraphQLError]) {
    if errors.is_empty() {
        return;
    }
    sink.push_str(",\"errors\":[");
    for (i, err) in errors.iter().enumerate() {
        if i > 0 {
            sink.push_ascii(b',');
        }
        err.write_json_into(sink);
    }
    sink.push_ascii(b']');
}
