//! Built-in [`MaxDepthInstrumentation`].

use artemis_parser as ast;

use super::{Instrumentation, InstrumentationPhases, ValidationCacheability};
use crate::error::GraphQLError;
use crate::types::Schema;

// ---------------------------------------------------------------------------
// Built-in: MaxDepthInstrumentation
// ---------------------------------------------------------------------------

/// Enforces a maximum selection-set nesting depth during validation.
///
/// Depth is counted as nested field selections: `{ a }` has depth 1,
/// `{ a { b } }` has depth 2. Fragment spreads and inline fragments are expanded
/// transparently (and cyclic fragments are guarded).
#[derive(Debug, Clone, Copy)]
pub struct MaxDepthInstrumentation {
    max_depth: usize,
    ignore_introspection: bool,
}

impl MaxDepthInstrumentation {
    /// Create a depth limiter rejecting queries deeper than `max_depth`.
    pub const fn new(max_depth: usize) -> Self {
        Self {
            max_depth,
            ignore_introspection: false,
        }
    }

    /// Skip depth counting for `__schema`, `__type`, and `__typename` subtrees.
    pub const fn ignore_introspection(mut self, ignore: bool) -> Self {
        self.ignore_introspection = ignore;
        self
    }

    /// Compute the maximum selection depth across all operations in `document`.
    pub fn measure_document(&self, document: &ast::Document) -> usize {
        crate::depth::measure_document_depth(document, self.ignore_introspection)
    }
}

impl Instrumentation for MaxDepthInstrumentation {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::VALIDATE
    }

    fn validation_cacheability(&self) -> ValidationCacheability {
        ValidationCacheability::DocumentOnly
    }

    fn on_validate_end(
        &self,
        _schema: &Schema,
        document: &ast::Document,
        errors: &mut Vec<GraphQLError>,
    ) {
        let depth = self.measure_document(document);
        if depth > self.max_depth {
            errors.push(GraphQLError::new(format!(
                "Query depth {depth} exceeds maximum allowed depth of {}.",
                self.max_depth
            )));
        }
    }
}
