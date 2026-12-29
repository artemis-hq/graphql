//! The subgraph schema transformation: from the user's SDL to an executable
//! document with the federation definitions, `_Any`, `_Service`, `_Entity`,
//! `Query._service`, and `Query._entities` added.

use std::collections::HashSet;
use std::hash::{BuildHasher, Hasher};

use artemis_core::OrderedMap;
use artemis_parser as ast;

use crate::error::{Diagnostic, DiagnosticCode, FederationError};
use crate::field_set::FieldSet;
use crate::link::Links;
use crate::metadata::{EntityKey, EntityKind, EntityType, SubgraphMetadata};
use crate::spec::{FederationDirective, FederationSpec};

/// Fast FNV-1a hasher for transient startup-only type-name sets (matching
/// `artemis_core::OrderedMap`), avoiding `RandomState` initialization and
/// `SipHash` overhead on short GraphQL identifiers.
#[derive(Default, Clone, Copy)]
pub(crate) struct FnvBuildHasher;

pub(crate) struct FnvHasher(u64);

impl BuildHasher for FnvBuildHasher {
    type Hasher = FnvHasher;

    #[inline]
    fn build_hasher(&self) -> FnvHasher {
        FnvHasher(0xcbf2_9ce4_8422_2325)
    }
}

impl Hasher for FnvHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= u64::from(b);
            self.0 = self.0.wrapping_mul(0x0100_0000_01b3);
        }
    }
}

/// Names the transform adds; user schemas must not define them.
pub const RESERVED_TYPE_NAMES: [&str; 3] = ["_Service", "_Entity", "_Any"];

/// A transformed subgraph schema: the executable document, `_service { sdl }`,
/// and extracted [`SubgraphMetadata`].
#[derive(Debug, Clone)]
pub struct TransformedSubgraph {
    /// The executable schema document (user SDL plus federation additions).
    pub document: ast::Document,
    /// The `_service { sdl }` text: the user's SDL, printed.
    pub sdl: String,
    /// What the transform learned.
    pub metadata: SubgraphMetadata,
}

impl TransformedSubgraph {
    /// Parse and transform one SDL string. See [`Self::from_documents`].
    pub fn from_sdl(sdl: &str) -> Result<Self, FederationError> {
        let doc = parse_sdl(sdl)?;
        Self::from_documents(vec![doc])
    }

    /// Transform the user's subgraph SDL documents into an executable document.
    ///
    /// The transform:
    /// 1. resolves `@link`s and the federation version (no federation link means
    ///    a federation v1 subgraph);
    /// 2. synthesizes an empty base definition before orphan `extend type` /
    ///    `extend interface` blocks (and promotes other orphan type extensions)
    ///    so subgraphs can extend types owned elsewhere, including `Query`,
    ///    while keeping extension-scoped directives bound to their extension;
    /// 3. collects entities (`@key`, honouring `resolvable: false`);
    /// 4. appends definitions for the link spec, the federation directives and
    ///    scalars of the linked version (under their local names, skipping any
    ///    the user defined), `_Any`, `_Service`, `_Entity` (only when there are
    ///    resolvable object entities), `Query._service`, and `Query._entities`
    ///    (only with `_Entity`).
    ///
    /// It does not validate field sets; that needs the built schema (see
    /// [`crate::SubgraphBuilder::build`]).
    #[allow(clippy::too_many_lines)]
    pub fn from_documents(docs: Vec<ast::Document>) -> Result<Self, FederationError> {
        transform_documents(docs)
    }
}

/// Parse an SDL string, mapping syntax errors to [`DiagnosticCode::InvalidGraphQL`].
pub fn parse_sdl(sdl: &str) -> Result<ast::Document, FederationError> {
    ast::parse_type_system(sdl).into_result().map_err(|errs| {
        FederationError::new(
            errs.into_iter()
                .map(|e| {
                    Diagnostic::new(
                        DiagnosticCode::InvalidGraphQL,
                        format!("{} ({}:{})", e.message, e.location.line, e.location.column),
                    )
                })
                .collect(),
        )
    })
}

#[allow(clippy::too_many_lines)]
fn transform_documents(
    mut docs: Vec<ast::Document>,
) -> Result<TransformedSubgraph, FederationError> {
    let mut diagnostics = Vec::new();

    let mut links = Links::collect(&docs, &mut diagnostics);
    let fed_link_count = links
        .links_for(crate::spec::FEDERATION_SPEC_IDENTITY)
        .count();
    let spec = match FederationSpec::from_links(&links) {
        Ok(spec) => Some(spec),
        Err(d) => {
            diagnostics.extend(d);
            None
        }
    };
    let Some(spec) = spec.filter(|_| diagnostics.is_empty()) else {
        return Err(FederationError::new(diagnostics));
    };

    if fed_link_count > 1
        && let Some(merged) = spec.link()
    {
        crate::link::rewrite_federation_links_in_docs(
            &mut docs,
            &links.link_directive_name,
            merged,
        );
        let mut kept_first = false;
        links.links.retain_mut(|l| {
            if l.url.identity != crate::spec::FEDERATION_SPEC_IDENTITY {
                return true;
            }
            if kept_first {
                false
            } else {
                *l = merged.clone();
                kept_first = true;
                true
            }
        });
    }

    let sdl = if docs.len() == 1 {
        ast::print_document(&docs[0])
    } else {
        let mut sdl = String::new();
        for doc in &docs {
            if doc.definitions.is_empty() {
                continue;
            }
            if !sdl.is_empty() {
                sdl.push('\n');
            }
            sdl.push_str(&ast::print_document(doc));
        }
        sdl
    };

    let mut definitions = if docs.len() == 1 {
        docs.into_iter().next().expect("len == 1").definitions
    } else {
        let total: usize = docs.iter().map(|d| d.definitions.len()).sum();
        let mut defs: Vec<ast::Definition> = Vec::with_capacity(total + 32);
        for doc in docs {
            defs.extend(doc.definitions);
        }
        defs
    };

    let (metadata, existing_defs, spec_def_count, has_query, promote_indices) = {
        let key_name = spec
            .directive_name(FederationDirective::Key)
            .unwrap_or("key");
        let interface_object_name = spec.directive_name(FederationDirective::InterfaceObject);

        let mut query_type: Option<&str> = None;
        let mut defined_types: HashSet<&str, FnvBuildHasher> =
            HashSet::with_capacity_and_hasher(definitions.len(), FnvBuildHasher);
        let mut defined_directives: Vec<&str> = Vec::new();
        let mut has_type_extensions = false;
        let mut entity_hint = 0usize;
        for def in &definitions {
            match def {
                ast::Definition::Type(td) => {
                    defined_types.insert(td.name().as_str());
                    let dirs = match td {
                        ast::TypeDefinition::Object(o) => o.directives.as_slice(),
                        ast::TypeDefinition::Interface(i) => i.directives.as_slice(),
                        _ => &[],
                    };
                    if dirs.iter().any(|d| d.name.as_str() == key_name) {
                        entity_hint += 1;
                    }
                }
                ast::Definition::TypeExtension(ext) => {
                    has_type_extensions = true;
                    let dirs = match ext {
                        ast::TypeExtension::Object(o) => o.directives.as_slice(),
                        ast::TypeExtension::Interface(i) => i.directives.as_slice(),
                        _ => &[],
                    };
                    if dirs.iter().any(|d| d.name.as_str() == key_name) {
                        entity_hint += 1;
                    }
                }
                ast::Definition::Directive(dd) => {
                    defined_directives.push(dd.name.as_str());
                }
                ast::Definition::Schema(ast::SchemaDefinition {
                    root_operation_types,
                    ..
                })
                | ast::Definition::SchemaExtension(ast::SchemaExtension {
                    root_operation_types,
                    ..
                }) => {
                    for root in root_operation_types {
                        if root.operation_type == ast::OperationType::Query {
                            query_type = Some(root.type_name.as_str());
                        }
                    }
                }
                _ => {}
            }
        }
        let query_type_str = query_type.unwrap_or("Query");

        // Record orphan extensions to promote in place once borrows of `definitions` end.
        let mut promote_indices = Vec::new();
        if has_type_extensions {
            for (idx, def) in definitions.iter().enumerate() {
                if let ast::Definition::TypeExtension(ext) = def
                    && defined_types.insert(type_extension_name(ext))
                {
                    promote_indices.push(idx);
                }
            }
        }

        for reserved in RESERVED_TYPE_NAMES {
            if defined_types.contains(reserved) {
                diagnostics.push(Diagnostic::new(
                    DiagnosticCode::ReservedName,
                    format!("Type \"{reserved}\" is reserved by the federation subgraph transform"),
                ));
            }
        }

        let mut entities: OrderedMap<String, EntityType> = OrderedMap::with_capacity(entity_hint);
        let mut deferred_interface_objects: Vec<&str> = Vec::new();
        for def in &definitions {
            let (name, kind, directives, fields) = match def {
                ast::Definition::Type(ast::TypeDefinition::Object(o)) => {
                    (&o.name, EntityKind::Object, &o.directives, &o.fields)
                }
                ast::Definition::Type(ast::TypeDefinition::Interface(i)) => {
                    (&i.name, EntityKind::Interface, &i.directives, &i.fields)
                }
                ast::Definition::TypeExtension(ast::TypeExtension::Object(o)) => {
                    (&o.name, EntityKind::Object, &o.directives, &o.fields)
                }
                ast::Definition::TypeExtension(ast::TypeExtension::Interface(i)) => {
                    (&i.name, EntityKind::Interface, &i.directives, &i.fields)
                }
                _ => continue,
            };
            if name.as_str() == query_type_str {
                for f in fields {
                    if matches!(f.name.as_str(), "_service" | "_entities") {
                        diagnostics.push(Diagnostic::new(
                            DiagnosticCode::ReservedName,
                            format!(
                                "Field \"{query_type_str}.{}\" is reserved by the federation subgraph transform",
                                f.name.as_str()
                            ),
                        ));
                    }
                }
            }
            if directives.is_empty() {
                continue;
            }
            let mut is_interface_object = false;
            let mut marked_interface_object = false;
            for dir in directives {
                let dname = dir.name.as_str();
                if interface_object_name == Some(dname) {
                    is_interface_object = true;
                }
                if dname != key_name {
                    continue;
                }
                match parse_key(dir, name.as_str()) {
                    Ok(key) => {
                        if let Some(entry) = entities.get_mut(name.as_str()) {
                            entry.keys.push(key);
                            if is_interface_object {
                                entry.interface_object = true;
                                marked_interface_object = true;
                            }
                        } else {
                            let owned_name = name.as_str().to_owned();
                            if is_interface_object {
                                marked_interface_object = true;
                            }
                            entities.insert(
                                owned_name.clone(),
                                EntityType {
                                    name: owned_name,
                                    kind,
                                    keys: vec![key],
                                    interface_object: is_interface_object,
                                },
                            );
                        }
                    }
                    Err(d) => diagnostics.push(d),
                }
            }
            if is_interface_object && !marked_interface_object {
                if let Some(entry) = entities.get_mut(name.as_str()) {
                    entry.interface_object = true;
                } else {
                    deferred_interface_objects.push(name.as_str());
                }
            }
        }
        for name in deferred_interface_objects {
            if let Some(e) = entities.get_mut(name) {
                e.interface_object = true;
            }
        }

        if !diagnostics.is_empty() {
            return Err(FederationError::new(diagnostics));
        }

        let has_query = defined_types.contains(query_type_str);
        let query_type = query_type_str.to_owned();
        let metadata = SubgraphMetadata {
            spec,
            links,
            entities,
            query_type,
        };

        let (existing_defs, spec_def_count) = metadata.spec.check_existing_defs(
            |t| defined_types.contains(t),
            |d| defined_directives.contains(&d),
        );

        (
            metadata,
            existing_defs,
            spec_def_count,
            has_query,
            promote_indices,
        )
    };

    // Handle orphan extensions:
    // - For `Object` and `Interface` extensions, synthesize an empty base
    //   `TypeDefinition` right before the first extension and keep every
    //   `extend type` / `extend interface` as a `TypeExtension`. That preserves
    //   extension-scoped directive provenance so directives on the first
    //   `extend type` block never leak onto sibling `extend type` blocks.
    // - For other kinds (`Scalar`, `Union`, `Enum`, `InputObject`), promote
    //   the first extension in place as before (for example so `extend input`
    //   carrying `@oneOf` becomes a valid base definition).
    let mut empty_shells: Vec<(usize, ast::Definition)> = Vec::new();
    for idx in promote_indices {
        let ast::Definition::TypeExtension(ext_ref) = &definitions[idx] else {
            unreachable!("promote_indices only records TypeExtension indices");
        };
        if let Some(shell) = empty_shell_for_orphan_extension(ext_ref) {
            empty_shells.push((idx, ast::Definition::Type(shell)));
        } else {
            let placeholder = ast::Definition::SchemaExtension(ast::SchemaExtension {
                directives: Vec::new(),
                root_operation_types: Vec::new(),
                span: ast::Span::new(0, 0),
            });
            let prev = std::mem::replace(&mut definitions[idx], placeholder);
            let ast::Definition::TypeExtension(ext) = prev else {
                unreachable!("promote_indices only records TypeExtension indices");
            };
            definitions[idx] = ast::Definition::Type(promote_extension(ext));
        }
    }

    let subgraph_def_count = if metadata.has_entity_union() { 4 } else { 3 };
    if empty_shells.is_empty() {
        definitions.reserve(spec_def_count + subgraph_def_count);
    } else {
        let mut expanded = Vec::with_capacity(
            definitions.len() + empty_shells.len() + spec_def_count + subgraph_def_count,
        );
        let mut shells = empty_shells.into_iter().peekable();
        for (idx, def) in definitions.into_iter().enumerate() {
            if let Some(&(shell_idx, _)) = shells.peek()
                && shell_idx == idx
            {
                expanded.push(shells.next().expect("peeked shell").1);
            }
            expanded.push(def);
        }
        definitions = expanded;
    }
    metadata
        .spec
        .push_definitions_ast(&mut definitions, &existing_defs);
    push_subgraph_definitions_ast(&mut definitions, &metadata, has_query);

    Ok(TransformedSubgraph {
        document: ast::Document {
            definitions,
            span: ast::Span::new(0, 0),
        },
        sdl,
        metadata,
    })
}

#[allow(clippy::too_many_lines)]
fn push_subgraph_definitions_ast(
    out: &mut Vec<ast::Definition>,
    metadata: &SubgraphMetadata,
    has_query: bool,
) {
    const SPAN: ast::Span = ast::Span::new(0, 0);
    let name = |s: &str| ast::Name::new(s, SPAN);
    let named = |s: &str| ast::Type::Named(ast::Name::new(s, SPAN));
    let non_null = |inner: ast::Type| ast::Type::non_null(inner, SPAN);
    let list = |inner: ast::Type| ast::Type::List {
        inner: Box::new(inner),
        span: SPAN,
    };

    // scalar _Any
    out.push(ast::Definition::Type(ast::TypeDefinition::Scalar(
        ast::ScalarTypeDefinition {
            description: Some(ast::StringValue::new(
                "Any entity representation: an object with a `__typename` and the fields of one of its keys.",
                true,
                SPAN,
            )),
            name: name("_Any"),
            directives: Vec::new(),
            span: SPAN,
        },
    )));

    // type _Service { sdl: String }
    out.push(ast::Definition::Type(ast::TypeDefinition::Object(
        ast::ObjectTypeDefinition {
            description: None,
            name: name("_Service"),
            interfaces: Vec::new(),
            directives: Vec::new(),
            fields: vec![ast::FieldDefinition {
                description: None,
                name: name("sdl"),
                arguments: Vec::new(),
                ty: named("String"),
                directives: Vec::new(),
                span: SPAN,
            }],
            span: SPAN,
        },
    )));

    let has_entity_union = metadata.has_entity_union();
    let mut query_fields = Vec::with_capacity(if has_entity_union { 2 } else { 1 });
    if has_entity_union {
        query_fields.push(ast::FieldDefinition {
            description: None,
            name: name("_entities"),
            arguments: vec![ast::InputValueDefinition {
                description: None,
                name: name("representations"),
                ty: non_null(list(non_null(named("_Any")))),
                default_value: None,
                directives: Vec::new(),
                span: SPAN,
            }],
            ty: non_null(list(named("_Entity"))),
            directives: Vec::new(),
            span: SPAN,
        });
    }
    query_fields.push(ast::FieldDefinition {
        description: None,
        name: name("_service"),
        arguments: Vec::new(),
        ty: non_null(named("_Service")),
        directives: Vec::new(),
        span: SPAN,
    });

    if has_query {
        out.push(ast::Definition::TypeExtension(ast::TypeExtension::Object(
            ast::ObjectTypeExtension {
                name: name(&metadata.query_type),
                interfaces: Vec::new(),
                directives: Vec::new(),
                fields: query_fields,
                span: SPAN,
            },
        )));
    } else {
        out.push(ast::Definition::Type(ast::TypeDefinition::Object(
            ast::ObjectTypeDefinition {
                description: None,
                name: name(&metadata.query_type),
                interfaces: Vec::new(),
                directives: Vec::new(),
                fields: query_fields,
                span: SPAN,
            },
        )));
    }

    if has_entity_union {
        let member_count = metadata.entity_union_members().count();
        let mut member_types = Vec::with_capacity(member_count);
        for e in metadata.entity_union_members() {
            member_types.push(name(&e.name));
        }
        out.push(ast::Definition::Type(ast::TypeDefinition::Union(
            ast::UnionTypeDefinition {
                description: None,
                name: name("_Entity"),
                directives: Vec::new(),
                member_types,
                span: SPAN,
            },
        )));
    }
}

fn parse_key(dir: &ast::Directive, type_name: &str) -> Result<EntityKey, Diagnostic> {
    let mut fields = None;
    let mut resolvable = true;
    for arg in &dir.arguments {
        match (arg.name.as_str(), &arg.value.kind) {
            ("fields", ast::ValueKind::String(s)) => fields = Some(s.value.as_str()),
            ("resolvable", ast::ValueKind::Boolean(b)) => resolvable = *b,
            ("resolvable", ast::ValueKind::Null) => {}
            (name, _) => {
                return Err(Diagnostic::new(
                    DiagnosticCode::InvalidDirectiveArgument,
                    format!(
                        "On type \"{type_name}\", invalid argument \"{name}\" for @{}",
                        dir.name.as_str()
                    ),
                ));
            }
        }
    }
    let Some(fields) = fields else {
        return Err(Diagnostic::new(
            DiagnosticCode::InvalidDirectiveArgument,
            format!(
                "On type \"{type_name}\", @{} is missing its required \"fields\" argument",
                dir.name.as_str()
            ),
        ));
    };
    let fields = FieldSet::parse(fields).map_err(|msg| {
        Diagnostic::new(
            DiagnosticCode::KeyInvalidFields,
            format!("On type \"{type_name}\", for @key(fields: \"{fields}\"): {msg}"),
        )
    })?;
    Ok(EntityKey { fields, resolvable })
}

fn type_extension_name(ext: &ast::TypeExtension) -> &str {
    match ext {
        ast::TypeExtension::Scalar(e) => e.name.as_str(),
        ast::TypeExtension::Object(e) => e.name.as_str(),
        ast::TypeExtension::Interface(e) => e.name.as_str(),
        ast::TypeExtension::Union(e) => e.name.as_str(),
        ast::TypeExtension::Enum(e) => e.name.as_str(),
        ast::TypeExtension::InputObject(e) => e.name.as_str(),
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn empty_shell_for_orphan_extension(ext: &ast::TypeExtension) -> Option<ast::TypeDefinition> {
    match ext {
        ast::TypeExtension::Object(e) => {
            Some(ast::TypeDefinition::Object(ast::ObjectTypeDefinition {
                description: None,
                name: e.name.clone(),
                interfaces: Vec::new(),
                directives: Vec::new(),
                fields: Vec::new(),
                span: e.span,
            }))
        }
        ast::TypeExtension::Interface(e) => Some(ast::TypeDefinition::Interface(
            ast::InterfaceTypeDefinition {
                description: None,
                name: e.name.clone(),
                interfaces: Vec::new(),
                directives: Vec::new(),
                fields: Vec::new(),
                span: e.span,
            },
        )),
        ast::TypeExtension::Scalar(_)
        | ast::TypeExtension::Union(_)
        | ast::TypeExtension::Enum(_)
        | ast::TypeExtension::InputObject(_) => None,
    }
}

fn promote_extension(ext: ast::TypeExtension) -> ast::TypeDefinition {
    match ext {
        ast::TypeExtension::Scalar(e) => ast::TypeDefinition::Scalar(ast::ScalarTypeDefinition {
            description: None,
            name: e.name,
            directives: e.directives,
            span: e.span,
        }),
        ast::TypeExtension::Object(e) => ast::TypeDefinition::Object(ast::ObjectTypeDefinition {
            description: None,
            name: e.name,
            interfaces: e.interfaces,
            directives: e.directives,
            fields: e.fields,
            span: e.span,
        }),
        ast::TypeExtension::Interface(e) => {
            ast::TypeDefinition::Interface(ast::InterfaceTypeDefinition {
                description: None,
                name: e.name,
                interfaces: e.interfaces,
                directives: e.directives,
                fields: e.fields,
                span: e.span,
            })
        }
        ast::TypeExtension::Union(e) => ast::TypeDefinition::Union(ast::UnionTypeDefinition {
            description: None,
            name: e.name,
            directives: e.directives,
            member_types: e.member_types,
            span: e.span,
        }),
        ast::TypeExtension::Enum(e) => ast::TypeDefinition::Enum(ast::EnumTypeDefinition {
            description: None,
            name: e.name,
            directives: e.directives,
            values: e.values,
            span: e.span,
        }),
        ast::TypeExtension::InputObject(e) => {
            ast::TypeDefinition::InputObject(ast::InputObjectTypeDefinition {
                description: None,
                name: e.name,
                directives: e.directives,
                fields: e.fields,
                span: e.span,
            })
        }
    }
}
