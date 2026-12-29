//! Zero-overhead AST-to-schema conversion unified across owned (`ast::Document`)
//! and borrowed (`&ast::Document`) inputs.
//!
//! [`OwnedAst`] moves strings, type refs, default values, and directive argument
//! lists out of owned parser nodes without cloning; [`BorrowedAst`] borrows
//! slices and clones only the values that the constructed [`crate::Schema`] must
//! own.

use std::marker::PhantomData;

use artemis_parser as ast;

use super::{PendingArgValues, PendingDirectiveArgs};
use crate::error::GraphQLError;
use crate::map::OrderedMap;
use crate::types::{
    AppliedDirective, Deprecation, DirectiveBlock, DirectiveDef, DirectiveScope, EnumType,
    EnumValueDef, FieldDef, InputObjectType, InputValueDef, InterfaceType, ObjectType, ScalarType,
    TypeDef, TypeDirectiveProvenance, TypeRef, UnionType, is_builtin_scalar, is_introspection_type,
};
use crate::value::Value;

/// Marker selecting move-only conversion from owned AST nodes.
pub(super) struct OwnedAst;

/// Marker selecting borrowing conversion from `&'a ast::Document`.
pub(super) struct BorrowedAst<'a>(PhantomData<&'a ()>);

/// Abstract over owned (`T`, `Vec<T>`) vs borrowed (`&'a T`, `&'a [T]`) parser
/// AST nodes so conversion and extension logic is written once and monomorphized
/// with zero runtime overhead.
pub(super) trait AstMode<'a>: Sized {
    type Node<T: 'a>;
    type List<T: 'a>;

    fn as_ref<T: 'a>(val: &Self::Node<T>) -> &T;
    fn as_slice<T: 'a>(val: &Self::List<T>) -> &[T];
    fn into_iter<T: 'a>(val: Self::List<T>) -> impl ExactSizeIterator<Item = Self::Node<T>>;

    fn take_name(name: Self::Node<ast::Name>) -> String;
    fn take_desc(desc: Option<Self::Node<ast::StringValue>>) -> Option<String>;
    fn take_type(ty: Self::Node<ast::Type>) -> TypeRef;
    fn take_default_value(val: Option<Self::Node<ast::Value>>) -> Option<ast::Value>;
    fn take_pending_args(args: Self::List<ast::Argument>) -> PendingArgValues<'a>;

    fn split_root_op(
        root: Self::Node<ast::RootOperationTypeDefinition>,
    ) -> (ast::OperationType, Self::Node<ast::Name>);
    fn split_directive(
        dir: Self::Node<ast::Directive>,
    ) -> (Self::Node<ast::Name>, Self::List<ast::Argument>);
    fn split_directive_ext(
        ext: Self::Node<ast::DirectiveExtension>,
    ) -> (Self::Node<ast::Name>, Self::List<ast::Directive>);
    fn split_input_value(iv: Self::Node<ast::InputValueDefinition>) -> InputValueParts<'a, Self>;
    fn split_field(f: Self::Node<ast::FieldDefinition>) -> FieldParts<'a, Self>;
    fn split_enum_value(v: Self::Node<ast::EnumValueDefinition>) -> EnumValueParts<'a, Self>;
    fn split_directive_def(dd: Self::Node<ast::DirectiveDefinition>)
    -> DirectiveDefParts<'a, Self>;
    fn split_type_def(td: Self::Node<ast::TypeDefinition>) -> TypeDefParts<'a, Self>;
    fn split_type_ext(ext: Self::Node<ast::TypeExtension>) -> TypeExtParts<'a, Self>;
    fn split_schema_def(sd: Self::Node<ast::SchemaDefinition>) -> SchemaDefParts<'a, Self>;
    fn split_schema_ext(ext: Self::Node<ast::SchemaExtension>) -> SchemaExtParts<'a, Self>;
    fn split_definition(def: Self::Node<ast::Definition>) -> DefinitionParts<'a, Self>;
}

pub(super) struct InputValueParts<'a, M: AstMode<'a>> {
    pub(super) name: M::Node<ast::Name>,
    pub(super) description: Option<M::Node<ast::StringValue>>,
    pub(super) ty: M::Node<ast::Type>,
    pub(super) default_value: Option<M::Node<ast::Value>>,
    pub(super) directives: M::List<ast::Directive>,
}

pub(super) struct FieldParts<'a, M: AstMode<'a>> {
    pub(super) name: M::Node<ast::Name>,
    pub(super) description: Option<M::Node<ast::StringValue>>,
    pub(super) arguments: M::List<ast::InputValueDefinition>,
    pub(super) ty: M::Node<ast::Type>,
    pub(super) directives: M::List<ast::Directive>,
}

pub(super) struct EnumValueParts<'a, M: AstMode<'a>> {
    pub(super) name: M::Node<ast::Name>,
    pub(super) description: Option<M::Node<ast::StringValue>>,
    pub(super) directives: M::List<ast::Directive>,
}

pub(super) struct DirectiveDefParts<'a, M: AstMode<'a>> {
    pub(super) name: M::Node<ast::Name>,
    pub(super) description: Option<M::Node<ast::StringValue>>,
    pub(super) arguments: M::List<ast::InputValueDefinition>,
    pub(super) repeatable: bool,
    pub(super) locations: Vec<ast::DirectiveLocationKind>,
    pub(super) directives: M::List<ast::Directive>,
}

pub(super) struct SchemaDefParts<'a, M: AstMode<'a>> {
    pub(super) description: Option<M::Node<ast::StringValue>>,
    pub(super) directives: M::List<ast::Directive>,
    pub(super) root_operation_types: M::List<ast::RootOperationTypeDefinition>,
}

pub(super) struct SchemaExtParts<'a, M: AstMode<'a>> {
    pub(super) directives: M::List<ast::Directive>,
    pub(super) root_operation_types: M::List<ast::RootOperationTypeDefinition>,
}

pub(super) enum TypeDefParts<'a, M: AstMode<'a>> {
    Scalar {
        name: M::Node<ast::Name>,
        description: Option<M::Node<ast::StringValue>>,
        directives: M::List<ast::Directive>,
    },
    Object {
        name: M::Node<ast::Name>,
        description: Option<M::Node<ast::StringValue>>,
        interfaces: M::List<ast::Name>,
        fields: M::List<ast::FieldDefinition>,
        directives: M::List<ast::Directive>,
    },
    Interface {
        name: M::Node<ast::Name>,
        description: Option<M::Node<ast::StringValue>>,
        interfaces: M::List<ast::Name>,
        fields: M::List<ast::FieldDefinition>,
        directives: M::List<ast::Directive>,
    },
    Union {
        name: M::Node<ast::Name>,
        description: Option<M::Node<ast::StringValue>>,
        member_types: M::List<ast::Name>,
        directives: M::List<ast::Directive>,
    },
    Enum {
        name: M::Node<ast::Name>,
        description: Option<M::Node<ast::StringValue>>,
        values: M::List<ast::EnumValueDefinition>,
        directives: M::List<ast::Directive>,
    },
    InputObject {
        name: M::Node<ast::Name>,
        description: Option<M::Node<ast::StringValue>>,
        fields: M::List<ast::InputValueDefinition>,
        directives: M::List<ast::Directive>,
    },
}

pub(super) enum TypeExtParts<'a, M: AstMode<'a>> {
    Scalar {
        directives: M::List<ast::Directive>,
    },
    Object {
        interfaces: M::List<ast::Name>,
        fields: M::List<ast::FieldDefinition>,
        directives: M::List<ast::Directive>,
    },
    Interface {
        interfaces: M::List<ast::Name>,
        fields: M::List<ast::FieldDefinition>,
        directives: M::List<ast::Directive>,
    },
    Union {
        member_types: M::List<ast::Name>,
        directives: M::List<ast::Directive>,
    },
    Enum {
        values: M::List<ast::EnumValueDefinition>,
        directives: M::List<ast::Directive>,
    },
    InputObject {
        fields: M::List<ast::InputValueDefinition>,
        directives: M::List<ast::Directive>,
    },
}

pub(super) enum DefinitionParts<'a, M: AstMode<'a>> {
    Executable,
    Schema(M::Node<ast::SchemaDefinition>),
    SchemaExtension(M::Node<ast::SchemaExtension>),
    Type(M::Node<ast::TypeDefinition>),
    TypeExtension(M::Node<ast::TypeExtension>),
    Directive(M::Node<ast::DirectiveDefinition>),
    DirectiveExtension(M::Node<ast::DirectiveExtension>),
}

impl AstMode<'static> for OwnedAst {
    type Node<T: 'static> = T;
    type List<T: 'static> = Vec<T>;

    #[inline]
    fn as_ref<T: 'static>(val: &T) -> &T {
        val
    }

    #[inline]
    fn as_slice<T: 'static>(val: &Vec<T>) -> &[T] {
        val.as_slice()
    }

    #[inline]
    fn into_iter<T: 'static>(val: Vec<T>) -> impl ExactSizeIterator<Item = T> {
        val.into_iter()
    }

    #[inline]
    fn take_name(name: ast::Name) -> String {
        String::from(name.value)
    }

    #[inline]
    fn take_desc(desc: Option<ast::StringValue>) -> Option<String> {
        desc.map(|d| String::from(d.value))
    }

    #[inline]
    fn take_type(ty: ast::Type) -> TypeRef {
        TypeRef::from_ast_owned(ty)
    }

    #[inline]
    fn take_default_value(val: Option<ast::Value>) -> Option<ast::Value> {
        val
    }

    #[inline]
    fn take_pending_args(args: Vec<ast::Argument>) -> PendingArgValues<'static> {
        PendingArgValues::AstOwned(args)
    }

    #[inline]
    fn split_root_op(root: ast::RootOperationTypeDefinition) -> (ast::OperationType, ast::Name) {
        (root.operation_type, root.type_name)
    }

    #[inline]
    fn split_directive(dir: ast::Directive) -> (ast::Name, Vec<ast::Argument>) {
        (dir.name, dir.arguments)
    }

    #[inline]
    fn split_directive_ext(ext: ast::DirectiveExtension) -> (ast::Name, Vec<ast::Directive>) {
        (ext.name, ext.directives)
    }

    #[inline]
    fn split_input_value(iv: ast::InputValueDefinition) -> InputValueParts<'static, Self> {
        InputValueParts {
            name: iv.name,
            description: iv.description,
            ty: iv.ty,
            default_value: iv.default_value,
            directives: iv.directives,
        }
    }

    #[inline]
    fn split_field(f: ast::FieldDefinition) -> FieldParts<'static, Self> {
        FieldParts {
            name: f.name,
            description: f.description,
            arguments: f.arguments,
            ty: f.ty,
            directives: f.directives,
        }
    }

    #[inline]
    fn split_enum_value(v: ast::EnumValueDefinition) -> EnumValueParts<'static, Self> {
        EnumValueParts {
            name: v.name,
            description: v.description,
            directives: v.directives,
        }
    }

    #[inline]
    fn split_directive_def(dd: ast::DirectiveDefinition) -> DirectiveDefParts<'static, Self> {
        DirectiveDefParts {
            name: dd.name,
            description: dd.description,
            arguments: dd.arguments,
            repeatable: dd.repeatable,
            locations: dd.locations.into_iter().map(|l| l.kind).collect(),
            directives: dd.directives,
        }
    }

    #[inline]
    fn split_type_def(td: ast::TypeDefinition) -> TypeDefParts<'static, Self> {
        match td {
            ast::TypeDefinition::Scalar(s) => TypeDefParts::Scalar {
                name: s.name,
                description: s.description,
                directives: s.directives,
            },
            ast::TypeDefinition::Object(o) => TypeDefParts::Object {
                name: o.name,
                description: o.description,
                interfaces: o.interfaces,
                fields: o.fields,
                directives: o.directives,
            },
            ast::TypeDefinition::Interface(i) => TypeDefParts::Interface {
                name: i.name,
                description: i.description,
                interfaces: i.interfaces,
                fields: i.fields,
                directives: i.directives,
            },
            ast::TypeDefinition::Union(u) => TypeDefParts::Union {
                name: u.name,
                description: u.description,
                member_types: u.member_types,
                directives: u.directives,
            },
            ast::TypeDefinition::Enum(e) => TypeDefParts::Enum {
                name: e.name,
                description: e.description,
                values: e.values,
                directives: e.directives,
            },
            ast::TypeDefinition::InputObject(io) => TypeDefParts::InputObject {
                name: io.name,
                description: io.description,
                fields: io.fields,
                directives: io.directives,
            },
        }
    }

    #[inline]
    fn split_type_ext(ext: ast::TypeExtension) -> TypeExtParts<'static, Self> {
        match ext {
            ast::TypeExtension::Scalar(e) => TypeExtParts::Scalar {
                directives: e.directives,
            },
            ast::TypeExtension::Object(e) => TypeExtParts::Object {
                interfaces: e.interfaces,
                fields: e.fields,
                directives: e.directives,
            },
            ast::TypeExtension::Interface(e) => TypeExtParts::Interface {
                interfaces: e.interfaces,
                fields: e.fields,
                directives: e.directives,
            },
            ast::TypeExtension::Union(e) => TypeExtParts::Union {
                member_types: e.member_types,
                directives: e.directives,
            },
            ast::TypeExtension::Enum(e) => TypeExtParts::Enum {
                values: e.values,
                directives: e.directives,
            },
            ast::TypeExtension::InputObject(e) => TypeExtParts::InputObject {
                fields: e.fields,
                directives: e.directives,
            },
        }
    }

    #[inline]
    fn split_schema_def(sd: ast::SchemaDefinition) -> SchemaDefParts<'static, Self> {
        SchemaDefParts {
            description: sd.description,
            directives: sd.directives,
            root_operation_types: sd.root_operation_types,
        }
    }

    #[inline]
    fn split_schema_ext(ext: ast::SchemaExtension) -> SchemaExtParts<'static, Self> {
        SchemaExtParts {
            directives: ext.directives,
            root_operation_types: ext.root_operation_types,
        }
    }

    #[inline]
    fn split_definition(def: ast::Definition) -> DefinitionParts<'static, Self> {
        match def {
            ast::Definition::Operation(_) | ast::Definition::Fragment(_) => {
                DefinitionParts::Executable
            }
            ast::Definition::Schema(sd) => DefinitionParts::Schema(sd),
            ast::Definition::SchemaExtension(ext) => DefinitionParts::SchemaExtension(ext),
            ast::Definition::Type(td) => DefinitionParts::Type(td),
            ast::Definition::TypeExtension(ext) => DefinitionParts::TypeExtension(ext),
            ast::Definition::Directive(dd) => DefinitionParts::Directive(dd),
            ast::Definition::DirectiveExtension(ext) => DefinitionParts::DirectiveExtension(ext),
        }
    }
}

impl<'a> AstMode<'a> for BorrowedAst<'a> {
    type Node<T: 'a> = &'a T;
    type List<T: 'a> = &'a [T];

    #[inline]
    fn as_ref<T: 'a>(val: &&'a T) -> &'a T {
        val
    }

    #[inline]
    fn as_slice<T: 'a>(val: &&'a [T]) -> &'a [T] {
        val
    }

    #[inline]
    fn into_iter<T: 'a>(val: &'a [T]) -> impl ExactSizeIterator<Item = &'a T> {
        val.iter()
    }

    #[inline]
    fn take_name(name: &'a ast::Name) -> String {
        name.as_str().to_owned()
    }

    #[inline]
    fn take_desc(desc: Option<&'a ast::StringValue>) -> Option<String> {
        desc.map(|d| d.value.as_str().to_owned())
    }

    #[inline]
    fn take_type(ty: &'a ast::Type) -> TypeRef {
        TypeRef::from_ast(ty)
    }

    #[inline]
    fn take_default_value(val: Option<&'a ast::Value>) -> Option<ast::Value> {
        val.cloned()
    }

    #[inline]
    fn take_pending_args(args: &'a [ast::Argument]) -> PendingArgValues<'a> {
        PendingArgValues::AstBorrowed(args)
    }

    #[inline]
    fn split_root_op(
        root: &'a ast::RootOperationTypeDefinition,
    ) -> (ast::OperationType, &'a ast::Name) {
        (root.operation_type, &root.type_name)
    }

    #[inline]
    fn split_directive(dir: &'a ast::Directive) -> (&'a ast::Name, &'a [ast::Argument]) {
        (&dir.name, dir.arguments.as_slice())
    }

    #[inline]
    fn split_directive_ext(
        ext: &'a ast::DirectiveExtension,
    ) -> (&'a ast::Name, &'a [ast::Directive]) {
        (&ext.name, ext.directives.as_slice())
    }

    #[inline]
    fn split_input_value(iv: &'a ast::InputValueDefinition) -> InputValueParts<'a, Self> {
        InputValueParts {
            name: &iv.name,
            description: iv.description.as_ref(),
            ty: &iv.ty,
            default_value: iv.default_value.as_ref(),
            directives: iv.directives.as_slice(),
        }
    }

    #[inline]
    fn split_field(f: &'a ast::FieldDefinition) -> FieldParts<'a, Self> {
        FieldParts {
            name: &f.name,
            description: f.description.as_ref(),
            arguments: f.arguments.as_slice(),
            ty: &f.ty,
            directives: f.directives.as_slice(),
        }
    }

    #[inline]
    fn split_enum_value(v: &'a ast::EnumValueDefinition) -> EnumValueParts<'a, Self> {
        EnumValueParts {
            name: &v.name,
            description: v.description.as_ref(),
            directives: v.directives.as_slice(),
        }
    }

    #[inline]
    fn split_directive_def(dd: &'a ast::DirectiveDefinition) -> DirectiveDefParts<'a, Self> {
        DirectiveDefParts {
            name: &dd.name,
            description: dd.description.as_ref(),
            arguments: dd.arguments.as_slice(),
            repeatable: dd.repeatable,
            locations: dd.locations.iter().map(|l| l.kind).collect(),
            directives: dd.directives.as_slice(),
        }
    }

    #[inline]
    fn split_type_def(td: &'a ast::TypeDefinition) -> TypeDefParts<'a, Self> {
        match td {
            ast::TypeDefinition::Scalar(s) => TypeDefParts::Scalar {
                name: &s.name,
                description: s.description.as_ref(),
                directives: s.directives.as_slice(),
            },
            ast::TypeDefinition::Object(o) => TypeDefParts::Object {
                name: &o.name,
                description: o.description.as_ref(),
                interfaces: o.interfaces.as_slice(),
                fields: o.fields.as_slice(),
                directives: o.directives.as_slice(),
            },
            ast::TypeDefinition::Interface(i) => TypeDefParts::Interface {
                name: &i.name,
                description: i.description.as_ref(),
                interfaces: i.interfaces.as_slice(),
                fields: i.fields.as_slice(),
                directives: i.directives.as_slice(),
            },
            ast::TypeDefinition::Union(u) => TypeDefParts::Union {
                name: &u.name,
                description: u.description.as_ref(),
                member_types: u.member_types.as_slice(),
                directives: u.directives.as_slice(),
            },
            ast::TypeDefinition::Enum(e) => TypeDefParts::Enum {
                name: &e.name,
                description: e.description.as_ref(),
                values: e.values.as_slice(),
                directives: e.directives.as_slice(),
            },
            ast::TypeDefinition::InputObject(io) => TypeDefParts::InputObject {
                name: &io.name,
                description: io.description.as_ref(),
                fields: io.fields.as_slice(),
                directives: io.directives.as_slice(),
            },
        }
    }

    #[inline]
    fn split_type_ext(ext: &'a ast::TypeExtension) -> TypeExtParts<'a, Self> {
        match ext {
            ast::TypeExtension::Scalar(e) => TypeExtParts::Scalar {
                directives: e.directives.as_slice(),
            },
            ast::TypeExtension::Object(e) => TypeExtParts::Object {
                interfaces: e.interfaces.as_slice(),
                fields: e.fields.as_slice(),
                directives: e.directives.as_slice(),
            },
            ast::TypeExtension::Interface(e) => TypeExtParts::Interface {
                interfaces: e.interfaces.as_slice(),
                fields: e.fields.as_slice(),
                directives: e.directives.as_slice(),
            },
            ast::TypeExtension::Union(e) => TypeExtParts::Union {
                member_types: e.member_types.as_slice(),
                directives: e.directives.as_slice(),
            },
            ast::TypeExtension::Enum(e) => TypeExtParts::Enum {
                values: e.values.as_slice(),
                directives: e.directives.as_slice(),
            },
            ast::TypeExtension::InputObject(e) => TypeExtParts::InputObject {
                fields: e.fields.as_slice(),
                directives: e.directives.as_slice(),
            },
        }
    }

    #[inline]
    fn split_schema_def(sd: &'a ast::SchemaDefinition) -> SchemaDefParts<'a, Self> {
        SchemaDefParts {
            description: sd.description.as_ref(),
            directives: sd.directives.as_slice(),
            root_operation_types: sd.root_operation_types.as_slice(),
        }
    }

    #[inline]
    fn split_schema_ext(ext: &'a ast::SchemaExtension) -> SchemaExtParts<'a, Self> {
        SchemaExtParts {
            directives: ext.directives.as_slice(),
            root_operation_types: ext.root_operation_types.as_slice(),
        }
    }

    #[inline]
    fn split_definition(def: &'a ast::Definition) -> DefinitionParts<'a, Self> {
        match def {
            ast::Definition::Operation(_) | ast::Definition::Fragment(_) => {
                DefinitionParts::Executable
            }
            ast::Definition::Schema(sd) => DefinitionParts::Schema(sd),
            ast::Definition::SchemaExtension(ext) => DefinitionParts::SchemaExtension(ext),
            ast::Definition::Type(td) => DefinitionParts::Type(td),
            ast::Definition::TypeExtension(ext) => DefinitionParts::TypeExtension(ext),
            ast::Definition::Directive(dd) => DefinitionParts::Directive(dd),
            ast::Definition::DirectiveExtension(ext) => DefinitionParts::DirectiveExtension(ext),
        }
    }
}

/// Mutable state accumulated while ingesting SDL definitions before extensions
/// and finalization run.
pub(super) struct IngestState<'a, M: AstMode<'a>> {
    pub(super) description: Option<String>,
    pub(super) explicit_schema_def: bool,
    pub(super) query_type: Option<String>,
    pub(super) mutation_type: Option<String>,
    pub(super) subscription_type: Option<String>,
    pub(super) schema_directives: Vec<AppliedDirective>,
    pub(super) types: OrderedMap<String, TypeDef>,
    pub(super) directives: OrderedMap<String, DirectiveDef>,
    pub(super) type_extensions: Vec<M::Node<ast::TypeExtension>>,
    pub(super) schema_extensions: Vec<M::Node<ast::SchemaExtension>>,
    pub(super) directive_extensions: Vec<M::Node<ast::DirectiveExtension>>,
    pub(super) type_directive_provenance: OrderedMap<String, TypeDirectiveProvenance>,
    pub(super) pending_dir_args: Vec<PendingDirectiveArgs<'a>>,
    pub(super) errors: Vec<GraphQLError>,
}

/// Ingest every definition from an SDL document into `state`, deferring schema,
/// type, and directive extensions until base definitions exist.
pub(super) fn ingest_definitions<'a, M: AstMode<'a>>(
    defs: M::List<ast::Definition>,
    state: &mut IngestState<'a, M>,
) {
    for def in M::into_iter(defs) {
        match M::split_definition(def) {
            DefinitionParts::Executable => {
                state.errors.push(GraphQLError::new(
                    "Executable definitions are not allowed in a GraphQL schema document.",
                ));
            }
            DefinitionParts::Schema(sd) => {
                if state.explicit_schema_def {
                    state.errors.push(GraphQLError::new(
                        "Must provide only one schema definition.",
                    ));
                    continue;
                }
                state.explicit_schema_def = true;
                let sd = M::split_schema_def(sd);
                if let Some(d) = M::take_desc(sd.description) {
                    state.description = Some(d);
                }
                for dir in M::into_iter(sd.directives) {
                    state.schema_directives.push(convert_applied_directive::<M>(
                        dir,
                        &mut state.pending_dir_args,
                    ));
                }
                for root in M::into_iter(sd.root_operation_types) {
                    apply_root_op::<M>(
                        root,
                        &mut state.query_type,
                        &mut state.mutation_type,
                        &mut state.subscription_type,
                        &mut state.errors,
                    );
                }
            }
            DefinitionParts::SchemaExtension(ext) => {
                state.schema_extensions.push(ext);
            }
            DefinitionParts::Type(td) => {
                let name = M::as_ref(&td).name().as_str();
                if state.types.contains_key(name) {
                    state.errors.push(GraphQLError::new(format!(
                        "There can be only one type named \"{name}\"."
                    )));
                    continue;
                }
                if is_builtin_scalar(name) {
                    state.errors.push(GraphQLError::new(format!(
                        "Type \"{name}\" cannot redefine built-in scalar type."
                    )));
                    continue;
                }
                if is_introspection_type(name) || name.starts_with("__") {
                    state.errors.push(GraphQLError::new(format!(
                        "Name \"{name}\" must not begin with \"__\", which is reserved by GraphQL introspection."
                    )));
                }
                let converted =
                    convert_type_def::<M>(td, &mut state.pending_dir_args, &mut state.errors);
                let key = converted.name().to_owned();
                state.types.push_unique(key, converted);
            }
            DefinitionParts::TypeExtension(ext) => {
                state.type_extensions.push(ext);
            }
            DefinitionParts::Directive(dd) => {
                let name = M::as_ref(&dd).name.as_str();
                if state.directives.contains_key(name) {
                    state.errors.push(GraphQLError::new(format!(
                        "There can be only one directive named \"@{name}\"."
                    )));
                    continue;
                }
                if name.starts_with("__") {
                    state.errors.push(GraphQLError::new(format!(
                        "Directive name \"@{name}\" must not begin with \"__\", which is reserved by GraphQL introspection."
                    )));
                }
                let converted =
                    convert_directive_def::<M>(dd, &mut state.pending_dir_args, &mut state.errors);
                let key = converted.name.clone();
                state.directives.push_unique(key, converted);
            }
            DefinitionParts::DirectiveExtension(ext) => {
                state.directive_extensions.push(ext);
            }
        }
    }
}

pub(super) fn apply_schema_extensions<'a, M: AstMode<'a>>(state: &mut IngestState<'a, M>) {
    for ext in std::mem::take(&mut state.schema_extensions) {
        let ext = M::split_schema_ext(ext);
        for dir in M::into_iter(ext.directives) {
            state.schema_directives.push(convert_applied_directive::<M>(
                dir,
                &mut state.pending_dir_args,
            ));
        }
        for root in M::into_iter(ext.root_operation_types) {
            apply_root_op::<M>(
                root,
                &mut state.query_type,
                &mut state.mutation_type,
                &mut state.subscription_type,
                &mut state.errors,
            );
        }
    }
}

pub(super) fn apply_directive_extension<'a, M: AstMode<'a>>(
    directives: &mut OrderedMap<String, DirectiveDef>,
    ext: M::Node<ast::DirectiveExtension>,
    pending_dir_args: &mut Vec<PendingDirectiveArgs<'a>>,
    errors: &mut Vec<GraphQLError>,
) {
    let (name_node, ext_dirs) = M::split_directive_ext(ext);
    let name = M::as_ref(&name_node).as_str();
    let Some(existing) = directives.get_mut(name) else {
        errors.push(GraphQLError::new(format!(
            "Cannot extend directive \"@{name}\" because it is not defined."
        )));
        return;
    };
    if existing.deprecation.is_none() {
        existing.deprecation = extract_deprecation(M::as_slice(&ext_dirs));
    }
    for dir in M::into_iter(ext_dirs) {
        existing
            .directives
            .push(convert_applied_directive::<M>(dir, pending_dir_args));
    }
}

fn apply_root_op<'a, M: AstMode<'a>>(
    root: M::Node<ast::RootOperationTypeDefinition>,
    query: &mut Option<String>,
    mutation: &mut Option<String>,
    subscription: &mut Option<String>,
    errors: &mut Vec<GraphQLError>,
) {
    let (operation_type, type_name) = M::split_root_op(root);
    let slot = match operation_type {
        ast::OperationType::Query => query,
        ast::OperationType::Mutation => mutation,
        ast::OperationType::Subscription => subscription,
    };
    if slot.is_some() {
        errors.push(GraphQLError::new(format!(
            "Must provide only one {} type in schema.",
            operation_type.as_str()
        )));
    } else {
        *slot = Some(M::take_name(type_name));
    }
}

fn convert_applied_directive<'a, M: AstMode<'a>>(
    dir: M::Node<ast::Directive>,
    pending_dir_args: &mut Vec<PendingDirectiveArgs<'a>>,
) -> AppliedDirective {
    let (dir_name, dir_args) = M::split_directive(dir);
    let args_slice = M::as_slice(&dir_args);
    let mut arguments = OrderedMap::with_capacity(args_slice.len());
    for arg in args_slice {
        if let Some(val) = Value::from_const_ast(&arg.value) {
            arguments.insert(arg.name.as_str().to_owned(), val);
        }
    }
    let name = M::take_name(dir_name);
    pending_dir_args.push(PendingDirectiveArgs {
        directive_name: name.clone(),
        arguments: M::take_pending_args(dir_args),
    });
    AppliedDirective { name, arguments }
}

fn convert_directives<'a, M: AstMode<'a>>(
    directives: M::List<ast::Directive>,
    pending_dir_args: &mut Vec<PendingDirectiveArgs<'a>>,
) -> Vec<AppliedDirective> {
    if M::as_slice(&directives).is_empty() {
        Vec::new()
    } else {
        M::into_iter(directives)
            .map(|d| convert_applied_directive::<M>(d, pending_dir_args))
            .collect()
    }
}

fn extract_deprecation(directives: &[ast::Directive]) -> Option<Deprecation> {
    if directives.is_empty() {
        return None;
    }
    let dep = directives
        .iter()
        .find(|d| d.name.as_str() == "deprecated")?;
    let reason = dep
        .arguments
        .iter()
        .find(|a| a.name.as_str() == "reason")
        .and_then(|a| match &a.value.kind {
            ast::ValueKind::String(s) => Some(s.value.as_str().to_owned()),
            _ => None,
        })
        .or_else(|| Some("No longer supported".to_owned()));
    Some(Deprecation { reason })
}

fn extract_specified_by_url(directives: &[ast::Directive]) -> Option<String> {
    if directives.is_empty() {
        return None;
    }
    directives
        .iter()
        .find(|d| d.name.as_str() == "specifiedBy")
        .and_then(|d| {
            d.arguments
                .iter()
                .find(|a| a.name.as_str() == "url")
                .and_then(|a| match &a.value.kind {
                    ast::ValueKind::String(s) => Some(s.value.as_str().to_owned()),
                    _ => None,
                })
        })
}

fn convert_input_value<'a, M: AstMode<'a>>(
    iv: M::Node<ast::InputValueDefinition>,
    pending_dir_args: &mut Vec<PendingDirectiveArgs<'a>>,
) -> InputValueDef {
    let iv = M::split_input_value(iv);
    let deprecation = extract_deprecation(M::as_slice(&iv.directives));
    let directives = convert_directives::<M>(iv.directives, pending_dir_args);
    InputValueDef {
        name: M::take_name(iv.name),
        description: M::take_desc(iv.description),
        ty: M::take_type(iv.ty),
        // Coerced deterministically by `coerce_schema_defaults` once all types exist.
        default_value: None,
        default_value_ast: M::take_default_value(iv.default_value),
        deprecation,
        directives,
    }
}

fn convert_field<'a, M: AstMode<'a>>(
    parent_name: &str,
    f: M::Node<ast::FieldDefinition>,
    pending_dir_args: &mut Vec<PendingDirectiveArgs<'a>>,
    errors: &mut Vec<GraphQLError>,
) -> FieldDef {
    let f = M::split_field(f);
    let fname = M::as_ref(&f.name).as_str();
    let mut arguments = OrderedMap::with_capacity(M::as_slice(&f.arguments).len());
    for arg in M::into_iter(f.arguments) {
        let aname = M::as_ref(&arg).name.as_str();
        if aname.starts_with("__") {
            errors.push(GraphQLError::new(format!(
                "Name \"{parent_name}.{fname}:({aname}:)\" must not begin with \"__\", which is reserved by GraphQL introspection."
            )));
        }
        if arguments.contains_key(aname) {
            errors.push(GraphQLError::new(format!(
                "Field argument \"{parent_name}.{fname}({aname}:)\" can only be defined once."
            )));
            continue;
        }
        let iv = convert_input_value::<M>(arg, pending_dir_args);
        let key = iv.name.clone();
        arguments.push_unique(key, iv);
    }
    let deprecation = extract_deprecation(M::as_slice(&f.directives));
    let directives = convert_directives::<M>(f.directives, pending_dir_args);
    FieldDef {
        name: M::take_name(f.name),
        description: M::take_desc(f.description),
        arguments,
        ty: M::take_type(f.ty),
        deprecation,
        directives,
    }
}

fn collect_fields<'a, M: AstMode<'a>>(
    parent_name: &str,
    raw_fields: M::List<ast::FieldDefinition>,
    pending_dir_args: &mut Vec<PendingDirectiveArgs<'a>>,
    errors: &mut Vec<GraphQLError>,
) -> OrderedMap<String, FieldDef> {
    let mut fields = OrderedMap::with_capacity(M::as_slice(&raw_fields).len());
    for f in M::into_iter(raw_fields) {
        let fname = M::as_ref(&f).name.as_str();
        if fname.starts_with("__") {
            errors.push(GraphQLError::new(format!(
                "Field \"{parent_name}.{fname}\" must not begin with \"__\", which is reserved by GraphQL introspection."
            )));
        }
        if fields.contains_key(fname) {
            errors.push(GraphQLError::new(format!(
                "Field \"{parent_name}.{fname}\" can only be defined once."
            )));
            continue;
        }
        let fdef = convert_field::<M>(parent_name, f, pending_dir_args, errors);
        let key = fdef.name.clone();
        fields.push_unique(key, fdef);
    }
    fields
}

fn collect_unique_names<'a, M: AstMode<'a>>(
    raw_names: M::List<ast::Name>,
    mut on_dup: impl FnMut(&str),
) -> Vec<String> {
    let len = M::as_slice(&raw_names).len();
    if len <= 1 {
        M::into_iter(raw_names).map(M::take_name).collect()
    } else {
        let mut out = Vec::with_capacity(len);
        for item in M::into_iter(raw_names) {
            let name = M::as_ref(&item).as_str();
            if out.iter().any(|existing: &String| existing == name) {
                on_dup(name);
                continue;
            }
            out.push(M::take_name(item));
        }
        out
    }
}

#[expect(clippy::too_many_lines)]
fn convert_type_def<'a, M: AstMode<'a>>(
    td: M::Node<ast::TypeDefinition>,
    pending_dir_args: &mut Vec<PendingDirectiveArgs<'a>>,
    errors: &mut Vec<GraphQLError>,
) -> TypeDef {
    match M::split_type_def(td) {
        TypeDefParts::Scalar {
            name,
            description,
            directives,
        } => {
            let specified_by_url = extract_specified_by_url(M::as_slice(&directives));
            let directives = convert_directives::<M>(directives, pending_dir_args);
            TypeDef::Scalar(ScalarType {
                name: M::take_name(name),
                description: M::take_desc(description),
                specified_by_url,
                directives,
                coercer: None,
            })
        }
        TypeDefParts::Object {
            name,
            description,
            interfaces,
            fields,
            directives,
        } => {
            let oname = M::as_ref(&name).as_str();
            let fields = collect_fields::<M>(oname, fields, pending_dir_args, errors);
            let interfaces = collect_unique_names::<M>(interfaces, |iname| {
                errors.push(GraphQLError::new(format!(
                    "Type \"{oname}\" can only implement \"{iname}\" once."
                )));
            });
            let directives = convert_directives::<M>(directives, pending_dir_args);
            TypeDef::Object(ObjectType {
                name: M::take_name(name),
                description: M::take_desc(description),
                interfaces,
                fields,
                directives,
            })
        }
        TypeDefParts::Interface {
            name,
            description,
            interfaces,
            fields,
            directives,
        } => {
            let iname = M::as_ref(&name).as_str();
            let fields = collect_fields::<M>(iname, fields, pending_dir_args, errors);
            let interfaces = collect_unique_names::<M>(interfaces, |parent| {
                errors.push(GraphQLError::new(format!(
                    "Interface \"{iname}\" can only implement \"{parent}\" once."
                )));
            });
            let directives = convert_directives::<M>(directives, pending_dir_args);
            TypeDef::Interface(InterfaceType {
                name: M::take_name(name),
                description: M::take_desc(description),
                interfaces,
                fields,
                directives,
            })
        }
        TypeDefParts::Union {
            name,
            description,
            member_types,
            directives,
        } => {
            let uname = M::as_ref(&name).as_str();
            let possible_types = collect_unique_names::<M>(member_types, |mname| {
                errors.push(GraphQLError::new(format!(
                    "Union type \"{uname}\" can only include type \"{mname}\" once."
                )));
            });
            let directives = convert_directives::<M>(directives, pending_dir_args);
            TypeDef::Union(UnionType {
                name: M::take_name(name),
                description: M::take_desc(description),
                possible_types,
                directives,
            })
        }
        TypeDefParts::Enum {
            name,
            description,
            values: raw_values,
            directives,
        } => {
            let ename = M::as_ref(&name).as_str();
            let mut values = OrderedMap::with_capacity(M::as_slice(&raw_values).len());
            for v in M::into_iter(raw_values) {
                let v = M::split_enum_value(v);
                let vname = M::as_ref(&v.name).as_str();
                if vname.starts_with("__") {
                    errors.push(GraphQLError::new(format!(
                        "Enum value \"{ename}.{vname}\" must not begin with \"__\", which is reserved by GraphQL introspection."
                    )));
                }
                if values.contains_key(vname) {
                    errors.push(GraphQLError::new(format!(
                        "Enum value \"{ename}.{vname}\" can only be defined once."
                    )));
                    continue;
                }
                let deprecation = extract_deprecation(M::as_slice(&v.directives));
                let directives = convert_directives::<M>(v.directives, pending_dir_args);
                let val_name = M::take_name(v.name);
                let key = val_name.clone();
                values.push_unique(
                    key,
                    EnumValueDef {
                        name: val_name,
                        description: M::take_desc(v.description),
                        deprecation,
                        directives,
                    },
                );
            }
            let directives = convert_directives::<M>(directives, pending_dir_args);
            TypeDef::Enum(EnumType {
                name: M::take_name(name),
                description: M::take_desc(description),
                values,
                directives,
            })
        }
        TypeDefParts::InputObject {
            name,
            description,
            fields: raw_fields,
            directives,
        } => {
            let ioname = M::as_ref(&name).as_str();
            let mut fields = OrderedMap::with_capacity(M::as_slice(&raw_fields).len());
            for f in M::into_iter(raw_fields) {
                let fname = M::as_ref(&f).name.as_str();
                if fname.starts_with("__") {
                    errors.push(GraphQLError::new(format!(
                        "Input field \"{ioname}.{fname}\" must not begin with \"__\", which is reserved by GraphQL introspection."
                    )));
                }
                if fields.contains_key(fname) {
                    errors.push(GraphQLError::new(format!(
                        "Input field \"{ioname}.{fname}\" can only be defined once."
                    )));
                    continue;
                }
                let iv = convert_input_value::<M>(f, pending_dir_args);
                let key = iv.name.clone();
                fields.push_unique(key, iv);
            }
            let is_one_of = M::as_slice(&directives)
                .iter()
                .any(|d| d.name.as_str() == "oneOf");
            let directives = convert_directives::<M>(directives, pending_dir_args);
            TypeDef::InputObject(InputObjectType {
                name: M::take_name(name),
                description: M::take_desc(description),
                is_one_of,
                fields,
                directives,
            })
        }
    }
}

fn convert_directive_def<'a, M: AstMode<'a>>(
    dd: M::Node<ast::DirectiveDefinition>,
    pending_dir_args: &mut Vec<PendingDirectiveArgs<'a>>,
    errors: &mut Vec<GraphQLError>,
) -> DirectiveDef {
    let dd = M::split_directive_def(dd);
    let dname = M::as_ref(&dd.name).as_str();
    let mut arguments = OrderedMap::with_capacity(M::as_slice(&dd.arguments).len());
    for arg in M::into_iter(dd.arguments) {
        let aname = M::as_ref(&arg).name.as_str();
        if aname.starts_with("__") {
            errors.push(GraphQLError::new(format!(
                "Argument \"@{dname}({aname}:)\" must not begin with \"__\", which is reserved by GraphQL introspection."
            )));
        }
        if arguments.contains_key(aname) {
            errors.push(GraphQLError::new(format!(
                "Argument \"@{dname}({aname}:)\" can only be defined once."
            )));
            continue;
        }
        let iv = convert_input_value::<M>(arg, pending_dir_args);
        let key = iv.name.clone();
        arguments.push_unique(key, iv);
    }
    let deprecation = extract_deprecation(M::as_slice(&dd.directives));
    let directives = convert_directives::<M>(dd.directives, pending_dir_args);
    DirectiveDef {
        name: M::take_name(dd.name),
        description: M::take_desc(dd.description),
        arguments,
        is_repeatable: dd.repeatable,
        locations: dd.locations,
        deprecation,
        directives,
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn record_type_extension_directives(
    provenance: &mut OrderedMap<String, TypeDirectiveProvenance>,
    type_name: &str,
    base_len: usize,
    ext_range: std::ops::Range<usize>,
    scope: DirectiveScope,
    added_fields: Vec<String>,
) {
    if ext_range.is_empty() {
        return;
    }
    let prov = if let Some(existing) = provenance.get_mut(type_name) {
        existing
    } else {
        let mut blocks = Vec::with_capacity(2);
        if base_len > 0 {
            blocks.push(DirectiveBlock {
                range: 0..base_len,
                scope: DirectiveScope::Base,
            });
        }
        provenance.push_unique(
            type_name.to_owned(),
            TypeDirectiveProvenance {
                blocks,
                field_blocks: OrderedMap::new(),
            },
        );
        provenance
            .get_mut(type_name)
            .expect("just inserted provenance entry")
    };
    let block_idx = prov.blocks.len();
    prov.blocks.push(DirectiveBlock {
        range: ext_range,
        scope,
    });
    match scope {
        DirectiveScope::FieldExtension => {
            for field_name in added_fields {
                prov.field_blocks.push_unique(field_name, block_idx);
            }
        }
        DirectiveScope::Base | DirectiveScope::TypeExtension => {}
    }
}

#[expect(clippy::too_many_lines)]
pub(super) fn apply_type_extension<'a, M: AstMode<'a>>(
    types: &mut OrderedMap<String, TypeDef>,
    type_directive_provenance: &mut OrderedMap<String, TypeDirectiveProvenance>,
    ext: M::Node<ast::TypeExtension>,
    pending_dir_args: &mut Vec<PendingDirectiveArgs<'a>>,
    errors: &mut Vec<GraphQLError>,
) {
    let name = M::as_ref(&ext).name().as_str().to_owned();
    let Some(existing) = types.get_mut(&name) else {
        errors.push(GraphQLError::new(format!(
            "Cannot extend type \"{name}\" because it is not defined."
        )));
        return;
    };

    match (existing, M::split_type_ext(ext)) {
        (TypeDef::Scalar(s), TypeExtParts::Scalar { directives }) => {
            if !is_builtin_scalar(&s.name) && s.specified_by_url.is_none() {
                s.specified_by_url = extract_specified_by_url(M::as_slice(&directives));
            }
            s.directives.extend(
                M::into_iter(directives)
                    .map(|d| convert_applied_directive::<M>(d, pending_dir_args)),
            );
        }
        (
            TypeDef::Object(o),
            TypeExtParts::Object {
                interfaces,
                fields,
                directives,
            },
        ) => {
            for iface in M::into_iter(interfaces) {
                let iname = M::as_ref(&iface).as_str();
                if o.interfaces.iter().any(|i| i == iname) {
                    errors.push(GraphQLError::new(format!(
                        "Type \"{name}\" already implements \"{iname}\". It cannot also be implemented in this type extension."
                    )));
                } else {
                    o.interfaces.push(M::take_name(iface));
                }
            }
            let has_fields = !M::as_slice(&fields).is_empty();
            let has_directives = !M::as_slice(&directives).is_empty();
            let mut added_fields = if has_fields && has_directives {
                Vec::with_capacity(M::as_slice(&fields).len())
            } else {
                Vec::new()
            };
            for f in M::into_iter(fields) {
                let fname = M::as_ref(&f).name.as_str();
                if fname.starts_with("__") {
                    errors.push(GraphQLError::new(format!(
                        "Field \"{name}.{fname}\" must not begin with \"__\", which is reserved by GraphQL introspection."
                    )));
                }
                if o.fields.contains_key(fname) {
                    errors.push(GraphQLError::new(format!(
                        "Field \"{name}.{fname}\" already exists in the schema. It cannot also be defined in this type extension."
                    )));
                } else {
                    let fdef = convert_field::<M>(&name, f, pending_dir_args, errors);
                    let key = fdef.name.clone();
                    if has_directives {
                        added_fields.push(key.clone());
                    }
                    o.fields.push_unique(key, fdef);
                }
            }
            if has_directives {
                let dir_start = o.directives.len();
                o.directives.extend(
                    M::into_iter(directives)
                        .map(|d| convert_applied_directive::<M>(d, pending_dir_args)),
                );
                let dir_end = o.directives.len();
                let scope = if has_fields {
                    DirectiveScope::FieldExtension
                } else {
                    DirectiveScope::TypeExtension
                };
                record_type_extension_directives(
                    type_directive_provenance,
                    &name,
                    dir_start,
                    dir_start..dir_end,
                    scope,
                    added_fields,
                );
            }
        }
        (
            TypeDef::Interface(i),
            TypeExtParts::Interface {
                interfaces,
                fields,
                directives,
            },
        ) => {
            for iface in M::into_iter(interfaces) {
                let iname = M::as_ref(&iface).as_str();
                if i.interfaces.iter().any(|existing_i| existing_i == iname) {
                    errors.push(GraphQLError::new(format!(
                        "Interface \"{name}\" already implements \"{iname}\"."
                    )));
                } else {
                    i.interfaces.push(M::take_name(iface));
                }
            }
            let has_fields = !M::as_slice(&fields).is_empty();
            let has_directives = !M::as_slice(&directives).is_empty();
            let mut added_fields = if has_fields && has_directives {
                Vec::with_capacity(M::as_slice(&fields).len())
            } else {
                Vec::new()
            };
            for f in M::into_iter(fields) {
                let fname = M::as_ref(&f).name.as_str();
                if fname.starts_with("__") {
                    errors.push(GraphQLError::new(format!(
                        "Field \"{name}.{fname}\" must not begin with \"__\", which is reserved by GraphQL introspection."
                    )));
                }
                if i.fields.contains_key(fname) {
                    errors.push(GraphQLError::new(format!(
                        "Field \"{name}.{fname}\" already exists in the schema."
                    )));
                } else {
                    let fdef = convert_field::<M>(&name, f, pending_dir_args, errors);
                    let key = fdef.name.clone();
                    if has_directives {
                        added_fields.push(key.clone());
                    }
                    i.fields.push_unique(key, fdef);
                }
            }
            if has_directives {
                let dir_start = i.directives.len();
                i.directives.extend(
                    M::into_iter(directives)
                        .map(|d| convert_applied_directive::<M>(d, pending_dir_args)),
                );
                let dir_end = i.directives.len();
                let scope = if has_fields {
                    DirectiveScope::FieldExtension
                } else {
                    DirectiveScope::TypeExtension
                };
                record_type_extension_directives(
                    type_directive_provenance,
                    &name,
                    dir_start,
                    dir_start..dir_end,
                    scope,
                    added_fields,
                );
            }
        }
        (
            TypeDef::Union(u),
            TypeExtParts::Union {
                member_types,
                directives,
            },
        ) => {
            for m in M::into_iter(member_types) {
                let mname = M::as_ref(&m).as_str();
                if u.possible_types
                    .iter()
                    .any(|existing_m| existing_m == mname)
                {
                    errors.push(GraphQLError::new(format!(
                        "Union type \"{name}\" already includes type \"{mname}\"."
                    )));
                } else {
                    u.possible_types.push(M::take_name(m));
                }
            }
            u.directives.extend(
                M::into_iter(directives)
                    .map(|d| convert_applied_directive::<M>(d, pending_dir_args)),
            );
        }
        (TypeDef::Enum(en), TypeExtParts::Enum { values, directives }) => {
            for v in M::into_iter(values) {
                let v = M::split_enum_value(v);
                let vname = M::as_ref(&v.name).as_str();
                if vname.starts_with("__") {
                    errors.push(GraphQLError::new(format!(
                        "Enum value \"{name}.{vname}\" must not begin with \"__\", which is reserved by GraphQL introspection."
                    )));
                }
                if en.values.contains_key(vname) {
                    errors.push(GraphQLError::new(format!(
                        "Enum value \"{name}.{vname}\" already exists in the schema."
                    )));
                } else {
                    let deprecation = extract_deprecation(M::as_slice(&v.directives));
                    let directives = convert_directives::<M>(v.directives, pending_dir_args);
                    let val_name = M::take_name(v.name);
                    let key = val_name.clone();
                    en.values.push_unique(
                        key,
                        EnumValueDef {
                            name: val_name,
                            description: M::take_desc(v.description),
                            deprecation,
                            directives,
                        },
                    );
                }
            }
            en.directives.extend(
                M::into_iter(directives)
                    .map(|d| convert_applied_directive::<M>(d, pending_dir_args)),
            );
        }
        (TypeDef::InputObject(io), TypeExtParts::InputObject { fields, directives }) => {
            if M::as_slice(&directives)
                .iter()
                .any(|d| d.name.as_str() == "oneOf")
            {
                errors.push(GraphQLError::new(format!(
                    "Input Object extension \"{name}\" cannot apply the \"@oneOf\" directive."
                )));
            }
            for f in M::into_iter(fields) {
                let fname = M::as_ref(&f).name.as_str();
                if fname.starts_with("__") {
                    errors.push(GraphQLError::new(format!(
                        "Input field \"{name}.{fname}\" must not begin with \"__\", which is reserved by GraphQL introspection."
                    )));
                }
                if io.fields.contains_key(fname) {
                    errors.push(GraphQLError::new(format!(
                        "Input field \"{name}.{fname}\" already exists in the schema."
                    )));
                } else {
                    let iv = convert_input_value::<M>(f, pending_dir_args);
                    let key = iv.name.clone();
                    io.fields.push_unique(key, iv);
                }
            }
            io.directives.extend(
                M::into_iter(directives)
                    .map(|d| convert_applied_directive::<M>(d, pending_dir_args)),
            );
        }
        (existing_ty, _) => {
            errors.push(GraphQLError::new(format!(
                "Cannot extend {} type \"{name}\" with a mismatched extension kind.",
                existing_ty.kind_name()
            )));
        }
    }
}
