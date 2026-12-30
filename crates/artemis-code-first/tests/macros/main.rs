//! Macro-backed integration tests for `artemis-code-first` (`required-features = ["macros"]`).

use artemis_parser::{
    Definition, Document, FieldDefinition, TypeDefinition, parse_type_system, print_type,
};

mod code_first;
mod extractors;
mod hybrid;
mod local_context;

pub(crate) fn parse_sdl(sdl: &str) -> Document {
    parse_type_system(sdl)
        .into_result()
        .unwrap_or_else(|e| panic!("invalid generated SDL:\n{sdl}\nerrors: {e:?}"))
}

pub(crate) fn defined_type_names(doc: &Document) -> Vec<&str> {
    doc.definitions
        .iter()
        .filter_map(|def| match def {
            Definition::Type(td) => Some(match td {
                TypeDefinition::Scalar(t) => t.name.value.as_str(),
                TypeDefinition::Object(t) => t.name.value.as_str(),
                TypeDefinition::Interface(t) => t.name.value.as_str(),
                TypeDefinition::Union(t) => t.name.value.as_str(),
                TypeDefinition::Enum(t) => t.name.value.as_str(),
                TypeDefinition::InputObject(t) => t.name.value.as_str(),
            }),
            Definition::Schema(_)
            | Definition::Directive(_)
            | Definition::SchemaExtension(_)
            | Definition::TypeExtension(_)
            | Definition::DirectiveExtension(_)
            | Definition::Operation(_)
            | Definition::Fragment(_) => None,
        })
        .collect()
}

pub(crate) fn object_field<'a>(
    doc: &'a Document,
    type_name: &str,
    field_name: &str,
) -> &'a FieldDefinition {
    doc.definitions
        .iter()
        .find_map(|def| match def {
            Definition::Type(TypeDefinition::Object(obj)) if obj.name.value == type_name => {
                obj.fields.iter().find(|f| f.name.value == field_name)
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("missing SDL field `{type_name}.{field_name}`"))
}

pub(crate) fn assert_field_sig(
    doc: &Document,
    type_name: &str,
    field_name: &str,
    expected_args: &[(&str, &str)],
    expected_ret: &str,
) {
    let field = object_field(doc, type_name, field_name);
    let actual_args: Vec<(&str, String)> = field
        .arguments
        .iter()
        .map(|a| (a.name.value.as_str(), print_type(&a.ty)))
        .collect();
    let expected: Vec<(&str, String)> = expected_args
        .iter()
        .map(|&(n, t)| (n, t.to_owned()))
        .collect();
    assert_eq!(actual_args, expected, "args of {type_name}.{field_name}");
    assert_eq!(
        print_type(&field.ty),
        expected_ret,
        "return type of {type_name}.{field_name}"
    );
}
