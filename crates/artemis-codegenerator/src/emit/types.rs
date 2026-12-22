//! Emission of GraphQL scalars, enums, structs (input and object),
//! interfaces/unions, resolver argument structs, and value literals.

use artemis_core::Value;

use crate::hash::FxHashSet;
use crate::paths::Rt;
use crate::plan::{
    AbstractItem, ArgsItem, DefaultExpr, EnumItem, EnumValueItem, FieldItem, FieldTakeKind,
    FieldValueKind, ScalarItem, StructItem, StructKind, kind_word,
};
use crate::writer::{Code, lit_len};

use super::Emitter;

impl Emitter<'_> {
    pub(super) fn scalar(&self, c: &mut Code, s: &ScalarItem<'_>) {
        c.blank();
        Self::doc_with_note(c, s.description, |c| {
            if s.mapped {
                c.push("The GraphQL ");
                c.push(kind_word(s.kind));
                c.push(" `");
                c.push(s.name);
                c.push("`, mapped to `");
                c.push(s.target);
                c.push("`.");
            } else {
                c.push("The GraphQL scalar `");
                c.push(s.name);
                c.push("`.");
            }
        });
        c.begin_line();
        c.push("pub type ");
        c.push(self.s(s.rust));
        c.push(" = ");
        c.push(s.target);
        c.push_char(';');
        c.end_line();
    }

    pub(super) fn enumeration(&self, c: &mut Code, e: &EnumItem<'_>) {
        let values = self.plan.enum_values(e.values);
        let e_rust = self.s(e.rust);
        let deprecated = values.iter().any(|v| v.deprecated.is_some());
        self.enum_def_and_as_str(c, e, values, e_rust, deprecated);
        self.enum_from_value(c, e, values, e_rust, deprecated);
        self.enum_into_and_field_values(c, e_rust);
    }

    fn enum_def_and_as_str(
        &self,
        c: &mut Code,
        e: &EnumItem<'_>,
        values: &[EnumValueItem<'_>],
        e_rust: &str,
        deprecated: bool,
    ) {
        c.blank();
        Self::doc_with_note(c, e.description, |c| {
            c.push("The GraphQL enum `");
            c.push(e.name);
            c.push("`.");
        });
        Self::emit_attrs(c, self.enum_derive_line.as_deref(), &e.attrs);
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        c.begin_line();
        c.push("pub enum ");
        c.push(e_rust);
        c.push(" {");
        c.end_open();
        for v in values {
            Self::doc_with_note(c, v.description, |c| {
                c.push_char('`');
                c.push(v.name);
                c.push_char('`');
            });
            Self::deprecated(c, v.deprecated);
            c.begin_line();
            c.push(self.s(v.rust));
            c.push_char(',');
            c.end_line();
        }
        c.close("}");

        c.blank();
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        c.begin_line();
        c.push("impl ");
        c.push(e_rust);
        c.push(" {");
        c.end_open();
        c.line("/// The GraphQL name of this value.");
        c.open("pub const fn as_str(self) -> &'static str {");
        if values.is_empty() {
            c.line("match self {}");
        } else {
            c.open("match self {");
            for v in values {
                c.begin_line();
                c.push("Self::");
                c.push(self.s(v.rust));
                c.push(" => ");
                c.push_lit(v.name);
                c.push_char(',');
                c.end_line();
            }
            c.close("}");
        }
        c.close("}");
        c.blank();
        c.begin_line();
        c.push("fn from_name(name: &str) -> ");
        c.push(self.rt(Rt::Result));
        c.push("<Self, ");
        c.push(self.rt(Rt::Error));
        c.push("> {");
        c.end_open();
        let unknown = self.rt(Rt::UnknownEnumValue);
        if values.is_empty() {
            c.begin_line();
            c.push("Err(");
            c.push(unknown);
            c.push_char('(');
            c.push_lit(e.name);
            c.push(", name))");
            c.end_line();
        } else {
            c.open("match name {");
            for v in values {
                c.begin_line();
                c.push_lit(v.name);
                c.push(" => Ok(Self::");
                c.push(self.s(v.rust));
                c.push("),");
                c.end_line();
            }
            c.begin_line();
            c.push("other => Err(");
            c.push(unknown);
            c.push_char('(');
            c.push_lit(e.name);
            c.push(", other)),");
            c.end_line();
            c.close("}");
        }
        c.close("}");
        c.close("}");
    }

    fn enum_from_value(
        &self,
        c: &mut Code,
        e: &EnumItem<'_>,
        _values: &[EnumValueItem<'_>],
        e_rust: &str,
        deprecated: bool,
    ) {
        let (value, error, res) = (self.rt(Rt::Value), self.rt(Rt::Error), self.rt(Rt::Result));
        let obj_field = self.rt(Rt::ObjectField);
        c.blank();
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::FromValue));
        c.push(" for ");
        c.push(e_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn from_value(value: &");
        c.push(value);
        c.push(") -> ");
        c.push(res);
        c.push("<Self, ");
        c.push(error);
        c.push("> {");
        c.end_open();
        c.begin_line();
        c.push("Self::from_name(");
        c.push(self.rt(Rt::EnumValue));
        c.push("(value, ");
        c.push_lit(e.name);
        c.push(")?)");
        c.end_line();
        c.close("}");
        c.blank();
        c.begin_line();
        c.push("fn from_object_field(field: ");
        c.push(obj_field);
        c.push("<'_>) -> ");
        c.push(res);
        c.push("<Self, ");
        c.push(error);
        c.push("> {");
        c.end_open();
        c.begin_line();
        c.push(self.rt(Rt::Codegen));
        c.push("::from_enum_field(field, Self::from_name)");
        c.end_line();
        c.close("}");
        c.close("}");
    }

    fn enum_into_and_field_values(&self, c: &mut Code, e_rust: &str) {
        let value = self.rt(Rt::Value);
        c.blank();
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::IntoValue));
        c.push(" for ");
        c.push(e_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn into_value(self) -> ");
        c.push(value);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push(value);
        c.push("::Enum(self.as_str().to_owned())");
        c.end_line();
        c.close("}");
        c.close("}");

        let obj_field = self.rt(Rt::ObjectField);
        c.blank();
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::AsFieldValue));
        c.push(" for ");
        c.push(e_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn as_field_value(&self) -> ");
        c.push(obj_field);
        c.push("<'_> {");
        c.end_open();
        c.begin_line();
        c.push(obj_field);
        c.push("::Enum(self.as_str())");
        c.end_line();
        c.close("}");
        c.close("}");

        c.blank();
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::TakeFieldValue));
        c.push(" for ");
        c.push(e_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn take_field_value(&mut self) -> ");
        c.push(value);
        c.push(" {");
        c.end_open();
        c.line("(*self).into_value()");
        c.close("}");
        c.close("}");
    }

    /// An input object or object type's struct (or `@oneOf` enum), with
    /// its conversions.
    pub(super) fn structure(&self, c: &mut Code, s: &StructItem<'_>) {
        let fields = self.plan.fields(s.fields);
        let s_rust = self.s(s.rust);
        let deprecated = Self::any_deprecated(fields);
        c.blank();
        Self::doc_with_note(c, s.description, |c| match s.kind {
            StructKind::OneOfInput => {
                c.push("The GraphQL `@oneOf` input object `");
                c.push(s.name);
                c.push("`: exactly one field is set.");
            }
            StructKind::Input => {
                c.push("The GraphQL input object `");
                c.push(s.name);
                c.push("`.");
            }
            StructKind::Object { resolved_by } => {
                c.push("The GraphQL object type `");
                c.push(s.name);
                c.push("`.");
                if let Some((trait_sym, resolved_range)) = resolved_by {
                    c.push(" Resolved by [`");
                    c.push(self.s(trait_sym));
                    c.push("`]: ");
                    for (i, field) in self.plan.resolved(resolved_range).iter().enumerate() {
                        if i > 0 {
                            c.push(", ");
                        }
                        c.push_char('`');
                        c.push(field);
                        c.push_char('`');
                    }
                    c.push_char('.');
                }
            }
        });
        Self::emit_attrs(c, self.derive_line.as_deref(), &s.attrs);
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        match s.kind {
            StructKind::OneOfInput => {
                c.begin_line();
                c.push("pub enum ");
                c.push(s_rust);
                c.push(" {");
                c.end_open();
                for f in fields {
                    Self::field_docs(c, f, "The field", "field");
                    Self::deprecated(c, f.deprecated);
                    c.begin_line();
                    c.push(self.s(f.rust));
                    c.push_char('(');
                    c.push(self.s(f.ty));
                    c.push("),");
                    c.end_line();
                }
                c.close("}");
                self.one_of_conversions(c, s, fields);
            }
            StructKind::Input | StructKind::Object { .. } => {
                if fields.is_empty() {
                    c.begin_line();
                    c.push("pub struct ");
                    c.push(s_rust);
                    c.push(" {}");
                    c.end_line();
                } else {
                    c.begin_line();
                    c.push("pub struct ");
                    c.push(s_rust);
                    c.push(" {");
                    c.end_open();
                    for f in fields {
                        Self::field_docs(c, f, "The field", "field");
                        Self::deprecated(c, f.deprecated);
                        c.begin_line();
                        c.push("pub ");
                        c.push(self.s(f.rust));
                        c.push(": ");
                        c.push(self.s(f.ty));
                        c.push_char(',');
                        c.end_line();
                    }
                    c.close("}");
                }
                match s.kind {
                    StructKind::Input => self.input_struct_conversions(c, s, fields),
                    StructKind::Object { .. } => self.object_struct_conversions(c, s, fields),
                    StructKind::OneOfInput => unreachable!(),
                }
            }
        }
        if s.boxed {
            self.box_conversions(c, s_rust);
        }
    }

    fn input_struct_conversions(&self, c: &mut Code, s: &StructItem<'_>, fields: &[FieldItem<'_>]) {
        let s_rust = self.s(s.rust);
        let deprecated = Self::any_deprecated(fields);
        self.input_struct_into_value(c, s_rust, fields, deprecated);
        self.input_struct_from_value(c, s, s_rust, fields, deprecated);
    }

    fn input_struct_into_value(
        &self,
        c: &mut Code,
        s_rust: &str,
        fields: &[FieldItem<'_>],
        deprecated: bool,
    ) {
        let value = self.rt(Rt::Value);
        c.blank();
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::IntoValue));
        c.push(" for ");
        c.push(s_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn into_value(self) -> ");
        c.push(value);
        c.push(" {");
        c.end_open();
        if fields.is_empty() {
            c.begin_line();
            c.push(value);
            c.push("::empty_object()");
            c.end_line();
        } else {
            let entries_len: usize = fields
                .iter()
                .map(|f| {
                    "(".len()
                        + lit_len(f.key)
                        + ", self.".len()
                        + self.s(f.rust).len()
                        + ".into_value())".len()
                })
                .sum();
            let one_line_len = value.len()
                + "::object_unique([".len()
                + entries_len
                + fields.len().saturating_sub(1) * ", ".len()
                + "])".len();
            if c.fits_len(one_line_len) {
                c.begin_line();
                c.push(value);
                c.push("::object_unique([");
                for (i, f) in fields.iter().enumerate() {
                    if i > 0 {
                        c.push(", ");
                    }
                    c.push_char('(');
                    c.push_lit(f.key);
                    c.push(", self.");
                    c.push(self.s(f.rust));
                    c.push(".into_value())");
                }
                c.push("])");
                c.end_line();
            } else {
                c.begin_line();
                c.push(value);
                c.push("::object_unique([");
                c.end_open();
                for f in fields {
                    c.begin_line();
                    c.push_char('(');
                    c.push_lit(f.key);
                    c.push(", self.");
                    c.push(self.s(f.rust));
                    c.push(".into_value()),");
                    c.end_line();
                }
                c.close("])");
            }
        }
        c.close("}");
        c.close("}");
    }

    fn input_struct_from_value(
        &self,
        c: &mut Code,
        s: &StructItem<'_>,
        s_rust: &str,
        fields: &[FieldItem<'_>],
        deprecated: bool,
    ) {
        let value = self.rt(Rt::Value);
        c.blank();
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::FromValue));
        c.push(" for ");
        c.push(s_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn from_value(value: &");
        c.push(value);
        c.push(") -> ");
        c.push(self.rt(Rt::Result));
        c.push("<Self, ");
        c.push(self.rt(Rt::Error));
        c.push("> {");
        c.end_open();
        if fields.is_empty() {
            c.begin_line();
            c.push(self.rt(Rt::InputObject));
            c.push("(value, ");
            c.push_lit(s.name);
            c.push(")?;");
            c.end_line();
            c.line("Ok(Self {})");
        } else {
            c.begin_line();
            c.push("let object = ");
            c.push(self.rt(Rt::InputObject));
            c.push("(value, ");
            c.push_lit(s.name);
            c.push(")?;");
            c.end_line();
            c.open("Ok(Self {");
            for f in fields {
                c.begin_line();
                c.push(self.s(f.rust));
                c.push(": ");
                match f.default {
                    Some(DefaultExpr::Typed(expr)) => {
                        c.push(self.rt(Rt::InputFieldOrElse));
                        c.push("(object, ");
                        c.push_lit(s.name);
                        c.push(", ");
                        c.push_lit(f.key);
                        c.push(", || ");
                        c.push(self.s(expr));
                        c.push(")?,");
                    }
                    Some(DefaultExpr::Value(default)) => {
                        c.push(self.rt(Rt::Codegen));
                        c.push("::input_field_or_default(object, ");
                        c.push_lit(s.name);
                        c.push(", ");
                        c.push_lit(f.key);
                        c.push(", || ");
                        self.push_value_expr(c, default);
                        c.push(")?,");
                    }
                    None => {
                        c.push(self.rt(Rt::InputField));
                        c.push("(object, ");
                        c.push_lit(s.name);
                        c.push(", ");
                        c.push_lit(f.key);
                        c.push(")?,");
                    }
                }
                c.end_line();
            }
            c.close("})");
        }
        c.close("}");
        c.close("}");
    }

    fn object_struct_conversions(
        &self,
        c: &mut Code,
        s: &StructItem<'_>,
        fields: &[FieldItem<'_>],
    ) {
        let s_rust = self.s(s.rust);
        let deprecated = Self::any_deprecated(fields);
        self.object_typed_object_impl(c, s, s_rust, fields, deprecated);
        self.object_value_impls(c, s_rust);
        if s.takeable {
            self.object_take_field_value_impl(c, s_rust, fields, deprecated);
        }
        self.object_from_value_impl(c, s, s_rust, fields, deprecated);
    }

    #[allow(clippy::too_many_lines)]
    fn object_typed_object_impl(
        &self,
        c: &mut Code,
        s: &StructItem<'_>,
        s_rust: &str,
        fields: &[FieldItem<'_>],
        deprecated: bool,
    ) {
        let visible_count = fields.iter().filter(|f| !f.extra_doc).count();
        let value = self.rt(Rt::Value);
        let option = self.rt(Rt::Option);
        let obj_field = self.rt(Rt::ObjectField);
        let typed_obj = self.rt(Rt::TypedObject);
        let map = self.rt(Rt::OrderedMap);
        let string = self.rt(Rt::String);
        let arc = self.rt(Rt::Arc);
        let any = self.rt(Rt::Any);
        let send = self.rt(Rt::Send);
        let sync = self.rt(Rt::Sync);

        let has_clone_field = fields.iter().any(|f| {
            !f.extra_doc
                && matches!(
                    f.value_kind,
                    FieldValueKind::CloneOnly | FieldValueKind::CloneAsTake
                )
        });
        c.blank();
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        if has_clone_field {
            c.line("#[allow(clippy::clone_on_copy)]");
        }
        c.begin_line();
        c.push("impl ");
        c.push(typed_obj);
        c.push(" for ");
        c.push(s_rust);
        c.push(" {");
        c.end_open();
        c.open("fn type_name(&self) -> &'static str {");
        c.begin_line();
        c.push_lit(s.name);
        c.end_line();
        c.close("}");
        c.blank();
        if visible_count == 0 {
            c.begin_line();
            c.push("fn field(&self, _name: &str) -> ");
            c.push(option);
            c.push_char('<');
            c.push(obj_field);
            c.push("<'_>> {");
            c.end_open();
            c.line("None");
            c.close("}");
            c.blank();
            c.begin_line();
            c.push("fn take_field(&mut self, _name: &str) -> ");
            c.push(option);
            c.push_char('<');
            c.push(value);
            c.push("> {");
            c.end_open();
            c.line("None");
            c.close("}");
            c.blank();
            c.begin_line();
            c.push("fn to_value_object(&self) -> ");
            c.push(map);
            c.push_char('<');
            c.push(string);
            c.push(", ");
            c.push(value);
            c.push("> {");
            c.end_open();
            c.begin_line();
            c.push(map);
            c.push("::new()");
            c.end_line();
            c.close("}");
        } else {
            self.object_typed_object_field_methods(c, fields, visible_count);
        }
        if self.has_clone {
            c.blank();
            c.begin_line();
            c.push("fn clone_arc(&self) -> ");
            c.push(option);
            c.push_char('<');
            c.push(arc);
            c.push("<dyn ");
            c.push(typed_obj);
            c.push(">> {");
            c.end_open();
            c.begin_line();
            c.push("Some(");
            c.push(arc);
            c.push("::new(self.clone()))");
            c.end_line();
            c.close("}");
        }
        c.blank();
        c.begin_line();
        c.push("fn as_any(&self) -> &(dyn ");
        c.push(any);
        c.push(" + ");
        c.push(send);
        c.push(" + ");
        c.push(sync);
        c.push(") {");
        c.end_open();
        c.line("self");
        c.close("}");
        c.blank();
        c.begin_line();
        c.push("fn into_any_arc(self: ");
        c.push(arc);
        c.push("<Self>) -> ");
        c.push(arc);
        c.push("<dyn ");
        c.push(any);
        c.push(" + ");
        c.push(send);
        c.push(" + ");
        c.push(sync);
        c.push("> {");
        c.end_open();
        c.line("self");
        c.close("}");
        c.close("}");
    }

    fn object_typed_object_field_methods(
        &self,
        c: &mut Code,
        fields: &[FieldItem<'_>],
        visible_count: usize,
    ) {
        self.object_typed_object_field_lookup_methods(c, fields);
        self.object_typed_object_to_value_method(c, fields, visible_count);
    }

    fn object_typed_object_field_lookup_methods(&self, c: &mut Code, fields: &[FieldItem<'_>]) {
        let value = self.rt(Rt::Value);
        let option = self.rt(Rt::Option);
        let obj_field = self.rt(Rt::ObjectField);
        let cg = self.rt(Rt::Codegen);

        c.begin_line();
        c.push("fn field(&self, name: &str) -> ");
        c.push(option);
        c.push_char('<');
        c.push(obj_field);
        c.push("<'_>> {");
        c.end_open();
        c.open("match name {");
        for f in fields {
            if f.extra_doc {
                continue;
            }
            let f_rust = self.s(f.rust);
            c.begin_line();
            c.push_lit(f.key);
            c.push(" => Some(");
            match f.value_kind {
                FieldValueKind::AsAndTake | FieldValueKind::AsOnly => {
                    c.push(cg);
                    c.push("::field(&self.");
                    c.push(f_rust);
                    c.push(")),");
                }
                FieldValueKind::CloneAsTake | FieldValueKind::CloneOnly => {
                    c.push(obj_field);
                    c.push("::Owned(self.");
                    c.push(f_rust);
                    c.push(".clone().into_value())),");
                }
            }
            c.end_line();
        }
        c.line("_ => None,");
        c.close("}");
        c.close("}");

        c.blank();
        c.begin_line();
        c.push("fn take_field(&mut self, name: &str) -> ");
        c.push(option);
        c.push_char('<');
        c.push(value);
        c.push("> {");
        c.end_open();
        c.open("match name {");
        for f in fields {
            if f.extra_doc {
                continue;
            }
            let f_rust = self.s(f.rust);
            c.begin_line();
            c.push_lit(f.key);
            c.push(" => Some(");
            match f.value_kind {
                FieldValueKind::AsAndTake | FieldValueKind::CloneAsTake => {
                    c.push(cg);
                    c.push("::take(&mut self.");
                    c.push(f_rust);
                    c.push(")),");
                }
                FieldValueKind::AsOnly => {
                    c.push(cg);
                    c.push("::field(&self.");
                    c.push(f_rust);
                    c.push(").into_value()),");
                }
                FieldValueKind::CloneOnly => {
                    c.push("self.");
                    c.push(f_rust);
                    c.push(".clone().into_value()),");
                }
            }
            c.end_line();
        }
        c.line("_ => None,");
        c.close("}");
        c.close("}");
    }

    fn object_typed_object_to_value_method(
        &self,
        c: &mut Code,
        fields: &[FieldItem<'_>],
        visible_count: usize,
    ) {
        let value = self.rt(Rt::Value);
        let map = self.rt(Rt::OrderedMap);
        let string = self.rt(Rt::String);
        let cg = self.rt(Rt::Codegen);

        c.blank();
        c.begin_line();
        c.push("fn to_value_object(&self) -> ");
        c.push(map);
        c.push_char('<');
        c.push(string);
        c.push(", ");
        c.push(value);
        c.push("> {");
        c.end_open();
        let names_len: usize = fields
            .iter()
            .filter(|f| !f.extra_doc)
            .map(|f| lit_len(f.key))
            .sum();
        let one_line_len = cg.len()
            + "::typed_to_map(self, &[".len()
            + names_len
            + visible_count.saturating_sub(1) * 2
            + "])".len();
        if c.fits_len(one_line_len) {
            c.begin_line();
            c.push(cg);
            c.push("::typed_to_map(self, &[");
            let mut first = true;
            for f in fields {
                if f.extra_doc {
                    continue;
                }
                if !first {
                    c.push(", ");
                }
                first = false;
                c.push_lit(f.key);
            }
            c.push("])");
            c.end_line();
        } else {
            c.begin_line();
            c.push(cg);
            c.push("::typed_to_map(self, &[");
            c.end_open();
            for f in fields {
                if f.extra_doc {
                    continue;
                }
                c.begin_line();
                c.push_lit(f.key);
                c.push_char(',');
                c.end_line();
            }
            c.close("])");
        }
        c.close("}");
    }

    fn object_take_field_value_impl(
        &self,
        c: &mut Code,
        s_rust: &str,
        fields: &[FieldItem<'_>],
        deprecated: bool,
    ) {
        let value = self.rt(Rt::Value);
        let arc = self.rt(Rt::Arc);
        c.blank();
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::TakeFieldValue));
        c.push(" for ");
        c.push(s_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn take_field_value(&mut self) -> ");
        c.push(value);
        c.push(" {");
        c.end_open();
        if fields.is_empty() {
            c.begin_line();
            c.push(value);
            c.push("::Typed(");
            c.push(arc);
            c.push("::new(Self {}))");
            c.end_line();
        } else {
            c.begin_line();
            c.push(value);
            c.push("::Typed(");
            c.push(arc);
            c.push("::new(Self {");
            c.end_open();
            for f in fields {
                let f_rust = self.s(f.rust);
                c.begin_line();
                c.push(f_rust);
                c.push(": ");
                match f.take_kind {
                    FieldTakeKind::Copy => {
                        c.push("self.");
                        c.push(f_rust);
                        c.push_char(',');
                    }
                    FieldTakeKind::MemTake => {
                        c.push("::core::mem::take(&mut self.");
                        c.push(f_rust);
                        c.push("),");
                    }
                    FieldTakeKind::ReplaceNull => {
                        c.push("::core::mem::replace(&mut self.");
                        c.push(f_rust);
                        c.push(", ");
                        c.push(value);
                        c.push("::Null),");
                    }
                    FieldTakeKind::Unsupported => {
                        unreachable!("takeable struct cannot have unsupported field");
                    }
                }
                c.end_line();
            }
            c.close("}))");
        }
        c.close("}");
        c.close("}");
    }

    fn object_value_impls(&self, c: &mut Code, s_rust: &str) {
        let value = self.rt(Rt::Value);
        let obj_field = self.rt(Rt::ObjectField);
        let as_fv = self.rt(Rt::AsFieldValue);
        let arc = self.rt(Rt::Arc);

        // IntoValue
        c.blank();
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::IntoValue));
        c.push(" for ");
        c.push(s_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn into_value(self) -> ");
        c.push(value);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push(value);
        c.push("::Typed(");
        c.push(arc);
        c.push("::new(self))");
        c.end_line();
        c.close("}");
        c.close("}");

        // AsFieldValue
        c.blank();
        c.begin_line();
        c.push("impl ");
        c.push(as_fv);
        c.push(" for ");
        c.push(s_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn as_field_value(&self) -> ");
        c.push(obj_field);
        c.push("<'_> {");
        c.end_open();
        c.begin_line();
        c.push(obj_field);
        if self.has_clone {
            c.push("::Owned(");
            c.push(value);
            c.push("::Typed(");
            c.push(arc);
            c.push("::new(self.clone())))");
        } else {
            c.push("::Owned(");
            c.push(value);
            c.push("::Object(self.to_value_object()))");
        }
        c.end_line();
        c.close("}");
        c.close("}");
    }

    #[allow(clippy::too_many_lines)]
    fn object_from_value_impl(
        &self,
        c: &mut Code,
        s: &StructItem<'_>,
        s_rust: &str,
        fields: &[FieldItem<'_>],
        deprecated: bool,
    ) {
        let value = self.rt(Rt::Value);
        let res = self.rt(Rt::Result);
        let err = self.rt(Rt::Error);
        c.blank();
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::FromValue));
        c.push(" for ");
        c.push(s_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn from_value(value: &");
        c.push(value);
        c.push(") -> ");
        c.push(res);
        c.push("<Self, ");
        c.push(err);
        c.push("> {");
        c.end_open();
        if self.has_clone {
            c.open("if let Some(v) = value.downcast_ref::<Self>() {");
            c.line("return Ok(v.clone());");
            c.close("}");
            if fields.is_empty() {
                c.begin_line();
                c.push(self.rt(Rt::InputObject));
                c.push("(value, ");
                c.push_lit(s.name);
                c.push(")?;");
                c.end_line();
                c.line("Ok(Self {})");
            } else {
                c.begin_line();
                c.push("let object = ");
                c.push(self.rt(Rt::InputObject));
                c.push("(value, ");
                c.push_lit(s.name);
                c.push(")?;");
                c.end_line();
                c.open("Ok(Self {");
                let input_field = self.rt(Rt::InputField);
                for f in fields {
                    c.begin_line();
                    c.push(self.s(f.rust));
                    c.push(": ");
                    c.push(input_field);
                    c.push("(object, ");
                    c.push_lit(s.name);
                    c.push(", ");
                    c.push_lit(f.key);
                    c.push(")?,");
                    c.end_line();
                }
                c.close("})");
            }
        } else {
            c.open("if value.as_typed().is_none() {");
            c.begin_line();
            c.push(self.rt(Rt::InputObject));
            c.push("(value, ");
            c.push_lit(s.name);
            c.push(")?;");
            c.end_line();
            c.close("}");
            if fields.is_empty() {
                c.line("Ok(Self {})");
            } else {
                c.open("Ok(Self {");
                let obj_helper = self.rt(Rt::ObjectFieldHelper);
                for f in fields {
                    c.begin_line();
                    c.push(self.s(f.rust));
                    c.push(": ");
                    c.push(obj_helper);
                    c.push("(value, ");
                    c.push_lit(s.name);
                    c.push(", ");
                    c.push_lit(f.key);
                    c.push(")?,");
                    c.end_line();
                }
                c.close("})");
            }
        }
        c.close("}");
        if self.has_clone {
            let cg = self.rt(Rt::Codegen);
            c.blank();
            c.begin_line();
            c.push("fn from_owned_value(value: ");
            c.push(value);
            c.push(") -> ");
            c.push(res);
            c.push("<Self, ");
            c.push(err);
            c.push("> {");
            c.end_open();
            c.begin_line();
            c.push(cg);
            c.push("::from_owned_typed_or(value)");
            c.end_line();
            c.close("}");
        }
        c.close("}");
    }

    #[allow(clippy::too_many_lines)]
    fn one_of_conversions(&self, c: &mut Code, s: &StructItem<'_>, fields: &[FieldItem<'_>]) {
        let s_rust = self.s(s.rust);
        let value = self.rt(Rt::Value);
        let deprecated = Self::any_deprecated(fields);
        c.blank();
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::IntoValue));
        c.push(" for ");
        c.push(s_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn into_value(self) -> ");
        c.push(value);
        c.push(" {");
        c.end_open();
        if fields.is_empty() {
            c.line("match self {}");
        } else {
            c.open("match self {");
            for f in fields {
                c.begin_line();
                c.push("Self::");
                c.push(self.s(f.rust));
                c.push("(v) => ");
                c.push(value);
                c.push("::object_unique([(");
                c.push_lit(f.key);
                c.push(", v.into_value())]),");
                c.end_line();
            }
            c.close("}");
        }
        c.close("}");
        c.close("}");

        c.blank();
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::FromValue));
        c.push(" for ");
        c.push(s_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn from_value(value: &");
        c.push(value);
        c.push(") -> ");
        c.push(self.rt(Rt::Result));
        c.push("<Self, ");
        c.push(self.rt(Rt::Error));
        c.push("> {");
        c.end_open();
        c.begin_line();
        c.push("let object = ");
        c.push(self.rt(Rt::InputObject));
        c.push("(value, ");
        c.push_lit(s.name);
        c.push(")?;");
        c.end_line();
        let cg = self.rt(Rt::Codegen);
        c.line("let mut set = object.iter().filter(|(_, v)| !v.is_null());");
        c.open("match (set.next(), set.next()) {");
        if !fields.is_empty() {
            c.open("(Some((k, v)), None) => match k.as_str() {");
            for f in fields {
                c.begin_line();
                c.push_lit(f.key);
                c.push(" => ");
                c.push(cg);
                c.push("::one_of_field(v, ");
                c.push_lit(s.name);
                c.push(", ");
                c.push_lit(f.key);
                c.push(").map(Self::");
                c.push(self.s(f.rust));
                c.push("),");
                c.end_line();
            }
            c.begin_line();
            c.push("_ => Err(");
            c.push(cg);
            c.push("::one_of_error(");
            c.push_lit(s.name);
            c.push(")),");
            c.end_line();
            c.close("},");
        }
        c.begin_line();
        c.push("_ => Err(");
        c.push(cg);
        c.push("::one_of_error(");
        c.push_lit(s.name);
        c.push(")),");
        c.end_line();
        c.close("}");
        c.close("}");
        c.close("}");
    }

    fn box_conversions(&self, c: &mut Code, rust: &str) {
        let (value, boxed) = (self.rt(Rt::Value), self.rt(Rt::Box));
        c.blank();
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::IntoValue));
        c.push(" for ");
        c.push(boxed);
        c.push_char('<');
        c.push(rust);
        c.push("> {");
        c.end_open();
        c.begin_line();
        c.push("fn into_value(self) -> ");
        c.push(value);
        c.push(" {");
        c.end_open();
        c.line("(*self).into_value()");
        c.close("}");
        c.close("}");
        c.blank();
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::FromValue));
        c.push(" for ");
        c.push(boxed);
        c.push_char('<');
        c.push(rust);
        c.push("> {");
        c.end_open();
        c.begin_line();
        c.push("fn from_value(value: &");
        c.push(value);
        c.push(") -> ");
        c.push(self.rt(Rt::Result));
        c.push("<Self, ");
        c.push(self.rt(Rt::Error));
        c.push("> {");
        c.end_open();
        c.begin_line();
        c.push(rust);
        c.push("::from_value(value).map(");
        c.push(boxed);
        c.push("::new)");
        c.end_line();
        c.close("}");
        c.close("}");
    }

    pub(super) fn abstract_enum(&self, c: &mut Code, a: &AbstractItem<'_>) {
        let a_rust = self.s(a.rust);
        let members = self.plan.members(a.members);
        self.abstract_enum_def_and_from(c, a, a_rust, members);
        self.abstract_value_impls(c, a, a_rust, members);
        self.abstract_from_value_impl(c, a, a_rust, members);
        if a.boxed {
            self.box_conversions(c, a_rust);
        }
    }

    fn abstract_enum_def_and_from(
        &self,
        c: &mut Code,
        a: &AbstractItem<'_>,
        a_rust: &str,
        members: &[(&str, crate::arena::Sym)],
    ) {
        c.blank();
        Self::doc_with_note(c, a.description, |c| {
            c.push("The GraphQL ");
            c.push(if a.is_union { "union" } else { "interface" });
            c.push(" `");
            c.push(a.name);
            c.push("`: one variant per ");
            c.push(if a.is_union {
                "member type"
            } else {
                "implementing object type"
            });
            c.push(". Its value carries `__typename`, which the executor resolves the concrete type from.");
        });
        Self::emit_attrs(c, self.derive_line.as_deref(), &a.attrs);
        c.begin_line();
        c.push("pub enum ");
        c.push(a_rust);
        c.push(" {");
        c.end_open();
        for &(name, ty_sym) in members {
            let ty = self.s(ty_sym);
            c.begin_line();
            c.push("/// A `");
            c.push(name);
            c.push("`.");
            c.end_line();
            c.begin_line();
            c.push(ty);
            c.push_char('(');
            c.push(ty);
            c.push("),");
            c.end_line();
        }
        c.close("}");

        c.blank();
        c.begin_line();
        c.push("impl ");
        c.push(a_rust);
        c.push(" {");
        c.end_open();
        c.line("/// The concrete GraphQL type of this value.");
        c.open("pub const fn type_name(&self) -> &'static str {");
        if members.is_empty() {
            c.line("match *self {}");
        } else {
            c.open("match self {");
            for &(name, variant_sym) in members {
                c.begin_line();
                c.push("Self::");
                c.push(self.s(variant_sym));
                c.push("(_) => ");
                c.push_lit(name);
                c.push_char(',');
                c.end_line();
            }
            c.close("}");
        }
        c.close("}");
        c.close("}");

        let mut seen: FxHashSet<&str> = FxHashSet::default();
        for &(_, ty_sym) in members {
            let ty = self.s(ty_sym);
            if !seen.insert(ty) {
                continue;
            }
            c.blank();
            c.begin_line();
            c.push("impl From<");
            c.push(ty);
            c.push("> for ");
            c.push(a_rust);
            c.push(" {");
            c.end_open();
            c.begin_line();
            c.push("fn from(value: ");
            c.push(ty);
            c.push(") -> Self {");
            c.end_open();
            c.begin_line();
            c.push("Self::");
            c.push(ty);
            c.push("(value)");
            c.end_line();
            c.close("}");
            c.close("}");
        }
    }

    fn abstract_value_impls(
        &self,
        c: &mut Code,
        a: &AbstractItem<'_>,
        a_rust: &str,
        members: &[(&str, crate::arena::Sym)],
    ) {
        let value = self.rt(Rt::Value);
        c.blank();
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::IntoValue));
        c.push(" for ");
        c.push(a_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn into_value(self) -> ");
        c.push(value);
        c.push(" {");
        c.end_open();
        if members.is_empty() {
            c.line("match self {}");
        } else if a.all_typed {
            c.open("match self {");
            for &(_, variant_sym) in members {
                c.begin_line();
                c.push("Self::");
                c.push(self.s(variant_sym));
                c.push("(v) => v.into_value(),");
                c.end_line();
            }
            c.close("}");
        } else {
            c.line("let type_name = self.type_name();");
            c.open("let value = match self {");
            for &(_, variant_sym) in members {
                c.begin_line();
                c.push("Self::");
                c.push(self.s(variant_sym));
                c.push("(v) => v.into_value(),");
                c.end_line();
            }
            c.close("};");
            c.begin_line();
            c.push(self.rt(Rt::Codegen));
            c.push("::with_typename(value, type_name)");
            c.end_line();
        }
        c.close("}");
        c.close("}");

        let as_fv = self.rt(Rt::AsFieldValue);
        let obj_field = self.rt(Rt::ObjectField);
        c.blank();
        c.begin_line();
        c.push("impl ");
        c.push(as_fv);
        c.push(" for ");
        c.push(a_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn as_field_value(&self) -> ");
        c.push(obj_field);
        c.push("<'_> {");
        c.end_open();
        if members.is_empty() {
            c.line("match *self {}");
        } else if self.has_clone {
            c.begin_line();
            c.push(obj_field);
            c.push("::Owned(self.clone().into_value())");
            c.end_line();
        } else {
            c.open("match self {");
            for &(_, variant_sym) in members {
                c.begin_line();
                c.push("Self::");
                c.push(self.s(variant_sym));
                c.push("(v) => ");
                c.push(as_fv);
                c.push("::as_field_value(v),");
                c.end_line();
            }
            c.close("}");
        }
        c.close("}");
        c.close("}");
    }

    fn abstract_from_value_impl(
        &self,
        c: &mut Code,
        a: &AbstractItem<'_>,
        a_rust: &str,
        members: &[(&str, crate::arena::Sym)],
    ) {
        let value = self.rt(Rt::Value);
        c.blank();
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::FromValue));
        c.push(" for ");
        c.push(a_rust);
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("fn from_value(value: &");
        c.push(value);
        c.push(") -> ");
        c.push(self.rt(Rt::Result));
        c.push("<Self, ");
        c.push(self.rt(Rt::Error));
        c.push("> {");
        c.end_open();
        c.open("let typename = if let Some(obj) = value.as_typed() {");
        c.line("Some(obj.type_name())");
        c.dedent();
        c.open("} else {");
        c.begin_line();
        c.push(self.rt(Rt::InputObject));
        c.push("(value, ");
        c.push_lit(a.name);
        c.push(")?.get(\"__typename\").and_then(");
        c.push(value);
        c.push("::as_str)");
        c.end_line();
        c.close("};");
        c.open("match typename {");
        for &(name, ty_sym) in members {
            let ty = self.s(ty_sym);
            c.begin_line();
            c.push("Some(");
            c.push_lit(name);
            c.push(") => ");
            c.push(ty);
            c.push("::from_value(value).map(Self::");
            c.push(ty);
            c.push("),");
            c.end_line();
        }
        c.begin_line();
        c.push("other => Err(");
        c.push(self.rt(Rt::Codegen));
        c.push("::unknown_abstract_type(");
        c.push_lit(a.name);
        c.push(", other)),");
        c.end_line();
        c.close("}");
        c.close("}");
        c.close("}");
    }

    pub(super) fn args(&self, c: &mut Code, a: &ArgsItem<'_>) {
        let fields = self.plan.fields(a.fields);
        let a_rust = self.s(a.rust);
        let deprecated = Self::any_deprecated(fields);
        c.blank();
        c.begin_line();
        c.push("/// The arguments of `");
        c.push(a.type_name);
        c.push_char('.');
        c.push(a.field_name);
        c.push("`.");
        c.end_line();
        if let Some(d) = a.description
            && !d.trim().is_empty()
        {
            c.line("///");
            c.doc_paragraph(d);
        }
        Self::emit_attrs(c, self.derive_line.as_deref(), &a.attrs);
        c.begin_line();
        c.push("pub struct ");
        c.push(a_rust);
        c.push(" {");
        c.end_open();
        for f in fields {
            Self::field_docs(c, f, "The argument", "argument");
            Self::deprecated(c, f.deprecated);
            c.begin_line();
            c.push("pub ");
            c.push(self.s(f.rust));
            c.push(": ");
            c.push(self.s(f.ty));
            c.push_char(',');
            c.end_line();
        }
        c.close("}");
        c.blank();
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        c.begin_line();
        c.push("impl ");
        c.push(a_rust);
        c.push(" {");
        c.end_open();
        c.line(
            "/// Read the arguments from a resolver's context (the executor has already applied their defaults).",
        );
        c.begin_line();
        c.push("pub fn from_ctx(ctx: &");
        c.push(self.rt(Rt::Ctx));
        c.push("<'_>) -> ");
        c.push(self.rt(Rt::Result));
        c.push("<Self, ");
        c.push(self.rt(Rt::Error));
        c.push("> {");
        c.end_open();
        c.open("Ok(Self {");
        for f in fields {
            c.begin_line();
            c.push(self.s(f.rust));
            c.push(": ctx.arg(");
            c.push_lit(f.key);
            c.push(")?,");
            c.end_line();
        }
        c.close("})");
        c.close("}");
        c.close("}");
    }

    /// Write a GraphQL value as a Rust expression directly into `c`.
    fn push_value_expr(&self, c: &mut Code, value: &Value) {
        let v = self.rt(Rt::Value);
        match value {
            Value::Null => {
                c.push(v);
                c.push("::Null");
            }
            Value::Boolean(b) => {
                c.push(v);
                c.push(if *b {
                    "::Boolean(true)"
                } else {
                    "::Boolean(false)"
                });
            }
            Value::Int(i) => {
                c.push_fmt(format_args!("{v}::Int({i})"));
            }
            Value::Float(f) => {
                c.push_fmt(format_args!("{v}::Float({f:?})"));
            }
            Value::String(s) => {
                c.push(v);
                c.push("::String(");
                c.push_lit(s);
                c.push(".to_owned())");
            }
            Value::Enum(s) => {
                c.push(v);
                c.push("::Enum(");
                c.push_lit(s);
                c.push(".to_owned())");
            }
            Value::List(items) => {
                c.push(v);
                c.push("::List(vec![");
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        c.push(", ");
                    }
                    self.push_value_expr(c, item);
                }
                c.push("])");
            }
            Value::Object(fields) => {
                c.push(v);
                c.push("::object([");
                for (i, (k, item)) in fields.iter().enumerate() {
                    if i > 0 {
                        c.push(", ");
                    }
                    c.push_char('(');
                    c.push_lit(k);
                    c.push(", ");
                    self.push_value_expr(c, item);
                    c.push_char(')');
                }
                c.push("])");
            }
            Value::Typed(obj) => {
                let fields = obj.to_value_object();
                c.push(v);
                c.push("::object([");
                for (i, (k, item)) in fields.iter().enumerate() {
                    if i > 0 {
                        c.push(", ");
                    }
                    c.push_char('(');
                    c.push_lit(k);
                    c.push(", ");
                    self.push_value_expr(c, item);
                    c.push_char(')');
                }
                c.push("])");
            }
        }
    }
}
