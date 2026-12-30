//! Emission of Federation entity key structs, enums, representation readers,
//! and key helper functions.

use crate::paths::Rt;
use crate::plan::{FieldItem, KeyDoc, KeyItem, KeyShape};
use crate::writer::{Code, Lit, lit_len};

use super::Emitter;

impl Emitter<'_> {
    fn emit_key_derives(c: &mut Code, derives: &[&str]) {
        if !derives.is_empty() {
            c.begin_line();
            c.push("#[derive(");
            for (i, d) in derives.iter().enumerate() {
                if i > 0 {
                    c.push(", ");
                }
                c.push(d);
            }
            c.push(")]");
            c.end_line();
        }
    }

    pub(super) fn key(&self, c: &mut Code, k: &KeyItem<'_>) {
        let k_rust = self.s(k.rust);
        c.blank();
        match &k.doc {
            KeyDoc::TopLevel(selections) => {
                c.begin_line();
                c.push("/// The key of entity `");
                c.push(k.type_name);
                c.push("` (");
                for (i, sel) in selections.iter().enumerate() {
                    if i > 0 {
                        c.push(", ");
                    }
                    c.push("`@key(fields: \"");
                    c.push(sel);
                    c.push("\")`");
                }
                c.push("): what a representation of it carries.");
                c.end_line();
            }
            KeyDoc::Nested { owner, field } => {
                c.begin_line();
                c.push("/// The `");
                c.push(field);
                c.push("` selection of the key of `");
                c.push(owner);
                c.push("`.");
                c.end_line();
            }
        }
        Self::emit_key_derives(c, &k.derives);
        match &k.shape {
            KeyShape::Struct(fields) => {
                c.open_fmt(format_args!("pub struct {k_rust} {{"));
                for f in fields {
                    Self::field_docs(c, f, "The key field", "field");
                    c.line_fmt(format_args!("pub {}: {},", self.s(f.rust), self.s(f.ty)));
                }
                c.close("}");
            }
            KeyShape::Enum(variants) => {
                c.open_fmt(format_args!("pub enum {k_rust} {{"));
                for (variant, selection, fields) in variants {
                    c.line_fmt(format_args!("/// `@key(fields: \"{selection}\")`"));
                    c.open_fmt(format_args!("{} {{", self.s(*variant)));
                    for f in fields {
                        Self::field_docs(c, f, "The key field", "field");
                        c.line_fmt(format_args!("{}: {},", self.s(f.rust), self.s(f.ty)));
                    }
                    c.close("},");
                }
                c.close("}");
            }
        }
        c.blank();
        if k.top_level {
            self.key_from_representation(c, k);
        } else if let KeyShape::Struct(fields) = &k.shape {
            self.nested_key_from_value(c, k, fields);
        }
    }

    fn key_from_representation(&self, c: &mut Code, k: &KeyItem<'_>) {
        c.open_fmt(format_args!("impl {} {{", self.s(k.rust)));
        c.line(
            "/// Read the key from an `_entities` representation. A representation without the key fields fails with the error `artemis-server`'s entity resolvers report for it (`BAD_USER_INPUT`).",
        );
        c.open_fmt(format_args!(
            "pub fn from_representation(representation: &{}) -> {}<Self, {}> {{",
            self.rt(Rt::Representation),
            self.rt(Rt::Result),
            self.rt(Rt::Error)
        ));
        c.line("let object = representation.fields();");
        match &k.shape {
            KeyShape::Struct(fields) => {
                self.key_variant_check(c, k.type_name, None, fields);
            }
            KeyShape::Enum(variants) => {
                for (v, _, fields) in variants {
                    self.key_variant_check(c, k.type_name, Some(self.s(*v)), fields);
                }
            }
        }
        c.line_fmt(format_args!("Err(missing_key({}))", Lit(k.type_name)));
        c.close("}");
        c.close("}");
    }

    fn key_variant_check(
        &self,
        c: &mut Code,
        type_name: &str,
        variant: Option<&str>,
        fields: &[FieldItem<'_>],
    ) {
        let one_line_len = self.key_variant_check_one_line_len(type_name, fields);
        if c.fits_len(one_line_len) {
            self.key_variant_check_header_inline(c, type_name, fields);
        } else {
            self.key_variant_check_header_multiline(c, type_name, fields);
        }
        c.begin_line();
        c.push("return Ok(Self");
        if let Some(v) = variant {
            c.push("::");
            c.push(v);
        }
        c.push(" { ");
        for (i, f) in fields.iter().enumerate() {
            if i > 0 {
                c.push(", ");
            }
            c.push(self.s(f.rust));
        }
        c.push(" });");
        c.end_line();
        c.close("}");
    }

    fn key_variant_check_one_line_len(&self, type_name: &str, fields: &[FieldItem<'_>]) -> usize {
        let type_lit = lit_len(type_name);
        if fields.len() == 1 {
            let f = &fields[0];
            "if let Some(".len()
                + self.s(f.rust).len()
                + ") = try_key_field(object, ".len()
                + type_lit
                + ", ".len()
                + lit_len(f.key)
                + ")? {".len()
        } else {
            let pat_len: usize = fields
                .iter()
                .map(|f| "Some(".len() + self.s(f.rust).len() + ")".len())
                .sum::<usize>()
                + fields.len().saturating_sub(1) * ", ".len()
                + "()".len();
            let scr_len: usize = fields
                .iter()
                .map(|f| {
                    "try_key_field(object, ".len()
                        + type_lit
                        + ", ".len()
                        + lit_len(f.key)
                        + ")?".len()
                })
                .sum::<usize>()
                + fields.len().saturating_sub(1) * ", ".len()
                + "()".len();
            "if let ".len() + pat_len + " = ".len() + scr_len + " {".len()
        }
    }

    /// `if let Some(a) =` or `if let (Some(a), Some(b)) =`, without the line end.
    fn key_variant_check_pattern(&self, c: &mut Code, fields: &[FieldItem<'_>]) {
        c.begin_line();
        c.push("if let ");
        if let [f] = fields {
            c.push("Some(");
            c.push(self.s(f.rust));
            c.push_char(')');
        } else {
            c.push_char('(');
            for (i, f) in fields.iter().enumerate() {
                if i > 0 {
                    c.push(", ");
                }
                c.push("Some(");
                c.push(self.s(f.rust));
                c.push_char(')');
            }
            c.push_char(')');
        }
        c.push(" =");
    }

    /// `try_key_field(object, "Type", "field")?`
    fn try_key_field_call(c: &mut Code, type_name: &str, field: &FieldItem<'_>) {
        c.push("try_key_field(object, ");
        c.push_lit(type_name);
        c.push(", ");
        c.push_lit(field.key);
        c.push(")?");
    }

    fn key_variant_check_header_inline(
        &self,
        c: &mut Code,
        type_name: &str,
        fields: &[FieldItem<'_>],
    ) {
        self.key_variant_check_pattern(c, fields);
        c.push_char(' ');
        if let [f] = fields {
            Self::try_key_field_call(c, type_name, f);
        } else {
            c.push_char('(');
            for (i, f) in fields.iter().enumerate() {
                if i > 0 {
                    c.push(", ");
                }
                Self::try_key_field_call(c, type_name, f);
            }
            c.push_char(')');
        }
        c.push(" {");
        c.end_open();
    }

    fn key_variant_check_header_multiline(
        &self,
        c: &mut Code,
        type_name: &str,
        fields: &[FieldItem<'_>],
    ) {
        self.key_variant_check_pattern(c, fields);
        if let [f] = fields {
            c.end_line();
            c.indent();
            c.begin_line();
            Self::try_key_field_call(c, type_name, f);
            c.end_line();
            c.dedent();
            c.open("{");
            return;
        }
        c.push(" (");
        c.end_line();
        c.indent();
        for f in fields {
            c.begin_line();
            Self::try_key_field_call(c, type_name, f);
            c.push_char(',');
            c.end_line();
        }
        c.dedent();
        c.open(") {");
    }

    fn nested_key_from_value(&self, c: &mut Code, k: &KeyItem<'_>, fields: &[FieldItem<'_>]) {
        let value = self.rt(Rt::Value);
        c.open_fmt(format_args!(
            "impl {} for {} {{",
            self.rt(Rt::FromValue),
            self.s(k.rust)
        ));
        c.open_fmt(format_args!(
            "fn from_value(value: &{value}) -> {}<Self, {}> {{",
            self.rt(Rt::Result),
            self.rt(Rt::Error)
        ));
        c.line_fmt(format_args!(
            "let object = {}(value, {})?;",
            self.rt(Rt::InputObject),
            Lit(k.type_name)
        ));
        c.open("Ok(Self {");
        for f in fields {
            c.begin_line();
            c.push(self.s(f.rust));
            c.push(": key_field(object, ");
            c.push_lit(k.type_name);
            c.push(", ");
            c.push_lit(f.key);
            c.push(")?,");
            c.end_line();
        }
        c.close("})");
        c.close("}");
        c.close("}");
    }

    /// `key_field`, `try_key_field` and `missing_key`, for reading entity keys.
    pub(super) fn key_helpers(&self, c: &mut Code, object: &str) {
        let error = self.rt(Rt::Error);
        c.blank();
        c.line(
            "/// Key field `field`: present (even when nullable) and of the right type. Internal errors pass through unchanged.",
        );
        c.list(
            &format!("fn key_field<T: {}>(", self.rt(Rt::FromValue)),
            &[
                format!("object: {object}"),
                "type_name: &str".into(),
                "field: &str".into(),
            ],
            &format!(") -> {}<T, {error}> {{", self.rt(Rt::Result)),
        );
        c.open("match object.get(field) {");
        c.open("Some(v) => T::from_value(v).map_err(|e| {");
        c.open("if e.is_internal() {");
        c.line("return e;");
        c.close("}");
        c.line_fmt(format_args!(
            "{error}::new(format!(\"{{type_name}}.{{field}}: {{e}}\")).with_code({}::BAD_USER_INPUT)",
            self.rt(Rt::Codes)
        ));
        c.close("}),");
        c.line("None => Err(missing_key(type_name)),");
        c.close("}");
        c.close("}");
        c.blank();
        c.line(
            "/// [`key_field`], or `None` when the representation does not carry it; only internal errors fail.",
        );
        c.list(
            &format!("fn try_key_field<T: {}>(", self.rt(Rt::FromValue)),
            &[
                format!("object: {object}"),
                "type_name: &str".into(),
                "field: &str".into(),
            ],
            &format!(
                ") -> {}<{}<T>, {error}> {{",
                self.rt(Rt::Result),
                self.rt(Rt::Option)
            ),
        );
        c.open("match key_field(object, type_name, field) {");
        c.line("Ok(key) => Ok(Some(key)),");
        c.line("Err(e) if e.is_internal() => Err(e),");
        c.line("Err(_) => Ok(None),");
        c.close("}");
        c.close("}");
        c.blank();
        c.line(
            "/// The error for a representation without its key fields (as `artemis-server`'s dataloader-backed entity resolvers report it).",
        );
        c.open_fmt(format_args!(
            "fn missing_key(type_name: &str) -> {error} {{"
        ));
        c.line_fmt(format_args!(
            "{error}::new(format!(\"representation of {{type_name}} does not contain its key fields\"))"
        ));
        c.indent();
        c.line_fmt(format_args!(
            ".with_code({}::BAD_USER_INPUT)",
            self.rt(Rt::Codes)
        ));
        c.dedent();
        c.close("}");
    }
}
