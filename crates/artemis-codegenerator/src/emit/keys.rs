//! Emission of Federation entity key structs, enums, representation readers,
//! and key helper functions.

use crate::paths::Rt;
use crate::plan::{FieldItem, KeyDoc, KeyItem, KeyShape};
use crate::writer::{Code, lit_len};

use super::Emitter;

#[derive(Clone, Copy)]
enum KeyReadMode {
    BorrowedRef,
    OwnedRef,
    OwnedTake,
}

impl Emitter<'_> {
    fn emit_key_doc(c: &mut Code, k: &KeyItem<'_>) {
        match &k.doc {
            KeyDoc::Single(sel) => {
                c.begin_line();
                c.push("/// The key of entity `");
                c.push(k.type_name);
                c.push("` (`@key(fields: \"");
                c.push(sel);
                c.push("\")`): what a representation of it carries.");
                c.end_line();
            }
            KeyDoc::Multiple(selections) => {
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
    }

    pub(super) fn key(&self, c: &mut Code, k: &KeyItem<'_>) {
        let k_rust = self.s(k.rust);
        c.blank();
        Self::emit_key_doc(c, k);
        let derive_line = if k.hashable {
            self.key_hashable_derive_line.as_deref()
        } else {
            self.derive_line.as_deref()
        };
        if let Some(line) = derive_line {
            c.line(line);
        }
        match &k.shape {
            KeyShape::Struct(range) => {
                let fields = self.plan.fields(*range);
                c.begin_line();
                c.push("pub struct ");
                c.push(k_rust);
                c.push(" {");
                c.end_open();
                for f in fields {
                    Self::field_docs(c, f, "The key field", "field");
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
            KeyShape::Enum(variants) => {
                c.begin_line();
                c.push("pub enum ");
                c.push(k_rust);
                c.push(" {");
                c.end_open();
                for (variant, selection, range) in variants {
                    let fields = self.plan.fields(*range);
                    c.begin_line();
                    c.push("/// `@key(fields: \"");
                    c.push(selection);
                    c.push("\")`");
                    c.end_line();
                    c.begin_line();
                    c.push(self.s(*variant));
                    c.push(" {");
                    c.end_open();
                    for f in fields {
                        Self::field_docs(c, f, "The key field", "field");
                        c.begin_line();
                        c.push(self.s(f.rust));
                        c.push(": ");
                        c.push(self.s(f.ty));
                        c.push_char(',');
                        c.end_line();
                    }
                    c.close("},");
                }
                c.close("}");
            }
        }
        c.blank();
        if k.top_level {
            self.key_from_representation(c, k);
        } else if let KeyShape::Struct(range) = &k.shape {
            self.nested_key_from_value(c, k, self.plan.fields(*range));
        }
    }

    fn key_from_representation(&self, c: &mut Code, k: &KeyItem<'_>) {
        let repr = self.rt(Rt::Representation);
        let res = self.rt(Rt::Result);
        let err = self.rt(Rt::Error);
        let cg = self.rt(Rt::Codegen);
        c.begin_line();
        c.push("impl ");
        c.push(self.s(k.rust));
        c.push(" {");
        c.end_open();
        c.line(
            "/// Read the key from an `_entities` representation. A representation without the key fields fails with the error `artemis-server`'s entity resolvers report for it (`BAD_USER_INPUT`).",
        );
        c.begin_line();
        c.push("pub fn from_representation(representation: &");
        c.push(repr);
        c.push(") -> ");
        c.push(res);
        c.push("<Self, ");
        c.push(err);
        c.push("> {");
        c.end_open();
        c.line("let object = representation.fields();");
        match &k.shape {
            KeyShape::Struct(range) => {
                self.key_variant_check(c, None, self.plan.fields(*range), KeyReadMode::BorrowedRef);
            }
            KeyShape::Enum(variants) => {
                for (v, _, range) in variants {
                    self.key_variant_check(
                        c,
                        Some(self.s(*v)),
                        self.plan.fields(*range),
                        KeyReadMode::BorrowedRef,
                    );
                }
            }
        }
        c.begin_line();
        c.push("Err(");
        c.push(cg);
        c.push("::missing_key(");
        c.push_lit(k.type_name);
        c.push("))");
        c.end_line();
        c.close("}");
        c.blank();
        c.line(
            "/// Like [`Self::from_representation`], consuming `representation` to move key payloads out without cloning.",
        );
        c.begin_line();
        c.push("pub fn from_representation_owned(representation: ");
        c.push(repr);
        c.push(") -> ");
        c.push(res);
        c.push("<Self, ");
        c.push(err);
        c.push("> {");
        c.end_open();
        c.line("let mut object = representation.into_fields();");
        match &k.shape {
            KeyShape::Struct(range) => {
                self.key_variant_check(c, None, self.plan.fields(*range), KeyReadMode::OwnedTake);
            }
            KeyShape::Enum(variants) => {
                for (idx, (v, _, range)) in variants.iter().enumerate() {
                    let fields = self.plan.fields(*range);
                    let disjoint_from_later = !fields.iter().any(|f| {
                        variants[idx + 1..].iter().any(|(_, _, later_range)| {
                            self.plan
                                .fields(*later_range)
                                .iter()
                                .any(|lf| lf.key == f.key)
                        })
                    });
                    let mode = if disjoint_from_later {
                        KeyReadMode::OwnedTake
                    } else {
                        KeyReadMode::OwnedRef
                    };
                    self.key_variant_check(c, Some(self.s(*v)), fields, mode);
                }
            }
        }
        c.begin_line();
        c.push("Err(");
        c.push(cg);
        c.push("::missing_key(");
        c.push_lit(k.type_name);
        c.push("))");
        c.end_line();
        c.close("}");
        c.close("}");
    }

    /// `if let Some(id) = try_key_field(..) { return Ok(..); }`, or for several
    /// fields one tuple pattern over all reads: a let-chain would need edition
    /// 2024 in the user's crate, and its bindings would shadow `object` (a
    /// legal key field name) in the reads after them.
    fn key_variant_check(
        &self,
        c: &mut Code,
        variant: Option<&str>,
        fields: &[FieldItem<'_>],
        mode: KeyReadMode,
    ) {
        let cg = self.rt(Rt::Codegen);
        let (helper, obj_arg) = match mode {
            KeyReadMode::BorrowedRef => ("try_key_field", "object"),
            KeyReadMode::OwnedRef => ("try_key_field", "&object"),
            KeyReadMode::OwnedTake => ("try_take_key_field", "&mut object"),
        };
        let push_read = |c: &mut Code, f: &FieldItem<'_>| {
            c.push(cg);
            c.push("::");
            c.push(helper);
            c.push_char('(');
            c.push(obj_arg);
            c.push(", ");
            c.push_lit(f.key);
            c.push_char(')');
        };
        let tuple = fields.len() != 1;
        let one_line = c.fits_len(self.key_variant_check_one_line_len(cg, helper, obj_arg, fields));
        c.begin_line();
        c.push("if let ");
        if tuple {
            c.push_char('(');
        }
        for (i, f) in fields.iter().enumerate() {
            if i > 0 {
                c.push(", ");
            }
            c.push("Some(");
            c.push(self.s(f.rust));
            c.push_char(')');
        }
        if tuple {
            c.push_char(')');
        }
        c.push(" = ");
        if one_line || !tuple {
            if tuple {
                c.push_char('(');
            }
            for (i, f) in fields.iter().enumerate() {
                if i > 0 {
                    c.push(", ");
                }
                push_read(c, f);
            }
            if tuple {
                c.push_char(')');
            }
            c.push(" {");
            c.end_open();
        } else {
            c.push_char('(');
            c.end_line();
            c.indent();
            for f in fields {
                c.begin_line();
                push_read(c, f);
                c.push_char(',');
                c.end_line();
            }
            c.dedent();
            c.open(") {");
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

    fn key_variant_check_one_line_len(
        &self,
        cg: &str,
        helper: &str,
        obj_arg: &str,
        fields: &[FieldItem<'_>],
    ) -> usize {
        let per_field: usize = fields
            .iter()
            .map(|f| {
                "Some()".len()
                    + self.s(f.rust).len()
                    + cg.len()
                    + "::".len()
                    + helper.len()
                    + "(, )".len()
                    + obj_arg.len()
                    + lit_len(f.key)
            })
            .sum();
        let separators = if fields.len() == 1 {
            0
        } else {
            2 * ("()".len() + fields.len().saturating_sub(1) * ", ".len())
        };
        "if let  =  {".len() + per_field + separators
    }

    fn nested_key_from_value(&self, c: &mut Code, k: &KeyItem<'_>, fields: &[FieldItem<'_>]) {
        let value = self.rt(Rt::Value);
        let res = self.rt(Rt::Result);
        let err = self.rt(Rt::Error);
        let cg = self.rt(Rt::Codegen);
        c.begin_line();
        c.push("impl ");
        c.push(self.rt(Rt::FromValue));
        c.push(" for ");
        c.push(self.s(k.rust));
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
        c.begin_line();
        c.push("let object = ");
        c.push(self.rt(Rt::InputObject));
        c.push("(value, ");
        c.push_lit(k.type_name);
        c.push(")?;");
        c.end_line();
        c.open("Ok(Self {");
        for f in fields {
            c.begin_line();
            c.push(self.s(f.rust));
            c.push(": ");
            c.push(cg);
            c.push("::key_field(object, ");
            c.push_lit(k.type_name);
            c.push(", ");
            c.push_lit(f.key);
            c.push(")?,");
            c.end_line();
        }
        c.close("})");
        c.close("}");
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
        c.open("match value {");
        c.begin_line();
        c.push(value);
        c.push("::Object(mut object) => Ok(Self {");
        c.end_open();
        for f in fields {
            c.begin_line();
            c.push(self.s(f.rust));
            c.push(": ");
            c.push(cg);
            c.push("::take_key_field(&mut object, ");
            c.push_lit(k.type_name);
            c.push(", ");
            c.push_lit(f.key);
            c.push(")?,");
            c.end_line();
        }
        c.close("}),");
        c.line("other => Self::from_value(&other),");
        c.close("}");
        c.close("}");
        c.close("}");
    }
}
