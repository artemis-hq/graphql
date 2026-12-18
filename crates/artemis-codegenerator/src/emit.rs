//! Rust source for a [`Plan`]: formatted text, written directly.

use std::fmt::Write as _;

use artemis_core::Value;

use crate::arena::{StrArena, Sym};
use crate::config::Layout;
use crate::hash::FxHashSet;
use crate::model::TypeRef;
use crate::paths::{Paths, Rt};
use crate::plan::{
    AbstractItem, ArgsItem, DefaultExpr, EnumItem, EventMethod, FieldItem, FieldValueKind, KeyDoc,
    KeyItem, KeyShape, Method, MethodKind, Plan, ScalarItem, SdlEmbed, StructItem, StructKind,
    TraitItem, TraitKind, kind_word,
};
use crate::writer::{Code, Lit, lit_len, raw_hashes};

/// Lints the generated module allows: each fires (or not) depending on
/// the schema's names and descriptions rather than on the generator, so
/// the generated code stays warning-free under `clippy::all` and
/// `clippy::pedantic` whatever the schema looks like.
pub(crate) const ALLOWED_LINTS: &[&str] = &[
    "clippy::doc_markdown",
    "clippy::enum_variant_names",
    "clippy::large_enum_variant",
    "clippy::module_name_repetitions",
    "clippy::struct_excessive_bools",
    "clippy::struct_field_names",
    "clippy::too_many_lines",
    "clippy::type_complexity",
    "clippy::upper_case_acronyms",
    "clippy::wildcard_imports",
    "non_camel_case_types",
    "unreachable_pub",
];

const SECTION_RULE: &str =
    "// ----------------------------------------------------------------------";

#[derive(Clone, Copy)]
enum AsyncMode {
    Sync,
    Borrowing,
}

/// How the generated source is wrapped.
#[derive(Debug, Clone)]
pub(crate) struct Frame<'a> {
    /// `pub mod <name> { ... }` around everything (for `include!`), or a
    /// module file (for `mod name;`).
    pub(crate) module: Option<&'a str>,
    /// The source names, for the header and the module docs.
    pub(crate) sources: Vec<&'a str>,
}

fn estimate_capacity(plan: &Plan<'_>) -> usize {
    let sdl_bytes: usize = plan
        .sdl
        .iter()
        .map(|s| match s {
            SdlEmbed::Text { text, .. } => text.len() + 64,
            SdlEmbed::File { name, include } => name.len() + include.len() + 64,
        })
        .sum();
    let enum_bytes: usize = plan.enums.len() * 380 + plan.all_enum_values.len() * 110;
    let input_bytes: usize = plan
        .inputs
        .iter()
        .map(|s| 420 + s.fields.len() * 220 + if s.boxed { 240 } else { 0 })
        .sum();
    let object_bytes: usize = plan
        .objects
        .iter()
        .map(|s| 900 + s.fields.len() * 260 + if s.boxed { 240 } else { 0 })
        .sum();
    let abstract_bytes: usize = plan
        .abstracts
        .iter()
        .map(|a| 520 + a.members.len() * 240 + if a.boxed { 240 } else { 0 })
        .sum();
    let key_bytes: usize = plan
        .keys
        .iter()
        .map(|k| {
            let n = match &k.shape {
                KeyShape::Struct(f) => f.len(),
                KeyShape::Enum(v) => v.iter().map(|(_, _, f)| f.len() + 2).sum(),
            };
            520 + n * 160
        })
        .sum();
    let args_bytes: usize = plan.args.iter().map(|a| 380 + a.fields.len() * 130).sum();
    let trait_bytes: usize = plan
        .traits
        .iter()
        .map(|t| match &t.kind {
            TraitKind::Fields { methods, .. } => 520 + methods.len() * 420,
            TraitKind::Entity { .. } => 700,
        })
        .sum();
    let est = plan.scalars.len() * 140
        + enum_bytes
        + input_bytes
        + object_bytes
        + abstract_bytes
        + key_bytes
        + args_bytes
        + trait_bytes
        + plan.traits.len() * 110
        + sdl_bytes
        + 4096;
    est.max(16 * 1024)
}

/// Pre-mark every [`Rt`] item that [`Emitter::body`] will emit so the header
/// (`use` lines) and body can be written directly into a single `Code` buffer
/// in one pass without a second allocation or multi-megabyte `insert_str` shift.
#[allow(clippy::too_many_lines)]
fn premark_paths(plan: &Plan<'_>) {
    let p = &plan.paths;
    // Always emitted by `resolvers`: `umbrella`, `register_schema`, `register`.
    p.mark(Rt::Send);
    p.mark(Rt::Sync);
    p.mark(Rt::ServerBuilder);
    p.mark(Rt::Registration);

    if !plan.enums.is_empty() {
        p.mark(Rt::Value);
        p.mark(Rt::Error);
        p.mark(Rt::FromValue);
        p.mark(Rt::Result);
        p.mark(Rt::EnumValue);
        p.mark(Rt::UnknownEnumValue);
        p.mark(Rt::IntoValue);
        p.mark(Rt::AsFieldValue);
        p.mark(Rt::ObjectField);
        p.mark(Rt::TakeFieldValue);
    }

    let has_clone = plan.derives.iter().any(|d| d == "Clone");
    let mut any_value_default = false;
    let mut any_one_of = false;
    for s in &plan.inputs {
        p.mark(Rt::Value);
        p.mark(Rt::IntoValue);
        p.mark(Rt::FromValue);
        p.mark(Rt::Result);
        p.mark(Rt::Error);
        p.mark(Rt::InputObject);
        let fields = plan.fields(s.fields);
        match s.kind {
            StructKind::OneOfInput => {
                any_one_of = true;
                if !fields.is_empty() {
                    p.mark(Rt::InputField);
                }
            }
            StructKind::Input => {
                for f in fields {
                    match f.default {
                        Some(DefaultExpr::Typed(_)) => p.mark(Rt::InputFieldOrElse),
                        Some(DefaultExpr::Value(_)) => any_value_default = true,
                        None => p.mark(Rt::InputField),
                    }
                }
            }
            StructKind::Object { .. } => unreachable!("plan.inputs holds only input structs"),
        }
        if s.boxed {
            p.mark(Rt::Box);
        }
    }

    for s in &plan.objects {
        p.mark(Rt::Value);
        p.mark(Rt::IntoValue);
        p.mark(Rt::FromValue);
        p.mark(Rt::Result);
        p.mark(Rt::Error);
        p.mark(Rt::TypedObject);
        p.mark(Rt::ObjectField);
        p.mark(Rt::AsFieldValue);
        p.mark(Rt::OrderedMap);
        p.mark(Rt::String);
        p.mark(Rt::Option);
        p.mark(Rt::Arc);
        p.mark(Rt::Any);
        p.mark(Rt::InputObject);
        let fields = plan.fields(s.fields);
        if !fields.is_empty() {
            if has_clone {
                p.mark(Rt::InputField);
            } else {
                p.mark(Rt::ObjectFieldHelper);
            }
        }
        for f in fields {
            if f.extra_doc {
                continue;
            }
            if matches!(
                f.value_kind,
                FieldValueKind::AsAndTake | FieldValueKind::CloneAsTake
            ) {
                p.mark(Rt::TakeFieldValue);
            }
        }
        if s.boxed {
            p.mark(Rt::Box);
        }
    }

    if !plan.abstracts.is_empty() {
        p.mark(Rt::Value);
        p.mark(Rt::IntoValue);
        p.mark(Rt::FromValue);
        p.mark(Rt::Result);
        p.mark(Rt::Error);
        p.mark(Rt::InputObject);
        p.mark(Rt::Option);
        p.mark(Rt::AsFieldValue);
        p.mark(Rt::ObjectField);
        if plan.abstracts.iter().any(|a| a.boxed) {
            p.mark(Rt::Box);
        }
    }

    if !plan.keys.is_empty() {
        p.mark(Rt::OrderedMap);
        p.mark(Rt::String);
        p.mark(Rt::Value);
        p.mark(Rt::Error);
        p.mark(Rt::FromValue);
        p.mark(Rt::Result);
        p.mark(Rt::Codes);
        for k in &plan.keys {
            if k.top_level {
                p.mark(Rt::Representation);
            } else if matches!(k.shape, KeyShape::Struct(_)) {
                p.mark(Rt::InputObject);
            }
        }
    }

    if !plan.args.is_empty() {
        p.mark(Rt::Ctx);
        p.mark(Rt::Result);
        p.mark(Rt::Error);
    }

    if !plan.traits.is_empty() {
        p.mark(Rt::Arc);
        for t in &plan.traits {
            match &t.kind {
                TraitKind::Fields { methods, .. } => {
                    for m in plan.methods(*methods) {
                        p.mark(Rt::Ctx);
                        p.mark(Rt::Result);
                        p.mark(Rt::Error);
                        if m.kind.is_stream() {
                            p.mark(Rt::Stream);
                            p.mark(Rt::StreamItem);
                        }
                        if m.is_async {
                            p.mark(Rt::Future);
                            if m.kind.is_stream() {
                                p.mark(Rt::AsyncStreamResolver);
                                p.mark(Rt::IntoEvent);
                            } else {
                                p.mark(Rt::AsyncFieldResolver);
                            }
                        }
                        if let Some(e) = m.kind.event() {
                            p.mark(Rt::FromValue);
                            if e.is_async {
                                p.mark(Rt::Future);
                                p.mark(Rt::AsyncFieldResolver);
                            }
                        }
                    }
                }
                TraitKind::Entity {
                    is_async,
                    representation,
                    ..
                } => {
                    p.mark(Rt::EntityCtx);
                    p.mark(Rt::Result);
                    p.mark(Rt::Error);
                    if *representation || *is_async {
                        p.mark(Rt::Representation);
                    }
                    if *is_async {
                        p.mark(Rt::Future);
                        p.mark(Rt::AsyncEntityResolver);
                    }
                }
            }
        }
    }
    if any_value_default {
        p.mark(Rt::OrderedMap);
        p.mark(Rt::String);
        p.mark(Rt::Value);
        p.mark(Rt::Error);
        p.mark(Rt::FromValue);
        p.mark(Rt::Result);
        p.mark(Rt::Codes);
    }
    if any_one_of {
        p.mark(Rt::Error);
        p.mark(Rt::Codes);
    }
}

pub(crate) fn emit(plan: &Plan<'_>, frame: &Frame<'_>) -> String {
    premark_paths(plan);
    #[cfg(debug_assertions)]
    let marked_before = plan.paths.used_bits();

    let mut out = Code::with_capacity(estimate_capacity(plan));
    out.line_fmt(format_args!(
        "// @generated by artemis-codegenerator {}. Do not edit: change the schema or the",
        env!("CARGO_PKG_VERSION")
    ));
    out.line("// build script's configuration and rebuild.");
    out.line("");
    if let Some(module) = frame.module {
        out.begin_line();
        out.push(
            "/// GraphQL types, resolver traits and registration generated by `artemis-codegenerator` from ",
        );
        for (i, s) in frame.sources.iter().enumerate() {
            if i > 0 {
                out.push(", ");
            }
            out.push_char('`');
            out.push(s);
            out.push_char('`');
        }
        out.push(".");
        out.end_line();
        out.open_fmt(format_args!("pub mod {module} {{"));
    } else {
        out.begin_line();
        out.push(
            "//! GraphQL types, resolver traits and registration generated by `artemis-codegenerator` from ",
        );
        for (i, s) in frame.sources.iter().enumerate() {
            if i > 0 {
                out.push(", ");
            }
            out.push_char('`');
            out.push(s);
            out.push_char('`');
        }
        out.push(".");
        out.end_line();
        out.line("");
    }
    out.line("#![allow(");
    out.indent();
    for lint in ALLOWED_LINTS {
        out.begin_line();
        out.push(lint);
        out.push_char(',');
        out.end_line();
    }
    out.dedent();
    out.line(")]");
    out.line("");
    for u in plan.paths.uses() {
        use_line(&mut out, &u);
    }
    out.line("");

    let mut e = Emitter::new(plan);
    e.body(&mut out);

    if frame.module.is_some() {
        out.close("}");
    }
    #[cfg(debug_assertions)]
    debug_assert_eq!(
        marked_before,
        plan.paths.used_bits(),
        "premark_paths diverged from Emitter::body"
    );
    out.finish()
}

fn format_derive_line<S: AsRef<str>>(derives: &[S]) -> Option<String> {
    if derives.is_empty() {
        return None;
    }
    let len: usize = derives.iter().map(|s| s.as_ref().len()).sum::<usize>()
        + derives.len().saturating_sub(1) * 2
        + 11;
    let mut s = String::with_capacity(len);
    s.push_str("#[derive(");
    for (i, d) in derives.iter().enumerate() {
        if i > 0 {
            s.push_str(", ");
        }
        s.push_str(d.as_ref());
    }
    s.push_str(")]");
    Some(s)
}

struct Emitter<'a> {
    plan: &'a Plan<'a>,
    p: &'a Paths,
    derive_line: Option<String>,
    enum_derive_line: Option<String>,
    has_clone: bool,
    /// Reusable line/expression buffers to avoid per-item `format!` allocations.
    scratch: String,
    scratch2: String,
}

impl<'a> Emitter<'a> {
    fn new(plan: &'a Plan<'a>) -> Self {
        Self {
            plan,
            p: &plan.paths,
            derive_line: format_derive_line(plan.derives),
            enum_derive_line: format_derive_line(plan.enum_derives),
            has_clone: plan.derives.iter().any(|d| d == "Clone"),
            scratch: String::with_capacity(128),
            scratch2: String::with_capacity(128),
        }
    }

    #[inline]
    fn s(&self, sym: Sym) -> &'a str {
        self.plan.str(sym)
    }
}

/// The sections of the output, in order: (module name in
/// [`Layout::Split`], heading).
const SECTIONS: [(&str, &str); 8] = [
    ("scalars", "Scalars and mapped types"),
    ("enums", "Enums"),
    ("inputs", "Input objects"),
    ("objects", "Object types"),
    ("abstracts", "Interfaces and unions"),
    ("keys", "Federation entity keys"),
    ("args", "Resolver arguments"),
    ("resolvers", "Resolver traits and registration"),
];

impl Emitter<'_> {
    fn body(&mut self, c: &mut Code) {
        let split = self.plan.layout == Layout::Split;
        let p = self.plan;
        let present = [
            !p.scalars.is_empty(),
            !p.enums.is_empty(),
            !p.inputs.is_empty(),
            !p.objects.is_empty(),
            !p.abstracts.is_empty(),
            !p.keys.is_empty(),
            !p.args.is_empty(),
            true,
        ];
        if split {
            for (i, (module, _)) in SECTIONS.iter().enumerate() {
                if present[i] {
                    c.line_fmt(format_args!("pub use self::{module}::*;"));
                }
            }
        }
        for (i, &(module, title)) in SECTIONS.iter().enumerate() {
            if !present[i] {
                continue;
            }
            c.blank();
            if split {
                c.begin_line();
                c.push("/// ");
                c.push(title);
                c.end_line();
                c.open_fmt(format_args!("pub mod {module} {{"));
                if i == 0 {
                    c.line("#[allow(unused_imports)]");
                }
                c.line("use super::*;");
            } else {
                c.line(SECTION_RULE);
                c.begin_line();
                c.push("// ");
                c.push(title);
                c.end_line();
                c.line(SECTION_RULE);
            }
            match i {
                0 => {
                    for s in &self.plan.scalars {
                        self.scalar(c, s);
                    }
                }
                1 => {
                    for s in &self.plan.enums {
                        self.enumeration(c, s);
                    }
                }
                2 => {
                    for s in &self.plan.inputs {
                        self.structure(c, s);
                    }
                }
                3 => {
                    for s in &self.plan.objects {
                        self.structure(c, s);
                    }
                }
                4 => {
                    for s in &self.plan.abstracts {
                        self.abstract_enum(c, s);
                    }
                }
                5 => {
                    for s in &self.plan.keys {
                        self.key(c, s);
                    }
                }
                6 => {
                    for s in &self.plan.args {
                        self.args(c, s);
                    }
                }
                _ => self.resolvers(c),
            }
            if split {
                c.close("}");
            }
        }
        self.helpers(c);
    }

    #[inline]
    fn rt(&self, rt: Rt) -> &'static str {
        self.p.get(rt)
    }

    fn emit_attrs(c: &mut Code, derive_line: Option<&str>, attrs: &[&str]) {
        if let Some(line) = derive_line {
            c.line(line);
        }
        for a in attrs {
            c.line(a);
        }
    }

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

    #[inline]
    fn deprecated(c: &mut Code, reason: Option<&str>) {
        if let Some(reason) = reason {
            c.begin_line();
            c.push("#[deprecated(note = ");
            c.push_lit(reason);
            c.push(")]");
            c.end_line();
        }
    }

    /// Emit `description` (if non-empty) followed by a `///` separator and a
    /// single-line doc note written via `write_note`.
    fn doc_with_note(c: &mut Code, description: Option<&str>, write_note: impl FnOnce(&mut Code)) {
        if let Some(d) = description
            && c.doc_paragraph(d)
        {
            c.line("///");
        }
        c.begin_line();
        c.push("/// ");
        write_note(c);
        c.end_line();
    }

    fn field_docs(c: &mut Code, f: &FieldItem<'_>, fallback: &str, what: &str) {
        if f.extra_doc {
            c.begin_line();
            c.push("/// Not in the schema: carried on this struct for resolvers to read (`Config::extra_field` name `");
            c.push(f.key);
            c.push("`).");
            c.end_line();
            return;
        }
        let had_desc = f.description.is_some_and(|d| c.doc_paragraph(d));
        if let Some(default_text) = f.default_text {
            if !had_desc {
                c.begin_line();
                c.push("/// The ");
                c.push(what);
                c.push(" `");
                c.push(f.key);
                c.push("`.");
                c.end_line();
            }
            c.line("///");
            if default_text.contains('\n') {
                let s = format!("Default: `{default_text}`.");
                c.doc_paragraph(&s);
            } else {
                c.begin_line();
                c.push("/// Default: `");
                c.push(default_text);
                c.push("`.");
                c.end_line();
            }
        } else if !had_desc {
            c.begin_line();
            c.push("/// ");
            c.push(fallback);
            c.push(" `");
            c.push(f.key);
            c.push("`.");
            c.end_line();
        }
    }

    fn any_deprecated(fields: &[FieldItem<'_>]) -> bool {
        fields.iter().any(|f| f.deprecated.is_some())
    }

    // ------------------------------------------------------------------
    // Types
    // ------------------------------------------------------------------

    fn scalar(&self, c: &mut Code, s: &ScalarItem<'_>) {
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

    #[allow(clippy::too_many_lines)]
    fn enumeration(&self, c: &mut Code, e: &EnumItem<'_>) {
        let values = self.plan.enum_values(e.values);
        let e_rust = self.s(e.rust);
        let deprecated = values.iter().any(|v| v.deprecated.is_some());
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
        c.close("}");

        let (value, error) = (self.rt(Rt::Value), self.rt(Rt::Error));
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
        c.push(self.rt(Rt::Result));
        c.push("<Self, ");
        c.push(error);
        c.push("> {");
        c.end_open();
        let enum_val = self.rt(Rt::EnumValue);
        let unknown = self.rt(Rt::UnknownEnumValue);
        if values.is_empty() {
            c.begin_line();
            c.push("let name = ");
            c.push(enum_val);
            c.push("(value, ");
            c.push_lit(e.name);
            c.push(")?;");
            c.end_line();
            c.begin_line();
            c.push("Err(");
            c.push(unknown);
            c.push_char('(');
            c.push_lit(e.name);
            c.push(", name))");
            c.end_line();
        } else {
            c.begin_line();
            c.push("match ");
            c.push(enum_val);
            c.push("(value, ");
            c.push_lit(e.name);
            c.push(")? {");
            c.end_open();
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
    fn structure(&self, c: &mut Code, s: &StructItem<'_>) {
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

    #[allow(clippy::too_many_lines)]
    fn input_struct_conversions(&self, c: &mut Code, s: &StructItem<'_>, fields: &[FieldItem<'_>]) {
        let s_rust = self.s(s.rust);
        let (value, deprecated) = (self.rt(Rt::Value), Self::any_deprecated(fields));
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
                        c.push("input_field_or_default(object, ");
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

    #[allow(clippy::too_many_lines)]
    fn object_struct_conversions(
        &self,
        c: &mut Code,
        s: &StructItem<'_>,
        fields: &[FieldItem<'_>],
    ) {
        let s_rust = self.s(s.rust);
        let deprecated = Self::any_deprecated(fields);
        let visible_count = fields.iter().filter(|f| !f.extra_doc).count();
        let value = self.rt(Rt::Value);
        let option = self.rt(Rt::Option);
        let obj_field = self.rt(Rt::ObjectField);
        let typed_obj = self.rt(Rt::TypedObject);
        let as_fv = self.rt(Rt::AsFieldValue);
        let map = self.rt(Rt::OrderedMap);
        let string = self.rt(Rt::String);
        let arc = self.rt(Rt::Arc);
        let any = self.rt(Rt::Any);
        let send = self.rt(Rt::Send);
        let sync = self.rt(Rt::Sync);

        // TypedObject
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
        c.open_fmt(format_args!("impl {typed_obj} for {s_rust} {{"));
        c.open("fn type_name(&self) -> &'static str {");
        c.begin_line();
        c.push_lit(s.name);
        c.end_line();
        c.close("}");
        c.blank();
        if visible_count == 0 {
            c.open_fmt(format_args!(
                "fn field(&self, _name: &str) -> {option}<{obj_field}<'_>> {{"
            ));
            c.line("None");
            c.close("}");
            c.blank();
            c.open_fmt(format_args!(
                "fn take_field(&mut self, _name: &str) -> {option}<{value}> {{"
            ));
            c.line("None");
            c.close("}");
            c.blank();
            c.open_fmt(format_args!(
                "fn to_value_object(&self) -> {map}<{string}, {value}> {{"
            ));
            c.line_fmt(format_args!("{map}::new()"));
            c.close("}");
        } else {
            c.open_fmt(format_args!(
                "fn field(&self, name: &str) -> {option}<{obj_field}<'_>> {{"
            ));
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
                        c.push(as_fv);
                        c.push("::as_field_value(&self.");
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
            c.open_fmt(format_args!(
                "fn take_field(&mut self, name: &str) -> {option}<{value}> {{"
            ));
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
                        c.push(self.rt(Rt::TakeFieldValue));
                        c.push("::take_field_value(&mut self.");
                        c.push(f_rust);
                        c.push(")),");
                    }
                    FieldValueKind::AsOnly => {
                        c.push(as_fv);
                        c.push("::as_field_value(&self.");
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

            c.blank();
            c.open_fmt(format_args!(
                "fn to_value_object(&self) -> {map}<{string}, {value}> {{"
            ));
            c.line_fmt(format_args!(
                "let mut map = {map}::with_capacity({visible_count});"
            ));
            for f in fields {
                if f.extra_doc {
                    continue;
                }
                let f_rust = self.s(f.rust);
                c.begin_line();
                c.push("map.insert(");
                c.push(string);
                c.push("::from(");
                c.push_lit(f.key);
                c.push("), ");
                match f.value_kind {
                    FieldValueKind::AsAndTake | FieldValueKind::AsOnly => {
                        c.push(as_fv);
                        c.push("::as_field_value(&self.");
                        c.push(f_rust);
                        c.push(").into_value());");
                    }
                    FieldValueKind::CloneAsTake | FieldValueKind::CloneOnly => {
                        c.push("self.");
                        c.push(f_rust);
                        c.push(".clone().into_value());");
                    }
                }
                c.end_line();
            }
            c.line("map");
            c.close("}");
        }
        if self.has_clone {
            c.blank();
            c.open_fmt(format_args!(
                "fn clone_arc(&self) -> {option}<{arc}<dyn {typed_obj}>> {{"
            ));
            c.line_fmt(format_args!("Some({arc}::new(self.clone()))"));
            c.close("}");
        }
        c.blank();
        c.open_fmt(format_args!(
            "fn as_any(&self) -> &(dyn {any} + {send} + {sync}) {{"
        ));
        c.line("self");
        c.close("}");
        c.blank();
        c.open_fmt(format_args!(
            "fn into_any_arc(self: {arc}<Self>) -> {arc}<dyn {any} + {send} + {sync}> {{"
        ));
        c.line("self");
        c.close("}");
        c.close("}");

        // IntoValue
        c.blank();
        c.open_fmt(format_args!(
            "impl {} for {s_rust} {{",
            self.rt(Rt::IntoValue)
        ));
        c.open_fmt(format_args!("fn into_value(self) -> {value} {{"));
        c.line_fmt(format_args!("{value}::Typed({arc}::new(self))"));
        c.close("}");
        c.close("}");

        // AsFieldValue
        c.blank();
        c.open_fmt(format_args!("impl {as_fv} for {s_rust} {{"));
        c.open_fmt(format_args!(
            "fn as_field_value(&self) -> {obj_field}<'_> {{"
        ));
        if self.has_clone {
            c.line_fmt(format_args!(
                "{obj_field}::Owned({value}::Typed({arc}::new(self.clone())))"
            ));
        } else {
            c.line_fmt(format_args!(
                "{obj_field}::Owned({value}::Object(self.to_value_object()))"
            ));
        }
        c.close("}");
        c.close("}");

        // FromValue
        c.blank();
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        c.open_fmt(format_args!(
            "impl {} for {s_rust} {{",
            self.rt(Rt::FromValue)
        ));
        c.open_fmt(format_args!(
            "fn from_value(value: &{value}) -> {}<Self, {}> {{",
            self.rt(Rt::Result),
            self.rt(Rt::Error)
        ));
        if self.has_clone {
            c.open("if let Some(v) = value.downcast_ref::<Self>() {");
            c.line("return Ok(v.clone());");
            c.close("}");
            if fields.is_empty() {
                c.line_fmt(format_args!(
                    "{}(value, {})?;",
                    self.rt(Rt::InputObject),
                    Lit(s.name)
                ));
                c.line("Ok(Self {})");
            } else {
                c.line_fmt(format_args!(
                    "let object = {}(value, {})?;",
                    self.rt(Rt::InputObject),
                    Lit(s.name)
                ));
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
            c.line_fmt(format_args!(
                "{}(value, {})?;",
                self.rt(Rt::InputObject),
                Lit(s.name)
            ));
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
        c.close("}");
    }

    fn one_of_conversions(&self, c: &mut Code, s: &StructItem<'_>, fields: &[FieldItem<'_>]) {
        let s_rust = self.s(s.rust);
        let value = self.rt(Rt::Value);
        let deprecated = Self::any_deprecated(fields);
        c.blank();
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        c.open_fmt(format_args!(
            "impl {} for {s_rust} {{",
            self.rt(Rt::IntoValue)
        ));
        c.open_fmt(format_args!("fn into_value(self) -> {value} {{"));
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
        c.open_fmt(format_args!(
            "impl {} for {s_rust} {{",
            self.rt(Rt::FromValue)
        ));
        c.open_fmt(format_args!(
            "fn from_value(value: &{value}) -> {}<Self, {}> {{",
            self.rt(Rt::Result),
            self.rt(Rt::Error)
        ));
        c.line_fmt(format_args!(
            "let object = {}(value, {})?;",
            self.rt(Rt::InputObject),
            Lit(s.name)
        ));
        c.line(
            "let mut set = object.iter().filter(|(_, v)| !v.is_null()).map(|(k, _)| k.as_str());",
        );
        c.open("match (set.next(), set.next()) {");
        let input_field = self.rt(Rt::InputField);
        for f in fields {
            c.begin_line();
            c.push("(Some(");
            c.push_lit(f.key);
            c.push("), None) => ");
            c.push(input_field);
            c.push("(object, ");
            c.push_lit(s.name);
            c.push(", ");
            c.push_lit(f.key);
            c.push(").map(Self::");
            c.push(self.s(f.rust));
            c.push("),");
            c.end_line();
        }
        c.line_fmt(format_args!("_ => Err(one_of_error({})),", Lit(s.name)));
        c.close("}");
        c.close("}");
        c.close("}");
    }

    fn box_conversions(&self, c: &mut Code, rust: &str) {
        let (value, boxed) = (self.rt(Rt::Value), self.rt(Rt::Box));
        c.blank();
        c.open_fmt(format_args!(
            "impl {} for {boxed}<{rust}> {{",
            self.rt(Rt::IntoValue)
        ));
        c.open_fmt(format_args!("fn into_value(self) -> {value} {{"));
        c.line("(*self).into_value()");
        c.close("}");
        c.close("}");
        c.blank();
        c.open_fmt(format_args!(
            "impl {} for {boxed}<{rust}> {{",
            self.rt(Rt::FromValue)
        ));
        c.open_fmt(format_args!(
            "fn from_value(value: &{value}) -> {}<Self, {}> {{",
            self.rt(Rt::Result),
            self.rt(Rt::Error)
        ));
        c.line_fmt(format_args!("{rust}::from_value(value).map({boxed}::new)"));
        c.close("}");
        c.close("}");
    }

    #[allow(clippy::too_many_lines)]
    fn abstract_enum(&self, c: &mut Code, a: &AbstractItem<'_>) {
        let a_rust = self.s(a.rust);
        let members = self.plan.members(a.members);
        let value = self.rt(Rt::Value);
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
            c.line("with_typename(value, type_name)");
        }
        c.close("}");
        c.close("}");

        let as_fv = self.rt(Rt::AsFieldValue);
        let obj_field = self.rt(Rt::ObjectField);
        c.blank();
        c.open_fmt(format_args!("impl {as_fv} for {a_rust} {{"));
        c.open_fmt(format_args!(
            "fn as_field_value(&self) -> {obj_field}<'_> {{"
        ));
        if members.is_empty() {
            c.line("match *self {}");
        } else if self.has_clone {
            c.line_fmt(format_args!(
                "{obj_field}::Owned(self.clone().into_value())"
            ));
        } else {
            c.open("match self {");
            for &(_, variant_sym) in members {
                c.line_fmt(format_args!(
                    "Self::{}(v) => {as_fv}::as_field_value(v),",
                    self.s(variant_sym)
                ));
            }
            c.close("}");
        }
        c.close("}");
        c.close("}");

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
        c.push("other => Err(unknown_abstract_type(");
        c.push_lit(a.name);
        c.push(", other)),");
        c.end_line();
        c.close("}");
        c.close("}");
        c.close("}");
        if a.boxed {
            self.box_conversions(c, a_rust);
        }
    }

    fn key(&self, c: &mut Code, k: &KeyItem<'_>) {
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

    #[allow(clippy::too_many_lines)]
    fn key_variant_check(
        &self,
        c: &mut Code,
        type_name: &str,
        variant: Option<&str>,
        fields: &[FieldItem<'_>],
    ) {
        let type_lit = lit_len(type_name);
        let one_line_len = if fields.len() == 1 {
            let f = &fields[0];
            "if let Ok(".len()
                + self.s(f.rust).len()
                + ") = key_field(object, ".len()
                + type_lit
                + ", ".len()
                + lit_len(f.key)
                + ") {".len()
        } else {
            let pat_len: usize = fields
                .iter()
                .map(|f| "Ok(".len() + self.s(f.rust).len() + ")".len())
                .sum::<usize>()
                + fields.len().saturating_sub(1) * ", ".len()
                + "()".len();
            let scr_len: usize = fields
                .iter()
                .map(|f| {
                    "key_field(object, ".len() + type_lit + ", ".len() + lit_len(f.key) + ")".len()
                })
                .sum::<usize>()
                + fields.len().saturating_sub(1) * ", ".len()
                + "()".len();
            "if let ".len() + pat_len + " = ".len() + scr_len + " {".len()
        };
        if c.fits_len(one_line_len) {
            c.begin_line();
            c.push("if let ");
            if fields.len() == 1 {
                c.push("Ok(");
                c.push(self.s(fields[0].rust));
                c.push(") = key_field(object, ");
                c.push_lit(type_name);
                c.push(", ");
                c.push_lit(fields[0].key);
                c.push(") {");
            } else {
                c.push_char('(');
                for (i, f) in fields.iter().enumerate() {
                    if i > 0 {
                        c.push(", ");
                    }
                    c.push("Ok(");
                    c.push(self.s(f.rust));
                    c.push_char(')');
                }
                c.push(") = (");
                for (i, f) in fields.iter().enumerate() {
                    if i > 0 {
                        c.push(", ");
                    }
                    c.push("key_field(object, ");
                    c.push_lit(type_name);
                    c.push(", ");
                    c.push_lit(f.key);
                    c.push_char(')');
                }
                c.push(") {");
            }
            c.end_open();
        } else {
            c.begin_line();
            c.push("if let ");
            if fields.len() == 1 {
                c.push("Ok(");
                c.push(self.s(fields[0].rust));
                c.push(") = (");
            } else {
                c.push_char('(');
                for (i, f) in fields.iter().enumerate() {
                    if i > 0 {
                        c.push(", ");
                    }
                    c.push("Ok(");
                    c.push(self.s(f.rust));
                    c.push_char(')');
                }
                c.push(") = (");
            }
            c.end_line();
            c.indent();
            for f in fields {
                c.begin_line();
                c.push("key_field(object, ");
                c.push_lit(type_name);
                c.push(", ");
                c.push_lit(f.key);
                c.push("),");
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

    fn args(&self, c: &mut Code, a: &ArgsItem<'_>) {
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

    // ------------------------------------------------------------------
    // Traits and registration
    // ------------------------------------------------------------------

    fn write_return_ty(&self, ty: &str, mode: AsyncMode, out: &mut String) {
        match mode {
            AsyncMode::Sync => {
                out.push_str(self.rt(Rt::Result));
                out.push('<');
                out.push_str(ty);
                out.push_str(", ");
                out.push_str(self.rt(Rt::Error));
                out.push('>');
            }
            AsyncMode::Borrowing => {
                out.push_str("impl ");
                out.push_str(self.rt(Rt::Future));
                out.push_str("<Output = ");
                out.push_str(self.rt(Rt::Result));
                out.push('<');
                out.push_str(ty);
                out.push_str(", ");
                out.push_str(self.rt(Rt::Error));
                out.push_str(">> + ");
                out.push_str(self.rt(Rt::Send));
            }
        }
    }

    fn write_stream_ty(&self, item: &str, out: &mut String) {
        out.push_str("impl ");
        out.push_str(self.rt(Rt::Stream));
        out.push_str("<Item: ");
        out.push_str(self.rt(Rt::StreamItem));
        out.push('<');
        out.push_str(item);
        out.push_str(">> + ");
        out.push_str(self.rt(Rt::Send));
        out.push_str(" + use<Self>");
    }

    #[allow(clippy::too_many_lines)]
    fn method_signature(&mut self, c: &mut Code, m: &Method<'_>, parent: Option<Sym>) {
        let ctx_rt = self.rt(Rt::Ctx);
        let m_rust = self.s(m.rust);
        let m_ret = self.s(m.ret);
        let mode = if m.is_async {
            AsyncMode::Borrowing
        } else {
            AsyncMode::Sync
        };
        self.scratch.clear();
        match &m.kind {
            MethodKind::Subscription { event } => {
                let item = event.map_or(m_ret, |e| e.ty);
                let mut stream_buf = std::mem::take(&mut self.scratch2);
                stream_buf.clear();
                self.write_stream_ty(item, &mut stream_buf);
                let mut ret = std::mem::take(&mut self.scratch);
                self.write_return_ty(&stream_buf, mode, &mut ret);
                self.scratch = ret;
                self.scratch2 = stream_buf;
            }
            MethodKind::ListStream { .. } => {
                let mut stream_buf = std::mem::take(&mut self.scratch2);
                stream_buf.clear();
                self.write_stream_ty(m_ret, &mut stream_buf);
                let mut ret = std::mem::take(&mut self.scratch);
                self.write_return_ty(&stream_buf, mode, &mut ret);
                self.scratch = ret;
                self.scratch2 = stream_buf;
            }
            MethodKind::Plain => {
                let mut ret = std::mem::take(&mut self.scratch);
                self.write_return_ty(m_ret, mode, &mut ret);
                self.scratch = ret;
            }
        }

        let mut len =
            "fn ".len() + m_rust.len() + "(&self, ctx: &".len() + ctx_rt.len() + "<'_>".len();
        if let Some(rust_sym) = parent {
            len += ", parent: &".len() + self.s(rust_sym).len();
        }
        if let Some(args_sym) = m.args {
            len += ", args: ".len() + self.s(args_sym).len();
        }
        len += ") -> ".len() + self.scratch.len() + ";".len();

        if c.fits_len(len) {
            c.begin_line();
            c.push("fn ");
            c.push(m_rust);
            c.push("(&self, ctx: &");
            c.push(ctx_rt);
            c.push("<'_>");
            if let Some(rust_sym) = parent {
                c.push(", parent: &");
                c.push(self.s(rust_sym));
            }
            if let Some(args_sym) = m.args {
                c.push(", args: ");
                c.push(self.s(args_sym));
            }
            c.push(") -> ");
            c.push(&self.scratch);
            c.push_char(';');
            c.end_line();
        } else {
            c.begin_line();
            c.push("fn ");
            c.push(m_rust);
            c.push_char('(');
            c.end_open();
            c.line("&self,");
            c.begin_line();
            c.push("ctx: &");
            c.push(ctx_rt);
            c.push("<'_>,");
            c.end_line();
            if let Some(rust_sym) = parent {
                c.begin_line();
                c.push("parent: &");
                c.push(self.s(rust_sym));
                c.push_char(',');
                c.end_line();
            }
            if let Some(args_sym) = m.args {
                c.begin_line();
                c.push("args: ");
                c.push(self.s(args_sym));
                c.push_char(',');
                c.end_line();
            }
            c.dedent();
            c.begin_line();
            c.push(") -> ");
            c.push(&self.scratch);
            c.push_char(';');
            c.end_line();
        }
    }

    /// The per-event method of a subscription field.
    fn event_signature(&mut self, c: &mut Code, m: &Method<'_>, e: EventMethod<'_>) {
        let ctx_rt = self.rt(Rt::Ctx);
        let e_rust = self.s(e.rust);
        let m_ret = self.s(m.ret);
        let mode = if e.is_async {
            AsyncMode::Borrowing
        } else {
            AsyncMode::Sync
        };
        let mut ret = std::mem::take(&mut self.scratch);
        ret.clear();
        self.write_return_ty(m_ret, mode, &mut ret);
        self.scratch = ret;

        let mut len = "fn ".len()
            + e_rust.len()
            + "(&self, ctx: &".len()
            + ctx_rt.len()
            + "<'_>, event: ".len()
            + e.ty.len();
        if let Some(args_sym) = m.args {
            len += ", args: ".len() + self.s(args_sym).len();
        }
        len += ") -> ".len() + self.scratch.len() + ";".len();

        if c.fits_len(len) {
            c.begin_line();
            c.push("fn ");
            c.push(e_rust);
            c.push("(&self, ctx: &");
            c.push(ctx_rt);
            c.push("<'_>, event: ");
            c.push(e.ty);
            if let Some(args_sym) = m.args {
                c.push(", args: ");
                c.push(self.s(args_sym));
            }
            c.push(") -> ");
            c.push(&self.scratch);
            c.push_char(';');
            c.end_line();
        } else {
            c.begin_line();
            c.push("fn ");
            c.push(e_rust);
            c.push_char('(');
            c.end_open();
            c.line("&self,");
            c.begin_line();
            c.push("ctx: &");
            c.push(ctx_rt);
            c.push("<'_>,");
            c.end_line();
            c.begin_line();
            c.push("event: ");
            c.push(e.ty);
            c.push_char(',');
            c.end_line();
            if let Some(args_sym) = m.args {
                c.begin_line();
                c.push("args: ");
                c.push(self.s(args_sym));
                c.push_char(',');
                c.end_line();
            }
            c.dedent();
            c.begin_line();
            c.push(") -> ");
            c.push(&self.scratch);
            c.push_char(';');
            c.end_line();
        }
    }

    fn resolvers(&mut self, c: &mut Code) {
        for t in &self.plan.traits {
            self.trait_item(c, t);
        }
        self.umbrella(c);
        self.register_schema(c);
        for t in &self.plan.traits {
            self.register_trait(c, t);
        }
        self.register(c);
    }

    fn emit_method_doc(&self, c: &mut Code, type_name: &str, m: &Method<'_>) {
        let model_arena = self.plan.model_arena;
        Self::doc_with_note(c, m.description, |c| match &m.kind {
            MethodKind::ListStream { item_ty } => {
                c.push("Resolves `");
                c.push(type_name);
                c.push_char('.');
                c.push(m.field);
                c.push(": ");
                push_type_ref(c, m.graphql_ty, model_arena);
                c.push("` as a list stream: returns the stream of its items (`");
                push_type_ref(c, item_ty, model_arena);
                c.push("`). With `@stream` the first `initialCount` items go in the initial result and each later one in its own payload as the stream produces it; otherwise the stream is collected into the list. An `Err` item ends the list with that field error.");
            }
            MethodKind::Subscription { event: Some(e) } => {
                let e_rust = self.s(e.rust);
                c.push("Subscribes to `");
                c.push(type_name);
                c.push_char('.');
                c.push(m.field);
                c.push(": ");
                push_type_ref(c, m.graphql_ty, model_arena);
                c.push("`: returns the stream of its source events (`");
                c.push(e.ty);
                c.push("`), each mapped to the field's value by [`");
                c.push(e_rust);
                c.push("`](Self::");
                c.push(e_rust);
                c.push(") and executed against the subscription's selection set (an `Err` item ends the subscription with that error).");
            }
            MethodKind::Subscription { event: None } => {
                c.push("Subscribes to `");
                c.push(type_name);
                c.push_char('.');
                c.push(m.field);
                c.push(": ");
                push_type_ref(c, m.graphql_ty, model_arena);
                c.push("`: returns the stream of its events, each executed against the subscription's selection set (an `Err` item ends the subscription with that error).");
            }
            MethodKind::Plain => {
                c.push("Resolves `");
                c.push(type_name);
                c.push_char('.');
                c.push(m.field);
                c.push(": ");
                push_type_ref(c, m.graphql_ty, model_arena);
                c.push("`.");
            }
        });
    }

    #[allow(clippy::too_many_lines)]
    fn trait_item(&mut self, c: &mut Code, t: &TraitItem<'_>) {
        let t_rust = self.s(t.rust);
        c.blank();
        match &t.kind {
            TraitKind::Fields { is_root, .. } => {
                c.begin_line();
                c.push("/// Resolvers of `");
                c.push(t.type_name);
                c.push("`: ");
                c.push(if *is_root {
                    "every root field"
                } else {
                    "the fields that take arguments or are configured with `Config::resolver`; the others are fields of the struct, read by the default property resolver"
                });
                c.push(". A method missing from the implementation, or with the wrong signature, is a compile error.");
                c.end_line();
            }
            TraitKind::Entity { representation, .. } => {
                c.begin_line();
                c.push("/// The reference resolver of entity `");
                c.push(t.type_name);
                c.push("`: resolves `_entities` representations of it by key. Return `None` for an entity that does not exist.");
                if *representation {
                    c.push(" The type has `@external` fields, so the method also gets the representation: it carries the external fields that `@requires` asks for (`representation.fields()`).");
                }
                c.end_line();
            }
        }
        c.begin_line();
        c.push("pub trait ");
        c.push(t_rust);
        c.push(" {");
        c.end_open();
        match &t.kind {
            TraitKind::Fields {
                parent, methods, ..
            } => {
                let methods = self.plan.methods(*methods);
                for (i, m) in methods.iter().enumerate() {
                    if i > 0 {
                        c.line("");
                    }
                    self.emit_method_doc(c, t.type_name, m);
                    Self::deprecated(c, m.deprecated);
                    self.method_signature(c, m, *parent);
                    if let Some(e) = m.kind.event() {
                        let m_rust = self.s(m.rust);
                        c.line("");
                        c.begin_line();
                        c.push("/// Maps one event of [`");
                        c.push(m_rust);
                        c.push("`](Self::");
                        c.push(m_rust);
                        c.push(") to the value of `");
                        c.push(m.field);
                        c.push("`, with ");
                        if m.args.is_some() {
                            c.push("the field's arguments and ");
                        }
                        c.push("this event's dataloaders (an `Err` is a field error of this event's response; the subscription goes on).");
                        c.end_line();
                        Self::deprecated(c, m.deprecated);
                        self.event_signature(c, m, e);
                    }
                }
            }
            TraitKind::Entity {
                key,
                ret,
                is_async,
                representation,
            } => {
                c.line("/// Resolve the entity with this key.");
                let entity_ctx = self.rt(Rt::EntityCtx);
                let key_str = self.s(*key);
                let ret_str = self.s(*ret);
                let repr_rt = if *representation {
                    Some(self.rt(Rt::Representation))
                } else {
                    None
                };
                let mode = if *is_async {
                    AsyncMode::Borrowing
                } else {
                    AsyncMode::Sync
                };
                let mut ret_buf = std::mem::take(&mut self.scratch);
                ret_buf.clear();
                self.write_return_ty(ret_str, mode, &mut ret_buf);
                self.scratch = ret_buf;

                let mut len = "fn resolve_reference(&self, ctx: &".len()
                    + entity_ctx.len()
                    + "<'_>, key: ".len()
                    + key_str.len()
                    + ") -> ".len()
                    + self.scratch.len()
                    + ";".len();
                if let Some(r) = repr_rt {
                    len += ", representation: ".len() + r.len();
                }
                if c.fits_len(len) {
                    c.begin_line();
                    c.push("fn resolve_reference(&self, ctx: &");
                    c.push(entity_ctx);
                    c.push("<'_>, key: ");
                    c.push(key_str);
                    if let Some(r) = repr_rt {
                        c.push(", representation: ");
                        c.push(r);
                    }
                    c.push(") -> ");
                    c.push(&self.scratch);
                    c.push_char(';');
                    c.end_line();
                } else {
                    c.open("fn resolve_reference(");
                    c.line("&self,");
                    c.begin_line();
                    c.push("ctx: &");
                    c.push(entity_ctx);
                    c.push("<'_>,");
                    c.end_line();
                    c.begin_line();
                    c.push("key: ");
                    c.push(key_str);
                    c.push_char(',');
                    c.end_line();
                    if let Some(r) = repr_rt {
                        c.begin_line();
                        c.push("representation: ");
                        c.push(r);
                        c.push_char(',');
                        c.end_line();
                    }
                    c.dedent();
                    c.begin_line();
                    c.push(") -> ");
                    c.push(&self.scratch);
                    c.push_char(';');
                    c.end_line();
                }
            }
        }
        c.close("}");
    }

    #[allow(clippy::too_many_lines)]
    fn umbrella(&self, c: &mut Code) {
        let send = self.rt(Rt::Send);
        let sync = self.rt(Rt::Sync);
        let total_bounds = self.plan.traits.len() + 3;
        let bounds_len: usize = self
            .plan
            .traits
            .iter()
            .map(|t| self.s(t.rust).len())
            .sum::<usize>()
            + send.len()
            + sync.len()
            + "'static".len()
            + (total_bounds - 1) * " + ".len();

        c.blank();
        c.line(
            "/// Every resolver trait of the schema: [`register`] takes one value implementing all of them. A missing trait implementation is a compile error at the `register` call naming the trait.",
        );
        if c.fits_len("pub trait Resolvers: ".len() + bounds_len + " {}".len()) {
            c.begin_line();
            c.push("pub trait Resolvers: ");
            for t in &self.plan.traits {
                c.push(self.s(t.rust));
                c.push(" + ");
            }
            c.push(send);
            c.push(" + ");
            c.push(sync);
            c.push(" + 'static {}");
            c.end_line();
        } else {
            c.line("pub trait Resolvers:");
            c.indent();
            let mut first = true;
            for t in &self.plan.traits {
                c.begin_line();
                if !first {
                    c.push("+ ");
                }
                first = false;
                c.push(self.s(t.rust));
                c.end_line();
            }
            for tail in [send, sync, "'static"] {
                c.begin_line();
                if !first {
                    c.push("+ ");
                }
                first = false;
                c.push(tail);
                c.end_line();
            }
            c.dedent();
            c.line("{");
            c.line("}");
        }
        c.blank();
        if c.fits_len("impl<T> Resolvers for T where T: ".len() + bounds_len + " {}".len()) {
            c.begin_line();
            c.push("impl<T> Resolvers for T where T: ");
            for t in &self.plan.traits {
                c.push(self.s(t.rust));
                c.push(" + ");
            }
            c.push(send);
            c.push(" + ");
            c.push(sync);
            c.push(" + 'static {}");
            c.end_line();
        } else {
            c.line("impl<T> Resolvers for T where");
            c.indent();
            let mut first = true;
            for t in &self.plan.traits {
                c.begin_line();
                if first {
                    c.push("T: ");
                    c.push(self.s(t.rust));
                    c.end_line();
                    c.indent();
                    first = false;
                } else {
                    c.push("+ ");
                    c.push(self.s(t.rust));
                    c.end_line();
                }
            }
            for tail in [send, sync, "'static"] {
                c.begin_line();
                if first {
                    c.push("T: ");
                    c.push(tail);
                    c.end_line();
                    c.indent();
                    first = false;
                } else {
                    c.push("+ ");
                    c.push(tail);
                    c.end_line();
                }
            }
            c.dedent();
            c.dedent();
            c.line("{");
            c.line("}");
        }
    }

    fn register_schema(&self, c: &mut Code) {
        let builder = self.rt(Rt::ServerBuilder);
        c.blank();
        c.line(
            "/// Add the schema to `builder`: its SDL, the coercions of its custom scalars, and the fields with arguments served by the default property resolver (`Config::property`).",
        );
        c.begin_line();
        c.push("pub fn register_schema(builder: ");
        c.push(builder);
        c.push(") -> ");
        c.push(builder);
        c.push(" {");
        c.end_open();

        let total = self.plan.sdl.len() + self.plan.coercions.len() + self.plan.properties.len();
        if total == 0 {
            c.line("builder");
        } else if total == 1 && self.single_schema_call_fits(c) {
            c.begin_line();
            c.push("builder");
            self.push_all_schema_calls_inline(c);
            c.end_line();
        } else {
            c.line("builder");
            c.indent();
            for sdl in &self.plan.sdl {
                c.begin_line();
                Self::push_sdl_call(c, sdl);
                c.end_line();
            }
            for &(name, ser, parse) in &self.plan.coercions {
                c.begin_line();
                c.push(".scalar(");
                c.push_lit(name);
                c.push(", ");
                c.push(ser);
                c.push(", ");
                c.push(parse);
                c.push_char(')');
                c.end_line();
            }
            for &(t, f) in &self.plan.properties {
                c.begin_line();
                c.push(".property_field(");
                c.push_lit(t);
                c.push(", ");
                c.push_lit(f);
                c.push_char(')');
                c.end_line();
            }
            c.dedent();
        }
        c.close("}");
    }

    fn single_schema_call_fits(&self, c: &Code) -> bool {
        let len = if let Some(sdl) = self.plan.sdl.first() {
            match sdl {
                SdlEmbed::File { name, include } => {
                    "builder.sdl_named(".len()
                        + lit_len(name)
                        + ", include_str!(".len()
                        + lit_len(include)
                        + "))".len()
                }
                SdlEmbed::Text { name, text } => {
                    let fixed = "builder.sdl_named(".len() + ", r\"\"".len() + ")".len();
                    if fixed + text.len() > c.width() {
                        return false;
                    }
                    let hashes = raw_hashes(text);
                    fixed + lit_len(name) + 2 * hashes + text.len()
                }
            }
        } else if let Some(&(name, ser, parse)) = self.plan.coercions.first() {
            "builder.scalar(".len()
                + lit_len(name)
                + ", ".len()
                + ser.len()
                + ", ".len()
                + parse.len()
                + ")".len()
        } else if let Some(&(t, f)) = self.plan.properties.first() {
            "builder.property_field(".len() + lit_len(t) + ", ".len() + lit_len(f) + ")".len()
        } else {
            return false;
        };
        c.fits_len(len)
    }

    fn push_all_schema_calls_inline(&self, c: &mut Code) {
        if let Some(sdl) = self.plan.sdl.first() {
            Self::push_sdl_call(c, sdl);
        } else if let Some(&(name, ser, parse)) = self.plan.coercions.first() {
            c.push(".scalar(");
            c.push_lit(name);
            c.push(", ");
            c.push(ser);
            c.push(", ");
            c.push(parse);
            c.push_char(')');
        } else if let Some(&(t, f)) = self.plan.properties.first() {
            c.push(".property_field(");
            c.push_lit(t);
            c.push(", ");
            c.push_lit(f);
            c.push_char(')');
        }
    }

    fn push_sdl_call(c: &mut Code, sdl: &SdlEmbed<'_>) {
        match sdl {
            SdlEmbed::File { name, include } => {
                c.push(".sdl_named(");
                c.push_lit(name);
                c.push(", include_str!(");
                c.push_lit(include);
                c.push("))");
            }
            SdlEmbed::Text { name, text } => {
                c.push(".sdl_named(");
                c.push_lit(name);
                c.push(", ");
                c.push_raw_str(text);
                c.push_char(')');
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    fn register_trait(&mut self, c: &mut Code, t: &TraitItem<'_>) {
        let (builder, arc, registration) = (
            self.rt(Rt::ServerBuilder),
            self.rt(Rt::Arc),
            self.rt(Rt::Registration),
        );
        let t_rust = self.s(t.rust);
        let t_fn = self.s(t.register_fn);
        c.blank();
        c.begin_line();
        c.push("/// Register the resolvers of [`");
        c.push(t_rust);
        c.push("`] as a [`Registration`].");
        c.end_line();
        let deprecated = matches!(&t.kind, TraitKind::Fields { methods, .. } if self.plan.methods(*methods).iter().any(|m| m.deprecated.is_some()));
        if deprecated {
            c.line("#[allow(deprecated)]");
        }
        let sig_len = "pub fn ".len()
            + t_fn.len()
            + "<R>(resolvers: ".len()
            + arc.len()
            + "<R>) -> impl ".len()
            + registration.len();
        if c.fits_len(sig_len) {
            c.begin_line();
            c.push("pub fn ");
            c.push(t_fn);
            c.push("<R>(resolvers: ");
            c.push(arc);
            c.push("<R>) -> impl ");
            c.push(registration);
            c.end_line();
        } else {
            c.begin_line();
            c.push("pub fn ");
            c.push(t_fn);
            c.push("<R>(");
            c.end_open();
            c.begin_line();
            c.push("resolvers: ");
            c.push(arc);
            c.push("<R>,");
            c.end_line();
            c.dedent();
            c.begin_line();
            c.push(") -> impl ");
            c.push(registration);
            c.end_line();
        }
        c.line("where");
        c.indent();
        c.begin_line();
        c.push("R: ");
        c.push(t_rust);
        c.push(" + ");
        c.push(self.rt(Rt::Send));
        c.push(" + ");
        c.push(self.rt(Rt::Sync));
        c.push(" + 'static,");
        c.end_line();
        c.dedent();
        c.open("{");
        c.begin_line();
        c.push("move |builder: ");
        c.push(builder);
        c.push("| {");
        c.end_open();
        match &t.kind {
            TraitKind::Fields {
                parent, methods, ..
            } => {
                let methods = self.plan.methods(*methods);
                if methods.len() == 1 && methods[0].kind.event().is_none() {
                    self.register_method(c, t.type_name, t_rust, *parent, &methods[0], true, true);
                } else {
                    c.line("builder");
                    c.indent();
                    for (i, m) in methods.iter().enumerate() {
                        let last = i + 1 == methods.len();
                        self.register_method(c, t.type_name, t_rust, *parent, m, false, last);
                    }
                    c.dedent();
                }
            }
            TraitKind::Entity {
                key,
                ret,
                is_async,
                representation,
            } => {
                let key_str = self.s(*key);
                if *is_async {
                    let ret_str = self.s(*ret);
                    let entity_ctx = self.rt(Rt::EntityCtx);
                    let repr_rt = self.rt(Rt::Representation);
                    let res_rt = self.rt(Rt::Result);
                    let err_rt = self.rt(Rt::Error);
                    let send = self.rt(Rt::Send);
                    let sync = self.rt(Rt::Sync);
                    let handler_trait = self.rt(Rt::AsyncEntityResolver);
                    c.begin_line();
                    c.push("builder.entity_impl(");
                    c.push_lit(t.type_name);
                    c.push(", {");
                    c.end_open();
                    c.line_fmt(format_args!("struct __Handler<__R>({arc}<__R>);"));
                    c.line_fmt(format_args!(
                        "impl<__R: {t_rust} + {send} + {sync} + 'static> {handler_trait} for __Handler<__R> {{"
                    ));
                    c.indent();
                    c.line_fmt(format_args!("type Output = {ret_str};"));
                    c.open("async fn resolve(");
                    c.line("&self,");
                    c.line_fmt(format_args!("ctx: &{entity_ctx}<'_>,"));
                    c.line_fmt(format_args!("representation: {repr_rt},"));
                    c.dedent();
                    c.open_fmt(format_args!(") -> {res_rt}<{ret_str}, {err_rt}> {{"));
                    c.line_fmt(format_args!(
                        "let key = {key_str}::from_representation(&representation)?;"
                    ));
                    if *representation {
                        c.line("self.0.resolve_reference(ctx, key, representation).await");
                    } else {
                        c.line("self.0.resolve_reference(ctx, key).await");
                    }
                    c.close("}");
                    c.close("}");
                    c.line("__Handler(resolvers)");
                    c.close("})");
                } else {
                    c.begin_line();
                    c.push("builder.entity(");
                    c.push_lit(t.type_name);
                    c.push(", move |ctx, representation| {");
                    c.end_open();
                    if *representation {
                        c.begin_line();
                        c.push("let key = ");
                        c.push(key_str);
                        c.push("::from_representation(&representation)?;");
                        c.end_line();
                        c.line("resolvers.resolve_reference(&ctx, key, representation)");
                    } else {
                        let invoke_len = "resolvers.resolve_reference(&ctx, ".len()
                            + key_str.len()
                            + "::from_representation(&representation)?)".len();
                        if c.fits_len(invoke_len) {
                            c.begin_line();
                            c.push("resolvers.resolve_reference(&ctx, ");
                            c.push(key_str);
                            c.push("::from_representation(&representation)?)");
                            c.end_line();
                        } else {
                            c.begin_line();
                            c.push("let key = ");
                            c.push(key_str);
                            c.push("::from_representation(&representation)?;");
                            c.end_line();
                            c.line("resolvers.resolve_reference(&ctx, key)");
                        }
                    }
                    c.close("})");
                }
            }
        }
        c.close("}");
        c.close("}");
    }

    #[allow(clippy::too_many_arguments)]
    fn register_method(
        &mut self,
        c: &mut Code,
        type_name: &str,
        trait_rust: &str,
        parent: Option<Sym>,
        m: &Method<'_>,
        sole: bool,
        last: bool,
    ) {
        if let Some(e) = m.kind.event() {
            self.register_call(c, type_name, trait_rust, parent, m, false, false);
            self.register_event(c, trait_rust, m, e, last);
        } else {
            self.register_call(c, type_name, trait_rust, parent, m, sole, last);
        }
    }

    /// `.subscription_event(field, ..)` or `.subscription_event_impl(field, ..)` for `m`'s event step.
    fn register_event(
        &self,
        c: &mut Code,
        trait_rust: &str,
        m: &Method<'_>,
        e: EventMethod<'_>,
        last: bool,
    ) {
        let from_value = self.rt(Rt::FromValue);
        let e_rust = self.s(e.rust);
        let arc = self.rt(Rt::Arc);
        if e.is_async {
            let m_ret = self.s(m.ret);
            let ctx_rt = self.rt(Rt::Ctx);
            let res_rt = self.rt(Rt::Result);
            let err_rt = self.rt(Rt::Error);
            let send = self.rt(Rt::Send);
            let sync = self.rt(Rt::Sync);
            let handler_trait = self.rt(Rt::AsyncFieldResolver);
            c.begin_line();
            c.push(".subscription_event_impl(");
            c.push_lit(m.field);
            c.push(", {");
            c.end_open();
            c.line_fmt(format_args!("struct __Handler<__R>({arc}<__R>);"));
            c.line_fmt(format_args!(
                "impl<__R: {trait_rust} + {send} + {sync} + 'static> {handler_trait} for __Handler<__R> {{"
            ));
            c.indent();
            c.line_fmt(format_args!("type Output = {m_ret};"));
            c.open_fmt(format_args!(
                "async fn resolve(&self, ctx: &{ctx_rt}<'_>) -> {res_rt}<{m_ret}, {err_rt}> {{"
            ));
            c.line_fmt(format_args!(
                "let event = <{} as {from_value}>::from_value(ctx.parent_value())?;",
                e.ty
            ));
            if let Some(args_sym) = m.args {
                c.line_fmt(format_args!(
                    "let args = {}::from_ctx(ctx)?;",
                    self.s(args_sym)
                ));
                c.line_fmt(format_args!("self.0.{e_rust}(ctx, event, args).await"));
            } else {
                c.line_fmt(format_args!("self.0.{e_rust}(ctx, event).await"));
            }
            c.close("}");
            c.close("}");
            if last {
                c.line("__Handler(resolvers)");
            } else {
                c.line_fmt(format_args!("__Handler({arc}::clone(&resolvers))"));
            }
            c.close("})");
            return;
        }
        let body = |c: &mut Code| {
            c.line_fmt(format_args!(
                "let event = <{} as {from_value}>::from_value(ctx.parent_value())?;",
                e.ty
            ));
            if let Some(args_sym) = m.args {
                c.line_fmt(format_args!(
                    "let args = {}::from_ctx(&ctx)?;",
                    self.s(args_sym)
                ));
                c.line_fmt(format_args!("resolvers.{e_rust}(&ctx, event, args)"));
            } else {
                c.line_fmt(format_args!("resolvers.{e_rust}(&ctx, event)"));
            }
        };
        if last {
            c.begin_line();
            c.push(".subscription_event(");
            c.push_lit(m.field);
            c.push(", move |ctx| {");
            c.end_open();
            body(c);
            c.close("})");
        } else {
            c.begin_line();
            c.push(".subscription_event(");
            c.push_lit(m.field);
            c.push(", {");
            c.end_open();
            c.begin_line();
            c.push("let resolvers = ");
            c.push(arc);
            c.push("::clone(&resolvers);");
            c.end_line();
            c.open("move |ctx| {");
            body(c);
            c.close("}");
            c.close("})");
        }
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn register_call(
        &mut self,
        c: &mut Code,
        type_name: &str,
        trait_rust: &str,
        parent: Option<Sym>,
        m: &Method<'_>,
        sole: bool,
        last: bool,
    ) {
        let m_rust = self.s(m.rust);
        let receiver = if sole { "builder." } else { "." };

        if m.is_async {
            self.register_async_call(c, type_name, trait_rust, parent, m, receiver, last);
            return;
        }

        let is_subscription = matches!(m.kind, MethodKind::Subscription { .. });
        let call = if is_subscription {
            "subscription"
        } else {
            "resolver"
        };

        // Build `head` into `scratch` and `inline_expr` into `scratch2`.
        self.scratch.clear();
        self.scratch.push_str(receiver);
        self.scratch.push_str(call);
        self.scratch.push('(');
        if is_subscription {
            let _ = write!(self.scratch, "{}, ", Lit(m.field));
        } else {
            let _ = write!(self.scratch, "{}, {}, ", Lit(type_name), Lit(m.field));
        }

        self.scratch2.clear();
        self.scratch2.push_str("resolvers.");
        self.scratch2.push_str(m_rust);
        self.scratch2.push_str("(&ctx");
        if let Some(rust_sym) = parent {
            self.scratch2.push_str(", ctx.parent::<");
            self.scratch2.push_str(self.s(rust_sym));
            self.scratch2.push_str(">()?");
        }
        if let Some(args_sym) = m.args {
            self.scratch2.push_str(", ");
            self.scratch2.push_str(self.s(args_sym));
            self.scratch2.push_str("::from_ctx(&ctx)?");
        }
        self.scratch2.push(')');

        let head_len = self.scratch.len();
        let inline_len = self.scratch2.len();
        let plan = self.plan;

        let emit_body = |c: &mut Code, inline_expr: &str| {
            if c.fits(inline_expr) {
                c.line(inline_expr);
            } else {
                if let Some(rust_sym) = parent {
                    c.begin_line();
                    c.push("let parent = ctx.parent::<");
                    c.push(plan.str(rust_sym));
                    c.push(">()?;");
                    c.end_line();
                }
                if let Some(args_sym) = m.args {
                    c.begin_line();
                    c.push("let args = ");
                    c.push(plan.str(args_sym));
                    c.push("::from_ctx(&ctx)?;");
                    c.end_line();
                }
                c.begin_line();
                c.push("resolvers.");
                c.push(m_rust);
                c.push("(&ctx");
                if parent.is_some() {
                    c.push(", parent");
                }
                if m.args.is_some() {
                    c.push(", args");
                }
                c.push_char(')');
                c.end_line();
            }
        };

        if last {
            if c.fits_len(head_len + "move |ctx| ".len() + inline_len + ")".len()) {
                c.begin_line();
                c.push(&self.scratch);
                c.push("move |ctx| ");
                c.push(&self.scratch2);
                c.push_char(')');
                c.end_line();
            } else {
                c.begin_line();
                c.push(&self.scratch);
                c.push("move |ctx| {");
                c.end_open();
                emit_body(c, &self.scratch2);
                c.close("})");
            }
        } else {
            let arc = self.rt(Rt::Arc);
            c.begin_line();
            c.push(&self.scratch);
            c.push_char('{');
            c.end_open();
            c.begin_line();
            c.push("let resolvers = ");
            c.push(arc);
            c.push("::clone(&resolvers);");
            c.end_line();
            if c.fits_len("move |ctx| ".len() + inline_len) {
                c.begin_line();
                c.push("move |ctx| ");
                c.push(&self.scratch2);
                c.end_line();
            } else {
                c.open("move |ctx| {");
                emit_body(c, &self.scratch2);
                c.close("}");
            }
            c.close("})");
        }
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn register_async_call(
        &mut self,
        c: &mut Code,
        type_name: &str,
        trait_rust: &str,
        parent: Option<Sym>,
        m: &Method<'_>,
        receiver: &str,
        last: bool,
    ) {
        let m_rust = self.s(m.rust);
        let m_ret = self.s(m.ret);
        let arc = self.rt(Rt::Arc);
        let ctx_rt = self.rt(Rt::Ctx);
        let res_rt = self.rt(Rt::Result);
        let err_rt = self.rt(Rt::Error);
        let send = self.rt(Rt::Send);
        let sync = self.rt(Rt::Sync);

        let is_stream = m.kind.is_stream();
        let (call, handler_trait) = match &m.kind {
            MethodKind::Subscription { .. } => {
                ("subscription_impl", self.rt(Rt::AsyncStreamResolver))
            }
            MethodKind::ListStream { .. } => ("list_stream_impl", self.rt(Rt::AsyncStreamResolver)),
            MethodKind::Plain => ("resolver_impl", self.rt(Rt::AsyncFieldResolver)),
        };

        c.begin_line();
        c.push(receiver);
        c.push(call);
        c.push_char('(');
        if !matches!(m.kind, MethodKind::Subscription { .. }) {
            c.push_lit(type_name);
            c.push(", ");
        }
        c.push_lit(m.field);
        c.push(", {");
        c.end_open();

        c.line_fmt(format_args!("struct __Handler<__R>({arc}<__R>);"));
        c.line_fmt(format_args!(
            "impl<__R: {trait_rust} + {send} + {sync} + 'static> {handler_trait} for __Handler<__R> {{"
        ));
        c.indent();
        if is_stream {
            let stream_rt = self.rt(Rt::Stream);
            let into_event = self.rt(Rt::IntoEvent);
            c.open("async fn resolve(");
            c.line("&self,");
            c.line_fmt(format_args!("ctx: &{ctx_rt}<'_>,"));
            c.dedent();
            c.open_fmt(format_args!(
                ") -> {res_rt}<impl {stream_rt}<Item: {into_event}> + {send} + use<__R>, {err_rt}> {{"
            ));
        } else {
            c.line_fmt(format_args!("type Output = {m_ret};"));
            c.open_fmt(format_args!(
                "async fn resolve(&self, ctx: &{ctx_rt}<'_>) -> {res_rt}<{m_ret}, {err_rt}> {{"
            ));
        }

        if let Some(rust_sym) = parent {
            c.begin_line();
            c.push("let parent = ctx.parent::<");
            c.push(self.s(rust_sym));
            c.push(">()?;");
            c.end_line();
        }
        if let Some(args_sym) = m.args {
            c.begin_line();
            c.push("let args = ");
            c.push(self.s(args_sym));
            c.push("::from_ctx(ctx)?;");
            c.end_line();
        }
        c.begin_line();
        c.push("self.0.");
        c.push(m_rust);
        c.push("(ctx");
        if parent.is_some() {
            c.push(", parent");
        }
        if m.args.is_some() {
            c.push(", args");
        }
        c.push(").await");
        c.end_line();

        c.close("}");
        c.close("}");
        if last {
            c.line("__Handler(resolvers)");
        } else {
            c.line_fmt(format_args!("__Handler({arc}::clone(&resolvers))"));
        }
        c.close("})");
    }

    fn register(&self, c: &mut Code) {
        let (builder, arc) = (self.rt(Rt::ServerBuilder), self.rt(Rt::Arc));
        c.blank();
        c.line(
            "/// Everything as one [`Registration`]: the schema ([`register_schema`]) and every resolver of `resolvers`.",
        );
        c.line("///");
        c.line("/// ```text");
        c.line(
            "/// let server = Server::builder().register(schema::register(MyResolvers)).build()?;",
        );
        c.line("/// ```");
        c.begin_line();
        c.push("pub fn register<R: Resolvers>(resolvers: R) -> impl ");
        c.push(self.rt(Rt::Registration));
        c.push(" {");
        c.end_open();
        c.begin_line();
        c.push("move |builder: ");
        c.push(builder);
        c.push("| {");
        c.end_open();
        if self.plan.traits.is_empty() {
            c.line("let _ = &resolvers;");
            c.line("register_schema(builder)");
        } else {
            c.begin_line();
            c.push("let resolvers = ");
            c.push(arc);
            c.push("::new(resolvers);");
            c.end_line();
            c.line("register_schema(builder)");
            c.indent();
            let n = self.plan.traits.len();
            for (i, t) in self.plan.traits.iter().enumerate() {
                c.begin_line();
                c.push(".register(");
                c.push(self.s(t.register_fn));
                if i + 1 == n {
                    c.push("(resolvers))");
                } else {
                    c.push_char('(');
                    c.push(arc);
                    c.push("::clone(&resolvers)))");
                }
                c.end_line();
            }
            c.dedent();
        }
        c.close("}");
        c.close("}");
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    fn helpers(&self, c: &mut Code) {
        let object = || {
            format!(
                "&{}<{}, {}>",
                self.rt(Rt::OrderedMap),
                self.rt(Rt::String),
                self.rt(Rt::Value)
            )
        };
        let any_value_default = self.plan.inputs.iter().any(|s| {
            matches!(s.kind, StructKind::Input)
                && self
                    .plan
                    .fields(s.fields)
                    .iter()
                    .any(|f| matches!(f.default, Some(DefaultExpr::Value(_))))
        });
        if any_value_default {
            let (value, error, object) = (self.rt(Rt::Value), self.rt(Rt::Error), object());
            c.blank();
            c.line("/// Input field `field`, or `default` when it is absent.");
            c.list(
                &format!("fn input_field_or_default<T: {}>(", self.rt(Rt::FromValue)),
                &[
                    format!("object: {object}"),
                    "type_name: &str".into(),
                    "field: &str".into(),
                    format!("default: fn() -> {value}"),
                ],
                &format!(") -> {}<T, {error}> {{", self.rt(Rt::Result)),
            );
            c.open("match object.get(field) {");
            c.open("Some(v) => T::from_value(v).map_err(|e| {");
            c.line_fmt(format_args!(
                "{error}::new(format!(\"{{type_name}}.{{field}}: {{e}}\")).with_code({}::BAD_USER_INPUT)",
                self.rt(Rt::Codes)
            ));
            c.close("}),");
            c.line("None => T::from_value(&default()),");
            c.close("}");
            c.close("}");
        }
        if !self.plan.abstracts.is_empty() {
            let (value, error) = (self.rt(Rt::Value), self.rt(Rt::Error));
            c.blank();
            c.line(
                "/// An object value with `__typename` set (how the executor resolves an interface or union to its concrete type).",
            );
            c.open_fmt(format_args!(
                "fn with_typename(value: {value}, typename: &str) -> {value} {{"
            ));
            c.open("match value {");
            c.open_fmt(format_args!("{value}::Object(mut object) => {{"));
            c.line_fmt(format_args!(
                "object.insert(\"__typename\".to_owned(), {value}::from(typename));"
            ));
            c.line_fmt(format_args!("{value}::Object(object)"));
            c.close("}");
            c.line("other => other,");
            c.close("}");
            c.close("}");
            c.blank();
            c.line(
                "/// The error for an interface or union value whose `__typename` is not a member.",
            );
            c.line("#[cold]");
            c.open_fmt(format_args!(
                "fn unknown_abstract_type(type_name: &str, found: {}<&str>) -> {error} {{",
                self.rt(Rt::Option)
            ));
            c.line_fmt(format_args!(
                "{error}::internal_message(format!(\"{{found:?}} is not a type of {{type_name}}\"))"
            ));
            c.close("}");
        }
        if !self.plan.keys.is_empty() {
            self.key_helpers(c, &object());
        }
        if self
            .plan
            .inputs
            .iter()
            .any(|s| matches!(s.kind, StructKind::OneOfInput))
        {
            let error = self.rt(Rt::Error);
            c.blank();
            c.line("/// The error for a `@oneOf` input object without exactly one field set.");
            c.open_fmt(format_args!(
                "fn one_of_error(type_name: &str) -> {error} {{"
            ));
            c.line_fmt(format_args!(
                "{error}::new(format!(\"exactly one field of {{type_name}} must be set\"))"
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

    /// `key_field` and `missing_key`, for reading entity keys.
    fn key_helpers(&self, c: &mut Code, object: &str) {
        let error = self.rt(Rt::Error);
        c.blank();
        c.line("/// Key field `field`: present (even when nullable) and of the right type.");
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

fn push_type_ref(c: &mut Code, ty: &TypeRef, arena: &StrArena) {
    match ty {
        TypeRef::Named(n) => c.push(arena.get(*n)),
        TypeRef::NonNullNamed(n) => {
            c.push(arena.get(*n));
            c.push_char('!');
        }
        TypeRef::ListNamed(n) => {
            c.push_char('[');
            c.push(arena.get(*n));
            c.push_char(']');
        }
        TypeRef::ListNonNullNamed(n) => {
            c.push_char('[');
            c.push(arena.get(*n));
            c.push("!]");
        }
        TypeRef::NonNullListNamed(n) => {
            c.push_char('[');
            c.push(arena.get(*n));
            c.push("]!");
        }
        TypeRef::NonNullListNonNullNamed(n) => {
            c.push_char('[');
            c.push(arena.get(*n));
            c.push("!]!");
        }
        TypeRef::List(inner) => {
            c.push_char('[');
            push_type_ref(c, inner, arena);
            c.push_char(']');
        }
        TypeRef::NonNullList(inner) => {
            c.push_char('[');
            push_type_ref(c, inner, arena);
            c.push("]!");
        }
    }
}

/// A `use` line, its list wrapped (rustfmt's mixed layout) when too long.
fn use_line(c: &mut Code, line: &str) {
    if c.fits(line) {
        c.line(line);
        return;
    }
    let Some((head, rest)) = line.split_once('{') else {
        c.line(line);
        return;
    };
    let items = rest.trim_end_matches("};");
    c.open_fmt(format_args!("{head}{{"));
    let mut current = String::new();
    for item in items.split(", ") {
        let piece_len = item.len() + 1;
        if !current.is_empty() && !c.fits_len(current.len() + 1 + piece_len) {
            c.line(&current);
            current.clear();
        }
        if !current.is_empty() {
            current.push(' ');
        }
        current.push_str(item);
        current.push(',');
    }
    if !current.is_empty() {
        c.line(&current);
    }
    c.close("};");
}
