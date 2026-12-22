//! Rust source for a [`Plan`]: formatted text, written directly.

mod keys;
mod register;
mod traits;
mod types;

use crate::arena::Sym;
use crate::config::Layout;
use crate::paths::{Paths, Rt};
use crate::plan::{DefaultExpr, FieldItem, KeyShape, Plan, SdlEmbed, StructKind, TraitKind};
use crate::writer::Code;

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
    let enum_bytes: usize = plan.enums.len() * 960 + plan.all_enum_values.len() * 125;
    let input_bytes: usize = plan
        .inputs
        .iter()
        .map(|s| 580 + s.fields.len() * 250 + if s.boxed { 240 } else { 0 })
        .sum();
    let object_bytes: usize = plan
        .objects
        .iter()
        .map(|s| {
            1650 + s.fields.len() * 310
                + if s.takeable {
                    260 + s.fields.len() * 55
                } else {
                    0
                }
                + if s.boxed { 240 } else { 0 }
        })
        .sum();
    let abstract_bytes: usize = plan
        .abstracts
        .iter()
        .map(|a| 850 + a.members.len() * 320 + if a.boxed { 240 } else { 0 })
        .sum();
    let key_bytes: usize = plan
        .keys
        .iter()
        .map(|k| {
            let n = match &k.shape {
                KeyShape::Struct(r) => r.len(),
                KeyShape::Enum(v) => v.iter().map(|(_, _, r)| r.len() + 2).sum(),
            };
            1150 + n * 220
        })
        .sum();
    let args_bytes: usize = plan.args.iter().map(|a| 520 + a.fields.len() * 150).sum();
    let trait_bytes: usize = plan
        .traits
        .iter()
        .map(|t| match &t.kind {
            TraitKind::Fields { methods, .. } => {
                let method_bytes: usize = plan
                    .methods(*methods)
                    .iter()
                    .map(|m| if m.is_async { 720 } else { 380 })
                    .sum();
                650 + method_bytes
            }
            TraitKind::Entity { is_async, .. } => {
                if *is_async {
                    1400
                } else {
                    1000
                }
            }
        })
        .sum();
    let raw = plan.scalars.len() * 140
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
    // Add ~10% headroom for schema doc comments and formatting so `Code::out`
    // avoids a 2x reallocation and full-buffer copy on large schemas.
    (raw + raw / 10).max(24 * 1024)
}

/// Pre-mark every [`Rt`] item that [`Emitter::body`] will emit so the header
/// (`use` lines) and body can be written directly into a single `Code` buffer
/// in one pass without a second allocation or multi-megabyte `insert_str` shift.
fn premark_paths(plan: &Plan<'_>) {
    let p = &plan.paths;
    // Always emitted by `resolvers`: `umbrella`, `register_schema`, `register`.
    p.mark(Rt::Send);
    p.mark(Rt::Sync);
    p.mark(Rt::ServerBuilder);
    p.mark(Rt::Registration);

    premark_type_paths(plan);
    premark_key_and_arg_paths(plan);
    premark_trait_paths(plan);
}

fn premark_type_paths(plan: &Plan<'_>) {
    let p = &plan.paths;
    if !plan.enums.is_empty() {
        for rt in [
            Rt::Value,
            Rt::Error,
            Rt::FromValue,
            Rt::Result,
            Rt::EnumValue,
            Rt::UnknownEnumValue,
            Rt::IntoValue,
            Rt::AsFieldValue,
            Rt::ObjectField,
            Rt::TakeFieldValue,
            Rt::Codegen,
        ] {
            p.mark(rt);
        }
    }
    premark_input_paths(plan);
    premark_object_and_abstract_paths(plan);
}

fn premark_input_paths(plan: &Plan<'_>) {
    let p = &plan.paths;
    let (mut any_value_default, mut any_one_of) = (false, false);
    for s in &plan.inputs {
        for rt in [
            Rt::Value,
            Rt::IntoValue,
            Rt::FromValue,
            Rt::Result,
            Rt::Error,
            Rt::InputObject,
        ] {
            p.mark(rt);
        }
        let fields = plan.fields(s.fields);
        match s.kind {
            StructKind::OneOfInput => {
                any_one_of = true;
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
    if any_value_default {
        p.mark(Rt::Codegen);
    }
    if any_one_of {
        p.mark(Rt::Codegen);
    }
}

fn premark_object_and_abstract_paths(plan: &Plan<'_>) {
    let p = &plan.paths;
    let has_clone = plan.derives.iter().any(|d| d == "Clone");
    for s in &plan.objects {
        for rt in [
            Rt::Value,
            Rt::IntoValue,
            Rt::FromValue,
            Rt::Result,
            Rt::Error,
            Rt::TypedObject,
            Rt::ObjectField,
            Rt::AsFieldValue,
            Rt::OrderedMap,
            Rt::String,
            Rt::Option,
            Rt::Arc,
            Rt::Any,
            Rt::InputObject,
        ] {
            p.mark(rt);
        }
        let fields = plan.fields(s.fields);
        if !fields.is_empty() {
            p.mark(if has_clone {
                Rt::InputField
            } else {
                Rt::ObjectFieldHelper
            });
        }
        if has_clone || fields.iter().any(|f| !f.extra_doc) {
            p.mark(Rt::Codegen);
        }
        if s.takeable {
            p.mark(Rt::TakeFieldValue);
        }
        if s.boxed {
            p.mark(Rt::Box);
        }
    }

    if !plan.abstracts.is_empty() {
        for rt in [
            Rt::Value,
            Rt::IntoValue,
            Rt::FromValue,
            Rt::Result,
            Rt::Error,
            Rt::InputObject,
            Rt::AsFieldValue,
            Rt::ObjectField,
            Rt::Codegen,
        ] {
            p.mark(rt);
        }
        if plan.abstracts.iter().any(|a| a.boxed) {
            p.mark(Rt::Box);
        }
    }
}

fn premark_key_and_arg_paths(plan: &Plan<'_>) {
    let p = &plan.paths;
    if !plan.keys.is_empty() {
        for rt in [Rt::Error, Rt::Result, Rt::Codegen] {
            p.mark(rt);
        }
        for k in &plan.keys {
            if k.top_level {
                p.mark(Rt::Representation);
            } else if matches!(k.shape, KeyShape::Struct(_)) {
                p.mark(Rt::FromValue);
                p.mark(Rt::Value);
                p.mark(Rt::InputObject);
            }
        }
    }

    if !plan.args.is_empty() {
        p.mark(Rt::Ctx);
        p.mark(Rt::Result);
        p.mark(Rt::Error);
    }
}

fn premark_trait_paths(plan: &Plan<'_>) {
    let p = &plan.paths;
    if plan.traits.is_empty() {
        return;
    }
    p.mark(Rt::Arc);
    for t in &plan.traits {
        match &t.kind {
            TraitKind::Fields {
                parent, methods, ..
            } => {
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
                        if parent.is_some() || m.args.is_some() {
                            p.mark(Rt::Codegen);
                        }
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
                            p.mark(Rt::Codegen);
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
                    p.mark(Rt::Codegen);
                }
            }
        }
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

fn format_key_hashable_derive_line(derives: &[String]) -> Option<String> {
    if derives.is_empty() {
        return None;
    }
    let mut list: Vec<&str> = derives.iter().map(String::as_str).collect();
    if list.contains(&"PartialEq") {
        for d in ["Eq", "Hash"] {
            if !list.contains(&d) {
                list.push(d);
            }
        }
    }
    format_derive_line(&list)
}

struct Emitter<'a> {
    plan: &'a Plan<'a>,
    p: &'a Paths,
    derive_line: Option<String>,
    enum_derive_line: Option<String>,
    key_hashable_derive_line: Option<String>,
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
            key_hashable_derive_line: format_key_hashable_derive_line(plan.derives),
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
