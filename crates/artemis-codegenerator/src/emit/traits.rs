//! Emission of resolver traits, method signatures, and the umbrella
//! `Resolvers` trait.

use crate::arena::{StrArena, Sym};
use crate::model::TypeRef;
use crate::paths::Rt;
use crate::plan::{EventMethod, Method, MethodKind, TraitItem, TraitKind};
use crate::writer::Code;

use super::{AsyncMode, Emitter};

impl Emitter<'_> {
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

    fn prepare_method_return_ty(&mut self, m: &Method<'_>) {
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
    }

    fn method_signature(&mut self, c: &mut Code, m: &Method<'_>, parent: Option<Sym>) {
        self.prepare_method_return_ty(m);
        let ctx_rt = self.rt(Rt::Ctx);
        let m_rust = self.s(m.rust);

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

    pub(super) fn resolvers(&mut self, c: &mut Code) {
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
            } => self.trait_fields_body(c, t.type_name, *parent, self.plan.methods(*methods)),
            TraitKind::Entity {
                key,
                ret,
                is_async,
                representation,
            } => self.trait_entity_body(c, *key, *ret, *is_async, *representation),
        }
        c.close("}");
    }

    fn trait_fields_body(
        &mut self,
        c: &mut Code,
        type_name: &str,
        parent: Option<Sym>,
        methods: &[Method<'_>],
    ) {
        for (i, m) in methods.iter().enumerate() {
            if i > 0 {
                c.line("");
            }
            self.emit_method_doc(c, type_name, m);
            Self::deprecated(c, m.deprecated);
            self.method_signature(c, m, parent);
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

    fn trait_entity_body(
        &mut self,
        c: &mut Code,
        key: Sym,
        ret: Sym,
        is_async: bool,
        representation: bool,
    ) {
        c.line("/// Resolve the entity with this key.");
        let entity_ctx = self.rt(Rt::EntityCtx);
        let key_str = self.s(key);
        let ret_str = self.s(ret);
        let repr_rt = if representation {
            Some(self.rt(Rt::Representation))
        } else {
            None
        };
        let mode = if is_async {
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

        self.umbrella_trait(c, send, sync, bounds_len);
        self.umbrella_blanket_impl(c, send, sync, bounds_len);
    }

    fn umbrella_trait(&self, c: &mut Code, send: &str, sync: &str, bounds_len: usize) {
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
    }

    fn umbrella_blanket_impl(&self, c: &mut Code, send: &str, sync: &str, bounds_len: usize) {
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
