//! Emission of schema and resolver registration functions and runtime helpers.

use std::fmt::Write as _;

use crate::arena::Sym;
use crate::paths::Rt;
use crate::plan::{EventMethod, Method, MethodKind, SdlEmbed, TraitItem, TraitKind};
use crate::writer::{Code, Lit, is_plain_ascii_lit, lit_len, raw_hashes};

use super::Emitter;

#[derive(Clone, Copy)]
struct MethodTarget<'a> {
    type_name: &'a str,
    trait_rust: &'a str,
    parent: Option<Sym>,
}

impl Emitter<'_> {
    pub(super) fn register_schema(&self, c: &mut Code) {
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

    fn emit_register_trait_header(&self, c: &mut Code, t: &TraitItem<'_>, t_rust: &str) {
        let (builder, arc, registration) = (
            self.rt(Rt::ServerBuilder),
            self.rt(Rt::Arc),
            self.rt(Rt::Registration),
        );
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
    }

    pub(super) fn register_trait(&mut self, c: &mut Code, t: &TraitItem<'_>) {
        let t_rust = self.s(t.rust);
        self.emit_register_trait_header(c, t, t_rust);
        match &t.kind {
            TraitKind::Fields {
                parent, methods, ..
            } => {
                let target = MethodTarget {
                    type_name: t.type_name,
                    trait_rust: t_rust,
                    parent: *parent,
                };
                let methods = self.plan.methods(*methods);
                if methods.len() == 1 && methods[0].kind.event().is_none() {
                    self.register_method(c, target, &methods[0], true, true);
                } else {
                    c.line("builder");
                    c.indent();
                    for (i, m) in methods.iter().enumerate() {
                        let last = i + 1 == methods.len();
                        self.register_method(c, target, m, false, last);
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
                self.register_entity_trait(
                    c,
                    t.type_name,
                    t_rust,
                    *key,
                    *ret,
                    *is_async,
                    *representation,
                );
            }
        }
        c.close("}");
        c.close("}");
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn register_entity_trait(
        &self,
        c: &mut Code,
        type_name: &str,
        t_rust: &str,
        key: Sym,
        ret: Sym,
        is_async: bool,
        representation: bool,
    ) {
        let key_str = self.s(key);
        if is_async {
            let arc = self.rt(Rt::Arc);
            let ret_str = self.s(ret);
            let entity_ctx = self.rt(Rt::EntityCtx);
            let repr_rt = self.rt(Rt::Representation);
            let res_rt = self.rt(Rt::Result);
            let err_rt = self.rt(Rt::Error);
            let fut_rt = self.rt(Rt::Future);
            let send = self.rt(Rt::Send);
            let sync = self.rt(Rt::Sync);
            let cg = self.rt(Rt::Codegen);
            let handler_trait = self.rt(Rt::AsyncEntityResolver);
            c.begin_line();
            c.push("builder.entity_impl(");
            c.push_lit(type_name);
            c.push(", {");
            c.end_open();
            c.begin_line();
            c.push("struct __Handler<__R>(");
            c.push(arc);
            c.push("<__R>);");
            c.end_line();
            c.begin_line();
            c.push("impl<__R: ");
            c.push(t_rust);
            c.push(" + ");
            c.push(send);
            c.push(" + ");
            c.push(sync);
            c.push(" + 'static> ");
            c.push(handler_trait);
            c.push(" for __Handler<__R> {");
            c.end_open();
            c.begin_line();
            c.push("type Output = ");
            c.push(ret_str);
            c.push_char(';');
            c.end_line();
            c.open("fn resolve(");
            c.line("&self,");
            c.begin_line();
            c.push("ctx: &");
            c.push(entity_ctx);
            c.push("<'_>,");
            c.end_line();
            c.begin_line();
            c.push("representation: ");
            c.push(repr_rt);
            c.push_char(',');
            c.end_line();
            c.dedent();
            c.begin_line();
            c.push(") -> impl ");
            c.push(fut_rt);
            c.push("<Output = ");
            c.push(res_rt);
            c.push_char('<');
            c.push(ret_str);
            c.push(", ");
            c.push(err_rt);
            c.push(">> + ");
            c.push(send);
            c.push(" {");
            c.end_open();
            if representation {
                c.begin_line();
                c.push("let key = ");
                c.push(key_str);
                c.push("::from_representation(&representation);");
                c.end_line();
                c.begin_line();
                c.push(cg);
                c.push("::ready_or_fut(key.map(|key| self.0.resolve_reference(ctx, key, representation)))");
                c.end_line();
            } else {
                c.begin_line();
                c.push(cg);
                c.push("::ready_or_fut(");
                c.push(key_str);
                c.push("::from_representation_owned(representation).map(|key| self.0.resolve_reference(ctx, key)))");
                c.end_line();
            }
            c.close("}");
            c.close("}");
            c.line("__Handler(resolvers)");
            c.close("})");
        } else {
            c.begin_line();
            c.push("builder.entity(");
            c.push_lit(type_name);
            c.push(", move |ctx, representation| {");
            c.end_open();
            if representation {
                c.begin_line();
                c.push("let key = ");
                c.push(key_str);
                c.push("::from_representation(&representation)?;");
                c.end_line();
                c.line("resolvers.resolve_reference(&ctx, key, representation)");
            } else {
                let invoke_len = "resolvers.resolve_reference(&ctx, ".len()
                    + key_str.len()
                    + "::from_representation_owned(representation)?)".len();
                if c.fits_len(invoke_len) {
                    c.begin_line();
                    c.push("resolvers.resolve_reference(&ctx, ");
                    c.push(key_str);
                    c.push("::from_representation_owned(representation)?)");
                    c.end_line();
                } else {
                    c.begin_line();
                    c.push("let key = ");
                    c.push(key_str);
                    c.push("::from_representation_owned(representation)?;");
                    c.end_line();
                    c.line("resolvers.resolve_reference(&ctx, key)");
                }
            }
            c.close("})");
        }
    }

    fn register_method(
        &mut self,
        c: &mut Code,
        target: MethodTarget<'_>,
        m: &Method<'_>,
        sole: bool,
        last: bool,
    ) {
        if let Some(e) = m.kind.event() {
            self.register_call(c, target, m, false, false);
            self.register_event(c, target.trait_rust, m, e, last);
        } else {
            self.register_call(c, target, m, sole, last);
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
            let fut_rt = self.rt(Rt::Future);
            let send = self.rt(Rt::Send);
            let sync = self.rt(Rt::Sync);
            let cg = self.rt(Rt::Codegen);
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
                "fn resolve(&self, ctx: &{ctx_rt}<'_>) -> impl {fut_rt}<Output = {res_rt}<{m_ret}, {err_rt}>> + {send} {{"
            ));
            if let Some(args_sym) = m.args {
                c.line_fmt(format_args!(
                    "{cg}::ready_or_fut(<{} as {from_value}>::from_value(ctx.parent_value()).and_then(|event| Ok(self.0.{e_rust}(ctx, event, {}::from_ctx(ctx)?))))",
                    e.ty,
                    self.s(args_sym)
                ));
            } else {
                c.line_fmt(format_args!(
                    "{cg}::ready_or_fut(<{} as {from_value}>::from_value(ctx.parent_value()).map(|event| self.0.{e_rust}(ctx, event)))",
                    e.ty
                ));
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

    fn register_call(
        &mut self,
        c: &mut Code,
        target: MethodTarget<'_>,
        m: &Method<'_>,
        sole: bool,
        last: bool,
    ) {
        let receiver = if sole { "builder." } else { "." };

        if m.is_async {
            self.register_async_call(c, target, m, receiver, last);
            return;
        }

        let m_rust = self.s(m.rust);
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
            push_lit_to_string(&mut self.scratch, m.field);
            self.scratch.push_str(", ");
        } else {
            push_lit_to_string(&mut self.scratch, target.type_name);
            self.scratch.push_str(", ");
            push_lit_to_string(&mut self.scratch, m.field);
            self.scratch.push_str(", ");
        }

        self.scratch2.clear();
        self.scratch2.push_str("resolvers.");
        self.scratch2.push_str(m_rust);
        self.scratch2.push_str("(&ctx");
        if let Some(rust_sym) = target.parent {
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

        self.emit_sync_register_call(c, target.parent, m, m_rust, last);
    }

    fn emit_sync_register_call(
        &self,
        c: &mut Code,
        parent: Option<Sym>,
        m: &Method<'_>,
        m_rust: &str,
        last: bool,
    ) {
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

    #[allow(clippy::too_many_lines)]
    fn register_async_call(
        &self,
        c: &mut Code,
        target: MethodTarget<'_>,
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
        let fut_rt = self.rt(Rt::Future);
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
            c.push_lit(target.type_name);
            c.push(", ");
        }
        c.push_lit(m.field);
        c.push(", {");
        c.end_open();

        c.begin_line();
        c.push("struct __Handler<__R>(");
        c.push(arc);
        c.push("<__R>);");
        c.end_line();
        c.begin_line();
        c.push("impl<__R: ");
        c.push(target.trait_rust);
        c.push(" + ");
        c.push(send);
        c.push(" + ");
        c.push(sync);
        c.push(" + 'static> ");
        c.push(handler_trait);
        c.push(" for __Handler<__R> {");
        c.end_open();
        if is_stream {
            let stream_rt = self.rt(Rt::Stream);
            let into_event = self.rt(Rt::IntoEvent);
            c.open("fn resolve(");
            c.line("&self,");
            c.begin_line();
            c.push("ctx: &");
            c.push(ctx_rt);
            c.push("<'_>,");
            c.end_line();
            c.dedent();
            c.begin_line();
            c.push(") -> impl ");
            c.push(fut_rt);
            c.push("<Output = ");
            c.push(res_rt);
            c.push("<impl ");
            c.push(stream_rt);
            c.push("<Item: ");
            c.push(into_event);
            c.push("> + ");
            c.push(send);
            c.push(" + use<__R>, ");
            c.push(err_rt);
            c.push(">> + ");
            c.push(send);
            c.push(" {");
            c.end_open();
        } else {
            c.begin_line();
            c.push("type Output = ");
            c.push(m_ret);
            c.push_char(';');
            c.end_line();
            c.begin_line();
            c.push("fn resolve(&self, ctx: &");
            c.push(ctx_rt);
            c.push("<'_>) -> impl ");
            c.push(fut_rt);
            c.push("<Output = ");
            c.push(res_rt);
            c.push_char('<');
            c.push(m_ret);
            c.push(", ");
            c.push(err_rt);
            c.push(">> + ");
            c.push(send);
            c.push(" {");
            c.end_open();
        }

        match (target.parent, m.args) {
            (None, None) => {
                c.begin_line();
                c.push("self.0.");
                c.push(m_rust);
                c.push("(ctx)");
                c.end_line();
            }
            (Some(rust_sym), None) => {
                let cg = self.rt(Rt::Codegen);
                c.begin_line();
                c.push(cg);
                c.push("::ready_or_fut(ctx.parent::<");
                c.push(self.s(rust_sym));
                c.push(">().map(|parent| self.0.");
                c.push(m_rust);
                c.push("(ctx, parent)))");
                c.end_line();
            }
            (None, Some(args_sym)) => {
                let cg = self.rt(Rt::Codegen);
                c.begin_line();
                c.push(cg);
                c.push("::ready_or_fut(");
                c.push(self.s(args_sym));
                c.push("::from_ctx(ctx).map(|args| self.0.");
                c.push(m_rust);
                c.push("(ctx, args)))");
                c.end_line();
            }
            (Some(rust_sym), Some(args_sym)) => {
                let cg = self.rt(Rt::Codegen);
                c.begin_line();
                c.push(cg);
                c.push("::ready_or_fut(ctx.parent::<");
                c.push(self.s(rust_sym));
                c.push(">().and_then(|parent| Ok(self.0.");
                c.push(m_rust);
                c.push("(ctx, parent, ");
                c.push(self.s(args_sym));
                c.push("::from_ctx(ctx)?))))");
                c.end_line();
            }
        }

        c.close("}");
        c.close("}");
        if last {
            c.line("__Handler(resolvers)");
        } else {
            c.begin_line();
            c.push("__Handler(");
            c.push(arc);
            c.push("::clone(&resolvers))");
            c.end_line();
        }
        c.close("})");
    }

    pub(super) fn register(&self, c: &mut Code) {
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
}

#[inline]
fn push_lit_to_string(out: &mut String, s: &str) {
    if is_plain_ascii_lit(s) {
        out.push('"');
        out.push_str(s);
        out.push('"');
    } else {
        let _ = write!(out, "{}", Lit(s));
    }
}
