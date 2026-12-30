//! Typed planning phase: Rust type rendering, per-kind item planning, entity
//! key planning, and post-build option checks (`TypedPhase`).

use std::fmt::Write as _;

use artemis_parser::{self as ast, OperationType};

use crate::arena::{IdxRange, Sym};
use crate::classify::FieldRole;
use crate::error::Diagnostic;
use crate::hash::FxHashSet;
use crate::model::{self, Kind, Pos, TypeDef, TypeRef};
use crate::naming::{LocalNamer, escape_field_ident_in_place, push_snake_case};
use crate::paths::{Paths, Rt};

use super::{
    AbstractItem, ArgsItem, Aux, AuxNames, DefaultExpr, EnumItem, EnumValueItem, EventMethod,
    FieldItem, FieldValueKind, KeyDoc, KeyItem, KeyShape, Method, MethodKind, Plan, PlanItems,
    Planner, ScalarItem, SdlEmbed, StructItem, StructKind, TraitItem, TraitKind, TypedPhase,
    did_you_mean,
};

struct EntityPlanSpec<'a, 'b> {
    t: &'a TypeDef,
    key: Sym,
    trait_name: Sym,
    func: Sym,
    parsed_keys: &'b [Option<ast::SelectionSet>],
    nested_keys: &'b [Sym],
}

struct KeyWalkCtx<'a> {
    nested_keys: &'a [Sym],
    nested_cursor: usize,
    pos: Pos,
}

impl<'a> Planner<'a, TypedPhase> {
    #[inline]
    pub(super) fn paths(&self) -> &Paths {
        &self.phase.paths
    }

    /// The Rust type of named type `name`.
    fn base(&self, name: &str) -> &str {
        if let Some(scalar) = self.config.scalars.get(name)
            && self.model.get(name).is_some_and(|t| t.builtin)
        {
            return scalar.rust_type.as_str();
        }
        match name {
            "Int" => "i32",
            "Float" => "f64",
            "Boolean" => "bool",
            "String" | "ID" => self.paths().get(Rt::String),
            _ => self.arena.get(self.names[name]),
        }
    }

    fn write_ty_inner(
        &self,
        ty: &TypeRef,
        boxed: bool,
        force_non_null: bool,
        override_base: Option<&str>,
        out: &mut String,
    ) {
        let non_null = force_non_null || ty.is_non_null();
        if !non_null {
            out.push_str(self.paths().get(Rt::Option));
            out.push('<');
        }
        match ty {
            TypeRef::Named(n) | TypeRef::NonNullNamed(n) => {
                let base = override_base.unwrap_or_else(|| self.base(self.model.str(*n)));
                if boxed {
                    out.push_str(self.paths().get(Rt::Box));
                    out.push('<');
                    out.push_str(base);
                    out.push('>');
                } else {
                    out.push_str(base);
                }
            }
            TypeRef::ListNamed(n) | TypeRef::NonNullListNamed(n) => {
                out.push_str(self.paths().get(Rt::Vec));
                out.push('<');
                out.push_str(self.paths().get(Rt::Option));
                out.push('<');
                out.push_str(override_base.unwrap_or_else(|| self.base(self.model.str(*n))));
                out.push_str(">>");
            }
            TypeRef::ListNonNullNamed(n) | TypeRef::NonNullListNonNullNamed(n) => {
                out.push_str(self.paths().get(Rt::Vec));
                out.push('<');
                out.push_str(override_base.unwrap_or_else(|| self.base(self.model.str(*n))));
                out.push('>');
            }
            TypeRef::List(inner) | TypeRef::NonNullList(inner) => {
                out.push_str(self.paths().get(Rt::Vec));
                out.push('<');
                self.write_ty_inner(inner, false, false, override_base, out);
                out.push('>');
            }
        }
        if !non_null {
            out.push('>');
        }
    }

    pub(super) fn has_field_type_override(&mut self, type_name: &str, field: &str) -> bool {
        if self.config.field_types.is_empty() {
            return false;
        }
        self.coord_buf.clear();
        self.coord_buf.push_str(type_name);
        self.coord_buf.push('.');
        self.coord_buf.push_str(field);
        self.config
            .field_types
            .contains_key(self.coord_buf.as_str())
    }

    fn field_type_override(&mut self, type_name: &str, field: &str) -> Option<&'a str> {
        if self.config.field_types.is_empty() {
            return None;
        }
        self.coord_buf.clear();
        self.coord_buf.push_str(type_name);
        self.coord_buf.push('.');
        self.coord_buf.push_str(field);
        let target = self
            .config
            .field_types
            .get(self.coord_buf.as_str())
            .map(String::as_str);
        if target.is_some() {
            self.phase.used_field_types.insert(self.coord_buf.clone());
        }
        target
    }

    fn arg_type_override(&mut self, type_name: &str, field: &str, arg: &str) -> Option<&'a str> {
        if self.config.arg_types.is_empty() {
            return None;
        }
        self.coord_buf.clear();
        self.coord_buf.push_str(type_name);
        self.coord_buf.push('.');
        self.coord_buf.push_str(field);
        self.config
            .arg_types
            .get(self.coord_buf.as_str())
            .and_then(|args| args.get(arg))
            .map(String::as_str)
    }

    fn ty_with_override(
        &mut self,
        ty: &TypeRef,
        boxed: bool,
        force_non_null: bool,
        override_base: Option<&str>,
    ) -> Sym {
        let mut buf = std::mem::take(&mut self.scratch);
        buf.clear();
        self.write_ty_inner(ty, boxed, force_non_null, override_base, &mut buf);
        let out = self.arena.push(&buf);
        self.scratch = buf;
        out
    }

    fn ty_override(&mut self, ty: &TypeRef, base: &str) -> Sym {
        self.ty_with_override(ty, false, false, Some(base))
    }

    /// Classify how an object struct field converts in `TypedObject::field`
    /// and `TypedObject::take_field`.
    fn field_value_kind(&self, ty: &TypeRef, override_base: Option<&str>) -> FieldValueKind {
        let base_name = ty.base(&self.model.arena);
        let (inner_as, inner_take) = if let Some(rust_type) = override_base {
            let builtin = is_builtin_field_value_rust_type(rust_type);
            (builtin, builtin)
        } else if let Some(mapped) = self.config.mapped_types.get(base_name) {
            let builtin = is_builtin_field_value_rust_type(mapped);
            (builtin, builtin)
        } else if let Some(scalar) = self.config.scalars.get(base_name) {
            let builtin = is_builtin_field_value_rust_type(&scalar.rust_type);
            (builtin, builtin)
        } else if matches!(base_name, "Int" | "Float" | "String" | "Boolean" | "ID") {
            (true, true)
        } else {
            match self.model.get(base_name).map(|t| t.kind) {
                Some(Kind::Enum) => (true, true),
                Some(Kind::Object | Kind::Interface | Kind::Union) => (true, false),
                _ => (false, false),
            }
        };
        let outer_is_option_or_vec = !matches!(ty, TypeRef::NonNullNamed(_));
        if outer_is_option_or_vec {
            if inner_as {
                FieldValueKind::AsAndTake
            } else {
                FieldValueKind::CloneAsTake
            }
        } else {
            match (inner_as, inner_take) {
                (true, true) => FieldValueKind::AsAndTake,
                (true, false) => FieldValueKind::AsOnly,
                (false, _) => FieldValueKind::CloneOnly,
            }
        }
    }

    fn attrs(&self, name: &str) -> Vec<&'a str> {
        if self.config.type_attributes.is_empty() {
            return Vec::new();
        }
        self.config
            .type_attributes
            .iter()
            .filter(|(t, _)| t == name || t == "*")
            .map(|(_, a)| a.as_str())
            .collect()
    }

    /// Push the fields of an input object (or arguments of a field) into
    /// `plan.all_fields` and return their range.
    fn push_input_fields(
        &mut self,
        plan: &mut PlanItems<'a>,
        t: &'a TypeDef,
        values: &'a [model::InputValue],
        one_of: bool,
        arg_field: Option<&str>,
    ) -> IdxRange {
        let for_input = arg_field.is_none();
        let mut namer = if one_of {
            LocalNamer::pascal()
        } else {
            LocalNamer::snake()
        };
        let start = plan.all_fields.len();
        let tname = self.ms(t.name);
        for v in values {
            let vname = self.ms(v.name);
            let rust = if one_of {
                namer.claim_variant(vname, &mut self.scratch, &mut self.arena)
            } else {
                namer.claim_field(vname, &mut self.scratch, &mut self.arena)
            };
            let boxed = !self.boxed_edges.is_empty() && self.boxed_edges.contains(&(tname, vname));
            let override_base = match arg_field {
                Some(fname) => self.arg_type_override(tname, fname, vname),
                None => self.field_type_override(tname, vname),
            };
            let default = v.default.as_ref().map(|def| {
                if for_input && !one_of && override_base.is_none() {
                    self.typed_default(&v.ty, boxed, one_of, &def.value)
                        .map_or(DefaultExpr::Value(&def.value), |s| {
                            DefaultExpr::Typed(self.arena.push(&s))
                        })
                } else {
                    DefaultExpr::Value(&def.value)
                }
            });
            let ty = self.ty_with_override(&v.ty, boxed, one_of, override_base);
            plan.all_fields.push(FieldItem {
                key: vname,
                rust,
                ty,
                value_kind: FieldValueKind::CloneOnly,
                description: self.ms_opt(v.description),
                default_text: v.default.as_ref().map(|def| self.ms(def.text)),
                extra_doc: false,
                deprecated: self.ms_opt(v.deprecated),
                default,
            });
        }
        IdxRange::new(start, plan.all_fields.len())
    }

    fn compute_root_references(&self) -> [bool; 3] {
        let mut root_referenced = [false; 3];
        for t in &self.model.types {
            for f in &t.fields {
                let base = f.ty.base(&self.model.arena);
                for (i, op) in [
                    OperationType::Query,
                    OperationType::Mutation,
                    OperationType::Subscription,
                ]
                .into_iter()
                .enumerate()
                {
                    if self.model.root(op) == Some(base) {
                        root_referenced[i] = true;
                    }
                }
            }
        }
        root_referenced
    }

    fn plan_scalar(&self, plan: &mut PlanItems<'a>, t: &'a TypeDef, tname: &'a str, rust: Sym) {
        if let Some(scalar) = self.config.scalars.get(tname) {
            plan.scalars.push(ScalarItem {
                name: tname,
                kind: t.kind,
                mapped: false,
                rust,
                target: scalar.rust_type.as_str(),
                description: self.ms_opt(t.description),
            });
            if let Some((ser, parse)) = &scalar.coercion {
                plan.coercions.push((tname, ser.as_str(), parse.as_str()));
            }
        }
    }

    fn plan_enum(&mut self, plan: &mut PlanItems<'a>, t: &'a TypeDef, tname: &'a str, rust: Sym) {
        let mut namer = LocalNamer::pascal();
        let start = plan.all_enum_values.len();
        for v in &t.values {
            let vname = self.ms(v.name);
            let rust_v = namer.claim_variant(vname, &mut self.scratch, &mut self.arena);
            plan.all_enum_values.push(EnumValueItem {
                name: vname,
                rust: rust_v,
                description: self.ms_opt(v.description),
                deprecated: self.ms_opt(v.deprecated),
            });
        }
        plan.enums.push(EnumItem {
            name: tname,
            rust,
            description: self.ms_opt(t.description),
            attrs: self.attrs(tname),
            values: IdxRange::new(start, plan.all_enum_values.len()),
        });
    }

    fn plan_input_object(
        &mut self,
        plan: &mut PlanItems<'a>,
        t: &'a TypeDef,
        tname: &'a str,
        rust: Sym,
    ) {
        let fields = self.push_input_fields(plan, t, &t.input_fields, t.one_of, None);
        let kind = if t.one_of {
            StructKind::OneOfInput
        } else {
            StructKind::Input
        };
        plan.inputs.push(StructItem {
            name: tname,
            rust,
            description: self.ms_opt(t.description),
            attrs: self.attrs(tname),
            fields,
            kind,
            boxed: self.boxed_types.contains(tname),
        });
    }

    fn plan_object(
        &mut self,
        plan: &mut PlanItems<'a>,
        t: &'a TypeDef,
        tname: &'a str,
        rust: Sym,
        entry: &Aux,
        root_referenced: [bool; 3],
    ) {
        let is_root = self.model.is_root(tname);
        let mut namer = LocalNamer::snake();
        let fields_start = plan.all_fields.len();
        let resolved_start = plan.all_resolved.len();
        for f in &t.fields {
            let fname = self.ms(f.name);
            let role = self.role(t, f);
            if role.is_property() {
                if role
                    == (FieldRole::Property {
                        default_resolver: true,
                    })
                {
                    plan.properties.push((tname, fname));
                }
                let boxed =
                    !self.boxed_edges.is_empty() && self.boxed_edges.contains(&(tname, fname));
                let rust_f = namer.claim_field(fname, &mut self.scratch, &mut self.arena);
                let field_ov = self.field_type_override(tname, fname);
                let ty = self.ty_with_override(&f.ty, boxed, false, field_ov);
                let value_kind = self.field_value_kind(&f.ty, field_ov);
                plan.all_fields.push(FieldItem {
                    key: fname,
                    rust: rust_f,
                    ty,
                    value_kind,
                    description: self.ms_opt(f.description),
                    default_text: None,
                    extra_doc: false,
                    deprecated: self.ms_opt(f.deprecated),
                    default: None,
                });
            } else if entry.fields_trait.is_some() {
                plan.all_resolved.push(fname);
            }
        }
        if !self.config.extra_fields.is_empty() {
            for extra in &self.config.extra_fields {
                if extra.type_name == tname {
                    let rust_f = namer.claim_field(&extra.name, &mut self.scratch, &mut self.arena);
                    let ty = self.arena.push(&extra.rust_type);
                    plan.all_fields.push(FieldItem {
                        key: extra.name.as_str(),
                        rust: rust_f,
                        ty,
                        value_kind: FieldValueKind::CloneOnly,
                        description: None,
                        default_text: None,
                        extra_doc: true,
                        deprecated: None,
                        default: None,
                    });
                }
            }
        }
        let fields_range = IdxRange::new(fields_start, plan.all_fields.len());
        let resolved_range = IdxRange::new(resolved_start, plan.all_resolved.len());
        let root_ref = [
            OperationType::Query,
            OperationType::Mutation,
            OperationType::Subscription,
        ]
        .into_iter()
        .enumerate()
        .any(|(i, op)| root_referenced[i] && self.model.root(op) == Some(tname));
        if !(is_root && fields_range.is_empty() && !root_ref) {
            let resolved_by = entry
                .fields_trait
                .map(|(trait_name, _)| (trait_name, resolved_range));
            plan.objects.push(StructItem {
                name: tname,
                rust,
                description: self.ms_opt(t.description),
                attrs: self.attrs(tname),
                fields: fields_range,
                kind: StructKind::Object { resolved_by },
                boxed: self.boxed_types.contains(tname),
            });
        }
    }

    fn plan_abstract(&self, plan: &mut PlanItems<'a>, t: &'a TypeDef, tname: &'a str, rust: Sym) {
        let is_union = t.kind == Kind::Union;
        let members_start = plan.all_members.len();
        if is_union {
            let mut seen = FxHashSet::default();
            for &(name_sym, _) in &t.members {
                if let Some(m) = self.model.get(self.ms(name_sym)) {
                    let mname = self.ms(m.name);
                    if seen.insert(mname) {
                        plan.all_members.push((mname, self.names[mname]));
                    }
                }
            }
        } else if let Some(impls) = self.implementers.get(tname) {
            let mut prev: Option<&str> = None;
            for &m in impls {
                let mname = self.ms(m.name);
                if prev != Some(mname) {
                    prev = Some(mname);
                    plan.all_members.push((mname, self.names[mname]));
                }
            }
        }
        plan.abstracts.push(AbstractItem {
            name: tname,
            rust,
            is_union,
            description: self.ms_opt(t.description),
            attrs: self.attrs(tname),
            members: IdxRange::new(members_start, plan.all_members.len()),
            boxed: self.boxed_types.contains(tname),
        });
    }

    fn build(&mut self, plan: &mut PlanItems<'a>, aux_names: &AuxNames<'a>) {
        let root_referenced = self.compute_root_references();
        for (idx, entry) in aux_names.aux.iter().enumerate() {
            let t = self.sorted[idx];
            let tname = self.ms(t.name);
            let rust = self.names[tname];
            if let Some(target) = self.config.mapped_types.get(tname) {
                plan.scalars.push(ScalarItem {
                    name: tname,
                    kind: t.kind,
                    mapped: true,
                    rust,
                    target: target.as_str(),
                    description: self.ms_opt(t.description),
                });
            } else {
                match t.kind {
                    Kind::Scalar => self.plan_scalar(plan, t, tname, rust),
                    Kind::Enum => self.plan_enum(plan, t, tname, rust),
                    Kind::InputObject => self.plan_input_object(plan, t, tname, rust),
                    Kind::Object => {
                        self.plan_object(plan, t, tname, rust, entry, root_referenced);
                    }
                    Kind::Interface | Kind::Union => self.plan_abstract(plan, t, tname, rust),
                }
            }
            if t.kind == Kind::Object {
                self.plan_methods(plan, t, entry, &aux_names.args[entry.args.range()]);
            }
            if let (Some(key), Some((trait_name, func))) = (entry.key, entry.entity_trait) {
                self.plan_entity(
                    plan,
                    &EntityPlanSpec {
                        t,
                        key,
                        trait_name,
                        func,
                        parsed_keys: &entry.parsed_keys,
                        nested_keys: &aux_names.nested_keys[entry.nested_keys.range()],
                    },
                );
            }
        }
    }

    fn plan_methods(
        &mut self,
        plan: &mut PlanItems<'a>,
        t: &'a TypeDef,
        aux: &Aux,
        arg_names: &[(&'a str, Sym)],
    ) {
        let Some((trait_name, register_fn)) = aux.fields_trait else {
            return;
        };
        let tname = self.ms(t.name);
        let rust = self.names[tname];
        let is_root = self.model.is_root(tname);
        let subscription = self.model.is_root_op(tname, OperationType::Subscription);
        let mut namer = LocalNamer::snake();
        let methods_start = plan.all_methods.len();
        let mut arg_cursor = 0usize;
        for f in &t.fields {
            let role = self.role(t, f);
            let FieldRole::Method { is_async, stream } = role else {
                continue;
            };
            let fname = self.ms(f.name);
            let args = if f.args.is_empty() {
                None
            } else {
                debug_assert_eq!(arg_names[arg_cursor].0, fname);
                let sym = arg_names[arg_cursor].1;
                arg_cursor += 1;
                let fields =
                    self.push_input_fields(plan, t, self.model.field_args(f), false, Some(fname));
                plan.args.push(ArgsItem {
                    type_name: tname,
                    field_name: fname,
                    rust: sym,
                    description: self.ms_opt(f.description),
                    attrs: self.attrs("*"),
                    fields,
                });
                Some(sym)
            };
            let rust_name = namer.claim_field(fname, &mut self.scratch, &mut self.arena);
            let ret_ov = self.field_type_override(tname, fname);
            let (kind, ret) = if subscription {
                let event = if self.config.subscription_events.is_empty() {
                    None
                } else {
                    self.coord_buf.clear();
                    self.coord_buf.push_str(tname);
                    self.coord_buf.push('.');
                    self.coord_buf.push_str(fname);
                    self.config
                        .subscription_events
                        .get(self.coord_buf.as_str())
                        .map(|step| {
                            self.scratch.clear();
                            push_snake_case(fname, &mut self.scratch);
                            self.scratch.push_str("_event");
                            escape_field_ident_in_place(&mut self.scratch);
                            EventMethod {
                                rust: namer.claim(&self.scratch, &mut self.arena),
                                ty: step.rust_type.as_str(),
                                is_async: step.is_async,
                            }
                        })
                };
                let ret = self.ty_with_override(&f.ty, false, false, ret_ov);
                (MethodKind::Subscription { event }, ret)
            } else if stream && let Some(item_ty) = f.ty.list_item() {
                let ret = self.ty_with_override(&item_ty, false, false, ret_ov);
                (MethodKind::ListStream { item_ty }, ret)
            } else {
                let ret = self.ty_with_override(&f.ty, false, false, ret_ov);
                (MethodKind::Plain, ret)
            };
            plan.all_methods.push(Method {
                field: fname,
                rust: rust_name,
                description: self.ms_opt(f.description),
                graphql_ty: &f.ty,
                deprecated: self.ms_opt(f.deprecated),
                args,
                ret,
                is_async,
                kind,
            });
        }
        plan.traits.push(TraitItem {
            type_name: tname,
            rust: trait_name,
            register_fn,
            kind: TraitKind::Fields {
                is_root,
                parent: (!is_root).then_some(rust),
                methods: IdxRange::new(methods_start, plan.all_methods.len()),
            },
        });
    }

    fn plan_entity(&mut self, plan: &mut PlanItems<'a>, spec: &EntityPlanSpec<'a, '_>) {
        let t = spec.t;
        let tname = self.ms(t.name);
        let keys: Vec<&'a model::Key> = t.keys.iter().filter(|k| k.resolvable).collect();
        let mut variants = Vec::with_capacity(keys.len());
        let mut hashable = true;
        let mut variant_names = LocalNamer::pascal();
        let mut walk = KeyWalkCtx {
            nested_keys: spec.nested_keys,
            nested_cursor: 0,
            pos: Pos {
                source: 0,
                offset: 0,
            },
        };
        for (&k, parsed) in keys.iter().zip(spec.parsed_keys) {
            let Some(selection) = parsed.as_ref() else {
                continue;
            };
            walk.pos = k.pos;
            let mut fields = Vec::new();
            self.key_fields(plan, t, selection, &mut walk, &mut fields, &mut hashable);
            let joined = fields
                .iter()
                .map(|f: &FieldItem<'_>| f.key)
                .collect::<Vec<_>>()
                .join("_");
            let variant = variant_names.claim_variant(&joined, &mut self.scratch, &mut self.arena);
            variants.push((variant, self.ms(k.fields), fields));
        }
        debug_assert_eq!(walk.nested_cursor, spec.nested_keys.len());
        let selections: Vec<&'a str> = keys.iter().map(|k| self.ms(k.fields)).collect();
        let mut iter = variants.into_iter();
        let shape = match (iter.next(), iter.next()) {
            (Some((_, _, fields)), None) => KeyShape::Struct(fields),
            (Some(first), Some(second)) => {
                let mut all = Vec::with_capacity(2 + iter.len());
                all.push(first);
                all.push(second);
                all.extend(iter);
                KeyShape::Enum(all)
            }
            (None, _) => KeyShape::Enum(Vec::new()),
        };
        plan.keys.push(KeyItem {
            type_name: tname,
            rust: spec.key,
            doc: KeyDoc::TopLevel(selections),
            derives: self.key_derives(hashable),
            shape,
            top_level: true,
        });
        self.scratch.clear();
        let _ = write!(
            self.scratch,
            "{}<{}>",
            self.paths().get(Rt::Option),
            self.arena.get(self.names[tname])
        );
        let ret = self.arena.push(&self.scratch);
        let representation = t.fields.iter().any(|f| f.external);
        plan.traits.push(TraitItem {
            type_name: tname,
            rust: spec.trait_name,
            register_fn: spec.func,
            kind: TraitKind::Entity {
                key: spec.key,
                ret,
                is_async: self.config.async_entities.contains(tname),
                representation,
            },
        });
    }

    fn key_derives(&self, hashable: bool) -> Vec<&'a str> {
        let mut derives: Vec<&'a str> = self.config.derives.iter().map(String::as_str).collect();
        if hashable && derives.contains(&"PartialEq") {
            for d in ["Eq", "Hash"] {
                if !derives.contains(&d) {
                    derives.push(d);
                }
            }
        }
        derives
    }

    fn key_fields(
        &mut self,
        plan: &mut PlanItems<'a>,
        owner: &'a TypeDef,
        selection: &ast::SelectionSet,
        walk: &mut KeyWalkCtx<'_>,
        out: &mut Vec<FieldItem<'a>>,
        hashable: &mut bool,
    ) {
        let owner_name = self.ms(owner.name);
        let mut namer = LocalNamer::snake();
        for s in &selection.selections {
            let ast::Selection::Field(f) = s else {
                let message = format!(
                    "`@key` of `{owner_name}` uses a fragment, which code generation does not support",
                );
                self.diags
                    .push(Diagnostic::new(self.loc(walk.pos), message));
                continue;
            };
            let name = f.name.value.as_str();
            if name == "__typename" {
                continue;
            }
            let Some(field) = owner.field(name, &self.model.arena) else {
                let help = did_you_mean(name, owner.fields.iter().map(|f| self.model.str(f.name)));
                let mut d = Diagnostic::new(
                    self.loc(walk.pos),
                    format!("`@key` selects `{owner_name}.{name}`, which does not exist"),
                );
                d.help = help;
                self.diags.push(d);
                continue;
            };
            let fname = self.ms(field.name);
            let base_name = field.ty.base(&self.model.arena);
            let base_def = self.model.get(base_name);
            let ty = match (&f.selection_set, base_def) {
                (Some(sub), Some(nested_def))
                    if matches!(nested_def.kind, Kind::Object | Kind::Interface) =>
                {
                    let nested = walk.nested_keys[walk.nested_cursor];
                    walk.nested_cursor += 1;
                    let mut fields = Vec::new();
                    let mut nested_hashable = true;
                    self.key_fields(
                        plan,
                        nested_def,
                        sub,
                        walk,
                        &mut fields,
                        &mut nested_hashable,
                    );
                    *hashable &= nested_hashable;
                    let nested_name = self.arena.get(nested).to_owned();
                    let nested_ty = self.ty_override(&field.ty, &nested_name);
                    plan.keys.push(KeyItem {
                        type_name: self.ms(nested_def.name),
                        rust: nested,
                        doc: KeyDoc::Nested {
                            owner: owner_name,
                            field: fname,
                        },
                        derives: self.key_derives(nested_hashable),
                        shape: KeyShape::Struct(fields),
                        top_level: false,
                    });
                    nested_ty
                }
                (None, Some(def)) if matches!(def.kind, Kind::Scalar | Kind::Enum) => {
                    let field_ov = self.field_type_override(owner_name, fname);
                    let leaf_hashable = if let Some(rust) = field_ov {
                        is_hashable_rust_scalar(rust)
                    } else if let Some(scalar) = self.config.scalars.get(base_name) {
                        is_hashable_rust_scalar(&scalar.rust_type)
                    } else {
                        matches!(base_name, "Int" | "String" | "ID" | "Boolean")
                            || (def.kind == Kind::Enum && !self.mapped(base_name))
                    };
                    *hashable &= leaf_hashable;
                    self.ty_with_override(&field.ty, false, false, field_ov)
                }
                _ => {
                    let message = format!(
                        "`@key` of `{owner_name}` selects `{name}` without the subfields its type `{base_name}` needs",
                    );
                    self.diags
                        .push(Diagnostic::new(self.loc(walk.pos), message));
                    continue;
                }
            };
            let rust = namer.claim_field(fname, &mut self.scratch, &mut self.arena);
            out.push(FieldItem {
                key: fname,
                rust,
                ty,
                value_kind: FieldValueKind::CloneOnly,
                description: None,
                default_text: None,
                extra_doc: false,
                deprecated: None,
                default: None,
            });
        }
    }

    /// Every `field_type` coordinate was applied (spec/Options.tla `NoOptionIgnored`).
    fn check_field_type_targets(&mut self) {
        if self.config.field_types.is_empty() {
            return;
        }
        for coordinate in self.config.field_types.keys() {
            if self.phase.used_field_types.contains(coordinate.as_str()) {
                continue;
            }
            let Some((type_name, _)) = coordinate.split_once('.') else {
                continue;
            };
            let Some(target) = self.config.mapped_types.get(type_name) else {
                continue;
            };
            let Some(t) = self.model.get(type_name) else {
                continue;
            };
            if t.kind != Kind::Object {
                continue;
            }
            self.config_error(
                format!(
                    "field_type(\"{coordinate}\"): `{type_name}` is mapped to `{target}` and `{coordinate}` is neither a resolver method nor an entity key field"
                ),
                None,
            );
        }
    }

    /// Every type named by `type_attribute` has a generated struct or enum
    /// to put the attribute on (spec/Options.tla `NoOptionIgnored`).
    fn check_attribute_targets(&mut self, plan: &PlanItems<'_>) {
        if !self
            .config
            .type_attributes
            .iter()
            .any(|(name, _)| name != "*")
        {
            return;
        }
        let emitted: FxHashSet<&str> = plan
            .enums
            .iter()
            .map(|e| e.name)
            .chain(plan.inputs.iter().map(|s| s.name))
            .chain(plan.objects.iter().map(|s| s.name))
            .chain(plan.abstracts.iter().map(|a| a.name))
            .collect();
        let mut reported = FxHashSet::default();
        for (name, _) in &self.config.type_attributes {
            if name == "*" || emitted.contains(name.as_str()) || !reported.insert(name.as_str()) {
                continue;
            }
            let Some(t) = self.model.get(name) else {
                continue;
            };
            let why = if let Some(target) = self.config.mapped_types.get(name) {
                format!("it is mapped to `{target}`")
            } else if t.kind == Kind::Scalar {
                "it is a scalar".to_owned()
            } else {
                "every field is a resolver method".to_owned()
            };
            self.config_error(
                format!(
                    "type_attribute(\"{name}\"): `{name}` has no generated type to put an attribute on: {why}"
                ),
                None,
            );
        }
    }

    /// Run the whole typed phase in its only valid order and move into [`Plan`].
    pub(super) fn finish(
        mut self,
        mut items: PlanItems<'a>,
        aux: &AuxNames<'a>,
        sdl: Vec<SdlEmbed<'a>>,
    ) -> Result<Plan<'a>, Vec<Diagnostic>> {
        self.build(&mut items, aux);
        self.check_attribute_targets(&items);
        self.check_field_type_targets();
        if !self.diags.is_empty() {
            return Err(self.diags);
        }
        Ok(Plan {
            arena: self.arena,
            model_arena: &self.model.arena,
            paths: self.phase.paths,
            layout: self.config.layout,
            derives: &self.config.derives,
            enum_derives: &self.config.enum_derives,
            scalars: items.scalars,
            enums: items.enums,
            inputs: items.inputs,
            objects: items.objects,
            abstracts: items.abstracts,
            keys: items.keys,
            args: items.args,
            traits: items.traits,
            coercions: items.coercions,
            properties: items.properties,
            sdl,
            all_fields: items.all_fields,
            all_enum_values: items.all_enum_values,
            all_methods: items.all_methods,
            all_members: items.all_members,
            all_resolved: items.all_resolved,
        })
    }
}

fn is_builtin_field_value_rust_type(rust: &str) -> bool {
    matches!(
        rust.trim(),
        "bool"
            | "i32"
            | "i64"
            | "u32"
            | "u64"
            | "usize"
            | "f64"
            | "String"
            | "::std::string::String"
            | "Id"
            | "artemis_server::Id"
            | "::artemis_server::Id"
            | "Value"
            | "artemis_server::Value"
            | "::artemis_server::Value"
    )
}

fn is_hashable_rust_scalar(rust: &str) -> bool {
    matches!(
        rust.trim(),
        "i32"
            | "i64"
            | "u32"
            | "u64"
            | "usize"
            | "bool"
            | "String"
            | "::std::string::String"
            | "Id"
            | "artemis_server::Id"
            | "::artemis_server::Id"
    )
}
