//! Typed Rust default expression synthesis for input fields (`input_field_or_else`).

use artemis_core::Value;

use crate::arena::StrArena;
use crate::model::{Kind, TypeDef, TypeRef};
use crate::naming::LocalNamer;
use crate::paths::Rt;

use super::{Planner, TypedPhase};

impl Planner<'_, TypedPhase> {
    /// Build a direct Rust expression for `value` of GraphQL type `ty` (for
    /// `input_field_or_else`), avoiding a temporary `Value` + `FromValue`
    /// round-trip. Returns `None` for custom scalars, mapped types, `@oneOf`
    /// inputs, or deprecated enum variants / fields (which fall back to
    /// `input_field_or_default`).
    pub(super) fn typed_default(
        &mut self,
        ty: &TypeRef,
        boxed: bool,
        force_non_null: bool,
        value: &Value,
    ) -> Option<String> {
        let non_null = force_non_null || ty.is_non_null();
        if matches!(value, Value::Null) {
            return (!non_null).then(|| "None".to_owned());
        }
        let expr = if let Some(elem) = ty.list_item() {
            self.typed_default_list(&elem, value)?
        } else {
            let name = ty.base(&self.model.arena);
            let raw = self.typed_default_named(name, value)?;
            if boxed {
                format!("{}::new({raw})", self.paths().get(Rt::Box))
            } else {
                raw
            }
        };
        Some(if non_null {
            expr
        } else {
            format!("Some({expr})")
        })
    }

    fn typed_default_list(&mut self, elem: &TypeRef, value: &Value) -> Option<String> {
        let items: &[Value] = match value {
            Value::List(items) => items.as_slice(),
            other => std::slice::from_ref(other),
        };
        if items.is_empty() {
            return Some(format!("{}::new()", self.paths().get(Rt::Vec)));
        }
        let mut rendered = Vec::with_capacity(items.len());
        for item in items {
            rendered.push(self.typed_default(elem, false, false, item)?);
        }
        Some(format!("vec![{}]", rendered.join(", ")))
    }

    fn typed_default_named(&mut self, name: &str, value: &Value) -> Option<String> {
        match name {
            "Int" if !self.config.scalars.contains_key(name) => {
                let i = i32::try_from(value.as_i64()?).ok()?;
                Some(i.to_string())
            }
            "Float" if !self.config.scalars.contains_key(name) => {
                let f = value.as_f64()?;
                Some(format!("{f:?}"))
            }
            "Boolean" if !self.config.scalars.contains_key(name) => {
                Some(value.as_bool()?.to_string())
            }
            "String" | "ID" if !self.config.scalars.contains_key(name) => {
                let s: &str = match value {
                    Value::String(s) => s.as_str(),
                    Value::SharedStr(s) => s.as_ref(),
                    _ => return None,
                };
                Some(format!("{s:?}.to_owned()"))
            }
            _ => {
                if self.mapped(name) {
                    return None;
                }
                let def = self.model.get(name)?;
                match def.kind {
                    Kind::Enum => self.typed_default_enum(name, def, value),
                    Kind::InputObject if !def.one_of => {
                        self.typed_default_input_object(name, def, value)
                    }
                    _ => None,
                }
            }
        }
    }

    fn typed_default_enum(&self, name: &str, def: &TypeDef, value: &Value) -> Option<String> {
        let Value::Enum(vname) = value else {
            return None;
        };
        let mut namer = LocalNamer::pascal();
        let mut scratch = String::new();
        let mut tmp_arena = StrArena::with_capacity(def.values.len() * 12);
        let mut variant = None;
        for v in &def.values {
            let vn = self.model.str(v.name);
            let rust = namer.claim_variant(vn, &mut scratch, &mut tmp_arena);
            if vn == vname.as_str() {
                if v.deprecated.is_some() {
                    return None;
                }
                variant = Some(rust);
                break;
            }
        }
        Some(format!(
            "{}::{}",
            self.arena.get(self.names[name]),
            tmp_arena.get(variant?)
        ))
    }

    fn typed_default_input_object(
        &mut self,
        name: &str,
        def: &TypeDef,
        value: &Value,
    ) -> Option<String> {
        let Value::Object(map) = value else {
            return None;
        };
        let mut namer = LocalNamer::snake();
        let mut scratch = String::new();
        let mut tmp_arena = StrArena::with_capacity(def.input_fields.len() * 12);
        let mut fields = Vec::with_capacity(def.input_fields.len());
        let def_name = self.model.str(def.name);
        for f in &def.input_fields {
            if f.deprecated.is_some() {
                return None;
            }
            let fn_str = self.model.str(f.name);
            if self.has_field_type_override(def_name, fn_str) {
                return None;
            }
            let rust = namer.claim_field(fn_str, &mut scratch, &mut tmp_arena);
            let f_boxed =
                !self.boxed_edges.is_empty() && self.boxed_edges.contains(&(def_name, fn_str));
            let f_expr = if let Some(v) = map.get(fn_str) {
                self.typed_default(&f.ty, f_boxed, false, v)?
            } else if let Some(def) = &f.default {
                self.typed_default(&f.ty, f_boxed, false, &def.value)?
            } else if !f.ty.is_non_null() {
                "None".to_owned()
            } else {
                return None;
            };
            fields.push(format!("{}: {f_expr}", tmp_arena.get(rust)));
        }
        let ty_name = self.arena.get(self.names[name]);
        if fields.is_empty() {
            Some(format!("{ty_name} {{}}"))
        } else {
            Some(format!("{ty_name} {{ {} }}", fields.join(", ")))
        }
    }
}
