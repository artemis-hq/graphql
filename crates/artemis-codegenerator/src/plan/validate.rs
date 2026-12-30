//! Configuration and custom-scalar validation during [`NamingPhase`].

use artemis_parser::OperationType;

use crate::config::FieldMode;
use crate::error::Diagnostic;
use crate::hash::FxHashSet;
use crate::model::{Kind, TypeDef};

use super::{NamingPhase, Planner, did_you_mean};

/// How a `Type.field` coordinate treats `*` wildcards.
#[derive(Clone, Copy)]
enum WildcardRule<'a> {
    Allow,
    Reject { help: Option<&'a str> },
}

impl<'a> Planner<'a, NamingPhase> {
    /// Parse a `Type.field` (or `Type.*`) coordinate and look up `Type` in
    /// `self.model`, reporting malformed syntax, disallowed wildcards, or
    /// unknown types consistently across every config option.
    fn resolve_field_coord<'b>(
        &mut self,
        option: &str,
        coordinate: &'b str,
        expected_fmt: &str,
        wildcard: WildcardRule<'_>,
    ) -> Option<(&'b str, &'b str, &'a TypeDef)> {
        let Some((type_name, field)) = coordinate.split_once('.') else {
            self.config_error(
                format!("{option}: expected a field coordinate `{expected_fmt}`"),
                None,
            );
            return None;
        };
        if field == "*"
            && let WildcardRule::Reject { help } = wildcard
        {
            self.config_error(
                format!("{option}: expected a field coordinate `{expected_fmt}`"),
                help.map(str::to_owned),
            );
            return None;
        }
        let Some(t) = self.model.get(type_name) else {
            self.unknown_type(option, type_name);
            return None;
        };
        Some((type_name, field, t))
    }

    /// Look up `field` on object type `t`, reporting an unknown field with a
    /// "did you mean" hint when absent.
    fn require_object_field(
        &mut self,
        option: &str,
        type_name: &str,
        t: &'a TypeDef,
        field: &str,
    ) -> Option<&'a crate::model::Field> {
        let found = t.field(field, &self.model.arena);
        if found.is_none() {
            let help = did_you_mean(field, t.fields.iter().map(|f| self.model.str(f.name)));
            self.config_error(
                format!("{option}: type `{type_name}` has no field `{field}`"),
                help,
            );
        }
        found
    }

    pub(super) fn validate_config(&mut self) {
        self.validate_type_options();
        self.validate_field_modes();
        self.validate_subscription_events();
        self.validate_async_entities();
        self.validate_type_attributes();
        self.validate_extra_fields();
        self.validate_field_types();
        self.validate_arg_types();
    }

    fn validate_type_options(&mut self) {
        let config = self.config;
        for (name, scalar) in &config.scalars {
            match self.model.get(name) {
                Some(t) if t.kind == Kind::Scalar => {
                    if t.builtin && scalar.coercion.is_some() {
                        self.config_error(
                            format!("scalar(\"{name}\"): built-in scalars cannot have a coercion"),
                            Some("remove `.coercion(..)`; only the Rust type of a built-in scalar can be changed".into()),
                        );
                    }
                }
                Some(t) => self.config_error(
                    format!(
                        "scalar(\"{name}\"): `{name}` is {}, not a scalar",
                        t.kind.describe()
                    ),
                    Some(format!(
                        "map it with `Config::map_type(\"{name}\", ..)` instead"
                    )),
                ),
                None => self.unknown_type(&format!("scalar(\"{name}\")"), name),
            }
        }
        for name in config.mapped_types.keys() {
            match self.model.get(name) {
                Some(t) if t.kind == Kind::Scalar => self.config_error(
                    format!("map_type(\"{name}\"): `{name}` is a scalar"),
                    Some(format!(
                        "map scalars with `Config::scalar(\"{name}\", ScalarType::new(..))`"
                    )),
                ),
                Some(_) => {}
                None => self.unknown_type(&format!("map_type(\"{name}\")"), name),
            }
        }
        for (name, rust) in &config.renamed_types {
            let valid = rust
                .chars()
                .next()
                .is_some_and(|c| c.is_alphabetic() || c == '_')
                && rust.chars().all(|c| c.is_alphanumeric() || c == '_');
            match self.model.get(name) {
                Some(t) if t.builtin => self.config_error(
                    format!("rename_type(\"{name}\"): built-in scalars have no generated type"),
                    None,
                ),
                Some(_) if !valid => self.config_error(
                    format!(
                        "rename_type(\"{name}\", \"{rust}\"): `{rust}` is not a Rust identifier"
                    ),
                    None,
                ),
                Some(_) => {}
                None => self.unknown_type(&format!("rename_type(\"{name}\")"), name),
            }
        }
    }

    fn validate_async_entities(&mut self) {
        for name in &self.config.async_entities {
            match self.model.get(name) {
                Some(t) if t.is_resolvable_entity() => {}
                Some(_) => self.config_error(
                    format!(
                        "entity_async(\"{name}\"): `{name}` is not an entity with a resolvable @key"
                    ),
                    None,
                ),
                None => self.unknown_type(&format!("entity_async(\"{name}\")"), name),
            }
        }
    }

    fn validate_type_attributes(&mut self) {
        let mut attribute_targets: Vec<&String> = self
            .config
            .type_attributes
            .iter()
            .map(|(t, _)| t)
            .filter(|t| *t != "*")
            .collect();
        attribute_targets.dedup();
        for name in attribute_targets {
            if self.model.get(name).is_none() {
                self.unknown_type(&format!("type_attribute(\"{name}\")"), name);
            }
        }
    }

    fn validate_field_modes(&mut self) {
        for (coordinate, mode) in &self.config.field_modes {
            let option = format!("{}(\"{coordinate}\")", mode.option());
            let (expected_fmt, wildcard) = if mode.is_stream() {
                (
                    "Type.field",
                    WildcardRule::Reject {
                        help: Some(
                            "name each list field: a list-stream resolver streams one list field's items",
                        ),
                    },
                )
            } else {
                ("Type.field` or `Type.*", WildcardRule::Allow)
            };
            let Some((type_name, field, t)) =
                self.resolve_field_coord(&option, coordinate, expected_fmt, wildcard)
            else {
                continue;
            };
            if t.kind != Kind::Object {
                self.config_error(
                    format!(
                        "{option}: `{type_name}` is {}; resolvers are registered on object types",
                        t.kind.describe()
                    ),
                    None,
                );
                continue;
            }
            let f = if field == "*" {
                None
            } else {
                let Some(f) = self.require_object_field(&option, type_name, t, field) else {
                    continue;
                };
                Some(f)
            };
            if *mode == FieldMode::Property && self.model.is_root(type_name) {
                self.config_error(
                    format!("{option}: root fields have no parent value for the property resolver to read"),
                    None,
                );
            }
            if mode.is_stream()
                && let Some(f) = f
            {
                if self
                    .model
                    .is_root_op(type_name, OperationType::Subscription)
                {
                    self.diags.push(
                        Diagnostic::new(
                            self.loc(f.pos),
                            format!(
                                "{option}: `{type_name}.{field}` is a subscription root field, whose values come from its subscribe method's event stream; a list-stream resolver streams the items of a list field of a query, mutation or object type"
                            ),
                        )
                        .help("remove the option (each subscription field is a stream already; `Config::subscription_event` maps its events)"),
                    );
                } else if f.ty.list_item().is_none() {
                    self.diags.push(
                        Diagnostic::new(
                            self.loc(f.ty_pos),
                            format!(
                                "{option}: `{type_name}.{field}` is `{}`, not a list; a list-stream resolver streams the items of a list field",
                                f.ty.display(&self.model.arena)
                            ),
                        )
                        .help(format!(
                            "make the field a list in the SDL, or resolve it with `Config::resolver(\"{coordinate}\")`"
                        )),
                    );
                }
            }
        }
    }

    fn validate_subscription_events(&mut self) {
        for coordinate in self.config.subscription_events.keys() {
            let option = format!("subscription_event(\"{coordinate}\")");
            let Some((type_name, field, t)) = self.resolve_field_coord(
                &option,
                coordinate,
                "Subscription.field",
                WildcardRule::Allow,
            ) else {
                continue;
            };
            if !self
                .model
                .is_root_op(type_name, OperationType::Subscription)
            {
                self.config_error(
                    format!(
                        "{option}: `{type_name}` is not the subscription root; only subscription fields have a per-event step"
                    ),
                    None,
                );
                continue;
            }
            let _ = self.require_object_field(&option, type_name, t, field);
        }
    }

    fn validate_extra_fields(&mut self) {
        let config = self.config;
        for extra in &config.extra_fields {
            let option = format!("extra_field(\"{}\", \"{}\")", extra.type_name, extra.name);
            match self.model.get(&extra.type_name) {
                Some(t) if t.kind != Kind::Object => self.config_error(
                    format!(
                        "{option}: `{}` is {}, not an object type",
                        self.ms(t.name),
                        t.kind.describe()
                    ),
                    None,
                ),
                Some(_) if config.mapped_types.contains_key(&extra.type_name) => self.config_error(
                    format!(
                        "{option}: `{}` is mapped to an existing Rust type",
                        extra.type_name
                    ),
                    Some("add the field to that type instead".into()),
                ),
                Some(t) if t.field(&extra.name, &self.model.arena).is_some() => self.config_error(
                    format!(
                        "{option}: `{}` already has a field `{}` in the schema",
                        self.ms(t.name),
                        extra.name
                    ),
                    None,
                ),
                Some(_) => {}
                None => self.unknown_type(&option, &extra.type_name),
            }
        }
    }

    fn validate_field_types(&mut self) {
        for coordinate in self.config.field_types.keys() {
            let option = format!("field_type(\"{coordinate}\")");
            let Some((type_name, field, t)) = self.resolve_field_coord(
                &option,
                coordinate,
                "Type.field",
                WildcardRule::Reject {
                    help: Some("name each field individually, or use `Config::scalar` to remap a scalar schema-wide"),
                },
            ) else {
                continue;
            };
            match t.kind {
                Kind::Object => {
                    let _ = self.require_object_field(&option, type_name, t, field);
                }
                Kind::InputObject => {
                    if !t
                        .input_fields
                        .iter()
                        .any(|f| self.model.str(f.name) == field)
                    {
                        let help = did_you_mean(
                            field,
                            t.input_fields.iter().map(|f| self.model.str(f.name)),
                        );
                        self.config_error(
                            format!("{option}: input object `{type_name}` has no field `{field}`"),
                            help,
                        );
                    } else if let Some(target) = self.config.mapped_types.get(type_name) {
                        self.config_error(
                            format!(
                                "{option}: `{type_name}` is mapped to `{target}` so it has no generated fields"
                            ),
                            None,
                        );
                    }
                }
                _ => self.config_error(
                    format!(
                        "{option}: `{type_name}` is {}, not an object or input object",
                        t.kind.describe()
                    ),
                    None,
                ),
            }
        }
    }

    fn validate_arg_types(&mut self) {
        for (coordinate, args) in &self.config.arg_types {
            for arg in args.keys() {
                let option = format!("arg_type(\"{coordinate}\", \"{arg}\")");
                let Some((type_name, field, t)) = self.resolve_field_coord(
                    &option,
                    coordinate,
                    "Type.field",
                    WildcardRule::Reject { help: None },
                ) else {
                    continue;
                };
                if t.kind != Kind::Object {
                    self.config_error(
                        format!(
                            "{option}: `{type_name}` is {}; only object fields have arguments",
                            t.kind.describe()
                        ),
                        None,
                    );
                    continue;
                }
                let Some(f) = self.require_object_field(&option, type_name, t, field) else {
                    continue;
                };
                let field_args = self.model.field_args(f);
                if !field_args.iter().any(|a| self.model.str(a.name) == arg) {
                    let help = did_you_mean(arg, field_args.iter().map(|a| self.model.str(a.name)));
                    self.config_error(
                        format!("{option}: field `{coordinate}` has no argument `{arg}`"),
                        help,
                    );
                    continue;
                }
                if self.is_property(t, f) {
                    self.config_error(
                        format!(
                            "{option}: `{coordinate}` is served by the default property resolver and has no argument struct"
                        ),
                        None,
                    );
                }
            }
        }
    }

    /// Every custom scalar a field, argument or input field uses must have
    /// a Rust type.
    pub(super) fn check_scalars(&mut self) {
        let mut unmapped: Vec<&TypeDef> = self
            .model
            .types
            .iter()
            .filter(|t| {
                t.kind == Kind::Scalar
                    && !t.builtin
                    && !self.config.scalars.contains_key(self.model.str(t.name))
            })
            .collect();
        if unmapped.is_empty() {
            return;
        }
        let mut used: FxHashSet<&str> = FxHashSet::default();
        for t in &self.model.types {
            for f in &t.fields {
                used.insert(f.ty.base(&self.model.arena));
                used.extend(
                    self.model
                        .field_args(f)
                        .iter()
                        .map(|a| a.ty.base(&self.model.arena)),
                );
            }
            used.extend(t.input_fields.iter().map(|f| f.ty.base(&self.model.arena)));
        }
        unmapped.retain(|t| used.contains(self.model.str(t.name)));
        unmapped.sort_by_key(|t| (t.pos.source, t.pos.offset));
        for t in unmapped {
            let name = self.ms(t.name);
            let d = Diagnostic::new(
                self.loc(t.pos),
                format!("custom scalar `{name}` has no Rust type"),
            )
            .help(format!(
                "configure one: `Config::scalar(\"{name}\", ScalarType::new(\"path::to::Type\"))` \
                 (`artemis_server::Value` passes any value through)",
            ));
            self.diags.push(d);
        }
    }
}
