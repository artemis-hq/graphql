//! Typed deserialization from Apollo Federation `_entities`
//! [`Representation`]s.
//!
//! Federation representations always carry `"__typename"` and may carry extra
//! fields from `@requires` directives or wider `@key`s. [`FromRepresentation`]
//! mirrors [`FromValue`] with representation-aware semantics: `"__typename"`
//! and unknown extra fields are ignored by default (use
//! `#[graphql(deny_unknown_fields)]` on `#[derive(Representation)]` to reject
//! extra fields), and missing or malformed fields return structured
//! `BAD_USER_INPUT` errors naming the GraphQL type and dotted field path.

use artemis_core::{OrderedMap, Value};
use artemis_federation::Representation;

use crate::error::{Error, InputFault, codes};
use crate::value::{FromValue, FromValueRef};

/// Deserialize a typed key or representation struct from an Apollo Federation
/// `_entities` [`Representation`].
///
/// Derive it with `artemis-schema-first`'s `#[derive(Representation)]`, or
/// implement it manually using [`representation_field`] and
/// [`representation_field_or_else`].
///
/// Unlike plain [`FromValue`] input objects, implementations must ignore
/// `"__typename"` and should ignore unknown extra fields (such as `@requires`
/// fields or fields from wider `@key` directives) unless explicitly configured
/// to reject them.
///
/// Return [`Error::new`] for invalid client representations so helpers attach
/// the type name, dotted field path, and `BAD_USER_INPUT`. Internal errors
/// returned via `?` (where [`Error::is_internal`] is `true`) are preserved
/// unchanged by [`representation_field`] and its siblings so they flow through
/// [`crate::ErrorPolicy`].
pub trait FromRepresentation: Sized {
    /// Parse `Self` from a borrowed federation representation.
    fn from_representation(rep: &Representation) -> Result<Self, Error>;

    /// Parse `Self` from an owned federation representation, moving owned data
    /// out when possible.
    ///
    /// Defaults to calling [`Self::from_representation`].
    #[inline]
    fn from_representation_owned(rep: Representation) -> Result<Self, Error> {
        Self::from_representation(&rep)
    }
}

impl FromRepresentation for Representation {
    #[inline]
    fn from_representation(rep: &Representation) -> Result<Self, Error> {
        Ok(rep.clone())
    }

    #[inline]
    fn from_representation_owned(rep: Representation) -> Result<Self, Error> {
        Ok(rep)
    }
}

impl FromRepresentation for Value {
    #[inline]
    fn from_representation(rep: &Representation) -> Result<Self, Error> {
        Ok(Self::Object(rep.fields().clone()))
    }

    #[inline]
    fn from_representation_owned(rep: Representation) -> Result<Self, Error> {
        Ok(rep.into_value())
    }
}

impl FromRepresentation for OrderedMap<String, Value> {
    #[inline]
    fn from_representation(rep: &Representation) -> Result<Self, Error> {
        Ok(rep.fields().clone())
    }

    #[inline]
    fn from_representation_owned(rep: Representation) -> Result<Self, Error> {
        Ok(rep.into_fields())
    }
}

impl<T: FromRepresentation> FromRepresentation for Box<T> {
    #[inline]
    fn from_representation(rep: &Representation) -> Result<Self, Error> {
        T::from_representation(rep).map(Self::new)
    }

    #[inline]
    fn from_representation_owned(rep: Representation) -> Result<Self, Error> {
        T::from_representation_owned(rep).map(Self::new)
    }
}

mod private {
    use artemis_federation::Representation;

    pub trait Sealed {}

    impl Sealed for Representation {}
}

/// Convenience extension methods on [`Representation`] for typed extraction
/// via [`FromRepresentation`], [`FromValue`], and [`FromValueRef`].
pub trait RepresentationExt: private::Sealed {
    /// Deserialize `self` into a typed struct implementing
    /// [`FromRepresentation`].
    fn deserialize<T: FromRepresentation>(&self) -> Result<T, Error>;

    /// Extract field `name` converted via [`FromValue`], returning a
    /// structured `BAD_USER_INPUT` error when missing or malformed.
    fn field<T: FromValue>(&self, name: &str) -> Result<T, Error>;

    /// Extract field `name` converted via [`FromValue`], supplying `absent()`
    /// when the field is absent from the representation.
    fn field_or_else<T: FromValue>(
        &self,
        name: &str,
        absent: impl FnOnce() -> T,
    ) -> Result<T, Error>;

    /// Borrow field `name` converted via [`FromValueRef`] without allocating.
    fn field_ref<'a, T: FromValueRef<'a>>(&'a self, name: &str) -> Result<T, Error>;
}

impl RepresentationExt for Representation {
    #[inline]
    fn deserialize<T: FromRepresentation>(&self) -> Result<T, Error> {
        T::from_representation(self)
    }

    #[inline]
    fn field<T: FromValue>(&self, name: &str) -> Result<T, Error> {
        representation_field(self, self.type_name(), name)
    }

    #[inline]
    fn field_or_else<T: FromValue>(
        &self,
        name: &str,
        absent: impl FnOnce() -> T,
    ) -> Result<T, Error> {
        representation_field_or_else(self, self.type_name(), name, absent)
    }

    #[inline]
    fn field_ref<'a, T: FromValueRef<'a>>(&'a self, name: &str) -> Result<T, Error> {
        representation_field_ref(self, self.type_name(), name)
    }
}

#[inline]
fn display_type_name<'a>(rep: &'a Representation, fallback: &'a str) -> &'a str {
    let tn = rep.type_name();
    if tn.is_empty() { fallback } else { tn }
}

#[cold]
#[inline(never)]
fn missing_representation_field(type_name: &str, field: &str) -> Error {
    Error::new(format!(
        "representation for \"{type_name}\" is missing required field \"{field}\""
    ))
    .with_code(codes::BAD_USER_INPUT)
}

#[cold]
#[inline(never)]
fn unknown_representation_field(type_name: &str, field: &str) -> Error {
    Error::new(format!(
        "representation for \"{type_name}\" has unknown field \"{field}\""
    ))
    .with_code(codes::BAD_USER_INPUT)
}

#[cold]
#[inline(never)]
fn invalid_representation_field(type_name: &str, field: &str, err: Error) -> Error {
    if err.is_internal() {
        return err;
    }
    match InputFault::at_field(field, &err) {
        InputFault::Missing { path } => missing_representation_field(type_name, &path),
        InputFault::Invalid { path, message } => Error::new(format!(
            "representation for \"{type_name}\" has invalid field \"{path}\": {message}"
        ))
        .with_code(codes::BAD_USER_INPUT),
    }
}

/// Extract `field` from `rep` and convert it to `T`.
///
/// An absent field uses [`FromValue::absent`] (`None` for `Option<T>`, error
/// otherwise). Public conversion errors have code `BAD_USER_INPUT` and include
/// the representation's `__typename` (or `fallback_type_name` if empty) and
/// the dotted field path for nested input objects. Internal errors returned
/// via `?` ([`Error::is_internal`]) pass through unchanged so they route
/// through [`crate::ErrorPolicy`].
#[inline]
pub fn representation_field<T: FromValue>(
    rep: &Representation,
    fallback_type_name: &str,
    field: &str,
) -> Result<T, Error> {
    match rep.get(field) {
        Some(v) => T::from_value(v).map_err(|e| {
            invalid_representation_field(display_type_name(rep, fallback_type_name), field, e)
        }),
        None => T::absent().ok_or_else(|| {
            missing_representation_field(display_type_name(rep, fallback_type_name), field)
        }),
    }
}

/// Like [`representation_field`], with `absent` supplying the value when
/// `field` is not present in `rep`.
#[inline]
pub fn representation_field_or_else<T: FromValue>(
    rep: &Representation,
    fallback_type_name: &str,
    field: &str,
    absent: impl FnOnce() -> T,
) -> Result<T, Error> {
    match rep.get(field) {
        Some(v) => T::from_value(v).map_err(|e| {
            invalid_representation_field(display_type_name(rep, fallback_type_name), field, e)
        }),
        None => Ok(absent()),
    }
}

/// Like [`representation_field`], borrowing `T` directly from `rep` without
/// allocating (see [`FromValueRef`]).
#[inline]
pub fn representation_field_ref<'a, T: FromValueRef<'a>>(
    rep: &'a Representation,
    fallback_type_name: &str,
    field: &str,
) -> Result<T, Error> {
    match rep.get(field) {
        Some(v) => T::from_value_ref(v).map_err(|e| {
            invalid_representation_field(display_type_name(rep, fallback_type_name), field, e)
        }),
        None => T::absent().ok_or_else(|| {
            missing_representation_field(display_type_name(rep, fallback_type_name), field)
        }),
    }
}

/// Verify that `rep` contains no fields outside `allowed` (always allowing
/// `"__typename"`).
///
/// Used by `#[derive(Representation)]` when `#[graphql(deny_unknown_fields)]`
/// is enabled.
pub fn representation_deny_unknown_fields(
    rep: &Representation,
    fallback_type_name: &str,
    allowed: &[&str],
) -> Result<(), Error> {
    for key in rep.fields().keys() {
        if key == "__typename" {
            continue;
        }
        if !allowed.contains(&key.as_str()) {
            return Err(unknown_representation_field(
                display_type_name(rep, fallback_type_name),
                key,
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorPolicy;
    use crate::value::{input_field, input_object};

    struct MarketContextInput {
        country: String,
        region: RegionInput,
    }

    struct RegionInput {
        code: i64,
    }

    impl FromValue for RegionInput {
        fn from_value(value: &Value) -> Result<Self, Error> {
            let obj = input_object(value, "RegionInput")?;
            Ok(Self {
                code: input_field(obj, "RegionInput", "code")?,
            })
        }
    }

    impl FromValue for MarketContextInput {
        fn from_value(value: &Value) -> Result<Self, Error> {
            let obj = input_object(value, "MarketContextInput")?;
            Ok(Self {
                country: input_field(obj, "MarketContextInput", "country")?,
                region: input_field(obj, "MarketContextInput", "region")?,
            })
        }
    }

    struct VariantKey {
        sku: String,
        note: Option<String>,
        market_context: MarketContextInput,
        count: i64,
    }

    impl FromRepresentation for VariantKey {
        fn from_representation(rep: &Representation) -> Result<Self, Error> {
            Ok(Self {
                sku: representation_field(rep, "VariantKey", "sku")?,
                note: representation_field(rep, "VariantKey", "note")?,
                market_context: representation_field(rep, "VariantKey", "marketContext")?,
                count: representation_field_or_else(rep, "VariantKey", "count", || 1)?,
            })
        }
    }

    fn make_rep(value: Value) -> Representation {
        Representation::new(value).expect("valid representation")
    }

    fn assert_bad_user_input(err: Error, expected_msg: &str) {
        let fe = ErrorPolicy::default().map(err);
        assert_eq!(fe.message, expected_msg);
        assert_eq!(
            fe.extensions.get("code").and_then(Value::as_str),
            Some(codes::BAD_USER_INPUT)
        );
    }

    #[test]
    fn built_in_from_representation_impls_round_trip() {
        let rep = make_rep(Value::object([
            ("__typename", Value::from("Product")),
            ("sku", Value::from("abc")),
        ]));
        assert_eq!(Representation::from_representation(&rep).unwrap(), rep);
        assert_eq!(
            Representation::from_representation_owned(rep.clone()).unwrap(),
            rep
        );
        assert_eq!(
            Value::from_representation(&rep).unwrap(),
            rep.clone().into_value()
        );
        assert_eq!(
            Value::from_representation_owned(rep.clone()).unwrap(),
            rep.clone().into_value()
        );
        assert_eq!(
            OrderedMap::<String, Value>::from_representation(&rep).unwrap(),
            *rep.fields()
        );
        assert_eq!(
            OrderedMap::<String, Value>::from_representation_owned(rep.clone()).unwrap(),
            rep.clone().into_fields()
        );
        let boxed: Box<Representation> = rep.deserialize().unwrap();
        assert_eq!(*boxed, rep);
        let boxed_owned = Box::<Representation>::from_representation_owned(rep.clone()).unwrap();
        assert_eq!(*boxed_owned, rep);
    }

    #[test]
    fn representation_ext_reads_fields_and_ignores_extra_fields() {
        let rep = make_rep(Value::object([
            ("__typename", Value::from("ProductVariant")),
            ("sku", Value::from("S1")),
            ("extraRequires", Value::Int(99)),
            (
                "marketContext",
                Value::object([
                    ("country", Value::from("US")),
                    ("region", Value::object([("code", Value::Int(42))])),
                ]),
            ),
        ]));
        let parsed: VariantKey = rep.deserialize().unwrap();
        assert_eq!(parsed.sku, "S1");
        assert_eq!(parsed.note, None);
        assert_eq!(parsed.market_context.country, "US");
        assert_eq!(parsed.market_context.region.code, 42);
        assert_eq!(parsed.count, 1);

        assert_eq!(rep.field::<String>("sku").unwrap(), "S1");
        assert_eq!(rep.field_ref::<&str>("sku").unwrap(), "S1");
        assert_eq!(rep.field_or_else::<i64>("count", || 7).unwrap(), 7);
    }

    #[test]
    fn structured_errors_format_missing_invalid_and_nested_paths() {
        // Missing top-level required field.
        let missing_sku = make_rep(Value::object([(
            "__typename",
            Value::from("ProductVariant"),
        )]));
        assert_bad_user_input(
            VariantKey::from_representation(&missing_sku).err().unwrap(),
            "representation for \"ProductVariant\" is missing required field \"sku\"",
        );

        // Nested missing field (1 level deep).
        let missing_country = make_rep(Value::object([
            ("__typename", Value::from("ProductVariant")),
            ("sku", Value::from("S1")),
            (
                "marketContext",
                Value::object([("region", Value::object([("code", Value::Int(1))]))]),
            ),
        ]));
        assert_bad_user_input(
            VariantKey::from_representation(&missing_country)
                .err()
                .unwrap(),
            "representation for \"ProductVariant\" is missing required field \"marketContext.country\"",
        );

        // Deeply nested missing field (2 levels deep).
        let missing_code = make_rep(Value::object([
            ("__typename", Value::from("ProductVariant")),
            ("sku", Value::from("S1")),
            (
                "marketContext",
                Value::object([
                    ("country", Value::from("US")),
                    ("region", Value::empty_object()),
                ]),
            ),
        ]));
        assert_bad_user_input(
            VariantKey::from_representation(&missing_code)
                .err()
                .unwrap(),
            "representation for \"ProductVariant\" is missing required field \"marketContext.region.code\"",
        );

        // Deeply nested invalid field type (2 levels deep).
        let invalid_code = make_rep(Value::object([
            ("__typename", Value::from("ProductVariant")),
            ("sku", Value::from("S1")),
            (
                "marketContext",
                Value::object([
                    ("country", Value::from("US")),
                    ("region", Value::object([("code", Value::from("oops"))])),
                ]),
            ),
        ]));
        assert_bad_user_input(
            VariantKey::from_representation(&invalid_code)
                .err()
                .unwrap(),
            "representation for \"ProductVariant\" has invalid field \"marketContext.region.code\": expected Int, found String",
        );

        // Non-object nested field.
        let non_object_ctx = make_rep(Value::object([
            ("__typename", Value::from("ProductVariant")),
            ("sku", Value::from("S1")),
            ("marketContext", Value::Int(123)),
        ]));
        assert_bad_user_input(
            VariantKey::from_representation(&non_object_ctx)
                .err()
                .unwrap(),
            "representation for \"ProductVariant\" has invalid field \"marketContext\": expected input object MarketContextInput, found Int",
        );

        // Option field: absent -> None, null -> None, wrong type -> BAD_USER_INPUT.
        let null_note = make_rep(Value::object([
            ("__typename", Value::from("ProductVariant")),
            ("note", Value::Null),
        ]));
        assert_eq!(null_note.field::<Option<String>>("note").unwrap(), None);
        let bad_note = make_rep(Value::object([
            ("__typename", Value::from("ProductVariant")),
            ("note", Value::Int(9)),
        ]));
        assert_bad_user_input(
            bad_note.field::<Option<String>>("note").err().unwrap(),
            "representation for \"ProductVariant\" has invalid field \"note\": expected String, found Int",
        );

        // Empty __typename falls back to struct type name.
        let empty_typename = make_rep(Value::object([("__typename", Value::from(""))]));
        assert_bad_user_input(
            VariantKey::from_representation(&empty_typename)
                .err()
                .unwrap(),
            "representation for \"VariantKey\" is missing required field \"sku\"",
        );
    }

    /// Custom conversion messages that merely look like a nested field path are
    /// reported verbatim against the field that was actually converted.
    #[test]
    fn custom_error_messages_are_not_mistaken_for_field_paths() {
        struct Host;
        impl FromValue for Host {
            fn from_value(value: &Value) -> Result<Self, Error> {
                Err(Error::new(value.as_str().unwrap_or_default()))
            }
        }
        struct Site;
        impl FromValue for Site {
            fn from_value(value: &Value) -> Result<Self, Error> {
                let obj = input_object(value, "SiteInput")?;
                input_field::<Host>(obj, "SiteInput", "host").map(|_| Self)
            }
        }
        for text in [
            "example.com: host not allowed",
            "user.email is missing",
            "a.b: c.d: e",
        ] {
            let rep = make_rep(Value::object([
                ("__typename", Value::from("Page")),
                ("url", Value::from(text)),
                ("site", Value::object([("host", Value::from(text))])),
            ]));
            assert_bad_user_input(
                rep.field::<Host>("url").err().unwrap(),
                &format!("representation for \"Page\" has invalid field \"url\": {text}"),
            );
            assert_bad_user_input(
                rep.field::<Site>("site").err().unwrap(),
                &format!("representation for \"Page\" has invalid field \"site.host\": {text}"),
            );
        }
    }

    #[test]
    fn deny_unknown_fields_allows_typename_and_rejects_extras() {
        let ok = make_rep(Value::object([
            ("__typename", Value::from("ProductVariant")),
            ("sku", Value::from("S1")),
        ]));
        assert!(representation_deny_unknown_fields(&ok, "VariantKey", &["sku"]).is_ok());

        let extra = make_rep(Value::object([
            ("__typename", Value::from("ProductVariant")),
            ("sku", Value::from("S1")),
            ("weight", Value::Int(5)),
        ]));
        assert_bad_user_input(
            representation_deny_unknown_fields(&extra, "VariantKey", &["sku"])
                .err()
                .unwrap(),
            "representation for \"ProductVariant\" has unknown field \"weight\"",
        );
    }

    #[test]
    fn representation_helpers_preserve_internal_errors_and_public_dotted_paths() {
        use std::io;

        #[derive(Debug)]
        struct FailingScalar;
        impl FromValue for FailingScalar {
            fn from_value(value: &Value) -> Result<Self, Error> {
                match value.as_str() {
                    Some("io") => Err(io::Error::other("secret rep io").into()),
                    Some("io_ext") => Err(Error::from(io::Error::other("secret rep ext"))
                        .with_extension("span", Value::from("s-9"))),
                    Some("pub") => Err(Error::new("bad scalar")),
                    _ => Ok(Self),
                }
            }
        }

        #[derive(Debug)]
        struct FailingRefScalar;
        impl<'a> FromValueRef<'a> for FailingRefScalar {
            fn from_value_ref(value: &'a Value) -> Result<Self, Error> {
                match value.as_str() {
                    Some("io") => Err(io::Error::other("secret rep ref io").into()),
                    Some("pub") => Err(Error::new("bad ref scalar")),
                    _ => Ok(Self),
                }
            }
        }

        struct NestedInput;
        impl FromValue for NestedInput {
            fn from_value(value: &Value) -> Result<Self, Error> {
                let obj = input_object(value, "NestedInput")?;
                let _: FailingScalar = input_field(obj, "NestedInput", "code")?;
                Ok(Self)
            }
        }

        #[derive(Debug)]
        struct BoxedRep;
        impl FromRepresentation for BoxedRep {
            fn from_representation(rep: &Representation) -> Result<Self, Error> {
                let _: NestedInput = representation_field(rep, "BoxedRep", "nested")?;
                Ok(Self)
            }
        }

        let rep_io = make_rep(Value::object([
            ("__typename", Value::from("Item")),
            ("sku", Value::from("io")),
            ("extSku", Value::from("io_ext")),
            ("nested", Value::object([("code", Value::from("io"))])),
        ]));

        let e1 = representation_field::<FailingScalar>(&rep_io, "Item", "sku").unwrap_err();
        assert!(e1.is_internal());
        assert_eq!(
            e1.downcast_ref::<io::Error>().map(ToString::to_string),
            Some("secret rep io".to_owned())
        );

        let e2 =
            representation_field_or_else::<FailingScalar>(&rep_io, "Item", "sku", || FailingScalar)
                .unwrap_err();
        assert!(e2.is_internal());
        assert!(e2.downcast_ref::<io::Error>().is_some());

        let e3 = representation_field_ref::<FailingRefScalar>(&rep_io, "Item", "sku").unwrap_err();
        assert!(e3.is_internal());
        assert_eq!(
            e3.downcast_ref::<io::Error>().map(ToString::to_string),
            Some("secret rep ref io".to_owned())
        );

        // Nested InputObject + Box<T> preserve internal error untouched.
        let e_nested = Box::<BoxedRep>::from_representation(&rep_io).unwrap_err();
        assert!(e_nested.is_internal());
        assert_eq!(
            e_nested
                .downcast_ref::<io::Error>()
                .map(ToString::to_string),
            Some("secret rep io".to_owned())
        );

        // Extensions on an internal error survive representation_field and merge via ErrorPolicy.
        let e_ext = representation_field::<FailingScalar>(&rep_io, "Item", "extSku").unwrap_err();
        assert!(e_ext.is_internal());
        let fe_ext = ErrorPolicy::default().map(e_ext);
        assert_eq!(fe_ext.message, crate::error::INTERNAL_ERROR_MESSAGE);
        assert_eq!(
            fe_ext.extensions.get("code"),
            Some(&Value::from(codes::INTERNAL_SERVER_ERROR))
        );
        assert_eq!(fe_ext.extensions.get("span"), Some(&Value::from("s-9")));

        // Public error inside nested InputObject preserves dotted path + BAD_USER_INPUT.
        let rep_pub = make_rep(Value::object([
            ("__typename", Value::from("Item")),
            ("sku", Value::from("pub")),
            ("nested", Value::object([("code", Value::from("pub"))])),
        ]));
        assert_bad_user_input(
            representation_field_ref::<FailingRefScalar>(&rep_pub, "Item", "sku").unwrap_err(),
            "representation for \"Item\" has invalid field \"sku\": bad ref scalar",
        );
        assert_bad_user_input(
            Box::<BoxedRep>::from_representation(&rep_pub).unwrap_err(),
            "representation for \"Item\" has invalid field \"nested.code\": bad scalar",
        );
    }
}
