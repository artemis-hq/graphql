//! Internal runtime helpers used by `artemis-codegenerator` output.
//!
//! Not part of the public API (`#[doc(hidden)]`).

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use artemis_core::{ObjectField, OrderedMap, TypedObject, Value};
use futures_util::future::Either;

use crate::error::{Error, codes};
use crate::value::{AsFieldValue, FromValue, TakeFieldValue};

/// State machine for [`ReadyErr`]: yields `Err(Error)` once, then traps on re-poll.
enum ReadyErrState {
    Pending(Error),
    Done,
}

/// A future that resolves immediately to `Err(Error)` whose size is independent
/// of the `Ok` type `T` (unlike `std::future::Ready<Result<T, Error>>`).
pub struct ReadyErr<T> {
    state: ReadyErrState,
    _out: PhantomData<fn() -> T>,
}

impl<T> Unpin for ReadyErr<T> {}

impl<T> Future for ReadyErr<T> {
    type Output = Result<T, Error>;

    #[inline]
    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        match std::mem::replace(&mut self.get_mut().state, ReadyErrState::Done) {
            ReadyErrState::Pending(err) => Poll::Ready(Err(err)),
            ReadyErrState::Done => panic!("ReadyErr polled after completion"),
        }
    }
}

/// Lift synchronous setup (`Result<Fut, Error>`) into a single future without
/// an outer `async fn` state machine.
#[inline]
pub fn ready_or_fut<T, Fut>(res: Result<Fut, Error>) -> Either<ReadyErr<T>, Fut>
where
    Fut: Future<Output = Result<T, Error>> + Send,
{
    match res {
        Ok(fut) => Either::Right(fut),
        Err(err) => Either::Left(ReadyErr {
            state: ReadyErrState::Pending(err),
            _out: PhantomData,
        }),
    }
}

/// Materialize `fields` of `obj` into an [`OrderedMap`] in one pass without
/// per-field duplicate-key scans (shared helper for generated
/// `TypedObject::to_value_object`).
pub fn typed_to_map(obj: &dyn TypedObject, fields: &[&str]) -> OrderedMap<String, Value> {
    match Value::object(
        fields
            .iter()
            .map(|&k| (k, obj.field(k).map_or(Value::Null, ObjectField::into_value))),
    ) {
        Value::Object(map) => map,
        _ => unreachable!("Value::object always returns Value::Object"),
    }
}

/// Borrow a struct field as an [`ObjectField`] via [`AsFieldValue`].
#[inline]
pub fn field<T: AsFieldValue>(value: &T) -> ObjectField<'_> {
    value.as_field_value()
}

/// Move a struct field into a [`Value`] via [`TakeFieldValue`].
#[inline]
pub fn take<T: TakeFieldValue>(value: &mut T) -> Value {
    value.take_field_value()
}

/// Extract `T` by value from `Value::Typed(Arc<dyn TypedObject>)` without
/// cloning when `Arc` has a single strong owner, falling back to
/// `FromValue::from_value` otherwise.
#[inline]
pub fn from_owned_typed_or<T: TypedObject + FromValue + Clone + 'static>(
    value: Value,
) -> Result<T, Error> {
    if let Value::Typed(ref arc) = value
        && arc.as_any().is::<T>()
    {
        let Value::Typed(arc) = value else {
            unreachable!();
        };
        if let Ok(typed) = arc.into_any_arc().downcast::<T>() {
            return Ok(Arc::unwrap_or_clone(typed));
        }
        unreachable!("type checked via as_any().is::<T>()");
    }
    T::from_value(&value)
}

/// Decode a GraphQL enum from an [`ObjectField`] without allocating a `String`
/// on the `ObjectField::Enum` / `ObjectField::Str` fast path.
#[inline]
pub fn from_enum_field<T: FromValue>(
    field: ObjectField<'_>,
    parse: fn(&str) -> Result<T, Error>,
) -> Result<T, Error> {
    match field {
        ObjectField::Enum(s) | ObjectField::Str(s) => parse(s),
        ObjectField::Value(v) => T::from_value(v),
        ObjectField::Owned(v) => T::from_value(&v),
        other => T::from_value(&other.into_value()),
    }
}

/// Probe a federation key field by reference: returns `None` if absent (even
/// when `T` is `Option<_>`) or wrong type, without allocating an error.
#[inline]
pub fn try_key_field<T: FromValue>(object: &OrderedMap<String, Value>, field: &str) -> Option<T> {
    T::from_value(object.get(field)?).ok()
}

/// Probe and move a federation key field out of an owned representation map
/// without cloning `String` / `Id` / `Value` payloads.
#[inline]
pub fn try_take_key_field<T: FromValue>(
    object: &mut OrderedMap<String, Value>,
    field: &str,
) -> Option<T> {
    let slot = object.get_mut(field)?;
    let value = std::mem::replace(slot, Value::Null);
    T::from_owned_value(value).ok()
}

/// Key field `field`: present (even when nullable) and of the right type.
#[inline]
pub fn key_field<T: FromValue>(
    object: &OrderedMap<String, Value>,
    type_name: &str,
    field: &str,
) -> Result<T, Error> {
    match object.get(field) {
        Some(v) => T::from_value(v).map_err(|e| bad_field_error(type_name, field, &e)),
        None => Err(missing_key(type_name)),
    }
}

/// Owned variant of [`key_field`]: moves the field value out of `object`
/// before decoding via [`FromValue::from_owned_value`].
#[inline]
pub fn take_key_field<T: FromValue>(
    object: &mut OrderedMap<String, Value>,
    type_name: &str,
    field: &str,
) -> Result<T, Error> {
    match object.get_mut(field) {
        Some(slot) => {
            let v = std::mem::replace(slot, Value::Null);
            T::from_owned_value(v).map_err(|e| bad_field_error(type_name, field, &e))
        }
        None => Err(missing_key(type_name)),
    }
}

/// Decode a single already-located `@oneOf` input field value without a second
/// map lookup.
#[inline]
pub fn one_of_field<T: FromValue>(value: &Value, type_name: &str, field: &str) -> Result<T, Error> {
    T::from_value(value).map_err(|e| bad_field_error(type_name, field, &e))
}

/// Input field `field`, or `default` decoded through [`FromValue`] when absent.
#[inline]
pub fn input_field_or_default<T: FromValue>(
    object: &OrderedMap<String, Value>,
    type_name: &str,
    field: &str,
    default: fn() -> Value,
) -> Result<T, Error> {
    match object.get(field) {
        Some(v) => T::from_value(v).map_err(|e| bad_field_error(type_name, field, &e)),
        None => T::from_value(&default()),
    }
}

/// Ensure a `Value::Object` carries `__typename = typename` (avoiding a COW
/// clone when it already matches); `Value::Typed` passes through unchanged.
#[inline]
pub fn with_typename(value: Value, typename: &str) -> Value {
    match value {
        Value::Object(mut object) => {
            if object.get("__typename").and_then(Value::as_str) != Some(typename) {
                object.insert("__typename".to_owned(), Value::from(typename));
            }
            Value::Object(object)
        }
        other => other,
    }
}

#[cold]
#[inline(never)]
fn bad_field_error(type_name: &str, field: &str, err: &Error) -> Error {
    Error::new(format!("{type_name}.{field}: {err}")).with_code(codes::BAD_USER_INPUT)
}

/// Error for a representation without its key fields.
#[cold]
#[inline(never)]
pub fn missing_key(type_name: &str) -> Error {
    Error::new(format!(
        "representation of {type_name} does not contain its key fields"
    ))
    .with_code(codes::BAD_USER_INPUT)
}

/// Error for a `@oneOf` input object without exactly one field set.
#[cold]
#[inline(never)]
pub fn one_of_error(type_name: &str) -> Error {
    Error::new(format!("exactly one field of {type_name} must be set"))
        .with_code(codes::BAD_USER_INPUT)
}

/// Error for an interface or union value whose `__typename` is not a member.
#[cold]
#[inline(never)]
pub fn unknown_abstract_type(type_name: &str, found: Option<&str>) -> Error {
    Error::internal_message(format!("{found:?} is not a type of {type_name}"))
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::task::Waker;

    use super::*;

    #[test]
    fn ready_err_size_is_independent_of_ok_type_and_traps_repoll() {
        assert_eq!(
            std::mem::size_of::<ReadyErr<[u8; 256]>>(),
            std::mem::size_of::<ReadyErr<()>>()
        );
        let mut fut = ready_or_fut::<[u8; 256], std::future::Ready<Result<[u8; 256], Error>>>(Err(
            Error::new("boom"),
        ));
        let mut cx = Context::from_waker(Waker::noop());
        let Poll::Ready(Err(err)) = Pin::new(&mut fut).poll(&mut cx) else {
            panic!("expected immediate Err");
        };
        assert_eq!(err.to_string(), "boom");
        let repoll = catch_unwind(AssertUnwindSafe(|| Pin::new(&mut fut).poll(&mut cx)));
        assert!(repoll.is_err(), "re-polling completed ReadyErr must panic");
    }

    #[test]
    fn with_typename_preserves_matching_shared_object_and_inserts_when_missing() {
        let already = Value::object([
            ("__typename", Value::from("Book")),
            ("id", Value::from("1")),
        ]);
        let res = with_typename(already, "Book");
        assert_eq!(
            res.as_object().unwrap().get("__typename"),
            Some(&Value::from("Book"))
        );

        let missing = Value::object([("id", Value::from("1"))]);
        let res = with_typename(missing, "Book");
        assert_eq!(
            res.as_object().unwrap().get("__typename"),
            Some(&Value::from("Book"))
        );
    }

    #[test]
    fn from_owned_value_moves_owned_payloads_and_rejects_wrong_types() {
        assert_eq!(
            String::from_owned_value(Value::from("hello")).unwrap(),
            "hello"
        );
        assert!(String::from_owned_value(Value::Int(1)).is_err());

        assert_eq!(
            crate::Id::from_owned_value(Value::from("id-1"))
                .unwrap()
                .as_str(),
            "id-1"
        );
        assert_eq!(
            crate::Id::from_owned_value(Value::Int(42))
                .unwrap()
                .as_str(),
            "42"
        );
        assert!(crate::Id::from_owned_value(Value::Boolean(true)).is_err());

        assert_eq!(
            Option::<String>::from_owned_value(Value::Null).unwrap(),
            None
        );
        assert_eq!(
            Option::<String>::from_owned_value(Value::from("x"))
                .unwrap()
                .as_deref(),
            Some("x")
        );

        assert_eq!(
            Vec::<String>::from_owned_value(Value::List(vec![Value::from("a"), Value::from("b")]))
                .unwrap(),
            vec!["a".to_owned(), "b".to_owned()]
        );
        assert_eq!(
            Vec::<String>::from_owned_value(Value::from("single")).unwrap(),
            vec!["single".to_owned()]
        );
        assert!(Vec::<i32>::from_owned_value(Value::List(vec![Value::from("bad")])).is_err());

        let map_val = Value::object([("k", Value::Int(7))]);
        let map = OrderedMap::<String, Value>::from_owned_value(map_val).unwrap();
        assert_eq!(map.get("k"), Some(&Value::Int(7)));
        assert!(OrderedMap::<String, Value>::from_owned_value(Value::Null).is_err());

        assert_eq!(
            Value::from_owned_value(Value::Int(9)).unwrap(),
            Value::Int(9)
        );
    }

    #[test]
    fn key_and_enum_helpers_handle_fast_paths_and_fallbacks() {
        #[derive(Debug, PartialEq)]
        enum E {
            A,
        }
        impl E {
            fn from_name(s: &str) -> Result<Self, Error> {
                match s {
                    "A" => Ok(Self::A),
                    other => Err(Error::new(format!("unknown {other}"))),
                }
            }
        }
        impl FromValue for E {
            fn from_value(v: &Value) -> Result<Self, Error> {
                Self::from_name(crate::enum_value(v, "E")?)
            }
        }

        let mut map = OrderedMap::from_iter([
            ("a".to_owned(), Value::from("alpha")),
            ("b".to_owned(), Value::Int(5)),
        ]);
        assert_eq!(try_key_field::<String>(&map, "a").as_deref(), Some("alpha"));
        assert_eq!(try_key_field::<i32>(&map, "a"), None);
        assert_eq!(try_key_field::<String>(&map, "missing"), None);

        assert_eq!(
            try_take_key_field::<String>(&mut map, "a").as_deref(),
            Some("alpha")
        );
        assert_eq!(map.get("a"), Some(&Value::Null));
        assert_eq!(try_take_key_field::<i32>(&mut map, "b"), Some(5));
        assert_eq!(try_take_key_field::<i32>(&mut map, "missing"), None);

        let mut map2 = OrderedMap::from_iter([("k".to_owned(), Value::from("ok"))]);
        assert_eq!(take_key_field::<String>(&mut map2, "T", "k").unwrap(), "ok");
        assert!(take_key_field::<String>(&mut map2, "T", "k").is_err());

        assert_eq!(
            from_enum_field(ObjectField::Enum("A"), E::from_name).unwrap(),
            E::A
        );
        assert_eq!(
            from_enum_field(ObjectField::Str("A"), E::from_name).unwrap(),
            E::A
        );
        assert_eq!(
            from_enum_field(ObjectField::Owned(Value::Enum("A".into())), E::from_name).unwrap(),
            E::A
        );
        assert_eq!(
            from_enum_field(ObjectField::Value(&Value::Enum("A".into())), E::from_name).unwrap(),
            E::A
        );
        assert!(from_enum_field(ObjectField::Int(1), E::from_name).is_err());

        assert_eq!(
            one_of_field::<i32>(&Value::Int(3), "Choice", "n").unwrap(),
            3
        );
        assert!(one_of_field::<i32>(&Value::from("bad"), "Choice", "n").is_err());
    }
}
