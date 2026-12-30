# Errors

Resolvers return `Result<T, artemis_server::Error>`. An `Error` is either
public or internal:

- **Public errors** (`Error::new`) are meant for the client. Their message
  and extensions are sent as they are.
- **Internal errors** wrap any `std::error::Error` (`?` converts them).
  Their text can contain implementation details, so by default the client
  sees only `"Internal server error"` with `extensions.code` set to
  `INTERNAL_SERVER_ERROR`.

The server's error policy turns an internal error into a GraphQL error. It
tries the error and then each error in its `source()` chain against the
registered mappers. If none matches, the error goes to the
`on_internal_error` hook and is masked, or built by the
`fallback_error_mapper` if one is set.

```rust
use std::fmt;
use std::sync::{Arc, Mutex};

use artemis_server::{Error, FieldError, Server, ToFieldError, codes};
use artemis_test::{ExpectedError, Tester};

/// A domain error: mapped to a public GraphQL error with a code.
#[derive(Debug)]
struct NotFound(String);

impl fmt::Display for NotFound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "no product {:?}", self.0)
    }
}
impl std::error::Error for NotFound {}

impl ToFieldError for NotFound {
    fn to_field_error(&self) -> FieldError {
        FieldError::new(self.to_string()).with_extension("code", codes::NOT_FOUND.into())
    }
}

let logged = Arc::new(Mutex::new(Vec::new()));
let log = Arc::clone(&logged);
let server = Server::builder()
    .sdl("type Query { product(sku: ID!): String secret: String denied: String }")
    .map_error_impl::<NotFound>()
    .on_internal_error(move |e| log.lock().unwrap().push(e.to_string()))
    .query("product", |ctx| -> Result<String, Error> {
        Err(NotFound(ctx.arg("sku")?).into())
    })
    .query("secret", |_| -> Result<String, Error> {
        // Any std error: internal, masked.
        Err(std::io::Error::other("db password is hunter2").into())
    })
    .query("denied", |_| -> Result<String, Error> {
        Err(Error::new("not allowed").with_code(codes::FORBIDDEN))
    })
    .build()
    .unwrap();

let r = Tester::new(server).execute_blocking(r#"{ product(sku: "x") secret denied }"#);
r.assert_errors(&[
    ExpectedError::message(r#"no product "x""#).path("product").code("NOT_FOUND"),
    ExpectedError::message("Internal server error").path("secret").code("INTERNAL_SERVER_ERROR"),
    ExpectedError::message("not allowed").path("denied").code("FORBIDDEN"),
]);
assert!(!r.to_json_string().contains("hunter2"));
assert_eq!(*logged.lock().unwrap(), ["db password is hunter2"]);
```

- `map_error_impl::<E>()` registers a mapper for a type that implements
  `ToFieldError`. `map_error(|e: &E| ...)` does the same for types you do
  not own.
- `expose_internal_errors(true)` sends internal errors' `Display` text
  instead of masking it. Use it in development only. A
  `fallback_error_mapper` takes over the message and has to check the flag
  itself.
- `fallback_error_mapper(|ctx| ...)` customizes the `FieldError` returned for
  unmapped internal errors (`on_internal_error` still runs first, and per-type
  mappers and source-chain `FieldError` / `GraphQLError` values still take
  precedence). `ctx` is an `UnmappedErrorContext` carrying `ctx.error` and
  `ctx.expose_internal_errors`. The mapper replaces the default error
  completely, so set `extensions.code` in it if clients need one.
- `transform_field_error(|err, origin| ...)` runs in registration order on
  every `FieldError` the policy produces, after mapping and throw-site
  extension merging, with `origin` set to `ErrorOrigin::Public`,
  `ErrorOrigin::Mapped`, or `ErrorOrigin::UnmappedInternal`. Errors that never
  pass through the policy skip these hooks: those the executor creates itself
  (request errors, null in a non-null field, built-in scalar coercion,
  timeouts, `_entities` input or results the federation layer rejects) and `FieldError`s
  returned by `artemis-core`-level resolvers, `ScalarCoercer`s, and directive
  wirings.
- `artemis_server::codes` has the well-known codes (`BAD_USER_INPUT`,
  `NOT_FOUND`, `UNAUTHENTICATED`, `FORBIDDEN`, `INTERNAL_SERVER_ERROR`).
- Errors in deferred and streamed fields, entity resolvers, subscription
  events, and closure-based scalar coercions (`ServerBuilder::scalar` /
  `scalar_if_declared`) go through the same policy; `scalar_impl` coercers
  bypass it.
- In custom `FromValue`, `FromValueRef`, and `FromRepresentation`
  implementations, returning a public `Error::new(...)` produces a public
  `BAD_USER_INPUT` error decorated with the argument or dotted field path
  (across `Ctx::arg`, `Ctx::arg_ref`, `DirectiveSite::arg`, `input_field`,
  `representation_field`, and derived `InputObject` / `Representation`
  structs). Internal errors returned via `?` (where `Error::is_internal()` is
  `true`) remain internal and pass through those wrappers unchanged so they
  route through `ErrorPolicy` (`map_error`, `on_internal_error`,
  `fallback_error_mapper`, `transform_field_error`, `expose_internal_errors`)
  instead of leaking raw internal error text as `BAD_USER_INPUT`.
  `CustomScalar::from_scalar_value` follows the same rules. A `FieldError` or
  `GraphQLError` returned via `?` counts as internal here too: the client gets
  it as is, without the path or a default code. Return
  `Error::public(field_error)` instead to have it decorated. Decorating keeps
  only the message of a public error: its code becomes `BAD_USER_INPUT` and
  its other extensions are dropped.
- Entity loader keys follow the internal half of that rule. Key fields read by
  `entity_loader`, `#[entity(Type, key = ..., loader = L)]`, `#[entity_key]`
  parameters without a `#[rep]` key, and generated `*Key` types report a public
  conversion error as `representation of <Type> does not contain its key
  fields` (`BAD_USER_INPUT`), without the original message.
- `server.error_policy().map(...)` maps an error the same way outside a
  resolver, for example in a transport.

Field errors follow GraphQL null propagation. A failed non-null field
nulls its nearest nullable ancestor. Request errors (parse, validation,
variable coercion) produce a response with no `data`, which `artemis-axum`
answers with `400`.
