# Scalars and directives

## Built-in scalar mapping

All four tiers — the runtime API (`artemis-server`), `artemis-schema-first`,
`artemis-codegenerator`, and `artemis-code-first` — share one Rust mapping for
GraphQL's built-in scalars, so one domain struct can be used across tiers:

| GraphQL scalar | Runtime (`artemis-server`) | Macros (`artemis-schema-first`) | Codegen (`artemis-codegenerator`) | Code-first (`artemis-code-first`) |
|---|---|---|---|---|
| `Boolean` | `bool` | `bool` | `bool` | `bool` |
| `Int` | `i32`, `i64`, `u32`, `u64`, `usize` | `i32`, `i64`, `u32`, `u64`, `usize` | `i32` default; `Config::scalar`, `Config::field_type`, `Config::arg_type` for `i32`, `i64`, `u32`, `u64`, `usize` | `i32`, `i64`, `u32`, `u64`, `usize` |
| `Float` | `f64` | `f64` (outputs also accept the five `Int` types) | `f64` | `f64` |
| `String` | `String`, `Arc<str>` (`Value::SharedStr`); `&str` / `Cow<'_, str>` on output (`&str` via `FromValueRef`) | `String`, `Arc<str>`, `&str`, `Cow<'_, str>` | `String` default; `Config::scalar`, `Config::field_type`, `Config::arg_type` for `Arc<str>` | `String`, `Arc<str>`; `&str` / `Cow<'_, str>` on output |
| `ID` | `Id`, `String` | `Id`, `String` (outputs also accept the five `Int` types) | `String` default; `Config::scalar("ID", ScalarType::new("artemis_server::Id"))`, `Config::field_type`, `Config::arg_type` for `Id` | `Id` (`String` emits GraphQL `String`) |

### `ID` and `artemis_server::Id`

`artemis_server::Id` (re-exported as `artemis_code_first::Id`) is a
zero-overhead newtype around `String`. It is accepted for SDL `ID` as an
argument, output field, input-object field, and federation `@key` in every
tier; `String` stays accepted for `ID` in all schema-first tiers too. `Id`
adds no heap allocations over `String` (`IntoValue` moves the inner `String`,
`AsFieldValue` borrows `&str`, and `TakeFieldValue` moves it out via
`std::mem::take`), and `FromValue` accepts both strings and integers to match
GraphQL `ID` coercion.

### `Int` range and error rules

GraphQL `Int` is a signed 32-bit integer (`i32::MIN..=i32::MAX`). Every tier
accepts the exact same five Rust integer types — `i32`, `i64`, `u32`, `u64`,
and `usize` — in both input and output positions (narrower or other integer
primitives such as `i8`, `i16`, `u8`, `u16`, and `isize` are rejected).

Out-of-range values produce the same error in every tier:

- **Input outside `i32`**: rejected by GraphQL input coercion before any
  resolver runs (`Int cannot represent non 32-bit signed integer value: <n>`).
- **Negative input for `u32`, `u64`, or `usize`**: rejected by `FromValue`
  with `BAD_USER_INPUT` (`expected non-negative Int, found Int`, prefixed with
  `argument "<name>": ` for field arguments or `<Type>.<field>: ` for input
  fields).
- **Output outside `i32`**: any value from `i64`, `u32`, `u64`, or `usize`
  outside `i32::MIN..=i32::MAX` (values above `i64::MAX` saturate to
  `i64::MAX` first) fails leaf serialization with
  `Int cannot represent non 32-bit signed integer value: <n>`.

```rust
use artemis_server::{Id, Server};
use artemis_test::{ExpectedError, Tester};

let server = Server::builder()
    .sdl("type Query { item(id: ID!, limit: Int!): ID! count: Int }")
    .query("item", |ctx| {
        let id: Id = ctx.arg("id")?;
        let _limit: usize = ctx.arg("limit")?;
        Ok(id)
    })
    .query("count", |_| Ok(i64::from(i32::MAX) + 1))
    .build()
    .unwrap();
let tester = Tester::new(server);

tester
    .execute_blocking(r#"{ item(id: "p1", limit: 5) }"#)
    .assert_data(r#"{"item":"p1"}"#);
tester
    .execute_blocking(r#"{ item(id: "p1", limit: -1) }"#)
    .assert_error(
        ExpectedError::message(r#"argument "limit": expected non-negative Int, found Int"#)
            .code("BAD_USER_INPUT"),
    );
tester
    .execute_blocking("{ count }")
    .assert_error(ExpectedError::message_containing(
        "Int cannot represent non 32-bit signed integer value: 2147483648",
    ));
```

## Custom scalars

By default (`Requirements::scalars` is `false`), a custom scalar declared in
the SDL without a registered coercion passes values through unchanged. To
require a coercion for every declared custom scalar (failing `build` with
`DiagnosticCode::MissingScalar`), enable `Requirements::scalars`:

```rust
use artemis_server::{DiagnosticCode, Requirements, Server};

let err = Server::builder()
    .sdl("scalar Money type Query { amount: Money }")
    .requirements(Requirements { scalars: true, ..Default::default() })
    .query("amount", |_| Ok(Option::<i64>::None))
    .build()
    .unwrap_err();
assert!(err.diagnostics.iter().any(|d| d.code == DiagnosticCode::MissingScalar));
```

`scalar` takes two functions. `serialize` turns the value a
resolver produced into the wire value. `parse` turns an input (a literal or
a variable) into the value resolvers receive:

```rust
use artemis_server::{Error, Server, Value, codes};
use artemis_test::{ExpectedError, Tester};

fn serialize(v: &Value) -> Result<Value, Error> {
    match v {
        Value::Int(cents) => Ok(Value::from(format!("{}.{:02}", cents / 100, cents % 100))),
        _ => Err(Error::internal_message("Money is stored as cents")),
    }
}

fn parse(v: &Value) -> Result<Value, Error> {
    let s = v.as_str().ok_or_else(|| Error::new("Money must be a string"))?;
    let (whole, cents) = s.split_once('.').ok_or_else(|| Error::new("Money needs two decimals"))?;
    let cents = whole.parse::<i64>().ok().zip(cents.parse::<i64>().ok())
        .map(|(w, c)| w * 100 + c)
        .ok_or_else(|| Error::new(format!("invalid Money {s:?}")).with_code(codes::BAD_USER_INPUT))?;
    Ok(Value::Int(cents))
}

let server = Server::builder()
    .sdl("scalar Money type Query { double(amount: Money!): Money! }")
    .scalar("Money", serialize, parse)
    .query("double", |ctx| Ok(ctx.arg::<i64>("amount")? * 2))
    .build()
    .unwrap();
let tester = Tester::new(server);

tester.execute_blocking(r#"{ double(amount: "1.25") }"#).assert_data(r#"{"double":"2.50"}"#);
tester
    .execute_blocking(r#"{ double(amount: "lots") }"#)
    .assert_request_error()
    .assert_error(ExpectedError::message_containing("Money needs two decimals"));
```

`scalar_impl` takes an `artemis_core::ScalarCoercer` implementation instead.
For shared bootstrap libraries that register common scalars without knowing
which ones a subgraph declares, `scalar_if_declared` and
`scalar_impl_if_declared` install a scalar only if the SDL declares
`scalar <name>` (silently skipping absent names; an explicit `scalar` or
`scalar_impl` overrides a conditional registration regardless of order).

### `CustomScalar` and `#[derive(Scalar)]`

`#[derive(Scalar)]` (from `artemis-schema-first` or `artemis-code-first`)
derives value conversions and schema metadata, and generates `register_scalar`
for `ServerBuilder::register` (or auto-registers the coercer in a code-first
`Schema`). It supports three coercion and direction options:

- `#[graphql(coercer = MyCoercer)]` (or `#[graphql(serialize = f, parse = g)]`):
  binds a `ScalarCoercer` (or pair of functions) to a single-field newtype.
- `#[graphql(custom)]`: delegates conversions and coercion to an
  `artemis_server::CustomScalar` implementation (`NAME`, `to_value`, optional
  `into_value_owned`, `from_scalar_value`, `coercer`), allowing any struct —
  not just single-field newtypes — to be a custom scalar.
- `#[graphql(output_only)]`: omits `FromValue` and `InputType` so the scalar
  can only appear in output positions.

The codegenerator's `ScalarType::coercion` registers the same coercer calls.

### JSON scalar

`artemis_server::JsonCoercer` is a built-in `ScalarCoercer` accepting any
JSON-representable GraphQL value (in variables, outputs, and inline literals)
and rejecting `Value::Enum`, non-finite floats, and unresolved variables. Pair
it with `#[derive(Scalar)]` around `artemis_server::Value` with no extra
features:

```rust
use artemis_schema_first::Scalar;
use artemis_server::{JsonCoercer, Server, Value};
use artemis_test::Tester;

#[derive(Scalar)]
#[graphql(name = "JSON", coercer = JsonCoercer)]
struct Json(Value);

let server = Server::builder()
    .sdl("scalar JSON type Query { echo(input: JSON!): JSON! }")
    .register(Json::register_scalar)
    .query("echo", |ctx| ctx.arg::<Json>("input"))
    .build()
    .unwrap();

Tester::new(server)
    .execute_blocking(r#"{ echo(input: { ok: true, n: 3 }) }"#)
    .assert_data(r#"{"echo":{"ok":true,"n":3}}"#);
```

To wrap `serde_json::Value` (`struct Json(pub serde_json::Value)`) or convert
between `artemis_core::Value` and `serde_json::Value`, enable the
off-by-default `serde-json` feature on `artemis-server` (which enables
`artemis-core/serde-json`):

```toml
[dependencies]
artemis-server = { version = "0.2.0", features = ["serde-json"] }
artemis-schema-first = "0.2.0"
```

## Directives

A `DirectiveWiring` registered for `@name` runs once at build time for
every object field site the directive applies to. That covers fields that
carry it (`FIELD_DEFINITION`), arguments on those fields (`ARGUMENT_DEFINITION`,
where `site.argument` is `Some(&InputValueDef)`), and every field of an object
type that carries it (`OBJECT`). The wiring returns the resolver to use,
usually the given one wrapped. `MapResult` post-processes a result:

```rust
use std::sync::Arc;

use artemis_core::FieldResolver;
use artemis_server::{DirectiveSite, MapResult, Server, Value};
use artemis_test::Tester;

let server = Server::builder()
    .sdl(r#"
        directive @upper on FIELD_DEFINITION
        type Query { name: String @upper plain: String }
    "#)
    .directive("upper", |_site: &DirectiveSite<'_>, inner: Arc<dyn FieldResolver>| {
        let wrapped: Arc<dyn FieldResolver> = Arc::new(MapResult::new(inner, |result| {
            result.map(|v| match v {
                Value::String(s) => Value::String(s.to_uppercase()),
                other => other,
            })
        }));
        Ok(wrapped)
    })
    .query("name", |_| Ok("ada"))
    .query("plain", |_| Ok("ada"))
    .build()
    .unwrap();

Tester::new(server)
    .execute_blocking("{ name plain }")
    .assert_data(r#"{"name":"ADA","plain":"ada"}"#);
```

At runtime, wrappers execute on request entry in deterministic order:
`OBJECT` -> `ARGUMENT_DEFINITION` (in argument and directive declaration
order) -> `FIELD_DEFINITION` -> field resolver (and exit in reverse order).
Several `OBJECT` or `FIELD_DEFINITION` directives on one site enter in
reverse declaration order (the first-declared wraps innermost). On a root
subscription field the wrappers run around the per-event resolver; the
subscribe resolver sees the arguments as requested.
An argument-level wrapper can asynchronously translate or rewrite
`ctx.arguments` and delegate with `ResolveContext::with_arguments`:

```rust
use std::sync::Arc;

use artemis_core::{FieldResolver, ResolveContext, ResolveFuture};
use artemis_server::{DirectiveSite, DirectiveTarget, Server, Value};
use artemis_test::Tester;

struct SkuRewriter {
    arg_name: String,
    inner: Arc<dyn FieldResolver>,
}

impl FieldResolver for SkuRewriter {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        ResolveFuture::pending(async move {
            std::future::ready(()).await;
            let mut rewritten = ctx.arguments.clone();
            if let Some(display_sku) = rewritten.get(&self.arg_name).and_then(Value::as_str) {
                rewritten.insert(
                    self.arg_name.clone(),
                    Value::from(format!("internal:{display_sku}")),
                );
            }
            self.inner.resolve(ctx.with_arguments(&rewritten)).await
        })
    }
}

let server = Server::builder()
    .sdl(r#"
        directive @sku on ARGUMENT_DEFINITION
        type Query { productExperience(displaySku: String! @sku): String! }
    "#)
    .directive("sku", |site: &DirectiveSite<'_>, inner| {
        let Some(arg) = site.argument.filter(|_| site.location == DirectiveTarget::ArgumentDefinition) else {
            return Err(format!("@sku only supports arguments, not {}", site.coordinate()));
        };
        Ok(Arc::new(SkuRewriter {
            arg_name: arg.name.clone(),
            inner,
        }) as Arc<dyn FieldResolver>)
    })
    .query("productExperience", |ctx| ctx.arg::<String>("displaySku"))
    .build()
    .unwrap();

Tester::new(server)
    .execute_blocking(r#"{ productExperience(displaySku: "ABC-1") }"#)
    .assert_data(r#"{"productExperience":"internal:ABC-1"}"#);
```

A wiring that returns `Err(message)` rejects the site, and the build fails
with a `DiagnosticCode::DirectiveWiringFailed` diagnostic. Wirings cover the
`FIELD_DEFINITION`, `ARGUMENT_DEFINITION`, and `OBJECT` locations only.
Directives on other locations are kept in the schema (`Schema::type_def(..)`
and the applied directives on each definition) but nothing is wired for them.
