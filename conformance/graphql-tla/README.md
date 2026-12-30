# graphql-tla conformance adapter

An adapter that lets the [graphql-tla](https://github.com/JoviDeCroock/graphql-tla)
conformance kit drive `artemis-server`. The kit holds TLA+ references for
§2–§7 of the GraphQL specification (September 2026) and checks an
implementation's answers against them. It also holds a reference for the
incremental delivery proposal, `@defer` and `@stream`
([graphql-spec#1110](https://github.com/graphql/graphql-spec/pull/1110)),
described in the kit's `docs/incremental-delivery.md`. Its protocol is newline-delimited
JSON on stdin and stdout, described in the kit's `docs/conformance.md` and
`docs/kit-areas.md`.

The crate is not published and nothing depends on it.

## Running the kit

The kit needs Node 22 or later. `@0no-co/graphql-tla` is pinned in
`package.json` and `package-lock.json` (with integrity hashes) and installed
with `npm ci`.

The pin is not a published release. It is the source tarball of commit
`f9a1971` on `main` (which merges
[graphql-tla#10](https://github.com/JoviDeCroock/graphql-tla/pull/10),
incremental delivery, along with the follow-up review fixes and `Float`
coercion vectors), since no npm release has been published after `0.1.0`.
Move the pin to a published version once one has it.

Run all six areas in strict mode with one command:

```bash
./conformance/graphql-tla/run.sh
```

Or pass specific areas, and optionally write `--report` JSON files:

```bash
./conformance/graphql-tla/run.sh parse schema
./conformance/graphql-tla/run.sh --report-dir target/graphql-tla-reports
```

`run.sh` installs the pinned kit via `npm ci` when needed, builds
`artemis-graphql-tla-adapter` in release mode (pass `--no-build` to skip), and
runs each requested area with `--strict`. Each area exits non-zero when a MUST
or SHOULD fails, and `run.sh` also fails the execution area when an
incremental delivery check fails (below); `run.sh` runs every requested area so all failures appear in
the output and exits non-zero if any failed.

The `conformance` job in `.github/workflows/ci.yml` runs the same script on
every pull request and push to `main`, uploading the `--report` JSON files as a
build artifact on failure.

## Current results

All six areas pass with `--strict` against the pinned kit (September 2026
profile):

| Area | Result | Notes |
|---|---|---|
| `execution` | 7754 / 7754 | 36 subscription streams; `parentValue` tested (42,038 cases); incremental delivery (below); 163 negative controls |
| `validate` | 3357 / 3357 | 31 rules; 13 unspecified not graded; 15 negative controls |
| `parse` | 2832 / 2832 | 15 lone-surrogate vectors not graded; 32 negative controls |
| `schema` | 501 / 501 | 62 / 62 checks; 4 unspecified not graded; 1015 negative controls |
| `introspect` | 71 / 71 | September 2026 profile; 353 negative controls |
| `coerce` | 2227 / 2227 | `absent-vs-null`, `nested-fields`, `subscription-source`, `request-extensions`; 19 lone-surrogate vectors not graded; 38,024 negative controls |

### Incremental delivery

The adapter claims `incremental-defer` and `incremental-stream`, so the
execution area also runs the kit's 18 `defer*` and `stream*` fixtures that
need nothing else (`deferFragmentArguments` also needs `fragment-arguments`
and is skipped). The kit checks every incremental stream Artemis answers with
against `Incremental.tla`. All of them pass: 17,222 cases under
`incrementalDefer` and 11,554 under `incrementalStream`.

Both checks are informational in the kit, because the proposal is in no
release of the specification: the kit prints a failure there and writes it to
the report, but exits 0, even with `--strict`. Artemis implements the
proposal, so `run.sh` reads the execution report and fails when either check
has a failing case.

What the kit's fixtures do not reach is listed in its
`docs/incremental-delivery.md`: `@defer` and `@stream` in mutations, a source
of items that fails or never ends, a client that cancels, and the proposal's
validation rules.

## How the adapter maps the protocol

- **Execution.** For each schema the adapter builds a `Server` from the SDL
  and registers one resolver on every field of every object type. The
  resolver finds its execution in the request data, reports `call` (with the
  `parent` token read from `ctx.parent_field_value` when `parent-values` is
  active), and waits on a oneshot channel that the kit's `settle` completes.
  Root values are passed via `Request::root_value`, subscription events carry
  the event's token, and resolved objects are `Value::object` with
  `__typename` (so abstract types resolve through Artemis's default type
  resolution) and the object's token.
- **Incremental delivery.** A query or mutation whose document has a
  `@defer` or a `@stream` runs through `Server::execute_incremental`, on a
  server built with `incremental_delivery(true)`: the kit's SDL does not
  declare the directives. The first result is the `response`. If it says
  `hasNext: true`, each later result is an `update` and the end of the stream
  is `done`. Every other document runs on a server without the directives.
- **Scheduling.** Everything runs on one thread, on a small executor in
  `src/executor.rs`. Only a message from the kit can wake a task, so once no
  task is woken the engine is blocked on the kit and the adapter says
  `idle`.
- **Subscriptions.** A root subscription field gets a subscribe resolver
  whose stream the kit drives, and a `subscription_event` step that is the
  root `call` of each event. The kit's `fail` is an `Err` item of the source
  stream. The client cancels by closing the `ResponseStream`.
- **Parse.** `parse_executable`, `parse_type_system` or `parse`, by the
  grammar the kit names. Artemis has one type system grammar, so for
  `typeSystem` the adapter also refuses documents that hold an extension.
- **Schema, validate, introspect.** A `Server` built from the SDL with no
  resolvers and `Requirements::none()`. `validate` runs
  `artemis_core::validation::validate` on its schema.
- **Coerce.** A `Server` built from the SDL with resolvers on every object
  field that record `path` and `ctx.args()` (returning `"ok"`, `{}` or
  `[{}, {}]` by return type) and subscription source resolvers that record
  `sourceCalls` and either yield one event or return an error. Requests pass
  raw `variables` and `extensions` parsed by `artemis_core::json::parse`
  through `Server::execute` or `Server::subscribe` (validating mode, with
  `absent-vs-null`, `nested-fields`, `subscription-source` and
  `request-extensions`).
- **Crashes.** A panic while answering a vector is reported as `error`,
  which the kit counts as a crash.

## Not covered

- **`deferred-items`.** A list's items come with the list's `settle`.
- **`error-propagation-off`, `fragment-arguments`.** Artemis has neither.
- **`exact-numbers`.** `artemis_core::json` stores numbers as `i64` / `f64`,
  so big JSON numbers are graded under `jsonNumbers`.
- **Lone surrogates.** Artemis's JSON parser refuses them, so the adapter
  answers those vectors with `unsupported` and they are not graded.
- **The `coordinate` area.** `artemis-parser` parses schema coordinates, but
  `artemis-core` has no coordinate resolution API yet.
