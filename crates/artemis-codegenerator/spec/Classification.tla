------------------------- MODULE Classification ---------------------------
\* Per-field classification: `classify` (src/classify.rs), the one
\* decision `Planner` takes per field, against what
\* artemis-server's startup verification requires by default
\* (crates/artemis-server/src/builder/verify.rs `check_required`, `is_external`,
\* `ResolverRequirements::default()`).
\*
\* One row per field:
\*   root       the field's parent is no root, or the query / mutation /
\*              subscription root
\*   args       the field declares arguments
\*   ext        the field carries the federation `@external` directive
\*              (under the name the schema gives it)
\*   federated  the schema is a federation subgraph (links the federation
\*              spec or uses `@key` / `@extends`): the same test in the
\*              generator (model.rs `federated`) and the server
\*              (sdl.rs `federation_detected`)
\*   mode       Config::resolver / resolver_async / property / list_stream /
\*              list_stream_async for the field (or `Type.*`, not for the
\*              list-stream modes), or none
\*   shape      the field's type: T!, T, [T!]!, [T]
\*   cycle      the field's named type is in its parent's strongly
\*              connected component of by-value containment
\* The outcome is what the generator emits for the field and which
\* builder calls the generated registration makes.

Roots == {"none", "query", "mutation", "subscription"}
Modes == {"none", "resolve", "async", "property", "stream", "streamAsync"}
StreamModes == {"stream", "streamAsync"}
Shapes == {"T!", "T", "[T!]!", "[T]"}

VARIABLES root, args, ext, federated, mode, shape, cycle,
          configError, role, isAsync, streamed, boxed, resolver, defaulted

vars == <<root, args, ext, federated, mode, shape, cycle,
          configError, role, isAsync, streamed, boxed, resolver, defaulted>>

IsList(s) == s \in {"[T!]!", "[T]"}

\* model.rs `finish`: `@external` means something only in a federation
\* subgraph (outside one the server treats it as any other directive).
GenExternal == ext /\ federated

\* `validate_config`: `property` on any root type is an error, and so is
\* a list-stream mode on a field that is not a list or of the
\* subscription root (whose fields are subscribe resolvers).
ConfigErr == \/ (mode = "property" /\ root # "none")
             \/ (mode \in StreamModes /\ (~IsList(shape) \/ root = "subscription"))

\* `classify`: every root field is a method (the subscription root too:
\* the server requires a subscribe resolver for each of its fields, so its
\* methods return the field's `EventStream` and are registered with
\* `ServerBuilder::subscription*` instead of `resolver*`; which builder call
\* is a registration detail, the role is the same), then the configured
\* mode, then "no arguments, or @external".
Role ==
    CASE root # "none" -> "method"
      [] mode \in {"resolve", "async"} \cup StreamModes -> "method"
      [] mode = "property" -> "struct"
      [] ~args \/ GenExternal -> "struct"
      [] OTHER -> "method"

Init ==
    /\ root \in Roots /\ args \in BOOLEAN /\ ext \in BOOLEAN /\ federated \in BOOLEAN
    /\ mode \in Modes /\ shape \in Shapes /\ cycle \in BOOLEAN
    /\ configError = ConfigErr
    /\ role = Role
    /\ isAsync = (Role = "method" /\ mode \in {"async", "streamAsync"})
    \* a list-stream method returns the stream of the list's items and is
    \* registered with `list_stream` / `list_stream_async`
    /\ streamed = (Role = "method" /\ mode \in StreamModes)
    \* find_boxes: a containment edge (a struct field, not a list) inside
    \* a component is boxed
    /\ boxed = (Role = "struct" /\ cycle /\ ~IsList(shape))
    /\ resolver = (Role = "method")
    \* `default_resolver` for property fields with arguments that
    \* are not @external
    /\ defaulted = (Role = "struct" /\ args /\ ~GenExternal)

Next == UNCHANGED vars
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* artemis-server: `is_external` only in a federated build.
ServerExternal == ext /\ federated
\* `check_required` with the default requirements (a list-stream resolver
\* counts as the field's resolver).
Required == ~ServerExternal /\ (root # "none" \/ args)
\* The server's verification of a `list_stream` registration: the field is
\* a list (`check_list`) and not of the subscription root
\* (`check_field_kind`).
ServerAcceptsStream == IsList(shape) /\ root # "subscription"

\* The generated registration passes the server's startup verification.
RequiredIsRegistered == ~configError => (Required => (resolver \/ defaulted))
\* Every configured mode is honoured (or rejected).
ModeHonoured ==
    ~configError =>
        /\ (mode \in {"resolve", "async"} => role = "method")
        /\ (mode = "property" => role = "struct")
        /\ (mode \in StreamModes => (role = "method" /\ streamed))
AsyncHonoured == role = "method" => (isAsync <=> mode \in {"async", "streamAsync"})
\* Only what the server accepts is registered with `list_stream*`, and
\* only when configured.
StreamAccepted == ~configError => (streamed => ServerAcceptsStream)
StreamOnlyConfigured == streamed => mode \in StreamModes
\* One registration per field.
NeverBoth == ~(resolver /\ defaulted)
\* A struct field is read from a parent value; roots have none.
StructHasParent == role = "struct" => root = "none"
\* Generated types have a finite size, and no box is needless.
FiniteSize == (role = "struct" /\ cycle /\ ~IsList(shape)) => boxed
NoNeedlessBox == boxed => (role = "struct" /\ cycle /\ ~IsList(shape))

ProbeMethod == ~(role = "method" /\ root = "none" /\ args)
ProbeAsync == ~(isAsync /\ root = "query")
ProbeDefaulted == ~defaulted
ProbeSubscription == ~(role = "method" /\ root = "subscription")
ProbeExternalStruct == ~(role = "struct" /\ ext /\ federated /\ args)
ProbeBoxed == ~boxed
ProbeStreamRoot == ~(streamed /\ root = "query" /\ isAsync)
ProbeStreamObject == ~(streamed /\ root = "none" /\ args)
ProbeStreamRejected == ~(configError /\ mode = "stream" /\ IsList(shape))
=============================================================================
