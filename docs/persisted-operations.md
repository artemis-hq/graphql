# Persisted operations and APQ

Artemis supports persisted GraphQL operations in two modes, both **off by
default** and built on the public `Instrumentation` hooks and `DocumentCache`:

1. **Automatic Persisted Queries (APQ)** — clients send a SHA-256 hash in
   `extensions.persistedQuery` and only upload the document text on a cache
   miss. Compatible with Apollo Client and Apollo Router (including router-to-subgraph
   APQ).
2. **Trusted operation store** — the server resolves pre-registered operations
   by ID (from a manifest file or a custom `OperationStore` trait), with
   **allow-list mode** on by default to reject arbitrary GraphQL documents
   before parsing.

Both modes work across `Server::execute`, `Server::subscribe`,
`Server::execute_incremental`, and all `artemis-axum` transports (HTTP POST,
HTTP GET, Server-Sent Events, and `graphql-transport-ws` WebSocket
subscriptions).

## Automatic Persisted Queries (APQ)

Enable APQ on `ServerBuilder` with `apq(ApqConfig)`:

```rust
use artemis_server::{
    ApqConfig, OrderedMap, Request, Server, Value, codes, sha256_hex,
};

let server = Server::builder()
    .sdl("type Query { hello(name: String = \"world\"): String! }")
    .query("hello", |ctx| {
        let name: String = ctx.arg("name")?;
        Ok(format!("Hello, {name}!"))
    })
    .apq(
        ApqConfig::new()
            .max_entries(1_024)
            .max_bytes(4 * 1024 * 1024)
            .max_document_bytes(64 * 1024),
    )
    .build()
    .unwrap();

let query = "query Greet($name: String) { hello(name: $name) }";
let hash = sha256_hex(query.as_bytes());
let apq_ext = || {
    let mut exts = OrderedMap::new();
    exts.insert(
        "persistedQuery".to_owned(),
        Value::object([
            ("version", Value::Int(1)),
            ("sha256Hash", Value::from(hash.as_str())),
        ]),
    );
    exts
};

artemis_test::block_on(async {
    // 1. Hash-only miss -> PersistedQueryNotFound.
    let miss = server.execute(Request::new("").extensions(apq_ext())).await;
    assert_eq!(
        miss.errors[0].extensions.get("code"),
        Some(&Value::from(codes::PERSISTED_QUERY_NOT_FOUND))
    );

    // 2. Client retries with query + hash -> verified, validated, registered, executed.
    let reg = server
        .execute(
            Request::new(query)
                .variable("name", "Ada")
                .extensions(apq_ext()),
        )
        .await;
    assert_eq!(reg.to_json_string(), r#"{"data":{"hello":"Hello, Ada!"}}"#);

    // 3. Subsequent hash-only requests reuse the cached validated AST.
    let hit = server
        .execute(
            Request::new("")
                .variable("name", "Grace")
                .extensions(apq_ext()),
        )
        .await;
    assert_eq!(hit.to_json_string(), r#"{"data":{"hello":"Hello, Grace!"}}"#);
});
```

### Wire protocol details

- **Request shape:** `extensions.persistedQuery = { "version": 1, "sha256Hash": "<64 hex chars>" }`,
  sent over POST JSON, GET query string (`?extensions=...`), SSE, or WebSocket
  `subscribe` payload. When `extensions.persistedQuery` (or `documentId`) is
  present, `query` may be omitted.
- **APQ negotiation errors (`HTTP 200 OK`):** `PersistedQueryNotFound`
  (`PERSISTED_QUERY_NOT_FOUND`) and `PersistedQueryNotSupported`
  (`PERSISTED_QUERY_NOT_SUPPORTED`) are returned by `artemis-axum` with HTTP
  `200 OK` and `Cache-Control: private, no-cache, must-revalidate`, matching
  Apollo Server and Apollo Router so proxies and client network layers do not
  cache or mask the retry/fallback signal.
- **Default-off router fallback:** When persisted operations are disabled (the
  default) and no installed instrumentation supplies documents
  (`Instrumentation::supplies_documents`),
  `artemis-axum` answers a hash-only `extensions.persistedQuery` request with
  `PersistedQueryNotSupported` (`200 OK`, `PERSISTED_QUERY_NOT_SUPPORTED`),
  allowing an Apollo Router with subgraph APQ enabled to fall back cleanly to
  sending full queries.
- **Hash mismatch and bad version (`HTTP 400`):** A `query` whose SHA-256
  digest does not match `sha256Hash` is rejected before parsing with
  `"provided sha does not match query"` (`PERSISTED_QUERY_HASH_MISMATCH`). Any
  `version` other than `1` is rejected with `"Unsupported persisted query version"`.
- **Mutations over GET (`HTTP 405`):** A GET request referencing a known
  persisted mutation (whether registered via APQ or stored in a trusted store)
  is rejected with `405 Method Not Allowed` and `Allow: POST`.

## Trusted operation store and allow-list mode

Use `TrustedOperationsConfig::allow_list` (strict allow-list) or
`TrustedOperationsConfig::permissive` (allow trusted IDs alongside arbitrary
queries) with either an `OperationManifest` or your own `OperationStore`
implementation:

```rust
use artemis_server::{
    OperationManifest, Request, Server, TrustedOperationsConfig, Value, codes,
};

let mut manifest = OperationManifest::new();
let hello_id = manifest.insert_hashed("query Hello($name: String) { hello(name: $name) }");

let server = Server::builder()
    .sdl("type Query { hello(name: String = \"world\"): String! secret: String! }")
    .query("hello", |ctx| {
        let name: String = ctx.arg("name")?;
        Ok(format!("Hello, {name}!"))
    })
    .query("secret", |_| Ok("classified"))
    .trusted_operations(TrustedOperationsConfig::allow_list(manifest))
    .build()
    .unwrap();

artemis_test::block_on(async {
    // Arbitrary document is rejected before lexing/parsing.
    let refused = server.execute(Request::new("{ secret }")).await;
    assert_eq!(
        refused.errors[0].extensions.get("code"),
        Some(&Value::from(codes::PERSISTED_QUERY_ONLY))
    );

    // Unknown ID returns a static error without echoing the ID.
    let unknown = server.execute(Request::new("").document_id("unknown")).await;
    assert_eq!(
        unknown.errors[0].extensions.get("code"),
        Some(&Value::from(codes::PERSISTED_QUERY_NOT_IN_LIST))
    );

    // Allowed operation succeeds via `documentId` (bare hex or GraphQL-over-HTTP
    // Appendix A `sha256:<hex>` prefix) or `extensions.persistedQuery`.
    let resp = server
        .execute(
            Request::new("")
                .document_id(format!("sha256:{hello_id}"))
                .variable("name", "Artemis"),
        )
        .await;
    assert_eq!(
        resp.to_json_string(),
        r#"{"data":{"hello":"Hello, Artemis!"}}"#
    );
});
```

### Allow-list policy on raw documents

In allow-list mode (`TrustedOperationsConfig::allow_list`), **every request
carrying a `query` string is rejected before parsing with `PersistedQueryOnly`,
even if the document text exactly matches a stored operation.** Clients must
reference trusted operations strictly by ID (`documentId` or
`extensions.persistedQuery`).

This choice gives two security guarantees:

1. **Parser isolation:** zero bytes of untrusted GraphQL are lexed or parsed.
2. **No raw-document probing:** a caller cannot submit candidate query texts
   (alone or paired with candidate IDs) to discover which documents exist in
   the trusted manifest.

Allow-list mode cannot be combined with APQ; `ServerBuilder::build` rejects
that combination at startup with `DiagnosticCode::InvalidPersistedOperations`.
If you want pre-registered operations *and* dynamic APQ during a migration, use
`TrustedOperationsConfig::permissive` together with
`apq`.

## Security properties

| Property | How Artemis enforces it |
|---|---|
| **Hash verification before parsing** | APQ verifies `sha256(query) == sha256Hash` in constant time in `on_request_start` before parsing begins. |
| **Registration only after validation** | APQ admits an entry in `wrap_validate` only after parsing, built-in GraphQL validation, `MaxDepthInstrumentation` / `MaxComplexityInstrumentation`, custom `PerRequest` validation hooks, and the built-in `max_depth` guard all succeed (and never when `ExecutionRequest::validate` is `false`). |
| **Bounded APQ memory & flood resistance** | By default APQ uses its own bounded `DocumentCache` (`max_entries`, `max_bytes`, `max_document_bytes`) with TinyLFU doorkeeper + Count-Min Sketch + CLOCK eviction. One-shot registration floods stop at the doorkeeper without evicting hot APQ entries, and normal non-APQ queries cannot evict APQ entries (use `ApqConfig::shared_cache` to opt into a single shared budget). |
| **Un-evictable trusted store** | `OperationManifest` entries and their lazily validated `Arc<ast::Document>` ASTs live in a fixed-size, server-local table (`OnceLock` per manifest entry) that client traffic can never evict. Custom `OperationStore` backends are never mutated or evicted by Artemis. |
| **Minimal error surface** | In allow-list mode, unknown and malformed IDs return the same static `PersistedQueryNotFound` (`PERSISTED_QUERY_NOT_IN_LIST`) error without echoing the ID, store size, or lookup details. Any request carrying a `query` returns `PersistedQueryOnly` before inspecting the store. |
| **Per-request validation & depth guard** | Following `ValidationCacheability`, custom `PerRequest` validation hooks (the default) and `ServerBuilder::max_depth` still run on every APQ and trusted-store hit. |

## Generating and loading manifests

`OperationManifest` reads two standard JSON formats without requiring serde:

1. **Apollo persisted query manifest v1** (`OperationManifest::from_apollo_json` /
   `from_apollo_file`), produced by `@apollo/generate-persisted-query-manifest`,
   Apollo Kotlin, and Apollo iOS:

   ```json
   {
     "format": "apollo-persisted-query-manifest",
     "version": 1,
     "operations": [
       {
         "id": "ecf4edb46db40b5132295c0291d62fb65d6759a9eedfa4d5d612dd5ec54a6b38",
         "body": "{__typename}",
         "name": "Typename",
         "type": "query"
       }
     ]
   }
   ```

2. **Flat ID-to-document JSON map** (`OperationManifest::from_id_map_json` /
   `from_id_map_file`), produced by Relay, GraphQL Yoga, and `gql.tada`:

   ```json
   {
     "ecf4edb46db40b5132295c0291d62fb65d6759a9eedfa4d5d612dd5ec54a6b38": "{__typename}"
   }
   ```

You can also generate an Apollo v1 manifest programmatically from Rust using
`OperationManifest::insert_hashed` and `OperationManifest::to_apollo_json`:

```rust
use artemis_server::OperationManifest;

let mut manifest = OperationManifest::new();
let id = manifest.insert_hashed("{__typename}");
assert_eq!(
    id,
    "ecf4edb46db40b5132295c0291d62fb65d6759a9eedfa4d5d612dd5ec54a6b38"
);

let json = manifest.to_apollo_json();
let reloaded = OperationManifest::from_apollo_json(&json).unwrap();
assert_eq!(reloaded.get(&id), Some("{__typename}"));
```

To back the trusted store with your own storage (for example a database
snapshot or hot-reloaded map), implement `OperationStore` and pass it to
`TrustedOperationsConfig::allow_list_store` or `permissive_store`.
