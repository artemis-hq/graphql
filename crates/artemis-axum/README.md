# artemis-axum

GraphQL transports on axum: GraphQL over HTTP (POST and GET,
`application/graphql-response+json`), Server-Sent Events, WebSocket
(`graphql-transport-ws`, feature `ws`), `multipart/mixed` incremental
delivery, request context hooks and an optional GraphiQL page.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. See the
[HTTP, context and auth guide](https://github.com/artemis-hq/graphql/blob/main/docs/http-and-context.md)
and the
[subscriptions guide](https://github.com/artemis-hq/graphql/blob/main/docs/subscriptions.md).

Artemis is at `0.3.0` (`0.x`): breaking API changes may still occur in minor releases.
