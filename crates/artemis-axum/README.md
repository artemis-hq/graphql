# artemis-axum

GraphQL transports on axum: GraphQL over HTTP (POST and GET,
`application/graphql-response+json`), Server-Sent Events, WebSocket
(`graphql-transport-ws`, feature `ws`), `multipart/mixed` incremental
delivery, request context hooks and an optional GraphiQL page.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. The crate documentation has the API and a
tested example; the repository's `docs/` directory has the guides.

Artemis is unreleased: this crate has not been published, and its API can
still change.
