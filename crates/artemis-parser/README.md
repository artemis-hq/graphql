# artemis-parser

A dependency-free GraphQL lexer, recursive-descent parser, AST and printer
for executable documents and SDL, tracking the current spec draft. Every
node carries a source span, errors carry line and column, and the parser
recovers to report several problems at once.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. The crate documentation has the API and a
tested example; the repository's `docs/` directory has the guides.

Artemis is at `0.2.0` (`0.x`): breaking API changes may still occur in minor releases.
