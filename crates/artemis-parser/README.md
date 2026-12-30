# artemis-parser

A dependency-free GraphQL lexer, recursive-descent parser, AST and printer
for executable documents and SDL, tracking the current spec draft. Every
node carries a source span, errors carry line and column, and the parser
recovers to report several problems at once.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. See the
[guide index](https://github.com/artemis-hq/graphql/blob/main/docs/README.md)
and the
[performance guide](https://github.com/artemis-hq/graphql/blob/main/docs/performance.md).

Artemis is at `0.3.0` (`0.x`): breaking API changes may still occur in minor releases.
