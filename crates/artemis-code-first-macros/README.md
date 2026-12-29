# artemis-code-first-macros

Proc-macro crate for `artemis-code-first`: `#[object]`.

All six unified data-type derives (`SimpleObject`, `InputObject`, `Enum`,
`Scalar`, `Union`, `Interface`) live in `artemis-schema-first` and are
re-exported alongside `#[object]` by `artemis-code-first`. This is a lockstep
implementation detail of `artemis-code-first`; depend on `artemis-code-first`
directly.

Artemis is at `0.2.0` (`0.x`): breaking API changes may still occur in minor releases.
