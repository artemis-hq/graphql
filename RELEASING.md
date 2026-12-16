# Releasing

A checklist for publishing the Artemis crates to crates.io (`MIT OR Apache-2.0`,
all crates published under the `artemis-*` prefix).

## Publish order

Publish in dependency order. Each crate's dependencies must be on
crates.io before it is uploaded:

1. `artemis-parser`
2. `artemis-dataloader`
3. `artemis-core`
4. `artemis-federation`
5. `artemis-server`
6. `artemis-macros-impl` (an exact `=` requirement from `artemis-schema-first` and `artemis-code-first-macros`)
7. `artemis-schema-first`
8. `artemis-code-first-macros` (an exact `=` requirement from `artemis-code-first`)
9. `artemis-code-first`
10. `artemis-codegenerator`
11. `artemis-axum`
12. `artemis-opentelemetry`
13. `artemis-test`

`artemis-bench`, `artemis-docs` and the four examples are
`publish = false`.

Dev-dependency cycles are broken with versionless path dependencies, which
`cargo package` drops. These are `artemis-server` / `artemis-federation` →
`artemis-test`. Keep them versionless. A versioned dev-dependency on a crate
that is published later makes the earlier crate fail to package.
(`artemis-server` does not depend on `artemis-schema-first`, so
`artemis-server` publishes first and `artemis-schema-first`'s dev-dependency
on `artemis-server` stays versioned.)

## Steps

1. Make sure `main` is green in CI, including the MSRV and documentation
   jobs.
2. Bump `version` in `[workspace.package]`, every `version = "…"` of the
   `artemis-*` entries in `[workspace.dependencies]` (including the exact `=`
   entries for `artemis-macros-impl` and `artemis-code-first-macros`), and
   `artemis-axum`'s optional dependency version in `crates/artemis-test/Cargo.toml`.
   All crates share one version. Then regenerate the codegen snapshots with
   `ARTEMIS_UPDATE_SNAPSHOTS=1 cargo test -p artemis-codegenerator --test snapshots`.
3. Move the `[Unreleased]` section of `CHANGELOG.md` under the new
   version and date, and add the compare link.
4. Check the packages:
   ```bash
   cargo package -p artemis-parser -p artemis-dataloader -p artemis-core \
     -p artemis-federation -p artemis-server -p artemis-macros-impl \
     -p artemis-schema-first -p artemis-code-first-macros -p artemis-code-first \
     -p artemis-codegenerator -p artemis-axum \
     -p artemis-opentelemetry -p artemis-test
   cargo publish --dry-run -p artemis-parser -p artemis-dataloader -p artemis-core \
     -p artemis-federation -p artemis-server -p artemis-macros-impl \
     -p artemis-schema-first -p artemis-code-first-macros -p artemis-code-first \
     -p artemis-codegenerator -p artemis-axum \
     -p artemis-opentelemetry -p artemis-test
   ```
   Both resolve workspace members locally, so they pass before anything is
   on crates.io. A dry run of a single crate whose dependencies are not
   published yet fails with "no matching package named …". That is
   expected.
5. Read `cargo package --list -p <crate>` for each crate. Benches are
   excluded because they need the unpublished `artemis-bench`. `spec/`
   (the TLA+ models), `tests/` and the README are included.
6. Tag the release commit (`vX.Y.Z`) and push the tag.
7. Publish in the order above, either one at a time
   (`cargo publish -p <crate>`) or all at once with the same multi-package
   `cargo publish` command as in step 4, without `--dry-run`.
8. Check the docs.rs builds. `artemis-axum`, `artemis-code-first` and
   `artemis-test` set `[package.metadata.docs.rs] all-features = true`, so
   their optional modules are documented. CI checks the same build
   (`cargo doc --all-features` with `-D warnings`).
