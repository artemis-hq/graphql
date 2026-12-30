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

`artemis-bench`, `artemis-docs`, `artemis-conformance-graphql-tla` and the
four examples are `publish = false`.

Dev-dependency cycles are broken with versionless path dependencies, which
`cargo package` drops. These are `artemis-server` → `artemis-schema-first` and
`artemis-server` / `artemis-federation` → `artemis-test`. Keep them
versionless. A versioned dev-dependency on a crate that is published later
makes the earlier crate fail to package. (`artemis-server` publishes before
`artemis-schema-first`, so `artemis-server`'s dev-dependency on
`artemis-schema-first` is versionless while `artemis-schema-first`'s
dev-dependency on `artemis-server` stays versioned.)

## Docs checklist

Before cutting a release, check that documentation matches the tree:

- Every `feat` change updates the relevant guide in `docs/` and
  `CHANGELOG.md` under `[Unreleased]`.
- `docs/specs.md` matches the TLA+ models in `crates/*/spec/*.tla`.
- Feature rows in `README.md` match `[features]` in `crates/*/Cargo.toml`.

## Steps

1. Make sure `main` is green in CI, including the MSRV and documentation
   jobs.
2. Bump `version` in `[workspace.package]`, every `version = "…"` of the
   `artemis-*` entries in `[workspace.dependencies]` (including the exact `=`
   entries for `artemis-macros-impl` and `artemis-code-first-macros`), and
   `artemis-axum`'s optional dependency version in `crates/artemis-test/Cargo.toml`.
   All crates share one version. Update the hard-coded version strings in
   `README.md`, `docs/*.md`, `crates/*/README.md`, and rustdoc Cargo snippets:
   ```bash
   rg -n 'artemis-[a-z-]+ = (\{[^}]*version = )?"[0-9]|Artemis is at `[0-9]|Status:\*\* `[0-9]' README.md docs/ crates/*/README.md crates/*/src/
   ```
   Then regenerate the codegen snapshots with
   `ARTEMIS_UPDATE_SNAPSHOTS=1 cargo test -p artemis-codegenerator --test suite snapshots`.
3. Move the `[Unreleased]` section of `CHANGELOG.md` under the new
   version and date, and add the compare link.
4. Check the packages (all 13 publishable crates in lockstep):
   ```bash
   cargo publish --workspace --dry-run
   ```
   (Or list every crate explicitly with `-p …` in dependency order.)
   This resolves workspace members locally and verifies every publishable
   crate — including `artemis-axum`, `artemis-opentelemetry`, and
   `artemis-test` — before anything is on crates.io. CI's `packaging` job
   runs it with `--no-verify` on every pull request (manifests, versioned
   dependencies, excludes and upload order; see the comment in `ci.yml`),
   so run the verifying dry run here after the version bump. A dry run of a
   single crate whose dependencies are not published yet fails with "no
   matching package named …". That is expected.
5. Read `cargo package --list -p <crate>` for each crate. Benches (which need
   the unpublished `artemis-bench`) and `spec/` (the TLA+ models, kept in the
   repository) are excluded; `tests/` and the README are included.
6. Tag the release commit (`vX.Y.Z`) and push the tag.
7. Publish all 13 crates in lockstep in one workspace upload:
   ```bash
   cargo publish --workspace
   ```
   Cargo publishes every non-`publish = false` workspace member in
   dependency order so `artemis-axum`, `artemis-opentelemetry`, and
   `artemis-test` can never drift behind the core crates. (You can still
   publish individually in the order above with `cargo publish -p <crate>`
   if resuming a partial upload.)
8. Check the docs.rs builds. `artemis-core`, `artemis-server`,
   `artemis-axum`, `artemis-code-first`, `artemis-opentelemetry`, and
   `artemis-test` set `[package.metadata.docs.rs] all-features = true`, so
   their optional modules and features are documented. CI checks the same
   build (`cargo doc --all-features` with `-D warnings`).
