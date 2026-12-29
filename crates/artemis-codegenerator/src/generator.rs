//! The build-script API: [`Generator`].

use std::borrow::Cow;
use std::path::{Component, Path, PathBuf};

use crate::config::Config;
use crate::emit::{Frame, emit};
use crate::error::{CodegenError, Diagnostic, Location};
use crate::model::Model;
use crate::output::write_if_changed;
use crate::plan::{SdlEmbed, plan};
use crate::source::{Source, Tracked, read_path};

/// The default file name in `OUT_DIR`.
///
/// ```
/// assert_eq!(artemis_codegenerator::DEFAULT_OUT_FILE, "artemis_schema.rs");
/// ```
pub const DEFAULT_OUT_FILE: &str = "artemis_schema.rs";

/// The default name of the module the generated code is wrapped in when
/// it is written to `OUT_DIR`.
///
/// ```
/// use artemis_codegenerator::{DEFAULT_MODULE, Generator};
///
/// let code = Generator::new().schema_str("s.graphql", "type Query { a: Int }").render()?;
/// assert!(code.contains(&format!("pub mod {DEFAULT_MODULE} {{")));
/// # Ok::<(), artemis_codegenerator::CodegenError>(())
/// ```
pub const DEFAULT_MODULE: &str = "schema";

#[derive(Debug, Clone)]
enum Input {
    Path(PathBuf),
    Text { name: String, text: String },
}

/// Generates Rust code from SDL in a build script.
///
/// Add schema files, directories or strings, configure the mapping with a
/// [`Config`], and call [`generate`](Generator::generate). By default the
/// code goes to `$OUT_DIR/artemis_schema.rs`, wrapped in `pub mod schema`,
/// for `include!`:
///
/// ```no_run
/// // build.rs
/// use artemis_codegenerator::{CodegenError, Config, Generator, ScalarType};
///
/// fn main() -> Result<(), CodegenError> {
///     Generator::new()
///         .schema("schema") // every .graphql/.graphqls/.gql file below it
///         .config(Config::new().scalar("DateTime", ScalarType::new("crate::DateTime")))
///         .generate()?;
///     Ok(())
/// }
/// ```
///
/// ```text
/// // src/lib.rs
/// include!(concat!(env!("OUT_DIR"), "/artemis_schema.rs"));
/// // now `schema::Product`, `schema::QueryResolvers`, `schema::register`, ...
/// ```
///
/// To commit the generated code instead, write it to a module file in the
/// crate with [`write_to`](Generator::write_to); it is rewritten only when
/// its content changes, and then replaced whole (written to a temporary
/// file next to it, which is renamed over it), so a build reading it
/// meanwhile never sees it half written. Declare it with `#[rustfmt::skip]`, so `cargo fmt`
/// leaves it as generated (the emitter's layout is close to, but not
/// exactly, rustfmt's, and a reformatted file would be rewritten by the
/// next build):
///
/// ```text
/// // src/lib.rs
/// #[rustfmt::skip]
/// mod schema;
/// ```
///
/// `generate` prints `cargo:rerun-if-changed` for every schema file and
/// directory it read — including directories, so adding a new SDL file to
/// one re-runs the build script (something a proc macro cannot track on
/// stable Rust) — even when generation fails, so fixing the schema
/// re-runs it.
#[derive(Debug, Clone, Default)]
#[must_use]
pub struct Generator {
    inputs: Vec<Input>,
    config: Config,
    target: OutputTarget,
    module: ModuleChoice,
}

/// Where generated code is written.
///
/// Models `Generator::out_file` and `Generator::write_to` as an explicit
/// state machine (see `spec/Options.tla`): repeating either option replaces
/// its previous value, while calling both in any order enters the absorbing
/// `Both` state, which `Generator::run` rejects with a configuration error.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
enum OutputTarget {
    /// `$OUT_DIR/artemis_schema.rs`, wrapped in `pub mod schema`.
    #[default]
    Default,
    /// `$OUT_DIR/<file_name>`, wrapped in `pub mod schema`.
    OutFile(String),
    /// `<path>`, emitted as a module file (no wrapping module).
    WriteTo(PathBuf),
    /// Both `out_file` and `write_to` were configured.
    Both,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum OutputTargetEvent {
    SetOutFile(String),
    SetWriteTo(PathBuf),
}

impl OutputTarget {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn transition(self, event: OutputTargetEvent) -> Self {
        match self {
            Self::Default => match event {
                OutputTargetEvent::SetOutFile(file_name) => Self::OutFile(file_name),
                OutputTargetEvent::SetWriteTo(path) => Self::WriteTo(path),
            },
            Self::OutFile(_) => match event {
                OutputTargetEvent::SetOutFile(file_name) => Self::OutFile(file_name),
                OutputTargetEvent::SetWriteTo(_) => Self::Both,
            },
            Self::WriteTo(_) => match event {
                OutputTargetEvent::SetOutFile(_) => Self::Both,
                OutputTargetEvent::SetWriteTo(path) => Self::WriteTo(path),
            },
            Self::Both => match event {
                OutputTargetEvent::SetOutFile(_) | OutputTargetEvent::SetWriteTo(_) => Self::Both,
            },
        }
    }

    /// The one place the output goes, or the diagnostic for `Both`.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn resolve(&self) -> Result<ResolvedTarget<'_>, Diagnostic> {
        match self {
            Self::Default => Ok(ResolvedTarget::OutDir(DEFAULT_OUT_FILE)),
            Self::OutFile(file_name) => Ok(ResolvedTarget::OutDir(file_name)),
            Self::WriteTo(path) => Ok(ResolvedTarget::WriteTo(path)),
            Self::Both => Err(Diagnostic::config(
                "`Generator::out_file` and `Generator::write_to` cannot both be set",
            )
            .help("use `out_file` to name a file in `OUT_DIR`, or `write_to` to write to a path")),
        }
    }
}

/// A validated output target ([`OutputTarget::resolve`] rejected `Both`).
#[derive(Debug, Clone, Copy)]
enum ResolvedTarget<'a> {
    OutDir(&'a str),
    WriteTo(&'a Path),
}

/// Whether the output is wrapped in a module.
#[derive(Debug, Clone, Default)]
enum ModuleChoice {
    /// `schema` for `OUT_DIR`, none for `write_to`.
    #[default]
    Default,
    Named(String),
    File,
}

/// What [`Generator::generate`] wrote.
///
/// ```no_run
/// // build.rs
/// use artemis_codegenerator::Generator;
///
/// let generated = Generator::new().schema("schema").write_to("src/schema.rs").generate()?;
/// if generated.written {
///     println!("cargo:warning=regenerated {}", generated.path.display());
/// }
/// # Ok::<(), artemis_codegenerator::CodegenError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Generated {
    /// The file written (or left unchanged).
    pub path: PathBuf,
    /// The generated source.
    pub code: String,
    /// `false` when the file already had this content and was not
    /// rewritten.
    pub written: bool,
    /// Every schema file and directory read, in the order read: what
    /// `generate` printed `cargo:rerun-if-changed` for.
    pub tracked: Vec<PathBuf>,
}

impl Generator {
    /// A generator with no schema and the default [`Config`].
    ///
    /// ```
    /// let generator = artemis_codegenerator::Generator::new();
    /// assert!(generator.render().is_err()); // no schema yet
    /// ```
    pub fn new() -> Self {
        Self::default()
    }

    /// Add an SDL file, or every `.graphql` / `.graphqls` / `.gql` file
    /// under a directory (recursively, in path order), merged like
    /// `artemis-server`'s `ServerBuilder::sdl_path`. Relative paths are
    /// relative to the current directory — the package root in a build
    /// script.
    ///
    /// ```no_run
    /// use artemis_codegenerator::Generator;
    ///
    /// let generator = Generator::new()
    ///     .schema("schema/inventory.graphql") // a file
    ///     .schema("schema/shared"); // a directory
    /// # let _ = generator;
    /// ```
    pub fn schema(mut self, path: impl AsRef<Path>) -> Self {
        self.inputs.push(Input::Path(path.as_ref().to_path_buf()));
        self
    }

    /// Add an SDL document from a string; `name` is used in diagnostics
    /// and as its name in the generated registration.
    ///
    /// ```
    /// use artemis_codegenerator::Generator;
    ///
    /// let code = Generator::new()
    ///     .schema_str("base.graphql", "type Query { a: Int }")
    ///     .schema_str("more.graphql", "extend type Query { b: Int }")
    ///     .render()?;
    /// assert!(code.contains("fn b(&self, ctx: &Ctx<'_>) -> Result<Option<i32>, Error>;"));
    /// # Ok::<(), artemis_codegenerator::CodegenError>(())
    /// ```
    pub fn schema_str(mut self, name: impl Into<String>, sdl: impl Into<String>) -> Self {
        self.inputs.push(Input::Text {
            name: name.into(),
            text: sdl.into(),
        });
        self
    }

    /// Use `config`.
    ///
    /// ```
    /// use artemis_codegenerator::{Config, Generator, ScalarType};
    ///
    /// let generator = Generator::new()
    ///     .schema_str("s.graphql", "scalar Url type Query { home: Url }")
    ///     .config(Config::new().scalar("Url", ScalarType::new("String")));
    /// assert!(generator.render().is_ok());
    /// ```
    pub fn config(mut self, config: Config) -> Self {
        self.config = config;
        self
    }

    /// The file name in `OUT_DIR` (default `artemis_schema.rs`). Cannot be
    /// combined with [`write_to`](Generator::write_to).
    ///
    /// ```no_run
    /// // build.rs: then `include!(concat!(env!("OUT_DIR"), "/inventory.rs"));`
    /// use artemis_codegenerator::Generator;
    ///
    /// Generator::new().schema("schema").out_file("inventory.rs").generate()?;
    /// # Ok::<(), artemis_codegenerator::CodegenError>(())
    /// ```
    pub fn out_file(mut self, file_name: impl Into<String>) -> Self {
        let target = std::mem::take(&mut self.target);
        self.target = target.transition(OutputTargetEvent::SetOutFile(file_name.into()));
        self
    }

    /// Write the code to `path` (relative to the package root in a build
    /// script) instead of `OUT_DIR`, as a module file (no wrapping module,
    /// unless [`module`](Generator::module) asks for one).
    ///
    /// ```no_run
    /// // build.rs: then `#[rustfmt::skip] mod schema;` in src/lib.rs
    /// use artemis_codegenerator::Generator;
    ///
    /// Generator::new().schema("schema").write_to("src/schema.rs").generate()?;
    /// # Ok::<(), artemis_codegenerator::CodegenError>(())
    /// ```
    pub fn write_to(mut self, path: impl AsRef<Path>) -> Self {
        let target = std::mem::take(&mut self.target);
        self.target = target.transition(OutputTargetEvent::SetWriteTo(path.as_ref().to_path_buf()));
        self
    }

    /// Wrap the code in `pub mod <name> { .. }` (the default for `OUT_DIR`
    /// output, with name `schema`).
    ///
    /// ```
    /// use artemis_codegenerator::Generator;
    ///
    /// let code = Generator::new()
    ///     .schema_str("s.graphql", "type Query { a: Int }")
    ///     .module("inventory")
    ///     .render()?;
    /// assert!(code.contains("pub mod inventory {"));
    /// # Ok::<(), artemis_codegenerator::CodegenError>(())
    /// ```
    pub fn module(mut self, name: impl Into<String>) -> Self {
        self.module = ModuleChoice::Named(name.into());
        self
    }

    /// Do not wrap the code in a module: the output is a module file with
    /// inner attributes (the default for [`write_to`](Generator::write_to)).
    ///
    /// ```
    /// use artemis_codegenerator::Generator;
    ///
    /// let code = Generator::new()
    ///     .schema_str("s.graphql", "type Query { a: Int }")
    ///     .module_file()
    ///     .render()?;
    /// assert!(code.contains("\n#![allow("));
    /// assert!(!code.contains("pub mod schema"));
    /// # Ok::<(), artemis_codegenerator::CodegenError>(())
    /// ```
    pub fn module_file(mut self) -> Self {
        self.module = ModuleChoice::File;
        self
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn module_name(&self, target: ResolvedTarget<'_>) -> Option<&str> {
        match &self.module {
            ModuleChoice::Named(name) => Some(name.as_str()),
            ModuleChoice::File => None,
            ModuleChoice::Default => match target {
                ResolvedTarget::WriteTo(_) => None,
                ResolvedTarget::OutDir(_) => Some(DEFAULT_MODULE),
            },
        }
    }

    /// Generate the code without writing it (for tests, or to inspect).
    ///
    /// ```
    /// use artemis_codegenerator::Generator;
    ///
    /// let code = Generator::new().schema_str("s.graphql", "type Query { a: Int }").render()?;
    /// assert!(code.starts_with("// @generated by artemis-codegenerator"));
    /// # Ok::<(), artemis_codegenerator::CodegenError>(())
    /// ```
    pub fn render(&self) -> Result<String, CodegenError> {
        self.run().1.map(|(code, _)| code)
    }

    /// Generate the code and write it (to `$OUT_DIR`, or the
    /// [`write_to`](Generator::write_to) path), printing
    /// `cargo:rerun-if-changed` lines when run by Cargo.
    ///
    /// ```no_run
    /// // build.rs
    /// use artemis_codegenerator::{CodegenError, Generator};
    ///
    /// fn main() -> Result<(), CodegenError> {
    ///     Generator::new().schema("schema").generate()?;
    ///     Ok(())
    /// }
    /// ```
    pub fn generate(&self) -> Result<Generated, CodegenError> {
        let in_build_script = std::env::var_os("OUT_DIR").is_some();
        let (tracked, rendered) = self.run();
        if in_build_script {
            for path in &tracked.paths {
                println!("cargo:rerun-if-changed={}", path.display());
            }
        }
        let (code, target) = rendered?;
        #[deny(clippy::wildcard_enum_match_arm)]
        let path = match target {
            ResolvedTarget::WriteTo(path) => path.to_path_buf(),
            ResolvedTarget::OutDir(file_name) => {
                let Some(dir) = std::env::var_os("OUT_DIR") else {
                    return Err(CodegenError::new(vec![
                        Diagnostic::config("OUT_DIR is not set").help(
                            "call `generate` from a build script, or write to a path with `Generator::write_to`",
                        ),
                    ]));
                };
                PathBuf::from(dir).join(file_name)
            }
        };
        let written = write_if_changed(&path, &code).map_err(|e| write_error(&path, e))?;
        Ok(Generated {
            path,
            code,
            written,
            tracked: tracked.paths,
        })
    }

    fn run(&self) -> (Tracked, Result<(String, ResolvedTarget<'_>), CodegenError>) {
        let mut sources = Vec::with_capacity(self.inputs.len());
        let mut tracked = Tracked::default();
        let mut diags = Vec::new();
        let mut io_source = None;
        for input in &self.inputs {
            match input {
                Input::Path(path) => {
                    read_path(path, &mut sources, &mut tracked, &mut diags, &mut io_source);
                }
                Input::Text { name, text } => sources.push(Source {
                    name: Cow::Borrowed(name.as_str()),
                    text: Cow::Borrowed(text.as_str()),
                    path: None,
                }),
            }
        }
        if sources.is_empty() && diags.is_empty() {
            diags.push(Diagnostic::config("no schema was added").help(
                "add SDL with `Generator::schema(path)` or `Generator::schema_str(name, sdl)`",
            ));
        }
        let resolved = self.target.resolve().map_err(|d| diags.push(d));
        if let ModuleChoice::Named(name) = &self.module {
            if !is_rust_ident(name) {
                diags.push(Diagnostic::config(format!(
                    "module(\"{name}\"): `{name}` is not a Rust identifier"
                )));
            } else if crate::naming::is_keyword(name) {
                diags.push(
                    Diagnostic::config(format!("module(\"{name}\"): `{name}` is a Rust keyword"))
                        .help("choose another module name"),
                );
            }
        }
        // Every problem is reported together, so a conflicting target is
        // rejected here with the others rather than where it is resolved.
        let target = match resolved {
            Ok(target) if diags.is_empty() => target,
            Ok(_) | Err(()) => {
                let err = match io_source {
                    Some(src) => CodegenError::with_source(diags, src),
                    None => CodegenError::new(diags),
                };
                return (tracked, Err(err));
            }
        };
        let (model, mut diags) = Model::build(&sources);
        if !diags.is_empty() {
            sort_by_source(&mut diags, &sources);
            return (tracked, Err(CodegenError::new(diags)));
        }
        let sdl = if self.config.embed_sdl {
            sources.iter().map(|s| Self::embed(s, target)).collect()
        } else {
            Vec::new()
        };
        let plan = match plan(&model, &sources, &self.config, sdl) {
            Ok(plan) => plan,
            Err(mut diags) => {
                sort_by_source(&mut diags, &sources);
                return (tracked, Err(CodegenError::new(diags)));
            }
        };
        let frame = Frame {
            module: self.module_name(target),
            sources: sources.iter().map(|s| s.name.as_ref()).collect(),
        };
        (tracked, Ok((emit(&plan, &frame), target)))
    }

    /// How the registration embeds `source`: a file with `include_str!` (by
    /// absolute path for `OUT_DIR`, by path relative to the output file for
    /// committed code), a string as a literal.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn embed<'a>(source: &'a Source<'a>, target: ResolvedTarget<'_>) -> SdlEmbed<'a> {
        let Some(path) = &source.path else {
            return SdlEmbed::Text {
                name: source.name.as_ref(),
                text: source.text.as_ref(),
            };
        };
        let absolute = absolute(path);
        let include = match target {
            ResolvedTarget::WriteTo(out) => {
                let dir = absolute_dir(out);
                relative(&dir, &absolute).unwrap_or(absolute)
            }
            ResolvedTarget::OutDir(_) => absolute,
        };
        SdlEmbed::File {
            name: source.name.as_ref(),
            include: include.to_string_lossy().replace('\\', "/"),
        }
    }
}

/// Order diagnostics as the sources were added, then by line and column;
/// configuration problems (no position) keep their order, after those.
fn sort_by_source(diags: &mut [Diagnostic], sources: &[Source<'_>]) {
    diags.sort_by_key(|d| match &d.location {
        Location::Sdl {
            source,
            line,
            column,
        } => (
            sources
                .iter()
                .position(|s| s.name.as_ref() == source.as_str())
                .unwrap_or(usize::MAX),
            *line,
            *column,
        ),
        _ => (usize::MAX, usize::MAX, usize::MAX),
    });
}

fn is_rust_ident(name: &str) -> bool {
    name != "_"
        && name
            .chars()
            .next()
            .is_some_and(|c| c.is_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_alphanumeric() || c == '_')
}

fn write_error(path: &Path, e: std::io::Error) -> CodegenError {
    CodegenError::with_source(
        vec![Diagnostic::new(
            Location::Output(path.display().to_string()),
            format!("cannot write the generated code: {e}"),
        )],
        e,
    )
}

fn absolute(path: &Path) -> PathBuf {
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().map_or_else(|_| path.to_path_buf(), |d| d.join(path))
    };
    normalize(&joined)
}

fn absolute_dir(file: &Path) -> PathBuf {
    let abs = absolute(file);
    abs.parent().map_or(abs.clone(), Path::to_path_buf)
}

/// Remove `.` and resolve `..` lexically.
fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for c in path.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push("..");
                }
            }
            other => out.push(other),
        }
    }
    out
}

/// `target` relative to directory `base` (both absolute and normalized).
fn relative(base: &Path, target: &Path) -> Option<PathBuf> {
    let base: Vec<_> = base.components().collect();
    let target: Vec<_> = target.components().collect();
    if base.first() != target.first() {
        return None;
    }
    let common = base.iter().zip(&target).take_while(|(a, b)| a == b).count();
    let mut out = PathBuf::new();
    for _ in common..base.len() {
        out.push("..");
    }
    for c in &target[common..] {
        out.push(c);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Table-driven conformance test pinning `OutputTarget::transition` to
    /// `spec/Options.tla` (`SetOutFile`, `SetWriteTo`) for every `(state, event)`
    /// pair and every sequence up to length `MaxSteps = 3`.
    #[test]
    fn output_target_transition_agrees_with_the_model() {
        fn walk(
            all_events: &[OutputTargetEvent],
            depth: usize,
            state: &OutputTarget,
            seen_out: bool,
            seen_write: bool,
            last_out: Option<&str>,
            last_write: Option<&Path>,
        ) {
            // `OutputTargetMatchesHistory` + `OutputTargetLaterReplacesEarlier`
            match (seen_out, seen_write) {
                (false, false) => assert_eq!(*state, OutputTarget::Default),
                (true, false) => {
                    assert_eq!(*state, OutputTarget::OutFile(last_out.unwrap().to_owned()));
                }
                (false, true) => {
                    assert_eq!(
                        *state,
                        OutputTarget::WriteTo(last_write.unwrap().to_path_buf())
                    );
                }
                (true, true) => assert_eq!(*state, OutputTarget::Both),
            }
            if depth == 3 {
                return;
            }
            for ev in all_events {
                let next = state.clone().transition(ev.clone());
                // `OutputTargetBothIsAbsorbing`
                if *state == OutputTarget::Both {
                    assert_eq!(next, OutputTarget::Both);
                }
                match ev {
                    OutputTargetEvent::SetOutFile(f) => {
                        walk(
                            all_events,
                            depth + 1,
                            &next,
                            true,
                            seen_write,
                            Some(f),
                            last_write,
                        );
                    }
                    OutputTargetEvent::SetWriteTo(p) => {
                        walk(
                            all_events,
                            depth + 1,
                            &next,
                            seen_out,
                            true,
                            last_out,
                            Some(p),
                        );
                    }
                }
            }
        }

        let states = [
            OutputTarget::Default,
            OutputTarget::OutFile("f1".into()),
            OutputTarget::WriteTo(PathBuf::from("p1")),
            OutputTarget::Both,
        ];
        let events = [
            OutputTargetEvent::SetOutFile("f2".into()),
            OutputTargetEvent::SetWriteTo(PathBuf::from("p2")),
        ];

        // Every (state, event) pair matches the TLA+ transition table.
        for state in &states {
            for event in &events {
                let next = state.clone().transition(event.clone());
                let expected = match (state, event) {
                    (
                        OutputTarget::Default | OutputTarget::OutFile(_),
                        OutputTargetEvent::SetOutFile(f),
                    ) => OutputTarget::OutFile(f.clone()),
                    (
                        OutputTarget::Default | OutputTarget::WriteTo(_),
                        OutputTargetEvent::SetWriteTo(p),
                    ) => OutputTarget::WriteTo(p.clone()),
                    (OutputTarget::OutFile(_), OutputTargetEvent::SetWriteTo(_))
                    | (OutputTarget::WriteTo(_), OutputTargetEvent::SetOutFile(_))
                    | (OutputTarget::Both, _) => OutputTarget::Both,
                };
                assert_eq!(next, expected, "state={state:?}, event={event:?}");
            }
        }

        // Exhaustive exploration of all sequences up to 3 builder calls
        // (matching `MaxSteps = 3`, `OutFiles = {"f1", "f2"}`, `WritePaths = {"p1", "p2"}`).
        let all_events = [
            OutputTargetEvent::SetOutFile("f1".into()),
            OutputTargetEvent::SetOutFile("f2".into()),
            OutputTargetEvent::SetWriteTo(PathBuf::from("p1")),
            OutputTargetEvent::SetWriteTo(PathBuf::from("p2")),
        ];

        walk(
            &all_events,
            0,
            &OutputTarget::Default,
            false,
            false,
            None,
            None,
        );
    }
}
