//! Filesystem loading for GraphQL SDL files and directories.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use crate::diagnostics::{Diagnostic, DiagnosticCode};

/// One SDL text and the optional name used in diagnostics (a file path or
/// caller-provided name; unnamed `.sdl(...)` sources lazily format `"sdl #n"`
/// only when a syntax error is reported).
#[derive(Debug, Clone)]
pub(crate) struct SdlSource {
    pub(crate) name: Option<String>,
    pub(crate) text: String,
}

fn is_sdl_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| matches!(e, "graphql" | "graphqls" | "gql"))
}

fn collect_dir_entries(
    dir_display: &str,
    entries: impl IntoIterator<Item = std::io::Result<PathBuf>>,
    errors: &mut Vec<Diagnostic>,
) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for entry in entries {
        match entry {
            Ok(path) => paths.push(path),
            Err(e) => errors.push(
                Diagnostic::new(
                    DiagnosticCode::SdlRead,
                    format!("cannot read directory entry: {e}"),
                )
                .at(dir_display.to_owned()),
            ),
        }
    }
    paths.sort();
    paths
}

fn read_sdl_file(path: &Path, out: &mut Vec<SdlSource>, errors: &mut Vec<Diagnostic>) {
    let display = path.display().to_string();
    match std::fs::read_to_string(path) {
        Ok(text) => out.push(SdlSource {
            name: Some(display),
            text,
        }),
        Err(e) => errors.push(
            Diagnostic::new(
                DiagnosticCode::SdlRead,
                format!("cannot read SDL file: {e}"),
            )
            .at(display),
        ),
    }
}

/// Canonical paths of the directories and SDL files already read during one
/// [`read_path`] call.
type Visited = HashSet<PathBuf>;

/// Record `path`'s canonical form in `visited`; `false` if it was already
/// read through another path. Paths that cannot be canonicalized return
/// `true` so the subsequent read reports the I/O error.
fn first_visit(path: &Path, visited: &mut Visited) -> bool {
    match std::fs::canonicalize(path) {
        Ok(canonical) => visited.insert(canonical),
        Err(_) => true,
    }
}

fn read_dir_recursive(
    path: &Path,
    visited: &mut Visited,
    out: &mut Vec<SdlSource>,
    errors: &mut Vec<Diagnostic>,
) {
    let display = path.display().to_string();
    match std::fs::canonicalize(path) {
        Ok(canonical) => {
            if !visited.insert(canonical) {
                return;
            }
        }
        Err(e) => {
            errors.push(
                Diagnostic::new(
                    DiagnosticCode::SdlRead,
                    format!("cannot resolve directory: {e}"),
                )
                .at(display),
            );
            return;
        }
    }
    let entries = match std::fs::read_dir(path) {
        Ok(rd) => collect_dir_entries(&display, rd.map(|res| res.map(|e| e.path())), errors),
        Err(e) => {
            errors.push(
                Diagnostic::new(
                    DiagnosticCode::SdlRead,
                    format!("cannot read directory: {e}"),
                )
                .at(display),
            );
            return;
        }
    };
    for entry in entries {
        // `metadata` follows symlinks: a symlinked directory is walked and a
        // symlinked SDL file is read like a regular one.
        match std::fs::metadata(&entry) {
            Ok(meta) if meta.is_dir() => read_dir_recursive(&entry, visited, out, errors),
            Ok(meta) if meta.is_file() && is_sdl_extension(&entry) => {
                if first_visit(&entry, visited) {
                    read_sdl_file(&entry, out, errors);
                }
            }
            // A broken SDL-named symlink (or an entry whose metadata cannot
            // be read) is reported by the read attempt.
            Err(_) if is_sdl_extension(&entry) => read_sdl_file(&entry, out, errors),
            // Non-SDL files, non-SDL broken symlinks and special files.
            Ok(_) | Err(_) => {}
        }
    }
}

/// Read `path`; a directory is read recursively (files ending in
/// `.graphql`, `.graphqls` or `.gql`, in path order).
///
/// Symlinked files and directories are followed. Each directory and SDL file
/// is read at most once per call, keyed by its canonical path: the first path
/// reaching it in sorted depth-first order wins. This breaks symlink cycles
/// (a link to an ancestor or two directories linking to each other) and also
/// collapses a directory or file reachable through several links, since
/// reading the same SDL twice could only produce duplicate-definition errors.
/// Broken SDL-named symlinks and unreadable entries are reported as
/// [`DiagnosticCode::SdlRead`]; other non-SDL entries are ignored.
pub(crate) fn read_path(path: &Path, out: &mut Vec<SdlSource>, errors: &mut Vec<Diagnostic>) {
    if std::fs::metadata(path).is_ok_and(|meta| meta.is_dir()) {
        let mut visited = Visited::new();
        read_dir_recursive(path, &mut visited, out, errors);
        return;
    }
    read_sdl_file(path, out, errors);
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::path::PathBuf;

    use super::collect_dir_entries;
    use crate::diagnostics::{Diagnostic, DiagnosticCode};

    #[test]
    fn collect_dir_entries_records_per_entry_io_errors_and_sorts_valid_paths() {
        let mut errors: Vec<Diagnostic> = Vec::new();
        let entries = vec![
            Ok(PathBuf::from("dir/b.graphql")),
            Err(io::Error::new(io::ErrorKind::PermissionDenied, "denied")),
            Ok(PathBuf::from("dir/a.graphql")),
            Err(io::Error::other("broken entry")),
        ];

        let paths = collect_dir_entries("dir", entries, &mut errors);
        assert_eq!(
            paths,
            vec![
                PathBuf::from("dir/a.graphql"),
                PathBuf::from("dir/b.graphql"),
            ]
        );
        assert_eq!(errors.len(), 2);
        assert!(errors.iter().all(|d| d.code == DiagnosticCode::SdlRead));
        assert!(
            errors
                .iter()
                .all(|d| d.coordinate.as_deref() == Some("dir"))
        );
        assert!(errors[0].message.contains("denied"), "{}", errors[0]);
        assert!(errors[1].message.contains("broken entry"), "{}", errors[1]);
    }
}
