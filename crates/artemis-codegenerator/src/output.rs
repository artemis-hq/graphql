//! Writing the generated code to its file (`spec/Output.tla`).
//!
//! Two runs of a build script can write one `write_to` path at once (cargo
//! and rust-analyzer's `cargo check` share a committed file), rustc can
//! read it at any moment, and a run can be killed or fail between two
//! writes. So the file is never written in place: unchanged content is
//! left alone (no mtime churn), and new content goes to a temporary file
//! of this process next to it, which is then renamed over it. Readers see
//! the previous output or the new one, whole; a failure leaves the
//! previous output; a killed run can leave only its own temporary file.

use std::io;
use std::path::{Path, PathBuf};

/// Where a write is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// Read the file and compare it with the new content.
    Compare,
    /// Write the new content to this process's temporary file.
    WriteTemp,
    /// Rename the temporary file over the file.
    Rename,
    /// Finished: `written` is false when the file already had the content.
    Done { written: bool },
    /// A write or the rename failed: the temporary file is removed and the
    /// file is untouched.
    Failed,
}

/// What a step found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Event {
    /// The file already has the new content.
    Same,
    /// It does not (or cannot be read).
    Different,
    /// The step's I/O succeeded.
    Ok,
    /// It failed.
    Err,
}

/// The transition function: the only place the step changes.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn advance(step: Step, event: Event) -> Step {
    match step {
        Step::Compare => match event {
            Event::Same => Step::Done { written: false },
            Event::Different | Event::Ok | Event::Err => Step::WriteTemp,
        },
        Step::WriteTemp => match event {
            Event::Ok => Step::Rename,
            Event::Same | Event::Different | Event::Err => Step::Failed,
        },
        Step::Rename => match event {
            Event::Ok => Step::Done { written: true },
            Event::Same | Event::Different | Event::Err => Step::Failed,
        },
        done @ (Step::Done { .. } | Step::Failed) => match event {
            Event::Same | Event::Different | Event::Ok | Event::Err => done,
        },
    }
}

/// `.{file name}.{pid}.tmp` next to `path`: one per process, so that two
/// runs never write one temporary file.
fn temp_path(path: &Path) -> PathBuf {
    let name = path
        .file_name()
        .map_or_else(|| "output".into(), |n| n.to_string_lossy());
    path.with_file_name(format!(".{name}.{}.tmp", std::process::id()))
}

/// Replace the content of `path` with `code` unless it already is `code`.
/// Returns whether the file was written.
pub(crate) fn write_if_changed(path: &Path, code: &str) -> io::Result<bool> {
    let temp = temp_path(path);
    let mut error = None;
    let mut step = Step::Compare;
    loop {
        let result = match step {
            Step::Compare => {
                let same = std::fs::read(path).is_ok_and(|existing| existing == code.as_bytes());
                step = advance(step, if same { Event::Same } else { Event::Different });
                continue;
            }
            Step::WriteTemp => {
                let dir = path.parent().filter(|p| !p.as_os_str().is_empty());
                dir.map_or(Ok(()), std::fs::create_dir_all)
                    .and_then(|()| std::fs::write(&temp, code))
            }
            Step::Rename => std::fs::rename(&temp, path),
            Step::Done { written } => return Ok(written),
            Step::Failed => {
                let _ = std::fs::remove_file(&temp);
                return Err(error.unwrap_or_else(|| io::Error::other("write failed")));
            }
        };
        step = advance(
            step,
            match result {
                Ok(()) => Event::Ok,
                Err(e) => {
                    error = Some(e);
                    Event::Err
                }
            },
        );
    }
}
