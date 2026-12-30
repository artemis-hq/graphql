//! Shared test helpers for `artemis-macros-impl` unit tests.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use proc_macro2::{Span, TokenStream, TokenTree};

/// RAII temporary directory that cleans itself up on drop (including on panic).
pub(crate) struct TempDir(PathBuf);

impl TempDir {
    pub(crate) fn new(tag: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "artemis-macros-test-{tag}-{}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    pub(crate) fn path(&self) -> &Path {
        &self.0
    }

    pub(crate) fn write_file(&self, rel: &str, content: &str) -> PathBuf {
        let path = self.0.join(rel);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create parent dir");
        }
        std::fs::write(&path, content).expect("write temp file");
        path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Extract the string message and macro span of every `compile_error!(...)`
/// invocation in `ts`.
pub(crate) fn collect_compile_errors_with_spans(ts: TokenStream) -> Vec<(String, Span)> {
    fn walk(ts: TokenStream, out: &mut Vec<(String, Span)>) {
        let tokens: Vec<TokenTree> = ts.into_iter().collect();
        let mut i = 0;
        while i < tokens.len() {
            if let TokenTree::Ident(id) = &tokens[i]
                && id == "compile_error"
                && let Some(TokenTree::Punct(p)) = tokens.get(i + 1)
                && p.as_char() == '!'
                && let Some(TokenTree::Group(g)) = tokens.get(i + 2)
                && let Ok(lit) = syn::parse2::<syn::LitStr>(g.stream())
            {
                out.push((lit.value(), id.span()));
                i += 3;
                continue;
            }
            if let TokenTree::Group(g) = &tokens[i] {
                walk(g.stream(), out);
            }
            i += 1;
        }
    }
    let mut out = Vec::new();
    walk(ts, &mut out);
    out
}

/// Extract the string message of every `compile_error!(...)` invocation in `ts`.
pub(crate) fn collect_compile_errors(ts: TokenStream) -> Vec<String> {
    collect_compile_errors_with_spans(ts)
        .into_iter()
        .map(|(m, _)| m)
        .collect()
}
