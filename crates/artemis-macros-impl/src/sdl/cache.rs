//! Process-global stamp-validated caches for `[package.metadata.artemis]`
//! config and parsed SDL schemas (`spec/MacroSdlCache.tla`).

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::SystemTime;

use super::Schema;
use super::index::SchemaIndex;
use super::manifest_toml::parse_crate_config;

/// A file's `(mtime, size)`: the same staleness fingerprint as Cargo's own
/// fingerprints. Only constructible when both `metadata()` and
/// `Metadata::modified()` succeed, so missing/unreadable files and
/// filesystems without mtime are represented as `Option<FileStamp>::None`
/// and can never produce a false cache hit.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct FileStamp {
    modified: SystemTime,
    len: u64,
}

fn stamp_of(meta: &std::fs::Metadata) -> Option<FileStamp> {
    Some(FileStamp {
        modified: meta.modified().ok()?,
        len: meta.len(),
    })
}

/// `Some(stamp)` if `path` exists and its mtime is readable.
fn file_stamp(path: &Path) -> Option<FileStamp> {
    let meta = std::fs::metadata(path).ok()?;
    stamp_of(&meta)
}

/// `Some(stamp)` if `path` exists, is a regular (non-directory) file, and
/// its mtime is readable.
fn regular_file_stamp(path: &Path) -> Option<FileStamp> {
    let meta = std::fs::metadata(path).ok()?;
    (!meta.is_dir()).then(|| stamp_of(&meta)).flatten()
}

/// Maximum number of entries retained in each process-global proc-macro
/// cache (`CONFIG` and `CACHE`), preventing unbounded growth in long-lived
/// proc-macro servers such as `rust-analyzer`.
const MAX_CACHE_ENTRIES: usize = 256;

/// Lifecycle status tag of a single cache slot (`spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SlotStatus {
    /// No valid value cached (absent or invalidated after an error or
    /// uncacheable read).
    Empty,
    /// A verified `(stamp, value)` pair is cached.
    Ready,
}

/// Concrete payload of a cache slot: data only exists in `Ready`, making
/// invalid combinations (such as a cached value without a verified stamp)
/// unrepresentable.
#[derive(Clone)]
enum SlotState<S, V> {
    Empty,
    Ready { stamp: S, value: V },
}

impl<S, V> SlotState<S, V> {
    const fn status(&self) -> SlotStatus {
        match self {
            Self::Empty => SlotStatus::Empty,
            Self::Ready { .. } => SlotStatus::Ready,
        }
    }
}

/// Result of comparing a live filesystem stamp against a cached stamp
/// (`spec/MacroSdlCache.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum StampMatch {
    /// Live stamp was readable and equaled the cached stamp.
    Matched,
    /// Live stamp was readable and differed from the cached stamp.
    Mismatched,
    /// `metadata()` or `Metadata::modified()` failed (file missing,
    /// unreadable, or filesystem has no mtime).
    Unavailable,
}

/// Decision for a cache lookup (`CheckHit` in `spec/MacroSdlCache.tla`).
/// Carries the cached value directly in `Hit(V)` so callers never unwrap.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum LookupOutcome<V> {
    /// Reuse the cached value without reading disk.
    Hit(V),
    /// Proceed to read and parse from disk.
    Reload,
}

/// Pure hit/reload rule (`CheckHit` in `spec/MacroSdlCache.tla`).
/// A hit requires both a `Ready` slot and a readable, matching live stamp.
#[deny(clippy::wildcard_enum_match_arm)]
fn check_cached_hit<S: PartialEq, V>(
    slot: SlotState<S, V>,
    live_stamp: Option<&S>,
) -> LookupOutcome<V> {
    match slot {
        SlotState::Ready { stamp, value } => {
            let stamp_match = match live_stamp {
                Some(live) if *live == stamp => StampMatch::Matched,
                Some(_) => StampMatch::Mismatched,
                None => StampMatch::Unavailable,
            };
            match stamp_match {
                StampMatch::Matched => LookupOutcome::Hit(value),
                StampMatch::Mismatched | StampMatch::Unavailable => LookupOutcome::Reload,
            }
        }
        SlotState::Empty => {
            let stamp_match = match live_stamp {
                Some(_) => StampMatch::Mismatched,
                None => StampMatch::Unavailable,
            };
            match stamp_match {
                StampMatch::Matched | StampMatch::Mismatched | StampMatch::Unavailable => {
                    LookupOutcome::Reload
                }
            }
        }
    }
}

/// Whether a completed read produced a consistent, cacheable stamp
/// (`VerifyReadStamp` in `spec/MacroSdlCache.tla`).
#[derive(Clone, PartialEq, Eq, Debug)]
enum StampVerdict<S> {
    /// Pre-read and post-read stamps were both available and equal.
    Consistent(S),
    /// Pre-read or post-read stamp was unavailable, or the file changed
    /// between pre-read stat and post-read stat (TOCTOU).
    Uncacheable,
}

/// Post-read stamp verification (`VerifyReadStamp` in `spec/MacroSdlCache.tla`).
fn verify_read_stamp<S: PartialEq>(pre: Option<S>, post: Option<&S>) -> StampVerdict<S> {
    match (pre, post) {
        (Some(pre_stamp), Some(post_stamp)) if &pre_stamp == post_stamp => {
            StampVerdict::Consistent(pre_stamp)
        }
        _ => StampVerdict::Uncacheable,
    }
}

/// Event sent to a cache slot after a reload finishes (`spec/MacroSdlCache.tla`).
/// `StoreConsistent` carries the verified `(stamp, value)` payload directly.
enum CommitEvent<S, V> {
    /// Read + parse succeeded and `verify_read_stamp` returned `Consistent`.
    StoreConsistent { stamp: S, value: V },
    /// Read + parse succeeded, but `verify_read_stamp` returned `Uncacheable`.
    StoreUncacheable,
    /// Stat/collect, read, or parse failed with an error.
    LoadFailed,
}

/// Effect of applying a `CommitEvent` to a cache slot (`spec/MacroSdlCache.tla`).
enum SlotAction<S, V> {
    /// Store the verified `(stamp, value)` and advance `generation`.
    WriteAndBump { stamp: S, value: V },
    /// Clear the cached `(stamp, value)` (transitioning to `Empty`) and
    /// advance `generation`.
    InvalidateAndBump,
    /// Leave the slot and `generation` untouched.
    Ignore,
}

/// Result of `transition_slot` (`TransitionSlot` in `spec/MacroSdlCache.tla`).
struct SlotTransition<S, V> {
    next_status: SlotStatus,
    action: SlotAction<S, V>,
}

/// Pure transition table for cache slot commits
/// (`TransitionSlot` in `spec/MacroSdlCache.tla`).
#[deny(clippy::wildcard_enum_match_arm)]
fn transition_slot<S, V>(
    status: SlotStatus,
    gen_matches: bool,
    event: CommitEvent<S, V>,
) -> SlotTransition<S, V> {
    if !gen_matches {
        return match status {
            SlotStatus::Empty | SlotStatus::Ready => match event {
                CommitEvent::StoreConsistent { .. }
                | CommitEvent::StoreUncacheable
                | CommitEvent::LoadFailed => SlotTransition {
                    next_status: status,
                    action: SlotAction::Ignore,
                },
            },
        };
    }
    match event {
        CommitEvent::StoreConsistent { stamp, value } => match status {
            SlotStatus::Empty | SlotStatus::Ready => SlotTransition {
                next_status: SlotStatus::Ready,
                action: SlotAction::WriteAndBump { stamp, value },
            },
        },
        CommitEvent::StoreUncacheable | CommitEvent::LoadFailed => match status {
            SlotStatus::Ready => SlotTransition {
                next_status: SlotStatus::Empty,
                action: SlotAction::InvalidateAndBump,
            },
            SlotStatus::Empty => SlotTransition {
                next_status: SlotStatus::Empty,
                action: SlotAction::Ignore,
            },
        },
    }
}

struct CacheSlot<K, S, V> {
    key: K,
    generation: u64,
    state: SlotState<S, V>,
}

struct CacheTable<K, S, V> {
    entries: Vec<CacheSlot<K, S, V>>,
    next_gen: u64,
    absent_gen: u64,
    max_entries: usize,
}

impl<K, S, V> CacheTable<K, S, V> {
    const fn new(max_entries: usize) -> Self {
        Self {
            entries: Vec::new(),
            next_gen: 1,
            absent_gen: 0,
            max_entries,
        }
    }

    fn alloc_gen(&mut self) -> u64 {
        let g = self.next_gen;
        self.next_gen = self.next_gen.wrapping_add(1).max(1);
        g
    }

    fn evict_one_if_full(&mut self) {
        if self.max_entries == 0 || self.entries.len() < self.max_entries {
            return;
        }
        let idx = self
            .entries
            .iter()
            .position(|e| matches!(e.state, SlotState::Empty))
            .unwrap_or(0);
        self.entries.remove(idx);
        self.absent_gen = self.alloc_gen();
    }

    fn apply_commit(
        &mut self,
        find: impl Fn(&K) -> bool,
        make_key: impl FnOnce() -> K,
        observed_gen: u64,
        event: CommitEvent<S, V>,
    ) {
        if let Some(slot_idx) = self.entries.iter().position(|e| find(&e.key)) {
            let status = self.entries[slot_idx].state.status();
            let gen_matches = observed_gen == self.entries[slot_idx].generation;
            let tr = transition_slot(status, gen_matches, event);
            match tr.action {
                SlotAction::WriteAndBump { stamp, value } => {
                    let new_gen = self.alloc_gen();
                    let slot = &mut self.entries[slot_idx];
                    slot.generation = new_gen;
                    slot.state = SlotState::Ready { stamp, value };
                }
                SlotAction::InvalidateAndBump => {
                    let new_gen = self.alloc_gen();
                    let slot = &mut self.entries[slot_idx];
                    slot.generation = new_gen;
                    slot.state = SlotState::Empty;
                }
                SlotAction::Ignore => {}
            }
            debug_assert_eq!(self.entries[slot_idx].state.status(), tr.next_status);
        } else {
            let gen_matches = observed_gen == self.absent_gen;
            let tr = transition_slot(SlotStatus::Empty, gen_matches, event);
            match tr.action {
                SlotAction::WriteAndBump { stamp, value } => {
                    if self.max_entries == 0 {
                        return;
                    }
                    self.evict_one_if_full();
                    let new_gen = self.alloc_gen();
                    self.entries.push(CacheSlot {
                        key: make_key(),
                        generation: new_gen,
                        state: SlotState::Ready { stamp, value },
                    });
                }
                SlotAction::InvalidateAndBump | SlotAction::Ignore => {}
            }
        }
    }
}

impl<K, S, V> Default for CacheTable<K, S, V> {
    fn default() -> Self {
        Self::new(MAX_CACHE_ENTRIES)
    }
}

/// Lock a process-global cache mutex, recovering cleanly if a prior panic
/// poisoned it rather than disabling caching for the life of the process.
fn lock_cache<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct ConfigKey {
    manifest_dir: PathBuf,
    manifest_path: Arc<PathBuf>,
}

type ConfigCache = Mutex<CacheTable<ConfigKey, FileStamp, Option<Arc<[String]>>>>;

pub(super) type CrateConfig = (Option<Arc<[String]>>, Arc<PathBuf>);

/// `schema` from `[package.metadata.artemis]` in `<dir>/Cargo.toml`: a
/// string or a (single- or multi-line) array of strings. Cached per process
/// while Cargo.toml's stamp is unchanged (a long-lived proc-macro server, such
/// as rust-analyzer's, sees edits).
pub(super) fn crate_schema(manifest_dir: &Path) -> Result<CrateConfig, String> {
    static CONFIG: OnceLock<ConfigCache> = OnceLock::new();
    let cache = CONFIG.get_or_init(Mutex::default);
    crate_schema_with(cache, manifest_dir, file_stamp, |path| {
        std::fs::read_to_string(path).map_err(|e| format!("cannot read {}: {e}", path.display()))
    })
}

fn crate_schema_with(
    cache: &ConfigCache,
    manifest_dir: &Path,
    mut stat: impl FnMut(&Path) -> Option<FileStamp>,
    mut read: impl FnMut(&Path) -> Result<String, String>,
) -> Result<CrateConfig, String> {
    // Fast path: reuse the cached `<dir>/Cargo.toml` PathBuf and check its
    // stamp with a single `stat` and zero path allocations.
    let (observed_gen, manifest_path, cached) = {
        let table = lock_cache(cache);
        if let Some(slot) = table
            .entries
            .iter()
            .find(|e| e.key.manifest_dir == manifest_dir)
        {
            (
                slot.generation,
                Arc::clone(&slot.key.manifest_path),
                slot.state.clone(),
            )
        } else {
            (
                table.absent_gen,
                Arc::new(manifest_dir.join("Cargo.toml")),
                SlotState::Empty,
            )
        }
    };

    let pre_stamp = stat(&manifest_path);
    if let LookupOutcome::Hit(found) = check_cached_hit(cached, pre_stamp.as_ref()) {
        return Ok((found, manifest_path));
    }

    let commit_err = |cache: &ConfigCache| {
        let mut table = lock_cache(cache);
        table.apply_commit(
            |k| k.manifest_dir == manifest_dir,
            || ConfigKey {
                manifest_dir: manifest_dir.to_owned(),
                manifest_path: Arc::clone(&manifest_path),
            },
            observed_gen,
            CommitEvent::LoadFailed,
        );
    };

    let text = match read(&manifest_path) {
        Ok(t) => t,
        Err(e) => {
            commit_err(cache);
            return Err(e);
        }
    };
    let found: Option<Arc<[String]>> = match parse_crate_config(&text) {
        Ok(parsed) => parsed.map(Arc::from),
        Err(e) => {
            commit_err(cache);
            return Err(e);
        }
    };

    let post_stamp = stat(&manifest_path);
    let event = match verify_read_stamp(pre_stamp, post_stamp.as_ref()) {
        StampVerdict::Consistent(stamp) => CommitEvent::StoreConsistent {
            stamp,
            value: found.clone(),
        },
        StampVerdict::Uncacheable => CommitEvent::StoreUncacheable,
    };
    {
        let mut table = lock_cache(cache);
        table.apply_commit(
            |k| k.manifest_dir == manifest_dir,
            || ConfigKey {
                manifest_dir: manifest_dir.to_owned(),
                manifest_path: Arc::clone(&manifest_path),
            },
            observed_gen,
            event,
        );
    }
    Ok((found, manifest_path))
}

/// Files of `path`: itself, or every `.graphql` / `.graphqls` / `.gql`
/// file under a directory (recursively, in path order), like
/// `ServerBuilder::sdl_path`, collecting each file's `(mtime, size)` stamp
/// from the same `metadata` call.
fn collect_files(
    path: &Path,
    out: &mut Vec<(PathBuf, Option<FileStamp>)>,
    saw_dir: &mut bool,
) -> Result<(), String> {
    let Ok(meta) = std::fs::metadata(path) else {
        return Err(format!(
            "schema file {} does not exist (paths are relative to the crate's Cargo.toml)",
            path.display()
        ));
    };
    collect_with_meta(path, &meta, out, saw_dir)
}

fn collect_with_meta(
    path: &Path,
    meta: &std::fs::Metadata,
    out: &mut Vec<(PathBuf, Option<FileStamp>)>,
    saw_dir: &mut bool,
) -> Result<(), String> {
    if meta.is_dir() {
        *saw_dir = true;
        let mut entries: Vec<PathBuf> = std::fs::read_dir(path)
            .map_err(|e| format!("cannot read directory {}: {e}", path.display()))?
            .filter_map(Result::ok)
            .map(|e| e.path())
            .collect();
        entries.sort();
        for entry in entries {
            let is_sdl = entry
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| matches!(e, "graphql" | "graphqls" | "gql"));
            if let Ok(entry_meta) = std::fs::metadata(&entry)
                && (entry_meta.is_dir() || is_sdl)
            {
                collect_with_meta(&entry, &entry_meta, out, saw_dir)?;
            }
        }
        Ok(())
    } else {
        out.push((path.to_owned(), stamp_of(meta)));
        Ok(())
    }
}

/// Verified stamp of a cached schema entry: separates file-only configs
/// (validated via zero-allocation per-file `stat`) from directory configs
/// (re-enumerated on every lookup and post-read check so adding or removing a
/// `.graphql`/`.graphqls`/`.gql` file always invalidates the cache).
#[derive(Clone, PartialEq, Eq, Debug)]
enum SchemaStamp {
    FilesOnly(Arc<[(PathBuf, FileStamp)]>),
    WithDirectories(Arc<[(PathBuf, FileStamp)]>),
}

impl SchemaStamp {
    /// The stamp of a collection: `WithDirectories` when any configured path
    /// was a directory.
    fn new(saw_dir: bool, entries: Vec<(PathBuf, FileStamp)>) -> Self {
        if saw_dir {
            Self::WithDirectories(Arc::from(entries))
        } else {
            Self::FilesOnly(Arc::from(entries))
        }
    }

    /// The stamp of `collected`, or `None` when any file's stamp is unavailable.
    fn of_collected(collected: &CollectedSchemaFiles) -> Option<Self> {
        let entries = collected
            .stamped
            .iter()
            .map(|(p, s)| s.map(|fs| (p.clone(), fs)))
            .collect::<Option<Vec<_>>>()?;
        Some(Self::new(collected.saw_dir, entries))
    }
}

struct SchemaKey {
    manifest_dir: PathBuf,
    paths: Vec<String>,
}

type SchemaCache = Mutex<CacheTable<SchemaKey, SchemaStamp, Schema>>;

/// Load and index `paths` (relative to `manifest_dir`), reusing the index
/// of an earlier expansion in the same compilation while no file changed.
pub(super) fn load_cached(manifest_dir: &Path, paths: &[String]) -> Result<Schema, String> {
    static CACHE: OnceLock<SchemaCache> = OnceLock::new();
    let cache = CACHE.get_or_init(Mutex::default);
    load_cached_with(
        cache,
        manifest_dir,
        paths,
        regular_file_stamp,
        collect_files,
        |f, name| {
            std::fs::read_to_string(f).map_err(|e| format!("cannot read schema file {name}: {e}"))
        },
    )
}

fn lookup_schema_slot(
    cache: &SchemaCache,
    manifest_dir: &Path,
    paths: &[String],
) -> (u64, SlotState<SchemaStamp, Schema>) {
    let table = lock_cache(cache);
    if let Some(slot) = table
        .entries
        .iter()
        .find(|e| e.key.manifest_dir == manifest_dir && e.key.paths.as_slice() == paths)
    {
        (slot.generation, slot.state.clone())
    } else {
        (table.absent_gen, SlotState::Empty)
    }
}

fn commit_schema_slot(
    cache: &SchemaCache,
    manifest_dir: &Path,
    paths: &[String],
    observed_gen: u64,
    event: CommitEvent<SchemaStamp, Schema>,
) {
    let mut table = lock_cache(cache);
    table.apply_commit(
        |k| k.manifest_dir == manifest_dir && k.paths.as_slice() == paths,
        || SchemaKey {
            manifest_dir: manifest_dir.to_owned(),
            paths: paths.to_vec(),
        },
        observed_gen,
        event,
    );
}

fn files_only_stamp_matches(
    stamp: &[(PathBuf, FileStamp)],
    regular_stat: &mut impl FnMut(&Path) -> Option<FileStamp>,
) -> bool {
    let mut stamp_match = StampMatch::Matched;
    for (p, expected) in stamp {
        match regular_stat(p) {
            None => {
                stamp_match = StampMatch::Unavailable;
                break;
            }
            Some(actual) if actual != *expected => {
                stamp_match = StampMatch::Mismatched;
                break;
            }
            Some(_) => {}
        }
    }
    stamp_match == StampMatch::Matched
}

struct CollectedSchemaFiles {
    roots: Vec<PathBuf>,
    root_ranges: Vec<std::ops::Range<usize>>,
    stamped: Vec<(PathBuf, Option<FileStamp>)>,
    saw_dir: bool,
}

fn collect_schema_files(
    manifest_dir: &Path,
    paths: &[String],
    collect: &mut impl FnMut(
        &Path,
        &mut Vec<(PathBuf, Option<FileStamp>)>,
        &mut bool,
    ) -> Result<(), String>,
) -> Result<CollectedSchemaFiles, String> {
    let roots: Vec<PathBuf> = paths.iter().map(|p| manifest_dir.join(p)).collect();
    let mut stamped = Vec::new();
    let mut saw_dir = false;
    // Errors name files the way the user wrote their paths.
    let mut root_ranges = Vec::with_capacity(roots.len());
    for (given, root) in paths.iter().zip(&roots) {
        let before = stamped.len();
        collect(root, &mut stamped, &mut saw_dir).map_err(|e| {
            e.replace(
                &root.display().to_string(),
                &format!("`{given}` ({})", root.display()),
            )
        })?;
        root_ranges.push(before..stamped.len());
    }
    if stamped.is_empty() {
        return Err(format!(
            "no .graphql files found in {}",
            roots
                .iter()
                .map(|r| r.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    Ok(CollectedSchemaFiles {
        roots,
        root_ranges,
        stamped,
        saw_dir,
    })
}

fn read_and_parse_schema_files(
    paths: &[String],
    collected: &CollectedSchemaFiles,
    read: &mut impl FnMut(&Path, &str) -> Result<String, String>,
) -> Result<SchemaIndex, String> {
    let mut texts = Vec::with_capacity(collected.stamped.len());
    for ((given, root), range) in paths
        .iter()
        .zip(&collected.roots)
        .zip(&collected.root_ranges)
    {
        for (f, _) in &collected.stamped[range.clone()] {
            let name = match f.strip_prefix(root) {
                Ok(rest) if !rest.as_os_str().is_empty() => {
                    format!("{}/{}", given.trim_end_matches('/'), rest.display())
                }
                _ => given.clone(),
            };
            let text = read(f, &name)?;
            texts.push((name, text));
        }
    }
    let sources: Vec<(&str, &str)> = texts
        .iter()
        .map(|(n, t)| (n.as_str(), t.as_str()))
        .collect();
    SchemaIndex::parse(&sources).map_err(|e| format!("invalid SDL: {e}"))
}

fn load_cached_with(
    cache: &SchemaCache,
    manifest_dir: &Path,
    paths: &[String],
    mut regular_stat: impl FnMut(&Path) -> Option<FileStamp>,
    mut collect: impl FnMut(
        &Path,
        &mut Vec<(PathBuf, Option<FileStamp>)>,
        &mut bool,
    ) -> Result<(), String>,
    mut read: impl FnMut(&Path, &str) -> Result<String, String>,
) -> Result<Schema, String> {
    // Fast path: for file-only entries, verify each cached file's stamp
    // with one `metadata` call and zero path/Vec/String allocations.
    let (observed_gen, cached) = lookup_schema_slot(cache, manifest_dir, paths);
    if let SlotState::Ready {
        stamp: SchemaStamp::FilesOnly(ref stamp),
        value: ref schema,
    } = cached
        && files_only_stamp_matches(stamp, &mut regular_stat)
    {
        return Ok(schema.clone());
    }

    let collected = match collect_schema_files(manifest_dir, paths, &mut collect) {
        Ok(c) => c,
        Err(e) => {
            commit_schema_slot(
                cache,
                manifest_dir,
                paths,
                observed_gen,
                CommitEvent::LoadFailed,
            );
            return Err(e);
        }
    };

    let pre_stamp = SchemaStamp::of_collected(&collected);
    if let LookupOutcome::Hit(schema) = check_cached_hit(cached, pre_stamp.as_ref()) {
        return Ok(schema);
    }

    let index = match read_and_parse_schema_files(paths, &collected, &mut read) {
        Ok(idx) => idx,
        Err(e) => {
            commit_schema_slot(
                cache,
                manifest_dir,
                paths,
                observed_gen,
                CommitEvent::LoadFailed,
            );
            return Err(e);
        }
    };

    // Post-read stamp verification: only cache if every read file (and for
    // directories, the entire sorted directory enumeration) still has the exact
    // same valid stamps as before reading (prevents TOCTOU pairs, including a
    // file added, removed or renamed concurrently during the read).
    #[deny(clippy::wildcard_enum_match_arm)]
    let post_stamp = match &pre_stamp {
        Some(SchemaStamp::WithDirectories(_)) => {
            collect_schema_files(manifest_dir, paths, &mut collect)
                .ok()
                .and_then(|post| SchemaStamp::of_collected(&post))
        }
        Some(SchemaStamp::FilesOnly(entries)) => entries
            .iter()
            .map(|(p, _)| regular_stat(p).map(|fs| (p.clone(), fs)))
            .collect::<Option<Vec<_>>>()
            .map(|post| SchemaStamp::FilesOnly(Arc::from(post))),
        None => None,
    };

    let files: Vec<PathBuf> = collected.stamped.into_iter().map(|(p, _)| p).collect();
    let schema = Schema {
        index: Arc::new(index),
        files: Arc::new(files),
    };
    let event = match verify_read_stamp(pre_stamp, post_stamp.as_ref()) {
        StampVerdict::Consistent(stamp) => CommitEvent::StoreConsistent {
            stamp,
            value: schema.clone(),
        },
        StampVerdict::Uncacheable => CommitEvent::StoreUncacheable,
    };
    commit_schema_slot(cache, manifest_dir, paths, observed_gen, event);
    Ok(schema)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    use crate::test_util::TempDir;

    fn stamp(secs: u64, len: u64) -> FileStamp {
        FileStamp {
            modified: SystemTime::UNIX_EPOCH + Duration::from_secs(secs),
            len,
        }
    }

    #[test]
    fn config_concurrent_stale_overwrite_does_not_regress() {
        let cache = Arc::new(ConfigCache::default());
        let dir = PathBuf::from("/virtual/crate");
        let (t1_read_done_tx, t1_read_done_rx) = mpsc::channel();
        let (t2_done_tx, t2_done_rx) = mpsc::channel();

        let c1 = Arc::clone(&cache);
        let d1 = dir.clone();
        let t1 = std::thread::spawn(move || {
            crate_schema_with(
                &c1,
                &d1,
                |_| Some(stamp(1, 10)),
                |_| {
                    t1_read_done_tx.send(()).unwrap();
                    t2_done_rx.recv().unwrap();
                    Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned())
                },
            )
            .unwrap()
        });

        t1_read_done_rx.recv().unwrap();

        let (found2, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(2, 20)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v2.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found2.as_deref(), Some(&["v2.graphql".to_owned()][..]));

        t2_done_tx.send(()).unwrap();
        let _ = t1.join().unwrap();

        let reads = AtomicUsize::new(0);
        let (found3, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(2, 20)),
            |_| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("[package.metadata.artemis]\nschema = \"v2.graphql\"\n".to_owned())
            },
        )
        .unwrap();
        assert_eq!(found3.as_deref(), Some(&["v2.graphql".to_owned()][..]));
        assert_eq!(
            reads.load(Ordering::SeqCst),
            0,
            "stale thread overwrote v2 cache entry with v1"
        );
    }

    #[test]
    fn schema_concurrent_stale_overwrite_does_not_regress() {
        let cache = Arc::new(SchemaCache::default());
        let dir = PathBuf::from("/virtual/crate");
        let paths = vec!["schema.graphql".to_owned()];
        let (t1_read_done_tx, t1_read_done_rx) = mpsc::channel();
        let (t2_done_tx, t2_done_rx) = mpsc::channel();

        let c1 = Arc::clone(&cache);
        let d1 = dir.clone();
        let p1 = paths.clone();
        let t1 = std::thread::spawn(move || {
            load_cached_with(
                &c1,
                &d1,
                &p1,
                |_| Some(stamp(1, 10)),
                |root, out, _| {
                    out.push((root.to_owned(), Some(stamp(1, 10))));
                    Ok(())
                },
                |_, _| {
                    t1_read_done_tx.send(()).unwrap();
                    t2_done_rx.recv().unwrap();
                    Ok("type Query { v1: Int }".to_owned())
                },
            )
            .unwrap()
        });

        t1_read_done_rx.recv().unwrap();

        let s2 = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(2, 20)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(2, 20))));
                Ok(())
            },
            |_, _| Ok("type Query { v2: Int }".to_owned()),
        )
        .unwrap();
        assert!(s2.index.get("Query").unwrap().field("v2").is_some());

        t2_done_tx.send(()).unwrap();
        let _ = t1.join().unwrap();

        let reads = AtomicUsize::new(0);
        let s3 = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(2, 20)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(2, 20))));
                Ok(())
            },
            |_, _| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("type Query { v2: Int }".to_owned())
            },
        )
        .unwrap();
        assert!(s3.index.get("Query").unwrap().field("v2").is_some());
        assert_eq!(
            reads.load(Ordering::SeqCst),
            0,
            "stale thread overwrote v2 schema cache entry with v1"
        );
    }

    #[test]
    fn config_stat_before_read_toctou_does_not_cache_mismatched_pair() {
        let cache = ConfigCache::default();
        let dir = PathBuf::from("/virtual/crate");
        let stat_calls = AtomicUsize::new(0);
        let (found, _) = crate_schema_with(
            &cache,
            &dir,
            |_| {
                let n = stat_calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    Some(stamp(1, 10))
                } else {
                    Some(stamp(2, 20))
                }
            },
            |_| Ok("[package.metadata.artemis]\nschema = \"v2.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found.as_deref(), Some(&["v2.graphql".to_owned()][..]));

        let (found2, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(1, 10)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(
            found2.as_deref(),
            Some(&["v1.graphql".to_owned()][..]),
            "TOCTOU cached mismatched (stamp 1, v2) pair"
        );
    }

    #[test]
    fn schema_stat_before_read_toctou_does_not_cache_mismatched_pair() {
        let cache = SchemaCache::default();
        let dir = PathBuf::from("/virtual/crate");
        let paths = vec!["schema.graphql".to_owned()];

        let s = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(2, 20)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(1, 10))));
                Ok(())
            },
            |_, _| Ok("type Query { v2: Int }".to_owned()),
        )
        .unwrap();
        assert!(s.index.get("Query").unwrap().field("v2").is_some());

        let s2 = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(1, 10)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(1, 10))));
                Ok(())
            },
            |_, _| Ok("type Query { v1: Int }".to_owned()),
        )
        .unwrap();
        assert!(
            s2.index.get("Query").unwrap().field("v1").is_some(),
            "TOCTOU cached mismatched (stamp 1, v2) schema pair"
        );
    }

    #[test]
    fn config_failed_metadata_never_caches_sentinel_or_false_hits_on_delete() {
        let cache = ConfigCache::default();
        let dir = PathBuf::from("/virtual/crate");

        let (found1, _) = crate_schema_with(
            &cache,
            &dir,
            |_| None,
            |_| Ok("[package.metadata.artemis]\nschema = \"a.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found1.as_deref(), Some(&["a.graphql".to_owned()][..]));

        let res2 = crate_schema_with(
            &cache,
            &dir,
            |_| None,
            |_| Err("cannot read Cargo.toml: not found".to_owned()),
        );
        assert!(
            res2.is_err(),
            "deleted Cargo.toml got a false cache hit via unavailable stamp"
        );
    }

    #[test]
    fn config_error_evicts_stale_entry() {
        let cache = ConfigCache::default();
        let dir = PathBuf::from("/virtual/crate");

        let (found1, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(1, 10)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found1.as_deref(), Some(&["v1.graphql".to_owned()][..]));

        let err = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(2, 20)),
            |_| Ok("[package.metadata.artemis]\nschema = 123\n".to_owned()),
        );
        assert!(err.is_err());

        let reads = AtomicUsize::new(0);
        let _ = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(1, 10)),
            |_| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned())
            },
        )
        .unwrap();
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "stale CONFIG entry was retained after an error"
        );
    }

    #[test]
    fn schema_error_evicts_stale_entry() {
        let cache = SchemaCache::default();
        let dir = PathBuf::from("/virtual/crate");
        let paths = vec!["schema.graphql".to_owned()];

        let _ = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(1, 10)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(1, 10))));
                Ok(())
            },
            |_, _| Ok("type Query { v1: Int }".to_owned()),
        )
        .unwrap();

        let err = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(2, 20)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(2, 20))));
                Ok(())
            },
            |_, _| Ok("type Query { broken".to_owned()),
        );
        assert!(err.is_err());

        let reads = AtomicUsize::new(0);
        let _ = load_cached_with(
            &cache,
            &dir,
            &paths,
            |_| Some(stamp(1, 10)),
            |root, out, _| {
                out.push((root.to_owned(), Some(stamp(1, 10))));
                Ok(())
            },
            |_, _| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("type Query { v1: Int }".to_owned())
            },
        )
        .unwrap();
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "stale CACHE entry was retained after an error"
        );
    }

    #[test]
    fn stale_error_does_not_evict_newer_commit() {
        let cache = Arc::new(ConfigCache::default());
        let dir = PathBuf::from("/virtual/crate");
        let _ = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(1, 10)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v1.graphql\"\n".to_owned()),
        )
        .unwrap();

        let (t1_started_tx, t1_started_rx) = mpsc::channel();
        let (t2_done_tx, t2_done_rx) = mpsc::channel();
        let c1 = Arc::clone(&cache);
        let d1 = dir.clone();
        let t1 = std::thread::spawn(move || {
            crate_schema_with(
                &c1,
                &d1,
                |_| Some(stamp(2, 20)),
                |_| {
                    t1_started_tx.send(()).unwrap();
                    t2_done_rx.recv().unwrap();
                    Err("transient read error on v2".to_owned())
                },
            )
        });

        t1_started_rx.recv().unwrap();

        let (found3, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(3, 30)),
            |_| Ok("[package.metadata.artemis]\nschema = \"v3.graphql\"\n".to_owned()),
        )
        .unwrap();
        assert_eq!(found3.as_deref(), Some(&["v3.graphql".to_owned()][..]));

        t2_done_tx.send(()).unwrap();
        assert!(t1.join().unwrap().is_err());

        let reads = AtomicUsize::new(0);
        let (found_hit, _) = crate_schema_with(
            &cache,
            &dir,
            |_| Some(stamp(3, 30)),
            |_| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok("[package.metadata.artemis]\nschema = \"v3.graphql\"\n".to_owned())
            },
        )
        .unwrap();
        assert_eq!(found_hit.as_deref(), Some(&["v3.graphql".to_owned()][..]));
        assert_eq!(reads.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn config_poisoned_mutex_recovers_and_caches() {
        let cache = Arc::new(ConfigCache::default());
        let poison_ref = Arc::clone(&cache);
        let _ = std::thread::spawn(move || {
            let _guard = poison_ref.lock().unwrap();
            panic!("intentional poison");
        })
        .join();
        assert!(cache.is_poisoned());

        let dir = PathBuf::from("/virtual/crate");
        let reads = AtomicUsize::new(0);
        for _ in 0..2 {
            let _ = crate_schema_with(
                &cache,
                &dir,
                |_| Some(stamp(1, 10)),
                |_| {
                    reads.fetch_add(1, Ordering::SeqCst);
                    Ok("[package.metadata.artemis]\nschema = \"a.graphql\"\n".to_owned())
                },
            )
            .unwrap();
        }
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "poisoned CONFIG mutex disabled caching permanently"
        );
    }

    #[test]
    fn schema_poisoned_mutex_recovers_and_caches() {
        let cache = Arc::new(SchemaCache::default());
        let poison_ref = Arc::clone(&cache);
        let _ = std::thread::spawn(move || {
            let _guard = poison_ref.lock().unwrap();
            panic!("intentional poison");
        })
        .join();
        assert!(cache.is_poisoned());

        let dir = PathBuf::from("/virtual/crate");
        let paths = vec!["schema.graphql".to_owned()];
        let reads = AtomicUsize::new(0);
        for _ in 0..2 {
            let _ = load_cached_with(
                &cache,
                &dir,
                &paths,
                |_| Some(stamp(1, 10)),
                |root, out, _| {
                    out.push((root.to_owned(), Some(stamp(1, 10))));
                    Ok(())
                },
                |_, _| {
                    reads.fetch_add(1, Ordering::SeqCst);
                    Ok("type Query { ok: Int }".to_owned())
                },
            )
            .unwrap();
        }
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "poisoned CACHE mutex disabled caching permanently"
        );
    }

    #[test]
    fn cache_table_eviction_bounds_growth_and_rejects_pre_eviction_commit() {
        let mut table: CacheTable<usize, u64, u64> = CacheTable::new(2);
        let gen0 = table.absent_gen;

        table.apply_commit(
            |&k| k == 1,
            || 1,
            gen0,
            CommitEvent::StoreConsistent {
                stamp: 1,
                value: 10,
            },
        );
        table.apply_commit(
            |&k| k == 2,
            || 2,
            gen0,
            CommitEvent::StoreConsistent {
                stamp: 2,
                value: 20,
            },
        );
        assert_eq!(table.entries.len(), 2);
        let key1_gen = table.entries[0].generation;

        table.apply_commit(
            |&k| k == 3,
            || 3,
            gen0,
            CommitEvent::StoreConsistent {
                stamp: 3,
                value: 30,
            },
        );
        assert_eq!(table.entries.len(), 2);
        assert!(table.entries.iter().all(|e| e.key != 1));

        table.apply_commit(
            |&k| k == 1,
            || 1,
            key1_gen,
            CommitEvent::StoreConsistent {
                stamp: 1,
                value: 99,
            },
        );
        table.apply_commit(
            |&k| k == 1,
            || 1,
            gen0,
            CommitEvent::StoreConsistent {
                stamp: 1,
                value: 99,
            },
        );
        assert!(table.entries.iter().all(|e| e.key != 1));
    }

    /// Deterministic in-memory directory cache test (no filesystem mtime
    /// sensitivity): verifies cache hits, additions, removals, renames (even
    /// with identical stamp), and empty-directory error eviction.
    #[test]
    fn directory_cache_detects_added_removed_and_renamed_sdl_files() {
        let dir = PathBuf::from("/virtual/crate");
        let schema_root = dir.join("schema");
        let files = RefCell::new(BTreeMap::<PathBuf, (FileStamp, String)>::new());
        files.borrow_mut().insert(
            schema_root.join("a.graphql"),
            (stamp(1, 29), "type Query { hello: String! }".to_owned()),
        );

        let cache = SchemaCache::default();
        let paths = vec!["schema".to_owned()];
        let reads = AtomicUsize::new(0);
        let load = || {
            load_cached_with(
                &cache,
                &dir,
                &paths,
                |p| files.borrow().get(p).map(|(s, _)| *s),
                |root, out, saw_dir| {
                    *saw_dir = true;
                    for (path, (st, _)) in files.borrow().iter() {
                        if path.starts_with(root) {
                            out.push((path.clone(), Some(*st)));
                        }
                    }
                    Ok(())
                },
                |f, name| {
                    reads.fetch_add(1, Ordering::SeqCst);
                    files
                        .borrow()
                        .get(f)
                        .map(|(_, text)| text.clone())
                        .ok_or_else(|| format!("missing {name}"))
                },
            )
        };

        // 1. Initial load sees Query only.
        let s1 = load().unwrap();
        assert!(s1.index.get("Query").is_some());
        assert!(s1.index.get("User").is_none());
        assert_eq!(reads.load(Ordering::SeqCst), 1);

        // 2. Unchanged directory is a cache HIT (0 extra reads).
        let s2 = load().unwrap();
        assert!(s2.index.get("Query").is_some());
        assert_eq!(reads.load(Ordering::SeqCst), 1);

        // 3. Adding a new file invalidates the cache.
        let b_file = schema_root.join("b.graphql");
        files.borrow_mut().insert(
            b_file.clone(),
            (stamp(2, 21), "type User { id: ID! }".to_owned()),
        );
        let s3 = load().unwrap();
        assert!(s3.index.get("User").is_some());
        assert_eq!(reads.load(Ordering::SeqCst), 3);

        // 4. Adding a nested file invalidates the cache.
        let nested_file = schema_root.join("sub/c.graphqls");
        files.borrow_mut().insert(
            nested_file.clone(),
            (stamp(3, 27), "type Post { title: String! }".to_owned()),
        );
        let s4 = load().unwrap();
        assert!(s4.index.get("Post").is_some());
        assert_eq!(reads.load(Ordering::SeqCst), 6);

        // 5. Removing b.graphql invalidates and drops User.
        files.borrow_mut().remove(&b_file);
        let s5 = load().unwrap();
        assert!(s5.index.get("User").is_none());
        assert!(s5.index.get("Post").is_some());
        assert_eq!(reads.load(Ordering::SeqCst), 8);

        // 6. Renaming a file with the exact same FileStamp still invalidates.
        let renamed = schema_root.join("z.gql");
        let a_entry = files
            .borrow_mut()
            .remove(&schema_root.join("a.graphql"))
            .unwrap();
        files.borrow_mut().insert(renamed.clone(), a_entry);
        let s6 = load().unwrap();
        assert!(s6.index.get("Query").is_some());
        assert!(s6.files.iter().any(|f| f == &renamed));
        assert_eq!(reads.load(Ordering::SeqCst), 10);
        let _ = load().unwrap();
        assert_eq!(reads.load(Ordering::SeqCst), 10);

        // 7. Removing all SDL files returns an error and clears the cached slot.
        files.borrow_mut().clear();
        assert!(load().is_err());
        let (_, slot) = lookup_schema_slot(&cache, &dir, &paths);
        assert!(matches!(slot, SlotState::Empty));
    }

    #[test]
    fn directory_cache_toctou_file_added_during_read_is_uncacheable() {
        let dir = PathBuf::from("/virtual/crate");
        let schema_root = dir.join("schema");
        let files = RefCell::new(BTreeMap::<PathBuf, (FileStamp, String)>::new());
        files.borrow_mut().insert(
            schema_root.join("a.graphql"),
            (stamp(1, 29), "type Query { hello: String! }".to_owned()),
        );

        let cache = SchemaCache::default();
        let paths = vec!["schema".to_owned()];
        let injected = AtomicUsize::new(0);
        let b_file = schema_root.join("b.graphql");

        let s1 = load_cached_with(
            &cache,
            &dir,
            &paths,
            |p| files.borrow().get(p).map(|(s, _)| *s),
            |root, out, saw_dir| {
                *saw_dir = true;
                for (path, (st, _)) in files.borrow().iter() {
                    if path.starts_with(root) {
                        out.push((path.clone(), Some(*st)));
                    }
                }
                Ok(())
            },
            |f, name| {
                if injected.fetch_add(1, Ordering::SeqCst) == 0 {
                    files.borrow_mut().insert(
                        b_file.clone(),
                        (stamp(2, 29), "type AddedMidRead { id: ID! }".to_owned()),
                    );
                }
                files
                    .borrow()
                    .get(f)
                    .map(|(_, text)| text.clone())
                    .ok_or_else(|| format!("missing {name}"))
            },
        )
        .unwrap();
        assert!(s1.index.get("AddedMidRead").is_none());

        let (_, slot) = lookup_schema_slot(&cache, &dir, &paths);
        assert!(
            matches!(slot, SlotState::Empty),
            "TOCTOU directory addition cached a stale snapshot"
        );

        let s2 = load_cached_with(
            &cache,
            &dir,
            &paths,
            |p| files.borrow().get(p).map(|(s, _)| *s),
            |root, out, saw_dir| {
                *saw_dir = true;
                for (path, (st, _)) in files.borrow().iter() {
                    if path.starts_with(root) {
                        out.push((path.clone(), Some(*st)));
                    }
                }
                Ok(())
            },
            |f, name| {
                files
                    .borrow()
                    .get(f)
                    .map(|(_, text)| text.clone())
                    .ok_or_else(|| format!("missing {name}"))
            },
        )
        .unwrap();
        assert!(s2.index.get("AddedMidRead").is_some());
    }

    #[test]
    fn collect_files_filters_sdl_extensions_recursively_in_sorted_order() {
        let tmp = TempDir::new("collect-files");
        let schema_dir = tmp.path().join("schema");
        let nested_dir = schema_dir.join("sub");
        std::fs::create_dir_all(&nested_dir).unwrap();
        std::fs::write(schema_dir.join("README.md"), "ignored").unwrap();
        std::fs::write(schema_dir.join("z.gql"), "type Z { z: Int }").unwrap();
        std::fs::write(schema_dir.join("a.graphql"), "type A { a: Int }").unwrap();
        std::fs::write(nested_dir.join("b.graphqls"), "type B { b: Int }").unwrap();

        let mut out = Vec::new();
        let mut saw_dir = false;
        collect_files(&schema_dir, &mut out, &mut saw_dir).unwrap();
        assert!(saw_dir);
        let rels: Vec<_> = out
            .iter()
            .map(|(p, _)| p.strip_prefix(&schema_dir).unwrap().to_owned())
            .collect();
        assert_eq!(
            rels,
            vec![
                PathBuf::from("a.graphql"),
                PathBuf::from("sub/b.graphqls"),
                PathBuf::from("z.gql"),
            ]
        );
    }
}
