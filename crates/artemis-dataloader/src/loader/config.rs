//! [`LoaderConfig`] options for [`DataLoader`](super::DataLoader).

use crate::slot::ChunkLayout;

/// Configuration options for a [`DataLoader`](super::DataLoader).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoaderConfig {
    /// Enable per-request memoization across dispatches (default: `true`).
    pub caching: bool,
    /// Deduplicate identical keys within the same pending batch even when
    /// `caching` is disabled (default: `true`).
    pub deduplicate: bool,
    /// Optional upper bound on the number of keys passed to a single
    /// [`BatchLoader::load_batch`](super::BatchLoader::load_batch) call. When exceeded, batches are split into chunks
    /// executed concurrently during [`DataLoader::dispatch`](super::DataLoader::dispatch). `None` means unlimited.
    pub max_batch_size: Option<usize>,
    /// Whether batch errors should be cached when `caching` is enabled (default: `false`).
    pub cache_errors: bool,
}

impl Default for LoaderConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl LoaderConfig {
    /// Create a default configuration: caching enabled, deduplication enabled,
    /// unlimited batch size, and error caching disabled.
    pub const fn new() -> Self {
        Self {
            caching: true,
            deduplicate: true,
            max_batch_size: None,
            cache_errors: false,
        }
    }

    /// Enable or disable per-request caching.
    pub const fn caching(mut self, enabled: bool) -> Self {
        self.caching = enabled;
        self
    }

    /// Enable or disable within-batch deduplication (applies when caching is disabled;
    /// when caching is enabled, duplicate keys always share the cached entry).
    pub const fn deduplication(mut self, enabled: bool) -> Self {
        self.deduplicate = enabled;
        self
    }

    /// Set the maximum number of keys per [`BatchLoader::load_batch`](super::BatchLoader::load_batch) invocation.
    ///
    /// A value of `0` is clamped to `1`.
    pub const fn max_batch_size(mut self, max_batch_size: usize) -> Self {
        let clamped = if max_batch_size == 0 {
            1
        } else {
            max_batch_size
        };
        self.max_batch_size = Some(clamped);
        self
    }

    /// Configure whether batch errors are cached (only applies when `caching` is `true`).
    pub const fn cache_errors(mut self, enabled: bool) -> Self {
        self.cache_errors = enabled;
        self
    }

    #[inline]
    pub(super) fn chunk_layout(&self) -> ChunkLayout {
        ChunkLayout::from_max_batch_size(self.max_batch_size)
    }
}
