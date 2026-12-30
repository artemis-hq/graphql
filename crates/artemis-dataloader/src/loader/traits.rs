//! Public loader traits, adapters, and object-safe dispatch interface.

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::pin::Pin;

use super::LoaderConfig;

/// Internal batch output representation used by [`DataLoader`](super::DataLoader) so
/// [`PositionalBatchLoader`], [`TryBatchLoader`], and
/// [`TryPositionalBatchLoader`] can settle batch slots directly without
/// double-wrapping `Result` or allocating unnecessary `HashMap`s.
#[doc(hidden)]
pub enum BatchOutput<K, V, E = std::convert::Infallible> {
    /// Keyed map output returned by [`BatchLoader::load_batch`].
    Map(HashMap<K, V>),
    /// Positional output aligned 1:1 with `keys` returned by
    /// [`PositionalBatchLoader::load_batch_positional`].
    Positional(Vec<Option<V>>),
    /// Per-key fallible map output returned by [`TryBatchLoader::load_batch_try`].
    TryMap(HashMap<K, Result<V, E>>),
    /// Per-key fallible positional output aligned 1:1 with `keys` returned by
    /// [`TryPositionalBatchLoader::load_batch_try_positional`].
    TryPositional(Vec<Option<Result<V, E>>>),
}

/// Trait implemented by backend data sources to load a batch of keys at once.
///
/// The returned `HashMap` maps each found key to its value. Keys omitted from the
/// returned map resolve to `Ok(None)` in [`DataLoader::load`](super::DataLoader::load).
pub trait BatchLoader: Send + Sync {
    /// Key type used to identify items in a batch.
    type Key: Eq + Hash + Clone + Send + Sync + 'static;
    /// Value type returned for each key.
    type Value: Clone + Send + Sync + 'static;
    /// Error type returned if the batch load fails.
    type Error: Clone + Send + Sync + 'static;

    /// Whether [`Self::load_batch_output`] can fail single keys of a batch that
    /// otherwise succeeds, so bulk callers know to keep per-key outcomes apart.
    #[doc(hidden)]
    const PER_KEY_ERRORS: bool = false;

    /// Load values for `keys` in a single batch call.
    fn load_batch(
        &self,
        keys: &[Self::Key],
    ) -> impl Future<Output = Result<HashMap<Self::Key, Self::Value>, Self::Error>> + Send;

    /// Default [`LoaderConfig`] used by [`DataLoader::new`](super::DataLoader::new).
    ///
    /// Defaults to [`LoaderConfig::new()`]. Callers passing an explicit config
    /// to [`DataLoader::with_config`](super::DataLoader::with_config) always override this value.
    fn default_config(&self) -> LoaderConfig {
        LoaderConfig::new()
    }

    /// Internal dispatch entry point used by [`DataLoader`](super::DataLoader).
    ///
    /// Regular [`BatchLoader`] implementations inherit this default method,
    /// which forwards to [`Self::load_batch`]. [`Positional`], [`TryLoader`],
    /// and [`TryPositional`] override it to preserve positional or per-key
    /// failure structure directly.
    #[doc(hidden)]
    #[allow(clippy::type_complexity)]
    fn load_batch_output(
        &self,
        keys: &[Self::Key],
    ) -> impl Future<Output = Result<BatchOutput<Self::Key, Self::Value, Self::Error>, Self::Error>> + Send
    {
        async move { self.load_batch(keys).await.map(BatchOutput::Map) }
    }
}

/// Variant of [`BatchLoader`] for backends that return values aligned 1:1 with
/// the input `keys` slice (`results.len() == keys.len()`), avoiding
/// intermediate `HashMap` allocation and key re-hashing.
///
/// Use [`DataLoader::from_positional`](super::DataLoader::from_positional) or
/// [`DataLoader::from_positional_with_config`](super::DataLoader::from_positional_with_config)
/// to construct a [`DataLoader`](super::DataLoader) backed by a `PositionalBatchLoader`.
pub trait PositionalBatchLoader: Send + Sync {
    /// Key type used to identify items in a batch.
    type Key: Eq + Hash + Clone + Send + Sync + 'static;
    /// Value type returned for each key.
    type Value: Clone + Send + Sync + 'static;
    /// Error type returned if the batch load fails.
    type Error: Clone + Send + Sync + 'static;

    /// Load values positionally for `keys`.
    ///
    /// Element `i` corresponds to `keys[i]` (`None` means not found).
    /// If the returned `Vec` is shorter than `keys`, trailing keys resolve to
    /// `Ok(None)`; if longer, extra elements are ignored.
    fn load_batch_positional(
        &self,
        keys: &[Self::Key],
    ) -> impl Future<Output = Result<Vec<Option<Self::Value>>, Self::Error>> + Send;

    /// Default [`LoaderConfig`] used by
    /// [`DataLoader::from_positional`](super::DataLoader::from_positional).
    ///
    /// Defaults to [`LoaderConfig::new()`]. Callers passing an explicit config
    /// to [`DataLoader::from_positional_with_config`](super::DataLoader::from_positional_with_config)
    /// always override this value.
    fn default_config(&self) -> LoaderConfig {
        LoaderConfig::new()
    }
}

/// Adapter wrapping a [`PositionalBatchLoader`] so it can be stored in a
/// [`DataLoader`](super::DataLoader) and registered in a
/// [`LoaderRegistry`](crate::LoaderRegistry).
///
/// Prefer constructing a positional loader via
/// [`DataLoader::from_positional`](super::DataLoader::from_positional)
/// or [`DataLoader::from_positional_with_config`](super::DataLoader::from_positional_with_config).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Positional<L>(pub L);

impl<L> Positional<L> {
    /// Wrap a [`PositionalBatchLoader`].
    #[inline]
    pub const fn new(loader: L) -> Self {
        Self(loader)
    }

    /// Borrow the underlying [`PositionalBatchLoader`].
    #[inline]
    pub const fn inner(&self) -> &L {
        &self.0
    }

    /// Unwrap and return the underlying [`PositionalBatchLoader`].
    #[inline]
    pub fn into_inner(self) -> L {
        self.0
    }
}

impl<L> BatchLoader for Positional<L>
where
    L: PositionalBatchLoader,
{
    type Key = L::Key;
    type Value = L::Value;
    type Error = L::Error;

    async fn load_batch(
        &self,
        keys: &[Self::Key],
    ) -> Result<HashMap<Self::Key, Self::Value>, Self::Error> {
        let values = self.0.load_batch_positional(keys).await?;
        let mut map = HashMap::with_capacity(values.len().min(keys.len()));
        for (key, value) in keys.iter().zip(values) {
            if let Some(v) = value {
                map.entry(key.clone()).or_insert(v);
            }
        }
        Ok(map)
    }

    fn default_config(&self) -> LoaderConfig {
        self.0.default_config()
    }

    #[doc(hidden)]
    async fn load_batch_output(
        &self,
        keys: &[Self::Key],
    ) -> Result<BatchOutput<Self::Key, Self::Value, Self::Error>, Self::Error> {
        self.0
            .load_batch_positional(keys)
            .await
            .map(BatchOutput::Positional)
    }
}

/// Variant of [`BatchLoader`] whose batch call can succeed or fail independently
/// for each key (analogous to `DataLoader<K, Try<V>>`).
///
/// - Key absent from the returned map -> resolves to `Ok(None)`.
/// - Key mapped to `Ok(v)` -> resolves to `Ok(Some(v))`.
/// - Key mapped to `Err(e)` -> resolves to `Err(e)` (and respects
///   [`LoaderConfig::cache_errors`] individually without affecting sibling keys).
/// - Outer `Err(e)` -> fails every key in the batch with `Err(e)`.
///
/// Use [`DataLoader::from_try`](super::DataLoader::from_try) or
/// [`DataLoader::from_try_with_config`](super::DataLoader::from_try_with_config) to
/// construct a [`DataLoader`](super::DataLoader) backed by a `TryBatchLoader`.
pub trait TryBatchLoader: Send + Sync {
    /// Key type used to identify items in a batch.
    type Key: Eq + Hash + Clone + Send + Sync + 'static;
    /// Value type returned for each successful key.
    type Value: Clone + Send + Sync + 'static;
    /// Error type returned for a per-key or whole-batch failure.
    type Error: Clone + Send + Sync + 'static;

    /// Load per-key fallible values for `keys` in a single batch call.
    #[allow(clippy::type_complexity)]
    fn load_batch_try(
        &self,
        keys: &[Self::Key],
    ) -> impl Future<
        Output = Result<HashMap<Self::Key, Result<Self::Value, Self::Error>>, Self::Error>,
    > + Send;

    /// Default [`LoaderConfig`] used by [`DataLoader::from_try`](super::DataLoader::from_try).
    ///
    /// Defaults to [`LoaderConfig::new()`]. Callers passing an explicit config
    /// to [`DataLoader::from_try_with_config`](super::DataLoader::from_try_with_config)
    /// always override this value.
    fn default_config(&self) -> LoaderConfig {
        LoaderConfig::new()
    }
}

/// Adapter wrapping a [`TryBatchLoader`] so it can be stored in a
/// [`DataLoader`](super::DataLoader) and registered in a
/// [`LoaderRegistry`](crate::LoaderRegistry).
///
/// Prefer constructing a try loader via
/// [`DataLoader::from_try`](super::DataLoader::from_try) or
/// [`DataLoader::from_try_with_config`](super::DataLoader::from_try_with_config).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TryLoader<L>(pub L);

impl<L> TryLoader<L> {
    /// Wrap a [`TryBatchLoader`].
    #[inline]
    pub const fn new(loader: L) -> Self {
        Self(loader)
    }

    /// Borrow the underlying [`TryBatchLoader`].
    #[inline]
    pub const fn inner(&self) -> &L {
        &self.0
    }

    /// Unwrap and return the underlying [`TryBatchLoader`].
    #[inline]
    pub fn into_inner(self) -> L {
        self.0
    }
}

impl<L> BatchLoader for TryLoader<L>
where
    L: TryBatchLoader,
{
    type Key = L::Key;
    type Value = L::Value;
    type Error = L::Error;

    const PER_KEY_ERRORS: bool = true;

    async fn load_batch(
        &self,
        keys: &[Self::Key],
    ) -> Result<HashMap<Self::Key, Self::Value>, Self::Error> {
        let mut try_map = self.0.load_batch_try(keys).await?;
        let mut map = HashMap::with_capacity(try_map.len().min(keys.len()));
        for key in keys {
            if let Some(res) = try_map.remove(key) {
                map.insert(key.clone(), res?);
            }
        }
        Ok(map)
    }

    fn default_config(&self) -> LoaderConfig {
        self.0.default_config()
    }

    #[doc(hidden)]
    async fn load_batch_output(
        &self,
        keys: &[Self::Key],
    ) -> Result<BatchOutput<Self::Key, Self::Value, Self::Error>, Self::Error> {
        self.0.load_batch_try(keys).await.map(BatchOutput::TryMap)
    }
}

/// Positional variant of [`TryBatchLoader`] for backends that return per-key
/// fallible results aligned 1:1 with the input `keys` slice, avoiding
/// intermediate `HashMap` allocation and key re-hashing.
///
/// - Element `None` -> resolves to `Ok(None)`.
/// - Element `Some(Ok(v))` -> resolves to `Ok(Some(v))`.
/// - Element `Some(Err(e))` -> resolves to `Err(e)` (and respects
///   [`LoaderConfig::cache_errors`] individually without affecting sibling keys).
/// - Outer `Err(e)` -> fails every key in the batch with `Err(e)`.
/// - If the returned `Vec` is shorter than `keys`, trailing keys resolve to
///   `Ok(None)`; if longer, extra elements are ignored.
///
/// Use [`DataLoader::from_try_positional`](super::DataLoader::from_try_positional) or
/// [`DataLoader::from_try_positional_with_config`](super::DataLoader::from_try_positional_with_config)
/// to construct a [`DataLoader`](super::DataLoader) backed by a `TryPositionalBatchLoader`.
pub trait TryPositionalBatchLoader: Send + Sync {
    /// Key type used to identify items in a batch.
    type Key: Eq + Hash + Clone + Send + Sync + 'static;
    /// Value type returned for each successful key.
    type Value: Clone + Send + Sync + 'static;
    /// Error type returned for a per-key or whole-batch failure.
    type Error: Clone + Send + Sync + 'static;

    /// Load per-key fallible values positionally for `keys`.
    #[allow(clippy::type_complexity)]
    fn load_batch_try_positional(
        &self,
        keys: &[Self::Key],
    ) -> impl Future<Output = Result<Vec<Option<Result<Self::Value, Self::Error>>>, Self::Error>> + Send;

    /// Default [`LoaderConfig`] used by
    /// [`DataLoader::from_try_positional`](super::DataLoader::from_try_positional).
    ///
    /// Defaults to [`LoaderConfig::new()`]. Callers passing an explicit config
    /// to [`DataLoader::from_try_positional_with_config`](super::DataLoader::from_try_positional_with_config)
    /// always override this value.
    fn default_config(&self) -> LoaderConfig {
        LoaderConfig::new()
    }
}

/// Adapter wrapping a [`TryPositionalBatchLoader`] so it can be stored in a
/// [`DataLoader`](super::DataLoader) and registered in a
/// [`LoaderRegistry`](crate::LoaderRegistry).
///
/// Prefer constructing a try positional loader via
/// [`DataLoader::from_try_positional`](super::DataLoader::from_try_positional) or
/// [`DataLoader::from_try_positional_with_config`](super::DataLoader::from_try_positional_with_config).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TryPositional<L>(pub L);

impl<L> TryPositional<L> {
    /// Wrap a [`TryPositionalBatchLoader`].
    #[inline]
    pub const fn new(loader: L) -> Self {
        Self(loader)
    }

    /// Borrow the underlying [`TryPositionalBatchLoader`].
    #[inline]
    pub const fn inner(&self) -> &L {
        &self.0
    }

    /// Unwrap and return the underlying [`TryPositionalBatchLoader`].
    #[inline]
    pub fn into_inner(self) -> L {
        self.0
    }
}

impl<L> BatchLoader for TryPositional<L>
where
    L: TryPositionalBatchLoader,
{
    type Key = L::Key;
    type Value = L::Value;
    type Error = L::Error;

    const PER_KEY_ERRORS: bool = true;

    async fn load_batch(
        &self,
        keys: &[Self::Key],
    ) -> Result<HashMap<Self::Key, Self::Value>, Self::Error> {
        let values = self.0.load_batch_try_positional(keys).await?;
        let mut map = HashMap::with_capacity(values.len().min(keys.len()));
        for (key, value) in keys.iter().zip(values) {
            if let Some(res) = value {
                let v = res?;
                map.entry(key.clone()).or_insert(v);
            }
        }
        Ok(map)
    }

    fn default_config(&self) -> LoaderConfig {
        self.0.default_config()
    }

    #[doc(hidden)]
    async fn load_batch_output(
        &self,
        keys: &[Self::Key],
    ) -> Result<BatchOutput<Self::Key, Self::Value, Self::Error>, Self::Error> {
        self.0
            .load_batch_try_positional(keys)
            .await
            .map(BatchOutput::TryPositional)
    }
}

/// Boxed, `Send` future returned by [`Dispatchable::dispatch_boxed`].
pub type DispatchFuture<'a> = Pin<Box<dyn Future<Output = usize> + Send + 'a>>;

/// Object-safe dispatch interface implemented by every [`DataLoader`](super::DataLoader) and
/// [`LoaderRegistry`](crate::LoaderRegistry).
///
/// Used by [`LoaderRegistry`](crate::LoaderRegistry) and external request
/// scopes (such as `artemis-server`) to drive batching without knowing concrete
/// key or value types.
pub trait Dispatchable: Send + Sync {
    /// Returns `true` if any queued keys are waiting to be dispatched.
    fn has_pending(&self) -> bool;

    /// Returns the number of keys currently queued for dispatch.
    fn pending_len(&self) -> usize;

    /// Dispatch all currently queued keys, returning the number of keys dispatched.
    ///
    /// For a [`DataLoader`](super::DataLoader) this runs a **single wave**: keys queued while the
    /// wave is in flight (chained loads on other loaders, or re-entrant loads on
    /// this one awaited inside [`BatchLoader::load_batch`]) are left pending for
    /// the caller to dispatch concurrently, as
    /// [`LoaderRegistry::dispatch_all`](crate::LoaderRegistry::dispatch_all) and
    /// `artemis-core`'s executor driver do. A caller that only awaits this
    /// future while such a load is outstanding will never see it resolve; use
    /// [`DataLoader::dispatch`](super::DataLoader::dispatch) to drive re-entrant waves of a standalone loader.
    /// For a [`LoaderRegistry`](crate::LoaderRegistry) this is
    /// [`LoaderRegistry::dispatch_all`](crate::LoaderRegistry::dispatch_all),
    /// which drives chained waves itself.
    fn dispatch_boxed(&self) -> DispatchFuture<'_>;
}
