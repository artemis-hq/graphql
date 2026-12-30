//! Dataloader registration: factories registered once on the builder and
//! instantiated into per-request scoped loaders.

use std::any::{Any, TypeId, type_name};
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use crate::context::LoaderContext;
use artemis_dataloader::{BatchLoader, DataLoader, Dispatchable, LoaderObserver};

/// A type-erased per-request [`DataLoader`] stored inside [`crate::context::RequestScope`].
///
/// Relies on Rust 1.86+ trait upcasting (`&dyn ScopedLoader as &dyn Any`) so
/// downcasting avoids an extra `as_any` virtual dispatch on every `Ctx::loader`
/// call.
pub(crate) trait ScopedLoader: Dispatchable + Any + Send + Sync {}

impl<L> ScopedLoader for DataLoader<L> where L: BatchLoader + 'static {}

/// How a loader is looked up: by its loader type `L` or by name.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum LoaderKey {
    Type(TypeId, &'static str),
    Named(String),
}

impl LoaderKey {
    pub(crate) fn of<L>() -> Self
    where
        L: BatchLoader + 'static,
    {
        let t = LoaderType::of::<L>();
        Self::Type(t.id, t.name)
    }
}

/// The `DataLoader<L>` type a loader has (a named loader is looked up by
/// name *and* type, so both must match).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct LoaderType {
    id: TypeId,
    pub(crate) name: &'static str,
}

impl LoaderType {
    pub(crate) fn of<L>() -> Self
    where
        L: BatchLoader + 'static,
    {
        Self {
            id: TypeId::of::<DataLoader<L>>(),
            name: type_name::<L>(),
        }
    }
}

impl fmt::Display for LoaderKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Type(_, name) => write!(f, "`{name}`"),
            Self::Named(name) => write!(f, "\"{name}\""),
        }
    }
}

/// What a dataloader is looked up by from an entity resolver (borrowed, so
/// checking it allocates nothing).
#[derive(Clone, Copy)]
pub(crate) enum LoaderLookup<'a> {
    Type(LoaderType),
    Named(&'a str),
}

impl LoaderLookup<'_> {
    /// `true` if a loader registered under `key` is the one looked up.
    pub(crate) fn matches(self, key: &LoaderKey) -> bool {
        match (self, key) {
            (Self::Type(t), LoaderKey::Type(id, _)) => t.id == *id,
            (Self::Named(name), LoaderKey::Named(registered)) => name == registered,
            _ => false,
        }
    }
}

impl fmt::Display for LoaderLookup<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Type(t) => write!(f, "`{}`", t.name),
            Self::Named(name) => write!(f, "\"{name}\""),
        }
    }
}

/// Creates a request's `DataLoader` as a boxed [`ScopedLoader`]. A trait object
/// rather than a closure so its vtable also answers [`Create::loader_type`]
/// without a field per factory.
trait Create: Send + Sync {
    fn create(
        &self,
        ctx: LoaderContext<'_>,
        observer: Option<&Arc<dyn LoaderObserver>>,
        fallback_name: Option<&str>,
    ) -> Box<dyn ScopedLoader>;
    fn loader_type(&self) -> LoaderType;
}

struct LoaderCreate<L, F> {
    f: F,
    _types: PhantomData<fn() -> L>,
}

impl<L, F> Create for LoaderCreate<L, F>
where
    L: BatchLoader + 'static,
    F: Fn(LoaderContext<'_>) -> DataLoader<L> + Send + Sync + 'static,
{
    #[inline]
    fn create(
        &self,
        ctx: LoaderContext<'_>,
        observer: Option<&Arc<dyn LoaderObserver>>,
        fallback_name: Option<&str>,
    ) -> Box<dyn ScopedLoader> {
        let mut loader = (self.f)(ctx);
        if let Some(obs) = observer {
            loader = loader.add_observer(Arc::clone(obs));
        }
        // After attaching, and also without a server observer: the factory may
        // have attached one of its own.
        if let Some(name) = fallback_name {
            loader.set_registered_name(name);
        }
        Box::new(loader)
    }

    fn loader_type(&self) -> LoaderType {
        LoaderType::of::<L>()
    }
}

/// A registered loader: creates a fresh `DataLoader` for each request.
pub(crate) struct LoaderFactory {
    pub(crate) key: LoaderKey,
    create: Box<dyn Create>,
}

impl LoaderFactory {
    pub(crate) fn typed<L, F>(f: F) -> Self
    where
        L: BatchLoader + 'static,
        F: Fn(&artemis_core::RequestData) -> DataLoader<L> + Send + Sync + 'static,
    {
        Self::typed_with_context(move |ctx| f(ctx.request_data()))
    }

    pub(crate) fn typed_with_context<L, F>(f: F) -> Self
    where
        L: BatchLoader + 'static,
        F: Fn(LoaderContext<'_>) -> DataLoader<L> + Send + Sync + 'static,
    {
        Self {
            key: LoaderKey::of::<L>(),
            create: Box::new(LoaderCreate {
                f,
                _types: PhantomData,
            }),
        }
    }

    pub(crate) fn named<L, F>(name: String, f: F) -> Self
    where
        L: BatchLoader + 'static,
        F: Fn(&artemis_core::RequestData) -> DataLoader<L> + Send + Sync + 'static,
    {
        Self::named_with_context(name, move |ctx| f(ctx.request_data()))
    }

    pub(crate) fn named_with_context<L, F>(name: String, f: F) -> Self
    where
        L: BatchLoader + 'static,
        F: Fn(LoaderContext<'_>) -> DataLoader<L> + Send + Sync + 'static,
    {
        Self {
            key: LoaderKey::Named(name),
            create: Box::new(LoaderCreate {
                f,
                _types: PhantomData,
            }),
        }
    }

    /// The `DataLoader<L>` type this factory creates.
    pub(crate) fn loader_type(&self) -> LoaderType {
        self.create.loader_type()
    }

    #[inline]
    pub(crate) fn create(
        &self,
        ctx: LoaderContext<'_>,
        observer: Option<&Arc<dyn LoaderObserver>>,
    ) -> Box<dyn ScopedLoader> {
        let fallback_name = match &self.key {
            LoaderKey::Named(name) => Some(name.as_str()),
            LoaderKey::Type(_, _) => None,
        };
        self.create.create(ctx, observer, fallback_name)
    }
}
