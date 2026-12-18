//! Shared token-stream fixtures and multi-item crate workloads for the
//! `expand` (latency) and `expand_allocs` (deterministic allocations and
//! emitted-code size) benches.

#![allow(dead_code, unreachable_pub)]

use std::path::PathBuf;

use proc_macro2::{TokenStream, TokenTree};
use quote::{format_ident, quote};

pub const SCHEMA: &str = "tests/fixtures/library.graphql";

pub fn small_block() -> TokenStream {
    quote! {
        impl Library {
            #[query]
            fn book(id: String, #[data] shelf: &Shelf) -> Option<Value> { todo!() }
            #[query]
            async fn books(first: i64, genre: Option<Genre>, filter: Option<BookFilter>, #[data] shelf: Arc<Shelf>) -> Result<Vec<Value>, Error> { todo!() }
            #[resolver(Book)]
            fn author(#[parent("authorId")] id: String) -> Value { todo!() }
            #[entity(Book)]
            fn book_ref(id: String, #[data] shelf: &Shelf) -> Option<Value> { todo!() }
        }
    }
}

/// 40 methods over 10 object types (not SDL-checked: the fixture schema
/// has no such fields).
pub fn large_block() -> TokenStream {
    let methods = (0..10).map(|t| {
        let ty = format_ident!("Type{t}");
        let (a, b, c, d) = (
            format_ident!("field_a{t}"),
            format_ident!("field_b{t}"),
            format_ident!("field_c{t}"),
            format_ident!("root{t}"),
        );
        quote! {
            #[resolver(#ty)]
            fn #a(#[parent("id")] id: String, #[data] store: &Store) -> Option<Value> { todo!() }
            #[resolver(#ty)]
            async fn #b(#[parent("ownerId")] owner: String, owners: DataLoader<OwnerLoader>) -> Result<Value, Error> { todo!() }
            #[resolver(#ty.renamedC)]
            fn #c(first: Option<i32>, after: Option<String>, ctx: &Ctx<'_>) -> Result<Vec<Value>, Error> { todo!() }
            #[query]
            async fn #d(id: String, #[data] store: Arc<Store>) -> Result<Option<Value>, Error> { todo!() }
        }
    });
    quote! { impl Big { #(#methods)* } }
}

pub fn query_fn() -> TokenStream {
    quote! {
        async fn books(first: i64, genre: Option<Genre>, filter: Option<BookFilter>, #[data] shelf: Arc<Shelf>) -> Result<Vec<Value>, Error> { todo!() }
    }
}

pub fn entity_single_fn() -> TokenStream {
    quote! { fn author_ref(id: String) -> Value { todo!() } }
}

pub fn entity_batch_fn() -> TokenStream {
    quote! {
        async fn authors(reps: Vec<Representation>, #[data] store: Arc<Store>) -> Result<Vec<Option<Value>>, Error> { todo!() }
    }
}

pub fn entity_loader_fn() -> TokenStream {
    quote! { fn author_key(id: String) -> String { id } }
}

pub fn entity_loader_struct() -> TokenStream {
    quote! { struct AuthorEntity; }
}

pub fn derive_input_object_item() -> TokenStream {
    quote! {
        struct BookInput {
            title: String,
            genre: Genre,
            published: Option<DateTime>,
            #[graphql(default = 100)]
            pages: i32,
        }
    }
}

pub fn derive_input_object_checked_item() -> TokenStream {
    quote! {
        #[graphql(schema = #SCHEMA)]
        struct BookInput { title: String, genre: Genre, published: Option<DateTime>, pages: i32 }
    }
}

pub fn derive_enum_item() -> TokenStream {
    quote! { enum Genre { ScienceFiction, Poetry, #[graphql(name = "HISTORY")] Past } }
}

pub fn derive_scalar_item() -> TokenStream {
    quote! {
        #[graphql(serialize = datetime::serialize, parse = datetime::parse)]
        struct DateTime(i64);
    }
}

pub fn cf_object_block() -> TokenStream {
    let methods = (0..10).map(|i| {
        let sync_fn = format_ident!("item_{i}");
        let async_fn = format_ident!("fetch_item_{i}");
        quote! {
            /// Get an item by id.
            fn #sync_fn(&self, id: String, #[graphql(default = 10)] limit: i64) -> Option<Item> {
                let _ = (self, id, limit);
                let mut total = 0;
                for n in 0..10 {
                    total += n;
                }
                let _ = total;
                None
            }
            /// Fetch an item asynchronously.
            async fn #async_fn(id: String, #[data] store: Arc<Store>) -> Result<Vec<Item>, Error> {
                let _ = (id, store);
                Ok(Vec::new())
            }
        }
    });
    quote! { impl Query { #(#methods)* } }
}

pub fn cf_simple_object_item() -> TokenStream {
    quote! {
        /// A catalog product.
        #[graphql(key = "id", complex)]
        struct Product {
            /// Unique identifier.
            id: Id,
            /// Display title.
            title: String,
            price_cents: i64,
            in_stock: bool,
            tags: Vec<String>,
            #[graphql(skip)]
            author_id: i64,
        }
    }
}

pub fn cf_input_object_item() -> TokenStream {
    quote! {
        struct ProductFilter {
            min_price: Option<i64>,
            max_price: Option<i64>,
            #[graphql(default = 20)]
            limit: i64,
            #[graphql(default = true)]
            include_archived: bool,
        }
    }
}

pub fn cf_enum_item() -> TokenStream {
    quote! {
        /// Publication status.
        enum Status {
            /// Active item.
            Active,
            PendingReview,
            #[deprecated(note = "use ARCHIVED")]
            LegacyHidden,
            #[graphql(name = "ARCHIVED")]
            Archived,
        }
    }
}

pub fn cf_union_item() -> TokenStream {
    quote! {
        enum SearchHit {
            Product(Product),
            Author(Author),
            Review(Review),
            Category(Category),
        }
    }
}

pub fn cf_interface_item() -> TokenStream {
    quote! {
        #[graphql(
            field(name = "id", ty = "Id", desc = "Unique identifier"),
            field(name = "label", ty = "String")
        )]
        enum Node {
            Product(Product),
            Author(Author),
            Review(Review),
        }
    }
}

/// One macro invocation in a whole-crate workload.
pub enum Invocation {
    Resolvers {
        attr: TokenStream,
        item: TokenStream,
    },
    DeriveEnum(TokenStream),
    DeriveInputObject(TokenStream),
}

impl Invocation {
    pub fn expand(&self) -> TokenStream {
        match self {
            Self::Resolvers { attr, item } => {
                artemis_macros_impl::resolvers(attr.clone(), item.clone())
            }
            Self::DeriveEnum(item) => artemis_macros_impl::derive_enum(item.clone()),
            Self::DeriveInputObject(item) => artemis_macros_impl::derive_input_object(item.clone()),
        }
    }
}

/// A temporary SDL file on disk plus a realistic crate's worth of
/// SDL-checked macro invocations against it.
pub struct CrateWorkload {
    path: PathBuf,
    pub items: Vec<Invocation>,
}

impl CrateWorkload {
    /// Generate `domains` domain modules (4 macro invocations per domain:
    /// 1 `Enum`, 2 `InputObject`s, and 1 4-method `#[resolvers]` block)
    /// checked against `sdl`.
    pub fn new(tag: &str, sdl: &str, domains: usize) -> Self {
        let dir =
            std::env::temp_dir().join(format!("artemis-schema-first-bench-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create bench temp dir");
        let path = dir.join(format!("{tag}.graphql"));
        std::fs::write(&path, sdl).expect("write bench SDL");
        let path_str = path.to_str().expect("utf-8 temp path");

        let mut items = Vec::with_capacity(domains * 4);
        for i in 0..domains {
            let status = format_ident!("Domain{i}Status");
            let filter = format_ident!("Domain{i}Filter");
            let lookup = format_ident!("Domain{i}Lookup");
            let entity = format_ident!("Domain{i}Entity");
            let resolvers = format_ident!("Domain{i}Resolvers");
            let get_fn = format_ident!("domain{i}");
            let list_fn = format_ident!("domain{i}_list");

            items.push(Invocation::DeriveEnum(quote! {
                #[graphql(schema = #path_str)]
                enum #status { Draft, Active, Archived }
            }));
            items.push(Invocation::DeriveInputObject(quote! {
                #[graphql(schema = #path_str)]
                struct #filter {
                    statuses: Option<Vec<#status>>,
                    search: Option<String>,
                    min_score: f64,
                    limit: i32,
                    include_archived: bool,
                }
            }));
            items.push(Invocation::DeriveInputObject(quote! {
                #[graphql(schema = #path_str)]
                struct #lookup {
                    id: Option<String>,
                    slug: Option<String>,
                }
            }));
            items.push(Invocation::Resolvers {
                attr: quote!(#entity, schema = #path_str),
                item: quote! {
                    impl #resolvers {
                        #[query]
                        async fn #get_fn(lookup: #lookup, #[data] store: Arc<Store>) -> Result<Option<Value>, Error> { todo!() }
                        #[query]
                        fn #list_fn(filter: Option<#filter>, after: Option<String>, #[data] store: &Store) -> Value { todo!() }
                        #[resolver]
                        fn tags(#[parent("id")] id: String, limit: i32) -> Vec<String> { todo!() }
                        #[entity]
                        fn entity_ref(id: String, #[data] store: &Store) -> Option<Value> { todo!() }
                    }
                },
            });
        }
        Self { path, items }
    }

    pub fn expand_all(&self) {
        for item in &self.items {
            std::hint::black_box(item.expand());
        }
    }

    pub fn total_tokens(&self) -> usize {
        self.items.iter().map(|i| count_tokens(&i.expand())).sum()
    }

    pub fn assert_all_clean(&self, what: &str) {
        for (idx, item) in self.items.iter().enumerate() {
            let out = item.expand();
            assert_clean(&out, &format!("{what}[{idx}]"));
        }
    }
}

impl Drop for CrateWorkload {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Count every token in `stream` recursively (a delimited group counts as
/// its 2 delimiters plus its contents). Used as a deterministic proxy for
/// the amount of expanded code handed to rustc.
pub fn count_tokens(stream: &TokenStream) -> usize {
    let mut n = 0;
    for tt in stream.clone() {
        match tt {
            TokenTree::Group(g) => {
                n += 2 + count_tokens(&g.stream());
            }
            TokenTree::Ident(_) | TokenTree::Punct(_) | TokenTree::Literal(_) => {
                n += 1;
            }
        }
    }
    n
}

/// Every benchmarked input must expand without errors, or the numbers
/// would measure the error path.
pub fn assert_clean(out: &TokenStream, what: &str) {
    let text = out.to_string();
    assert!(!text.contains("compile_error"), "{what}: {text}");
}
