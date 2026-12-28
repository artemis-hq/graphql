//! End-to-end federation `_entities` `DataLoader` coalescing, chained dispatch,
//! and 1,500-key chunked fan-out tests through `artemis-server`'s `RequestScope`.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use crate::common::v;
use artemis_dataloader::{BatchLoader, DataLoader, LoaderConfig, LoaderRegistry};
use artemis_server::{EntityCtx, Representation, Request, Server, Value};

const TEST_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Default)]
struct BatchLog(Arc<Mutex<Vec<Vec<String>>>>);

impl BatchLog {
    fn record(&self, keys: &[String]) {
        self.0.lock().unwrap().push(keys.to_vec());
    }

    fn batches(&self) -> Vec<Vec<String>> {
        self.0.lock().unwrap().clone()
    }
}

#[derive(Clone)]
struct BlockDataLoader {
    async_yield: bool,
    log: BatchLog,
}

impl BatchLoader for BlockDataLoader {
    type Key = String;
    type Value = Value;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Value>, Self::Error>> + Send {
        self.log.record(keys);
        let keys = keys.to_vec();
        let async_yield = self.async_yield;
        async move {
            if async_yield {
                tokio::task::yield_now().await;
            }
            Ok(keys
                .into_iter()
                .map(|id| {
                    let child_id = if let Some(n) = id
                        .strip_prefix("child-")
                        .and_then(|s| s.parse::<u64>().ok())
                    {
                        Value::String(format!("grandchild-{n}"))
                    } else {
                        Value::Null
                    };
                    let val = Value::object([
                        ("id", Value::String(id.clone())),
                        ("title", Value::String(format!("title-{id}"))),
                        ("childId", child_id),
                    ]);
                    (id, val)
                })
                .collect())
        }
    }
}

#[tokio::test]
async fn federated_entities_multiple_typenames_share_one_dataloader_batch() {
    let run = async {
        let log = BatchLog::default();
        let sdl = r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ping: Boolean }
            type TypeA @key(fields: "id") { id: ID! title: String! }
            type TypeB @key(fields: "id") { id: ID! title: String! }
            type TypeC @key(fields: "id") { id: ID! title: String! }
        "#;

        let log_for_factory = log.clone();
        let server = Server::builder()
            .sdl(sdl)
            .loader_factory(move || {
                DataLoader::new(BlockDataLoader {
                    async_yield: true,
                    log: log_for_factory.clone(),
                })
            })
            .query("ping", |_| Ok(true))
            .entity_loader::<BlockDataLoader>("TypeA", "id")
            .entity_loader_with_key::<BlockDataLoader>("TypeB", |rep| {
                rep.get("id").and_then(Value::as_str).map(str::to_owned)
            })
            .entity_batch("TypeC", |ctx: EntityCtx<'_>, reps: Vec<Representation>| {
                let loader = ctx.loader::<BlockDataLoader>();
                async move {
                    let loader = loader?;
                    let keys: Vec<String> = reps
                        .iter()
                        .map(|r| {
                            r.get("id")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_owned()
                        })
                        .collect();
                    let map = loader.load_many(keys.clone()).await?;
                    Ok(keys
                        .into_iter()
                        .map(|k| Ok(map.get(&k).cloned().unwrap_or(Value::Null)))
                        .collect())
                }
            })
            .build()
            .expect("server builds");

        let query = r"
            query($representations: [_Any!]!) {
                _entities(representations: $representations) {
                    __typename
                    ... on TypeA { id title }
                    ... on TypeB { id title }
                    ... on TypeC { id title }
                }
            }
        ";
        let resp = server
            .execute(Request::new(query).variable(
                "representations",
                v(r#"[
                    { __typename: "TypeB", id: "b1" },
                    { __typename: "TypeA", id: "shared-1" },
                    { __typename: "TypeC", id: "c1" },
                    { __typename: "TypeB", id: "shared-1" },
                    { __typename: "TypeA", id: "a1" },
                    { __typename: "TypeC", id: "shared-1" }
                ]"#),
            ))
            .await;

        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            resp.data.unwrap().to_json_string(),
            concat!(
                r#"{"_entities":["#,
                r#"{"__typename":"TypeB","id":"b1","title":"title-b1"},"#,
                r#"{"__typename":"TypeA","id":"shared-1","title":"title-shared-1"},"#,
                r#"{"__typename":"TypeC","id":"c1","title":"title-c1"},"#,
                r#"{"__typename":"TypeB","id":"shared-1","title":"title-shared-1"},"#,
                r#"{"__typename":"TypeA","id":"a1","title":"title-a1"},"#,
                r#"{"__typename":"TypeC","id":"shared-1","title":"title-shared-1"}"#,
                r#"]}"#,
            )
        );

        let mut batches = log.batches();
        assert_eq!(
            batches.len(),
            1,
            "TypeA, TypeB, and TypeC must coalesce into ONE BlockDataLoader batch: {batches:?}"
        );
        batches[0].sort();
        assert_eq!(batches[0], vec!["a1", "b1", "c1", "shared-1"]);
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("federated multi-typename coalescing timed out");
}

#[derive(Default)]
struct ChainWiring {
    blocks: OnceLock<DataLoader<BlockDataLoader>>,
    experiences: OnceLock<DataLoader<ExperienceBlockDataLoader>>,
}

struct ExperienceBlockDataLoader {
    blocks: DataLoader<BlockDataLoader>,
    log: BatchLog,
}

impl BatchLoader for ExperienceBlockDataLoader {
    type Key = String;
    type Value = Value;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Value>, Self::Error>> + Send {
        self.log.record(keys);
        let keys = keys.to_vec();
        let blocks = self.blocks.clone();
        async move {
            // Each experience loads 1,500 child blocks via `load_many_ordered` (`max_batch_size = 200`).
            let mut out = HashMap::with_capacity(keys.len());
            for id in &keys {
                let child_keys: Vec<String> = (1..=1500).map(|i| format!("child-{i}")).collect();
                let children = blocks.load_many_ordered(child_keys).await?;
                let child_vals: Vec<Value> = children
                    .into_iter()
                    .map(|v| v.unwrap_or(Value::Null))
                    .collect();
                out.insert(
                    id.clone(),
                    Value::object([
                        ("__typename", Value::from("ExperienceBlock")),
                        ("id", Value::String(id.clone())),
                        ("blocks", Value::List(child_vals)),
                    ]),
                );
            }
            Ok(out)
        }
    }
}

struct EntityResolvingDataLoader {
    experiences: DataLoader<ExperienceBlockDataLoader>,
    blocks: DataLoader<BlockDataLoader>,
    log: BatchLog,
}

impl BatchLoader for EntityResolvingDataLoader {
    type Key = String;
    type Value = Value;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Value>, Self::Error>> + Send {
        self.log.record(keys);
        let keys = keys.to_vec();
        let experiences = self.experiences.clone();
        let blocks = self.blocks.clone();
        async move {
            let exp_map = experiences.load_many(keys.clone()).await?;
            let meta_map = blocks
                .load_many(keys.iter().map(|k| format!("meta-{k}")))
                .await?;
            Ok(keys
                .into_iter()
                .map(|id| {
                    let mut exp = exp_map.get(&id).cloned().unwrap_or(Value::Null);
                    if let Value::Object(obj) = &mut exp {
                        let meta_title = meta_map
                            .get(&format!("meta-{id}"))
                            .and_then(|v| v.as_object()?.get("title"))
                            .cloned()
                            .unwrap_or(Value::Null);
                        obj.insert("metaTitle".to_owned(), meta_title);
                    }
                    (id, exp)
                })
                .collect())
        }
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn federated_entities_chained_dataloaders_and_1500_fanout_through_request_scope() {
    let run = async {
        let block_log = BatchLog::default();
        let exp_log = BatchLog::default();
        let entity_log = BatchLog::default();

        let sdl = r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ping: Boolean }
            type ExperienceBlock @key(fields: "id") {
                id: ID!
                metaTitle: String
                blocks: [Block!]!
            }
            type SummaryBlock @key(fields: "id") {
                id: ID!
                title: String!
            }
            type Block {
                id: ID!
                title: String!
                grandchild: Block
            }
        "#;

        let b_log = block_log.clone();
        let e_log = exp_log.clone();
        let r_log = entity_log.clone();

        let server = Server::builder()
            .sdl(sdl)
            .loader_factory_with_data(move |data| {
                let loader = DataLoader::with_config(
                    BlockDataLoader {
                        async_yield: true,
                        log: b_log.clone(),
                    },
                    LoaderConfig::new().max_batch_size(200),
                );
                if let Some(wiring) = data.get::<ChainWiring>() {
                    let _ = wiring.blocks.set(loader.clone());
                }
                loader
            })
            .loader_factory_with_data(move |data| {
                let blocks = data
                    .get::<ChainWiring>()
                    .and_then(|w| w.blocks.get())
                    .expect("BlockDataLoader registered before ExperienceBlockDataLoader")
                    .clone();
                let loader = DataLoader::new(ExperienceBlockDataLoader {
                    blocks,
                    log: e_log.clone(),
                });
                if let Some(wiring) = data.get::<ChainWiring>() {
                    let _ = wiring.experiences.set(loader.clone());
                }
                loader
            })
            .loader_factory_with_data(move |data| {
                let wiring = data.get::<ChainWiring>().expect("ChainWiring present");
                DataLoader::new(EntityResolvingDataLoader {
                    experiences: wiring.experiences.get().unwrap().clone(),
                    blocks: wiring.blocks.get().unwrap().clone(),
                    log: r_log.clone(),
                })
            })
            .query("ping", |_| Ok(true))
            .entity_loader::<EntityResolvingDataLoader>("ExperienceBlock", "id")
            .entity_loader::<BlockDataLoader>("SummaryBlock", "id")
            .resolver("Block", "grandchild", |ctx| {
                let child_id = ctx
                    .parent_value()
                    .as_object()
                    .and_then(|o| o.get("childId"))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let loader = ctx.loader::<BlockDataLoader>();
                Ok(async move {
                    let Some(id) = child_id else {
                        return Ok(None);
                    };
                    let loader = loader?;
                    Ok(loader.load(id).await?)
                })
            })
            .build()
            .expect("server builds");

        let query = r"
            query($representations: [_Any!]!) {
                _entities(representations: $representations) {
                    __typename
                    ... on ExperienceBlock {
                        id
                        metaTitle
                        blocks {
                            id
                            title
                            grandchild {
                                id
                                title
                            }
                        }
                    }
                    ... on SummaryBlock {
                        id
                        title
                    }
                }
            }
        ";

        let resp = server
            .execute(Request::new(query).data(ChainWiring::default()).variable(
                "representations",
                v(r#"[
                            { __typename: "ExperienceBlock", id: "exp-1" },
                            { __typename: "SummaryBlock", id: "sum-1" }
                        ]"#),
            ))
            .await;

        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        let data = resp.data.unwrap();
        let entities = data
            .as_object()
            .unwrap()
            .get("_entities")
            .unwrap()
            .as_list()
            .unwrap();
        assert_eq!(entities.len(), 2);

        let exp = entities[0].as_object().unwrap();
        assert_eq!(exp.get("id"), Some(&Value::from("exp-1")));
        assert_eq!(exp.get("metaTitle"), Some(&Value::from("title-meta-exp-1")));
        let blocks = exp.get("blocks").unwrap().as_list().unwrap();
        assert_eq!(blocks.len(), 1500);
        assert_eq!(
            blocks[0].as_object().unwrap().get("id"),
            Some(&Value::from("child-1"))
        );
        assert_eq!(
            blocks[1499]
                .as_object()
                .unwrap()
                .get("grandchild")
                .unwrap()
                .as_object()
                .unwrap()
                .get("title"),
            Some(&Value::from("title-grandchild-1500"))
        );

        let summary = entities[1].as_object().unwrap();
        assert_eq!(summary.get("id"), Some(&Value::from("sum-1")));
        assert_eq!(summary.get("title"), Some(&Value::from("title-sum-1")));

        assert_eq!(entity_log.batches(), vec![vec!["exp-1".to_owned()]]);
        assert_eq!(exp_log.batches(), vec![vec!["exp-1".to_owned()]]);
        // Every BlockDataLoader chunk across all chained & grandchild waves is <= 200 keys!
        let b_batches = block_log.batches();
        assert!(
            b_batches.iter().all(|chunk| chunk.len() <= 200),
            "chunk exceeded max_batch_size=200: {b_batches:?}"
        );
        // Expected batches:
        // - Wave 1 (SummaryBlock): [sum-1] (1 batch)
        // - Wave 2 (ExperienceBlockDataLoader + EntityResolvingDataLoader): 1500 child blocks (8 chunks) + [meta-exp-1] (1 chunk, or coalesced)
        // - Wave 3 (grandchild resolver): 1500 grandchild blocks (8 chunks)
        let total_block_keys: usize = b_batches.iter().map(Vec::len).sum();
        assert_eq!(total_block_keys, 1 + 1 + 1500 + 1500);
    };

    tokio::time::timeout(TEST_TIMEOUT, run)
        .await
        .expect("chained Wayfair storefront federation test timed out");
}

#[tokio::test]
async fn federated_entity_ctx_resolves_typed_and_named_loaders_from_request_loader_registry() {
    let typed_log = BatchLog::default();
    let named_log = BatchLog::default();
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ping: Boolean }
        type TypeA @key(fields: "id") { id: ID! title: String! }
        type TypeB @key(fields: "id") { id: ID! title: String! }
    "#;

    // Zero `ServerBuilder::loader*` registrations: both entity resolvers
    // pull their loaders from `Request::loader_registry(...)` via `EntityCtx`.
    let server = Server::builder()
        .sdl(sdl)
        .query("ping", |_| Ok(true))
        .entity_batch("TypeA", |ctx: EntityCtx<'_>, reps: Vec<Representation>| {
            let loader = ctx.loader::<BlockDataLoader>();
            async move {
                let loader = loader?;
                let keys: Vec<String> = reps
                    .iter()
                    .filter_map(|r| r.get("id").and_then(Value::as_str).map(str::to_owned))
                    .collect();
                let values = loader.load_many_ordered(keys).await?;
                Ok(values
                    .into_iter()
                    .map(|opt| Ok(opt.unwrap_or(Value::Null)))
                    .collect())
            }
        })
        .entity("TypeB", |ctx: EntityCtx<'_>, rep: Representation| {
            let loader = ctx.loader_named::<BlockDataLoader>("custom");
            async move {
                let loader = loader?;
                let id = rep
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                Ok(loader.load(id).await?.unwrap_or(Value::Null))
            }
        })
        .build()
        .expect("federated server builds");

    let registry = Arc::new(
        LoaderRegistry::new()
            .loader(DataLoader::new(BlockDataLoader {
                async_yield: true,
                log: typed_log.clone(),
            }))
            .loader_named(
                "custom",
                DataLoader::new(BlockDataLoader {
                    async_yield: true,
                    log: named_log.clone(),
                }),
            ),
    );
    let query = "query ($representations: [_Any!]!) { \
        _entities(representations: $representations) { \
            __typename ... on TypeA { id title } ... on TypeB { id title } \
        } \
    }";
    let req = Request::new(query)
        .variable(
            "representations",
            v(r#"[
                { __typename: "TypeA", id: "a1" }, { __typename: "TypeB", id: "b1" },
                { __typename: "TypeA", id: "a2" }, { __typename: "TypeB", id: "b2" }
            ]"#),
        )
        .loader_registry(registry);

    let resp = tokio::time::timeout(TEST_TIMEOUT, server.execute(req))
        .await
        .expect("federated EntityCtx loader_registry test timed out");
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    let data = resp.data.unwrap();
    let entities = data
        .as_object()
        .unwrap()
        .get("_entities")
        .unwrap()
        .as_list()
        .unwrap();
    let titles: Vec<&str> = entities
        .iter()
        .map(|e| {
            e.as_object()
                .unwrap()
                .get("title")
                .unwrap()
                .as_str()
                .unwrap()
        })
        .collect();
    assert_eq!(titles, vec!["title-a1", "title-b1", "title-a2", "title-b2"]);
    assert_eq!(
        typed_log.batches(),
        vec![vec!["a1".to_owned(), "a2".to_owned()]]
    );
    assert_eq!(
        named_log.batches(),
        vec![vec!["b1".to_owned(), "b2".to_owned()]]
    );
}
