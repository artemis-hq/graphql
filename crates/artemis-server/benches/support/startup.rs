//! Startup build-time benchmarks (plain vs federated schemas).

use artemis_bench::corpora::federation::PRODUCTS_SDL;
use artemis_bench::corpora::graphql;
use artemis_core::{Schema, SchemaBuilder, TypeDef, Value};
use artemis_federation::{RepresentationEntityResolver, SubgraphBuilder};
use artemis_server::Server;

/// A plain (non-federated) schema of moderate size.
pub(super) const SHOP_SDL: &str = r"
scalar Money

type Query {
  products(first: Int = 10): [Product!]!
  product(id: ID!): Product
  categories: [Category!]!
  viewer: User
}

type Mutation {
  addToCart(productId: ID!, quantity: Int!): Cart!
  checkout: Order!
}

type Product { id: ID! name: String! price: Money! category: Category! reviews(first: Int): [Review!]! }
type Category { id: ID! name: String! products(first: Int): [Product!]! }
type Review { id: ID! rating: Int! body: String author: User! }
type User { id: ID! name: String! cart: Cart orders(first: Int): [Order!]! }
type Cart { id: ID! items: [CartItem!]! total: Money! }
type CartItem { product: Product! quantity: Int! }
type Order { id: ID! total: Money! items: [CartItem!]! }
";

/// Coordinates `(type, field)` needing a resolver under the default
/// requirements (root fields and fields with arguments, minus `@external`).
fn required_fields(schema: &Schema) -> Vec<(String, String)> {
    let roots: Vec<&str> = [
        Some(schema.query_type_name()),
        schema.mutation_type_name(),
        schema.subscription_type_name(),
    ]
    .into_iter()
    .flatten()
    .collect();
    let mut out = Vec::new();
    for (name, def) in schema.types() {
        let TypeDef::Object(obj) = def else { continue };
        if name.starts_with("__") || name.starts_with('_') {
            continue;
        }
        for f in obj.fields.values() {
            if f.name.starts_with('_') || f.directives.iter().any(|d| d.name == "external") {
                continue;
            }
            if roots.contains(&name.as_str()) || !f.arguments.is_empty() {
                out.push((name.clone(), f.name.clone()));
            }
        }
    }
    out
}

/// A startup workload: SDL plus the resolvers it needs.
pub struct Startup {
    pub name: &'static str,
    pub sdl: String,
    pub fields: Vec<(String, String)>,
    pub entities: Vec<String>,
    pub federated: bool,
}

impl Startup {
    pub fn all() -> Vec<Self> {
        let medium = graphql::medium_sdl();
        let medium_sg = SubgraphBuilder::new().add_sdl(&medium).build().unwrap();
        let products_sg = SubgraphBuilder::new()
            .add_sdl(PRODUCTS_SDL)
            .build()
            .unwrap();
        let shop = SchemaBuilder::new().add_sdl(SHOP_SDL).build().unwrap();
        vec![
            Self {
                name: "shop (plain)",
                fields: required_fields(&shop),
                entities: Vec::new(),
                sdl: SHOP_SDL.to_owned(),
                federated: false,
            },
            Self {
                name: "products (federated)",
                fields: required_fields(products_sg.schema()),
                entities: products_sg.metadata().entities.keys().cloned().collect(),
                sdl: PRODUCTS_SDL.to_owned(),
                federated: true,
            },
            Self {
                name: "medium_sdl (federated)",
                fields: required_fields(medium_sg.schema()),
                entities: medium_sg.metadata().entities.keys().cloned().collect(),
                sdl: medium,
                federated: true,
            },
        ]
    }

    /// Build with the server runtime API (load, register, verify).
    pub fn server(&self) -> Server {
        let mut b = Server::builder().sdl(self.sdl.as_str());
        for (t, f) in &self.fields {
            b = b.resolver(t.as_str(), f.as_str(), |_| Ok(Value::Null));
        }
        for e in &self.entities {
            b = b.entity_from_representation(e.as_str());
        }
        b.build().expect("server builds")
    }

    /// Build the same thing directly on core / federation (no verification).
    pub fn core(&self) -> Schema {
        if self.federated {
            let mut b = SubgraphBuilder::new().add_sdl(&self.sdl);
            for (t, f) in &self.fields {
                b = b.sync_resolver(t.as_str(), f.as_str(), |_| Ok(Value::Null));
            }
            for e in &self.entities {
                b = b.entity_resolver_impl(e.as_str(), RepresentationEntityResolver);
            }
            b.build().expect("subgraph builds").into_schema()
        } else {
            let mut b = SchemaBuilder::new().add_sdl(&self.sdl);
            for (t, f) in &self.fields {
                b = b.sync_resolver(t.as_str(), f.as_str(), |_| Ok(Value::Null));
            }
            b.build().expect("schema builds")
        }
    }
}
