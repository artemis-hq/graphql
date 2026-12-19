//! Integration tests for `LocalContext`, `WithLocal<T>`, and `#[local]` in
//! `artemis-code-first` (`#[object]`, `#[object(complex)]`,
//! `#[object(extends)]`, `#[object(subscription)]`, `#[graphql(stream)]`, and
//! `#[entity]`).

#![allow(clippy::unnecessary_wraps)]

use std::sync::Arc;

use artemis_code_first::{
    FederationVersion, Id, LocalContext, Schema, SimpleObject, WithLocal, object,
};
use artemis_server::stream::{Stream, iter};
use artemis_server::{Error, OrderedMap, Request, Server, Value};

use artemis_test::block_on;

#[derive(Clone, Debug, PartialEq, Eq)]
struct OrgScope {
    org_id: String,
    currency: &'static str,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct LineNote(String);

#[derive(SimpleObject, Clone)]
#[graphql(complex, key = "id")]
struct Invoice {
    id: Id,
    cents: i64,
}

#[object(complex)]
impl Invoice {
    fn formatted(&self, #[local] scope: &OrgScope, #[local] note: Option<&LineNote>) -> String {
        let base = format!(
            "{}.{:02} {}",
            self.cents / 100,
            self.cents % 100,
            scope.currency
        );
        match note {
            Some(n) => format!("{base} ({})", n.0),
            None => base,
        }
    }

    async fn org_tag(&self, #[local] scope: Arc<OrgScope>, lc: LocalContext) -> String {
        tokio::task::yield_now().await;
        let extra = lc.get::<LineNote>().map_or("-", |n| n.0.as_str());
        format!("{}:{}:{extra}", scope.org_id, self.id.as_str())
    }

    #[entity]
    async fn resolve_invoice(id: Id, #[local] req_scope: Option<OrgScope>) -> WithLocal<Invoice> {
        tokio::task::yield_now().await;
        let scope = req_scope.unwrap_or(OrgScope {
            org_id: "default".into(),
            currency: "USD",
        });
        let inv = Invoice {
            id: id.clone(),
            cents: 500,
        };
        WithLocal::new(inv, scope).with(LineNote(format!("ent:{}", id.as_str())))
    }
}

struct Query;

#[object]
impl Query {
    fn invoice(id: Id, eur: bool) -> WithLocal<Invoice> {
        let scope = OrgScope {
            org_id: format!("org-{}", id.as_str()),
            currency: if eur { "EUR" } else { "USD" },
        };
        WithLocal::new(Invoice { id, cents: 1999 }, scope)
    }

    fn maybe_invoice(present: bool) -> Option<WithLocal<Invoice>> {
        present.then(|| {
            WithLocal::new(
                Invoice {
                    id: Id::from("m1"),
                    cents: 250,
                },
                OrgScope {
                    org_id: "opt".into(),
                    currency: "GBP",
                },
            )
        })
    }

    async fn batch_invoices() -> Result<WithLocal<Vec<WithLocal<Invoice>>>, Error> {
        tokio::task::yield_now().await;
        let items = vec![
            WithLocal::new(
                Invoice {
                    id: Id::from("i1"),
                    cents: 100,
                },
                LineNote("first".into()),
            ),
            WithLocal::new(
                Invoice {
                    id: Id::from("i2"),
                    cents: 200,
                },
                LineNote("second".into()),
            ),
        ];
        Ok(WithLocal::new(
            items,
            OrgScope {
                org_id: "batch".into(),
                currency: "CAD",
            },
        ))
    }

    #[graphql(stream)]
    fn stream_invoices(
        #[local] req_scope: Option<OrgScope>,
    ) -> impl Stream<Item = Result<WithLocal<Invoice>, Error>> + Send + 'static {
        let scope = req_scope.unwrap_or(OrgScope {
            org_id: "stream".into(),
            currency: "JPY",
        });
        iter((1..=2).map(move |i| {
            Ok(WithLocal::new(
                Invoice {
                    id: Id::from(format!("st{i}")),
                    cents: i * 100,
                },
                scope.clone(),
            )
            .with(LineNote(format!("s{i}"))))
        }))
    }
}

struct Subscription;

#[object(subscription)]
impl Subscription {
    fn invoice_updates(
        #[local] req_scope: Option<OrgScope>,
    ) -> impl Stream<Item = WithLocal<Invoice>> + Send + 'static {
        let scope = req_scope.unwrap_or(OrgScope {
            org_id: "sub".into(),
            currency: "CHF",
        });
        iter((1..=2).map(move |i| {
            WithLocal::new(
                Invoice {
                    id: Id::from(format!("ev{i}")),
                    cents: i * 300,
                },
                scope.clone(),
            )
            .with(LineNote(format!("e{i}")))
        }))
    }
}

#[test]
fn code_first_local_context_sdl_and_execution() {
    let schema = Schema::builder()
        .federation(FederationVersion::V2_7)
        .query(Query)
        .subscription(Subscription)
        .build();

    let sdl = schema.to_sdl();
    // WithLocal and #[local] parameters must never leak into the emitted SDL.
    assert!(!sdl.contains("WithLocal"), "{sdl}");
    assert!(!sdl.contains("OrgScope"), "{sdl}");
    assert!(!sdl.contains("LineNote"), "{sdl}");
    assert!(!sdl.contains("LocalContext"), "{sdl}");
    assert!(
        sdl.contains("invoice(id: ID!, eur: Boolean!): Invoice!"),
        "{sdl}"
    );
    assert!(
        sdl.contains("maybeInvoice(present: Boolean!): Invoice"),
        "{sdl}"
    );
    assert!(sdl.contains("batchInvoices: [Invoice!]!"), "{sdl}");
    assert!(sdl.contains("streamInvoices: [Invoice!]!"), "{sdl}");
    assert!(sdl.contains("formatted: String!"), "{sdl}");
    assert!(sdl.contains("orgTag: String!"), "{sdl}");
    assert!(sdl.contains("invoiceUpdates: Invoice!"), "{sdl}");

    let server = Server::builder()
        .incremental_delivery(true)
        .register(schema)
        .build()
        .expect("server");

    let resp = block_on(server.execute(Request::new(
        r#"
        {
            a: invoice(id: "1", eur: true) { formatted orgTag }
            b: invoice(id: "2", eur: false) { formatted orgTag }
            m1: maybeInvoice(present: true) { formatted }
            m2: maybeInvoice(present: false) { formatted }
            batchInvoices { formatted orgTag }
            streamInvoices { formatted }
        }
        "#,
    )));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        concat!(
            r#"{"a":{"formatted":"19.99 EUR","orgTag":"org-1:1:-"},"#,
            r#""b":{"formatted":"19.99 USD","orgTag":"org-2:2:-"},"#,
            r#""m1":{"formatted":"2.50 GBP"},"#,
            r#""m2":null,"#,
            r#""batchInvoices":[{"formatted":"1.00 CAD (first)","orgTag":"batch:i1:first"},{"formatted":"2.00 CAD (second)","orgTag":"batch:i2:second"}],"#,
            r#""streamInvoices":[{"formatted":"1.00 JPY (s1)"},{"formatted":"2.00 JPY (s2)"}]}"#
        )
    );

    // Subscription yielding WithLocal<Invoice>.
    let events: Vec<String> = block_on(async {
        let mut sub = server
            .subscribe(Request::new(
                "subscription { invoiceUpdates { formatted } }",
            ))
            .await
            .expect("subscribe");
        let mut out = Vec::new();
        while let Some(r) = sub.next().await {
            assert!(r.errors.is_empty(), "{:?}", r.errors);
            out.push(r.data.unwrap().to_json_string());
        }
        out
    });
    assert_eq!(
        events,
        vec![
            r#"{"invoiceUpdates":{"formatted":"3.00 CHF (e1)"}}"#,
            r#"{"invoiceUpdates":{"formatted":"6.00 CHF (e2)"}}"#,
        ]
    );

    // Federation entity returning WithLocal<Invoice> and reading #[local].
    let mut vars = OrderedMap::new();
    vars.insert(
        "reps".to_owned(),
        Value::List(vec![Value::object([
            ("__typename", Value::from("Invoice")),
            ("id", Value::from("f1")),
        ])]),
    );
    let ent = block_on(server.execute(
        Request::new(
            r"query($reps: [_Any!]!) { _entities(representations: $reps) { ... on Invoice { formatted orgTag } } }",
        )
        .variables(vars)
        .local(OrgScope {
            org_id: "fed".into(),
            currency: "EUR",
        }),
    ));
    assert!(ent.errors.is_empty(), "{:?}", ent.errors);
    assert_eq!(
        ent.data.unwrap().to_json_string(),
        r#"{"_entities":[{"formatted":"5.00 EUR (ent:f1)","orgTag":"fed:f1:ent:f1"}]}"#
    );
}
