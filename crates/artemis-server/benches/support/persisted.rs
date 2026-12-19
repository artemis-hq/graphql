//! Persisted operations workloads (APQ hit and trusted allow-list hit).

use artemis_core::{OrderedMap, Value};
use artemis_server::{Request, Server};

use super::cache::{shop_page_query, shop_server_builder, small_context_server_builder};

pub struct PersistedWorkload {
    pub name: &'static str,
    pub apq_server: Server,
    pub trusted_server: Server,
    pub plain_server: Server,
    pub query: String,
    pub hash: String,
}

impl PersistedWorkload {
    pub fn all() -> Vec<Self> {
        vec![persisted_small(), persisted_complex()]
    }

    pub fn apq_request(&self) -> Request {
        let mut exts = OrderedMap::with_capacity(1);
        exts.insert(
            "persistedQuery".to_owned(),
            Value::object([
                ("version", Value::Int(1)),
                ("sha256Hash", Value::from(self.hash.as_str())),
            ]),
        );
        Request::new("").extensions(exts)
    }

    pub fn trusted_request(&self) -> Request {
        Request::new("").document_id(self.hash.as_str())
    }

    pub fn warm_and_assert_equivalent(&self, rt: &tokio::runtime::Runtime) {
        let mut reg_exts = OrderedMap::with_capacity(1);
        reg_exts.insert(
            "persistedQuery".to_owned(),
            Value::object([
                ("version", Value::Int(1)),
                ("sha256Hash", Value::from(self.hash.as_str())),
            ]),
        );
        let plain = rt.block_on(self.plain_server.execute(Request::new(self.query.as_str())));
        let reg = rt.block_on(
            self.apq_server
                .execute(Request::new(self.query.as_str()).extensions(reg_exts)),
        );
        let apq_hit = rt.block_on(self.apq_server.execute(self.apq_request()));
        let trusted_cold = rt.block_on(self.trusted_server.execute(self.trusted_request()));
        let trusted_hit = rt.block_on(self.trusted_server.execute(self.trusted_request()));
        let expected = plain.to_json_string();
        assert!(plain.errors.is_empty(), "{}: {:?}", self.name, plain.errors);
        assert_eq!(reg.to_json_string(), expected, "{} (apq reg)", self.name);
        assert_eq!(
            apq_hit.to_json_string(),
            expected,
            "{} (apq hit)",
            self.name
        );
        assert_eq!(
            trusted_cold.to_json_string(),
            expected,
            "{} (trusted cold)",
            self.name
        );
        assert_eq!(
            trusted_hit.to_json_string(),
            expected,
            "{} (trusted hit)",
            self.name
        );
    }
}

fn persisted_small() -> PersistedWorkload {
    let query = r#"{ items(n: 1) { id name label(prefix: "no.") price viewer } }"#.to_owned();
    let hash = artemis_server::sha256_hex(query.as_bytes());
    let manifest = artemis_server::OperationManifest::new().operation(&hash, &query);
    PersistedWorkload {
        name: "small query (6 fields)",
        apq_server: small_context_server_builder()
            .apq(artemis_server::ApqConfig::default())
            .build()
            .unwrap(),
        trusted_server: small_context_server_builder()
            .trusted_operations(artemis_server::TrustedOperationsConfig::allow_list(
                manifest,
            ))
            .build()
            .unwrap(),
        plain_server: small_context_server_builder().build().unwrap(),
        query,
        hash,
    }
}

fn persisted_complex() -> PersistedWorkload {
    let query = shop_page_query("featured");
    let hash = artemis_server::sha256_hex(query.as_bytes());
    let manifest = artemis_server::OperationManifest::new().operation(&hash, &query);
    PersistedWorkload {
        name: "complex query (3 fragments)",
        apq_server: shop_server_builder()
            .apq(artemis_server::ApqConfig::default())
            .build()
            .unwrap(),
        trusted_server: shop_server_builder()
            .trusted_operations(artemis_server::TrustedOperationsConfig::allow_list(
                manifest,
            ))
            .build()
            .unwrap(),
        plain_server: shop_server_builder().build().unwrap(),
        query,
        hash,
    }
}
