//! [`Tester`] and [`TestRequest`]: in-process requests against a
//! [`Server`].

use std::sync::Arc;

use artemis_core::{OrderedMap, Value};
use artemis_server::{Request, Server};

use crate::response::TestResponse;
use crate::runtime::block_on;
use crate::stream::TestStream;

/// Executes requests against a [`Server`] in process, with no transport:
/// the `artemis-server` analog of DGS's `DgsQueryExecutor` or Spring
/// GraphQL's `GraphQlTester`.
///
/// Every helper only builds a [`Request`] and calls [`Server::execute`],
/// [`Server::subscribe`] or [`Server::execute_incremental`] — the calls a
/// test could write by hand — and wraps the result in a [`TestResponse`] or
/// [`TestStream`] with assertions. Each request gets the server's usual
/// request scope (fresh dataloaders, its own request data).
///
/// ```
/// use artemis_server::Server;
/// use artemis_test::Tester;
///
/// struct Viewer(&'static str);
///
/// let server = Server::builder()
///     .sdl("type Query { greet(name: String!): String! me: String }")
///     .query("greet", |ctx| Ok(format!("Hello, {}!", ctx.arg::<String>("name")?)))
///     .query("me", |ctx| Ok(ctx.data_opt::<Viewer>().map(|v| v.0)))
///     .build()
///     .unwrap();
/// let tester = Tester::new(server);
///
/// let response = tester
///     .query("query($n: String!) { greet(name: $n) me }")
///     .variable("n", "Ada")
///     .data(Viewer("ada"))
///     .execute_blocking();
/// response.assert_ok().assert_data(r#"{"greet":"Hello, Ada!","me":"ada"}"#);
/// ```
#[derive(Debug, Clone)]
pub struct Tester {
    server: Server,
}

impl Tester {
    /// A tester over `server`.
    pub fn new(server: Server) -> Self {
        Self { server }
    }

    /// The server.
    pub fn server(&self) -> &Server {
        &self.server
    }

    /// Start a request for the document `query`.
    pub fn query(&self, query: impl Into<String>) -> TestRequest<'_> {
        self.request(Request::new(query))
    }

    /// Start from a [`Request`] built by hand.
    pub fn request(&self, request: Request) -> TestRequest<'_> {
        TestRequest {
            tester: self,
            request,
        }
    }

    /// Execute `query` with no variables or data.
    pub async fn execute(&self, query: impl Into<String>) -> TestResponse {
        self.query(query).execute().await
    }

    /// Execute `query` with no variables or data, on [`block_on`].
    #[track_caller]
    pub fn execute_blocking(&self, query: impl Into<String>) -> TestResponse {
        block_on(self.execute(query))
    }
}

/// A request being built by a [`Tester`]: set variables, the operation
/// name, extensions and request data, then execute, subscribe or execute
/// incrementally.
#[derive(Debug)]
#[must_use = "a request does nothing until it is executed"]
pub struct TestRequest<'t> {
    tester: &'t Tester,
    request: Request,
}

impl TestRequest<'_> {
    /// Set one variable.
    pub fn variable(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.request = self.request.variable(name, value);
        self
    }

    /// Set all variables from a JSON object (`"{\"sku\":\"apollo-1\"}"`).
    ///
    /// # Panics
    ///
    /// If `json` is not a JSON object.
    #[track_caller]
    pub fn variables_json(mut self, json: &str) -> Self {
        match Value::from_json(json) {
            Ok(Value::Object(map)) => self.request = self.request.variables(map),
            Ok(other) => panic!(
                "variables must be a JSON object, got {}",
                other.to_json_string()
            ),
            Err(e) => panic!("variables are not JSON ({e}): {json}"),
        }
        self
    }

    /// Set all variables.
    pub fn variables(mut self, variables: OrderedMap<String, Value>) -> Self {
        self.request = self.request.variables(variables);
        self
    }

    /// Select the operation to run.
    pub fn operation_name(mut self, name: impl Into<String>) -> Self {
        self.request = self.request.operation_name(name);
        self
    }

    /// Set one entry of the request's `extensions` (read by resolvers with
    /// `Ctx::request_extensions`).
    pub fn extension(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.request.extensions.insert(name.into(), value.into());
        self
    }

    /// Attach request data (what a transport's context hook attaches:
    /// the authenticated caller, a tenant, …), read by resolvers with
    /// `Ctx::data`.
    pub fn data<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.request = self.request.data(value);
        self
    }

    /// Attach already shared request data.
    pub fn data_arc<T: Send + Sync + 'static>(mut self, value: Arc<T>) -> Self {
        self.request = self.request.data_arc(value);
        self
    }

    /// The [`Request`] built so far.
    pub fn into_request(self) -> Request {
        self.request
    }

    /// Execute a query or mutation ([`Server::execute`]).
    pub async fn execute(self) -> TestResponse {
        TestResponse::new(self.tester.server.execute(self.request).await)
    }

    /// [`execute`](Self::execute) on [`block_on`], for plain `#[test]`s.
    #[track_caller]
    pub fn execute_blocking(self) -> TestResponse {
        block_on(self.execute())
    }

    /// Subscribe ([`Server::subscribe`]): the stream of responses, or the
    /// request error.
    pub async fn subscribe(self) -> Result<TestStream, TestResponse> {
        self.tester
            .server
            .subscribe(self.request)
            .await
            .map(TestStream::new)
            .map_err(TestResponse::new)
    }

    /// Execute with incremental delivery
    /// ([`Server::execute_incremental`]): the stream of payloads (see
    /// [`TestStream::collect_incremental`] to merge them), or the request
    /// error.
    pub async fn execute_incremental(self) -> Result<TestStream, TestResponse> {
        self.tester
            .server
            .execute_incremental(self.request)
            .await
            .map(TestStream::new)
            .map_err(TestResponse::new)
    }
}
