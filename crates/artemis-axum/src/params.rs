//! Decoding GraphQL-over-HTTP request parameters from a GET query string or
//! a POST `application/json` body.

use std::borrow::Cow;
use std::sync::Arc;

use artemis_core::json::{self, TopLevel};
use artemis_core::{LocalContext, OperationTypes, OrderedMap, RequestData, StoredOperation, Value};
use artemis_parser::{Definition, Document, Lexer, OperationType, TokenKind};
use artemis_server::{DEFAULT_PARSE_OPTIONS, DocumentCache, ParseOptions, Request, Server};
use http::HeaderMap;
use http::header::CONTENT_TYPE;

use crate::lifecycle::Failure;
use crate::rejection::GraphQLRejection;

/// The GraphQL-over-HTTP request parameters (`query`, `documentId`,
/// `operationName`, `variables`, `extensions`), transport-decoded but not yet
/// executed.
#[derive(Debug, Default)]
pub(crate) struct Params {
    pub(crate) query: String,
    pub(crate) document_id: Option<String>,
    pub(crate) operation_name: Option<String>,
    pub(crate) variables: OrderedMap<String, Value>,
    pub(crate) extensions: OrderedMap<String, Value>,
}

impl Params {
    pub(crate) fn into_request(self) -> Request {
        Request {
            query: self.query,
            document_id: self.document_id,
            operation_name: self.operation_name,
            variables: self.variables,
            extensions: self.extensions,
            root_value: Value::Null,
            data: RequestData::new(),
            local_context: LocalContext::new(),
            allowed_operations: OperationTypes::ALL,
            timeout: None,
            deadline: None,
            timer: None,
            dispatcher: None,
        }
    }
}

/// `true` when `document_id` (non-empty) or `extensions.persistedQuery` is
/// present, making a missing `query` parameter legal for persisted operations
/// and APQ requests.
#[inline]
pub(crate) fn has_persisted_identifier(
    document_id: Option<&str>,
    extensions: &OrderedMap<String, Value>,
) -> bool {
    document_id.is_some_and(|id| !id.is_empty()) || extensions.contains_key("persistedQuery")
}

fn bad_request(message: impl Into<Cow<'static, str>>) -> GraphQLRejection {
    GraphQLRejection::new(Failure::BadRequest, message)
}

/// Check that a POST body is `application/json` (optionally with
/// `charset=utf-8`).
pub(crate) fn check_content_type(headers: &HeaderMap) -> Result<(), GraphQLRejection> {
    let unsupported =
        |msg: Cow<'static, str>| GraphQLRejection::new(Failure::UnsupportedMediaType, msg);
    let Some(value) = headers.get(CONTENT_TYPE) else {
        return Err(unsupported(Cow::Borrowed(
            "missing Content-Type header; send the request as application/json",
        )));
    };
    let bytes = value.as_bytes();
    if bytes == b"application/json" || bytes == b"application/json; charset=utf-8" {
        return Ok(());
    }
    let text = value
        .to_str()
        .map_err(|_| unsupported(Cow::Borrowed("invalid Content-Type header")))?;
    let mut parts = text.split(';');
    let media_type = parts.next().unwrap_or_default().trim();
    if !media_type.eq_ignore_ascii_case(crate::format::APPLICATION_JSON) {
        return Err(unsupported(Cow::Owned(format!(
            "unsupported Content-Type \"{media_type}\"; send the request as application/json"
        ))));
    }
    for param in parts {
        if let Some((name, value)) = param.split_once('=')
            && name.trim().eq_ignore_ascii_case("charset")
            && !value.trim().trim_matches('"').eq_ignore_ascii_case("utf-8")
        {
            return Err(unsupported(Cow::Borrowed(
                "unsupported charset; only utf-8 is accepted",
            )));
        }
    }
    Ok(())
}

/// Decode a POST body.
///
/// The body is read member by member ([`json::parse_object_members`]):
/// only the five parameters are kept, the last occurrence of a repeated
/// one winning, and type errors are reported in the order keys first
/// appeared — matching decoding into an object first and validating
/// members in order, without staging values in a separate `[Option<Value>; 5]`.
pub(crate) fn from_json_body(body: &[u8]) -> Result<Params, GraphQLRejection> {
    let mut params = Params::default();
    let mut order = [0u8; 5];
    let mut seen = 0usize;
    let mut seen_mask = 0u8;
    let mut bad_mask = 0u8;
    let mut has_query = false;
    let top = json::parse_object_members(body, |key, value| {
        let idx: u8 = match key {
            "query" => 0,
            "operationName" => 1,
            "variables" => 2,
            "extensions" => 3,
            "documentId" => 4,
            _ => return,
        };
        let bit = 1u8 << idx;
        if seen_mask & bit == 0 {
            seen_mask |= bit;
            order[seen] = idx;
            seen += 1;
        }
        bad_mask &= !bit;
        match idx {
            0 => match value {
                Value::String(q) => {
                    params.query = q;
                    has_query = true;
                }
                Value::Null => {
                    params.query.clear();
                    has_query = false;
                }
                _ => bad_mask |= bit,
            },
            1 => match value {
                Value::String(name) => params.operation_name = Some(name),
                Value::Null => params.operation_name = None,
                _ => bad_mask |= bit,
            },
            2 => match value {
                Value::Object(map) => params.variables = map,
                Value::Null => params.variables = OrderedMap::new(),
                _ => bad_mask |= bit,
            },
            3 => match value {
                Value::Object(map) => params.extensions = map,
                Value::Null => params.extensions = OrderedMap::new(),
                _ => bad_mask |= bit,
            },
            _ => match value {
                Value::String(id) => params.document_id = (!id.is_empty()).then_some(id),
                Value::Null => params.document_id = None,
                _ => bad_mask |= bit,
            },
        }
    })
    .map_err(|e| bad_request(format!("request body is not valid JSON: {e}")))?;
    match top {
        TopLevel::Object => {}
        TopLevel::Other(Value::List(_)) => {
            return Err(bad_request(
                "batched requests (a JSON array body) are not supported",
            ));
        }
        TopLevel::Other(_) => return Err(bad_request("request body must be a JSON object")),
    }
    if bad_mask != 0 {
        return Err(first_type_error(&order[..seen], bad_mask));
    }
    if !has_query && !has_persisted_identifier(params.document_id.as_deref(), &params.extensions) {
        return Err(bad_request("missing \"query\""));
    }
    Ok(params)
}

#[cold]
fn first_type_error(order: &[u8], bad_mask: u8) -> GraphQLRejection {
    for &idx in order {
        if bad_mask & (1u8 << idx) != 0 {
            return match idx {
                0 => bad_request("\"query\" must be a string"),
                1 => bad_request("\"operationName\" must be a string or null"),
                2 => bad_request("\"variables\" must be a JSON object or null"),
                3 => bad_request("\"extensions\" must be a JSON object or null"),
                _ => bad_request("\"documentId\" must be a string or null"),
            };
        }
    }
    unreachable!("bad_mask is non-zero so at least one seen key is bad")
}

fn map_or_null(value: Value, name: &str) -> Result<OrderedMap<String, Value>, GraphQLRejection> {
    match value {
        Value::Object(map) => Ok(map),
        Value::Null => Ok(OrderedMap::new()),
        _ => Err(bad_request(format!(
            "\"{name}\" must be a JSON object or null"
        ))),
    }
}

/// Lookup table mapping an ASCII byte to its 4-bit hex value (`0..=15`), or
/// `0x80` if the byte is not a valid ASCII hexadecimal digit.
const HEX_LUT: [u8; 256] = {
    let mut lut = [0x80u8; 256];
    let mut i = 0u8;
    while i < 10 {
        lut[(b'0' + i) as usize] = i;
        i += 1;
    }
    let mut j = 0u8;
    while j < 6 {
        lut[(b'a' + j) as usize] = 10 + j;
        lut[(b'A' + j) as usize] = 10 + j;
        j += 1;
    }
    lut
};

/// Stack buffer size for percent-decoding GET `variables` / `extensions`
/// JSON without a heap scratch allocation.
const STACK_DECODE_CAP: usize = 1024;

/// Decode GET query-string parameters.
pub(crate) fn from_query_string(query_string: &str) -> Result<Params, GraphQLRejection> {
    let mut query = None;
    let mut document_id = None;
    let mut operation_name = None;
    let mut raw_variables: Option<&str> = None;
    let mut raw_extensions: Option<&str> = None;
    for pair in query_string.split('&').filter(|p| !p.is_empty()) {
        let (raw_key, raw_value) = pair.split_once('=').unwrap_or((pair, ""));
        // Known keys contain no `%` or `+`; match them directly to skip the
        // percent-decode scan on the common path.
        let decoded_key;
        let key: &str = match raw_key {
            "query" | "documentId" | "operationName" | "variables" | "extensions" => raw_key,
            _ => {
                decoded_key = percent_decode(raw_key)?;
                &decoded_key
            }
        };
        match key {
            "query" => {
                if query.is_some() {
                    return Err(bad_request(
                        "query parameter \"query\" must not be repeated",
                    ));
                }
                query = Some(percent_decode(raw_value)?);
            }
            "documentId" => {
                if document_id.is_some() {
                    return Err(bad_request(
                        "query parameter \"documentId\" must not be repeated",
                    ));
                }
                document_id = Some(percent_decode(raw_value)?);
            }
            "operationName" => {
                if operation_name.is_some() {
                    return Err(bad_request(
                        "query parameter \"operationName\" must not be repeated",
                    ));
                }
                operation_name = Some(percent_decode(raw_value)?);
            }
            "variables" => {
                if raw_variables.is_some() {
                    return Err(bad_request(
                        "query parameter \"variables\" must not be repeated",
                    ));
                }
                raw_variables = Some(raw_value);
            }
            "extensions" => {
                if raw_extensions.is_some() {
                    return Err(bad_request(
                        "query parameter \"extensions\" must not be repeated",
                    ));
                }
                raw_extensions = Some(raw_value);
            }
            _ => {}
        }
    }
    let (variables, extensions) = if raw_variables.is_some() || raw_extensions.is_some() {
        // Reuse a stack buffer for short percent-encoded JSON parameters (the
        // common case for GET variables and APQ extensions), falling back to one
        // heap scratch buffer only for larger payloads.
        let mut stack = [0u8; STACK_DECODE_CAP];
        let mut scratch = Vec::new();
        let max_json_len = raw_variables
            .map_or(0, str::len)
            .max(raw_extensions.map_or(0, str::len));
        let variables = decode_percent_json_map(
            raw_variables,
            "variables",
            &mut stack,
            &mut scratch,
            max_json_len,
        )?;
        let extensions = decode_percent_json_map(
            raw_extensions,
            "extensions",
            &mut stack,
            &mut scratch,
            max_json_len,
        )?;
        (variables, extensions)
    } else {
        (OrderedMap::new(), OrderedMap::new())
    };
    let document_id = document_id.filter(|id| !id.is_empty()).map(Cow::into_owned);
    let query = match query {
        Some(q) => q.into_owned(),
        None if has_persisted_identifier(document_id.as_deref(), &extensions) => String::new(),
        None => return Err(bad_request("missing \"query\" query parameter")),
    };
    Ok(Params {
        query,
        document_id,
        operation_name: operation_name
            .filter(|n| !n.is_empty())
            .map(Cow::into_owned),
        variables,
        extensions,
    })
}

/// `true` if the query string carries a `query`, `documentId`, or `extensions`
/// parameter, its key decoded as [`from_query_string`] decodes it (so `%71uery`
/// counts). Used to avoid answering a GraphQL GET request (including a
/// persisted-operation GET) with the `GraphiQL` HTML page.
#[cfg(feature = "graphiql")]
pub(crate) fn has_query_key(query_string: &str) -> bool {
    query_string.split('&').any(|pair| {
        let raw_key = pair.split_once('=').map_or(pair, |(k, _)| k);
        matches!(raw_key, "query" | "documentId" | "extensions")
            || (raw_key.bytes().any(|b| b == b'%' || b == b'+')
                && percent_decode(raw_key)
                    .is_ok_and(|k| matches!(&*k, "query" | "documentId" | "extensions")))
    })
}

fn decode_percent_json_map(
    raw: Option<&str>,
    name: &str,
    stack: &mut [u8; STACK_DECODE_CAP],
    scratch: &mut Vec<u8>,
    reserve_hint: usize,
) -> Result<OrderedMap<String, Value>, GraphQLRejection> {
    let Some(raw) = raw.filter(|t| !t.is_empty()) else {
        return Ok(OrderedMap::new());
    };
    let text = match raw.bytes().position(|b| b == b'%' || b == b'+') {
        None => raw,
        Some(first) if raw.len() <= STACK_DECODE_CAP => {
            let len = percent_decode_into_slice(raw.as_bytes(), first, stack)?;
            std::str::from_utf8(&stack[..len])
                .map_err(|_| bad_request("query string is not valid UTF-8"))?
        }
        Some(first) => {
            scratch.clear();
            let cap = reserve_hint.max(raw.len());
            if scratch.capacity() < cap {
                scratch.reserve(cap - scratch.len());
            }
            percent_decode_from(raw.as_bytes(), first, scratch)?;
            std::str::from_utf8(scratch)
                .map_err(|_| bad_request("query string is not valid UTF-8"))?
        }
    };
    let value =
        json::parse(text).map_err(|e| bad_request(format!("\"{name}\" is not valid JSON: {e}")))?;
    map_or_null(value, name)
}

/// `application/x-www-form-urlencoded` component decoding: `+` is a space
/// and `%XX` an escaped byte; the result must be UTF-8. Borrowed when there
/// is nothing to decode (parameter names, usually `operationName`).
fn percent_decode(input: &str) -> Result<Cow<'_, str>, GraphQLRejection> {
    let Some(first) = input.bytes().position(|b| b == b'%' || b == b'+') else {
        return Ok(Cow::Borrowed(input));
    };
    let bytes = input.as_bytes();
    // Each valid `%XX` shrinks the output by 2 bytes; counting `%` lets us
    // allocate the exact final size instead of up to 3x for encoded queries.
    #[allow(clippy::naive_bytecount)]
    let pct_count = bytes[first..].iter().filter(|&&b| b == b'%').count();
    let mut out = Vec::with_capacity(bytes.len().saturating_sub(pct_count.saturating_mul(2)));
    percent_decode_from(bytes, first, &mut out)?;
    String::from_utf8(out)
        .map(Cow::Owned)
        .map_err(|_| bad_request("query string is not valid UTF-8"))
}

fn percent_decode_into_slice(
    bytes: &[u8],
    first: usize,
    out: &mut [u8],
) -> Result<usize, GraphQLRejection> {
    out[..first].copy_from_slice(&bytes[..first]);
    let mut pos = first;
    let mut i = first;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out[pos] = b' ';
                pos += 1;
                i += 1;
            }
            b'%' => {
                if i + 2 >= bytes.len() {
                    return Err(bad_request("malformed percent-encoding in query string"));
                }
                let hi = HEX_LUT[usize::from(bytes[i + 1])];
                let lo = HEX_LUT[usize::from(bytes[i + 2])];
                if (hi | lo) & 0x80 != 0 {
                    return Err(bad_request("malformed percent-encoding in query string"));
                }
                out[pos] = (hi << 4) | lo;
                pos += 1;
                i += 3;
            }
            _ => {
                let start = i;
                i += 1;
                while i < bytes.len() && bytes[i] != b'%' && bytes[i] != b'+' {
                    i += 1;
                }
                let run = i - start;
                out[pos..pos + run].copy_from_slice(&bytes[start..i]);
                pos += run;
            }
        }
    }
    Ok(pos)
}

fn percent_decode_from(
    bytes: &[u8],
    first: usize,
    out: &mut Vec<u8>,
) -> Result<(), GraphQLRejection> {
    out.extend_from_slice(&bytes[..first]);
    let mut i = first;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' => {
                if i + 2 >= bytes.len() {
                    return Err(bad_request("malformed percent-encoding in query string"));
                }
                let hi = HEX_LUT[usize::from(bytes[i + 1])];
                let lo = HEX_LUT[usize::from(bytes[i + 2])];
                if (hi | lo) & 0x80 != 0 {
                    return Err(bad_request("malformed percent-encoding in query string"));
                }
                out.push((hi << 4) | lo);
                i += 3;
            }
            _ => {
                let start = i;
                i += 1;
                while i < bytes.len() && bytes[i] != b'%' && bytes[i] != b'+' {
                    i += 1;
                }
                out.extend_from_slice(&bytes[start..i]);
            }
        }
    }
    Ok(())
}

/// A GET's mutation check (§4.3; GraphQL-over-HTTP Appendix A for a
/// persisted `documentId`): `Some(true)` if the request's document selects
/// a mutation, `Some(false)` if it does not (or cannot be resolved, which
/// execution reports), `None` if it names a persisted operation and there
/// is no `server` to look it up in yet (the [`crate::GraphQLRequest`]
/// extractor, which finishes the check in `execute`).
///
/// Inline `query` text is checked as written, parsed with the server's
/// [`Server::parse_options`] ([`DEFAULT_PARSE_OPTIONS`] without a
/// `server`, as in the extractor: a document those limits reject but the
/// server accepts is still refused at execution). A persisted operation is
/// peeked in the server's store without touching its statistics; the
/// server resolves it again when it executes, so a store that changes in
/// between (an APQ registration by a concurrent request) or a custom
/// `REQUEST`-phase resolver is not seen here. Those are refused at
/// execution instead: GET and HEAD requests carry
/// `Request::allowed_operations` without mutations (see `spec/README.md`,
/// O-1, O-2).
pub(crate) fn selects_mutation_for(
    query: &str,
    document_id: Option<&str>,
    operation_name: Option<&str>,
    extensions: &OrderedMap<String, Value>,
    server: Option<&Server>,
) -> Option<bool> {
    let cache = server.and_then(|s| s.document_cache().map(Arc::as_ref));
    let parse_options = server.map_or(DEFAULT_PARSE_OPTIONS, Server::parse_options);
    if !query.is_empty() || !has_persisted_identifier(document_id, extensions) {
        return Some(selects_mutation(
            query,
            operation_name,
            cache,
            parse_options,
        ));
    }
    let Some(persisted) = server?.persisted_operations() else {
        return Some(false);
    };
    Some(match persisted.peek_operation(document_id, extensions) {
        Some(StoredOperation::Validated(doc)) => document_selects_mutation(&doc, operation_name),
        Some(StoredOperation::Source(src)) => {
            selects_mutation(&src, operation_name, cache, parse_options)
        }
        None => false,
    })
}

/// `true` if `request` is a persisted request (no `query` text, a
/// `documentId` or `extensions.persistedQuery`) that `server` cannot
/// resolve: no installed persisted operations or instrumentation supplies
/// documents. Every transport answers it with
/// `PERSISTED_QUERY_NOT_SUPPORTED` (the APQ fallback signal for Apollo
/// Client and Apollo Router) instead of executing it. An empty `query`
/// without an identifier is not one: it is executed, and fails to parse.
///
/// Decided on the request as it is executed, after the context hook.
pub(crate) fn unsupported_persisted(request: &Request, server: &Server) -> bool {
    request.query.is_empty()
        && has_persisted_identifier(request.document_id.as_deref(), &request.extensions)
        && !server.handles_persisted_requests()
}

/// `true` if `query` parses and the operation `operation_name` selects is
/// a mutation. Unparsable documents and unknown operations return `false`:
/// execution reports those errors itself.
pub(crate) fn selects_mutation(
    query: &str,
    operation_name: Option<&str>,
    cache: Option<&DocumentCache>,
    parse_options: ParseOptions,
) -> bool {
    // The server parses the document again to execute it, so parse it here
    // only when it may hold a mutation at all (and reuse a cached AST when
    // available so repeat GET requests do not re-parse).
    if !may_define_mutation(query, parse_options) {
        return false;
    }
    if let Some(doc) = cache.and_then(|c| c.peek(query)) {
        return document_selects_mutation(&doc, operation_name);
    }
    let Ok(document) = artemis_parser::parse_with_options(query, parse_options).into_result()
    else {
        return false;
    };
    document_selects_mutation(&document, operation_name)
}

fn document_selects_mutation(document: &Document, operation_name: Option<&str>) -> bool {
    let mut operations = document.definitions.iter().filter_map(|d| {
        if let Definition::Operation(op) = d {
            Some(op)
        } else {
            None
        }
    });
    let selected = if let Some(name) = operation_name {
        operations.find(|op| op.name.as_ref().is_some_and(|n| n.as_str() == name))
    } else {
        let first = operations.next();
        // Several operations without a name: execution reports the error.
        operations.next().map_or(first, |_| None)
    };
    selected.is_some_and(|op| op.operation_type == OperationType::Mutation)
}

/// `false` when `query` certainly defines no mutation operation: an
/// operation starts at the top level (outside every `{ }`), so a mutation
/// needs the `mutation` keyword there as a name token. Tokens come from
/// the parser's own lexer (strings, block strings and comments skipped
/// exactly as the parser skips them); a lexical error or an unbalanced `}`
/// answers `true`, leaving the decision to the parser.
///
/// The scan honors `parse_options` so it never does more work than the
/// parse it guards: a source over `max_source_bytes` cannot parse (answers
/// `false` without lexing), and once more than `max_tokens` tokens have
/// been read the scan stops and answers `true`, leaving the parser to
/// abort at the same cap.
fn may_define_mutation(query: &str, parse_options: ParseOptions) -> bool {
    if parse_options
        .max_source_bytes
        .is_some_and(|limit| query.len() > limit)
    {
        return false;
    }
    // Cheaper still: the keyword's letters must be there.
    if !query.contains("mutation") {
        return false;
    }
    let token_limit = parse_options.max_tokens.unwrap_or(usize::MAX);
    let mut lexer = Lexer::new(query);
    let mut depth = 0usize;
    let mut tokens = 0usize;
    loop {
        let Ok(token) = lexer.next_token() else {
            return true;
        };
        if token.kind != TokenKind::Eof {
            tokens = tokens.saturating_add(1);
            if tokens > token_limit {
                return true;
            }
        }
        match token.kind {
            TokenKind::Eof => return false,
            TokenKind::BraceL => depth += 1,
            TokenKind::BraceR => match depth.checked_sub(1) {
                Some(d) => depth = d,
                None => return true,
            },
            TokenKind::Name if depth == 0 && token.text == "mutation" => return true,
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{DEFAULT_PARSE_OPTIONS, ParseOptions, from_json_body, may_define_mutation};

    #[test]
    fn mutation_prescan_honors_parse_options() {
        let defaults = DEFAULT_PARSE_OPTIONS;
        assert!(may_define_mutation("mutation { bump }", defaults));
        assert!(!may_define_mutation("{ mutation }", defaults));

        // Over `max_source_bytes`: the parse cannot succeed, so no lexing.
        let bytes = ParseOptions {
            max_source_bytes: Some(8),
            ..DEFAULT_PARSE_OPTIONS
        };
        assert!(!may_define_mutation("mutation { bump }", bytes));

        // Over `max_tokens` before the keyword: the scan stops early and
        // defers to the parser (which aborts at the same cap).
        let tokens = ParseOptions {
            max_tokens: Some(4),
            ..DEFAULT_PARSE_OPTIONS
        };
        assert!(may_define_mutation("{ a b c d } mutation { bump }", tokens));
        // Within the cap the scan still answers precisely.
        assert!(!may_define_mutation("{ mutation }", tokens));
    }

    #[test]
    fn repeated_keys_keep_first_order_and_last_value() {
        // Later valid value clears an earlier type error on the same key.
        let ok = from_json_body(br#"{"query":123,"query":"{ hello }"}"#).unwrap();
        assert_eq!(ok.query, "{ hello }");

        // Later type error on an earlier key still reports in first-appearance order.
        let err = from_json_body(br#"{"query":"{ a }","variables":123,"query":456}"#).unwrap_err();
        assert_eq!(err.message(), "\"query\" must be a string");

        // Null clears a previous valid query.
        let err = from_json_body(br#"{"query":"{ a }","query":null}"#).unwrap_err();
        assert_eq!(err.message(), "missing \"query\"");
    }
}
