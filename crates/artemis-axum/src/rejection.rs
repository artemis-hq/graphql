//! [`GraphQLRejection`]: a GraphQL-over-HTTP request that could not be
//! turned into a GraphQL request.

use std::borrow::Cow;
use std::fmt;

use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use http::header::ALLOW;
use http::{HeaderValue, StatusCode};

use crate::format::ResponseFormat;
use crate::lifecycle::{Failure, Reply};
use crate::response::json_response_bytes_with_headers;

/// A request rejected before execution: not a well-formed GraphQL-over-HTTP
/// request (`400`), a mutation over GET or an unsupported method (`405`),
/// no acceptable response media type (`406`), a body over the size limit
/// (`413`), or an unsupported `Content-Type` (`415`).
///
/// Its response is a GraphQL response holding one error,
/// `{"errors":[{"message":"…"}]}`. It is a GraphQL request error result, so
/// it is labelled `application/graphql-response+json` whatever the client
/// negotiated (GraphQL-over-HTTP draft §5.1: legacy `application/json`
/// clients get `application/json` only for 2xx responses), except a `406`,
/// which is labelled `application/json`.
#[derive(Debug, Clone)]
pub struct GraphQLRejection {
    failure: Failure,
    message: Cow<'static, str>,
}

impl GraphQLRejection {
    pub(crate) fn new(failure: Failure, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            failure,
            message: message.into(),
        }
    }

    pub(crate) const fn not_acceptable() -> Self {
        Self {
            failure: Failure::NotAcceptable,
            message: Cow::Borrowed(
                "none of the media types in the Accept header is supported; accept \
                 application/graphql-response+json or application/json",
            ),
        }
    }

    pub(crate) fn payload_too_large(limit: usize) -> Self {
        Self::new(
            Failure::PayloadTooLarge,
            format!("request body exceeds the limit of {limit} bytes"),
        )
    }

    pub(crate) fn request_timeout() -> Self {
        Self::new(Failure::RequestTimeout, "request body timed out")
    }

    pub(crate) const fn failure(&self) -> Failure {
        self.failure
    }

    /// The HTTP status code.
    pub const fn status(&self) -> StatusCode {
        self.failure.status()
    }

    /// The error message sent to the client.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// The media type the rejection is encoded as.
    pub const fn format(&self) -> ResponseFormat {
        self.failure.format()
    }

    /// The GraphQL response body.
    pub fn body(&self) -> String {
        let code = (self.failure == Failure::RequestTimeout)
            .then_some(artemis_core::codes::REQUEST_TIMEOUT);
        encode_error_body(&self.message, code)
    }
}

/// Encode `{"errors":[{"message":"<escaped>"}]}` (or with
/// `,"extensions":{"code":"<code>"}` when `code` is `Some`) into an
/// exact-capacity `String` matching `artemis_core`'s JSON string escaping
/// rules byte for byte, so converting to `Bytes` needs neither a `realloc`
/// nor a shared header allocation.
fn encode_error_body(message: &str, code: Option<&str>) -> String {
    const PREFIX: &str = r#"{"errors":[{"message":""#;
    const EXT_PREFIX: &str = r#"","extensions":{"code":""#;
    const EXT_SUFFIX: &str = r#""}}]}"#;
    const SUFFIX: &str = r#""}]}"#;
    const HEX: &[u8; 16] = b"0123456789abcdef";

    let mut extra = 0usize;
    for &b in message.as_bytes() {
        match b {
            b'"' | b'\\' | 0x08 | 0x0C | b'\n' | b'\r' | b'\t' => extra += 1,
            0x00..=0x1F => extra += 5,
            _ => {}
        }
    }

    let suffix_len = match code {
        Some(c) => EXT_PREFIX.len() + c.len() + EXT_SUFFIX.len(),
        None => SUFFIX.len(),
    };
    let mut out = String::with_capacity(PREFIX.len() + message.len() + extra + suffix_len);
    out.push_str(PREFIX);
    if extra == 0 {
        out.push_str(message);
    } else {
        let bytes = message.as_bytes();
        let mut last = 0usize;
        for (idx, &b) in bytes.iter().enumerate() {
            let esc = match b {
                b'"' => Some(b'"'),
                b'\\' => Some(b'\\'),
                0x08 => Some(b'b'),
                0x0C => Some(b'f'),
                b'\n' => Some(b'n'),
                b'\r' => Some(b'r'),
                b'\t' => Some(b't'),
                0x00..=0x1F => Some(1),
                _ => None,
            };
            let Some(esc) = esc else { continue };
            if idx > last {
                out.push_str(&message[last..idx]);
            }
            if esc == 1 {
                out.push_str("\\u00");
                out.push(char::from(HEX[usize::from(b >> 4)]));
                out.push(char::from(HEX[usize::from(b & 0x0f)]));
            } else {
                out.push('\\');
                out.push(char::from(esc));
            }
            last = idx + 1;
        }
        if last < bytes.len() {
            out.push_str(&message[last..]);
        }
    }
    if let Some(c) = code {
        out.push_str(EXT_PREFIX);
        out.push_str(c);
        out.push_str(EXT_SUFFIX);
    } else {
        out.push_str(SUFFIX);
    }
    debug_assert_eq!(out.len(), out.capacity());
    out
}

impl fmt::Display for GraphQLRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.status(), self.message)
    }
}

impl std::error::Error for GraphQLRejection {}

impl GraphQLRejection {
    /// Convert this rejection into a response, reusing an already-cleared
    /// `HeaderMap` from the incoming request when available.
    pub(crate) fn into_response_with_headers(self, headers: http::HeaderMap) -> Response {
        let allow = Reply::Rejected(self.failure).allow();
        let header_cap = 1 + usize::from(allow.is_some());
        let body = Bytes::from(self.body().into_bytes());
        let mut response = json_response_bytes_with_headers(
            self.status(),
            self.format(),
            body,
            header_cap,
            headers,
        );
        if let Some(allow) = allow {
            response
                .headers_mut()
                .insert(ALLOW, HeaderValue::from_static(allow));
        }
        response
    }

    /// Like [`Self::into_response_with_headers`], timing JSON body encoding and
    /// returning [`crate::ResponseSerializeMetrics`].
    #[inline(never)]
    pub(crate) fn into_response_with_headers_timed(
        self,
        headers: http::HeaderMap,
    ) -> (Response, crate::ResponseSerializeMetrics) {
        let status = self.status();
        let format = self.format();
        let allow = Reply::Rejected(self.failure).allow();
        let header_cap = 1 + usize::from(allow.is_some());
        let start = std::time::Instant::now();
        let body = Bytes::from(self.body().into_bytes());
        let duration = start.elapsed();
        let metrics = crate::ResponseSerializeMetrics {
            duration,
            encoded_bytes: body.len(),
            status,
        };
        let mut response =
            json_response_bytes_with_headers(status, format, body, header_cap, headers);
        if let Some(allow) = allow {
            response
                .headers_mut()
                .insert(ALLOW, HeaderValue::from_static(allow));
        }
        (response, metrics)
    }
}

impl IntoResponse for GraphQLRejection {
    fn into_response(self) -> Response {
        self.into_response_with_headers(http::HeaderMap::new())
    }
}

#[cfg(test)]
mod tests {
    use artemis_core::GraphQLError;
    use artemis_server::Response as GraphQLResponseBody;

    use super::encode_error_body;

    #[test]
    fn encode_error_body_matches_core_serializer() {
        let mut all_ascii = String::new();
        for b in 0u8..=0x7f {
            all_ascii.push(char::from(b));
        }
        for msg in [
            "",
            "missing \"query\"",
            "plain ascii message",
            "line1\nline2\t\"quoted\"\\slash\r\x08\x0c\x00\x1f",
            "unicode: café 🚀 日本語",
            &all_ascii,
        ] {
            let expected =
                GraphQLResponseBody::from_errors(vec![GraphQLError::new(msg.to_owned())])
                    .to_json_string();
            assert_eq!(
                encode_error_body(msg, None),
                expected,
                "mismatch for {msg:?}"
            );
            let expected_coded = GraphQLResponseBody::from_errors(vec![
                GraphQLError::new(msg.to_owned()).with_extension(
                    "code",
                    artemis_core::Value::from(artemis_core::codes::REQUEST_TIMEOUT),
                ),
            ])
            .to_json_string();
            assert_eq!(
                encode_error_body(msg, Some(artemis_core::codes::REQUEST_TIMEOUT)),
                expected_coded,
                "coded mismatch for {msg:?}"
            );
        }
    }
}
