//! HTTP request body reading, POST JSON decoding, and HEAD body stripping.

use std::sync::Arc;

use artemis_core::{TimeoutBudget, TimeoutFuture};
use axum::response::Response;
use bytes::Bytes;
use http::HeaderValue;
use http::header::CONTENT_LENGTH;
use http_body_util::{BodyExt, LengthLimitError, Limited};

use super::GraphQLConfig;
use super::context_chain::resolve_timer;
use super::hooks::{BoxError, BoxFuture};
use crate::extract::{GetParams, body_event, finish_decoding};
use crate::lifecycle::{Delivery, Failure, Stage};
use crate::params;
use crate::rejection::GraphQLRejection;

/// Collected HTTP request body bytes: single-frame bodies borrow `Bytes`
/// without copying, while multi-frame bodies keep their `Vec<u8>` directly
/// without allocating `Bytes`'s `Box<Shared>`.
pub(crate) enum BodyBytes {
    One(Bytes),
    Many(Vec<u8>),
}

impl std::ops::Deref for BodyBytes {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        match self {
            Self::One(bytes) => bytes,
            Self::Many(vec) => vec,
        }
    }
}

#[inline]
pub(crate) fn parse_content_length(headers: &http::HeaderMap) -> Option<u64> {
    headers
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
}

pub(crate) async fn read_body<B>(
    limit: usize,
    declared: Option<u64>,
    body: B,
) -> Result<BodyBytes, GraphQLRejection>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let limit_error = |e: BoxError| {
        if e.is::<LengthLimitError>() {
            GraphQLRejection::payload_too_large(limit)
        } else {
            GraphQLRejection::new(
                Failure::BadRequest,
                format!("failed to read the request body: {e}"),
            )
        }
    };
    // Collect the data frames: a body that arrives in one chunk (the
    // common case in process and for small bodies) is returned as is,
    // without a copy; several are concatenated once into a buffer sized
    // from `Content-Length` without wrapping it in `Bytes::from(Vec)`.
    let mut body = std::pin::pin!(Limited::new(body, limit));
    let mut acc = BodyBytes::One(Bytes::new());
    while let Some(frame) = body.frame().await {
        let Ok(data) = frame.map_err(limit_error)?.into_data() else {
            continue; // trailers
        };
        if data.is_empty() {
            continue;
        }
        match &mut acc {
            BodyBytes::Many(buf) => buf.extend_from_slice(&data),
            BodyBytes::One(first) if first.is_empty() => {
                *first = data;
                if http_body::Body::is_end_stream(&*body) {
                    break;
                }
            }
            BodyBytes::One(first) => {
                let hint = declared.and_then(|len| usize::try_from(len).ok());
                let mut buf =
                    Vec::with_capacity(hint.unwrap_or(0).max(first.len() + data.len()).min(limit));
                buf.extend_from_slice(first);
                buf.extend_from_slice(&data);
                acc = BodyBytes::Many(buf);
            }
        }
    }
    Ok(acc)
}

/// Outlined and boxed so `TimeoutFuture` does not bloat untimed requests'
/// futures.
#[cold]
pub(crate) fn read_body_with_timeout_boxed<B>(
    config: &Arc<GraphQLConfig>,
    declared: Option<u64>,
    body: B,
    budget: TimeoutBudget,
) -> BoxFuture<Result<BodyBytes, GraphQLRejection>>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    let limit = config.body_limit;
    let timer = Some(resolve_timer(config));
    Box::pin(async move {
        if budget.is_expired() {
            return Err(GraphQLRejection::request_timeout());
        }
        match TimeoutFuture::new(read_body(limit, declared, body), budget, timer).await {
            Ok(res) => res,
            Err(_) => Err(GraphQLRejection::request_timeout()),
        }
    })
}

#[inline]
pub(crate) fn decode_post_body(
    delivery: Delivery,
    body_res: Result<BodyBytes, GraphQLRejection>,
) -> Result<(Delivery, params::Params), GraphQLRejection> {
    let decoded = match body_res {
        Ok(body) => params::from_json_body(&body),
        Err(rejection) => Err(rejection),
    };
    let stage = Stage::ReadingBody(delivery).on(body_event(&decoded));
    finish_decoding(stage, decoded.map(GetParams::Checked))
}

/// Strip the body for a `HEAD` request while preserving `Content-Length`.
#[inline]
pub(crate) fn maybe_without_body(response: Response, is_head: bool) -> Response {
    if is_head {
        without_body(response)
    } else {
        response
    }
}

/// A HEAD response: GET's status and headers, with `Content-Length` kept
/// and no content (RFC 9110 §9.3.2).
fn without_body(response: Response) -> Response {
    let (mut parts, body) = response.into_parts();
    if let Some(len) = http_body::Body::size_hint(&body).exact() {
        parts.headers.insert(CONTENT_LENGTH, HeaderValue::from(len));
    }
    Response::from_parts(parts, axum::body::Body::empty())
}
