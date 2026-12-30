//! Public proto3 wire decoder and read-only decoded types for Apollo federated
//! inline traces (`extensions.ftv1`, defined by Apollo's `reports.proto`).
//!
//! Decodes the inline-trace subset (`start_time`, `end_time`, `duration_ns`,
//! `root`, `Node`, `Error`, `Location`, and `google.protobuf.Timestamp`) and
//! safely skips any unknown protobuf fields for forward compatibility with
//! traces emitted by Apollo Server or Apollo Router.

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use artemis_core::PathSegment;

use super::base64;

const WIRE_VARINT: u8 = 0;
const WIRE_I64: u8 = 1;
const WIRE_LEN: u8 = 2;
const WIRE_I32: u8 = 5;

const MAX_NODE_DEPTH: usize = 128;

/// Error returned when decoding an `extensions.ftv1` trace fails.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Ftv1DecodeError {
    /// The base64 input was invalid.
    InvalidBase64(&'static str),
    /// The protobuf wire payload ended unexpectedly.
    UnexpectedEof,
    /// A varint exceeded 64 bits.
    VarintOverflow,
    /// A tag carried an invalid field number (`0` or out of 29-bit range).
    InvalidFieldNumber,
    /// A field used an unknown or unsupported protobuf wire type.
    InvalidWireType(u8),
    /// A known field was encoded with an unexpected protobuf wire type.
    UnexpectedWireType {
        /// Protobuf field number.
        field_number: u32,
        /// Expected wire type (`0` for varint, `2` for length-delimited).
        expected: u8,
        /// Wire type encountered on the wire.
        actual: u8,
    },
    /// A length-delimited field length overflowed `usize`.
    InvalidLength,
    /// A protobuf string field contained invalid UTF-8.
    InvalidUtf8,
    /// `Trace.Node` nesting exceeded the decoder depth limit.
    NestingLimitExceeded,
}

impl fmt::Display for Ftv1DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidBase64(reason) => write!(f, "invalid ftv1 base64: {reason}"),
            Self::UnexpectedEof => f.write_str("unexpected end of ftv1 protobuf payload"),
            Self::VarintOverflow => f.write_str("ftv1 protobuf varint overflow"),
            Self::InvalidFieldNumber => f.write_str("invalid ftv1 protobuf field number"),
            Self::InvalidWireType(wt) => write!(f, "invalid ftv1 protobuf wire type {wt}"),
            Self::UnexpectedWireType {
                field_number,
                expected,
                actual,
            } => write!(
                f,
                "ftv1 protobuf field {field_number} had wire type {actual}, expected {expected}"
            ),
            Self::InvalidLength => f.write_str("invalid ftv1 protobuf length-delimited field"),
            Self::InvalidUtf8 => f.write_str("invalid UTF-8 in ftv1 protobuf string field"),
            Self::NestingLimitExceeded => {
                f.write_str("ftv1 trace node nesting exceeded depth limit")
            }
        }
    }
}

impl std::error::Error for Ftv1DecodeError {}

/// Decoded `google.protobuf.Timestamp` from an `ftv1` trace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Ftv1Timestamp {
    /// Seconds of UTC time since the Unix epoch (`1970-01-01T00:00:00Z`).
    pub seconds: i64,
    /// Non-negative fractions of a second at nanosecond resolution (`0..1_000_000_000`).
    pub nanos: i32,
}

impl Ftv1Timestamp {
    /// Convert this timestamp to a [`SystemTime`], returning `None` if `nanos`
    /// is outside `0..1_000_000_000` or the instant is out of range.
    pub fn to_system_time(self) -> Option<SystemTime> {
        if !(0..1_000_000_000).contains(&self.nanos) {
            return None;
        }
        let nanos = u32::try_from(self.nanos).ok()?;
        if self.seconds >= 0 {
            let secs = u64::try_from(self.seconds).ok()?;
            UNIX_EPOCH.checked_add(Duration::new(secs, nanos))
        } else {
            let abs_secs = self.seconds.unsigned_abs();
            if nanos == 0 {
                UNIX_EPOCH.checked_sub(Duration::new(abs_secs, 0))
            } else {
                UNIX_EPOCH.checked_sub(Duration::new(abs_secs - 1, 1_000_000_000 - nanos))
            }
        }
    }
}

/// Decoded `Trace.Location` from an `ftv1` trace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Ftv1Location {
    /// 1-based line number in the GraphQL operation document.
    pub line: u32,
    /// 1-based column number in the GraphQL operation document.
    pub column: u32,
}

/// Decoded `Trace.Error` from an `ftv1` trace.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Ftv1Error {
    /// Error message.
    pub message: String,
    /// Source locations in the GraphQL operation document.
    pub locations: Vec<Ftv1Location>,
    /// Time the error occurred in nanoseconds relative to trace start.
    pub time_ns: u64,
    /// JSON-serialized GraphQL error object, if present.
    pub json: String,
}

/// Decoded identity (`oneof id`) of an [`Ftv1Node`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Ftv1NodeId {
    /// Field response name (alias if aliased, otherwise field name).
    ResponseName(String),
    /// 0-based list element index.
    Index(u32),
}

/// Decoded `Trace.Node` from an `ftv1` trace tree.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Ftv1Node {
    /// Node identity (`response_name` or list `index`); `None` for the root node.
    pub id: Option<Ftv1NodeId>,
    /// Original schema field name when the field was aliased; empty otherwise.
    pub original_field_name: String,
    /// GraphQL return type of the field (`Trace.Node.type`), e.g. `"String!"`.
    pub field_type: String,
    /// Parent GraphQL object type name, e.g. `"Query"`.
    pub parent_type: String,
    /// Field execution start offset in nanoseconds relative to trace start.
    pub start_time: u64,
    /// Field execution end offset in nanoseconds relative to trace start.
    pub end_time: u64,
    /// Errors recorded on this node.
    pub errors: Vec<Ftv1Error>,
    /// Child field or list-index nodes.
    pub children: Vec<Ftv1Node>,
}

impl Ftv1Node {
    /// Return the field response name if this node represents a field.
    pub fn response_name(&self) -> Option<&str> {
        match &self.id {
            Some(Ftv1NodeId::ResponseName(name)) => Some(name.as_str()),
            _ => None,
        }
    }

    /// Return the 0-based list index if this node represents a list element.
    pub const fn index(&self) -> Option<u32> {
        match self.id {
            Some(Ftv1NodeId::Index(idx)) => Some(idx),
            _ => None,
        }
    }

    /// Duration of this node in nanoseconds (`end_time.saturating_sub(start_time)`).
    pub const fn duration_ns(&self) -> u64 {
        self.end_time.saturating_sub(self.start_time)
    }

    /// Find a direct child node by field response name.
    pub fn child_field(&self, response_name: &str) -> Option<&Self> {
        self.children
            .iter()
            .find(|c| c.response_name() == Some(response_name))
    }

    /// Find a direct child node by 0-based list index.
    pub fn child_index(&self, index: u32) -> Option<&Self> {
        self.children.iter().find(|c| c.index() == Some(index))
    }

    /// Walk down the node tree following a GraphQL response `path`.
    pub fn find_path(&self, path: &[PathSegment]) -> Option<&Self> {
        let mut cur = self;
        for seg in path {
            cur = match seg {
                PathSegment::Field(name) => cur.child_field(name)?,
                PathSegment::Index(idx) => cur.child_index(u32::try_from(*idx).ok()?)?,
            };
        }
        Some(cur)
    }
}

/// Decoded Apollo `reports.proto` `Trace` message from `extensions.ftv1`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Ftv1Trace {
    /// Wall-clock start time of the request.
    pub start_time: Option<Ftv1Timestamp>,
    /// Wall-clock end time of the request.
    pub end_time: Option<Ftv1Timestamp>,
    /// Total monotonic request duration in nanoseconds.
    pub duration_ns: u64,
    /// Root node of the resolver execution tree.
    pub root: Option<Ftv1Node>,
}

impl Ftv1Trace {
    /// Walk from `root` along a GraphQL response `path`.
    pub fn find_path(&self, path: &[PathSegment]) -> Option<&Ftv1Node> {
        self.root.as_ref()?.find_path(path)
    }
}

/// Decode a base64-encoded `extensions.ftv1` string into an [`Ftv1Trace`].
///
/// ```
/// use std::sync::Arc;
/// use artemis_core::{ExecutionRequest, Value, execute};
/// use artemis_federation::{
///     FEDERATED_TRACING_EXTENSION_KEY, FederatedTracingInstrumentation,
///     FederatedTracingRequest, SubgraphBuilder, decode_ftv1,
/// };
///
/// let subgraph = SubgraphBuilder::new()
///     .add_sdl(r#"
///         extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
///         type Query { hello: String! }
///     "#)
///     .sync_resolver("Query", "hello", |_| Ok(Value::from("world")))
///     .build()
///     .unwrap();
///
/// let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// let resp = rt.block_on(execute(
///     subgraph.schema(),
///     ExecutionRequest::new("{ hello }")
///         .data(FederatedTracingRequest::Ftv1)
///         .instrumentation(Arc::new(FederatedTracingInstrumentation::new())),
/// ));
/// let raw = resp.extensions.get(FEDERATED_TRACING_EXTENSION_KEY).and_then(Value::as_str).unwrap();
/// let trace = decode_ftv1(raw).unwrap();
/// let hello = trace.root.as_ref().unwrap().child_field("hello").unwrap();
/// assert_eq!(hello.parent_type, "Query");
/// assert_eq!(hello.field_type, "String!");
/// ```
pub fn decode_ftv1(encoded: &str) -> Result<Ftv1Trace, Ftv1DecodeError> {
    let bytes = base64::decode(encoded).map_err(Ftv1DecodeError::InvalidBase64)?;
    decode_ftv1_bytes(&bytes)
}

/// Decode raw protobuf `Trace` wire bytes (after base64 decoding) into an
/// [`Ftv1Trace`].
pub fn decode_ftv1_bytes(bytes: &[u8]) -> Result<Ftv1Trace, Ftv1DecodeError> {
    let mut reader = ProtoReader::new(bytes);
    let mut trace = Ftv1Trace::default();
    while !reader.is_empty() {
        let (field_number, wire_type) = reader.read_tag()?;
        match field_number {
            3 => {
                expect_wire(field_number, WIRE_LEN, wire_type)?;
                let sub = reader.read_bytes()?;
                let ts = trace.end_time.get_or_insert_with(Ftv1Timestamp::default);
                decode_timestamp_into(sub, ts)?;
            }
            4 => {
                expect_wire(field_number, WIRE_LEN, wire_type)?;
                let sub = reader.read_bytes()?;
                let ts = trace.start_time.get_or_insert_with(Ftv1Timestamp::default);
                decode_timestamp_into(sub, ts)?;
            }
            11 => {
                expect_wire(field_number, WIRE_VARINT, wire_type)?;
                trace.duration_ns = reader.read_varint()?;
            }
            14 => {
                expect_wire(field_number, WIRE_LEN, wire_type)?;
                let sub = reader.read_bytes()?;
                let root = trace.root.get_or_insert_with(Ftv1Node::default);
                decode_node_into(sub, root, 0)?;
            }
            _ => reader.skip_field(wire_type)?,
        }
    }
    Ok(trace)
}

fn expect_wire(field_number: u32, expected: u8, actual: u8) -> Result<(), Ftv1DecodeError> {
    if actual == expected {
        Ok(())
    } else {
        Err(Ftv1DecodeError::UnexpectedWireType {
            field_number,
            expected,
            actual,
        })
    }
}

fn decode_timestamp_into(bytes: &[u8], out: &mut Ftv1Timestamp) -> Result<(), Ftv1DecodeError> {
    let mut reader = ProtoReader::new(bytes);
    while !reader.is_empty() {
        let (field_number, wire_type) = reader.read_tag()?;
        match field_number {
            1 => {
                expect_wire(field_number, WIRE_VARINT, wire_type)?;
                out.seconds = reader.read_varint()?.cast_signed();
            }
            2 => {
                expect_wire(field_number, WIRE_VARINT, wire_type)?;
                #[allow(clippy::cast_possible_truncation)]
                {
                    out.nanos = reader.read_varint()?.cast_signed() as i32;
                }
            }
            _ => reader.skip_field(wire_type)?,
        }
    }
    Ok(())
}

fn decode_location(bytes: &[u8]) -> Result<Ftv1Location, Ftv1DecodeError> {
    let mut reader = ProtoReader::new(bytes);
    let mut loc = Ftv1Location::default();
    while !reader.is_empty() {
        let (field_number, wire_type) = reader.read_tag()?;
        match field_number {
            1 => {
                expect_wire(field_number, WIRE_VARINT, wire_type)?;
                #[allow(clippy::cast_possible_truncation)]
                {
                    loc.line = reader.read_varint()? as u32;
                }
            }
            2 => {
                expect_wire(field_number, WIRE_VARINT, wire_type)?;
                #[allow(clippy::cast_possible_truncation)]
                {
                    loc.column = reader.read_varint()? as u32;
                }
            }
            _ => reader.skip_field(wire_type)?,
        }
    }
    Ok(loc)
}

fn decode_error(bytes: &[u8]) -> Result<Ftv1Error, Ftv1DecodeError> {
    let mut reader = ProtoReader::new(bytes);
    let mut err = Ftv1Error::default();
    while !reader.is_empty() {
        let (field_number, wire_type) = reader.read_tag()?;
        match field_number {
            1 => {
                expect_wire(field_number, WIRE_LEN, wire_type)?;
                err.message = reader.read_string()?;
            }
            2 => {
                expect_wire(field_number, WIRE_LEN, wire_type)?;
                let sub = reader.read_bytes()?;
                err.locations.push(decode_location(sub)?);
            }
            3 => {
                expect_wire(field_number, WIRE_VARINT, wire_type)?;
                err.time_ns = reader.read_varint()?;
            }
            4 => {
                expect_wire(field_number, WIRE_LEN, wire_type)?;
                err.json = reader.read_string()?;
            }
            _ => reader.skip_field(wire_type)?,
        }
    }
    Ok(err)
}

fn decode_node_into(bytes: &[u8], out: &mut Ftv1Node, depth: usize) -> Result<(), Ftv1DecodeError> {
    if depth >= MAX_NODE_DEPTH {
        return Err(Ftv1DecodeError::NestingLimitExceeded);
    }
    let mut reader = ProtoReader::new(bytes);
    while !reader.is_empty() {
        let (field_number, wire_type) = reader.read_tag()?;
        match field_number {
            1 => {
                expect_wire(field_number, WIRE_LEN, wire_type)?;
                out.id = Some(Ftv1NodeId::ResponseName(reader.read_string()?));
            }
            2 => {
                expect_wire(field_number, WIRE_VARINT, wire_type)?;
                #[allow(clippy::cast_possible_truncation)]
                let idx = reader.read_varint()? as u32;
                out.id = Some(Ftv1NodeId::Index(idx));
            }
            3 => {
                expect_wire(field_number, WIRE_LEN, wire_type)?;
                out.field_type = reader.read_string()?;
            }
            8 => {
                expect_wire(field_number, WIRE_VARINT, wire_type)?;
                out.start_time = reader.read_varint()?;
            }
            9 => {
                expect_wire(field_number, WIRE_VARINT, wire_type)?;
                out.end_time = reader.read_varint()?;
            }
            11 => {
                expect_wire(field_number, WIRE_LEN, wire_type)?;
                let sub = reader.read_bytes()?;
                out.errors.push(decode_error(sub)?);
            }
            12 => {
                expect_wire(field_number, WIRE_LEN, wire_type)?;
                let sub = reader.read_bytes()?;
                let mut child = Ftv1Node::default();
                decode_node_into(sub, &mut child, depth + 1)?;
                out.children.push(child);
            }
            13 => {
                expect_wire(field_number, WIRE_LEN, wire_type)?;
                out.parent_type = reader.read_string()?;
            }
            14 => {
                expect_wire(field_number, WIRE_LEN, wire_type)?;
                out.original_field_name = reader.read_string()?;
            }
            _ => reader.skip_field(wire_type)?,
        }
    }
    Ok(())
}

struct ProtoReader<'a> {
    rest: &'a [u8],
}

impl<'a> ProtoReader<'a> {
    #[inline]
    const fn new(bytes: &'a [u8]) -> Self {
        Self { rest: bytes }
    }

    #[inline]
    const fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }

    #[inline]
    fn read_varint(&mut self) -> Result<u64, Ftv1DecodeError> {
        let mut result = 0u64;
        let mut shift = 0u32;
        loop {
            let (&b, rest) = self
                .rest
                .split_first()
                .ok_or(Ftv1DecodeError::UnexpectedEof)?;
            self.rest = rest;
            if shift == 63 {
                if b > 1 {
                    return Err(Ftv1DecodeError::VarintOverflow);
                }
                return Ok(result | (u64::from(b) << 63));
            }
            result |= u64::from(b & 0x7F) << shift;
            if (b & 0x80) == 0 {
                return Ok(result);
            }
            shift += 7;
        }
    }

    #[inline]
    fn read_tag(&mut self) -> Result<(u32, u8), Ftv1DecodeError> {
        let raw = self.read_varint()?;
        let tag = u32::try_from(raw).map_err(|_| Ftv1DecodeError::InvalidFieldNumber)?;
        let field_number = tag >> 3;
        if field_number == 0 {
            return Err(Ftv1DecodeError::InvalidFieldNumber);
        }
        #[allow(clippy::cast_possible_truncation)]
        let wire_type = (tag & 0x07) as u8;
        Ok((field_number, wire_type))
    }

    #[inline]
    fn read_bytes(&mut self) -> Result<&'a [u8], Ftv1DecodeError> {
        let len_u64 = self.read_varint()?;
        let len = usize::try_from(len_u64).map_err(|_| Ftv1DecodeError::InvalidLength)?;
        if len > self.rest.len() {
            return Err(Ftv1DecodeError::UnexpectedEof);
        }
        let (head, tail) = self.rest.split_at(len);
        self.rest = tail;
        Ok(head)
    }

    #[inline]
    fn read_string(&mut self) -> Result<String, Ftv1DecodeError> {
        let bytes = self.read_bytes()?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| Ftv1DecodeError::InvalidUtf8)
    }

    fn skip_field(&mut self, wire_type: u8) -> Result<(), Ftv1DecodeError> {
        match wire_type {
            WIRE_VARINT => {
                let _ = self.read_varint()?;
                Ok(())
            }
            WIRE_I64 => {
                if self.rest.len() < 8 {
                    return Err(Ftv1DecodeError::UnexpectedEof);
                }
                self.rest = &self.rest[8..];
                Ok(())
            }
            WIRE_LEN => {
                let _ = self.read_bytes()?;
                Ok(())
            }
            WIRE_I32 => {
                if self.rest.len() < 4 {
                    return Err(Ftv1DecodeError::UnexpectedEof);
                }
                self.rest = &self.rest[4..];
                Ok(())
            }
            other => Err(Ftv1DecodeError::InvalidWireType(other)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use super::*;

    #[test]
    fn timestamp_round_trips_positive_zero_and_negative_instants() {
        let pos = Ftv1Timestamp {
            seconds: 1_700_000_000,
            nanos: 123_456_789,
        };
        assert_eq!(
            pos.to_system_time(),
            Some(UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_789))
        );

        let zero = Ftv1Timestamp {
            seconds: 0,
            nanos: 0,
        };
        assert_eq!(zero.to_system_time(), Some(UNIX_EPOCH));

        let neg_exact = Ftv1Timestamp {
            seconds: -5,
            nanos: 0,
        };
        assert_eq!(
            neg_exact.to_system_time(),
            UNIX_EPOCH.checked_sub(Duration::new(5, 0))
        );

        let neg_frac = Ftv1Timestamp {
            seconds: -1,
            nanos: 700_000_000,
        };
        assert_eq!(
            neg_frac.to_system_time(),
            UNIX_EPOCH.checked_sub(Duration::new(0, 300_000_000))
        );

        assert_eq!(
            Ftv1Timestamp {
                seconds: 0,
                nanos: -1
            }
            .to_system_time(),
            None
        );
        assert_eq!(
            Ftv1Timestamp {
                seconds: 0,
                nanos: 1_000_000_000
            }
            .to_system_time(),
            None
        );
    }

    #[test]
    fn unknown_fields_across_all_wire_types_are_skipped() {
        // Construct a Trace wire payload with unknown fields (varint, i64, len, i32)
        // interspersed with known duration_ns (field 11, varint = 42).
        let mut bytes = Vec::new();
        // Field 1, wire type 2 (string "client"): tag = (1<<3)|2 = 0x0A
        bytes.extend_from_slice(&[0x0A, 6]);
        bytes.extend_from_slice(b"client");
        // Field 20, wire type 0 (varint 150): tag = (20<<3)|0 = 160 -> varint [0xA0, 0x01]
        bytes.extend_from_slice(&[0xA0, 0x01, 0x96, 0x01]);
        // Field 21, wire type 1 (fixed64)
        bytes.extend_from_slice(&[0xA9, 0x01, 1, 2, 3, 4, 5, 6, 7, 8]);
        // Field 22, wire type 5 (fixed32)
        bytes.extend_from_slice(&[0xB5, 0x01, 1, 2, 3, 4]);
        // Field 11, wire type 0 (duration_ns = 42): tag = (11<<3)|0 = 0x58
        bytes.extend_from_slice(&[0x58, 42]);

        let trace = decode_ftv1_bytes(&bytes).expect("unknown fields skipped");
        assert_eq!(trace.duration_ns, 42);
        assert!(trace.root.is_none());
    }

    #[test]
    fn malformed_protobuf_and_base64_return_errors() {
        assert!(matches!(
            decode_ftv1("not-valid-base64!"),
            Err(Ftv1DecodeError::InvalidBase64(_))
        ));
        // Field number 0
        assert_eq!(
            decode_ftv1_bytes(&[0x00]),
            Err(Ftv1DecodeError::InvalidFieldNumber)
        );
        // Invalid wire type 6 on field 1
        assert_eq!(
            decode_ftv1_bytes(&[0x0E]),
            Err(Ftv1DecodeError::InvalidWireType(6))
        );
        // Truncated varint
        assert_eq!(
            decode_ftv1_bytes(&[0x58, 0x80]),
            Err(Ftv1DecodeError::UnexpectedEof)
        );
        // Varint overflow (10th byte > 1)
        assert_eq!(
            decode_ftv1_bytes(&[
                0x58, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02
            ]),
            Err(Ftv1DecodeError::VarintOverflow)
        );
        // Wrong wire type for duration_ns (field 11 expects varint 0, given len 2)
        assert_eq!(
            decode_ftv1_bytes(&[(11 << 3) | 2, 0]),
            Err(Ftv1DecodeError::UnexpectedWireType {
                field_number: 11,
                expected: 0,
                actual: 2,
            })
        );
        // Truncated length-delimited root node
        assert_eq!(
            decode_ftv1_bytes(&[(14 << 3) | 2, 10, 1, 2]),
            Err(Ftv1DecodeError::UnexpectedEof)
        );
        // Invalid UTF-8 in Node.response_name (field 1 of root field 14)
        assert_eq!(
            decode_ftv1_bytes(&[(14 << 3) | 2, 4, (1 << 3) | 2, 2, 0xFF, 0xFE]),
            Err(Ftv1DecodeError::InvalidUtf8)
        );
        // Deeply nested nodes exceed MAX_NODE_DEPTH
        let mut nested = Vec::new();
        for _ in 0..=(MAX_NODE_DEPTH + 2) {
            let mut outer = vec![(12 << 3) | 2];
            let mut len = nested.len() as u64;
            while len >= 0x80 {
                #[allow(clippy::cast_possible_truncation)]
                outer.push((len as u8 & 0x7F) | 0x80);
                len >>= 7;
            }
            #[allow(clippy::cast_possible_truncation)]
            outer.push(len as u8);
            outer.extend_from_slice(&nested);
            nested = outer;
        }
        let mut trace_bytes = vec![(14 << 3) | 2];
        let mut len = nested.len() as u64;
        while len >= 0x80 {
            #[allow(clippy::cast_possible_truncation)]
            trace_bytes.push((len as u8 & 0x7F) | 0x80);
            len >>= 7;
        }
        #[allow(clippy::cast_possible_truncation)]
        trace_bytes.push(len as u8);
        trace_bytes.extend_from_slice(&nested);
        assert_eq!(
            decode_ftv1_bytes(&trace_bytes),
            Err(Ftv1DecodeError::NestingLimitExceeded)
        );
    }

    #[test]
    fn node_navigation_follows_fields_and_indices() {
        let node = |id, start_time, end_time, children| Ftv1Node {
            id: Some(id),
            start_time,
            end_time,
            children,
            ..Ftv1Node::default()
        };
        let field = |name: &str| Ftv1NodeId::ResponseName(name.to_owned());
        let name = node(field("name"), 30, 45, vec![]);
        let second = node(Ftv1NodeId::Index(1), 0, 0, vec![name.clone()]);
        let first = node(Ftv1NodeId::Index(0), 0, 0, vec![]);
        // Children in completion order, so lookup must match on the index.
        let items = node(field("items"), 10, 50, vec![second.clone(), first]);
        let trace = Ftv1Trace {
            root: Some(Ftv1Node {
                children: vec![items.clone()],
                ..Ftv1Node::default()
            }),
            ..Ftv1Trace::default()
        };

        let path = [
            PathSegment::Field("items".into()),
            PathSegment::Index(1),
            PathSegment::Field("name".into()),
        ];
        assert_eq!(trace.find_path(&path), Some(&name));
        assert_eq!(trace.find_path(&path[..1]), Some(&items));
        assert_eq!(trace.find_path(&[]), trace.root.as_ref());
        assert_eq!(items.child_index(1), Some(&second));
        assert_eq!(items.child_index(2), None);
        assert_eq!(items.child_field("name"), None);
        assert_eq!(items.find_path(&path), None);
        assert_eq!(items.find_path(&[PathSegment::Index(usize::MAX)]), None);
        assert_eq!(Ftv1Trace::default().find_path(&[]), None);

        assert_eq!(name.duration_ns(), 15);
        // An unfinished node has no end time yet.
        assert_eq!(node(field("open"), 30, 0, vec![]).duration_ns(), 0);
    }
}
