//! Runtime GraphQL value representation and JSON serialization helpers (decoding lives in [`crate::json`]).

use std::any::Any;
use std::cell::RefCell;
use std::fmt;
use std::sync::Arc;

use artemis_parser as ast;

use crate::map::OrderedMap;

/// A single field value read from a [`TypedObject`] by GraphQL field name.
///
/// Scalar leaves borrow directly from the struct (`Str`, `SharedStr`, `Enum`,
/// `Int`, `Float`, `Boolean`, `Null`) with zero intermediate allocations.
#[derive(Debug)]
pub enum ObjectField<'a> {
    /// GraphQL `null`.
    Null,
    /// GraphQL `Boolean`.
    Boolean(bool),
    /// GraphQL `Int` (or 64-bit integer scalar).
    Int(i64),
    /// GraphQL `Float`.
    Float(f64),
    /// Borrowed GraphQL `String` / `ID` / string scalar.
    Str(&'a str),
    /// Borrowed reference-counted GraphQL `String` / `ID` / string scalar.
    ///
    /// Borrows without bumping the reference count when read as `&str`, and
    /// clones the [`Arc`] in O(1) (with zero string allocation) when converted
    /// to an owned [`Value::SharedStr`] via [`ObjectField::into_value`].
    SharedStr(&'a Arc<str>),
    /// Borrowed GraphQL `Enum` value name.
    Enum(&'a str),
    /// Borrowed nested [`Value`].
    Value(&'a Value),
    /// Materialized owned [`Value`] (for lists, nested objects, etc.).
    Owned(Value),
}

impl ObjectField<'_> {
    /// Convert this field into an owned [`Value`].
    #[inline]
    pub fn into_value(self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Boolean(b) => Value::Boolean(b),
            Self::Int(i) => Value::Int(i),
            Self::Float(f) => Value::Float(f),
            Self::Str(s) => Value::String(s.to_owned()),
            Self::SharedStr(s) => Value::SharedStr(Arc::clone(s)),
            Self::Enum(e) => Value::Enum(e.to_owned()),
            Self::Value(v) => v.clone(),
            Self::Owned(v) => v,
        }
    }
}

/// A typed Rust object carried directly inside [`Value::Typed`].
///
/// Carrying the domain struct directly in an `Arc<dyn TypedObject>` lets the
/// executor resolve default GraphQL fields without allocating an intermediate
/// `OrderedMap<String, Value>`, lets child resolvers borrow `&T` or `Arc<T>`
/// in O(1) via downcasting, and guarantees `#[graphql(skip)]` fields never
/// reach a response.
pub trait TypedObject: Any + Send + Sync {
    /// Concrete GraphQL object type name (used for `__typename`, federation
    /// `_entities`, and default abstract type resolution).
    ///
    /// Implementations may return a `&'static str` literal (remaining
    /// source-compatible via return-type lifetime subtyping) or borrow from
    /// an owned field such as `String`.
    fn type_name(&self) -> &str;

    /// Read a visible GraphQL field by name, returning `None` if this object
    /// has no visible field of that name.
    fn field(&self, name: &str) -> Option<ObjectField<'_>>;

    /// Move a visible GraphQL field out of `self` when the executor owns the
    /// sole `Arc` reference (`Arc::get_mut`), avoiding cloning `String` /
    /// `Vec` / `Value` fields into the response map.
    ///
    /// Defaults to calling [`TypedObject::field`] and converting to an owned
    /// [`Value`].
    #[inline]
    fn take_field(&mut self, name: &str) -> Option<Value> {
        self.field(name).map(ObjectField::into_value)
    }

    /// Materialize every visible GraphQL field into an [`OrderedMap`] (used
    /// for fallback JSON rendering, `PartialEq`, and `Debug`).
    fn to_value_object(&self) -> OrderedMap<String, Value>;

    /// Clone `self` into a fresh `Arc<dyn TypedObject>` when the concrete type
    /// implements `Clone`, preserving typed identity and internal fields on
    /// nested objects. Defaults to `None`.
    #[inline]
    fn clone_arc(&self) -> Option<Arc<dyn TypedObject>> {
        None
    }

    /// Upcast to `&dyn Any` for O(1) concrete-type downcasting (`&T`).
    fn as_any(&self) -> &(dyn Any + Send + Sync);

    /// Upcast `Arc<Self>` to `Arc<dyn Any + Send + Sync>` for O(1) `Arc<T>`
    /// downcasting without cloning `T`.
    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;
}

impl fmt::Debug for dyn TypedObject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple(self.type_name())
            .field(&self.to_value_object())
            .finish()
    }
}

/// A dynamically typed GraphQL runtime value (used for inputs, variables,
/// resolver return values, and execution responses).
#[derive(Debug, Clone)]
pub enum Value {
    /// GraphQL `null`.
    Null,
    /// GraphQL `Boolean`.
    Boolean(bool),
    /// GraphQL integer (built-in `Int` validates 32-bit signed range; `i64` also
    /// accommodates 64-bit custom scalar integers).
    Int(i64),
    /// GraphQL `Float` (finite IEEE-754 double).
    Float(f64),
    /// GraphQL `String` (also used for coerced `ID` and custom scalar strings).
    String(String),
    /// Reference-counted GraphQL `String` (also accepted for coerced `ID` and
    /// custom scalar strings).
    ///
    /// Treated identically to [`Value::String`] for equality, JSON
    /// serialization, display, coercion, and string accessors, while allowing
    /// custom resolvers and cached objects to share immutable string leaves
    /// via an O(1) [`Arc`] clone instead of allocating a fresh [`String`].
    SharedStr(Arc<str>),
    /// GraphQL enum value name.
    Enum(String),
    /// GraphQL list value.
    List(Vec<Value>),
    /// GraphQL object / input object / response map preserving field insertion order.
    Object(OrderedMap<String, Value>),
    /// Typed Rust object carried directly without intermediate map/key allocations.
    Typed(Arc<dyn TypedObject>),
}

const _: () = assert!(
    std::mem::size_of::<Arc<dyn TypedObject>>() <= std::mem::size_of::<OrderedMap<String, Value>>()
);
const _: () =
    assert!(std::mem::size_of::<Arc<str>>() <= std::mem::size_of::<OrderedMap<String, Value>>());
const _: () =
    assert!(std::mem::size_of::<Value>() == std::mem::size_of::<OrderedMap<String, Value>>());

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Boolean(a), Self::Boolean(b)) => a == b,
            (Self::Int(a), Self::Int(b)) => a == b,
            (Self::Float(a), Self::Float(b)) => a == b,
            (Self::String(a), Self::String(b)) | (Self::Enum(a), Self::Enum(b)) => a == b,
            (Self::SharedStr(a), Self::SharedStr(b)) => Arc::ptr_eq(a, b) || a == b,
            (Self::String(a), Self::SharedStr(b)) => a.as_str() == b.as_ref(),
            (Self::SharedStr(a), Self::String(b)) => a.as_ref() == b.as_str(),
            (Self::List(a), Self::List(b)) => a == b,
            (Self::Object(a), Self::Object(b)) => a == b,
            (Self::Typed(a), Self::Typed(b)) => {
                Arc::ptr_eq(a, b) || a.to_value_object() == b.to_value_object()
            }
            (Self::Typed(a), Self::Object(b)) | (Self::Object(b), Self::Typed(a)) => {
                a.to_value_object() == *b
            }
            _ => false,
        }
    }
}

impl Value {
    /// Construct a [`Value::SharedStr`] from an `Arc<str>` (or any value
    /// convertible into `Arc<str>`, such as `&str` or `String`).
    #[inline]
    pub fn shared_str(s: impl Into<Arc<str>>) -> Self {
        Self::SharedStr(s.into())
    }

    /// Construct an empty [`Value::Object`].
    pub const fn empty_object() -> Self {
        Self::Object(OrderedMap::new())
    }

    /// Construct a [`Value::Object`] from an iterator of `(key, value)` pairs.
    pub fn object<K: Into<String>>(iter: impl IntoIterator<Item = (K, Self)>) -> Self {
        let iter = iter.into_iter();
        let (lower, upper) = iter.size_hint();
        if upper == Some(lower) && lower > 0 && lower <= crate::map::INDEX_THRESHOLD {
            let data: Arc<[(String, Self)]> = iter.map(|(k, v)| (k.into(), v)).collect();
            return Self::Object(OrderedMap::from_shared_entries_dedup(data));
        }
        Self::Object(iter.map(|(k, v)| (k.into(), v)).collect())
    }

    /// Construct a [`Value::Object`] from an array of `(key, value)` pairs
    /// whose keys are distinct (for example, struct fields in an `IntoValue`
    /// implementation).
    ///
    /// Preallocates the underlying map once, skips per-field duplicate-key
    /// scans, and delegates to a single non-generic helper rather than
    /// monomorphizing `OrderedMap::from_iter` for every arity `N`.
    ///
    /// In debug builds, asserts that all keys are distinct.
    ///
    /// ```
    /// use artemis_core::Value;
    ///
    /// let obj = Value::object_unique([
    ///     ("id", Value::from("p1")),
    ///     ("price", Value::Int(42)),
    /// ]);
    /// assert_eq!(obj.as_object().unwrap().get("price"), Some(&Value::Int(42)));
    /// ```
    #[inline]
    pub fn object_unique<const N: usize>(mut pairs: [(&str, Self); N]) -> Self {
        Self::object_unique_slice(&mut pairs)
    }

    fn object_unique_slice(pairs: &mut [(&str, Self)]) -> Self {
        if pairs.is_empty() {
            return Self::Object(OrderedMap::new());
        }
        if pairs.len() <= crate::map::INDEX_THRESHOLD {
            #[cfg(debug_assertions)]
            for i in 1..pairs.len() {
                for j in 0..i {
                    debug_assert_ne!(
                        pairs[i].0, pairs[j].0,
                        "duplicate key {:?} passed to Value::object_unique",
                        pairs[i].0
                    );
                }
            }
            let data: Arc<[(String, Self)]> = pairs
                .iter_mut()
                .map(|(key, value)| ((*key).to_owned(), std::mem::replace(value, Self::Null)))
                .collect();
            return Self::Object(OrderedMap::from_shared_unique(data));
        }
        let mut entries = Vec::with_capacity(pairs.len());
        for (key, value) in pairs.iter_mut() {
            debug_assert!(
                !entries.iter().any(|(k, _): &(String, Self)| k == key),
                "duplicate key {key:?} passed to Value::object_unique"
            );
            entries.push(((*key).to_owned(), std::mem::replace(value, Self::Null)));
        }
        Self::Object(OrderedMap::from_unique_entries(entries))
    }

    /// Return `true` if this value is [`Value::Null`].
    #[inline]
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Return the boolean value if [`Value::Boolean`].
    #[inline]
    pub const fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Boolean(b) => Some(*b),
            _ => None,
        }
    }

    /// Return the integer value if [`Value::Int`].
    #[inline]
    pub const fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(i) => Some(*i),
            _ => None,
        }
    }

    /// Return the 32-bit integer value if [`Value::Int`] and within `i32` bounds.
    #[inline]
    pub fn as_i32(&self) -> Option<i32> {
        match self {
            Self::Int(i) => i32::try_from(*i).ok(),
            _ => None,
        }
    }

    /// Return a float value if [`Value::Float`] or [`Value::Int`].
    #[inline]
    #[allow(clippy::cast_precision_loss)]
    pub const fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Float(f) => Some(*f),
            Self::Int(i) => Some(*i as f64),
            _ => None,
        }
    }

    /// Return the string slice if [`Value::String`], [`Value::SharedStr`], or [`Value::Enum`].
    #[inline]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) | Self::Enum(s) => Some(s),
            Self::SharedStr(s) => Some(s),
            _ => None,
        }
    }

    /// Consume this value and return its string if [`Value::String`],
    /// [`Value::SharedStr`], or [`Value::Enum`].
    ///
    /// Moves the buffer without allocating for [`Value::String`] and
    /// [`Value::Enum`]; allocates a `String` copy for [`Value::SharedStr`].
    #[inline]
    pub fn into_string(self) -> Option<String> {
        match self {
            Self::String(s) | Self::Enum(s) => Some(s),
            Self::SharedStr(s) => Some((*s).to_owned()),
            _ => None,
        }
    }

    /// Return the slice of list elements if [`Value::List`].
    #[inline]
    pub fn as_list(&self) -> Option<&[Self]> {
        match self {
            Self::List(list) => Some(list),
            _ => None,
        }
    }

    /// Return the underlying [`OrderedMap`] if [`Value::Object`].
    #[inline]
    pub const fn as_object(&self) -> Option<&OrderedMap<String, Self>> {
        match self {
            Self::Object(map) => Some(map),
            _ => None,
        }
    }

    /// Return the underlying [`TypedObject`] if [`Value::Typed`].
    #[inline]
    pub const fn as_typed(&self) -> Option<&Arc<dyn TypedObject>> {
        match self {
            Self::Typed(obj) => Some(obj),
            _ => None,
        }
    }

    /// Downcast a [`Value::Typed`] to `&T` in O(1) without allocating.
    #[inline]
    pub fn downcast_ref<T: Send + Sync + 'static>(&self) -> Option<&T> {
        match self {
            Self::Typed(obj) => obj.as_any().downcast_ref::<T>(),
            _ => None,
        }
    }

    /// Downcast a [`Value::Typed`] to a cloned `Arc<T>` in O(1) without
    /// cloning `T`.
    #[inline]
    pub fn downcast_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        match self {
            Self::Typed(obj) if obj.as_any().is::<T>() => {
                Arc::clone(obj).into_any_arc().downcast::<T>().ok()
            }
            _ => None,
        }
    }

    /// Read a visible object field by name from either [`Value::Object`] or
    /// [`Value::Typed`].
    #[inline]
    pub fn field(&self, name: &str) -> Option<ObjectField<'_>> {
        match self {
            Self::Object(map) => map.get_str(name).map(ObjectField::Value),
            Self::Typed(obj) => obj.field(name),
            _ => None,
        }
    }

    /// Convert a constant AST [`ast::Value`] into a runtime [`Value`].
    ///
    /// Returns `None` if the AST value contains a variable reference or an
    /// out-of-range numeric literal.
    pub fn from_const_ast(ast_val: &ast::Value) -> Option<Self> {
        match &ast_val.kind {
            ast::ValueKind::Variable(_) => None,
            ast::ValueKind::Null => Some(Self::Null),
            ast::ValueKind::Boolean(b) => Some(Self::Boolean(*b)),
            ast::ValueKind::Int(s) => s.parse::<i64>().ok().map(Self::Int),
            ast::ValueKind::Float(s) => s
                .parse::<f64>()
                .ok()
                .filter(|f| f.is_finite())
                .map(Self::Float),
            ast::ValueKind::String(s) => Some(Self::String(s.value.as_str().to_owned())),
            ast::ValueKind::Enum(name) => Some(Self::Enum(name.as_str().to_owned())),
            ast::ValueKind::List(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(Self::from_const_ast(item)?);
                }
                Some(Self::List(out))
            }
            ast::ValueKind::Object(fields) => {
                let mut map = OrderedMap::with_capacity(fields.len());
                for field in fields {
                    map.insert(
                        field.name.as_str().to_owned(),
                        Self::from_const_ast(&field.value)?,
                    );
                }
                Some(Self::Object(map))
            }
        }
    }

    /// Render this value as compact JSON text.
    pub fn to_json_string(&self) -> String {
        let mut out = String::with_capacity(self.estimate_json_size());
        self.write_json(&mut out);
        out
    }

    /// Estimate the serialized compact JSON byte length so callers can
    /// preallocate the output buffer in a single allocation.
    pub(crate) fn estimate_json_size(&self) -> usize {
        match self {
            Self::Null | Self::Boolean(true) => 4,
            Self::Boolean(false) => 5,
            Self::Int(_) => 8,
            Self::Float(_) => 12,
            Self::String(s) | Self::Enum(s) => s.len() + 2,
            Self::SharedStr(s) => s.len() + 2,
            Self::List(items) => {
                if items.is_empty() {
                    2
                } else if items.len() <= 4 {
                    let mut total = 2 + items.len() - 1;
                    for item in items {
                        total += item.estimate_json_size();
                    }
                    total
                } else {
                    let first = items[0].estimate_json_size();
                    let last = items[items.len() - 1].estimate_json_size();
                    let per_item = first.max(last);
                    2 + items.len() - 1 + per_item.saturating_mul(items.len())
                }
            }
            Self::Object(map) => {
                let mut total = 2 + map.len().saturating_sub(1);
                for (k, v) in map {
                    total += k.len() + 3 + v.estimate_json_size();
                }
                total
            }
            Self::Typed(_) => 128,
        }
    }

    /// Append this value as compact JSON into `out`.
    pub fn write_json(&self, out: &mut String) {
        with_json_sink(out, |sink| sink.write_value(self));
    }

    /// Emit this value as compact UTF-8 JSON chunks passed to `write`, for
    /// transports writing directly into byte buffers (such as `BytesMut`)
    /// without an intermediate `String`.
    ///
    /// ```
    /// use artemis_core::Value;
    ///
    /// let value = Value::object([("a", Value::Int(1)), ("b", Value::from("hi\n"))]);
    /// let mut bytes = Vec::new();
    /// value.write_json_bytes(|chunk| bytes.extend_from_slice(chunk));
    /// assert_eq!(bytes, br#"{"a":1,"b":"hi\n"}"#);
    /// ```
    pub fn write_json_bytes(&self, write: impl FnMut(&[u8])) {
        with_json_sink(FnOut(write), |sink| sink.write_value(self));
    }
}

impl From<bool> for Value {
    fn from(b: bool) -> Self {
        Self::Boolean(b)
    }
}

impl From<i32> for Value {
    fn from(i: i32) -> Self {
        Self::Int(i64::from(i))
    }
}

impl From<i64> for Value {
    fn from(i: i64) -> Self {
        Self::Int(i)
    }
}

impl From<f64> for Value {
    fn from(f: f64) -> Self {
        Self::Float(f)
    }
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Self::String(s)
    }
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Self::String(s.to_owned())
    }
}

impl From<Arc<str>> for Value {
    #[inline]
    fn from(s: Arc<str>) -> Self {
        Self::SharedStr(s)
    }
}

impl<T: Into<Self>> From<Option<T>> for Value {
    fn from(opt: Option<T>) -> Self {
        match opt {
            Some(v) => v.into(),
            None => Self::Null,
        }
    }
}

impl<T: Into<Self>> From<Vec<T>> for Value {
    fn from(items: Vec<T>) -> Self {
        Self::List(items.into_iter().map(Into::into).collect())
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_json_string())
    }
}

/// Two-digit ASCII decimal lookup table (`"00"`, `"01"`, ..., `"99"`).
const DEC_DIGITS_LUT: &[u8; 200] = b"\
    0001020304050607080910111213141516171819\
    2021222324252627282930313233343536373839\
    4041424344454647484950515253545556575859\
    6061626364656667686970717273747576777879\
    8081828384858687888990919293949596979899";

/// Lookup table classifying bytes that require JSON escaping:
/// `0` = verbatim safe, `1` = `\u00XX`, otherwise the ASCII escape suffix (`b'"'`, `b'\\'`, `b'n'`, etc.).
const JSON_ESCAPE: [u8; 256] = {
    let mut t = [0u8; 256];
    let mut i = 0usize;
    while i < 0x20 {
        t[i] = 1;
        i += 1;
    }
    t[b'"' as usize] = b'"';
    t[b'\\' as usize] = b'\\';
    t[0x08] = b'b';
    t[0x0C] = b'f';
    t[b'\n' as usize] = b'n';
    t[b'\r' as usize] = b'r';
    t[b'\t' as usize] = b't';
    t
};

const JSON_STAGE_CAP: usize = 2048;

/// Bytes checked one at a time after each escape before
/// [`JsonSink::write_json_string_escaped`] switches to [`scan_unescaped_prefix`].
const ESCAPE_PROBE_LEN: usize = 8;

/// Bitmask of lanes in an 8-byte word containing any byte `< 0x20`, `"` (`0x22`), or `\` (`0x5C`).
///
/// The mask is nonzero iff some lane matches, in any byte order. Only its
/// lowest set bit locates a match exactly: the subtraction borrows into higher
/// lanes, which may then be flagged falsely (e.g. the `#` in `"#`). To find the
/// first match in memory order, load the word with `from_le_bytes` and use
/// `trailing_zeros`.
#[inline]
const fn chunk_escape_mask(w: u64) -> u64 {
    const LO: u64 = 0x0101_0101_0101_0101;
    const HI: u64 = 0x8080_8080_8080_8080;
    let has_ctrl = w.wrapping_sub(LO * 0x20) & !w & HI;
    let q = w ^ (LO * (b'"' as u64));
    let has_quote = q.wrapping_sub(LO) & !q & HI;
    let bs = w ^ (LO * (b'\\' as u64));
    let has_bs = bs.wrapping_sub(LO) & !bs & HI;
    has_ctrl | has_quote | has_bs
}

/// Check whether an 8-byte native-endian word contains any byte `< 0x20`, `"` (`0x22`), or `\` (`0x5C`).
#[inline]
const fn chunk_needs_json_escape(w: u64) -> bool {
    chunk_escape_mask(w) != 0
}

/// Bitmask of lanes in a 4-byte native-endian word containing any byte `< 0x20`, `"` (`0x22`), or `\` (`0x5C`).
#[inline]
const fn chunk4_escape_mask(w: u32) -> u32 {
    const LO: u32 = 0x0101_0101;
    const HI: u32 = 0x8080_8080;
    let has_ctrl = w.wrapping_sub(LO * 0x20) & !w & HI;
    let q = w ^ (LO * (b'"' as u32));
    let has_quote = q.wrapping_sub(LO) & !q & HI;
    let bs = w ^ (LO * (b'\\' as u32));
    let has_bs = bs.wrapping_sub(LO) & !bs & HI;
    has_ctrl | has_quote | has_bs
}

/// Check whether a 4-byte native-endian word contains any byte `< 0x20`, `"` (`0x22`), or `\` (`0x5C`).
#[inline]
const fn chunk4_needs_json_escape(w: u32) -> bool {
    chunk4_escape_mask(w) != 0
}

/// Fast SWAR + branchless scan checking whether `bytes` contains any byte that
/// requires JSON escaping. Zero-loop fast paths cover all lengths `<= 16`.
#[allow(clippy::inline_always)]
#[inline(always)]
fn bytes_need_json_escape(bytes: &[u8]) -> bool {
    let len = bytes.len();
    if len <= 16 {
        if len >= 8 {
            let w0 = u64::from_ne_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            let s = len - 8;
            let w1 = u64::from_ne_bytes([
                bytes[s],
                bytes[s + 1],
                bytes[s + 2],
                bytes[s + 3],
                bytes[s + 4],
                bytes[s + 5],
                bytes[s + 6],
                bytes[s + 7],
            ]);
            return chunk_needs_json_escape(w0) || chunk_needs_json_escape(w1);
        }
        if len >= 4 {
            let w0 = u32::from_ne_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            let s = len - 4;
            let w1 = u32::from_ne_bytes([bytes[s], bytes[s + 1], bytes[s + 2], bytes[s + 3]]);
            return chunk4_needs_json_escape(w0) || chunk4_needs_json_escape(w1);
        }
        if len == 0 {
            return false;
        }
        return (JSON_ESCAPE[usize::from(bytes[0])]
            | JSON_ESCAPE[usize::from(bytes[len >> 1])]
            | JSON_ESCAPE[usize::from(bytes[len - 1])])
            != 0;
    }
    bytes_need_json_escape_long(bytes)
}

#[cfg(target_arch = "x86_64")]
#[allow(unsafe_code)]
mod avx2 {
    use std::arch::x86_64::{
        __m256i, _mm256_cmpeq_epi8, _mm256_loadu_si256, _mm256_min_epu8, _mm256_movemask_epi8,
        _mm256_or_si256, _mm256_set1_epi8,
    };

    /// Compute a 32-bit mask whose bit `i` is `1` iff `chunk[i]` requires JSON
    /// escaping (`< 0x20`, `b'"'`, or `b'\\'`).
    #[inline]
    #[target_feature(enable = "avx2")]
    fn escape_mask_chunk(chunk: &[u8; 32]) -> u32 {
        // SAFETY: `chunk` is a `&[u8; 32]`, so 32 readable bytes start at
        // `chunk.as_ptr()`, and `_mm256_loadu_si256` permits unaligned loads.
        let v: __m256i = unsafe { _mm256_loadu_si256(chunk.as_ptr().cast()) };
        let max_ctrl = _mm256_set1_epi8(0x1F);
        let quote = _mm256_set1_epi8(b'"'.cast_signed());
        let backslash = _mm256_set1_epi8(b'\\'.cast_signed());

        // Unsigned `v <= 0x1F` holds iff `min_epu8(v, 0x1F) == v`.
        let is_ctrl = _mm256_cmpeq_epi8(_mm256_min_epu8(v, max_ctrl), v);
        let is_quote = _mm256_cmpeq_epi8(v, quote);
        let is_bs = _mm256_cmpeq_epi8(v, backslash);
        let needs = _mm256_or_si256(is_ctrl, _mm256_or_si256(is_quote, is_bs));
        _mm256_movemask_epi8(needs).cast_unsigned()
    }

    /// Scan `bytes` (`len >= 32`) using 32-byte AVX2 vector loads, returning
    /// `true` if any byte requires JSON escaping (`< 0x20`, `b'"'`, or `b'\\'`).
    ///
    /// # Safety
    /// Caller must ensure the CPU supports AVX2 (or `target_feature = "avx2"`
    /// is enabled at compile time).
    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn bytes_need_json_escape_avx2(bytes: &[u8]) -> bool {
        debug_assert!(bytes.len() >= 32);
        let (chunks, remainder) = bytes.as_chunks::<32>();
        for chunk in chunks {
            if escape_mask_chunk(chunk) != 0 {
                return true;
            }
        }
        if remainder.is_empty() {
            return false;
        }
        match bytes.last_chunk::<32>() {
            Some(tail) => escape_mask_chunk(tail) != 0,
            None => super::bytes_need_json_escape_swar(bytes),
        }
    }

    /// Return the length of the leading prefix of `bytes` (`len >= 32`) that
    /// requires no JSON escaping using 32-byte AVX2 vector loads.
    ///
    /// # Safety
    /// Caller must ensure the CPU supports AVX2 (or `target_feature = "avx2"`
    /// is enabled at compile time).
    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn scan_unescaped_prefix_avx2(bytes: &[u8]) -> usize {
        debug_assert!(bytes.len() >= 32);
        let (chunks, remainder) = bytes.as_chunks::<32>();
        for (idx, chunk) in chunks.iter().enumerate() {
            let mask = escape_mask_chunk(chunk);
            if mask != 0 {
                return idx * 32 + (mask.trailing_zeros() as usize);
            }
        }
        if remainder.is_empty() {
            return bytes.len();
        }
        let Some(tail) = bytes.last_chunk::<32>() else {
            return super::scan_unescaped_prefix_swar(bytes);
        };
        let mask = escape_mask_chunk(tail);
        if mask != 0 {
            return (bytes.len() - 32) + (mask.trailing_zeros() as usize);
        }
        bytes.len()
    }

    #[inline]
    pub(super) fn bytes_need_json_escape(bytes: &[u8]) -> bool {
        debug_assert!(bytes.len() >= 32);
        #[cfg(target_feature = "avx2")]
        {
            // SAFETY: `avx2` is enabled at compile time.
            unsafe { bytes_need_json_escape_avx2(bytes) }
        }
        #[cfg(not(target_feature = "avx2"))]
        {
            if std::arch::is_x86_feature_detected!("avx2") {
                // SAFETY: AVX2 support was verified at runtime.
                unsafe { bytes_need_json_escape_avx2(bytes) }
            } else {
                super::bytes_need_json_escape_swar(bytes)
            }
        }
    }

    #[inline]
    pub(super) fn scan_unescaped_prefix(bytes: &[u8]) -> usize {
        debug_assert!(bytes.len() >= 32);
        #[cfg(target_feature = "avx2")]
        {
            // SAFETY: `avx2` is enabled at compile time.
            unsafe { scan_unescaped_prefix_avx2(bytes) }
        }
        #[cfg(not(target_feature = "avx2"))]
        {
            if std::arch::is_x86_feature_detected!("avx2") {
                // SAFETY: AVX2 support was verified at runtime.
                unsafe { scan_unescaped_prefix_avx2(bytes) }
            } else {
                super::scan_unescaped_prefix_swar(bytes)
            }
        }
    }

    #[cfg(test)]
    pub(super) fn test_kernels(bytes: &[u8]) -> Option<(bool, usize)> {
        if bytes.len() >= 32 && std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: AVX2 support was verified above.
            Some(unsafe {
                (
                    bytes_need_json_escape_avx2(bytes),
                    scan_unescaped_prefix_avx2(bytes),
                )
            })
        } else {
            None
        }
    }
}

#[cfg(all(
    target_arch = "aarch64",
    target_endian = "little",
    target_feature = "neon"
))]
#[allow(unsafe_code)]
mod neon {
    use std::arch::aarch64::{
        vceqq_u8, vcleq_u8, vdupq_n_u8, vget_lane_u64, vld1q_u8, vmaxvq_u8, vorrq_u8,
        vreinterpret_u64_u8, vreinterpretq_u16_u8, vshrn_n_u16,
    };

    #[inline]
    unsafe fn escape_mask_chunk(chunk: &[u8; 16]) -> u64 {
        // SAFETY: NEON is baseline on `aarch64` and `chunk` has 16 readable bytes.
        unsafe {
            let v = vld1q_u8(chunk.as_ptr());
            let max_ctrl = vdupq_n_u8(0x1F);
            let quote = vdupq_n_u8(b'"');
            let backslash = vdupq_n_u8(b'\\');
            let needs = vorrq_u8(
                vcleq_u8(v, max_ctrl),
                vorrq_u8(vceqq_u8(v, quote), vceqq_u8(v, backslash)),
            );
            if vmaxvq_u8(needs) == 0 {
                return 0;
            }
            let narrow = vshrn_n_u16(vreinterpretq_u16_u8(needs), 4);
            vget_lane_u64(vreinterpret_u64_u8(narrow), 0)
        }
    }

    #[inline]
    pub(super) fn bytes_need_json_escape(bytes: &[u8]) -> bool {
        debug_assert!(bytes.len() >= 16);
        let (chunks, remainder) = bytes.as_chunks::<16>();
        // SAFETY: NEON is mandatory on `aarch64`.
        unsafe {
            for chunk in chunks {
                if escape_mask_chunk(chunk) != 0 {
                    return true;
                }
            }
            if remainder.is_empty() {
                return false;
            }
            match bytes.last_chunk::<16>() {
                Some(tail) => escape_mask_chunk(tail) != 0,
                None => super::bytes_need_json_escape_swar(bytes),
            }
        }
    }

    #[inline]
    pub(super) fn scan_unescaped_prefix(bytes: &[u8]) -> usize {
        debug_assert!(bytes.len() >= 16);
        let (chunks, remainder) = bytes.as_chunks::<16>();
        // SAFETY: NEON is mandatory on `aarch64`.
        unsafe {
            for (idx, chunk) in chunks.iter().enumerate() {
                let mask = escape_mask_chunk(chunk);
                if mask != 0 {
                    return idx * 16 + (mask.trailing_zeros() as usize >> 2);
                }
            }
            if remainder.is_empty() {
                return bytes.len();
            }
            let Some(tail) = bytes.last_chunk::<16>() else {
                return super::scan_unescaped_prefix_swar(bytes);
            };
            let mask = escape_mask_chunk(tail);
            if mask != 0 {
                return (bytes.len() - 16) + (mask.trailing_zeros() as usize >> 2);
            }
            bytes.len()
        }
    }
}

#[inline]
fn bytes_need_json_escape_swar(bytes: &[u8]) -> bool {
    let len = bytes.len();
    debug_assert!(len >= 8);
    let mut i = 0usize;
    while i + 8 <= len {
        let word = u64::from_ne_bytes([
            bytes[i],
            bytes[i + 1],
            bytes[i + 2],
            bytes[i + 3],
            bytes[i + 4],
            bytes[i + 5],
            bytes[i + 6],
            bytes[i + 7],
        ]);
        if chunk_needs_json_escape(word) {
            return true;
        }
        i += 8;
    }
    if i < len {
        let s = len - 8;
        let tail = u64::from_ne_bytes([
            bytes[s],
            bytes[s + 1],
            bytes[s + 2],
            bytes[s + 3],
            bytes[s + 4],
            bytes[s + 5],
            bytes[s + 6],
            bytes[s + 7],
        ]);
        return chunk_needs_json_escape(tail);
    }
    false
}

#[cold]
#[inline(never)]
fn bytes_need_json_escape_long(bytes: &[u8]) -> bool {
    #[cfg(target_arch = "x86_64")]
    if bytes.len() >= 32 {
        return avx2::bytes_need_json_escape(bytes);
    }
    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    if bytes.len() >= 16 {
        return neon::bytes_need_json_escape(bytes);
    }
    bytes_need_json_escape_swar(bytes)
}

/// Return the length of the leading prefix of `bytes` requiring no JSON
/// escaping using portable 8-byte SWAR + byte tail scanning.
#[inline]
fn scan_unescaped_prefix_swar(bytes: &[u8]) -> usize {
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for (idx, &chunk) in chunks.iter().enumerate() {
        let mask = chunk_escape_mask(u64::from_le_bytes(chunk));
        if mask != 0 {
            return idx * 8 + ((mask.trailing_zeros() as usize) >> 3);
        }
    }
    let base = chunks.len() * 8;
    for (j, &b) in remainder.iter().enumerate() {
        if JSON_ESCAPE[usize::from(b)] != 0 {
            return base + j;
        }
    }
    bytes.len()
}

/// Return the length of the leading prefix of `bytes` requiring no JSON
/// escaping, dispatching to AVX2 on `x86_64` for inputs of at least 32 bytes.
#[inline]
fn scan_unescaped_prefix(bytes: &[u8]) -> usize {
    #[cfg(target_arch = "x86_64")]
    if bytes.len() >= 32 {
        return avx2::scan_unescaped_prefix(bytes);
    }
    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    if bytes.len() >= 16 {
        return neon::scan_unescaped_prefix(bytes);
    }
    scan_unescaped_prefix_swar(bytes)
}

/// Single-pass SWAR check + copy for `bytes` into `dst` (which must have the
/// exact same length). Returns `true` if `bytes` needed no JSON escaping and
/// was copied into `dst`; returns `false` if any byte requires escaping.
///
/// For short strings (`<= 16` bytes — nearly all GraphQL keys, IDs, enums, and
/// short strings), loads each 4- or 8-byte word once for both the escape check
/// and the copy, avoiding duplicate loads, duplicate length branches, and libc
/// `memcpy` calls.
#[allow(clippy::inline_always)]
#[inline(always)]
fn try_copy_unescaped(dst: &mut [u8], bytes: &[u8]) -> bool {
    let len = bytes.len();
    debug_assert_eq!(dst.len(), len);
    if len <= 16 {
        if let (Some(&b0), Some(&b1)) = (bytes.first_chunk::<8>(), bytes.last_chunk::<8>()) {
            if (chunk_escape_mask(u64::from_ne_bytes(b0))
                | chunk_escape_mask(u64::from_ne_bytes(b1)))
                != 0
            {
                return false;
            }
            if let Some(d0) = dst.first_chunk_mut::<8>() {
                *d0 = b0;
            }
            if let Some(d1) = dst.last_chunk_mut::<8>() {
                *d1 = b1;
            }
            return true;
        }
        if let (Some(&b0), Some(&b1)) = (bytes.first_chunk::<4>(), bytes.last_chunk::<4>()) {
            if (chunk4_escape_mask(u32::from_ne_bytes(b0))
                | chunk4_escape_mask(u32::from_ne_bytes(b1)))
                != 0
            {
                return false;
            }
            if let Some(d0) = dst.first_chunk_mut::<4>() {
                *d0 = b0;
            }
            if let Some(d1) = dst.last_chunk_mut::<4>() {
                *d1 = b1;
            }
            return true;
        }
        if len == 0 {
            return true;
        }
        let b0 = bytes[0];
        let bm = bytes[len >> 1];
        let bl = bytes[len - 1];
        if (JSON_ESCAPE[usize::from(b0)]
            | JSON_ESCAPE[usize::from(bm)]
            | JSON_ESCAPE[usize::from(bl)])
            != 0
        {
            return false;
        }
        dst[0] = b0;
        dst[len >> 1] = bm;
        dst[len - 1] = bl;
        return true;
    }
    if bytes_need_json_escape_long(bytes) {
        return false;
    }
    dst.copy_from_slice(bytes);
    true
}

thread_local! {
    /// Reusable per-thread 2 KiB staging buffer for [`JsonSink`], avoiding a
    /// 2 KiB stack `memset` on every response or value serialization.
    static JSON_STAGE: RefCell<[u8; JSON_STAGE_CAP]> = const { RefCell::new([0u8; JSON_STAGE_CAP]) };
}

/// Run `f` with a [`JsonSink`] backed by the current thread's reusable 2 KiB
/// staging buffer (falling back to a stack buffer on re-entrant calls),
/// flushing before returning.
#[inline]
pub(crate) fn with_json_sink<O: JsonOut>(out: O, f: impl FnOnce(&mut JsonSink<'_, O>)) {
    JSON_STAGE.with(|cell| {
        if let Ok(mut guard) = cell.try_borrow_mut() {
            let mut sink = JsonSink {
                out,
                stage: &mut guard,
                pos: 0,
            };
            f(&mut sink);
            sink.finish();
        } else {
            with_json_sink_reentrant(out, f);
        }
    });
}

#[cold]
#[inline(never)]
fn with_json_sink_reentrant<O: JsonOut>(out: O, f: impl FnOnce(&mut JsonSink<'_, O>)) {
    let mut stage = [0u8; JSON_STAGE_CAP];
    let mut sink = JsonSink {
        out,
        stage: &mut stage,
        pos: 0,
    };
    f(&mut sink);
    sink.finish();
}

/// Output target for [`JsonSink`]: either `&mut String` or a chunked UTF-8 byte
/// callback.
pub(crate) trait JsonOut: std::fmt::Write {
    fn write_stage(&mut self, bytes: &[u8]);
    fn write_long_str(&mut self, s: &str);
}

impl JsonOut for &mut String {
    #[inline]
    #[allow(unsafe_code)]
    fn write_stage(&mut self, bytes: &[u8]) {
        // SAFETY: `JsonSink` is crate-private and writes exclusively valid
        // UTF-8 `&str` slices and ASCII bytes into its staging buffer.
        debug_assert!(std::str::from_utf8(bytes).is_ok());
        unsafe {
            self.as_mut_vec().extend_from_slice(bytes);
        }
    }

    #[inline]
    fn write_long_str(&mut self, s: &str) {
        self.push_str(s);
    }
}

/// Adapts a `FnMut(&[u8])` callback to [`JsonOut`]. Every byte emitted by
/// [`JsonSink`] is valid UTF-8, so no re-validation is needed.
pub(crate) struct FnOut<F>(pub(crate) F);

impl<F: FnMut(&[u8])> std::fmt::Write for FnOut<F> {
    #[inline]
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        (self.0)(s.as_bytes());
        Ok(())
    }
}

impl<F: FnMut(&[u8])> JsonOut for FnOut<F> {
    #[inline]
    fn write_stage(&mut self, bytes: &[u8]) {
        (self.0)(bytes);
    }

    #[inline]
    fn write_long_str(&mut self, s: &str) {
        (self.0)(s.as_bytes());
    }
}

/// Safe buffered JSON writer flushing 2 KiB valid-UTF-8 chunks into an
/// output target, eliminating per-byte capacity checks and `memmove` calls.
pub(crate) struct JsonSink<'s, O> {
    out: O,
    stage: &'s mut [u8; JSON_STAGE_CAP],
    pos: usize,
}

impl<O: JsonOut> JsonSink<'_, O> {
    #[cold]
    #[inline(never)]
    fn flush(&mut self) {
        if self.pos > 0 {
            self.out.write_stage(&self.stage[..self.pos]);
            self.pos = 0;
        }
    }

    #[inline]
    pub(crate) fn finish(&mut self) {
        if self.pos > 0 {
            self.out.write_stage(&self.stage[..self.pos]);
            self.pos = 0;
        }
    }

    #[inline]
    pub(crate) fn push_ascii(&mut self, b: u8) {
        // `JsonOut for String` appends the stage without re-validating UTF-8.
        debug_assert!(b.is_ascii());
        if self.pos == JSON_STAGE_CAP {
            self.flush();
        }
        self.stage[self.pos] = b;
        self.pos += 1;
    }

    #[inline]
    pub(crate) fn push_str(&mut self, s: &str) {
        let bytes = s.as_bytes();
        let n = bytes.len();
        if self.pos + n <= JSON_STAGE_CAP {
            self.stage[self.pos..self.pos + n].copy_from_slice(bytes);
            self.pos += n;
        } else {
            self.push_str_slow(s);
        }
    }

    #[cold]
    #[inline(never)]
    fn push_str_slow(&mut self, s: &str) {
        self.flush();
        if s.len() <= JSON_STAGE_CAP / 2 {
            let bytes = s.as_bytes();
            self.stage[..bytes.len()].copy_from_slice(bytes);
            self.pos = bytes.len();
        } else {
            self.out.write_long_str(s);
        }
    }

    #[allow(clippy::inline_always)]
    #[inline(always)]
    pub(crate) fn write_json_string(&mut self, s: &str) {
        let bytes = s.as_bytes();
        let len = bytes.len();
        let total = len + 2;
        if self.pos + total <= JSON_STAGE_CAP {
            let dst = &mut self.stage[self.pos..self.pos + total];
            if try_copy_unescaped(&mut dst[1..=len], bytes) {
                dst[0] = b'"';
                dst[1 + len] = b'"';
                self.pos += total;
                return;
            }
            self.write_json_string_escaped(s);
            return;
        }
        self.write_json_string_slow(s);
    }

    #[cold]
    #[inline(never)]
    fn write_json_string_slow(&mut self, s: &str) {
        if bytes_need_json_escape(s.as_bytes()) {
            self.write_json_string_escaped(s);
        } else {
            self.push_ascii(b'"');
            self.push_str_slow(s);
            self.push_ascii(b'"');
        }
    }

    #[inline]
    pub(crate) fn write_json_key_colon(&mut self, key: &str) {
        let bytes = key.as_bytes();
        let len = bytes.len();
        let total = len + 3;
        if self.pos + total <= JSON_STAGE_CAP {
            let dst = &mut self.stage[self.pos..self.pos + total];
            if try_copy_unescaped(&mut dst[1..=len], bytes) {
                dst[0] = b'"';
                dst[1 + len] = b'"';
                dst[2 + len] = b':';
                self.pos += total;
                return;
            }
            self.write_json_string_escaped(key);
            self.push_ascii(b':');
            return;
        }
        self.write_json_key_colon_slow(key);
    }

    /// Write `,"key":` in a single capacity check and slice write for subsequent
    /// object fields.
    #[allow(clippy::inline_always)]
    #[inline(always)]
    fn write_json_comma_key_colon(&mut self, key: &str) {
        let bytes = key.as_bytes();
        let len = bytes.len();
        let total = len + 4;
        if self.pos + total <= JSON_STAGE_CAP {
            let dst = &mut self.stage[self.pos..self.pos + total];
            if try_copy_unescaped(&mut dst[2..2 + len], bytes) {
                dst[0] = b',';
                dst[1] = b'"';
                dst[2 + len] = b'"';
                dst[3 + len] = b':';
                self.pos += total;
                return;
            }
            self.push_ascii(b',');
            self.write_json_string_escaped(key);
            self.push_ascii(b':');
            return;
        }
        self.push_ascii(b',');
        self.write_json_key_colon_slow(key);
    }

    #[cold]
    #[inline(never)]
    fn write_json_key_colon_slow(&mut self, key: &str) {
        if bytes_need_json_escape(key.as_bytes()) {
            self.write_json_string_escaped(key);
            self.push_ascii(b':');
        } else {
            self.push_ascii(b'"');
            self.push_str_slow(key);
            self.push_str("\":");
        }
    }

    #[cold]
    #[inline(never)]
    fn write_json_string_escaped(&mut self, s: &str) {
        const HEX: &[u8; 16] = b"0123456789abcdef";

        self.push_ascii(b'"');
        let bytes = s.as_bytes();
        let mut pos = 0usize;
        while pos < bytes.len() {
            // Probe a few bytes with the table first: in escape-dense strings
            // (embedded JSON, runs of newlines) the next escape is usually
            // close, and a word/vector scan per escape costs more than it saves.
            let rest = &bytes[pos..];
            let (probe, tail) = rest.split_at(rest.len().min(ESCAPE_PROBE_LEN));
            let safe = probe
                .iter()
                .position(|&b| JSON_ESCAPE[usize::from(b)] != 0)
                .unwrap_or_else(|| probe.len() + scan_unescaped_prefix(tail));
            if safe > 0 {
                self.push_str(&s[pos..pos + safe]);
                pos += safe;
            }
            if pos == bytes.len() {
                break;
            }
            let b = bytes[pos];
            let esc = JSON_ESCAPE[usize::from(b)];
            debug_assert_ne!(esc, 0);
            if esc == 1 {
                if self.pos + 6 > JSON_STAGE_CAP {
                    self.flush();
                }
                let p = self.pos;
                self.stage[p] = b'\\';
                self.stage[p + 1] = b'u';
                self.stage[p + 2] = b'0';
                self.stage[p + 3] = b'0';
                self.stage[p + 4] = HEX[usize::from(b >> 4)];
                self.stage[p + 5] = HEX[usize::from(b & 0x0f)];
                self.pos = p + 6;
            } else {
                if self.pos + 2 > JSON_STAGE_CAP {
                    self.flush();
                }
                let p = self.pos;
                self.stage[p] = b'\\';
                self.stage[p + 1] = esc;
                self.pos = p + 2;
            }
            pos += 1;
        }
        self.push_ascii(b'"');
    }

    #[allow(clippy::cast_possible_truncation)]
    #[inline]
    pub(crate) fn write_u64(&mut self, mut v: u64) {
        if self.pos + 20 > JSON_STAGE_CAP {
            self.flush();
        }
        if v < 10 {
            self.stage[self.pos] = b'0' + (v as u8);
            self.pos += 1;
            return;
        }
        if v < 100 {
            let idx = (v as usize) * 2;
            self.stage[self.pos] = DEC_DIGITS_LUT[idx];
            self.stage[self.pos + 1] = DEC_DIGITS_LUT[idx + 1];
            self.pos += 2;
            return;
        }
        if v < 10_000 {
            let hi = (v / 100) as usize;
            let lo = (v % 100) as usize * 2;
            let p = self.pos;
            if hi < 10 {
                self.stage[p] = b'0' + (hi as u8);
                self.stage[p + 1] = DEC_DIGITS_LUT[lo];
                self.stage[p + 2] = DEC_DIGITS_LUT[lo + 1];
                self.pos = p + 3;
            } else {
                let hi2 = hi * 2;
                self.stage[p] = DEC_DIGITS_LUT[hi2];
                self.stage[p + 1] = DEC_DIGITS_LUT[hi2 + 1];
                self.stage[p + 2] = DEC_DIGITS_LUT[lo];
                self.stage[p + 3] = DEC_DIGITS_LUT[lo + 1];
                self.pos = p + 4;
            }
            return;
        }
        let mut buf = [0u8; 20];
        let mut pos = buf.len();
        while v >= 100 {
            let rem = ((v % 100) as usize) * 2;
            v /= 100;
            pos -= 2;
            buf[pos] = DEC_DIGITS_LUT[rem];
            buf[pos + 1] = DEC_DIGITS_LUT[rem + 1];
        }
        if v >= 10 {
            let rem = (v as usize) * 2;
            pos -= 2;
            buf[pos] = DEC_DIGITS_LUT[rem];
            buf[pos + 1] = DEC_DIGITS_LUT[rem + 1];
        } else {
            pos -= 1;
            buf[pos] = b'0' + (v as u8);
        }
        let n = buf.len() - pos;
        self.stage[self.pos..self.pos + n].copy_from_slice(&buf[pos..]);
        self.pos += n;
    }

    #[inline]
    pub(crate) fn write_i64(&mut self, n: i64) {
        if n < 0 {
            self.push_ascii(b'-');
        }
        self.write_u64(n.unsigned_abs());
    }

    #[inline]
    pub(crate) fn write_usize(&mut self, v: usize) {
        self.write_u64(v as u64);
    }

    #[inline]
    pub(crate) fn write_f64(&mut self, f: f64) {
        if !f.is_finite() {
            self.push_str("null");
            return;
        }
        if f == 0.0 {
            if f.is_sign_negative() {
                self.push_str("-0");
            } else {
                self.push_ascii(b'0');
            }
            return;
        }
        let abs = f.abs();
        if abs < 1e13 {
            let s10 = (abs * 10.0).round();
            if (s10 / 10.0).to_bits() == abs.to_bits() {
                #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                let scaled = s10 as u64;
                if scaled < 100 && !f.is_sign_negative() {
                    if self.pos + 3 > JSON_STAGE_CAP {
                        self.flush();
                    }
                    let p = self.pos;
                    #[allow(clippy::cast_possible_truncation)]
                    let whole = (scaled / 10) as u8;
                    #[allow(clippy::cast_possible_truncation)]
                    let frac = (scaled % 10) as u8;
                    self.stage[p] = b'0' + whole;
                    if frac != 0 {
                        self.stage[p + 1] = b'.';
                        self.stage[p + 2] = b'0' + frac;
                        self.pos = p + 3;
                    } else {
                        self.pos = p + 1;
                    }
                    return;
                }
                if f.is_sign_negative() {
                    self.push_ascii(b'-');
                }
                let whole = scaled / 10;
                #[allow(clippy::cast_possible_truncation)]
                let frac = (scaled % 10) as u8;
                self.write_u64(whole);
                if frac != 0 {
                    if self.pos + 2 > JSON_STAGE_CAP {
                        self.flush();
                    }
                    self.stage[self.pos] = b'.';
                    self.stage[self.pos + 1] = b'0' + frac;
                    self.pos += 2;
                }
                return;
            }
            let s100 = (abs * 100.0).round();
            if (s100 / 100.0).to_bits() == abs.to_bits() {
                #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                let scaled = s100 as u64;
                if !scaled.is_multiple_of(10) {
                    if f.is_sign_negative() {
                        self.push_ascii(b'-');
                    }
                    let whole = scaled / 100;
                    #[allow(clippy::cast_possible_truncation)]
                    let frac = (scaled % 100) as usize;
                    self.write_u64(whole);
                    if self.pos + 3 > JSON_STAGE_CAP {
                        self.flush();
                    }
                    let idx = frac * 2;
                    self.stage[self.pos] = b'.';
                    self.stage[self.pos + 1] = DEC_DIGITS_LUT[idx];
                    self.stage[self.pos + 2] = DEC_DIGITS_LUT[idx + 1];
                    self.pos += 3;
                    return;
                }
            }
        }
        self.write_f64_slow(f);
    }

    #[cold]
    #[inline(never)]
    fn write_f64_slow(&mut self, f: f64) {
        struct StackFmt {
            buf: [u8; 64],
            len: usize,
        }
        impl std::fmt::Write for StackFmt {
            fn write_str(&mut self, s: &str) -> std::fmt::Result {
                let bytes = s.as_bytes();
                if self.len + bytes.len() <= self.buf.len() {
                    self.buf[self.len..self.len + bytes.len()].copy_from_slice(bytes);
                    self.len += bytes.len();
                    Ok(())
                } else {
                    Err(std::fmt::Error)
                }
            }
        }
        use std::fmt::Write as _;
        let mut tmp = StackFmt {
            buf: [0u8; 64],
            len: 0,
        };
        if write!(tmp, "{f}").is_ok() {
            if self.pos + tmp.len > JSON_STAGE_CAP {
                self.flush();
            }
            self.stage[self.pos..self.pos + tmp.len].copy_from_slice(&tmp.buf[..tmp.len]);
            self.pos += tmp.len;
        } else {
            self.flush();
            let _ = write!(self.out, "{f}");
        }
    }

    /// Write a field value inside an object, handling scalar leaves inline to
    /// avoid a recursive `write_value` call for every leaf field.
    #[allow(clippy::inline_always)]
    #[inline(always)]
    fn write_field_value(&mut self, value: &Value) {
        match value {
            Value::String(s) | Value::Enum(s) => self.write_json_string(s),
            Value::SharedStr(s) => self.write_json_string(s),
            Value::Int(i) => self.write_i64(*i),
            Value::Float(f) => self.write_f64(*f),
            Value::Boolean(true) => self.push_str("true"),
            Value::Boolean(false) => self.push_str("false"),
            Value::Null => self.push_str("null"),
            _ => self.write_value(value),
        }
    }

    #[inline]
    fn write_object_map(&mut self, map: &OrderedMap<String, Value>) {
        self.push_ascii(b'{');
        match map.entries_view() {
            crate::map::MapEntriesView::Slice(slice) => {
                if let Some(((k0, v0), rest)) = slice.split_first() {
                    self.write_json_key_colon(k0);
                    self.write_field_value(v0);
                    for (k, v) in rest {
                        self.write_json_comma_key_colon(k);
                        self.write_field_value(v);
                    }
                }
            }
            crate::map::MapEntriesView::Projected { data, indices } => {
                if let Some((&i0, rest)) = indices.split_first() {
                    let (k0, v0) = &data[usize::from(i0)];
                    self.write_json_key_colon(k0);
                    self.write_field_value(v0);
                    for &idx in rest {
                        let (k, v) = &data[usize::from(idx)];
                        self.write_json_comma_key_colon(k);
                        self.write_field_value(v);
                    }
                }
            }
            crate::map::MapEntriesView::KeyedValues { keys, values } => {
                if let Some((k0, rest_keys)) = keys.split_first() {
                    self.write_json_key_colon(k0);
                    self.write_field_value(&values[0]);
                    for (k, v) in rest_keys.iter().zip(&values[1..]) {
                        self.write_json_comma_key_colon(k);
                        self.write_field_value(v);
                    }
                }
            }
        }
        self.push_ascii(b'}');
    }

    pub(crate) fn write_value(&mut self, value: &Value) {
        match value {
            Value::Null => self.push_str("null"),
            Value::Boolean(true) => self.push_str("true"),
            Value::Boolean(false) => self.push_str("false"),
            Value::Int(i) => self.write_i64(*i),
            Value::Float(f) => self.write_f64(*f),
            Value::String(s) | Value::Enum(s) => self.write_json_string(s),
            Value::SharedStr(s) => self.write_json_string(s),
            Value::List(items) => {
                self.push_ascii(b'[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        self.push_ascii(b',');
                    }
                    if let Value::Object(map) = item {
                        self.write_object_map(map);
                    } else {
                        self.write_field_value(item);
                    }
                }
                self.push_ascii(b']');
            }
            Value::Object(map) => self.write_object_map(map),
            Value::Typed(obj) => {
                let map = obj.to_value_object();
                self.write_object_map(&map);
            }
        }
    }
}

/// Write a JSON-escaped quoted string into `out`.
#[inline]
pub(crate) fn write_json_string(s: &str, out: &mut String) {
    with_json_sink(out, |sink| sink.write_json_string(s));
}

/// Format a runtime [`Value`] as a GraphQL literal string (used for introspection
/// `defaultValue` and diagnostic messages).
pub(crate) fn print_const_value(value: &Value) -> String {
    let mut out = String::new();
    write_const_value(value, &mut out);
    out
}

fn write_const_value(value: &Value, out: &mut String) {
    use std::fmt::Write as _;

    match value {
        Value::Null => out.push_str("null"),
        Value::Boolean(true) => out.push_str("true"),
        Value::Boolean(false) => out.push_str("false"),
        Value::Int(i) => {
            let _ = write!(out, "{i}");
        }
        Value::Float(f) => {
            let _ = write!(out, "{f}");
        }
        Value::String(s) => write_json_string(s, out),
        Value::SharedStr(s) => write_json_string(s, out),
        Value::Enum(e) => out.push_str(e),
        Value::List(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_const_value(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            out.push('{');
            for (i, (k, v)) in map.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                out.push_str(k);
                out.push_str(": ");
                write_const_value(v, out);
            }
            out.push('}');
        }
        Value::Typed(obj) => {
            let map = obj.to_value_object();
            out.push('{');
            for (i, (k, v)) in map.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                out.push_str(k);
                out.push_str(": ");
                write_const_value(v, out);
            }
            out.push('}');
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn swar_escape_matches_byte_table_on_every_byte_and_lane() {
        for byte in 0u8..=255 {
            let expected = byte < 0x20 || byte == b'"' || byte == b'\\';
            assert_eq!(JSON_ESCAPE[usize::from(byte)] != 0, expected);
            for len in [1usize, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 23, 24] {
                for lane in 0..len {
                    let mut buf = vec![b'a'; len];
                    buf[lane] = byte;
                    assert_eq!(
                        bytes_need_json_escape(&buf),
                        expected,
                        "byte 0x{byte:02x} at lane {lane} of len {len}"
                    );
                }
            }
        }
        assert!(!bytes_need_json_escape(b""));
    }

    #[test]
    fn json_escape_scan_exhaustive_lengths_bytes_and_positions() {
        let mut src = [b'a'; 128];
        let mut dst = [0u8; 128];

        // Length 0.
        assert!(!bytes_need_json_escape(&[]));
        assert!(try_copy_unescaped(&mut [], &[]));
        assert_eq!(scan_unescaped_prefix(&[]), 0);

        // Every length 1..=128, every byte 0x00..=0xFF, every position 0..len.
        for len in 1usize..=128 {
            src[..len].fill(b'a');
            for pos in 0..len {
                for byte in 0u8..=255 {
                    let expected = byte < 0x20 || byte == b'"' || byte == b'\\';
                    let expected_prefix = if expected { pos } else { len };
                    src[pos] = byte;
                    let slice = &src[..len];

                    assert_eq!(
                        bytes_need_json_escape(slice),
                        expected,
                        "bytes_need_json_escape failed: len={len} pos={pos} byte=0x{byte:02x}"
                    );

                    dst[pos] = byte ^ 0xFF;
                    let copied = try_copy_unescaped(&mut dst[..len], slice);
                    assert_eq!(
                        copied, !expected,
                        "try_copy_unescaped failed: len={len} pos={pos} byte=0x{byte:02x}"
                    );
                    if copied {
                        assert_eq!(
                            &dst[..len],
                            slice,
                            "try_copy_unescaped copy mismatch: len={len} pos={pos} byte=0x{byte:02x}"
                        );
                    }

                    assert_eq!(
                        scan_unescaped_prefix(slice),
                        expected_prefix,
                        "scan_unescaped_prefix failed: len={len} pos={pos} byte=0x{byte:02x}"
                    );

                    #[cfg(target_arch = "x86_64")]
                    if len >= 32
                        && let Some((avx2_needs, avx2_prefix)) = avx2::test_kernels(slice)
                    {
                        assert_eq!(
                            avx2_needs,
                            bytes_need_json_escape_swar(slice),
                            "AVX2 vs SWAR escape mismatch: len={len} pos={pos} byte=0x{byte:02x}"
                        );
                        assert_eq!(
                            avx2_prefix,
                            scan_unescaped_prefix_swar(slice),
                            "AVX2 vs SWAR prefix mismatch: len={len} pos={pos} byte=0x{byte:02x}"
                        );
                    }
                }
                src[pos] = b'a';
            }
        }
    }

    #[test]
    fn json_encode_long_strings_escape_positions_and_write_bytes() {
        fn expected_json_string(s: &str) -> String {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            let mut out = String::with_capacity(s.len() + 16);
            out.push('"');
            for b in s.bytes() {
                match b {
                    b'"' => out.push_str("\\\""),
                    b'\\' => out.push_str("\\\\"),
                    0x08 => out.push_str("\\b"),
                    0x0C => out.push_str("\\f"),
                    b'\n' => out.push_str("\\n"),
                    b'\r' => out.push_str("\\r"),
                    b'\t' => out.push_str("\\t"),
                    0x00..=0x1F => {
                        out.push_str("\\u00");
                        out.push(char::from(HEX[usize::from(b >> 4)]));
                        out.push(char::from(HEX[usize::from(b & 0x0F)]));
                    }
                    _ => out.push(char::from(b)),
                }
            }
            out.push('"');
            out
        }

        let escape_bytes = [0x00u8, 0x08, b'\t', b'\n', 0x0C, b'\r', 0x1F, b'"', b'\\'];

        for len in (32usize..=256).chain([JSON_STAGE_CAP - 1, JSON_STAGE_CAP, JSON_STAGE_CAP + 37])
        {
            // Plain long string (no escapes).
            let plain = "x".repeat(len);
            let plain_val = Value::String(plain.clone());
            let plain_expected = format!("\"{plain}\"");
            assert_eq!(plain_val.to_json_string(), plain_expected);
            let mut plain_bytes = Vec::new();
            plain_val.write_json_bytes(|chunk| plain_bytes.extend_from_slice(chunk));
            assert_eq!(plain_bytes, plain_expected.as_bytes());

            // Escapes at boundary positions.
            let positions = [0, 15, 16, 31, 32, 33, 63, 64, len - 1];
            for pos in positions {
                if pos >= len {
                    continue;
                }
                for &esc in &escape_bytes {
                    let mut buf = vec![b'x'; len];
                    buf[pos] = esc;
                    let s = String::from_utf8(buf).unwrap();
                    let val = Value::String(s.clone());
                    let expected = expected_json_string(&s);

                    let encoded = val.to_json_string();
                    assert_eq!(
                        encoded, expected,
                        "to_json_string mismatch: len={len} pos={pos} esc=0x{esc:02x}"
                    );

                    let mut bytes = Vec::new();
                    val.write_json_bytes(|chunk| bytes.extend_from_slice(chunk));
                    assert_eq!(
                        bytes,
                        expected.as_bytes(),
                        "write_json_bytes mismatch: len={len} pos={pos} esc=0x{esc:02x}"
                    );

                    assert_eq!(
                        Value::from_json(&encoded).unwrap(),
                        val,
                        "round-trip mismatch: len={len} pos={pos} esc=0x{esc:02x}"
                    );
                }
            }

            // Multiple escapes spanning 32-byte chunk boundaries in one string.
            if len >= 66 {
                let mut buf = vec![b'x'; len];
                buf[0] = b'"';
                buf[31] = b'\\';
                buf[32] = b'\n';
                buf[63] = 0x00;
                buf[64] = 0x1F;
                buf[len - 1] = b'\t';
                let s = String::from_utf8(buf).unwrap();
                let val = Value::String(s.clone());
                let expected = expected_json_string(&s);
                let encoded = val.to_json_string();
                assert_eq!(encoded, expected, "multi-escape mismatch: len={len}");
                let mut bytes = Vec::new();
                val.write_json_bytes(|chunk| bytes.extend_from_slice(chunk));
                assert_eq!(bytes, expected.as_bytes());
                assert_eq!(Value::from_json(&encoded).unwrap(), val);
            }
        }
    }

    #[test]
    fn json_encode_every_gap_between_escapes() {
        // Every distance between consecutive escapes, covering the handoff from
        // the table probe to the word/vector scan and its overlapping tail.
        // Multibyte filler checks that splits stay on `char` boundaries.
        for filler in ['x', '#', '\u{7f}', 'é', '€', '😀'] {
            for gap in 0usize..=80 {
                let run = filler.to_string().repeat(gap);
                let s = format!("{run}\"{run}\n{run}\u{1}{run}");
                let expected = format!("\"{run}\\\"{run}\\n{run}\\u0001{run}\"");
                assert_eq!(
                    Value::String(s).to_json_string(),
                    expected,
                    "filler={filler:?} gap={gap}"
                );
            }
        }
    }

    #[test]
    fn json_sink_escapes_control_chars_unicode_long_strings_and_int_bounds() {
        let long_plain = "x".repeat(4096);
        let val = Value::object([
            ("plain", Value::String("hello world 🌍".to_owned())),
            (
                "escaped",
                Value::String("a\"b\\c\n\r\t\x08\x0c\x00\x1f".to_owned()),
            ),
            ("long", Value::String(long_plain.clone())),
            (
                "ints",
                Value::List(vec![
                    Value::Int(0),
                    Value::Int(9),
                    Value::Int(10),
                    Value::Int(99),
                    Value::Int(100),
                    Value::Int(-1),
                    Value::Int(-99),
                    Value::Int(i64::MIN),
                    Value::Int(i64::MAX),
                ]),
            ),
        ]);
        let rendered = val.to_json_string();
        let expected = format!(
            "{{\"plain\":\"hello world 🌍\",\"escaped\":\"a\\\"b\\\\c\\n\\r\\t\\b\\f\\u0000\\u001f\",\"long\":\"{long_plain}\",\"ints\":[0,9,10,99,100,-1,-99,{},{}]}}",
            i64::MIN,
            i64::MAX
        );
        assert_eq!(rendered, expected);
    }

    #[test]
    fn object_unique_matches_object_in_linear_and_hashed_modes() {
        let small_unique = Value::object_unique([
            ("id", Value::from("p1")),
            ("name", Value::from("Widget")),
            ("price", Value::Int(10)),
        ]);
        let small = Value::object([
            ("id", Value::from("p1")),
            ("name", Value::from("Widget")),
            ("price", Value::Int(10)),
        ]);
        assert_eq!(small_unique, small);

        // > 12 fields exercises OrderedMap's hashed index mode.
        let large_unique = Value::object_unique([
            ("f0", Value::Int(0)),
            ("f1", Value::Int(1)),
            ("f2", Value::Int(2)),
            ("f3", Value::Int(3)),
            ("f4", Value::Int(4)),
            ("f5", Value::Int(5)),
            ("f6", Value::Int(6)),
            ("f7", Value::Int(7)),
            ("f8", Value::Int(8)),
            ("f9", Value::Int(9)),
            ("f10", Value::Int(10)),
            ("f11", Value::Int(11)),
            ("f12", Value::Int(12)),
            ("f13", Value::Int(13)),
        ]);
        let map = large_unique.as_object().unwrap();
        assert_eq!(map.len(), 14);
        for i in 0..14_i64 {
            assert_eq!(map.get(&format!("f{i}")), Some(&Value::Int(i)));
        }
    }

    #[test]
    fn write_json_bytes_matches_to_json_string() {
        let long = "x".repeat(JSON_STAGE_CAP + 37);
        let value = Value::object([
            ("null", Value::Null),
            ("t", Value::Boolean(true)),
            ("f", Value::Boolean(false)),
            ("i", Value::Int(-42)),
            ("fl", Value::Float(12.5)),
            ("nan", Value::Float(f64::NAN)),
            ("s", Value::from("line1\nline2\r\"\\")),
            ("long", Value::from(long)),
            ("list", Value::List(vec![Value::Int(1), Value::Int(2)])),
        ]);
        let mut bytes = Vec::new();
        value.write_json_bytes(|chunk| bytes.extend_from_slice(chunk));
        assert_eq!(bytes, value.to_json_string().as_bytes());

        let mut ext = crate::OrderedMap::new();
        ext.insert("trace".to_owned(), Value::from("ok"));
        let response = crate::ExecutionResponse {
            data: Some(value),
            errors: vec![crate::GraphQLError::new("boom\nhere")],
            extensions: ext,
            incremental: None,
            headers: crate::ResponseHeaders::new(),
        };
        let mut resp_bytes = Vec::new();
        response.write_json_bytes(|chunk| resp_bytes.extend_from_slice(chunk));
        assert_eq!(resp_bytes, response.to_json_string().as_bytes());
        assert!(!resp_bytes.contains(&b'\n') && !resp_bytes.contains(&b'\r'));
    }

    #[test]
    fn write_f64_matches_std_display_exactly() {
        for n in -10_000_i32..=10_000 {
            let f1 = f64::from(n) / 10.0;
            assert_eq!(Value::Float(f1).to_json_string(), format!("{f1}"));
            let f2 = f64::from(n) / 100.0;
            assert_eq!(Value::Float(f2).to_json_string(), format!("{f2}"));
        }
        let specials = [
            0.0,
            -0.0,
            1.0,
            -1.0,
            0.005,
            -0.005,
            0.05,
            -0.05,
            0.125,
            std::f64::consts::PI,
            -std::f64::consts::E,
            1e12,
            1e12 + 0.1,
            1e13,
            1e20,
            1e300,
            -1e300,
            1e-10,
            1e-300,
            f64::MIN_POSITIVE,
            f64::MAX,
            f64::MIN,
        ];
        for f in specials {
            assert_eq!(Value::Float(f).to_json_string(), format!("{f}"), "f={f:?}");
        }
        assert_eq!(Value::Float(f64::NAN).to_json_string(), "null");
        assert_eq!(Value::Float(f64::INFINITY).to_json_string(), "null");
        assert_eq!(Value::Float(f64::NEG_INFINITY).to_json_string(), "null");
    }

    #[test]
    fn json_encode_covers_ascii_escape_positions_and_stage_boundaries() {
        struct Rng(u64);
        impl Rng {
            fn next(&mut self) -> u64 {
                let mut x = self.0;
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                self.0 = x;
                x
            }
            fn below(&mut self, n: usize) -> usize {
                usize::try_from(self.next() % (n as u64)).unwrap()
            }
        }

        fn rand_string(rng: &mut Rng, len: usize) -> String {
            let mut s = String::new();
            while s.len() < len {
                let c = match rng.below(12) {
                    0 => char::from(u8::try_from(rng.below(0x20)).unwrap()),
                    1 => '"',
                    2 => '\\',
                    3 => '\u{7f}',
                    4 => 'é',
                    5 => '€',
                    6 => '😀',
                    7 => '/',
                    8 => '\u{2028}',
                    _ => char::from(b' ' + u8::try_from(rng.below(95)).unwrap()),
                };
                if s.len() + c.len_utf8() <= len {
                    s.push(c);
                } else {
                    s.push('a');
                }
            }
            s
        }

        // Every ASCII byte 0..0x80 at every position across SWAR 8-byte / 16-byte
        // stage boundaries (exercises SWAR fast path, tail bytes, and every escape branch).
        for len in [1, 2, 7, 8, 9, 15, 16, 17, 20] {
            for pos in 0..len {
                for b in 0u8..0x80 {
                    let mut bytes = vec![b'x'; len];
                    bytes[pos] = b;
                    let s = String::from_utf8(bytes).unwrap();
                    let v = Value::String(s.clone());
                    let encoded = v.to_json_string();
                    assert_eq!(
                        Value::from_json(&encoded).unwrap(),
                        v,
                        "len={len} pos={pos} b={b}"
                    );

                    let o = Value::object([
                        (s.clone(), Value::Int(1)),
                        (format!("{s}2"), Value::from(s.clone())),
                    ]);
                    let encoded_obj = o.to_json_string();
                    assert_eq!(Value::from_json(&encoded_obj).unwrap(), o);
                }
            }
        }

        // Random strings straddling the 2 KiB thread-local staging buffer boundary.
        let mut rng = Rng(0x1234_5678_9abc_def1);
        for round in 0..1_000 {
            let len = if round % 50 == 0 {
                1500 + rng.below(3000)
            } else {
                rng.below(71)
            };
            let s = rand_string(&mut rng, len);
            let pad = "p".repeat(JSON_STAGE_CAP.saturating_sub(rng.below(80) + len / 2) % 2100);
            let v = Value::List(vec![
                Value::from(pad),
                Value::from(s.clone()),
                Value::object([(s.clone(), Value::from(s))]),
            ]);
            let mut bytes = Vec::new();
            v.write_json_bytes(|c| {
                assert!(std::str::from_utf8(c).is_ok(), "chunk is not valid UTF-8");
                bytes.extend_from_slice(c);
            });
            let encoded = v.to_json_string();
            assert_eq!(encoded.as_bytes(), bytes.as_slice());
            assert_eq!(Value::from_json(&encoded).unwrap(), v);
        }
    }

    #[test]
    fn json_encode_handles_reentrancy_panic_drop_and_threads() {
        struct OnDrop(Value, String);
        impl Drop for OnDrop {
            fn drop(&mut self) {
                assert_eq!(self.0.to_json_string(), self.1);
            }
        }

        let inner = Value::object([("inner", Value::from("i\n\"x\"")), ("n", Value::Int(7))]);
        let outer = Value::List(
            (0..600)
                .map(|i| Value::object([("k", Value::Int(i)), ("s", Value::from("outer-value"))]))
                .collect(),
        );
        let plain = outer.to_json_string();
        let inner_plain = inner.to_json_string();

        // Re-entrant encoding inside the `write_json_bytes` chunk callback.
        let mut got = Vec::new();
        let mut inner_runs = Vec::new();
        outer.write_json_bytes(|c| {
            inner_runs.push(inner.to_json_string());
            let mut nested = Vec::new();
            inner.write_json_bytes(|c2| nested.extend_from_slice(c2));
            assert_eq!(nested, inner_plain.as_bytes());
            got.extend_from_slice(c);
        });
        assert_eq!(String::from_utf8(got).unwrap(), plain);
        assert!(inner_runs.len() > 3, "expected several chunks");
        assert!(inner_runs.iter().all(|s| *s == inner_plain));

        // Panic while the thread-local staging buffer is borrowed, then encode again.
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut n = 0;
            outer.write_json_bytes(|_| {
                n += 1;
                assert!(n != 2, "intentional panic mid-encode");
            });
        }));
        assert!(r.is_err());
        assert_eq!(outer.to_json_string(), plain);
        assert_eq!(inner.to_json_string(), inner_plain);
        let resp = crate::ExecutionResponse {
            data: Some(inner.clone()),
            errors: Vec::new(),
            extensions: crate::OrderedMap::new(),
            incremental: None,
            headers: crate::ResponseHeaders::new(),
        };
        assert_eq!(resp.to_json_string(), format!("{{\"data\":{inner_plain}}}"));

        // Encode from a `Drop` that runs while the staging buffer is borrowed.
        let mut guard = Some(OnDrop(inner, inner_plain));
        let mut got = Vec::new();
        outer.write_json_bytes(|c| {
            guard.take();
            got.extend_from_slice(c);
        });
        assert_eq!(String::from_utf8(got).unwrap(), plain);

        // Concurrent threads sharing the thread-local encoder path.
        let handles: Vec<_> = (0..8_i64)
            .map(|t| {
                std::thread::spawn(move || {
                    for i in 0..500_i64 {
                        let repeat_len = usize::try_from((i * 7) % 300).unwrap();
                        let s_val = "x".repeat(repeat_len);
                        let v = Value::object([
                            ("t", Value::Int(t)),
                            ("i", Value::Int(i)),
                            ("s", Value::from(s_val.clone())),
                        ]);
                        assert_eq!(
                            v.to_json_string(),
                            format!("{{\"t\":{t},\"i\":{i},\"s\":\"{s_val}\"}}")
                        );
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn dynamic_typed_object_with_owned_string_typename() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct DynObject {
            type_name: String,
            fields: OrderedMap<String, Value>,
            dropped: Arc<AtomicBool>,
        }

        impl Drop for DynObject {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::SeqCst);
            }
        }

        impl TypedObject for DynObject {
            fn type_name(&self) -> &str {
                &self.type_name
            }

            fn field(&self, name: &str) -> Option<ObjectField<'_>> {
                self.fields.get(name).map(ObjectField::Value)
            }

            fn to_value_object(&self) -> OrderedMap<String, Value> {
                self.fields.clone()
            }

            fn as_any(&self) -> &(dyn Any + Send + Sync) {
                self
            }

            fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
                self
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        let prefix = "Dynamic";
        let suffix = "Widget";
        let obj = Arc::new(DynObject {
            type_name: format!("{prefix}{suffix}"),
            fields: OrderedMap::from_iter([
                ("id".to_owned(), Value::from("w1")),
                ("count".to_owned(), Value::Int(3)),
            ]),
            dropped: Arc::clone(&dropped),
        });
        let weak = Arc::downgrade(&obj);
        let expected_arc = Arc::clone(&obj);
        let dyn_ref: &dyn TypedObject = obj.as_ref();
        assert_eq!(dyn_ref.type_name(), "DynamicWidget");
        assert!(format!("{dyn_ref:?}").starts_with("DynamicWidget("));

        let val = Value::Typed(obj);
        assert_eq!(crate::default_type_resolver(&val), Some("DynamicWidget"));
        assert_eq!(
            val.field("id").map(ObjectField::into_value),
            Some(Value::from("w1"))
        );
        assert_eq!(val.to_json_string(), r#"{"id":"w1","count":3}"#);
        assert_eq!(
            val.downcast_ref::<DynObject>().map(TypedObject::type_name),
            Some("DynamicWidget")
        );
        assert!(Arc::ptr_eq(
            &val.downcast_arc::<DynObject>().unwrap(),
            &expected_arc
        ));

        drop(expected_arc);
        assert!(!dropped.load(Ordering::SeqCst));
        drop(val);
        assert!(weak.upgrade().is_none());
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[test]
    fn shared_str_equality_accessors_and_size() {
        assert_eq!(
            std::mem::size_of::<Value>(),
            std::mem::size_of::<OrderedMap<String, Value>>()
        );

        let arc: Arc<str> = Arc::from("hello");
        let shared = Value::SharedStr(Arc::clone(&arc));
        let shared_same_ptr = Value::from(Arc::clone(&arc));
        let shared_distinct = Value::shared_str("hello");
        let owned = Value::String("hello".to_owned());
        let other = Value::String("world".to_owned());
        let enum_val = Value::Enum("hello".to_owned());

        // Symmetric equality between String and SharedStr, plus Arc::ptr_eq fast path.
        assert_eq!(owned, shared);
        assert_eq!(shared, owned);
        assert_eq!(shared, shared_same_ptr);
        assert_eq!(shared, shared_distinct);
        assert_ne!(shared, other);
        assert_ne!(other, shared);
        assert_ne!(shared, enum_val);
        assert_ne!(enum_val, shared);
        assert_ne!(shared, Value::Null);

        // Accessors.
        assert_eq!(shared.as_str(), Some("hello"));
        assert_eq!(shared.to_string(), "\"hello\"");
        assert_eq!(shared.clone().into_string().as_deref(), Some("hello"));
        assert_eq!(owned.clone().into_string().as_deref(), Some("hello"));
        assert_eq!(enum_val.into_string().as_deref(), Some("hello"));
        assert_eq!(Value::Int(1).into_string(), None);

        // ObjectField::SharedStr preserves the underlying Arc without reallocating.
        let field = ObjectField::SharedStr(&arc);
        let converted = field.into_value();
        let Value::SharedStr(converted_arc) = converted else {
            panic!("expected Value::SharedStr");
        };
        assert!(Arc::ptr_eq(&arc, &converted_arc));
    }

    #[test]
    fn shared_str_json_serialization_matches_owned_string() {
        let long_plain = "x".repeat(JSON_STAGE_CAP + 123);
        let long_escaped = format!("{}\"\\{}\n\t\x00\x1f🌍", "a".repeat(2040), "b".repeat(40));
        let samples = [
            "",
            "plain",
            "hello world 🌍",
            "a\"b\\c\n\r\t\x08\x0c\x00\x1f",
            long_plain.as_str(),
            long_escaped.as_str(),
        ];

        for &sample in &samples {
            let owned = Value::String(sample.to_owned());
            let shared = Value::shared_str(sample);

            assert_eq!(shared.to_json_string(), owned.to_json_string());
            assert_eq!(shared.estimate_json_size(), owned.estimate_json_size());

            let mut owned_bytes = Vec::new();
            owned.write_json_bytes(|c| owned_bytes.extend_from_slice(c));
            let mut shared_bytes = Vec::new();
            shared.write_json_bytes(|c| shared_bytes.extend_from_slice(c));
            assert_eq!(shared_bytes, owned_bytes);

            // Inside objects and lists (exercises `write_field_value` inline fast path).
            let obj_owned = Value::object([
                ("s", owned.clone()),
                ("list", Value::List(vec![owned.clone()])),
            ]);
            let obj_shared = Value::object([
                ("s", shared.clone()),
                ("list", Value::List(vec![shared.clone()])),
            ]);
            assert_eq!(obj_shared.to_json_string(), obj_owned.to_json_string());
            assert_eq!(obj_shared, obj_owned);

            // GraphQL const literal printing (used in introspection / SDL).
            assert_eq!(print_const_value(&shared), print_const_value(&owned));
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn shared_str_coercion_for_string_id_enum_and_custom_scalar() {
        use crate::SchemaBuilder;
        use crate::coerce::{
            coerce_input_value, coerce_variable_values, serialize_leaf_value,
            serialize_leaf_value_owned,
        };
        use crate::error::FieldError;
        use crate::types::{ScalarCoercer, TypeRef};
        use artemis_parser::parse;

        struct UpperScalar;
        impl ScalarCoercer for UpperScalar {
            fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
                match value {
                    Value::String(s) => Ok(Value::String(s.to_ascii_uppercase())),
                    Value::SharedStr(s) if s.bytes().all(|b| !b.is_ascii_lowercase()) => {
                        Ok(Value::SharedStr(Arc::clone(s)))
                    }
                    Value::SharedStr(s) => Ok(Value::String(s.to_ascii_uppercase())),
                    _ => Err(FieldError::new("Upper expects a string")),
                }
            }

            fn parse_literal(&self, node: &ast::Value) -> Result<Value, FieldError> {
                match &node.kind {
                    ast::ValueKind::String(s) => {
                        Ok(Value::String(s.value.as_str().to_ascii_uppercase()))
                    }
                    _ => Err(FieldError::new("Upper expects a string literal")),
                }
            }

            fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
                self.parse_value(value)
            }
        }

        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                scalar Upper
                enum Status { ACTIVE ARCHIVED }
                input Filter { name: String! id: ID! status: Status! code: Upper! }
                type Query { ok(f: Filter!): String }
                ",
            )
            .scalar_coercer("Upper", UpperScalar)
            .build()
            .expect("valid schema");

        let name_arc: Arc<str> = Arc::from("Alice");
        let id_arc: Arc<str> = Arc::from("user-42");
        let status_arc: Arc<str> = Arc::from("ACTIVE");
        let upper_arc: Arc<str> = Arc::from("SKU-99");
        let lower_arc: Arc<str> = Arc::from("sku-99");

        // Input coercion preserves SharedStr for String, ID, and pass-through custom scalar.
        let coerced_str = coerce_input_value(
            &schema,
            &Value::SharedStr(Arc::clone(&name_arc)),
            &TypeRef::Named("String".to_owned()),
            "name",
        )
        .unwrap();
        assert!(matches!(&coerced_str, Value::SharedStr(a) if Arc::ptr_eq(a, &name_arc)));

        let coerced_id = coerce_input_value(
            &schema,
            &Value::SharedStr(Arc::clone(&id_arc)),
            &TypeRef::Named("ID".to_owned()),
            "id",
        )
        .unwrap();
        assert!(matches!(&coerced_id, Value::SharedStr(a) if Arc::ptr_eq(a, &id_arc)));

        let coerced_enum = coerce_input_value(
            &schema,
            &Value::SharedStr(Arc::clone(&status_arc)),
            &TypeRef::Named("Status".to_owned()),
            "status",
        )
        .unwrap();
        assert_eq!(coerced_enum, Value::Enum("ACTIVE".to_owned()));

        let bad_enum = coerce_input_value(
            &schema,
            &Value::shared_str("UNKNOWN"),
            &TypeRef::Named("Status".to_owned()),
            "status",
        );
        assert!(bad_enum.is_err());

        let coerced_upper = coerce_input_value(
            &schema,
            &Value::SharedStr(Arc::clone(&upper_arc)),
            &TypeRef::Named("Upper".to_owned()),
            "code",
        )
        .unwrap();
        assert!(matches!(&coerced_upper, Value::SharedStr(a) if Arc::ptr_eq(a, &upper_arc)));

        let coerced_lower = coerce_input_value(
            &schema,
            &Value::SharedStr(lower_arc),
            &TypeRef::Named("Upper".to_owned()),
            "code",
        )
        .unwrap();
        assert_eq!(coerced_lower, Value::String("SKU-99".to_owned()));

        // Variable coercion through an operation with an InputObject holding SharedStr fields.
        let doc = parse("query Q($f: Filter!) { ok(f: $f) }")
            .into_result()
            .unwrap();
        let ast::Definition::Operation(ref op) = doc.definitions[0] else {
            panic!("expected operation");
        };
        let mut raw_vars = OrderedMap::new();
        raw_vars.insert(
            "f".to_owned(),
            Value::object([
                ("name", Value::SharedStr(Arc::clone(&name_arc))),
                ("id", Value::SharedStr(Arc::clone(&id_arc))),
                ("status", Value::SharedStr(Arc::clone(&status_arc))),
                ("code", Value::SharedStr(Arc::clone(&upper_arc))),
            ]),
        );
        let coerced_vars = coerce_variable_values(&schema, op, &raw_vars, None).unwrap();
        let f_obj = coerced_vars.get("f").unwrap().as_object().unwrap();
        assert!(
            matches!(f_obj.get("name"), Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &name_arc))
        );
        assert!(matches!(f_obj.get("id"), Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &id_arc)));
        assert_eq!(f_obj.get("status"), Some(&Value::Enum("ACTIVE".to_owned())));
        assert!(
            matches!(f_obj.get("code"), Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &upper_arc))
        );

        // Output leaf serialization (borrowed and owned) preserves SharedStr for String and ID.
        let str_def = schema.type_def("String").unwrap();
        let id_def = schema.type_def("ID").unwrap();
        let enum_def = schema.type_def("Status").unwrap();
        let upper_def = schema.type_def("Upper").unwrap();

        let s_ref =
            serialize_leaf_value(str_def, &Value::SharedStr(Arc::clone(&name_arc))).unwrap();
        assert!(matches!(&s_ref, Value::SharedStr(a) if Arc::ptr_eq(a, &name_arc)));
        let s_own =
            serialize_leaf_value_owned(str_def, Value::SharedStr(Arc::clone(&name_arc))).unwrap();
        assert!(matches!(&s_own, Value::SharedStr(a) if Arc::ptr_eq(a, &name_arc)));

        let i_ref = serialize_leaf_value(id_def, &Value::SharedStr(Arc::clone(&id_arc))).unwrap();
        assert!(matches!(&i_ref, Value::SharedStr(a) if Arc::ptr_eq(a, &id_arc)));
        let i_own =
            serialize_leaf_value_owned(id_def, Value::SharedStr(Arc::clone(&id_arc))).unwrap();
        assert!(matches!(&i_own, Value::SharedStr(a) if Arc::ptr_eq(a, &id_arc)));

        assert_eq!(
            serialize_leaf_value(enum_def, &Value::SharedStr(Arc::clone(&status_arc))).unwrap(),
            Value::Enum("ACTIVE".to_owned())
        );
        assert_eq!(
            serialize_leaf_value_owned(enum_def, Value::SharedStr(Arc::clone(&status_arc)))
                .unwrap(),
            Value::Enum("ACTIVE".to_owned())
        );
        assert!(serialize_leaf_value_owned(enum_def, Value::shared_str("BOGUS")).is_err());

        let u_own = serialize_leaf_value_owned(upper_def, Value::SharedStr(Arc::clone(&upper_arc)))
            .unwrap();
        assert!(matches!(&u_own, Value::SharedStr(a) if Arc::ptr_eq(a, &upper_arc)));
    }

    #[test]
    fn sync_resolver_returning_shared_str_completes_without_copying() {
        use crate::{ExecutionRequest, SchemaBuilder, execute};

        struct CachedItem {
            id: Arc<str>,
            title: Arc<str>,
            url: Arc<str>,
        }

        impl TypedObject for CachedItem {
            fn type_name(&self) -> &'static str {
                "Item"
            }

            fn field(&self, name: &str) -> Option<ObjectField<'_>> {
                match name {
                    "id" => Some(ObjectField::SharedStr(&self.id)),
                    "title" => Some(ObjectField::SharedStr(&self.title)),
                    "url" => Some(ObjectField::SharedStr(&self.url)),
                    _ => None,
                }
            }

            fn to_value_object(&self) -> OrderedMap<String, Value> {
                let mut m = OrderedMap::with_capacity(3);
                m.insert("id".to_owned(), Value::SharedStr(Arc::clone(&self.id)));
                m.insert(
                    "title".to_owned(),
                    Value::SharedStr(Arc::clone(&self.title)),
                );
                m.insert("url".to_owned(), Value::SharedStr(Arc::clone(&self.url)));
                m
            }

            fn as_any(&self) -> &(dyn Any + Send + Sync) {
                self
            }

            fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
                self
            }
        }

        let item = Arc::new(CachedItem {
            id: Arc::from("item-1"),
            title: Arc::from("Cached \"Widget\" 🌍"),
            url: Arc::from("https://example.com/items/1"),
        });
        let expected_id = Arc::clone(&item.id);
        let expected_title = Arc::clone(&item.title);
        let expected_url = Arc::clone(&item.url);

        let root_item = Arc::clone(&item);
        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                type Query { item: Item! }
                type Item { id: ID! title: String! url: String! }
                ",
            )
            .sync_resolver("Query", "item", move |_| {
                Ok(Value::Typed(Arc::clone(&root_item) as Arc<dyn TypedObject>))
            })
            .sync_resolver("Item", "url", |ctx| {
                let cached = ctx.parent.downcast_ref::<CachedItem>().unwrap();
                Ok(Value::SharedStr(Arc::clone(&cached.url)))
            })
            .build()
            .expect("valid schema");

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let resp = rt.block_on(execute(
            &schema,
            ExecutionRequest::new("{ item { id title url } }"),
        ));
        assert!(resp.is_ok(), "{:?}", resp.errors);

        // Verify the completed response object still holds the exact same Arc<str> allocations.
        let data_obj = resp.data.as_ref().unwrap().as_object().unwrap();
        let item_obj = data_obj.get("item").unwrap().as_object().unwrap();
        assert!(
            matches!(item_obj.get("id"), Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &expected_id))
        );
        assert!(
            matches!(item_obj.get("title"), Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &expected_title))
        );
        assert!(
            matches!(item_obj.get("url"), Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &expected_url))
        );

        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"item":{"id":"item-1","title":"Cached \"Widget\" 🌍","url":"https://example.com/items/1"}}}"#
        );
    }
}
