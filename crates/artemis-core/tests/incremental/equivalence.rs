//! Differential tests for the incremental executor's fast paths (PR #42):
//! every request runs twice, once where the fast paths are taken wherever
//! they are eligible and once forced onto the general incremental executor
//! (`IncrementalPathProbe::force_general`), and the entire payload sequence
//! must be identical: the initial result, every subsequent payload's
//! `pending` / `incremental` / `completed` entries (ids, paths, `subPath`,
//! labels, data, items, errors with message, path, locations and
//! extensions), `hasNext`, payload boundaries and order, key order (compared
//! as rendered JSON and as `Debug`, which also tells `Int` from `Float`).
//! Beyond the response, the runs must agree on how many resolver futures
//! and item streams are alive after each payload (cancelled work is
//! dropped at the same point), on resolver calls, and on how many ticks of
//! the logical clock they took; nothing may outlive the response stream.
//!
//! Each case runs under two schedules (`Mode::Eager`: the consumer polls
//! whenever it can and time advances only while the stream waits;
//! `Mode::Lazy`: everything is released before the first poll) and is also
//! dropped after every payload. See `incremental_equivalence/harness.rs`
//! for the schedule and the data conventions, `.../random.rs` for the seeded
//! random differential, and `incremental_on_general.rs` for the ported
//! graphql-js suites re-run on the general path.

use std::sync::Arc;

use crate::harness::{self, Case, Kind, Mode, Taken, UpperCoercer, check, run, wire};
use artemis_core::incremental::__private::{FastPath, IncrementalPathProbe};
use artemis_core::{
    ExecutionRequest, ExecutionResponse, FieldError, Schema, SchemaBuilder, Value, execute,
    execute_incremental,
};

const SDL: &str = r"
enum Color { RED GREEN }
scalar Upper
interface Node { id: ID! }
type Item implements Node {
  id: ID!
  name: String
  nn: String!
  upper: Upper
  color: Color
  n: Int
  f: Float
  b: Boolean
  child: Item
  childNN: Item!
  syncName: String
  syncNN: String!
  asyncName: String
  asyncNN: String!
  tags: [String]
  tagsNN: [String!]
  asyncTags: [String]
  items: [Item]
  itemsNN: [Item!]
  nested: [[Int]]
  thing: Thing
}
type Other implements Node { id: ID! label: String }
union Thing = Item | Other
type Query {
  item: Item
  itemNN: Item!
  items: [Item]
  itemsNN: [Item!]!
  ints: [Int]
  intsNN: [Int!]
  strs: [String!]!
  uppers: [Upper]
  uppersNN: [Upper!]
  colors: [Color!]
  floats: [Float]
  bools: [Boolean]
  ids: [ID]
  nested: [[Int]]
  asyncInts: [Int]
  asyncIntsNN: [Int!]
  asyncItems: [Item]
  asyncItemsNN: [Item!]
  syncItems: [Item]
  syncItemsNN: [Item!]
  asyncList: [Item]
  syncField: String
  syncNN: String!
  asyncField: String
  asyncNN: String!
  things: [Thing]
  nodes: [Node]
  thing: Thing
  s: String
  f1: String f2: String f3: String f4: String f5: String f6: String f7: String
  f8: String f9: String f10: String f11: String f12: String f13: String f14: String
  f15: String f16: String f17: String f18: String f19: String f20: String
}
type Mutation { first: String second: String asyncFirst: String }
";

fn schema() -> Schema {
    let mut b = SchemaBuilder::new()
        .add_sdl(SDL)
        .incremental_delivery(true)
        .scalar_coercer("Upper", UpperCoercer);
    for (t, f, k) in [
        ("Item", "syncName", Kind::Sync),
        ("Item", "syncNN", Kind::Sync),
        ("Item", "asyncName", Kind::Async),
        ("Item", "asyncNN", Kind::Async),
        ("Item", "asyncTags", Kind::AsyncList),
        ("Query", "asyncInts", Kind::AsyncList),
        ("Query", "asyncIntsNN", Kind::AsyncList),
        ("Query", "asyncItems", Kind::AsyncList),
        ("Query", "asyncItemsNN", Kind::AsyncList),
        ("Query", "syncItems", Kind::Sync),
        ("Query", "syncItemsNN", Kind::Sync),
        ("Query", "asyncList", Kind::Async),
        ("Query", "syncField", Kind::Sync),
        ("Query", "syncNN", Kind::Sync),
        ("Query", "asyncField", Kind::Async),
        ("Query", "asyncNN", Kind::Async),
        ("Mutation", "asyncFirst", Kind::Async),
    ] {
        b = wire(b, t, f, k);
    }
    b.build().expect("matrix schema")
}

/// The default root: every field populated with good values.
const ROOT: &str = r#"{
  "item": {"id": "1", "name": "one", "nn": "nn1", "upper": "up", "color": "RED", "n": 1, "f": 1.5, "b": true,
           "child": {"id": "2", "name": "two", "nn": "nn2"}, "childNN": {"id": "3", "name": "three", "nn": "nn3"},
           "syncName": "s1", "syncNN": "snn1", "asyncName": {"$at": 2, "$v": "a1"}, "asyncNN": {"$at": 1, "$v": "ann1"},
           "tags": ["a", "b"], "tagsNN": ["x", "y"], "asyncTags": [{"$at": 1, "$v": "t1"}, {"$at": 3, "$v": "t2"}],
           "items": [{"id": "4", "name": "four", "nn": "n4"}, {"id": "5", "name": "five", "nn": "n5"}],
           "itemsNN": [{"id": "6", "name": "six", "nn": "n6"}], "nested": [[1, 2], [3]],
           "thing": {"__typename": "Other", "id": "o1", "label": "L"}},
  "itemNN": {"id": "10", "name": "ten", "nn": "n10", "syncNN": "s10", "asyncNN": "a10"},
  "items": [{"id": "11", "name": "a", "nn": "x"}, {"id": "12", "name": "b", "nn": "y"}, {"id": "13", "name": "c", "nn": "z"}],
  "itemsNN": [{"id": "21", "name": "a", "nn": "x"}, {"id": "22", "name": "b", "nn": "y"}],
  "ints": [1, 2, 3, 4, 5],
  "intsNN": [1, 2, 3],
  "strs": ["p", "q", "r"],
  "uppers": ["a", "b"],
  "uppersNN": ["c", "d"],
  "colors": ["RED", "GREEN"],
  "floats": [1.0, 2.5],
  "bools": [true, false],
  "ids": ["i1", 7],
  "nested": [[1], [2, 3], []],
  "asyncInts": [{"$at": 1, "$v": 1}, {"$at": 2, "$v": 2}, {"$at": 3, "$v": 3}],
  "asyncIntsNN": [1, 2, {"$at": 2, "$v": 3}],
  "asyncItems": [{"$at": 1, "$v": {"id": "a1", "name": "x", "nn": "y"}}, {"$at": 2, "$v": {"id": "a2", "name": "x2", "nn": "y2"}}],
  "asyncItemsNN": [{"id": "b1", "name": "x", "nn": "y"}],
  "syncItems": [{"id": "s1", "name": "sa", "nn": "sn", "syncName": "z1"}, {"id": "s2", "name": "sb", "nn": "sn2", "syncName": "z2"}],
  "asyncList": {"$at": 2, "$v": [{"id": "l1", "name": "ln", "nn": "lnn"}]},
  "syncField": "sync", "syncNN": "syncNN", "asyncField": {"$at": 1, "$v": "async"}, "asyncNN": {"$at": 2, "$v": "asyncNN"},
  "things": [{"__typename": "Item", "id": "t1", "name": "ti", "nn": "tn"}, {"__typename": "Other", "id": "t2", "label": "lab"}],
  "nodes": [{"__typename": "Other", "id": "n1", "label": "nl"}, {"__typename": "Item", "id": "n2", "name": "ni", "nn": "nnn"}],
  "thing": {"__typename": "Item", "id": "th", "name": "thn", "nn": "thnn"},
  "s": "s",
  "f1": "1", "f2": "2", "f3": "3", "f4": "4", "f5": "5", "f6": "6", "f7": "7", "f8": "8", "f9": "9",
  "f10": "10", "f11": "11", "f12": "12", "f13": "13", "f14": "14", "f15": "15", "f16": "16", "f17": "17",
  "f18": "18", "f19": "19", "f20": "20",
  "first": "1st", "second": "2nd", "asyncFirst": {"$at": 1, "$v": "a1st"}
}"#;

/// `ROOT` with the top-level keys of `overrides` replaced.
fn root_with(overrides: &str) -> String {
    let mut root = Value::from_json(ROOT).expect("root");
    let over = Value::from_json(overrides).expect("overrides");
    if let (Value::Object(map), Value::Object(over)) = (&mut root, over) {
        for (k, v) in over {
            map.insert(k, v);
        }
    }
    root.to_json_string()
}

fn case(query: &str) -> Case {
    Case::new(query, ROOT)
}

fn case_with(query: &str, overrides: &str) -> Case {
    Case::new(query, &root_with(overrides))
}

/// Check `query` against `ROOT` (both modes, every truncation).
fn chk(query: &str) -> Taken {
    check(&schema(), &case(query))
}

fn chk_with(query: &str, overrides: &str) -> Taken {
    check(&schema(), &case_with(query, overrides))
}

fn assert_took(t: Taken, path: FastPath, query: &str) {
    assert!(t.get(path) > 0, "{path:?} was not taken by {query}: {t:?}");
}

// ---------------------------------------------------------------------------
// (b) Hand-written matrix
// ---------------------------------------------------------------------------

#[test]
fn defers_one_sibling_nested() {
    for q in [
        "{ s ... @defer { f1 } }",
        "{ s ... @defer { f1 } ... @defer { f2 } }",
        "{ s ... @defer { f1 ... @defer { f2 } } }",
        "{ s ... @defer { f1 ... @defer { f2 ... @defer { f3 } } } }",
        "{ item { id ... @defer { name nn } } }",
        "{ item { id ... @defer { child { id name } } } }",
        "{ item { id ... @defer { child { id ... @defer { name } } } } }",
        "{ item { ... @defer { id } ... @defer { name } } s }",
        "{ ... @defer { item { id } } ... @defer { s } }",
        "{ item { child { ... @defer(label: \"deep\") { name } } } ... @defer(label: \"top\") { s } }",
        "{ items { id ... @defer { name } } }",
        "{ itemsNN { ... @defer { name ... @defer { nn } } } }",
        "query Q { ...F @defer } fragment F on Query { s item { id } }",
        "query Q { item { ...F @defer(label: \"a\") ...G @defer(label: \"b\") } } fragment F on Item { name } fragment G on Item { nn }",
    ] {
        chk(q);
    }
    assert_took(
        chk("{ s ... @defer { f1 } }"),
        FastPath::InlineGroup,
        "root defer",
    );
    assert_took(
        chk("{ s ... @defer { f1 } }"),
        FastPath::BorrowedParent,
        "root defer",
    );
}

#[test]
fn defers_sharing_fields_in_every_arrangement() {
    for q in [
        // Shared with the non-deferred parent (deduplicated: executed now).
        "{ item { id name ... @defer { name nn } } }",
        "{ item { id ... @defer { id name } } }",
        // Shared between siblings.
        "{ item { ... @defer { id name } ... @defer { name nn } } }",
        "{ item { ... @defer(label: \"a\") { child { id } } ... @defer(label: \"b\") { child { name } } } }",
        // Shared between parent and nested child fragment.
        "{ item { ... @defer { id name ... @defer { name nn } } } }",
        "{ item { ... @defer { child { id } ... @defer { child { id name } } } } }",
        // Shared across levels of the tree.
        "{ item { child { name } ... @defer { child { name nn } } } }",
        "{ ... @defer { item { id } } item { ... @defer { id name } } }",
        "{ item { ... @defer { id } } ... @defer { item { name } } }",
        // Same fields in three fragments, nested both ways.
        "{ item { ... @defer { name ... @defer { name } } ... @defer { name } } }",
        // Same fragment spread twice (deferred and not).
        "query { item { ...F ...F @defer } } fragment F on Item { id name }",
        "query { item { ...F @defer ...F } } fragment F on Item { id name }",
        "query { item { ...F @defer(label: \"x\") ...F @defer(label: \"y\") } } fragment F on Item { id name }",
        "query { item { ...F ...F } } fragment F on Item { id ... @defer { name } }",
        "query { item { ...F child { ...F } } } fragment F on Item { id ... @defer { name nn } }",
    ] {
        chk(q);
    }
}

#[test]
fn defers_with_resolvers_single_leaf_and_async() {
    for q in [
        "{ s ... @defer { syncField } }",
        "{ s ... @defer { syncNN } }",
        "{ s ... @defer { asyncField } }",
        "{ s ... @defer { asyncNN } }",
        "{ s ... @defer { asyncField syncField } }",
        "{ item { id ... @defer { syncName } } }",
        "{ item { id ... @defer { asyncName } } }",
        "{ item { id ... @defer { asyncNN } ... @defer { syncNN } } }",
        "{ item { id ... @defer { syncName name } } }",
        "{ s ... @defer { asyncList { id ... @defer { name } } } }",
        "{ syncItems { id ... @defer { syncName } } }",
        "{ s ... @defer { a: syncField b: syncField } }",
        "{ s ... @defer { syncField ... @defer { asyncField } } }",
        // Resolver-free fields whose objects have resolvers below them:
        // not a resolver-free group (type-level resolvers of `Item`).
        "{ s ... @defer { item { asyncName } } }",
        "{ s ... @defer { item { id syncName } itemNN { asyncNN: asyncName } } }",
        "{ s ... @defer { items { ... on Item { asyncName } } } }",
    ] {
        chk(q);
    }
    assert_took(
        chk("{ s ... @defer { syncField } }"),
        FastPath::SingleLeafGroup,
        "sync leaf",
    );
    assert_took(
        chk("{ s ... @defer { asyncField } }"),
        FastPath::SingleLeafGroup,
        "async leaf",
    );
    for over in [
        r#"{"syncField": {"$err": "sync boom", "$ext": 1}}"#,
        r#"{"syncNN": {"$err": "nn boom"}}"#,
        r#"{"syncNN": null}"#,
        r#"{"syncField": 12}"#,
        r#"{"syncField": {"wrong": "shape"}}"#,
        r#"{"syncField": [1, 2]}"#,
        r#"{"asyncField": {"$at": 2, "$v": {"$err": "late boom"}}}"#,
        r#"{"asyncNN": {"$at": 1, "$v": null}}"#,
        r#"{"asyncNN": {"$err": "now"}}"#,
        r#"{"syncNN": true}"#,
    ] {
        for q in [
            "{ s ... @defer { syncField } }",
            "{ s ... @defer { syncNN } }",
            "{ s ... @defer { asyncField } }",
            "{ s ... @defer { asyncNN } }",
            "{ s ... @defer { syncNN ... @defer { s } } }",
            "{ s ... @defer { asyncNN f1 } ... @defer { f2 } }",
            "{ s ... @defer(label: \"x\") { syncNN } ... @defer(label: \"y\") { syncNN f1 } }",
        ] {
            chk_with(q, over);
        }
    }
}

/// Fragment keys are handed out in discovery order, but units add their
/// records when they finish: a unit that records a nested fragment and
/// then waits finishes after a later unit with a higher key, so the
/// publisher's dense fragment table (`Vec<Option<Fragment>>`, which
/// replaced a `HashMap`) is filled out of key order, with holes.
#[test]
fn fragments_recorded_out_of_key_order() {
    for over in [
        r#"{"asyncField": {"$at": 3, "$v": "late"}, "asyncNN": {"$at": 1, "$v": "soon"}}"#,
        r#"{"asyncField": {"$at": 1, "$v": "soon"}, "asyncNN": {"$at": 3, "$v": "late"}}"#,
        r#"{"asyncField": {"$at": 2, "$v": {"$err": "late boom"}}, "asyncNN": {"$at": 1, "$v": null}}"#,
    ] {
        for q in [
            // Unit A records `item`'s fragment, then waits on `asyncField`;
            // unit B records `itemNN`'s (a higher key) and finishes first.
            "{ s ... @defer { item { id ... @defer { name } } asyncField } \
               ... @defer { itemNN { id ... @defer { name } } } }",
            "{ s ... @defer { item { id ... @defer { name } } asyncField } \
               ... @defer { itemNN { id ... @defer { name } } asyncNN } }",
            "{ s ... @defer(label: \"a\") { item { ... @defer { name ... @defer { id } } } asyncField } \
               ... @defer(label: \"b\") { itemNN { ... @defer { name } } f4 } \
               ... @defer { f5 item { ... @defer { id } } } }",
            "{ s ... @defer { item { ... @defer { name } } asyncField } \
               asyncList { id ... @defer { name } } }",
        ] {
            chk_with(q, over);
        }
    }
    // The publisher is shared by both paths, so the differential cannot
    // see a fragment filed under the wrong key: pin the payloads (B's
    // nested fragment, key 3, is added before A's, key 2).
    let c = case_with(
        "{ s ... @defer { item { id ... @defer { name } } asyncField } ... @defer { itemNN { id ... @defer { name } } } }",
        r#"{"asyncField": {"$at": 3, "$v": "late"}}"#,
    );
    let (trace, _) = run(&schema(), &c, false, Mode::Eager, None);
    let wire: Vec<&str> = trace
        .payloads
        .as_ref()
        .expect("payloads")
        .iter()
        .map(|p| p.lines().next().unwrap_or_default())
        .collect();
    assert_eq!(
        wire,
        [
            r#"{"data":{"s":"s"},"pending":[{"id":"0","path":[]},{"id":"1","path":[]}],"hasNext":true}"#,
            r#"{"pending":[{"id":"2","path":["itemNN"]}],"incremental":[{"id":"1","data":{"itemNN":{"id":"10"}}},{"id":"2","data":{"name":"ten"}}],"completed":[{"id":"1"},{"id":"2"}],"hasNext":true}"#,
            r#"{"pending":[{"id":"3","path":["item"]}],"incremental":[{"id":"0","data":{"item":{"id":"1"},"asyncField":"late"}},{"id":"3","data":{"name":"one"}}],"completed":[{"id":"0"},{"id":"3"}],"hasNext":false}"#,
        ]
    );
}

#[test]
fn single_leaf_group_resolver_errors_and_extra_errors() {
    // A resolver that reports an extra error through `ctx.errors` before
    // failing: the order of the two errors must match.
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String b: String! c(x: Int): String s: String e: Color } enum Color { RED }")
        .incremental_delivery(true)
        .sync_resolver("Query", "a", |ctx| {
            ctx.report_error_at(&[], FieldError::new("side note"));
            Err(FieldError::new("main").with_extension("code", Value::from("E")))
        })
        .sync_resolver("Query", "b", |ctx| {
            ctx.report_error_at(&[], FieldError::new("side b"));
            Ok(Value::Null)
        })
        .sync_resolver("Query", "c", |ctx| Ok(ctx.arguments.get("x").cloned().unwrap_or(Value::Null)))
        .sync_resolver("Query", "e", |_| Ok(Value::from("BLUE")))
        .build()
        .unwrap();
    for q in [
        "{ s ... @defer { a } }",
        "{ s ... @defer { b } }",
        "{ s ... @defer { c(x: 3) } }",
        "query($x: Int) { s ... @defer { c(x: $x) } }",
        "{ s ... @defer { e } }",
        "{ s ... @defer { a b } }",
    ] {
        check(&schema, &Case::new(q, r#"{"s": "s"}"#));
        check(
            &schema,
            &Case::new(q, r#"{"s": "s"}"#).var("x", Value::from(7)),
        );
    }
}

#[test]
fn streams_initial_count_matrix_sync_lists() {
    for field in [
        "ints",
        "intsNN",
        "strs",
        "uppers",
        "uppersNN",
        "colors",
        "floats",
        "bools",
        "ids",
        "items { id name }",
        "itemsNN { id nn }",
        "nested",
        "syncItems { id syncName }",
        "things { __typename ... on Item { id } ... on Other { label } }",
        "nodes { id }",
    ] {
        let (name, rest) = field.split_once(' ').unwrap_or((field, ""));
        for n in [0, 1, 2, 3, 5, 6, 10] {
            chk(&format!("{{ {name} @stream(initialCount: {n}) {rest} }}"));
            chk(&format!(
                "{{ s ... @defer {{ {name} @stream(initialCount: {n}) {rest} }} }}"
            ));
        }
    }
    assert_took(
        chk("{ ints @stream(initialCount: 1) }"),
        FastPath::LeafItems,
        "leaf stream",
    );
    assert_took(
        chk("{ items @stream(initialCount: 1) { id } }"),
        FastPath::InlineStreamBatch,
        "object stream",
    );
    assert_took(
        chk("{ items @stream(initialCount: 1) { id } }"),
        FastPath::CompiledItems,
        "object stream",
    );
}

#[test]
fn streams_async_lists() {
    for (over, label) in [
        (r"{}", "items one at a time"),
        (
            r#"{"asyncInts": [1, 2, 3], "asyncIntsNN": [1, 2, 3]}"#,
            "ready together",
        ),
        (
            r#"{"asyncInts": {"$list": [1, 2], "$end": 4}, "asyncIntsNN": {"$list": [1, 2], "$end": 4}}"#,
            "ends late",
        ),
        (
            r#"{"asyncInts": [1, {"$err": "src"}, 3], "asyncIntsNN": [1, {"$at": 2, "$v": {"$err": "src"}}]}"#,
            "source error midway",
        ),
        (
            r#"{"asyncInts": [1, null, "x", 3], "asyncIntsNN": [1, null, 3]}"#,
            "bad items",
        ),
        (r#"{"asyncInts": [], "asyncIntsNN": []}"#, "empty"),
        (
            r#"{"asyncInts": {"$err": "setup"}, "asyncIntsNN": {"$err": "setup"}}"#,
            "resolver error",
        ),
        (
            r#"{"asyncInts": [1, 2], "asyncIntsNN": [1, 2]}"#,
            "ends exactly at initialCount",
        ),
        (
            r#"{"asyncInts": [{"$at": 5, "$v": 1}], "asyncIntsNN": [{"$at": 5, "$v": 1}]}"#,
            "slow first item",
        ),
    ] {
        for field in ["asyncInts", "asyncIntsNN"] {
            for n in [0, 1, 2, 3, 4] {
                let q = format!("{{ {field} @stream(initialCount: {n}) }}");
                let _ = label;
                chk_with(&q, over);
                chk_with(
                    &format!(
                        "{{ s {field} @stream(initialCount: {n}, label: \"L\") ... @defer {{ f1 }} }}"
                    ),
                    over,
                );
            }
            chk_with(&format!("{{ {field} }}"), over);
        }
    }
    for over in [
        r"{}",
        r#"{"asyncItems": [{"id": "1", "nn": null}, {"id": "2", "nn": "x"}], "asyncItemsNN": [{"id": "1", "nn": null}, {"id": "2", "nn": "x"}]}"#,
        r#"{"asyncItems": [null, {"id": "2", "nn": "x"}], "asyncItemsNN": [{"id": "1", "nn": "a"}, null, {"id": "3", "nn": "c"}]}"#,
        r#"{"asyncItems": [{"$at": 1, "$v": {"id": "1", "nn": "a", "asyncNN": {"$at": 3, "$v": null}}}], "asyncItemsNN": [{"id": "1", "nn": "a", "asyncNN": {"$at": 2, "$v": "ok"}}, {"id": "2", "nn": "b", "asyncNN": {"$at": 1, "$v": null}}]}"#,
    ] {
        for q in [
            "{ asyncItems @stream { id nn } }",
            "{ asyncItems @stream(initialCount: 1) { id nn } }",
            "{ asyncItemsNN @stream { id nn } }",
            "{ asyncItemsNN @stream(initialCount: 1) { id nn } }",
            "{ asyncItems @stream { id asyncNN } }",
            "{ asyncItemsNN @stream { id asyncNN } }",
            "{ asyncItemsNN @stream { id ... @defer { nn } } }",
            "{ asyncItems @stream { id ... @defer { asyncNN } } }",
        ] {
            chk_with(q, over);
        }
    }
}

#[test]
fn streams_item_errors_and_null_propagation() {
    for over in [
        r#"{"intsNN": [1, null, 3, null]}"#,
        r#"{"intsNN": [1, "x", 3, 2.5, 4]}"#,
        r#"{"intsNN": [null, null]}"#,
        r#"{"ints": [1, null, "x", 2147483648, 1.5, true]}"#,
        r#"{"uppersNN": ["a", 1, "b", null]}"#,
        r#"{"uppers": [1, "b", {"o": 1}]}"#,
        r#"{"colors": ["RED", "BLUE", "GREEN"]}"#,
        r#"{"colors": [null, "RED"]}"#,
        r#"{"floats": ["x", 1, 9007199254740993, null]}"#,
        r#"{"bools": [1, "true", null, false]}"#,
        r#"{"ids": [true, 1.5, "ok", {"a": 1}]}"#,
        r#"{"strs": ["a", null, "c"]}"#,
        r#"{"strs": "not a list"}"#,
        r#"{"ints": {"not": "a list"}}"#,
        r#"{"nested": [[1, "x"], "y", [null]]}"#,
        r#"{"itemsNN": [{"id": "1", "nn": null}, {"id": "2", "nn": "b"}, {"id": "3", "nn": null}]}"#,
        r#"{"itemsNN": [{"id": "1", "nn": "a"}, null, {"id": "3", "nn": null}]}"#,
        r#"{"items": [{"id": "1", "nn": null}, null, {"id": null, "nn": "x"}, 5]}"#,
        r#"{"things": [{"__typename": "Nope"}, {"id": "x"}, {"__typename": "Other", "id": "o"}]}"#,
        r#"{"nodes": [{"__typename": "Item", "id": null}, {"__typename": "Query"}]}"#,
    ] {
        for q in [
            "{ intsNN @stream(initialCount: 0) }",
            "{ intsNN @stream(initialCount: 1) }",
            "{ intsNN @stream(initialCount: 2) }",
            "{ intsNN @stream(initialCount: 9) }",
            "{ intsNN }",
            "{ ints @stream(initialCount: 1) }",
            "{ ints @stream(initialCount: 9) }",
            "{ uppers @stream uppersNN @stream(initialCount: 1) }",
            "{ uppersNN @stream(initialCount: 3) }",
            "{ colors @stream(initialCount: 1) }",
            "{ floats @stream bools @stream ids @stream }",
            "{ strs @stream(initialCount: 1) }",
            "{ s strs @stream(initialCount: 5) }",
            "{ nested @stream(initialCount: 1) }",
            "{ itemsNN @stream(initialCount: 0) { id nn } }",
            "{ itemsNN @stream(initialCount: 1) { id nn } }",
            "{ itemsNN @stream(initialCount: 5) { id nn } }",
            "{ items @stream(initialCount: 1) { id nn } }",
            "{ items @stream(initialCount: 5) { id nn } }",
            "{ things @stream(initialCount: 1) { __typename ... on Other { id } } }",
            "{ nodes @stream { id ... on Other { label } } }",
            "{ s ... @defer { intsNN @stream(initialCount: 1) } }",
            "{ s ... @defer { itemsNN @stream(initialCount: 1) { id nn } } }",
        ] {
            chk_with(q, over);
        }
    }
}

#[test]
fn errors_and_null_propagation_inside_deferred_groups() {
    for over in [
        r#"{"item": {"id": "1", "nn": null, "name": "n"}}"#,
        r#"{"item": {"id": "1", "nn": "x", "childNN": {"id": "c", "nn": null}}}"#,
        r#"{"item": {"id": "1", "nn": "x", "childNN": null}}"#,
        r#"{"item": {"id": null, "nn": "x"}}"#,
        r#"{"item": {"id": "1", "nn": "x", "upper": 5, "color": "PINK", "n": 3000000000, "f": "NaN", "b": "yes"}}"#,
        r#"{"item": {"id": "1", "nn": "x", "syncNN": {"$err": "s"}, "asyncNN": {"$at": 2, "$v": null}}}"#,
        r#"{"item": {"id": "1", "nn": "x", "tagsNN": ["a", null], "itemsNN": [{"id": "z", "nn": null}]}}"#,
        r#"{"item": "not an object"}"#,
        r#"{"itemNN": null}"#,
        r#"{"itemNN": {"id": "1", "nn": null}}"#,
    ] {
        for q in [
            "{ item { id ... @defer { nn } } }",
            "{ item { id ... @defer { name nn } ... @defer { name } } }",
            "{ item { ... @defer { childNN { id nn } } } }",
            "{ item { ... @defer { childNN { id ... @defer { nn } } } } }",
            "{ item { ... @defer { id } ... @defer { childNN { nn } } } }",
            "{ item { id ... @defer { upper color n f b } } }",
            "{ item { id ... @defer { syncNN } ... @defer { asyncNN } } }",
            "{ item { id ... @defer { syncNN asyncNN } } }",
            "{ item { id ... @defer { tagsNN @stream(initialCount: 1) } } }",
            "{ item { id ... @defer { itemsNN @stream { id nn } } } }",
            "{ item { id nn ... @defer { name } } }",
            "{ itemNN { id ... @defer { nn } } }",
            "{ itemNN { id nn ... @defer { name ... @defer { syncNN } } } s }",
            "{ ... @defer { itemNN { nn } } s }",
            "{ ... @defer { itemNN { nn } } ... @defer { itemNN { id } } s }",
            // Propagation above the group cancels pending work below it.
            "{ item { nn ... @defer { name ... @defer { id } } } }",
            "{ item { nn childNN { ... @defer { name } } } s ... @defer { f1 } }",
            "{ item { nn tagsNN @stream(initialCount: 0) asyncTags @stream } }",
        ] {
            chk_with(q, over);
        }
    }
}

#[test]
fn cancelled_work_is_dropped_on_both_paths() {
    // A null bubbling above a stream drops its async item stream; a failed
    // fragment drops the async resolvers under it.
    let schema = schema();
    for (q, over) in [
        (
            "{ item { nn asyncTags @stream } }",
            r#"{"item": {"nn": null, "asyncTags": [{"$at": 9, "$v": "late"}]}}"#,
        ),
        (
            "{ itemNN { nn ... @defer { asyncName } } asyncInts @stream }",
            r#"{"itemNN": {"nn": null}}"#,
        ),
        (
            "{ s ... @defer { syncNN ... @defer { asyncField } } }",
            r#"{"syncNN": null, "asyncField": {"$at": 9, "$v": "x"}}"#,
        ),
        (
            "{ s ... @defer { asyncNN asyncList { id ... @defer { asyncName } } } }",
            r#"{"asyncNN": {"$at": 1, "$v": null}, "asyncList": {"$at": 6, "$v": [{"id": "1", "asyncName": {"$at": 8, "$v": "x"}}]}}"#,
        ),
    ] {
        let c = case_with(q, over);
        check(&schema, &c);
        for mode in [Mode::Eager, Mode::Lazy] {
            let (trace, _) = run(&schema, &c, false, mode, None);
            assert_eq!(trace.live_at_end, 0, "{q}");
        }
    }
}

#[test]
fn streams_inside_defers_and_defers_inside_stream_items() {
    for q in [
        "{ s ... @defer { ints @stream(initialCount: 1) } }",
        "{ s ... @defer { items @stream(initialCount: 1) { id ... @defer { name } } } }",
        "{ items @stream(initialCount: 1) { id ... @defer { name } } }",
        "{ items @stream(initialCount: 0) { ... @defer { id } ... @defer { name } } }",
        "{ items @stream(initialCount: 1) { id child { ... @defer { name } } } }",
        "{ items @stream(initialCount: 1) { id tags @stream(initialCount: 0) } }",
        "{ item { items @stream(initialCount: 1) { id items @stream { id } } } }",
        "{ item { ... @defer { items @stream { id ... @defer { nn } } } } }",
        "{ asyncItems @stream { id ... @defer { name asyncNN } } }",
        "{ asyncItems @stream(initialCount: 1) { id asyncTags @stream } }",
        "{ syncItems @stream(initialCount: 1) { id syncName } }",
        "{ syncItems @stream(initialCount: 1) { id ... @defer { syncName } } }",
        "{ item { asyncTags @stream(initialCount: 1) ... @defer { tags @stream } } }",
        "{ items @stream(initialCount: 1) { ...F } } fragment F on Item { id ... @defer { name } }",
    ] {
        chk(q);
    }
}

#[test]
fn aliases_duplicates_and_the_linear_collector_threshold() {
    let fields = |n: usize| -> String {
        (1..=n)
            .map(|i| format!("f{i}"))
            .collect::<Vec<_>>()
            .join(" ")
    };
    for n in [1, 11, 12, 13, 14, 20] {
        let fs = fields(n);
        for q in [
            format!("{{ {fs} ... @defer {{ s }} }}"),
            format!("{{ s ... @defer {{ {fs} }} }}"),
            format!("{{ {fs} ... @defer {{ {fs} }} }}"),
            format!("{{ s ... @defer {{ {fs} f1 f{n} }} }}"),
            format!("{{ s ... @defer {{ a: s b: s {fs} a: s }} ... @defer {{ b: s f{n} }} }}"),
            format!("query {{ ...F ...F @defer s }} fragment F on Query {{ {fs} }}"),
            format!(
                "query {{ ...F @defer ...G ...F }} fragment F on Query {{ {fs} }} fragment G on Query {{ s f1 }}"
            ),
            format!("{{ {fs} item {{ id ... @defer {{ name }} }} }}"),
            format!(
                "{{ item {{ id ... @defer {{ id name nn upper color n f b tags tagsNN nested child {{ id }} items {{ id }} }} }} {fs} }}"
            ),
        ] {
            chk(&q);
        }
    }
    // Fragments spread more than once, at several levels, with aliases.
    for q in [
        "query { item { ...A ...A child { ...A } } ... @defer { item { ...A } } } fragment A on Item { id x: name ...B } fragment B on Item { nn x: name }",
        "query { item { ...A @defer ...B @defer ...A } } fragment A on Item { id ...B } fragment B on Item { name }",
        "query { item { ... on Item { ...A } ... @defer { ...A ... on Item { ...A } } } } fragment A on Item { id name }",
        "{ item { n1: name n2: name ... @defer { n1: name n3: nn } } }",
    ] {
        chk(q);
    }
}

#[test]
fn typename_and_abstract_types() {
    for q in [
        "{ __typename ... @defer { __typename s } }",
        "{ item { __typename ... @defer { __typename id } } }",
        "{ thing { __typename ... on Item { id ... @defer { name } } ... on Other { label } } }",
        "{ thing { ... @defer { __typename ... on Item { name } } } }",
        "{ things @stream(initialCount: 1) { __typename ... on Item { name } } }",
        "{ nodes @stream { __typename id ... on Item { ... @defer { nn } } } }",
        "{ item { thing { ... on Other { ... @defer { label } } } } }",
        "{ s ... @defer { thing { __typename } nodes { id } } }",
    ] {
        chk(q);
        chk_with(
            q,
            r#"{"thing": {"__typename": "Bogus"}, "things": [{"id": 1}], "nodes": [{"__typename": "Query"}]}"#,
        );
    }
}

#[test]
fn if_literal_and_variable_and_labels() {
    let schema = schema();
    let qs = [
        "query($d: Boolean!) { s ... @defer(if: $d) { f1 } }",
        "query($d: Boolean = true) { s ... @defer(if: $d, label: \"L\") { f1 ... @defer(if: $d) { f2 } } }",
        "query($d: Boolean!) { ints @stream(if: $d, initialCount: 1) }",
        "query($d: Boolean!, $n: Int!) { ints @stream(if: $d, initialCount: $n) items @stream(initialCount: $n) { id } }",
        "query($d: Boolean!) { s ...F @defer(if: $d) } fragment F on Query { f1 }",
        "query($d: Boolean!) { item { id ... @defer(if: $d) { name } ... @skip(if: $d) { nn } ... @include(if: $d) { syncName } } }",
        "query($d: Boolean!) { item { id ... @defer { name @skip(if: $d) nn @include(if: $d) } } }",
    ];
    for q in qs {
        for d in [true, false] {
            for n in [0, 1, 3] {
                check(
                    &schema,
                    &case(q).var("d", Value::from(d)).var("n", Value::from(n)),
                );
            }
        }
    }
    for q in [
        "{ s ... @defer(if: false) { f1 } }",
        "{ s ... @defer(if: true) { f1 } }",
        "{ ints @stream(if: false, initialCount: 1) }",
        "{ s ... @defer(label: \"one\") { f1 } ... @defer(label: \"two\") { f2 } items @stream(label: \"three\", initialCount: 1) { id } }",
    ] {
        chk(q);
    }
    // A negative `initialCount` from a variable is a field error.
    check(
        &schema,
        &case("query($n: Int!) { s ints @stream(initialCount: $n) }").var("n", Value::from(-1)),
    );
    check(
        &schema,
        &case("query($n: Int!) { s ... @defer { ints @stream(initialCount: $n) } }")
            .var("n", Value::from(-2)),
    );
}

#[test]
fn mutations_and_operation_selection() {
    for q in [
        "mutation { first ... @defer { second } }",
        "mutation { ... @defer { first } asyncFirst second }",
        "mutation { asyncFirst ... @defer { asyncFirst first } }",
    ] {
        chk(q);
    }
    let schema = schema();
    let doc = "query A { s ... @defer { f1 } } query B { s f1 } mutation C { first ... @defer { second } }";
    for op in ["A", "B", "C"] {
        check(&schema, &case(doc).op(op));
    }
}

#[test]
fn unvalidated_requests() {
    let schema = schema();
    for q in [
        "{ s ... @defer { f1 unknown } }",
        "{ s ... @defer { f1 } ... @defer { f1: s } }",
        "{ item { id ... @defer { id: name } } }",
        "{ ints @stream(initialCount: 1) ints @stream(initialCount: 2) }",
        "{ s @stream ... @defer { f1 } }",
        "{ item @stream(initialCount: 0) { id } }",
        "{ s ... @defer(label: \"a\") { f1 } ... @defer(label: \"a\") { f2 } }",
    ] {
        let mut c = case(q);
        c.validate = false;
        check(&schema, &c);
    }
}

// ---------------------------------------------------------------------------
// Eligibility edges: instrumentation, request registries, depth
// ---------------------------------------------------------------------------

#[test]
fn request_registry_resolvers_disable_the_resolver_free_group() {
    // A resolver in the request registry (not the schema) for a deferred
    // field: the group is not resolver-free.
    let schema = schema();
    let mut c = case("{ s ... @defer { f1 item { name } } }");
    let world_independent = |c: &Case, force: bool| -> (Vec<String>, Arc<IncrementalPathProbe>) {
        let mut request = ExecutionRequest::new(c.query.clone());
        request.root_value = c.root.clone();
        let mut reg = artemis_core::ResolverRegistry::new();
        reg.register_sync_resolver("Query", "f1", |_| Ok(Value::from("from request")));
        reg.register_sync_resolver("Item", "name", |_| Ok(Value::from("request name")));
        request.resolvers = Some(Arc::new(reg));
        let probe = Arc::new(if force {
            IncrementalPathProbe::force_general()
        } else {
            IncrementalPathProbe::observe()
        });
        request.data.insert_arc(Arc::clone(&probe));
        (collect(&schema, request), probe)
    };
    let (fast, probe) = world_independent(&c, false);
    let (general, _) = world_independent(&c, true);
    assert_eq!(fast, general);
    assert!(fast.iter().any(|p| p.contains("from request")), "{fast:?}");
    assert_eq!(probe.taken(FastPath::InlineGroup), 0);
    c.query = "{ s ... @defer { f1 } }".to_owned();
    let (fast, probe) = world_independent(&c, false);
    let (general, _) = world_independent(&c, true);
    assert_eq!(fast, general);
    assert_eq!(probe.taken(FastPath::SingleLeafGroup), 1);
}

fn collect(schema: &Schema, request: ExecutionRequest) -> Vec<String> {
    let world = harness_world();
    let mut request = request;
    request.data.insert(world);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(async {
        match execute_incremental(schema, request).await {
            Err(r) => vec![harness::render(&r)],
            Ok(mut stream) => {
                let mut out = Vec::new();
                while let Some(p) = stream.next().await {
                    out.push(harness::render(&p));
                }
                out
            }
        }
    })
}

fn harness_world() -> harness::World {
    let world = harness::World::default();
    world.release_all();
    world
}

/// Records every hook: they must open and close once per execution unit
/// on both paths.
#[derive(Default)]
struct Hooks {
    log: std::sync::Mutex<Vec<String>>,
}

impl artemis_core::Instrumentation for Hooks {
    fn on_execute_start(&self, info: &artemis_core::ExecutionInfo<'_>) {
        self.log
            .lock()
            .unwrap()
            .push(format!("start {:?}", info.execution_id));
    }
    fn on_execute_end(
        &self,
        info: &artemis_core::ExecutionInfo<'_>,
        _response: &mut ExecutionResponse,
    ) {
        self.log
            .lock()
            .unwrap()
            .push(format!("end {:?}", info.execution_id));
    }
    fn on_execute_cancelled(&self, info: &artemis_core::ExecutionInfo<'_>) {
        self.log
            .lock()
            .unwrap()
            .push(format!("cancelled {:?}", info.execution_id));
    }
    fn on_field_start(
        &self,
        ctx: &artemis_core::FieldInstrumentationContext<'_>,
    ) -> Option<Box<dyn std::any::Any + Send>> {
        self.log
            .lock()
            .unwrap()
            .push(format!("field {:?} {:?}", ctx.execution_id, ctx.path));
        None
    }
    fn on_field_end(
        &self,
        ctx: &artemis_core::FieldInstrumentationContext<'_>,
        _state: Option<Box<dyn std::any::Any + Send>>,
        result: Result<&Value, &artemis_core::GraphQLError>,
    ) {
        self.log.lock().unwrap().push(format!(
            "fieldend {:?} {:?} {}",
            ctx.execution_id,
            ctx.path,
            result.is_ok()
        ));
    }
}

/// Hook log with execution ids replaced by their order of first
/// appearance; panics unless each unit starts once and ends or is
/// cancelled once, with its field hooks in between.
fn normalise_hooks(log: &[String]) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    let mut open: Vec<String> = Vec::new();
    let mut closed: Vec<String> = Vec::new();
    let mut out = Vec::new();
    for line in log {
        let mut parts = line.splitn(3, ' ');
        let kind = parts.next().unwrap();
        let id = parts.next().unwrap().to_owned();
        let rest = parts.next().unwrap_or("");
        let n = ids.iter().position(|i| *i == id).unwrap_or_else(|| {
            ids.push(id.clone());
            ids.len() - 1
        });
        match kind {
            "start" => {
                assert!(
                    !open.contains(&id) && !closed.contains(&id),
                    "unit started twice: {log:?}"
                );
                open.push(id.clone());
            }
            "end" | "cancelled" => {
                assert!(open.contains(&id), "unit closed without start: {log:?}");
                open.retain(|i| *i != id);
                assert!(!closed.contains(&id), "unit closed twice: {log:?}");
                closed.push(id.clone());
            }
            _ => assert!(open.contains(&id), "field hook outside its unit: {log:?}"),
        }
        out.push(format!("{kind} #{n} {rest}"));
    }
    assert!(open.is_empty(), "units never closed: {log:?}");
    out
}

/// With instrumentation every fast path is off: the hooks are the general
/// executor's on both runs (and pinned to open/close once per unit).
#[test]
fn instrumentation_disables_every_fast_path_and_hooks_balance() {
    let schema = schema();
    for q in [
        "{ s ... @defer { f1 } }",
        "{ s ... @defer { syncField } }",
        "{ ints @stream(initialCount: 1) items @stream { id } }",
        "{ asyncInts @stream asyncItems @stream(initialCount: 1) { id } }",
        "{ intsNN @stream(initialCount: 1) }",
        "{ item { nn ... @defer { name } } }",
    ] {
        for over in [r"{}", r#"{"intsNN": [1, null, 3], "item": {"nn": null}}"#] {
            let mut logs = Vec::new();
            for force in [false, true] {
                let hooks = Arc::new(Hooks::default());
                let c = case_with(q, over);
                let world = harness_world();
                let mut request = c.request(&world);
                request.instrumentations.push(hooks.clone());
                let probe = Arc::new(if force {
                    IncrementalPathProbe::force_general()
                } else {
                    IncrementalPathProbe::observe()
                });
                request.data.insert_arc(Arc::clone(&probe));
                let rt = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap();
                let payloads = rt.block_on(async {
                    let mut stream = execute_incremental(&schema, request).await.unwrap();
                    let mut out = Vec::new();
                    while let Some(p) = stream.next().await {
                        out.push(harness::render(&p));
                    }
                    out
                });
                // The inline paths (no unit, no hooks) are off. Compiled item
                // plans run instrumented (their field hooks are compared
                // below), and sharing the root value is not a code path.
                let t = Taken::of(&probe);
                for p in [
                    FastPath::InlineStreamBatch,
                    FastPath::LeafItems,
                    FastPath::InlineGroup,
                    FastPath::SingleLeafGroup,
                ] {
                    assert_eq!(t.get(p), 0, "instrumented {q} took {p:?}");
                }
                let log = hooks.log.lock().unwrap().clone();
                logs.push((payloads, normalise_hooks(&log)));
            }
            assert_eq!(logs[0], logs[1], "{q}");
        }
    }
}

// ---------------------------------------------------------------------------
// `saw_incremental`
// ---------------------------------------------------------------------------

/// The validation shortcut that skips the incremental analysis: the
/// directive only in an unused fragment, only behind `if: false`, only in
/// another operation, in a subscription.
#[test]
fn saw_incremental_shortcut_matches_the_analysis() {
    let schema = schema();
    let cases = [
        (
            "query A { s } query B { s ... @defer { f1 } }",
            Some("A"),
            true,
        ),
        (
            "query A { s } query B { s ... @defer { f1 } }",
            Some("B"),
            true,
        ),
        (
            "query A { s ...F } query B { s ...G } fragment F on Query { f1 } fragment G on Query { ... @defer { f2 } }",
            Some("A"),
            true,
        ),
        (
            "query A { s ...F } query B { s ...G } fragment F on Query { f1 } fragment G on Query { ... @defer { f2 } }",
            Some("B"),
            true,
        ),
        (
            "{ s ... @defer(if: false) { f1 } ints @stream(if: false) }",
            None,
            true,
        ),
        (
            "{ s ... @skip(if: true) { ... @defer { f1 } } }",
            None,
            true,
        ),
        (
            "{ s ...F } fragment F on Query { f1 ... @defer { f2 } }",
            None,
            true,
        ),
        ("{ s f1 }", None, true),
        ("{ s ... { f1 } }", None, true),
        ("{ s ... @include(if: true) { f1 } }", None, true),
        (
            "{ s ...F } fragment F on Query { f1 } fragment U on Query { ... @defer { f2 } }",
            None,
            false,
        ),
    ];
    for (q, op, valid) in cases {
        let mut c = case(q);
        if let Some(op) = op {
            c = c.op(op);
        }
        check(&schema, &c);
        // Without validation (`saw_incremental` unknown) the result is the
        // same too.
        let mut unvalidated = c.clone();
        unvalidated.validate = false;
        check(&schema, &unvalidated);
        // An operation without an active directive gives `execute`'s
        // response, byte for byte.
        let (trace, _) = run(&schema, &c, false, Mode::Lazy, None);
        if valid && !q.contains("@defer {") && !q.contains("...G") {
            let world = harness_world();
            let rt = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let plain = rt.block_on(execute(&schema, c.request(&world)));
            let payloads = trace.payloads.unwrap();
            assert_eq!(payloads, vec![harness::render(&plain)], "{q}");
        }
    }
    // A subscription document whose directive is only in the subscription:
    // `execute_incremental` refuses the subscription on both paths.
    let sub_schema = SchemaBuilder::new()
        .add_sdl("type Query { s: String } type Subscription { tick: String }")
        .incremental_delivery(true)
        .build()
        .unwrap();
    for (q, op) in [
        (
            "subscription S { tick ... @defer(if: false) { tick } } query Q { s }",
            "Q",
        ),
        (
            "subscription S { tick ... @defer(if: false) { tick } } query Q { s }",
            "S",
        ),
        (
            "subscription S { ...F } query Q { s } fragment F on Subscription { tick @skip(if: true) ... @defer(if: false) { tick } }",
            "Q",
        ),
    ] {
        check(&sub_schema, &Case::new(q, r#"{"s": "x"}"#).op(op));
    }
}

/// Every async resolver future and item stream created by `harness` is
/// dropped once the stream is dropped in every phase, on both paths.
#[test]
fn dropping_the_stream_in_every_phase_releases_everything() {
    let schema = schema();
    for q in [
        "{ s ... @defer { asyncField asyncNN } asyncInts @stream asyncItems @stream { id ... @defer { asyncName } } }",
        "{ item { asyncTags @stream ... @defer { asyncName ... @defer { asyncNN } } } }",
    ] {
        let c = case(q);
        for mode in [Mode::Eager, Mode::Lazy] {
            for force in [false, true] {
                let (full, _) = run(&schema, &c, force, mode, None);
                let n = full.payloads.as_ref().unwrap().len();
                for stop in 0..=n {
                    let (t, _) = run(&schema, &c, force, mode, Some(stop));
                    assert_eq!(t.live_at_end, 0, "{q} {mode:?} stop {stop} force {force}");
                }
            }
        }
    }
}

/// The resolver call count is part of every comparison; here it is pinned
/// for a stream whose items fail: every item is completed on both paths
/// (the general executor completes the whole list).
#[test]
fn every_item_of_a_failing_list_is_completed() {
    let schema = schema();
    let c = case_with(
        "{ syncItemsNN @stream(initialCount: 3) { id syncName nn } }",
        r#"{"syncItemsNN": [{"id": "1", "nn": null, "syncName": "a"}, {"id": "2", "nn": "x", "syncName": "b"}, {"id": "3", "nn": null, "syncName": "c"}]}"#,
    );
    check(&schema, &c);
    let (t, _) = run(&schema, &c, false, Mode::Lazy, None);
    assert_eq!(t.calls, 4, "{t:?}"); // the list resolver and three items
}
