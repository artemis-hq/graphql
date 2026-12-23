//! Regression tests for divergences between the incremental fast paths of
//! PR #42 and the general incremental executor, found by
//! `incremental_equivalence.rs`. Each test runs the request on the fast
//! paths and forced onto the general path
//! (`IncrementalPathProbe::force_general`) and pins the payloads.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::incremental::__private::{FastPath, IncrementalPathProbe};
use artemis_core::{ExecutionRequest, Schema, SchemaBuilder, Value, execute, execute_incremental};

async fn payloads(
    schema: &Schema,
    query: &str,
    root: &str,
    force: bool,
) -> (Vec<String>, Arc<IncrementalPathProbe>) {
    let mut request = ExecutionRequest::new(query);
    request.root_value = Value::from_json(root).unwrap();
    let probe = Arc::new(if force {
        IncrementalPathProbe::force_general()
    } else {
        IncrementalPathProbe::observe()
    });
    request.data.insert_arc(Arc::clone(&probe));
    let mut stream = execute_incremental(schema, request).await.unwrap();
    let mut out = Vec::new();
    while let Some(p) = stream.next().await {
        out.push(p.to_json_string());
    }
    (out, probe)
}

/// Divergence 1: a list completed with a `CompiledItemPlan` stopped at the
/// first non-null item that failed, so the errors of the later items (and
/// their resolver calls) were missing. The general incremental executor and
/// `execute` complete every item of the list and report every error.
#[tokio::test]
async fn divergence_1_compiled_items_complete_every_item_of_a_failing_list() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let schema = SchemaBuilder::new()
        .add_sdl("type Item { id: ID nn: String! r: String } type Query { ints: [Int!] items: [Item!] s: String }")
        .incremental_delivery(true)
        .sync_resolver("Item", "r", move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(Value::from("r"))
        })
        .build()
        .unwrap();
    let root = r#"{"s": "s", "ints": [1, null, 3, "x", 5],
        "items": [{"id": "1", "nn": "a"}, {"id": "2", "nn": null}, {"id": "3", "nn": "c"}, {"id": "4", "nn": null}]}"#;
    let cases = [
        // Initial items only (`initialCount` beyond the list): leaf plan.
        (
            "{ s ints @stream(initialCount: 9) }",
            r#"{"errors":[{"message":"Cannot return null for non-nullable field Query.ints.","locations":[{"line":1,"column":5}],"path":["ints",1]},{"message":"Int cannot represent non-integer value: \"x\"","locations":[{"line":1,"column":5}],"path":["ints",3]}],"data":{"s":"s","ints":null}}"#,
        ),
        // Object plan with a resolver per item.
        (
            "{ s items @stream(initialCount: 9) { id nn r } }",
            r#"{"errors":[{"message":"Cannot return null for non-nullable field Item.nn.","locations":[{"line":1,"column":41}],"path":["items",1,"nn"]},{"message":"Cannot return null for non-nullable field Item.nn.","locations":[{"line":1,"column":41}],"path":["items",3,"nn"]}],"data":{"s":"s","items":null}}"#,
        ),
    ];
    for (query, expected) in cases {
        calls.store(0, Ordering::SeqCst);
        let (fast, probe) = payloads(&schema, query, root, false).await;
        let fast_calls = calls.swap(0, Ordering::SeqCst);
        let (general, _) = payloads(&schema, query, root, true).await;
        let general_calls = calls.swap(0, Ordering::SeqCst);
        assert!(probe.taken(FastPath::CompiledItems) > 0, "{query}");
        assert_eq!(general, [expected], "{query}");
        assert_eq!(fast, general, "{query}");
        assert_eq!(fast_calls, general_calls, "{query}");
        // The same errors as `execute` without the directive.
        // Spaces keep the error locations.
        let plain = query.replace("@stream(initialCount: 9)", &" ".repeat(24));
        let mut request = ExecutionRequest::new(plain);
        request.root_value = Value::from_json(root).unwrap();
        assert_eq!(execute(&schema, request).await.to_json_string(), expected);
    }
    // A stream batch: the later items' errors are dropped (the stream ends
    // at the first failure) on both paths, but every item is completed.
    let query = "{ s items @stream(initialCount: 1) { id nn r } }";
    calls.store(0, Ordering::SeqCst);
    let (fast, _) = payloads(&schema, query, root, false).await;
    let fast_calls = calls.swap(0, Ordering::SeqCst);
    let (general, _) = payloads(&schema, query, root, true).await;
    let general_calls = calls.swap(0, Ordering::SeqCst);
    assert_eq!(fast, general);
    assert_eq!((fast_calls, general_calls), (4, 4));
}

/// Divergence 2: list items off the spine were completed one boxed future
/// at a time on the general incremental path, so a suspended item's errors
/// came before the synchronous errors of the items after it. `execute` and
/// the compiled item plan complete every item as far as it goes first, then
/// the suspended ones: the error order differed between the two paths (and
/// between the general path and `execute`). The general path now completes
/// such items as `execute` does.
#[tokio::test]
async fn divergence_2_general_path_orders_item_errors_like_execute() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Item { a: String b: Int } type Query { items: [Item] s: String }")
        .incremental_delivery(true)
        .async_resolver("Item", "a", |_| async {
            Err(artemis_core::FieldError::new("async a"))
        })
        .build()
        .unwrap();
    let root = r#"{"s": "s", "items": [{"b": "x"}, {"b": "y"}]}"#;
    let expected = r#"{"errors":[{"message":"Int cannot represent non-integer value: \"x\"","locations":[{"line":1,"column":43}],"path":["items",0,"b"]},{"message":"Int cannot represent non-integer value: \"y\"","locations":[{"line":1,"column":43}],"path":["items",1,"b"]},{"message":"async a","locations":[{"line":1,"column":41}],"path":["items",0,"a"]},{"message":"async a","locations":[{"line":1,"column":41}],"path":["items",1,"a"]}],"data":{"s":"s","items":[{"a":null,"b":null},{"a":null,"b":null}]}}"#;
    let query = "{ s items @stream(initialCount: 9) {    a b } }";
    let (fast, _) = payloads(&schema, query, root, false).await;
    let (general, _) = payloads(&schema, query, root, true).await;
    assert_eq!(fast, [expected]);
    assert_eq!(general, [expected]);
    let mut request = ExecutionRequest::new(
        query.replace("@stream(initialCount: 9)", "                        "),
    );
    request.root_value = Value::from_json(root).unwrap();
    assert_eq!(execute(&schema, request).await.to_json_string(), expected);
}

/// Divergence 3: `run_pure_detached_items` awaited ALL Stage-1 detached
/// resolver futures before running Stage-2 `complete_detached_field_step` on
/// any of them, delaying earlier-resolving items' errors (and Stage-2 child
/// work) until the slowest item in the batch finished. The general incremental
/// executor (`complete_delegated_items`), multi-pending lists, mixed detached
/// lists, `@defer` spine lists, and sibling async fields all complete each
/// item as soon as its own Stage-1 future resolves.
#[test]
fn divergence_3_detached_stream_items_match_general_completion_order() {
    use crate::harness::{Case, Kind, Mode, check, run, wire};

    let b = SchemaBuilder::new()
        .add_sdl(
            r"
            type O1 { f0: [ID]! }
            type Query {
                f15: [O1]
                other: [ID]!
            }
            ",
        )
        .incremental_delivery(true);
    let b = wire(b, "O1", "f0", Kind::Async);
    let schema = wire(b, "Query", "other", Kind::Async).build().unwrap();

    // 1. Exact minimised case from `ARTEMIS_INCR_DIFF_SEED=0x2222bbcc`:
    //    item 0 resolves at tick 2, item 1 resolves at tick 0, both fail with
    //    non-null error on `O1.f0`.
    let minimised = Case::new(
        r#"query Q($no: Boolean!, $cnt: Int!) { ... on Query { a14: f15 @stream(initialCount: $cnt, label: "L4") @skip(if: $no) { a15: f0 } } }"#,
        r#"{"f15":[{"f0":{"$at":2}},{}]}"#,
    )
    .var("no", Value::Boolean(false))
    .var("cnt", Value::Int(2));
    let taken = check(&schema, &minimised);
    assert!(taken.get(FastPath::CompiledItems) > 0);
    // Pin completion order on `Mode::Eager`: item 1 (tick 0) before item 0 (tick 2).
    let (eager_fast, _) = run(&schema, &minimised, false, Mode::Eager, None);
    let first_json = eager_fast.payloads.unwrap()[0]
        .lines()
        .next()
        .unwrap()
        .to_owned();
    let idx_1 = first_json.find(r#"["a14",1,"a15"]"#).unwrap();
    let idx_0 = first_json.find(r#"["a14",0,"a15"]"#).unwrap();
    assert!(
        idx_1 < idx_0,
        "expected item 1 (tick 0) before item 0 (tick 2): {first_json}"
    );

    // 2. Sibling field failing at tick 1 between item 1 (tick 0) and item 0
    //    (tick 2), reproducing the unminimised `0x2222bbcc` interleaving.
    let interleaved = Case::new(
        r#"query Q($cnt: Int!) { other a14: f15 @stream(initialCount: $cnt, label: "L4") { a15: f0 } }"#,
        r#"{"other":{"$at":1},"f15":[{"f0":{"$at":2}},{}]}"#,
    )
    .var("cnt", Value::Int(2));
    let taken = check(&schema, &interleaved);
    assert!(taken.get(FastPath::CompiledItems) > 0);

    // 3. Nearby matrix: `initialCount` 0, 1, and 2 across:
    //    - item 0 slower than item 1, both failing
    //    - item 1 slower than item 0, both failing
    //    - item 0 failing while item 1 succeeds (either resolution order)
    //    - item 0 succeeding while item 1 fails (either resolution order)
    //    - both succeeding (either resolution order)
    let roots = [
        r#"{"f15":[{"f0":{"$at":2}},{}]}"#,
        r#"{"f15":[{},{"f0":{"$at":2}}]}"#,
        r#"{"f15":[{"f0":{"$at":2}},{"f0":{"$at":0,"$v":["ok"]}}]}"#,
        r#"{"f15":[{"f0":{"$at":0}},{"f0":{"$at":2,"$v":["ok"]}}]}"#,
        r#"{"f15":[{"f0":{"$at":2,"$v":["ok"]}},{"f0":{"$at":0}}]}"#,
        r#"{"f15":[{"f0":{"$at":0,"$v":["ok"]}},{"f0":{"$at":2}}]}"#,
        r#"{"f15":[{"f0":{"$at":2,"$v":["a"]}},{"f0":{"$at":0,"$v":["b"]}}]}"#,
    ];
    let query =
        r#"query Q($cnt: Int!) { a14: f15 @stream(initialCount: $cnt, label: "L4") { a15: f0 } }"#;
    for cnt in [0, 1, 2] {
        for root in roots {
            let case = Case::new(query, root).var("cnt", Value::Int(cnt));
            let taken = check(&schema, &case);
            assert!(
                taken.get(FastPath::CompiledItems) > 0,
                "expected CompiledItems fast path for cnt={cnt} root={root}"
            );
        }
    }
}
