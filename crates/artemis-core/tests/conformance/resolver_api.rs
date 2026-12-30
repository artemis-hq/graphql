//! Public-API tests for `OwnedResolveContext`, `RequestData`, `TypedObject` downcasting,
//! `SyncFieldResolver`, `DetachedCoreFieldResolver`, and default type resolvers
//! (moved out of `src/resolver.rs`).

mod owned_resolve_context_tests {
    use artemis_core::*;
    use artemis_core::{ExecutionRequest, SchemaBuilder, execute};
    #[allow(unused_imports)]
    use std::any::Any;
    #[allow(unused_imports)]
    use std::borrow::Cow;
    #[allow(unused_imports)]
    use std::future::Future;
    #[allow(unused_imports)]
    use std::pin::Pin;
    #[allow(unused_imports)]
    use std::sync::Arc;
    #[allow(unused_imports)]
    use std::task::{Context, Poll};

    struct InspectOwnedResolver;

    impl FieldResolver for InspectOwnedResolver {
        fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            ResolveFuture::err(FieldError::new("expected resolve_owned"))
        }

        fn resolve_owned<'a>(
            &'a self,
            ctx: &mut Option<OwnedResolveContext<'a>>,
        ) -> Option<ResolveFuture<'a>> {
            let ctx = ctx.take()?;
            Some(ResolveFuture::pending(async move {
                let tag = ctx
                    .arg_value("tag")
                    .and_then(Value::as_str)
                    .unwrap_or("none")
                    .to_owned();
                let arg_count = ctx.arguments().len();
                let path_str = ctx
                    .path()
                    .iter()
                    .map(|seg| match seg {
                        PathSegment::Field(s) => s.clone(),
                        PathSegment::Index(i) => i.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join(".");
                let via_rctx = ctx.as_resolve_context().path.len();
                assert_eq!(via_rctx, ctx.path().len());
                Ok(ResolvedValue::new(Value::String(format!(
                    "{path_str}|{tag}|{arg_count}"
                ))))
            }))
        }
    }

    struct BorrowedFallbackResolver;

    impl FieldResolver for BorrowedFallbackResolver {
        fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            ResolveFuture::pending(async move {
                let path_str = ctx
                    .path
                    .iter()
                    .map(|seg| match seg {
                        PathSegment::Field(s) => s.clone(),
                        PathSegment::Index(i) => i.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join(".");
                let n = ctx.arg_value("n").and_then(Value::as_i64).unwrap_or(-1);
                Ok(ResolvedValue::new(Value::String(format!("{path_str}|{n}"))))
            })
        }
    }

    #[tokio::test]
    async fn owned_resolve_context_args_aliases_depths_and_fallback() {
        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                type Query {
                    items: [L1!]!
                    fb(n: Int): String!
                }
                type L1 {
                    leaf(tag: String): String!
                    child: L2!
                }
                type L2 {
                    leaf(tag: String): String!
                    child: L3!
                }
                type L3 {
                    leaf(tag: String): String!
                }
                ",
            )
            .sync_resolver("Query", "items", |_| {
                Ok(Value::List(vec![Value::object([(
                    "child",
                    Value::object([("child", Value::empty_object())]),
                )])]))
            })
            .resolver_impl("L1", "leaf", InspectOwnedResolver)
            .resolver_impl("L2", "leaf", InspectOwnedResolver)
            .resolver_impl("L3", "leaf", InspectOwnedResolver)
            .resolver_impl("Query", "fb", BorrowedFallbackResolver)
            .build()
            .unwrap();

        // Exercises depth 3 (inline), depth 4 (inline with parent_path cap 3),
        // depth 5 (heap spill), alias in path(), empty & non-empty arguments,
        // and fallback when `resolve_owned` returns `None`.
        let query = r#"{
            items {
                d3: leaf
                child {
                    d4: leaf(tag: "ok")
                    child {
                        d5: leaf(tag: "deep")
                    }
                }
            }
            aliasedFb: fb(n: 42)
        }"#;
        let resp = execute(&schema, ExecutionRequest::new(query)).await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"items":[{"d3":"items.0.d3|none|0","child":{"d4":"items.0.child.d4|ok|1","child":{"d5":"items.0.child.child.d5|deep|1"}}}],"aliasedFb":"aliasedFb|42"}}"#
        );
    }

    #[tokio::test]
    async fn owned_and_borrowed_context_data_and_local_accessors() {
        #[derive(Debug, PartialEq, Eq)]
        struct Svc(&'static str);
        #[derive(Debug, PartialEq, Eq)]
        struct DirectSvc(u32);
        #[derive(Debug, PartialEq, Eq)]
        struct Tag(&'static str);
        #[derive(Debug, PartialEq, Eq)]
        struct DirectTag(u32);

        struct CheckOwnedAccessors {
            svc: Arc<Svc>,
            tag: Arc<Tag>,
        }

        impl FieldResolver for CheckOwnedAccessors {
            fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
                ResolveFuture::err(FieldError::new("expected resolve_owned"))
            }

            fn resolve_owned<'a>(
                &'a self,
                ctx: &mut Option<OwnedResolveContext<'a>>,
            ) -> Option<ResolveFuture<'a>> {
                let ctx = ctx.take()?;
                let expected_svc = Arc::clone(&self.svc);
                let expected_tag = Arc::clone(&self.tag);
                Some(ResolveFuture::pending(async move {
                    assert_eq!(ctx.data_opt::<Svc>(), Some(&Svc("wrapped-svc")));
                    assert!(Arc::ptr_eq(
                        &ctx.data_arc::<Svc>().expect("svc arc"),
                        &expected_svc
                    ));
                    assert_eq!(ctx.data_opt::<DirectSvc>(), Some(&DirectSvc(7)));
                    assert_eq!(ctx.data_arc::<DirectSvc>().as_deref(), Some(&DirectSvc(7)));
                    assert_eq!(ctx.local_opt::<Tag>(), Some(&Tag("wrapped-tag")));
                    assert!(Arc::ptr_eq(
                        &ctx.local_arc::<Tag>().expect("tag arc"),
                        &expected_tag
                    ));
                    assert_eq!(ctx.local_opt::<DirectTag>(), Some(&DirectTag(9)));
                    assert_eq!(ctx.local_arc::<DirectTag>().as_deref(), Some(&DirectTag(9)));
                    Ok(ResolvedValue::new(Value::from("owned-ok")))
                }))
            }
        }

        let svc = Arc::new(Svc("wrapped-svc"));
        let tag = Arc::new(Tag("wrapped-tag"));
        let svc_check = Arc::clone(&svc);
        let tag_check = Arc::clone(&tag);

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { owned: String! borrowed: String! }")
            .resolver_impl(
                "Query",
                "owned",
                CheckOwnedAccessors {
                    svc: Arc::clone(&svc),
                    tag: Arc::clone(&tag),
                },
            )
            .sync_resolver("Query", "borrowed", move |ctx| {
                assert_eq!(ctx.data_opt::<Svc>(), Some(&Svc("wrapped-svc")));
                assert!(Arc::ptr_eq(
                    &ctx.data_arc::<Svc>().expect("svc arc"),
                    &svc_check
                ));
                assert_eq!(ctx.data_opt::<DirectSvc>(), Some(&DirectSvc(7)));
                assert_eq!(ctx.local_opt::<Tag>(), Some(&Tag("wrapped-tag")));
                assert!(Arc::ptr_eq(
                    &ctx.local_arc::<Tag>().expect("tag arc"),
                    &tag_check
                ));
                assert_eq!(ctx.local_opt::<DirectTag>(), Some(&DirectTag(9)));
                Ok(Value::from("borrowed-ok"))
            })
            .build()
            .unwrap();

        let req = ExecutionRequest::new("{ owned borrowed }")
            .data(svc)
            .data(DirectSvc(7))
            .local(tag)
            .local(DirectTag(9));
        let resp = execute(&schema, req).await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"owned":"owned-ok","borrowed":"borrowed-ok"}}"#
        );
    }
}

mod request_data_tests {
    use artemis_core::*;
    #[allow(unused_imports)]
    use std::any::Any;
    #[allow(unused_imports)]
    use std::borrow::Cow;
    #[allow(unused_imports)]
    use std::future::Future;
    #[allow(unused_imports)]
    use std::pin::Pin;
    #[allow(unused_imports)]
    use std::sync::Arc;
    #[allow(unused_imports)]
    use std::task::{Context, Poll};

    #[derive(Debug, PartialEq, Eq)]
    struct Svc(u32);

    struct Pad<const N: usize>;

    fn fill_past_threshold(data: &mut RequestData) {
        data.insert(Pad::<0>)
            .insert(Pad::<1>)
            .insert(Pad::<2>)
            .insert(Pad::<3>)
            .insert(Pad::<4>)
            .insert(Pad::<5>)
            .insert(Pad::<6>)
            .insert(Pad::<7>)
            .insert(Pad::<8>)
            .insert(Pad::<9>)
            .insert(Pad::<10>)
            .insert(Pad::<11>)
            .insert(Pad::<12>);
        assert!(data.len() > 12); // > map::INDEX_THRESHOLD
    }

    #[test]
    fn len_is_empty_contains_and_wrapped_arc_fallback_small_and_large() {
        for large in [false, true] {
            let mut data = RequestData::new();
            assert!(data.is_empty());
            assert_eq!(data.len(), 0);
            assert!(!data.contains::<Svc>());
            assert_eq!(data.get::<Svc>(), None);
            assert!(data.get_arc::<Svc>().is_none());

            if large {
                fill_past_threshold(&mut data);
            }
            let base_len = data.len();

            let svc = Arc::new(Svc(42));
            data.insert(Arc::clone(&svc));
            assert!(!data.is_empty());
            assert_eq!(data.len(), base_len + 1);
            assert!(data.contains::<Svc>());
            assert!(data.contains::<Arc<Svc>>());
            assert_eq!(data.get::<Svc>(), Some(&Svc(42)));
            let got_arc = data.get_arc::<Svc>().expect("wrapped arc found");
            assert!(Arc::ptr_eq(&got_arc, &svc));
            let got_explicit_arc = data.get::<Arc<Svc>>().expect("explicit Arc<Svc>");
            assert!(Arc::ptr_eq(got_explicit_arc, &svc));

            // Cloned RequestData exercises the Arc::try_unwrap fallback inside remove.
            let mut cloned = data.clone();
            let removed_cloned = cloned.remove::<Svc>().expect("removed inner arc");
            assert!(Arc::ptr_eq(&removed_cloned, &svc));
            assert_eq!(cloned.len(), base_len);
            assert!(!cloned.contains::<Svc>());

            // Unique owner unwraps cleanly and returns the exact same inner Arc.
            let removed = data.remove::<Svc>().expect("removed inner arc");
            assert!(Arc::ptr_eq(&removed, &svc));
            assert_eq!(data.len(), base_len);
            assert!(!data.contains::<Svc>());
        }
    }

    #[test]
    fn direct_entry_takes_precedence_over_wrapped_arc_in_both_orders_and_sizes() {
        for large in [false, true] {
            for direct_first in [false, true] {
                let mut data = RequestData::new();
                if large {
                    fill_past_threshold(&mut data);
                }
                let wrapped = Arc::new(Svc(1));
                let direct = Arc::new(Svc(2));
                if direct_first {
                    data.insert_arc(Arc::clone(&direct))
                        .insert(Arc::clone(&wrapped));
                } else {
                    data.insert(Arc::clone(&wrapped))
                        .insert_arc(Arc::clone(&direct));
                }

                assert!(data.contains::<Svc>());
                assert_eq!(data.get::<Svc>(), Some(&Svc(2)));
                assert!(Arc::ptr_eq(&data.get_arc::<Svc>().unwrap(), &direct));
                // Explicit Arc<Svc> lookup still finds the wrapped entry.
                assert!(Arc::ptr_eq(data.get::<Arc<Svc>>().unwrap(), &wrapped));

                // Removing Svc returns the direct entry and leaves no wrapped
                // Arc<Svc> behind for a later lookup to resurrect.
                let removed = data.remove::<Svc>().expect("direct removed");
                assert!(Arc::ptr_eq(&removed, &direct));
                assert!(!data.contains::<Svc>());
                assert!(data.get::<Svc>().is_none());
                assert!(data.get_arc::<Svc>().is_none());
                assert!(data.remove::<Svc>().is_none());
            }
        }
    }

    #[test]
    fn insert_arc_is_not_matched_as_nested_arc() {
        let mut data = RequestData::new();
        let svc = Arc::new(Svc(99));
        data.insert_arc(Arc::clone(&svc));
        assert!(data.contains::<Svc>());
        assert!(!data.contains::<Arc<Svc>>());
        assert_eq!(data.get::<Arc<Svc>>(), None);
        assert!(Arc::ptr_eq(&data.get_arc::<Svc>().unwrap(), &svc));
    }
}

mod parent_downcast_tests {
    use artemis_core::*;
    use artemis_core::{ExecutionRequest, SchemaBuilder, execute};
    #[allow(unused_imports)]
    use std::any::Any;
    #[allow(unused_imports)]
    use std::borrow::Cow;
    #[allow(unused_imports)]
    use std::future::Future;
    #[allow(unused_imports)]
    use std::pin::Pin;
    #[allow(unused_imports)]
    use std::sync::Arc;
    #[allow(unused_imports)]
    use std::task::{Context, Poll};

    #[derive(Debug, PartialEq, Eq)]
    struct ParentA {
        id: String,
        secret: u32,
    }

    impl TypedObject for ParentA {
        fn type_name(&self) -> &'static str {
            "Node"
        }

        fn field(&self, name: &str) -> Option<ObjectField<'_>> {
            match name {
                "id" => Some(ObjectField::Str(&self.id)),
                _ => None,
            }
        }

        fn to_value_object(&self) -> OrderedMap<String, Value> {
            OrderedMap::from_iter([("id".to_owned(), Value::from(self.id.as_str()))])
        }

        fn as_any(&self) -> &(dyn Any + Send + Sync) {
            self
        }

        fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct ParentB {
        label: String,
    }

    impl TypedObject for ParentB {
        fn type_name(&self) -> &'static str {
            "Other"
        }

        fn field(&self, name: &str) -> Option<ObjectField<'_>> {
            match name {
                "label" => Some(ObjectField::Str(&self.label)),
                _ => None,
            }
        }

        fn to_value_object(&self) -> OrderedMap<String, Value> {
            OrderedMap::from_iter([("label".to_owned(), Value::from(self.label.as_str()))])
        }

        fn as_any(&self) -> &(dyn Any + Send + Sync) {
            self
        }

        fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    // Compile-time lifetime check: `parent_downcast` borrows with `'a`, not `&self`,
    // so the returned reference outlives the anonymous `&ResolveContext<'a>` borrow.
    fn borrow_parent_with_ctx_lifetime<'a>(ctx: &ResolveContext<'a>) -> &'a ParentA {
        let borrowed: &'a ParentA = ctx.parent_downcast::<ParentA>().unwrap();
        borrowed
    }

    // Compile-time lifetime check: `parent_typed` borrows with `'a`, not `&self`.
    fn borrow_parent_typed_with_ctx_lifetime<'a>(ctx: &ResolveContext<'a>) -> &'a dyn TypedObject {
        let typed: &'a dyn TypedObject = ctx.parent_typed().unwrap();
        typed
    }

    struct BorrowedParentCheckResolver {
        expected_a: Arc<ParentA>,
    }

    impl FieldResolver for BorrowedParentCheckResolver {
        fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            let expected_a = Arc::clone(&self.expected_a);
            ResolveFuture::pending(async move {
                let outcome = match ctx.arg_value("case").and_then(Value::as_str).unwrap() {
                    "match" => {
                        let ref_a = ctx.parent_downcast::<ParentA>().expect("ParentA ref");
                        assert!(std::ptr::eq(ref_a, Arc::as_ptr(&expected_a)));
                        assert_eq!(ref_a.secret, 42);

                        let arc_a = ctx.parent_downcast_arc::<ParentA>().expect("ParentA arc");
                        assert!(Arc::ptr_eq(&arc_a, &expected_a));

                        let typed = ctx.parent_typed().expect("ParentA typed");
                        assert_eq!(typed.type_name(), "Node");
                        assert_eq!(
                            typed.field("id").map(ObjectField::into_value),
                            Some(Value::from("a1"))
                        );

                        // Exercise the `'a`-preserving lifetime helpers.
                        let id_from_ref = borrow_parent_with_ctx_lifetime(&ctx).id.clone();
                        let tn_from_typed = borrow_parent_typed_with_ctx_lifetime(&ctx)
                            .type_name()
                            .to_owned();
                        format!("{id_from_ref}:{tn_from_typed}:{}", ref_a.secret)
                    }
                    "mismatch" => {
                        assert!(ctx.parent_downcast::<ParentA>().is_none());
                        assert!(ctx.parent_downcast_arc::<ParentA>().is_none());
                        let typed = ctx.parent_typed().expect("ParentB typed");
                        assert_eq!(typed.type_name(), "Other");
                        format!("mismatch:{}", typed.type_name())
                    }
                    "object" => {
                        assert!(ctx.parent_downcast::<ParentA>().is_none());
                        assert!(ctx.parent_downcast_arc::<ParentA>().is_none());
                        assert!(ctx.parent_typed().is_none());
                        "object:none".to_owned()
                    }
                    "null" => {
                        assert!(ctx.parent_downcast::<ParentA>().is_none());
                        assert!(ctx.parent_downcast_arc::<ParentA>().is_none());
                        assert!(ctx.parent_typed().is_none());
                        "null:none".to_owned()
                    }
                    other => panic!("unexpected case: {other}"),
                };
                Ok(ResolvedValue::new(Value::String(outcome)))
            })
        }
    }

    struct OwnedParentCheckResolver {
        expected_a: Arc<ParentA>,
    }

    impl FieldResolver for OwnedParentCheckResolver {
        fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            ResolveFuture::err(FieldError::new("expected resolve_owned"))
        }

        fn resolve_owned<'a>(
            &'a self,
            ctx: &mut Option<OwnedResolveContext<'a>>,
        ) -> Option<ResolveFuture<'a>> {
            let ctx = ctx.take()?;
            let expected_a = Arc::clone(&self.expected_a);
            Some(ResolveFuture::pending(async move {
                let outcome = match ctx.arg_value("case").and_then(Value::as_str).unwrap() {
                    "match" => {
                        let ref_a = ctx.parent_downcast::<ParentA>().expect("ParentA ref");
                        assert!(std::ptr::eq(ref_a, Arc::as_ptr(&expected_a)));
                        assert_eq!(ref_a.secret, 42);

                        let arc_a = ctx.parent_downcast_arc::<ParentA>().expect("ParentA arc");
                        assert!(Arc::ptr_eq(&arc_a, &expected_a));

                        let typed = ctx.parent_typed().expect("ParentA typed");
                        assert_eq!(typed.type_name(), "Node");
                        assert_eq!(
                            typed.field("id").map(ObjectField::into_value),
                            Some(Value::from("a1"))
                        );

                        // Parity with `as_resolve_context()`.
                        let rctx = ctx.as_resolve_context();
                        assert!(std::ptr::eq(
                            rctx.parent_downcast::<ParentA>().unwrap(),
                            Arc::as_ptr(&expected_a)
                        ));
                        assert_eq!(rctx.parent_typed().unwrap().type_name(), "Node");

                        format!("{}:{}:{}", ref_a.id, typed.type_name(), ref_a.secret)
                    }
                    "mismatch" => {
                        assert!(ctx.parent_downcast::<ParentA>().is_none());
                        assert!(ctx.parent_downcast_arc::<ParentA>().is_none());
                        let typed = ctx.parent_typed().expect("ParentB typed");
                        assert_eq!(typed.type_name(), "Other");
                        format!("mismatch:{}", typed.type_name())
                    }
                    "object" => {
                        assert!(ctx.parent_downcast::<ParentA>().is_none());
                        assert!(ctx.parent_downcast_arc::<ParentA>().is_none());
                        assert!(ctx.parent_typed().is_none());
                        "object:none".to_owned()
                    }
                    "null" => {
                        assert!(ctx.parent_downcast::<ParentA>().is_none());
                        assert!(ctx.parent_downcast_arc::<ParentA>().is_none());
                        assert!(ctx.parent_typed().is_none());
                        "null:none".to_owned()
                    }
                    other => panic!("unexpected case: {other}"),
                };
                Ok(ResolvedValue::new(Value::String(outcome)))
            }))
        }
    }

    #[tokio::test]
    async fn resolve_context_and_owned_context_parent_downcast_helpers() {
        let parent_a = Arc::new(ParentA {
            id: "a1".to_owned(),
            secret: 42,
        });
        let parent_b = Arc::new(ParentB {
            label: "b1".to_owned(),
        });

        let a_for_query = Arc::clone(&parent_a);
        let b_for_query = Arc::clone(&parent_b);

        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                type Query {
                    typedA: Node!
                    typedB: Node!
                    plainObj: Node!
                    rootBorrowed(case: String!): String!
                    rootOwned(case: String!): String!
                }
                type Node {
                    borrowed(case: String!): String!
                    owned(case: String!): String!
                }
                ",
            )
            .sync_resolver("Query", "typedA", move |_| {
                Ok(Value::Typed(
                    Arc::clone(&a_for_query) as Arc<dyn TypedObject>
                ))
            })
            .sync_resolver("Query", "typedB", move |_| {
                Ok(Value::Typed(
                    Arc::clone(&b_for_query) as Arc<dyn TypedObject>
                ))
            })
            .sync_resolver("Query", "plainObj", |_| {
                Ok(Value::object([("id", Value::from("plain"))]))
            })
            .resolver_impl(
                "Query",
                "rootBorrowed",
                BorrowedParentCheckResolver {
                    expected_a: Arc::clone(&parent_a),
                },
            )
            .resolver_impl(
                "Query",
                "rootOwned",
                OwnedParentCheckResolver {
                    expected_a: Arc::clone(&parent_a),
                },
            )
            .resolver_impl(
                "Node",
                "borrowed",
                BorrowedParentCheckResolver {
                    expected_a: Arc::clone(&parent_a),
                },
            )
            .resolver_impl(
                "Node",
                "owned",
                OwnedParentCheckResolver {
                    expected_a: Arc::clone(&parent_a),
                },
            )
            .build()
            .unwrap();

        let query = r#"{
            typedA {
                borrowed(case: "match")
                owned(case: "match")
            }
            typedB {
                borrowed(case: "mismatch")
                owned(case: "mismatch")
            }
            plainObj {
                borrowed(case: "object")
                owned(case: "object")
            }
            rootBorrowed(case: "null")
            rootOwned(case: "null")
        }"#;
        let resp = execute(&schema, ExecutionRequest::new(query)).await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"typedA":{"borrowed":"a1:Node:42","owned":"a1:Node:42"},"typedB":{"borrowed":"mismatch:Other","owned":"mismatch:Other"},"plainObj":{"borrowed":"object:none","owned":"object:none"},"rootBorrowed":"null:none","rootOwned":"null:none"}}"#
        );
    }
}

mod sync_field_resolver_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use artemis_core::*;
    use artemis_core::{ExecutionRequest, SchemaBuilder, execute};
    #[allow(unused_imports)]
    use std::any::Any;
    #[allow(unused_imports)]
    use std::borrow::Cow;
    #[allow(unused_imports)]
    use std::future::Future;
    #[allow(unused_imports)]
    use std::pin::Pin;
    #[allow(unused_imports)]
    use std::sync::Arc;
    #[allow(unused_imports)]
    use std::task::{Context, Poll};

    #[derive(Debug)]
    struct PrefixSyncResolver {
        prefix: String,
        calls: AtomicUsize,
    }

    impl SyncFieldResolver for PrefixSyncResolver {
        fn resolve_sync(&self, ctx: ResolveContext<'_>) -> Result<Value, FieldError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if ctx.field_def.name == "fail" {
                return Err(FieldError::new(format!("{}boom", self.prefix)));
            }
            if let Some(name) = ctx.arg_value("name").and_then(Value::as_str) {
                return Ok(Value::String(format!(
                    "{}{}:{name}",
                    self.prefix, ctx.field_def.name
                )));
            }
            if let Some(id) = ctx
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_str)
            {
                return Ok(Value::String(format!(
                    "{}{}:{id}",
                    self.prefix, ctx.field_def.name
                )));
            }
            Ok(Value::String(format!(
                "{}{}",
                self.prefix, ctx.field_def.name
            )))
        }
    }

    #[tokio::test]
    async fn adapter_implements_resolve_and_resolve_detached_with_ready_future() {
        struct VerifyAdapter {
            adapter: SyncFieldResolverAdapter<PrefixSyncResolver>,
            verified: Arc<AtomicUsize>,
        }

        impl FieldResolver for VerifyAdapter {
            fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
                // Verify `resolve_detached` returns a ready `ResolveFuture`.
                let detached = self
                    .adapter
                    .resolve_detached(ctx.with_arguments(ctx.arguments));
                assert!(
                    detached.as_ref().is_some_and(ResolveFuture::is_ready),
                    "resolve_detached must return Some(ready ResolveFuture)"
                );

                // Verify `resolve_detached_borrowed` also returns a ready `ResolveFuture`.
                let borrowed = self
                    .adapter
                    .resolve_detached_borrowed(ctx.with_arguments(ctx.arguments));
                assert!(
                    borrowed.as_ref().is_some_and(ResolveFuture::is_ready),
                    "resolve_detached_borrowed must return Some(ready ResolveFuture)"
                );

                // Verify `resolve` returns a ready `ResolveFuture`.
                let fut = self.adapter.resolve(ctx);
                assert!(fut.is_ready(), "resolve must return a ready ResolveFuture");

                self.verified.fetch_add(1, Ordering::SeqCst);
                fut
            }
        }

        let verified = Arc::new(AtomicUsize::new(0));
        let ok_verifier = VerifyAdapter {
            adapter: SyncFieldResolverAdapter(PrefixSyncResolver {
                prefix: "ok:".to_owned(),
                calls: AtomicUsize::new(0),
            }),
            verified: Arc::clone(&verified),
        };
        let err_verifier = VerifyAdapter {
            adapter: SyncFieldResolverAdapter(PrefixSyncResolver {
                prefix: "err:".to_owned(),
                calls: AtomicUsize::new(0),
            }),
            verified: Arc::clone(&verified),
        };

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { greet(name: String!): String! fail: String }")
            .resolver_impl("Query", "greet", ok_verifier)
            .resolver_impl("Query", "fail", err_verifier)
            .build()
            .unwrap();

        let resp = execute(
            &schema,
            ExecutionRequest::new(r#"{ greet(name: "Ada") fail }"#),
        )
        .await;
        assert_eq!(verified.load(Ordering::SeqCst), 2);
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"greet":"ok:greet:Ada","fail":null}"#
        );
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(resp.errors[0].message, "err:boom");
    }

    #[tokio::test]
    async fn shared_arc_sync_field_resolver_executes_across_multiple_fields() {
        let shared = Arc::new(PrefixSyncResolver {
            prefix: "p:".to_owned(),
            calls: AtomicUsize::new(0),
        });
        let dyn_shared: Arc<dyn SyncFieldResolver> = Arc::clone(&shared) as _;

        let mut registry = ResolverRegistry::new();
        registry
            .register_sync_resolver_impl("Query", "alpha", Arc::clone(&shared))
            .register_sync_resolver_impl("Query", "fail", Arc::clone(&dyn_shared));

        let schema = SchemaBuilder::new()
            .add_sdl(
                "
                type Query {
                    alpha(name: String!): String!
                    beta: String!
                    items: [Item!]!
                    fail: String
                }
                type Item {
                    id: ID!
                    label: String!
                }
                ",
            )
            .resolvers(registry)
            .sync_resolver_impl("Query", "beta", Arc::clone(&shared))
            .sync_resolver("Query", "items", |_| {
                Ok(Value::List(vec![
                    Value::object([("id", Value::from("1"))]),
                    Value::object([("id", Value::from("2"))]),
                    Value::object([("id", Value::from("3"))]),
                ]))
            })
            .sync_resolver_impl("Item", "label", Arc::clone(&shared))
            .build()
            .unwrap();

        // All four registrations + local `shared` + `dyn_shared` share the same instance.
        assert_eq!(Arc::strong_count(&shared), 6);

        let resp = execute(
            &schema,
            ExecutionRequest::new(r#"{ alpha(name: "x") beta items { id label } fail }"#),
        )
        .await;
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"alpha":"p:alpha:x","beta":"p:beta","items":[{"id":"1","label":"p:label:1"},{"id":"2","label":"p:label:2"},{"id":"3","label":"p:label:3"}],"fail":null}"#
        );
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(resp.errors[0].message, "p:boom");
        // alpha (1) + beta (1) + 3 items (3) + fail (1) = 6 calls on the same shared instance.
        assert_eq!(shared.calls.load(Ordering::SeqCst), 6);
    }
}

mod detached_core_field_resolver_tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use artemis_core::*;
    use artemis_core::{ExecutionRequest, SchemaBuilder, execute};
    #[allow(unused_imports)]
    use std::any::Any;
    #[allow(unused_imports)]
    use std::borrow::Cow;
    #[allow(unused_imports)]
    use std::future::Future;
    #[allow(unused_imports)]
    use std::pin::Pin;
    #[allow(unused_imports)]
    use std::sync::Arc;
    #[allow(unused_imports)]
    use std::task::{Context, Poll};

    #[derive(Debug)]
    struct HybridDetachedResolver {
        prefix: String,
        cached: HashMap<String, String>,
        calls: AtomicUsize,
    }

    impl DetachedCoreFieldResolver for HybridDetachedResolver {
        fn resolve_detached<'a>(&'a self, ctx: ResolveContext<'_>) -> ResolveFuture<'a> {
            self.calls.fetch_add(1, Ordering::SeqCst);

            let key = ctx
                .arg_value("key")
                .and_then(Value::as_str)
                .or_else(|| {
                    ctx.parent
                        .as_object()
                        .and_then(|o| o.get("id"))
                        .and_then(Value::as_str)
                })
                .unwrap_or(ctx.field_def.name.as_str())
                .to_owned();

            if key == "sync_err" {
                return ResolveFuture::err(FieldError::new(format!("{}sync-boom", self.prefix)));
            }
            if key == "async_err" {
                return ResolveFuture::pending_value(async move {
                    tokio::task::yield_now().await;
                    Err(FieldError::new(format!("{}async-boom", self.prefix)))
                });
            }
            if let Some(hit) = self.cached.get(&key) {
                return ResolveFuture::ok(Value::String(format!("{}hit:{hit}", self.prefix)));
            }

            // Borrow `&self` across `.await` to prove `resolve_detached_borrowed`
            // does not require `'static` futures or per-call `Arc` clones.
            ResolveFuture::pending_value(async move {
                tokio::task::yield_now().await;
                Ok(Value::String(format!("{}miss:{key}", self.prefix)))
            })
        }
    }

    fn make_hybrid(prefix: &str) -> HybridDetachedResolver {
        let mut cached = HashMap::new();
        cached.insert("1".to_owned(), "one".to_owned());
        cached.insert("3".to_owned(), "three".to_owned());
        cached.insert("hot".to_owned(), "cached".to_owned());
        HybridDetachedResolver {
            prefix: prefix.to_owned(),
            cached,
            calls: AtomicUsize::new(0),
        }
    }

    #[tokio::test]
    async fn adapter_returns_ready_on_sync_hits_and_pending_on_async_loads() {
        struct VerifyAdapter {
            adapter: DetachedCoreFieldResolverAdapter<HybridDetachedResolver>,
            ready_count: Arc<AtomicUsize>,
            pending_count: Arc<AtomicUsize>,
        }

        impl FieldResolver for VerifyAdapter {
            fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
                let expect_ready = matches!(
                    ctx.arg_value("key").and_then(Value::as_str),
                    Some("hot" | "sync_err")
                );

                // Verify `resolve_detached_borrowed` returns Some(Ready) or Some(Pending).
                let borrowed = self
                    .adapter
                    .resolve_detached_borrowed(ctx.with_arguments(ctx.arguments));
                if expect_ready {
                    assert!(
                        borrowed.as_ref().is_some_and(ResolveFuture::is_ready),
                        "expected Some(ready ResolveFuture) on sync path"
                    );
                    self.ready_count.fetch_add(1, Ordering::SeqCst);
                } else {
                    assert!(
                        borrowed.as_ref().is_some_and(ResolveFuture::is_pending),
                        "expected Some(pending ResolveFuture) on async path"
                    );
                    self.pending_count.fetch_add(1, Ordering::SeqCst);
                }

                // Also verify `resolve` delegates identically.
                let fut = self.adapter.resolve(ctx);
                if expect_ready {
                    assert!(fut.is_ready());
                } else {
                    assert!(fut.is_pending());
                }
                fut
            }
        }

        let ready_count = Arc::new(AtomicUsize::new(0));
        let pending_count = Arc::new(AtomicUsize::new(0));
        let verifier = VerifyAdapter {
            adapter: DetachedCoreFieldResolverAdapter(make_hybrid("v:")),
            ready_count: Arc::clone(&ready_count),
            pending_count: Arc::clone(&pending_count),
        };

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { lookup(key: String!): String }")
            .resolver_impl("Query", "lookup", verifier)
            .build()
            .unwrap();

        let resp = execute(
            &schema,
            ExecutionRequest::new(
                r#"{
                    a: lookup(key: "hot")
                    b: lookup(key: "cold")
                    c: lookup(key: "sync_err")
                    d: lookup(key: "async_err")
                }"#,
            ),
        )
        .await;
        assert_eq!(ready_count.load(Ordering::SeqCst), 2);
        assert_eq!(pending_count.load(Ordering::SeqCst), 2);
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"a":"v:hit:cached","b":"v:miss:cold","c":null,"d":null}"#
        );
        let msgs: Vec<&str> = resp.errors.iter().map(|e| e.message.as_str()).collect();
        assert_eq!(msgs, vec!["v:sync-boom", "v:async-boom"]);
    }

    #[tokio::test]
    async fn shared_arc_detached_core_field_resolver_executes_across_multiple_fields() {
        let shared = Arc::new(make_hybrid("s:"));
        let dyn_shared: Arc<dyn DetachedCoreFieldResolver> = Arc::clone(&shared) as _;

        let mut registry = ResolverRegistry::new();
        registry
            .register_detached_resolver_impl("Query", "hot", Arc::clone(&shared))
            .register_detached_resolver_impl("Query", "fail", Arc::clone(&dyn_shared));

        let schema = SchemaBuilder::new()
            .add_sdl(
                "
                type Query {
                    hot(key: String!): String!
                    cold(key: String!): String!
                    items: [Item!]!
                    fail(key: String!): String
                }
                type Item {
                    id: ID!
                    label: String!
                }
                ",
            )
            .resolvers(registry)
            .detached_resolver_impl("Query", "cold", Arc::clone(&shared))
            .sync_resolver("Query", "items", |_| {
                Ok(Value::List(vec![
                    Value::object([("id", Value::from("1"))]),
                    Value::object([("id", Value::from("2"))]),
                    Value::object([("id", Value::from("3"))]),
                    Value::object([("id", Value::from("4"))]),
                ]))
            })
            .detached_resolver_impl("Item", "label", Arc::clone(&dyn_shared))
            .build()
            .unwrap();

        // 4 registrations + `shared` + `dyn_shared` = 6 handles to one instance.
        assert_eq!(Arc::strong_count(&shared), 6);

        let resp = execute(
            &schema,
            ExecutionRequest::new(
                r#"{
                    hot(key: "hot")
                    cold(key: "remote")
                    items { id label }
                    fail(key: "async_err")
                }"#,
            ),
        )
        .await;
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"hot":"s:hit:cached","cold":"s:miss:remote","items":[{"id":"1","label":"s:hit:one"},{"id":"2","label":"s:miss:2"},{"id":"3","label":"s:hit:three"},{"id":"4","label":"s:miss:4"}],"fail":null}"#
        );
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(resp.errors[0].message, "s:async-boom");
        // hot (1) + cold (1) + 4 list items (4) + fail (1) = 7 calls on one shared instance.
        assert_eq!(shared.calls.load(Ordering::SeqCst), 7);
    }

    #[tokio::test]
    async fn list_execution_hits_detached_borrowed_fast_path_for_sync_and_async_items() {
        struct SpyDetached<R> {
            adapter: DetachedCoreFieldResolverAdapter<R>,
            detached_ready: Arc<AtomicUsize>,
            detached_pending: Arc<AtomicUsize>,
        }

        impl<R: DetachedCoreFieldResolver> FieldResolver for SpyDetached<R> {
            fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
                panic!("executor must take resolve_detached_borrowed, not resolve");
            }

            fn resolve_detached_borrowed<'a>(
                &'a self,
                ctx: ResolveContext<'_>,
            ) -> Option<ResolveFuture<'a>> {
                let fut = self.adapter.resolve_detached_borrowed(ctx)?;
                if fut.is_ready() {
                    self.detached_ready.fetch_add(1, Ordering::SeqCst);
                } else {
                    self.detached_pending.fetch_add(1, Ordering::SeqCst);
                }
                Some(fut)
            }
        }

        struct FallbackOnly(HybridDetachedResolver);

        impl FieldResolver for FallbackOnly {
            fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
                self.0.resolve_detached(ctx)
            }
        }

        let sdl = "
            type Query { items: [Item!]! }
            type Item { id: ID! label: String! }
        ";
        let make_items = |_: ResolveContext<'_>| {
            Ok(Value::List(vec![
                Value::object([("id", Value::from("1"))]),
                Value::object([("id", Value::from("2"))]),
                Value::object([("id", Value::from("3"))]),
                Value::object([("id", Value::from("4"))]),
            ]))
        };

        let detached_ready = Arc::new(AtomicUsize::new(0));
        let detached_pending = Arc::new(AtomicUsize::new(0));

        let fast_schema = SchemaBuilder::new()
            .add_sdl(sdl)
            .sync_resolver("Query", "items", make_items)
            .resolver_impl(
                "Item",
                "label",
                SpyDetached {
                    adapter: DetachedCoreFieldResolverAdapter(make_hybrid("l:")),
                    detached_ready: Arc::clone(&detached_ready),
                    detached_pending: Arc::clone(&detached_pending),
                },
            )
            .build()
            .unwrap();

        let fallback_schema = SchemaBuilder::new()
            .add_sdl(sdl)
            .sync_resolver("Query", "items", make_items)
            .resolver_impl("Item", "label", FallbackOnly(make_hybrid("l:")))
            .build()
            .unwrap();

        let query = "{ items { id label } }";
        let fast_resp = execute(&fast_schema, ExecutionRequest::new(query)).await;
        let fallback_resp = execute(&fallback_schema, ExecutionRequest::new(query)).await;

        assert!(fast_resp.errors.is_empty(), "{:?}", fast_resp.errors);
        assert_eq!(
            fast_resp.data.as_ref().unwrap().to_json_string(),
            fallback_resp.data.as_ref().unwrap().to_json_string()
        );
        assert_eq!(
            fast_resp.data.as_ref().unwrap().to_json_string(),
            r#"{"items":[{"id":"1","label":"l:hit:one"},{"id":"2","label":"l:miss:2"},{"id":"3","label":"l:hit:three"},{"id":"4","label":"l:miss:4"}]}"#
        );
        // Items 1 and 3 hit Ready; items 2 and 4 hit Pending — all via resolve_detached_borrowed.
        assert_eq!(detached_ready.load(Ordering::SeqCst), 2);
        assert_eq!(detached_pending.load(Ordering::SeqCst), 2);
    }

    struct PassThroughItemLabelWrapper;

    impl artemis_core::FieldWrapper for PassThroughItemLabelWrapper {
        fn wraps_field(
            &self,
            parent_type: &ObjectType,
            field_def: &FieldDef,
            _has_custom_resolver: bool,
            _depth: usize,
        ) -> bool {
            parent_type.name == "Item" && field_def.name == "label"
        }

        fn wrap_field<'a>(
            &'a self,
            ctx: artemis_core::FieldWrapContext<'a>,
            next: artemis_core::NextField<'a>,
        ) -> ResolveFuture<'a> {
            next.resolve(ctx)
        }
    }

    impl artemis_core::Instrumentation for PassThroughItemLabelWrapper {
        fn phases(&self) -> artemis_core::InstrumentationPhases {
            artemis_core::InstrumentationPhases::FIELD
        }

        fn has_field_callbacks(&self) -> bool {
            false
        }

        fn field_wrapper(&self) -> Option<&dyn artemis_core::FieldWrapper> {
            Some(self)
        }
    }

    struct ParentSwapItemLabelWrapper;

    impl artemis_core::FieldWrapper for ParentSwapItemLabelWrapper {
        fn wraps_field(
            &self,
            parent_type: &ObjectType,
            field_def: &FieldDef,
            _has_custom_resolver: bool,
            _depth: usize,
        ) -> bool {
            parent_type.name == "Item" && field_def.name == "label"
        }

        fn wrap_field<'a>(
            &'a self,
            ctx: artemis_core::FieldWrapContext<'a>,
            next: artemis_core::NextField<'a>,
        ) -> ResolveFuture<'a> {
            let swapped_id = match ctx
                .resolve
                .parent
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_str)
            {
                Some("1") => "3",
                Some("2") => "20",
                other => other.unwrap_or("unknown"),
            };
            let replaced = Value::object([("id", Value::from(swapped_id))]);
            next.resolve_with_parent(ctx, replaced)
        }
    }

    impl artemis_core::Instrumentation for ParentSwapItemLabelWrapper {
        fn phases(&self) -> artemis_core::InstrumentationPhases {
            artemis_core::InstrumentationPhases::FIELD
        }

        fn has_field_callbacks(&self) -> bool {
            false
        }

        fn field_wrapper(&self) -> Option<&dyn artemis_core::FieldWrapper> {
            Some(self)
        }
    }

    struct AssertDetachedBorrowedSpy<R> {
        adapter: DetachedCoreFieldResolverAdapter<R>,
        detached_calls: Arc<AtomicUsize>,
    }

    impl<R: DetachedCoreFieldResolver> FieldResolver for AssertDetachedBorrowedSpy<R> {
        fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            panic!("resolve_with_parent must use resolve_detached_borrowed, not resolve");
        }

        fn resolve_detached_borrowed<'a>(
            &'a self,
            ctx: ResolveContext<'_>,
        ) -> Option<ResolveFuture<'a>> {
            self.detached_calls.fetch_add(1, Ordering::SeqCst);
            self.adapter.resolve_detached_borrowed(ctx)
        }
    }

    #[tokio::test]
    async fn field_wrapper_resolve_and_resolve_with_parent_work_with_detached_core_resolver() {
        let sdl = "
            type Query { items: [Item!]! }
            type Item { id: ID! label: String! }
        ";
        let make_items = |_: ResolveContext<'_>| {
            Ok(Value::List(vec![
                Value::object([("id", Value::from("1"))]),
                Value::object([("id", Value::from("2"))]),
            ]))
        };

        // 1. `next.resolve` exercises `DetachedCoreFieldResolverAdapter::resolve` forwarding
        //    for both Ready (id=1) and Pending (id=2) items.
        let schema_pass = SchemaBuilder::new()
            .add_sdl(sdl)
            .sync_resolver("Query", "items", make_items)
            .detached_resolver_impl("Item", "label", make_hybrid("fw:"))
            .build()
            .unwrap();
        let resp_pass = execute(
            &schema_pass,
            ExecutionRequest::new("{ items { id label } }")
                .instrumentation(Arc::new(PassThroughItemLabelWrapper)),
        )
        .await;
        assert!(resp_pass.errors.is_empty(), "{:?}", resp_pass.errors);
        assert_eq!(
            resp_pass.data.as_ref().unwrap().to_json_string(),
            r#"{"items":[{"id":"1","label":"fw:hit:one"},{"id":"2","label":"fw:miss:2"}]}"#
        );

        // 2. `next.resolve_with_parent` takes the `resolve_detached_borrowed` fast path
        //    on the replaced parent without falling back to `resolve`.
        let detached_calls = Arc::new(AtomicUsize::new(0));
        let schema_swap = SchemaBuilder::new()
            .add_sdl(sdl)
            .sync_resolver("Query", "items", make_items)
            .resolver_impl(
                "Item",
                "label",
                AssertDetachedBorrowedSpy {
                    adapter: DetachedCoreFieldResolverAdapter(make_hybrid("sw:")),
                    detached_calls: Arc::clone(&detached_calls),
                },
            )
            .build()
            .unwrap();
        let resp_swap = execute(
            &schema_swap,
            ExecutionRequest::new("{ items { id label } }")
                .instrumentation(Arc::new(ParentSwapItemLabelWrapper)),
        )
        .await;
        assert!(resp_swap.errors.is_empty(), "{:?}", resp_swap.errors);
        assert_eq!(
            resp_swap.data.as_ref().unwrap().to_json_string(),
            r#"{"items":[{"id":"1","label":"sw:hit:three"},{"id":"2","label":"sw:miss:20"}]}"#
        );
        assert_eq!(detached_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn dropping_pending_detached_core_future_mid_await_drops_cleanly_and_stays_reusable() {
        use std::pin::pin;
        use std::task::{Context, Poll};

        struct DropGuard(Arc<AtomicUsize>);
        impl Drop for DropGuard {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        struct SuspendableDetachedResolver {
            prefix: String,
            started: Arc<AtomicUsize>,
            dropped: Arc<AtomicUsize>,
        }

        impl DetachedCoreFieldResolver for SuspendableDetachedResolver {
            fn resolve_detached<'a>(&'a self, ctx: ResolveContext<'_>) -> ResolveFuture<'a> {
                let suspend = ctx
                    .arg_value("suspend")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if !suspend {
                    return ResolveFuture::pending_value(async move {
                        tokio::task::yield_now().await;
                        Ok(Value::String(format!("{}ok", self.prefix)))
                    });
                }
                let started = Arc::clone(&self.started);
                let dropped = Arc::clone(&self.dropped);
                ResolveFuture::pending_value(async move {
                    let _guard = DropGuard(dropped);
                    started.fetch_add(1, Ordering::SeqCst);
                    // Borrow `&self` across a never-completing `.await` point.
                    std::future::pending::<()>().await;
                    Ok(Value::String(format!("{}unreachable", self.prefix)))
                })
            }
        }

        let started = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicUsize::new(0));
        let resolver = Arc::new(SuspendableDetachedResolver {
            prefix: "cancel:".to_owned(),
            started: Arc::clone(&started),
            dropped: Arc::clone(&dropped),
        });

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { run(suspend: Boolean!): String! }")
            .detached_resolver_impl("Query", "run", Arc::clone(&resolver))
            .build()
            .unwrap();

        {
            let mut exec_fut = pin!(execute(
                &schema,
                ExecutionRequest::new("{ a: run(suspend: true) b: run(suspend: true) }"),
            ));
            let waker = std::task::Waker::noop();
            let mut cx = Context::from_waker(waker);
            assert!(matches!(exec_fut.as_mut().poll(&mut cx), Poll::Pending));
            assert_eq!(started.load(Ordering::SeqCst), 2);
            assert_eq!(dropped.load(Ordering::SeqCst), 0);
        }

        // Dropping the execution future mid-`.await` drops both suspended futures cleanly.
        assert_eq!(dropped.load(Ordering::SeqCst), 2);

        // The shared resolver remains completely usable for subsequent executions.
        let resp = execute(&schema, ExecutionRequest::new("{ run(suspend: false) }")).await;
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"run":"cancel:ok"}"#
        );
    }
}

mod default_type_resolver_tests {
    use artemis_core::*;
    use artemis_core::{ExecutionRequest, SchemaBuilder, execute};
    #[allow(unused_imports)]
    use std::any::Any;
    #[allow(unused_imports)]
    use std::borrow::Cow;
    #[allow(unused_imports)]
    use std::future::Future;
    #[allow(unused_imports)]
    use std::pin::Pin;
    #[allow(unused_imports)]
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    #[allow(unused_imports)]
    use std::task::{Context, Poll};

    struct BorrowingKindResolver {
        field: &'static str,
        cow_calls: AtomicUsize,
        owned_calls: AtomicUsize,
    }

    impl BorrowingKindResolver {
        fn new(field: &'static str) -> Self {
            Self {
                field,
                cow_calls: AtomicUsize::new(0),
                owned_calls: AtomicUsize::new(0),
            }
        }
    }

    impl TypeResolver for BorrowingKindResolver {
        fn resolve_type(
            &self,
            _value: &Value,
            _abstract_type: &str,
            _data: &RequestData,
        ) -> Option<String> {
            self.owned_calls.fetch_add(1, Ordering::SeqCst);
            panic!("resolve_type must not be called when resolve_type_cow is overridden");
        }

        fn resolve_type_cow<'v>(
            &self,
            value: &'v Value,
            _abstract_type: &str,
            _data: &RequestData,
        ) -> Option<Cow<'v, str>> {
            self.cow_calls.fetch_add(1, Ordering::SeqCst);
            value
                .as_object()
                .and_then(|o| o.get(self.field))
                .and_then(Value::as_str)
                .map(Cow::Borrowed)
        }
    }

    struct TypedArticle {
        id: &'static str,
        title: &'static str,
    }

    impl TypedObject for TypedArticle {
        fn type_name(&self) -> &'static str {
            "Article"
        }

        fn field(&self, name: &str) -> Option<ObjectField<'_>> {
            match name {
                "id" => Some(ObjectField::Str(self.id)),
                "title" => Some(ObjectField::Str(self.title)),
                _ => None,
            }
        }

        fn to_value_object(&self) -> OrderedMap<String, Value> {
            let mut map = OrderedMap::with_capacity(2);
            map.insert("id".to_owned(), Value::from(self.id));
            map.insert("title".to_owned(), Value::from(self.title));
            map
        }

        fn as_any(&self) -> &(dyn Any + Send + Sync) {
            self
        }

        fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    #[test]
    fn resolve_type_cow_borrows_without_alloc_including_through_arc() {
        let concrete = Arc::new(BorrowingKindResolver::new("kind"));
        let dyn_arc: Arc<dyn TypeResolver> = Arc::clone(&concrete) as _;
        let val = Value::object([("kind", Value::from("Article"))]);
        let data = RequestData::new();

        // Direct call
        let direct = concrete.resolve_type_cow(&val, "Node", &data);
        assert!(matches!(direct, Some(Cow::Borrowed("Article"))));

        // Through Arc<Concrete>
        let via_arc = TypeResolver::resolve_type_cow(&concrete, &val, "Node", &data);
        assert!(matches!(via_arc, Some(Cow::Borrowed("Article"))));

        // Through Arc<dyn TypeResolver>
        let via_dyn = TypeResolver::resolve_type_cow(&dyn_arc, &val, "Node", &data);
        assert!(matches!(via_dyn, Some(Cow::Borrowed("Article"))));

        assert_eq!(concrete.cow_calls.load(Ordering::SeqCst), 3);
        assert_eq!(concrete.owned_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn single_default_type_resolver_serves_multiple_interfaces_and_unions() {
        let resolver = Arc::new(BorrowingKindResolver::new("kind"));
        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                type Query {
                    node: Node
                    media: Media
                    search: [SearchResult!]!
                }
                interface Node { id: ID! }
                interface Media { title: String! }
                union SearchResult = Article | Video | Author
                type Article implements Node & Media { id: ID! title: String! }
                type Video implements Node & Media { id: ID! title: String! duration: Int! }
                type Author implements Node { id: ID! name: String! }
                ",
            )
            .sync_resolver("Query", "node", |_| {
                Ok(Value::object([
                    ("kind", Value::from("Author")),
                    ("id", Value::from("u1")),
                    ("name", Value::from("Ada")),
                ]))
            })
            .sync_resolver("Query", "media", |_| {
                Ok(Value::object([
                    ("kind", Value::from("Video")),
                    ("id", Value::from("v1")),
                    ("title", Value::from("Demo")),
                    ("duration", Value::Int(90)),
                ]))
            })
            .sync_resolver("Query", "search", |_| {
                Ok(Value::List(vec![
                    Value::object([
                        ("kind", Value::from("Article")),
                        ("id", Value::from("a1")),
                        ("title", Value::from("News")),
                    ]),
                    Value::object([
                        ("kind", Value::from("Video")),
                        ("id", Value::from("v2")),
                        ("title", Value::from("Clip")),
                        ("duration", Value::Int(12)),
                    ]),
                ]))
            })
            .default_type_resolver_impl(Arc::clone(&resolver))
            .build()
            .unwrap();

        let query = r"{
            node { __typename id ... on Author { name } }
            media { __typename title ... on Video { duration } }
            search {
                __typename
                ... on Article { title }
                ... on Video { duration }
            }
        }";
        let resp = execute(&schema, ExecutionRequest::new(query)).await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"node":{"__typename":"Author","id":"u1","name":"Ada"},"media":{"__typename":"Video","title":"Demo","duration":90},"search":[{"__typename":"Article","title":"News"},{"__typename":"Video","duration":12}]}"#
        );
        // 4 abstract values resolved via borrowing `resolve_type_cow`, 0 calls to `resolve_type`.
        assert_eq!(resolver.cow_calls.load(Ordering::SeqCst), 4);
        assert_eq!(resolver.owned_calls.load(Ordering::SeqCst), 0);
    }

    fn field_str_resolver(
        key: &'static str,
    ) -> impl Fn(&Value, &str, &RequestData) -> Option<String> + Send + Sync + 'static {
        move |v: &Value, _: &str, _: &RequestData| {
            v.as_object()
                .and_then(|o| o.get(key))
                .and_then(Value::as_str)
                .map(str::to_owned)
        }
    }

    #[tokio::test]
    async fn abstract_type_resolution_five_step_precedence_and_none_fallback() {
        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                type Query {
                    items: [Item!]!
                    unionItems: [Choice!]!
                }
                interface Item { id: ID! }
                union Choice = Article | Video
                type Article implements Item { id: ID! title: String }
                type Video implements Item { id: ID! duration: Int }
                ",
            )
            .sync_resolver("Query", "items", |_| {
                Ok(Value::List(vec![
                    // Step 1: request per-type
                    Value::object([
                        ("req_type", Value::from("Article")),
                        ("schema_type", Value::from("Video")),
                        ("id", Value::from("1")),
                    ]),
                    // Step 2: schema per-type (request per-type returns None)
                    Value::object([
                        ("schema_type", Value::from("Video")),
                        ("req_default", Value::from("Article")),
                        ("id", Value::from("2")),
                    ]),
                    // Step 3: request default (per-type resolvers return None)
                    Value::object([
                        ("req_default", Value::from("Article")),
                        ("schema_default", Value::from("Video")),
                        ("id", Value::from("3")),
                    ]),
                    // Step 4: schema default (request default returns None)
                    Value::object([
                        ("schema_default", Value::from("Video")),
                        ("__typename", Value::from("Article")),
                        ("id", Value::from("4")),
                    ]),
                    // Step 5a: built-in __typename
                    Value::object([
                        ("__typename", Value::from("Article")),
                        ("id", Value::from("5")),
                    ]),
                    // Step 5b: built-in TypedObject::type_name
                    Value::Typed(Arc::new(TypedArticle {
                        id: "6",
                        title: "Typed",
                    })),
                ]))
            })
            .sync_resolver("Query", "unionItems", |_| {
                Ok(Value::List(vec![
                    Value::object([
                        ("req_default", Value::from("Article")),
                        ("schema_default", Value::from("Video")),
                        ("id", Value::from("u1")),
                    ]),
                    Value::object([
                        ("schema_default", Value::from("Video")),
                        ("id", Value::from("u2")),
                    ]),
                    Value::object([
                        ("__typename", Value::from("Article")),
                        ("id", Value::from("u3")),
                    ]),
                ]))
            })
            .type_resolver_impl("Item", FnTypeResolver(field_str_resolver("schema_type")))
            .default_type_resolver(field_str_resolver("schema_default"))
            .build()
            .unwrap();

        let mut req_resolvers = ResolverRegistry::new();
        req_resolvers
            .register_type_resolver_impl("Item", FnTypeResolver(field_str_resolver("req_type")))
            .register_default_type_resolver(field_str_resolver("req_default"));

        let resp = execute(
            &schema,
            ExecutionRequest::new(
                "{ items { __typename id ... on Article { title } } unionItems { __typename } }",
            )
            .resolvers(Arc::new(req_resolvers)),
        )
        .await;
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"items":[{"__typename":"Article","id":"1","title":null},{"__typename":"Video","id":"2"},{"__typename":"Article","id":"3","title":null},{"__typename":"Video","id":"4"},{"__typename":"Article","id":"5","title":null},{"__typename":"Article","id":"6","title":"Typed"}],"unionItems":[{"__typename":"Article"},{"__typename":"Video"},{"__typename":"Article"}]}"#
        );
    }
}
