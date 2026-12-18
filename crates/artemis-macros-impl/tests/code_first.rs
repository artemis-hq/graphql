//! Direct `proc_macro2` expansion tests for `artemis_macros_impl::code_first`.

use artemis_macros_impl::code_first;
use quote::quote;

#[test]
fn simple_object_expands_typed_object_into_value_and_graphql_type() {
    let out = artemis_macros_impl::derive_simple_object(quote! {
        /// A book.
        #[graphql(key = "id", complex)]
        struct Book {
            id: Id,
            title: String,
            #[graphql(skip)]
            author_id: i64,
        }
    })
    .to_string();

    assert!(out.contains("TypedObject"), "{out}");
    assert!(out.contains("IntoValue"), "{out}");
    assert!(out.contains("AsFieldValue"), "{out}");
    assert!(out.contains("GraphQLType"), "{out}");
    assert!(out.contains("OutputType"), "{out}");
    assert!(out.contains("ComplexObject"), "{out}");
    assert!(out.contains("DirectiveMeta :: key"), "{out}");
    // Skipped fields stay on the Rust struct (reachable via `&self` / `ctx.parent`)
    // and are never exposed as GraphQL fields.
    assert!(!out.contains("\"authorId\""), "{out}");
}

#[test]
fn simple_object_with_skip_still_implements_typed_object() {
    let out = artemis_macros_impl::derive_simple_object(quote! {
        struct Holder {
            id: Id,
            #[graphql(skip)]
            secret: String,
        }
    })
    .to_string();

    assert!(out.contains("TypedObject"), "{out}");
    assert!(out.contains("IntoValue"), "{out}");
    assert!(!out.contains("\"secret\""), "{out}");
}

#[test]
fn object_modes_expand_expected_traits() {
    let obj = code_first::object(
        quote!(),
        quote! {
            impl Query {
                fn hello(&self, #[graphql(default = "world")] name: String) -> String {
                    name
                }
            }
        },
    )
    .to_string();
    assert!(obj.contains("ObjectType"), "{obj}");
    assert!(obj.contains("default_value"), "{obj}");

    let ext = code_first::object(
        quote!(extends, name = "Query"),
        quote! {
            impl QueryExt {
                fn extra() -> i64 { 1 }
            }
        },
    )
    .to_string();
    assert!(ext.contains("ObjectExtension"), "{ext}");
    assert!(ext.contains("augment_object"), "{ext}");

    let sub = code_first::object(
        quote!(subscription),
        quote! {
            impl Subscription {
                fn ticks() -> impl Stream<Item = i64> + Send + 'static {
                    todo!()
                }
            }
        },
    )
    .to_string();
    assert!(sub.contains("SubscriptionType"), "{sub}");
    assert!(sub.contains("subscription"), "{sub}");
}

#[test]
fn invalid_inputs_produce_compile_errors() {
    let err = artemis_macros_impl::derive_simple_object(quote! {
        struct Tuple(i64);
    })
    .to_string();
    assert!(err.contains("compile_error"), "{err}");

    let err = artemis_macros_impl::derive_enum(quote! {
        enum Bad { WithData(i64) }
    })
    .to_string();
    assert!(err.contains("compile_error"), "{err}");

    let err = artemis_macros_impl::derive_scalar(quote! {
        #[graphql(serialize = ser)]
        struct BadScalar(i64);
    })
    .to_string();
    assert!(err.contains("compile_error"), "{err}");

    let err = code_first::object(
        quote!(complex, extends),
        quote! {
            impl Foo {
                fn bar() -> i64 { 1 }
            }
        },
    )
    .to_string();
    assert!(err.contains("compile_error"), "{err}");

    let err = code_first::object(
        quote!(complex),
        quote! {
            impl Product {
                #[entity(loader = ProductLoader)]
                fn product_reference(sku: String) -> String { sku }
            }
        },
    )
    .to_string();
    assert!(err.contains("compile_error"), "{err}");
    assert!(err.contains("entity_key"), "{err}");
}

#[test]
fn object_entity_forms_expand_cleanly() {
    let direct = code_first::object(
        quote!(complex),
        quote! {
            #[entity(key = "sku", loader = ProductLoader)]
            impl Product {}
        },
    )
    .to_string();
    assert!(!direct.contains("compile_error"), "{direct}");
    assert!(direct.contains("entity_loader"), "{direct}");
    assert!(!direct.contains("entity_loader_with_key"), "{direct}");
    assert!(!direct.contains("input_field"), "{direct}");

    let from_rep = code_first::object(
        quote!(complex),
        quote! {
            #[entity(from_representation)]
            impl Stub {}
        },
    )
    .to_string();
    assert!(!from_rep.contains("compile_error"), "{from_rep}");
    assert!(
        from_rep.contains("entity_from_representation"),
        "{from_rep}"
    );

    let key_fn = code_first::object(
        quote!(complex),
        quote! {
            impl Product {
                #[entity_key(loader = ProductLoader)]
                fn product_key(sku: String) -> Option<String> {
                    (!sku.is_empty()).then_some(sku)
                }
            }
        },
    )
    .to_string();
    assert!(!key_fn.contains("compile_error"), "{key_fn}");
    assert!(key_fn.contains("entity_loader_with_key"), "{key_fn}");
}

// ---------------------------------------------------------------------------
// Regression tests for implicit-state bugs (ObjectAttrsAsIs.tla)
// ---------------------------------------------------------------------------

#[test]
fn object_complex_entity_with_self_is_rejected_without_dangling_this() {
    let out = code_first::object(
        quote!(complex),
        quote! {
            impl Product {
                #[entity]
                fn load(&self, sku: String) -> Product {
                    let _ = sku;
                    todo!()
                }
            }
        },
    )
    .to_string();
    assert!(out.contains("compile_error"), "{out}");
    assert!(
        !out.contains("__artemis_this"),
        "dangling __artemis_this emitted on complex entity:\n{out}"
    );
}

#[test]
fn object_subscription_with_stream_is_rejected() {
    let out = code_first::object(
        quote!(subscription),
        quote! {
            impl Subscription {
                #[graphql(stream)]
                fn ticks() -> impl Stream<Item = i64> + Send + 'static {
                    todo!()
                }
            }
        },
    )
    .to_string();
    assert!(
        out.contains("compile_error"),
        "stream on subscription was silently dropped:\n{out}"
    );
}

#[test]
fn object_skip_flushes_errors_and_strips_all_markers() {
    // Unknown option alongside skip must not drop local_errors.
    let bad_skip = code_first::object(
        quote!(),
        quote! {
            impl Q {
                #[graphql(skip, bogus)]
                fn helper() {}
            }
        },
    )
    .to_string();
    assert!(
        bad_skip.contains("compile_error"),
        "local_errors dropped on skip:\n{bad_skip}"
    );
    assert!(!bad_skip.contains("# [graphql"), "{bad_skip}");

    // #[subscription] + #[graphql(skip)] must report error AND strip #[subscription].
    let sub_skip = code_first::object(
        quote!(),
        quote! {
            impl Q {
                #[subscription]
                #[graphql(skip)]
                fn helper() {}
            }
        },
    )
    .to_string();
    assert!(
        sub_skip.contains("compile_error"),
        "#[subscription] error dropped on skip:\n{sub_skip}"
    );
    assert!(
        !sub_skip.contains("# [subscription]"),
        "#[subscription] left unstripped:\n{sub_skip}"
    );

    // #[entity] + #[graphql(skip)] must report error AND strip #[entity].
    let ent_skip = code_first::object(
        quote!(),
        quote! {
            impl Q {
                #[entity]
                #[graphql(skip)]
                fn helper(id: String) -> Q {
                    let _ = id;
                    todo!()
                }
            }
        },
    )
    .to_string();
    assert!(
        ent_skip.contains("compile_error"),
        "#[entity] + #[graphql(skip)] silently accepted:\n{ent_skip}"
    );
    assert!(
        !ent_skip.contains("# [entity"),
        "#[entity] left unstripped:\n{ent_skip}"
    );

    // Multiple #[entity] attributes must report error AND strip all of them.
    let multi_ent = code_first::object(
        quote!(),
        quote! {
            impl Q {
                #[entity]
                #[entity(batch)]
                fn load(id: String) -> Q {
                    let _ = id;
                    todo!()
                }
            }
        },
    )
    .to_string();
    assert!(
        multi_ent.contains("compile_error"),
        "duplicate #[entity] silently accepted:\n{multi_ent}"
    );
    assert!(
        !multi_ent.contains("# [entity"),
        "second #[entity] left unstripped:\n{multi_ent}"
    );

    // #[graphql(skip, name = "x")] must reject conflicting options.
    let skip_named = code_first::object(
        quote!(),
        quote! {
            impl Q {
                #[graphql(skip, name = "x")]
                fn helper() {}
            }
        },
    )
    .to_string();
    assert!(
        skip_named.contains("compile_error"),
        "name alongside skip silently ignored:\n{skip_named}"
    );
}

#[test]
fn object_entity_error_strips_all_helper_attributes() {
    let out = code_first::object(
        quote!(complex),
        quote! {
            impl Product {
                #[entity(loader = ProductLoader)]
                #[graphql(desc = "x")]
                fn load(#[data] db: &Db, #[field("sku")] sku: String) -> Product {
                    let _ = (db, sku);
                    todo!()
                }
            }
        },
    )
    .to_string();
    assert!(out.contains("compile_error"), "{out}");
    assert!(
        !out.contains("# [graphql"),
        "#[graphql] left unstripped on entity error:\n{out}"
    );
    assert!(
        !out.contains("# [data]"),
        "#[data] left unstripped on entity error:\n{out}"
    );
    assert!(
        !out.contains("# [field"),
        "#[field] left unstripped on entity error:\n{out}"
    );
    assert!(
        !out.contains("# [entity"),
        "#[entity] left unstripped on entity error:\n{out}"
    );
}

#[test]
fn object_container_mode_keys_and_directives_are_validated() {
    for attr in [quote!(complex, desc = "x"), quote!(extends, desc = "x")] {
        let out = code_first::object(attr, quote! { impl Product {} }).to_string();
        assert!(
            out.contains("compile_error"),
            "desc silently dropped:\n{out}"
        );
    }

    let sub_impl = code_first::object(
        quote!(subscription, implements = "Node"),
        quote! {
            impl Subscription {
                fn ticks() -> impl Stream<Item = i64> + Send + 'static { todo!() }
            }
        },
    )
    .to_string();
    assert!(
        sub_impl.contains("compile_error"),
        "implements allowed on subscription:\n{sub_impl}"
    );

    let sub_item_ent = code_first::object(
        quote!(subscription),
        quote! {
            #[entity(from_representation)]
            impl Subscription {}
        },
    )
    .to_string();
    assert!(
        sub_item_ent.contains("compile_error"),
        "impl #[entity] allowed on subscription:\n{sub_item_ent}"
    );

    let sub_method_ent = code_first::object(
        quote!(subscription),
        quote! {
            impl Subscription {
                #[entity]
                fn load(id: String) -> Subscription { let _ = id; todo!() }
            }
        },
    )
    .to_string();
    assert!(
        sub_method_ent.contains("compile_error"),
        "method #[entity] allowed on subscription:\n{sub_method_ent}"
    );

    let dup_name =
        code_first::object(quote!(name = "A", name = "B"), quote! { impl Q {} }).to_string();
    assert!(
        dup_name.contains("compile_error"),
        "duplicate container name silently overwritten:\n{dup_name}"
    );
}

#[test]
fn invalid_directives_at_wrong_sites_are_rejected() {
    let bad_obj_dir = code_first::object(quote!(one_of), quote! { impl Q {} }).to_string();
    assert!(
        bad_obj_dir.contains("compile_error"),
        "one_of accepted on #[object]:\n{bad_obj_dir}"
    );

    let bad_field_dir = code_first::object(
        quote!(),
        quote! {
            impl Q {
                #[graphql(one_of)]
                fn a() -> i64 { 1 }
            }
        },
    )
    .to_string();
    assert!(
        bad_field_dir.contains("compile_error"),
        "one_of accepted on #[object] method:\n{bad_field_dir}"
    );

    let bad_param_dir = code_first::object(
        quote!(),
        quote! {
            impl Q {
                fn a(#[graphql(key = "id")] x: i64) -> i64 { x }
            }
        },
    )
    .to_string();
    assert!(
        bad_param_dir.contains("compile_error"),
        "key accepted on parameter:\n{bad_param_dir}"
    );

    let bad_union_dir = artemis_macros_impl::derive_union(quote! {
        #[graphql(key = "id")]
        enum SearchHit {
            Book(Book),
        }
    })
    .to_string();
    assert!(
        bad_union_dir.contains("compile_error"),
        "key accepted on Union:\n{bad_union_dir}"
    );

    let bad_iface_dir = artemis_macros_impl::derive_interface(quote! {
        #[graphql(one_of, field(name = "id", ty = "String"))]
        enum Node {
            Book(Book),
        }
    })
    .to_string();
    assert!(
        bad_iface_dir.contains("compile_error"),
        "one_of accepted on Interface:\n{bad_iface_dir}"
    );
}

#[test]
fn default_and_default_sdl_together_are_rejected() {
    let obj_out = code_first::object(
        quote!(),
        quote! {
            impl Q {
                fn f(#[graphql(default = 1, default_sdl = "2")] x: i64) -> i64 { x }
            }
        },
    )
    .to_string();
    assert!(
        obj_out.contains("compile_error"),
        "default + default_sdl on param silently accepted:\n{obj_out}"
    );

    let iface_out = artemis_macros_impl::derive_interface(quote! {
        #[graphql(field(
            name = "f",
            ty = "i64",
            arg(name = "x", ty = "i64", default = 1, default_sdl = "2")
        ))]
        enum Node {
            Book(Book),
        }
    })
    .to_string();
    assert!(
        iface_out.contains("compile_error"),
        "default + default_sdl on interface arg silently accepted:\n{iface_out}"
    );
}

#[test]
fn union_and_interface_errors_emit_fallback_impls() {
    let u = artemis_macros_impl::derive_union(quote! {
        enum BadUnion { Unit }
    })
    .to_string();
    assert!(u.contains("compile_error"), "{u}");
    assert!(
        u.contains("GraphQLType"),
        "missing fallback GraphQLType:\n{u}"
    );
    assert!(
        u.contains("OutputType"),
        "missing fallback OutputType:\n{u}"
    );
    assert!(u.contains("IntoValue"), "missing fallback IntoValue:\n{u}");

    let i = artemis_macros_impl::derive_interface(quote! {
        enum BadInterface { Named { id: String } }
    })
    .to_string();
    assert!(i.contains("compile_error"), "{i}");
    assert!(
        i.contains("GraphQLType"),
        "missing fallback GraphQLType:\n{i}"
    );
    assert!(
        i.contains("OutputType"),
        "missing fallback OutputType:\n{i}"
    );
    assert!(i.contains("IntoValue"), "missing fallback IntoValue:\n{i}");
}
