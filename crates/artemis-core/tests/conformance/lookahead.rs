//! Public-API tests for `SelectionSetLookahead` and `SelectedField` (moved out of `src/lookahead.rs`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use artemis_parser as ast;

use artemis_core::{
    ExecutionRequest, FieldResolver, OrderedMap, OwnedResolveContext, ResolveContext,
    ResolveFuture, Schema, SchemaBuilder, SelectedField, SelectionSetLookahead, Value, execute,
};

fn block_on<F: std::future::Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime")
        .block_on(fut)
}

fn test_schema<F>(sdl: &str, root_field: &str, inspect: F) -> Schema
where
    F: Fn(SelectionSetLookahead<'_>) + Send + Sync + 'static,
{
    let inspect = Arc::new(inspect);
    SchemaBuilder::new()
        .add_sdl(sdl)
        .sync_resolver("Query", root_field, move |ctx| {
            let lookahead = ctx.selection_set();
            inspect(lookahead);
            Ok(Value::Null)
        })
        .build()
        .expect("valid schema")
}

fn run_query(schema: &Schema, query: &str, vars: OrderedMap<String, Value>) {
    let mut req = ExecutionRequest::new(query);
    req.variables = vars;
    let resp = block_on(execute(schema, req));
    assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
}

const DIRECT_SDL: &str = r"
    type Query { viewer: Viewer }
    type Viewer {
        id: ID!
        userId: ID!
        displayName: String!
        edges: [Edge!]!
        a: LevelA
    }
    type Edge { cursor: String! node: Node! }
    type Node { id: ID! title: String! }
    type LevelA { b: LevelB }
    type LevelB { c: String! }
";

#[test]
fn direct_fields_and_aliases() {
    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let cap_clone = Arc::clone(&captured);

    let schema = test_schema(DIRECT_SDL, "viewer", move |ss| {
        assert_eq!(ss.parent_return_type(), "Viewer");
        assert_eq!(ss.field_nodes().len(), 1);
        assert!(!ss.is_empty());
        assert!(format!("{ss:?}").contains("Viewer"));

        // Aliased field matches by schema field name, NOT alias.
        assert!(ss.contains("displayName"));
        assert!(!ss.contains("handle"));

        let fields = ss.immediate_fields();
        let mut summary = cap_clone.lock().expect("lock");
        for f in &fields {
            summary.push(format!(
                "{}:{}:{}",
                f.name(),
                f.response_name(),
                f.alias().unwrap_or("-")
            ));
            assert!(format!("{f:?}").contains(f.name()));
        }

        let handle_field = fields
            .iter()
            .find(|f| f.response_name() == "handle")
            .expect("aliased displayName");
        assert_eq!(handle_field.name(), "displayName");
        assert_eq!(handle_field.alias(), Some("handle"));
        assert_eq!(handle_field.return_type(), Some("String"));
        assert!(handle_field.field_def().is_some());
        assert!(handle_field.selection_set().is_empty());

        let a_fields: Vec<_> = fields.into_iter().filter(|f| f.name() == "a").collect();
        assert_eq!(a_fields.len(), 2);
        assert_eq!(a_fields[0].response_name(), "firstA");
        assert_eq!(a_fields[1].response_name(), "secondA");
        assert!(a_fields[0].selection_set().contains("b/c"));
        assert!(!a_fields[1].selection_set().contains("b/c"));
        assert!(a_fields[1].selection_set().contains("b"));
    });

    run_query(
        &schema,
        r"
        {
            viewer {
                userId
                handle: displayName
                firstA: a { b { c } }
                secondA: a { b { __typename } }
            }
        }
        ",
        OrderedMap::new(),
    );

    let recorded = captured.lock().expect("lock");
    assert_eq!(
        *recorded,
        vec![
            "userId:userId:-",
            "displayName:handle:handle",
            "a:firstA:firstA",
            "a:secondA:secondA",
        ]
    );
}

#[test]
fn nested_paths_globs_and_contains_any_of() {
    let checked = Arc::new(Mutex::new(false));
    let flag = Arc::clone(&checked);

    let schema = test_schema(DIRECT_SDL, "viewer", move |ss| {
        assert!(ss.contains("edges/node/id"));
        assert!(ss.contains("a/b/c"));
        assert!(!ss.contains("a/b/missing"));
        assert!(!ss.contains("edges/node/missing"));

        // Invalid/empty paths always return false.
        assert!(!ss.contains(""));
        assert!(!ss.contains("/"));
        assert!(!ss.contains("/id"));
        assert!(!ss.contains("id/"));
        assert!(!ss.contains("a//b"));

        // Single-segment and intra-segment globs.
        assert!(ss.contains("*"));
        assert!(ss.contains("*Id"));
        assert!(ss.contains("display*"));
        assert!(ss.contains("user?d"));
        assert!(!ss.contains("missing*"));
        assert!(ss.contains("edges/*/id"));
        assert!(!ss.contains("edges/*/missing"));

        // Multi-segment `**` globbing.
        assert!(ss.contains("**"));
        assert!(ss.contains("**/id"));
        assert!(ss.contains("**/c"));
        assert!(ss.contains("edges/**/id"));
        assert!(ss.contains("edges/**"));
        assert!(!ss.contains("displayName/**"));
        assert!(!ss.contains("**/notSelected"));

        assert!(ss.contains_any_of(&["missing", "a/b/c"]));
        assert!(!ss.contains_any_of(&["missing", "edges/node/missing"]));

        let edges = ss
            .immediate_fields()
            .into_iter()
            .find(|f| f.name() == "edges")
            .expect("edges");
        assert_eq!(edges.return_type(), Some("Edge"));
        let edge_ss = edges.into_selection_set();
        assert!(edge_ss.contains("node/id"));
        assert!(!edge_ss.contains("cursor"));

        *flag.lock().expect("lock") = true;
    });

    run_query(
        &schema,
        r"
        {
            viewer {
                userId
                displayName
                edges {
                    node { id }
                }
                a { b { c } }
            }
        }
        ",
        OrderedMap::new(),
    );
    assert!(*checked.lock().expect("lock"));
}

const FRAGMENT_SDL: &str = r"
    type Query { node: Node }
    type Node {
        id: ID!
        title: String
        child: Node
        meta: Meta
    }
    type Meta { tag: String author: Author }
    type Author { name: String }
";

#[test]
fn named_and_nested_fragments() {
    let checked = Arc::new(Mutex::new(false));
    let checked_clone = Arc::clone(&checked);

    let schema = test_schema(FRAGMENT_SDL, "node", move |ss| {
        assert!(ss.contains("id"));
        assert!(ss.contains("title"));
        assert!(ss.contains("meta/tag"));
        assert!(ss.contains("meta/author/name"));
        assert!(ss.contains("**/author/name"));
        assert!(!ss.contains("child"));

        let names: Vec<_> = ss
            .immediate_fields()
            .into_iter()
            .map(|f| f.name())
            .collect();
        assert_eq!(names, vec!["id", "meta", "title"]);
        *checked_clone.lock().expect("lock") = true;
    });

    run_query(
        &schema,
        r"
        {
            node {
                ...Outer
                ... { title }
            }
        }
        fragment Outer on Node {
            id
            ...InnerMeta
        }
        fragment InnerMeta on Node {
            meta {
                ...MetaFields
            }
        }
        fragment MetaFields on Meta {
            tag
            author { ...AuthorFields }
        }
        fragment AuthorFields on Author {
            name
        }
        ",
        OrderedMap::new(),
    );
    assert!(*checked.lock().expect("lock"));
}

#[test]
fn cyclic_fragments_and_field_cycle_guard() {
    let schema = Schema::from_sdl(FRAGMENT_SDL).expect("schema");
    let doc = ast::parse(
        r"
        query {
            node {
                ...CycleA
                ...FieldCycle
            }
        }
        fragment CycleA on Node { id ...CycleB }
        fragment CycleB on Node { title ...CycleA }
        fragment FieldCycle on Node {
            child {
                ...FieldCycle
            }
        }
        ",
    )
    .into_result()
    .expect("parse");

    let mut fragments = HashMap::new();
    let mut root_field = None;
    for def in &doc.definitions {
        match def {
            ast::Definition::Fragment(f) => {
                fragments.insert(f.name.as_str().to_owned(), f);
            }
            ast::Definition::Operation(op) => {
                if let Some(ast::Selection::Field(f)) = op.selection_set.selections.first() {
                    root_field = Some(f);
                }
            }
            _ => {}
        }
    }
    let field = root_field.expect("root field");
    let vars = OrderedMap::new();
    let lookahead = SelectionSetLookahead::new(
        &schema,
        std::slice::from_ref(&field),
        "Node",
        &fragments,
        &vars,
    );
    assert!(lookahead.contains("id"));
    assert!(lookahead.contains("title"));
    assert!(lookahead.contains("child/child/child"));
    assert!(!lookahead.contains("**/missing"));
    assert!(!lookahead.contains("child/**/missing"));
}

const TYPE_COND_SDL: &str = r"
    type Query {
        node: Node
        search: SearchResult
        covariant: Node
    }
    interface Named { name: String! }
    interface Node implements Named {
        id: ID!
        name: String!
        related: Node
    }
    type ConcreteA implements Node & Named {
        id: ID!
        name: String!
        onlyA: String!
        nested: ConcreteANested
        related: ConcreteA
    }
    type ConcreteANested { deepA: Int! }
    type ConcreteB implements Node & Named {
        id: ID!
        name: String!
        onlyB: Int!
        related: ConcreteB
    }
    type Book { title: String! item: BookDetail }
    type Movie { duration: Int! item: MovieDetail }
    type BookDetail { isbn: String! }
    type MovieDetail { studio: String! }
    union SearchResult = Book | Movie
    type Unrelated { x: String }
";

#[test]
fn interface_type_condition_filtering() {
    let iface_checked = Arc::new(Mutex::new(false));
    let iface_flag = Arc::clone(&iface_checked);
    let iface_schema = test_schema(TYPE_COND_SDL, "node", move |ss| {
        let all: Vec<_> = ss
            .immediate_fields()
            .into_iter()
            .map(|f| f.name())
            .collect();
        assert_eq!(all, vec!["id", "name", "onlyA", "nested", "onlyB"]);

        let a_fields: Vec<_> = ss
            .immediate_fields_for_type("ConcreteA")
            .into_iter()
            .map(|f| f.name())
            .collect();
        assert_eq!(a_fields, vec!["id", "name", "onlyA", "nested"]);

        let b_fields: Vec<_> = ss
            .immediate_fields_for_type("ConcreteB")
            .into_iter()
            .map(|f| f.name())
            .collect();
        assert_eq!(b_fields, vec!["id", "name", "onlyB"]);

        assert!(ss.contains_for_type("ConcreteA", "id"));
        assert!(ss.contains_for_type("ConcreteA", "name"));
        assert!(ss.contains_for_type("ConcreteA", "onlyA"));
        assert!(ss.contains_for_type("ConcreteA", "nested/deepA"));
        assert!(!ss.contains_for_type("ConcreteA", "onlyB"));

        assert!(ss.contains_for_type("ConcreteB", "onlyB"));
        assert!(!ss.contains_for_type("ConcreteB", "onlyA"));
        assert!(!ss.contains_for_type("ConcreteB", "nested/deepA"));

        assert!(ss.immediate_fields_for_type("Unrelated").is_empty());
        assert!(ss.immediate_fields_for_type("NoSuchType").is_empty());
        assert!(!ss.contains_for_type("Unrelated", "id"));
        assert!(!ss.contains_for_type("NoSuchType", "id"));

        *iface_flag.lock().expect("lock") = true;
    });

    run_query(
        &iface_schema,
        r"
        {
            node {
                id
                ... on Named { name }
                ... on ConcreteA {
                    onlyA
                    nested { deepA }
                }
                ...FragB
            }
        }
        fragment FragB on ConcreteB {
            onlyB
        }
        ",
        OrderedMap::new(),
    );
    assert!(*iface_checked.lock().expect("lock"));
}

#[test]
fn union_type_condition_filtering() {
    let union_checked = Arc::new(Mutex::new(false));
    let union_flag = Arc::clone(&union_checked);
    let union_schema = test_schema(TYPE_COND_SDL, "search", move |ss| {
        assert!(ss.contains("title"));
        assert!(ss.contains("duration"));
        assert!(ss.contains("item/isbn"));
        assert!(ss.contains("item/studio"));

        let book_fields: Vec<_> = ss
            .immediate_fields_for_type("Book")
            .into_iter()
            .map(|f| (f.name(), f.return_type()))
            .collect();
        assert_eq!(
            book_fields,
            vec![
                ("__typename", Some("String")),
                ("title", Some("String")),
                ("item", Some("BookDetail")),
            ]
        );
        assert!(ss.contains_for_type("Book", "item/isbn"));
        assert!(!ss.contains_for_type("Book", "item/studio"));
        assert!(!ss.contains_for_type("Book", "duration"));

        let movie_fields: Vec<_> = ss
            .immediate_fields_for_type("Movie")
            .into_iter()
            .map(|f| (f.name(), f.return_type()))
            .collect();
        assert_eq!(
            movie_fields,
            vec![
                ("__typename", Some("String")),
                ("duration", Some("Int")),
                ("item", Some("MovieDetail")),
            ]
        );
        assert!(ss.contains_for_type("Movie", "item/studio"));
        assert!(!ss.contains_for_type("Movie", "item/isbn"));
        assert!(!ss.contains_for_type("Movie", "title"));

        *union_flag.lock().expect("lock") = true;
    });

    run_query(
        &union_schema,
        r"
        {
            search {
                __typename
                ... on Book {
                    title
                    item { isbn }
                }
                ... on Movie {
                    duration
                    item { studio }
                }
            }
        }
        ",
        OrderedMap::new(),
    );
    assert!(*union_checked.lock().expect("lock"));
}

#[test]
fn covariant_and_unimplemented_interface_filtering() {
    let cov_checked = Arc::new(Mutex::new(false));
    let cov_flag = Arc::clone(&cov_checked);
    let cov_schema = test_schema(TYPE_COND_SDL, "covariant", move |ss| {
        let a_fields = ss.immediate_fields_for_type("ConcreteA");
        assert_eq!(a_fields.len(), 1);
        assert_eq!(a_fields[0].name(), "related");
        assert_eq!(a_fields[0].return_type(), Some("ConcreteA"));
        assert_eq!(a_fields[0].field_nodes().len(), 2);
        assert!(a_fields[0].selection_set().contains("id"));
        assert!(a_fields[0].selection_set().contains("onlyA"));
        *cov_flag.lock().expect("lock") = true;
    });

    run_query(
        &cov_schema,
        r"
        {
            covariant {
                related { id }
                ... on ConcreteA {
                    related { onlyA }
                }
            }
        }
        ",
        OrderedMap::new(),
    );
    assert!(*cov_checked.lock().expect("lock"));

    // Interface-implements-interface with zero concrete implementors.
    let bare_schema = Schema::from_sdl(
        r"
        type Query { base: Base }
        interface Base { id: ID! }
        interface Derived implements Base { id: ID! extra: String }
        ",
    )
    .expect("bare schema");
    let doc = ast::parse("{ base { id ... on Derived { extra } } }")
        .into_result()
        .expect("parse");
    let ast::Definition::Operation(op) = &doc.definitions[0] else {
        unreachable!()
    };
    let ast::Selection::Field(base_field) = &op.selection_set.selections[0] else {
        unreachable!()
    };
    let frags = HashMap::new();
    let vars = OrderedMap::new();
    let lookahead = SelectionSetLookahead::new(
        &bare_schema,
        std::slice::from_ref(&base_field),
        "Base",
        &frags,
        &vars,
    );
    assert!(lookahead.contains("id"));
    assert!(lookahead.contains("extra"));
    assert!(lookahead.contains_for_type("Derived", "id"));
    assert!(lookahead.contains_for_type("Derived", "extra"));
}

#[test]
fn skip_and_include_directives_literals_and_variables() {
    let sdl = r"
        type Query { item: Item }
        type Item {
            keptLiteral: String
            skippedLiteral: String
            excludedLiteral: String
            keptVar: String
            skippedVar: String
            excludedVar: String
            inlineKept: String
            inlineSkipped: String
            fragSkippedThenIncluded: String
            fragVarExcluded: String
            bothDirsExcluded: String
            nested: Nested
        }
        type Nested { leaf: String }
    ";

    let checked = Arc::new(Mutex::new(false));
    let flag = Arc::clone(&checked);
    let schema = test_schema(sdl, "item", move |ss| {
        assert!(ss.contains("keptLiteral"));
        assert!(!ss.contains("skippedLiteral"));
        assert!(!ss.contains("excludedLiteral"));

        assert!(ss.contains("keptVar"));
        assert!(!ss.contains("skippedVar"));
        assert!(!ss.contains("excludedVar"));

        assert!(ss.contains("inlineKept"));
        assert!(!ss.contains("inlineSkipped"));

        // First spread of `...Reused` had `@include(if: false)`, second has
        // `@include(if: true)` — the skipped spread must not poison the
        // visited fragment set.
        assert!(ss.contains("fragSkippedThenIncluded"));
        assert!(!ss.contains("fragVarExcluded"));
        assert!(!ss.contains("bothDirsExcluded"));

        // Skipped copy of `nested { leaf }` must not leak `leaf`.
        assert!(!ss.contains("nested/leaf"));
        assert!(!ss.contains("nested"));

        *flag.lock().expect("lock") = true;
    });

    let mut vars = OrderedMap::new();
    vars.insert("doSkip".to_owned(), Value::Boolean(true));
    vars.insert("doNotSkip".to_owned(), Value::Boolean(false));
    vars.insert("doInclude".to_owned(), Value::Boolean(true));
    vars.insert("doNotInclude".to_owned(), Value::Boolean(false));

    run_query(
        &schema,
        r"
        query ($doSkip: Boolean!, $doNotSkip: Boolean!, $doInclude: Boolean!, $doNotInclude: Boolean!) {
            item {
                keptLiteral @skip(if: false) @include(if: true)
                skippedLiteral @skip(if: true)
                excludedLiteral @include(if: false)
                keptVar @skip(if: $doNotSkip) @include(if: $doInclude)
                skippedVar @skip(if: $doSkip)
                excludedVar @include(if: $doNotInclude)
                bothDirsExcluded @include(if: true) @skip(if: $doSkip)
                ... on Item @include(if: $doInclude) { inlineKept }
                ... on Item @skip(if: $doSkip) { inlineSkipped }
                ...Reused @include(if: false)
                ...Reused @include(if: $doInclude)
                ...ExcludedFrag @skip(if: $doSkip)
                nested @skip(if: $doSkip) { leaf }
            }
        }
        fragment Reused on Item { fragSkippedThenIncluded }
        fragment ExcludedFrag on Item { fragVarExcluded }
        ",
        vars,
    );
    assert!(*checked.lock().expect("lock"));

    // All selections excluded -> `is_empty()` is true.
    let empty_checked = Arc::new(Mutex::new(false));
    let empty_flag = Arc::clone(&empty_checked);
    let empty_schema = test_schema(sdl, "item", move |ss| {
        assert!(ss.is_empty());
        assert!(ss.immediate_fields().is_empty());
        *empty_flag.lock().expect("lock") = true;
    });
    run_query(
        &empty_schema,
        "{ item { keptLiteral @skip(if: true) } }",
        OrderedMap::new(),
    );
    assert!(*empty_checked.lock().expect("lock"));
}

#[test]
fn merged_duplicate_field_selections_across_fragments_and_repeated_fields() {
    let sdl = r"
        type Query {
            user: User
        }
        type User {
            id: ID!
            profile: Profile
        }
        type Profile {
            bio: String
            avatar: Avatar
            settings: Settings
        }
        type Avatar { url: String }
        type Settings { theme: String }
    ";

    let checked = Arc::new(Mutex::new(false));
    let flag = Arc::clone(&checked);

    let schema = test_schema(sdl, "user", move |ss| {
        // Merged across repeated top-level `user` fields.
        assert_eq!(ss.field_nodes().len(), 2);
        assert!(ss.contains("id"));
        assert!(ss.contains("profile/bio"));
        assert!(ss.contains("profile/avatar/url"));
        assert!(ss.contains("profile/settings/theme"));

        let fields = ss.immediate_fields();
        let names: Vec<_> = fields.iter().map(SelectedField::name).collect();
        assert_eq!(names, vec!["profile", "id"]);

        let profile = &fields[0];
        assert_eq!(profile.name(), "profile");
        // `profile` was selected inside both `FragA` and `FragB`.
        assert_eq!(profile.field_nodes().len(), 2);
        assert!(std::ptr::eq(profile.field_node(), profile.field_nodes()[0]));

        let profile_ss = profile.selection_set();
        assert_eq!(profile_ss.field_nodes().len(), 2);
        assert!(profile_ss.contains("bio"));
        assert!(profile_ss.contains("avatar/url"));
        assert!(profile_ss.contains("settings/theme"));

        let child_names: Vec<_> = profile_ss
            .immediate_fields()
            .into_iter()
            .map(|f| f.name())
            .collect();
        assert_eq!(child_names, vec!["bio", "avatar", "settings"]);

        *flag.lock().expect("lock") = true;
    });

    run_query(
        &schema,
        r"
        {
            user {
                ...FragA
            }
            user {
                ...FragB
                id
            }
        }
        fragment FragA on User {
            profile {
                bio
                avatar { url }
            }
        }
        fragment FragB on User {
            profile {
                bio
                settings { theme }
            }
        }
        ",
        OrderedMap::new(),
    );
    assert!(*checked.lock().expect("lock"));
}

#[test]
fn owned_resolve_context_selection_set_works() {
    struct OwnedInspector;

    impl FieldResolver for OwnedInspector {
        fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
            let has_b = ctx.selection_set().contains("b");
            ResolveFuture::ok(Value::object([("b", Value::Boolean(has_b))]))
        }

        fn resolve_owned<'a>(
            &'a self,
            ctx: &mut Option<OwnedResolveContext<'a>>,
        ) -> Option<ResolveFuture<'a>> {
            let owned = ctx.take()?;
            Some(ResolveFuture::pending_value(async move {
                let has_b = owned.selection_set().contains("b");
                Ok(Value::object([("b", Value::Boolean(has_b))]))
            }))
        }
    }

    let schema = SchemaBuilder::new()
        .add_sdl("type Query { item: Item } type Item { a: String b: Boolean }")
        .resolver_impl("Query", "item", OwnedInspector)
        .build()
        .expect("schema");
    let resp = block_on(execute(&schema, ExecutionRequest::new("{ item { b } }")));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.expect("data").to_json_string(),
        r#"{"item":{"b":true}}"#
    );
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<SelectionSetLookahead<'static>>();
    assert_send_sync::<SelectedField<'static>>();
};

#[test]
fn interface_narrowed_to_overlapping_interface_keeps_parent_field_defs() {
    // Regression: narrowing an interface parent (`Node`) to an overlapping
    // interface (`Named`) that does not declare `related` used to lose the
    // field's return type, dropping typed fragments under it.
    let schema = Schema::from_sdl(
        r"
        type Query { node: Node }
        interface Named { name: String! }
        interface Node { id: ID! related: Node }
        type ConcreteA implements Node & Named {
            id: ID!
            name: String!
            related: Node
            onlyA: Int
        }
        ",
    )
    .expect("schema");
    let doc = ast::parse("{ node { related { ... on ConcreteA { onlyA } } } }")
        .into_result()
        .expect("parse");
    let ast::Definition::Operation(op) = &doc.definitions[0] else {
        unreachable!()
    };
    let ast::Selection::Field(node_field) = &op.selection_set.selections[0] else {
        unreachable!()
    };
    let frags = HashMap::new();
    let vars = OrderedMap::new();
    let ss = SelectionSetLookahead::new(
        &schema,
        std::slice::from_ref(&node_field),
        "Node",
        &frags,
        &vars,
    );
    assert!(ss.contains("related/onlyA"));

    let named_fields = ss.immediate_fields_for_type("Named");
    assert_eq!(named_fields.len(), 1);
    assert_eq!(named_fields[0].name(), "related");
    assert_eq!(named_fields[0].return_type(), Some("Node"));
    assert_eq!(named_fields[0].selection_set().parent_return_type(), "Node");
    assert!(ss.contains_for_type("Named", "related/onlyA"));
    assert!(ss.contains_for_type("Named", "**/onlyA"));
}

#[test]
fn selected_field_selection_set_borrows_merged_nodes() {
    let schema = Schema::from_sdl(
        "type Query { user: User } type User { profile: Profile } \
         type Profile { bio: String avatar: String }",
    )
    .expect("schema");
    let doc = ast::parse("{ user { profile { bio } profile { avatar } } }")
        .into_result()
        .expect("parse");
    let ast::Definition::Operation(op) = &doc.definitions[0] else {
        unreachable!()
    };
    let ast::Selection::Field(user) = &op.selection_set.selections[0] else {
        unreachable!()
    };
    let frags = HashMap::new();
    let vars = OrderedMap::new();
    let ss =
        SelectionSetLookahead::new(&schema, std::slice::from_ref(&user), "User", &frags, &vars);
    let fields = ss.immediate_fields();
    assert_eq!(fields.len(), 1);
    let profile = &fields[0];
    assert_eq!(profile.field_nodes().len(), 2);
    // Borrowing must not clone the merged node list.
    assert!(std::ptr::eq(
        profile.selection_set().field_nodes().as_ptr(),
        profile.field_nodes().as_ptr()
    ));
    assert!(profile.selection_set().contains("bio"));
    assert!(profile.selection_set().contains("avatar"));
    let owned = profile.clone().into_selection_set();
    assert!(owned.contains("avatar"));
}
