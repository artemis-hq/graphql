//! Executable document validation tests ported from `graphql-js`
//! (`src/validation/__tests__/*-test.ts`), covering all 26 GraphQL spec rules.

use artemis_core::{Schema, validate, validate_with_source};
use artemis_parser::parse;

/// Rich test schema modeled after `graphql-js`'s `testSchema` in `validation/__tests__/harness.ts`.
fn test_schema() -> Schema {
    Schema::from_sdl(
        r"
        enum DogCommand { SIT DOWN HEEL }
        enum FurColor { BROWN BLACK TAN SPOTTED }

        interface Being { name(surname: Boolean): String }
        interface Pet implements Being { name(surname: Boolean): String }
        interface Canine implements Being & Pet { name(surname: Boolean): String }

        type Dog implements Being & Pet & Canine {
            name(surname: Boolean): String
            nickname: String
            barkVolume: Int
            barks: Boolean
            doesKnowCommand(dogCommand: DogCommand): Boolean
            isHouseTrained(atOtherHomes: Boolean = true): Boolean
            isAtLocation(x: Int, y: Int): Boolean
        }

        type Cat implements Being & Pet {
            name(surname: Boolean): String
            nickname: String
            meows: Boolean
            meowVolume: Int
            furColor: FurColor
        }

        union CatOrDog = Cat | Dog

        type Human implements Being {
            name(surname: Boolean): String
            pets: [Pet]
            relatives: [Human]
        }

        union HumanOrAlien = Human | Alien
        union DogOrHuman = Dog | Human

        type Alien implements Being {
            name(surname: Boolean): String
            homePlanet: String
        }

        input ComplexInput {
            requiredField: Boolean!
            nonNullField: Boolean! = false
            intField: Int
            stringField: String
            booleanField: Boolean
            stringListField: [String]
        }

        input OneOfInput @oneOf {
            string: String
            int: Int
        }

        type ComplicatedArgs {
            intArgField(intArg: Int): String
            nonNullIntArgField(nonNullIntArg: Int!): String
            stringArgField(stringArg: String): String
            booleanArgField(booleanArg: Boolean): String
            enumArgField(enumArg: FurColor): String
            floatArgField(floatArg: Float): String
            idArgField(idArg: ID): String
            stringListArgField(stringListArg: [String]): String
            stringListNonNullArgField(stringListNonNullArg: [String!]): String
            complexArgField(complexArg: ComplexInput): String
            oneOfArgField(oneOfArg: OneOfInput): String
            multipleReqs(req1: Int!, req2: Int!): String
            nonNullFieldWithDefault(arg: Int! = 0): String
            multipleOpts(opt1: Int = 0, opt2: Int = 0): String
        }

        directive @onQuery on QUERY
        directive @onMutation on MUTATION
        directive @onSubscription on SUBSCRIPTION
        directive @onField on FIELD
        directive @onFragmentDefinition on FRAGMENT_DEFINITION
        directive @onFragmentSpread on FRAGMENT_SPREAD
        directive @onInlineFragment on INLINE_FRAGMENT
        directive @onVariableDefinition on VARIABLE_DEFINITION
        directive @directiveA repeatable on FIELD
        directive @directiveWithReq(arg: Int!) on FIELD

        type Query {
            human(id: ID): Human
            alien: Alien
            dog: Dog
            cat: Cat
            pet: Pet
            catOrDog: CatOrDog
            dogOrHuman: DogOrHuman
            humanOrAlien: HumanOrAlien
            complicatedArgs: ComplicatedArgs
            field: String
        }

        type Mutation {
            doSomething(input: String!): Boolean
        }

        type Subscription {
            newMessage: String
            disallowedSecondRootField: String
        }
        ",
    )
    .expect("valid test schema")
}

fn check(query: &str) -> Vec<String> {
    let schema = test_schema();
    let doc = parse(query).into_result().expect("valid syntax");
    validate_with_source(&schema, &doc, Some(query))
        .into_iter()
        .map(|e| e.message)
        .collect()
}

fn assert_valid(query: &str) {
    let errs = check(query);
    assert!(
        errs.is_empty(),
        "expected valid query, got errors:\n{errs:#?}\nfor query:\n{query}"
    );
}

fn assert_invalid(query: &str, expected_substr: &str) {
    let errs = check(query);
    assert!(
        errs.iter().any(|m| m.contains(expected_substr)),
        "expected error containing {expected_substr:?}, got:\n{errs:#?}\nfor query:\n{query}"
    );
}

#[test]
fn rule_executable_definitions() {
    assert_valid("query Foo { dog { ...Frag } } fragment Frag on Dog { name }");
    assert_invalid(
        "query Foo { dog { name } } type Extra { x: Int }",
        "non-executable",
    );
}

#[test]
fn rule_unique_operation_names() {
    assert_valid("query A { field } query B { field }");
    assert_invalid(
        "query A { field } query A { field }",
        "only one operation named \"A\"",
    );
    assert_invalid(
        "query A { field } mutation A { doSomething(input: \"x\") }",
        "only one operation named \"A\"",
    );
}

#[test]
fn rule_lone_anonymous_operation() {
    assert_valid("{ field }");
    assert_invalid(
        "{ field } query Named { field }",
        "anonymous operation must be the only",
    );
    assert_invalid(
        "{ field } { field }",
        "anonymous operation must be the only",
    );
}

#[test]
fn rule_single_field_subscription() {
    assert_valid("subscription { newMessage }");
    assert_valid("subscription S { ...F } fragment F on Subscription { newMessage }");
    assert_invalid(
        "subscription { newMessage disallowedSecondRootField }",
        "must select only one top level field",
    );
    assert_invalid(
        "subscription { __typename }",
        "must not select an introspection top level field",
    );
}

#[test]
fn rule_fields_on_correct_type_and_scalar_leafs() {
    assert_valid("{ dog { name __typename } __schema { queryType { name } } }");
    assert_invalid(
        "{ dog { meowVolume } }",
        "Cannot query field \"meowVolume\" on type \"Dog\"",
    );
    assert_invalid("{ dog { name { sub } } }", "must not have a selection");
    assert_invalid("{ dog }", "must have a selection of subfields");
}

#[test]
fn rule_overlapping_fields_can_be_merged() {
    // Identical fields merge
    assert_valid("{ dog { name name } }");
    // Mutually exclusive concrete types can select different fields with compatible types
    assert_valid(
        r"
        {
            pet {
                ... on Dog { someValue: nickname }
                ... on Cat { someValue: name }
            }
        }
        ",
    );
    // Different fields on same type conflict
    assert_invalid("{ dog { name: nickname name: name } }", "different fields");
    // Differing arguments conflict
    assert_invalid(
        "{ dog { doesKnowCommand(dogCommand: SIT) doesKnowCommand(dogCommand: DOWN) } }",
        "differing arguments",
    );
    // Conflicting return types even across mutually exclusive concrete types
    assert_invalid(
        r"
        {
            pet {
                ... on Dog { x: barkVolume }
                ... on Cat { x: name }
            }
        }
        ",
        "conflicting types",
    );
    // Conflicting nested subfields inside merged composite fields
    assert_invalid(
        r"
        {
            human {
                pets { ... on Dog { x: name } }
                pets { ... on Dog { x: nickname } }
            }
        }
        ",
        "subfields conflict",
    );
}

#[test]
fn rule_known_and_unique_and_required_arguments() {
    assert_valid("{ dog { isAtLocation(x: 1, y: 2) } }");
    assert_valid("{ complicatedArgs { nonNullFieldWithDefault } }");
    assert_invalid(
        "{ dog { name(unknown: true) } }",
        "Unknown argument \"unknown\"",
    );
    assert_invalid(
        "{ dog { isAtLocation(x: 1, x: 2) } }",
        "only one argument named \"x\"",
    );
    assert_invalid(
        "{ complicatedArgs { multipleReqs(req1: 1) } }",
        "argument \"req2\" of type \"Int!\" is required",
    );
    assert_invalid(
        "{ complicatedArgs { nonNullIntArgField(nonNullIntArg: null) } }",
        "Expected value of type \"Int!\", found null",
    );
}

#[test]
fn rule_fragments_names_types_composite_cycles_unused_and_spreads() {
    assert_valid(
        r"
        query { dog { ...DogFrag } }
        fragment DogFrag on Dog { name }
        ",
    );
    assert_invalid(
        "query { dog { ...F } } fragment F on Dog { name } fragment F on Dog { nickname }",
        "only one fragment named \"F\"",
    );
    assert_invalid(
        "query { dog { ...F } } fragment F on UnknownType { name }",
        "Unknown type \"UnknownType\"",
    );
    assert_invalid(
        "query { dog { ...F } } fragment F on Int { name }",
        "non composite type \"Int\"",
    );
    assert_invalid(
        "query { dog { ...Missing } }",
        "Unknown fragment \"Missing\"",
    );
    assert_invalid(
        "query { dog { ...A } } fragment A on Dog { ...B } fragment B on Dog { ...A }",
        "Cannot spread fragment \"A\" within itself via B",
    );
    assert_invalid(
        "query { dog { name } } fragment Unused on Dog { nickname }",
        "Fragment \"Unused\" is never used",
    );
    assert_invalid(
        "query { dog { ... on Cat { meows } } }",
        "objects of type \"Dog\" can never be of type \"Cat\"",
    );
    assert_valid("query { catOrDog { ... on Pet { name } } }");
}

#[test]
fn rule_values_of_correct_type_and_unique_input_fields() {
    assert_valid(
        r#"
        {
            complicatedArgs {
                intArgField(intArg: 42)
                floatArgField(floatArg: 42)
                idArgField(idArg: 123)
                stringListArgField(stringListArg: "single")
                enumArgField(enumArg: BROWN)
                complexArgField(complexArg: { requiredField: true, stringListField: ["a", null] })
                oneOfArgField(oneOfArg: { string: "hi" })
            }
        }
        "#,
    );
    assert_invalid(
        "{ complicatedArgs { intArgField(intArg: \"nope\") } }",
        "Int cannot represent non-integer value",
    );
    assert_invalid(
        "{ complicatedArgs { intArgField(intArg: 999999999999) } }",
        "32-bit signed integer",
    );
    assert_invalid(
        "{ complicatedArgs { enumArgField(enumArg: INVALID) } }",
        "does not exist in \"FurColor\" enum",
    );
    assert_invalid(
        "{ complicatedArgs { complexArgField(complexArg: { requiredField: true, requiredField: false }) } }",
        "only one input field named \"requiredField\"",
    );
    assert_invalid(
        "{ complicatedArgs { complexArgField(complexArg: { intField: 1 }) } }",
        "requiredField",
    );
    assert_invalid(
        "{ complicatedArgs { complexArgField(complexArg: { requiredField: true, nope: 1 }) } }",
        "Field \"nope\" is not defined by type \"ComplexInput\"",
    );
    assert_invalid(
        "{ complicatedArgs { oneOfArgField(oneOfArg: { string: \"a\", int: 1 }) } }",
        "must specify exactly one key",
    );
    assert_invalid(
        "{ complicatedArgs { oneOfArgField(oneOfArg: { string: null }) } }",
        "must be non-null",
    );
}

#[test]
fn rule_known_and_unique_directives() {
    assert_valid(
        r"
        query Q($v: Int @onVariableDefinition) @onQuery {
            dog @onField @directiveA @directiveA {
                ... on Dog @onInlineFragment { name }
                ...F @onFragmentSpread
            }
            complicatedArgs { intArgField(intArg: $v) }
        }
        fragment F on Dog @onFragmentDefinition { nickname }
        ",
    );
    assert_invalid("{ field @unknownDir }", "Unknown directive \"@unknownDir\"");
    assert_invalid("{ field @onQuery }", "may not be used on FIELD");
    assert_invalid(
        "{ field @onField @onField }",
        "can only be used once at this location",
    );
    assert_invalid(
        "{ field @directiveWithReq }",
        "argument \"arg\" of type \"Int!\" is required",
    );
}

#[test]
fn rule_variables_uniqueness_input_types_defined_used_and_allowed_positions() {
    assert_valid(
        r"
        query Q($a: Int = 1, $b: [String!], $c: Int!) {
            complicatedArgs {
                nonNullIntArgField(nonNullIntArg: $a)
                stringListNonNullArgField(stringListNonNullArg: $b)
                intArgField(intArg: $c)
            }
        }
        ",
    );
    // UniqueVariableNames
    assert_invalid(
        "query ($a: Int, $a: String) { complicatedArgs { intArgField(intArg: $a) } }",
        "only one variable named \"$a\"",
    );
    // VariablesAreInputTypes
    assert_invalid(
        "query ($a: Dog) { complicatedArgs { intArgField(intArg: $a) } }",
        "cannot be non-input type \"Dog\"",
    );
    // NoUndefinedVariables (direct and via fragment)
    assert_invalid(
        "query Q { complicatedArgs { intArgField(intArg: $missing) } }",
        "Variable \"$missing\" is not defined by operation \"Q\"",
    );
    assert_invalid(
        "query Q { complicatedArgs { ...F } } fragment F on ComplicatedArgs { intArgField(intArg: $missing) }",
        "Variable \"$missing\" is not defined by operation \"Q\"",
    );
    // NoUnusedVariables
    assert_invalid(
        "query Q($unused: Int) { field }",
        "Variable \"$unused\" is never used in operation \"Q\"",
    );
    // VariablesInAllowedPosition: nullable var passed to non-null arg without default
    assert_invalid(
        "query ($a: Int) { complicatedArgs { nonNullIntArgField(nonNullIntArg: $a) } }",
        "Variable \"$a\" of type \"Int\" used in position expecting type \"Int!\"",
    );
    // VariablesInAllowedPosition: nullable var with default value IS allowed in non-null arg
    assert_valid(
        "query ($a: Int = 1) { complicatedArgs { nonNullIntArgField(nonNullIntArg: $a) } }",
    );
    // VariablesInAllowedPosition: nullable var passed to non-null arg that has a schema default IS allowed
    assert_valid("query ($a: Int) { complicatedArgs { nonNullFieldWithDefault(arg: $a) } }");
    // VariablesInAllowedPosition: nullable var in @oneOf field is disallowed
    assert_invalid(
        "query ($s: String) { complicatedArgs { oneOfArgField(oneOfArg: { string: $s }) } }",
        "must be non-nullable to be used for OneOf Input Object field",
    );
    assert_valid(
        "query ($s: String!) { complicatedArgs { oneOfArgField(oneOfArg: { string: $s }) } }",
    );

    // Ensure validate() without source works too
    let schema = test_schema();
    let doc = parse("{ field }").into_result().unwrap();
    assert_eq!(validate(&schema, &doc), []);
}
