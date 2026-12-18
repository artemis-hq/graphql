//! Differential tests across parent object placement (`root_value` borrowed,
//! resolver-cloned shared, resolver-rebuilt unique), object representation
//! (`Linear` / `Hashed`, `Value::object` `SharedSlice` / `Hashed`, `Value::Typed`),
//! and instrumentation mode (none, field callbacks, selective field wrapper).
//!
//! All shapes and placements must agree with the field-callback general
//! reference path on `data`, error sets, and exact document-order error
//! sequences, as well as instrumentation event logs.
//!
//! Raise the case count for stress runs with `ARTEMIS_REVIEW_DIFF_CASES=3000`.

use std::any::Any;
use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use artemis_core::{
    DEFAULT_MAX_DEPTH, ExecutionRequest, FieldError, FieldInstrumentationContext, FieldWrapContext,
    FieldWrapper, GraphQLError, Instrumentation, InstrumentationPhases, NextField, ObjectField,
    OrderedMap, ResolveFuture, ScalarCoercer, Schema, SchemaBuilder, TypedObject, Value, execute,
};

struct Rng(u64);

impl Rng {
    const fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    #[allow(clippy::cast_possible_truncation)]
    const fn below(&mut self, n: usize) -> usize {
        ((self.next() >> 11) as usize) % n
    }

    const fn chance(&mut self, pct: usize) -> bool {
        self.below(100) < pct
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Base {
    Int,
    Float,
    Str,
    Bool,
    Id,
    Color,
    Upper,
    Raw,
    Obj(usize),
    Node,
    Uni,
}

#[derive(Clone, Copy, Debug)]
struct Ty {
    base: Base,
    nn: bool,
    list: u8,
    list_nn: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Res {
    Default,
    Custom,
}

struct FieldSpec {
    name: String,
    ty: Ty,
    res: Res,
    args: bool,
}

struct TypeSpec {
    name: &'static str,
    node: bool,
    fields: Vec<FieldSpec>,
}

const fn t(base: Base) -> Ty {
    Ty {
        base,
        nn: false,
        list: 0,
        list_nn: false,
    }
}

const fn tn(base: Base) -> Ty {
    Ty {
        base,
        nn: true,
        list: 0,
        list_nn: false,
    }
}

const fn l(base: Base, nn: bool, list_nn: bool) -> Ty {
    Ty {
        base,
        nn,
        list: 1,
        list_nn,
    }
}

const fn ll(base: Base) -> Ty {
    Ty {
        base,
        nn: false,
        list: 2,
        list_nn: false,
    }
}

fn fs(name: &str, ty: Ty) -> FieldSpec {
    FieldSpec {
        name: name.to_owned(),
        ty,
        res: Res::Default,
        args: false,
    }
}

fn fc(name: &str, ty: Ty) -> FieldSpec {
    FieldSpec {
        name: name.to_owned(),
        ty,
        res: Res::Custom,
        args: false,
    }
}

const A: usize = 0;
const B: usize = 1;
const C: usize = 2;
const BIG: usize = 3;
const HUGE: usize = 4;

fn types() -> Vec<TypeSpec> {
    let a = TypeSpec {
        name: "A",
        node: true,
        fields: vec![
            fs("id", tn(Base::Id)),
            fs("i", t(Base::Int)),
            fs("inn", tn(Base::Int)),
            fs("f", t(Base::Float)),
            fs("s", t(Base::Str)),
            fs("b", t(Base::Bool)),
            fs("c", t(Base::Color)),
            fs("cn", tn(Base::Color)),
            fs("up", t(Base::Upper)),
            fs("raw", t(Base::Raw)),
            fs("ids", l(Base::Id, false, false)),
            fs("ints", l(Base::Int, true, false)),
            fs("child", t(Base::Obj(B))),
            fs("childn", tn(Base::Obj(B))),
            fs("kids", l(Base::Obj(B), false, false)),
            fs("kidsn", l(Base::Obj(B), true, true)),
            fs("grid", ll(Base::Obj(B))),
            fs("node", t(Base::Node)),
            fs("nodes", l(Base::Node, false, false)),
            fs("un", t(Base::Uni)),
            fs("uns", l(Base::Uni, true, false)),
            fs("me", t(Base::Obj(A))),
            fs("big", t(Base::Obj(BIG))),
            FieldSpec {
                name: "arg".to_owned(),
                ty: t(Base::Int),
                res: Res::Default,
                args: true,
            },
            fc("cs", t(Base::Str)),
            fc("ca", t(Base::Int)),
            fc("cchild", t(Base::Obj(B))),
            fc("ckids", l(Base::Obj(B), false, false)),
        ],
    };
    let b = TypeSpec {
        name: "B",
        node: true,
        fields: vec![
            fs("id", tn(Base::Id)),
            fs("x", t(Base::Int)),
            fs("y", tn(Base::Str)),
            fs("z", t(Base::Color)),
            fs("w", l(Base::Int, false, false)),
            fs("deep", t(Base::Obj(C))),
            fs("deeps", l(Base::Obj(C), true, false)),
            fc("cs", t(Base::Str)),
            fc("ca", t(Base::Int)),
        ],
    };
    let c = TypeSpec {
        name: "C",
        node: false,
        fields: vec![
            fs("id", tn(Base::Id)),
            fs("v", tn(Base::Int)),
            fs("t", t(Base::Str)),
            fs("u", t(Base::Upper)),
        ],
    };
    let mut big_fields = vec![fs("id", tn(Base::Id))];
    for i in 0..18 {
        let ty = match i % 6 {
            0 => t(Base::Int),
            1 => t(Base::Str),
            2 => tn(Base::Int),
            3 => t(Base::Color),
            4 => t(Base::Obj(C)),
            _ => l(Base::Obj(C), false, false),
        };
        big_fields.push(fs(&format!("g{i}"), ty));
    }
    big_fields.push(fc("cs", t(Base::Str)));
    let big = TypeSpec {
        name: "Big",
        node: false,
        fields: big_fields,
    };
    let mut huge_fields = vec![fs("id", tn(Base::Id))];
    for i in 0..300 {
        huge_fields.push(fs(
            &format!("h{i}"),
            if i % 50 == 7 {
                tn(Base::Int)
            } else {
                t(Base::Int)
            },
        ));
    }
    let huge = TypeSpec {
        name: "Huge",
        node: false,
        fields: huge_fields,
    };
    vec![a, b, c, big, huge]
}

fn roots() -> Vec<(&'static str, Ty)> {
    vec![
        ("a", t(Base::Obj(A))),
        ("an", tn(Base::Obj(A))),
        ("la", l(Base::Obj(A), false, false)),
        ("lna", l(Base::Obj(A), true, false)),
        ("nnl", l(Base::Obj(A), true, true)),
        ("lla", ll(Base::Obj(A))),
        ("lb", l(Base::Obj(B), false, false)),
        ("n", t(Base::Node)),
        ("ln", l(Base::Node, false, false)),
        ("u", t(Base::Uni)),
        ("lu", l(Base::Uni, true, false)),
        ("big", t(Base::Obj(BIG))),
        ("lbig", l(Base::Obj(BIG), false, false)),
        ("huge", t(Base::Obj(HUGE))),
        ("lhuge", l(Base::Obj(HUGE), false, false)),
    ]
}

fn ty_sdl(ty: Ty, types: &[TypeSpec]) -> String {
    let name = match ty.base {
        Base::Int => "Int",
        Base::Float => "Float",
        Base::Str => "String",
        Base::Bool => "Boolean",
        Base::Id => "ID",
        Base::Color => "Color",
        Base::Upper => "Upper",
        Base::Raw => "Raw",
        Base::Obj(i) => types[i].name,
        Base::Node => "Node",
        Base::Uni => "U",
    };
    let mut s = if ty.nn {
        format!("{name}!")
    } else {
        name.to_owned()
    };
    for _ in 0..ty.list {
        s = format!("[{s}]");
    }
    if ty.list > 0 && ty.list_nn {
        s.push('!');
    }
    s
}

struct UpperCoercer;

impl ScalarCoercer for UpperCoercer {
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        match value {
            Value::String(s) => Ok(Value::from(s.to_uppercase())),
            _ => Err(FieldError::new("Upper cannot represent a non-string")),
        }
    }

    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        Ok(value.clone())
    }
}

fn pget(parent: &Value, key: &str) -> Value {
    match parent {
        Value::Object(m) => m.get(key).cloned().unwrap_or(Value::Null),
        Value::Typed(o) => o.field(key).map_or(Value::Null, ObjectField::into_value),
        _ => Value::Null,
    }
}

struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

#[derive(Clone)]
struct Holder {
    value: Arc<Value>,
    tree: Arc<Gen>,
    shape: Shape,
}

fn cs_resolver(parent: &Value) -> Result<Value, FieldError> {
    match pget(parent, "s") {
        Value::String(s) if s.starts_with('E') => Err(FieldError::new(format!("cs boom {s}"))),
        Value::String(s) => Ok(Value::from(format!("cs:{s}"))),
        Value::Null => Ok(Value::Null),
        other => Ok(other),
    }
}

fn build_schema(types: &[TypeSpec]) -> Schema {
    let mut sdl = String::from(
        "enum Color { RED GREEN BLUE }\nscalar Upper\nscalar Raw\ninterface Node { id: ID! }\nunion U = A | B | C\n",
    );
    for ty in types {
        let _ = write!(
            sdl,
            "type {}{} {{",
            ty.name,
            if ty.node { " implements Node" } else { "" }
        );
        for f in &ty.fields {
            let _ = write!(
                sdl,
                "\n  {}{}: {}",
                f.name,
                if f.args { "(x: Int)" } else { "" },
                ty_sdl(f.ty, types)
            );
        }
        sdl.push_str("\n}\n");
    }
    sdl.push_str("type Query {");
    for (suffix, ty) in roots() {
        for p in ["d", "c", "f"] {
            let _ = write!(sdl, "\n  {p}_{suffix}: {}", ty_sdl(ty, types));
        }
    }
    sdl.push_str("\n}\n");

    let mut b = SchemaBuilder::new()
        .add_sdl(&sdl)
        .scalar_coercer("Upper", UpperCoercer);
    for (suffix, _) in roots() {
        let key = format!("d_{suffix}");
        let k2 = key.clone();
        b = b.sync_resolver("Query", format!("c_{suffix}"), move |ctx| {
            let h = ctx.data.get::<Holder>().expect("holder");
            Ok(pget(&h.value, &key))
        });
        b = b.sync_resolver("Query", format!("f_{suffix}"), move |ctx| {
            let h = ctx.data.get::<Holder>().expect("holder");
            let fresh = materialize(&h.tree, h.shape);
            Ok(match fresh {
                Value::Object(m) => {
                    let mut out = Value::Null;
                    for (k, v) in m {
                        if k == k2 {
                            out = v;
                        }
                    }
                    out
                }
                _ => Value::Null,
            })
        });
    }
    for tname in ["A", "B", "Big"] {
        b = b.sync_resolver(tname, "cs", |ctx| cs_resolver(ctx.parent));
    }
    for tname in ["A", "B"] {
        b = b.async_resolver(tname, "ca", |ctx| {
            let v = pget(
                ctx.parent,
                if ctx.parent_type.name == "A" {
                    "i"
                } else {
                    "x"
                },
            );
            async move {
                YieldOnce(false).await;
                match v {
                    Value::Boolean(_) => Err(FieldError::new("ca boom")),
                    other => Ok(other),
                }
            }
        });
    }
    b = b.sync_resolver("A", "cchild", |ctx| Ok(pget(ctx.parent, "child")));
    b = b.sync_resolver("A", "ckids", |ctx| Ok(pget(ctx.parent, "kids")));
    b.build().expect("schema builds")
}

#[derive(Debug)]
enum Gen {
    Scalar(Value),
    List(Vec<Gen>),
    Obj(usize, Vec<(String, Gen)>),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Shape {
    Lin,
    Shr,
    Typ,
}

struct Typed<const T: usize>(OrderedMap<String, Value>);

impl<const T: usize> TypedObject for Typed<T> {
    fn type_name(&self) -> &'static str {
        ["A", "B", "C", "Big", "Huge"][T]
    }

    fn field(&self, name: &str) -> Option<ObjectField<'_>> {
        self.0.get(name).map(ObjectField::Value)
    }

    fn to_value_object(&self) -> OrderedMap<String, Value> {
        self.0.clone()
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
    }

    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

fn materialize(g: &Gen, shape: Shape) -> Value {
    match g {
        Gen::Scalar(v) => v.clone(),
        Gen::List(items) => Value::List(items.iter().map(|i| materialize(i, shape)).collect()),
        Gen::Obj(ty, entries) => {
            let pairs: Vec<(String, Value)> = entries
                .iter()
                .map(|(k, v)| (k.clone(), materialize(v, shape)))
                .collect();
            match shape {
                Shape::Lin => Value::Object(pairs.into_iter().collect()),
                Shape::Shr => Value::object(pairs),
                Shape::Typ => {
                    let map: OrderedMap<String, Value> = pairs.into_iter().collect();
                    match *ty {
                        A => Value::Typed(Arc::new(Typed::<A>(map))),
                        B => Value::Typed(Arc::new(Typed::<B>(map))),
                        C => Value::Typed(Arc::new(Typed::<C>(map))),
                        _ => Value::Object(map),
                    }
                }
            }
        }
    }
}

struct DataGen<'s> {
    types: &'s [TypeSpec],
    bad: usize,
}

impl DataGen<'_> {
    #[allow(clippy::cast_possible_wrap, clippy::cast_precision_loss)]
    fn scalar(&self, rng: &mut Rng, base: Base) -> Value {
        let bad = rng.chance(self.bad);
        match base {
            Base::Int => {
                if bad {
                    match rng.below(5) {
                        0 => Value::Int(1 << 40),
                        1 => Value::from("x"),
                        2 => Value::Float(1.5),
                        3 => Value::Float(2.0),
                        _ => Value::Boolean(true),
                    }
                } else {
                    Value::Int(rng.below(100) as i64)
                }
            }
            Base::Float => {
                if bad {
                    match rng.below(3) {
                        0 => Value::Int(3),
                        1 => Value::Float(f64::NAN),
                        _ => Value::from("f"),
                    }
                } else {
                    Value::Float(rng.below(100) as f64 / 4.0)
                }
            }
            Base::Str => {
                if bad {
                    match rng.below(4) {
                        0 => Value::Int(5),
                        1 => Value::Boolean(false),
                        2 => Value::Enum("RED".to_owned()),
                        _ => Value::from(format!("E{}", rng.below(5))),
                    }
                } else {
                    Value::from(format!("s{}", rng.below(10)))
                }
            }
            Base::Bool => {
                if bad {
                    Value::Int(1)
                } else {
                    Value::Boolean(rng.chance(50))
                }
            }
            Base::Id => {
                if bad {
                    match rng.below(3) {
                        0 => Value::Int(7),
                        1 => Value::Float(1.5),
                        _ => Value::Boolean(true),
                    }
                } else {
                    Value::from(format!("id{}", rng.below(50)))
                }
            }
            Base::Color => {
                if bad {
                    match rng.below(4) {
                        0 => Value::Enum("PURPLE".to_owned()),
                        1 => Value::Int(1),
                        2 => Value::from("nope"),
                        _ => Value::from("GREEN"),
                    }
                } else {
                    Value::Enum(["RED", "GREEN", "BLUE"][rng.below(3)].to_owned())
                }
            }
            Base::Upper => {
                if bad {
                    Value::Int(9)
                } else {
                    Value::from(format!("up{}", rng.below(5)))
                }
            }
            Base::Raw => match rng.below(5) {
                0 => Value::Int(1),
                1 => Value::from("raw"),
                2 => Value::List(vec![Value::Int(1), Value::Null]),
                3 => Value::object([("k", Value::Int(1))]),
                _ => Value::Boolean(true),
            },
            _ => unreachable!(),
        }
    }

    #[allow(clippy::cast_possible_wrap)]
    fn object(&self, rng: &mut Rng, ty: usize, depth: usize, abstract_parent: bool) -> Gen {
        let spec = &self.types[ty];
        let mut entries: Vec<(String, Gen)> = Vec::new();
        if abstract_parent && !rng.chance(self.bad / 4) {
            entries.push(("__typename".to_owned(), Gen::Scalar(Value::from(spec.name))));
        } else if rng.chance(10) {
            let name = if rng.chance(50) { spec.name } else { "C" };
            entries.push(("__typename".to_owned(), Gen::Scalar(Value::from(name))));
        }
        let drop_pct = match rng.below(4) {
            0 => 0,
            1 => self.bad / 2,
            _ => self.bad / 6,
        };
        for f in &spec.fields {
            if f.res == Res::Custom {
                continue;
            }
            if rng.chance(drop_pct) {
                continue;
            }
            entries.push((f.name.clone(), self.value(rng, f.ty, depth + 1)));
        }
        if rng.chance(25) {
            for i in 0..rng.below(4) {
                let at = rng.below(entries.len() + 1);
                entries.insert(at, (format!("extra{i}"), Gen::Scalar(Value::Int(i as i64))));
            }
        }
        if rng.chance(30) {
            for i in (1..entries.len()).rev() {
                entries.swap(i, rng.below(i + 1));
            }
        } else if rng.chance(20) && entries.len() > 2 {
            let n = entries.len();
            entries.swap(0, n - 1);
        }
        Gen::Obj(ty, entries)
    }

    fn composite(&self, rng: &mut Rng, base: Base, depth: usize) -> Gen {
        if rng.chance(self.bad / 3) {
            return Gen::Scalar(match rng.below(3) {
                0 => Value::Int(4),
                1 => Value::from("not-an-object"),
                _ => Value::List(Vec::new()),
            });
        }
        match base {
            Base::Obj(i) => self.object(rng, i, depth, false),
            Base::Node => {
                let pick = [A, B][rng.below(2)];
                self.object(rng, pick, depth, true)
            }
            Base::Uni => {
                let pick = [A, B, C][rng.below(3)];
                self.object(rng, pick, depth, true)
            }
            _ => unreachable!(),
        }
    }

    fn item(&self, rng: &mut Rng, ty: Ty, depth: usize) -> Gen {
        let null_pct = if ty.nn { self.bad / 4 } else { 12 };
        if rng.chance(null_pct) {
            return Gen::Scalar(Value::Null);
        }
        match ty.base {
            Base::Obj(_) | Base::Node | Base::Uni => {
                if depth > 4 || (depth > 2 && rng.chance(50)) {
                    Gen::Scalar(Value::Null)
                } else {
                    self.composite(rng, ty.base, depth)
                }
            }
            b => Gen::Scalar(self.scalar(rng, b)),
        }
    }

    fn list(&self, rng: &mut Rng, ty: Ty, depth: usize, level: u8) -> Gen {
        if rng.chance(if ty.list_nn { self.bad / 4 } else { 8 }) {
            return Gen::Scalar(Value::Null);
        }
        if rng.chance(self.bad / 4) {
            return Gen::Scalar(Value::Int(42));
        }
        let n = match rng.below(10) {
            0 => 0,
            1 => 70 + rng.below(70),
            _ => 1 + rng.below(4),
        };
        let n = match depth {
            0 => n,
            1 => n.min(4),
            2 => n.min(2),
            _ => n.min(1),
        };
        Gen::List(
            (0..n)
                .map(|_| {
                    if level > 1 {
                        self.list(rng, ty, depth, level - 1)
                    } else {
                        self.item(rng, ty, depth)
                    }
                })
                .collect(),
        )
    }

    fn value(&self, rng: &mut Rng, ty: Ty, depth: usize) -> Gen {
        if ty.list > 0 {
            self.list(rng, ty, depth, ty.list)
        } else {
            self.item(rng, ty, depth)
        }
    }
}

struct QGen<'s> {
    types: &'s [TypeSpec],
    aliases: usize,
    frags: Vec<(String, String, String)>,
}

impl QGen<'_> {
    const fn dirs(rng: &mut Rng) -> &'static str {
        match rng.below(40) {
            0 => " @skip(if: $no)",
            1 => " @include(if: $yes)",
            2 => " @skip(if: true)",
            3 => " @include(if: $no)",
            4 => " @skip(if: false) @include(if: true)",
            _ => "",
        }
    }

    fn sel_obj(&mut self, rng: &mut Rng, ty: usize, depth: usize) -> String {
        let spec = &self.types[ty];
        let count = match rng.below(12) {
            0 => 1,
            1 => 2,
            2 => 3,
            3 if spec.fields.len() > 12 => 13 + rng.below(8),
            4 if ty == HUGE => 250 + rng.below(40),
            _ => 2 + rng.below(7),
        };
        let leafy = rng.chance(35);
        let no_custom = rng.chance(50);
        let mut out = String::new();
        let mut emitted = 0;
        let mut guard = 0;
        while emitted < count && guard < count * 20 {
            guard += 1;
            match rng.below(20) {
                0 => {
                    let _ = write!(out, " __typename");
                    emitted += 1;
                }
                1 => {
                    self.aliases += 1;
                    let _ = write!(out, " t{}: __typename", self.aliases);
                    emitted += 1;
                }
                2 if depth < 5 => {
                    let cond = match rng.below(3) {
                        0 => String::new(),
                        _ => format!(" on {}", spec.name),
                    };
                    let body = self.sel_obj(rng, ty, depth + 1);
                    let _ = write!(out, " ...{cond}{} {{{body} }}", Self::dirs(rng));
                    emitted += 1;
                }
                3 if depth < 5 => {
                    let existing: Vec<usize> = (0..self.frags.len())
                        .filter(|i| self.frags[*i].1 == spec.name)
                        .collect();
                    let idx = if !existing.is_empty() && rng.chance(50) {
                        existing[rng.below(existing.len())]
                    } else {
                        let idx = self.frags.len();
                        self.frags
                            .push((format!("F{idx}"), spec.name.to_owned(), String::new()));
                        let body = self.sel_obj(rng, ty, depth + 1);
                        self.frags[idx].2 = body;
                        idx
                    };
                    let _ = write!(out, " ...{}{}", self.frags[idx].0, Self::dirs(rng));
                    emitted += 1;
                }
                _ => {
                    let f = &spec.fields[rng.below(spec.fields.len())];
                    let composite = matches!(f.ty.base, Base::Obj(_) | Base::Node | Base::Uni);
                    if leafy && (composite || f.ty.list > 0) {
                        continue;
                    }
                    if no_custom && f.res == Res::Custom {
                        continue;
                    }
                    if composite && depth >= 5 {
                        continue;
                    }
                    let alias = if rng.chance(15) {
                        self.aliases += 1;
                        format!("al{}: ", self.aliases)
                    } else {
                        String::new()
                    };
                    let args = if f.args { "(x: 1)" } else { "" };
                    let name = f.name.clone();
                    let fty = f.ty;
                    let sub = if composite {
                        format!(" {{{} }}", self.sel(rng, fty.base, depth + 1))
                    } else {
                        String::new()
                    };
                    let _ = write!(out, " {alias}{name}{args}{}{sub}", Self::dirs(rng));
                    emitted += 1;
                }
            }
        }
        if emitted == 0 {
            out.push_str(" id");
        }
        out
    }

    fn sel(&mut self, rng: &mut Rng, base: Base, depth: usize) -> String {
        match base {
            Base::Obj(i) => self.sel_obj(rng, i, depth),
            Base::Node | Base::Uni => {
                let mut out = String::new();
                if rng.chance(70) {
                    out.push_str(" __typename");
                }
                if base == Base::Node && rng.chance(60) {
                    out.push_str(" id");
                }
                let members: &[usize] = if base == Base::Node {
                    &[A, B]
                } else {
                    &[A, B, C]
                };
                for &m in members {
                    if rng.chance(70) {
                        let body = self.sel_obj(rng, m, depth + 1);
                        let _ = write!(out, " ... on {} {{{body} }}", self.types[m].name);
                    }
                }
                if out.is_empty() {
                    out.push_str(" __typename");
                }
                out
            }
            _ => String::new(),
        }
    }
}

#[derive(Default)]
struct Logger {
    events: Mutex<Vec<String>>,
}

impl Instrumentation for Logger {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn on_field_start(&self, ctx: &FieldInstrumentationContext<'_>) -> Option<Box<dyn Any + Send>> {
        let line = format!(
            "S {}.{} as {} @{:?}",
            ctx.parent_type.name,
            ctx.field_def.name,
            ctx.response_name,
            &ctx.path[1..]
        );
        self.events.lock().unwrap().push(line);
        Some(Box::new(7_u32))
    }

    fn on_field_end(
        &self,
        ctx: &FieldInstrumentationContext<'_>,
        state: Option<Box<dyn Any + Send>>,
        result: Result<&Value, &GraphQLError>,
    ) {
        let ok = state
            .and_then(|s| s.downcast::<u32>().ok())
            .is_some_and(|v| *v == 7);
        let line = format!(
            "E {}.{} @{:?} state={ok} {}",
            ctx.parent_type.name,
            ctx.field_def.name,
            &ctx.path[1..],
            match result {
                Ok(v) => format!("ok {}", v.to_json_string()),
                Err(e) => format!("err {}", e.message),
            }
        );
        self.events.lock().unwrap().push(line);
    }
}

#[derive(Default)]
struct Wrapper {
    events: Mutex<Vec<String>>,
}

impl FieldWrapper for Wrapper {
    fn wraps_field(
        &self,
        _parent_type: &artemis_core::ObjectType,
        field_def: &artemis_core::FieldDef,
        _has_custom_resolver: bool,
        _depth: usize,
    ) -> bool {
        matches!(
            field_def.name.as_str(),
            "s" | "y" | "cs" | "kids" | "g1" | "h3"
        )
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        self.events.lock().unwrap().push(format!(
            "W {}.{} as {} @{:?}",
            ctx.resolve.parent_type.name,
            ctx.resolve.field_def.name,
            ctx.response_name,
            &ctx.resolve.path[1..]
        ));
        next.resolve(ctx)
    }
}

impl Instrumentation for Wrapper {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn has_field_callbacks(&self) -> bool {
        false
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

fn block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = std::pin::pin!(fut);
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..100_000 {
        if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
            return out;
        }
    }
    panic!("stuck future");
}

struct RunOut {
    exact: String,
    sorted: String,
    log: String,
}

fn run_one(
    schema: &Schema,
    query: &str,
    tree: &Arc<Gen>,
    shape: Shape,
    placement: &str,
    inst: u8,
) -> RunOut {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let root = materialize(tree, shape);
        let holder = Holder {
            value: Arc::new(materialize(tree, shape)),
            tree: Arc::clone(tree),
            shape,
        };
        let mut req = ExecutionRequest::new(query.replace("PLACEMENT", placement));
        req.root_value = root;
        req.data.insert(holder);
        let logger = Arc::new(Logger::default());
        let wrapper = Arc::new(Wrapper::default());
        if inst == 1 {
            req = req.instrumentation(Arc::clone(&logger) as Arc<dyn Instrumentation>);
        }
        if inst == 2 {
            req = req.instrumentation(Arc::clone(&wrapper) as Arc<dyn Instrumentation>);
        }
        let resp = block_on(execute(schema, req));
        let data = resp
            .data
            .as_ref()
            .map_or_else(|| "<none>".to_owned(), Value::to_json_string);
        let mut errs: Vec<String> = resp
            .errors
            .iter()
            .map(|e| {
                let msg = e
                    .message
                    .replace("Query.c_", "Query.d_")
                    .replace("Query.f_", "Query.d_");
                format!("{msg} @{:?} loc={:?}", e.path, e.locations)
            })
            .collect();
        let exact = format!("{data}\n  ERR {}", errs.join("\n  ERR "));
        errs.sort();
        let sorted = format!("{data}\n  ERR {}", errs.join("\n  ERR "));
        let mut events = logger.events.lock().unwrap();
        events.extend(wrapper.events.lock().unwrap().iter().cloned());
        let log = events
            .iter()
            .filter(|l| !l.ends_with("@[]") && !l.contains("@[] state="))
            .cloned()
            .collect::<Vec<_>>()
            .join("\n");
        RunOut { exact, sorted, log }
    }));
    result.unwrap_or_else(|p| {
        let msg = p
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_default();
        RunOut {
            exact: format!("PANIC {msg}"),
            sorted: format!("PANIC {msg}"),
            log: String::new(),
        }
    })
}

fn env_u64(name: &str) -> Option<u64> {
    let v = std::env::var(name).ok()?;
    let v = v.trim();
    v.strip_prefix("0x")
        .map_or_else(|| v.parse().ok(), |hex| u64::from_str_radix(hex, 16).ok())
}

#[test]
#[allow(clippy::too_many_lines)]
fn shape_placement_and_instrumentation_differential() {
    let seed = env_u64("ARTEMIS_REVIEW_DIFF_SEED").unwrap_or(0x5EED_0001);
    let cases = env_u64("ARTEMIS_REVIEW_DIFF_CASES").unwrap_or(100);
    let types = types();
    let schema = build_schema(&types);
    let roots = roots();

    let (mut data_mismatch, mut order_mismatch, mut log_mismatch) = (0u64, 0u64, 0u64);
    let (mut inst_data, mut inst_order, mut wrap_data, mut wrap_order) = (0u64, 0u64, 0u64, 0u64);
    let mut panics = 0u64;
    let mut printed = 0u64;

    for i in 0..cases {
        let mut rng = Rng((seed.wrapping_add(i)).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let (suffix, root_ty) = roots[rng.below(roots.len())];
        let bad = [0, 6, 15, 30][rng.below(4)];
        let dg = DataGen { types: &types, bad };
        let value = dg.value(&mut rng, root_ty, 0);
        let tree = Arc::new(Gen::Obj(
            usize::MAX,
            vec![
                ("noise".to_owned(), Gen::Scalar(Value::Int(1))),
                (format!("d_{suffix}"), value),
            ],
        ));
        let mut qg = QGen {
            types: &types,
            aliases: 0,
            frags: Vec::new(),
        };
        let body = qg.sel(&mut rng, root_ty.base, 0);
        let mut query = format!(
            "query Q($yes: Boolean = true, $no: Boolean = false) {{ x: PLACEMENT_{suffix} {{{body} }} }}"
        );
        let mut reachable: Vec<usize> = Vec::new();
        let mut frontier = body;
        loop {
            let mut grew = false;
            for (idx, (name, _, fbody)) in qg.frags.iter().enumerate() {
                if !reachable.contains(&idx)
                    && frontier
                        .split(|c: char| !c.is_alphanumeric() && c != '.')
                        .any(|tok| tok.strip_prefix("...") == Some(name.as_str()))
                {
                    reachable.push(idx);
                    frontier.push_str(fbody);
                    grew = true;
                }
            }
            if !grew {
                break;
            }
        }
        for idx in reachable {
            let (name, on, fbody) = &qg.frags[idx];
            let _ = write!(query, " fragment {name} on {on} {{{fbody} }}");
        }

        // Baselines: [inst][group]; group 1 = Typed shape (abstract type
        // resolution uses `TypedObject::type_name()`, not `__typename` keys).
        let mut base_out: [[Option<RunOut>; 2]; 3] = [[None, None], [None, None], [None, None]];
        for (inst_idx, inst) in [0u8, 1, 2].into_iter().enumerate() {
            for placement in ["d", "c", "f"] {
                for shape in [Shape::Lin, Shape::Shr, Shape::Typ] {
                    let out = run_one(&schema, &query, &tree, shape, placement, inst);
                    if out.exact.starts_with("PANIC") {
                        panics += 1;
                    }
                    let group = usize::from(shape == Shape::Typ);
                    match &base_out[inst_idx][group] {
                        None => base_out[inst_idx][group] = Some(out),
                        Some(b) => {
                            let kind = if b.sorted != out.sorted {
                                data_mismatch += 1;
                                "DATA/ERRSET"
                            } else if b.exact != out.exact {
                                order_mismatch += 1;
                                "ERRORDER"
                            } else if b.log != out.log {
                                log_mismatch += 1;
                                "INSTLOG"
                            } else {
                                ""
                            };
                            if !kind.is_empty() && printed < 4 {
                                printed += 1;
                                eprintln!(
                                    "MISMATCH[{kind}] case {i} seed {:#x} inst={inst} {placement}/{shape:?} vs baseline\nquery: {}\nroot: {}\n--- base:\n{}\n--- got:\n{}\n",
                                    seed.wrapping_add(i),
                                    query,
                                    materialize(&tree, Shape::Lin).to_json_string(),
                                    if kind == "INSTLOG" { &b.log } else { &b.exact },
                                    if kind == "INSTLOG" {
                                        &out.log
                                    } else {
                                        &out.exact
                                    },
                                );
                            }
                        }
                    }
                }
            }
        }

        for group in [0usize, 1] {
            let off = base_out[0][group].as_ref().unwrap();
            let on = base_out[1][group].as_ref().unwrap();
            let wr = base_out[2][group].as_ref().unwrap();
            if off.sorted != on.sorted {
                inst_data += 1;
                if printed < 4 {
                    printed += 1;
                    eprintln!(
                        "MISMATCH[INST-vs-NOINST DATA] case {i} seed {:#x} group {group}\nquery: {}\n--- off:\n{}\n--- on:\n{}\n",
                        seed.wrapping_add(i),
                        query,
                        off.exact,
                        on.exact
                    );
                }
            } else if off.exact != on.exact {
                inst_order += 1;
                if printed < 4 {
                    printed += 1;
                    eprintln!(
                        "MISMATCH[INST-vs-NOINST ORDER] case {i} seed {:#x} group {group}\nquery: {}\n--- off:\n{}\n--- on:\n{}\n",
                        seed.wrapping_add(i),
                        query,
                        off.exact,
                        on.exact
                    );
                }
            }
            if off.sorted != wr.sorted {
                wrap_data += 1;
                if printed < 4 {
                    printed += 1;
                    eprintln!(
                        "MISMATCH[WRAP-vs-NOINST DATA] case {i} seed {:#x} group {group}\nquery: {}\n--- off:\n{}\n--- wrap:\n{}\n",
                        seed.wrapping_add(i),
                        query,
                        off.exact,
                        wr.exact
                    );
                }
            } else if off.exact != wr.exact {
                wrap_order += 1;
            }
        }
    }

    let summary = format!(
        "cases={cases} shape_data={data_mismatch} shape_order={order_mismatch} inst_log={log_mismatch} \
         inst_vs_noinst_data={inst_data} inst_vs_noinst_order={inst_order} \
         wrap_vs_noinst_data={wrap_data} wrap_vs_noinst_order={wrap_order} panics={panics}"
    );
    // Note: `wrap_vs_noinst_order` is tracked but not asserted equal because a
    // selective `FieldWrapper` turns wrapped child subtrees into async
    // `ResolveFuture` (`StepResult::Pending`) boundaries relative to unwrapped
    // sync siblings in an outer selection set. Within the wrapped mode itself,
    // `shape_order == 0` ensures all placements and parent representations agree
    // on exact order, and `wrap_vs_noinst_data == 0` ensures identical data and
    // error sets.
    assert_eq!(
        data_mismatch + order_mismatch + log_mismatch + inst_data + inst_order + wrap_data + panics,
        0,
        "differential mismatches: {summary}"
    );
}

#[test]
fn deep_nesting_on_2mib_stack() {
    fn build(depth: usize, shape: Shape, via_list: bool) -> Value {
        let mut pairs = vec![
            ("a".to_owned(), Value::Int(1)),
            ("b".to_owned(), Value::from("x")),
            ("c".to_owned(), Value::Int(2)),
            ("e".to_owned(), Value::Int(3)),
        ];
        if depth > 0 {
            let child = build(depth - 1, shape, via_list);
            if via_list {
                pairs.push(("list".to_owned(), Value::List(vec![child])));
            } else {
                pairs.push(("kid".to_owned(), child));
            }
        }
        match shape {
            Shape::Shr => Value::object(pairs),
            _ => Value::Object(pairs.into_iter().collect()),
        }
    }

    let schema = SchemaBuilder::new()
        .add_sdl(
            "type Query { d: N c: N } type N { a: Int! b: String c: Int e: Int kid: N list: [N!]! cs: String }",
        )
        .sync_resolver("Query", "c", |ctx| {
            Ok(pget(ctx.data.get::<Arc<Value>>().expect("held"), "d"))
        })
        .sync_resolver("N", "cs", |ctx| Ok(pget(ctx.parent, "b")))
        .build()
        .unwrap();

    let levels = DEFAULT_MAX_DEPTH - 2;
    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            for via_list in [false, true] {
                for hybrid in [false, true] {
                    let child = if via_list { "list" } else { "kid" };
                    let extra = if hybrid { " cs" } else { "" };
                    let mut inner = format!("a b c e{extra}");
                    for _ in 0..levels {
                        inner = format!("a b c e{extra} {child} {{ {inner} }}");
                    }
                    for shape in [Shape::Lin, Shape::Shr] {
                        for placement in ["d", "c"] {
                            for inst in [false, true] {
                                let query = format!("{{ {placement} {{ {inner} }} }}");
                                let data = build(levels, shape, via_list);
                                let label = format!(
                                    "via_list={via_list} hybrid={hybrid} {shape:?} placement={placement} inst={inst}"
                                );
                                let root = Value::object([("d", data.clone())]);
                                let held = Arc::new(Value::object([("d", data)]));
                                let mut req = ExecutionRequest::new(query);
                                req.root_value = root;
                                req.data.insert(held);
                                if inst {
                                    req = req.instrumentation(
                                        Arc::new(Logger::default()) as Arc<dyn Instrumentation>
                                    );
                                }
                                let resp = block_on(execute(&schema, req));
                                assert!(resp.errors.is_empty(), "{label}: {:?}", resp.errors);
                                assert!(resp.data.is_some(), "{label}");
                            }
                        }
                    }
                }
            }
        })
        .unwrap();
    handle.join().expect("deep_nesting_on_2mib_stack panicked");
}
