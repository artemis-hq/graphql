//! Interactive execution, incremental delivery, and subscription drivers.

use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use artemis_core::{TypeDef, TypeRef};
use artemis_parser::{Definition, Directive, Selection, SelectionSet};
use artemis_server::stream::Stream;
use artemis_server::{Ctx, Error, PathSegment, Request, Requirements, Response, Server, Value};
use futures_channel::{mpsc, oneshot};

use crate::executor::{Task, Tasks};
use crate::protocol::{
    member, path_to_value, send, send_error, send_line, send_response, send_result, text,
};

/// The key of the value the adapter returns for `uncoercible` at a custom
/// scalar, which every custom scalar's result coercion rejects.
const UNREPRESENTABLE: &str = "unrepresentable";

/// The key used to attach the kit's `parent-values` token to root values,
/// subscription events and resolved objects.
const TOKEN_KEY: &str = "__token";

const BUILTIN_SCALARS: [&str; 5] = ["Int", "Float", "String", "Boolean", "ID"];

// ---------------------------------------------------------------------------
// Explicit Execution State Machine (single synchronization boundary)
// ---------------------------------------------------------------------------

/// What the kit's source stream does next.
pub(crate) enum Action {
    Emit(Option<Value>),
    Complete,
    Fail(String),
}

enum SubscriptionConfig {
    None,
    SingleEvent { event_token: Option<Value> },
    Streamed,
}

enum SourceSlot {
    Waiting(mpsc::UnboundedReceiver<Action>),
    Attached,
}

enum CancelState {
    Armed {
        tx: oneshot::Sender<()>,
        rx: oneshot::Receiver<()>,
    },
    Listening {
        tx: oneshot::Sender<()>,
    },
    CancelledBeforeAttach,
    Closed,
}

#[derive(Clone, Copy)]
enum CancelEvent {
    Attach,
    Trigger,
}

enum CancelEffect {
    None,
    Handle(CancelHandle),
    Fire(oneshot::Sender<()>),
}

enum CancelHandle {
    None,
    AlreadyCancelled,
    Pending(oneshot::Receiver<()>),
}

#[deny(clippy::wildcard_enum_match_arm)]
fn transition_cancel(state: CancelState, event: CancelEvent) -> (CancelState, CancelEffect) {
    match state {
        CancelState::Armed { tx, rx } => match event {
            CancelEvent::Attach => (
                CancelState::Listening { tx },
                CancelEffect::Handle(CancelHandle::Pending(rx)),
            ),
            CancelEvent::Trigger => (CancelState::CancelledBeforeAttach, CancelEffect::None),
        },
        CancelState::Listening { tx } => match event {
            CancelEvent::Attach => (
                CancelState::Listening { tx },
                CancelEffect::Handle(CancelHandle::None),
            ),
            CancelEvent::Trigger => (CancelState::Closed, CancelEffect::Fire(tx)),
        },
        CancelState::CancelledBeforeAttach => match event {
            CancelEvent::Attach => (
                CancelState::Closed,
                CancelEffect::Handle(CancelHandle::AlreadyCancelled),
            ),
            CancelEvent::Trigger => (CancelState::CancelledBeforeAttach, CancelEffect::None),
        },
        CancelState::Closed => match event {
            CancelEvent::Attach => (
                CancelState::Closed,
                CancelEffect::Handle(CancelHandle::AlreadyCancelled),
            ),
            CancelEvent::Trigger => (CancelState::Closed, CancelEffect::None),
        },
    }
}

enum SubscriptionKind {
    None,
    SingleEvent {
        event_token: Option<Value>,
    },
    Streamed {
        source_tx: mpsc::UnboundedSender<Action>,
        source_rx: SourceSlot,
        cancel: CancelState,
    },
}

struct ActiveExecution {
    next_call: i64,
    /// Settles applied so far, for each call's `after` stamp.
    applied: i64,
    pending: HashMap<i64, oneshot::Sender<Value>>,
    subscription: SubscriptionKind,
}

enum ExecutionState {
    Running(ActiveExecution),
    Ended,
}

/// One `execute`: its entire lifecycle lives inside a single `Mutex<ExecutionState>`.
/// Resolvers find it in the request data.
pub(crate) struct Execution {
    id: Value,
    /// Whether the kit asked for `parent-values` tokens on this execution.
    parent_values: bool,
    state: Mutex<ExecutionState>,
}

impl Execution {
    fn new(id: Value, parent_values: bool, config: SubscriptionConfig) -> Self {
        let subscription = match config {
            SubscriptionConfig::None => SubscriptionKind::None,
            SubscriptionConfig::SingleEvent { event_token } => {
                SubscriptionKind::SingleEvent { event_token }
            }
            SubscriptionConfig::Streamed => {
                let (source_tx, source_rx) = mpsc::unbounded();
                let (cancel_tx, cancel_rx) = oneshot::channel();
                SubscriptionKind::Streamed {
                    source_tx,
                    source_rx: SourceSlot::Waiting(source_rx),
                    cancel: CancelState::Armed {
                        tx: cancel_tx,
                        rx: cancel_rx,
                    },
                }
            }
        };
        Self {
            id,
            parent_values,
            state: Mutex::new(ExecutionState::Running(ActiveExecution {
                next_call: 0,
                applied: 0,
                pending: HashMap::new(),
                subscription,
            })),
        }
    }

    fn is_ended(&self) -> bool {
        matches!(*self.state.lock().unwrap(), ExecutionState::Ended)
    }

    fn end(&self) {
        // Drop the pending senders after unlocking: dropping one wakes the
        // task that waits on it.
        let ended = std::mem::replace(&mut *self.state.lock().unwrap(), ExecutionState::Ended);
        drop(ended);
    }

    /// Report a call and return the channel its `settle` arrives on.
    fn call(
        &self,
        path: &[PathSegment],
        return_type: &TypeRef,
        parent: Option<Value>,
    ) -> oneshot::Receiver<Value> {
        let (tx, rx) = oneshot::channel();
        let registration = {
            let mut guard = self.state.lock().unwrap();
            match &mut *guard {
                ExecutionState::Running(active) => {
                    active.next_call += 1;
                    let call = active.next_call;
                    let after = active.applied;
                    active.pending.insert(call, tx);
                    Some((call, after))
                }
                ExecutionState::Ended => None,
            }
        };

        if let Some((call, after)) = registration {
            let mut fields = vec![
                ("type", "call".into()),
                ("id", self.id.clone()),
                ("call", Value::Int(call)),
                ("path", path_to_value(path)),
                ("returnType", Value::String(return_type.to_string())),
                ("after", Value::Int(after)),
            ];
            if let Some(parent) = parent {
                fields.push(("parent", parent));
            }
            send_line(&Value::object(fields).to_json_string());
        }
        rx
    }

    /// Remove and return the pending oneshot sender for `call`, advancing
    /// `applied` atomically.
    fn take_pending_call(&self, call: i64) -> Option<oneshot::Sender<Value>> {
        let mut guard = self.state.lock().unwrap();
        let ExecutionState::Running(active) = &mut *guard else {
            return None;
        };
        let sender = active.pending.remove(&call);
        if sender.is_some() {
            active.applied += 1;
        }
        sender
    }

    fn source_sender(&self) -> Option<mpsc::UnboundedSender<Action>> {
        let guard = self.state.lock().unwrap();
        match &*guard {
            ExecutionState::Running(ActiveExecution {
                subscription: SubscriptionKind::Streamed { source_tx, .. },
                ..
            }) => Some(source_tx.clone()),
            ExecutionState::Running(_) | ExecutionState::Ended => None,
        }
    }

    fn take_source_state(&self) -> SourceState {
        let mut guard = self.state.lock().unwrap();
        let ExecutionState::Running(active) = &mut *guard else {
            return SourceState::Finished;
        };
        match &mut active.subscription {
            SubscriptionKind::None => SourceState::Finished,
            SubscriptionKind::SingleEvent { event_token } => {
                SourceState::SinglePending(event_token.clone())
            }
            SubscriptionKind::Streamed { source_rx, .. } => {
                match std::mem::replace(source_rx, SourceSlot::Attached) {
                    SourceSlot::Waiting(rx) => SourceState::Streamed(rx),
                    SourceSlot::Attached => SourceState::Finished,
                }
            }
        }
    }

    fn attach_cancel(&self) -> CancelHandle {
        let mut guard = self.state.lock().unwrap();
        let ExecutionState::Running(ActiveExecution {
            subscription: SubscriptionKind::Streamed { cancel, .. },
            ..
        }) = &mut *guard
        else {
            return CancelHandle::None;
        };
        let prev = std::mem::replace(cancel, CancelState::Closed);
        let (next, effect) = transition_cancel(prev, CancelEvent::Attach);
        *cancel = next;
        match effect {
            CancelEffect::Handle(handle) => handle,
            CancelEffect::None | CancelEffect::Fire(_) => CancelHandle::None,
        }
    }

    fn trigger_cancel(&self) -> Option<oneshot::Sender<()>> {
        let mut guard = self.state.lock().unwrap();
        let ExecutionState::Running(ActiveExecution {
            subscription: SubscriptionKind::Streamed { cancel, .. },
            ..
        }) = &mut *guard
        else {
            return None;
        };
        let prev = std::mem::replace(cancel, CancelState::Closed);
        let (next, effect) = transition_cancel(prev, CancelEvent::Trigger);
        *cancel = next;
        match effect {
            CancelEffect::Fire(tx) => Some(tx),
            CancelEffect::None | CancelEffect::Handle(_) => None,
        }
    }
}

// ---------------------------------------------------------------------------
// Explicit Subscription Source Stream State Machine
// ---------------------------------------------------------------------------

enum SourceState {
    /// Non-streamed subscription: yields its single event once.
    SinglePending(Option<Value>),
    /// Non-streamed subscription after yielding its event: stays open forever.
    SingleParked,
    /// Kit-driven streamed subscription: yields actions until complete/fail/drop.
    Streamed(mpsc::UnboundedReceiver<Action>),
    /// Streamed subscription that already finished (Complete, Fail, or closed).
    Finished,
}

/// The source stream of a subscription root field, driven by an explicit state
/// enum with drop notification when a streamed source is cancelled early.
struct SourceStream {
    exec: Arc<Execution>,
    state: SourceState,
}

impl SourceStream {
    fn new(exec: Arc<Execution>) -> Self {
        let state = exec.take_source_state();
        Self { exec, state }
    }
}

impl Drop for SourceStream {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn drop(&mut self) {
        match &self.state {
            SourceState::Streamed(_) => {
                if !self.exec.is_ended() {
                    send([
                        ("type", "source-cancelled".into()),
                        ("id", self.exec.id.clone()),
                    ]);
                }
            }
            SourceState::SinglePending(_) | SourceState::SingleParked | SourceState::Finished => {}
        }
    }
}

impl Stream for SourceStream {
    type Item = Result<Value, Error>;

    #[deny(clippy::wildcard_enum_match_arm)]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match std::mem::replace(&mut this.state, SourceState::Finished) {
            SourceState::SinglePending(token) => {
                this.state = SourceState::SingleParked;
                Poll::Ready(Some(Ok(token_object(token.as_ref()))))
            }
            SourceState::SingleParked => {
                this.state = SourceState::SingleParked;
                Poll::Pending
            }
            SourceState::Streamed(mut rx) => match Pin::new(&mut rx).poll_next(cx) {
                Poll::Pending => {
                    this.state = SourceState::Streamed(rx);
                    Poll::Pending
                }
                Poll::Ready(Some(Action::Emit(token))) => {
                    this.state = SourceState::Streamed(rx);
                    Poll::Ready(Some(Ok(token_object(token.as_ref()))))
                }
                Poll::Ready(Some(Action::Fail(message))) => {
                    this.state = SourceState::Finished;
                    Poll::Ready(Some(Err(Error::new(message))))
                }
                Poll::Ready(Some(Action::Complete) | None) => {
                    this.state = SourceState::Finished;
                    Poll::Ready(None)
                }
            },
            SourceState::Finished => Poll::Ready(None),
        }
    }
}

fn token_object(token: Option<&Value>) -> Value {
    match token {
        Some(token) => Value::object([(TOKEN_KEY, token.clone())]),
        None => Value::object::<&str>([]),
    }
}

fn source(exec: Arc<Execution>) -> SourceStream {
    SourceStream::new(exec)
}

// ---------------------------------------------------------------------------
// Outcomes & Resolvers
// ---------------------------------------------------------------------------

/// What a field's named type is, as far as the outcomes need to know.
#[derive(Clone)]
enum Kind {
    Int,
    Float,
    Boolean,
    /// An enum, with its first value.
    Enum(String),
    CustomScalar,
    /// String, ID and the composite types.
    Other,
}

fn kind_of(ctx: &Ctx<'_>) -> Kind {
    let name = ctx.field().ty.type_name();
    match name {
        "Int" => Kind::Int,
        "Float" => Kind::Float,
        "Boolean" => Kind::Boolean,
        "String" | "ID" => Kind::Other,
        _ => match ctx.schema().type_def(name) {
            Some(TypeDef::Enum(e)) => {
                Kind::Enum(e.values.keys().next().cloned().unwrap_or_default())
            }
            Some(TypeDef::Scalar(_)) => Kind::CustomScalar,
            _ => Kind::Other,
        },
    }
}

fn unrepresentable() -> Value {
    Value::object([(UNREPRESENTABLE, Value::Boolean(true))])
}

/// The value a resolver returns for an outcome other than `error`.
fn value_for(ty: &TypeRef, kind: &Kind, outcome: &Value) -> Value {
    let ty = ty.nullable_type();
    match text(outcome, "kind") {
        // A leaf at a list position (a wrong shape) is the number 1.
        "leaf" if ty.is_list() => Value::Int(1),
        // The internal value the kit names, as it is: the integer 4 for an
        // ID, 2147483648 for an Int.
        "leaf" if member(outcome, "value").is_some() => {
            member(outcome, "value").cloned().unwrap_or(Value::Null)
        }
        "leaf" => match kind {
            Kind::Int => Value::Int(1),
            Kind::Float => Value::Float(1.5),
            Kind::Boolean => Value::Boolean(true),
            Kind::Enum(first) => Value::Enum(first.clone()),
            Kind::CustomScalar | Kind::Other => Value::String("v".into()),
        },
        // A value the leaf type can't represent.
        "uncoercible" => match kind {
            Kind::Int => Value::Float(1.2),
            Kind::Float => Value::Float(f64::INFINITY),
            Kind::Enum(_) => Value::Enum("NOT_A_VALUE_OF_THIS_ENUM".into()),
            Kind::Boolean | Kind::CustomScalar | Kind::Other => unrepresentable(),
        },
        // Abstract types resolve through `__typename`, Artemis's default.
        "object" => {
            let typename = Value::String(text(outcome, "type").into());
            match member(outcome, "token") {
                Some(token) => {
                    Value::object([("__typename", typename), (TOKEN_KEY, token.clone())])
                }
                None => Value::object([("__typename", typename)]),
            }
        }
        "list" => {
            let item_ty = match ty {
                TypeRef::List(inner) => inner,
                other => other,
            };
            let items = member(outcome, "items").and_then(Value::as_list);
            Value::List(
                items
                    .unwrap_or_default()
                    .iter()
                    .map(|item| value_for(item_ty, kind, item))
                    .collect(),
            )
        }
        _ => Value::Null,
    }
}

/// The resolver installed on every field: report the call, then complete
/// however the kit says.
fn resolve(ctx: &Ctx<'_>) -> Result<impl Future<Output = Result<Value, Error>> + use<>, Error> {
    let exec = ctx.data_arc::<Execution>()?;
    let ty = ctx.field().ty.clone();
    let kind = kind_of(ctx);
    let path = ctx.path().to_vec();
    let parent = exec.parent_values.then(|| {
        ctx.parent_field_value(TOKEN_KEY)
            .cloned()
            .unwrap_or(Value::Null)
    });
    let rx = exec.call(&path, &ty, parent);
    Ok(async move {
        let outcome = rx
            .await
            .map_err(|_| Error::new("the kit abandoned this call"))?;
        if text(&outcome, "kind") == "error" {
            let path: Vec<String> = path.iter().map(ToString::to_string).collect();
            return Err(Error::new(format!("resolver at {} failed", path.join("."))));
        }
        Ok(value_for(&ty, &kind, &outcome))
    })
}

// ---------------------------------------------------------------------------
// Servers & Incremental Detection
// ---------------------------------------------------------------------------

/// Whether a selection set has a `@defer` or a `@stream`.
fn selections_use_incremental(set: &SelectionSet) -> bool {
    let incremental = |directives: &[Directive]| {
        directives
            .iter()
            .any(|d| matches!(&*d.name.value, "defer" | "stream"))
    };
    set.selections.iter().any(|selection| match selection {
        Selection::Field(field) => {
            incremental(&field.directives)
                || field
                    .selection_set
                    .as_ref()
                    .is_some_and(selections_use_incremental)
        }
        Selection::FragmentSpread(spread) => incremental(&spread.directives),
        Selection::InlineFragment(fragment) => {
            incremental(&fragment.directives) || selections_use_incremental(&fragment.selection_set)
        }
    })
}

/// Whether a document has a `@defer` or a `@stream`. Only a fixture that
/// requires `incremental-defer` or `incremental-stream` does.
fn uses_incremental(document: &str) -> bool {
    artemis_parser::parse_executable(document)
        .document
        .definitions
        .iter()
        .any(|definition| match definition {
            Definition::Operation(operation) => {
                selections_use_incremental(&operation.selection_set)
            }
            Definition::Fragment(fragment) => selections_use_incremental(&fragment.selection_set),
            _ => false,
        })
}

/// A server for `sdl` with the kit's resolver on every field. With
/// `incremental`, its schema also provides `@defer` and `@stream`, which the
/// kit's SDL doesn't declare.
fn build_server(sdl: &str, incremental: bool) -> Result<Server, String> {
    let schema = artemis_core::Schema::from_sdl(sdl).map_err(|e| e.to_string())?;
    let subscription = schema.subscription_type_name().map(str::to_owned);
    let mut builder = Server::builder()
        .sdl(sdl)
        .incremental_delivery(incremental)
        .requirements(Requirements::none());
    for (name, def) in schema.types() {
        if name.starts_with("__") {
            continue;
        }
        match def {
            TypeDef::Scalar(_) if !BUILTIN_SCALARS.contains(&name.as_str()) => {
                builder = builder.scalar(
                    name.clone(),
                    |value| match value.as_object() {
                        Some(o) if o.contains_key(UNREPRESENTABLE) => {
                            Err(Error::new("this scalar cannot represent the value"))
                        }
                        _ => Ok(value.clone()),
                    },
                    |value| Ok(value.clone()),
                );
            }
            TypeDef::Object(object) if Some(name) == subscription.as_ref() => {
                for field in object.fields.keys() {
                    builder = builder
                        .subscription(field.clone(), |ctx| ctx.data_arc::<Execution>().map(source))
                        .subscription_event(field.clone(), |ctx| resolve(&ctx));
                }
            }
            TypeDef::Object(object) => {
                for field in object.fields.keys() {
                    builder = builder.resolver(name.clone(), field.clone(), |ctx| resolve(&ctx));
                }
            }
            _ => {}
        }
    }
    builder.build().map_err(|e| e.to_string())
}

// ---------------------------------------------------------------------------
// Execution Runners & Message Handlers
// ---------------------------------------------------------------------------

/// What the client of a response stream sees next.
enum Step {
    Response(Response),
    Finished,
    Cancelled,
}

/// How an `execute` is run.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// A query or mutation without `@defer` or `@stream`: one response.
    Single,
    /// A query or mutation with `@defer` or `@stream`: one response, or an
    /// incremental stream.
    Incremental,
    /// Non-streamed subscription: yields one event response.
    SubscriptionSingle,
    /// Kit-driven streamed subscription.
    SubscriptionStreamed,
}

/// Run a document with `@defer` or `@stream`. An incremental stream is
/// reported as its initial result (`response`), an `update` for each later
/// result, then `done`. When Artemis acted on no directive the stream holds
/// one complete result, which is the `response` and nothing follows it.
async fn run_incremental(server: Server, request: Request, exec: Arc<Execution>) {
    let mut stream = match server.execute_incremental(request).await {
        Ok(stream) => stream,
        // A request error.
        Err(response) => {
            send_response(&exec.id, &response);
            return;
        }
    };
    let Some(initial) = stream.next().await else {
        send([
            ("type", "stream-error".into()),
            ("id", exec.id.clone()),
            (
                "message",
                "the incremental stream ended without a result".into(),
            ),
        ]);
        return;
    };
    if exec.is_ended() {
        return;
    }
    send_response(&exec.id, &initial);
    if initial.is_last() {
        return;
    }
    while let Some(update) = stream.next().await {
        if exec.is_ended() {
            return;
        }
        send_result("update", &exec.id, &update);
    }
    if !exec.is_ended() {
        send([("type", "done".into()), ("id", exec.id.clone())]);
    }
}

/// Run one `execute` to its response, or its response stream to its end,
/// reporting what a client would see.
async fn run(server: Server, request: Request, exec: Arc<Execution>, mode: Mode) {
    let streamed = match mode {
        Mode::Single => {
            let response = server.execute(request).await;
            if !exec.is_ended() {
                send_response(&exec.id, &response);
            }
            return;
        }
        Mode::Incremental => return run_incremental(server, request, exec).await,
        Mode::SubscriptionSingle => false,
        Mode::SubscriptionStreamed => true,
    };

    let mut stream = match server.subscribe(request).await {
        Ok(stream) => stream,
        // Subscribe gave a single result instead of a stream.
        Err(response) => {
            send_response(&exec.id, &response);
            return;
        }
    };
    if !streamed {
        // One event: the response is the result for that event.
        match stream.next().await {
            Some(response) => send_response(&exec.id, &response),
            None => send([
                ("type", "stream-error".into()),
                ("id", exec.id.clone()),
                (
                    "message",
                    "the response stream ended without a result".into(),
                ),
            ]),
        }
        return;
    }

    let mut cancel_rx = match exec.attach_cancel() {
        CancelHandle::AlreadyCancelled => {
            stream.close();
            if !exec.is_ended() {
                send([("type", "done".into()), ("id", exec.id.clone())]);
            }
            return;
        }
        CancelHandle::Pending(rx) => Some(rx),
        CancelHandle::None => None,
    };

    loop {
        let step = poll_fn(|cx| {
            if let Some(rx) = cancel_rx.as_mut()
                && let Poll::Ready(Ok(())) = Pin::new(rx).poll(cx)
            {
                return Poll::Ready(Step::Cancelled);
            }
            match Pin::new(&mut stream).poll_next(cx) {
                Poll::Ready(Some(response)) => Poll::Ready(Step::Response(response)),
                Poll::Ready(None) => Poll::Ready(Step::Finished),
                Poll::Pending => Poll::Pending,
            }
        })
        .await;
        match step {
            Step::Response(response) => {
                if exec.is_ended() {
                    return;
                }
                send_response(&exec.id, &response);
            }
            Step::Finished => break,
            // The client cancels by dropping the response stream.
            Step::Cancelled => {
                stream.close();
                break;
            }
        }
    }
    if !exec.is_ended() {
        send([("type", "done".into()), ("id", exec.id.clone())]);
    }
}

/// The execution servers, by SDL and whether they provide `@defer` and
/// `@stream`.
pub(crate) type Servers = HashMap<(String, bool), Server>;

/// Start an `execute`: the task that runs it, not yet polled.
fn start(servers: &mut Servers, id: &Value, message: &Value) -> Result<Task, String> {
    let sdl = text(message, "schema");
    let subscription = text(message, "operationType") == "subscription";
    let streamed = subscription && member(message, "stream") == Some(&Value::Boolean(true));
    let mode = if streamed {
        Mode::SubscriptionStreamed
    } else if subscription {
        Mode::SubscriptionSingle
    } else if uses_incremental(text(message, "document")) {
        Mode::Incremental
    } else {
        Mode::Single
    };
    // Only a document that uses the directives gets a schema that provides
    // them: every other fixture runs on the schema as the SDL has it.
    let key = (sdl.to_owned(), mode == Mode::Incremental);
    if !servers.contains_key(&key) {
        servers.insert(key.clone(), build_server(sdl, key.1)?);
    }
    let server = servers[&key].clone();
    let initial_value = member(message, "initialValue").cloned();
    let parent_values = initial_value.is_some();
    let config = match mode {
        Mode::SubscriptionStreamed => SubscriptionConfig::Streamed,
        Mode::SubscriptionSingle => SubscriptionConfig::SingleEvent {
            event_token: member(message, "event").cloned(),
        },
        Mode::Single | Mode::Incremental => SubscriptionConfig::None,
    };
    let exec = Arc::new(Execution::new(id.clone(), parent_values, config));
    let mut request = Request::new(text(message, "document")).data_arc(Arc::clone(&exec));
    if let Some(token) = initial_value {
        request = request.root_value(token_object(Some(&token)));
    }
    if let Some(variables) = member(message, "variables").and_then(Value::as_object) {
        request = request.variables(variables.clone());
    }
    Ok(Task::new(
        Arc::clone(&exec),
        Box::pin(run(server, request, exec, mode)),
    ))
}

/// Complete a pending call with the kit's outcome.
fn settle(tasks: &Tasks, key: &str, id: &Value, message: &Value) {
    let call = member(message, "call").and_then(Value::as_i64).unwrap_or(0);
    let sender = tasks
        .get(key)
        .and_then(|task| task.exec().take_pending_call(call));
    match sender {
        // The receiver may be gone: Artemis dropped that future.
        Some(tx) => {
            let outcome = member(message, "outcome").cloned().unwrap_or(Value::Null);
            let _ = tx.send(outcome);
        }
        None => send_error(id, format!("no pending call {call}")),
    }
}

/// Pass the kit's next step to the source stream it drives.
fn drive_source(tasks: &Tasks, key: &str, id: &Value, message: &Value) {
    let action = match text(message, "action") {
        "emit" => Some(Action::Emit(member(message, "token").cloned())),
        "complete" => Some(Action::Complete),
        "fail" => Some(Action::Fail(text(message, "message").to_owned())),
        _ => None,
    };
    let tx = tasks.get(key).and_then(|task| task.exec().source_sender());
    match (action, tx) {
        // The source may be gone: subscribe gave no stream, and the kit's
        // later steps are then ignored.
        (Some(action), Some(tx)) => {
            let _ = tx.unbounded_send(action);
        }
        (None, _) => send_error(id, "unknown source action"),
        (_, None) => send_error(id, "no streamed subscription to drive"),
    }
}

/// Handle one message of the execution area. Returns whether the adapter
/// says `idle` once the engine has stalled.
pub(crate) fn handle(
    servers: &mut Servers,
    tasks: &mut Tasks,
    id: &Value,
    message: &Value,
) -> bool {
    let key = id.to_json_string();
    match text(message, "type") {
        "execute" => match start(servers, id, message) {
            Ok(task) => {
                tasks.insert(key, task);
            }
            Err(e) => {
                send_error(id, format!("the adapter couldn't build the schema: {e}"));
                return false;
            }
        },
        "settle" => settle(tasks, &key, id, message),
        "source" => drive_source(tasks, &key, id, message),
        "cancel" => {
            let tx = tasks
                .get(&key)
                .and_then(|task| task.exec().trigger_cancel());
            // The stream may have ended already, or never started.
            if let Some(tx) = tx {
                let _ = tx.send(());
            }
        }
        "end" => {
            if let Some(task) = tasks.remove(&key) {
                task.exec().end();
            }
            return false;
        }
        other => eprintln!("artemis adapter: unknown message type {other:?}"),
    }
    true
}

#[cfg(test)]
mod tests {
    use std::task::Waker;

    use super::*;

    #[test]
    fn cancel_before_attach_is_observed_when_attaching() {
        let exec = Execution::new(Value::Int(1), false, SubscriptionConfig::Streamed);
        // Trigger cancel before `run()` attaches -> no sender to fire, transitions to CancelledBeforeAttach.
        assert!(exec.trigger_cancel().is_none());
        // Duplicate trigger stays CancelledBeforeAttach.
        assert!(exec.trigger_cancel().is_none());
        // Attaching sees AlreadyCancelled.
        assert!(matches!(
            exec.attach_cancel(),
            CancelHandle::AlreadyCancelled
        ));
        // Further attaches/triggers in terminal Closed state stay safe.
        assert!(exec.trigger_cancel().is_none());
        assert!(matches!(
            exec.attach_cancel(),
            CancelHandle::AlreadyCancelled
        ));
    }

    #[test]
    fn cancel_after_attach_fires_oneshot_once() {
        let exec = Execution::new(Value::Int(2), false, SubscriptionConfig::Streamed);
        let CancelHandle::Pending(mut rx) = exec.attach_cancel() else {
            panic!("expected pending cancel handle");
        };
        // Duplicate attach does not disturb the active listener.
        assert!(matches!(exec.attach_cancel(), CancelHandle::None));
        let tx = exec.trigger_cancel().expect("sender to fire");
        assert!(exec.trigger_cancel().is_none());
        tx.send(()).unwrap();
        assert_eq!(rx.try_recv(), Ok(Some(())));
    }

    #[test]
    fn execution_end_clears_pending_and_rejects_new_calls() {
        let exec = Execution::new(Value::Int(3), false, SubscriptionConfig::Streamed);
        exec.end();
        assert!(exec.is_ended());
        assert!(exec.take_pending_call(1).is_none());
        assert!(exec.source_sender().is_none());
        assert!(exec.trigger_cancel().is_none());
        assert!(matches!(exec.attach_cancel(), CancelHandle::None));
        assert!(matches!(exec.take_source_state(), SourceState::Finished));
    }

    #[test]
    fn source_stream_transitions_through_emit_fail_complete_and_single_event() {
        let mut cx = Context::from_waker(Waker::noop());

        // Single-event subscription yields once, then stays Pending forever.
        let single_exec = Arc::new(Execution::new(
            Value::Int(10),
            false,
            SubscriptionConfig::SingleEvent {
                event_token: Some(Value::String("tok".into())),
            },
        ));
        let mut single_stream = SourceStream::new(single_exec);
        let Poll::Ready(Some(Ok(ev))) = Pin::new(&mut single_stream).poll_next(&mut cx) else {
            panic!("expected single event");
        };
        assert_eq!(
            ev.as_object().and_then(|o| o.get(TOKEN_KEY)),
            Some(&Value::String("tok".into()))
        );
        assert!(matches!(
            Pin::new(&mut single_stream).poll_next(&mut cx),
            Poll::Pending
        ));

        // Streamed subscription: Emit -> Fail -> Finished (polling again returns None).
        let streamed_exec = Arc::new(Execution::new(
            Value::Int(11),
            false,
            SubscriptionConfig::Streamed,
        ));
        let tx = streamed_exec.source_sender().expect("source sender");
        let mut stream = SourceStream::new(Arc::clone(&streamed_exec));
        // Second attach returns Finished (already attached).
        assert!(matches!(
            streamed_exec.take_source_state(),
            SourceState::Finished
        ));

        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Pending
        ));
        tx.unbounded_send(Action::Emit(None)).unwrap();
        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(Ok(_)))
        ));
        tx.unbounded_send(Action::Fail("boom".into())).unwrap();
        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(Err(_)))
        ));
        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(None)
        ));
        assert!(matches!(stream.state, SourceState::Finished));

        // Streamed subscription: Complete -> Finished.
        let complete_exec = Arc::new(Execution::new(
            Value::Int(12),
            false,
            SubscriptionConfig::Streamed,
        ));
        let tx = complete_exec.source_sender().expect("source sender");
        let mut stream = SourceStream::new(complete_exec);
        tx.unbounded_send(Action::Complete).unwrap();
        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(None)
        ));
        assert!(matches!(stream.state, SourceState::Finished));
    }
}
