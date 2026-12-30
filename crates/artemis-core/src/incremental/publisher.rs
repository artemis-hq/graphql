//! The incremental publisher: turns finished execution units into payloads.
//!
//! It keeps the graph of deferred fragments, deferred grouped field sets and
//! streams (each with a [`RecordPhase`]), decides what runs when, and hands
//! payload events to [`PayloadBuilder`]:
//!
//! - **Release.** Records of the initial result (and of a stream item batch)
//!   are announced in the payload that delivers that result. A fragment
//!   nested in a deferred fragment is announced in the payload where its
//!   parent completes (parent before child); a stream found inside a
//!   deferred fragment's fields likewise. Work only starts once released, so
//!   nothing runs for a fragment the client has not been told about, and the
//!   initial payload is never delayed by deferred work.
//! - **Grouped field sets** start when the first of their fragments is
//!   released; their results are held (`Settled`) until the first of their
//!   fragments completes, then delivered once (under the released fragment
//!   with the longest path, plus `subPath`).
//! - **A fragment completes** once released and all of its grouped field
//!   sets settled. **A fragment fails** when one of its grouped field sets
//!   nulled the fragment boundary: `completed` with the errors, and every
//!   descendant is cancelled without being announced.
//! - **Streams** run one batch at a time: the rest of a list in one batch,
//!   a list stream one item per batch. Items and their errors go in an
//!   `incremental` entry; a non-null item error or a source error ends the
//!   stream with `completed` + errors.
//! - **Batching and ordering.** Each payload carries everything that
//!   finished in the same poll. `hasNext` is `false` on the payload after
//!   which nothing is pending.
//! - **Dispatch.** All running units are polled together under one
//!   [`DispatchDriver`]: a dataloader wave fires only once every running
//!   unit has queued its keys, so loads of sibling deferred fragments batch.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures_core::Stream;

use crate::dispatch::{BatchDispatcher, ChainedDispatch, DispatchDriver};
use crate::error::{GraphQLError, PathSegment};
use crate::executor::{ExecutionResponse, StepResult};
use crate::incremental::exec::{
    BatchEnd, GroupDone, GroupRecord, NewRecord, OpCtx, StreamDeliveredItems, StreamDone,
    StreamRecord, UnitOutcome, run_initial, start_group_step, start_stream_batch,
};
use crate::incremental::lifecycle::{
    PublishCommitAction, PublishCommitEvent, PublishCommitPhase, PublisherEvent, PublisherPhase,
    RecordEvent, RecordPhase, StreamAction, StreamEvent, StreamPhase, publish_commit_transition,
    publisher_transition, record_transition, stream_transition,
};
use crate::incremental::wire::PayloadBuilder;
use crate::map::OrderedMap;
use crate::resolver::BoxFuture;
use crate::timeout::{
    CancelGuard, Cancellation, CancelledFuture, TimeoutBudget, Timer, incremental_timeout_response,
    request_timeout_response, sleep,
};
use crate::value::Value;

fn check_transition(from: RecordPhase, event: RecordEvent) -> RecordPhase {
    record_transition(from, event)
        .unwrap_or_else(|| panic!("invalid record transition {from:?} on {event:?}"))
}

enum FragmentState {
    Pending {
        path: Vec<PathSegment>,
        label: Option<String>,
    },
    Executing {
        id: String,
        /// Length of `path`, preserved after announcement moves `path` into
        /// the `pending` payload entry.
        path_len: usize,
    },
    /// Failed before it was announced (`RecordPhase::Failed`): holds its
    /// announcement metadata and errors until its parent completes (I-5).
    Failed {
        path: Vec<PathSegment>,
        label: Option<String>,
        errors: Vec<GraphQLError>,
    },
    Delivered,
    Errored,
    Cancelled,
}

impl FragmentState {
    const fn phase(&self) -> RecordPhase {
        match self {
            Self::Pending { .. } => RecordPhase::Pending,
            Self::Executing { .. } => RecordPhase::Executing,
            Self::Failed { .. } => RecordPhase::Failed,
            Self::Delivered => RecordPhase::Delivered,
            Self::Errored => RecordPhase::Errored,
            Self::Cancelled => RecordPhase::Cancelled,
        }
    }
}

struct Fragment {
    /// The enclosing deferred fragment.
    parent: Option<usize>,
    /// `true` once in the graph: a grouped field set of it (or of a
    /// descendant) exists. A deferred fragment whose fields all execute
    /// elsewhere is never announced (graphql-js only adds fragments to its
    /// incremental graph through their grouped field sets).
    attached: bool,
    state: FragmentState,
    groups: Vec<usize>,
    pending_groups: usize,
    child_fragments: Vec<usize>,
    child_streams: Vec<usize>,
}

/// A record of `add_records` past its first pass: a grouped field set
/// already linked to its fragments, or a stream.
enum Linked<'a> {
    Group(usize),
    Stream(Box<StreamRecord<'a>>),
}

enum GroupState<'a> {
    Pending {
        record: GroupRecord<'a>,
    },
    /// Released and queued in `to_start`, waiting for its execution to start.
    Queued {
        record: GroupRecord<'a>,
    },
    /// Execution is in flight.
    Running,
    Settled {
        path: Vec<PathSegment>,
        data: Value,
        errors: Vec<GraphQLError>,
        extensions: OrderedMap<String, Value>,
    },
    Delivered,
    Errored,
    Cancelled,
}

impl GroupState<'_> {
    const fn phase(&self) -> RecordPhase {
        match self {
            Self::Pending { .. } => RecordPhase::Pending,
            Self::Queued { .. } | Self::Running => RecordPhase::Executing,
            Self::Settled { .. } => RecordPhase::Settled,
            Self::Delivered => RecordPhase::Delivered,
            Self::Errored => RecordPhase::Errored,
            Self::Cancelled => RecordPhase::Cancelled,
        }
    }
}

struct Group<'a> {
    fragments: Vec<usize>,
    state: GroupState<'a>,
}

enum StreamRecordState<'a> {
    Pending {
        path: Vec<PathSegment>,
        label: Option<String>,
        record: Box<StreamRecord<'a>>,
    },
    /// Announced and idle between batches (kept boxed so async batches reuse
    /// the same allocation across items).
    ExecutingIdle {
        id: String,
        record: Box<StreamRecord<'a>>,
    },
    /// Announced and currently executing a batch.
    ExecutingRunning {
        id: String,
    },
    Delivered,
    Errored,
    Cancelled,
}

impl StreamRecordState<'_> {
    const fn phase(&self) -> RecordPhase {
        match self {
            Self::Pending { .. } => RecordPhase::Pending,
            Self::ExecutingIdle { .. } | Self::ExecutingRunning { .. } => RecordPhase::Executing,
            Self::Delivered => RecordPhase::Delivered,
            Self::Errored => RecordPhase::Errored,
            Self::Cancelled => RecordPhase::Cancelled,
        }
    }
}

struct StreamState<'a> {
    state: StreamRecordState<'a>,
    /// Fragments whose completion releases the stream (empty: released
    /// with the result that found it).
    parents: Vec<usize>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Task {
    Group(usize),
    Stream(usize),
}

enum Done<'a> {
    Group(usize, GroupDone<'a>),
    Stream(usize, StreamDone<'a>),
}

/// How one pass over the running (and newly started) units ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PassEnd {
    /// Every unit that finished in this pass committed.
    Committed,
    /// A unit aborted on cancellation, or was not started because of it; the
    /// pass stopped there. Units that committed before it still count: they may
    /// have been the last live work.
    TimedOut,
}

/// A running incremental unit future carrying its own task index, stored
/// directly without a second `Box::pin` wrapper or a parallel `Task` tag.
enum RunningFuture<'a> {
    Group(usize, BoxFuture<'a, UnitOutcome<GroupDone<'a>>>),
    Stream(usize, BoxFuture<'a, UnitOutcome<StreamDone<'a>>>),
}

impl<'a> RunningFuture<'a> {
    #[inline]
    fn task(&self) -> Task {
        match self {
            Self::Group(g, _) => Task::Group(*g),
            Self::Stream(s, _) => Task::Stream(*s),
        }
    }

    #[inline]
    fn poll_task(&mut self, cx: &mut Context<'_>) -> Poll<UnitOutcome<Done<'a>>> {
        match self {
            Self::Group(g, fut) => {
                let g = *g;
                fut.as_mut()
                    .poll(cx)
                    .map(|out| out.map(|d| Done::Group(g, d)))
            }
            Self::Stream(s, fut) => {
                let s = *s;
                fut.as_mut()
                    .poll(cx)
                    .map(|out| out.map(|d| Done::Stream(s, d)))
            }
        }
    }
}

/// Whose result new records were found in.
#[derive(Clone, Copy)]
enum Owner {
    /// Delivered in the current payload: release at once.
    Delivered,
    /// A grouped field set's result, delivered when one of its fragments
    /// completes.
    Group(usize),
}

#[derive(Default)]
struct Graph<'a> {
    /// Fragments indexed directly by their dense discovery key (`OpCtx::next_key`).
    fragments: Vec<Option<Fragment>>,
    groups: Vec<Group<'a>>,
    streams: Vec<StreamState<'a>>,
    next_id: usize,
    to_start: Vec<Task>,
    /// Streams whose next batch starts after the current payload (one
    /// batch per payload, so an endless ready stream still yields).
    resume: Vec<usize>,
    payload: PayloadBuilder,
}

impl<'a> Graph<'a> {
    #[inline]
    fn frag(&self, key: usize) -> Option<&Fragment> {
        self.fragments.get(key).and_then(Option::as_ref)
    }

    #[inline]
    fn frag_mut(&mut self, key: usize) -> Option<&mut Fragment> {
        self.fragments.get_mut(key).and_then(Option::as_mut)
    }

    fn insert_fragment(&mut self, key: usize, fragment: Fragment) {
        if key >= self.fragments.len() {
            self.fragments.resize_with(key + 1, || None);
        }
        self.fragments[key] = Some(fragment);
    }

    fn next_id(&mut self) -> String {
        let id = self.next_id.to_string();
        self.next_id += 1;
        id
    }

    fn has_next(&self) -> bool {
        self.fragments
            .iter()
            .flatten()
            .any(|f| f.attached && f.state.phase().owes_output())
            || self.streams.iter().any(|s| s.state.phase().is_live())
    }

    fn task_live(&self, task: Task) -> bool {
        match task {
            Task::Group(g) => self.groups[g].state.phase() == RecordPhase::Executing,
            Task::Stream(s) => self.streams[s].state.phase() == RecordPhase::Executing,
        }
    }

    /// Add the records a unit found: fragments first (detached), then every
    /// grouped field set is linked to its fragments, then, in the order they
    /// were found, each grouped field set attaches its fragments (and their
    /// ancestors) to the graph, releasing whatever can be released, and each
    /// stream is added.
    ///
    /// Linking every grouped field set before attaching any matters: whether
    /// a fragment is empty (and its children are promoted past it) is
    /// decided by its grouped field sets, and a nested fragment's fields can
    /// come before its parent's in the document (`spec/Publisher.tla`,
    /// I-4).
    fn add_records(&mut self, records: Vec<NewRecord<'a>>, owner: Owner) {
        if records.is_empty() {
            return;
        }
        let owner_fragments = match owner {
            Owner::Delivered => Vec::new(),
            Owner::Group(g) => self.groups[g].fragments.clone(),
        };
        let mut rest = Vec::with_capacity(records.len());
        for record in records {
            match record {
                NewRecord::Fragment(f) => {
                    self.insert_fragment(
                        f.key,
                        Fragment {
                            parent: f.parent.or_else(|| owner_fragments.first().copied()),
                            attached: false,
                            state: FragmentState::Pending {
                                path: f.path,
                                label: f.label,
                            },
                            groups: Vec::new(),
                            pending_groups: 0,
                            child_fragments: Vec::new(),
                            child_streams: Vec::new(),
                        },
                    );
                }
                NewRecord::Group(g) => rest.push(Linked::Group(self.link_group(g))),
                NewRecord::Stream(s) => rest.push(Linked::Stream(Box::new(s))),
            }
        }
        for record in rest {
            match record {
                Linked::Group(idx) => self.place_group(idx),
                Linked::Stream(s) => self.add_stream(s, &owner_fragments),
            }
        }
    }

    /// Add a grouped field set and count it on its fragments.
    fn link_group(&mut self, mut record: GroupRecord<'a>) -> usize {
        let idx = self.groups.len();
        let fragments = std::mem::take(&mut record.fragments);
        for &key in &fragments {
            if let Some(frag) = self.frag_mut(key) {
                frag.groups.push(idx);
                frag.pending_groups += 1;
            }
        }
        self.groups.push(Group {
            fragments,
            state: GroupState::Pending { record },
        });
        idx
    }

    /// Attach a linked grouped field set's fragments, then start it if one
    /// of them is announced, or cancel it if none is live.
    fn place_group(&mut self, idx: usize) {
        let n = self.groups[idx].fragments.len();
        for i in 0..n {
            let key = self.groups[idx].fragments[i];
            self.attach(key);
        }
        if self.groups[idx].state.phase() != RecordPhase::Pending {
            return; // Started by a fragment released just now.
        }
        let mut live = false;
        let mut released = false;
        for i in 0..n {
            let key = self.groups[idx].fragments[i];
            if let Some(f) = self.frag(key) {
                let phase = f.state.phase();
                live |= phase.is_live();
                released |= phase == RecordPhase::Executing;
            }
        }
        if !live {
            self.cancel_group(idx);
        } else if released {
            self.start_group(idx);
        }
    }

    /// A stream is released with the result that found it, or when one of
    /// the fragments delivering that result completes.
    fn add_stream(&mut self, mut record: Box<StreamRecord<'a>>, parents: &[usize]) {
        let idx = self.streams.len();
        let path = record.path.clone();
        let label = record.label.take();
        self.streams.push(StreamState {
            state: StreamRecordState::Pending {
                path,
                label,
                record,
            },
            parents: parents.to_vec(),
        });
        if parents.is_empty() {
            self.release_stream(idx);
            return;
        }
        let mut any_live = false;
        let mut any_done = false;
        for &parent in parents {
            if let Some(frag) = self.frag_mut(parent) {
                frag.child_streams.push(idx);
                let phase = frag.state.phase();
                any_live |= phase.is_live();
                any_done |= phase == RecordPhase::Delivered;
            }
        }
        if any_done {
            self.release_stream(idx);
        } else if !any_live {
            self.cancel_stream(idx);
        }
    }

    /// Put fragment `key` (and its ancestors) in the graph: released when it
    /// has no parent or its parent completed, otherwise waiting for it.
    ///
    /// Ancestors without grouped field sets are skipped (graphql-js
    /// `_promoteNonEmptyToRoot`): a deferred fragment whose fields all
    /// execute elsewhere is never announced, and its children wait for its
    /// nearest ancestor that has fields (or are released at once).
    fn attach(&mut self, key: usize) {
        let mut chain = crate::depth::InlineStack::<(usize, usize), 8>::new((0, 0));
        let mut cur = key;
        let root_to_release = loop {
            let Some(frag) = self.frag_mut(cur) else {
                break None;
            };
            if frag.attached {
                break None;
            }
            frag.attached = true;
            let mut parent = frag.parent;
            while let Some(p) = parent {
                match self.frag(p) {
                    Some(f) if f.groups.is_empty() => parent = f.parent,
                    _ => break,
                }
            }
            match parent {
                None => break Some(cur),
                Some(p) => {
                    chain.push((cur, p));
                    cur = p;
                }
            }
        };
        if let Some(root) = root_to_release {
            self.release_fragment(root);
        }
        while let Some((child, parent)) = chain.pop() {
            self.attach_fragment(child, parent);
        }
    }

    /// Make `child` wait for `parent` (or follow its fate if it is final).
    fn attach_fragment(&mut self, child: usize, parent: usize) {
        let parent_phase = self.frag(parent).map(|p| p.state.phase());
        match parent_phase {
            Some(RecordPhase::Pending | RecordPhase::Executing | RecordPhase::Settled) => {
                if let Some(p) = self.frag_mut(parent) {
                    p.child_fragments.push(child);
                }
            }
            Some(RecordPhase::Delivered) => {
                if matches!(
                    self.frag(child).map(|c| c.state.phase()),
                    Some(RecordPhase::Pending | RecordPhase::Failed)
                ) {
                    self.release_fragment(child);
                }
            }
            Some(RecordPhase::Errored | RecordPhase::Cancelled | RecordPhase::Failed) | None => {
                self.cancel_fragment(child);
            }
        }
    }

    fn release_fragment(&mut self, key: usize) {
        let mut to_release = crate::depth::InlineStack::<usize, 8>::new(0);
        to_release.push(key);
        while let Some(cur) = to_release.pop() {
            if self.release_fragment_one(cur) {
                self.check_complete_one(cur, &mut to_release);
            }
        }
    }

    fn release_fragment_one(&mut self, key: usize) -> bool {
        let id = self.next_id();
        let frag = self.frag_mut(key).expect("released fragment exists");
        let next = check_transition(frag.state.phase(), RecordEvent::Release);
        match std::mem::replace(&mut frag.state, FragmentState::Cancelled) {
            FragmentState::Failed {
                path,
                label,
                errors,
            } => {
                debug_assert_eq!(next, RecordPhase::Errored);
                frag.state = FragmentState::Errored;
                // I-5: its failure is reported in the payload announcing it.
                self.payload.announce(id.clone(), path, label);
                self.payload.complete(id, errors);
                false
            }
            FragmentState::Pending { path, label } => {
                debug_assert_eq!(next, RecordPhase::Executing);
                let path_len = path.len();
                frag.state = FragmentState::Executing {
                    id: id.clone(),
                    path_len,
                };
                let n_groups = frag.groups.len();
                self.payload.announce(id, path, label);
                for i in 0..n_groups {
                    let g = self.frag(key).expect("checked above").groups[i];
                    if self.groups[g].state.phase() == RecordPhase::Pending {
                        self.start_group(g);
                    }
                }
                true
            }
            _ => unreachable!("record_transition allows Release only from Pending or Failed"),
        }
    }

    fn start_group(&mut self, g: usize) {
        let group = &mut self.groups[g];
        let next = check_transition(group.state.phase(), RecordEvent::Release);
        debug_assert_eq!(next, RecordPhase::Executing);
        match std::mem::replace(&mut group.state, GroupState::Running) {
            GroupState::Pending { record } => {
                group.state = GroupState::Queued { record };
            }
            _ => unreachable!("record_transition allows Release only from Pending"),
        }
        self.to_start.push(Task::Group(g));
    }

    fn release_stream(&mut self, s: usize) {
        let id = self.next_id();
        let stream = &mut self.streams[s];
        let next = check_transition(stream.state.phase(), RecordEvent::Release);
        debug_assert_eq!(next, RecordPhase::Executing);
        let (path, label) = match std::mem::replace(&mut stream.state, StreamRecordState::Cancelled)
        {
            StreamRecordState::Pending {
                path,
                label,
                record,
            } => {
                stream.state = StreamRecordState::ExecutingIdle {
                    id: id.clone(),
                    record,
                };
                (path, label)
            }
            _ => unreachable!("record_transition allows Release only from Pending"),
        };
        self.payload.announce(id, path, label);
        self.to_start.push(Task::Stream(s));
    }

    /// Complete `key` if it is released and all its grouped field sets
    /// settled: deliver their data (once), then `completed`, then release
    /// its children.
    fn check_complete(&mut self, key: usize) {
        let mut to_release = crate::depth::InlineStack::<usize, 8>::new(0);
        self.check_complete_one(key, &mut to_release);
        while let Some(cur) = to_release.pop() {
            if self.release_fragment_one(cur) {
                self.check_complete_one(cur, &mut to_release);
            }
        }
    }

    fn check_complete_one(
        &mut self,
        key: usize,
        to_release: &mut crate::depth::InlineStack<usize, 8>,
    ) {
        let Some(frag) = self.frag(key) else {
            return;
        };
        let FragmentState::Executing {
            path_len: own_len, ..
        } = frag.state
        else {
            return;
        };
        if frag.pending_groups > 0 {
            return;
        }
        let n_groups = frag.groups.len();
        for i in 0..n_groups {
            let g = self.frag(key).expect("checked above").groups[i];
            if self.groups[g].state.phase() != RecordPhase::Settled {
                continue;
            }
            // graphql-js `_getBestIdAndSubPath`: the released fragment with
            // the longest path (ties keep the completing fragment).
            let mut best_key = key;
            let mut best_len = own_len;
            for &other in &self.groups[g].fragments {
                if other == key {
                    continue;
                }
                // Only a fragment still executing: one that completed (with
                // or without errors) takes no more data (I-3).
                if let Some(f) = self.frag(other)
                    && let FragmentState::Executing { path_len, .. } = f.state
                    && path_len > best_len
                {
                    best_len = path_len;
                    best_key = other;
                }
            }
            let best_id = match &self.frag(best_key).expect("best fragment exists").state {
                FragmentState::Executing { id, .. } => id.clone(),
                _ => unreachable!("best_key is always Executing"),
            };
            let group = &mut self.groups[g];
            let next = check_transition(group.state.phase(), RecordEvent::Deliver);
            debug_assert_eq!(next, RecordPhase::Delivered);
            let GroupState::Settled {
                mut path,
                data,
                errors,
                extensions,
            } = std::mem::replace(&mut group.state, GroupState::Delivered)
            else {
                unreachable!("checked Settled above");
            };
            let sub_path = if best_len == path.len() {
                Vec::new()
            } else if best_len == 0 {
                std::mem::take(&mut path)
            } else {
                path[best_len..].to_vec()
            };
            self.payload.deliver_data(best_id, data, sub_path, errors);
            self.payload.extend_extensions(extensions);
        }
        let frag = self.frag_mut(key).expect("checked above");
        let next = check_transition(frag.state.phase(), RecordEvent::Deliver);
        debug_assert_eq!(next, RecordPhase::Delivered);
        let FragmentState::Executing { id: own_id, .. } =
            std::mem::replace(&mut frag.state, FragmentState::Delivered)
        else {
            unreachable!("checked Executing above");
        };
        let children = std::mem::take(&mut frag.child_fragments);
        let streams = std::mem::take(&mut frag.child_streams);
        self.payload.complete(own_id, Vec::new());
        for child in children.into_iter().rev() {
            if matches!(
                self.frag(child).map(|c| c.state.phase()),
                Some(RecordPhase::Pending | RecordPhase::Failed)
            ) {
                to_release.push(child);
            }
        }
        for s in streams {
            if self.streams[s].state.phase() == RecordPhase::Pending {
                self.release_stream(s);
            }
        }
    }

    /// `key` failed: report it (if announced) and cancel its descendants.
    fn fail_fragment(&mut self, key: usize, errors: Vec<GraphQLError>) {
        let Some(frag) = self.frag_mut(key) else {
            return;
        };
        match std::mem::replace(&mut frag.state, FragmentState::Cancelled) {
            FragmentState::Executing { id, .. } => {
                let next = check_transition(RecordPhase::Executing, RecordEvent::Fail);
                debug_assert_eq!(next, RecordPhase::Errored);
                frag.state = FragmentState::Errored;
                self.payload.complete(id, errors);
                self.cancel_descendants(key);
            }
            FragmentState::Pending { path, label } => {
                // I-5: it is announced (and completed with the errors) when
                // its parent completes; its own work stops now.
                let next = check_transition(RecordPhase::Pending, RecordEvent::Fail);
                debug_assert_eq!(next, RecordPhase::Failed);
                frag.state = FragmentState::Failed {
                    path,
                    label,
                    errors,
                };
                self.cancel_descendants(key);
            }
            other => {
                frag.state = other;
            }
        }
    }

    fn cancel_fragment(&mut self, key: usize) {
        let Some(frag) = self.frag_mut(key) else {
            return;
        };
        let phase = frag.state.phase();
        if !phase.owes_output() {
            return;
        }
        let next = check_transition(phase, RecordEvent::Cancel);
        debug_assert_eq!(next, RecordPhase::Cancelled);
        frag.state = FragmentState::Cancelled;
        self.cancel_descendants(key);
    }

    fn cancel_descendants(&mut self, root: usize) {
        let mut stack = crate::depth::InlineStack::<usize, 8>::new(0);
        stack.push(root);
        while let Some(key) = stack.pop() {
            let frag = self.frag_mut(key).expect("fragment exists");
            let children = std::mem::take(&mut frag.child_fragments);
            let streams = std::mem::take(&mut frag.child_streams);
            let n_groups = frag.groups.len();
            for child in children.into_iter().rev() {
                if let Some(cfrag) = self.frag_mut(child)
                    && cfrag.state.phase().owes_output()
                {
                    let next = check_transition(cfrag.state.phase(), RecordEvent::Cancel);
                    debug_assert_eq!(next, RecordPhase::Cancelled);
                    cfrag.state = FragmentState::Cancelled;
                    stack.push(child);
                }
            }
            for s in streams {
                // Only a stream not announced yet: an announced stream belongs to
                // data already delivered under another parent, and owes its
                // `completed` (I-2).
                if self.streams[s].state.phase() != RecordPhase::Pending {
                    continue;
                }
                let any_live = self.streams[s]
                    .parents
                    .iter()
                    .any(|&p| self.frag(p).is_some_and(|f| f.state.phase().is_live()));
                if !any_live {
                    self.cancel_stream(s);
                }
            }
            for i in 0..n_groups {
                let g = self.frag(key).expect("fragment exists").groups[i];
                let any_live = self.groups[g]
                    .fragments
                    .iter()
                    .any(|&f| self.frag(f).is_some_and(|f| f.state.phase().is_live()));
                if !any_live {
                    self.cancel_group(g);
                }
            }
        }
    }

    fn cancel_group(&mut self, g: usize) {
        let group = &mut self.groups[g];
        let phase = group.state.phase();
        if phase.is_live() {
            let next = check_transition(phase, RecordEvent::Cancel);
            debug_assert_eq!(next, RecordPhase::Cancelled);
            group.state = GroupState::Cancelled;
        }
    }

    fn cancel_stream(&mut self, s: usize) {
        let stream = &mut self.streams[s];
        let phase = stream.state.phase();
        if phase.is_live() {
            let next = check_transition(phase, RecordEvent::Cancel);
            debug_assert_eq!(next, RecordPhase::Cancelled);
            // Replacing with `Cancelled` drops an async item stream at once.
            stream.state = StreamRecordState::Cancelled;
        }
    }

    fn group_done(&mut self, g: usize, done: GroupDone<'a>) {
        if self.groups[g].state.phase() != RecordPhase::Executing {
            return;
        }
        let n_frags = self.groups[g].fragments.len();
        match done.data {
            None => {
                let next = check_transition(self.groups[g].state.phase(), RecordEvent::Fail);
                debug_assert_eq!(next, RecordPhase::Errored);
                self.groups[g].state = GroupState::Errored;
                self.payload.extend_extensions(done.extensions);
                let mut errors = done.errors;
                for i in 0..n_frags {
                    let key = self.groups[g].fragments[i];
                    let errs = if i + 1 == n_frags {
                        std::mem::take(&mut errors)
                    } else {
                        errors.clone()
                    };
                    self.fail_fragment(key, errs);
                }
            }
            Some(data) => {
                let group = &mut self.groups[g];
                let next = check_transition(group.state.phase(), RecordEvent::Settle);
                debug_assert_eq!(next, RecordPhase::Settled);
                group.state = GroupState::Settled {
                    path: done.path,
                    data: Value::Object(data),
                    errors: done.errors,
                    extensions: done.extensions,
                };
                if !done.records.is_empty() {
                    self.add_records(done.records, Owner::Group(g));
                }
                for i in 0..n_frags {
                    let key = self.groups[g].fragments[i];
                    if let Some(frag) = self.frag_mut(key) {
                        frag.pending_groups -= 1;
                    }
                }
                for i in 0..n_frags {
                    let key = self.groups[g].fragments[i];
                    self.check_complete(key);
                }
                // Its fragments all failed or were cancelled meanwhile.
                if self.groups[g].state.phase() == RecordPhase::Settled
                    && !self.groups[g]
                        .fragments
                        .iter()
                        .any(|&f| self.frag(f).is_some_and(|f| f.state.phase().is_live()))
                {
                    self.cancel_group(g);
                }
            }
        }
    }

    fn stream_done(&mut self, s: usize, done: StreamDone<'a>) {
        let StreamRecordState::ExecutingRunning { id } = &self.streams[s].state else {
            return;
        };
        let StreamDone {
            delivered,
            extensions,
            end,
        } = done;
        self.payload.extend_extensions(extensions);
        if let Some(StreamDeliveredItems {
            items,
            errors,
            records,
        }) = delivered
        {
            self.payload
                .deliver_items(id.clone(), items.into_vec(), errors);
            if !records.is_empty() {
                self.add_records(records, Owner::Delivered);
            }
        }
        match end {
            BatchEnd::More(record) => {
                let StreamRecordState::ExecutingRunning { id } =
                    std::mem::replace(&mut self.streams[s].state, StreamRecordState::Cancelled)
                else {
                    unreachable!("checked ExecutingRunning above");
                };
                self.streams[s].state = StreamRecordState::ExecutingIdle { id, record };
                self.resume.push(s);
            }
            BatchEnd::Exhausted => {
                let next = check_transition(RecordPhase::Executing, RecordEvent::Deliver);
                debug_assert_eq!(next, RecordPhase::Delivered);
                let StreamRecordState::ExecutingRunning { id } =
                    std::mem::replace(&mut self.streams[s].state, StreamRecordState::Delivered)
                else {
                    unreachable!("checked ExecutingRunning above");
                };
                self.payload.complete(id, Vec::new());
            }
            BatchEnd::Failed(errors) => {
                let next = check_transition(RecordPhase::Executing, RecordEvent::Fail);
                debug_assert_eq!(next, RecordPhase::Errored);
                let StreamRecordState::ExecutingRunning { id } =
                    std::mem::replace(&mut self.streams[s].state, StreamRecordState::Errored)
                else {
                    unreachable!("checked ExecutingRunning above");
                };
                self.payload.complete(id, errors);
            }
        }
    }

    fn handle(&mut self, done: &mut Vec<Done<'a>>) {
        for d in done.drain(..) {
            match d {
                Done::Group(g, result) => self.group_done(g, result),
                Done::Stream(s, result) => self.stream_done(s, result),
            }
        }
    }

    /// Start `task` and poll it once with `cx`. Returns `Ready` when it
    /// finishes immediately (avoiding `BoxFuture` allocation for synchronous
    /// stream batches), or `Pending` when it awaits.
    fn start_and_poll_task(
        &mut self,
        op: &'a OpCtx<'a>,
        task: Task,
        cx: &mut Context<'_>,
    ) -> Result<UnitOutcome<Done<'a>>, RunningFuture<'a>> {
        match task {
            Task::Group(g) => {
                let GroupState::Queued { record } =
                    std::mem::replace(&mut self.groups[g].state, GroupState::Running)
                else {
                    unreachable!("a started group is always Queued with its record");
                };
                match start_group_step(op, record) {
                    StepResult::Ready(out) => Ok(out.map(|d| Done::Group(g, d))),
                    StepResult::Pending(mut fut) => match fut.as_mut().poll(cx) {
                        Poll::Ready(out) => Ok(out.map(|d| Done::Group(g, d))),
                        Poll::Pending => Err(RunningFuture::Group(g, fut)),
                    },
                }
            }
            Task::Stream(s) => {
                let StreamRecordState::ExecutingIdle { id, record } =
                    std::mem::replace(&mut self.streams[s].state, StreamRecordState::Cancelled)
                else {
                    unreachable!("a started stream is always ExecutingIdle with its record");
                };
                self.streams[s].state = StreamRecordState::ExecutingRunning { id };
                let was_sync = op.inline_stream_batch(&record);
                match start_stream_batch(op, record, cx) {
                    StepResult::Ready(out) => Ok(out.map(|d| Done::Stream(s, d))),
                    StepResult::Pending(mut fut) => {
                        if was_sync {
                            // `start_stream_batch` already polled the underlying
                            // `ItemStream` with `cx` and got `Poll::Pending`.
                            Err(RunningFuture::Stream(s, fut))
                        } else {
                            match fut.as_mut().poll(cx) {
                                Poll::Ready(out) => Ok(out.map(|d| Done::Stream(s, d))),
                                Poll::Pending => Err(RunningFuture::Stream(s, fut)),
                            }
                        }
                    }
                }
            }
        }
    }
}

type Running<'a> = Vec<RunningFuture<'a>>;

/// Poll every running unit once, moving the results of those that committed
/// from `running` to `done`. Stops at the first unit that timed out.
fn poll_running<'a>(
    running: &mut Running<'a>,
    done: &mut Vec<Done<'a>>,
    cx: &mut Context<'_>,
) -> PassEnd {
    let mut i = 0;
    while i < running.len() {
        match running[i].poll_task(cx) {
            Poll::Ready(outcome) => {
                drop(running.remove(i));
                match outcome {
                    UnitOutcome::Committed(output) => done.push(output),
                    UnitOutcome::TimedOut => return PassEnd::TimedOut,
                }
            }
            Poll::Pending => i += 1,
        }
    }
    PassEnd::Committed
}

/// Polls every running unit; ready once any finished, with all that committed
/// in that poll, how the pass ended, and the units still running.
enum NextCompletions<'a> {
    Polling {
        running: Running<'a>,
        done: Vec<Done<'a>>,
    },
    Done,
}

impl<'a> Future for NextCompletions<'a> {
    type Output = (Running<'a>, Vec<Done<'a>>, PassEnd);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Self::Polling { running, done } = this else {
            panic!("NextCompletions polled after completion");
        };
        let end = poll_running(running, done, cx);
        if done.is_empty() && end == PassEnd::Committed {
            Poll::Pending
        } else {
            match std::mem::replace(this, Self::Done) {
                Self::Polling { running, done } => Poll::Ready((running, done, end)),
                Self::Done => unreachable!("checked Polling above"),
            }
        }
    }
}

/// Run `fut`, dispatching batches whenever it waits with keys queued.
async fn drive<F: Future + Unpin>(
    fut: F,
    dispatcher: Option<&Arc<dyn BatchDispatcher>>,
    cancellation: Option<&Cancellation>,
) -> F::Output {
    match dispatcher {
        Some(d) => {
            DispatchDriver::new(fut, Arc::clone(d))
                .with_cancellation(cancellation.cloned())
                .await
        }
        None => fut.await,
    }
}

/// The terminal payload returned by [`publish`], handed over synchronously
/// after `OwnedRequestHooks::finish(outcome, None)` completes so the stream reaches
/// [`PublisherPhase::Completed`] on the same poll that yields it.
pub(crate) enum FinalPayload {
    /// The initial result with nothing pending (`is_last() == true`).
    InitialComplete(ExecutionResponse),
    /// The final subsequent payload (`hasNext: false`).
    LastPayload(ExecutionResponse),
}

/// Explicit settlement outcome returned by [`publish`] to `response_stream`.
///
/// Mirrors [`ExecuteOutcome`](crate::executor::ExecuteOutcome): once `publish`
/// returns [`PublishOutcome::Committed`], the terminal execution unit has
/// already passed its commit gate (and run `on_execute_end` if active), so
/// `response_stream` MUST finish `OwnedRequestHooks` (`on_request_end`) and
/// hand over the payload without re-checking `Cancellation::is_cancelled()`.
pub(crate) enum PublishOutcome {
    /// Terminal execution unit committed (`PublishCommitPhase::TerminalCommitted`).
    Committed(FinalPayload),
    /// Aborted cooperatively on cancellation (`PublishCommitPhase::Aborted`).
    TimedOut,
}

#[inline]
fn abort_publish(
    commit_phase: PublishCommitPhase,
    cancellation: Option<&Cancellation>,
) -> PublishOutcome {
    let (next, action) = publish_commit_transition(commit_phase, PublishCommitEvent::Cancelled);
    debug_assert_eq!(
        (next, action),
        (
            PublishCommitPhase::Aborted,
            PublishCommitAction::AbortTimeout
        )
    );
    if let Some(cancel) = cancellation {
        cancel.trigger();
    }
    PublishOutcome::TimedOut
}

/// Commit the terminal follow-up payload once no work is left.
///
/// Never checks cancellation: the last live unit already passed its commit gate
/// (and ran `on_execute_end` if active).
fn commit_last_payload(
    commit_phase: PublishCommitPhase,
    payload: &mut PayloadBuilder,
) -> PublishOutcome {
    let (next, action) =
        publish_commit_transition(commit_phase, PublishCommitEvent::FollowupLastPayload);
    debug_assert_eq!(
        (next, action),
        (
            PublishCommitPhase::TerminalCommitted,
            PublishCommitAction::CommitTerminal
        )
    );
    let payload = std::mem::take(payload).subsequent(false);
    PublishOutcome::Committed(FinalPayload::LastPayload(payload))
}

/// End the response after cancellation was observed between units: commit the
/// terminal payload if the units that already committed left nothing owed,
/// abort otherwise.
///
/// Only cancelled records can still hold work in the first case. Their units
/// may be queued, running or timed out, but no longer matter.
fn end_cancelled(
    commit_phase: PublishCommitPhase,
    cancellation: Option<&Cancellation>,
    graph: &mut Graph<'_>,
) -> PublishOutcome {
    if graph.has_next() {
        abort_publish(commit_phase, cancellation)
    } else {
        commit_last_payload(commit_phase, &mut graph.payload)
    }
}

/// Produce every non-terminal payload of an incremental response into `out`
/// and return the explicit [`PublishOutcome`] so the caller closes request
/// hooks consistently with the terminal unit's commit decision.
#[allow(clippy::too_many_lines)]
pub(crate) async fn publish<'a>(
    op: &'a OpCtx<'a>,
    root_value: &'a Value,
    dispatcher: Option<Arc<dyn BatchDispatcher>>,
    out: &Emitter,
) -> PublishOutcome {
    let cancellation = op.data.get::<Cancellation>();
    let mut commit_phase = PublishCommitPhase::BeforeInitial;
    let initial = match drive(
        std::pin::pin!(run_initial(op, root_value)),
        dispatcher.as_ref(),
        cancellation,
    )
    .await
    {
        UnitOutcome::Committed(initial) => initial,
        UnitOutcome::TimedOut => return abort_publish(commit_phase, cancellation),
    };
    let mut graph = Graph::default();
    graph.add_records(initial.records, Owner::Delivered);
    if !graph.has_next() {
        let (next, action) =
            publish_commit_transition(commit_phase, PublishCommitEvent::InitialComplete);
        debug_assert_eq!(
            (next, action),
            (
                PublishCommitPhase::TerminalCommitted,
                PublishCommitAction::CommitTerminal
            )
        );
        return PublishOutcome::Committed(FinalPayload::InitialComplete(initial.response));
    }
    let cancelled = cancellation.is_some_and(Cancellation::is_cancelled);
    let (next, action) = publish_commit_transition(
        commit_phase,
        PublishCommitEvent::InitialWithPending { cancelled },
    );
    commit_phase = next;
    match action {
        PublishCommitAction::EmitHasNext => {
            let payload = std::mem::take(&mut graph.payload).initial(initial.response, true);
            out.emit_with(PublisherEvent::InitialWithPending, payload)
                .await;
        }
        PublishCommitAction::AbortTimeout => {
            if let Some(cancel) = cancellation {
                cancel.trigger();
            }
            return PublishOutcome::TimedOut;
        }
        PublishCommitAction::CommitTerminal
        | PublishCommitAction::IgnoreCancel
        | PublishCommitAction::Invalid => {
            unreachable!("unexpected action after InitialWithPending: {action:?}")
        }
    }

    let mut running: Running<'a> = Vec::new();
    let mut to_start_buf: Vec<Task> = Vec::new();
    let mut resume_buf: Vec<usize> = Vec::new();
    let mut done_buf: Vec<Done<'a>> = Vec::new();
    loop {
        // Cooperative cancellation check (CD-2): do not start a top-of-loop
        // dataloader wave or resume new stream batches once cancelled. If the
        // previous `NextCompletions` iteration finished the last live unit, it
        // already passed its commit gate and the response still completes.
        if cancellation.is_some_and(Cancellation::is_cancelled) {
            return end_cancelled(commit_phase, cancellation, &mut graph);
        }
        // A stream with a ready item resumes right away, so the units
        // waiting on loads are never all pending at once and the driver
        // below would never start their wave: run it here, before the
        // stream's next batch (I-6, `spec/IncrementalDispatch.tla`). Every
        // running unit was polled since its keys were queued, so the wave
        // batches as `DispatchDriver` would.
        if !graph.resume.is_empty()
            && !running.is_empty()
            && let Some(d) = dispatcher.as_ref()
            && d.has_pending()
        {
            // Drive chained / re-entrant follow-up waves too: a `load_batch`
            // awaiting another loader would otherwise never see its keys
            // dispatched by a one-shot dispatcher and hang this loop.
            ChainedDispatch::run(d, cancellation).await;
            if cancellation.is_some_and(Cancellation::is_cancelled) {
                return abort_publish(commit_phase, cancellation);
            }
        }
        if !graph.resume.is_empty() {
            std::mem::swap(&mut resume_buf, &mut graph.resume);
            for s in resume_buf.drain(..) {
                if graph.streams[s].state.phase() == RecordPhase::Executing {
                    graph.to_start.push(Task::Stream(s));
                }
            }
        }
        // Start released work and run it as far as it goes without waiting:
        // whatever completes right away goes in this payload.
        while !graph.to_start.is_empty() {
            if cancellation.is_some_and(Cancellation::is_cancelled) {
                return end_cancelled(commit_phase, cancellation, &mut graph);
            }
            std::mem::swap(&mut to_start_buf, &mut graph.to_start);
            let end = std::future::poll_fn(|cx| {
                if poll_running(&mut running, &mut done_buf, cx) == PassEnd::TimedOut {
                    return Poll::Ready(PassEnd::TimedOut);
                }
                for task in to_start_buf.drain(..) {
                    // A record cancelled after it was queued (in the same
                    // poll) is not started: it holds no work any more (I-1).
                    if !graph.task_live(task) {
                        continue;
                    }
                    if cancellation.is_some_and(Cancellation::is_cancelled) {
                        return Poll::Ready(PassEnd::TimedOut);
                    }
                    match graph.start_and_poll_task(op, task, cx) {
                        Ok(UnitOutcome::Committed(output)) => done_buf.push(output),
                        Ok(UnitOutcome::TimedOut) => return Poll::Ready(PassEnd::TimedOut),
                        Err(fut) => running.push(fut),
                    }
                }
                Poll::Ready(PassEnd::Committed)
            })
            .await;
            // Settle the units that committed before deciding on a timeout.
            graph.handle(&mut done_buf);
            if end == PassEnd::TimedOut {
                return end_cancelled(commit_phase, cancellation, &mut graph);
            }
            if !running.is_empty() {
                running.retain(|fut| graph.task_live(fut.task()));
            }
        }
        if !graph.has_next() {
            return commit_last_payload(commit_phase, &mut graph.payload);
        }
        if graph.payload.has_entries() {
            let cancelled = cancellation.is_some_and(Cancellation::is_cancelled);
            let (next, action) = publish_commit_transition(
                commit_phase,
                PublishCommitEvent::FollowupMorePayload { cancelled },
            );
            commit_phase = next;
            match action {
                PublishCommitAction::EmitHasNext => {
                    let payload = std::mem::take(&mut graph.payload).subsequent(true);
                    out.emit_with(PublisherEvent::Payload, payload).await;
                    continue;
                }
                PublishCommitAction::AbortTimeout => {
                    if let Some(cancel) = cancellation {
                        cancel.trigger();
                    }
                    return PublishOutcome::TimedOut;
                }
                PublishCommitAction::CommitTerminal
                | PublishCommitAction::IgnoreCancel
                | PublishCommitAction::Invalid => {
                    unreachable!("unexpected action after FollowupMorePayload: {action:?}")
                }
            }
        }
        if !graph.resume.is_empty() {
            continue;
        }
        if cancellation.is_some_and(Cancellation::is_cancelled) {
            return abort_publish(commit_phase, cancellation);
        }
        assert!(
            !running.is_empty(),
            "incremental publisher: work is pending but nothing runs"
        );
        let (rest, done, end) = drive(
            NextCompletions::Polling {
                running,
                done: std::mem::take(&mut done_buf),
            },
            dispatcher.as_ref(),
            cancellation,
        )
        .await;
        running = rest;
        done_buf = done;
        // Settle the units that committed before deciding on a timeout.
        graph.handle(&mut done_buf);
        if end == PassEnd::TimedOut {
            return end_cancelled(commit_phase, cancellation, &mut graph);
        }
        // Drop the work of everything cancelled meanwhile (and its async
        // item streams) right away.
        if !running.is_empty() {
            running.retain(|fut| graph.task_live(fut.task()));
        }
    }
}

// ---------------------------------------------------------------------------
// The response stream: a generator over `publish`
// ---------------------------------------------------------------------------

struct Shared {
    payload: Option<ExecutionResponse>,
    phase: PublisherPhase,
}

/// The publisher's handle on its response stream: where payloads go and
/// where its phase is tracked.
#[derive(Clone)]
pub(crate) struct Emitter(Arc<Mutex<Shared>>);

impl Emitter {
    pub(crate) fn new() -> Self {
        Self(Arc::new(Mutex::new(Shared {
            payload: None,
            phase: PublisherPhase::Initial,
        })))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Shared> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Transition the publisher phase and hand a non-terminal (`hasNext: true`)
    /// `payload` to the consumer in a single lock acquisition; resolves once
    /// the consumer has taken it and polled again.
    async fn emit_with(&self, event: PublisherEvent, payload: ExecutionResponse) {
        {
            let mut shared = self.lock();
            let next = publisher_transition(shared.phase, event).unwrap_or_else(|| {
                panic!(
                    "invalid publisher transition {:?} on {event:?}",
                    shared.phase
                )
            });
            debug_assert_eq!(next, PublisherPhase::Outstanding);
            shared.phase = next;
            let previous = shared.payload.replace(payload);
            debug_assert!(previous.is_none(), "one payload at a time");
        }
        YieldOnce::Pending.await;
    }

    /// Transition the publisher phase to [`PublisherPhase::Completed`] and
    /// store the terminal payload in a single lock acquisition without
    /// suspending, so [`IncrementalStream::poll_next`] finishes the publisher
    /// future and delivers the payload in the same poll.
    pub(crate) fn finish_with(&self, final_payload: FinalPayload) {
        let (event, payload) = match final_payload {
            FinalPayload::InitialComplete(p) => (PublisherEvent::InitialComplete, p),
            FinalPayload::LastPayload(p) => (PublisherEvent::LastPayload, p),
        };
        let mut shared = self.lock();
        let next = publisher_transition(shared.phase, event).unwrap_or_else(|| {
            panic!(
                "invalid publisher transition {:?} on {event:?}",
                shared.phase
            )
        });
        debug_assert_eq!(next, PublisherPhase::Completed);
        shared.phase = next;
        let previous = shared.payload.replace(payload);
        debug_assert!(previous.is_none(), "one payload at a time");
    }
}

/// Pending once (without a wake-up: the response stream returns the payload
/// instead, and its consumer polls again), then ready.
enum YieldOnce {
    Pending,
    Ready,
}

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        match *self {
            Self::Pending => {
                *self = Self::Ready;
                Poll::Pending
            }
            Self::Ready => Poll::Ready(()),
        }
    }
}

/// Optional timeout state owned by [`IncrementalStream`] across all payloads
/// of an incremental `@defer` / `@stream` response.
pub(crate) struct StreamTimeout {
    pub(crate) budget: TimeoutBudget,
    pub(crate) timer: Option<Arc<dyn Timer>>,
    pub(crate) sleep: Option<BoxFuture<'static, ()>>,
    pub(crate) cancel: CancelGuard,
}

impl StreamTimeout {
    pub(crate) fn new(
        budget: TimeoutBudget,
        timer: Option<Arc<dyn Timer>>,
        cancel: CancelGuard,
    ) -> Self {
        Self {
            budget,
            timer,
            sleep: None,
            cancel,
        }
    }
}

/// Cancellation / timeout control owned by [`IncrementalStream`] across all
/// payloads of an incremental `@defer` / `@stream` response.
pub(crate) enum StreamCancellation {
    /// Owned timeout (`request.timeout` / `request.deadline`): owns the
    /// [`CancelGuard`], disarming it on normal terminal completion and
    /// cancelling it on timeout, drop, or panic.
    Owned(StreamTimeout),
    /// Inherited [`Cancellation`] from an enclosing request (`request.data`):
    /// observes expiry/cancellation and lazily arms a [`CancelledFuture`] while
    /// pending, but never disarms or cancels the outer token on normal
    /// completion, consumer drop, or panic.
    Inherited {
        cancel: Cancellation,
        waiter: Option<CancelledFuture>,
    },
}

impl StreamCancellation {
    pub(crate) fn inherited(cancel: Cancellation) -> Self {
        Self::Inherited {
            cancel,
            waiter: None,
        }
    }

    /// Pre-poll expiry / armed-sleep / inherited-cancellation check.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn is_timed_out_pre_poll(&mut self, cx: &mut Context<'_>) -> bool {
        match self {
            Self::Owned(t) => {
                t.budget.is_expired()
                    || t.sleep
                        .as_mut()
                        .is_some_and(|s| s.as_mut().poll(cx).is_ready())
            }
            Self::Inherited { cancel, waiter } => {
                cancel.is_cancelled()
                    || waiter
                        .as_mut()
                        .is_some_and(|w| Pin::new(w).poll(cx).is_ready())
            }
        }
    }

    /// Check expiry/cancellation and lazily arm the wakeup future (`sleep` for
    /// owned timeouts, [`CancelledFuture`] for inherited tokens) when
    /// `publisher` returns `Poll::Pending` with no payload.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn check_or_arm(&mut self, cx: &mut Context<'_>) -> bool {
        match self {
            Self::Owned(t) => {
                if t.budget.is_expired() {
                    return true;
                }
                if t.sleep.is_none() {
                    let rem = if t.timer.is_some() {
                        t.budget.remaining().min(t.budget.duration)
                    } else {
                        t.budget.remaining()
                    };
                    let mut sleep_fut = sleep(t.timer.as_ref(), rem);
                    if sleep_fut.as_mut().poll(cx).is_ready() {
                        return true;
                    }
                    t.sleep = Some(sleep_fut);
                }
                false
            }
            Self::Inherited { cancel, waiter } => {
                if cancel.is_cancelled() {
                    return true;
                }
                if waiter.is_none() {
                    let mut fut = cancel.cancelled();
                    if Pin::new(&mut fut).poll(cx).is_ready() {
                        return true;
                    }
                    *waiter = Some(fut);
                }
                false
            }
        }
    }

    /// Settle cancellation state on normal terminal completion
    /// (`StreamAction::DisarmAndYieldFinal`).
    #[deny(clippy::wildcard_enum_match_arm)]
    fn finish_committed(self) {
        match self {
            Self::Owned(mut t) => t.cancel.disarm(),
            Self::Inherited { cancel, waiter } => {
                // Never disarm an inherited outer `Cancellation`; only drop
                // our waiter registration and handle clone.
                drop(waiter);
                drop(cancel);
            }
        }
    }

    /// Trigger/latch cancellation before dropping `publisher` on timeout abort.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn abort_timeout(self) {
        match self {
            Self::Owned(mut t) => t.cancel.cancel(),
            Self::Inherited { cancel, waiter } => {
                // Idempotently latch the expired/cancelled outer token before
                // `publisher` drops so `Drop` impls observe `is_cancelled()`.
                cancel.trigger();
                drop(waiter);
            }
        }
    }
}

enum IncrementalStreamState<'s> {
    Active {
        phase: StreamPhase,
        // NOTE: `cancellation` is declared BEFORE `publisher` so structural
        // `Drop` settles/triggers owned cancellation before `publisher` drops.
        cancellation: Option<Box<StreamCancellation>>,
        publisher: BoxFuture<'s, ()>,
    },
    Done,
}

enum StreamPanicGuard<'a> {
    Armed {
        emitter: &'a Emitter,
        phase: StreamPhase,
    },
    Disarmed,
}

impl StreamPanicGuard<'_> {
    fn disarm(&mut self) {
        *self = Self::Disarmed;
    }
}

impl Drop for StreamPanicGuard<'_> {
    fn drop(&mut self) {
        if let Self::Armed { emitter, phase } = *self
            && std::thread::panicking()
        {
            let (next, action) = stream_transition(phase, StreamEvent::PublisherPanic);
            debug_assert_eq!(
                (next, action),
                (StreamPhase::Done, StreamAction::RecordPanicAndDrop)
            );
            let mut shared = emitter.lock();
            shared.phase = publisher_transition(shared.phase, PublisherEvent::Panic)
                .unwrap_or_else(|| {
                    panic!(
                        "invalid publisher transition {:?} on {:?}",
                        shared.phase,
                        PublisherEvent::Panic
                    )
                });
            shared.payload = None;
        }
    }
}

/// The response stream of an incremental execution: polls the publisher and
/// returns each payload it emits.
pub(crate) struct IncrementalStream<'s> {
    state: IncrementalStreamState<'s>,
    emitter: Emitter,
}

impl<'s> IncrementalStream<'s> {
    pub(crate) fn new(
        publisher: BoxFuture<'s, ()>,
        emitter: Emitter,
        cancellation: Option<StreamCancellation>,
    ) -> Self {
        Self {
            state: IncrementalStreamState::Active {
                phase: StreamPhase::BeforeInitial,
                cancellation: cancellation.map(Box::new),
                publisher,
            },
            emitter,
        }
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn abort_timed_out(
        emitter: &Emitter,
        cancellation: Option<Box<StreamCancellation>>,
        publisher: BoxFuture<'s, ()>,
        action: StreamAction,
    ) -> Poll<Option<ExecutionResponse>> {
        // Trigger/latch cancellation FIRST so `Drop` impls inside `publisher`
        // (resolvers, `OwnedRequestHooks::drop`) observe `is_cancelled() == true`.
        if let Some(c) = cancellation {
            c.abort_timeout();
        }
        {
            let mut shared = emitter.lock();
            if let Some(next) = publisher_transition(shared.phase, PublisherEvent::Cancel) {
                shared.phase = next;
            }
            shared.payload = None;
        }
        drop(publisher);
        let resp = match action {
            StreamAction::AbortIncrementalTimeout => incremental_timeout_response(),
            StreamAction::AbortRequestTimeout => request_timeout_response(),
            StreamAction::YieldPayload
            | StreamAction::ArmSleepAndPend
            | StreamAction::DisarmAndYieldFinal
            | StreamAction::RecordPanicAndDrop
            | StreamAction::CancelOnDrop
            | StreamAction::ReturnNone
            | StreamAction::Noop => {
                unreachable!("non-abort action passed to abort_timed_out: {action:?}")
            }
        };
        Poll::Ready(Some(resp))
    }
}

impl Stream for IncrementalStream<'_> {
    type Item = ExecutionResponse;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<ExecutionResponse>> {
        let this = &mut *self;
        let state = std::mem::replace(&mut this.state, IncrementalStreamState::Done);
        match state {
            IncrementalStreamState::Done => {
                let (_, action) =
                    stream_transition(StreamPhase::Done, StreamEvent::PublisherPendingNoPayload);
                debug_assert_eq!(action, StreamAction::ReturnNone);
                Poll::Ready(None)
            }
            IncrementalStreamState::Active {
                phase,
                cancellation: raw_cancellation,
                publisher: raw_publisher,
            } => {
                // Reverse local drop order on unwind: `cancellation` drops FIRST
                // (triggering owned cancellation, or releasing an inherited
                // waiter without cancelling the outer token), `panic_guard`
                // transitions `shared.phase` to `Failed` SECOND, and `publisher`
                // drops LAST.
                let mut publisher = raw_publisher;
                let mut panic_guard = StreamPanicGuard::Armed {
                    emitter: &this.emitter,
                    phase,
                };
                let mut cancellation = raw_cancellation;

                if cancellation
                    .as_mut()
                    .is_some_and(|c| c.is_timed_out_pre_poll(cx))
                {
                    panic_guard.disarm();
                    let (next, action) = stream_transition(phase, StreamEvent::PreTimeout);
                    debug_assert_eq!(next, StreamPhase::Done);
                    return Self::abort_timed_out(&this.emitter, cancellation, publisher, action);
                }

                match publisher.as_mut().poll(cx) {
                    Poll::Ready(()) => {
                        panic_guard.disarm();
                        let final_payload = this.emitter.lock().payload.take();
                        if let Some(payload) = final_payload {
                            // `owned_hooks.finish(outcome, None)` and `out.finish_with`
                            // already completed: settle cancellation (disarm owned,
                            // preserve inherited) and yield the real final payload
                            // even if wall-clock passed the deadline during
                            // `on_request_end` (ST-1).
                            let (next, action) =
                                stream_transition(phase, StreamEvent::PublisherFinishedWithPayload);
                            debug_assert_eq!(
                                (next, action),
                                (StreamPhase::Done, StreamAction::DisarmAndYieldFinal)
                            );
                            if let Some(c) = cancellation {
                                c.finish_committed();
                            }
                            drop(publisher);
                            Poll::Ready(Some(payload))
                        } else if cancellation.is_some() {
                            // Cooperative cancellation (owned or inherited) aborted
                            // in `response_stream` before `on_request_end`.
                            let (next, action) =
                                stream_transition(phase, StreamEvent::PublisherFinishedCancelled);
                            debug_assert_eq!(next, StreamPhase::Done);
                            Self::abort_timed_out(&this.emitter, cancellation, publisher, action)
                        } else {
                            drop(publisher);
                            Poll::Ready(None)
                        }
                    }
                    Poll::Pending => {
                        let payload = this.emitter.lock().payload.take();
                        // Arming polls the timer / `CancelledFuture`, which can
                        // panic (the built-in timer does if its thread cannot start).
                        let timed_out = payload.is_none()
                            && cancellation.as_mut().is_some_and(|c| c.check_or_arm(cx));
                        panic_guard.disarm();
                        if let Some(payload) = payload {
                            let (next, action) =
                                stream_transition(phase, StreamEvent::PublisherPendingPayload);
                            debug_assert_eq!(
                                (next, action),
                                (StreamPhase::Streaming, StreamAction::YieldPayload)
                            );
                            this.state = IncrementalStreamState::Active {
                                phase: next,
                                cancellation,
                                publisher,
                            };
                            Poll::Ready(Some(payload))
                        } else if timed_out {
                            let (next, action) =
                                stream_transition(phase, StreamEvent::PublisherPendingTimeout);
                            debug_assert_eq!(next, StreamPhase::Done);
                            Self::abort_timed_out(&this.emitter, cancellation, publisher, action)
                        } else {
                            let (next, action) =
                                stream_transition(phase, StreamEvent::PublisherPendingNoPayload);
                            debug_assert_eq!(action, StreamAction::ArmSleepAndPend);
                            this.state = IncrementalStreamState::Active {
                                phase: next,
                                cancellation,
                                publisher,
                            };
                            Poll::Pending
                        }
                    }
                }
            }
        }
    }
}

impl Drop for IncrementalStream<'_> {
    fn drop(&mut self) {
        let state = std::mem::replace(&mut self.state, IncrementalStreamState::Done);
        match state {
            IncrementalStreamState::Done => {
                let (_, action) = stream_transition(StreamPhase::Done, StreamEvent::Drop);
                debug_assert_eq!(action, StreamAction::Noop);
            }
            IncrementalStreamState::Active {
                phase,
                cancellation,
                publisher,
            } => {
                let (_, action) = stream_transition(phase, StreamEvent::Drop);
                debug_assert_eq!(action, StreamAction::CancelOnDrop);
                // Settle cancellation before dropping the publisher: owned
                // timeouts trigger cancellation immediately; inherited tokens
                // drop their waiter without cancelling the outer request.
                drop(cancellation);
                // Record the terminal transition before dropping `publisher` so
                // `shared.phase` is updated even if an `on_request_cancelled` hook
                // panics, and no mutex guard is held across user hooks.
                let event = if std::thread::panicking() {
                    PublisherEvent::Panic
                } else {
                    PublisherEvent::Cancel
                };
                {
                    let mut shared = self.emitter.lock();
                    shared.phase = publisher_transition(shared.phase, event).unwrap_or_else(|| {
                        panic!(
                            "invalid publisher transition {:?} on {event:?}",
                            shared.phase
                        )
                    });
                    shared.payload = None;
                }
                // Dropping the publisher drops every running unit (their
                // `on_execute_cancelled` hooks run), every pending record, every
                // async item stream, and (if not already finished) `OwnedRequestHooks`
                // (`on_request_cancelled`).
                drop(publisher);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::timeout::resolve_timeout;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::task::Waker;
    use std::time::{Duration, Instant};

    /// Panics when polled, like the built-in timer when its thread cannot start.
    struct BrokenTimer;

    impl Timer for BrokenTimer {
        fn sleep(&self, _: std::time::Duration) -> BoxFuture<'static, ()> {
            Box::pin(async { panic!("no timer thread") })
        }
    }

    #[test]
    fn a_timer_that_panics_while_arming_fails_the_publisher() {
        let budget = resolve_timeout(None, Some(std::time::Duration::from_secs(30))).unwrap();
        let (cancel, cancellation) = CancelGuard::new(Some(budget.deadline));
        let timeout = StreamTimeout::new(budget, Some(Arc::new(BrokenTimer)), cancel);
        let emitter = Emitter::new();
        let mut stream = IncrementalStream::new(
            Box::pin(std::future::pending()),
            emitter.clone(),
            Some(StreamCancellation::Owned(timeout)),
        );
        let mut cx = Context::from_waker(Waker::noop());
        let caught = catch_unwind(AssertUnwindSafe(|| {
            let _ = Pin::new(&mut stream).poll_next(&mut cx);
        }));
        assert!(caught.is_err());
        assert_eq!(emitter.lock().phase, PublisherPhase::Failed);
        assert!(cancellation.is_cancelled());
        assert!(Pin::new(&mut stream).poll_next(&mut cx).is_ready());
    }

    #[test]
    fn inherited_cancellation_mid_stream_abort_transitions_shared_phase_to_cancelled() {
        let (mut outer_guard, outer_cancel) = CancelGuard::new(None);
        let emitter = Emitter::new();
        let out = emitter.clone();
        let publisher = Box::pin(async move {
            out.emit_with(
                PublisherEvent::InitialWithPending,
                ExecutionResponse::new(Some(Value::Null), Vec::new()),
            )
            .await;
            // Cooperative abort returns without calling `finish_with`.
        });
        let mut stream = IncrementalStream::new(
            publisher,
            emitter.clone(),
            Some(StreamCancellation::inherited(outer_cancel.clone())),
        );
        let mut cx = Context::from_waker(Waker::noop());

        // Poll 1: initial hasNext:true payload.
        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(_))
        ));
        assert_eq!(emitter.lock().phase, PublisherPhase::Outstanding);

        // Poll 2: publisher finishes without final payload (cooperative abort).
        let Poll::Ready(Some(timeout_resp)) = Pin::new(&mut stream).poll_next(&mut cx) else {
            panic!("expected incremental timeout payload");
        };
        assert!(crate::timeout::is_timeout_response(&timeout_resp));
        assert!(timeout_resp.incremental.is_some());
        assert!(timeout_resp.is_last());
        assert_eq!(emitter.lock().phase, PublisherPhase::Cancelled);
        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(None)
        ));
        outer_guard.disarm();
        assert!(outer_cancel.is_cancelled());
    }

    #[test]
    fn inherited_cancellation_pre_initial_abort_transitions_shared_phase_to_cancelled() {
        let (_outer_guard, outer_cancel) = CancelGuard::new(None);
        let emitter = Emitter::new();
        // Publisher aborts cooperatively before emitting any payload.
        let mut stream = IncrementalStream::new(
            Box::pin(async {}),
            emitter.clone(),
            Some(StreamCancellation::inherited(outer_cancel)),
        );
        let mut cx = Context::from_waker(Waker::noop());

        let Poll::Ready(Some(timeout_resp)) = Pin::new(&mut stream).poll_next(&mut cx) else {
            panic!("expected request timeout payload");
        };
        assert!(crate::timeout::is_timeout_response(&timeout_resp));
        assert!(timeout_resp.incremental.is_none());
        assert_eq!(emitter.lock().phase, PublisherPhase::Cancelled);
        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(None)
        ));
    }

    #[test]
    fn inherited_cancellation_drop_and_finish_preserve_outer_token() {
        // 1. Normal completion leaves outer Cancellation Active (never disarmed).
        let (outer_guard, outer_cancel) = CancelGuard::new(None);
        let emitter = Emitter::new();
        let out = emitter.clone();
        let publisher = Box::pin(async move {
            out.finish_with(FinalPayload::InitialComplete(ExecutionResponse::new(
                Some(Value::Null),
                Vec::new(),
            )));
        });
        let mut stream = IncrementalStream::new(
            publisher,
            emitter.clone(),
            Some(StreamCancellation::inherited(outer_cancel.clone())),
        );
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(_))
        ));
        assert_eq!(emitter.lock().phase, PublisherPhase::Completed);
        assert!(!outer_cancel.is_cancelled());

        // 2. Early drop cancels publisher phase without cancelling outer token.
        let emitter2 = Emitter::new();
        let stream2 = IncrementalStream::new(
            Box::pin(std::future::pending()),
            emitter2.clone(),
            Some(StreamCancellation::inherited(outer_cancel.clone())),
        );
        drop(stream2);
        assert_eq!(emitter2.lock().phase, PublisherPhase::Cancelled);
        assert!(!outer_cancel.is_cancelled());

        // 3. Dropping outer_guard still cancels outer_cancel (proving it was not disarmed).
        drop(outer_guard);
        assert!(outer_cancel.is_cancelled());
    }

    /// The outer request completes (disarming its token) while the nested
    /// stream is parked on an armed `CancelledFuture`: the old deadline passing
    /// afterwards must neither abort the stream nor lose its final payload.
    #[test]
    fn inherited_cancellation_disarmed_while_parked_completes_past_old_deadline() {
        let deadline = Instant::now() + Duration::from_millis(200);
        let (mut outer_guard, outer_cancel) = CancelGuard::new(Some(deadline));
        let emitter = Emitter::new();
        let out = emitter.clone();
        let mut polls = 0;
        let publisher = Box::pin(std::future::poll_fn(move |_| {
            polls += 1;
            if polls < 3 {
                return Poll::Pending;
            }
            out.finish_with(FinalPayload::InitialComplete(ExecutionResponse::new(
                Some(Value::Null),
                Vec::new(),
            )));
            Poll::Ready(())
        }));
        let mut stream = IncrementalStream::new(
            publisher,
            emitter.clone(),
            Some(StreamCancellation::inherited(outer_cancel.clone())),
        );
        let mut cx = Context::from_waker(Waker::noop());

        // Poll 1 arms the waiter; the outer request then completes.
        assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());
        outer_guard.disarm();
        while let Some(rem) = deadline.checked_duration_since(Instant::now()) {
            std::thread::sleep(rem.saturating_add(Duration::from_millis(1)));
        }
        assert!(Instant::now() >= deadline);

        // Poll 2 re-polls the armed waiter past the old deadline.
        assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());
        // Poll 3 yields the real final payload.
        let Poll::Ready(Some(last)) = Pin::new(&mut stream).poll_next(&mut cx) else {
            panic!("expected the final payload");
        };
        assert!(!crate::timeout::is_timeout_response(&last));
        assert_eq!(emitter.lock().phase, PublisherPhase::Completed);
        assert!(!outer_cancel.is_cancelled());
    }
}
