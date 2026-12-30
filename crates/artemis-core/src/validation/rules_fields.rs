//! Field selection merging validation rule (GraphQL spec Section 5.3.2
//! `OverlappingFieldsCanBeMerged`).

use std::rc::Rc;

use artemis_parser as ast;

use crate::map::OrderedMap;
use crate::types::{FieldDef, Schema, TypeDef, TypeRef};
use crate::validation::{FragmentEntry, ValidationContext};

/// Response-name -> fields map, insertion-ordered so conflicts are reported deterministically.
type FieldMap<'a> = OrderedMap<&'a str, FieldEntries<'a>>;

#[derive(Clone)]
enum FieldEntries<'a> {
    One(FieldEntry<'a>),
    Many(Vec<FieldEntry<'a>>),
}

impl<'a> FieldEntries<'a> {
    #[inline]
    fn as_slice(&self) -> &[FieldEntry<'a>] {
        match self {
            Self::One(e) => std::slice::from_ref(e),
            Self::Many(v) => v.as_slice(),
        }
    }

    #[inline]
    fn push(&mut self, entry: FieldEntry<'a>) {
        match self {
            Self::One(first) => {
                *self = Self::Many(vec![*first, entry]);
            }
            Self::Many(v) => v.push(entry),
        }
    }
}

#[derive(Clone, Copy)]
struct FieldEntry<'a> {
    parent_type: Option<&'a TypeDef>,
    field: &'a ast::Field,
    field_def: Option<&'a FieldDef>,
}

/// Explicit comparison state for a canonical pair `(frag_a, frag_b)` in
/// [`MergeValidator`]. `Always` (non-mutually-exclusive) subsumes
/// `MutuallyExclusiveOnly`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PairComparisonState {
    MutuallyExclusiveOnly,
    Always,
}

type CachedFragmentFields<'a> = Rc<(FieldMap<'a>, Vec<&'a str>)>;

struct MergeValidator<'a> {
    schema: &'a Schema,
    fragments: &'a OrderedMap<&'a str, FragmentEntry<'a>>,
    compared_fragment_pairs: OrderedMap<(&'a str, &'a str), PairComparisonState>,
    fragment_fields_cache: OrderedMap<&'a str, CachedFragmentFields<'a>>,
    tasks: Vec<ConflictTask<'a>>,
    errors: Vec<(String, ast::Span)>,
}

pub(crate) fn overlapping_fields_can_be_merged(ctx: &mut ValidationContext<'_>) {
    let mut validator = MergeValidator {
        schema: ctx.schema,
        fragments: &ctx.fragments,
        compared_fragment_pairs: OrderedMap::new(),
        fragment_fields_cache: OrderedMap::new(),
        tasks: Vec::new(),
        errors: Vec::new(),
    };

    for def in &ctx.document.definitions {
        match def {
            ast::Definition::Operation(op) => {
                let parent = ctx.schema.root_type_def(op.operation_type);
                validator.check_selection_set_recursive(parent, &op.selection_set);
            }
            ast::Definition::Fragment(frag) => {
                let parent = ctx
                    .fragments
                    .get(frag.name.as_str())
                    .filter(|entry| std::ptr::eq(entry.def, frag))
                    .map_or_else(
                        || {
                            ctx.schema
                                .type_def(frag.type_condition.as_str())
                                .filter(|t| t.is_composite_type())
                        },
                        |entry| entry.composite_type,
                    );
                validator.check_selection_set_recursive(parent, &frag.selection_set);
            }
            _ => {}
        }
    }

    for (msg, span) in validator.errors {
        ctx.report(msg, span);
    }
}

impl<'a> MergeValidator<'a> {
    fn check_selection_set_recursive(
        &mut self,
        parent_type: Option<&'a TypeDef>,
        ss: &'a ast::SelectionSet,
    ) {
        // Zero-allocation fast path: a selection set consisting solely of a single
        // named fragment spread (`{ ...Frag }`) has no direct fields or sibling
        // spreads to conflict with; internal conflicts inside `Frag` are checked
        // when `Frag` itself is validated at top level.
        if ss.selections.len() == 1 && matches!(ss.selections[0], ast::Selection::FragmentSpread(_))
        {
            return;
        }

        // Zero-allocation fast path: a selection set containing only direct
        // fields with pairwise distinct response names cannot have any conflicts
        // at this level; recurse directly into fields that carry sub-selections.
        if ss.selections.len() <= 32 && self.try_fast_distinct_fields(parent_type, ss) {
            return;
        }

        let conflicts = self.find_conflicts_within_selection_set(parent_type, ss);
        for conflict in conflicts {
            self.errors.push((conflict.reason, conflict.span));
        }

        // Recurse into direct child field selection sets (walking through inline
        // fragments without re-running `find_conflicts_within_selection_set` on
        // the inline fragment itself, since `collect_fields_rec` already flattened
        // it into the enclosing selection set).
        self.check_child_selection_sets(parent_type, ss);
    }

    fn try_fast_distinct_fields(
        &mut self,
        parent_type: Option<&'a TypeDef>,
        ss: &'a ast::SelectionSet,
    ) -> bool {
        let mut child_fields: [Option<(&'a str, &'a ast::SelectionSet)>; 32] = [None; 32];
        if !Self::fields_are_distinct(ss, &mut child_fields) {
            return false;
        }

        for (fname, sub) in child_fields.into_iter().map_while(|item| item) {
            let next_parent = parent_type
                .and_then(|p| self.schema.get_type_field_def(p, fname))
                .and_then(|fd| self.schema.type_def(fd.ty.type_name()))
                .filter(|t| t.is_composite_type());
            self.check_selection_set_recursive(next_parent, sub);
        }
        true
    }

    /// Run [`Self::collect_fast_distinct`] over `ss`, filling a prefix of
    /// `child_fields`. Not inlined, so the scratch `names` array does not stay
    /// on the stack while [`Self::try_fast_distinct_fields`] recurses into
    /// nested selection sets.
    #[inline(never)]
    fn fields_are_distinct(
        ss: &'a ast::SelectionSet,
        child_fields: &mut [Option<(&'a str, &'a ast::SelectionSet)>; 32],
    ) -> bool {
        let mut names: [&'a str; 32] = [""; 32];
        Self::collect_fast_distinct(ss, &mut names, &mut 0, child_fields, &mut 0)
    }

    /// Flatten direct fields and untyped inline fragments (e.g. `... @defer { ... }`)
    /// into stack arrays, succeeding iff all flattened fields fit within 32 entries
    /// and have pairwise distinct response names.
    fn collect_fast_distinct(
        ss: &'a ast::SelectionSet,
        names: &mut [&'a str; 32],
        count: &mut usize,
        child_fields: &mut [Option<(&'a str, &'a ast::SelectionSet)>; 32],
        child_count: &mut usize,
    ) -> bool {
        for sel in &ss.selections {
            match sel {
                ast::Selection::Field(f) => {
                    if *count == names.len() {
                        return false;
                    }
                    let (fname, rname) = if let Some(alias) = &f.alias {
                        (
                            if f.selection_set.is_some() {
                                f.name.as_str()
                            } else {
                                ""
                            },
                            alias.as_str(),
                        )
                    } else {
                        let s = f.name.as_str();
                        (s, s)
                    };
                    if names[..*count].contains(&rname) {
                        return false;
                    }
                    names[*count] = rname;
                    *count += 1;
                    if let Some(sub) = &f.selection_set {
                        child_fields[*child_count] = Some((fname, sub));
                        *child_count += 1;
                    }
                }
                ast::Selection::InlineFragment(inline) if inline.type_condition.is_none() => {
                    if !Self::collect_fast_distinct(
                        &inline.selection_set,
                        names,
                        count,
                        child_fields,
                        child_count,
                    ) {
                        return false;
                    }
                }
                _ => return false,
            }
        }
        true
    }

    fn check_child_selection_sets(
        &mut self,
        parent_type: Option<&'a TypeDef>,
        ss: &'a ast::SelectionSet,
    ) {
        for sel in &ss.selections {
            match sel {
                ast::Selection::Field(f) => {
                    if let Some(sub) = &f.selection_set {
                        let next_parent = parent_type
                            .and_then(|p| self.schema.get_type_field_def(p, f.name.as_str()))
                            .and_then(|fd| self.schema.type_def(fd.ty.type_name()))
                            .filter(|t| t.is_composite_type());
                        self.check_selection_set_recursive(next_parent, sub);
                    }
                }
                ast::Selection::InlineFragment(inline) => {
                    let next_parent = match &inline.type_condition {
                        Some(tc) => self
                            .schema
                            .type_def(tc.as_str())
                            .filter(|t| t.is_composite_type()),
                        None => parent_type,
                    };
                    self.check_child_selection_sets(next_parent, &inline.selection_set);
                }
                ast::Selection::FragmentSpread(_) => {}
            }
        }
    }

    fn get_fragment_fields_and_names(
        &mut self,
        entry: &FragmentEntry<'a>,
    ) -> CachedFragmentFields<'a> {
        let fname = entry.def.name.as_str();
        if let Some(cached) = self.fragment_fields_cache.get(fname) {
            return Rc::clone(cached);
        }
        let collected = Rc::new(
            self.collect_fields_and_fragment_names(entry.composite_type, &entry.def.selection_set),
        );
        self.fragment_fields_cache
            .push_unique(fname, Rc::clone(&collected));
        collected
    }

    fn collect_fields_and_fragment_names(
        &self,
        parent_type: Option<&'a TypeDef>,
        ss: &'a ast::SelectionSet,
    ) -> (FieldMap<'a>, Vec<&'a str>) {
        let mut fields: FieldMap<'a> = OrderedMap::with_capacity(ss.selections.len());
        let mut frag_names: Vec<&'a str> = Vec::new();
        self.collect_fields_rec(parent_type, ss, &mut fields, &mut frag_names);
        (fields, frag_names)
    }

    fn collect_fields_rec(
        &self,
        parent_type: Option<&'a TypeDef>,
        ss: &'a ast::SelectionSet,
        fields: &mut FieldMap<'a>,
        frag_names: &mut Vec<&'a str>,
    ) {
        for sel in &ss.selections {
            match sel {
                ast::Selection::Field(field) => {
                    let fname = field.name.as_str();
                    let response_name = field.alias.as_ref().map_or(fname, ast::Name::as_str);
                    let field_def =
                        parent_type.and_then(|p| self.schema.get_type_field_def(p, fname));
                    let entry = FieldEntry {
                        parent_type,
                        field,
                        field_def,
                    };
                    if let Some(list) = fields.get_mut(response_name) {
                        list.push(entry);
                    } else {
                        fields.push_unique(response_name, FieldEntries::One(entry));
                    }
                }
                ast::Selection::InlineFragment(inline) => {
                    let next_parent = match &inline.type_condition {
                        Some(tc) => self
                            .schema
                            .type_def(tc.as_str())
                            .filter(|t| t.is_composite_type()),
                        None => parent_type,
                    };
                    self.collect_fields_rec(next_parent, &inline.selection_set, fields, frag_names);
                }
                ast::Selection::FragmentSpread(spread) => {
                    let fname = spread.name.as_str();
                    if !frag_names.contains(&fname) {
                        frag_names.push(fname);
                    }
                }
            }
        }
    }

    fn collect_direct_fragment_names(
        ss: &'a ast::SelectionSet,
        out: &mut crate::depth::InlineStack<&'a str, 32>,
    ) {
        for sel in &ss.selections {
            match sel {
                ast::Selection::Field(_) => {}
                ast::Selection::InlineFragment(inline) => {
                    Self::collect_direct_fragment_names(&inline.selection_set, out);
                }
                ast::Selection::FragmentSpread(spread) => {
                    out.push(spread.name.as_str());
                }
            }
        }
    }

    fn collect_all_referenced_fragments(&self, initial: &[&'a str]) -> Vec<usize> {
        if initial.is_empty() {
            return Vec::new();
        }
        let mut visited = crate::validation::FragBitset::new(self.fragments.len());
        let mut queue = crate::depth::InlineStack::<&'a str, 32>::new("");
        for &name in initial {
            queue.push(name);
        }
        let mut out = Vec::with_capacity(initial.len());
        while let Some(name) = queue.pop() {
            if let Some((idx, entry)) = self.fragments.get_full(name)
                && !visited.set(idx)
            {
                out.push(idx);
                Self::collect_direct_fragment_names(&entry.def.selection_set, &mut queue);
            }
        }
        out
    }

    fn find_conflicts_within_selection_set(
        &mut self,
        parent_type: Option<&'a TypeDef>,
        ss: &'a ast::SelectionSet,
    ) -> Vec<Conflict> {
        let mut conflicts = Vec::new();
        let (field_map, direct_frags) = self.collect_fields_and_fragment_names(parent_type, ss);

        let mut tasks = std::mem::take(&mut self.tasks);
        tasks.clear();

        // (A) Conflicts among direct fields within this selection set.
        Self::enqueue_conflicts_within_map(&field_map, &mut tasks);

        if !direct_frags.is_empty() {
            // Expand referenced fragments for comparisons.
            let frags = self.collect_all_referenced_fragments(&direct_frags);
            let frags_slice = self.fragments.as_slice();

            for (i, &left_idx) in frags.iter().enumerate() {
                let (left_name, left_entry) = &frags_slice[left_idx];
                let cached_a = self.get_fragment_fields_and_names(left_entry);

                // (B) Conflicts between direct fields and fragment A.
                Self::enqueue_conflicts_between_maps(false, &field_map, &cached_a.0, &mut tasks);

                // (C) Conflicts between fragment A and fragment B.
                for &right_idx in &frags[(i + 1)..] {
                    let right_name = frags_slice[right_idx].0;
                    tasks.push(ConflictTask::FragmentPair {
                        mutually_exclusive: false,
                        frag_a: left_name,
                        frag_b: right_name,
                    });
                }
            }
        }

        tasks.reverse();
        self.drain_conflict_tasks(&mut tasks, &mut conflicts);
        self.tasks = tasks;
        conflicts
    }

    /// Return `true` if `a` and `b` are provably identical conflict-free leaf
    /// occurrences on the same parent type (no sub-selections, no arguments,
    /// no directives, same parent type and field name), so comparing a later
    /// copy cannot produce any new conflict.
    #[inline]
    fn is_duplicate_plain_leaf(a: FieldEntry<'a>, b: FieldEntry<'a>) -> bool {
        a.field.selection_set.is_none()
            && b.field.selection_set.is_none()
            && a.field.arguments.is_empty()
            && b.field.arguments.is_empty()
            && a.field.directives.is_empty()
            && b.field.directives.is_empty()
            && a.field.name == b.field.name
            && match (a.parent_type, b.parent_type) {
                (Some(pa), Some(pb)) => std::ptr::eq(pa, pb),
                (None, None) => true,
                _ => false,
            }
    }

    fn enqueue_conflicts_within_map(field_map: &FieldMap<'a>, out: &mut Vec<ConflictTask<'a>>) {
        for (response_name, entries) in field_map {
            let slice = entries.as_slice();
            if slice.len() < 2 {
                continue;
            }
            if slice.len() <= 8 {
                for i in 0..slice.len() {
                    for j in (i + 1)..slice.len() {
                        out.push(ConflictTask::FieldPair {
                            mutually_exclusive: false,
                            response_name,
                            a: slice[i],
                            b: slice[j],
                        });
                    }
                }
                continue;
            }
            // Deduplicate identical plain leaf occurrences so `{ a a ... (K times) }`
            // stays O(K) instead of enqueueing K*(K-1)/2 redundant pairs.
            let mut dedup: Vec<FieldEntry<'a>> = Vec::with_capacity(slice.len().min(16));
            for &entry in slice {
                if !dedup
                    .iter()
                    .any(|&prev| Self::is_duplicate_plain_leaf(prev, entry))
                {
                    dedup.push(entry);
                }
            }
            for i in 0..dedup.len() {
                for j in (i + 1)..dedup.len() {
                    out.push(ConflictTask::FieldPair {
                        mutually_exclusive: false,
                        response_name,
                        a: dedup[i],
                        b: dedup[j],
                    });
                }
            }
        }
    }

    fn enqueue_conflicts_between_maps(
        parent_fields_are_mutually_exclusive: bool,
        map_a: &FieldMap<'a>,
        map_b: &FieldMap<'a>,
        out: &mut Vec<ConflictTask<'a>>,
    ) {
        for (response_name, entries_a) in map_a {
            if let Some(entries_b) = map_b.get(response_name) {
                let sa = entries_a.as_slice();
                let sb = entries_b.as_slice();
                if sa.len() <= 4 && sb.len() <= 4 {
                    for &ea in sa {
                        for &eb in sb {
                            out.push(ConflictTask::FieldPair {
                                mutually_exclusive: parent_fields_are_mutually_exclusive,
                                response_name,
                                a: ea,
                                b: eb,
                            });
                        }
                    }
                    continue;
                }
                let mut da: Vec<FieldEntry<'a>> = Vec::with_capacity(sa.len().min(16));
                for &ea in sa {
                    if !da
                        .iter()
                        .any(|&prev| Self::is_duplicate_plain_leaf(prev, ea))
                    {
                        da.push(ea);
                    }
                }
                let mut db: Vec<FieldEntry<'a>> = Vec::with_capacity(sb.len().min(16));
                for &eb in sb {
                    if !db
                        .iter()
                        .any(|&prev| Self::is_duplicate_plain_leaf(prev, eb))
                    {
                        db.push(eb);
                    }
                }
                for &ea in &da {
                    for &eb in &db {
                        out.push(ConflictTask::FieldPair {
                            mutually_exclusive: parent_fields_are_mutually_exclusive,
                            response_name,
                            a: ea,
                            b: eb,
                        });
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    fn drain_conflict_tasks(
        &mut self,
        tasks: &mut Vec<ConflictTask<'a>>,
        conflicts: &mut Vec<Conflict>,
    ) {
        while let Some(task) = tasks.pop() {
            match task {
                ConflictTask::WrapSubConflicts {
                    response_name,
                    span,
                    start_len,
                } => {
                    for sub in &mut conflicts[start_len..] {
                        sub.reason = format!(
                            "Fields \"{response_name}\" conflict because subfields conflict: {}",
                            sub.reason
                        );
                        sub.span = span;
                    }
                }
                ConflictTask::FragmentPair {
                    mutually_exclusive,
                    frag_a,
                    frag_b,
                } => {
                    if frag_a == frag_b {
                        continue;
                    }
                    let key = if frag_a <= frag_b {
                        (frag_a, frag_b)
                    } else {
                        (frag_b, frag_a)
                    };
                    let requested = if mutually_exclusive {
                        PairComparisonState::MutuallyExclusiveOnly
                    } else {
                        PairComparisonState::Always
                    };
                    match (self.compared_fragment_pairs.get(&key).copied(), requested) {
                        // `Always` already covers both `Always` and `MutuallyExclusiveOnly`.
                        (Some(PairComparisonState::Always), _)
                        | (
                            Some(PairComparisonState::MutuallyExclusiveOnly),
                            PairComparisonState::MutuallyExclusiveOnly,
                        ) => continue,
                        // First comparison, or upgrading `MutuallyExclusiveOnly` -> `Always`.
                        (None, _)
                        | (
                            Some(PairComparisonState::MutuallyExclusiveOnly),
                            PairComparisonState::Always,
                        ) => {
                            self.compared_fragment_pairs.insert(key, requested);
                        }
                    }

                    let (Some(entry_a), Some(entry_b)) =
                        (self.fragments.get(frag_a), self.fragments.get(frag_b))
                    else {
                        continue;
                    };

                    let cached_a = self.get_fragment_fields_and_names(entry_a);
                    let cached_b = self.get_fragment_fields_and_names(entry_b);

                    let start = tasks.len();
                    Self::enqueue_conflicts_between_maps(
                        mutually_exclusive,
                        &cached_a.0,
                        &cached_b.0,
                        tasks,
                    );
                    for &nb in &cached_b.1 {
                        tasks.push(ConflictTask::FragmentPair {
                            mutually_exclusive,
                            frag_a,
                            frag_b: nb,
                        });
                    }
                    for &na in &cached_a.1 {
                        tasks.push(ConflictTask::FragmentPair {
                            mutually_exclusive,
                            frag_a: na,
                            frag_b,
                        });
                    }
                    tasks[start..].reverse();
                }
                ConflictTask::FieldPair {
                    mutually_exclusive,
                    response_name,
                    a,
                    b,
                } => {
                    let are_mutually_exclusive = mutually_exclusive
                        || match (a.parent_type, b.parent_type) {
                            (Some(TypeDef::Object(pa)), Some(TypeDef::Object(pb))) => {
                                pa.name != pb.name
                            }
                            _ => false,
                        };

                    if !are_mutually_exclusive {
                        let name_a = a.field.name.as_str();
                        let name_b = b.field.name.as_str();
                        if name_a != name_b {
                            conflicts.push(Conflict {
                                reason: format!(
                                    "Fields \"{response_name}\" conflict because \"{name_a}\" and \"{name_b}\" are different fields. Use different aliases on the fields to fetch both if this was intentional."
                                ),
                                span: a.field.span,
                            });
                            continue;
                        }
                        if !same_arguments(&a.field.arguments, &b.field.arguments) {
                            conflicts.push(Conflict {
                                reason: format!(
                                    "Fields \"{response_name}\" conflict because they have differing arguments. Use different aliases on the fields to fetch both if this was intentional."
                                ),
                                span: a.field.span,
                            });
                            continue;
                        }
                        // Incremental delivery: both fields stream the same way (or
                        // neither does), graphql-js `sameStreams`.
                        if self.schema.supports_incremental_delivery()
                            && !same_streams(&a.field.directives, &b.field.directives)
                        {
                            conflicts.push(Conflict {
                                reason: format!(
                                    "Fields \"{response_name}\" conflict because they have differing stream directives. Use different aliases on the fields to fetch both if this was intentional."
                                ),
                                span: a.field.span,
                            });
                            continue;
                        }
                    }

                    // Check return type compatibility (`doTypesConflict`).
                    if let (Some(def_a), Some(def_b)) = (&a.field_def, &b.field_def)
                        && do_types_conflict(self.schema, &def_a.ty, &def_b.ty)
                    {
                        conflicts.push(Conflict {
                            reason: format!(
                                "Fields \"{response_name}\" conflict because they return conflicting types \"{}\" and \"{}\". Use different aliases on the fields to fetch both if this was intentional.",
                                def_a.ty, def_b.ty
                            ),
                            span: a.field.span,
                        });
                        continue;
                    }

                    // Iteratively check merged sub-selection sets, preserving every
                    // sub-conflict so no cached fragment comparison is ever silently dropped.
                    if let (Some(sub_a), Some(sub_b)) =
                        (&a.field.selection_set, &b.field.selection_set)
                    {
                        let sub_parent_a = a
                            .field_def
                            .as_ref()
                            .and_then(|d| self.schema.type_def(d.ty.type_name()))
                            .filter(|t| t.is_composite_type());
                        let sub_parent_b = b
                            .field_def
                            .as_ref()
                            .and_then(|d| self.schema.type_def(d.ty.type_name()))
                            .filter(|t| t.is_composite_type());

                        let (sub_map_a, sub_frags_a) =
                            self.collect_fields_and_fragment_names(sub_parent_a, sub_a);
                        let (sub_map_b, sub_frags_b) =
                            self.collect_fields_and_fragment_names(sub_parent_b, sub_b);

                        let wrap_idx = tasks.len();
                        tasks.push(ConflictTask::WrapSubConflicts {
                            response_name,
                            span: a.field.span,
                            start_len: conflicts.len(),
                        });
                        Self::enqueue_conflicts_between_maps(
                            are_mutually_exclusive,
                            &sub_map_a,
                            &sub_map_b,
                            tasks,
                        );

                        let all_frags_a = self.collect_all_referenced_fragments(&sub_frags_a);
                        let all_frags_b = self.collect_all_referenced_fragments(&sub_frags_b);
                        let frags_slice = self.fragments.as_slice();

                        for &fb_idx in &all_frags_b {
                            let cached_b =
                                self.get_fragment_fields_and_names(&frags_slice[fb_idx].1);
                            Self::enqueue_conflicts_between_maps(
                                are_mutually_exclusive,
                                &sub_map_a,
                                &cached_b.0,
                                tasks,
                            );
                        }
                        for &left_idx in &all_frags_a {
                            let (left_name, left_entry) = &frags_slice[left_idx];
                            let cached_a = self.get_fragment_fields_and_names(left_entry);
                            Self::enqueue_conflicts_between_maps(
                                are_mutually_exclusive,
                                &cached_a.0,
                                &sub_map_b,
                                tasks,
                            );
                            for &right_idx in &all_frags_b {
                                let right_name = frags_slice[right_idx].0;
                                tasks.push(ConflictTask::FragmentPair {
                                    mutually_exclusive: are_mutually_exclusive,
                                    frag_a: left_name,
                                    frag_b: right_name,
                                });
                            }
                        }

                        if tasks.len() == wrap_idx + 1 {
                            tasks.pop();
                        } else {
                            tasks[(wrap_idx + 1)..].reverse();
                        }
                    }
                }
            }
        }
    }
}

enum ConflictTask<'a> {
    FieldPair {
        mutually_exclusive: bool,
        response_name: &'a str,
        a: FieldEntry<'a>,
        b: FieldEntry<'a>,
    },
    FragmentPair {
        mutually_exclusive: bool,
        frag_a: &'a str,
        frag_b: &'a str,
    },
    WrapSubConflicts {
        response_name: &'a str,
        span: ast::Span,
        start_len: usize,
    },
}

struct Conflict {
    reason: String,
    span: ast::Span,
}

fn do_types_conflict(schema: &Schema, type_a: &TypeRef, type_b: &TypeRef) -> bool {
    match (type_a, type_b) {
        (TypeRef::List(a), TypeRef::List(b)) | (TypeRef::NonNull(a), TypeRef::NonNull(b)) => {
            do_types_conflict(schema, a, b)
        }
        (TypeRef::List(_) | TypeRef::NonNull(_), _)
        | (_, TypeRef::List(_) | TypeRef::NonNull(_)) => true,
        (TypeRef::Named(na), TypeRef::Named(nb)) => {
            if na == nb {
                return false;
            }
            let a_leaf = schema.type_def(na).is_some_and(TypeDef::is_leaf_type);
            let b_leaf = schema.type_def(nb).is_some_and(TypeDef::is_leaf_type);
            a_leaf || b_leaf
        }
    }
}

/// graphql-js `sameStreams`: neither field has `@stream`, or both have it
/// with the same arguments.
fn same_streams(a: &[ast::Directive], b: &[ast::Directive]) -> bool {
    fn stream(dirs: &[ast::Directive]) -> Option<&[ast::Argument]> {
        dirs.iter()
            .find(|d| d.name.as_str() == "stream")
            .map(|d| d.arguments.as_slice())
    }
    match (stream(a), stream(b)) {
        (None, None) => true,
        (Some(args_a), Some(args_b)) => same_arguments(args_a, args_b),
        _ => false,
    }
}

fn same_arguments(a: &[ast::Argument], b: &[ast::Argument]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().all(|arg_a| {
        let name_a = arg_a.name.as_str();
        b.iter()
            .find(|arg_b| arg_b.name.as_str() == name_a)
            .is_some_and(|arg_b| same_ast_value(&arg_a.value, &arg_b.value))
    })
}

fn same_ast_value(a: &ast::Value, b: &ast::Value) -> bool {
    match (&a.kind, &b.kind) {
        (ast::ValueKind::Variable(va), ast::ValueKind::Variable(vb)) => va.as_str() == vb.as_str(),
        (ast::ValueKind::Int(ia), ast::ValueKind::Int(ib)) => ia == ib,
        (ast::ValueKind::Float(fa), ast::ValueKind::Float(fb)) => fa == fb,
        (ast::ValueKind::String(sa), ast::ValueKind::String(sb)) => sa.value == sb.value,
        (ast::ValueKind::Boolean(ba), ast::ValueKind::Boolean(bb)) => ba == bb,
        (ast::ValueKind::Null, ast::ValueKind::Null) => true,
        (ast::ValueKind::Enum(ea), ast::ValueKind::Enum(eb)) => ea.as_str() == eb.as_str(),
        (ast::ValueKind::List(la), ast::ValueKind::List(lb)) => {
            la.len() == lb.len()
                && la
                    .iter()
                    .zip(lb.iter())
                    .all(|(xa, xb)| same_ast_value(xa, xb))
        }
        (ast::ValueKind::Object(oa), ast::ValueKind::Object(ob)) => {
            oa.len() == ob.len()
                && oa.iter().all(|fa| {
                    let name_a = fa.name.as_str();
                    ob.iter()
                        .find(|fb| fb.name.as_str() == name_a)
                        .is_some_and(|fb| same_ast_value(&fa.value, &fb.value))
                })
        }
        _ => false,
    }
}
