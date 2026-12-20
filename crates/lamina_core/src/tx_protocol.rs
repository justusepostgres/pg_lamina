//! Transactional reconciliation and part-lifecycle protocol model (R4.3).
//!
//! Provides:
//! 1. Pure, Verus-verified runtime decision helpers (`decide_reconcile_action`,
//!    `decide_orphan_action`, `decide_publish`, `decide_trigger_insert_action`,
//!    `next_part_id_floor`, and 0-based `TxProtocolState`) shared with `pg_lamina`.
//! 2. A full concurrent transactional + filesystem + callback Verus state-machine model
//!    (`ProtocolWorld`, `CommittedDb`, `FsState`, `InFlightTx`, `ProtocolStep`) proving:
//!    - No lost updates & no duplicate rows (`!needs_rebuild ==> sum_parts + delta == source_heap + appended_rows`).
//!    - Crash (`SIGKILL`) & rollback (`AbortTx`, `SubXactAbort`) safety without deleting committed parts.
//!    - Strict monotonic `part_id` uniqueness across committed, retired, and in-flight allocations.

use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconcileOutcome {
    UpToDate(i64),
    SkippedLocked,
    Flushed { added: i64, total: i64 },
    Rebuilt { total: i64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyncState {
    pub needs_rebuild: bool,
    pub total_rows: u64,
    pub active_part_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconcileAction {
    NoOp,
    SkipLocked,
    IncrementalFlush,
    FullRebuild,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartLifecycleState {
    Staging,
    PublishedPendingCommit,
    CommittedActive,
    ScheduledRemoveOnCommit,
    Removed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrphanAction {
    Proceed,
    RemoveOrphanThenProceed,
    RefuseOverwriteLivePart,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerInsertAction {
    BufferDeltaAndIncrement,
    MarkDirtyOnly,
}

/// Pure verified decision function matching `reconcile_table_by_id` action selection.
pub fn decide_reconcile_action(
    force_rebuild: bool,
    needs_rebuild: bool,
    pending_inserts: i64,
    part_count: i64,
    has_source: bool,
    compact_threshold: i64,
) -> (act: ReconcileAction)
    ensures
        (force_rebuild || needs_rebuild || (pending_inserts > 0 && part_count >= compact_threshold && has_source))
            ==> act == ReconcileAction::FullRebuild,
        (!(force_rebuild || needs_rebuild || (pending_inserts > 0 && part_count >= compact_threshold && has_source))
            && pending_inserts > 0) ==> act == ReconcileAction::IncrementalFlush,
        (!(force_rebuild || needs_rebuild || (pending_inserts > 0 && part_count >= compact_threshold && has_source))
            && pending_inserts <= 0) ==> act == ReconcileAction::NoOp,
{
    if force_rebuild
        || needs_rebuild
        || (pending_inserts > 0 && part_count >= compact_threshold && has_source)
    {
        ReconcileAction::FullRebuild
    } else if pending_inserts > 0 {
        ReconcileAction::IncrementalFlush
    } else {
        ReconcileAction::NoOp
    }
}

/// Spec model for orphan-directory publication decision.
pub open spec fn spec_decide_orphan_action(
    final_exists_on_disk: bool,
    is_committed_part: bool,
) -> OrphanAction {
    if !final_exists_on_disk {
        OrphanAction::Proceed
    } else if is_committed_part {
        OrphanAction::RefuseOverwriteLivePart
    } else {
        OrphanAction::RemoveOrphanThenProceed
    }
}

/// Pure verified decision function for safe orphan directory handling during part publication.
pub fn decide_orphan_action(
    final_exists_on_disk: bool,
    is_committed_part: bool,
) -> (act: OrphanAction)
    ensures
        act == spec_decide_orphan_action(final_exists_on_disk, is_committed_part),
        !final_exists_on_disk ==> act == OrphanAction::Proceed,
        (final_exists_on_disk && is_committed_part) ==> act == OrphanAction::RefuseOverwriteLivePart,
        (final_exists_on_disk && !is_committed_part) ==> act == OrphanAction::RemoveOrphanThenProceed,
{
    if !final_exists_on_disk {
        OrphanAction::Proceed
    } else if is_committed_part {
        OrphanAction::RefuseOverwriteLivePart
    } else {
        OrphanAction::RemoveOrphanThenProceed
    }
}

/// Alias for `decide_orphan_action` used at part publication sites.
pub fn decide_publish(
    final_exists_on_disk: bool,
    is_committed_part: bool,
) -> (act: OrphanAction)
    ensures
        act == spec_decide_orphan_action(final_exists_on_disk, is_committed_part),
{
    decide_orphan_action(final_exists_on_disk, is_committed_part)
}

/// Pure verified decision function for `handle_ingest_trigger` on `INSERT` after acquiring `FOR UPDATE`.
pub fn decide_trigger_insert_action(post_lock_needs_rebuild: bool) -> (act: TriggerInsertAction)
    ensures
        post_lock_needs_rebuild ==> act == TriggerInsertAction::MarkDirtyOnly,
        !post_lock_needs_rebuild ==> act == TriggerInsertAction::BufferDeltaAndIncrement,
{
    if post_lock_needs_rebuild {
        TriggerInsertAction::MarkDirtyOnly
    } else {
        TriggerInsertAction::BufferDeltaAndIncrement
    }
}

/// Defensive floor ensuring `next_part_id` is always `>= 0` and strictly greater than any existing `part_id`.
pub fn next_part_id_floor(
    stored_next_part_id: i64,
    max_committed_part_id_plus_one: i64,
) -> (res: i64)
    ensures
        res >= 0,
        res >= stored_next_part_id,
        res >= max_committed_part_id_plus_one,
{
    let m = if stored_next_part_id >= max_committed_part_id_plus_one {
        stored_next_part_id
    } else {
        max_committed_part_id_plus_one
    };
    if m >= 0 {
        m
    } else {
        0
    }
}

/// 0-based `part_id` allocator and reconciliation summary state aligned with PostgreSQL `lamina.sync_state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxProtocolState {
    pub next_part_id: u64,
    pub committed_rows: u64,
    pub delta_rows: u64,
    pub needs_rebuild: bool,
}

impl TxProtocolState {
    pub open spec fn well_formed(&self) -> bool {
        self.next_part_id >= 0
    }

    pub fn initial() -> (res: Self)
        ensures
            res.well_formed(),
            res.next_part_id == 0,
            res.committed_rows == 0,
            res.delta_rows == 0,
            !res.needs_rebuild,
    {
        Self {
            next_part_id: 0,
            committed_rows: 0,
            delta_rows: 0,
            needs_rebuild: false,
        }
    }

    pub fn allocate_part_id(&mut self) -> (id: u64)
        requires
            old(self).well_formed(),
            old(self).next_part_id < u64::MAX,
        ensures
            id == old(self).next_part_id,
            final(self).next_part_id == old(self).next_part_id + 1,
            final(self).committed_rows == old(self).committed_rows,
            final(self).delta_rows == old(self).delta_rows,
            final(self).needs_rebuild == old(self).needs_rebuild,
            final(self).well_formed(),
    {
        let id = self.next_part_id;
        self.next_part_id = self.next_part_id + 1;
        id
    }
}

// ============================================================================
// Formal Verus Concurrent Transactional + Filesystem + Callback State Machine
// ============================================================================

pub ghost struct PartDirContent {
    pub rows: Multiset<u64>,
    pub gen: nat,
}

pub ghost struct CommittedDb {
    pub table_exists: bool,
    pub source_heap: Multiset<u64>,
    pub appended_rows: Multiset<u64>,
    pub delta: Multiset<u64>,
    pub parts: Map<nat, Multiset<u64>>,
    pub part_gens: Map<nat, nat>,
    pub appended_parts: Set<nat>,
    pub retired_parts: Set<nat>,
    pub pending_inserts: nat,
    pub needs_rebuild: bool,
    pub next_part_id: nat,
}

pub ghost struct FsState {
    pub fs_staging: Map<(nat, nat), PartDirContent>,
    pub fs_final: Map<nat, PartDirContent>,
    pub next_gen: nat,
    pub dirty_db_marked: bool,
}

pub ghost enum TxKind {
    Dml,
    IncrementalFlush,
    FullRebuild,
    Append,
    DeleteTable,
}

pub ghost struct CallbackPartEntry {
    pub subxid: nat,
    pub part_id: nat,
}

pub ghost struct CallbackStagingEntry {
    pub subxid: nat,
    pub tx_id: nat,
    pub part_id: nat,
}

pub ghost struct CallbackDirtyEntry {
    pub subxid: nat,
}

pub ghost struct TxLocalState {
    pub holds_sync_lock: bool,
    pub observed_needs_rebuild: bool,
    pub pending_heap_insert: Multiset<u64>,
    pub has_pending_heap_insert: bool,
    pub heap_added: Multiset<u64>,
    pub has_heap_override: bool,
    pub heap_override: Multiset<u64>,
    pub mutated_heap: bool,
    pub delta_added: Multiset<u64>,
    pub pending_added: nat,
    pub tx_next_part_id: nat,
    pub staged_parts: Map<nat, Multiset<u64>>,
    pub staged_gens: Map<nat, nat>,
    pub staged_appended_parts: Set<nat>,
    pub published_parts: Map<nat, Multiset<u64>>,
    pub published_gens: Map<nat, nat>,
    pub published_appended_parts: Set<nat>,
    pub append_rows: Multiset<u64>,
    pub deleted_table: bool,
    pub parts_to_retire: Set<nat>,
    pub snap_delta: Multiset<u64>,
    pub snap_source_heap: Multiset<u64>,
    pub took_snapshot: bool,
}

pub ghost struct InFlightTx {
    pub tx_id: nat,
    pub kind: TxKind,
    pub cur: TxLocalState,
    pub subxact_ids: Seq<nat>,
    pub subxid_depth: Map<nat, int>,
    pub savepoints: Seq<TxLocalState>,
    pub next_subxid: nat,
    pub on_commit_remove_final: Seq<CallbackPartEntry>,
    pub on_abort_remove_final: Seq<CallbackPartEntry>,
    pub on_abort_remove_staging: Seq<CallbackStagingEntry>,
    pub on_commit_dirty_db: Seq<CallbackDirtyEntry>,
}

pub ghost struct ProtocolWorld {
    pub committed: CommittedDb,
    pub fs: FsState,
    pub active_txs: Map<nat, InFlightTx>,
    pub sync_lock_holder: Option<nat>,
    pub next_tx_id: nat,
}

pub ghost enum ProtocolStep {
    BeginTx { kind: TxKind },
    DmlPrepareInsert { tx_id: nat, rows: Multiset<u64> },
    AcquireSyncLock { tx_id: nat },
    DmlApplyInsertTrigger { tx_id: nat },
    DmlMutate { tx_id: nat, new_source_heap: Multiset<u64> },
    AppendPrepare { tx_id: nat, rows: Multiset<u64> },
    StagePart { tx_id: nat, rows: Multiset<u64>, is_appended: bool },
    PublishPartSafely { tx_id: nat, pid: nat },
    ScheduleFullRebuildRetire { tx_id: nat, compact_appended: bool },
    DeleteTable { tx_id: nat },
    SubXactStart { tx_id: nat },
    SubXactCommit { tx_id: nat },
    SubXactAbort { tx_id: nat },
    CommitTx { tx_id: nat },
    AbortTx { tx_id: nat },
    CrashSigkill,
}

// ----------------------------------------------------------------------------
// Helper specs and Multiset sum over Map<nat, Multiset<u64>>
// ----------------------------------------------------------------------------

pub open spec fn sum_parts(parts: Map<nat, Multiset<u64>>) -> Multiset<u64>
    decreases parts.dom().len(),
{
    if parts.dom().is_empty() {
        Multiset::empty()
    } else {
        let k = parts.dom().choose();
        parts[k].add(sum_parts(parts.remove(k)))
    }
}

pub proof fn lemma_sum_parts_remove(parts: Map<nat, Multiset<u64>>, x: nat)
    requires
        parts.dom().contains(x),
    ensures
        sum_parts(parts) =~= parts[x].add(sum_parts(parts.remove(x))),
    decreases parts.dom().len(),
{
    let c = parts.dom().choose();
    if x == c {
        assert(sum_parts(parts) =~= parts[c].add(sum_parts(parts.remove(c))));
    } else {
        let p_c = parts.remove(c);
        assert(p_c.dom().contains(x));
        assert(p_c.dom().len() < parts.dom().len());
        lemma_sum_parts_remove(p_c, x);

        let p_x = parts.remove(x);
        assert(p_x.dom().contains(c));
        assert(p_x.dom().len() < parts.dom().len());
        lemma_sum_parts_remove(p_x, c);

        assert(p_c.remove(x) =~= p_x.remove(c));
        assert(p_c[x] == parts[x]);
        assert(p_x[c] == parts[c]);
        let rest = sum_parts(p_c.remove(x));
        assert(parts[c].add(parts[x].add(rest)) =~= parts[x].add(parts[c].add(rest)));
    }
}

pub proof fn lemma_sum_parts_insert(
    parts: Map<nat, Multiset<u64>>,
    k: nat,
    v: Multiset<u64>,
)
    requires
        !parts.dom().contains(k),
    ensures
        sum_parts(parts.insert(k, v)) =~= sum_parts(parts).add(v),
{
    let m2 = parts.insert(k, v);
    assert(m2.dom().contains(k));
    lemma_sum_parts_remove(m2, k);
    assert(m2.remove(k) =~= parts);
    assert(m2[k] == v);
    assert(v.add(sum_parts(parts)) =~= sum_parts(parts).add(v));
}

pub proof fn lemma_sum_parts_disjoint_union(
    a: Map<nat, Multiset<u64>>,
    b: Map<nat, Multiset<u64>>,
)
    requires
        a.dom().disjoint(b.dom()),
    ensures
        sum_parts(a.union_prefer_right(b)) =~= sum_parts(a).add(sum_parts(b)),
    decreases b.dom().len(),
{
    let u = a.union_prefer_right(b);
    assert(u.dom() =~= a.dom().union(b.dom()));
    if b.dom().is_empty() {
        assert(u =~= a);
        assert(sum_parts(b) =~= Multiset::empty());
        assert(sum_parts(a).add(Multiset::empty()) =~= sum_parts(a));
    } else {
        let k = b.dom().choose();
        let b_rem = b.remove(k);
        assert(a.dom().disjoint(b_rem.dom()));
        lemma_sum_parts_disjoint_union(a, b_rem);

        assert(u.dom().contains(k));
        lemma_sum_parts_remove(u, k);
        assert(u.remove(k) =~= a.union_prefer_right(b_rem));
        assert(u[k] == b[k]);
        assert(sum_parts(b) =~= b[k].add(sum_parts(b_rem)));
        assert(b[k].add(sum_parts(a).add(sum_parts(b_rem)))
            =~= sum_parts(a).add(b[k].add(sum_parts(b_rem))));
    }
}

pub proof fn lemma_sum_parts_partition(
    m: Map<nat, Multiset<u64>>,
    s: Set<nat>,
)
    ensures
        sum_parts(m) =~= sum_parts(m.restrict(s)).add(sum_parts(m.remove_keys(s))),
{
    let a = m.restrict(s);
    let b = m.remove_keys(s);
    assert(a.dom().disjoint(b.dom()));
    assert(a.union_prefer_right(b) =~= m);
    lemma_sum_parts_disjoint_union(a, b);
}

// ----------------------------------------------------------------------------
// Callback manipulation specs & proofs
// ----------------------------------------------------------------------------

pub open spec fn empty_local_state() -> TxLocalState {
    TxLocalState {
        holds_sync_lock: false,
        observed_needs_rebuild: false,
        pending_heap_insert: Multiset::empty(),
        has_pending_heap_insert: false,
        heap_added: Multiset::empty(),
        has_heap_override: false,
        heap_override: Multiset::empty(),
        mutated_heap: false,
        delta_added: Multiset::empty(),
        pending_added: 0,
        tx_next_part_id: 0,
        staged_parts: Map::empty(),
        staged_gens: Map::empty(),
        staged_appended_parts: Set::empty(),
        published_parts: Map::empty(),
        published_gens: Map::empty(),
        published_appended_parts: Set::empty(),
        append_rows: Multiset::empty(),
        deleted_table: false,
        parts_to_retire: Set::empty(),
        snap_delta: Multiset::empty(),
        snap_source_heap: Multiset::empty(),
        took_snapshot: false,
    }
}

pub open spec fn promote_part_callbacks(
    xs: Seq<CallbackPartEntry>,
    my_subid: nat,
    parent_subid: nat,
) -> Seq<CallbackPartEntry> {
    Seq::new(
        xs.len(),
        |i: int|
            if xs[i].subxid == my_subid {
                CallbackPartEntry { subxid: parent_subid, part_id: xs[i].part_id }
            } else {
                xs[i]
            },
    )
}

pub open spec fn promote_staging_callbacks(
    xs: Seq<CallbackStagingEntry>,
    my_subid: nat,
    parent_subid: nat,
) -> Seq<CallbackStagingEntry> {
    Seq::new(
        xs.len(),
        |i: int|
            if xs[i].subxid == my_subid {
                CallbackStagingEntry {
                    subxid: parent_subid,
                    tx_id: xs[i].tx_id,
                    part_id: xs[i].part_id,
                }
            } else {
                xs[i]
            },
    )
}

pub open spec fn promote_dirty_callbacks(
    xs: Seq<CallbackDirtyEntry>,
    my_subid: nat,
    parent_subid: nat,
) -> Seq<CallbackDirtyEntry> {
    Seq::new(
        xs.len(),
        |i: int|
            if xs[i].subxid == my_subid {
                CallbackDirtyEntry { subxid: parent_subid }
            } else {
                xs[i]
            },
    )
}

pub open spec fn filter_out_part_callbacks(
    xs: Seq<CallbackPartEntry>,
    drop_subid: nat,
) -> Seq<CallbackPartEntry>
    decreases xs.len(),
{
    if xs.len() == 0 {
        Seq::empty()
    } else {
        let rest = filter_out_part_callbacks(xs.drop_last(), drop_subid);
        let last = xs.last();
        if last.subxid == drop_subid {
            rest
        } else {
            rest.push(last)
        }
    }
}

pub open spec fn filter_out_staging_callbacks(
    xs: Seq<CallbackStagingEntry>,
    drop_subid: nat,
) -> Seq<CallbackStagingEntry>
    decreases xs.len(),
{
    if xs.len() == 0 {
        Seq::empty()
    } else {
        let rest = filter_out_staging_callbacks(xs.drop_last(), drop_subid);
        let last = xs.last();
        if last.subxid == drop_subid {
            rest
        } else {
            rest.push(last)
        }
    }
}

pub open spec fn filter_out_dirty_callbacks(
    xs: Seq<CallbackDirtyEntry>,
    drop_subid: nat,
) -> Seq<CallbackDirtyEntry>
    decreases xs.len(),
{
    if xs.len() == 0 {
        Seq::empty()
    } else {
        let rest = filter_out_dirty_callbacks(xs.drop_last(), drop_subid);
        let last = xs.last();
        if last.subxid == drop_subid {
            rest
        } else {
            rest.push(last)
        }
    }
}

pub open spec fn part_callback_pids(xs: Seq<CallbackPartEntry>) -> Set<nat>
    decreases xs.len(),
{
    if xs.len() == 0 {
        Set::empty()
    } else {
        part_callback_pids(xs.drop_last()).insert(xs.last().part_id)
    }
}

pub open spec fn part_callback_pids_for_sub(xs: Seq<CallbackPartEntry>, subid: nat) -> Set<nat>
    decreases xs.len(),
{
    if xs.len() == 0 {
        Set::empty()
    } else {
        let s = part_callback_pids_for_sub(xs.drop_last(), subid);
        if xs.last().subxid == subid {
            s.insert(xs.last().part_id)
        } else {
            s
        }
    }
}

pub open spec fn staging_callback_keys_for_sub(
    xs: Seq<CallbackStagingEntry>,
    subid: nat,
) -> Set<(nat, nat)>
    decreases xs.len(),
{
    if xs.len() == 0 {
        Set::empty()
    } else {
        let s = staging_callback_keys_for_sub(xs.drop_last(), subid);
        if xs.last().subxid == subid {
            s.insert((xs.last().tx_id, xs.last().part_id))
        } else {
            s
        }
    }
}

pub open spec fn staging_callback_keys(xs: Seq<CallbackStagingEntry>) -> Set<(nat, nat)>
    decreases xs.len(),
{
    if xs.len() == 0 {
        Set::empty()
    } else {
        staging_callback_keys(xs.drop_last()).insert((xs.last().tx_id, xs.last().part_id))
    }
}

pub open spec fn set_to_part_callbacks(s: Set<nat>, subxid: nat) -> Seq<CallbackPartEntry>
    decreases s.len(),
{
    if s.is_empty() {
        Seq::empty()
    } else {
        let k = s.choose();
        set_to_part_callbacks(s.remove(k), subxid).push(CallbackPartEntry { subxid, part_id: k })
    }
}

pub proof fn lemma_set_to_part_callbacks_props(s: Set<nat>, subxid: nat)
    ensures
        part_callback_pids(set_to_part_callbacks(s, subxid)) =~= s,
        forall|i: int| 0 <= i < set_to_part_callbacks(s, subxid).len() ==>
            set_to_part_callbacks(s, subxid)[i].subxid == subxid
            && s.contains(set_to_part_callbacks(s, subxid)[i].part_id),
    decreases s.len(),
{
    if !s.is_empty() {
        let k = s.choose();
        let rem = s.remove(k);
        lemma_set_to_part_callbacks_props(rem, subxid);
        let res = set_to_part_callbacks(s, subxid);
        let pre = set_to_part_callbacks(rem, subxid);
        assert(res.drop_last() =~= pre);
        assert(part_callback_pids(res) =~= part_callback_pids(pre).insert(k));
        assert(rem.insert(k) =~= s);
    }
}

pub proof fn lemma_part_callback_pids_push(xs: Seq<CallbackPartEntry>, e: CallbackPartEntry)
    ensures
        part_callback_pids(xs.push(e)) =~= part_callback_pids(xs).insert(e.part_id),
{
    let ys = xs.push(e);
    assert(ys.drop_last() =~= xs);
}

pub proof fn lemma_part_callback_pids_append(xs: Seq<CallbackPartEntry>, ys: Seq<CallbackPartEntry>)
    ensures
        part_callback_pids(xs + ys) =~= part_callback_pids(xs).union(part_callback_pids(ys)),
    decreases ys.len(),
{
    if ys.len() == 0 {
        assert(xs + ys =~= xs);
    } else {
        let y_pre = ys.drop_last();
        lemma_part_callback_pids_append(xs, y_pre);
        assert((xs + ys).drop_last() =~= xs + y_pre);
        assert((xs + ys).last() == ys.last());
    }
}

pub proof fn lemma_part_callback_pids_mem(xs: Seq<CallbackPartEntry>, pid: nat)
    ensures
        part_callback_pids(xs).contains(pid) <==> exists|i: int| 0 <= i < xs.len() && xs[i].part_id == pid,
    decreases xs.len(),
{
    if xs.len() > 0 {
        lemma_part_callback_pids_mem(xs.drop_last(), pid);
        if exists|i: int| 0 <= i < xs.len() && xs[i].part_id == pid {
            let i = choose|i: int| 0 <= i < xs.len() && xs[i].part_id == pid;
            if i < xs.len() - 1 {
                assert(xs.drop_last()[i].part_id == pid);
            }
        }
    }
}

pub proof fn lemma_part_callback_pids_for_sub_mem(
    xs: Seq<CallbackPartEntry>,
    subid: nat,
    pid: nat,
)
    ensures
        part_callback_pids_for_sub(xs, subid).contains(pid)
            <==> exists|i: int| 0 <= i < xs.len() && xs[i].subxid == subid && xs[i].part_id == pid,
    decreases xs.len(),
{
    if xs.len() > 0 {
        lemma_part_callback_pids_for_sub_mem(xs.drop_last(), subid, pid);
        if exists|i: int| 0 <= i < xs.len() && xs[i].subxid == subid && xs[i].part_id == pid {
            let i = choose|i: int| 0 <= i < xs.len() && xs[i].subxid == subid && xs[i].part_id == pid;
            if i < xs.len() - 1 {
                assert(xs.drop_last()[i] == xs[i]);
            }
        }
    }
}

pub proof fn lemma_staging_callback_keys_mem(xs: Seq<CallbackStagingEntry>, k: (nat, nat))
    ensures
        staging_callback_keys(xs).contains(k)
            <==> exists|i: int| 0 <= i < xs.len() && (xs[i].tx_id, xs[i].part_id) == k,
    decreases xs.len(),
{
    if xs.len() > 0 {
        lemma_staging_callback_keys_mem(xs.drop_last(), k);
        if exists|i: int| 0 <= i < xs.len() && (xs[i].tx_id, xs[i].part_id) == k {
            let i = choose|i: int| 0 <= i < xs.len() && (xs[i].tx_id, xs[i].part_id) == k;
            if i < xs.len() - 1 {
                assert(xs.drop_last()[i] == xs[i]);
            }
        }
    }
}

pub proof fn lemma_staging_callback_keys_for_sub_mem(
    xs: Seq<CallbackStagingEntry>,
    subid: nat,
    k: (nat, nat),
)
    ensures
        staging_callback_keys_for_sub(xs, subid).contains(k)
            <==> exists|i: int| 0 <= i < xs.len() && xs[i].subxid == subid && (xs[i].tx_id, xs[i].part_id) == k,
    decreases xs.len(),
{
    if xs.len() > 0 {
        lemma_staging_callback_keys_for_sub_mem(xs.drop_last(), subid, k);
        if exists|i: int| 0 <= i < xs.len() && xs[i].subxid == subid && (xs[i].tx_id, xs[i].part_id) == k {
            let i = choose|i: int| 0 <= i < xs.len() && xs[i].subxid == subid && (xs[i].tx_id, xs[i].part_id) == k;
            if i < xs.len() - 1 {
                assert(xs.drop_last()[i] == xs[i]);
            }
        }
    }
}

pub proof fn lemma_filter_out_part_callbacks_props(xs: Seq<CallbackPartEntry>, drop_subid: nat)
    ensures
        forall|i: int| #![trigger filter_out_part_callbacks(xs, drop_subid)[i]]
            0 <= i < filter_out_part_callbacks(xs, drop_subid).len() ==>
            exists|j: int| 0 <= j < xs.len()
                && #[trigger] xs[j] == filter_out_part_callbacks(xs, drop_subid)[i]
                && xs[j].subxid != drop_subid,
        forall|j: int| #![trigger xs[j]]
            0 <= j < xs.len() && xs[j].subxid != drop_subid ==>
            exists|i: int| 0 <= i < filter_out_part_callbacks(xs, drop_subid).len()
                && #[trigger] filter_out_part_callbacks(xs, drop_subid)[i] == xs[j],
    decreases xs.len(),
{
    if xs.len() > 0 {
        let pre = xs.drop_last();
        lemma_filter_out_part_callbacks_props(pre, drop_subid);
        let res = filter_out_part_callbacks(xs, drop_subid);
        let rpre = filter_out_part_callbacks(pre, drop_subid);
        assert forall|i: int| #![trigger res[i]] 0 <= i < res.len() implies
            exists|j: int| 0 <= j < xs.len() && #[trigger] xs[j] == res[i] && xs[j].subxid != drop_subid by {
            if xs.last().subxid == drop_subid {
                let j = choose|j: int| 0 <= j < pre.len() && pre[j] == rpre[i] && pre[j].subxid != drop_subid;
                assert(xs[j] == pre[j]);
            } else if i < rpre.len() {
                let j = choose|j: int| 0 <= j < pre.len() && pre[j] == rpre[i] && pre[j].subxid != drop_subid;
                assert(xs[j] == pre[j]);
            } else {
                assert(res[i] == xs.last());
                assert(xs[xs.len() - 1] == xs.last());
            }
        };
        assert forall|j: int| #![trigger xs[j]] 0 <= j < xs.len() && xs[j].subxid != drop_subid implies
            exists|i: int| 0 <= i < res.len() && #[trigger] res[i] == xs[j] by {
            if j < pre.len() {
                let i = choose|i: int| 0 <= i < rpre.len() && rpre[i] == pre[j];
                assert(res[i] == rpre[i]);
            } else {
                assert(res.last() == xs.last());
                assert(res[res.len() - 1] == xs[j]);
            }
        };
    }
}

pub proof fn lemma_filter_out_staging_callbacks_props(xs: Seq<CallbackStagingEntry>, drop_subid: nat)
    ensures
        forall|i: int| #![trigger filter_out_staging_callbacks(xs, drop_subid)[i]]
            0 <= i < filter_out_staging_callbacks(xs, drop_subid).len() ==>
            exists|j: int| 0 <= j < xs.len()
                && #[trigger] xs[j] == filter_out_staging_callbacks(xs, drop_subid)[i]
                && xs[j].subxid != drop_subid,
        forall|j: int| #![trigger xs[j]]
            0 <= j < xs.len() && xs[j].subxid != drop_subid ==>
            exists|i: int| 0 <= i < filter_out_staging_callbacks(xs, drop_subid).len()
                && #[trigger] filter_out_staging_callbacks(xs, drop_subid)[i] == xs[j],
    decreases xs.len(),
{
    if xs.len() > 0 {
        let pre = xs.drop_last();
        lemma_filter_out_staging_callbacks_props(pre, drop_subid);
        let res = filter_out_staging_callbacks(xs, drop_subid);
        let rpre = filter_out_staging_callbacks(pre, drop_subid);
        assert forall|i: int| #![trigger res[i]] 0 <= i < res.len() implies
            exists|j: int| 0 <= j < xs.len() && #[trigger] xs[j] == res[i] && xs[j].subxid != drop_subid by {
            if xs.last().subxid == drop_subid {
                let j = choose|j: int| 0 <= j < pre.len() && pre[j] == rpre[i] && pre[j].subxid != drop_subid;
                assert(xs[j] == pre[j]);
            } else if i < rpre.len() {
                let j = choose|j: int| 0 <= j < pre.len() && pre[j] == rpre[i] && pre[j].subxid != drop_subid;
                assert(xs[j] == pre[j]);
            } else {
                assert(res[i] == xs.last());
                assert(xs[xs.len() - 1] == xs.last());
            }
        };
        assert forall|j: int| #![trigger xs[j]] 0 <= j < xs.len() && xs[j].subxid != drop_subid implies
            exists|i: int| 0 <= i < res.len() && #[trigger] res[i] == xs[j] by {
            if j < pre.len() {
                let i = choose|i: int| 0 <= i < rpre.len() && rpre[i] == pre[j];
                assert(res[i] == rpre[i]);
            } else {
                assert(res.last() == xs.last());
                assert(res[res.len() - 1] == xs[j]);
            }
        };
    }
}

pub proof fn lemma_filter_out_dirty_callbacks_props(xs: Seq<CallbackDirtyEntry>, drop_subid: nat)
    ensures
        forall|i: int| #![trigger filter_out_dirty_callbacks(xs, drop_subid)[i]]
            0 <= i < filter_out_dirty_callbacks(xs, drop_subid).len() ==>
            exists|j: int| 0 <= j < xs.len()
                && #[trigger] xs[j] == filter_out_dirty_callbacks(xs, drop_subid)[i]
                && xs[j].subxid != drop_subid,
    decreases xs.len(),
{
    if xs.len() > 0 {
        let pre = xs.drop_last();
        lemma_filter_out_dirty_callbacks_props(pre, drop_subid);
        let res = filter_out_dirty_callbacks(xs, drop_subid);
        let rpre = filter_out_dirty_callbacks(pre, drop_subid);
        assert forall|i: int| #![trigger res[i]] 0 <= i < res.len() implies
            exists|j: int| 0 <= j < xs.len() && #[trigger] xs[j] == res[i] && xs[j].subxid != drop_subid by {
            if xs.last().subxid == drop_subid {
                let j = choose|j: int| 0 <= j < pre.len() && pre[j] == rpre[i] && pre[j].subxid != drop_subid;
                assert(xs[j] == pre[j]);
            } else if i < rpre.len() {
                let j = choose|j: int| 0 <= j < pre.len() && pre[j] == rpre[i] && pre[j].subxid != drop_subid;
                assert(xs[j] == pre[j]);
            } else {
                assert(res[i] == xs.last());
                assert(xs[xs.len() - 1] == xs.last());
            }
        };
    }
}

// ----------------------------------------------------------------------------
// Inductive World Invariant
// ----------------------------------------------------------------------------

pub open spec fn well_formed_committed(c: CommittedDb) -> bool {
    &&& c.part_gens.dom() =~= c.parts.dom()
    &&& c.appended_parts.subset_of(c.parts.dom())
    &&& c.parts.dom().disjoint(c.retired_parts)
    &&& (forall|pid: nat| #[trigger] c.parts.dom().contains(pid) ==> pid < c.next_part_id)
    &&& (forall|pid: nat| #[trigger] c.retired_parts.contains(pid) ==> pid < c.next_part_id)
    &&& (c.table_exists ==> c.delta.len() == c.pending_inserts)
    &&& (c.table_exists ==> sum_parts(c.parts.restrict(c.appended_parts)) =~= c.appended_rows)
    &&& ((c.table_exists && !c.needs_rebuild) ==>
        sum_parts(c.parts).add(c.delta) =~= c.source_heap.add(c.appended_rows))
}

pub open spec fn well_formed_local_vs_committed(
    c: CommittedDb,
    fs: FsState,
    tx_id: nat,
    st: TxLocalState,
) -> bool {
    &&& st.staged_gens.dom() =~= st.staged_parts.dom()
    &&& st.published_gens.dom() =~= st.published_parts.dom()
    &&& st.staged_appended_parts.subset_of(st.staged_parts.dom())
    &&& st.published_appended_parts.subset_of(st.published_parts.dom())
    &&& st.staged_parts.dom().disjoint(st.published_parts.dom())
    &&& if st.holds_sync_lock {
        &&& st.tx_next_part_id >= c.next_part_id
        &&& (forall|pid: nat| #![trigger st.staged_parts.dom().contains(pid)]
            st.staged_parts.dom().contains(pid) ==>
            c.next_part_id <= pid && pid < st.tx_next_part_id
            && fs.fs_staging.dom().contains((tx_id, pid))
            && fs.fs_staging[(tx_id, pid)] == PartDirContent { rows: st.staged_parts[pid], gen: st.staged_gens[pid] }
            && st.staged_gens[pid] < fs.next_gen)
        &&& (forall|pid: nat| #![trigger st.published_parts.dom().contains(pid)]
            st.published_parts.dom().contains(pid) ==>
            c.next_part_id <= pid && pid < st.tx_next_part_id
            && fs.fs_final.dom().contains(pid)
            && fs.fs_final[pid] == PartDirContent { rows: st.published_parts[pid], gen: st.published_gens[pid] }
            && st.published_gens[pid] < fs.next_gen)
        &&& st.parts_to_retire.subset_of(c.parts.dom())
        &&& st.delta_added.len() == st.pending_added
        &&& (st.observed_needs_rebuild ==> c.needs_rebuild || st.mutated_heap)
        &&& (!st.observed_needs_rebuild ==>
            !c.needs_rebuild && !st.mutated_heap && !st.has_heap_override && st.delta_added =~= st.heap_added)
    } else {
        &&& st.tx_next_part_id == 0
        &&& st.staged_parts.dom().is_empty()
        &&& st.staged_appended_parts.is_empty()
        &&& st.published_parts.dom().is_empty()
        &&& st.published_appended_parts.is_empty()
        &&& st.parts_to_retire.is_empty()
        &&& st.delta_added =~= Multiset::empty()
        &&& st.pending_added == 0
        &&& st.heap_added =~= Multiset::empty()
        &&& !st.has_heap_override
        &&& !st.mutated_heap
        &&& !st.deleted_table
        &&& !st.took_snapshot
    }
}

pub open spec fn wf_tx_subxact_ids(tx: InFlightTx) -> bool {
    &&& tx.subxact_ids.len() >= 1
    &&& tx.savepoints.len() + 1 == tx.subxact_ids.len()
    &&& (forall|i: int| #![trigger tx.subxact_ids[i]]
        0 <= i < tx.subxact_ids.len() ==>
        tx.subxact_ids[i] < tx.next_subxid
        && tx.subxid_depth.dom().contains(tx.subxact_ids[i])
        && tx.subxid_depth[tx.subxact_ids[i]] == i)
    &&& (forall|s: nat| #![trigger tx.subxid_depth.dom().contains(s)]
        tx.subxid_depth.dom().contains(s) ==>
        0 <= tx.subxid_depth[s] < tx.subxact_ids.len()
        && tx.subxact_ids[tx.subxid_depth[s]] == s)
}

pub open spec fn wf_tx_savepoints(tx: InFlightTx) -> bool {
    &&& wf_tx_subxact_ids(tx)
    &&& (forall|j: int| #![trigger tx.savepoints[j]]
        0 <= j < tx.savepoints.len() ==>
        (tx.savepoints[j].holds_sync_lock ==> tx.cur.holds_sync_lock)
        && (tx.savepoints[j].took_snapshot ==> tx.cur.took_snapshot)
        && tx.savepoints[j].staged_parts.dom().subset_of(tx.cur.staged_parts.dom())
        && tx.savepoints[j].published_parts.dom().subset_of(tx.cur.published_parts.dom())
        && tx.savepoints[j].parts_to_retire.subset_of(tx.cur.parts_to_retire)
        && tx.savepoints[j].tx_next_part_id <= tx.cur.tx_next_part_id)
    &&& (forall|j1: int, j2: int| #![trigger tx.savepoints[j1], tx.savepoints[j2]]
        0 <= j1 < j2 < tx.savepoints.len() ==>
        (tx.savepoints[j1].holds_sync_lock ==> tx.savepoints[j2].holds_sync_lock)
        && (tx.savepoints[j1].took_snapshot ==> tx.savepoints[j2].took_snapshot)
        && tx.savepoints[j1].staged_parts.dom().subset_of(tx.savepoints[j2].staged_parts.dom())
        && tx.savepoints[j1].published_parts.dom().subset_of(tx.savepoints[j2].published_parts.dom())
        && tx.savepoints[j1].parts_to_retire.subset_of(tx.savepoints[j2].parts_to_retire)
        && tx.savepoints[j1].tx_next_part_id <= tx.savepoints[j2].tx_next_part_id)
}

pub open spec fn wf_tx_commit_remove(tx: InFlightTx) -> bool {
    forall|i: int| #![trigger tx.on_commit_remove_final[i]]
        0 <= i < tx.on_commit_remove_final.len() ==>
        tx.subxid_depth.dom().contains(tx.on_commit_remove_final[i].subxid)
        && tx.cur.parts_to_retire.contains(tx.on_commit_remove_final[i].part_id)
        && (forall|j: int| #![trigger tx.savepoints[j]]
            0 <= j < tx.subxid_depth[tx.on_commit_remove_final[i].subxid] ==>
            !tx.savepoints[j].parts_to_retire.contains(tx.on_commit_remove_final[i].part_id))
        && (forall|j: int| #![trigger tx.savepoints[j]]
            tx.subxid_depth[tx.on_commit_remove_final[i].subxid] <= j < tx.savepoints.len() ==>
            tx.savepoints[j].parts_to_retire.contains(tx.on_commit_remove_final[i].part_id))
}

pub open spec fn wf_tx_abort_final(tx: InFlightTx) -> bool {
    forall|i: int| #![trigger tx.on_abort_remove_final[i]]
        0 <= i < tx.on_abort_remove_final.len() ==>
        tx.subxid_depth.dom().contains(tx.on_abort_remove_final[i].subxid)
        && tx.cur.published_parts.dom().contains(tx.on_abort_remove_final[i].part_id)
        && (forall|j: int| #![trigger tx.savepoints[j]]
            0 <= j < tx.subxid_depth[tx.on_abort_remove_final[i].subxid] ==>
            !tx.savepoints[j].published_parts.dom().contains(tx.on_abort_remove_final[i].part_id))
        && (forall|j: int| #![trigger tx.savepoints[j]]
            tx.subxid_depth[tx.on_abort_remove_final[i].subxid] <= j < tx.savepoints.len() ==>
            tx.savepoints[j].published_parts.dom().contains(tx.on_abort_remove_final[i].part_id))
}

pub open spec fn wf_tx_abort_staging(tx_id: nat, tx: InFlightTx) -> bool {
    forall|i: int| #![trigger tx.on_abort_remove_staging[i]]
        0 <= i < tx.on_abort_remove_staging.len() ==>
        tx.subxid_depth.dom().contains(tx.on_abort_remove_staging[i].subxid)
        && tx.on_abort_remove_staging[i].tx_id == tx_id
        && (tx.cur.staged_parts.dom().contains(tx.on_abort_remove_staging[i].part_id)
            || tx.cur.published_parts.dom().contains(tx.on_abort_remove_staging[i].part_id))
        && (forall|j: int| #![trigger tx.savepoints[j]]
            0 <= j < tx.subxid_depth[tx.on_abort_remove_staging[i].subxid] ==>
            !tx.savepoints[j].staged_parts.dom().contains(tx.on_abort_remove_staging[i].part_id)
            && !tx.savepoints[j].published_parts.dom().contains(tx.on_abort_remove_staging[i].part_id))
        && (forall|j: int| #![trigger tx.savepoints[j]]
            tx.subxid_depth[tx.on_abort_remove_staging[i].subxid] <= j < tx.savepoints.len() ==>
            tx.savepoints[j].staged_parts.dom().contains(tx.on_abort_remove_staging[i].part_id)
            || tx.savepoints[j].published_parts.dom().contains(tx.on_abort_remove_staging[i].part_id))
}

pub open spec fn wf_tx_dirty_db(tx: InFlightTx) -> bool {
    forall|i: int| #![trigger tx.on_commit_dirty_db[i]]
        0 <= i < tx.on_commit_dirty_db.len() ==>
        tx.subxid_depth.dom().contains(tx.on_commit_dirty_db[i].subxid)
}

pub open spec fn well_formed_tx_structure(tx_id: nat, tx: InFlightTx) -> bool {
    &&& tx.tx_id == tx_id
    &&& wf_tx_savepoints(tx)
    &&& wf_tx_commit_remove(tx)
    &&& wf_tx_abort_final(tx)
    &&& wf_tx_abort_staging(tx_id, tx)
    &&& wf_tx_dirty_db(tx)
    &&& ((tx.kind != TxKind::FullRebuild && tx.kind != TxKind::DeleteTable) ==>
        tx.cur.parts_to_retire.is_empty() && !tx.cur.deleted_table
        && (forall|j: int| #![trigger tx.savepoints[j]]
            0 <= j < tx.savepoints.len() ==> !tx.savepoints[j].deleted_table))
    &&& ((tx.kind == TxKind::DeleteTable && !tx.cur.deleted_table) ==>
        tx.cur.parts_to_retire.is_empty())
    &&& (tx.kind == TxKind::DeleteTable ==>
        forall|j: int| #![trigger tx.savepoints[j]]
            0 <= j < tx.savepoints.len() && !tx.savepoints[j].deleted_table ==>
            tx.savepoints[j].parts_to_retire.is_empty())
    &&& (tx.kind == TxKind::Dml ==>
        tx.cur.staged_parts.dom().is_empty() && tx.cur.published_parts.dom().is_empty())
    &&& (tx.kind == TxKind::IncrementalFlush ==>
        tx.cur.staged_appended_parts.is_empty() && tx.cur.published_appended_parts.is_empty()
        && (forall|j: int| #![trigger tx.savepoints[j]]
            0 <= j < tx.savepoints.len() ==>
            tx.savepoints[j].staged_appended_parts.is_empty()
            && tx.savepoints[j].published_appended_parts.is_empty()))
    &&& (tx.kind == TxKind::Append ==>
        tx.cur.staged_appended_parts =~= tx.cur.staged_parts.dom()
        && tx.cur.published_appended_parts =~= tx.cur.published_parts.dom()
        && (forall|j: int| #![trigger tx.savepoints[j]]
            0 <= j < tx.savepoints.len() ==>
            tx.savepoints[j].staged_appended_parts =~= tx.savepoints[j].staged_parts.dom()
            && tx.savepoints[j].published_appended_parts =~= tx.savepoints[j].published_parts.dom()))
}

pub open spec fn well_formed_tx(w: ProtocolWorld, tx_id: nat, tx: InFlightTx) -> bool {
    &&& well_formed_tx_structure(tx_id, tx)
    &&& tx_id < w.next_tx_id
    &&& (tx.cur.holds_sync_lock <==> w.sync_lock_holder == Some(tx_id))
    &&& well_formed_local_vs_committed(w.committed, w.fs, tx_id, tx.cur)
    &&& (forall|j: int| #![trigger tx.savepoints[j]]
        0 <= j < tx.savepoints.len() ==>
        well_formed_local_vs_committed(w.committed, w.fs, tx_id, tx.savepoints[j]))
    // Snapshot consistency for IncrementalFlush / FullRebuild / Append
    &&& ((tx.kind == TxKind::IncrementalFlush && tx.cur.took_snapshot) ==>
        !w.committed.needs_rebuild
        && tx.cur.snap_delta == w.committed.delta
        && (forall|j: int| #![trigger tx.savepoints[j]]
            0 <= j < tx.savepoints.len() && tx.savepoints[j].took_snapshot ==>
            tx.savepoints[j].snap_delta == w.committed.delta))
    &&& ((tx.kind == TxKind::FullRebuild && tx.cur.took_snapshot) ==>
        tx.cur.snap_source_heap == w.committed.source_heap
        && (forall|j: int| #![trigger tx.savepoints[j]]
            0 <= j < tx.savepoints.len() && tx.savepoints[j].took_snapshot ==>
            tx.savepoints[j].snap_source_heap == w.committed.source_heap))
}

pub open spec fn well_formed_world(w: ProtocolWorld) -> bool {
    &&& well_formed_committed(w.committed)
    &&& (forall|pid: nat| #![trigger w.committed.parts.dom().contains(pid)]
        w.committed.parts.dom().contains(pid) ==>
        w.fs.fs_final.dom().contains(pid)
        && w.fs.fs_final[pid] == PartDirContent {
            rows: w.committed.parts[pid],
            gen: w.committed.part_gens[pid],
        }
        && w.committed.part_gens[pid] < w.fs.next_gen)
    &&& (match w.sync_lock_holder {
        Some(tid) => w.active_txs.dom().contains(tid) && w.active_txs[tid].cur.holds_sync_lock,
        None => true,
    })
    &&& (forall|tid: nat| w.active_txs.dom().contains(tid) ==>
        well_formed_tx(w, tid, w.active_txs[tid]))
}

// ----------------------------------------------------------------------------
// Step transition spec
// ----------------------------------------------------------------------------

pub open spec fn init_world() -> ProtocolWorld {
    ProtocolWorld {
        committed: CommittedDb {
            table_exists: true,
            source_heap: Multiset::empty(),
            appended_rows: Multiset::empty(),
            delta: Multiset::empty(),
            parts: Map::empty(),
            part_gens: Map::empty(),
            appended_parts: Set::empty(),
            retired_parts: Set::empty(),
            pending_inserts: 0,
            needs_rebuild: false,
            next_part_id: 0,
        },
        fs: FsState {
            fs_staging: Map::empty(),
            fs_final: Map::empty(),
            next_gen: 0,
            dirty_db_marked: false,
        },
        active_txs: Map::empty(),
        sync_lock_holder: None,
        next_tx_id: 0,
    }
}

pub open spec fn step_enabled(w: ProtocolWorld, step: ProtocolStep) -> bool {
    match step {
        ProtocolStep::BeginTx { .. } => true,
        ProtocolStep::DmlPrepareInsert { tx_id, .. } => {
            w.active_txs.dom().contains(tx_id) && {
                let tx = w.active_txs[tx_id];
                tx.kind == TxKind::Dml && !tx.cur.has_pending_heap_insert
            }
        }
        ProtocolStep::AcquireSyncLock { tx_id } => {
            w.committed.table_exists
                && w.sync_lock_holder.is_none()
                && w.active_txs.dom().contains(tx_id)
                && {
                    let tx = w.active_txs[tx_id];
                    !tx.cur.holds_sync_lock
                        && ((tx.kind == TxKind::IncrementalFlush) ==>
                            (!w.committed.needs_rebuild && w.committed.delta.len() > 0))
                }
        }
        ProtocolStep::DmlApplyInsertTrigger { tx_id } => {
            w.active_txs.dom().contains(tx_id) && {
                let tx = w.active_txs[tx_id];
                tx.kind == TxKind::Dml
                    && tx.cur.holds_sync_lock
                    && tx.cur.has_pending_heap_insert
            }
        }
        ProtocolStep::DmlMutate { tx_id, .. } => {
            w.active_txs.dom().contains(tx_id) && {
                let tx = w.active_txs[tx_id];
                tx.kind == TxKind::Dml
                    && tx.cur.holds_sync_lock
                    && !tx.cur.has_pending_heap_insert
            }
        }
        ProtocolStep::AppendPrepare { tx_id, .. } => {
            w.active_txs.dom().contains(tx_id) && {
                let tx = w.active_txs[tx_id];
                tx.kind == TxKind::Append
                    && tx.cur.holds_sync_lock
                    && !tx.cur.took_snapshot
            }
        }
        ProtocolStep::StagePart { tx_id, is_appended, .. } => {
            w.active_txs.dom().contains(tx_id) && {
                let tx = w.active_txs[tx_id];
                (tx.kind == TxKind::IncrementalFlush
                    || tx.kind == TxKind::FullRebuild
                    || tx.kind == TxKind::Append)
                    && ((tx.kind == TxKind::IncrementalFlush) ==> !is_appended)
                    && ((tx.kind == TxKind::Append) ==> is_appended)
                    && tx.cur.holds_sync_lock
                    && tx.cur.took_snapshot
            }
        }
        ProtocolStep::PublishPartSafely { tx_id, pid } => {
            w.active_txs.dom().contains(tx_id) && {
                let tx = w.active_txs[tx_id];
                tx.cur.holds_sync_lock
                    && tx.cur.staged_parts.dom().contains(pid)
                    && !w.committed.parts.dom().contains(pid)
                    && !tx.cur.published_parts.dom().contains(pid)
                    && (forall|j: int| 0 <= j < tx.savepoints.len() ==>
                        !tx.savepoints[j].staged_parts.dom().contains(pid))
            }
        }
        ProtocolStep::ScheduleFullRebuildRetire { tx_id, compact_appended } => {
            w.active_txs.dom().contains(tx_id) && {
                let tx = w.active_txs[tx_id];
                tx.kind == TxKind::FullRebuild
                    && tx.cur.holds_sync_lock
                    && tx.cur.took_snapshot
                    && tx.cur.parts_to_retire.is_empty()
                    && tx.cur.staged_parts.dom().is_empty()
                    && sum_parts(tx.cur.published_parts.remove_keys(tx.cur.published_appended_parts)) =~= tx.cur.snap_source_heap
                    && if compact_appended {
                        sum_parts(tx.cur.published_parts.restrict(tx.cur.published_appended_parts)) =~= w.committed.appended_rows
                    } else {
                        tx.cur.published_appended_parts.is_empty()
                    }
            }
        }
        ProtocolStep::DeleteTable { tx_id } => {
            w.active_txs.dom().contains(tx_id) && {
                let tx = w.active_txs[tx_id];
                tx.kind == TxKind::DeleteTable
                    && tx.cur.holds_sync_lock
                    && !tx.cur.deleted_table
            }
        }
        ProtocolStep::SubXactStart { tx_id } => {
            w.active_txs.dom().contains(tx_id)
        }
        ProtocolStep::SubXactCommit { tx_id } => {
            w.active_txs.dom().contains(tx_id) && w.active_txs[tx_id].subxact_ids.len() >= 2
        }
        ProtocolStep::SubXactAbort { tx_id } => {
            w.active_txs.dom().contains(tx_id) && w.active_txs[tx_id].subxact_ids.len() >= 2
        }
        ProtocolStep::CommitTx { tx_id } => {
            w.active_txs.dom().contains(tx_id) && {
                let tx = w.active_txs[tx_id];
                tx.subxact_ids.len() == 1
                    && !tx.cur.has_pending_heap_insert
                    && tx.cur.staged_parts.dom().is_empty()
                    && match tx.kind {
                        TxKind::Dml => true,
                        TxKind::IncrementalFlush => {
                            tx.cur.holds_sync_lock
                                && tx.cur.took_snapshot
                                && sum_parts(tx.cur.published_parts) =~= tx.cur.snap_delta
                        }
                        TxKind::FullRebuild => {
                            tx.cur.holds_sync_lock
                                && tx.cur.took_snapshot
                                && w.committed.parts.dom().difference(w.committed.appended_parts).subset_of(tx.cur.parts_to_retire)
                                && sum_parts(tx.cur.published_parts.remove_keys(tx.cur.published_appended_parts)) =~= tx.cur.snap_source_heap
                                && sum_parts(w.committed.parts.restrict(w.committed.appended_parts.difference(tx.cur.parts_to_retire))).add(
                                    sum_parts(tx.cur.published_parts.restrict(tx.cur.published_appended_parts))
                                ) =~= w.committed.appended_rows
                                && part_callback_pids(tx.on_commit_remove_final) =~= tx.cur.parts_to_retire
                        }
                        TxKind::Append => {
                            tx.cur.holds_sync_lock
                                && tx.cur.took_snapshot
                                && sum_parts(tx.cur.published_parts) =~= tx.cur.append_rows
                        }
                        TxKind::DeleteTable => {
                            tx.cur.holds_sync_lock
                                && tx.cur.deleted_table
                                && tx.cur.parts_to_retire =~= w.committed.parts.dom()
                                && part_callback_pids(tx.on_commit_remove_final) =~= w.committed.parts.dom()
                        }
                    }
            }
        }
        ProtocolStep::AbortTx { tx_id } => {
            w.active_txs.dom().contains(tx_id)
        }
        ProtocolStep::CrashSigkill => true,
    }
}

pub open spec fn step_world(w: ProtocolWorld, step: ProtocolStep) -> ProtocolWorld {
    match step {
        ProtocolStep::BeginTx { kind } => {
            let tx_id = w.next_tx_id;
            let tx = InFlightTx {
                tx_id,
                kind,
                cur: empty_local_state(),
                subxact_ids: seq![1nat],
                subxid_depth: Map::empty().insert(1nat, 0int),
                savepoints: Seq::empty(),
                next_subxid: 2,
                on_commit_remove_final: Seq::empty(),
                on_abort_remove_final: Seq::empty(),
                on_abort_remove_staging: Seq::empty(),
                on_commit_dirty_db: Seq::empty(),
            };
            ProtocolWorld {
                active_txs: w.active_txs.insert(tx_id, tx),
                next_tx_id: tx_id + 1,
                ..w
            }
        }
        ProtocolStep::DmlPrepareInsert { tx_id, rows } => {
            let tx = w.active_txs[tx_id];
            let new_cur = TxLocalState {
                pending_heap_insert: rows,
                has_pending_heap_insert: true,
                ..tx.cur
            };
            ProtocolWorld {
                active_txs: w.active_txs.insert(tx_id, InFlightTx { cur: new_cur, ..tx }),
                ..w
            }
        }
        ProtocolStep::AcquireSyncLock { tx_id } => {
            let tx = w.active_txs[tx_id];
            let new_cur = match tx.kind {
                TxKind::IncrementalFlush => TxLocalState {
                    holds_sync_lock: true,
                    observed_needs_rebuild: w.committed.needs_rebuild,
                    tx_next_part_id: w.committed.next_part_id,
                    snap_delta: w.committed.delta,
                    took_snapshot: true,
                    ..tx.cur
                },
                TxKind::FullRebuild => TxLocalState {
                    holds_sync_lock: true,
                    observed_needs_rebuild: w.committed.needs_rebuild,
                    tx_next_part_id: w.committed.next_part_id,
                    snap_source_heap: w.committed.source_heap,
                    took_snapshot: true,
                    ..tx.cur
                },
                _ => TxLocalState {
                    holds_sync_lock: true,
                    observed_needs_rebuild: w.committed.needs_rebuild,
                    tx_next_part_id: w.committed.next_part_id,
                    ..tx.cur
                },
            };
            ProtocolWorld {
                sync_lock_holder: Some(tx_id),
                active_txs: w.active_txs.insert(tx_id, InFlightTx { cur: new_cur, ..tx }),
                ..w
            }
        }
        ProtocolStep::DmlApplyInsertTrigger { tx_id } => {
            let tx = w.active_txs[tx_id];
            let rows = tx.cur.pending_heap_insert;
            let cur_sub = tx.subxact_ids.last();
            let new_heap_added = tx.cur.heap_added.add(rows);
            let new_heap_override = if tx.cur.has_heap_override {
                tx.cur.heap_override.add(rows)
            } else {
                tx.cur.heap_override
            };
            let (new_delta_added, new_pending_added) = if tx.cur.observed_needs_rebuild {
                (tx.cur.delta_added, tx.cur.pending_added)
            } else {
                (tx.cur.delta_added.add(rows), tx.cur.pending_added + rows.len())
            };
            let new_cur = TxLocalState {
                has_pending_heap_insert: false,
                pending_heap_insert: Multiset::empty(),
                heap_added: new_heap_added,
                heap_override: new_heap_override,
                delta_added: new_delta_added,
                pending_added: new_pending_added,
                ..tx.cur
            };
            let new_tx = InFlightTx {
                cur: new_cur,
                on_commit_dirty_db: tx.on_commit_dirty_db.push(CallbackDirtyEntry { subxid: cur_sub }),
                ..tx
            };
            ProtocolWorld {
                active_txs: w.active_txs.insert(tx_id, new_tx),
                ..w
            }
        }
        ProtocolStep::DmlMutate { tx_id, new_source_heap } => {
            let tx = w.active_txs[tx_id];
            let cur_sub = tx.subxact_ids.last();
            let new_cur = TxLocalState {
                has_heap_override: true,
                heap_override: new_source_heap,
                mutated_heap: true,
                observed_needs_rebuild: true,
                ..tx.cur
            };
            let new_tx = InFlightTx {
                cur: new_cur,
                on_commit_dirty_db: tx.on_commit_dirty_db.push(CallbackDirtyEntry { subxid: cur_sub }),
                ..tx
            };
            ProtocolWorld {
                active_txs: w.active_txs.insert(tx_id, new_tx),
                ..w
            }
        }
        ProtocolStep::AppendPrepare { tx_id, rows } => {
            let tx = w.active_txs[tx_id];
            let new_cur = TxLocalState {
                append_rows: rows,
                took_snapshot: true,
                ..tx.cur
            };
            ProtocolWorld {
                active_txs: w.active_txs.insert(tx_id, InFlightTx { cur: new_cur, ..tx }),
                ..w
            }
        }
        ProtocolStep::StagePart { tx_id, rows, is_appended } => {
            let tx = w.active_txs[tx_id];
            let pid = tx.cur.tx_next_part_id;
            let gen = w.fs.next_gen;
            let cur_sub = tx.subxact_ids.last();
            let new_staged_app = if is_appended {
                tx.cur.staged_appended_parts.insert(pid)
            } else {
                tx.cur.staged_appended_parts
            };
            let new_cur = TxLocalState {
                tx_next_part_id: pid + 1,
                staged_parts: tx.cur.staged_parts.insert(pid, rows),
                staged_gens: tx.cur.staged_gens.insert(pid, gen),
                staged_appended_parts: new_staged_app,
                ..tx.cur
            };
            let new_tx = InFlightTx {
                cur: new_cur,
                on_abort_remove_staging: tx.on_abort_remove_staging.push(CallbackStagingEntry {
                    subxid: cur_sub,
                    tx_id,
                    part_id: pid,
                }),
                ..tx
            };
            let new_fs = FsState {
                fs_staging: w.fs.fs_staging.insert((tx_id, pid), PartDirContent { rows, gen }),
                next_gen: gen + 1,
                ..w.fs
            };
            ProtocolWorld {
                fs: new_fs,
                active_txs: w.active_txs.insert(tx_id, new_tx),
                ..w
            }
        }
        ProtocolStep::PublishPartSafely { tx_id, pid } => {
            let tx = w.active_txs[tx_id];
            let rows = tx.cur.staged_parts[pid];
            let gen = tx.cur.staged_gens[pid];
            let is_app = tx.cur.staged_appended_parts.contains(pid);
            let cur_sub = tx.subxact_ids.last();
            let new_pub_app = if is_app {
                tx.cur.published_appended_parts.insert(pid)
            } else {
                tx.cur.published_appended_parts
            };
            let new_cur = TxLocalState {
                staged_parts: tx.cur.staged_parts.remove(pid),
                staged_gens: tx.cur.staged_gens.remove(pid),
                staged_appended_parts: tx.cur.staged_appended_parts.remove(pid),
                published_parts: tx.cur.published_parts.insert(pid, rows),
                published_gens: tx.cur.published_gens.insert(pid, gen),
                published_appended_parts: new_pub_app,
                ..tx.cur
            };
            let new_tx = InFlightTx {
                cur: new_cur,
                on_abort_remove_final: tx.on_abort_remove_final.push(CallbackPartEntry {
                    subxid: cur_sub,
                    part_id: pid,
                }),
                ..tx
            };
            let new_fs = FsState {
                fs_staging: w.fs.fs_staging.remove((tx_id, pid)),
                fs_final: w.fs.fs_final.insert(pid, PartDirContent { rows, gen }),
                ..w.fs
            };
            ProtocolWorld {
                fs: new_fs,
                active_txs: w.active_txs.insert(tx_id, new_tx),
                ..w
            }
        }
        ProtocolStep::ScheduleFullRebuildRetire { tx_id, compact_appended } => {
            let tx = w.active_txs[tx_id];
            let cur_sub = tx.subxact_ids.last();
            let retire = if compact_appended {
                w.committed.parts.dom()
            } else {
                w.committed.parts.dom().difference(w.committed.appended_parts)
            };
            let new_cur = TxLocalState {
                parts_to_retire: retire,
                ..tx.cur
            };
            let new_tx = InFlightTx {
                cur: new_cur,
                on_commit_remove_final: tx.on_commit_remove_final + set_to_part_callbacks(retire, cur_sub),
                ..tx
            };
            ProtocolWorld {
                active_txs: w.active_txs.insert(tx_id, new_tx),
                ..w
            }
        }
        ProtocolStep::DeleteTable { tx_id } => {
            let tx = w.active_txs[tx_id];
            let cur_sub = tx.subxact_ids.last();
            let retire = w.committed.parts.dom();
            let new_cur = TxLocalState {
                deleted_table: true,
                parts_to_retire: retire,
                ..tx.cur
            };
            let new_tx = InFlightTx {
                cur: new_cur,
                on_commit_remove_final: tx.on_commit_remove_final + set_to_part_callbacks(retire, cur_sub),
                ..tx
            };
            ProtocolWorld {
                active_txs: w.active_txs.insert(tx_id, new_tx),
                ..w
            }
        }
        ProtocolStep::SubXactStart { tx_id } => {
            let tx = w.active_txs[tx_id];
            let new_sub = tx.next_subxid;
            let new_tx = InFlightTx {
                subxact_ids: tx.subxact_ids.push(new_sub),
                subxid_depth: tx.subxid_depth.insert(new_sub, tx.subxact_ids.len() as int),
                savepoints: tx.savepoints.push(tx.cur),
                next_subxid: new_sub + 1,
                ..tx
            };
            ProtocolWorld {
                active_txs: w.active_txs.insert(tx_id, new_tx),
                ..w
            }
        }
        ProtocolStep::SubXactCommit { tx_id } => {
            let tx = w.active_txs[tx_id];
            let my_sub = tx.subxact_ids.last();
            let new_sub_ids = tx.subxact_ids.drop_last();
            let parent_sub = new_sub_ids.last();
            let new_tx = InFlightTx {
                subxact_ids: new_sub_ids,
                subxid_depth: tx.subxid_depth.remove(my_sub),
                savepoints: tx.savepoints.drop_last(),
                on_commit_remove_final: promote_part_callbacks(tx.on_commit_remove_final, my_sub, parent_sub),
                on_abort_remove_final: promote_part_callbacks(tx.on_abort_remove_final, my_sub, parent_sub),
                on_abort_remove_staging: promote_staging_callbacks(tx.on_abort_remove_staging, my_sub, parent_sub),
                on_commit_dirty_db: promote_dirty_callbacks(tx.on_commit_dirty_db, my_sub, parent_sub),
                ..tx
            };
            ProtocolWorld {
                active_txs: w.active_txs.insert(tx_id, new_tx),
                ..w
            }
        }
        ProtocolStep::SubXactAbort { tx_id } => {
            let tx = w.active_txs[tx_id];
            let my_sub = tx.subxact_ids.last();
            let restored_cur = tx.savepoints.last();
            let drop_final = part_callback_pids_for_sub(tx.on_abort_remove_final, my_sub);
            let drop_staging = staging_callback_keys_for_sub(tx.on_abort_remove_staging, my_sub);
            let new_tx = InFlightTx {
                cur: restored_cur,
                subxact_ids: tx.subxact_ids.drop_last(),
                subxid_depth: tx.subxid_depth.remove(my_sub),
                savepoints: tx.savepoints.drop_last(),
                on_commit_remove_final: filter_out_part_callbacks(tx.on_commit_remove_final, my_sub),
                on_abort_remove_final: filter_out_part_callbacks(tx.on_abort_remove_final, my_sub),
                on_abort_remove_staging: filter_out_staging_callbacks(tx.on_abort_remove_staging, my_sub),
                on_commit_dirty_db: filter_out_dirty_callbacks(tx.on_commit_dirty_db, my_sub),
                ..tx
            };
            let new_fs = FsState {
                fs_final: w.fs.fs_final.remove_keys(drop_final),
                fs_staging: w.fs.fs_staging.remove_keys(drop_staging),
                ..w.fs
            };
            let new_holder = if restored_cur.holds_sync_lock {
                w.sync_lock_holder
            } else if w.sync_lock_holder == Some(tx_id) {
                None
            } else {
                w.sync_lock_holder
            };
            ProtocolWorld {
                fs: new_fs,
                active_txs: w.active_txs.insert(tx_id, new_tx),
                sync_lock_holder: new_holder,
                ..w
            }
        }
        ProtocolStep::CommitTx { tx_id } => {
            let tx = w.active_txs[tx_id];
            let c = w.committed;
            let new_committed = match tx.kind {
                TxKind::Dml => {
                    let new_source = if tx.cur.has_heap_override {
                        tx.cur.heap_override
                    } else {
                        c.source_heap.add(tx.cur.heap_added)
                    };
                    CommittedDb {
                        source_heap: new_source,
                        delta: c.delta.add(tx.cur.delta_added),
                        pending_inserts: c.pending_inserts + tx.cur.pending_added,
                        needs_rebuild: c.needs_rebuild || tx.cur.mutated_heap,
                        ..c
                    }
                }
                TxKind::IncrementalFlush => {
                    CommittedDb {
                        delta: Multiset::empty(),
                        pending_inserts: 0,
                        parts: c.parts.union_prefer_right(tx.cur.published_parts),
                        part_gens: c.part_gens.union_prefer_right(tx.cur.published_gens),
                        next_part_id: tx.cur.tx_next_part_id,
                        ..c
                    }
                }
                TxKind::FullRebuild => {
                    let kept_parts = c.parts.remove_keys(tx.cur.parts_to_retire);
                    let kept_gens = c.part_gens.remove_keys(tx.cur.parts_to_retire);
                    let kept_appended = c.appended_parts.difference(tx.cur.parts_to_retire);
                    CommittedDb {
                        appended_rows: c.appended_rows,
                        delta: Multiset::empty(),
                        pending_inserts: 0,
                        needs_rebuild: false,
                        parts: kept_parts.union_prefer_right(tx.cur.published_parts),
                        part_gens: kept_gens.union_prefer_right(tx.cur.published_gens),
                        appended_parts: kept_appended.union(tx.cur.published_appended_parts),
                        retired_parts: c.retired_parts.union(tx.cur.parts_to_retire),
                        next_part_id: tx.cur.tx_next_part_id,
                        ..c
                    }
                }
                TxKind::Append => {
                    CommittedDb {
                        appended_rows: c.appended_rows.add(tx.cur.append_rows),
                        parts: c.parts.union_prefer_right(tx.cur.published_parts),
                        part_gens: c.part_gens.union_prefer_right(tx.cur.published_gens),
                        appended_parts: c.appended_parts.union(tx.cur.published_appended_parts),
                        next_part_id: tx.cur.tx_next_part_id,
                        ..c
                    }
                }
                TxKind::DeleteTable => {
                    CommittedDb {
                        table_exists: false,
                        parts: Map::empty(),
                        part_gens: Map::empty(),
                        appended_parts: Set::empty(),
                        retired_parts: c.retired_parts.union(tx.cur.parts_to_retire),
                        ..c
                    }
                }
            };
            let rm_final = part_callback_pids(tx.on_commit_remove_final);
            let new_fs = FsState {
                fs_final: w.fs.fs_final.remove_keys(rm_final),
                dirty_db_marked: w.fs.dirty_db_marked || tx.on_commit_dirty_db.len() > 0,
                ..w.fs
            };
            let new_holder = if w.sync_lock_holder == Some(tx_id) {
                None
            } else {
                w.sync_lock_holder
            };
            ProtocolWorld {
                committed: new_committed,
                fs: new_fs,
                active_txs: w.active_txs.remove(tx_id),
                sync_lock_holder: new_holder,
                ..w
            }
        }
        ProtocolStep::AbortTx { tx_id } => {
            let tx = w.active_txs[tx_id];
            let drop_final = part_callback_pids(tx.on_abort_remove_final);
            let drop_staging = staging_callback_keys(tx.on_abort_remove_staging);
            let new_fs = FsState {
                fs_final: w.fs.fs_final.remove_keys(drop_final),
                fs_staging: w.fs.fs_staging.remove_keys(drop_staging),
                ..w.fs
            };
            let new_holder = if w.sync_lock_holder == Some(tx_id) {
                None
            } else {
                w.sync_lock_holder
            };
            ProtocolWorld {
                fs: new_fs,
                active_txs: w.active_txs.remove(tx_id),
                sync_lock_holder: new_holder,
                ..w
            }
        }
        ProtocolStep::CrashSigkill => {
            ProtocolWorld {
                active_txs: Map::empty(),
                sync_lock_holder: None,
                ..w
            }
        }
    }
}

// ----------------------------------------------------------------------------
// Inductive Verification Proofs
// ----------------------------------------------------------------------------

pub proof fn lemma_init_preserves_inv()
    ensures
        well_formed_world(init_world()),
{
    let w = init_world();
    assert(sum_parts(w.committed.parts) =~= Multiset::empty());
}

proof fn lemma_unchanged_unlocked_tx_still_wf(
    w: ProtocolWorld,
    w2: ProtocolWorld,
    tid: nat,
)
    requires
        well_formed_world(w),
        w.active_txs.dom().contains(tid),
        w2.active_txs.dom().contains(tid),
        w2.active_txs[tid] == w.active_txs[tid],
        !w2.active_txs[tid].cur.holds_sync_lock,
        w2.sync_lock_holder != Some(tid),
        tid < w2.next_tx_id,
    ensures
        well_formed_tx(w2, tid, w2.active_txs[tid]),
{
    let tx = w.active_txs[tid];
    assert(well_formed_tx(w, tid, tx));
    assert(well_formed_tx_structure(tid, tx));
    assert(!tx.cur.holds_sync_lock);
    assert(!tx.cur.took_snapshot);
    assert(well_formed_local_vs_committed(w2.committed, w2.fs, tid, tx.cur));
    assert forall|j: int| #![trigger tx.savepoints[j]]
        0 <= j < tx.savepoints.len() implies
        well_formed_local_vs_committed(w2.committed, w2.fs, tid, tx.savepoints[j]) by {
        assert(!tx.savepoints[j].holds_sync_lock);
    };
    assert forall|j: int| #![trigger tx.savepoints[j]]
        0 <= j < tx.savepoints.len() && tx.savepoints[j].took_snapshot implies false by {
        assert(well_formed_local_vs_committed(w.committed, w.fs, tid, tx.savepoints[j]));
        assert(!tx.savepoints[j].holds_sync_lock);
    };
}

proof fn lemma_other_txs_preserved(
    w: ProtocolWorld,
    w2: ProtocolWorld,
    changed_tx_id: nat,
)
    requires
        well_formed_world(w),
        w2.next_tx_id >= w.next_tx_id,
        forall|tid: nat| #![trigger w2.active_txs.dom().contains(tid)]
            w2.active_txs.dom().contains(tid) && tid != changed_tx_id ==>
            w.active_txs.dom().contains(tid)
            && w2.active_txs[tid] == w.active_txs[tid]
            && (!w2.active_txs[tid].cur.holds_sync_lock ==> w2.sync_lock_holder != Some(tid)),
        forall|tid: nat| #![trigger w2.active_txs.dom().contains(tid)]
            w2.active_txs.dom().contains(tid) && tid != changed_tx_id
            && w2.active_txs[tid].cur.holds_sync_lock ==>
            w2.committed == w.committed
            && w2.fs == w.fs
            && w2.sync_lock_holder == w.sync_lock_holder,
    ensures
        forall|tid: nat| #![trigger w2.active_txs.dom().contains(tid)]
            w2.active_txs.dom().contains(tid) && tid != changed_tx_id ==>
            well_formed_tx(w2, tid, w2.active_txs[tid]),
{
    assert forall|tid: nat| #![trigger w2.active_txs.dom().contains(tid)]
        w2.active_txs.dom().contains(tid) && tid != changed_tx_id implies
        well_formed_tx(w2, tid, w2.active_txs[tid]) by {
        if w2.active_txs[tid].cur.holds_sync_lock {
            assert(well_formed_tx(w, tid, w.active_txs[tid]));
        } else {
            lemma_unchanged_unlocked_tx_still_wf(w, w2, tid);
        }
    };
}

proof fn lemma_subxact_commit_preserves_tx(w: ProtocolWorld, tx_id: nat)
    requires
        well_formed_world(w),
        w.active_txs.dom().contains(tx_id),
        w.active_txs[tx_id].subxact_ids.len() >= 2,
    ensures
        well_formed_world(step_world(w, ProtocolStep::SubXactCommit { tx_id })),
{
    let w2 = step_world(w, ProtocolStep::SubXactCommit { tx_id });
    let tx = w.active_txs[tx_id];
    let tx2 = w2.active_txs[tx_id];
    let my_sub = tx.subxact_ids.last();
    let parent_sub = tx2.subxact_ids.last();
    let n_sp = tx2.savepoints.len();
    assert(parent_sub == tx.subxact_ids[n_sp as int]);
    assert(parent_sub != my_sub);
    assert(tx2.subxid_depth[parent_sub] == n_sp as int);
    assert(wf_tx_subxact_ids(tx2));
    assert(wf_tx_savepoints(tx2));
    assert(wf_tx_commit_remove(tx2)) by {
        assert forall|i: int| #![trigger tx2.on_commit_remove_final[i]]
            0 <= i < tx2.on_commit_remove_final.len() implies
            tx2.subxid_depth.dom().contains(tx2.on_commit_remove_final[i].subxid)
            && tx2.cur.parts_to_retire.contains(tx2.on_commit_remove_final[i].part_id)
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                0 <= j < tx2.subxid_depth[tx2.on_commit_remove_final[i].subxid] ==>
                !tx2.savepoints[j].parts_to_retire.contains(tx2.on_commit_remove_final[i].part_id))
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                tx2.subxid_depth[tx2.on_commit_remove_final[i].subxid] <= j < tx2.savepoints.len() ==>
                tx2.savepoints[j].parts_to_retire.contains(tx2.on_commit_remove_final[i].part_id)) by {
            let e0 = tx.on_commit_remove_final[i];
            assert(tx.subxid_depth.dom().contains(e0.subxid));
            if e0.subxid != my_sub {
                assert(tx.subxid_depth[e0.subxid] < tx.subxact_ids.len() - 1);
            }
        };
    };
    assert(wf_tx_abort_final(tx2)) by {
        assert forall|i: int| #![trigger tx2.on_abort_remove_final[i]]
            0 <= i < tx2.on_abort_remove_final.len() implies
            tx2.subxid_depth.dom().contains(tx2.on_abort_remove_final[i].subxid)
            && tx2.cur.published_parts.dom().contains(tx2.on_abort_remove_final[i].part_id)
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                0 <= j < tx2.subxid_depth[tx2.on_abort_remove_final[i].subxid] ==>
                !tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_final[i].part_id))
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                tx2.subxid_depth[tx2.on_abort_remove_final[i].subxid] <= j < tx2.savepoints.len() ==>
                tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_final[i].part_id)) by {
            let e0 = tx.on_abort_remove_final[i];
            assert(tx.subxid_depth.dom().contains(e0.subxid));
            if e0.subxid != my_sub {
                assert(tx.subxid_depth[e0.subxid] < tx.subxact_ids.len() - 1);
            }
        };
    };
    assert(wf_tx_abort_staging(tx_id, tx2)) by {
        assert forall|i: int| #![trigger tx2.on_abort_remove_staging[i]]
            0 <= i < tx2.on_abort_remove_staging.len() implies
            tx2.subxid_depth.dom().contains(tx2.on_abort_remove_staging[i].subxid)
            && tx2.on_abort_remove_staging[i].tx_id == tx_id
            && (tx2.cur.staged_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)
                || tx2.cur.published_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id))
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                0 <= j < tx2.subxid_depth[tx2.on_abort_remove_staging[i].subxid] ==>
                !tx2.savepoints[j].staged_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)
                && !tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id))
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                tx2.subxid_depth[tx2.on_abort_remove_staging[i].subxid] <= j < tx2.savepoints.len() ==>
                tx2.savepoints[j].staged_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)
                || tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)) by {
            let e0 = tx.on_abort_remove_staging[i];
            assert(tx.subxid_depth.dom().contains(e0.subxid));
            if e0.subxid != my_sub {
                assert(tx.subxid_depth[e0.subxid] < tx.subxact_ids.len() - 1);
            }
        };
    };
    assert(wf_tx_dirty_db(tx2)) by {
        assert forall|i: int| #![trigger tx2.on_commit_dirty_db[i]]
            0 <= i < tx2.on_commit_dirty_db.len() implies
            tx2.subxid_depth.dom().contains(tx2.on_commit_dirty_db[i].subxid) by {
            let e0 = tx.on_commit_dirty_db[i];
            assert(tx.subxid_depth.dom().contains(e0.subxid));
        };
    };
    assert(well_formed_tx_structure(tx_id, tx2));
    assert(well_formed_local_vs_committed(w2.committed, w2.fs, tx_id, tx2.cur));
    assert forall|j: int| #![trigger tx2.savepoints[j]]
        0 <= j < tx2.savepoints.len() implies
        well_formed_local_vs_committed(w2.committed, w2.fs, tx_id, tx2.savepoints[j]) by {
        assert(tx2.savepoints[j] == tx.savepoints[j]);
    };
    assert(well_formed_tx(w2, tx_id, tx2));
    lemma_other_txs_preserved(w, w2, tx_id);
}

proof fn lemma_subxact_abort_commit_remove_ok(
    tx: InFlightTx,
    tx2: InFlightTx,
    my_sub: nat,
)
    requires
        wf_tx_subxact_ids(tx),
        wf_tx_commit_remove(tx),
        tx.subxact_ids.len() >= 2,
        my_sub == tx.subxact_ids.last(),
        tx2.cur == tx.savepoints.last(),
        tx2.subxact_ids.len() == tx.subxact_ids.len() - 1,
        tx2.savepoints.len() == tx.savepoints.len() - 1,
        tx2.subxid_depth == tx.subxid_depth.remove(my_sub),
        forall|k: int| #![trigger tx2.subxact_ids[k]]
            0 <= k < tx2.subxact_ids.len() ==> tx2.subxact_ids[k] == tx.subxact_ids[k],
        forall|j: int| #![trigger tx2.savepoints[j]]
            0 <= j < tx2.savepoints.len() ==> tx2.savepoints[j] == tx.savepoints[j],
        tx2.on_commit_remove_final == filter_out_part_callbacks(tx.on_commit_remove_final, my_sub),
    ensures
        wf_tx_commit_remove(tx2),
{
    lemma_filter_out_part_callbacks_props(tx.on_commit_remove_final, my_sub);
    let res = filter_out_part_callbacks(tx.on_commit_remove_final, my_sub);
    assert forall|i: int| #![trigger tx2.on_commit_remove_final[i]]
        0 <= i < tx2.on_commit_remove_final.len() implies
        tx2.subxid_depth.dom().contains(tx2.on_commit_remove_final[i].subxid)
        && tx2.cur.parts_to_retire.contains(tx2.on_commit_remove_final[i].part_id)
        && (forall|j: int| #![trigger tx2.savepoints[j]]
            0 <= j < tx2.subxid_depth[tx2.on_commit_remove_final[i].subxid] ==>
            !tx2.savepoints[j].parts_to_retire.contains(tx2.on_commit_remove_final[i].part_id))
        && (forall|j: int| #![trigger tx2.savepoints[j]]
            tx2.subxid_depth[tx2.on_commit_remove_final[i].subxid] <= j < tx2.savepoints.len() ==>
            tx2.savepoints[j].parts_to_retire.contains(tx2.on_commit_remove_final[i].part_id)) by {
        let e = res[i];
        assert(e == tx2.on_commit_remove_final[i]);
        let j0 = choose|j: int| 0 <= j < tx.on_commit_remove_final.len()
            && tx.on_commit_remove_final[j] == e
            && tx.on_commit_remove_final[j].subxid != my_sub;
        assert(tx.subxid_depth.dom().contains(e.subxid));
        let k0 = tx.subxid_depth[e.subxid];
        assert(0 <= k0 && k0 < tx.subxact_ids.len() - 1);
        assert(tx.savepoints[tx.savepoints.len() - 1].parts_to_retire.contains(e.part_id));
        assert forall|j: int| #![trigger tx2.savepoints[j]] 0 <= j < k0 implies
            !tx2.savepoints[j].parts_to_retire.contains(e.part_id) by {
            assert(tx2.savepoints[j] == tx.savepoints[j]);
        };
        assert forall|j: int| #![trigger tx2.savepoints[j]] k0 <= j < tx2.savepoints.len() implies
            tx2.savepoints[j].parts_to_retire.contains(e.part_id) by {
            assert(tx2.savepoints[j] == tx.savepoints[j]);
        };
    };
}

proof fn lemma_subxact_abort_final_ok(
    tx: InFlightTx,
    tx2: InFlightTx,
    my_sub: nat,
)
    requires
        wf_tx_subxact_ids(tx),
        wf_tx_abort_final(tx),
        tx.subxact_ids.len() >= 2,
        my_sub == tx.subxact_ids.last(),
        tx2.cur == tx.savepoints.last(),
        tx2.subxact_ids.len() == tx.subxact_ids.len() - 1,
        tx2.savepoints.len() == tx.savepoints.len() - 1,
        tx2.subxid_depth == tx.subxid_depth.remove(my_sub),
        forall|k: int| #![trigger tx2.subxact_ids[k]]
            0 <= k < tx2.subxact_ids.len() ==> tx2.subxact_ids[k] == tx.subxact_ids[k],
        forall|j: int| #![trigger tx2.savepoints[j]]
            0 <= j < tx2.savepoints.len() ==> tx2.savepoints[j] == tx.savepoints[j],
        tx2.on_abort_remove_final == filter_out_part_callbacks(tx.on_abort_remove_final, my_sub),
    ensures
        wf_tx_abort_final(tx2),
{
    lemma_filter_out_part_callbacks_props(tx.on_abort_remove_final, my_sub);
    let res = filter_out_part_callbacks(tx.on_abort_remove_final, my_sub);
    assert forall|i: int| #![trigger tx2.on_abort_remove_final[i]]
        0 <= i < tx2.on_abort_remove_final.len() implies
        tx2.subxid_depth.dom().contains(tx2.on_abort_remove_final[i].subxid)
        && tx2.cur.published_parts.dom().contains(tx2.on_abort_remove_final[i].part_id)
        && (forall|j: int| #![trigger tx2.savepoints[j]]
            0 <= j < tx2.subxid_depth[tx2.on_abort_remove_final[i].subxid] ==>
            !tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_final[i].part_id))
        && (forall|j: int| #![trigger tx2.savepoints[j]]
            tx2.subxid_depth[tx2.on_abort_remove_final[i].subxid] <= j < tx2.savepoints.len() ==>
            tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_final[i].part_id)) by {
        let e = res[i];
        assert(e == tx2.on_abort_remove_final[i]);
        let j0 = choose|j: int| 0 <= j < tx.on_abort_remove_final.len()
            && tx.on_abort_remove_final[j] == e
            && tx.on_abort_remove_final[j].subxid != my_sub;
        assert(tx.subxid_depth.dom().contains(e.subxid));
        let k0 = tx.subxid_depth[e.subxid];
        assert(0 <= k0 && k0 < tx.subxact_ids.len() - 1);
        assert(tx.savepoints[tx.savepoints.len() - 1].published_parts.dom().contains(e.part_id));
        assert forall|j: int| #![trigger tx2.savepoints[j]] 0 <= j < k0 implies
            !tx2.savepoints[j].published_parts.dom().contains(e.part_id) by {
            assert(tx2.savepoints[j] == tx.savepoints[j]);
        };
        assert forall|j: int| #![trigger tx2.savepoints[j]] k0 <= j < tx2.savepoints.len() implies
            tx2.savepoints[j].published_parts.dom().contains(e.part_id) by {
            assert(tx2.savepoints[j] == tx.savepoints[j]);
        };
    };
}

proof fn lemma_subxact_abort_staging_ok(
    tx_id: nat,
    tx: InFlightTx,
    tx2: InFlightTx,
    my_sub: nat,
)
    requires
        wf_tx_subxact_ids(tx),
        wf_tx_abort_staging(tx_id, tx),
        tx.subxact_ids.len() >= 2,
        my_sub == tx.subxact_ids.last(),
        tx2.cur == tx.savepoints.last(),
        tx2.subxact_ids.len() == tx.subxact_ids.len() - 1,
        tx2.savepoints.len() == tx.savepoints.len() - 1,
        tx2.subxid_depth == tx.subxid_depth.remove(my_sub),
        forall|k: int| #![trigger tx2.subxact_ids[k]]
            0 <= k < tx2.subxact_ids.len() ==> tx2.subxact_ids[k] == tx.subxact_ids[k],
        forall|j: int| #![trigger tx2.savepoints[j]]
            0 <= j < tx2.savepoints.len() ==> tx2.savepoints[j] == tx.savepoints[j],
        tx2.on_abort_remove_staging == filter_out_staging_callbacks(tx.on_abort_remove_staging, my_sub),
    ensures
        wf_tx_abort_staging(tx_id, tx2),
{
    lemma_filter_out_staging_callbacks_props(tx.on_abort_remove_staging, my_sub);
    let res = filter_out_staging_callbacks(tx.on_abort_remove_staging, my_sub);
    assert forall|i: int| #![trigger tx2.on_abort_remove_staging[i]]
        0 <= i < tx2.on_abort_remove_staging.len() implies
        tx2.subxid_depth.dom().contains(tx2.on_abort_remove_staging[i].subxid)
        && tx2.on_abort_remove_staging[i].tx_id == tx_id
        && (tx2.cur.staged_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)
            || tx2.cur.published_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id))
        && (forall|j: int| #![trigger tx2.savepoints[j]]
            0 <= j < tx2.subxid_depth[tx2.on_abort_remove_staging[i].subxid] ==>
            !tx2.savepoints[j].staged_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)
            && !tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id))
        && (forall|j: int| #![trigger tx2.savepoints[j]]
            tx2.subxid_depth[tx2.on_abort_remove_staging[i].subxid] <= j < tx2.savepoints.len() ==>
            tx2.savepoints[j].staged_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)
            || tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)) by {
        let e = res[i];
        assert(e == tx2.on_abort_remove_staging[i]);
        let j0 = choose|j: int| 0 <= j < tx.on_abort_remove_staging.len()
            && tx.on_abort_remove_staging[j] == e
            && tx.on_abort_remove_staging[j].subxid != my_sub;
        assert(tx.subxid_depth.dom().contains(e.subxid));
        let k0 = tx.subxid_depth[e.subxid];
        assert(0 <= k0 && k0 < tx.subxact_ids.len() - 1);
        let pid = e.part_id;
        assert(tx.savepoints[tx.savepoints.len() - 1].staged_parts.dom().contains(pid)
            || tx.savepoints[tx.savepoints.len() - 1].published_parts.dom().contains(pid));
        assert forall|j: int| #![trigger tx2.savepoints[j]] 0 <= j < k0 implies
            !tx2.savepoints[j].staged_parts.dom().contains(pid)
            && !tx2.savepoints[j].published_parts.dom().contains(pid) by {
            assert(tx2.savepoints[j] == tx.savepoints[j]);
        };
        assert forall|j: int| #![trigger tx2.savepoints[j]] k0 <= j < tx2.savepoints.len() implies
            tx2.savepoints[j].staged_parts.dom().contains(pid)
            || tx2.savepoints[j].published_parts.dom().contains(pid) by {
            assert(tx2.savepoints[j] == tx.savepoints[j]);
        };
    };
}

proof fn lemma_subxact_abort_dirty_ok(
    tx: InFlightTx,
    tx2: InFlightTx,
    my_sub: nat,
)
    requires
        wf_tx_subxact_ids(tx),
        wf_tx_dirty_db(tx),
        tx.subxact_ids.len() >= 2,
        my_sub == tx.subxact_ids.last(),
        tx2.subxid_depth == tx.subxid_depth.remove(my_sub),
        tx2.on_commit_dirty_db == filter_out_dirty_callbacks(tx.on_commit_dirty_db, my_sub),
    ensures
        wf_tx_dirty_db(tx2),
{
    lemma_filter_out_dirty_callbacks_props(tx.on_commit_dirty_db, my_sub);
    let res = filter_out_dirty_callbacks(tx.on_commit_dirty_db, my_sub);
    assert forall|i: int| #![trigger tx2.on_commit_dirty_db[i]]
        0 <= i < tx2.on_commit_dirty_db.len() implies
        tx2.subxid_depth.dom().contains(tx2.on_commit_dirty_db[i].subxid) by {
        let e = res[i];
        assert(e == tx2.on_commit_dirty_db[i]);
        let j0 = choose|j: int| 0 <= j < tx.on_commit_dirty_db.len()
            && tx.on_commit_dirty_db[j] == e
            && tx.on_commit_dirty_db[j].subxid != my_sub;
        assert(tx.subxid_depth.dom().contains(e.subxid));
    };
}

proof fn lemma_subxact_abort_callbacks_ok(
    tx_id: nat,
    tx: InFlightTx,
    tx2: InFlightTx,
    my_sub: nat,
)
    requires
        well_formed_tx_structure(tx_id, tx),
        tx.subxact_ids.len() >= 2,
        my_sub == tx.subxact_ids.last(),
        tx2.tx_id == tx_id,
        tx2.kind == tx.kind,
        tx2.cur == tx.savepoints.last(),
        tx2.subxact_ids == tx.subxact_ids.drop_last(),
        tx2.subxid_depth == tx.subxid_depth.remove(my_sub),
        tx2.savepoints == tx.savepoints.drop_last(),
        tx2.next_subxid == tx.next_subxid,
        tx2.on_commit_remove_final == filter_out_part_callbacks(tx.on_commit_remove_final, my_sub),
        tx2.on_abort_remove_final == filter_out_part_callbacks(tx.on_abort_remove_final, my_sub),
        tx2.on_abort_remove_staging == filter_out_staging_callbacks(tx.on_abort_remove_staging, my_sub),
        tx2.on_commit_dirty_db == filter_out_dirty_callbacks(tx.on_commit_dirty_db, my_sub),
    ensures
        well_formed_tx_structure(tx_id, tx2),
{
    assert forall|k: int| #![trigger tx2.subxact_ids[k]]
        0 <= k < tx2.subxact_ids.len() implies tx2.subxact_ids[k] == tx.subxact_ids[k] by {};
    assert forall|j: int| #![trigger tx2.savepoints[j]]
        0 <= j < tx2.savepoints.len() implies tx2.savepoints[j] == tx.savepoints[j] by {};
    assert forall|s: nat| #![trigger tx2.subxid_depth.dom().contains(s)]
        tx2.subxid_depth.dom().contains(s) implies
        0 <= tx2.subxid_depth[s] < tx2.subxact_ids.len()
        && tx2.subxact_ids[tx2.subxid_depth[s]] == s by {
        assert(tx.subxid_depth.dom().contains(s));
        assert(s != my_sub);
        assert(tx.subxid_depth[s] != tx.subxact_ids.len() - 1);
    };
    assert forall|i: int| #![trigger tx2.subxact_ids[i]]
        0 <= i < tx2.subxact_ids.len() implies
        tx2.subxact_ids[i] < tx2.next_subxid
        && tx2.subxid_depth.dom().contains(tx2.subxact_ids[i])
        && tx2.subxid_depth[tx2.subxact_ids[i]] == i by {
        assert(tx.subxid_depth[tx.subxact_ids[i]] == i);
        assert(tx.subxid_depth[my_sub] == tx.subxact_ids.len() - 1);
        assert(tx.subxact_ids[i] != my_sub);
    };
    assert(wf_tx_subxact_ids(tx2));
    assert(wf_tx_savepoints(tx2));
    lemma_subxact_abort_commit_remove_ok(tx, tx2, my_sub);
    lemma_subxact_abort_final_ok(tx, tx2, my_sub);
    lemma_subxact_abort_staging_ok(tx_id, tx, tx2, my_sub);
    lemma_subxact_abort_dirty_ok(tx, tx2, my_sub);
}

proof fn lemma_subxact_abort_preserves_tx(w: ProtocolWorld, tx_id: nat)
    requires
        well_formed_world(w),
        w.active_txs.dom().contains(tx_id),
        w.active_txs[tx_id].subxact_ids.len() >= 2,
    ensures
        well_formed_world(step_world(w, ProtocolStep::SubXactAbort { tx_id })),
{
    let w2 = step_world(w, ProtocolStep::SubXactAbort { tx_id });
    let tx = w.active_txs[tx_id];
    let tx2 = w2.active_txs[tx_id];
    let my_sub = tx.subxact_ids.last();
    let drop_final = part_callback_pids_for_sub(tx.on_abort_remove_final, my_sub);
    let drop_staging = staging_callback_keys_for_sub(tx.on_abort_remove_staging, my_sub);

    assert forall|pid: nat| drop_final.contains(pid) implies
        !w.committed.parts.dom().contains(pid)
        && !tx2.cur.published_parts.dom().contains(pid) by {
        lemma_part_callback_pids_for_sub_mem(tx.on_abort_remove_final, my_sub, pid);
        let i = choose|i: int| 0 <= i < tx.on_abort_remove_final.len()
            && tx.on_abort_remove_final[i].subxid == my_sub
            && tx.on_abort_remove_final[i].part_id == pid;
        let k = tx.subxid_depth[my_sub];
        assert(k == tx.subxact_ids.len() - 1);
        assert(!tx.savepoints[tx.savepoints.len() - 1].published_parts.dom().contains(pid));
        assert(tx.cur.holds_sync_lock);
        assert(w.committed.next_part_id <= pid);
    };

    assert forall|k_st: (nat, nat)| drop_staging.contains(k_st) implies
        k_st.0 == tx_id
        && !tx2.cur.staged_parts.dom().contains(k_st.1)
        && !tx2.cur.published_parts.dom().contains(k_st.1) by {
        lemma_staging_callback_keys_for_sub_mem(tx.on_abort_remove_staging, my_sub, k_st);
        let i = choose|i: int| 0 <= i < tx.on_abort_remove_staging.len()
            && tx.on_abort_remove_staging[i].subxid == my_sub
            && (tx.on_abort_remove_staging[i].tx_id, tx.on_abort_remove_staging[i].part_id) == k_st;
        let k = tx.subxid_depth[my_sub];
        assert(k == tx.subxact_ids.len() - 1);
        assert(!tx.savepoints[tx.savepoints.len() - 1].staged_parts.dom().contains(k_st.1));
        assert(!tx.savepoints[tx.savepoints.len() - 1].published_parts.dom().contains(k_st.1));
    };

    lemma_subxact_abort_callbacks_ok(tx_id, tx, tx2, my_sub);
    assert(well_formed_local_vs_committed(w2.committed, w2.fs, tx_id, tx2.cur));
    assert forall|j: int| #![trigger tx2.savepoints[j]]
        0 <= j < tx2.savepoints.len() implies
        well_formed_local_vs_committed(w2.committed, w2.fs, tx_id, tx2.savepoints[j]) by {
        assert(tx2.savepoints[j] == tx.savepoints[j]);
        if !tx.cur.holds_sync_lock {
            assert(!tx2.savepoints[j].holds_sync_lock);
        }
    };
    assert(well_formed_tx(w2, tx_id, tx2));
    if !tx.cur.holds_sync_lock {
        assert(drop_final.is_empty());
        assert(drop_staging.is_empty());
        assert(w2.fs.fs_final =~= w.fs.fs_final);
        assert(w2.fs.fs_staging =~= w.fs.fs_staging);
        assert(w2.fs == w.fs);
    }
    lemma_other_txs_preserved(w, w2, tx_id);
}

proof fn lemma_commit_tx_preserves_world(w: ProtocolWorld, tx_id: nat)
    requires
        well_formed_world(w),
        step_enabled(w, ProtocolStep::CommitTx { tx_id }),
    ensures
        well_formed_world(step_world(w, ProtocolStep::CommitTx { tx_id })),
{
    let w2 = step_world(w, ProtocolStep::CommitTx { tx_id });
    let tx = w.active_txs[tx_id];
    let c = w.committed;
    let c2 = w2.committed;
    let rm_final = part_callback_pids(tx.on_commit_remove_final);

    // Every other active tx cannot hold the sync lock when tx holds it, and if tx didn't hold it,
    // committed parts / next_part_id / needs_rebuild / delta did not change (only Dml can commit without sync_lock?
    // Actually Dml with delta or mutation DOES hold sync_lock! A Dml that never ran AcquireSyncLock has empty everything).
    assert forall|pid: nat| rm_final.contains(pid) implies tx.cur.parts_to_retire.contains(pid) by {
        lemma_part_callback_pids_mem(tx.on_commit_remove_final, pid);
    };

    match tx.kind {
        TxKind::Dml => {
            if c.table_exists && !c2.needs_rebuild {
                assert(!c.needs_rebuild && !tx.cur.mutated_heap);
                if tx.cur.holds_sync_lock {
                    assert(!tx.cur.observed_needs_rebuild);
                    assert(tx.cur.delta_added =~= tx.cur.heap_added);
                } else {
                    assert(tx.cur.heap_added =~= Multiset::empty());
                    assert(tx.cur.delta_added =~= Multiset::empty());
                    assert(tx.cur.pending_added == 0);
                }
                assert(sum_parts(c2.parts).add(c2.delta)
                    =~= sum_parts(c.parts).add(c.delta).add(tx.cur.delta_added));
                assert(c2.source_heap.add(c2.appended_rows)
                    =~= c.source_heap.add(c.appended_rows).add(tx.cur.heap_added));
            }
            assert(c2.delta.len() == c.delta.len() + tx.cur.delta_added.len());
        }
        TxKind::IncrementalFlush => {
            assert(c.parts.dom().disjoint(tx.cur.published_parts.dom()));
            lemma_sum_parts_disjoint_union(c.parts, tx.cur.published_parts);
            assert(sum_parts(c2.parts) =~= sum_parts(c.parts).add(sum_parts(tx.cur.published_parts)));
            assert(sum_parts(tx.cur.published_parts) =~= c.delta);
            assert(sum_parts(c2.parts).add(c2.delta)
                =~= sum_parts(c.parts).add(c.delta));
            assert(c2.part_gens.dom() =~= c2.parts.dom());
            assert(c2.parts.restrict(c2.appended_parts) =~= c.parts.restrict(c.appended_parts));
        }
        TxKind::FullRebuild => {
            let kept_parts = c.parts.remove_keys(tx.cur.parts_to_retire);
            let kept_appended = c.appended_parts.difference(tx.cur.parts_to_retire);
            let pub_app = tx.cur.published_parts.restrict(tx.cur.published_appended_parts);
            let pub_src = tx.cur.published_parts.remove_keys(tx.cur.published_appended_parts);
            assert(kept_parts.dom() =~= kept_appended);
            assert(kept_parts =~= c.parts.restrict(kept_appended));
            assert(kept_parts.dom().disjoint(tx.cur.published_parts.dom()));
            assert(kept_parts.dom().disjoint(pub_app.dom()));
            assert(c2.parts.dom().disjoint(c2.retired_parts));
            assert(c2.part_gens.dom() =~= c2.parts.dom());
            assert(c2.appended_parts.subset_of(c2.parts.dom()));
            assert(c2.parts.restrict(c2.appended_parts) =~= kept_parts.union_prefer_right(pub_app));
            lemma_sum_parts_disjoint_union(kept_parts, pub_app);
            if c.table_exists {
                assert(sum_parts(c2.parts.restrict(c2.appended_parts)) =~= c2.appended_rows);
            }
            lemma_sum_parts_disjoint_union(kept_parts, tx.cur.published_parts);
            lemma_sum_parts_partition(tx.cur.published_parts, tx.cur.published_appended_parts);
            assert(sum_parts(c2.parts) =~= sum_parts(kept_parts).add(sum_parts(pub_app).add(sum_parts(pub_src))));
            assert(sum_parts(c2.parts).add(c2.delta) =~= c2.source_heap.add(c2.appended_rows));
            assert forall|pid: nat| c2.parts.dom().contains(pid) implies !rm_final.contains(pid) by {
                if rm_final.contains(pid) {
                    assert(tx.cur.parts_to_retire.contains(pid));
                    assert(c.parts.dom().contains(pid));
                    assert(pid < c.next_part_id);
                    assert(!kept_parts.dom().contains(pid));
                    assert(!tx.cur.published_parts.dom().contains(pid));
                }
            };
        }
        TxKind::Append => {
            assert(c.parts.dom().disjoint(tx.cur.published_parts.dom()));
            lemma_sum_parts_disjoint_union(c.parts, tx.cur.published_parts);
            assert(c2.part_gens.dom() =~= c2.parts.dom());
            assert(c2.appended_parts.subset_of(c2.parts.dom()));
            let c_app = c.parts.restrict(c.appended_parts);
            assert(c_app.dom().disjoint(tx.cur.published_parts.dom()));
            assert(c2.parts.restrict(c2.appended_parts) =~= c_app.union_prefer_right(tx.cur.published_parts));
            lemma_sum_parts_disjoint_union(c_app, tx.cur.published_parts);
            if c.table_exists {
                assert(sum_parts(c2.parts.restrict(c2.appended_parts)) =~= c2.appended_rows);
            }
            if c.table_exists && !c.needs_rebuild {
                assert(sum_parts(c2.parts).add(c2.delta)
                    =~= sum_parts(c.parts).add(c.delta).add(tx.cur.append_rows));
                assert(c2.source_heap.add(c2.appended_rows)
                    =~= c.source_heap.add(c.appended_rows).add(tx.cur.append_rows));
            }
        }
        TxKind::DeleteTable => {
            assert(c2.parts.dom().disjoint(c2.retired_parts));
        }
    }

    if tx.cur.holds_sync_lock {
        assert forall|tid2: nat| #![trigger w2.active_txs.dom().contains(tid2)]
            w2.active_txs.dom().contains(tid2) implies
            well_formed_tx(w2, tid2, w2.active_txs[tid2]) by {
            lemma_unchanged_unlocked_tx_still_wf(w, w2, tid2);
        };
    } else {
        assert(c2.source_heap =~= c.source_heap);
        assert(c2.appended_rows =~= c.appended_rows);
        assert(c2.delta =~= c.delta);
        assert(c2 == c);
        assert(rm_final.is_empty());
        assert(w2.fs.fs_final =~= w.fs.fs_final);
        assert(w2.fs.fs_staging =~= w.fs.fs_staging);
        assert(w2.fs.dirty_db_marked == (w.fs.dirty_db_marked || tx.on_commit_dirty_db.len() > 0));
        assert forall|tid2: nat| #![trigger w2.active_txs.dom().contains(tid2)]
            w2.active_txs.dom().contains(tid2) implies
            well_formed_tx(w2, tid2, w2.active_txs[tid2]) by {
            let tx2 = w2.active_txs[tid2];
            if tx2.cur.holds_sync_lock {
                assert(well_formed_tx(w, tid2, tx2));
                assert(w2.fs.fs_final == w.fs.fs_final);
                assert(w2.fs.fs_staging == w.fs.fs_staging);
                assert(w2.fs.next_gen == w.fs.next_gen);
                assert(well_formed_local_vs_committed(w2.committed, w2.fs, tid2, tx2.cur));
                assert forall|j: int| #![trigger tx2.savepoints[j]]
                    0 <= j < tx2.savepoints.len() implies
                    well_formed_local_vs_committed(w2.committed, w2.fs, tid2, tx2.savepoints[j]) by {
                    assert(well_formed_local_vs_committed(w.committed, w.fs, tid2, tx2.savepoints[j]));
                };
            } else {
                lemma_unchanged_unlocked_tx_still_wf(w, w2, tid2);
            }
        };
    }
}

proof fn lemma_stage_part_preserves_inv(w: ProtocolWorld, tx_id: nat, rows: Multiset<u64>, is_appended: bool)
    requires
        well_formed_world(w),
        step_enabled(w, ProtocolStep::StagePart { tx_id, rows, is_appended }),
    ensures
        well_formed_world(step_world(w, ProtocolStep::StagePart { tx_id, rows, is_appended })),
{
    let w2 = step_world(w, ProtocolStep::StagePart { tx_id, rows, is_appended });
    let tx = w.active_txs[tx_id];
    let tx2 = w2.active_txs[tx_id];
    let pid = tx.cur.tx_next_part_id;
    let cur_sub = tx.subxact_ids.last();
    assert(tx2.subxid_depth.dom().contains(cur_sub));
    assert(tx2.subxid_depth[cur_sub] == tx2.savepoints.len() as int);
    assert(wf_tx_abort_staging(tx_id, tx2)) by {
        assert forall|i: int| #![trigger tx2.on_abort_remove_staging[i]]
            0 <= i < tx2.on_abort_remove_staging.len() implies
            tx2.subxid_depth.dom().contains(tx2.on_abort_remove_staging[i].subxid)
            && tx2.on_abort_remove_staging[i].tx_id == tx_id
            && (tx2.cur.staged_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)
                || tx2.cur.published_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id))
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                0 <= j < tx2.subxid_depth[tx2.on_abort_remove_staging[i].subxid] ==>
                !tx2.savepoints[j].staged_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)
                && !tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id))
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                tx2.subxid_depth[tx2.on_abort_remove_staging[i].subxid] <= j < tx2.savepoints.len() ==>
                tx2.savepoints[j].staged_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)
                || tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)) by {
            if i == tx.on_abort_remove_staging.len() {
                assert(forall|j: int| #![trigger tx2.savepoints[j]] 0 <= j < tx2.savepoints.len() ==>
                    !tx.savepoints[j].staged_parts.dom().contains(pid)
                    && !tx.savepoints[j].published_parts.dom().contains(pid));
            }
        };
    };
    lemma_other_txs_preserved(w, w2, tx_id);
}

proof fn lemma_publish_part_preserves_inv(w: ProtocolWorld, tx_id: nat, pid: nat)
    requires
        well_formed_world(w),
        step_enabled(w, ProtocolStep::PublishPartSafely { tx_id, pid }),
    ensures
        well_formed_world(step_world(w, ProtocolStep::PublishPartSafely { tx_id, pid })),
{
    let w2 = step_world(w, ProtocolStep::PublishPartSafely { tx_id, pid });
    let tx = w.active_txs[tx_id];
    let tx2 = w2.active_txs[tx_id];
    let cur_sub = tx.subxact_ids.last();
    assert(tx2.subxid_depth.dom().contains(cur_sub));
    assert(tx2.subxid_depth[cur_sub] == tx2.savepoints.len() as int);
    assert(wf_tx_abort_final(tx2)) by {
        assert forall|i: int| #![trigger tx2.on_abort_remove_final[i]]
            0 <= i < tx2.on_abort_remove_final.len() implies
            tx2.subxid_depth.dom().contains(tx2.on_abort_remove_final[i].subxid)
            && tx2.cur.published_parts.dom().contains(tx2.on_abort_remove_final[i].part_id)
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                0 <= j < tx2.subxid_depth[tx2.on_abort_remove_final[i].subxid] ==>
                !tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_final[i].part_id))
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                tx2.subxid_depth[tx2.on_abort_remove_final[i].subxid] <= j < tx2.savepoints.len() ==>
                tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_final[i].part_id)) by {
            if i == tx.on_abort_remove_final.len() {
                assert(forall|j: int| #![trigger tx2.savepoints[j]] 0 <= j < tx2.savepoints.len() ==>
                    !tx.savepoints[j].published_parts.dom().contains(pid));
            }
        };
    };
    lemma_other_txs_preserved(w, w2, tx_id);
}

proof fn lemma_schedule_retire_preserves_inv(w: ProtocolWorld, step: ProtocolStep)
    requires
        well_formed_world(w),
        step_enabled(w, step),
        step is ScheduleFullRebuildRetire || step is DeleteTable,
    ensures
        well_formed_world(step_world(w, step)),
{
    let w2 = step_world(w, step);
    let (tx_id, retire) = match step {
        ProtocolStep::ScheduleFullRebuildRetire { tx_id, compact_appended } => (
            tx_id,
            if compact_appended {
                w.committed.parts.dom()
            } else {
                w.committed.parts.dom().difference(w.committed.appended_parts)
            },
        ),
        ProtocolStep::DeleteTable { tx_id } => (tx_id, w.committed.parts.dom()),
        _ => (0, Set::empty()),
    };
    let tx = w.active_txs[tx_id];
    let cur_sub = tx.subxact_ids.last();
    lemma_set_to_part_callbacks_props(retire, cur_sub);
    let tx2 = w2.active_txs[tx_id];
    assert(tx2.subxid_depth.dom().contains(cur_sub));
    assert(tx2.subxid_depth[cur_sub] == tx2.savepoints.len() as int);
    assert(wf_tx_commit_remove(tx2)) by {
        assert forall|i: int| #![trigger tx2.on_commit_remove_final[i]]
            0 <= i < tx2.on_commit_remove_final.len() implies
            tx2.subxid_depth.dom().contains(tx2.on_commit_remove_final[i].subxid)
            && tx2.cur.parts_to_retire.contains(tx2.on_commit_remove_final[i].part_id)
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                0 <= j < tx2.subxid_depth[tx2.on_commit_remove_final[i].subxid] ==>
                !tx2.savepoints[j].parts_to_retire.contains(tx2.on_commit_remove_final[i].part_id))
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                tx2.subxid_depth[tx2.on_commit_remove_final[i].subxid] <= j < tx2.savepoints.len() ==>
                tx2.savepoints[j].parts_to_retire.contains(tx2.on_commit_remove_final[i].part_id)) by {
            if i < tx.on_commit_remove_final.len() {
                assert(tx.cur.parts_to_retire.contains(tx.on_commit_remove_final[i].part_id));
                assert(false);
            } else {
                let off = (i - tx.on_commit_remove_final.len()) as int;
                assert(tx2.on_commit_remove_final[i] == set_to_part_callbacks(retire, cur_sub)[off]);
                assert(forall|j: int| #![trigger tx2.savepoints[j]] 0 <= j < tx2.savepoints.len() ==>
                    tx2.savepoints[j].parts_to_retire.is_empty());
            }
        };
    };
    lemma_other_txs_preserved(w, w2, tx_id);
}

proof fn lemma_subxact_start_preserves_inv(w: ProtocolWorld, tx_id: nat)
    requires
        well_formed_world(w),
        step_enabled(w, ProtocolStep::SubXactStart { tx_id }),
    ensures
        well_formed_world(step_world(w, ProtocolStep::SubXactStart { tx_id })),
{
    let w2 = step_world(w, ProtocolStep::SubXactStart { tx_id });
    let tx = w.active_txs[tx_id];
    let tx2 = w2.active_txs[tx_id];
    let new_sub = tx.next_subxid;
    assert(!tx.subxid_depth.dom().contains(new_sub));
    assert(wf_tx_subxact_ids(tx2));
    assert(wf_tx_savepoints(tx2));
    assert(wf_tx_commit_remove(tx2)) by {
        assert forall|i: int| #![trigger tx2.on_commit_remove_final[i]]
            0 <= i < tx2.on_commit_remove_final.len() implies
            tx2.subxid_depth.dom().contains(tx2.on_commit_remove_final[i].subxid)
            && tx2.cur.parts_to_retire.contains(tx2.on_commit_remove_final[i].part_id)
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                0 <= j < tx2.subxid_depth[tx2.on_commit_remove_final[i].subxid] ==>
                !tx2.savepoints[j].parts_to_retire.contains(tx2.on_commit_remove_final[i].part_id))
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                tx2.subxid_depth[tx2.on_commit_remove_final[i].subxid] <= j < tx2.savepoints.len() ==>
                tx2.savepoints[j].parts_to_retire.contains(tx2.on_commit_remove_final[i].part_id)) by {
            let e = tx.on_commit_remove_final[i];
            assert(e.subxid != new_sub);
            assert(tx2.subxid_depth[e.subxid] == tx.subxid_depth[e.subxid]);
        };
    };
    assert(wf_tx_abort_final(tx2)) by {
        assert forall|i: int| #![trigger tx2.on_abort_remove_final[i]]
            0 <= i < tx2.on_abort_remove_final.len() implies
            tx2.subxid_depth.dom().contains(tx2.on_abort_remove_final[i].subxid)
            && tx2.cur.published_parts.dom().contains(tx2.on_abort_remove_final[i].part_id)
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                0 <= j < tx2.subxid_depth[tx2.on_abort_remove_final[i].subxid] ==>
                !tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_final[i].part_id))
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                tx2.subxid_depth[tx2.on_abort_remove_final[i].subxid] <= j < tx2.savepoints.len() ==>
                tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_final[i].part_id)) by {
            let e = tx.on_abort_remove_final[i];
            assert(e.subxid != new_sub);
            assert(tx2.subxid_depth[e.subxid] == tx.subxid_depth[e.subxid]);
        };
    };
    assert(wf_tx_abort_staging(tx_id, tx2)) by {
        assert forall|i: int| #![trigger tx2.on_abort_remove_staging[i]]
            0 <= i < tx2.on_abort_remove_staging.len() implies
            tx2.subxid_depth.dom().contains(tx2.on_abort_remove_staging[i].subxid)
            && tx2.on_abort_remove_staging[i].tx_id == tx_id
            && (tx2.cur.staged_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)
                || tx2.cur.published_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id))
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                0 <= j < tx2.subxid_depth[tx2.on_abort_remove_staging[i].subxid] ==>
                !tx2.savepoints[j].staged_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)
                && !tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id))
            && (forall|j: int| #![trigger tx2.savepoints[j]]
                tx2.subxid_depth[tx2.on_abort_remove_staging[i].subxid] <= j < tx2.savepoints.len() ==>
                tx2.savepoints[j].staged_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)
                || tx2.savepoints[j].published_parts.dom().contains(tx2.on_abort_remove_staging[i].part_id)) by {
            let e = tx.on_abort_remove_staging[i];
            assert(e.subxid != new_sub);
            assert(tx2.subxid_depth[e.subxid] == tx.subxid_depth[e.subxid]);
        };
    };
    assert(wf_tx_dirty_db(tx2));
    assert(well_formed_tx_structure(tx_id, tx2));
    assert(well_formed_tx(w2, tx_id, tx2));
    lemma_other_txs_preserved(w, w2, tx_id);
}

proof fn lemma_abort_tx_preserves_inv(w: ProtocolWorld, tx_id: nat)
    requires
        well_formed_world(w),
        step_enabled(w, ProtocolStep::AbortTx { tx_id }),
    ensures
        well_formed_world(step_world(w, ProtocolStep::AbortTx { tx_id })),
{
    let w2 = step_world(w, ProtocolStep::AbortTx { tx_id });
    let tx = w.active_txs[tx_id];
    let drop_final = part_callback_pids(tx.on_abort_remove_final);
    assert forall|pid: nat| drop_final.contains(pid) implies
        !w.committed.parts.dom().contains(pid) by {
        lemma_part_callback_pids_mem(tx.on_abort_remove_final, pid);
        let i = choose|i: int| 0 <= i < tx.on_abort_remove_final.len()
            && tx.on_abort_remove_final[i].part_id == pid;
        assert(tx.cur.published_parts.dom().contains(pid));
        assert(tx.cur.holds_sync_lock);
        assert(pid >= w.committed.next_part_id);
    };
    if !tx.cur.holds_sync_lock {
        assert(w2.fs.fs_final =~= w.fs.fs_final);
        assert(w2.fs.fs_staging =~= w.fs.fs_staging);
        assert(w2.fs == w.fs);
    }
    lemma_other_txs_preserved(w, w2, tx_id);
}

pub proof fn lemma_step_preserves_inv(w: ProtocolWorld, step: ProtocolStep)
    requires
        well_formed_world(w),
        step_enabled(w, step),
    ensures
        well_formed_world(step_world(w, step)),
{
    let w2 = step_world(w, step);
    match step {
        ProtocolStep::BeginTx { .. } => {
            lemma_other_txs_preserved(w, w2, w.next_tx_id);
            assert(well_formed_world(w2));
        }
        ProtocolStep::DmlPrepareInsert { tx_id, .. } => {
            lemma_other_txs_preserved(w, w2, tx_id);
            assert(well_formed_world(w2));
        }
        ProtocolStep::AcquireSyncLock { tx_id } => {
            lemma_other_txs_preserved(w, w2, tx_id);
            assert(well_formed_world(w2));
        }
        ProtocolStep::DmlApplyInsertTrigger { tx_id } => {
            let tx = w.active_txs[tx_id];
            let tx2 = w2.active_txs[tx_id];
            let cur_sub = tx.subxact_ids.last();
            assert(tx2.subxid_depth.dom().contains(cur_sub));
            assert(wf_tx_dirty_db(tx2));
            lemma_other_txs_preserved(w, w2, tx_id);
            assert(well_formed_world(w2));
        }
        ProtocolStep::DmlMutate { tx_id, .. } => {
            let tx = w.active_txs[tx_id];
            let tx2 = w2.active_txs[tx_id];
            let cur_sub = tx.subxact_ids.last();
            assert(tx2.subxid_depth.dom().contains(cur_sub));
            assert(wf_tx_dirty_db(tx2));
            lemma_other_txs_preserved(w, w2, tx_id);
            assert(well_formed_world(w2));
        }
        ProtocolStep::AppendPrepare { tx_id, .. } => {
            lemma_other_txs_preserved(w, w2, tx_id);
            assert(well_formed_world(w2));
        }
        ProtocolStep::StagePart { tx_id, rows, is_appended } => {
            lemma_stage_part_preserves_inv(w, tx_id, rows, is_appended);
        }
        ProtocolStep::PublishPartSafely { tx_id, pid } => {
            lemma_publish_part_preserves_inv(w, tx_id, pid);
        }
        ProtocolStep::ScheduleFullRebuildRetire { .. } | ProtocolStep::DeleteTable { .. } => {
            lemma_schedule_retire_preserves_inv(w, step);
        }
        ProtocolStep::SubXactStart { tx_id } => {
            lemma_subxact_start_preserves_inv(w, tx_id);
        }
        ProtocolStep::SubXactCommit { tx_id } => {
            lemma_subxact_commit_preserves_tx(w, tx_id);
        }
        ProtocolStep::SubXactAbort { tx_id } => {
            lemma_subxact_abort_preserves_tx(w, tx_id);
        }
        ProtocolStep::CommitTx { tx_id } => {
            lemma_commit_tx_preserves_world(w, tx_id);
        }
        ProtocolStep::AbortTx { tx_id } => {
            lemma_abort_tx_preserves_inv(w, tx_id);
        }
        ProtocolStep::CrashSigkill => {
            assert(well_formed_world(w2));
        }
    }
}

/// Concrete Verus proof witnessing why reading `needs_rebuild` WITHOUT acquiring `FOR UPDATE`
/// on `lamina.sync_state` loses updates under PostgreSQL `READ COMMITTED`:
/// - Initial committed state: `needs_rebuild == true`, `source_heap == {10}`, `parts == {0 -> {10}}`.
/// - `T_rec` (`FullRebuild`) commits, leaving `parts == {1 -> {10}}`, `delta == {}`, `needs_rebuild == false`.
/// - Concurrent `T_ins` (`INSERT 20`) read `observed_needs_rebuild == true` BEFORE `T_rec` committed,
///   so `T_ins` skips `_delta_` insertion and commits `source_heap == {10, 20}` with `delta == {}`.
/// - Result: `!needs_rebuild`, yet `sum_parts(parts) + delta == {10} != {10, 20} == source_heap`.
pub proof fn lemma_unlocked_read_counterexample()
    ensures
        ({
            let r1: Multiset<u64> = Multiset::singleton(10u64);
            let r2: Multiset<u64> = Multiset::singleton(20u64);
            let parts_after_rebuild: Map<nat, Multiset<u64>> = Map::empty().insert(1nat, r1);
            let delta_after_unlocked_insert: Multiset<u64> = Multiset::empty();
            let heap_after_unlocked_insert: Multiset<u64> = r1.add(r2);
            let needs_rebuild_after: bool = false;
            !needs_rebuild_after
                && !(sum_parts(parts_after_rebuild).add(delta_after_unlocked_insert)
                    =~= heap_after_unlocked_insert)
        }),
{
    let r1 = Multiset::singleton(10u64);
    let r2 = Multiset::singleton(20u64);
    let empty_m: Map<nat, Multiset<u64>> = Map::empty();
    let parts = empty_m.insert(1nat, r1);
    assert(!empty_m.dom().contains(1nat));
    lemma_sum_parts_insert(empty_m, 1nat, r1);
    assert(sum_parts(empty_m) =~= Multiset::empty());
    assert(sum_parts(parts) =~= r1);
    let lhs = sum_parts(parts).add(Multiset::empty());
    let rhs = r1.add(r2);
    assert(lhs.count(20u64) == 0);
    assert(rhs.count(20u64) == 1);
}

} // verus!

impl ReconcileOutcome {
    pub fn row_count(self) -> Option<i64> {
        match self {
            Self::UpToDate(n) | Self::Flushed { total: n, .. } | Self::Rebuilt { total: n } => {
                Some(n)
            }
            Self::SkippedLocked => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tx_protocol_initial_and_monotonic_part_ids() {
        let mut st = TxProtocolState::initial();
        let p0 = st.allocate_part_id();
        let p1 = st.allocate_part_id();
        assert_eq!(p0, 0);
        assert_eq!(p1, 1);
        assert_eq!(st.next_part_id, 2);
        assert_eq!(
            ReconcileOutcome::Flushed {
                added: 3,
                total: 10
            }
            .row_count(),
            Some(10)
        );
        assert_eq!(ReconcileOutcome::SkippedLocked.row_count(), None);
    }

    #[test]
    fn decision_helpers_match_expected_semantics() {
        assert_eq!(
            decide_reconcile_action(false, false, 0, 0, true, 16),
            ReconcileAction::NoOp
        );
        assert_eq!(
            decide_reconcile_action(false, false, 5, 3, true, 16),
            ReconcileAction::IncrementalFlush
        );
        assert_eq!(
            decide_reconcile_action(false, false, 5, 16, true, 16),
            ReconcileAction::FullRebuild
        );
        assert_eq!(
            decide_reconcile_action(false, false, 5, 16, false, 16),
            ReconcileAction::IncrementalFlush
        );
        assert_eq!(
            decide_reconcile_action(false, true, 0, 0, true, 16),
            ReconcileAction::FullRebuild
        );
        assert_eq!(
            decide_reconcile_action(true, false, 0, 0, true, 16),
            ReconcileAction::FullRebuild
        );

        assert_eq!(decide_orphan_action(false, false), OrphanAction::Proceed);
        assert_eq!(
            decide_orphan_action(true, false),
            OrphanAction::RemoveOrphanThenProceed
        );
        assert_eq!(
            decide_orphan_action(true, true),
            OrphanAction::RefuseOverwriteLivePart
        );
        assert_eq!(
            decide_publish(true, true),
            OrphanAction::RefuseOverwriteLivePart
        );

        assert_eq!(
            decide_trigger_insert_action(false),
            TriggerInsertAction::BufferDeltaAndIncrement
        );
        assert_eq!(
            decide_trigger_insert_action(true),
            TriggerInsertAction::MarkDirtyOnly
        );

        assert_eq!(next_part_id_floor(-5, -1), 0);
        assert_eq!(next_part_id_floor(2, 5), 5);
        assert_eq!(next_part_id_floor(7, 3), 7);
    }
}
