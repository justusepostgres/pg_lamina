//! Executable state-machine simulation tests for `lamina_core::tx_protocol` (R4.3).

use std::collections::{BTreeMap, BTreeSet};

use lamina_core::tx_protocol::{
    decide_orphan_action, decide_publish, decide_reconcile_action, decide_trigger_insert_action,
    next_part_id_floor, OrphanAction, ReconcileAction, TriggerInsertAction, TxProtocolState,
};

#[derive(Debug, Clone, Default)]
struct SimCommittedDb {
    table_exists: bool,
    source_heap: Vec<u64>,
    appended_rows: Vec<u64>,
    delta: Vec<u64>,
    parts: BTreeMap<u64, Vec<u64>>,
    retired_parts: BTreeSet<u64>,
    pending_inserts: i64,
    needs_rebuild: bool,
    next_part_id: i64,
}

#[derive(Debug, Clone, Default)]
struct SimFs {
    fs_staging: BTreeMap<(u64, u64), Vec<u64>>,
    fs_final: BTreeMap<u64, Vec<u64>>,
    dirty_db_marked: bool,
}

#[derive(Debug, Clone)]
struct SimWorld {
    db: SimCommittedDb,
    fs: SimFs,
    sync_lock_holder: Option<u64>,
}

impl SimWorld {
    fn new() -> Self {
        Self {
            db: SimCommittedDb {
                table_exists: true,
                ..Default::default()
            },
            fs: SimFs::default(),
            sync_lock_holder: None,
        }
    }

    fn sorted_multiset(mut rows: Vec<u64>) -> Vec<u64> {
        rows.sort_unstable();
        rows
    }

    fn assert_invariants(&self) {
        for (&pid, rows) in &self.db.parts {
            assert!((pid as i64) < self.db.next_part_id);
            assert!(!self.db.retired_parts.contains(&pid));
            assert_eq!(
                self.fs.fs_final.get(&pid),
                Some(rows),
                "committed part {pid} missing or corrupted on disk"
            );
        }
        for &rpid in &self.db.retired_parts {
            assert!((rpid as i64) < self.db.next_part_id);
        }
        if self.db.table_exists {
            assert_eq!(self.db.delta.len() as i64, self.db.pending_inserts);
            if !self.db.needs_rebuild {
                let mut materialized = Vec::new();
                for rows in self.db.parts.values() {
                    materialized.extend_from_slice(rows);
                }
                materialized.extend_from_slice(&self.db.delta);

                let mut logical = self.db.source_heap.clone();
                logical.extend_from_slice(&self.db.appended_rows);

                assert_eq!(
                    Self::sorted_multiset(materialized),
                    Self::sorted_multiset(logical),
                    "materialized parts + delta diverged from source_heap + appended_rows"
                );
            }
        }
    }
}

#[test]
fn sim_locked_concurrent_full_rebuild_and_insert_no_lost_update() {
    let mut w = SimWorld::new();
    // Seed initial committed state: part 0 = [10], source_heap = [10, 20], needs_rebuild = true (from UPDATE)
    w.db.source_heap = vec![10, 20];
    w.db.parts.insert(0, vec![10]);
    w.fs.fs_final.insert(0, vec![10]);
    w.db.next_part_id = 1;
    w.db.needs_rebuild = true;
    w.assert_invariants();

    // T_rec (tx 1) acquires sync_state lock for FullRebuild and snapshots source_heap = [10, 20]
    assert!(w.sync_lock_holder.is_none());
    w.sync_lock_holder = Some(1);
    let action =
        decide_reconcile_action(false, w.db.needs_rebuild, w.db.pending_inserts, 1, true, 16);
    assert_eq!(action, ReconcileAction::FullRebuild);
    let rec_snap_heap = w.db.source_heap.clone();
    let rec_pid = w.db.next_part_id as u64; // 1

    // Concurrently, T_ins (tx 2) inserts row 30 into source_heap BEFORE reaching handle_ingest_trigger
    let t_ins_new_row = 30u64;

    // T_ins blocks on SELECT needs_rebuild FROM lamina.sync_state FOR UPDATE while tx 1 holds lock!
    // tx 1 stages and safely publishes part 1, then commits.
    w.fs.fs_staging.insert((1, rec_pid), rec_snap_heap.clone());
    assert_eq!(
        decide_publish(
            w.fs.fs_final.contains_key(&rec_pid),
            w.db.parts.contains_key(&rec_pid)
        ),
        OrphanAction::Proceed
    );
    let staged = w.fs.fs_staging.remove(&(1, rec_pid)).unwrap();
    w.fs.fs_final.insert(rec_pid, staged);

    // tx 1 commits FullRebuild: retires part 0, installs part 1, clears needs_rebuild
    w.db.retired_parts.insert(0);
    w.db.parts.clear();
    w.db.parts.insert(1, rec_snap_heap);
    w.db.delta.clear();
    w.db.pending_inserts = 0;
    w.db.needs_rebuild = false;
    w.db.next_part_id = 2;
    w.fs.fs_final.remove(&0);
    w.sync_lock_holder = None;
    w.assert_invariants();

    // Now T_ins (tx 2) acquires sync_state FOR UPDATE and reads fresh post-lock needs_rebuild = false!
    w.sync_lock_holder = Some(2);
    let post_lock_needs_rebuild = w.db.needs_rebuild;
    assert_eq!(
        decide_trigger_insert_action(post_lock_needs_rebuild),
        TriggerInsertAction::BufferDeltaAndIncrement
    );

    // T_ins buffers 30 into _delta_, increments pending_inserts, and commits
    w.db.source_heap.push(t_ins_new_row);
    w.db.delta.push(t_ins_new_row);
    w.db.pending_inserts += 1;
    w.fs.dirty_db_marked = true;
    w.sync_lock_holder = None;
    w.assert_invariants();
}

#[test]
fn sim_unlocked_read_counterexample_loses_update() {
    let mut w = SimWorld::new();
    w.db.source_heap = vec![10, 20];
    w.db.parts.insert(0, vec![10]);
    w.fs.fs_final.insert(0, vec![10]);
    w.db.next_part_id = 1;
    w.db.needs_rebuild = true;

    // Buggy unlocked read: T_ins reads needs_rebuild = true BEFORE T_rec commits
    let stale_needs_rebuild = w.db.needs_rebuild;
    assert_eq!(
        decide_trigger_insert_action(stale_needs_rebuild),
        TriggerInsertAction::MarkDirtyOnly
    );

    // T_rec rebuilds [10, 20] into part 1 and commits needs_rebuild = false
    w.db.retired_parts.insert(0);
    w.db.parts.clear();
    w.db.parts.insert(1, vec![10, 20]);
    w.fs.fs_final.remove(&0);
    w.fs.fs_final.insert(1, vec![10, 20]);
    w.db.needs_rebuild = false;
    w.db.next_part_id = 2;

    // T_ins wakes up after T_rec commits and skips _delta_ based on stale_needs_rebuild == true
    w.db.source_heap.push(30);
    // Invariant is VIOLATED: !needs_rebuild yet 30 is lost!
    assert!(!w.db.needs_rebuild);
    assert_ne!(
        SimWorld::sorted_multiset(w.db.parts[&1].clone()),
        SimWorld::sorted_multiset(w.db.source_heap.clone())
    );
}

#[test]
fn sim_abort_and_savepoint_rollback_preserve_committed_parts() {
    let mut w = SimWorld::new();
    w.db.source_heap = vec![1, 2];
    w.db.parts.insert(0, vec![1, 2]);
    w.fs.fs_final.insert(0, vec![1, 2]);
    w.db.next_part_id = 1;
    w.assert_invariants();

    // Begin tx 1, enter savepoint (subxid 2):
    // 1) DeleteTable schedules part 0 in on_commit_remove tagged with subxid 2
    // 2) Stage + publish part 1 tagged with subxid 2 in on_abort_remove
    let mut on_commit_remove: Vec<(u32, u64)> = Vec::new();
    let mut on_abort_remove_final: Vec<(u32, u64)> = Vec::new();
    let mut on_abort_remove_staging: Vec<(u32, (u64, u64))> = Vec::new();

    on_commit_remove.push((2, 0));
    w.fs.fs_staging.insert((1, 1), vec![99]);
    on_abort_remove_staging.push((2, (1, 1)));
    let staged = w.fs.fs_staging.remove(&(1, 1)).unwrap();
    w.fs.fs_final.insert(1, staged);
    on_abort_remove_final.push((2, 1));

    // ROLLBACK TO SAVEPOINT (subxid 2 aborts):
    // Drop subxid 2 from on_commit_remove; drain & remove subxid 2 from on_abort_remove
    on_commit_remove.retain(|&(s, _)| s != 2);
    for (s, pid) in on_abort_remove_final.drain(..) {
        if s == 2 {
            assert!(!w.db.parts.contains_key(&pid));
            w.fs.fs_final.remove(&pid);
        }
    }
    for (s, key) in on_abort_remove_staging.drain(..) {
        if s == 2 {
            w.fs.fs_staging.remove(&key);
        }
    }

    // Outer transaction commits: live committed part 0 MUST still exist on disk!
    for (_, pid) in on_commit_remove.drain(..) {
        w.fs.fs_final.remove(&pid);
    }
    assert!(w.fs.fs_final.contains_key(&0));
    assert!(!w.fs.fs_final.contains_key(&1));
    w.assert_invariants();

    // Full transaction abort after staging + publishing part 1 also cleans up cleanly
    w.fs.fs_staging.insert((2, 1), vec![42]);
    let s2 = w.fs.fs_staging.remove(&(2, 1)).unwrap();
    w.fs.fs_final.insert(1, s2);
    // Abort removes part 1, preserves part 0
    w.fs.fs_final.remove(&1);
    w.assert_invariants();
}

#[test]
fn sim_sigkill_crash_orphan_recovery_and_live_part_protection() {
    let mut w = SimWorld::new();
    w.db.source_heap = vec![100];
    w.db.parts.insert(0, vec![100]);
    w.fs.fs_final.insert(0, vec![100]);
    w.db.next_part_id = 1;
    w.assert_invariants();

    // Tx 1 starts Append, stages and publishes part 1 on disk, then SIGKILL hits before COMMIT
    w.sync_lock_holder = Some(1);
    w.fs.fs_staging.insert((1, 1), vec![200]);
    let staged = w.fs.fs_staging.remove(&(1, 1)).unwrap();
    w.fs.fs_final.insert(1, staged);

    // CrashSigkill: active tx & lock vanish, db rolls back (parts = {0}, next_part_id = 1),
    // yet fs_final[1] remains on disk as an unreferenced orphan directory!
    w.sync_lock_holder = None;
    assert!(w.fs.fs_final.contains_key(&1));
    assert!(!w.db.parts.contains_key(&1));
    w.assert_invariants();

    // Tx 2 starts Append, allocates rolled-back part_id = 1, stages fresh [300], and publishes safely:
    w.sync_lock_holder = Some(2);
    let pid = next_part_id_floor(w.db.next_part_id, 1) as u64;
    assert_eq!(pid, 1);
    w.fs.fs_staging.insert((2, pid), vec![300]);

    // Check live part 0 is ALWAYS protected
    assert_eq!(
        decide_orphan_action(w.fs.fs_final.contains_key(&0), w.db.parts.contains_key(&0)),
        OrphanAction::RefuseOverwriteLivePart
    );

    // Check orphan part 1 is cleared and replaced safely
    assert_eq!(
        decide_orphan_action(
            w.fs.fs_final.contains_key(&pid),
            w.db.parts.contains_key(&pid)
        ),
        OrphanAction::RemoveOrphanThenProceed
    );
    w.fs.fs_final.remove(&pid);
    let fresh = w.fs.fs_staging.remove(&(2, pid)).unwrap();
    w.fs.fs_final.insert(pid, fresh);

    // Tx 2 commits
    w.db.appended_rows.push(300);
    w.db.parts.insert(1, vec![300]);
    w.db.next_part_id = 2;
    w.sync_lock_holder = None;
    w.assert_invariants();
}

#[test]
fn sim_monotonic_part_id_uniqueness_and_compaction_threshold() {
    let mut proto = TxProtocolState::initial();
    assert_eq!(proto.next_part_id, 0);

    let mut seen_ids = BTreeSet::new();
    for expected in 0..16u64 {
        let id = proto.allocate_part_id();
        assert_eq!(id, expected);
        assert!(seen_ids.insert(id));
    }
    assert_eq!(proto.next_part_id, 16);
    assert_eq!(
        decide_reconcile_action(false, false, 1, 16, true, 16),
        ReconcileAction::FullRebuild
    );
    assert_eq!(
        next_part_id_floor(0, 16),
        16,
        "floor must advance past max committed part_id + 1"
    );
}

#[test]
fn sim_full_rebuild_preserves_and_compacts_appended_parts() {
    let mut w = SimWorld::new();
    let mut is_appended: BTreeSet<u64> = BTreeSet::new();

    // Initial convert_table: part 0 (source_heap = [1, 2])
    w.db.source_heap = vec![1, 2];
    w.db.parts.insert(0, vec![1, 2]);
    w.fs.fs_final.insert(0, vec![1, 2]);
    w.db.next_part_id = 1;
    w.assert_invariants();

    // Append two batches (part 1 = [100], part 2 = [200, 300]) marked is_appended
    w.db.appended_rows.extend_from_slice(&[100, 200, 300]);
    w.db.parts.insert(1, vec![100]);
    w.fs.fs_final.insert(1, vec![100]);
    is_appended.insert(1);
    w.db.parts.insert(2, vec![200, 300]);
    w.fs.fs_final.insert(2, vec![200, 300]);
    is_appended.insert(2);
    w.db.next_part_id = 3;
    w.assert_invariants();

    // DELETE from source_heap + needs_rebuild FullRebuild (preserving appended parts 1 & 2)
    w.db.source_heap = vec![2];
    w.db.needs_rebuild = true;
    assert_eq!(
        decide_reconcile_action(false, w.db.needs_rebuild, 0, 3, true, 16),
        ReconcileAction::FullRebuild
    );
    w.db.retired_parts.insert(0);
    w.db.parts.remove(&0);
    w.fs.fs_final.remove(&0);
    w.db.parts.insert(3, vec![2]);
    w.fs.fs_final.insert(3, vec![2]);
    w.db.needs_rebuild = false;
    w.db.next_part_id = 4;
    w.assert_invariants();

    // compact_table (force_rebuild = true): rebuild source part 3 -> 4 (is_appended=false)
    // AND compact appended parts 1, 2 -> 5 (is_appended=true)
    assert_eq!(
        decide_reconcile_action(true, false, 0, 3, true, 16),
        ReconcileAction::FullRebuild
    );
    for old_pid in [1u64, 2, 3] {
        w.db.retired_parts.insert(old_pid);
        w.db.parts.remove(&old_pid);
        w.fs.fs_final.remove(&old_pid);
        is_appended.remove(&old_pid);
    }
    w.db.parts.insert(4, vec![2]);
    w.fs.fs_final.insert(4, vec![2]);
    w.db.parts.insert(5, vec![100, 200, 300]);
    w.fs.fs_final.insert(5, vec![100, 200, 300]);
    is_appended.insert(5);
    w.db.next_part_id = 6;
    w.assert_invariants();

    // Subsequent DELETE on source_heap -> FullRebuild retires only non-appended part 4, keeps part 5!
    w.db.source_heap.clear();
    w.db.needs_rebuild = true;
    w.db.retired_parts.insert(4);
    w.db.parts.remove(&4);
    w.fs.fs_final.remove(&4);
    w.db.needs_rebuild = false;
    w.assert_invariants();
    assert!(is_appended.contains(&5));
    assert_eq!(w.db.parts.len(), 1);
    assert_eq!(w.db.parts[&5], vec![100, 200, 300]);
}
