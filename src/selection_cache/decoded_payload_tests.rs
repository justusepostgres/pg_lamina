use super::*;
use datafusion::arrow::{
    array::{Array, ArrayRef, Int64Array, StringViewArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use std::sync::Arc;

fn batch() -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "s",
            Arc::new(StringViewArray::from(vec![
                Some("a string longer than inline storage"),
                None,
                Some("short"),
            ])) as ArrayRef,
        ),
        (
            "k",
            Arc::new(Int64Array::from(vec![Some(7), None, Some(9)])) as ArrayRef,
        ),
    ])
    .unwrap()
}
#[test]
fn completed_batches_release_builder_headroom_for_the_next_batch() {
    let b = batch();
    let peak = batch_bound(&b).unwrap();
    let budget = Budget::new(usize::MAX);
    let owner = Owner::new(budget.clone());
    let mut pending = owner.begin(&[1, 4], b.schema(), 2 * b.num_rows()).unwrap();
    let header = budget.used();
    budget.set_limit(header + peak + peak / 2);
    assert!(pending.push(&b));
    let first = budget.used() - header;
    assert!(first <= peak / 2);
    assert!(first >= pending.batches[0].get_array_memory_size());
    // The first batch remains pinned while the second reserves its full peak.
    assert!(pending.push(&b));
    let pin = pending.finish().unwrap();
    owner.clear();
    assert_eq!(pin.batches, vec![b.clone(), b]);
    assert_eq!(budget.used(), header + 2 * first);
    drop(pin);
    assert_eq!(budget.used(), 0);
}

#[test]
fn exact_replay_and_pinned_eviction_accounting() {
    let budget = Budget::new(1024 * 1024);
    let owner = Owner::new(budget.clone());
    let b = batch();
    let mut p = owner.begin(&[1, 4], b.schema(), 3).unwrap();
    assert!(p.push(&b));
    let entry = p.finish().unwrap();
    assert_eq!(entry.batches, vec![b.clone()]);
    let hit = owner.get(&[1, 4], &b.schema()).unwrap();
    assert!(Arc::ptr_eq(&entry, &hit));
    let charged = budget.used();
    assert!(charged > 0);
    owner.clear();
    assert_eq!(budget.used(), charged);
    drop(entry);
    assert_eq!(budget.used(), charged);
    drop(hit);
    assert_eq!(budget.used(), 0);
}
#[test]
fn replacement_owner_projection_and_schema_do_not_alias() {
    let budget = Budget::new(1024 * 1024);
    let old = Owner::new(budget.clone());
    let b = batch();
    let mut p = old.begin(&[1, 4], b.schema(), 3).unwrap();
    assert!(p.push(&b));
    p.finish().unwrap();
    let replacement = Owner::new(budget.clone());
    assert!(replacement.get(&[1, 4], &b.schema()).is_none());
    assert!(old.get(&[4, 1], &b.schema()).is_none());
    let renamed = Arc::new(Schema::new(vec![
        Field::new("other", DataType::Utf8View, true),
        Field::new("k", DataType::Int64, true),
    ]));
    assert!(old.get(&[1, 4], &renamed).is_none());
    drop(old);
    assert_eq!(budget.used(), 0);
}
#[test]
fn cancellation_partial_error_and_owner_drop_publish_nothing() {
    let budget = Budget::new(1024 * 1024);
    let b = batch();
    let owner = Owner::new(budget.clone());
    let mut cancelled = owner.begin(&[0, 1], b.schema(), 3).unwrap();
    assert!(cancelled.push(&b));
    drop(cancelled);
    assert!(owner.get(&[0, 1], &b.schema()).is_none());
    assert_eq!(budget.used(), 0);
    let mut partial = owner.begin(&[0, 1], b.schema(), 4).unwrap();
    assert!(partial.push(&b));
    assert!(partial.finish().is_none());
    assert_eq!(budget.used(), 0);
    let mut error = owner.begin(&[0, 1], b.schema(), 3).unwrap();
    assert!(error.push(&b));
    assert!(!error.push(&b));
    assert!(error.finish().is_none());
    assert_eq!(budget.used(), 0);
    let mut gone = owner.begin(&[0, 1], b.schema(), 3).unwrap();
    assert!(gone.push(&b));
    drop(owner);
    assert!(gone.finish().is_none());
    assert_eq!(budget.used(), 0);
}
#[test]
fn limits_and_failed_growth_preserve_unrelated_pins() {
    let b = batch();
    let tiny = Owner::new(Budget::new(1));
    assert!(tiny.begin(&[0, 1], b.schema(), 3).is_none());
    let budget = Budget::new(32768);
    let a = Owner::new(budget.clone());
    let mut p = a.begin(&[0, 1], b.schema(), 3).unwrap();
    assert!(p.push(&b));
    let pin = p.finish().unwrap();
    a.clear();
    let before = budget.used();
    let other = Owner::new(budget.clone());
    assert!(other.begin(&[0, 1], b.schema(), 8193).is_none());
    let huge = RecordBatch::try_from_iter([(
        "s",
        Arc::new(StringViewArray::from(vec!["x".repeat(40000)])) as ArrayRef,
    )])
    .unwrap();
    let mut p = other.begin(&[0], huge.schema(), 1).unwrap();
    assert!(!p.push(&huge));
    drop(p);
    assert_eq!(budget.used(), before);
    assert_eq!(pin.batches, vec![b]);
    drop(pin);
    assert_eq!(budget.used(), 0);
}
#[test]
fn compact_views_do_not_retain_large_input_buffers() {
    let strings = (0..10000)
        .map(|i| format!("{i:08}{}", "x".repeat(100)))
        .collect::<Vec<_>>();
    let original = StringViewArray::from_iter_values(strings.iter());
    let sliced = original.slice(2, 3);
    assert!(sliced.get_array_memory_size() > 1_000_000);
    let b = RecordBatch::try_from_iter([("s", Arc::new(sliced) as ArrayRef)]).unwrap();
    let budget = Budget::new(65536);
    let owner = Owner::new(budget.clone());
    let mut p = owner.begin(&[0], b.schema(), 3).unwrap();
    assert!(p.push(&b));
    let entry = p.finish().unwrap();
    assert_eq!(entry.batches, vec![b]);
    assert!(entry.batches[0].column(0).get_array_memory_size() < 4096);
    assert!(budget.used() < 65536);
}
#[test]
fn simultaneous_captures_publish_one_complete_entry() {
    let b = batch();
    let budget = Budget::new(1024 * 1024);
    let owner = Owner::new(budget.clone());
    let mut a = owner.begin(&[0, 1], b.schema(), 3).unwrap();
    let mut c = owner.begin(&[0, 1], b.schema(), 3).unwrap();
    assert!(a.push(&b));
    assert!(c.push(&b));
    let first = a.finish().unwrap();
    let before = budget.used();
    let second = c.finish().unwrap();
    assert!(Arc::ptr_eq(&first, &second));
    assert!(budget.used() < before);
    drop(first);
    drop(second);
    owner.clear();
    assert_eq!(budget.used(), 0);
}

#[test]
fn full_owner_rejects_new_projection_without_evicting_active_entries() {
    let b = batch();
    let budget = Budget::new(1024 * 1024);
    let owner = Owner::new(budget.clone());
    // Start a ninth capture before the first eight publish, exercising both
    // admission and publication limits when captures overlap.
    let mut late = owner.begin(&[99, 100], b.schema(), 3).unwrap();
    assert!(late.push(&b));
    for i in 0..8 {
        let mut pending = owner.begin(&[i, i + 1], b.schema(), 3).unwrap();
        assert!(pending.push(&b));
        pending.finish().unwrap();
    }
    let before = budget.used();
    assert!(late.finish().is_none());
    assert!(budget.used() < before);
    assert!(owner.begin(&[99, 100], b.schema(), 3).is_none());
    for i in 0..8 {
        assert_eq!(
            owner.get(&[i, i + 1], &b.schema()).unwrap().batches,
            vec![b.clone()]
        );
    }
    drop(owner);
    assert_eq!(budget.used(), 0);
}

#[test]
fn dense_smallints_remain_bounded_and_preserve_nulls() {
    let values = Int16Array::from_iter((0..10000).map(|i| match i % 3 {
        0 => None,
        1 => Some(i16::MIN),
        _ => Some(i16::MAX),
    }));
    let batch = RecordBatch::try_from_iter([("s", Arc::new(values) as ArrayRef)]).unwrap();
    let budget = Budget::new(65536);
    let owner = Owner::new(budget.clone());
    let mut pending = owner.begin(&[2], batch.schema(), batch.num_rows()).unwrap();
    assert!(pending.push(&batch));
    let entry = pending.finish().unwrap();
    assert_eq!(entry.batches[0], batch);
    assert!(budget.used() <= 65536);
    assert!(owner.begin(&[5], batch.schema(), 1_000_000).is_none());
    assert!(owner.begin(&[5], batch.schema(), usize::MAX).is_none());
}
