//! Exercise the actual spill-sort source, not a second copy of its algorithm.
#[path = "../../vendor/datafusion-physical-plan-packed-sort/src/sorts/packed.rs"]
mod packed;
use arrow::{
    array::{Array, Int32Array, Int64Array, UInt32Array},
    compute::{SortColumn, SortOptions, lexsort_to_indices},
};
use datafusion_execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
use std::{collections::BTreeSet, sync::Arc};
fn pairs(a: &Int32Array, b: &Int64Array, indices: &UInt32Array) -> Vec<(Option<i32>, Option<i64>)> {
    indices
        .values()
        .iter()
        .map(|&i| {
            let i = i as usize;
            (
                (!a.is_null(i)).then(|| a.value(i)),
                (!b.is_null(i)).then(|| b.value(i)),
            )
        })
        .collect()
}
fn main() {
    use datafusion_common::config::ExtensionOptions;
    let mut config = packed::PackedSortConfig::new(true);
    let cloned = config.cloned();
    config.set("enabled", "false").unwrap();
    assert!(!config.enabled());
    assert!(
        cloned
            .as_any()
            .downcast_ref::<packed::PackedSortConfig>()
            .unwrap()
            .enabled()
    );
    assert!(!packed::PackedSortConfig::default().enabled());
    assert!(config.set("unknown", "true").is_err());
    assert!(config.set("enabled", "invalid").is_err());
    assert!(!config.enabled());
    let mut cases = 0;
    for n in [0, 1, 64, 10000] {
        for all_null in [false, true] {
            let a = Arc::new(Int32Array::from_iter((0..n).map(|i| {
                if all_null || i % 11 == 0 {
                    None
                } else {
                    Some(match i % 97 {
                        1 => i32::MIN,
                        2 => i32::MAX,
                        _ => i as i32 - 5000,
                    })
                }
            })));
            let b = Arc::new(Int64Array::from_iter((0..n).map(|i| {
                if all_null || i % 17 == 0 {
                    None
                } else {
                    Some(match i % 97 {
                        1 => i64::MIN,
                        2 => i64::MAX,
                        _ => (i as u64).wrapping_mul(0x9e3779b97f4a7c15) as i64,
                    })
                }
            })));
            for ad in [false, true] {
                for an in [false, true] {
                    for bd in [false, true] {
                        for bn in [false, true] {
                            for reversed in [false, true] {
                                let mut cols = vec![
                                    SortColumn {
                                        values: a.clone(),
                                        options: Some(SortOptions {
                                            descending: ad,
                                            nulls_first: an,
                                        }),
                                    },
                                    SortColumn {
                                        values: b.clone(),
                                        options: Some(SortOptions {
                                            descending: bd,
                                            nulls_first: bn,
                                        }),
                                    },
                                ];
                                if reversed {
                                    cols.reverse();
                                }
                                for limit in [None, Some(0), Some(3), Some(20000)] {
                                    for budget in [0, n * 16 + 4096, 1024 * 1024] {
                                        let pool: Arc<dyn MemoryPool> =
                                            Arc::new(GreedyMemoryPool::new(budget));
                                        let reservation =
                                            MemoryConsumer::new("sort-test").register(&pool);
                                        let before = packed::stats();
                                        let expected = lexsort_to_indices(&cols, limit).unwrap();
                                        let actual =
                                            packed::indices(&cols, limit, Some(&reservation), true)
                                                .unwrap();
                                        assert_eq!(
                                            pairs(&a, &b, &actual),
                                            pairs(&a, &b, &expected)
                                        );
                                        assert_eq!(
                                            actual.values().iter().collect::<BTreeSet<_>>().len(),
                                            actual.len(),
                                            "duplicate output indices"
                                        );
                                        let after = packed::stats();
                                        assert_eq!(after.0 - before.0, 1);
                                        assert_eq!(
                                            after.1 - before.1,
                                            u64::from(
                                                budget
                                                    >= n * (size_of::<u128>() + size_of::<u32>())
                                                        + 4096
                                            )
                                        );
                                        assert_eq!(pool.reserved(), 0, "scratch leaked");
                                        let before = packed::stats();
                                        assert_eq!(
                                            packed::indices(
                                                &cols,
                                                limit,
                                                Some(&reservation),
                                                false
                                            )
                                            .unwrap(),
                                            expected
                                        );
                                        assert_eq!(
                                            packed::stats(),
                                            before,
                                            "disabled query attempted packing"
                                        );
                                        assert_eq!(pool.reserved(), 0);
                                        cases += 1;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024 * 1024));
            let reservation = MemoryConsumer::new("unsupported-types").register(&pool);
            let unsupported = vec![
                SortColumn {
                    values: b.clone(),
                    options: None,
                },
                SortColumn {
                    values: b.clone(),
                    options: None,
                },
            ];
            let before = packed::stats();
            assert_eq!(
                packed::indices(&unsupported, None, Some(&reservation), true).unwrap(),
                lexsort_to_indices(&unsupported, None).unwrap()
            );
            assert_eq!(packed::stats(), before);
            assert_eq!(pool.reserved(), 0);
            let cols = vec![
                SortColumn {
                    values: b.clone(),
                    options: None,
                },
                SortColumn {
                    values: a.clone(),
                    options: None,
                },
            ];
            let before = packed::stats();
            let actual = packed::indices(&cols, None, None, true).unwrap();
            let expected = lexsort_to_indices(&cols, None).unwrap();
            assert_eq!(actual, expected);
            assert_eq!(packed::stats(), before);
            let cols = vec![
                SortColumn {
                    values: a.clone(),
                    options: None,
                },
                SortColumn {
                    values: b.clone(),
                    options: None,
                },
            ];
            let before = packed::stats();
            assert_eq!(
                packed::indices(&cols, None, None, true).unwrap(),
                lexsort_to_indices(&cols, None).unwrap()
            );
            assert_eq!(packed::stats(), before);
        }
    }
    println!(
        "{}",
        serde_json::json!({"status":"passed","cases":cases,"covers":["production spill-sort source","default disabled and explicit disabled paths","query configuration clone independence","both Int32/Int64 and Int64/Int32 key orderings","all directions/null orderings","empty and all-null arrays","signed extrema","limits zero/partial/beyond input","forced reservation failure","key-only budget rejected for nonempty inputs","missing reservation and unsupported types","scratch released","unique output indices"]})
    );
}
