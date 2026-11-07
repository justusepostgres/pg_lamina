#[path = "../experiments/datafusion55/src/heavy_hitter_candidates.rs"]
mod candidates;
use candidates::Candidates;
use std::collections::BTreeMap;

type Key = Option<u8>;
fn fingerprint(key: Key, collision_mode: u8) -> u64 {
    let key = key.map_or(0, |v| u64::from(v) + 1);
    match collision_mode {
        0 => key,
        1 => key % 2,
        _ => 0,
    }
}
fn ordered(counts: BTreeMap<Key, u64>) -> Vec<(Key, u64)> {
    let mut result: Vec<_> = counts.into_iter().collect();
    result.sort_by(|(ka, ca), (kb, cb)| cb.cmp(ca).then(ka.cmp(kb)));
    result
}
fn verify(input: &[Key], capacity: usize, collision_mode: u8) {
    let mut state = Candidates::new(capacity).unwrap();
    let mut full = BTreeMap::new();
    let mut representatives = BTreeMap::new();
    for &key in input {
        let fp = fingerprint(key, collision_mode);
        if state.observe(fp).unwrap() {
            let rep = representatives.entry(fp).or_insert((key, false));
            rep.1 |= rep.0 != key;
        }
        *full.entry(key).or_insert(0) += 1;
        assert!(state.len() <= capacity);
    }
    assert_eq!(state.rows(), input.len() as u64);
    assert!(state.exclusion_bound() <= input.len() as u64 / (capacity as u64 + 1));
    for (&key, &count) in &full {
        if !state.contains(fingerprint(key, collision_mode)) {
            assert!(count <= state.exclusion_bound());
        }
    }
    // Independent second pass counts original keys, including null separately.
    let mut admitted = BTreeMap::new();
    for &key in input {
        if state.contains(fingerprint(key, collision_mode)) {
            *admitted.entry(key).or_insert(0) += 1;
        }
    }
    let mut full_fingerprints = BTreeMap::new();
    for (&key, &count) in &full {
        *full_fingerprints
            .entry(fingerprint(key, collision_mode))
            .or_insert(0) += count;
    }
    let mut single_pass_exact = BTreeMap::new();
    let mut uncertain_bound = state.exclusion_bound();
    for (fp, remaining, initial) in state.estimates() {
        let actual = full_fingerprints[&fp];
        let upper = remaining + state.exclusion_bound();
        assert!(remaining <= actual && actual <= upper);
        if initial {
            assert_eq!(actual, upper);
        }
        if initial && !representatives[&fp].1 {
            single_pass_exact.insert(representatives[&fp].0, upper);
        } else {
            uncertain_bound = uncertain_bound.max(upper);
        }
    }
    let single_pass_exact = ordered(single_pass_exact);
    let full = ordered(full);
    let admitted = ordered(admitted);
    for k in 1..=4 {
        if single_pass_exact
            .get(k - 1)
            .is_some_and(|(_, count)| *count > uncertain_bound)
        {
            assert_eq!(
                &single_pass_exact[..k],
                &full[..k],
                "single-pass certificate wrong"
            );
        }
        if let Some((_, count)) = admitted.get(k - 1) {
            if state.certifies_kth_count(*count) {
                assert_eq!(&admitted[..k], &full[..k], "certified wrong top-K");
            }
        }
    }
}

#[test]
fn exhaustive_null_ties_order_and_adversarial_collisions() {
    // Every sequence of up to seven keys, including null, with three distinct
    // collision patterns and four capacities. Compare with exact aggregation.
    for length in 0..=7 {
        for mut bits in 0..4_usize.pow(length) {
            let mut input = Vec::new();
            for _ in 0..length {
                let key = (bits % 4) as u8;
                input.push(if key == 0 { None } else { Some(key) });
                bits /= 4;
            }
            for capacity in 1..=4 {
                for mode in 0..3 {
                    verify(&input, capacity, mode);
                }
            }
        }
    }
}

#[test]
fn equality_does_not_certify_and_dominant_groups_do() {
    let mut state = Candidates::new(2).unwrap();
    for key in [1, 2, 3, 4] {
        state.observe(key).unwrap();
    }
    assert_eq!(state.exclusion_bound(), 1);
    assert!(!state.certifies_kth_count(1));
    for _ in 0..10 {
        state.observe(9).unwrap();
    }
    assert!(state.contains(9));
    assert!(state.certifies_kth_count(10));
}

#[test]
fn invalid_capacity_is_rejected_before_allocation() {
    assert!(Candidates::new(0).is_err());
    assert!(Candidates::new(candidates::MAX_CAPACITY + 1).is_err());
    assert!(Candidates::<std::hash::RandomState>::allocation_bound(usize::MAX).is_none());
}

#[test]
fn partition_union_and_summed_bounds_certify_global_topk() {
    use std::collections::BTreeSet;
    for length in 0..=7 {
        for mut bits in 0..4_usize.pow(length) {
            let mut input = Vec::new();
            for _ in 0..length {
                let key = (bits % 4) as u8;
                input.push(if key == 0 { None } else { Some(key) });
                bits /= 4;
            }
            for parts in [2, 3] {
                for capacity in [1, 2] {
                    for collision_mode in 0..3 {
                        let mut local: Vec<_> = (0..parts)
                            .map(|_| Candidates::new(capacity).unwrap())
                            .collect();
                        let mut full = BTreeMap::new();
                        for (i, &key) in input.iter().enumerate() {
                            local[i % parts]
                                .observe(fingerprint(key, collision_mode))
                                .unwrap();
                            *full.entry(key).or_insert(0) += 1;
                        }
                        let bound: u64 = local.iter().map(Candidates::exclusion_bound).sum();
                        let union: BTreeSet<_> = local
                            .iter()
                            .flat_map(|s| s.estimates().map(|(fp, _, _)| fp))
                            .collect();
                        let mut admitted = BTreeMap::new();
                        for &key in &input {
                            if union.contains(&fingerprint(key, collision_mode)) {
                                *admitted.entry(key).or_insert(0) += 1;
                            }
                        }
                        for (&key, &count) in &full {
                            if !union.contains(&fingerprint(key, collision_mode)) {
                                assert!(count <= bound);
                            }
                        }
                        let full = ordered(full);
                        let admitted = ordered(admitted);
                        for k in 1..=4 {
                            if admitted.get(k - 1).is_some_and(|(_, n)| *n > bound) {
                                assert_eq!(&admitted[..k], &full[..k]);
                            }
                        }
                    }
                }
            }
        }
    }
}
