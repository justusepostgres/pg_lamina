//! Decoded sparse selections, scoped to the same visible catalog as row masks.
use super::{
    cache::Key,
    decoded_payload::{Budget, Owner},
};
use datafusion::{
    common::ScalarValue,
    datasource::physical_plan::ParquetSource,
    physical_expr::expressions::{Column, Literal},
    physical_plan::ExecutionPlan,
};
use datafusion_datasource::{
    file::FileSource, file_scan_config::FileScanConfig, source::DataSourceExec,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

pub const LIMIT: usize = 64 * 1024 * 1024;
thread_local! {static BUDGET:Arc<Budget>=Budget::new(LIMIT);}
#[derive(Debug)]
pub struct Registry {
    entries: Mutex<BTreeMap<Key, Arc<Owner>>>,
    budget: Arc<Budget>,
}
impl Registry {
    pub fn new() -> Arc<Self> {
        BUDGET.with(|b| {
            Arc::new(Self {
                entries: Mutex::new(BTreeMap::new()),
                budget: b.clone(),
            })
        })
    }
    // The PostgreSQL backend sets the shared ledger limit before starting its query runtime.
    pub fn set_limit(&self, bytes: usize) {
        self.budget.set_limit(bytes);
        if self.budget.used() > bytes {
            self.clear();
        }
    }
    pub fn clear(&self) {
        if let Ok(mut e) = self.entries.lock() {
            e.clear();
        }
    }
    /// Make room for the incoming sparse scan when a previous predicate has
    /// filled the cache. Other branches of the same plan can still pin owners.
    pub fn prepare_predicate(&self, predicate: &[u8]) {
        let limit = self.budget.limit();
        if self.budget.used() < limit - limit / 20 {
            return;
        }
        if let Ok(mut entries) = self.entries.lock() {
            entries.retain(|key, entry| key.predicate == predicate || Arc::strong_count(entry) > 1);
        }
    }
    pub fn usage(&self) -> serde_json::Value {
        serde_json::json!({"owners":self.entries.lock().map_or(0,|e|e.len()),
            "accounted_bytes":self.budget.used(),"limit_bytes":self.budget.limit()})
    }
    pub fn owner(&self, key: &Key) -> Option<Arc<Owner>> {
        let mut entries = self.entries.lock().ok()?;
        if let Some(e) = entries.get(key) {
            return Some(e.clone());
        }
        // Charge the key, map node and owner before allocating any of them.
        // Sparse filters over many files can fit even with thousands of owners.
        let bytes = key
            .file_identity
            .len()
            .checked_add(key.predicate.len())?
            .checked_add(1024)?;
        let charge = self.budget.reserve(bytes)?;
        let owner = Owner::with_charge(charge);
        entries.insert(key.clone(), owner.clone());
        Some(owner)
    }
}

/// Called on the row-selection reuse scan, after its static predicate has
/// been removed. Only literal TRUE is accepted; dynamic filters remain in
/// this position and must not read or populate the decoded cache.
pub fn projection(scan: &DataSourceExec) -> Option<Vec<usize>> {
    let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
    if config.limit.is_some() || scan.properties().output_ordering().is_some() {
        return None;
    }
    let source = config.file_source.downcast_ref::<ParquetSource>()?;
    let predicate = source.filter()?;
    let literal = predicate.downcast_ref::<Literal>()?;
    if literal.value() != &ScalarValue::Boolean(Some(true)) {
        return None;
    }
    config
        .file_source
        .projection()?
        .expr_iter()
        .map(|e| e.downcast_ref::<Column>().map(|c| c.index()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::{
        arrow::datatypes::{DataType, Field, Schema},
        execution::object_store::ObjectStoreUrl,
        logical_expr::Operator,
        physical_expr::{
            expressions::{BinaryExpr, DynamicFilterPhysicalExpr},
            projection::{ProjectionExpr, ProjectionExprs},
            PhysicalExpr,
        },
    };
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
    fn source(predicate: Option<Arc<dyn PhysicalExpr>>) -> ParquetSource {
        let source = ParquetSource::new(Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("s", DataType::Utf8View, true),
        ])));
        predicate.map_or_else(|| source.clone(), |p| source.with_predicate(p))
    }
    fn scan(source: Arc<dyn FileSource>, limit: Option<usize>) -> Arc<DataSourceExec> {
        DataSourceExec::from_data_source(
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
                .with_limit(limit)
                .build(),
        )
    }
    fn yes() -> Arc<dyn PhysicalExpr> {
        Arc::new(Literal::new(ScalarValue::Boolean(Some(true))))
    }
    #[test]
    fn dynamic_absent_false_and_limited_predicates_are_rejected() {
        assert_eq!(
            projection(&scan(Arc::new(source(Some(yes()))), None)),
            Some(vec![0, 1])
        );
        assert!(projection(&scan(Arc::new(source(Some(yes()))), Some(1))).is_none());
        for predicate in [
            None,
            Some(Arc::new(Literal::new(ScalarValue::Boolean(Some(false)))) as Arc<dyn PhysicalExpr>),
            Some(Arc::new(Literal::new(ScalarValue::Boolean(None)))),
            Some(Arc::new(DynamicFilterPhysicalExpr::new(vec![], yes()))),
        ] {
            assert!(projection(&scan(Arc::new(source(predicate)), None)).is_none());
        }
    }
    #[test]
    fn only_direct_projection_indices_are_admitted() {
        let original = source(Some(yes()));
        let columns = ProjectionExprs::new([
            ProjectionExpr::new(Arc::new(Column::new("s", 1)), "renamed"),
            ProjectionExpr::new(Arc::new(Column::new("k", 0)), "k"),
        ]);
        let projected = original.try_pushdown_projection(&columns).unwrap().unwrap();
        assert_eq!(projection(&scan(projected, None)), Some(vec![1, 0]));
        let computed = ProjectionExprs::new([ProjectionExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("k", 0)),
                Operator::Plus,
                Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
            )),
            "sum",
        )]);
        let projected = original
            .try_pushdown_projection(&computed)
            .unwrap()
            .unwrap();
        assert!(projection(&scan(projected, None)).is_none());
    }
    #[test]
    fn registries_isolate_catalogs_and_share_retained_payload_budget() {
        let a = Registry::new();
        let b = Registry::new();
        let key = Key {
            file_identity: "immutable-file".into(),
            predicate: vec![1, 2, 3],
        };
        let old = a.owner(&key).unwrap();
        let again = a.owner(&key).unwrap();
        assert!(Arc::ptr_eq(&old, &again));
        let replacement = b.owner(&key).unwrap();
        assert!(!Arc::ptr_eq(&old, &replacement));
        assert!(Arc::ptr_eq(&a.budget, &b.budget));
        a.clear();
        assert!(a.entries.lock().unwrap().is_empty());
        assert_eq!(b.entries.lock().unwrap().len(), 1);
    }

    #[test]
    fn sparse_file_owners_follow_byte_budget_and_retained_pins() {
        let registry = Registry::new();
        let key = |n: u32| Key {
            file_identity: format!("{n:08}"),
            predicate: vec![1],
        };
        let charge = 1024 + 8 + 1;
        registry.set_limit(4100 * charge);
        for n in 0..4100 {
            assert!(registry.owner(&key(n)).is_some());
        }
        assert!(registry.owner(&key(4100)).is_none());
        let pinned = registry.owner(&key(0)).unwrap();
        registry.clear();
        assert_eq!(registry.budget.used(), charge);
        drop(pinned);
        assert_eq!(registry.budget.used(), 0);
        registry.set_limit(LIMIT);
    }

    #[test]
    fn pressure_evicts_only_inactive_other_predicates() {
        let registry = Registry::new();
        let key = |predicate| Key {
            file_identity: "file".into(),
            predicate: vec![predicate],
        };
        let pinned = registry.owner(&key(1)).unwrap();
        drop(registry.owner(&key(2)).unwrap());
        drop(registry.owner(&key(3)).unwrap());
        registry.prepare_predicate(&[3]);
        assert_eq!(registry.entries.lock().unwrap().len(), 3);
        let _pressure = registry
            .budget
            .reserve(LIMIT - registry.budget.used())
            .unwrap();
        registry.prepare_predicate(&[3]);
        assert!(Arc::ptr_eq(&registry.owner(&key(1)).unwrap(), &pinned));
        let entries = registry.entries.lock().unwrap();
        assert!(!entries.contains_key(&key(2)));
        assert!(entries.contains_key(&key(3)));
    }
}
