//! Dictionary predicate evaluation with pool-owned cached tables.
use super::predicate_cache::Cache;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::{
    arrow::{
        array::{Array, ArrayRef, BooleanArray, DictionaryArray, StringArray},
        datatypes::{DataType, Int32Type},
    },
    common::{Result, ScalarValue},
    functions::string::contains::ContainsFunc,
    logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility},
};
use std::{
    hash::{Hash, Hasher},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

#[derive(Debug)]
pub struct DictionaryContains {
    signature: Signature,
    cache: Cache,
    calls: AtomicUsize,
    dictionary_calls: AtomicUsize,
    evaluations: AtomicUsize,
    fallbacks: AtomicUsize,
}
impl Default for DictionaryContains {
    fn default() -> Self {
        Self::new(Arc::new(GreedyMemoryPool::new(16 * 1024 * 1024)))
    }
}
impl DictionaryContains {
    pub fn new(pool: Arc<dyn MemoryPool>) -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
            cache: Cache::new(pool, 16 * 1024 * 1024),
            calls: AtomicUsize::new(0),
            dictionary_calls: AtomicUsize::new(0),
            evaluations: AtomicUsize::new(0),
            fallbacks: AtomicUsize::new(0),
        }
    }
    pub fn held(&self) -> usize {
        self.cache.held()
    }
    pub fn clear(&self) {
        self.cache.clear()
    }
    pub fn metrics(&self) -> serde_json::Value {
        serde_json::json!({"calls":self.calls.load(Ordering::Relaxed),"dictionary_calls":self.dictionary_calls.load(Ordering::Relaxed),"evaluated_dictionary_values":self.evaluations.load(Ordering::Relaxed),"cache_reserved_bytes":self.held(),"reservation_fallbacks":self.fallbacks.load(Ordering::Relaxed)})
    }
}
impl PartialEq for DictionaryContains {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}
impl Eq for DictionaryContains {}
impl Hash for DictionaryContains {
    fn hash<H: Hasher>(&self, state: &mut H) {
        "dictionary_contains_v1".hash(state);
    }
}
impl ScalarUDFImpl for DictionaryContains {
    fn name(&self) -> &str {
        "dictionary_contains"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }
    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if args
            .args
            .iter()
            .any(|arg| matches!(arg, ColumnarValue::Scalar(ScalarValue::Null)))
        {
            return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(None)));
        }
        if let (
            ColumnarValue::Array(source),
            ColumnarValue::Scalar(
                ScalarValue::Utf8(Some(needle)) | ScalarValue::Utf8View(Some(needle)),
            ),
        ) = (&args.args[0], &args.args[1])
        {
            if let Some(dict) = source.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
                if let Some(values) = dict.values().as_any().downcast_ref::<StringArray>() {
                    self.dictionary_calls.fetch_add(1, Ordering::Relaxed);
                    // An earlier pushed predicate may leave a very sparse batch.
                    // Evaluating its entire original dictionary would waste work.
                    if values.len() > dict.len().saturating_mul(2) {
                        let finder = memchr::memmem::Finder::new(needle.as_bytes());
                        self.evaluations.fetch_add(dict.len(), Ordering::Relaxed);
                        let result = BooleanArray::from_iter(dict.keys().iter().map(|key| {
                            key.and_then(|key| {
                                let key = key as usize;
                                (!values.is_null(key))
                                    .then(|| finder.find(values.value(key).as_bytes()).is_some())
                            })
                        }));
                        return Ok(ColumnarValue::Array(Arc::new(result)));
                    }
                    let result = if let Some((memo, built)) =
                        self.cache.get_or_build(dict.values(), needle)
                    {
                        if built {
                            self.evaluations.fetch_add(values.len(), Ordering::Relaxed);
                        }
                        BooleanArray::from_iter(
                            dict.keys()
                                .iter()
                                .map(|key| key.and_then(|key| memo.matches[key as usize])),
                        )
                    } else {
                        self.fallbacks.fetch_add(1, Ordering::Relaxed);
                        self.evaluations.fetch_add(dict.len(), Ordering::Relaxed);
                        let finder = memchr::memmem::Finder::new(needle.as_bytes());
                        BooleanArray::from_iter(dict.keys().iter().map(|key| {
                            key.and_then(|key| {
                                let key = key as usize;
                                (!values.is_null(key))
                                    .then(|| finder.find(values.value(key).as_bytes()).is_some())
                            })
                        }))
                    };
                    return Ok(ColumnarValue::Array(Arc::new(result)));
                }
            }
        }
        // Parquet pruning can evaluate a dictionary-typed scalar from statistics,
        // including a constant one-row group. Decode scalars as well as arrays.
        if matches!(args.args[0].data_type(), DataType::Dictionary(_, _)) {
            args.args[0] = args.args[0].cast_to(&DataType::Utf8, None)?;
        }
        ContainsFunc::default().invoke_with_args(args)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::{
        arrow::{array::Int32Array, compute::cast, datatypes::Field},
        common::config::ConfigOptions,
    };
    #[test]
    fn dictionary_predicate_matches_decoded_kernel_across_changed_values_and_needles() {
        for candidate in [
            DictionaryContains::default(),
            DictionaryContains::new(Arc::new(GreedyMemoryPool::new(0))),
        ] {
            for values in [
                vec![Some("google/path"), Some("東京"), None, Some("")],
                vec![Some("changed"), None, Some("google"), Some("")],
            ] {
                let values: ArrayRef = Arc::new(StringArray::from(values));
                let keys =
                    Int32Array::from(vec![Some(0), Some(1), None, Some(2), Some(3), Some(0)]);
                let source: ArrayRef =
                    Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values).unwrap());
                for _ in 0..2 {
                    for needle in [Some("google"), Some("東京"), Some(""), Some("absent"), None] {
                        let make_args = |source: ArrayRef| {
                            let args = vec![
                                ColumnarValue::Array(source),
                                ColumnarValue::Scalar(ScalarValue::Utf8(needle.map(str::to_owned))),
                            ];
                            ScalarFunctionArgs {
                                arg_fields: args
                                    .iter()
                                    .map(|a| Arc::new(Field::new("arg", a.data_type(), true)))
                                    .collect(),
                                args,
                                number_rows: 6,
                                return_field: Arc::new(Field::new(
                                    "result",
                                    DataType::Boolean,
                                    true,
                                )),
                                config_options: Arc::new(ConfigOptions::default()),
                            }
                        };
                        let expected = ContainsFunc::default()
                            .invoke_with_args(make_args(cast(&source, &DataType::Utf8).unwrap()))
                            .unwrap()
                            .into_array(6)
                            .unwrap();
                        let actual = candidate
                            .invoke_with_args(make_args(source.clone()))
                            .unwrap()
                            .into_array(6)
                            .unwrap();
                        assert_eq!(actual.to_data(), expected.to_data());
                    }
                }
            }
        }
    }
}
