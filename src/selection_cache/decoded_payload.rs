//! Bounded cache for completed sparse scans. One Owner belongs to exactly
//! one immutable file/selection pair; never transfer it to a replacement snapshot.
//! The caller must exclude dynamic filters, limits and computed projections.
use datafusion::arrow::{
    array::{
        builder::{StringBuilder, StringViewBuilder},
        Array, ArrayRef, Float64Array, Int16Array, Int32Array, Int64Array, StringArray,
        StringViewArray,
    },
    datatypes::{DataType, SchemaRef},
    record_batch::RecordBatch,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, Weak,
};

const MAX_ROWS: usize = 8192;
const MAX_BATCHES: usize = 32;
const MAX_ENTRY: usize = 2 * 1024 * 1024;

#[derive(Debug)]
pub struct Budget {
    limit: AtomicUsize,
    used: AtomicUsize,
}
impl Budget {
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit: AtomicUsize::new(limit),
            used: AtomicUsize::new(0),
        })
    }
    pub fn set_limit(&self, bytes: usize) {
        self.limit.store(bytes, Ordering::Release);
    }
    pub fn limit(&self) -> usize {
        self.limit.load(Ordering::Acquire)
    }
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
    pub(super) fn reserve(self: &Arc<Self>, bytes: usize) -> Option<Charge> {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                n.checked_add(bytes).filter(|v| *v <= self.limit())
            })
            .ok()?;
        Some(Charge {
            budget: self.clone(),
            bytes,
        })
    }
}
#[derive(Debug)]
pub(super) struct Charge {
    budget: Arc<Budget>,
    bytes: usize,
}
impl Charge {
    fn shrink_to(&mut self, retained: usize) {
        let released = self.bytes - retained;
        self.bytes = retained;
        self.budget.used.fetch_sub(released, Ordering::AcqRel);
    }
}
impl Drop for Charge {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// Payloads retain charges after eviction until their final reader drops them.
#[derive(Debug)]
pub struct Entry {
    pub batches: Vec<RecordBatch>,
    projection: Vec<usize>,
    schema: SchemaRef,
    // Allocations are destroyed before their charges.
    _charges: Vec<Charge>,
}
#[derive(Debug)]
pub struct Owner {
    budget: Arc<Budget>,
    entries: Mutex<Vec<Arc<Entry>>>,
    _charge: Charge,
}
impl Owner {
    pub(super) fn with_charge(charge: Charge) -> Arc<Self> {
        Arc::new(Self {
            budget: charge.budget.clone(),
            entries: Mutex::new(Vec::new()),
            _charge: charge,
        })
    }
    #[cfg(test)]
    fn new(budget: Arc<Budget>) -> Arc<Self> {
        Self::with_charge(budget.reserve(0).unwrap())
    }
    pub fn get(&self, projection: &[usize], schema: &SchemaRef) -> Option<Arc<Entry>> {
        self.entries
            .lock()
            .ok()?
            .iter()
            .find(|e| e.projection == projection && e.schema.as_ref() == schema.as_ref())
            .cloned()
    }
    pub fn clear(&self) {
        if let Ok(mut entries) = self.entries.lock() {
            entries.clear();
        }
    }
    pub fn begin(
        self: &Arc<Self>,
        projection: &[usize],
        schema: SchemaRef,
        expected_rows: usize,
    ) -> Option<Pending> {
        if !rows_fit(&schema, expected_rows)
            || projection.len() != schema.fields().len()
            || projection.len() > 32
            || self.entries.lock().map_or(true, |e| e.len() >= 8)
            || self.get(projection, &schema).is_some()
        {
            return None;
        }
        let field_bytes = schema
            .fields()
            .iter()
            .try_fold(0usize, |n, f| n.checked_add(f.size()))?;
        let metadata_table = schema.metadata().capacity().checked_mul(128)?;
        let metadata_bytes = schema
            .metadata()
            .iter()
            .try_fold(metadata_table, |n, (k, v)| {
                n.checked_add(k.capacity())?.checked_add(v.capacity())
            })?;
        let overhead = 4096usize
            .checked_add(field_bytes)?
            .checked_add(metadata_bytes)?;
        if overhead > MAX_ENTRY {
            return None;
        }
        let charge = self.budget.reserve(overhead)?;
        Some(Pending {
            owner: Arc::downgrade(self),
            budget: self.budget.clone(),
            projection: projection.to_vec(),
            schema,
            expected_rows,
            rows: 0,
            batches: Vec::with_capacity(MAX_BATCHES),
            charges: vec![charge],
            reserved: overhead,
            valid: true,
        })
    }
}

pub struct Pending {
    owner: Weak<Owner>,
    budget: Arc<Budget>,
    projection: Vec<usize>,
    schema: SchemaRef,
    expected_rows: usize,
    rows: usize,
    batches: Vec<RecordBatch>,
    charges: Vec<Charge>,
    reserved: usize,
    valid: bool,
}
impl Pending {
    /// Returns false to abandon capture; the caller still returns the ordinary
    /// batch to its consumer. No cache allocation occurs until reservation.
    pub fn push(&mut self, batch: &RecordBatch) -> bool {
        if !self.valid {
            return false;
        }
        let accepted = self.push_inner(batch);
        if !accepted {
            self.valid = false;
            self.batches.clear();
            // Keep the header charge until the pending vectors/schema drop.
            self.charges.truncate(1);
        }
        accepted
    }
    fn push_inner(&mut self, batch: &RecordBatch) -> bool {
        if batch.schema().as_ref() != self.schema.as_ref()
            || self.batches.len() >= MAX_BATCHES
            || batch.num_rows() > self.expected_rows.saturating_sub(self.rows)
        {
            return false;
        }
        let Some(bound) = batch_bound(batch) else {
            return false;
        };
        if bound > MAX_ENTRY - self.reserved {
            return false;
        }
        let Some(mut charge) = self.budget.reserve(bound) else {
            return false;
        };
        let arrays = batch
            .columns()
            .iter()
            .map(compact)
            .collect::<Option<Vec<_>>>();
        let Some(arrays) = arrays else {
            return false;
        };
        // Arrow reports array structs and buffer capacities. Also charge for the
        // column vector, Arc headers, buffer owners and allocation overhead.
        let retained = arrays.iter().try_fold(1024usize, |bytes, array| {
            bytes
                .checked_add(512)?
                .checked_add(array.get_array_memory_size())
        });
        let Some(retained) = retained.filter(|bytes| *bytes <= bound) else {
            return false;
        };
        let Ok(copy) = RecordBatch::try_new(self.schema.clone(), arrays) else {
            return false;
        };
        charge.shrink_to(retained);
        self.rows += batch.num_rows();
        self.reserved += retained;
        self.batches.push(copy);
        self.charges.push(charge);
        true
    }
    /// Call only at clean end-of-stream. Dropping Pending on cancellation/error
    /// publishes nothing. The expected selection cardinality rejects truncation.
    pub fn finish(self) -> Option<Arc<Entry>> {
        if !self.valid || self.rows != self.expected_rows {
            return None;
        }
        let owner = self.owner.upgrade()?;
        let mut entries = owner.entries.lock().ok()?;
        if let Some(existing) = entries
            .iter()
            .find(|e| e.projection == self.projection && e.schema.as_ref() == self.schema.as_ref())
        {
            return Some(existing.clone());
        }
        // Never evict within an active execution: replay batches can be held
        // downstream after their stream ends. The catalog registry remains
        // owned through query serialization, retaining all published entries.
        if entries.len() == 8 {
            return None;
        }
        let entry = Arc::new(Entry {
            batches: self.batches,
            projection: self.projection,
            schema: self.schema,
            _charges: self.charges,
        });
        entries.push(entry.clone());
        Some(entry)
    }
}
fn supported(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Utf8View
            | DataType::Utf8
            | DataType::Int64
            | DataType::Int32
            | DataType::Int16
            | DataType::Float64
    )
}
fn string_bytes(a: &dyn Array) -> Option<usize> {
    if let Some(a) = a.as_any().downcast_ref::<StringViewArray>() {
        a.iter()
            .flatten()
            .try_fold(0usize, |n, s| n.checked_add(s.len()))
    } else if let Some(a) = a.as_any().downcast_ref::<StringArray>() {
        a.iter()
            .flatten()
            .try_fold(0usize, |n, s| n.checked_add(s.len()))
    } else {
        Some(0)
    }
}
/// Admit variable-width output only for sparse masks. For fixed-width output
/// the projected schema gives a conservative byte estimate before decoding.
pub(super) fn rows_fit(schema: &SchemaRef, rows: usize) -> bool {
    if rows <= MAX_ROWS {
        return schema.fields().iter().all(|f| supported(f.data_type()));
    }
    let width = schema.fields().iter().try_fold(0usize, |n, f| {
        n.checked_add(primitive_row_bound(f.data_type())?)
    });
    width
        .and_then(|n| n.checked_mul(rows))
        .is_some_and(|bytes| bytes > 0 && bytes <= MAX_ENTRY)
}
fn primitive_row_bound(t: &DataType) -> Option<usize> {
    match t {
        DataType::Int16 => Some(3),
        DataType::Int32 => Some(5),
        DataType::Int64 | DataType::Float64 => Some(9),
        _ => None,
    }
}
fn batch_bound(b: &RecordBatch) -> Option<usize> {
    b.columns().iter().try_fold(4096usize, |n, a| {
        if !supported(a.data_type()) {
            return None;
        }
        // Includes values, offsets/views, validity, builder capacity and headers.
        // View builder uses one fixed-size block, no retained input buffers.
        // Primitive builders copy exactly one fixed-width value per row.
        // Allow a full extra byte per row for validity plus the header allowance.
        let per_row = primitive_row_bound(a.data_type()).unwrap_or(64);
        n.checked_add(a.len().checked_mul(per_row)?)?
            .checked_add(string_bytes(a.as_ref())?.checked_mul(2)?)?
            .checked_add(4096)
    })
}
fn compact(a: &ArrayRef) -> Option<ArrayRef> {
    if let Some(a) = a.as_any().downcast_ref::<StringViewArray>() {
        let bytes = string_bytes(a)?.max(1);
        let mut b = StringViewBuilder::with_capacity(a.len())
            .with_fixed_block_size(u32::try_from(bytes).ok()?);
        for value in a.iter() {
            b.append_option(value);
        }
        Some(Arc::new(b.finish()))
    } else if let Some(a) = a.as_any().downcast_ref::<StringArray>() {
        let mut b = StringBuilder::with_capacity(a.len(), string_bytes(a)?);
        for value in a.iter() {
            b.append_option(value);
        }
        Some(Arc::new(b.finish()))
    } else if let Some(a) = a.as_any().downcast_ref::<Int64Array>() {
        Some(Arc::new(Int64Array::from_iter(a.iter())))
    } else if let Some(a) = a.as_any().downcast_ref::<Int16Array>() {
        Some(Arc::new(Int16Array::from_iter(a.iter())))
    } else if let Some(a) = a.as_any().downcast_ref::<Int32Array>() {
        Some(Arc::new(Int32Array::from_iter(a.iter())))
    } else if let Some(a) = a.as_any().downcast_ref::<Float64Array>() {
        Some(Arc::new(Float64Array::from_iter(a.iter())))
    } else {
        None
    }
}

#[cfg(test)]
#[path = "decoded_payload_tests.rs"]
mod tests;
