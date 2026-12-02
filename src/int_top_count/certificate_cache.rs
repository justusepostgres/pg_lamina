//! Bounded exact-key cache. A Cache belongs to one immutable catalog
//! generation. Its caller supplies the complete SQL/settings identity and
//! rejects non-immutable expressions before optimizer folding.
use super::discover::Prepared;
use std::collections::VecDeque;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
#[derive(Debug)]
pub struct Budget {
    limit: usize,
    used: AtomicUsize,
}
impl Budget {
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: AtomicUsize::new(0),
        })
    }
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
    fn reserve(self: &Arc<Self>, bytes: usize) -> Option<Charge> {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                n.checked_add(bytes).filter(|v| *v <= self.limit)
            })
            .ok()?;
        Some(Charge {
            budget: self.clone(),
            bytes,
        })
    }
}
#[derive(Debug)]
struct Charge {
    budget: Arc<Budget>,
    bytes: usize,
}
impl Drop for Charge {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}
#[derive(Debug)]
pub struct Entry {
    key: Box<str>,
    pub keys: Box<[i64]>,
    pub has_null: bool,
    // Payload allocations drop before the charge; readers retain this Arc.
    _charge: Charge,
}
const MAX_ENTRIES: usize = 32;

#[derive(Debug)]
pub struct Cache {
    budget: Arc<Budget>,
    // Most recently accessed at the back. The byte ledger is shared by all
    // live catalog generations in this backend, including detached readers.
    entries: Mutex<VecDeque<Arc<Entry>>>,
}

impl Cache {
    pub fn new(budget: Arc<Budget>) -> Self {
        Self {
            budget,
            entries: Mutex::new(VecDeque::new()),
        }
    }

    pub fn usage(&self) -> serde_json::Value {
        serde_json::json!({
            "accounted_bytes": self.budget.used(),
            "limit_bytes": self.budget.limit,
            "entries": self.entries.lock().map_or(0, |entries| entries.len()),
        })
    }

    pub fn clear(&self) {
        if let Ok(mut entries) = self.entries.lock() {
            entries.clear();
        }
    }

    pub fn get(&self, key: &str) -> Option<Arc<Entry>> {
        let mut entries = self.entries.lock().ok()?;
        let index = entries.iter().position(|entry| entry.key.as_ref() == key)?;
        let entry = entries.remove(index)?;
        entries.push_back(entry.clone());
        Some(entry)
    }

    pub fn publish(&self, key: &str, prepared: &Prepared) -> bool {
        let Some(certificate) = prepared.certificate.as_ref().filter(|_| prepared.used) else {
            return false;
        };
        if certificate.keys.len() > 65536 + 1024 || key.len() > 65536 {
            return false;
        }
        let bytes = certificate.keys.len() * 8 + key.len() + 1024;
        let Ok(mut entries) = self.entries.lock() else {
            return false;
        };
        if entries.iter().any(|entry| entry.key.as_ref() == key) {
            return false;
        }
        loop {
            if entries.len() < MAX_ENTRIES {
                if let Some(charge) = self.budget.reserve(bytes) {
                    entries.push_back(Arc::new(Entry {
                        key: key.into(),
                        keys: certificate.keys.clone().into_boxed_slice(),
                        has_null: certificate.has_null,
                        _charge: charge,
                    }));
                    return true;
                }
            }
            let Some(oldest_unpinned) = entries
                .iter()
                .position(|entry| Arc::strong_count(entry) == 1)
            else {
                return false;
            };
            entries.remove(oldest_unpinned);
        }
    }
}
