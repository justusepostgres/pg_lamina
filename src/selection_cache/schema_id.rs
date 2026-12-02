//! Compact process-local names for the complete serialized input schema.
//! Eviction can cause a miss. An identifier is never reassigned to another schema.
use std::collections::VecDeque;
use std::sync::{Mutex, OnceLock};

const MAX_SCHEMAS: usize = 16;
const MAX_SCHEMA_BYTES: usize = 32 * 1024;

#[derive(Default)]
struct Schemas {
    next: u64,
    recent: VecDeque<(Box<[u8]>, u64)>,
}

impl Schemas {
    fn intern(&mut self, bytes: Vec<u8>) -> Option<u64> {
        if bytes.len() > MAX_SCHEMA_BYTES {
            return None;
        }
        if let Some(index) = self.recent.iter().position(|(schema, _)| **schema == bytes) {
            let entry = self.recent.remove(index)?;
            let id = entry.1;
            self.recent.push_front(entry);
            return Some(id);
        }
        let id = self.next.checked_add(1)?;
        if self.recent.len() == MAX_SCHEMAS {
            self.recent.pop_back();
        }
        self.recent.push_front((bytes.into_boxed_slice(), id));
        self.next = id;
        Some(id)
    }
}

pub(super) fn intern(bytes: Vec<u8>) -> Option<u64> {
    static SCHEMAS: OnceLock<Mutex<Schemas>> = OnceLock::new();
    SCHEMAS
        .get_or_init(Default::default)
        .lock()
        .ok()?
        .intern(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eviction_and_overflow_cannot_alias_live_keys() {
        let mut schemas = Schemas::default();
        let hot = schemas.intern(vec![1, 2]).unwrap();
        let cold = schemas.intern(vec![2, 1]).unwrap();
        for index in 0..MAX_SCHEMAS {
            assert_ne!(schemas.intern(vec![index as u8]).unwrap(), hot);
            assert_eq!(schemas.intern(vec![1, 2]), Some(hot));
        }
        assert_ne!(schemas.intern(vec![2, 1]), Some(cold));
        assert_eq!(schemas.recent.len(), MAX_SCHEMAS);
        assert_eq!(schemas.intern(vec![0; MAX_SCHEMA_BYTES + 1]), None);
        schemas.next = u64::MAX;
        assert_eq!(schemas.intern(vec![3, 3]), None);
        assert_eq!(schemas.intern(vec![1, 2]), Some(hot));
    }
}
