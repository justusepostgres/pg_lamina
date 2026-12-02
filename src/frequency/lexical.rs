//! A segment keeps a short sorted multiset of nonempty strings. A truncated
//! string's byte prefix is a lower bound even when it ends inside a UTF-8 code point.
use std::collections::BinaryHeap;

pub const BYTES: usize = 1024;
const LOCAL: usize = 8;
const HEAD: usize = 384;
pub const MAX_LIMIT: usize = 32;

#[derive(Default)]
pub struct Writer {
    rows: usize,
    first: BinaryHeap<(Vec<u8>, bool)>,
}
impl Writer {
    pub fn add(&mut self, word: &str) {
        if word.is_empty() {
            return;
        }
        self.rows += 1;
        let bytes = word.as_bytes();
        let head = &bytes[..bytes.len().min(HEAD)];
        let cut = head.len() < bytes.len();
        if self.first.len() == LOCAL {
            let (last, truncated) = self.first.peek().unwrap();
            if (head, cut) >= (last.as_slice(), *truncated) {
                return;
            }
            self.first.pop();
        }
        self.first.push((head.to_vec(), cut));
    }
    pub fn flush(&mut self, out: &mut [u8]) {
        let mut at = 2;
        let mut n = 0;
        for (head, cut) in std::mem::take(&mut self.first).into_sorted_vec() {
            if at + 2 + head.len() > out.len() {
                break;
            }
            let tag = (head.len() as u16) | if cut { 0x8000 } else { 0 };
            out[at..at + 2].copy_from_slice(&tag.to_le_bytes());
            at += 2;
            out[at..at + head.len()].copy_from_slice(&head);
            at += head.len();
            n += 1;
        }
        out[0] = n as u8;
        out[1] = u8::from(n < std::mem::take(&mut self.rows));
    }
}

#[derive(Default)]
pub struct First {
    words: Vec<String>,
    boundary: Option<Vec<u8>>,
}
impl First {
    pub fn merge(&mut self, bytes: &[u8]) -> Option<()> {
        let (&n, bytes) = bytes.split_first()?;
        let (&incomplete, mut bytes) = bytes.split_first()?;
        if usize::from(n) > LOCAL || incomplete > 1 || (incomplete == 1 && n == 0) {
            return None;
        }
        let mut previous = None;
        let mut boundary = None;
        for _ in 0..n {
            let (tag, rest) = bytes.split_first_chunk::<2>()?;
            let tag = u16::from_le_bytes(*tag);
            let len = usize::from(tag & 0x7fff);
            let cut = tag & 0x8000 != 0;
            if len == 0 || len > HEAD || (cut && len != HEAD) {
                return None;
            }
            let (head, rest) = rest.split_at_checked(len)?;
            if previous.is_some_and(|p| p > (head, cut)) {
                return None;
            }
            previous = Some((head, cut));
            if cut {
                boundary.get_or_insert(head);
            } else {
                self.words.push(std::str::from_utf8(head).ok()?.to_owned());
            }
            bytes = rest;
        }
        if incomplete == 1 {
            boundary.get_or_insert(previous?.0);
        }
        if let Some(b) = boundary {
            if self.boundary.as_deref().is_none_or(|old| b < old) {
                self.boundary = Some(b.to_vec());
            }
        }
        self.words.sort_unstable();
        self.words.truncate(MAX_LIMIT);
        Some(())
    }
    pub fn winners(&self, k: usize) -> Option<&[String]> {
        if !(1..=MAX_LIMIT).contains(&k) {
            return None;
        }
        let win = &self.words[..k.min(self.words.len())];
        if let Some(b) = &self.boundary {
            if win.len() < k || win.last()?.as_bytes() > b.as_slice() {
                return None;
            }
        }
        Some(win)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepted_prefixes_match_full_sort_across_segments() {
        let mut seed = 177u32;
        let mut accepted = 0;
        let mut declined = 0;
        for case in 0..100 {
            let mut all = Vec::new();
            let mut merged = First::default();
            let mut writer = Writer::default();
            for part in 0..1 + case % 7 {
                let mut bytes = [0; BYTES];
                for _ in 0..(case + part) % 60 {
                    seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
                    let word = match seed % 8 {
                        0 => String::new(),
                        1 => "a".repeat(385),
                        2 => "a".repeat(384),
                        3 => "€".repeat(140),
                        _ => format!("v{}", seed % 30),
                    };
                    writer.add(&word);
                    if !word.is_empty() {
                        all.push(word);
                    }
                }
                writer.flush(&mut bytes);
                merged.merge(&bytes).unwrap();
            }
            all.sort_unstable();
            for k in 1..=MAX_LIMIT {
                if let Some(words) = merged.winners(k) {
                    assert_eq!(words, &all[..all.len().min(k)]);
                    accepted += 1;
                } else {
                    declined += 1;
                }
            }
        }
        assert!(accepted > 100 && declined > 100);
    }
}
