//! Recognize a literal prefix and a nonempty field terminated by one ASCII byte.
use regex_syntax::hir::{Class, Hir, HirKind};

pub(super) struct Delimited {
    prefix: Vec<(String, bool)>,
    delimiter: u8,
}

impl Delimited {
    pub(super) fn from_parts(parts: &[Hir]) -> Option<Self> {
        let [prefix @ .., capture, end] = parts else {
            return None;
        };
        let HirKind::Literal(end) = end.kind() else {
            return None;
        };
        let &[delimiter] = end.0.as_ref() else {
            return None;
        };
        if !delimiter.is_ascii() {
            return None;
        }
        let HirKind::Capture(capture) = capture.kind() else {
            return None;
        };
        let HirKind::Repetition(field) = capture.sub.kind() else {
            return None;
        };
        if capture.index != 1 || field.min != 1 || field.max.is_some() {
            return None;
        }
        let HirKind::Class(Class::Unicode(class)) = field.sub.kind() else {
            return None;
        };
        let [low, high] = class.ranges() else {
            return None;
        };
        if low.start() != char::MIN
            || high.end() != char::MAX
            || low.end() as u32 + 1 != u32::from(delimiter)
            || high.start() as u32 != u32::from(delimiter) + 1
        {
            return None;
        }
        let mut literals = Vec::with_capacity(prefix.len());
        for part in prefix {
            let (part, optional) = match part.kind() {
                HirKind::Repetition(r) if r.greedy && r.min == 0 && r.max == Some(1) => {
                    (r.sub.as_ref(), true)
                }
                _ => (part, false),
            };
            let HirKind::Literal(literal) = part.kind() else {
                return None;
            };
            literals.push((std::str::from_utf8(&literal.0).ok()?.to_owned(), optional));
        }
        Some(Self {
            prefix: literals,
            delimiter,
        })
    }

    /// None delegates to the regex engine when a greedy optional literal
    /// may need to be given back to complete the match.
    pub(super) fn replace<'a>(
        &self,
        input: &'a str,
        previous: &mut Option<(&'a str, usize)>,
    ) -> Option<&'a str> {
        if let Some((prefix, start)) = *previous {
            if input.starts_with(prefix) {
                return Some(&input[start..prefix.len() - 1]);
            }
        }
        *previous = None;
        let mut rest = input;
        let mut consumed_optional = false;
        for (text, optional) in &self.prefix {
            if let Some(suffix) = rest.strip_prefix(text.as_str()) {
                rest = suffix;
                consumed_optional |= optional;
            } else if !optional {
                return (!consumed_optional).then_some(input);
            }
        }
        match memchr::memchr(self.delimiter, rest.as_bytes()) {
            Some(end) if end > 0 => {
                let start = input.len() - rest.len();
                let stop = start + end + 1;
                // Including the delimiter proves both capture boundaries for a later input.
                if stop <= 256 {
                    *previous = Some((&input[..stop], start));
                }
                Some(&rest[..end])
            }
            _ => (!consumed_optional).then_some(input),
        }
    }
}
