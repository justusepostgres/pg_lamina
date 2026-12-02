//! Batch-local reuse for repeated StringView values and scalar regex parameters.
//! View identities and data values are local to one array. A worker can retain
//! the last compiled scalar prefix across batches.
#[path = "regex_reuse/delimited.rs"]
mod delimited;
use ahash::RandomState;
use datafusion::{
    arrow::{
        array::{cast::AsArray, Array, StringViewArray, UInt32Array, UInt32Builder},
        compute::take,
        datatypes::DataType,
    },
    common::Result,
    functions::regex::regexpreplace::RegexpReplaceFunc,
    logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature},
};

const MAX_UNIQUE: usize = 16384;
const MAX_ROWS: usize = 131072;

#[derive(Debug, PartialEq, Eq, Hash, Default)]
pub struct RepeatedRegexpReplace {
    inner: RegexpReplaceFunc,
}

/// Gather at most MAX_UNIQUE representatives and MAX_ROWS output indices. A null
/// index carries input nullness without evaluating a fabricated empty string.
fn repeated_indices(array: &StringViewArray) -> Option<(UInt32Array, UInt32Array)> {
    if array.len() < 64 || array.len() > MAX_ROWS {
        return None;
    }
    let limit = MAX_UNIQUE.min(array.len() / 2);
    // Each slot remembers one representative. Compare the actual view on
    // every hit; collisions can only cause an extra regex evaluation.
    let slots = limit.next_power_of_two().min(8192);
    let hash = RandomState::new();
    let mut seen = vec![u32::MAX; slots];
    let mut unique = Vec::new();
    let mut useful_repeats = 0;
    let mut indices = UInt32Builder::with_capacity(array.len());
    for (row, view) in array.views().iter().enumerate() {
        // Plain-encoded or constructed strings usually have distinct views.
        // Avoid scanning a large fraction of such a batch just to fall back.
        // Empty strings alone are too cheap to justify this bookkeeping.
        if row == 512 && useful_repeats < 8 {
            return None;
        }
        if array.is_null(row) {
            indices.append_null();
            continue;
        }
        let slot = hash.hash_one(view) as usize & (slots - 1);
        let prior = seen[slot];
        let index = if prior != u32::MAX && array.views()[unique[prior as usize] as usize] == *view
        {
            useful_repeats += usize::from((*view as u32) != 0);
            prior
        } else {
            if unique.len() == limit {
                return None;
            }
            let index = unique.len() as u32;
            unique.push(row as u32);
            seen[slot] = index;
            index
        };
        indices.append_value(index);
    }
    // Keep the original error/null behavior for all-null inputs.
    if unique.is_empty() {
        return None;
    }
    Some((UInt32Array::from(unique), indices.finish()))
}

/// A full-string replacement with one capture can return the capture directly
/// when every suffix matches the final repetition (including newlines).
struct CapturePrefix {
    regex: regex::Regex,
    delimited: Option<delimited::Delimited>,
}

fn capture_prefix(args: &[ColumnarValue]) -> Option<std::sync::Arc<CapturePrefix>> {
    use datafusion::common::ScalarValue;

    fn literal(arg: &ColumnarValue) -> Option<&str> {
        match arg {
            ColumnarValue::Scalar(
                ScalarValue::Utf8(Some(s))
                | ScalarValue::Utf8View(Some(s))
                | ScalarValue::LargeUtf8(Some(s)),
            ) => Some(s),
            _ => None,
        }
    }
    let [_, pattern, replacement] = args else {
        return None;
    };
    let pattern = literal(pattern)?;
    if pattern.len() > 4096
        || literal(replacement)? != r"\1"
        || !pattern.starts_with("(?s)^")
        || !pattern.ends_with(".*$")
    {
        return None;
    }
    // Each execution worker sees many batches with the same literal pattern.
    // Cache one proven prefix per worker. Regex clones share compiled code.
    thread_local! {
        static LAST: std::cell::RefCell<Option<(String, std::sync::Arc<CapturePrefix>)>> = const { std::cell::RefCell::new(None) };
    }
    LAST.with_borrow_mut(|last| {
        if let Some((key, prefix)) = last {
            if key == pattern {
                return Some(prefix.clone());
            }
        }
        let prefix = std::sync::Arc::new(compile_prefix(pattern)?);
        *last = Some((pattern.to_owned(), prefix.clone()));
        Some(prefix)
    })
}

fn compile_prefix(pattern: &str) -> Option<CapturePrefix> {
    use regex_syntax::hir::{Class, Hir, HirKind, Look};

    let hir = regex_syntax::Parser::new().parse(pattern).ok()?;
    let HirKind::Concat(parts) = hir.kind() else {
        return None;
    };
    let [start, middle @ .., tail, end] = parts.as_slice() else {
        return None;
    };
    if start.kind() != &HirKind::Look(Look::Start) || end.kind() != &HirKind::Look(Look::End) {
        return None;
    }
    let HirKind::Repetition(rep) = tail.kind() else {
        return None;
    };
    let HirKind::Class(Class::Unicode(class)) = rep.sub.kind() else {
        return None;
    };
    let [range] = class.ranges() else { return None };
    if rep.min != 0 || rep.max.is_some() || range.start() != char::MIN || range.end() != char::MAX {
        return None;
    }
    // Respect the full regex compiler's size limits before simplifying.
    if regex::Regex::new(pattern).ok()?.captures_len() != 2 {
        return None;
    }
    let prefix = Hir::concat(std::iter::once(start).chain(middle).cloned().collect());
    Some(CapturePrefix {
        regex: regex::Regex::new(&prefix.to_string()).ok()?,
        delimited: delimited::Delimited::from_parts(middle),
    })
}

fn extract(views: &StringViewArray, prefix: &CapturePrefix) -> ColumnarValue {
    let mut locations = prefix.regex.capture_locations();
    let mut previous = None;
    let result = StringViewArray::from_iter(views.iter().map(|value| {
        value.map(|s| {
            if let Some(value) = prefix
                .delimited
                .as_ref()
                .and_then(|field| field.replace(s, &mut previous))
            {
                value
            } else if prefix.regex.captures_read(&mut locations, s).is_some() {
                locations.get(1).map_or("", |(start, end)| &s[start..end])
            } else {
                s
            }
        })
    }));
    ColumnarValue::Array(std::sync::Arc::new(result))
}

impl ScalarUDFImpl for RepeatedRegexpReplace {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(types)
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !args.args[1..]
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
        {
            return self.inner.invoke_with_args(args);
        }
        let ColumnarValue::Array(source) = &args.args[0] else {
            return self.inner.invoke_with_args(args);
        };
        let Some(views) = source.as_any().downcast_ref::<StringViewArray>() else {
            return self.inner.invoke_with_args(args);
        };
        let prefix = capture_prefix(&args.args);
        let Some((unique, indices)) = repeated_indices(views) else {
            if let Some(prefix) = prefix {
                return Ok(extract(views, &prefix));
            }
            return self.inner.invoke_with_args(args);
        };
        let selected = take(source, &unique, None)?;
        let result = if let Some(prefix) = prefix {
            extract(selected.as_string_view(), &prefix)
        } else {
            args.args[0] = ColumnarValue::Array(selected);
            args.number_rows = unique.len();
            self.inner.invoke_with_args(args)?
        }
        .into_array(unique.len())?;
        Ok(ColumnarValue::Array(take(&result, &indices, None)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::{
        arrow::{
            array::{ArrayRef, StringArray},
            datatypes::Field,
        },
        common::{config::ConfigOptions, ScalarValue},
    };
    use std::sync::Arc;

    fn invoke(
        source: ArrayRef,
        pattern: Option<&str>,
        replacement: Option<&str>,
        flags: Option<Option<&str>>,
    ) {
        let mut args = vec![
            ColumnarValue::Array(source.clone()),
            ColumnarValue::Scalar(ScalarValue::Utf8(pattern.map(str::to_owned))),
            ColumnarValue::Scalar(ScalarValue::Utf8(replacement.map(str::to_owned))),
        ];
        if let Some(flags) = flags {
            args.push(ColumnarValue::Scalar(ScalarValue::Utf8(
                flags.map(str::to_owned),
            )));
        }
        compare(args, source.len());
    }

    fn compare(args: Vec<ColumnarValue>, rows: usize) {
        let inner = RegexpReplaceFunc::default();
        let types: Vec<_> = args.iter().map(ColumnarValue::data_type).collect();
        let fields = types
            .iter()
            .map(|t| Arc::new(Field::new("arg", t.clone(), true)))
            .collect();
        let args = ScalarFunctionArgs {
            args,
            arg_fields: fields,
            number_rows: rows,
            return_field: Arc::new(Field::new(
                "result",
                inner.return_type(&types).unwrap(),
                true,
            )),
            config_options: Arc::new(ConfigOptions::default()),
        };
        let expected = inner
            .invoke_with_args(args.clone())
            .and_then(|x| x.into_array(rows));
        let actual = RepeatedRegexpReplace::default()
            .invoke_with_args(args)
            .and_then(|x| x.into_array(rows));
        match (expected, actual) {
            (Ok(a), Ok(b)) => assert_eq!(a.to_data(), b.to_data()),
            (Err(a), Err(b)) => assert_eq!(a.to_string(), b.to_string()),
            (a, b) => panic!("outcomes differ: {a:?} vs {b:?}"),
        }
    }

    fn repeated() -> ArrayRef {
        let dictionary = StringViewArray::from(vec![
            Some("https://www.example.com/a/b"),
            Some("https://other.example/\ntext"),
            Some("αβ—東京/🦀"),
            Some(""),
            None,
            Some("abc abc"),
            Some("a very long nonmatching string"),
            Some("http://www.example.com/a/b"),
        ]);
        let indices = UInt32Array::from((0..4096).map(|i| i % 8).collect::<Vec<_>>());
        take(&dictionary, &indices, None).unwrap()
    }

    #[test]
    fn regex_semantics_and_sliced_nulls_match_upstream() {
        let source = repeated();
        assert!(repeated_indices(source.as_any().downcast_ref().unwrap()).is_some());
        for source in [source.clone(), source.slice(13, 3333)] {
            for (pattern, replacement, flags) in [
                (Some(r"^https?://(?:www\.)?([^/]+)/.*$"), Some(r"\1"), None),
                (
                    Some(r"(?s)^https?://(?:www\.)?([^/]+)/.*$"),
                    Some(r"\1"),
                    None,
                ),
                (
                    Some(r"(?s)^https?://(?:www[.])?([^/]+)/.*$"),
                    Some(r"\1"),
                    None,
                ),
                (Some(r"(?s)^a|(b).*$"), Some(r"\1"), None),
                (Some(r"(?s)^((?:a|b)+?).*$"), Some(r"\1"), None),
                (Some(r"(?s)^(a)?.*$"), Some(r"\1"), None),
                (Some("a"), Some("long replacement"), Some(Some("g"))),
                (Some("EXAMPLE"), Some("x"), Some(Some("i"))),
                (Some(""), Some("x"), Some(Some("g"))),
                (Some("(α)(β)"), Some(r"\2\1"), None),
                (Some("["), Some("x"), None),
                (None, Some("x"), None),
                (Some("a"), None, None),
                (Some("a"), Some("x"), Some(None)),
            ] {
                invoke(source.clone(), pattern, replacement, flags);
            }
        }
    }

    #[test]
    fn fallback_and_scalar_shapes_match_upstream() {
        for rows in [0, 1, 63, 64, 16384, MAX_ROWS + 1] {
            let strings: Vec<_> = (0..rows).map(|i| format!("distinct string {i}")).collect();
            let source = Arc::new(StringViewArray::from_iter_values(strings.iter()));
            assert!(repeated_indices(&source).is_none());
            invoke(source, Some("string"), Some("replacement"), None);
        }
        invoke(
            Arc::new(StringViewArray::new_null(128)),
            Some("["),
            Some("x"),
            None,
        );
        invoke(
            Arc::new(StringArray::from(vec![Some("abc"); 128])),
            Some("a"),
            Some("x"),
            None,
        );
        compare(
            vec![
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("abc".into()))),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("a".into()))),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("x".into()))),
            ],
            1,
        );
        compare(
            vec![
                ColumnarValue::Array(repeated()),
                ColumnarValue::Array(Arc::new(StringArray::from(vec!["a"; 4096]))),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("x".into()))),
            ],
            4096,
        );
    }

    #[test]
    fn delimited_capture_matches_full_replacement_with_overlapping_prefixes() {
        for pattern in [
            r"(?s)^https?://(?:www[.])?([^/]+)/.*$",
            r"(?s)^π(?:猫)?([^:]+):.*$",
            r"(?s)^(?:ab)?(?:a)?([^b]+)b.*$",
            r"(?s)^([^:]+?):.*$",
        ] {
            let fast = compile_prefix(pattern).unwrap();
            let field = fast.delimited.unwrap();
            let full = regex::Regex::new(pattern).unwrap();
            for a in ["", "π", "π猫", "http://", "https://www.", "ab", "a"] {
                for b in ["", "a", "b", "ab", "東京", "www.", "\n", ":", "/"] {
                    for c in ["", ":", "/", "/tail", "bpost", ":\n", "///"] {
                        let input = format!("{a}{b}{c}");
                        if let Some(actual) = field.replace(&input, &mut None) {
                            assert_eq!(actual, full.replace(&input, "${1}"), "{pattern} {input:?}");
                        }
                    }
                }
            }
        }
        for pattern in [
            r"(?s)^([^/]+)/x.*$",
            r"(?s)^([^/]*).*$/",
            r"(?s)^([a-z]+)/.*$",
        ] {
            assert!(compile_prefix(pattern).is_none_or(|p| p.delimited.is_none()));
        }
    }

    #[test]
    fn prefix_reuse_checks_the_delimiter_and_accepts_different_suffixes() {
        let pattern = r"(?s)^https?://(?:www[.])?([^/]+)/.*$";
        let field = compile_prefix(pattern).unwrap().delimited.unwrap();
        let full = regex::Regex::new(pattern).unwrap();
        let mut previous = None;
        for value in [
            "https://www.東京/a",
            "https://www.東京/other",
            "https://www.東京",
            "https://www.東京.example/",
            "https://www./",
            "http://a/",
            "http://a/\n",
        ] {
            let reference = full.replace(value, "${1}");
            if let Some(actual) = field.replace(value, &mut previous) {
                assert_eq!(actual, reference);
            } else {
                assert!(previous.is_none());
            }
        }
    }

    #[test]
    fn distinct_long_views_are_not_conflated() {
        // Same length and 4-byte prefix, different buffers/offsets.
        let dictionary = StringViewArray::from(vec![
            "https://aaaaaaaa.example/path",
            "https://bbbbbbbb.example/path",
        ]);
        let indices = UInt32Array::from((0..512).map(|i| (i / 8) % 2).collect::<Vec<_>>());
        let source = take(&dictionary, &indices, None).unwrap();
        let (representatives, indices) =
            repeated_indices(source.as_any().downcast_ref().unwrap()).unwrap();
        let selected = take(&source, &representatives, None).unwrap();
        let rebuilt = take(&selected, &indices, None).unwrap();
        assert_eq!(rebuilt.to_data(), source.to_data());
        invoke(source, Some("a+"), Some("X"), Some(Some("g")));
    }
}
