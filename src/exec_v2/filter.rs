//! Granule pruning (`primary.idx` + `.mm` zone maps) and vectorized per-granule
//! predicate evaluation with SIMD `memmem` substring matching and late materialization.

use std::collections::BTreeMap;

use memchr::memmem;

use crate::{
    exec_v2::{
        codes::{decode_codes, is_int_dict, CodeGranule},
        plan::{CmpOp, LikePattern, NativePred},
    },
    format_v2::{
        index::{
            pg_f64_cmp, trim_bpchar_bytes, ColumnZoneMaps, ColumnZoneMapsBpcharExt, KeyValue,
            PrimaryKeyIndexBpcharExt,
        },
        int_dict::IntDictionary,
        raw::{bit_is_set_u64, DictMask, RawBlockCursor, RawGranule},
        reader::{PartReader, StringDictionary},
        ColEncoding, ColType,
    },
};

#[inline]
pub(crate) fn is_dict_encoding(enc: ColEncoding) -> bool {
    matches!(enc, ColEncoding::DictU16 | ColEncoding::DictU32)
}

/// A per-row test on dictionary codes, derived once per granule from a string predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CodeTest {
    /// No valid row matches.
    Nothing,
    /// Every valid row matches.
    AllValid,
    Eq(u32),
    Neq(u32),
    /// `start <= code < end` (or outside it when `negated`).
    Range {
        start: u32,
        end: u32,
        negated: bool,
    },
}

impl CodeTest {
    /// Reduce `value <op> target` to a code test. Sorted dictionaries support every
    /// operator; unsorted (legacy) ones only the empty-string `=` / `<>` checks.
    fn for_cmp(dict: &StringDictionary, op: CmpOp, target: &[u8]) -> Result<Option<Self>, String> {
        if target.is_empty() {
            // `''` is the smallest string, so every operator reduces to the empty code (in
            // any dictionary order) without reading dictionary entries.
            let ec = dict.empty_code();
            return Ok(Some(match op {
                CmpOp::Eq | CmpOp::LtEq => ec.map_or(Self::Nothing, Self::Eq),
                CmpOp::Neq | CmpOp::Gt => ec.map_or(Self::AllValid, Self::Neq),
                CmpOp::Lt => Self::Nothing,
                CmpOp::GtEq => Self::AllValid,
            }));
        }
        if !dict.is_sorted() {
            return Ok(None);
        }
        let n = dict.len() as u32;
        let range = |start: u32, end: u32| Self::Range {
            start,
            end,
            negated: false,
        };
        Ok(Some(match op {
            CmpOp::Eq => match dict.try_binary_search(target)? {
                Ok(c) => Self::Eq(c),
                Err(_) => Self::Nothing,
            },
            CmpOp::Neq => match dict.try_binary_search(target)? {
                Ok(c) => Self::Neq(c),
                Err(_) => Self::AllValid,
            },
            CmpOp::Lt => range(0, dict.try_lower_bound(target, false)?),
            CmpOp::LtEq => range(0, dict.try_lower_bound(target, true)?),
            CmpOp::Gt => range(dict.try_lower_bound(target, true)?, n),
            CmpOp::GtEq => range(dict.try_lower_bound(target, false)?, n),
        }))
    }

    /// Reduce `value <op> y` on an integer dictionary (ascending values, so code order is
    /// value order) to a code test. Reads at most one dictionary block per bound.
    fn for_int_cmp(dict: &IntDictionary, op: CmpOp, y: i64) -> Result<Self, String> {
        let n = dict.len() as u32;
        let range = |start: u32, end: u32| Self::Range {
            start,
            end,
            negated: false,
        };
        Ok(match op {
            CmpOp::Eq => dict.search(y)?.map_or(Self::Nothing, Self::Eq),
            CmpOp::Neq => dict.search(y)?.map_or(Self::AllValid, Self::Neq),
            CmpOp::Lt => range(0, dict.lower_bound(y, false)?),
            CmpOp::LtEq => range(0, dict.lower_bound(y, true)?),
            CmpOp::Gt => range(dict.lower_bound(y, true)?, n),
            CmpOp::GtEq => range(dict.lower_bound(y, false)?, n),
        })
    }

    /// `lo <= value <= hi` (or its negation) on an integer dictionary.
    fn for_int_between(
        dict: &IntDictionary,
        lo: i64,
        hi: i64,
        negated: bool,
    ) -> Result<Self, String> {
        let start = dict.lower_bound(lo, false)?;
        let end = dict.lower_bound(hi, true)?.max(start);
        Ok(Self::Range {
            start,
            end,
            negated,
        })
    }

    #[inline]
    fn matches(self, code: u32) -> bool {
        match self {
            Self::Nothing => false,
            Self::AllValid => true,
            Self::Eq(c) => code == c,
            Self::Neq(c) => code != c,
            Self::Range {
                start,
                end,
                negated,
            } => (start <= code && code < end) != negated,
        }
    }
}

/// Per-code truth of one single-column conjunct on a dictionary column, as a bitset over
/// the part's codes plus whether a NULL row satisfies it. `None` when the conjunct cannot
/// be reduced to codes (other predicate kinds, or a `LIKE` without a prebuilt mask).
pub(crate) fn dict_leaf_mask(
    part: &PartReader,
    dict: &StringDictionary,
    pred: &NativePred,
) -> Result<Option<(DictMask, bool)>, String> {
    let n = dict.len();
    let words = n.div_ceil(64);
    let full = || {
        let mut m = vec![u64::MAX; words];
        if !n.is_multiple_of(64) {
            m[words - 1] = (1u64 << (n % 64)) - 1;
        }
        m
    };
    Ok(match pred {
        NativePred::IsNull { negated, .. } => Some(if *negated {
            (full(), false)
        } else {
            (vec![0u64; words], true)
        }),
        NativePred::Like {
            negated,
            dict_masks,
            ..
        } => {
            let Some(mask) = dict_masks.as_ref().and_then(|m| m.get(part)) else {
                return Ok(None);
            };
            if mask.len() != words {
                return Ok(None);
            }
            let mut m = mask.clone();
            if *negated {
                for (w, f) in m.iter_mut().zip(full()) {
                    *w = !*w & f;
                }
            }
            Some((m, false))
        }
        NativePred::Cmp {
            op,
            val: KeyValue::Utf8(target),
            ..
        } => {
            let Some(test) = CodeTest::for_cmp(dict, *op, target.as_bytes())? else {
                return Ok(None);
            };
            let mut m = vec![0u64; words];
            let set_range = |m: &mut DictMask, a: usize, b: usize| {
                for c in a..b {
                    m[c >> 6] |= 1u64 << (c & 63);
                }
            };
            match test {
                CodeTest::Nothing => {}
                CodeTest::AllValid => m = full(),
                CodeTest::Eq(c) => set_range(&mut m, c as usize, c as usize + 1),
                CodeTest::Neq(c) => {
                    m = full();
                    m[c as usize >> 6] &= !(1u64 << (c & 63));
                }
                CodeTest::Range {
                    start,
                    end,
                    negated,
                } => {
                    let (a, b) = (start as usize, (end as usize).min(n));
                    if negated {
                        set_range(&mut m, 0, a.min(n));
                        set_range(&mut m, b, n);
                    } else if a < b {
                        set_range(&mut m, a, b);
                    }
                }
            }
            Some((m, false))
        }
        _ => None,
    })
}

/// A granule whose rows can be filtered by dictionary code.
trait CodeRows {
    /// Append every valid row (restricted to `in_sel`) whose code satisfies `keep`.
    fn filter_rows(
        &self,
        in_sel: Option<&[u16]>,
        out: &mut Vec<u16>,
        keep: impl FnMut(u32) -> bool,
    );
    /// `true` when the granule has no NULL rows.
    fn null_free(&self) -> bool;
}

impl CodeRows for RawGranule<'_> {
    fn filter_rows(
        &self,
        in_sel: Option<&[u16]>,
        out: &mut Vec<u16>,
        keep: impl FnMut(u32) -> bool,
    ) {
        // A non-dictionary granule selects nothing.
        self.filter_dict_codes(in_sel, out, keep);
    }

    fn null_free(&self) -> bool {
        match self {
            RawGranule::Utf8Dict { valid, .. } | RawGranule::Utf8Dict32 { valid, .. } => {
                valid.is_none()
            }
            _ => false,
        }
    }
}

impl CodeRows for CodeGranule<'_> {
    fn filter_rows(
        &self,
        in_sel: Option<&[u16]>,
        out: &mut Vec<u16>,
        keep: impl FnMut(u32) -> bool,
    ) {
        self.filter(in_sel, out, keep);
    }

    fn null_free(&self) -> bool {
        !self.has_nulls()
    }
}

fn apply_code_test(
    raw: &impl CodeRows,
    test: CodeTest,
    in_sel: Selection,
    rows: usize,
) -> Selection {
    match test {
        CodeTest::Nothing => return Selection::None,
        // Every row of a NULL-free granule passes: keep the input selection as is.
        CodeTest::AllValid if raw.null_free() => return in_sel,
        _ => {}
    }
    let mut out = Vec::new();
    let sel = sel_slice(&in_sel);
    // One monomorphized row loop per test kind.
    match test {
        CodeTest::Nothing => {}
        CodeTest::AllValid => raw.filter_rows(sel, &mut out, |_| true),
        CodeTest::Eq(e) => raw.filter_rows(sel, &mut out, |c| c == e),
        CodeTest::Neq(e) => raw.filter_rows(sel, &mut out, |c| c != e),
        CodeTest::Range {
            start,
            end,
            negated,
        } => raw.filter_rows(sel, &mut out, |c| (start <= c && c < end) != negated),
    }
    vec_to_sel(out, rows)
}

/// The integer dictionary of `col` when it is `IntDictU16` / `IntDictU32`.
fn int_dict_of(part: &PartReader, col: usize) -> Result<Option<&IntDictionary>, String> {
    if !is_int_dict(part, col) {
        return Ok(None);
    }
    Ok(part.int_dict(col)?.map(|d| d.as_ref()))
}

#[inline]
fn sel_slice(sel: &Selection) -> Option<&[u16]> {
    match sel {
        Selection::Rows(v) => Some(v),
        _ => None,
    }
}

/// Query-local `LIKE` match masks over each part's string dictionary, keyed by the
/// `PartReader`'s address (stable while the query's `V2TableDesc` holds its `Arc`).
/// Built once per query before the scan, so the scan costs O(1) per row and no dictionary
/// is rescanned per granule. Never shared across queries.
#[derive(Default)]
pub(crate) struct DictLikeMasks {
    by_part: std::collections::HashMap<usize, DictMask>,
    /// Lazy leaves only: a superset of the matching codes from the token index (`.tidx`).
    /// Codes outside it cannot match, so resolving them needs no dictionary read.
    candidates_by_part: std::collections::HashMap<usize, DictMask>,
    /// Coarse summary of a sparse exact mask: bit `i` is set iff some code in
    /// `[256 * i, 256 * (i + 1))` is set in the mask. Small enough for L1, it rejects most
    /// codes before the (L2/L3-sized) exact mask is touched.
    coarse_by_part: std::collections::HashMap<usize, Vec<u64>>,
    /// Positive top-level conjunct leaves only: per-part granule keep-mask derived from the
    /// token index's codes (a granule whose codes cannot match is skipped by
    /// [`prune_granules_native`]). Never a false negative.
    granules_by_part: std::collections::HashMap<usize, Vec<bool>>,
}

impl std::fmt::Debug for DictLikeMasks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DictLikeMasks")
            .field("parts", &self.by_part.len())
            .finish()
    }
}

impl DictLikeMasks {
    #[inline]
    fn key(part: &PartReader) -> usize {
        part as *const PartReader as usize
    }

    #[inline]
    pub(crate) fn get(&self, part: &PartReader) -> Option<&DictMask> {
        self.by_part.get(&Self::key(part))
    }

    /// Coarse summary of [`Self::get`]'s mask, when it is sparse (see
    /// [`Self::coarse_by_part`]).
    #[inline]
    pub(crate) fn coarse(&self, part: &PartReader) -> Option<&[u64]> {
        self.coarse_by_part.get(&Self::key(part)).map(Vec::as_slice)
    }

    /// Candidate superset mask of a lazy leaf (see [`Self::candidates_by_part`]).
    #[inline]
    pub(crate) fn candidates(&self, part: &PartReader) -> Option<&DictMask> {
        self.candidates_by_part.get(&Self::key(part))
    }

    /// `true` when exact match masks exist (not only candidate supersets).
    #[inline]
    pub(crate) fn has_exact(&self) -> bool {
        !self.by_part.is_empty()
    }

    /// Granule keep-mask of `part` (see [`Self::granules_by_part`]).
    #[inline]
    pub(crate) fn granules(&self, part: &PartReader) -> Option<&[bool]> {
        self.granules_by_part
            .get(&Self::key(part))
            .map(Vec::as_slice)
    }
}

/// Most token-index codes for which a `LIKE` conjunct still derives a granule mask (each
/// code costs a granule-span lookup).
const GRANULE_MASK_MAX_CODES: usize = 32_768;

/// Bitset (`ndv` bits) with the given ascending `codes` set.
fn codes_to_mask(ndv: usize, codes: &[u32]) -> DictMask {
    let mut m = vec![0u64; ndv.div_ceil(64)];
    for &c in codes {
        m[c as usize >> 6] |= 1u64 << (c & 63);
    }
    m
}

/// Codes covered by one bit of a coarse mask ([`DictLikeMasks::coarse`]).
const COARSE_SHIFT: u32 = 8;

/// Coarse summary of `mask` (bit `i` = any of codes `i << COARSE_SHIFT ..` set), or `None`
/// when more than a quarter of its bits are set and the extra test would rarely reject.
fn coarse_mask(mask: &[u64]) -> Option<Vec<u64>> {
    const WORDS: usize = 1 << (COARSE_SHIFT - 6);
    let groups = mask.len().div_ceil(WORDS);
    let mut coarse = vec![0u64; groups.div_ceil(64)];
    for (g, ws) in mask.chunks(WORDS).enumerate() {
        if ws.iter().any(|&w| w != 0) {
            coarse[g >> 6] |= 1u64 << (g & 63);
        }
    }
    let set: usize = coarse.iter().map(|w| w.count_ones() as usize).sum();
    (set * 4 <= groups).then_some(coarse)
}

/// How one `(leaf, part)` mask is produced.
enum MaskPlan {
    /// Finished from the token index (no dictionary reads).
    Done(DictMask),
    /// Scan these dictionary blocks (all of them, or only those holding token-index
    /// candidates); entries of other blocks cannot match.
    Scan(Vec<usize>),
    /// Lazy leaf: attach only a candidate superset.
    Candidates(DictMask),
}

/// Consult the part's token index for `%needle%` (a token-table scan uses up to
/// `workers` threads).
fn token_lookup(
    part: &PartReader,
    col: usize,
    pattern: &LikePattern,
    workers: usize,
    fast_only: bool,
) -> Result<crate::format_v2::token_index::TokenMatch, String> {
    use crate::format_v2::token_index::TokenMatch;
    let LikePattern::Contains(needle) = pattern else {
        return Ok(TokenMatch::Fallback);
    };
    // A pure-letter needle gets an exact answer (worth a token-table scan); any other
    // needle only a candidate superset, which `fast_only` takes from binary search alone.
    let pure_letters = needle.iter().all(u8::is_ascii_alphabetic);
    match part.token_index(col)? {
        Some(t) if !needle.is_empty() && fast_only && !pure_letters => {
            Ok(t.lookup_bounded(needle)?.unwrap_or(TokenMatch::Fallback))
        }
        Some(t) if !needle.is_empty() => t.lookup_contains(needle, workers),
        _ => Ok(TokenMatch::Fallback),
    }
}

/// Granules of `part` that may hold a row matching a positive `LIKE` whose matching codes
/// are a subset of `codes`; `None` when nothing can be skipped (or too many codes).
fn like_granule_mask(
    part: &PartReader,
    col: usize,
    tm: &crate::format_v2::token_index::TokenMatch,
) -> Result<Option<Vec<bool>>, String> {
    use crate::format_v2::token_index::TokenMatch;
    let (TokenMatch::Exact(codes) | TokenMatch::Candidates(codes)) = tm else {
        return Ok(None);
    };
    if codes.len() > GRANULE_MASK_MAX_CODES {
        return Ok(None);
    }
    Ok(part
        .codes_to_granule_mask(col, codes)?
        .filter(|m| m.iter().any(|&keep| !keep)))
}

/// Plan the mask of one `(leaf, part)` from its token-index answer `tm`: `None` when a
/// lazy leaf gets nothing.
fn plan_like_mask(
    dict: &StringDictionary,
    tm: crate::format_v2::token_index::TokenMatch,
    lazy: bool,
) -> Option<MaskPlan> {
    use crate::format_v2::token_index::TokenMatch;
    let all_blocks = || MaskPlan::Scan((0..dict.num_blocks()).collect());
    match tm {
        TokenMatch::Exact(codes) => Some(MaskPlan::Done(codes_to_mask(dict.len(), &codes))),
        TokenMatch::Candidates(codes) if lazy => {
            Some(MaskPlan::Candidates(codes_to_mask(dict.len(), &codes)))
        }
        TokenMatch::Candidates(codes) => {
            let mut blocks: Vec<usize> = codes.iter().map(|&c| dict.block_of(c)).collect();
            blocks.dedup();
            Some(MaskPlan::Scan(blocks))
        }
        TokenMatch::Fallback if lazy => None,
        TokenMatch::Fallback => Some(all_blocks()),
    }
}

/// Dictionary blocks scanned per parallel task when building `LIKE` masks.
const DICT_MASK_BLOCKS: usize = 4;

/// Evaluate `pattern` on every entry of dictionary blocks `blocks`, returning match bits as
/// 64-bit words (bit `i` = code `first code of blocks.start + i`). Blocks are read through
/// the block cache (nothing pinned); `%needle%` scans each block's contiguous bytes in one
/// SIMD `memmem` pass instead of one search per entry. `finder` searches for
/// `pattern.needle()` (built once per worker and pattern, not per call).
pub(crate) fn like_match_words(
    dict: &StringDictionary,
    blocks: std::ops::Range<usize>,
    pattern: &LikePattern,
    finder: &memmem::Finder<'_>,
) -> Result<Vec<u64>, String> {
    if blocks.is_empty() {
        return Ok(Vec::new());
    }
    debug_assert_eq!(finder.needle(), pattern.needle());
    let start = dict.block_codes(blocks.start).start as usize;
    let end = dict.block_codes(blocks.end - 1).end as usize;
    let mut words = vec![0u64; (end - start).div_ceil(64)];
    let matcher = |s: &[u8]| match pattern {
        LikePattern::Contains(_) => finder.find(s).is_some(),
        LikePattern::Prefix(p) => s.starts_with(p),
        LikePattern::Suffix(x) => s.ends_with(x),
        LikePattern::Exact(e) => s == e.as_slice(),
    };
    for b in blocks {
        let blk = dict.load_block(b)?;
        let base = blk.first_code() as usize - start;
        let mut set = |i: usize| {
            let bit = base + i;
            words[bit >> 6] |= 1u64 << (bit & 63);
        };
        match pattern {
            LikePattern::Contains(_) => blk.for_each_containing(finder, set),
            _ => (0..blk.len())
                .filter(|&i| matcher(blk.entry(i)))
                .for_each(&mut set),
        }
    }
    Ok(words)
}

/// `(col, pattern, negated)` of every `LIKE` leaf, in tree order.
fn collect_like_leaves<'a>(pred: &'a NativePred, out: &mut Vec<(usize, &'a LikePattern, bool)>) {
    match pred {
        NativePred::And(l, r) | NativePred::Or(l, r) => {
            collect_like_leaves(l, out);
            collect_like_leaves(r, out);
        }
        NativePred::Not(inner) => collect_like_leaves(inner, out),
        NativePred::Like {
            col,
            pattern,
            negated,
            ..
        } => out.push((*col, pattern, *negated)),
        _ => {}
    }
}

/// Top-level `NOT LIKE` conjuncts that stay lazy (no prebuilt mask) because another
/// conjunct that is not a `NOT LIKE` narrows the rows first; identified by the address of
/// their pattern.
fn lazy_like_leaves(filter: &NativePred) -> Vec<*const LikePattern> {
    let mut conjuncts = Vec::new();
    split_conjuncts(filter, &mut conjuncts);
    let is_not_like = |p: &NativePred| matches!(p, NativePred::Like { negated: true, .. });
    if !conjuncts.iter().any(|p| !is_not_like(p)) {
        return Vec::new();
    }
    conjuncts
        .iter()
        .filter_map(|p| match p {
            NativePred::Like {
                pattern,
                negated: true,
                ..
            } => Some(pattern as *const LikePattern),
            _ => None,
        })
        .collect()
}

fn assign_like_masks(
    pred: &mut NativePred,
    masks: &mut std::vec::IntoIter<Option<std::sync::Arc<DictLikeMasks>>>,
) {
    match pred {
        NativePred::And(l, r) | NativePred::Or(l, r) => {
            assign_like_masks(l, masks);
            assign_like_masks(r, masks);
        }
        NativePred::Not(inner) => assign_like_masks(inner, masks),
        NativePred::Like { dict_masks, .. } => *dict_masks = masks.next().flatten(),
        _ => {}
    }
}

/// Precompute, once per query, the `LIKE` match mask of every dictionary-encoded part that
/// survives granule pruning, scanning large dictionaries in parallel chunks. Leaves on
/// plain-encoded parts are untouched (they keep the per-granule SIMD scan).
pub(crate) fn attach_dict_like_masks(
    filter: &mut NativePred,
    parts: &[std::sync::Arc<PartReader>],
    workers: usize,
) -> Result<(), String> {
    attach_like_masks(filter, parts, workers, false)
}

/// [`attach_dict_like_masks`] limited to what the token indexes (`.tidx`) answer: exact
/// masks and candidate supersets, never a dictionary scan. For scans that visit few rows
/// (bounded `ORDER BY ... LIMIT`), where resolving only the visited rows' entries beats
/// scanning whole dictionaries but a free exact mask still saves those reads.
pub(crate) fn attach_token_like_masks(
    filter: &mut NativePred,
    parts: &[std::sync::Arc<PartReader>],
    workers: usize,
) -> Result<(), String> {
    attach_like_masks(filter, parts, workers, true)
}

/// Shared body: `tidx_only` treats every leaf as lazy (see [`lazy_like_leaves`]).
fn attach_like_masks(
    filter: &mut NativePred,
    parts: &[std::sync::Arc<PartReader>],
    workers: usize,
    tidx_only: bool,
) -> Result<(), String> {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    };

    let mut leaves = Vec::new();
    collect_like_leaves(filter, &mut leaves);
    // Positive top-level conjuncts: only these may prune granules (a leaf under `OR` or
    // `NOT`, or a `NOT LIKE`, never restricts the rows on its own).
    let positive_top: Vec<*const LikePattern> = {
        let mut conjuncts = Vec::new();
        split_conjuncts(filter, &mut conjuncts);
        conjuncts
            .iter()
            .filter_map(|p| match p {
                NativePred::Like {
                    pattern,
                    negated: false,
                    ..
                } => Some(pattern as *const LikePattern),
                _ => None,
            })
            .collect()
    };
    let prunes_granules: Vec<bool> = leaves
        .iter()
        .map(|(_, pat, _)| positive_top.contains(&(*pat as *const LikePattern)))
        .collect();
    let lazy = lazy_like_leaves(filter);
    let lazy_leaf: Vec<bool> = leaves
        .iter()
        .map(|(_, pat, _)| tidx_only || lazy.contains(&(*pat as *const LikePattern)))
        .collect();
    // A lazy `NOT LIKE` keeps most rows, so a token-table scan that can only yield a
    // candidate superset rarely pays off: it takes those from binary search alone
    // (exact / prefix tokens; see [`token_lookup`]).
    let fast_only: Vec<bool> = leaves
        .iter()
        .zip(&lazy_leaf)
        .map(|(&(_, _, negated), &lazy)| lazy && negated)
        .collect();
    // Lazy leaves still consult token indexes: an exact answer costs no dictionary read.
    let any_dict = leaves.iter().any(|&(col, _, _)| {
        parts
            .iter()
            .any(|p| is_dict_encoding(p.meta().columns[col].encoding))
    });
    if !any_dict {
        return Ok(());
    }

    // Phase 1 (parallel over parts): prune, load the dictionaries, and plan each mask from
    // the token index when the part has one.
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let next = AtomicUsize::new(0);
    let filter_ref: &NativePred = filter;
    // Token-table scans of one part share the workers left over by the part-level split.
    let lookup_workers = (workers / parts.len().max(1)).max(1);
    let granule_masks: Mutex<Vec<(usize, usize, Vec<bool>)>> = Mutex::new(Vec::new());
    let mut loaded: Vec<(usize, usize, Arc<StringDictionary>, MaskPlan)> =
        crate::exec_v2::pool::run_parallel(workers.min(parts.len()), |_| {
            let mut local = Vec::new();
            loop {
                let p = next.fetch_add(1, Ordering::Relaxed);
                if p >= parts.len() {
                    break;
                }
                let part = &parts[p];
                let res = (|| -> Result<(), String> {
                    if prune_granules_native(part, Some(filter_ref))?.is_empty() {
                        return Ok(());
                    }
                    for (li, &(col, pattern, _)) in leaves.iter().enumerate() {
                        let Some(d) = part.dict(col)? else {
                            continue;
                        };
                        let tm = token_lookup(part, col, pattern, lookup_workers, fast_only[li])?;
                        if prunes_granules[li] {
                            if let Some(m) = like_granule_mask(part, col, &tm)? {
                                granule_masks.lock().unwrap().push((li, p, m));
                            }
                        }
                        if let Some(plan) = plan_like_mask(d, tm, lazy_leaf[li]) {
                            local.push((li, p, d.clone(), plan));
                        }
                    }
                    Ok(())
                })();
                if let Err(e) = res {
                    first_err.lock().unwrap().get_or_insert(e);
                    break;
                }
            }
            local
        })
        .into_iter()
        .flatten()
        .collect();
    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    // Phase 2 (parallel over dictionary block groups): evaluate each pattern once per entry
    // of the planned blocks.
    let tasks: Vec<(usize, &[usize])> = loaded
        .iter()
        .enumerate()
        .flat_map(|(i, (_, _, _, plan))| {
            let blocks: &[usize] = match plan {
                MaskPlan::Scan(b) => b,
                _ => &[],
            };
            blocks.chunks(DICT_MASK_BLOCKS).map(move |c| (i, c))
        })
        .collect();
    let next = AtomicUsize::new(0);
    let first_err: Mutex<Option<String>> = Mutex::new(None);
    let chunks: Vec<(usize, usize, Vec<u64>)> =
        crate::exec_v2::pool::run_parallel(workers.min(tasks.len()).max(1), |_| {
            let mut local = Vec::new();
            // One finder per pattern for this worker's whole run.
            let mut finders: Vec<Option<memmem::Finder<'_>>> =
                (0..leaves.len()).map(|_| None).collect();
            loop {
                let t = next.fetch_add(1, Ordering::Relaxed);
                if t >= tasks.len() {
                    break;
                }
                let (i, blocks) = tasks[t];
                let (li, _, ref dict, _) = loaded[i];
                let pattern = leaves[li].1;
                let finder =
                    finders[li].get_or_insert_with(|| memmem::Finder::new(pattern.needle()));
                for &b in blocks {
                    match like_match_words(dict, b..b + 1, pattern, finder) {
                        Ok(words) => {
                            let first_code = dict.block_codes(b).start as usize;
                            local.push((i, first_code / 64, words));
                        }
                        Err(e) => {
                            first_err.lock().unwrap().get_or_insert(e);
                            return local;
                        }
                    }
                }
            }
            local
        })
        .into_iter()
        .flatten()
        .collect();
    if let Some(e) = first_err.into_inner().unwrap() {
        return Err(e);
    }

    // Phase 3: stitch block words into per-(leaf, part) masks and attach them to the leaves.
    // Block starts are multiples of 64 codes, so block words never overlap.
    for (_, _, d, plan) in loaded.iter_mut() {
        if matches!(plan, MaskPlan::Scan(_)) {
            *plan = MaskPlan::Done(vec![0u64; d.len().div_ceil(64)]);
        }
    }
    for (i, word_off, words) in chunks {
        if let MaskPlan::Done(mask) = &mut loaded[i].3 {
            mask[word_off..word_off + words.len()].copy_from_slice(&words);
        }
    }
    let mut per_leaf: Vec<DictLikeMasks> =
        leaves.iter().map(|_| DictLikeMasks::default()).collect();
    for (li, p, _, plan) in loaded {
        let key = DictLikeMasks::key(&parts[p]);
        match plan {
            MaskPlan::Done(mask) => {
                if let Some(c) = coarse_mask(&mask) {
                    per_leaf[li].coarse_by_part.insert(key, c);
                }
                per_leaf[li].by_part.insert(key, mask);
            }
            MaskPlan::Candidates(mask) => {
                per_leaf[li].candidates_by_part.insert(key, mask);
            }
            MaskPlan::Scan(_) => unreachable!("scan plans are finished above"),
        }
    }
    for (li, p, m) in granule_masks.into_inner().unwrap() {
        per_leaf[li]
            .granules_by_part
            .insert(DictLikeMasks::key(&parts[p]), m);
    }
    let attached: Vec<Option<Arc<DictLikeMasks>>> = per_leaf
        .into_iter()
        .map(|m| {
            (!m.by_part.is_empty()
                || !m.candidates_by_part.is_empty()
                || !m.granules_by_part.is_empty())
            .then(|| Arc::new(m))
        })
        .collect();
    drop(leaves);
    assign_like_masks(filter, &mut attached.into_iter());
    Ok(())
}

/// `LIKE` on the selected non-NULL rows of a dictionary granule without a prebuilt mask:
/// each distinct code among them is resolved once, in ascending order through a block
/// cursor (each touched dictionary block is read once, nothing pinned). Appends matching
/// rows (non-matching when `negated`) in ascending order.
fn like_selected_rows(
    raw: &RawGranule<'_>,
    dict: &StringDictionary,
    candidates: Option<&DictMask>,
    sel: &Selection,
    pattern: &LikePattern,
    negated: bool,
    out: &mut Vec<u16>,
) -> Result<(), String> {
    let start = out.len();
    let mut by_code: Vec<(u32, u16)> = Vec::new();
    match candidates {
        // Codes outside the token-index superset cannot match: their rows are decided
        // without a dictionary read, and only candidate rows resolve their entries.
        Some(m) => {
            let mut valid_rows = Vec::new();
            raw.filter_dict_codes(sel_slice(sel), &mut valid_rows, |_| true);
            for r in valid_rows {
                let code = raw.dict_code(r as usize).unwrap_or(0);
                if bit_is_set_u64(m, code) {
                    by_code.push((code, r));
                } else if negated {
                    out.push(r);
                }
            }
        }
        None => {
            let mut valid_rows = Vec::new();
            raw.filter_dict_codes(sel_slice(sel), &mut valid_rows, |_| true);
            by_code = valid_rows
                .into_iter()
                .map(|r| (raw.dict_code(r as usize).unwrap_or(0), r))
                .collect();
        }
    }
    by_code.sort_unstable();
    let matcher = pattern.matcher();
    let mut cursor = crate::format_v2::dict::DictBlockCursor::new(dict);
    let mut last: Option<(u32, bool)> = None;
    for (code, r) in by_code {
        let hit = match last {
            Some((c, hit)) if c == code => hit,
            _ => {
                let hit = matcher(cursor.get(code)?);
                last = Some((code, hit));
                hit
            }
        };
        if hit != negated {
            out.push(r);
        }
    }
    out[start..].sort_unstable();
    Ok(())
}

pub(crate) use lamina_core::filter_zm::Selection;

/// Flatten top-level `AND` conjunctions and order fixed-width / dictionary predicates
/// before plain-string `LIKE` predicates (late materialization).
pub(crate) fn split_conjuncts<'a>(pred: &'a NativePred, out: &mut Vec<&'a NativePred>) {
    match pred {
        NativePred::And(l, r) => {
            split_conjuncts(l, out);
            split_conjuncts(r, out);
        }
        other => out.push(other),
    }
}

/// The `.nemp` bitmask that answers `pred` exactly, with `true` for `col <> ''` and `false`
/// for `col = ''`. NULL rows never satisfy `col <> ''` and have a clear bit, so that test is
/// Evaluation rank of a conjunct (lower runs first, so cheap tests narrow the rows that
/// costlier ones see): fixed-width tests, then dictionary code comparisons, then a
/// dictionary `LIKE` with a prebuilt mask (one bitset probe per row), then tests that read
/// string bytes.
pub(crate) fn pred_cost(pred: &NativePred, part: &PartReader) -> u8 {
    let is_dict = |col: usize| is_dict_encoding(part.meta().columns[col].encoding);
    match pred {
        NativePred::Unknown => 0,
        NativePred::Cmp { col, op, .. } => {
            let cm = &part.meta().columns[*col];
            if cm.col_type.is_fixed_width() {
                0
            } else if is_dict(*col) {
                // Inequality typically keeps more rows than equality/range comparisons on a
                // dictionary column, so it runs after more selective dictionary tests.
                if *op == CmpOp::Neq {
                    3
                } else {
                    2
                }
            } else {
                5
            }
        }
        NativePred::Between { col, .. } | NativePred::IsNull { col, .. } => {
            let cm = &part.meta().columns[*col];
            if cm.col_type.is_fixed_width() {
                0
            } else if is_dict(*col) {
                2
            } else {
                5
            }
        }
        NativePred::InList { col, .. } => {
            if part.meta().columns[*col].col_type.is_fixed_width() {
                1
            } else {
                5
            }
        }
        NativePred::Like {
            col,
            dict_masks,
            negated,
            ..
        } => {
            // A prebuilt dictionary mask makes `LIKE` an O(1) code test; use its precomputed
            // coarse sparsity summary (`coarse(part).is_some()` => <25% codes match) to rank
            // selective masks ahead of broader dictionary predicates.
            let exact = is_dict(*col) && dict_masks.as_ref().is_some_and(|m| m.has_exact());
            let sparse = exact
                && dict_masks
                    .as_ref()
                    .is_some_and(|m| m.coarse(part).is_some());
            let superset = is_dict(*col)
                && dict_masks
                    .as_ref()
                    .is_some_and(|m| m.candidates(part).is_some());
            match (exact, sparse, superset, *negated) {
                (true, true, _, false) => 2,
                (true, false, _, false) => 3,
                (true, false, _, true) => 2,
                (true, true, _, true) => 4,
                (false, _, _, false) => 6,
                (false, _, true, true) => 7,
                (false, _, false, true) => 8,
            }
        }
        _ => 9,
    }
}

fn bounds_contradict(
    ct: ColType,
    is_bpchar: bool,
    lv: &KeyValue,
    l_inc: bool,
    hv: &KeyValue,
    h_inc: bool,
) -> bool {
    match ct {
        ColType::F64 => {
            if let (KeyValue::F64(l), KeyValue::F64(h)) = (lv, hv) {
                if !l.is_nan() && !h.is_nan() {
                    return *l > *h || (*l == *h && (!l_inc || !h_inc));
                }
            }
            false
        }
        ColType::Utf8 => {
            if let (KeyValue::Utf8(l), KeyValue::Utf8(h)) = (lv, hv) {
                let lb = if is_bpchar {
                    trim_bpchar_bytes(l.as_bytes())
                } else {
                    l.as_bytes()
                };
                let hb = if is_bpchar {
                    trim_bpchar_bytes(h.as_bytes())
                } else {
                    h.as_bytes()
                };
                return lb > hb || (lb == hb && (!l_inc || !h_inc));
            }
            false
        }
        _ => {
            if let (Some(l), Some(h)) = (lv.to_raw_i64(), hv.to_raw_i64()) {
                return l > h || (l == h && (!l_inc || !h_inc));
            }
            false
        }
    }
}

/// Prune granules of `part` using `primary.idx` + `.mm` zone maps.
/// Conservative: never returns a false negative.
pub(crate) fn prune_granules_native(
    part: &PartReader,
    pred: Option<&NativePred>,
) -> Result<Vec<usize>, String> {
    let meta = part.meta();
    let num_granules = meta.granule_count as usize;
    if num_granules == 0 {
        return Ok(Vec::new());
    }
    let Some(pred) = pred else {
        return Ok((0..num_granules).collect());
    };

    let mut conjuncts = Vec::new();
    split_conjuncts(pred, &mut conjuncts);

    // 0. Cross-conjunct range emptiness check per column (e.g. `x > 100 AND x < 50`,
    // `x = 1 AND x = 2`, `x BETWEEN 10 AND 20 AND x < 5`).
    let mut col_lowers: BTreeMap<usize, Vec<(&KeyValue, bool)>> = BTreeMap::new();
    let mut col_uppers: BTreeMap<usize, Vec<(&KeyValue, bool)>> = BTreeMap::new();
    for c in &conjuncts {
        match c {
            NativePred::Unknown => return Ok(Vec::new()),
            NativePred::Cmp { col, op, val } => match op {
                CmpOp::Eq => {
                    col_lowers.entry(*col).or_default().push((val, true));
                    col_uppers.entry(*col).or_default().push((val, true));
                }
                CmpOp::Gt => col_lowers.entry(*col).or_default().push((val, false)),
                CmpOp::GtEq => col_lowers.entry(*col).or_default().push((val, true)),
                CmpOp::Lt => col_uppers.entry(*col).or_default().push((val, false)),
                CmpOp::LtEq => col_uppers.entry(*col).or_default().push((val, true)),
                CmpOp::Neq => {}
            },
            NativePred::Between {
                col,
                lo,
                hi,
                negated: false,
            } => {
                col_lowers.entry(*col).or_default().push((lo, true));
                col_uppers.entry(*col).or_default().push((hi, true));
            }
            _ => {}
        }
    }
    for (&col, lowers) in &col_lowers {
        if let Some(uppers) = col_uppers.get(&col) {
            if col < meta.columns.len() {
                let cm = &meta.columns[col];
                let ct = cm.col_type;
                let is_bpchar = cm.pg_oid == 1042;
                for &(lv, l_inc) in lowers {
                    for &(hv, h_inc) in uppers {
                        if bounds_contradict(ct, is_bpchar, lv, l_inc, hv, h_inc) {
                            return Ok(Vec::new());
                        }
                    }
                }
            }
        }
    }

    // 1. Primary-key equality prefix binary search.
    let mut eq_map: BTreeMap<usize, &KeyValue> = BTreeMap::new();
    for c in &conjuncts {
        if let NativePred::Cmp {
            col,
            op: CmpOp::Eq,
            val,
        } = c
        {
            eq_map.insert(*col, val);
        }
    }
    let (mut lo, mut hi) = (0usize, num_granules);
    if !meta.sort_keys.is_empty() && !eq_map.is_empty() {
        let mut prefix = Vec::new();
        for &sk in &meta.sort_keys {
            if let Some(kv) = eq_map.get(&sk) {
                prefix.push((*kv).clone());
            } else {
                break;
            }
        }
        if !prefix.is_empty() {
            if let Some(pk_idx) = part.primary_index()? {
                let key_is_bpchar: Vec<bool> = meta
                    .sort_keys
                    .iter()
                    .take(prefix.len())
                    .map(|&sk| meta.columns[sk].pg_oid == 1042)
                    .collect();
                let (plo, phi) = pk_idx.range_for_prefix_typed(&prefix, &key_is_bpchar);
                lo = lo.max(plo);
                hi = hi.min(phi);
            }
        }
    }
    if lo >= hi {
        return Ok(Vec::new());
    }

    // 2. Per-granule zone-map pruning across all conjuncts.
    let mut surviving: Vec<usize> = (lo..hi).collect();
    for c in &conjuncts {
        match c {
            NativePred::Unknown => {
                surviving.clear();
            }
            NativePred::Cmp { col, op, val } => {
                let zm = part.zone_maps(*col)?;
                let cm = &meta.columns[*col];
                let ct = cm.col_type;
                let is_bpchar = cm.pg_oid == 1042;
                surviving.retain(|&g| {
                    let g_rows = meta.granule_row_count(g);
                    match op {
                        CmpOp::Eq => zm.may_match_eq_typed(ct, is_bpchar, g, val, g_rows),
                        CmpOp::Gt => zm.may_match_range_typed(
                            ct,
                            is_bpchar,
                            g,
                            Some((val, false)),
                            None,
                            g_rows,
                        ),
                        CmpOp::GtEq => zm.may_match_range_typed(
                            ct,
                            is_bpchar,
                            g,
                            Some((val, true)),
                            None,
                            g_rows,
                        ),
                        CmpOp::Lt => zm.may_match_range_typed(
                            ct,
                            is_bpchar,
                            g,
                            None,
                            Some((val, false)),
                            g_rows,
                        ),
                        CmpOp::LtEq => zm.may_match_range_typed(
                            ct,
                            is_bpchar,
                            g,
                            None,
                            Some((val, true)),
                            g_rows,
                        ),
                        CmpOp::Neq => {
                            // Prune granule if every row is null OR min == max == val!
                            may_match_neq(zm, ct, is_bpchar, g, val, g_rows)
                        }
                    }
                });
            }
            NativePred::Between {
                col,
                lo,
                hi,
                negated: false,
            } => {
                let zm = part.zone_maps(*col)?;
                let cm = &meta.columns[*col];
                let ct = cm.col_type;
                let is_bpchar = cm.pg_oid == 1042;
                surviving.retain(|&g| {
                    let g_rows = meta.granule_row_count(g);
                    zm.may_match_range_typed(
                        ct,
                        is_bpchar,
                        g,
                        Some((lo, true)),
                        Some((hi, true)),
                        g_rows,
                    )
                });
            }
            NativePred::InList {
                col,
                vals,
                negated,
                has_null,
            } => {
                if *has_null && *negated {
                    surviving.clear();
                } else if !*negated {
                    if vals.is_empty() {
                        surviving.clear();
                    } else {
                        let zm = part.zone_maps(*col)?;
                        let cm = &meta.columns[*col];
                        let ct = cm.col_type;
                        let is_bpchar = cm.pg_oid == 1042;
                        surviving.retain(|&g| {
                            let g_rows = meta.granule_row_count(g);
                            vals.iter()
                                .any(|v| zm.may_match_eq_typed(ct, is_bpchar, g, v, g_rows))
                        });
                    }
                }
            }
            NativePred::IsNull { col, negated } => {
                let zm = part.zone_maps(*col)?;
                surviving.retain(|&g| {
                    let g_rows = meta.granule_row_count(g) as u32;
                    let nc = match zm {
                        ColumnZoneMaps::Fixed(v) => v[g].null_count,
                        ColumnZoneMaps::Utf8(v) => v[g].null_count,
                    };
                    if *negated {
                        nc < g_rows
                    } else {
                        nc > 0
                    }
                });
            }
            NativePred::Like {
                col,
                pattern,
                negated: false,
                dict_masks,
            } => {
                // Granules holding none of the token index's matching codes.
                if let Some(keep) = dict_masks.as_ref().and_then(|m| m.granules(part)) {
                    surviving.retain(|&g| keep.get(g).copied().unwrap_or(true));
                }
                let needle = match pattern {
                    LikePattern::Contains(n)
                    | LikePattern::Prefix(n)
                    | LikePattern::Suffix(n)
                    | LikePattern::Exact(n) => n.as_slice(),
                };
                if needle.len() >= 3 {
                    if let Some(bf_all) = part.bloom_filters(*col)? {
                        let stride = crate::format_v2::BLOOM_BYTES_PER_GRANULE;
                        surviving.retain(|&g| {
                            let off = g * stride;
                            if off + stride <= bf_all.len() {
                                crate::format_v2::index::trigram_bloom_may_contain(
                                    &bf_all[off..off + stride],
                                    needle,
                                )
                            } else {
                                true
                            }
                        });
                    }
                }
            }
            NativePred::Not(inner) => {
                let sub = prune_granules_native(part, Some(&inner.clone().negated()))?;
                surviving.retain(|g| sub.binary_search(g).is_ok());
            }
            _ => {}
        }
        if surviving.is_empty() {
            break;
        }
    }
    Ok(surviving)
}

fn may_match_neq(
    zm: &ColumnZoneMaps,
    ct: ColType,
    is_bpchar: bool,
    g: usize,
    val: &KeyValue,
    g_rows: usize,
) -> bool {
    match (zm, val) {
        (ColumnZoneMaps::Utf8(v), KeyValue::Utf8(s)) if is_bpchar => {
            if g >= v.len() {
                return true;
            }
            let e = v[g];
            if e.null_count as usize >= g_rows {
                return false;
            }
            if let Some(max_b) = e.max_bytes() {
                // Do NOT trim `max_b` for bpchar: `writer.rs` already trimmed `max_s` before
                // building `StringZoneMap`, and prefix increment can turn `0x1F` into `0x20`.
                let (min_b, sb) = (
                    trim_bpchar_bytes(e.min_bytes()),
                    trim_bpchar_bytes(s.as_bytes()),
                );
                if min_b == sb && max_b == sb {
                    return false;
                }
            }
            true
        }
        _ => lamina_core::filter_zm::may_match_neq(zm, ct, g, val, g_rows),
    }
}

/// Evaluate a single `NativePred` on granule `g` of `part`, refining `in_sel`.
pub(crate) fn eval_pred_on_granule(
    part: &PartReader,
    cursors: &mut BTreeMap<usize, RawBlockCursor>,
    g: usize,
    rows: usize,
    pred: &NativePred,
    in_sel: Selection,
) -> Result<Selection, String> {
    if in_sel.is_empty() {
        return Ok(Selection::None);
    }
    match pred {
        NativePred::Unknown => Ok(Selection::None),
        NativePred::And(l, r) => {
            let s1 = eval_pred_on_granule(part, cursors, g, rows, l, in_sel)?;
            eval_pred_on_granule(part, cursors, g, rows, r, s1)
        }
        NativePred::Or(l, r) => {
            let s1 = eval_pred_on_granule(part, cursors, g, rows, l, in_sel.clone())?;
            if matches!(s1, Selection::All) {
                return Ok(Selection::All);
            }
            let s2 = eval_pred_on_granule(part, cursors, g, rows, r, in_sel)?;
            Ok(union_selection(s1, s2))
        }
        NativePred::Not(inner) => {
            let neg = inner.clone().negated();
            eval_pred_on_granule(part, cursors, g, rows, &neg, in_sel)
        }
        NativePred::Cmp { col, op, val } => {
            let is_bpchar = part.meta().columns[*col].pg_oid == 1042;
            // Fast path 1: `col <> ''` on Utf8Plain / Utf8Dict (never for bpchar where '    ' == '')!
            if *op == CmpOp::Neq && !is_bpchar {
                if let KeyValue::Utf8(ref target) = val {
                    if target.is_empty() {
                        let cm = &part.meta().columns[*col];
                        if cm.col_type == ColType::Utf8 && !cm.has_nulls {
                            if let Ok(ColumnZoneMaps::Utf8(zm_vec)) = part.zone_maps(*col) {
                                if !zm_vec[g].has_empty() {
                                    return Ok(in_sel);
                                }
                            }
                            if cm.encoding == crate::format_v2::ColEncoding::Plain
                                && matches!(in_sel, Selection::All)
                            {
                                if !cursors.contains_key(col) {
                                    cursors.insert(*col, RawBlockCursor::open(part, *col)?);
                                }
                                let marks = part.marks(*col)?;
                                let cur = cursors.get_mut(col).unwrap();
                                let (st, en) = cur.load_granule(marks, g)?;
                                let mut out = Vec::new();
                                if cur.scan_nonempty_varint(st, en, rows, &mut out) {
                                    return Ok(vec_to_sel(out, rows));
                                }
                            }
                        }
                    }
                }
            }

            // Integer dictionaries compare codes: one search per bound, no value expansion.
            if let (Some(dict), Some(y)) = (int_dict_of(part, *col)?, val.to_raw_i64()) {
                let test = CodeTest::for_int_cmp(dict, *op, y)?;
                if test == CodeTest::Nothing {
                    return Ok(Selection::None);
                }
                let codes = decode_codes(part, cursors, *col, g, rows)?;
                return Ok(apply_code_test(&codes, test, in_sel, rows));
            }

            let raw = decode_col(part, cursors, *col, g, rows)?;
            let mut out = Vec::new();

            // Fast path 2: dictionary columns compare codes, never strings (skip for bpchar
            // whose blank-insensitive comparison trims trailing spaces).
            if !is_bpchar {
                if let (Some(dict), KeyValue::Utf8(target)) = (raw.dict(), val) {
                    if let Some(test) = CodeTest::for_cmp(dict, *op, target.as_bytes())? {
                        return Ok(apply_code_test(&raw, test, in_sel, rows));
                    }
                }
            }

            // Fast path 3: Direct typed slice comparison for null-free fixed-width columns!
            match (&raw, *op, val) {
                (
                    RawGranule::I16 {
                        valid: None, bytes, ..
                    },
                    op,
                    val,
                ) => {
                    if let Some(yv) = val.to_raw_i64() {
                        let y = yv as i16;
                        if y as i64 == yv {
                            filter_i16_slice(bytes, op, y, &in_sel, &mut out);
                            return Ok(vec_to_sel(out, rows));
                        }
                    }
                }
                (
                    RawGranule::I32 {
                        valid: None, bytes, ..
                    }
                    | RawGranule::Date32 {
                        valid: None, bytes, ..
                    },
                    op,
                    val,
                ) => {
                    if let Some(yv) = val.to_raw_i64() {
                        let y = yv as i32;
                        if y as i64 == yv {
                            filter_i32_slice(bytes, op, y, &in_sel, &mut out);
                            return Ok(vec_to_sel(out, rows));
                        }
                    }
                }
                (
                    RawGranule::I64 {
                        valid: None, bytes, ..
                    }
                    | RawGranule::TsMicro {
                        valid: None, bytes, ..
                    },
                    op,
                    val,
                ) => {
                    if let Some(y) = val.to_raw_i64() {
                        filter_i64_slice(bytes, op, y, &in_sel, &mut out);
                        return Ok(vec_to_sel(out, rows));
                    }
                }
                _ => {}
            }

            let check = |r: usize| -> bool {
                match raw {
                    RawGranule::Utf8Plain { .. }
                    | RawGranule::Utf8Dict { .. }
                    | RawGranule::Utf8Dict32 { .. } => {
                        let Some(b) = raw.get_str_bytes(r) else {
                            return false;
                        };
                        let KeyValue::Utf8(ref target) = val else {
                            return false;
                        };
                        let (rb, tb) = if is_bpchar {
                            (trim_bpchar_bytes(b), trim_bpchar_bytes(target.as_bytes()))
                        } else {
                            (b, target.as_bytes())
                        };
                        cmp_ord(rb.cmp(tb), *op)
                    }
                    RawGranule::F64 { .. } => {
                        let Some(x) = raw.get_f64(r) else {
                            return false;
                        };
                        let KeyValue::F64(y) = val else {
                            return false;
                        };
                        cmp_ord(pg_f64_cmp(x, *y), *op)
                    }
                    _ => {
                        let Some(x) = raw.get_i64(r) else {
                            return false;
                        };
                        let Some(y) = val.to_raw_i64() else {
                            return false;
                        };
                        cmp_ord(x.cmp(&y), *op)
                    }
                }
            };
            filter_rows(rows, &in_sel, check, &mut out);
            Ok(vec_to_sel(out, rows))
        }
        NativePred::Between {
            col,
            lo,
            hi,
            negated,
        } => {
            let is_bpchar = part.meta().columns[*col].pg_oid == 1042;
            if let (Some(dict), Some(l), Some(h)) =
                (int_dict_of(part, *col)?, lo.to_raw_i64(), hi.to_raw_i64())
            {
                let test = CodeTest::for_int_between(dict, l, h, *negated)?;
                let codes = decode_codes(part, cursors, *col, g, rows)?;
                return Ok(apply_code_test(&codes, test, in_sel, rows));
            }
            let raw = decode_col(part, cursors, *col, g, rows)?;
            if !is_bpchar {
                if let (Some(dict), KeyValue::Utf8(l), KeyValue::Utf8(h)) = (raw.dict(), lo, hi) {
                    if dict.is_sorted() {
                        let start = dict.try_lower_bound(l.as_bytes(), false)?;
                        let end = dict.try_lower_bound(h.as_bytes(), true)?;
                        let test = CodeTest::Range {
                            start,
                            end: end.max(start),
                            negated: *negated,
                        };
                        return Ok(apply_code_test(&raw, test, in_sel, rows));
                    }
                }
            }
            let mut out = Vec::new();
            let check = |r: usize| -> bool {
                let inside = match raw {
                    RawGranule::Utf8Plain { .. }
                    | RawGranule::Utf8Dict { .. }
                    | RawGranule::Utf8Dict32 { .. } => {
                        let Some(b) = raw.get_str_bytes(r) else {
                            return false;
                        };
                        let (KeyValue::Utf8(l), KeyValue::Utf8(h)) = (lo, hi) else {
                            return false;
                        };
                        let (rb, lb, hb) = if is_bpchar {
                            (
                                trim_bpchar_bytes(b),
                                trim_bpchar_bytes(l.as_bytes()),
                                trim_bpchar_bytes(h.as_bytes()),
                            )
                        } else {
                            (b, l.as_bytes(), h.as_bytes())
                        };
                        rb >= lb && rb <= hb
                    }
                    RawGranule::F64 { .. } => {
                        let Some(x) = raw.get_f64(r) else {
                            return false;
                        };
                        let (KeyValue::F64(l), KeyValue::F64(h)) = (lo, hi) else {
                            return false;
                        };
                        pg_f64_cmp(x, *l) != std::cmp::Ordering::Less
                            && pg_f64_cmp(x, *h) != std::cmp::Ordering::Greater
                    }
                    _ => {
                        let Some(x) = raw.get_i64(r) else {
                            return false;
                        };
                        let (Some(l), Some(h)) = (lo.to_raw_i64(), hi.to_raw_i64()) else {
                            return false;
                        };
                        x >= l && x <= h
                    }
                };
                inside != *negated
            };
            filter_rows(rows, &in_sel, check, &mut out);
            Ok(vec_to_sel(out, rows))
        }
        NativePred::InList {
            col,
            vals,
            negated,
            has_null,
        } => {
            if (*has_null && *negated) || vals.is_empty() {
                return Ok(Selection::None);
            }
            let is_bpchar = part.meta().columns[*col].pg_oid == 1042;
            if let Some(dict) = int_dict_of(part, *col)? {
                // Values with no integer form match no row (as in the row-wise test).
                let mut codes: Vec<u32> = Vec::with_capacity(vals.len());
                for y in vals.iter().filter_map(KeyValue::to_raw_i64) {
                    if let Ok(c) = dict.search(y)? {
                        codes.push(c);
                    }
                }
                if codes.is_empty() && !*negated {
                    return Ok(Selection::None);
                }
                codes.sort_unstable();
                codes.dedup();
                let granule = decode_codes(part, cursors, *col, g, rows)?;
                let mut out = Vec::new();
                granule.filter(sel_slice(&in_sel), &mut out, |c| {
                    codes.binary_search(&c).is_ok() != *negated
                });
                return Ok(vec_to_sel(out, rows));
            }
            let raw = decode_col(part, cursors, *col, g, rows)?;
            let mut out = Vec::new();
            if let Some(dict) = (!is_bpchar)
                .then(|| raw.dict())
                .flatten()
                .filter(|d| d.is_sorted())
            {
                let mut codes: Vec<u32> = Vec::with_capacity(vals.len());
                for v in vals {
                    if let KeyValue::Utf8(s) = v {
                        if let Ok(c) = dict.try_binary_search(s.as_bytes())? {
                            codes.push(c);
                        }
                    }
                }
                codes.sort_unstable();
                raw.filter_dict_codes(sel_slice(&in_sel), &mut out, |c| {
                    codes.binary_search(&c).is_ok() != *negated
                });
                return Ok(vec_to_sel(out, rows));
            }
            let check = |r: usize| -> bool {
                let matched = match raw {
                    RawGranule::Utf8Plain { .. }
                    | RawGranule::Utf8Dict { .. }
                    | RawGranule::Utf8Dict32 { .. } => {
                        let Some(b) = raw.get_str_bytes(r) else {
                            return false;
                        };
                        let rb = if is_bpchar { trim_bpchar_bytes(b) } else { b };
                        vals.iter().any(|v| {
                            matches!(v, KeyValue::Utf8(s) if (if is_bpchar { trim_bpchar_bytes(s.as_bytes()) } else { s.as_bytes() }) == rb)
                        })
                    }
                    RawGranule::F64 { .. } => {
                        let Some(x) = raw.get_f64(r) else {
                            return false;
                        };
                        vals.iter().any(|v| {
                            matches!(v, KeyValue::F64(y) if pg_f64_cmp(x, *y) == std::cmp::Ordering::Equal)
                        })
                    }
                    _ => {
                        let Some(x) = raw.get_i64(r) else {
                            return false;
                        };
                        vals.iter().any(|v| v.to_raw_i64() == Some(x))
                    }
                };
                matched != *negated
            };
            filter_rows(rows, &in_sel, check, &mut out);
            Ok(vec_to_sel(out, rows))
        }
        NativePred::IsNull { col, negated } => {
            if is_int_dict(part, *col) {
                let codes = decode_codes(part, cursors, *col, g, rows)?;
                let mut out = Vec::new();
                filter_rows(rows, &in_sel, |r| codes.is_valid(r) == *negated, &mut out);
                return Ok(vec_to_sel(out, rows));
            }
            let raw = decode_col(part, cursors, *col, g, rows)?;
            let mut out = Vec::new();
            filter_rows(rows, &in_sel, |r| raw.is_valid(r) == *negated, &mut out);
            Ok(vec_to_sel(out, rows))
        }
        NativePred::Like {
            col,
            pattern,
            negated,
            dict_masks,
        } => {
            // Fast pre-check on raw granule bytes BEFORE decoding 8,192 varint offsets:
            // Only run whole-granule scan when `in_sel` is dense (All or >= 25% of rows).
            // When `in_sel` is sparse (e.g. after `SearchPhrase <> ''`), scanning all
            // 750 KB of URL wastes time; checking only the selected rows directly is much faster!
            let sel_is_dense = match &in_sel {
                Selection::All => true,
                Selection::Rows(v) => v.len() * 4 >= rows,
                Selection::None => return Ok(Selection::None),
            };
            if sel_is_dense {
                if let LikePattern::Contains(needle) = pattern {
                    if !needle.is_empty() {
                        let cm = &part.meta().columns[*col];
                        if cm.col_type == ColType::Utf8
                            && cm.encoding == crate::format_v2::ColEncoding::Plain
                        {
                            if !cursors.contains_key(col) {
                                cursors.insert(*col, RawBlockCursor::open(part, *col)?);
                            }
                            let marks = part.marks(*col)?;
                            let cur = cursors.get_mut(col).unwrap();
                            let (st, en) = cur.load_granule(marks, g)?;
                            let finder = memmem::Finder::new(needle);
                            if finder.find(cur.slice(st, en)).is_none() {
                                if !*negated {
                                    return Ok(Selection::None);
                                } else if !cm.has_nulls {
                                    return Ok(in_sel);
                                }
                            }
                        }
                    }
                }
            }
            let raw = decode_col(part, cursors, *col, g, rows)?;
            let mut out = Vec::new();
            if let Some(dict) = raw.dict() {
                // Dictionary columns: one bit per entry, evaluated once per (query, part)
                // when a mask was built; otherwise only the selected rows' entries.
                match dict_masks.as_ref().and_then(|m| m.get(part)) {
                    Some(mask) => match dict_masks.as_ref().and_then(|m| m.coarse(part)) {
                        // Sparse positive mask: a branch-free pass over the L1-resident
                        // coarse mask keeps the few candidate rows, and only those probe
                        // the exact mask.
                        Some(coarse) if !*negated => {
                            let mut cand = Vec::new();
                            raw.filter_dict_codes(sel_slice(&in_sel), &mut cand, |c| {
                                bit_is_set_u64(coarse, c >> COARSE_SHIFT)
                            });
                            raw.filter_dict_codes(Some(&cand), &mut out, |c| {
                                bit_is_set_u64(mask, c)
                            });
                        }
                        _ => {
                            raw.filter_dict_codes(sel_slice(&in_sel), &mut out, |c| {
                                bit_is_set_u64(mask, c) != *negated
                            });
                        }
                    },
                    None => {
                        let cands = dict_masks.as_ref().and_then(|m| m.candidates(part));
                        like_selected_rows(&raw, dict, cands, &in_sel, pattern, *negated, &mut out)?
                    }
                }
                return Ok(vec_to_sel(out, rows));
            }
            match pattern {
                LikePattern::Contains(needle) => {
                    let finder = memmem::Finder::new(needle);
                    let sel_slice = match &in_sel {
                        Selection::All => None,
                        Selection::Rows(v) => Some(v.as_slice()),
                        Selection::None => return Ok(Selection::None),
                    };
                    raw.filter_substring_simd(&finder, needle.len(), *negated, sel_slice, &mut out);
                }
                LikePattern::Prefix(pfx) => {
                    filter_rows(
                        rows,
                        &in_sel,
                        |r| {
                            raw.get_str_bytes(r)
                                .is_some_and(|b| b.starts_with(pfx) != *negated)
                        },
                        &mut out,
                    );
                }
                LikePattern::Suffix(sfx) => {
                    filter_rows(
                        rows,
                        &in_sel,
                        |r| {
                            raw.get_str_bytes(r)
                                .is_some_and(|b| b.ends_with(sfx) != *negated)
                        },
                        &mut out,
                    );
                }
                LikePattern::Exact(ex) => {
                    filter_rows(
                        rows,
                        &in_sel,
                        |r| {
                            raw.get_str_bytes(r)
                                .is_some_and(|b| (b == ex.as_slice()) != *negated)
                        },
                        &mut out,
                    );
                }
            }
            Ok(vec_to_sel(out, rows))
        }
    }
}

pub(crate) fn decode_col<'a>(
    part: &PartReader,
    cursors: &'a mut BTreeMap<usize, RawBlockCursor>,
    col: usize,
    g: usize,
    rows: usize,
) -> Result<RawGranule<'a>, String> {
    if !cursors.contains_key(&col) {
        cursors.insert(col, RawBlockCursor::open(part, col)?);
    }
    let marks = part.marks(col)?;
    let cm = &part.meta().columns[col];
    let dict = part.dict(col)?.cloned();
    let cur = cursors.get_mut(&col).unwrap();
    let (st, en) = cur.load_granule(marks, g)?;
    if cm.col_type == ColType::Utf8 && cm.encoding == crate::format_v2::ColEncoding::Plain {
        cur.prepare_utf8_offsets(st, en, rows)?;
    }
    let slice = cur.slice(st, en);
    RawGranule::decode_with_offsets(
        cm.col_type,
        cm.encoding,
        dict,
        rows,
        slice,
        cur.utf8_offsets(),
        cur.utf8_data_rel(),
    )
}

#[inline]
fn cmp_ord(ord: std::cmp::Ordering, op: CmpOp) -> bool {
    use std::cmp::Ordering::*;
    match op {
        CmpOp::Eq => ord == Equal,
        CmpOp::Neq => ord != Equal,
        CmpOp::Lt => ord == Less,
        CmpOp::LtEq => ord != Greater,
        CmpOp::Gt => ord == Greater,
        CmpOp::GtEq => ord != Less,
    }
}

macro_rules! impl_filter_fixed_slice {
    ($fn_name:ident, $count_name:ident, $ty:ty, $width:expr) => {
        #[inline]
        fn $fn_name(bytes: &[u8], op: CmpOp, y: $ty, in_sel: &Selection, out: &mut Vec<u16>) {
            match in_sel {
                Selection::All => match op {
                    CmpOp::Eq => {
                        for (r, c) in bytes.chunks_exact($width).enumerate() {
                            if <$ty>::from_le_bytes(c.try_into().unwrap()) == y {
                                out.push(r as u16);
                            }
                        }
                    }
                    CmpOp::Neq => {
                        for (r, c) in bytes.chunks_exact($width).enumerate() {
                            if <$ty>::from_le_bytes(c.try_into().unwrap()) != y {
                                out.push(r as u16);
                            }
                        }
                    }
                    CmpOp::Lt => {
                        for (r, c) in bytes.chunks_exact($width).enumerate() {
                            if <$ty>::from_le_bytes(c.try_into().unwrap()) < y {
                                out.push(r as u16);
                            }
                        }
                    }
                    CmpOp::LtEq => {
                        for (r, c) in bytes.chunks_exact($width).enumerate() {
                            if <$ty>::from_le_bytes(c.try_into().unwrap()) <= y {
                                out.push(r as u16);
                            }
                        }
                    }
                    CmpOp::Gt => {
                        for (r, c) in bytes.chunks_exact($width).enumerate() {
                            if <$ty>::from_le_bytes(c.try_into().unwrap()) > y {
                                out.push(r as u16);
                            }
                        }
                    }
                    CmpOp::GtEq => {
                        for (r, c) in bytes.chunks_exact($width).enumerate() {
                            if <$ty>::from_le_bytes(c.try_into().unwrap()) >= y {
                                out.push(r as u16);
                            }
                        }
                    }
                },
                Selection::Rows(sel) => match op {
                    CmpOp::Eq => {
                        for &r in sel {
                            let o = (r as usize) * $width;
                            if <$ty>::from_le_bytes(bytes[o..o + $width].try_into().unwrap()) == y {
                                out.push(r);
                            }
                        }
                    }
                    CmpOp::Neq => {
                        for &r in sel {
                            let o = (r as usize) * $width;
                            if <$ty>::from_le_bytes(bytes[o..o + $width].try_into().unwrap()) != y {
                                out.push(r);
                            }
                        }
                    }
                    CmpOp::Lt => {
                        for &r in sel {
                            let o = (r as usize) * $width;
                            if <$ty>::from_le_bytes(bytes[o..o + $width].try_into().unwrap()) < y {
                                out.push(r);
                            }
                        }
                    }
                    CmpOp::LtEq => {
                        for &r in sel {
                            let o = (r as usize) * $width;
                            if <$ty>::from_le_bytes(bytes[o..o + $width].try_into().unwrap()) <= y {
                                out.push(r);
                            }
                        }
                    }
                    CmpOp::Gt => {
                        for &r in sel {
                            let o = (r as usize) * $width;
                            if <$ty>::from_le_bytes(bytes[o..o + $width].try_into().unwrap()) > y {
                                out.push(r);
                            }
                        }
                    }
                    CmpOp::GtEq => {
                        for &r in sel {
                            let o = (r as usize) * $width;
                            if <$ty>::from_le_bytes(bytes[o..o + $width].try_into().unwrap()) >= y {
                                out.push(r);
                            }
                        }
                    }
                },
                Selection::None => {}
            }
        }

        #[inline]
        fn $count_name(bytes: &[u8], op: CmpOp, y: $ty) -> u64 {
            let mut cnt = 0u64;
            match op {
                CmpOp::Eq => {
                    for c in bytes.chunks_exact($width) {
                        cnt += u64::from(<$ty>::from_le_bytes(c.try_into().unwrap()) == y);
                    }
                }
                CmpOp::Neq => {
                    for c in bytes.chunks_exact($width) {
                        cnt += u64::from(<$ty>::from_le_bytes(c.try_into().unwrap()) != y);
                    }
                }
                CmpOp::Lt => {
                    for c in bytes.chunks_exact($width) {
                        cnt += u64::from(<$ty>::from_le_bytes(c.try_into().unwrap()) < y);
                    }
                }
                CmpOp::LtEq => {
                    for c in bytes.chunks_exact($width) {
                        cnt += u64::from(<$ty>::from_le_bytes(c.try_into().unwrap()) <= y);
                    }
                }
                CmpOp::Gt => {
                    for c in bytes.chunks_exact($width) {
                        cnt += u64::from(<$ty>::from_le_bytes(c.try_into().unwrap()) > y);
                    }
                }
                CmpOp::GtEq => {
                    for c in bytes.chunks_exact($width) {
                        cnt += u64::from(<$ty>::from_le_bytes(c.try_into().unwrap()) >= y);
                    }
                }
            }
            cnt
        }
    };
}

impl_filter_fixed_slice!(filter_i16_slice, count_i16_slice, i16, 2);
impl_filter_fixed_slice!(filter_i32_slice, count_i32_slice, i32, 4);
impl_filter_fixed_slice!(filter_i64_slice, count_i64_slice, i64, 8);

/// Zero-allocation direct slice counter for `SELECT COUNT(*) WHERE col <op> val`.
/// Returns `Ok(Some(count))` when handled by a direct null-free fixed-width loop.
pub(crate) fn try_count_single_pred_on_granule(
    part: &PartReader,
    cursors: &mut BTreeMap<usize, RawBlockCursor>,
    g: usize,
    rows: usize,
    pred: &NativePred,
) -> Result<Option<u64>, String> {
    if let Some(cnt) = try_count_dict_pred_on_granule(part, cursors, g, rows, pred)? {
        return Ok(Some(cnt));
    }
    let NativePred::Cmp { col, op, val } = pred else {
        return Ok(None);
    };
    let Some(yv) = val.to_raw_i64() else {
        return Ok(None);
    };
    if let Some(dict) = int_dict_of(part, *col)? {
        let test = CodeTest::for_int_cmp(dict, *op, yv)?;
        if test == CodeTest::Nothing {
            return Ok(Some(0));
        }
        let codes = decode_codes(part, cursors, *col, g, rows)?;
        let n = (0..rows)
            .filter(|&r| codes.is_valid(r) && test.matches(codes.code(r)))
            .count();
        return Ok(Some(n as u64));
    }
    let cm = &part.meta().columns[*col];
    if cm.has_nulls || !cm.col_type.is_fixed_width() || cm.col_type == ColType::F64 {
        return Ok(None);
    }
    let raw = decode_col(part, cursors, *col, g, rows)?;
    let cnt = match raw {
        RawGranule::I16 {
            valid: None, bytes, ..
        } => {
            let y = yv as i16;
            if y as i64 != yv {
                return Ok(None);
            }
            count_i16_slice(bytes, *op, y)
        }
        RawGranule::I32 {
            valid: None, bytes, ..
        }
        | RawGranule::Date32 {
            valid: None, bytes, ..
        } => {
            let y = yv as i32;
            if y as i64 != yv {
                return Ok(None);
            }
            count_i32_slice(bytes, *op, y)
        }
        RawGranule::I64 {
            valid: None, bytes, ..
        }
        | RawGranule::TsMicro {
            valid: None, bytes, ..
        } => count_i64_slice(bytes, *op, yv),
        _ => return Ok(None),
    };
    Ok(Some(cnt))
}

/// `COUNT(*)` of one granule under a single predicate on a dictionary column that reduces
/// to a per-code test (a query-level `LIKE` mask or a comparison with a string literal):
/// counts matching codes directly, without building a selection vector or reading
/// dictionary entries.
fn try_count_dict_pred_on_granule(
    part: &PartReader,
    cursors: &mut BTreeMap<usize, RawBlockCursor>,
    g: usize,
    rows: usize,
    pred: &NativePred,
) -> Result<Option<u64>, String> {
    let col = match pred {
        NativePred::Like {
            col,
            dict_masks: Some(_),
            ..
        } => *col,
        NativePred::Cmp {
            col,
            val: KeyValue::Utf8(_),
            ..
        } => *col,
        _ => return Ok(None),
    };
    let cm = &part.meta().columns[col];
    if !is_dict_encoding(cm.encoding) || cm.pg_oid == 1042 {
        return Ok(None);
    }
    let raw = decode_col(part, cursors, col, g, rows)?;
    let Some(dict) = raw.dict() else {
        return Ok(None);
    };
    let count = match pred {
        NativePred::Like {
            negated,
            dict_masks: Some(masks),
            ..
        } => {
            let Some(mask) = masks.get(part) else {
                return Ok(None);
            };
            // NULL-free granules: unrolled bitset count over the raw codes.
            let hits = match &raw {
                RawGranule::Utf8Dict32 {
                    valid: None,
                    codes_bytes,
                    ..
                } => Some(crate::simd::count_bitset_le_u32(
                    codes_bytes.as_chunks::<4>().0,
                    mask,
                )),
                RawGranule::Utf8Dict {
                    valid: None,
                    codes_bytes,
                    ..
                } => Some(crate::simd::count_bitset_le_u16(
                    codes_bytes.as_chunks::<2>().0,
                    mask,
                )),
                _ => None,
            };
            match hits {
                Some(h) if *negated => Some(rows as u64 - h),
                Some(h) => Some(h),
                None => {
                    let flip = u64::from(*negated);
                    count_dict_codes(&raw, |c| {
                        let w = mask.get(c as usize >> 6).copied().unwrap_or(0);
                        ((w >> (c & 63)) & 1) ^ flip
                    })
                }
            }
        }
        NativePred::Cmp {
            op,
            val: KeyValue::Utf8(target),
            ..
        } => match CodeTest::for_cmp(dict, *op, target.as_bytes())? {
            Some(test) => count_dict_codes(&raw, |c| u64::from(test.matches(c))),
            None => return Ok(None),
        },
        _ => unreachable!(),
    };
    Ok(count)
}

/// Sum `hit(code)` (0 or 1) over the valid rows of a dictionary granule.
#[inline]
fn count_dict_codes(raw: &RawGranule<'_>, hit: impl Fn(u32) -> u64) -> Option<u64> {
    let (valid, codes, width) = match raw {
        RawGranule::Utf8Dict {
            valid, codes_bytes, ..
        } => (*valid, *codes_bytes, 2),
        RawGranule::Utf8Dict32 {
            valid, codes_bytes, ..
        } => (*valid, *codes_bytes, 4),
        _ => return None,
    };
    let code_at = |r: usize| -> u32 {
        if width == 2 {
            u16::from_le_bytes([codes[r * 2], codes[r * 2 + 1]]) as u32
        } else {
            u32::from_le_bytes(codes[r * 4..r * 4 + 4].try_into().unwrap())
        }
    };
    let rows = codes.len() / width;
    Some(match valid {
        None if width == 2 => codes
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| hit(u16::from_le_bytes(*c) as u32))
            .sum(),
        None => codes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| hit(u32::from_le_bytes(*c)))
            .sum(),
        Some(bm) => (0..rows)
            .filter(|&r| crate::format_v2::raw::bit_is_set(bm, r))
            .map(|r| hit(code_at(r)))
            .sum(),
    })
}

#[inline]
fn filter_rows(rows: usize, in_sel: &Selection, check: impl Fn(usize) -> bool, out: &mut Vec<u16>) {
    match in_sel {
        Selection::All => {
            for r in 0..rows {
                if check(r) {
                    out.push(r as u16);
                }
            }
        }
        Selection::Rows(sel) => {
            for &r in sel {
                if check(r as usize) {
                    out.push(r);
                }
            }
        }
        Selection::None => {}
    }
}

#[inline]
fn vec_to_sel(v: Vec<u16>, rows: usize) -> Selection {
    if v.is_empty() {
        Selection::None
    } else if v.len() == rows {
        Selection::All
    } else {
        Selection::Rows(v)
    }
}

fn union_selection(a: Selection, b: Selection) -> Selection {
    match (a, b) {
        (Selection::All, _) | (_, Selection::All) => Selection::All,
        (Selection::None, x) | (x, Selection::None) => x,
        (Selection::Rows(va), Selection::Rows(vb)) => {
            let mut out = Vec::with_capacity(va.len() + vb.len());
            let (mut i, mut j) = (0, 0);
            while i < va.len() && j < vb.len() {
                if va[i] < vb[j] {
                    out.push(va[i]);
                    i += 1;
                } else if vb[j] < va[i] {
                    out.push(vb[j]);
                    j += 1;
                } else {
                    out.push(va[i]);
                    i += 1;
                    j += 1;
                }
            }
            out.extend_from_slice(&va[i..]);
            out.extend_from_slice(&vb[j..]);
            Selection::Rows(out)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format_v2::index::StringZoneMap;

    #[test]
    fn t5_r3_gap01_may_match_neq_bpchar_0x1f_carry() {
        let s_base = "aaaaaaaaaaaaaaa";
        let s_1f = "aaaaaaaaaaaaaaa\x1fa";
        let zm = ColumnZoneMaps::Utf8(vec![
            StringZoneMap::from_min_max_with_empty(
                0,
                false,
                Some(s_base.as_bytes()),
                Some(s_1f.as_bytes()),
            ),
            StringZoneMap::from_min_max_with_empty(0, false, Some(b"ab"), Some(b"ab")),
            StringZoneMap::from_min_max_with_empty(0, true, None, Some(b"")),
        ]);
        // Granule 0 has both s_base and s_1f (max_bytes = "aaaaaaaaaaaaaaa "), so != s_base MUST NOT prune!
        assert!(may_match_neq(
            &zm,
            ColType::Utf8,
            true,
            0,
            &KeyValue::Utf8(s_base.into()),
            10
        ));
        assert!(may_match_neq(
            &zm,
            ColType::Utf8,
            true,
            0,
            &KeyValue::Utf8(format!("{s_base}   ")),
            10
        ));
        // Constant bpchar granules ('ab  ' and '    ') still prune accurately for !=.
        assert!(!may_match_neq(
            &zm,
            ColType::Utf8,
            true,
            1,
            &KeyValue::Utf8("ab   ".into()),
            10
        ));
        assert!(may_match_neq(
            &zm,
            ColType::Utf8,
            true,
            1,
            &KeyValue::Utf8("ac".into()),
            10
        ));
        assert!(!may_match_neq(
            &zm,
            ColType::Utf8,
            true,
            2,
            &KeyValue::Utf8("    ".into()),
            10
        ));
    }

    #[test]
    fn may_match_neq_bpchar_bounds_and_null_guards() {
        let zm = ColumnZoneMaps::Utf8(vec![StringZoneMap::from_min_max_with_empty(
            10, false, None, None,
        )]);
        // Out-of-bounds granule index defensively returns true (do not prune).
        assert!(may_match_neq(
            &zm,
            ColType::Utf8,
            true,
            1,
            &KeyValue::Utf8("ab".into()),
            10
        ));
        // All-null (or null_count >= g_rows) granule prunes for !=.
        assert!(!may_match_neq(
            &zm,
            ColType::Utf8,
            true,
            0,
            &KeyValue::Utf8("ab".into()),
            10
        ));
        assert!(!may_match_neq(
            &zm,
            ColType::Utf8,
            true,
            0,
            &KeyValue::Utf8("ab".into()),
            8
        ));
    }

    #[test]
    fn b06_nan_zonemap_neq_does_not_prune() {
        use crate::format_v2::{
            writer::{finalize_part_dir, write_f64_column, write_i32_column},
            ColumnMeta, CompressionCodec, PartMetaExt,
        };
        use crate::provider_v2::V2TableDesc;
        use std::sync::Arc;

        let dir = std::env::temp_dir().join(format!("pg_lamina_b06_neq_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let w0 = write_i32_column(&dir, 0, &[1, 2], None, CompressionCodec::Zstd).unwrap();
        let w1 = write_f64_column(&dir, 1, &[1.0, f64::NAN], None, CompressionCodec::Zstd).unwrap();
        let cols = vec![
            ColumnMeta {
                name: "id".into(),
                col_type: ColType::I32,
                pg_oid: 23,
                nullable: false,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            },
            ColumnMeta {
                name: "f".into(),
                col_type: ColType::F64,
                pg_oid: 701,
                nullable: false,
                encoding: w1.encoding,
                codec: w1.codec,
                has_nulls: w1.has_nulls,
                data_bytes: w1.data_bytes,
            },
        ];
        finalize_part_dir(&dir, 2, vec![], cols, None).unwrap();
        let part = Arc::new(PartReader::open(&dir).unwrap());
        let zm = part.zone_maps(1).unwrap();
        assert!(may_match_neq(
            zm,
            ColType::F64,
            false,
            0,
            &KeyValue::F64(1.0),
            2
        ));
        let desc = V2TableDesc {
            table_id: 1,
            name: "nan_neq".into(),
            schema: part.meta().arrow_schema(),
            sort_keys: vec![],
            row_count: 2,
            parts: vec![part],
            pg_oids: Vec::new(),
            pruned_parts: 0,
            pruned_granules: 0,
        };
        let rows = crate::exec_v2::try_execute_native(
            "SELECT count(*) AS c FROM nan_neq WHERE f <> 1.0",
            &desc,
            2,
            crate::dialect::SqlDialect::Postgres,
        )
        .unwrap()
        .unwrap();
        assert_eq!(rows, vec![serde_json::json!({"c": 1})]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    use crate::exec_v2::{
        plan::{try_lower_sql, NativePlan},
        test_util::{Col, TestTable},
    };

    /// Columns: `k` (i64, row order), `u` (URL-like, dictionary), `s` (phrase, dictionary).
    fn table() -> (TestTable, Vec<(i64, String, String)>) {
        let mut rows = Vec::new();
        let mut parts = Vec::new();
        for p in 0..3i64 {
            let (mut k, mut u, mut s) = (vec![], vec![], vec![]);
            for i in 0..20_000i64 {
                let key = (i * 3 + p * 7) % 50_000;
                let url = match i % 11 {
                    0 => format!("https://www.google.com/search?{}", i % 300),
                    1 => format!("https://maps.google.ru/{}", i % 200),
                    _ => format!("https://site{}.test/p{}", i % 37, i % 900),
                };
                let phrase = if i % 3 == 0 {
                    String::new()
                } else {
                    format!("q{}", i % 400)
                };
                rows.push((key, url.clone(), phrase.clone()));
                k.push(key);
                u.push(url);
                s.push(phrase);
            }
            parts.push(vec![Col::I64(k), Col::Str(u), Col::Str(s)]);
        }
        let t = TestTable::new(&["k", "u", "s"], parts);
        for p in &t.desc.parts {
            assert!(is_dict_encoding(p.meta().columns[1].encoding));
        }
        (t, rows)
    }

    fn lower(t: &TestTable, sql: &str) -> NativePlan {
        try_lower_sql(sql, &t.desc.name, &t.desc.schema).expect("lowers")
    }

    #[test]
    fn not_like_stays_lazy_only_next_to_another_conjunct() {
        let (t, _) = table();
        let lazy = |sql: &str| {
            let plan = lower(&t, sql);
            lazy_like_leaves(plan.filter.as_ref().unwrap()).len()
        };
        assert_eq!(
            lazy("SELECT COUNT(*) FROM t WHERE u NOT LIKE '%google%'"),
            0
        );
        assert_eq!(
            lazy("SELECT COUNT(*) FROM t WHERE u NOT LIKE '%google%' AND u NOT LIKE '%maps%'"),
            0
        );
        assert_eq!(
            lazy("SELECT COUNT(*) FROM t WHERE u LIKE '%google%' AND u NOT LIKE '%maps%' AND s <> ''"),
            1
        );
        // Masks are still built for the positive `LIKE`. The lazy leaf gets no scanned
        // mask, but the token index answers `%maps%` exactly, so it gets a free one.
        let mut plan = lower(
            &t,
            "SELECT COUNT(*) FROM t WHERE u LIKE '%google%' AND u NOT LIKE '%maps%'",
        );
        let f = plan.filter.as_mut().unwrap();
        attach_dict_like_masks(f, &t.desc.parts, 4).unwrap();
        let mut masked = Vec::new();
        fn walk(p: &NativePred, out: &mut Vec<(bool, bool)>) {
            match p {
                NativePred::And(l, r) => {
                    walk(l, out);
                    walk(r, out);
                }
                NativePred::Like {
                    negated,
                    dict_masks,
                    ..
                } => out.push((*negated, dict_masks.is_some())),
                _ => {}
            }
        }
        walk(f, &mut masked);
        masked.sort_unstable();
        assert!(t.desc.parts[0].token_index(1).unwrap().is_some());
        assert_eq!(masked, vec![(false, true), (true, true)]);
        // Evaluation order: masked positive LIKE (selective), `<> ''` (keeps most rows), then
        // the lazy NOT LIKE.
        let mut plan = lower(
            &t,
            "SELECT COUNT(*) FROM t WHERE u LIKE '%google%' AND u NOT LIKE '%maps%' AND s <> ''",
        );
        let f = plan.filter.as_mut().unwrap();
        attach_dict_like_masks(f, &t.desc.parts, 4).unwrap();
        let mut conj = Vec::new();
        split_conjuncts(f, &mut conj);
        conj.sort_by_key(|p| pred_cost(p, &t.desc.parts[0]));
        let kinds: Vec<&str> = conj
            .iter()
            .map(|p| match p {
                NativePred::Cmp { .. } => "cmp",
                NativePred::Like { negated: false, .. } => "like",
                NativePred::Like { negated: true, .. } => "not like",
                _ => "other",
            })
            .collect();
        assert_eq!(kinds, ["like", "cmp", "not like"]);
        // A masked NOT LIKE still runs after `<> ''`; equality ranks with positive LIKE.
        let mut plan = lower(
            &t,
            "SELECT COUNT(*) FROM t WHERE u NOT LIKE '%maps%' AND s <> '' AND s = 'q1'",
        );
        let f = plan.filter.as_mut().unwrap();
        attach_dict_like_masks(f, &t.desc.parts, 4).unwrap();
        let mut conj = Vec::new();
        split_conjuncts(f, &mut conj);
        conj.sort_by_key(|p| pred_cost(p, &t.desc.parts[0]));
        let order: Vec<String> = conj
            .iter()
            .map(|p| match p {
                NativePred::Cmp { op, .. } => format!("{op:?}"),
                NativePred::Like {
                    negated,
                    dict_masks,
                    ..
                } => format!("like(neg={negated}, mask={})", dict_masks.is_some()),
                _ => "other".into(),
            })
            .collect();
        assert_eq!(order.first().map(String::as_str), Some("Eq"));
        assert_eq!(order.get(1).map(String::as_str), Some("Neq"));
        assert!(order[2].starts_with("like(neg=true"), "{order:?}");
    }

    #[test]
    fn lazy_like_matches_brute_force() {
        let (t, rows) = table();
        for workers in [1, 4] {
            // Lazy NOT LIKE after other conjuncts.
            let got = t.run(
                "SELECT COUNT(*) AS c FROM t WHERE u LIKE '%google%' AND u NOT LIKE '%maps%' AND s <> ''",
                workers,
            );
            let want = rows
                .iter()
                .filter(|(_, u, s)| u.contains("google") && !u.contains("maps") && !s.is_empty())
                .count();
            assert_eq!(got[0]["c"].as_u64().unwrap(), want as u64);
            let got = t.run(
                "SELECT s, MIN(u) AS mn, COUNT(*) AS c FROM t WHERE u NOT LIKE '%.google.%' AND s <> '' GROUP BY s ORDER BY c DESC LIMIT 5",
                workers,
            );
            assert_eq!(got.len(), 5);
            for r in &got {
                let s = r["s"].as_str().unwrap();
                let hits: Vec<&String> = rows
                    .iter()
                    .filter(|(_, u, rs)| rs == s && !u.contains(".google."))
                    .map(|(_, u, _)| u)
                    .collect();
                assert_eq!(r["c"].as_u64().unwrap(), hits.len() as u64);
                assert_eq!(
                    r["mn"].as_str().unwrap(),
                    hits.iter().min().unwrap().as_str()
                );
            }
            // `LIKE` (masked) with `<> ''`: the selective LIKE mask runs first.
            let got = t.run(
                "SELECT s, MIN(u) AS mn, COUNT(*) AS c FROM t WHERE u LIKE '%google%' AND s <> '' GROUP BY s ORDER BY c DESC LIMIT 5",
                workers,
            );
            assert!(!got.is_empty());
            for r in &got {
                let s = r["s"].as_str().unwrap();
                let hits: Vec<&String> = rows
                    .iter()
                    .filter(|(_, u, rs)| rs == s && u.contains("google"))
                    .map(|(_, u, _)| u)
                    .collect();
                assert_eq!(r["c"].as_u64().unwrap(), hits.len() as u64);
                assert_eq!(
                    r["mn"].as_str().unwrap(),
                    hits.iter().min().unwrap().as_str()
                );
            }
            // Bounded ordered scan: no masks, LIKE per visited granule.
            let got = t.run(
                "SELECT k, u FROM t WHERE u LIKE '%maps%' ORDER BY k LIMIT 7",
                workers,
            );
            let mut want: Vec<i64> = rows
                .iter()
                .filter(|(_, u, _)| u.contains("maps"))
                .map(|(k, _, _)| *k)
                .collect();
            want.sort_unstable();
            want.truncate(7);
            let got_k: Vec<i64> = got.iter().map(|r| r["k"].as_i64().unwrap()).collect();
            assert_eq!(got_k, want);
            assert!(got
                .iter()
                .all(|r| r["u"].as_str().unwrap().contains("maps")));
        }
    }

    /// Nullable URL-like `u` (with NULLs, empty strings and near-miss `google` URLs) and a
    /// phrase `s`, for `NOT LIKE` token-index acceleration.
    fn not_like_table() -> (TestTable, Vec<(Option<String>, String)>) {
        let mut rows = Vec::new();
        let mut parts = Vec::new();
        for p in 0..2usize {
            let (mut u, mut s) = (vec![], vec![]);
            for i in 0..30_000usize {
                let url = match (i + p) % 13 {
                    0 => None,
                    1 => Some(String::new()),
                    2 => Some(format!("http://google.com/{}", i % 500)),
                    3 => Some(format!("http://a.google.com/{}", i % 700)),
                    4 => Some(format!("https://www.google.ru/x{}", i % 90)),
                    5 => Some(format!("http://xgoogle.com/{}", i % 40)),
                    6 => Some(format!("http://googles.net.google/{}", i % 60)),
                    7 => Some(format!("http://mail.googleusercontent.com/{}", i % 30)),
                    _ => Some(format!("https://site{}.test/p{}", i % 41, i % 800)),
                };
                let phrase = if i % 4 == 0 {
                    String::new()
                } else {
                    format!("q{}", i % 300)
                };
                rows.push((url.clone(), phrase.clone()));
                u.push(url);
                s.push(phrase);
            }
            parts.push(vec![Col::StrN(u), Col::Str(s)]);
        }
        (TestTable::new(&["u", "s"], parts), rows)
    }

    /// The `(exact, candidates)` masks attached to the `NOT LIKE` leaf of `f`.
    fn not_like_masks(f: &NativePred, part: &PartReader) -> (bool, bool) {
        let mut conj = Vec::new();
        split_conjuncts(f, &mut conj);
        for p in conj {
            if let NativePred::Like {
                negated: true,
                dict_masks,
                ..
            } = p
            {
                let m = dict_masks.as_ref();
                return (
                    m.is_some_and(|m| m.get(part).is_some()),
                    m.is_some_and(|m| m.candidates(part).is_some()),
                );
            }
        }
        panic!("no NOT LIKE leaf");
    }

    #[test]
    fn not_like_token_index_acceleration_matches_brute_force() {
        let (t, rows) = not_like_table();
        for p in &t.desc.parts {
            assert!(p.token_index(0).unwrap().is_some());
        }
        // (needle, expected exact mask, expected candidate superset)
        let cases = [
            // Pure letters: exact answer (token-table scan), zero dictionary reads.
            ("google", true, false),
            // Equals / StartsWith spans: superset from binary search alone.
            (".google.", false, true),
            (".google", false, true),
            ("/google.com", false, true),
            // EndsWith / Contains spans with other bytes: no token-table scan.
            ("oogle.", false, false),
            ("google.", false, false),
        ];
        for (needle, want_exact, want_cand) in cases {
            let sql =
                format!("SELECT COUNT(*) AS c FROM t WHERE s <> '' AND u NOT LIKE '%{needle}%'");
            let mut plan = lower(&t, &sql);
            let f = plan.filter.as_mut().unwrap();
            attach_dict_like_masks(f, &t.desc.parts, 4).unwrap();
            for part in &t.desc.parts {
                assert_eq!(
                    not_like_masks(f, part),
                    (want_exact, want_cand),
                    "{needle:?}"
                );
                // `dict_leaf_mask` only ever reports exact masks.
                let mut conj = Vec::new();
                split_conjuncts(f, &mut conj);
                let leaf = conj
                    .iter()
                    .find(|p| matches!(p, NativePred::Like { .. }))
                    .unwrap();
                let d = part.dict(0).unwrap().unwrap();
                assert_eq!(
                    dict_leaf_mask(part, d, leaf).unwrap().is_some(),
                    want_exact,
                    "{needle:?}"
                );
            }
            let want = rows
                .iter()
                .filter(|(u, s)| !s.is_empty() && u.as_ref().is_some_and(|u| !u.contains(needle)))
                .count();
            for workers in [1, 4] {
                let got = t.run(&sql, workers);
                assert_eq!(got[0]["c"].as_u64().unwrap(), want as u64, "{needle:?}");
                // Grouped shape with a positive LIKE next to it.
                let got = t.run(
                    &format!(
                        "SELECT s, MIN(u) AS mn, COUNT(*) AS c FROM t WHERE u LIKE '%o%' AND u NOT LIKE '%{needle}%' AND s <> '' GROUP BY s ORDER BY c DESC, s LIMIT 6"
                    ),
                    workers,
                );
                for r in &got {
                    let s = r["s"].as_str().unwrap();
                    let hits: Vec<&String> = rows
                        .iter()
                        .filter(|(_, rs)| rs == s)
                        .filter_map(|(u, _)| u.as_ref())
                        .filter(|u| u.contains('o') && !u.contains(needle))
                        .collect();
                    assert_eq!(r["c"].as_u64().unwrap(), hits.len() as u64, "{needle:?}");
                    assert_eq!(
                        r["mn"].as_str().unwrap(),
                        hits.iter().min().unwrap().as_str()
                    );
                }
            }
        }
        // Rank: a superset NOT LIKE runs after a raw positive LIKE and before a raw NOT LIKE.
        let mut plan = lower(
            &t,
            "SELECT COUNT(*) FROM t WHERE u NOT LIKE '%oogle.%' AND u NOT LIKE '%.google.%' AND u LIKE '%o%' AND s <> ''",
        );
        let f = plan.filter.as_mut().unwrap();
        attach_dict_like_masks(f, &t.desc.parts, 4).unwrap();
        let mut conj = Vec::new();
        split_conjuncts(f, &mut conj);
        let part = &t.desc.parts[0];
        let costs: Vec<u8> = conj.iter().map(|p| pred_cost(p, part)).collect();
        // [raw NOT LIKE, superset NOT LIKE, LIKE (masked: lone positive LIKE), `<> ''`]
        assert_eq!(costs[0], 8, "{costs:?}");
        assert_eq!(costs[1], 7, "{costs:?}");
        assert!(costs[2] < 7 && costs[3] < 7, "{costs:?}");
    }

    /// Nullable integer-dictionary columns `a` (`IntDictU16`, i64 with negatives) and `b`
    /// (`IntDictU32`), plus a plain `k >= 0` column to force the per-row path.
    fn int_dict_table() -> (TestTable, Vec<(Option<i64>, Option<i64>)>) {
        let n = 300_000usize;
        let a: Vec<Option<i64>> = (0..n)
            .map(|i| (i % 13 != 5).then(|| ((i * 7919) % 3001) as i64 * 3 - 4000))
            .collect();
        let b: Vec<Option<i64>> = (0..n)
            .map(|i| (i % 29 != 0).then(|| (i % 70_001) as i64 * 1_000_003 - (1 << 40)))
            .collect();
        let k: Vec<i16> = (0..n).map(|i| (i % 7) as i16).collect();
        let t = TestTable::new(
            &["a", "b", "k"],
            vec![vec![
                Col::I64N(a.clone()),
                Col::I64N(b.clone()),
                Col::I16(k),
            ]],
        );
        assert_eq!(t.encoding(0, 0), ColEncoding::IntDictU16);
        assert_eq!(t.encoding(0, 1), ColEncoding::IntDictU32);
        (t, a.into_iter().zip(b).collect())
    }

    #[test]
    fn int_dict_code_predicates_match_brute_force() {
        let (t, rows) = int_dict_table();
        let count = |sql: &str| -> u64 { t.run(sql, 4)[0]["c"].as_u64().unwrap() };
        type Test = Box<dyn Fn(i64) -> bool>;
        // Present values, gaps between values, and values outside the range.
        for (col, idx, probes) in [
            (
                "a",
                0usize,
                vec![-4000i64, -3997, -3998, 0, 2, 4999, 5000, -9000, 9000],
            ),
            (
                "b",
                1,
                vec![
                    -(1 << 40),
                    1_000_003 * 35_000 - (1 << 40),
                    1_000_003 * 35_000 - (1 << 40) + 1,
                    1_000_003 * 70_000 - (1 << 40),
                    i64::MIN,
                    i64::MAX,
                ],
            ),
        ] {
            let val = |r: &(Option<i64>, Option<i64>)| if idx == 0 { r.0 } else { r.1 };
            for &x in &probes {
                let ops: Vec<(&str, Test)> = vec![
                    ("=", Box::new(move |v| v == x)),
                    ("<>", Box::new(move |v| v != x)),
                    ("<", Box::new(move |v| v < x)),
                    ("<=", Box::new(move |v| v <= x)),
                    (">", Box::new(move |v| v > x)),
                    (">=", Box::new(move |v| v >= x)),
                ];
                for (op, test) in &ops {
                    let want = rows.iter().filter(|r| val(r).is_some_and(test)).count() as u64;
                    let want_k0 = rows
                        .iter()
                        .enumerate()
                        .filter(|(i, r)| i % 7 != 0 && val(r).is_some_and(test))
                        .count() as u64;
                    let q = format!("SELECT COUNT(*) AS c FROM t WHERE {col} {op} {x}");
                    assert_eq!(count(&q), want, "{q}");
                    let q = format!("SELECT COUNT(*) AS c FROM t WHERE {col} {op} {x} AND k > 0");
                    assert_eq!(count(&q), want_k0, "{q}");
                    // SQL 3VL: NOT (NULL op x) is NULL, so NULL rows stay excluded.
                    let not_want = rows
                        .iter()
                        .filter(|r| val(r).is_some_and(|v| !test(v)))
                        .count() as u64;
                    let q = format!(
                        "SELECT COUNT(*) AS c FROM t WHERE NOT ({col} {op} {x}) AND k >= 0"
                    );
                    assert_eq!(count(&q), not_want, "{q}");
                }
            }
            let (lo, hi) = (probes[0], probes[2]);
            for negated in [false, true] {
                let not = if negated { "NOT " } else { "" };
                let want = rows
                    .iter()
                    .filter(|r| val(r).is_some_and(|v| (lo <= v && v <= hi) != negated))
                    .count() as u64;
                let q = format!(
                    "SELECT COUNT(*) AS c FROM t WHERE {col} {not}BETWEEN {lo} AND {hi} AND k >= 0"
                );
                assert_eq!(count(&q), want, "{q}");
                // An empty range.
                let q = format!(
                    "SELECT COUNT(*) AS c FROM t WHERE {col} {not}BETWEEN {hi} AND {lo} AND k >= 0"
                );
                let want = rows.iter().filter(|r| val(r).is_some() && negated).count() as u64;
                assert_eq!(count(&q), want, "{q}");
                let list = [probes[0], probes[2], probes[3], probes[5]];
                let want = rows
                    .iter()
                    .filter(|r| val(r).is_some_and(|v| list.contains(&v) != negated))
                    .count() as u64;
                let q = format!(
                    "SELECT COUNT(*) AS c FROM t WHERE {col} {not}IN ({}, {}, {}, {}) AND k >= 0",
                    list[0], list[1], list[2], list[3]
                );
                assert_eq!(count(&q), want, "{q}");
                let want = rows.iter().filter(|r| val(r).is_some() == negated).count() as u64;
                let q = format!(
                    "SELECT COUNT(*) AS c FROM t WHERE {col} IS {not}NULL AND k >= 0",
                    not = if negated { "NOT " } else { "" }
                );
                assert_eq!(count(&q), want, "{q}");
            }
        }
        // Missing equality constant: no granule can match.
        let part = &t.desc.parts[0];
        let mut cursors = BTreeMap::new();
        let pred = NativePred::Cmp {
            col: 0,
            op: CmpOp::Eq,
            val: KeyValue::I64(-3998),
        };
        let sel = eval_pred_on_granule(part, &mut cursors, 0, 8192, &pred, Selection::All).unwrap();
        assert!(matches!(sel, Selection::None));
        // Only the code cursor was opened: no value expansion.
        assert!(!cursors.contains_key(&0));
    }
}
