//! Exact-case ASCII-alpha token inverted index (`col_<n>.tidx`) over a sorted dictionary.
//!
//! For every dictionary entry, the **tokens** are its unique maximal runs of ASCII letters
//! (`[A-Za-z]`) of at least [`MIN_TOKEN_LEN`] bytes, case preserved. The index maps each
//! token to the ascending dictionary codes containing it.
//!
//! **Soundness.** A pure-letter needle of length `>= 3` occurs in a string iff it occurs
//! inside one of the string's maximal letter runs, and that run then has length `>= 3`, so
//! it is a token. Hence `LIKE '%needle%'` matches exactly the union of the postings of the
//! tokens containing `needle` ([`TokenMatch::Exact`]). For a needle with other bytes, any
//! letter span of length `>= 3` in it lies inside a token of every matching string, so the
//! union over tokens containing that span is a superset ([`TokenMatch::Candidates`]). A
//! span bounded by non-letters inside the needle must even equal (or start / end) the
//! token, which narrows the set further.
//!
//! **Overflow.** A token held by more than [`overflow_cap`] entries (`http`, `www`, `com`)
//! stores no postings; any lookup that needs it answers [`TokenMatch::Fallback`].
//!
//! Layout (`LTX3`, written since Wave 9; `LTX1` and `LTX2` files stay readable). `LTX2` is
//! the same without the Bloom section:
//!
//! ```text
//! magic "LTX2" | ndv u32 | num_tokens u32 | token_bytes u32 | num_chunks u32
//! | num_blocks u32 | first_tokens_len u32
//! | chunk index: num_chunks x (file_offset u64 | comp_len u32 | raw_len u32)
//! | block index: num_blocks x (file_offset u64 | comp_len u32 | raw_len u32
//! |                            | entry_count u32 | token_bytes u32 | first_len u32)
//! | first tokens: the first token of every block, concatenated
//! | blooms (LTX3): num_blocks x 8 KiB (4 KiB trigram + 4 KiB quadgram Bloom filter of
//! |                the block's tokens, 2 bits per gram)
//! | token blocks: Zstd-3(entry_count x (lcp varint | suffix_len varint | suffix
//! |                       | df varint (0 = overflow) | [chunk varint | offset varint]))
//! | chunks: Zstd-3(postings: df x delta varint, first delta from 0)
//! ```
//!
//! Tokens are sorted bytewise and split into independent blocks of
//! [`TOKEN_BLOCK_ENTRIES`] tokens, each front-coded from its own first token. An exact or
//! prefix lookup binary-searches the resident first tokens and decodes one or two blocks;
//! a substring lookup scans the blocks in parallel and stops at the first overflow token,
//! skipping (unread) every `LTX3` block whose Bloom filters lack one of the span's
//! trigrams or quadgrams. The Bloom section is read once, on the first substring scan.
//! Every decoded block (and postings chunk, ~64 KiB) is small enough for one
//! [`block_cache`] shard, so nothing stays resident outside the cache budget.
//!
//! `LTX1` is the same with one monolithic token table instead of the block index:
//! `magic "LTX1" | ndv | num_tokens | token_bytes | num_chunks | tokdict_raw_len |
//! tokdict_comp_len | chunk index | tokdict | chunks`.

use std::{
    fs::File,
    os::unix::fs::FileExt,
    path::Path,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

use ahash::AHashMap;
use memchr::memmem;

use crate::format_v2::{
    block_cache::{self, BlockKey},
    get_varint, put_varint,
    raw::{open_cached_bin_file, FileStamp},
};

/// Shortest indexed letter run.
pub(crate) const MIN_TOKEN_LEN: usize = 3;
const MAGIC_V1: &[u8; 4] = b"LTX1";
const MAGIC_V2: &[u8; 4] = b"LTX2";
const MAGIC_V3: &[u8; 4] = b"LTX3";
/// `LTX3`: per-block Bloom bytes (4 KiB trigram + 4 KiB quadgram filter).
pub(crate) const BLOOM_BYTES_PER_BLOCK: usize = 8192;
/// Bytes of one of the two Bloom filters of a block.
const BLOOM_HALF: usize = BLOOM_BYTES_PER_BLOCK / 2;
/// Dictionaries with at least this many entries tokenize on [`ingest_threads`] threads.
const PAR_BUILD_MIN_VALS: usize = 65_536;
/// First-byte buckets of the parallel build (`A..=Z`, then `a..=z`: ascending byte order).
const LETTER_BUCKETS: usize = 52;
/// Fixed header bytes (same size in both versions).
const HEADER_FIXED: usize = 4 + 4 * 6;
const CHUNK_ENTRY: usize = 16;
const BLOCK_ENTRY: usize = 8 + 4 * 5;
const CHUNK_TARGET_BYTES: usize = 64 * 1024;
/// Tokens per `LTX2` token block (~80-250 KiB decoded for URL-like columns).
pub(crate) const TOKEN_BLOCK_ENTRIES: usize = 8192;
const ZSTD_LEVEL: i32 = 3;
/// Cache key offset of an `LTX1` decoded token table (never a real file offset).
const TOKDICT_KEY: u64 = u64::MAX;
/// Largest decompressed `LTX2` / `LTX3` token block a header may declare (a block holds
/// [`TOKEN_BLOCK_ENTRIES`] tokens).
const MAX_BLOCK_RAW: u32 = 64 << 20;
/// Largest decompressed `LTX1` monolithic token table a header may declare.
const MAX_MONO_RAW: u32 = 256 << 20;
/// Largest decompressed postings chunk an index entry may declare (chunks close at
/// [`CHUNK_TARGET_BYTES`] plus one token's postings).
const MAX_CHUNK_RAW: u32 = 16 << 20;

/// Tokens held by more entries than this store no postings: 0.5% of the dictionary, at
/// least 2,048 entries. Keeps high-frequency stop-tokens (`http`, `www`, `com`, `html`)
/// out of the postings while preventing selective mid-frequency tokens from overflowing on
/// skewed partitions.
pub(crate) fn overflow_cap(ndv: usize) -> usize {
    (ndv / 200).max(2048)
}

/// Call `f` on every maximal `[A-Za-z]` run of `s` with length `>= MIN_TOKEN_LEN`.
pub(crate) fn for_each_token<'a>(s: &'a [u8], mut f: impl FnMut(&'a [u8])) {
    let mut i = 0usize;
    while i < s.len() {
        if !s[i].is_ascii_alphabetic() {
            i += 1;
            continue;
        }
        let start = i;
        while i < s.len() && s[i].is_ascii_alphabetic() {
            i += 1;
        }
        if i - start >= MIN_TOKEN_LEN {
            f(&s[start..i]);
        }
    }
}

/// Build the `.tidx` image (`LTX3`) for sorted dictionary `vals` (`code` = index).
/// Returns `Ok(None)` when any block or postings chunk would exceed the reader's cap
/// (for example multi-kilobyte pure-letter tokens), so callers can skip writing `.tidx`.
pub(crate) fn try_encode_token_index(vals: &[&str]) -> Result<Option<Vec<u8>>, String> {
    match encode_token_index_with(vals, overflow_cap(vals.len()), TOKEN_BLOCK_ENTRIES, true) {
        Ok(img) => Ok(Some(img)),
        Err(e) if e == ERR_EXCEEDS_CAP => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
pub(crate) fn encode_token_index(vals: &[&str]) -> Result<Vec<u8>, String> {
    encode_token_index_with(vals, overflow_cap(vals.len()), TOKEN_BLOCK_ENTRIES, true)
}

const ERR_EXCEEDS_CAP: &str = "token index exceeds reader cap";

/// The two Bloom bit positions of a packed 3- or 4-byte gram.
#[inline]
fn bloom_bits(x: u32) -> [usize; 2] {
    [
        ((x.wrapping_mul(0x9e37_79b1) >> 17) & 32767) as usize,
        ((x.wrapping_mul(0x85eb_ca77) >> 17) & 32767) as usize,
    ]
}

#[inline]
fn trigram_key(w: &[u8]) -> u32 {
    (w[0] as u32) | ((w[1] as u32) << 8) | ((w[2] as u32) << 16)
}

#[inline]
fn quadgram_key(w: &[u8]) -> u32 {
    u32::from_le_bytes([w[0], w[1], w[2], w[3]])
}

/// `(byte, mask)` probes of every trigram and quadgram of `span` into one block's
/// [`BLOOM_BYTES_PER_BLOCK`] bytes (quadgram bytes offset by [`BLOOM_HALF`]).
fn bloom_probes(span: &[u8]) -> Vec<(usize, u8)> {
    let mut out = Vec::new();
    for w in span.windows(3) {
        for bit in bloom_bits(trigram_key(w)) {
            out.push((bit >> 3, 1u8 << (bit & 7)));
        }
    }
    for w in span.windows(4) {
        for bit in bloom_bits(quadgram_key(w)) {
            out.push((BLOOM_HALF + (bit >> 3), 1u8 << (bit & 7)));
        }
    }
    out.sort_unstable();
    out.dedup();
    out
}

/// The [`BLOOM_BYTES_PER_BLOCK`] Bloom bytes of one token block.
fn block_bloom(toks: &[&[u8]]) -> Vec<u8> {
    let mut b = vec![0u8; BLOOM_BYTES_PER_BLOCK];
    for t in toks {
        for w in t.windows(3) {
            for bit in bloom_bits(trigram_key(w)) {
                b[bit >> 3] |= 1 << (bit & 7);
            }
        }
        for w in t.windows(4) {
            for bit in bloom_bits(quadgram_key(w)) {
                b[BLOOM_HALF + (bit >> 3)] |= 1 << (bit & 7);
            }
        }
    }
    b
}

/// Sorted tokens with their postings metadata and compressed postings chunks.
struct BuiltTokens<'a> {
    ndv: u32,
    /// Tokens in ascending byte order.
    tokens: Vec<&'a [u8]>,
    /// `(df, chunk, offset)` per token, `None` for an overflow token.
    metas: Vec<Option<(u32, u32, u32)>>,
    token_bytes: usize,
    /// `(compressed, raw_len)` postings chunks.
    chunks: Vec<(Vec<u8>, u32)>,
}

fn zstd3(raw: &[u8]) -> Result<Vec<u8>, String> {
    zstd::bulk::compress(raw, ZSTD_LEVEL).map_err(|e| format!("zstd compress failed: {e}"))
}

fn u32_of(v: usize) -> Result<u32, String> {
    u32::try_from(v).map_err(|_| "token index exceeds 4 GiB".to_string())
}

/// Appends sorted tokens and their delta-varint postings into [`BuiltTokens`] (shared by
/// the sequential and the parallel build, so both produce identical bytes).
struct Packer<'a> {
    raw_chunks: Vec<Vec<u8>>,
    chunk: Vec<u8>,
    sorted: Vec<&'a [u8]>,
    metas: Vec<Option<(u32, u32, u32)>>,
    token_bytes: usize,
}

impl<'a> Packer<'a> {
    fn new(n: usize) -> Self {
        Self {
            raw_chunks: Vec::new(),
            chunk: Vec::new(),
            sorted: Vec::with_capacity(n),
            metas: Vec::with_capacity(n),
            token_bytes: 0,
        }
    }

    /// Next token (ascending) with its df and encoded postings (`None` = overflow).
    fn push(&mut self, t: &'a [u8], df: u32, postings: Option<&[u8]>) {
        self.sorted.push(t);
        self.token_bytes += t.len();
        let Some(enc) = postings else {
            self.metas.push(None);
            return;
        };
        self.metas.push(Some((
            df,
            self.raw_chunks.len() as u32,
            self.chunk.len() as u32,
        )));
        self.chunk.extend_from_slice(enc);
        if self.chunk.len() >= CHUNK_TARGET_BYTES {
            self.raw_chunks.push(std::mem::take(&mut self.chunk));
        }
    }

    fn finish(mut self, ndv: u32) -> Result<BuiltTokens<'a>, String> {
        if !self.chunk.is_empty() {
            self.raw_chunks.push(std::mem::take(&mut self.chunk));
        }
        let chunks: Vec<(Vec<u8>, u32)> = {
            use rayon::prelude::*;
            self.raw_chunks
                .par_iter()
                .map(|c| Ok((zstd3(c)?, c.len() as u32)))
                .collect::<Result<_, String>>()?
        };
        Ok(BuiltTokens {
            ndv,
            tokens: self.sorted,
            metas: self.metas,
            token_bytes: self.token_bytes,
            chunks,
        })
    }
}

/// Append the delta varints of ascending `codes` (first delta from 0) to `out`.
fn encode_postings(out: &mut Vec<u8>, codes: &[u32]) {
    let mut p = 0u32;
    for &c in codes {
        put_varint(out, (c - p) as u64);
        p = c;
    }
}

/// Tokenize `vals`, build the postings of tokens under `cap`, sort the tokens and pack
/// the postings into compressed chunks (shared by every layout). Large dictionaries
/// tokenize on [`ingest_threads`] threads.
fn build_tokens<'a>(vals: &[&'a str], cap: usize) -> Result<BuiltTokens<'a>, String> {
    let threads = crate::format_v2::code_stats::ingest_threads();
    if vals.len() >= PAR_BUILD_MIN_VALS && threads > 1 {
        build_tokens_par(vals, cap, threads)
    } else {
        build_tokens_seq(vals, cap)
    }
}

/// Single-threaded [`build_tokens`].
fn build_tokens_seq<'a>(vals: &[&'a str], cap: usize) -> Result<BuiltTokens<'a>, String> {
    let ndv = u32::try_from(vals.len()).map_err(|_| "dictionary too large")?;
    let cap = u32::try_from(cap).unwrap_or(u32::MAX);

    // Pass 1: intern tokens (borrowed from `vals`) and count entries per token.
    let mut ids: AHashMap<&[u8], u32> = AHashMap::new();
    let mut tokens: Vec<&[u8]> = Vec::new();
    let mut df: Vec<u32> = Vec::new();
    // `last[id]` = code + 1 of the last entry that counted the token (dedup per entry).
    let mut last: Vec<u32> = Vec::new();
    for (code, s) in vals.iter().enumerate() {
        let tag = code as u32 + 1;
        for_each_token(s.as_bytes(), |t| {
            let id = *ids.entry(t).or_insert_with(|| {
                tokens.push(t);
                df.push(0);
                last.push(0);
                tokens.len() as u32 - 1
            });
            if last[id as usize] != tag {
                last[id as usize] = tag;
                df[id as usize] += 1;
            }
        });
    }

    // Pass 2: CSR postings for tokens under the cap (codes ascend by construction).
    let mut start: Vec<u32> = Vec::with_capacity(tokens.len() + 1);
    let mut total = 0u64;
    for &d in &df {
        start.push(total as u32);
        if d <= cap {
            total += d as u64;
        }
    }
    let total = u32::try_from(total).map_err(|_| "token postings exceed 4G entries")?;
    start.push(total);
    let mut postings = vec![0u32; total as usize];
    let mut fill: Vec<u32> = start[..tokens.len()].to_vec();
    last.iter_mut().for_each(|l| *l = 0);
    for (code, s) in vals.iter().enumerate() {
        let tag = code as u32 + 1;
        for_each_token(s.as_bytes(), |t| {
            let id = ids[t] as usize;
            if df[id] <= cap && last[id] != tag {
                last[id] = tag;
                postings[fill[id] as usize] = code as u32;
                fill[id] += 1;
            }
        });
    }
    drop(ids);
    drop(last);
    drop(fill);

    // Sorted tokens + postings chunks in token order.
    let mut order: Vec<u32> = (0..tokens.len() as u32).collect();
    {
        use rayon::prelude::*;
        order.par_sort_unstable_by(|&a, &b| tokens[a as usize].cmp(tokens[b as usize]));
    }
    let mut packer = Packer::new(order.len());
    let mut enc = Vec::new();
    for &id in &order {
        let d = df[id as usize];
        if d > cap {
            packer.push(tokens[id as usize], d, None);
            continue;
        }
        enc.clear();
        encode_postings(
            &mut enc,
            &postings[start[id as usize] as usize..start[id as usize + 1] as usize],
        );
        packer.push(tokens[id as usize], d, Some(&enc));
    }
    packer.finish(ndv)
}

/// Bucket of a token by its first letter: `A..=Z` -> `0..26`, `a..=z` -> `26..52`, which
/// is ascending byte order, so sorted buckets concatenate into the sorted token list.
#[inline]
fn letter_bucket(t: &[u8]) -> usize {
    match t[0] {
        b @ b'A'..=b'Z' => (b - b'A') as usize,
        b => 26 + (b.wrapping_sub(b'a') as usize).min(25),
    }
}

/// Postings under construction: `df` entries, ascending codes `first, rest..` (`rest` is
/// emptied once `df > cap`; a single-entry token allocates nothing).
struct Post {
    df: u32,
    first: u32,
    rest: Vec<u32>,
}

impl Post {
    /// Append `other` (whose codes all follow this one's).
    fn absorb(&mut self, other: Post, cap: u32) {
        if self.df == 0 {
            *self = other;
        } else {
            self.df += other.df;
            if self.df <= cap {
                self.rest.push(other.first);
                self.rest.extend_from_slice(&other.rest);
            } else {
                self.rest = Vec::new();
            }
        }
        if self.df > cap {
            self.rest = Vec::new();
        }
    }
}

/// One thread's tokens with their postings.
type LocalTokens<'a> = AHashMap<&'a [u8], Post>;

/// [`build_tokens`] on `threads` threads: (1) each thread tokenizes a contiguous code
/// range into per-first-letter maps; (2) each first-letter bucket merges the threads'
/// maps in thread order (so postings concatenate in ascending code order), sorts its
/// tokens and encodes their postings; (3) buckets concatenate in order. Byte-identical to
/// [`build_tokens_seq`].
fn build_tokens_par<'a>(
    vals: &[&'a str],
    cap: usize,
    threads: usize,
) -> Result<BuiltTokens<'a>, String> {
    let ndv = u32::try_from(vals.len()).map_err(|_| "dictionary too large")?;
    let cap = u32::try_from(cap).unwrap_or(u32::MAX);
    let threads = threads.clamp(1, vals.len().max(1));
    let per = vals.len().div_ceil(threads);

    // Pass 1: `locals[t][b]` = thread `t`'s tokens starting with bucket letter `b`.
    let locals: Vec<Vec<LocalTokens<'a>>> = std::thread::scope(|sc| {
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                let lo = (t * per).min(vals.len());
                let hi = ((t + 1) * per).min(vals.len());
                sc.spawn(move || {
                    let mut buckets: Vec<LocalTokens<'a>> =
                        (0..LETTER_BUCKETS).map(|_| AHashMap::new()).collect();
                    // `last` of an entry: `first` while `rest` is empty, else `rest`'s
                    // tail; an overflow token tracks the last code in `first`.
                    for (code, s) in vals[lo..hi].iter().enumerate() {
                        let code = (lo + code) as u32;
                        for_each_token(s.as_bytes(), |tok| {
                            let map = &mut buckets[letter_bucket(tok)];
                            let Some(e) = map.get_mut(tok) else {
                                map.insert(
                                    tok,
                                    Post {
                                        df: 1,
                                        first: code,
                                        rest: Vec::new(),
                                    },
                                );
                                return;
                            };
                            let last = if e.df > cap {
                                e.first
                            } else {
                                *e.rest.last().unwrap_or(&e.first)
                            };
                            if last == code {
                                return;
                            }
                            e.df += 1;
                            if e.df <= cap {
                                e.rest.push(code);
                            } else {
                                e.rest = Vec::new();
                                e.first = code;
                            }
                        });
                    }
                    buckets
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("token index build thread panicked"))
            .collect()
    });

    // Pass 2: merge + sort + encode each bucket.
    let mut by_bucket: Vec<Vec<LocalTokens<'a>>> =
        (0..LETTER_BUCKETS).map(|_| Vec::new()).collect();
    for per_thread in locals {
        for (b, m) in per_thread.into_iter().enumerate() {
            by_bucket[b].push(m);
        }
    }
    /// A bucket's sorted `(token, df, postings byte range)` plus its encoded postings.
    type Encoded<'a> = (Vec<(&'a [u8], u32, Option<(usize, usize)>)>, Vec<u8>);
    let slots: Vec<Mutex<Option<Vec<LocalTokens<'a>>>>> =
        by_bucket.into_iter().map(|v| Mutex::new(Some(v))).collect();
    let next = AtomicUsize::new(0);
    let mut encoded: Vec<(usize, Encoded<'a>)> = std::thread::scope(|sc| {
        let handles: Vec<_> = (0..threads.min(LETTER_BUCKETS))
            .map(|_| {
                sc.spawn(|| {
                    let mut out = Vec::new();
                    loop {
                        let b = next.fetch_add(1, Ordering::Relaxed);
                        if b >= LETTER_BUCKETS {
                            break;
                        }
                        let maps = slots[b].lock().unwrap().take().unwrap_or_default();
                        let mut maps = maps.into_iter();
                        let mut merged: LocalTokens<'a> = maps.next().unwrap_or_default();
                        for m in maps {
                            for (tok, post) in m {
                                merged
                                    .entry(tok)
                                    .or_insert(Post {
                                        df: 0,
                                        first: 0,
                                        rest: Vec::new(),
                                    })
                                    .absorb(post, cap);
                            }
                        }
                        let mut toks: Vec<(&'a [u8], Post)> = merged.into_iter().collect();
                        toks.sort_unstable_by(|a, b| a.0.cmp(b.0));
                        let mut bytes = Vec::new();
                        let list = toks
                            .into_iter()
                            .map(|(tok, post)| {
                                if post.df > cap {
                                    return (tok, post.df, None);
                                }
                                let at = bytes.len();
                                put_varint(&mut bytes, post.first as u64);
                                let mut p = post.first;
                                for &c in &post.rest {
                                    put_varint(&mut bytes, (c - p) as u64);
                                    p = c;
                                }
                                (tok, post.df, Some((at, bytes.len())))
                            })
                            .collect();
                        out.push((b, (list, bytes)));
                    }
                    out
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().expect("token index merge thread panicked"))
            .collect()
    });
    encoded.sort_unstable_by_key(|e| e.0);

    // Pass 3: concatenate buckets in ascending byte order.
    let n: usize = encoded.iter().map(|e| e.1 .0.len()).sum();
    let mut packer = Packer::new(n);
    for (_, (list, bytes)) in &encoded {
        for &(tok, df, range) in list {
            packer.push(tok, df, range.map(|(a, b)| &bytes[a..b]));
        }
    }
    packer.finish(ndv)
}

/// Front-coded token stream of `tokens` (the first token stored whole).
fn encode_token_stream(tokens: &[&[u8]], metas: &[Option<(u32, u32, u32)>]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut prev: &[u8] = &[];
    for (t, m) in tokens.iter().zip(metas) {
        let lcp = prev.iter().zip(*t).take_while(|(a, b)| a == b).count();
        put_varint(&mut out, lcp as u64);
        put_varint(&mut out, (t.len() - lcp) as u64);
        out.extend_from_slice(&t[lcp..]);
        prev = t;
        match *m {
            None => put_varint(&mut out, 0),
            Some((d, c, o)) => {
                put_varint(&mut out, d as u64);
                put_varint(&mut out, c as u64);
                put_varint(&mut out, o as u64);
            }
        }
    }
    out
}

/// One compressed `LTX2` token block, before layout.
struct EncodedBlock<'a> {
    comp: Vec<u8>,
    raw_len: u32,
    entries: u32,
    token_bytes: u32,
    first: &'a [u8],
    /// `LTX3` only: [`BLOOM_BYTES_PER_BLOCK`] Bloom bytes.
    bloom: Vec<u8>,
}

/// `LTX3` (with `blooms`) or `LTX2` image with an explicit overflow cap and token block
/// size.
fn encode_token_index_with(
    vals: &[&str],
    cap: usize,
    block_entries: usize,
    blooms: bool,
) -> Result<Vec<u8>, String> {
    let built = build_tokens(vals, cap)?;
    if built
        .chunks
        .iter()
        .any(|&(_, raw_len)| raw_len > MAX_CHUNK_RAW)
    {
        return Err(ERR_EXCEEDS_CAP.into());
    }
    let block_entries = block_entries.max(1);
    let blocks: Vec<EncodedBlock<'_>> = {
        use rayon::prelude::*;
        built
            .tokens
            .par_chunks(block_entries)
            .zip(built.metas.par_chunks(block_entries))
            .map(|(toks, metas)| {
                let raw = encode_token_stream(toks, metas);
                if raw.len() > MAX_BLOCK_RAW as usize {
                    return Err(ERR_EXCEEDS_CAP.into());
                }
                let tb: usize = toks.iter().map(|t| t.len()).sum();
                Ok(EncodedBlock {
                    comp: zstd3(&raw)?,
                    raw_len: u32_of(raw.len())?,
                    entries: toks.len() as u32,
                    token_bytes: u32_of(tb)?,
                    first: toks[0],
                    bloom: if blooms {
                        block_bloom(toks)
                    } else {
                        Vec::new()
                    },
                })
            })
            .collect::<Result<_, String>>()?
    };
    let firsts_len: usize = blocks.iter().map(|b| b.first.len()).sum();
    let blooms_len: usize = blocks.iter().map(|b| b.bloom.len()).sum();
    let header_len = HEADER_FIXED
        + built.chunks.len() * CHUNK_ENTRY
        + blocks.len() * BLOCK_ENTRY
        + firsts_len
        + blooms_len;
    let blocks_len: usize = blocks.iter().map(|b| b.comp.len()).sum();
    let chunks_len: usize = built.chunks.iter().map(|c| c.0.len()).sum();
    let mut out = Vec::with_capacity(header_len + blocks_len + chunks_len);
    out.extend_from_slice(if blooms { MAGIC_V3 } else { MAGIC_V2 });
    for v in [
        built.ndv,
        u32_of(built.tokens.len())?,
        u32_of(built.token_bytes)?,
        u32_of(built.chunks.len())?,
        u32_of(blocks.len())?,
        u32_of(firsts_len)?,
    ] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    let mut off = (header_len + blocks_len) as u64;
    for (comp, raw_len) in &built.chunks {
        out.extend_from_slice(&off.to_le_bytes());
        out.extend_from_slice(&(comp.len() as u32).to_le_bytes());
        out.extend_from_slice(&raw_len.to_le_bytes());
        off += comp.len() as u64;
    }
    let mut off = header_len as u64;
    for b in &blocks {
        out.extend_from_slice(&off.to_le_bytes());
        for v in [
            b.comp.len() as u32,
            b.raw_len,
            b.entries,
            b.token_bytes,
            b.first.len() as u32,
        ] {
            out.extend_from_slice(&v.to_le_bytes());
        }
        off += b.comp.len() as u64;
    }
    for b in &blocks {
        out.extend_from_slice(b.first);
    }
    for b in &blocks {
        out.extend_from_slice(&b.bloom);
    }
    for b in &blocks {
        out.extend_from_slice(&b.comp);
    }
    for (comp, _) in &built.chunks {
        out.extend_from_slice(comp);
    }
    debug_assert_eq!(out.len(), header_len + blocks_len + chunks_len);
    Ok(out)
}

/// Legacy `LTX1` image (one monolithic token table), kept to test backward compatibility.
#[cfg(test)]
fn encode_token_index_v1(vals: &[&str], cap: usize) -> Result<Vec<u8>, String> {
    let built = build_tokens(vals, cap)?;
    let tokdict = encode_token_stream(&built.tokens, &built.metas);
    let tokdict_comp = zstd3(&tokdict)?;
    let header_len = HEADER_FIXED + built.chunks.len() * CHUNK_ENTRY;
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC_V1);
    for v in [
        built.ndv,
        u32_of(built.tokens.len())?,
        u32_of(built.token_bytes)?,
        u32_of(built.chunks.len())?,
        u32_of(tokdict.len())?,
        u32_of(tokdict_comp.len())?,
    ] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    let mut off = (header_len + tokdict_comp.len()) as u64;
    for (comp, raw_len) in &built.chunks {
        out.extend_from_slice(&off.to_le_bytes());
        out.extend_from_slice(&(comp.len() as u32).to_le_bytes());
        out.extend_from_slice(&raw_len.to_le_bytes());
        off += comp.len() as u64;
    }
    out.extend_from_slice(&tokdict_comp);
    for (comp, _) in &built.chunks {
        out.extend_from_slice(comp);
    }
    Ok(out)
}

/// Result of [`TokenIndex::lookup_contains`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TokenMatch {
    /// Exactly the ascending codes whose entry contains the needle.
    Exact(Vec<u32>),
    /// Ascending codes that include every matching entry (verify each).
    Candidates(Vec<u32>),
    /// The index cannot narrow this needle (short, no letters, or an overflow token).
    Fallback,
}

#[derive(Debug, Clone, Copy)]
struct ChunkRef {
    offset: u64,
    comp_len: u32,
    raw_len: u32,
}

/// One compressed token table (a whole `LTX1` table or one `LTX2` block).
#[derive(Debug, Clone, Copy)]
struct TableRef {
    offset: u64,
    comp_len: u32,
    raw_len: u32,
    entries: u32,
    token_bytes: u32,
}

/// The token table layout of an opened index.
enum TokTable {
    /// `LTX1`: one table, cached under [`TOKDICT_KEY`].
    Mono(TableRef),
    /// `LTX2`: independent blocks plus their resident first tokens (`first_at` has one
    /// more entry than `blocks`).
    Blocked {
        blocks: Vec<TableRef>,
        firsts: Vec<u8>,
        first_at: Vec<usize>,
        /// `LTX3` only: the per-block Bloom section, read on the first substring scan.
        bloom: Option<BloomSection>,
    },
}

/// The lazily read Bloom section of an `LTX3` index (exact and prefix lookups never read
/// it; the first substring scan reads it whole in one `pread`).
struct BloomSection {
    offset: u64,
    len: usize,
    data: Mutex<Option<Arc<Vec<u8>>>>,
}

impl BloomSection {
    fn load(&self, file: &File) -> Result<Arc<Vec<u8>>, String> {
        let mut slot = self.data.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(d) = slot.as_ref() {
            return Ok(d.clone());
        }
        let mut buf = vec![0u8; self.len];
        file.read_exact_at(&mut buf, self.offset)
            .map_err(|e| format!("read token index blooms: {e}"))?;
        let d = Arc::new(buf);
        *slot = Some(d.clone());
        Ok(d)
    }
}

/// An opened `.tidx` file: only the fixed header, the chunk index and (for `LTX2`) the
/// block index are resident.
pub(crate) struct TokenIndex {
    file: Arc<File>,
    stamp: FileStamp,
    ndv: u32,
    num_tokens: u32,
    chunks: Vec<ChunkRef>,
    table: TokTable,
}

impl std::fmt::Debug for TokenIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenIndex")
            .field("ndv", &self.ndv)
            .field("num_tokens", &self.num_tokens)
            .finish()
    }
}

/// How a matching token must relate to the letter span looked up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpanRule {
    Contains,
    StartsWith,
    EndsWith,
    Equals,
}

#[inline]
fn read_u32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

#[inline]
fn read_u64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

/// Decoded token table: `n u32 | (n+1) u32 offsets | n x (df, chunk, offset) u32 | bytes`.
struct TokDict(Arc<Vec<u8>>);

impl TokDict {
    fn len(&self) -> usize {
        read_u32(&self.0, 0) as usize
    }
    fn offset(&self, i: usize) -> usize {
        read_u32(&self.0, 4 + i * 4) as usize
    }
    fn data_at(&self) -> usize {
        4 + (self.len() + 1) * 4 + self.len() * 12
    }
    fn data(&self) -> &[u8] {
        &self.0[self.data_at()..]
    }
    fn token(&self, i: usize) -> &[u8] {
        let d = self.data_at();
        &self.0[d + self.offset(i)..d + self.offset(i + 1)]
    }
    /// `(df, chunk, offset)`; `df == 0` marks an overflow token.
    fn meta(&self, i: usize) -> (u32, u32, u32) {
        let at = 4 + (self.len() + 1) * 4 + i * 12;
        (
            read_u32(&self.0, at),
            read_u32(&self.0, at + 4),
            read_u32(&self.0, at + 8),
        )
    }
}

/// Bytes of a decoded table of `n` tokens with `token_bytes` token bytes.
fn decoded_len(n: usize, token_bytes: usize) -> Option<usize> {
    n.checked_add(1)?
        .checked_mul(4)?
        .checked_add(4)?
        .checked_add(n.checked_mul(12)?)?
        .checked_add(token_bytes)
}

/// Decode a front-coded token stream of `n` tokens (`token_bytes` bytes in all) into the
/// [`TokDict`] layout, rejecting anything inconsistent with the header values.
fn decode_tokdict(
    raw: &[u8],
    n: usize,
    token_bytes: usize,
    n_chunks: u64,
    ndv: u64,
) -> Result<Vec<u8>, String> {
    const BAD: &str = "corrupt token table";
    // Every token costs at least 3 encoded bytes (lcp, suffix_len, df varints): bound
    // the header-sized allocation by the decompressed table actually present.
    if n > raw.len() / 3 {
        return Err(BAD.into());
    }
    let meta_at = n
        .checked_add(1)
        .and_then(|k| k.checked_mul(4))
        .and_then(|k| k.checked_add(4))
        .ok_or(BAD)?;
    let data_at = n
        .checked_mul(12)
        .and_then(|k| k.checked_add(meta_at))
        .ok_or(BAD)?;
    let mut out = vec![0u8; data_at];
    // Front coding makes decoded bytes legitimately exceed `raw.len()`, so `token_bytes`
    // cannot be rejected against it; cap the up-front reserve instead (growth past it is
    // still bounded by the per-token `token_bytes` check below).
    out.reserve(token_bytes.min(raw.len().saturating_mul(8)));
    out[0..4].copy_from_slice(&(n as u32).to_le_bytes());
    let mut pos = 0usize;
    let mut prev_start = data_at;
    for i in 0..n {
        let lcp = get_varint(raw, &mut pos).ok_or(BAD)? as usize;
        let suf = get_varint(raw, &mut pos).ok_or(BAD)? as usize;
        let start = out.len();
        let grown = (start - data_at)
            .checked_add(lcp)
            .and_then(|k| k.checked_add(suf))
            .ok_or(BAD)?;
        if lcp > start - prev_start || grown > token_bytes {
            return Err(BAD.into());
        }
        let end = pos.checked_add(suf).ok_or(BAD)?;
        let suffix = raw.get(pos..end).ok_or(BAD)?;
        out.extend_from_within(prev_start..prev_start + lcp);
        out.extend_from_slice(suffix);
        pos = end;
        prev_start = start;
        let df = get_varint(raw, &mut pos).ok_or(BAD)?;
        let (chunk, off) = if df == 0 {
            (0, 0)
        } else {
            let c = get_varint(raw, &mut pos).ok_or(BAD)?;
            let o = get_varint(raw, &mut pos).ok_or(BAD)?;
            if c >= n_chunks || df > ndv {
                return Err(BAD.into());
            }
            (c as u32, u32::try_from(o).map_err(|_| BAD)?)
        };
        let rel = (start - data_at) as u32;
        out[4 + i * 4..8 + i * 4].copy_from_slice(&rel.to_le_bytes());
        let m = meta_at + i * 12;
        out[m..m + 4].copy_from_slice(&(df as u32).to_le_bytes());
        out[m + 4..m + 8].copy_from_slice(&chunk.to_le_bytes());
        out[m + 8..m + 12].copy_from_slice(&off.to_le_bytes());
    }
    if pos != raw.len() || out.len() - data_at != token_bytes {
        return Err(BAD.into());
    }
    let end = (out.len() - data_at) as u32;
    out[4 + n * 4..8 + n * 4].copy_from_slice(&end.to_le_bytes());
    Ok(out)
}

/// Indices of tokens of `td` relating to `span` by `rule` (ascending).
fn matching_tokens(td: &TokDict, span: &[u8], rule: SpanRule) -> Vec<usize> {
    let n = td.len();
    let lower = |key: &[u8]| {
        let (mut lo, mut hi) = (0usize, n);
        while lo < hi {
            let mid = (lo + hi) / 2;
            if td.token(mid) < key {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    };
    match rule {
        SpanRule::Equals => {
            let i = lower(span);
            (i < n && td.token(i) == span)
                .then_some(i)
                .into_iter()
                .collect()
        }
        SpanRule::StartsWith => (lower(span)..n)
            .take_while(|&i| td.token(i).starts_with(span))
            .collect(),
        SpanRule::Contains | SpanRule::EndsWith => {
            // One SIMD pass over the contiguous token bytes; hits map to tokens via
            // binary search on the offsets.
            let finder = memmem::Finder::new(span);
            let data = td.data();
            let mut out = Vec::new();
            let mut pos = 0usize;
            let mut first = 0usize;
            while first < n {
                let Some(rel) = finder.find(&data[pos..]) else {
                    break;
                };
                let at = pos + rel;
                let (mut lo, mut hi) = (first, n);
                while lo + 1 < hi {
                    let mid = (lo + hi) / 2;
                    if td.offset(mid) <= at {
                        lo = mid;
                    } else {
                        hi = mid;
                    }
                }
                let end = td.offset(lo + 1);
                let ok = match rule {
                    SpanRule::Contains => at + span.len() <= end,
                    _ => at + span.len() == end,
                };
                if ok || at + span.len() > end {
                    if ok {
                        out.push(lo);
                    }
                    first = lo + 1;
                    pos = end;
                } else {
                    pos = at + 1;
                }
            }
            out
        }
    }
}

/// Postings reference of one token: `(chunk, offset, df)`.
type PostingRef = (u32, u32, u32);

/// Postings references `(chunk, offset, df)` of tokens `hits` of `td`, or `None` when one
/// of them is an overflow token.
fn postings_refs(td: &TokDict, hits: &[usize], out: &mut Vec<PostingRef>) -> bool {
    for &t in hits {
        let (df, chunk, off) = td.meta(t);
        if df == 0 {
            return false;
        }
        out.push((chunk, off, df));
    }
    true
}

impl TokenIndex {
    /// Open `path`; `Ok(None)` when the file does not exist.
    pub(crate) fn open(path: &Path) -> Result<Option<Self>, String> {
        if !path.exists() {
            return Ok(None);
        }
        let file = open_cached_bin_file(path.to_path_buf())?;
        let meta = file
            .metadata()
            .map_err(|e| format!("stat {}: {e}", path.display()))?;
        Self::from_file(file, FileStamp::from_meta(&meta), meta.len())
            .map(Some)
            .map_err(|e| format!("{e} in {}", path.display()))
    }

    fn from_file(file: Arc<File>, stamp: FileStamp, file_len: u64) -> Result<Self, String> {
        const CORRUPT: &str = "corrupt token index header";
        let read_at = |buf: &mut [u8], at: u64| {
            file.read_exact_at(buf, at)
                .map_err(|e| format!("read token index: {e}"))
        };
        if file_len < HEADER_FIXED as u64 {
            return Err(CORRUPT.into());
        }
        let mut head = [0u8; HEADER_FIXED];
        read_at(&mut head, 0)?;
        let (v2, v3) = match &head[..4] {
            m if m == MAGIC_V3 => (true, true),
            m if m == MAGIC_V2 => (true, false),
            m if m == MAGIC_V1 => (false, false),
            _ => return Err(CORRUPT.into()),
        };
        let ndv = read_u32(&head, 4);
        let num_tokens = read_u32(&head, 8);
        let token_bytes = read_u32(&head, 12);
        let num_chunks = read_u32(&head, 16) as u64;
        let (f5, f6) = (read_u32(&head, 20), read_u32(&head, 24));
        // Everything resident is bounded by the file size before it is allocated.
        let chunk_idx_len = num_chunks * CHUNK_ENTRY as u64;
        let block_idx_len = if v2 {
            f5 as u64 * BLOCK_ENTRY as u64 + f6 as u64
        } else {
            0
        };
        let bloom_offset = HEADER_FIXED as u64 + chunk_idx_len + block_idx_len;
        // `LTX3`: num_blocks x 8 KiB of Bloom bytes follow the first tokens (bounded by the
        // file size here, read only on the first substring scan).
        let bloom_len = if v3 {
            f5 as u64 * BLOOM_BYTES_PER_BLOCK as u64
        } else {
            0
        };
        let header_len = bloom_offset + bloom_len;
        let tables_min = if v2 { 0 } else { f6 as u64 };
        if header_len + tables_min > file_len {
            return Err(CORRUPT.into());
        }
        let mut idx = vec![0u8; (chunk_idx_len + block_idx_len) as usize];
        read_at(&mut idx, HEADER_FIXED as u64)?;
        let (chunk_idx, block_idx) = idx.split_at(chunk_idx_len as usize);
        let chunks = chunk_idx
            .as_chunks::<CHUNK_ENTRY>()
            .0
            .iter()
            .map(|e| ChunkRef {
                offset: read_u64(e, 0),
                comp_len: read_u32(e, 8),
                raw_len: read_u32(e, 12),
            })
            .collect::<Vec<_>>();
        let bad_range = |offset: u64, len: u32| {
            offset == TOKDICT_KEY
                || offset < header_len
                || offset.checked_add(len as u64).is_none_or(|e| e > file_len)
        };
        // `TOKDICT_KEY` is reserved as the `LTX1` token table's cache key: a chunk at that
        // offset would alias it in the block cache.
        if chunks
            .iter()
            .any(|c| bad_range(c.offset, c.comp_len) || c.raw_len > MAX_CHUNK_RAW)
        {
            return Err(CORRUPT.into());
        }
        let table = if v2 {
            let num_blocks = f5 as usize;
            let (entries, firsts) = block_idx.split_at(num_blocks * BLOCK_ENTRY);
            let mut blocks = Vec::with_capacity(num_blocks);
            let mut first_at = Vec::with_capacity(num_blocks + 1);
            first_at.push(0usize);
            let (mut sum_entries, mut sum_bytes) = (0u64, 0u64);
            for e in entries.as_chunks::<BLOCK_ENTRY>().0 {
                let t = TableRef {
                    offset: read_u64(e, 0),
                    comp_len: read_u32(e, 8),
                    raw_len: read_u32(e, 12),
                    entries: read_u32(e, 16),
                    token_bytes: read_u32(e, 20),
                };
                let first_len = read_u32(e, 24) as usize;
                let at = *first_at.last().unwrap();
                let end = at.checked_add(first_len).ok_or(CORRUPT)?;
                if t.entries == 0
                    || first_len < MIN_TOKEN_LEN
                    || first_len > t.token_bytes as usize
                    || end > firsts.len()
                    || t.raw_len > MAX_BLOCK_RAW
                    || bad_range(t.offset, t.comp_len)
                {
                    return Err(CORRUPT.into());
                }
                // First tokens ascend strictly (blocks partition the sorted token list).
                if !blocks.is_empty() && firsts[first_at[first_at.len() - 2]..at] >= firsts[at..end]
                {
                    return Err(CORRUPT.into());
                }
                sum_entries += t.entries as u64;
                sum_bytes += t.token_bytes as u64;
                first_at.push(end);
                blocks.push(t);
            }
            if sum_entries != num_tokens as u64
                || sum_bytes != token_bytes as u64
                || *first_at.last().unwrap() != firsts.len()
            {
                return Err(CORRUPT.into());
            }
            TokTable::Blocked {
                blocks,
                firsts: firsts.to_vec(),
                first_at,
                bloom: v3.then(|| BloomSection {
                    offset: bloom_offset,
                    len: bloom_len as usize,
                    data: Mutex::new(None),
                }),
            }
        } else {
            if f5 > MAX_MONO_RAW {
                return Err(CORRUPT.into());
            }
            TokTable::Mono(TableRef {
                offset: header_len,
                comp_len: f6,
                raw_len: f5,
                entries: num_tokens,
                token_bytes,
            })
        };
        Ok(Self {
            file,
            stamp,
            ndv,
            num_tokens,
            chunks,
            table,
        })
    }

    /// Dictionary entries this index was built over.
    pub(crate) fn ndv(&self) -> usize {
        self.ndv as usize
    }

    /// Token table blocks (1 for an `LTX1` index).
    #[cfg(test)]
    fn num_blocks(&self) -> usize {
        match &self.table {
            TokTable::Mono(_) => 1,
            TokTable::Blocked { blocks, .. } => blocks.len(),
        }
    }

    /// Decode (or fetch from the block cache) one token table cached under `key_off`.
    fn load_table(&self, t: TableRef, key_off: u64) -> Result<TokDict, String> {
        const BAD: &str = "corrupt token table";
        let n = t.entries as usize;
        let want = decoded_len(n, t.token_bytes as usize).ok_or(BAD)?;
        let key = BlockKey::new(self.stamp, key_off);
        let cache = block_cache::global();
        if let Some(hit) = cache.and_then(|c| c.get(&key, want)) {
            return Ok(TokDict(hit));
        }
        let mut comp = vec![0u8; t.comp_len as usize];
        self.file
            .read_exact_at(&mut comp, t.offset)
            .map_err(|e| format!("read token table: {e}"))?;
        let raw = zstd::bulk::decompress(&comp, t.raw_len as usize)
            .map_err(|e| format!("zstd decompress token table: {e}"))?;
        if raw.len() != t.raw_len as usize {
            return Err(BAD.into());
        }
        let decoded = Arc::new(decode_tokdict(
            &raw,
            n,
            t.token_bytes as usize,
            self.chunks.len() as u64,
            self.ndv as u64,
        )?);
        Ok(TokDict(match cache {
            Some(c) => c.insert(key, decoded),
            None => decoded,
        }))
    }

    /// `LTX2` block `b`, checked against its resident first token.
    fn block(
        &self,
        blocks: &[TableRef],
        firsts: &[u8],
        first_at: &[usize],
        b: usize,
    ) -> Result<TokDict, String> {
        let t = blocks[b];
        let td = self.load_table(t, t.offset)?;
        if td.len() == 0 || td.token(0) != &firsts[first_at[b]..first_at[b + 1]] {
            return Err("corrupt token table block".into());
        }
        Ok(td)
    }

    fn chunk(&self, idx: usize) -> Result<Arc<Vec<u8>>, String> {
        let c = *self.chunks.get(idx).ok_or("token chunk out of range")?;
        let key = BlockKey::new(self.stamp, c.offset);
        let cache = block_cache::global();
        if let Some(hit) = cache.and_then(|ca| ca.get(&key, c.raw_len as usize)) {
            return Ok(hit);
        }
        let mut comp = vec![0u8; c.comp_len as usize];
        self.file
            .read_exact_at(&mut comp, c.offset)
            .map_err(|e| format!("read token postings: {e}"))?;
        let raw = Arc::new(
            zstd::bulk::decompress(&comp, c.raw_len as usize)
                .map_err(|e| format!("zstd decompress token postings: {e}"))?,
        );
        if raw.len() != c.raw_len as usize {
            return Err("corrupt token postings chunk".into());
        }
        Ok(match cache {
            Some(ca) => ca.insert(key, raw),
            None => raw,
        })
    }

    /// Postings references `(chunk, offset, df)` of every token relating to `span` by
    /// `rule`, or `None` when one of them is an overflow token. `LTX2` blocks are
    /// binary-searched (`Equals` / `StartsWith`) or scanned on up to `workers` threads
    /// (`Contains` / `EndsWith`), stopping as soon as any thread meets an overflow token.
    fn matching_refs(
        &self,
        span: &[u8],
        rule: SpanRule,
        workers: usize,
    ) -> Result<Option<Vec<PostingRef>>, String> {
        let mut refs = Vec::new();
        let (blocks, firsts, first_at) = match &self.table {
            TokTable::Mono(t) => {
                let td = self.load_table(*t, TOKDICT_KEY)?;
                let hits = matching_tokens(&td, span, rule);
                return Ok(postings_refs(&td, &hits, &mut refs).then_some(refs));
            }
            TokTable::Blocked {
                blocks,
                firsts,
                first_at,
                ..
            } => (blocks.as_slice(), firsts.as_slice(), first_at.as_slice()),
        };
        let nb = blocks.len();
        let first = |b: usize| &firsts[first_at[b]..first_at[b + 1]];
        if matches!(rule, SpanRule::Equals | SpanRule::StartsWith) {
            // Last block whose first token is <= span (block 0 when none is).
            let (mut lo, mut hi) = (0usize, nb);
            while lo < hi {
                let mid = (lo + hi) / 2;
                if first(mid) <= span {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            let mut b = lo.saturating_sub(1);
            while b < nb {
                let td = self.block(blocks, firsts, first_at, b)?;
                let hits = matching_tokens(&td, span, rule);
                if !postings_refs(&td, &hits, &mut refs) {
                    return Ok(None);
                }
                // Prefix matches continue into the next block only if it starts with one.
                if rule == SpanRule::StartsWith && b + 1 < nb && first(b + 1).starts_with(span) {
                    b += 1;
                } else {
                    break;
                }
            }
            return Ok(Some(refs));
        }
        // `LTX3`: a block lacking any trigram / quadgram of `span` holds no token containing
        // it (every window of a substring is a window of the token), so it is skipped
        // without a read.
        let blooms = match &self.table {
            TokTable::Blocked {
                bloom: Some(bs), ..
            } => Some(bs.load(&self.file)?),
            _ => None,
        };
        let probes = bloom_probes(span);
        let may_hold = |b: usize| {
            blooms.as_ref().is_none_or(|bl| {
                let at = b * BLOOM_BYTES_PER_BLOCK;
                let blk = &bl[at..at + BLOOM_BYTES_PER_BLOCK];
                probes.iter().all(|&(i, m)| blk[i] & m != 0)
            })
        };
        let next = AtomicUsize::new(0);
        let stop = AtomicBool::new(false);
        let overflow = AtomicBool::new(false);
        let first_err: Mutex<Option<String>> = Mutex::new(None);
        let scan = |_: usize| {
            let mut local = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                let b = next.fetch_add(1, Ordering::Relaxed);
                if b >= nb {
                    break;
                }
                if !may_hold(b) {
                    continue;
                }
                match self.block(blocks, firsts, first_at, b) {
                    Ok(td) => {
                        let hits = matching_tokens(&td, span, rule);
                        if !postings_refs(&td, &hits, &mut local) {
                            overflow.store(true, Ordering::Relaxed);
                            stop.store(true, Ordering::Relaxed);
                        }
                    }
                    Err(e) => {
                        first_err.lock().unwrap().get_or_insert(e);
                        stop.store(true, Ordering::Relaxed);
                    }
                }
            }
            local
        };
        let threads = workers.clamp(1, nb.max(1));
        let parts: Vec<Vec<PostingRef>> = if threads == 1 {
            vec![scan(0)]
        } else {
            use rayon::prelude::*;
            (0..threads).into_par_iter().map(scan).collect()
        };
        if let Some(e) = first_err.into_inner().unwrap() {
            return Err(e);
        }
        if overflow.load(Ordering::Relaxed) {
            return Ok(None);
        }
        refs.extend(parts.into_iter().flatten());
        Ok(Some(refs))
    }

    /// Dictionary codes whose entry contains `needle` (exact-case `LIKE '%needle%'`); see
    /// the module docs for the guarantees. A substring scan of an `LTX2` token table runs
    /// on up to `workers` threads.
    pub(crate) fn lookup_contains(
        &self,
        needle: &[u8],
        workers: usize,
    ) -> Result<TokenMatch, String> {
        let Some((s, e, rule)) = best_span(needle) else {
            return Ok(TokenMatch::Fallback);
        };
        let Some(refs) = self.matching_refs(&needle[s..e], rule, workers)? else {
            return Ok(TokenMatch::Fallback);
        };
        self.resolve(refs, s == 0 && e == needle.len())
    }

    /// [`Self::lookup_contains`] restricted to answers found by binary search in one or
    /// two token blocks: the needle's best letter span must be bounded by a non-letter on
    /// its left (an exact or prefix token lookup). `Ok(None)` when it is not, when the
    /// index is a monolithic `LTX1` table, or when the lookup meets an overflow token.
    pub(crate) fn lookup_bounded(&self, needle: &[u8]) -> Result<Option<TokenMatch>, String> {
        let Some((s, e, rule)) = best_span(needle) else {
            return Ok(None);
        };
        if !matches!(rule, SpanRule::Equals | SpanRule::StartsWith)
            || matches!(self.table, TokTable::Mono(_))
        {
            return Ok(None);
        }
        match self.matching_refs(&needle[s..e], rule, 1)? {
            Some(refs) => self.resolve(refs, false).map(Some),
            None => Ok(None),
        }
    }

    /// Decode the postings `refs` into sorted, deduplicated codes.
    fn resolve(&self, mut refs: Vec<PostingRef>, exact: bool) -> Result<TokenMatch, String> {
        refs.sort_unstable();
        // `df`s come from the file: bound the up-front reservation.
        let want: usize = refs.iter().map(|r| r.2 as usize).sum();
        let mut codes: Vec<u32> = Vec::with_capacity(want.min(self.ndv as usize).min(1 << 20));
        let mut cur: Option<(u32, Arc<Vec<u8>>)> = None;
        for (chunk, off, df) in refs {
            if cur.as_ref().map(|c| c.0) != Some(chunk) {
                cur = Some((chunk, self.chunk(chunk as usize)?));
            }
            let buf = &cur.as_ref().unwrap().1;
            let mut pos = off as usize;
            let mut code = 0u64;
            for _ in 0..df {
                code += get_varint(buf, &mut pos).ok_or("corrupt token postings")?;
                if code >= self.ndv as u64 {
                    return Err("token posting out of range".into());
                }
                codes.push(code as u32);
            }
        }
        codes.sort_unstable();
        codes.dedup();
        Ok(if exact {
            TokenMatch::Exact(codes)
        } else {
            TokenMatch::Candidates(codes)
        })
    }
}

/// The longest maximal letter span `needle[s..e]` (`>= MIN_TOKEN_LEN`) and how a token
/// must relate to it: a span touching a non-letter on a side must end the token there.
fn best_span(needle: &[u8]) -> Option<(usize, usize, SpanRule)> {
    let mut best: Option<(usize, usize)> = None;
    let mut i = 0usize;
    while i < needle.len() {
        if !needle[i].is_ascii_alphabetic() {
            i += 1;
            continue;
        }
        let s = i;
        while i < needle.len() && needle[i].is_ascii_alphabetic() {
            i += 1;
        }
        if best.is_none_or(|(a, b)| i - s > b - a) {
            best = Some((s, i));
        }
    }
    let (s, e) = best.filter(|(s, e)| e - s >= MIN_TOKEN_LEN)?;
    let rule = match (s > 0, e < needle.len()) {
        (false, false) => SpanRule::Contains,
        (true, false) => SpanRule::StartsWith,
        (false, true) => SpanRule::EndsWith,
        (true, true) => SpanRule::Equals,
    };
    Some((s, e, rule))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn try_open_image(name: &str, image: &[u8]) -> Result<Option<TokenIndex>, String> {
        let dir = std::env::temp_dir().join(format!(
            "lamina_tidx_{name}_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("col_0.tidx");
        std::fs::write(&p, image).unwrap();
        TokenIndex::open(&p)
    }

    fn open_image(name: &str, image: &[u8]) -> TokenIndex {
        try_open_image(name, image).unwrap().unwrap()
    }

    fn brute(vals: &[String], needle: &str) -> Vec<u32> {
        (0..vals.len() as u32)
            .filter(|&c| vals[c as usize].contains(needle))
            .collect()
    }

    fn check_with(idx: &TokenIndex, vals: &[String], needle: &str, workers: usize) -> TokenMatch {
        let want = brute(vals, needle);
        let got = idx.lookup_contains(needle.as_bytes(), workers).unwrap();
        match &got {
            TokenMatch::Exact(c) => assert_eq!(c, &want, "exact {needle:?}"),
            TokenMatch::Candidates(c) => {
                let set: std::collections::HashSet<u32> = c.iter().copied().collect();
                assert!(c.windows(2).all(|w| w[0] < w[1]));
                for w in &want {
                    assert!(set.contains(w), "false negative {w} for {needle:?}");
                }
            }
            TokenMatch::Fallback => {}
        }
        got
    }

    fn check(idx: &TokenIndex, vals: &[String], needle: &str) -> TokenMatch {
        let one = check_with(idx, vals, needle, 1);
        assert_eq!(check_with(idx, vals, needle, 4), one, "{needle:?}");
        one
    }

    fn refs(vals: &[String]) -> Vec<&str> {
        vals.iter().map(String::as_str).collect()
    }

    fn sample_vals() -> Vec<String> {
        let mut v: Vec<String> = (0..6000)
            .map(|i| match i % 5 {
                0 => format!("http://www.google.com/search?q={i}"),
                1 => format!("https://Google.de/maps/{i}"),
                2 => format!("http://example{}.org/page{i}.html", i % 13),
                3 => format!("Title Googleplex number{i}"),
                _ => format!("x{i}y"),
            })
            .collect();
        v.push(String::new());
        v.push("ab".into());
        v.push("ünïcödé googly".into());
        v.sort();
        v.dedup();
        v
    }

    /// Distinct rare letter tokens: `i` spelled with letters `a..j`.
    fn word(i: usize) -> String {
        format!("{i:06}")
            .bytes()
            .map(|b| (b'a' + (b - b'0')) as char)
            .collect()
    }

    #[test]
    fn tokens_are_maximal_alpha_runs() {
        let mut got = Vec::new();
        for_each_token(b"ab http://www.Google.com/x1yzw9abc", |t| {
            got.push(t.to_vec())
        });
        let want: Vec<&[u8]> = vec![b"http", b"www", b"Google", b"com", b"yzw", b"abc"];
        assert_eq!(got, want);
    }

    fn assert_lookup_modes(idx: &TokenIndex, vals: &[String]) {
        assert_eq!(idx.ndv(), vals.len());
        // Exact-case pure-letter needles: exact answers.
        assert!(matches!(check(idx, vals, "Google"), TokenMatch::Exact(_)));
        assert!(matches!(check(idx, vals, "oogl"), TokenMatch::Exact(_)));
        assert!(matches!(check(idx, vals, "googly"), TokenMatch::Exact(c) if c.len() == 1));
        assert!(matches!(check(idx, vals, "zzzq"), TokenMatch::Exact(c) if c.is_empty()));
        // `google` lives in 1,200 entries, below the 2,048 floor of the cap.
        assert!(matches!(check(idx, vals, "google"), TokenMatch::Exact(_)));
        // Exact case only: `GOOGLE` matches no entry.
        assert!(matches!(check(idx, vals, "GOOGLE"), TokenMatch::Exact(c) if c.is_empty()));
        // Non-letter needles: candidates (span rules Equals / StartsWith / EndsWith).
        assert!(matches!(
            check(idx, vals, ".google."),
            TokenMatch::Candidates(_)
        ));
        assert!(matches!(
            check(idx, vals, "/maps/1"),
            TokenMatch::Candidates(_)
        ));
        assert!(matches!(
            check(idx, vals, "Title Goo"),
            TokenMatch::Candidates(_)
        ));
        assert!(matches!(check(idx, vals, "s/12"), TokenMatch::Fallback));
        // Short needles and needles without letters.
        for n in ["go", "", "12", "x1"] {
            assert_eq!(check(idx, vals, n), TokenMatch::Fallback);
        }
        // `http` occurs in 3,600 entries > 2,048: overflow.
        assert_eq!(check(idx, vals, "http"), TokenMatch::Fallback);
        assert_eq!(check(idx, vals, "ttp"), TokenMatch::Fallback);
    }

    #[test]
    fn lookup_modes_are_sound() {
        let vals = sample_vals();
        let idx = open_image("modes", &encode_token_index(&refs(&vals)).unwrap());
        assert_lookup_modes(&idx, &vals);
    }

    #[test]
    fn ltx1_files_stay_readable() {
        let vals = sample_vals();
        let r = refs(&vals);
        let v1 = encode_token_index_v1(&r, overflow_cap(r.len())).unwrap();
        assert_eq!(&v1[..4], MAGIC_V1);
        let idx = open_image("v1", &v1);
        assert!(matches!(idx.table, TokTable::Mono(_)));
        assert_lookup_modes(&idx, &vals);
        let v2 = open_image("v2", &encode_token_index(&r).unwrap());
        for n in [
            "Google",
            "oogl",
            ".google.",
            "/maps/1",
            "Title Goo",
            "ample",
            "html",
        ] {
            assert_eq!(
                idx.lookup_contains(n.as_bytes(), 1).unwrap(),
                v2.lookup_contains(n.as_bytes(), 3).unwrap(),
                "{n:?}"
            );
        }
    }

    #[test]
    fn small_blocks_match_brute_force_for_every_rule() {
        // Tiny blocks put every rule's matches across block boundaries.
        let mut vals: Vec<String> = (0..3000)
            .map(|i| {
                let w = word(i);
                format!("{w}/pre{} {}suf.{w}x", &w[..3], &w[2..])
            })
            .collect();
        vals.sort();
        let r = refs(&vals);
        for block in [1, 7, 64, 100_000] {
            let idx = open_image(
                &format!("blk{block}"),
                &encode_token_index_with(&r, overflow_cap(r.len()), block, true).unwrap(),
            );
            if block < 100 {
                assert!(idx.num_blocks() > 10);
            }
            for n in [
                "abc", "preaab", "/preaa", "aaasuf.", "aab", ".aaaabc", "/preaaa ", "zzz", "pre",
                "jjjjj", "cdx",
            ] {
                check(&idx, &vals, n);
            }
            // Equals / StartsWith on the very first and last tokens.
            let first = &vals[0][..6];
            assert!(matches!(check(&idx, &vals, first), TokenMatch::Exact(c) if !c.is_empty()));
            assert!(matches!(
                check(&idx, &vals, &format!(" {first}")),
                TokenMatch::Candidates(_)
            ));
        }
    }

    #[test]
    fn randomized_fuzz_matches_brute_force() {
        let mut rng = 0x2545_F491_4F6C_DD1Du64;
        let mut next = |m: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % m
        };
        let alphabet = b"abcABC.-/ 9";
        let mut vals: Vec<String> = (0..7000)
            .map(|_| {
                let len = 1 + next(14) as usize;
                (0..len)
                    .map(|_| alphabet[next(alphabet.len() as u64) as usize] as char)
                    .collect()
            })
            .collect();
        vals.sort();
        vals.dedup();
        let r = refs(&vals);
        let idx = open_image("fuzz", &encode_token_index(&r).unwrap());
        let small = open_image(
            "fuzz_small",
            &encode_token_index_with(&r, overflow_cap(r.len()), 5, true).unwrap(),
        );
        let (mut exact, mut cand) = (0, 0);
        for _ in 0..400 {
            let len = 1 + next(6) as usize;
            let needle: String = (0..len)
                .map(|_| alphabet[next(alphabet.len() as u64) as usize] as char)
                .collect();
            let got = check(&idx, &vals, &needle);
            assert_eq!(check(&small, &vals, &needle), got, "{needle:?}");
            match got {
                TokenMatch::Exact(_) => exact += 1,
                TokenMatch::Candidates(_) => cand += 1,
                TokenMatch::Fallback => {}
            }
        }
        assert!(exact > 20 && cand > 20, "exact={exact} cand={cand}");
    }

    #[test]
    fn overflow_short_circuits_parallel_scan() {
        // `shared` is in every entry (overflow); rare tokens contain `har` too, in other
        // blocks, so a parallel `Contains` scan meets the overflow token and must fall back.
        let mut vals: Vec<String> = (0..5000)
            .map(|i| format!("{}har shared {}", word(i), word(i + 7)))
            .collect();
        vals.sort();
        let r = refs(&vals);
        let idx = open_image(
            "ovf",
            &encode_token_index_with(&r, overflow_cap(r.len()), 16, true).unwrap(),
        );
        assert!(idx.num_blocks() > 100);
        for workers in [1, 2, 8] {
            for n in ["har", "shared", "hare", "red"] {
                assert_eq!(
                    idx.lookup_contains(n.as_bytes(), workers).unwrap(),
                    TokenMatch::Fallback,
                    "{n:?} workers={workers}"
                );
            }
            // Equals on a rare token never touches the overflow token's block result.
            assert!(matches!(
                idx.lookup_contains(format!(" {}har ", word(3)).as_bytes(), workers)
                    .unwrap(),
                TokenMatch::Candidates(c) if c.len() == 1
            ));
        }
    }

    #[test]
    fn many_chunks_and_corruption() {
        // Enough distinct rare tokens to span several 64 KiB postings chunks.
        let mut vals: Vec<String> = (0..60_000)
            .map(|i| {
                let w = word(i);
                format!("{w} shared{} {w}x", i % 3)
            })
            .collect();
        vals.sort();
        let r = refs(&vals);
        let image = encode_token_index(&r).unwrap();
        let idx = open_image("chunks", &image);
        assert!(idx.chunks.len() > 1);
        assert!(idx.num_blocks() > 1);
        for n in ["abcdef", "aaaaaj", "jjjjj", "shared"] {
            check(&idx, &vals, n);
        }
        let mut bad = image.clone();
        bad.truncate(bad.len() / 2);
        assert!(try_open_image("trunc", &bad).is_err());
    }

    #[test]
    fn corrupt_ltx2_headers_are_rejected_without_panic() {
        let mut vals: Vec<String> = (0..2000).map(|i| format!("{} x", word(i))).collect();
        vals.sort();
        let r = refs(&vals);
        let good = encode_token_index_with(&r, overflow_cap(r.len()), 64, false).unwrap();
        let idx = open_image("good", &good);
        let nc = idx.chunks.len();
        let nb = idx.num_blocks();
        assert!(nb > 2);
        let blk0 = HEADER_FIXED + nc * CHUNK_ENTRY;
        let patch = |name: &str, at: usize, bytes: &[u8]| {
            let mut img = good.clone();
            img[at..at + bytes.len()].copy_from_slice(bytes);
            try_open_image(name, &img)
        };
        let max32 = u32::MAX.to_le_bytes();
        // Header counts that disagree with the block index, or huge ones.
        assert!(patch("ntok", 8, &max32).is_err());
        assert!(patch("tbytes", 12, &1u32.to_le_bytes()).is_err());
        assert!(patch("nchunks", 16, &max32).is_err());
        assert!(patch("nblocks", 20, &max32).is_err());
        assert!(patch("firsts", 24, &max32).is_err());
        // Block entries: offset u64::MAX / past EOF, zero entries, oversized first token.
        assert!(patch("boff", blk0, &u64::MAX.to_le_bytes()).is_err());
        assert!(patch("boff2", blk0, &(good.len() as u64).to_le_bytes()).is_err());
        assert!(patch("bent", blk0 + 16, &0u32.to_le_bytes()).is_err());
        assert!(patch("bfirst", blk0 + 24, &max32).is_err());
        // Swapped first tokens break the ascending order.
        let firsts_at = blk0 + nb * BLOCK_ENTRY;
        let l0 = read_u32(&good, blk0 + 24) as usize;
        let l1 = read_u32(&good, blk0 + BLOCK_ENTRY + 24) as usize;
        if l0 == l1 {
            let mut img = good.clone();
            let (a, b) = (firsts_at, firsts_at + l0);
            let first0 = img[a..a + l0].to_vec();
            let first1 = img[b..b + l1].to_vec();
            img[a..a + l1].copy_from_slice(&first1);
            img[b..b + l0].copy_from_slice(&first0);
            assert!(try_open_image("order", &img).is_err());
        }
        // A block whose payload disagrees with its index entry fails the lookup cleanly.
        let mut img = good.clone();
        let raw_at = blk0 + 12;
        let raw = read_u32(&img, raw_at);
        img[raw_at..raw_at + 4].copy_from_slice(&(raw + 1).to_le_bytes());
        let bad = open_image("rawlen", &img);
        assert!(bad.lookup_contains(b"aab", 4).is_err());
        // A first token that does not match the decoded block is rejected on load.
        let mut img = good.clone();
        img[firsts_at + l0 - 1] = b'~';
        if let Ok(Some(bad)) = try_open_image("firstbyte", &img) {
            assert!(bad.lookup_contains(b"aab", 2).is_err());
        }
    }

    #[test]
    fn corrupt_ltx1_headers_are_rejected_without_panic() {
        let vals = sample_vals();
        let r = refs(&vals);
        let good = encode_token_index_v1(&r, overflow_cap(r.len())).unwrap();
        assert!(try_open_image("v1good", &good).unwrap().is_some());
        // Chunk offset = u64::MAX (the reserved token-table key, and offset + len overflows).
        let mut img = good.clone();
        img[HEADER_FIXED..HEADER_FIXED + 8].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(try_open_image("chunk_max", &img).is_err());
        // Huge `num_tokens`: the token table is rejected before a header-sized allocation.
        let mut img = good.clone();
        img[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
        let idx = try_open_image("ntok", &img).unwrap().unwrap();
        assert!(idx.lookup_contains(b"Google", 1).is_err());
        // Wrong `token_bytes`: decoding stops at the bound instead of growing unchecked.
        let mut img = good.clone();
        img[12..16].copy_from_slice(&1u32.to_le_bytes());
        let idx = try_open_image("tbytes", &img).unwrap().unwrap();
        assert!(idx.lookup_contains(b"Google", 1).is_err());
        // Huge monolithic table / chunk `raw_len`s are rejected on load.
        let mut img = good.clone();
        img[20..24].copy_from_slice(&(MAX_MONO_RAW + 1).to_le_bytes());
        assert!(try_open_image("monoraw", &img).is_err());
        let mut img = good.clone();
        img[HEADER_FIXED + 12..HEADER_FIXED + 16].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(try_open_image("chunkraw", &img).is_err());
        // Unknown magic.
        let mut img = good.clone();
        img[3] = b'9';
        assert!(try_open_image("magic", &img).is_err());
    }

    fn bloom_loaded(idx: &TokenIndex) -> bool {
        match &idx.table {
            TokTable::Blocked { bloom: Some(b), .. } => b.data.lock().unwrap().is_some(),
            _ => false,
        }
    }

    /// Index of a block of `idx` whose Bloom filter rejects `span`, if any.
    fn pruned_block(idx: &TokenIndex, span: &[u8]) -> Option<usize> {
        let TokTable::Blocked {
            bloom: Some(bs),
            blocks,
            ..
        } = &idx.table
        else {
            return None;
        };
        let data = bs.load(&idx.file).unwrap();
        let probes = bloom_probes(span);
        (0..blocks.len()).find(|&b| {
            let blk = &data[b * BLOOM_BYTES_PER_BLOCK..(b + 1) * BLOOM_BYTES_PER_BLOCK];
            !probes.iter().all(|&(i, m)| blk[i] & m != 0)
        })
    }

    #[test]
    fn ltx3_blooms_prune_blocks_and_match_brute_force() {
        let mut vals: Vec<String> = (0..4000)
            .map(|i| {
                let w = word(i);
                format!("http://{w}.example/{}q{i} Xy{}", &w[1..], &w[..4])
            })
            .collect();
        vals.sort();
        let r = refs(&vals);
        let v3_img = encode_token_index_with(&r, overflow_cap(r.len()), 32, true).unwrap();
        let v2_img = encode_token_index_with(&r, overflow_cap(r.len()), 32, false).unwrap();
        assert_eq!(&v3_img[..4], MAGIC_V3);
        assert_eq!(&v2_img[..4], MAGIC_V2);
        let v3 = open_image("bloom3", &v3_img);
        let v2 = open_image("bloom2", &v2_img);
        assert!(v3.num_blocks() > 50);
        // Exact / prefix lookups never read the Bloom section.
        assert!(matches!(
            check(&v3, &vals, "/aaaabc."),
            TokenMatch::Candidates(c) if c.len() == 1
        ));
        assert!(matches!(
            check(&v3, &vals, " Xyaab"),
            TokenMatch::Candidates(_)
        ));
        assert!(!bloom_loaded(&v3));
        let needles = [
            "aab", "jjj", "abc", "Xya", "zzz", "aaab", "bcde", "Xyab", "ampl", "aaaabc", "bcdefg",
            "xample", "aaaaaj", "example", "Xyaaab", "qqqqqq", "acegik",
        ];
        for n in needles {
            let got = check(&v3, &vals, n);
            assert_eq!(got, v2.lookup_contains(n.as_bytes(), 2).unwrap(), "{n:?}");
        }
        assert!(bloom_loaded(&v3));
        // A block rejected by its Bloom filter is never read: corrupting its payload
        // changes nothing, while a corrupt block that must be read fails the lookup.
        for n in ["aaaabc", "bcdefg", "jjjjj", "Xyaaab"] {
            let span = n.as_bytes();
            let Some(b) = pruned_block(&v3, span) else {
                panic!("no block pruned for {n:?}");
            };
            let TokTable::Blocked { blocks, .. } = &v3.table else {
                unreachable!()
            };
            let t = blocks[b];
            let mut img = v3_img.clone();
            let at = t.offset as usize;
            img[at..at + t.comp_len as usize].fill(0xA5);
            let bad = open_image(&format!("bloomcorrupt_{n}"), &img);
            for workers in [1, 4] {
                assert_eq!(
                    bad.lookup_contains(span, workers).unwrap(),
                    v3.lookup_contains(span, workers).unwrap(),
                    "{n:?}"
                );
            }
        }
        let TokTable::Blocked { blocks, .. } = &v3.table else {
            unreachable!()
        };
        let mut img = v3_img.clone();
        let t = blocks[0];
        img[t.offset as usize..t.offset as usize + t.comp_len as usize].fill(0xA5);
        let bad = open_image("bloomcorrupt_hit", &img);
        assert!(bad.lookup_contains(b"aaa", 1).is_err());
    }

    #[test]
    fn ltx3_matches_ltx2_and_ltx1_on_fuzz() {
        let vals = sample_vals();
        let r = refs(&vals);
        let v1 = open_image(
            "f1",
            &encode_token_index_v1(&r, overflow_cap(r.len())).unwrap(),
        );
        let v2 = open_image(
            "f2",
            &encode_token_index_with(&r, overflow_cap(r.len()), 128, false).unwrap(),
        );
        let v3 = open_image(
            "f3",
            &encode_token_index_with(&r, overflow_cap(r.len()), 128, true).unwrap(),
        );
        assert_lookup_modes(&v3, &vals);
        for n in [
            "Google",
            "oogl",
            "ogl",
            "gle",
            "ample",
            "html",
            "lepl",
            "exa",
            "googly",
            "Title",
            "number",
            ".google.",
            "/maps/1",
            "Title Goo",
            "xample",
            "ooglep",
        ] {
            let want = v1.lookup_contains(n.as_bytes(), 1).unwrap();
            assert_eq!(v2.lookup_contains(n.as_bytes(), 3).unwrap(), want, "{n:?}");
            assert_eq!(v3.lookup_contains(n.as_bytes(), 3).unwrap(), want, "{n:?}");
        }
    }

    #[test]
    fn lookup_bounded_only_answers_left_bounded_spans() {
        let vals = sample_vals();
        let r = refs(&vals);
        let idx = open_image("bounded", &encode_token_index(&r).unwrap());
        let v1 = open_image(
            "bounded1",
            &encode_token_index_v1(&r, overflow_cap(r.len())).unwrap(),
        );
        // Contains / EndsWith spans need a block scan: no answer.
        for n in ["google", "Google", "Googleplex/www", "oogle."] {
            assert_eq!(idx.lookup_bounded(n.as_bytes()).unwrap(), None, "{n:?}");
        }
        // Equals / StartsWith spans: the same answer as the full lookup.
        for n in [
            ".google.",
            ".google",
            "/maps/",
            " Googleplex",
            "/Goo",
            "://zzzz",
        ] {
            let got = idx.lookup_bounded(n.as_bytes()).unwrap();
            assert_eq!(
                got,
                Some(idx.lookup_contains(n.as_bytes(), 1).unwrap()),
                "{n:?}"
            );
            assert!(matches!(got, Some(TokenMatch::Candidates(_))));
            assert_eq!(v1.lookup_bounded(n.as_bytes()).unwrap(), None);
        }
        // Overflow tokens (`http`): no answer.
        assert_eq!(idx.lookup_bounded(b"/http").unwrap(), None);
        assert!(!bloom_loaded(&idx));
    }

    #[test]
    fn corrupt_ltx3_headers_are_rejected_without_panic() {
        let mut vals: Vec<String> = (0..2000).map(|i| format!("{} x", word(i))).collect();
        vals.sort();
        let r = refs(&vals);
        let good = encode_token_index_with(&r, overflow_cap(r.len()), 64, true).unwrap();
        let idx = open_image("g3", &good);
        let nb = idx.num_blocks();
        assert!(nb > 2);
        let patch = |name: &str, at: usize, bytes: &[u8]| {
            let mut img = good.clone();
            img[at..at + bytes.len()].copy_from_slice(bytes);
            try_open_image(name, &img)
        };
        // Huge declared decompressed sizes (block and chunk) are rejected on load.
        let nc = idx.chunks.len();
        let blk0 = HEADER_FIXED + nc * CHUNK_ENTRY;
        assert!(patch("braw", blk0 + 12, &(MAX_BLOCK_RAW + 1).to_le_bytes()).is_err());
        assert!(patch("braw2", blk0 + 12, &u32::MAX.to_le_bytes()).is_err());
        assert!(patch(
            "craw",
            HEADER_FIXED + 12,
            &(MAX_CHUNK_RAW + 1).to_le_bytes()
        )
        .is_err());
        assert!(patch("craw2", HEADER_FIXED + 12, &u32::MAX.to_le_bytes()).is_err());
        // A corrupt huge `df` errors on decode without reserving `df` codes up front.
        assert!(idx
            .resolve(vec![(0, 0, u32::MAX), (0, 0, u32::MAX)], true)
            .is_err());
        // Huge block counts: the Bloom section would run past EOF.
        assert!(patch("nb3", 20, &u32::MAX.to_le_bytes()).is_err());
        assert!(patch("nb3b", 20, &((nb as u32) * 64).to_le_bytes()).is_err());
        // Truncated inside the header, the Bloom section or the token blocks.
        for cut in [HEADER_FIXED + 3, good.len() / 3, good.len() - 1] {
            let mut img = good.clone();
            img.truncate(cut);
            if let Ok(Some(bad)) = try_open_image(&format!("cut{cut}"), &img) {
                assert!(bad.lookup_contains(b"aab", 2).is_err());
            }
        }
    }

    #[test]
    fn parallel_build_matches_sequential() {
        let mut vals: Vec<String> = (0..72_000)
            .map(|i| {
                let w = word(i);
                // Repeated tokens per entry, an overflow token (`shared`), mid-frequency
                // tokens, upper- and lower-case first letters, and non-letter entries.
                match i % 7 {
                    0 => format!("{w} {w} shared Zeta{} x", i % 50),
                    1 => format!("http://{w}.com/{}", &w[..4]),
                    2 => format!("{i}"),
                    3 => format!("Alpha {w}beta shared"),
                    _ => format!("{}{w} mid{}", (b'A' + (i % 26) as u8) as char, i % 3000),
                }
            })
            .collect();
        vals.sort();
        vals.dedup();
        let r = refs(&vals);
        for cap in [overflow_cap(r.len()), 3, usize::MAX] {
            let seq = build_tokens_seq(&r, cap).unwrap();
            for threads in [2, 3, 8] {
                let par = build_tokens_par(&r, cap, threads).unwrap();
                assert_eq!(par.ndv, seq.ndv);
                assert_eq!(par.tokens, seq.tokens, "cap={cap} threads={threads}");
                assert_eq!(par.metas, seq.metas, "cap={cap} threads={threads}");
                assert_eq!(par.token_bytes, seq.token_bytes);
                assert_eq!(par.chunks, seq.chunks, "cap={cap} threads={threads}");
            }
        }
        // The default builder (parallel at this size on multi-core hosts) answers like
        // brute force.
        let idx = open_image("parbuild", &encode_token_index(&r).unwrap());
        for n in [
            "aaaabc", "Zeta1", "shared", "beta", "Alpha", ".com/", "mid12",
        ] {
            check(&idx, &vals, n);
        }
    }

    #[test]
    fn decode_tokdict_rejects_overflowing_suffix() {
        let mut raw = Vec::new();
        put_varint(&mut raw, 0);
        put_varint(&mut raw, u64::MAX);
        raw.push(0);
        assert!(decode_tokdict(&raw, 1, u32::MAX as usize, 1, 10).is_err());
    }
}
