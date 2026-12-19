//! Direct `pread`-based reader for Format v2 parts.
//!
//! Reads only projected columns and pruned granules, coalescing shared compressed blocks
//! and constructing Arrow arrays without UTF-8 revalidation.

use std::{
    fs::{self, File},
    io::Read,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
};

use arrow::{
    array::{
        ArrayRef, BooleanArray, Date32Array, Float64Array, Int16Array, Int32Array, Int64Array,
        StringArray, TimestampMicrosecondArray,
    },
    buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer},
    datatypes::SchemaRef,
    record_batch::RecordBatch,
};

use crate::format_v2::{
    bundle::{MemberKind, PartBundle},
    code_stats::{self, CodeStatsView, HeavyGranules},
    col_bf_name, col_bin_name, col_dict_name, col_idict_name, col_lbin_name, col_tidx_name,
    decompress_block,
    dup_index::DupIndex,
    index::{ColumnZoneMaps, LenZoneMap, PrimaryKeyIndex},
    int_dict::IntDictionary,
    non_empty::{NempSource, NonEmptyIndex},
    raw::{decode_for_granule, open_cached_bin_file, FileStamp},
    token_index::TokenIndex,
    ColEncoding, ColType, CompressionCodec, MarkEntry, PartMeta, MARK_ENTRY_BYTES,
};

pub(crate) use crate::format_v2::dict::StringDictionary;

/// An open column data file plus the identity of the inode it refers to (block-cache key).
struct ColumnFile {
    file: Arc<File>,
    stamp: FileStamp,
}

impl ColumnFile {
    fn open(path: PathBuf) -> Result<Self, String> {
        let file = open_cached_bin_file(path.clone())?;
        let meta = file
            .metadata()
            .map_err(|e| format!("stat {}: {e}", path.display()))?;
        Ok(Self {
            stamp: FileStamp::from_meta(&meta),
            file,
        })
    }
}

/// Lazy slots of the per-column metadata kinds; each has its own first-load lock.
#[derive(Clone, Copy)]
enum Slot {
    Bin,
    Lbin,
    Marks,
    LenMarks,
    ZoneMaps,
    Dict,
    Bloom,
    Tidx,
    IntDict,
    Heavy,
    Dups,
    LenZm,
    NonEmpty,
}
const SLOT_KINDS: usize = 13;

struct LazyColumnHandles {
    bin_file: OnceLock<ColumnFile>,
    lbin_file: OnceLock<ColumnFile>,
    marks: OnceLock<Vec<MarkEntry>>,
    len_marks: OnceLock<Option<Vec<MarkEntry>>>,
    zone_maps: OnceLock<ColumnZoneMaps>,
    dict: OnceLock<Option<Arc<StringDictionary>>>,
    bloom: OnceLock<Option<Vec<u8>>>,
    /// Opened lazily, only when a `LIKE` asks for it.
    tidx: OnceLock<Option<TokenIndex>>,
    int_dict: OnceLock<Option<Arc<IntDictionary>>>,
    heavy: OnceLock<Option<HeavyGranules>>,
    dups: OnceLock<Option<Arc<DupIndex>>>,
    len_zm: OnceLock<Option<Vec<LenZoneMap>>>,
    non_empty: OnceLock<Option<Arc<NonEmptyIndex>>>,
    /// Serializes first loads per slot so concurrent scan threads never read or decompress
    /// the same metadata file more than once (no thundering herd on a cold part).
    init_locks: [Mutex<()>; SLOT_KINDS],
}

impl LazyColumnHandles {
    fn new() -> Self {
        Self {
            bin_file: OnceLock::new(),
            lbin_file: OnceLock::new(),
            marks: OnceLock::new(),
            len_marks: OnceLock::new(),
            zone_maps: OnceLock::new(),
            dict: OnceLock::new(),
            bloom: OnceLock::new(),
            tidx: OnceLock::new(),
            int_dict: OnceLock::new(),
            heavy: OnceLock::new(),
            dups: OnceLock::new(),
            len_zm: OnceLock::new(),
            non_empty: OnceLock::new(),
            init_locks: std::array::from_fn(|_| Mutex::new(())),
        }
    }
}

/// Return `slot`'s value, running the fallible `init` at most once across threads: a
/// racing thread waits on `lock` and then reuses the winner's value. A failed `init`
/// leaves the slot empty so a later call retries.
fn init_once<'a, T>(
    slot: &'a OnceLock<T>,
    lock: &Mutex<()>,
    init: impl FnOnce() -> Result<T, String>,
) -> Result<&'a T, String> {
    if let Some(v) = slot.get() {
        return Ok(v);
    }
    let _guard = lock.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(v) = slot.get() {
        return Ok(v);
    }
    let v = init()?;
    Ok(slot.get_or_init(|| v))
}

/// Thread-safe handle to an immutable Format v2 part directory.
/// Lazily loads per-column `.mrk`, `.mm`, `.dict`, and `.bin` file descriptors on first access.
/// Small metadata members come from `part.bundle` when the part has one, else from their
/// individual legacy files.
pub(crate) struct PartReader {
    dir: PathBuf,
    meta: PartMeta,
    bundle: Option<PartBundle>,
    arrow_schema: SchemaRef,
    primary_index: OnceLock<Option<PrimaryKeyIndex>>,
    primary_index_lock: Mutex<()>,
    cols: Vec<LazyColumnHandles>,
}

impl std::fmt::Debug for PartReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PartReader")
            .field("dir", &self.dir)
            .field("row_count", &self.meta.row_count)
            .field("granule_count", &self.meta.granule_count)
            .finish()
    }
}

impl PartReader {
    pub(crate) fn open_stamped(dir: impl AsRef<Path>) -> Result<(Self, FileStamp), String> {
        let dir = dir.as_ref().to_path_buf();
        let meta_path = dir.join("part.meta");
        let mut file =
            File::open(&meta_path).map_err(|e| format!("read {}/part.meta: {e}", dir.display()))?;
        let file_meta = file
            .metadata()
            .map_err(|e| format!("stat {}/part.meta: {e}", dir.display()))?;
        let stamp = FileStamp::from_meta(&file_meta);
        let mut meta_bytes = Vec::new();
        file.read_to_end(&mut meta_bytes)
            .map_err(|e| format!("read {}/part.meta: {e}", dir.display()))?;
        let meta = PartMeta::decode(&meta_bytes)?;
        let bundle = PartBundle::open(&dir)?;
        let arrow_schema = meta.arrow_schema();
        let cols = (0..meta.columns.len())
            .map(|_| LazyColumnHandles::new())
            .collect();
        Ok((
            Self {
                dir,
                meta,
                bundle,
                arrow_schema,
                primary_index: OnceLock::new(),
                primary_index_lock: Mutex::new(()),
                cols,
            },
            stamp,
        ))
    }

    pub(crate) fn open(dir: impl AsRef<Path>) -> Result<Self, String> {
        Self::open_stamped(dir).map(|(reader, _)| reader)
    }

    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    pub(crate) fn meta(&self) -> &PartMeta {
        &self.meta
    }

    /// Arrow schema of the part, built once at open time.
    pub(crate) fn arrow_schema(&self) -> SchemaRef {
        self.arrow_schema.clone()
    }

    fn column_file(
        &self,
        col_idx: usize,
        kind: Slot,
        name: String,
    ) -> Result<(Arc<File>, FileStamp), String> {
        let h = &self.cols[col_idx];
        let slot = match kind {
            Slot::Lbin => &h.lbin_file,
            _ => &h.bin_file,
        };
        let cf = init_once(slot, &h.init_locks[kind as usize], || {
            ColumnFile::open(self.dir().join(name))
        })?;
        Ok((cf.file.clone(), cf.stamp))
    }

    /// Shared handle + inode stamp for `col_<n>.bin`, opened once per part.
    pub(crate) fn bin_file(&self, col_idx: usize) -> Result<(Arc<File>, FileStamp), String> {
        self.column_file(col_idx, Slot::Bin, col_bin_name(col_idx))
    }

    /// Shared handle + inode stamp for `col_<n>.lbin`, opened once per part.
    pub(crate) fn lbin_file(&self, col_idx: usize) -> Result<(Arc<File>, FileStamp), String> {
        self.column_file(col_idx, Slot::Lbin, col_lbin_name(col_idx))
    }

    /// Bytes of metadata member `kind` of column `col`: from `part.bundle` when the part
    /// has one, else from the legacy standalone file. `None` when absent.
    fn read_member(&self, kind: MemberKind, col: usize) -> Result<Option<Vec<u8>>, String> {
        if let Some(b) = &self.bundle {
            return b.read(kind, col);
        }
        let path = self.dir.join(kind.file_name(col));
        match fs::read(&path) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("read {}: {e}", path.display())),
        }
    }

    /// `true` when the part's metadata is packed in `part.bundle`.
    #[cfg(test)]
    pub(crate) fn is_bundled(&self) -> bool {
        self.bundle.is_some()
    }

    pub(crate) fn primary_index(&self) -> Result<Option<&PrimaryKeyIndex>, String> {
        init_once(&self.primary_index, &self.primary_index_lock, || match self
            .read_member(MemberKind::PrimaryIdx, 0)?
        {
            Some(bytes) => PrimaryKeyIndex::decode(&bytes).map(Some),
            None => Ok(None),
        })
        .map(Option::as_ref)
    }

    pub(crate) fn zone_maps(&self, col_idx: usize) -> Result<&ColumnZoneMaps, String> {
        let h = &self.cols[col_idx];
        init_once(&h.zone_maps, &h.init_locks[Slot::ZoneMaps as usize], || {
            let bytes = self
                .read_member(MemberKind::ZoneMaps, col_idx)?
                .ok_or_else(|| format!("missing zone maps of col_{col_idx}"))?;
            ColumnZoneMaps::decode(self.meta.columns[col_idx].col_type, &bytes)
        })
    }

    fn parse_marks(bytes: &[u8], what: &str) -> Result<Vec<MarkEntry>, String> {
        let (entries, rest) = bytes.as_chunks::<MARK_ENTRY_BYTES>();
        if !rest.is_empty() {
            return Err(format!("corrupt marks file {what}"));
        }
        Ok(entries.iter().map(|e| MarkEntry::read_from(e)).collect())
    }

    pub(crate) fn marks(&self, col_idx: usize) -> Result<&[MarkEntry], String> {
        let h = &self.cols[col_idx];
        init_once(&h.marks, &h.init_locks[Slot::Marks as usize], || {
            let bytes = self
                .read_member(MemberKind::Marks, col_idx)?
                .ok_or_else(|| format!("missing marks of col_{col_idx}"))?;
            Self::parse_marks(&bytes, &format!("col_{col_idx}.mrk"))
        })
        .map(Vec::as_slice)
    }

    pub(crate) fn len_marks(&self, col_idx: usize) -> Result<Option<&[MarkEntry]>, String> {
        let h = &self.cols[col_idx];
        init_once(
            &h.len_marks,
            &h.init_locks[Slot::LenMarks as usize],
            || match self.read_member(MemberKind::LenMarks, col_idx)? {
                Some(bytes) => Self::parse_marks(&bytes, &format!("col_{col_idx}.lmrk")).map(Some),
                None => Ok(None),
            },
        )
        .map(Option::as_deref)
    }

    /// Per-granule length zone maps (`.lmm`) of a string column with a length subcolumn.
    /// `None` for columns (or parts written before `.lmm`) without them.
    pub(crate) fn len_zone_maps(&self, col_idx: usize) -> Result<Option<&[LenZoneMap]>, String> {
        let h = &self.cols[col_idx];
        init_once(
            &h.len_zm,
            &h.init_locks[Slot::LenZm as usize],
            || match self.read_member(MemberKind::LenZoneMaps, col_idx)? {
                Some(bytes) => {
                    LenZoneMap::decode_all(&bytes, self.meta.granule_count as usize).map(Some)
                }
                None => Ok(None),
            },
        )
        .map(Option::as_deref)
    }

    /// Duplicate index (`.dups`) of a near-unique integer column, `None` when the column
    /// has none.
    pub(crate) fn dup_index(&self, col_idx: usize) -> Result<Option<Arc<DupIndex>>, String> {
        let h = &self.cols[col_idx];
        init_once(&h.dups, &h.init_locks[Slot::Dups as usize], || {
            match self.read_member(MemberKind::Dups, col_idx)? {
                Some(bytes) => DupIndex::decode(&bytes).map(|d| Some(Arc::new(d))),
                None => Ok(None),
            }
        })
        .cloned()
    }

    /// Sparse non-empty bitmask (`.nemp`) of a mostly empty string column, `None` when the
    /// column has none. Opening reads only the header; blocks load lazily.
    pub(crate) fn non_empty_index(
        &self,
        col_idx: usize,
    ) -> Result<Option<Arc<NonEmptyIndex>>, String> {
        let h = &self.cols[col_idx];
        init_once(&h.non_empty, &h.init_locks[Slot::NonEmpty as usize], || {
            let src = match &self.bundle {
                Some(b) => b.source(MemberKind::NonEmpty, col_idx),
                None => {
                    NempSource::open_file(&self.dir.join(MemberKind::NonEmpty.file_name(col_idx)))?
                }
            };
            let Some(src) = src else {
                return Ok(None);
            };
            NonEmptyIndex::open(
                src,
                self.meta.row_count as usize,
                self.meta.granule_rows as usize,
            )
            .map(|n| Some(Arc::new(n)))
            .map_err(|e| format!("{e} (col_{col_idx})"))
        })
        .cloned()
    }

    /// Exact granule postings of heavy wide-span dictionary codes (`.hgrn`), when written.
    pub(crate) fn heavy_granules(&self, col_idx: usize) -> Result<Option<&HeavyGranules>, String> {
        let h = &self.cols[col_idx];
        init_once(&h.heavy, &h.init_locks[Slot::Heavy as usize], || match self
            .read_member(MemberKind::HeavyGranules, col_idx)?
        {
            Some(bytes) => {
                let hg = HeavyGranules::decode(&bytes)?;
                Ok(Some(hg))
            }
            None => Ok(None),
        })
        .map(Option::as_ref)
    }

    /// The column's integer dictionary (`None` unless `IntDictU16` / `IntDictU32`).
    pub(crate) fn int_dict(&self, col_idx: usize) -> Result<Option<&Arc<IntDictionary>>, String> {
        let h = &self.cols[col_idx];
        init_once(&h.int_dict, &h.init_locks[Slot::IntDict as usize], || {
            if self.meta.columns[col_idx]
                .encoding
                .int_dict_width()
                .is_none()
            {
                return Ok(None);
            }
            IntDictionary::load(&self.dir.join(col_idict_name(col_idx))).map(|d| Some(Arc::new(d)))
        })
        .map(Option::as_ref)
    }

    /// Run `f` on the column's per-code statistics view (string `LDK4` or integer `IDK1`
    /// dictionary), `None` for columns without one.
    fn with_code_stats<R>(
        &self,
        col_idx: usize,
        f: impl FnOnce(&dyn CodeStatsView) -> Result<R, String>,
    ) -> Result<Option<R>, String> {
        if let Some(d) = self.int_dict(col_idx)? {
            return f(d.as_ref()).map(Some);
        }
        match self.dict(col_idx)? {
            Some(d) => f(d.as_ref()).map(Some),
            None => Ok(None),
        }
    }

    /// The column's most frequent dictionary codes as `(code, count)`, count descending
    /// (empty for columns without per-code statistics).
    pub(crate) fn top_codes(&self, col_idx: usize) -> Result<Vec<(u32, u32)>, String> {
        Ok(self
            .with_code_stats(col_idx, |v| Ok(v.top_codes().to_vec()))?
            .unwrap_or_default())
    }

    /// Largest per-code row count of dictionary block `block_idx`, when known.
    pub(crate) fn block_max_count(
        &self,
        col_idx: usize,
        block_idx: usize,
    ) -> Result<Option<u32>, String> {
        Ok(self
            .with_code_stats(col_idx, |v| Ok(v.block_max_count(block_idx)))?
            .flatten())
    }

    /// `[first_granule, last_granule]` of dictionary code `code`: `Ok(None)` when the code
    /// holds no rows or the column has no granule spans.
    #[cfg(test)]
    pub(crate) fn code_granule_range(
        &self,
        col_idx: usize,
        code: u32,
    ) -> Result<Option<(u32, u32)>, String> {
        Ok(self
            .with_code_stats(col_idx, |v| v.code_granule_range(code))?
            .flatten())
    }

    /// Granules that may hold any of `codes` (exact `.hgrn` postings for heavy wide-span
    /// codes, else each code's granule span; never a false negative). `None` when the
    /// column has no granule spans (callers scan every granule).
    pub(crate) fn codes_to_granule_mask(
        &self,
        col_idx: usize,
        codes: &[u32],
    ) -> Result<Option<Vec<bool>>, String> {
        let heavy = self.heavy_granules(col_idx)?;
        let n = self.meta.granule_count as usize;
        Ok(self
            .with_code_stats(col_idx, |v| {
                code_stats::codes_to_granule_mask(v, heavy, codes, n)
            })?
            .flatten())
    }

    pub(crate) fn bloom_filters(&self, col_idx: usize) -> Result<Option<&[u8]>, String> {
        let h = &self.cols[col_idx];
        init_once(&h.bloom, &h.init_locks[Slot::Bloom as usize], || {
            let path = self.dir.join(col_bf_name(col_idx));
            if !path.exists() {
                return Ok(None);
            }
            let raw = fs::read(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
            if raw.len() < 4 {
                return Err(format!("truncated .bf file {}", path.display()));
            }
            let uncomp_len = u32::from_le_bytes(raw[0..4].try_into().unwrap()) as usize;
            decompress_block(CompressionCodec::Zstd, &raw[4..], uncomp_len).map(Some)
        })
        .map(Option::as_deref)
    }

    /// The column's string dictionary (`None` for non-dictionary columns). Legacy
    /// dictionaries are decompressed once; `LDK2` dictionaries load only their header here.
    pub(crate) fn dict(&self, col_idx: usize) -> Result<Option<&Arc<StringDictionary>>, String> {
        let h = &self.cols[col_idx];
        init_once(&h.dict, &h.init_locks[Slot::Dict as usize], || {
            if !matches!(
                self.meta.columns[col_idx].encoding,
                ColEncoding::DictU16 | ColEncoding::DictU32
            ) {
                return Ok(None);
            }
            StringDictionary::load(&self.dir.join(col_dict_name(col_idx)))
                .map(|d| Some(Arc::new(d)))
        })
        .map(Option::as_ref)
    }

    /// The column's token index (`col_<n>.tidx`), when one was written for its current
    /// dictionary. Opened on first use (only `LIKE` lookups touch it).
    pub(crate) fn token_index(&self, col_idx: usize) -> Result<Option<&TokenIndex>, String> {
        let Some(dict) = self.dict(col_idx)? else {
            return Ok(None);
        };
        let ndv = dict.len();
        let h = &self.cols[col_idx];
        init_once(&h.tidx, &h.init_locks[Slot::Tidx as usize], || {
            Ok(
                TokenIndex::open(&self.dir.join(col_tidx_name(col_idx)))?
                    .filter(|t| t.ndv() == ndv),
            )
        })
        .map(Option::as_ref)
    }

    /// Read a batch of granules `granules` (must be sorted & non-empty) for `projection` column
    /// indices into a single Arrow `RecordBatch`.
    pub(crate) fn read_granules_batch(
        &self,
        projection: &[usize],
        granules: &[usize],
    ) -> Result<RecordBatch, String> {
        let total_rows: usize = granules
            .iter()
            .map(|&g| self.meta.granule_row_count(g))
            .sum();
        let projected_fields: Vec<_> = projection
            .iter()
            .map(|&i| {
                let c = &self.meta.columns[i];
                arrow::datatypes::Field::new(&c.name, c.col_type.to_arrow(), c.nullable)
            })
            .collect();
        let schema = Arc::new(arrow::datatypes::Schema::new(projected_fields));

        if projection.is_empty() {
            return RecordBatch::try_new_with_options(
                schema,
                Vec::new(),
                &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(total_rows)),
            )
            .map_err(|e| format!("build empty-projection batch: {e}"));
        }

        let mut arrays = Vec::with_capacity(projection.len());
        for &col_idx in projection {
            arrays.push(self.read_column_granules(col_idx, granules, total_rows)?);
        }
        RecordBatch::try_new(schema, arrays).map_err(|e| format!("build RecordBatch: {e}"))
    }

    /// Read `granules` for a single column into an Arrow `ArrayRef`, coalescing shared blocks.
    pub(crate) fn read_column_granules(
        &self,
        col_idx: usize,
        granules: &[usize],
        total_rows: usize,
    ) -> Result<ArrayRef, String> {
        let col_meta = &self.meta.columns[col_idx];
        let marks = self.marks(col_idx)?;
        let (file, _) = self.bin_file(col_idx)?;

        struct BlockCache<'a> {
            file: &'a File,
            marks: &'a [MarkEntry],
            codec: CompressionCodec,
            col_idx: usize,
            meta: &'a PartMeta,
            cached_off: Option<u64>,
            raw: Vec<u8>,
            comp: Vec<u8>,
            /// `Some(col_type)` for `FrameOfRef` columns: granules are expanded to plain layout.
            for_type: Option<ColType>,
            /// `(dictionary, code width, native width)` for `IntDictU16` / `IntDictU32`
            /// columns: codes are expanded to plain values.
            int_dict: Option<(&'a IntDictionary, usize, usize)>,
            for_buf: Vec<u8>,
            /// Dictionary blocks loaded by this read.
            held: crate::format_v2::int_dict::HeldBlocks,
        }
        impl<'a> BlockCache<'a> {
            fn read_granule(&mut self, g: usize) -> Result<(&[u8], usize), String> {
                let (slice, rows) = self.read_raw_granule(g)?;
                if let Some((dict, width, native)) = self.int_dict {
                    dict.expand_granule(
                        &self.raw[slice],
                        rows,
                        width,
                        native,
                        &mut self.for_buf,
                        &mut self.held,
                    )?;
                    return Ok((&self.for_buf, rows));
                }
                match self.for_type {
                    None => Ok((&self.raw[slice], rows)),
                    Some(ct) => {
                        decode_for_granule(ct, &self.raw[slice], &mut self.for_buf)?;
                        Ok((&self.for_buf, rows))
                    }
                }
            }

            fn read_raw_granule(
                &mut self,
                g: usize,
            ) -> Result<(std::ops::Range<usize>, usize), String> {
                let m = self.marks[g];
                if self.cached_off != Some(m.block_offset) {
                    self.comp.resize(m.compressed_len as usize, 0);
                    self.file
                        .read_exact_at(&mut self.comp, m.block_offset)
                        .map_err(|e| {
                            format!("pread col_{} at {}: {e}", self.col_idx, m.block_offset)
                        })?;
                    self.raw =
                        decompress_block(self.codec, &self.comp, m.uncompressed_len as usize)?;
                    self.cached_off = Some(m.block_offset);
                }
                let start = m.offset_in_block as usize;
                let end = start + m.granule_len as usize;
                if end > self.raw.len() {
                    return Err(format!(
                        "col_{} granule {g} out of block bounds",
                        self.col_idx
                    ));
                }
                let rows = self.meta.granule_row_count(g);
                Ok((start..end, rows))
            }
        }

        let mut cache = BlockCache {
            file: &file,
            marks,
            codec: col_meta.codec,
            col_idx,
            meta: &self.meta,
            cached_off: None,
            raw: Vec::new(),
            comp: Vec::new(),
            for_type: (col_meta.encoding == ColEncoding::FrameOfRef).then_some(col_meta.col_type),
            int_dict: match col_meta.encoding.int_dict_width() {
                Some(width) => Some((
                    self.int_dict(col_idx)?
                        .ok_or_else(|| format!("missing .idict for col_{col_idx}"))?
                        .as_ref(),
                    width,
                    col_meta
                        .col_type
                        .native_int_width()
                        .ok_or("integer dictionary on a non-integer column")?,
                )),
                None => None,
            },
            for_buf: Vec::new(),
            held: Vec::new(),
        };

        let mut null_builder = NullBitmapBuilder::new(total_rows);

        match col_meta.col_type {
            ColType::Bool => {
                let mut val_bits = vec![0u8; total_rows.div_ceil(8)];
                let mut row_cursor = 0usize;
                for &g in granules {
                    let (slice, rows) = cache.read_granule(g)?;
                    let payload = parse_nulls(slice, rows, &mut null_builder, row_cursor)?;
                    copy_bits(payload, &mut val_bits, row_cursor, rows);
                    row_cursor += rows;
                }
                let bool_buf = BooleanBuffer::new(Buffer::from_vec(val_bits), 0, total_rows);
                Ok(Arc::new(BooleanArray::new(bool_buf, null_builder.finish())))
            }
            ColType::I16 => {
                let mut vals = Vec::<i16>::with_capacity(total_rows);
                let mut row_cursor = 0usize;
                for &g in granules {
                    let (slice, rows) = cache.read_granule(g)?;
                    let payload = parse_nulls(slice, rows, &mut null_builder, row_cursor)?;
                    for chunk in payload[..rows * 2].chunks_exact(2) {
                        vals.push(i16::from_le_bytes(chunk.try_into().unwrap()));
                    }
                    row_cursor += rows;
                }
                Ok(Arc::new(Int16Array::new(
                    ScalarBuffer::from(vals),
                    null_builder.finish(),
                )))
            }
            ColType::I32 | ColType::Date32 => {
                let mut vals = Vec::<i32>::with_capacity(total_rows);
                let mut row_cursor = 0usize;
                for &g in granules {
                    let (slice, rows) = cache.read_granule(g)?;
                    let payload = parse_nulls(slice, rows, &mut null_builder, row_cursor)?;
                    for chunk in payload[..rows * 4].chunks_exact(4) {
                        vals.push(i32::from_le_bytes(chunk.try_into().unwrap()));
                    }
                    row_cursor += rows;
                }
                let buf = ScalarBuffer::from(vals);
                if col_meta.col_type == ColType::Date32 {
                    Ok(Arc::new(Date32Array::new(buf, null_builder.finish())))
                } else {
                    Ok(Arc::new(Int32Array::new(buf, null_builder.finish())))
                }
            }
            ColType::I64 | ColType::TsMicro => {
                let mut vals = Vec::<i64>::with_capacity(total_rows);
                let mut row_cursor = 0usize;
                for &g in granules {
                    let (slice, rows) = cache.read_granule(g)?;
                    let payload = parse_nulls(slice, rows, &mut null_builder, row_cursor)?;
                    for chunk in payload[..rows * 8].chunks_exact(8) {
                        vals.push(i64::from_le_bytes(chunk.try_into().unwrap()));
                    }
                    row_cursor += rows;
                }
                let buf = ScalarBuffer::from(vals);
                if col_meta.col_type == ColType::TsMicro {
                    Ok(Arc::new(TimestampMicrosecondArray::new(
                        buf,
                        null_builder.finish(),
                    )))
                } else {
                    Ok(Arc::new(Int64Array::new(buf, null_builder.finish())))
                }
            }
            ColType::F64 => {
                let mut vals = Vec::<f64>::with_capacity(total_rows);
                let mut row_cursor = 0usize;
                for &g in granules {
                    let (slice, rows) = cache.read_granule(g)?;
                    let payload = parse_nulls(slice, rows, &mut null_builder, row_cursor)?;
                    for chunk in payload[..rows * 8].chunks_exact(8) {
                        vals.push(f64::from_le_bytes(chunk.try_into().unwrap()));
                    }
                    row_cursor += rows;
                }
                Ok(Arc::new(Float64Array::new(
                    ScalarBuffer::from(vals),
                    null_builder.finish(),
                )))
            }
            ColType::Utf8 => {
                let mut offsets = Vec::<i32>::with_capacity(total_rows + 1);
                offsets.push(0);
                let mut bytes = Vec::<u8>::with_capacity(total_rows * 16);
                let mut row_cursor = 0usize;

                if matches!(
                    col_meta.encoding,
                    ColEncoding::DictU16 | ColEncoding::DictU32
                ) {
                    let dict = self
                        .dict(col_idx)?
                        .ok_or_else(|| format!("missing .dict for col_{col_idx}"))?;
                    let width = if col_meta.encoding == ColEncoding::DictU16 {
                        2
                    } else {
                        4
                    };
                    for &g in granules {
                        let (slice, rows) = cache.read_granule(g)?;
                        let payload = parse_nulls(slice, rows, &mut null_builder, row_cursor)?;
                        let codes = payload
                            .get(..rows * width)
                            .ok_or("truncated dictionary code granule")?;
                        for (i, chunk) in codes.chunks_exact(width).enumerate() {
                            if null_builder.is_valid(row_cursor + i) {
                                let code = if width == 2 {
                                    u16::from_le_bytes([chunk[0], chunk[1]]) as u32
                                } else {
                                    u32::from_le_bytes(chunk.try_into().unwrap())
                                };
                                if code as usize >= dict.len() {
                                    return Err(format!(
                                        "dictionary code {code} out of range in col_{col_idx}"
                                    ));
                                }
                                bytes.extend_from_slice(dict.try_get_bytes(code)?);
                            }
                            offsets.push(bytes.len() as i32);
                        }
                        row_cursor += rows;
                    }
                } else {
                    for &g in granules {
                        let (slice, rows) = cache.read_granule(g)?;
                        let is_varint = (slice[0] & 2) != 0;
                        let payload = parse_nulls(slice, rows, &mut null_builder, row_cursor)?;
                        let base = bytes.len() as i32;
                        if is_varint {
                            let mut pos = 0usize;
                            let mut acc = base;
                            const TRUNC: &str = "truncated utf8 varint lengths";
                            for _ in 0..rows {
                                let b0 = *payload.get(pos).ok_or(TRUNC)?;
                                pos += 1;
                                let len = if b0 < 0x80 {
                                    b0 as u32
                                } else {
                                    let mut v = (b0 & 0x7F) as u32;
                                    let mut shift = 7u32;
                                    loop {
                                        let bx = *payload.get(pos).ok_or(TRUNC)?;
                                        pos += 1;
                                        v |= ((bx & 0x7F) as u32) << shift;
                                        if bx < 0x80 {
                                            break;
                                        }
                                        shift += 7;
                                        if shift >= 32 {
                                            return Err("overlong utf8 varint length".into());
                                        }
                                    }
                                    v
                                };
                                acc += len as i32;
                                offsets.push(acc);
                            }
                            bytes.extend_from_slice(&payload[pos..]);
                        } else {
                            let off_bytes_len = (rows + 1) * 4;
                            let off_slice = &payload[..off_bytes_len];
                            let data_slice = &payload[off_bytes_len..];
                            // Skip offset[0] (always 0) and rebase subsequent offsets.
                            for chunk in off_slice[4..].chunks_exact(4) {
                                let rel = u32::from_le_bytes(chunk.try_into().unwrap()) as i32;
                                offsets.push(base + rel);
                            }
                            bytes.extend_from_slice(data_slice);
                        }
                        row_cursor += rows;
                    }
                }

                // SAFETY: UTF-8 was validated at ingest time and offsets are monotonic
                // within `bytes.len()`.
                let array = unsafe {
                    StringArray::new_unchecked(
                        OffsetBuffer::new_unchecked(ScalarBuffer::from(offsets)),
                        Buffer::from_vec(bytes),
                        null_builder.finish(),
                    )
                };
                Ok(Arc::new(array))
            }
        }
    }
}

struct NullBitmapBuilder {
    total_rows: usize,
    bits: Option<Vec<u8>>,
}

impl NullBitmapBuilder {
    fn new(total_rows: usize) -> Self {
        Self {
            total_rows,
            bits: None,
        }
    }

    fn ensure_allocated(&mut self, valid_prefix_rows: usize) -> &mut [u8] {
        if self.bits.is_none() {
            let v = vec![0xFFu8; self.total_rows.div_ceil(8)];
            // Clear bits from valid_prefix_rows onward? No — default is all-valid (1),
            // and we overwrite the target range with copy_bits!
            let _ = valid_prefix_rows;
            self.bits = Some(v);
        }
        self.bits.as_mut().unwrap()
    }

    #[inline]
    fn is_valid(&self, row: usize) -> bool {
        match &self.bits {
            None => true,
            Some(b) => (b[row >> 3] >> (row & 7)) & 1 != 0,
        }
    }

    fn finish(self) -> Option<NullBuffer> {
        self.bits
            .map(|v| NullBuffer::new(BooleanBuffer::new(Buffer::from_vec(v), 0, self.total_rows)))
    }
}

fn parse_nulls<'a>(
    granule_slice: &'a [u8],
    rows: usize,
    builder: &mut NullBitmapBuilder,
    row_cursor: usize,
) -> Result<&'a [u8], String> {
    if granule_slice.is_empty() {
        return Err("empty granule slice".into());
    }
    let has_nulls = (granule_slice[0] & 1) != 0;
    if !has_nulls {
        Ok(&granule_slice[1..])
    } else {
        let bm_len = rows.div_ceil(8);
        if granule_slice.len() < 1 + bm_len {
            return Err("truncated granule null bitmap".into());
        }
        let dst = builder.ensure_allocated(row_cursor);
        copy_bits(&granule_slice[1..1 + bm_len], dst, row_cursor, rows);
        Ok(&granule_slice[1 + bm_len..])
    }
}

fn copy_bits(src: &[u8], dst: &mut [u8], dst_bit_offset: usize, count: usize) {
    if dst_bit_offset % 8 == 0 {
        let byte_off = dst_bit_offset / 8;
        let full_bytes = count / 8;
        dst[byte_off..byte_off + full_bytes].copy_from_slice(&src[..full_bytes]);
        let rem = count % 8;
        if rem > 0 {
            let mask = (1u8 << rem) - 1;
            dst[byte_off + full_bytes] =
                (dst[byte_off + full_bytes] & !mask) | (src[full_bytes] & mask);
        }
    } else {
        for i in 0..count {
            let bit = (src[i >> 3] >> (i & 7)) & 1;
            let d = dst_bit_offset + i;
            if bit != 0 {
                dst[d >> 3] |= 1u8 << (d & 7);
            } else {
                dst[d >> 3] &= !(1u8 << (d & 7));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format_v2::{
        index::KeyValue,
        writer::{
            finalize_part_dir, write_bool_column, write_f64_column, write_i16_column,
            write_i32_column, write_i64_column, write_utf8_column,
        },
        ColumnMeta, GRANULE_ROWS,
    };
    use arrow::array::Array;

    #[test]
    fn roundtrip_all_types_and_pruning() {
        let dir = std::env::temp_dir().join(format!("pg_lamina_v2_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let n = GRANULE_ROWS * 2 + 123;
        let b_vals: Vec<bool> = (0..n).map(|i| i % 3 == 0).collect();
        let b_valid: Vec<bool> = (0..n).map(|i| i % 11 != 0).collect();
        let i16_vals: Vec<i16> = (0..n).map(|i| (i % 1000) as i16).collect();
        let i32_vals: Vec<i32> = (0..n).map(|i| (i / 100) as i32).collect(); // sorted!
        let i64_vals: Vec<i64> = (0..n).map(|i| (i as i64) * 17).collect();
        let f64_vals: Vec<f64> = (0..n).map(|i| (i as f64) * 0.5).collect();
        let dict_strs: Vec<Option<String>> = (0..n)
            .map(|i| {
                if i % 50 == 0 {
                    None
                } else {
                    Some(format!("category_{}", i % 20))
                }
            })
            .collect();
        let plain_strs: Vec<Option<String>> = (0..n)
            .map(|i| Some(format!("unique_url_payload_{i:08}")))
            .collect();

        let w0 =
            write_bool_column(&dir, 0, &b_vals, Some(&b_valid), CompressionCodec::Lz4).unwrap();
        let w1 = write_i16_column(&dir, 1, &i16_vals, None, CompressionCodec::Lz4).unwrap();
        let w2 = write_i32_column(&dir, 2, &i32_vals, None, CompressionCodec::Lz4).unwrap();
        let w3 = write_i64_column(&dir, 3, &i64_vals, None, CompressionCodec::Lz4).unwrap();
        let w4 = write_f64_column(&dir, 4, &f64_vals, None, CompressionCodec::Lz4).unwrap();
        let w5 = write_utf8_column(
            &dir,
            5,
            n,
            |r| dict_strs[r].as_deref(),
            CompressionCodec::Zstd,
        )
        .unwrap();
        let w6 = write_utf8_column(
            &dir,
            6,
            n,
            |r| plain_strs[r].as_deref(),
            CompressionCodec::Zstd,
        )
        .unwrap();

        assert_eq!(w5.encoding, ColEncoding::DictU16);
        assert_eq!(w6.encoding, ColEncoding::Plain);

        let pk_idx = PrimaryKeyIndex {
            key_types: vec![ColType::I32],
            entries: (0..3)
                .map(|g| vec![KeyValue::I32(i32_vals[g * GRANULE_ROWS])])
                .collect(),
        };

        let cols = vec![
            ColumnMeta {
                name: "b".into(),
                col_type: ColType::Bool,
                pg_oid: 16,
                nullable: true,
                encoding: w0.encoding,
                codec: w0.codec,
                has_nulls: w0.has_nulls,
                data_bytes: w0.data_bytes,
            },
            ColumnMeta {
                name: "s".into(),
                col_type: ColType::I16,
                pg_oid: 21,
                nullable: false,
                encoding: w1.encoding,
                codec: w1.codec,
                has_nulls: w1.has_nulls,
                data_bytes: w1.data_bytes,
            },
            ColumnMeta {
                name: "k".into(),
                col_type: ColType::I32,
                pg_oid: 23,
                nullable: false,
                encoding: w2.encoding,
                codec: w2.codec,
                has_nulls: w2.has_nulls,
                data_bytes: w2.data_bytes,
            },
            ColumnMeta {
                name: "big".into(),
                col_type: ColType::I64,
                pg_oid: 20,
                nullable: false,
                encoding: w3.encoding,
                codec: w3.codec,
                has_nulls: w3.has_nulls,
                data_bytes: w3.data_bytes,
            },
            ColumnMeta {
                name: "f".into(),
                col_type: ColType::F64,
                pg_oid: 701,
                nullable: false,
                encoding: w4.encoding,
                codec: w4.codec,
                has_nulls: w4.has_nulls,
                data_bytes: w4.data_bytes,
            },
            ColumnMeta {
                name: "cat".into(),
                col_type: ColType::Utf8,
                pg_oid: 25,
                nullable: true,
                encoding: w5.encoding,
                codec: w5.codec,
                has_nulls: w5.has_nulls,
                data_bytes: w5.data_bytes,
            },
            ColumnMeta {
                name: "url".into(),
                col_type: ColType::Utf8,
                pg_oid: 25,
                nullable: false,
                encoding: w6.encoding,
                codec: w6.codec,
                has_nulls: w6.has_nulls,
                data_bytes: w6.data_bytes,
            },
        ];
        finalize_part_dir(&dir, n as u64, vec![2], cols, Some(&pk_idx)).unwrap();

        let reader = PartReader::open(&dir).unwrap();
        assert_eq!(reader.meta().row_count, n as u64);
        assert_eq!(reader.meta().granule_count, 3);

        // Primary key binary search:
        // g=0 starts at 0, g=1 starts at 81, g=2 starts at 163.
        let idx = reader.primary_index().unwrap().unwrap();
        assert_eq!(idx.range_for_prefix(&[KeyValue::I32(164)]), (2, 3));
        assert_eq!(idx.range_for_prefix(&[KeyValue::I32(81)]), (0, 2));

        // Zone map pruning for k = 164
        let zm = reader.zone_maps(2).unwrap();
        assert!(!zm.may_match_eq(ColType::I32, 0, &KeyValue::I32(164), GRANULE_ROWS));
        assert!(!zm.may_match_eq(ColType::I32, 1, &KeyValue::I32(164), GRANULE_ROWS));
        assert!(zm.may_match_eq(ColType::I32, 2, &KeyValue::I32(164), 123));

        // Full readback verification
        let batch = reader
            .read_granules_batch(&[0, 1, 2, 3, 4, 5, 6], &[0, 1, 2])
            .unwrap();
        assert_eq!(batch.num_rows(), n);
        let ba = batch
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        let ia = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let da = batch
            .column(5)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let pa = batch
            .column(6)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in [0, 1, 11, 50, GRANULE_ROWS - 1, GRANULE_ROWS, n - 1] {
            assert_eq!(ba.is_valid(i), b_valid[i]);
            if b_valid[i] {
                assert_eq!(ba.value(i), b_vals[i]);
            }
            assert_eq!(ia.value(i), i32_vals[i]);
            assert_eq!(da.is_valid(i), dict_strs[i].is_some());
            if let Some(ref s) = dict_strs[i] {
                assert_eq!(da.value(i), s);
            }
            assert_eq!(pa.value(i), plain_strs[i].as_deref().unwrap());
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn ensure_v04_parquet_fixtures() {
        let fixtures_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
        let events_path = fixtures_dir.join("events.parquet");
        let crash_path = fixtures_dir.join("crash_source.parquet");
        assert!(events_path.exists(), "missing {}", events_path.display());
        assert!(crash_path.exists(), "missing {}", crash_path.display());
    }

    #[test]
    fn f64_nan_neg_zero_zonemap_and_pk_pruning() {
        use crate::format_v2::index::{canonical_f64_bits, pg_f64_cmp, ColumnZoneMaps};
        use std::cmp::Ordering;

        let dir =
            std::env::temp_dir().join(format!("pg_lamina_f64_zm_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        // 5 granules of GRANULE_ROWS each (last granule has 3 rows).
        let neg_nan = f64::from_bits(0xfff8_0000_0000_0000);
        let pos_nan = f64::NAN;
        assert_eq!(pg_f64_cmp(neg_nan, pos_nan), Ordering::Equal);
        assert_eq!(pg_f64_cmp(-0.0, 0.0), Ordering::Equal);
        assert_eq!(pg_f64_cmp(f64::INFINITY, pos_nan), Ordering::Less);
        assert_eq!(pg_f64_cmp(f64::NEG_INFINITY, -0.0), Ordering::Less);
        assert_eq!(canonical_f64_bits(-0.0), canonical_f64_bits(0.0));
        assert_eq!(canonical_f64_bits(neg_nan), canonical_f64_bits(pos_nan));

        let n = GRANULE_ROWS * 4 + 3;
        let mut vals = vec![0.0f64; n];
        let mut valid = vec![true; n];

        // G0: all NULL
        for i in 0..GRANULE_ROWS {
            valid[i] = false;
        }
        // G1: all NaN (-NaN and +NaN)
        for i in GRANULE_ROWS..GRANULE_ROWS * 2 {
            vals[i] = if i % 2 == 0 { neg_nan } else { pos_nan };
        }
        // G2: [1.0, NaN]
        for i in GRANULE_ROWS * 2..GRANULE_ROWS * 3 {
            vals[i] = if i % 2 == 0 { 1.0 } else { pos_nan };
        }
        // G3: [-0.0, 0.0]
        for i in GRANULE_ROWS * 3..GRANULE_ROWS * 4 {
            vals[i] = if i % 2 == 0 { -0.0 } else { 0.0 };
        }
        // G4: [-Inf, 0.0, +Inf]
        vals[GRANULE_ROWS * 4] = f64::NEG_INFINITY;
        vals[GRANULE_ROWS * 4 + 1] = 0.0;
        vals[GRANULE_ROWS * 4 + 2] = f64::INFINITY;

        let w0 = write_f64_column(&dir, 0, &vals, Some(&valid), CompressionCodec::Lz4).unwrap();
        let pk_idx = PrimaryKeyIndex {
            key_types: vec![ColType::F64],
            entries: vec![
                vec![KeyValue::F64(f64::NEG_INFINITY)],
                vec![KeyValue::F64(-0.0)],
                vec![KeyValue::F64(f64::INFINITY)],
                vec![KeyValue::F64(pos_nan)],
                vec![KeyValue::Null],
            ],
        };
        let cols = vec![ColumnMeta {
            name: "f".into(),
            col_type: ColType::F64,
            pg_oid: 701,
            nullable: true,
            encoding: w0.encoding,
            codec: w0.codec,
            has_nulls: w0.has_nulls,
            data_bytes: w0.data_bytes,
        }];
        finalize_part_dir(&dir, n as u64, vec![0], cols, Some(&pk_idx)).unwrap();

        let reader = PartReader::open(&dir).unwrap();
        let ColumnZoneMaps::Fixed(entries) = reader.zone_maps(0).unwrap() else {
            panic!("expected fixed zone maps");
        };
        assert_eq!(entries[0].null_count as usize, GRANULE_ROWS);
        assert!(entries[1].min_f64().is_nan());
        assert!(entries[1].max_f64().is_nan());
        assert!(entries[1].sum_f64().is_nan());
        assert_eq!(entries[1].null_count, 0);
        assert_eq!(entries[2].min_f64(), 1.0);
        assert!(entries[2].max_f64().is_nan());
        assert!(entries[2].sum_f64().is_nan());
        assert_eq!(pg_f64_cmp(entries[3].min_f64(), 0.0), Ordering::Equal);
        assert_eq!(pg_f64_cmp(entries[3].max_f64(), 0.0), Ordering::Equal);
        assert_eq!(entries[4].min_f64(), f64::NEG_INFINITY);
        assert_eq!(entries[4].max_f64(), f64::INFINITY);
        assert!(entries[4].sum_f64().is_nan());

        let zm = reader.zone_maps(0).unwrap();
        // G2 ([1.0, NaN]) must match = 1.0 and > 2.0
        assert!(zm.may_match_eq(ColType::F64, 2, &KeyValue::F64(1.0), GRANULE_ROWS));
        assert!(zm.may_match_range(
            ColType::F64,
            2,
            Some((&KeyValue::F64(2.0), false)),
            None,
            GRANULE_ROWS
        ));
        // G3 ([-0.0, 0.0]) must match = 0.0 and = -0.0, and prune < 0.0
        assert!(zm.may_match_eq(ColType::F64, 3, &KeyValue::F64(0.0), GRANULE_ROWS));
        assert!(zm.may_match_eq(ColType::F64, 3, &KeyValue::F64(-0.0), GRANULE_ROWS));
        assert!(!zm.may_match_range(
            ColType::F64,
            3,
            None,
            Some((&KeyValue::F64(0.0), false)),
            GRANULE_ROWS
        ));
        // G3 must prune = NaN, while G1 and G2 match = NaN
        assert!(!zm.may_match_eq(ColType::F64, 3, &KeyValue::F64(pos_nan), GRANULE_ROWS));
        assert!(zm.may_match_eq(ColType::F64, 1, &KeyValue::F64(pos_nan), GRANULE_ROWS));
        assert!(zm.may_match_eq(ColType::F64, 2, &KeyValue::F64(pos_nan), GRANULE_ROWS));

        // PrimaryKeyIndex range_for_prefix with -0.0 / 0.0 and NaN
        let idx = reader.primary_index().unwrap().unwrap();
        assert_eq!(idx.range_for_prefix(&[KeyValue::F64(0.0)]), (0, 2));
        assert_eq!(idx.range_for_prefix(&[KeyValue::F64(neg_nan)]), (2, 4));

        let _ = fs::remove_dir_all(&dir);
    }
}
