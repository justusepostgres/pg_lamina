//! DataFusion requests owned byte ranges; only the backend services PostgreSQL I/O.
use async_trait::async_trait;
use bytes::Bytes;
use futures::{stream, stream::BoxStream, StreamExt, TryStreamExt};
use object_store::{path::Path, *};
use std::{collections::BTreeMap, fmt, ops::Range, sync::mpsc::Sender};

#[derive(Debug, Clone)]
pub struct Segment {
    pub table_id: i64,
    pub ordinal: i32,
    pub meta: ObjectMeta,
    pub tail: Bytes,
    pub row_count: Option<i64>,
    pub footer_len: Option<u32>,
    pub schema_hash: Option<i64>,
    pub zone_map: Option<Bytes>,
}

#[allow(clippy::large_enum_variant)]
pub enum Event {
    Read {
        table_id: i64,
        ordinal: i32,
        count: i32,
        range: Range<u64>,
        reply: tokio::sync::oneshot::Sender<std::result::Result<Bytes, String>>,
    },
    ReadFooter {
        table_id: i64,
        ordinal: i32,
        reply: tokio::sync::oneshot::Sender<std::result::Result<Option<Bytes>, String>>,
    },
    ReadFootersBatch {
        table_id: i64,
        ordinals: Vec<i32>,
        reply: tokio::sync::oneshot::Sender<std::result::Result<Vec<(i32, Bytes)>, String>>,
    },
    CompactBatch {
        batch: datafusion::arrow::record_batch::RecordBatch,
        ack: tokio::sync::oneshot::Sender<()>,
    },
    CompactComplete(std::result::Result<(), String>),
    Complete(std::result::Result<Execution, String>),
}

pub struct Execution {
    pub execution_plan: Option<String>,
    pub cache_usage: serde_json::Value,
    pub packed_spill_sort: serde_json::Value,
    pub condition_cache: serde_json::Value,
    pub physical_plan_cache: serde_json::Value,
    pub exact_top_count: serde_json::Value,
    pub integer_prepass: serde_json::Value,
    pub encoded_counts: serde_json::Value,
    pub rows: Vec<serde_json::Value>,
    pub phases_ms: serde_json::Map<String, serde_json::Value>,
    pub plan_cache_hit: bool,
    pub plan_cache_bytes: usize,
    pub late_materialization: bool,
    pub late_retained_bytes: usize,
}

#[derive(Debug)]
pub struct PgStore {
    pub segments: std::sync::Arc<BTreeMap<Path, Segment>>,
    pub sender: Sender<Event>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContiguousTableInfo {
    pub table_id: i64,
    pub count: i32,
    pub contiguous: bool,
    pub any_tail_cached: bool,
}

impl PgStore {
    /// Iterate visible segments belonging to `table` in BTreeMap path order without heap allocation.
    pub fn table_segments<'a>(
        &'a self,
        table: &str,
    ) -> impl Iterator<Item = (&'a Path, &'a Segment)> + Clone + 'a {
        let prefix = Path::from(table);
        self.segments
            .iter()
            .filter(move |(path, _)| path.prefix_match(&prefix).is_some())
    }

    /// Single-pass zero-allocation check of table contiguity, minimum segment size,
    /// and whether any segment overlaps the cached tail at `uncached_below`.
    pub fn contiguous_table_info(
        &self,
        table: &str,
        min_size: u64,
        uncached_below: Option<u64>,
    ) -> Option<ContiguousTableInfo> {
        let mut iter = self.table_segments(table);
        let (_, first) = iter.next()?;
        if first.meta.size < min_size {
            return None;
        }
        let table_id = first.table_id;
        let mut count: i32 = 1;
        let mut min_ordinal = first.ordinal;
        let mut max_ordinal = first.ordinal;
        let mut same_table = true;
        let mut any_tail_cached = uncached_below
            .is_some_and(|offset| offset >= first.meta.size - first.tail.len() as u64);

        for (_, segment) in iter {
            if segment.meta.size < min_size {
                return None;
            }
            count = count.checked_add(1)?;
            if segment.table_id != table_id {
                same_table = false;
            }
            min_ordinal = min_ordinal.min(segment.ordinal);
            max_ordinal = max_ordinal.max(segment.ordinal);
            if let Some(offset) = uncached_below {
                if offset >= segment.meta.size - segment.tail.len() as u64 {
                    any_tail_cached = true;
                }
            }
        }

        // Catalog ordinals are unique within a table_id; covering [0, count) with
        // `count` distinct ordinals proves exact 0..count contiguity with no gaps.
        let contiguous = same_table && min_ordinal == 0 && max_ordinal == count - 1;
        Some(ContiguousTableInfo {
            table_id,
            count,
            contiguous,
            any_tail_cached,
        })
    }

    /// Collect visible segments for `table` sorted by `ordinal`, validating `0..n`,
    /// single `table_id`, and `meta.size >= min_size`.
    pub fn contiguous_segments<'a>(
        &'a self,
        table: &str,
        min_size: u64,
    ) -> Option<(i64, Vec<&'a Segment>)> {
        let mut segments: Vec<_> = self.table_segments(table).map(|(_, s)| s).collect();
        segments.sort_unstable_by_key(|s| s.ordinal);
        let first = segments.first()?;
        let table_id = first.table_id;
        if segments.iter().enumerate().any(|(i, s)| {
            s.table_id != table_id
                || usize::try_from(s.ordinal).ok() != Some(i)
                || s.meta.size < min_size
        }) {
            return None;
        }
        Some((table_id, segments))
    }

    /// Read the same byte range from consecutive catalog ordinals, in ordinal order.
    pub async fn read_ranges(
        &self,
        table_id: i64,
        ordinal: i32,
        count: i32,
        range: Range<u64>,
    ) -> Result<Bytes> {
        let (reply, response) = tokio::sync::oneshot::channel();
        self.sender
            .send(Event::Read {
                table_id,
                ordinal,
                count,
                range,
                reply,
            })
            .map_err(failure)?;
        response.await.map_err(failure)?.map_err(failure)
    }

    /// Read the persisted Parquet footer bytes for a single segment.
    pub async fn read_footer(&self, table_id: i64, ordinal: i32) -> Result<Option<Bytes>> {
        let (reply, response) = tokio::sync::oneshot::channel();
        self.sender
            .send(Event::ReadFooter {
                table_id,
                ordinal,
                reply,
            })
            .map_err(failure)?;
        response.await.map_err(failure)?.map_err(failure)
    }

    /// Batch-read persisted Parquet footers for a set of ordinals in one SPI query.
    pub async fn read_footers_batch(
        &self,
        table_id: i64,
        ordinals: Vec<i32>,
    ) -> Result<Vec<(i32, Bytes)>> {
        let (reply, response) = tokio::sync::oneshot::channel();
        self.sender
            .send(Event::ReadFootersBatch {
                table_id,
                ordinals,
                reply,
            })
            .map_err(failure)?;
        response.await.map_err(failure)?.map_err(failure)
    }
}

impl fmt::Display for PgStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PostgreSQL segment range reader")
    }
}

fn failure(message: impl ToString) -> Error {
    Error::Generic {
        store: "pg_lamina",
        source: message.to_string().into(),
    }
}

fn read_only() -> Error {
    Error::NotSupported {
        source: "analytical storage is read-only".into(),
    }
}

#[async_trait]
impl ObjectStore for PgStore {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let segment = self.segments.get(location).ok_or_else(|| Error::NotFound {
            path: location.to_string(),
            source: "segment not in statement catalog".into(),
        })?;
        options.check_preconditions(&segment.meta)?;
        if options.version.is_some() {
            return Err(read_only());
        }
        let range = match &options.range {
            Some(range) => range.as_range(segment.meta.size).map_err(failure)?,
            None => 0..segment.meta.size,
        };
        let tail_start = segment.meta.size - segment.tail.len() as u64;
        let bytes = if options.head || range.is_empty() {
            Bytes::new()
        } else if range.start >= tail_start {
            segment
                .tail
                .slice((range.start - tail_start) as usize..(range.end - tail_start) as usize)
        } else if let Some(flen) = segment.footer_len {
            let footer_total = u64::from(flen).saturating_add(8);
            let footer_start = segment.meta.size.saturating_sub(footer_total);
            if segment.meta.size >= footer_total && range.start >= footer_start {
                if let Some(footer_bytes) =
                    self.read_footer(segment.table_id, segment.ordinal).await?
                {
                    if footer_bytes.len() as u64 == footer_total {
                        footer_bytes.slice(
                            (range.start - footer_start) as usize
                                ..(range.end - footer_start) as usize,
                        )
                    } else {
                        self.read_ranges(segment.table_id, segment.ordinal, 1, range.clone())
                            .await?
                    }
                } else {
                    self.read_ranges(segment.table_id, segment.ordinal, 1, range.clone())
                        .await?
                }
            } else {
                self.read_ranges(segment.table_id, segment.ordinal, 1, range.clone())
                    .await?
            }
        } else {
            self.read_ranges(segment.table_id, segment.ordinal, 1, range.clone())
                .await?
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed()),
            meta: segment.meta.clone(),
            range,
            attributes: Attributes::default(),
        })
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let objects = self
            .segments
            .values()
            .filter(|s| prefix.is_none_or(|p| s.meta.location.prefix_matches(p)))
            .map(|s| Ok(s.meta.clone()))
            .collect::<Vec<_>>();
        stream::iter(objects).boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let objects = self.list(prefix).try_collect().await?;
        // The engine lists flat per-table directories; nested directory discovery is unsupported.
        Ok(ListResult {
            common_prefixes: Vec::new(),
            objects,
        })
    }
    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Err(read_only())
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(read_only())
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        locations.map(|_| Err(read_only())).boxed()
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(read_only())
    }
}
