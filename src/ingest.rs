//! Heap-table preservation, staging-table attachment, statement-trigger delta
//! buffering, MVCC-safe flushing, and streaming delta cursor execution for hybrid queries.
use std::{
    cell::RefCell,
    collections::{BTreeSet, HashMap},
    sync::Arc,
};

use datafusion::arrow::{
    array::ArrayRef,
    compute::kernels::length::length,
    datatypes::{Schema, SchemaRef},
    record_batch::{RecordBatch, RecordBatchOptions},
};
use pgrx::prelude::*;
use serde_json::Value;

use crate::{
    append,
    convert::{
        self,
        config::TableConfig,
        fetch,
        schema::{self, InspectedSource, SourceColumn, TargetSchemas},
        writer::SegmentWriterPipeline,
        Result,
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ThresholdEntry {
    known_rows: u64,
    added_since_probe: u64,
}

#[derive(Default)]
struct DeltaThresholdTracker {
    entries: HashMap<(u32, i64), ThresholdEntry>,
}

impl DeltaThresholdTracker {
    fn record_and_should_probe(&mut self, key: (u32, i64), inserted: u64, threshold: u64) -> bool {
        let Some(entry) = self.entries.get_mut(&key) else {
            return true;
        };
        entry.added_since_probe = entry.added_since_probe.saturating_add(inserted);
        let gap = threshold.saturating_sub(entry.known_rows);
        let stride = gap.min((threshold / 4).max(1));
        entry.known_rows >= threshold || entry.added_since_probe >= stride
    }

    fn record_probe_below(&mut self, key: (u32, i64), actual_rows: u64) {
        if self.entries.len() >= 1024 && !self.entries.contains_key(&key) {
            self.entries.clear();
        }
        self.entries.insert(
            key,
            ThresholdEntry {
                known_rows: actual_rows,
                added_since_probe: 0,
            },
        );
    }

    fn invalidate(&mut self, key: (u32, i64)) {
        self.entries.remove(&key);
    }
}

thread_local! {
    static THRESHOLD_TRACKER: RefCell<DeltaThresholdTracker> =
        RefCell::new(DeltaThresholdTracker::default());
}

fn tracker_key(table_id: i64) -> (u32, i64) {
    // SAFETY: MyDatabaseId is initialized for every connected PostgreSQL backend.
    let db_oid = unsafe { pg_sys::MyDatabaseId.to_u32() };
    (db_oid, table_id)
}

fn invalidate_threshold_tracker(table_id: i64) {
    let key = tracker_key(table_id);
    THRESHOLD_TRACKER.with(|tracker| tracker.borrow_mut().invalidate(key));
}

pub(crate) fn delta_table_name(table_id: i64) -> String {
    format!("lamina._delta_{table_id}")
}

pub(crate) fn trigger_name(table_id: i64) -> String {
    format!("_lamina_ingest_{table_id}")
}

fn pg_type_for_delta(type_oid: u32) -> Result<&'static str> {
    Ok(match type_oid {
        16 => "boolean",
        20 => "bigint",
        21 => "smallint",
        23 => "integer",
        701 => "double precision",
        1082 => "date",
        1114 => "timestamp without time zone",
        // Map text/char(N)/varchar(N) to unbounded text without NOT NULL so
        // staging re-attachment and ALTER TABLE ... DROP NOT NULL remain safe.
        25 | 1042 | 1043 => "text",
        _ => {
            return Err(
                format!("unsupported PostgreSQL type OID {type_oid} for delta table").into(),
            )
        }
    })
}

fn build_delta_table_ddl(qualified_delta: &str, columns: &[SourceColumn]) -> Result<String> {
    if columns.is_empty() {
        return Err("cannot create delta table with zero columns".into());
    }
    let cols = columns
        .iter()
        .map(|col| {
            let ident = schema::identifier(&col.name);
            let ty = pg_type_for_delta(col.type_oid)?;
            match col.type_oid {
                1082 => Ok(format!("{ident} {ty} CHECK (pg_catalog.isfinite({ident}))")),
                1114 => Ok(format!(
                    "{ident} {ty} CHECK (pg_catalog.isfinite({ident}) AND {ident} <= timestamp '294247-01-10 04:00:54.775807')"
                )),
                _ => Ok(format!("{ident} {ty}")),
            }
        })
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    Ok(format!(
        "CREATE TABLE IF NOT EXISTS {qualified_delta} ({cols}) WITH (autovacuum_vacuum_threshold = 50, autovacuum_vacuum_scale_factor = 0.0)"
    ))
}

fn build_delta_insert_sql(
    qualified_delta: &str,
    new_table_ident: &str,
    columns: &[SourceColumn],
) -> Result<String> {
    if columns.is_empty() {
        return Err("cannot insert into delta table with zero columns".into());
    }
    let insert_cols = columns
        .iter()
        .map(|col| schema::identifier(&col.name))
        .collect::<Vec<_>>()
        .join(", ");
    let select_cols = columns
        .iter()
        .map(|col| {
            let ident = schema::identifier(&col.name);
            if matches!(col.type_oid, 25 | 1042 | 1043) {
                format!("{ident}::text")
            } else {
                ident
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    Ok(format!(
        "INSERT INTO {qualified_delta} ({insert_cols}) SELECT {select_cols} FROM {new_table_ident}"
    ))
}

fn build_projection_select_sql(
    source_arrow_schema: &Schema,
    target: &TargetSchemas,
    from_clause: &str,
    include_order_by: bool,
) -> String {
    let columns = source_arrow_schema
        .fields()
        .iter()
        .map(|f| {
            let name = schema::identifier(f.name());
            if f.data_type() == &datafusion::arrow::datatypes::DataType::Utf8 {
                format!("{name}::text")
            } else {
                name
            }
        })
        .chain(
            target
                .regex_columns
                .iter()
                .map(|(name, expression)| format!("{expression} AS {}", schema::identifier(name))),
        )
        .collect::<Vec<_>>()
        .join(", ");
    let order_by = if include_order_by && !target.sort_expressions.is_empty() {
        format!(" ORDER BY {}", target.sort_expressions.join(", "))
    } else {
        String::new()
    };
    format!("SELECT {columns} FROM {from_clause}{order_by}")
}

pub(crate) fn resolve_lamina_delta_table(
    client: &pgrx::spi::SpiClient<'_>,
    raw_delta: &str,
) -> Result<String> {
    let qualified = client
        .select(
            "SELECT format('%I.%I', n.nspname, c.relname)
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE c.oid = pg_catalog.to_regclass($1)
               AND n.nspname = 'lamina'
               AND c.relkind = 'r'",
            None,
            &[raw_delta.into()],
        )?
        .first()
        .get_one::<String>()?;
    qualified.ok_or_else(|| format!("missing or invalid delta table '{raw_delta}'").into())
}

fn ensure_delta_table_exists(table_id: i64, columns: &[SourceColumn]) -> Result<String> {
    let qualified = format!(
        "lamina.{}",
        schema::identifier(&format!("_delta_{table_id}"))
    );
    let ddl = build_delta_table_ddl(&qualified, columns)?;
    Spi::run(&ddl)?;
    Ok(delta_table_name(table_id))
}

fn create_ingest_trigger(table_id: i64, qualified_source: &str) -> Result<()> {
    let trig = schema::identifier(&trigger_name(table_id));
    let arg = table_id.to_string();
    Spi::run(&format!(
        "CREATE TRIGGER {trig} AFTER INSERT ON {qualified_source} REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION lamina._ingest_trigger('{arg}')"
    ))?;
    Ok(())
}

/// Called from `convert::convert` after pre-conversion rows have already been
/// streamed under `ACCESS EXCLUSIVE` and `row_count` has been updated.
pub(crate) fn provision_and_attach_locked(
    table_id: i64,
    inspected: &InspectedSource,
) -> Result<()> {
    let delta_name = ensure_delta_table_exists(table_id, &inspected.columns)?;
    create_ingest_trigger(table_id, &inspected.qualified_name)?;
    Spi::run_with_args(
        "UPDATE lamina.tables SET source_relid = $1, delta_table = $2 WHERE id = $3",
        &[
            inspected.oid.into(),
            delta_name.as_str().into(),
            table_id.into(),
        ],
    )?;
    Ok(())
}

pub fn attach_staging_table(source: pg_sys::Oid, destination: &str) -> Result<()> {
    if !schema::valid_name(destination) {
        return Err("destination must be a lowercase identifier of at most 63 bytes".into());
    }

    // Canonical lock order: source heap -> lamina.tables (FOR UPDATE) -> lamina._delta_<id>.
    let inspected = schema::lock_and_inspect_source(source)?;
    let table = append::lock_table_row(destination)?;

    let (sort_keys, config, need_persist_metadata) = match (table.source_schema, table.config) {
        (Some(schema_json), Some(config_json)) => {
            let expected_columns = schema::source_schema_from_json(&schema_json)?;
            let config = TableConfig::from_json(&config_json)?;
            schema::validate_matching_schema(&expected_columns, &inspected.columns)?;
            (table.sort_keys.unwrap_or_default(), config, false)
        }
        _ => {
            let (seg0_meta, seg0_schema) = append::read_segment_zero_parquet_metadata(table.id)?
                .ok_or("cannot attach staging table to legacy table without segment 0")?;
            let (sort_keys, config) =
                append::reconstruct_legacy_metadata(&seg0_meta, &seg0_schema, &inspected.columns)?;
            (sort_keys, config, true)
        }
    };

    let target = schema::build_target_schemas(&inspected.arrow_schema, &config, &sort_keys)?;
    SegmentWriterPipeline::validate_config(
        &inspected.arrow_schema,
        &target.parquet_schema,
        &config,
    )?;

    if need_persist_metadata {
        let source_schema_json = pgrx::JsonB(schema::source_schema_to_json(&inspected.columns));
        let config_json = pgrx::JsonB(config.to_json());
        Spi::run_with_args(
            "UPDATE lamina.tables SET sort_keys = $1, source_schema = $2, config = $3 WHERE id = $4",
            &[
                sort_keys.clone().into(),
                source_schema_json.into(),
                config_json.into(),
                table.id.into(),
            ],
        )?;
    }

    let expected_trig = trigger_name(table.id);
    let existing_triggers_on_source: Vec<String> = Spi::connect(|client| -> Result<Vec<String>> {
        let rows = client.select(
            "SELECT t.tgname::text
             FROM pg_catalog.pg_trigger t
             WHERE t.tgrelid = $1
               AND NOT t.tgisinternal
               AND t.tgfoid = pg_catalog.to_regprocedure('lamina._ingest_trigger()')::oid",
            None,
            &[inspected.oid.into()],
        )?;
        rows.map(|r| Ok(r.get::<String>(1)?.unwrap_or_default()))
            .collect()
    })?;

    if existing_triggers_on_source
        .iter()
        .any(|n| n == &expected_trig)
    {
        let delta_name = ensure_delta_table_exists(table.id, &inspected.columns)?;
        Spi::run_with_args(
            "UPDATE lamina.tables SET source_relid = $1, delta_table = $2 WHERE id = $3",
            &[
                inspected.oid.into(),
                delta_name.as_str().into(),
                table.id.into(),
            ],
        )?;
        return Ok(());
    }
    if !existing_triggers_on_source.is_empty() {
        return Err("source table is already attached to another lamina table".into());
    }

    // Check pg_trigger rather than source_relid so dropped staging tables and
    // pg_dump/pg_restore OID shifts are handled accurately.
    let other_live_attached = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (
            SELECT 1
            FROM pg_catalog.pg_trigger t
            WHERE t.tgname = $1
              AND NOT t.tgisinternal
              AND t.tgfoid = pg_catalog.to_regprocedure('lamina._ingest_trigger()')::oid
              AND t.tgrelid <> $2
        )",
        &[expected_trig.as_str().into(), inspected.oid.into()],
    )?
    .unwrap_or(false);
    if other_live_attached {
        return Err(format!(
            "destination '{destination}' already has a staging table attached; call lamina.detach_staging_table first"
        )
        .into());
    }

    let delta_name = ensure_delta_table_exists(table.id, &inspected.columns)?;
    create_ingest_trigger(table.id, &inspected.qualified_name)?;
    Spi::run_with_args(
        "UPDATE lamina.tables SET source_relid = $1, delta_table = $2 WHERE id = $3",
        &[
            inspected.oid.into(),
            delta_name.as_str().into(),
            table.id.into(),
        ],
    )?;
    Ok(())
}

pub fn detach_staging_table(source: pg_sys::Oid, destination: &str) -> Result<()> {
    if !schema::valid_name(destination) {
        return Err("destination must be a lowercase identifier of at most 63 bytes".into());
    }

    // Canonical lock order: source heap -> lamina.tables (FOR UPDATE) -> lamina._delta_<id>.
    let source_oid = source.to_u32();
    let source_name = Spi::get_one::<String>(&format!(
        "SELECT format('%I.%I', n.nspname, c.relname)
         FROM pg_catalog.pg_class c
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
         WHERE c.oid = {source_oid}
           AND n.nspname NOT IN ('lamina', 'pg_catalog', 'information_schema')
           AND n.nspname NOT LIKE 'pg_toast%'"
    ))?
    .ok_or("source table does not exist or is in a reserved schema")?;

    Spi::run(&format!(
        "LOCK TABLE {source_name} IN ACCESS EXCLUSIVE MODE"
    ))?;
    if Spi::get_one_with_args::<pg_sys::Oid>(
        "SELECT pg_catalog.to_regclass($1)::oid",
        &[source_name.as_str().into()],
    )? != Some(source)
    {
        return Err("source identity changed while acquiring detach lock; retry".into());
    }

    let table = append::lock_table_row(destination)?;

    let expected_trig = trigger_name(table.id);
    let attached = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (
            SELECT 1
            FROM pg_catalog.pg_trigger t
            WHERE t.tgrelid = $1
              AND t.tgname = $2
              AND NOT t.tgisinternal
              AND t.tgfoid = pg_catalog.to_regprocedure('lamina._ingest_trigger()')::oid
        )",
        &[source.into(), expected_trig.as_str().into()],
    )?
    .unwrap_or(false);
    if !attached {
        return Err(
            format!("source table is not attached as a staging table for '{destination}'").into(),
        );
    }

    Spi::run(&format!(
        "DROP TRIGGER {} ON {source_name}",
        schema::identifier(&expected_trig)
    ))?;
    Spi::run_with_args(
        "UPDATE lamina.tables SET source_relid = NULL WHERE id = $1",
        &[table.id.into()],
    )?;
    Ok(())
}

pub fn flush_table(destination: &str) -> Result<i64> {
    if !schema::valid_name(destination) {
        return Err("destination must be a lowercase identifier of at most 63 bytes".into());
    }
    let table = append::lock_table_row(destination)?;
    flush_locked(&table)
}

pub(crate) fn flush_locked(table: &append::LockedTable) -> Result<i64> {
    invalidate_threshold_tracker(table.id);
    let Some(raw_delta) = table.delta_table.as_deref() else {
        return Ok(0);
    };

    let qualified_delta = Spi::connect(|client| resolve_lamina_delta_table(client, raw_delta))?;
    let has_rows = Spi::get_one::<bool>(&format!(
        "SELECT EXISTS (SELECT 1 FROM {qualified_delta} LIMIT 1)"
    ))?
    .unwrap_or(false);
    if !has_rows {
        return Ok(0);
    }

    let (Some(schema_json), Some(config_json)) = (&table.source_schema, &table.config) else {
        return Err("cannot flush delta rows without persisted 0.3.0 table metadata".into());
    };
    let source_columns = schema::source_schema_from_json(schema_json)?;
    let source_arrow_schema = schema::source_arrow_schema(&source_columns)?;
    let config = TableConfig::from_json(config_json)?;
    let sort_keys = table.sort_keys.clone().unwrap_or_default();

    let target = schema::build_target_schemas(&source_arrow_schema, &config, &sort_keys)?;
    SegmentWriterPipeline::validate_config(&source_arrow_schema, &target.parquet_schema, &config)?;

    let max_ordinal = Spi::get_one_with_args::<i32>(
        "SELECT COALESCE(MAX(ordinal), -1) FROM lamina.segments WHERE table_id = $1",
        &[table.id.into()],
    )?
    .unwrap_or(-1);
    let start_ordinal = max_ordinal
        .checked_add(1)
        .ok_or("segment ordinal overflow")?;

    let vocabs = append::load_segment_zero_vocabularies(
        table.id,
        &config,
        &sort_keys,
        &target.parquet_schema,
    )?;
    let integer_tokens = convert::generate_integer_tokens(config.integer_frequency_columns.len())?;
    let text_run_token = convert::generate_text_run_token(&target.parquet_schema, &sort_keys)?;

    let mut pipeline = SegmentWriterPipeline::new(
        target.parquet_schema.clone(),
        &config,
        &sort_keys,
        vocabs,
        integer_tokens,
        text_run_token,
        start_ordinal,
        false,
    )?;

    let schema = pipeline.schema().clone();
    let fetch_schema = if target.length_indices.is_empty() {
        schema.clone()
    } else {
        target.cursor_schema.clone()
    };
    let raw_cols = source_columns
        .iter()
        .map(|col| schema::identifier(&col.name))
        .collect::<Vec<_>>()
        .join(", ");
    let select_sql = build_projection_select_sql(&source_arrow_schema, &target, "del", true);
    let drain_sql =
        format!("WITH del AS (DELETE FROM {qualified_delta} RETURNING {raw_cols}) {select_sql}");

    let cursor_name = Spi::connect_mut(|client| -> Result<String> {
        Ok(client
            .try_open_cursor_mut(&drain_sql, &[])?
            .detach_into_name())
    })?;

    loop {
        pgrx::check_for_interrupts();
        let batch = Spi::connect_mut(|client| -> Result<Option<RecordBatch>> {
            let mut cursor = client.find_cursor(&cursor_name)?;
            let Some(batch) = fetch::next(&mut cursor, &fetch_schema)? else {
                return Ok(None);
            };
            cursor.detach_into_name();
            Ok(Some(batch))
        })?;
        let Some(batch) = batch else {
            break;
        };
        let batch = if target.length_indices.is_empty() {
            batch
        } else {
            crate::byte_lengths::append(&batch, schema.clone(), &target.length_indices)?
        };
        pipeline.push_batch(batch, &mut |ordinal, bytes| {
            convert::store_segment(table.id, ordinal, bytes)
        })?;
    }

    if pipeline.total() > 0 {
        let written = pipeline
            .finish(&mut |ordinal, bytes| convert::store_segment(table.id, ordinal, bytes))?;
        Spi::run_with_args(
            "UPDATE lamina.tables SET row_count = row_count + $1 WHERE id = $2",
            &[written.into(), table.id.into()],
        )?;
        Ok(written)
    } else {
        Ok(0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeltaOutputStep {
    Fetched(usize),
    ByteLengthOf(usize),
}

#[derive(Debug, Clone)]
struct ProjectedDeltaPlan {
    select_sql: String,
    fetch_schema: SchemaRef,
    output_schema: SchemaRef,
    output_steps: Vec<DeltaOutputStep>,
}

impl ProjectedDeltaPlan {
    fn assemble_batch(&self, fetched: &RecordBatch) -> Result<RecordBatch> {
        if self.output_steps.is_empty() {
            let options = RecordBatchOptions::new().with_row_count(Some(fetched.num_rows()));
            return Ok(RecordBatch::try_new_with_options(
                self.output_schema.clone(),
                Vec::new(),
                &options,
            )?);
        }
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.output_steps.len());
        let mut computed_lengths: HashMap<usize, ArrayRef> = HashMap::new();
        for &step in &self.output_steps {
            match step {
                DeltaOutputStep::Fetched(pos) => arrays.push(fetched.column(pos).clone()),
                DeltaOutputStep::ByteLengthOf(pos) => {
                    let arr = if let Some(existing) = computed_lengths.get(&pos) {
                        existing.clone()
                    } else {
                        let len_arr = length(fetched.column(pos).as_ref())?;
                        computed_lengths.insert(pos, len_arr.clone());
                        len_arr
                    };
                    arrays.push(arr);
                }
            }
        }
        Ok(RecordBatch::try_new(self.output_schema.clone(), arrays)?)
    }
}

fn build_projected_delta_plan(
    source_arrow_schema: &Schema,
    target: &TargetSchemas,
    qualified_delta: &str,
    projection: Option<&[usize]>,
    limit: Option<usize>,
) -> Result<ProjectedDeltaPlan> {
    let parquet_fields = target.parquet_schema.fields();
    let requested: Vec<usize> = match projection {
        Some(indices) => indices.to_vec(),
        None => (0..parquet_fields.len()).collect(),
    };
    let limit_clause = match limit {
        Some(n) => format!(" LIMIT {n}"),
        None => String::new(),
    };
    if requested.is_empty() {
        return Ok(ProjectedDeltaPlan {
            select_sql: format!("SELECT 1 FROM {qualified_delta}{limit_clause}"),
            fetch_schema: Arc::new(Schema::empty()),
            output_schema: Arc::new(Schema::empty()),
            output_steps: Vec::new(),
        });
    }

    let source_len = source_arrow_schema.fields().len();
    let cursor_fields = target.cursor_schema.fields();
    let cursor_len = cursor_fields.len();

    let mut required_cursor = BTreeSet::new();
    for &pq_idx in &requested {
        if pq_idx >= parquet_fields.len() {
            return Err(format!(
                "delta projection index {pq_idx} out of bounds for {} columns",
                parquet_fields.len()
            )
            .into());
        }
        if pq_idx < cursor_len {
            required_cursor.insert(pq_idx);
        } else {
            let len_slot = pq_idx - cursor_len;
            let src_cursor_idx = *target
                .length_indices
                .get(len_slot)
                .ok_or("invalid byte_length projection slot")?;
            required_cursor.insert(src_cursor_idx);
        }
    }

    let mut select_exprs = Vec::with_capacity(required_cursor.len());
    let mut fetch_fields = Vec::with_capacity(required_cursor.len());
    let mut cursor_to_fetch = HashMap::with_capacity(required_cursor.len());
    for cursor_idx in required_cursor {
        let fetch_pos = fetch_fields.len();
        cursor_to_fetch.insert(cursor_idx, fetch_pos);
        if cursor_idx < source_len {
            let field = source_arrow_schema.field(cursor_idx);
            let ident = schema::identifier(field.name());
            if field.data_type() == &datafusion::arrow::datatypes::DataType::Utf8 {
                select_exprs.push(format!("{ident}::text"));
            } else {
                select_exprs.push(ident);
            }
            fetch_fields.push(Arc::new(field.clone()));
        } else {
            let field = &cursor_fields[cursor_idx];
            let expr = target
                .regex_columns
                .get(field.name())
                .ok_or_else(|| format!("missing regex expression for '{}'", field.name()))?;
            select_exprs.push(format!("{expr} AS {}", schema::identifier(field.name())));
            fetch_fields.push(field.clone());
        }
    }

    let mut output_fields = Vec::with_capacity(requested.len());
    let mut output_steps = Vec::with_capacity(requested.len());
    for pq_idx in requested {
        output_fields.push(parquet_fields[pq_idx].clone());
        if pq_idx < cursor_len {
            output_steps.push(DeltaOutputStep::Fetched(cursor_to_fetch[&pq_idx]));
        } else {
            let src_cursor_idx = target.length_indices[pq_idx - cursor_len];
            output_steps.push(DeltaOutputStep::ByteLengthOf(
                cursor_to_fetch[&src_cursor_idx],
            ));
        }
    }

    Ok(ProjectedDeltaPlan {
        select_sql: format!(
            "SELECT {} FROM {qualified_delta}{limit_clause}",
            select_exprs.join(", ")
        ),
        fetch_schema: Arc::new(Schema::new(fetch_fields)),
        output_schema: Arc::new(Schema::new(output_fields)),
        output_steps,
    })
}

pub(crate) struct ActiveDeltaCursor {
    cursor_name: String,
    plan: ProjectedDeltaPlan,
    target_schema: SchemaRef,
    remaining: Option<usize>,
}

pub(crate) fn open_delta_cursor(
    table_id: i64,
    qualified_delta: &str,
    target_schema: SchemaRef,
    projection: Option<&[usize]>,
    limit: Option<usize>,
) -> Result<ActiveDeltaCursor> {
    let (sort_keys, schema_raw, config_raw) = Spi::connect(|client| -> Result<_> {
        let row = client
            .select(
                "SELECT pg_catalog.to_json(sort_keys)::text, source_schema::text, config::text
                 FROM lamina.tables WHERE id = $1",
                None,
                &[table_id.into()],
            )?
            .next()
            .ok_or_else(|| format!("lamina table id {table_id} disappeared during query"))?;

        let sort_keys = row
            .get::<String>(1)?
            .map(|raw| {
                let keys: Vec<Option<String>> = serde_json::from_str(&raw)?;
                keys.into_iter()
                    .map(|k| k.ok_or_else(|| "sort_keys cannot contain NULL".into()))
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default();
        let schema_raw = row
            .get::<String>(2)?
            .ok_or("delta table query requires 0.3.0 source_schema metadata")?;
        let config_raw = row
            .get::<String>(3)?
            .ok_or("delta table query requires 0.3.0 config metadata")?;
        Ok((sort_keys, schema_raw, config_raw))
    })?;

    let source_columns =
        schema::source_schema_from_json(&serde_json::from_str::<Value>(&schema_raw)?)?;
    let source_arrow_schema = schema::source_arrow_schema(&source_columns)?;
    let config = TableConfig::from_json(&serde_json::from_str::<Value>(&config_raw)?)?;
    let target = schema::build_target_schemas(&source_arrow_schema, &config, &sort_keys)?;
    let plan = build_projected_delta_plan(
        &source_arrow_schema,
        &target,
        qualified_delta,
        projection,
        limit,
    )?;
    if plan.output_schema.fields().len() != target_schema.fields().len() {
        return Err("projected delta schema width does not match query schema".into());
    }

    let cursor_name = Spi::connect(|client| -> Result<String> {
        Ok(client
            .try_open_cursor(&plan.select_sql, &[])?
            .detach_into_name())
    })?;

    Ok(ActiveDeltaCursor {
        cursor_name,
        plan,
        target_schema,
        remaining: limit,
    })
}

pub(crate) fn next_delta_batch(
    cursor_state: &mut ActiveDeltaCursor,
) -> Result<Option<RecordBatch>> {
    if cursor_state.remaining == Some(0) {
        return Ok(None);
    }
    let max_rows = cursor_state
        .remaining
        .map_or(convert::BATCH_ROWS, |rem| {
            i64::try_from(rem)
                .unwrap_or(i64::MAX)
                .min(convert::BATCH_ROWS)
        })
        .max(1);

    let batch = Spi::connect(|client| -> Result<Option<RecordBatch>> {
        let mut cursor = client.find_cursor(&cursor_state.cursor_name)?;
        let Some(batch) = fetch::next_n(&mut cursor, &cursor_state.plan.fetch_schema, max_rows)?
        else {
            // Returning without detach_into_name drops SpiCursor and closes the portal.
            return Ok(None);
        };
        cursor.detach_into_name();
        Ok(Some(batch))
    })?;

    let Some(batch) = batch else {
        return Ok(None);
    };
    if let Some(rem) = &mut cursor_state.remaining {
        *rem = rem.saturating_sub(batch.num_rows());
    }
    let assembled = cursor_state.plan.assemble_batch(&batch)?;
    let aligned = crate::engine::align_batch_to_schema(&assembled, &cursor_state.target_schema)
        .map_err(|e| -> Box<dyn std::error::Error> { e })?;
    Ok(Some(aligned))
}

pub(crate) fn close_delta_cursor(cursor_state: ActiveDeltaCursor) {
    let _ = Spi::connect(|client| -> Result<()> {
        let _cursor = client.find_cursor(&cursor_state.cursor_name)?;
        // Dropping `_cursor` without detach closes the PostgreSQL portal cleanly.
        Ok(())
    });
}

pub(crate) fn handle_ingest_trigger<'a>(
    trigger: &'a PgTrigger<'a>,
) -> std::result::Result<Option<PgHeapTuple<'a, AllocatedByPostgres>>, Box<dyn std::error::Error>> {
    if !matches!(trigger.when()?, PgTriggerWhen::After)
        || !matches!(trigger.level(), PgTriggerLevel::Statement)
        || !matches!(trigger.op()?, PgTriggerOperation::Insert)
    {
        return Err("lamina._ingest_trigger requires AFTER INSERT FOR EACH STATEMENT".into());
    }
    let Some(new_table) = trigger.new_transition_table_name()? else {
        return Err("lamina._ingest_trigger requires REFERENCING NEW TABLE".into());
    };
    let args = trigger.extra_args()?;
    let relid = trigger.relid()?;
    let table_id: i64 = if let Some(arg) = args.first() {
        arg.parse()?
    } else {
        Spi::get_one_with_args::<i64>(
            "SELECT id FROM lamina.tables WHERE source_relid = $1",
            &[relid.into()],
        )?
        .ok_or("ingest trigger could not resolve target lamina table")?
    };

    let (qualified_delta, inserted) = Spi::connect_mut(|client| -> Result<(String, usize)> {
        let tdata =
            trigger.trigger_data() as *const pg_sys::TriggerData as *mut pg_sys::TriggerData;
        // SAFETY: trigger_data is a valid PostgreSQL TriggerData for this active trigger call.
        let rc = unsafe { pg_sys::SPI_register_trigger_data(tdata) };
        if rc != pg_sys::SPI_OK_TD_REGISTER as i32 {
            return Err(format!("SPI_register_trigger_data failed with code {rc}").into());
        }

        let row = client
            .select(
                "SELECT delta_table, source_schema::text FROM lamina.tables WHERE id = $1",
                None,
                &[table_id.into()],
            )?
            .next()
            .ok_or_else(|| format!("lamina table id {table_id} does not exist"))?;

        let raw_delta = row
            .get::<String>(1)?
            .ok_or("lamina table is missing delta_table")?;
        let schema_raw = row
            .get::<String>(2)?
            .ok_or("lamina table is missing source_schema")?;
        let qualified_delta = resolve_lamina_delta_table(client, &raw_delta)?;
        let columns =
            schema::source_schema_from_json(&serde_json::from_str::<Value>(&schema_raw)?)?;

        let insert_sql =
            build_delta_insert_sql(&qualified_delta, &schema::identifier(new_table), &columns)?;
        let res = client.update(&insert_sql, None, &[])?;
        Ok((qualified_delta, res.len()))
    })?;

    if inserted == 0 {
        return Ok(None);
    }

    let threshold = crate::INGEST_BATCH_ROWS.get();
    if threshold < 0 {
        return Ok(None);
    }
    if threshold == 0 {
        let locked = append::lock_table_row_by_id(table_id)?;
        flush_locked(&locked)?;
        return Ok(None);
    }

    let threshold_u64 = u64::try_from(threshold)?;
    let threshold_i64 = i64::from(threshold);
    let key = tracker_key(table_id);
    if inserted as u64 >= threshold_u64 {
        let locked = append::lock_table_row_by_id(table_id)?;
        let count = Spi::get_one_with_args::<i64>(
            &format!("SELECT count(*)::bigint FROM (SELECT 1 FROM {qualified_delta} LIMIT $1) _t"),
            &[threshold_i64.into()],
        )?
        .unwrap_or(0);
        if count >= threshold_i64 {
            flush_locked(&locked)?;
        } else {
            THRESHOLD_TRACKER.with(|t| t.borrow_mut().record_probe_below(key, count.max(0) as u64));
        }
        return Ok(None);
    }

    let should_probe = THRESHOLD_TRACKER.with(|tracker| {
        tracker
            .borrow_mut()
            .record_and_should_probe(key, inserted as u64, threshold_u64)
    });
    if !should_probe {
        return Ok(None);
    }

    let count = Spi::get_one_with_args::<i64>(
        &format!("SELECT count(*)::bigint FROM (SELECT 1 FROM {qualified_delta} LIMIT $1) _t"),
        &[threshold_i64.into()],
    )?
    .unwrap_or(0);
    if count < threshold_i64 {
        THRESHOLD_TRACKER.with(|t| t.borrow_mut().record_probe_below(key, count.max(0) as u64));
        return Ok(None);
    }

    let locked = append::lock_table_row_by_id(table_id)?;
    // Re-check under FOR UPDATE in case a concurrent flush already drained prior rows.
    let recheck = Spi::get_one_with_args::<i64>(
        &format!("SELECT count(*)::bigint FROM (SELECT 1 FROM {qualified_delta} LIMIT $1) _t"),
        &[threshold_i64.into()],
    )?
    .unwrap_or(0);
    if recheck >= threshold_i64 {
        flush_locked(&locked)?;
    } else {
        THRESHOLD_TRACKER.with(|t| {
            t.borrow_mut()
                .record_probe_below(key, recheck.max(0) as u64)
        });
    }

    Ok(None)
}

pub(crate) fn handle_cleanup_table_trigger<'a>(
    trigger: &'a PgTrigger<'a>,
) -> std::result::Result<Option<PgHeapTuple<'a, AllocatedByPostgres>>, Box<dyn std::error::Error>> {
    if !matches!(trigger.when()?, PgTriggerWhen::After)
        || !matches!(trigger.level(), PgTriggerLevel::Row)
        || !matches!(trigger.op()?, PgTriggerOperation::Delete)
    {
        return Ok(None);
    }
    let Some(old_row) = trigger.old() else {
        return Ok(None);
    };
    let Some(table_id) = old_row.get_by_name::<i64>("id")? else {
        return Ok(None);
    };
    invalidate_threshold_tracker(table_id);
    let delta_table = old_row.get_by_name::<String>("delta_table")?;

    let expected_trig = trigger_name(table_id);
    let trig_rels: Vec<String> = Spi::connect(|client| -> Result<Vec<String>> {
        let rows = client.select(
            "SELECT format('%I.%I', n.nspname, c.relname)
             FROM pg_catalog.pg_trigger t
             JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE t.tgname = $1
               AND NOT t.tgisinternal
               AND t.tgfoid = pg_catalog.to_regprocedure('lamina._ingest_trigger()')::oid",
            None,
            &[expected_trig.as_str().into()],
        )?;
        rows.map(|r| Ok(r.get::<String>(1)?.unwrap_or_default()))
            .collect()
    })?;
    for rel_name in trig_rels {
        Spi::run(&format!(
            "DROP TRIGGER IF EXISTS {} ON {rel_name}",
            schema::identifier(&expected_trig)
        ))?;
    }

    if let Some(raw_delta) = delta_table {
        let maybe_delta = Spi::connect(|client| -> Result<Option<String>> {
            let row = client
                .select(
                    "SELECT format('%I.%I', n.nspname, c.relname)
                     FROM pg_catalog.pg_class c
                     JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                     WHERE c.oid = pg_catalog.to_regclass($1)
                       AND n.nspname = 'lamina'
                       AND c.relkind = 'r'",
                    None,
                    &[raw_delta.as_str().into()],
                )?
                .next();
            Ok(row.and_then(|r| r.get::<String>(1).ok().flatten()))
        })?;
        if let Some(qualified_delta) = maybe_delta {
            Spi::run(&format!("DROP TABLE IF EXISTS {qualified_delta}"))?;
        }
    }

    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};

    #[test]
    fn delta_pg_types_and_ddl_generation() {
        let cols = vec![
            SourceColumn {
                name: "flag".to_owned(),
                type_oid: 16,
                arrow_type: "Boolean".to_owned(),
            },
            SourceColumn {
                name: "small".to_owned(),
                type_oid: 21,
                arrow_type: "Int16".to_owned(),
            },
            SourceColumn {
                name: "mid".to_owned(),
                type_oid: 23,
                arrow_type: "Int32".to_owned(),
            },
            SourceColumn {
                name: "big".to_owned(),
                type_oid: 20,
                arrow_type: "Int64".to_owned(),
            },
            SourceColumn {
                name: "flt".to_owned(),
                type_oid: 701,
                arrow_type: "Float64".to_owned(),
            },
            SourceColumn {
                name: "d".to_owned(),
                type_oid: 1082,
                arrow_type: "Date32".to_owned(),
            },
            SourceColumn {
                name: "ts".to_owned(),
                type_oid: 1114,
                arrow_type: "TimestampMicrosecond".to_owned(),
            },
            SourceColumn {
                name: "txt".to_owned(),
                type_oid: 25,
                arrow_type: "Utf8".to_owned(),
            },
            SourceColumn {
                name: "fixed".to_owned(),
                type_oid: 1042,
                arrow_type: "Utf8".to_owned(),
            },
            SourceColumn {
                name: "a\"b".to_owned(),
                type_oid: 1043,
                arrow_type: "Utf8".to_owned(),
            },
        ];
        let ddl = build_delta_table_ddl("lamina.\"_delta_7\"", &cols).unwrap();
        assert!(ddl.starts_with("CREATE TABLE IF NOT EXISTS lamina.\"_delta_7\" ("));
        assert!(!ddl.contains("NOT NULL"));
        assert!(!ddl.contains("UNLOGGED"));
        assert!(ddl.contains("\"d\" date CHECK (pg_catalog.isfinite(\"d\"))"));
        assert!(ddl.contains(
            "\"ts\" timestamp without time zone CHECK (pg_catalog.isfinite(\"ts\") AND \"ts\" <= timestamp '294247-01-10 04:00:54.775807')"
        ));
        assert_eq!(ddl.matches("CHECK (pg_catalog.isfinite(").count(), 2);
        assert!(ddl.contains("\"mid\" integer,"));
        assert!(ddl.contains("\"txt\" text,"));
        assert!(ddl.contains("\"fixed\" text"));
        assert!(ddl.contains("\"a\"\"b\" text"));
        assert!(ddl.contains("autovacuum_vacuum_threshold = 50"));

        let ins = build_delta_insert_sql("lamina.\"_delta_7\"", "\"new_rows\"", &cols).unwrap();
        assert!(ins.contains("\"fixed\"::text"));
        assert!(ins.contains("\"a\"\"b\"::text"));
        assert!(ins.contains("\"big\", \"flt\""));
        assert!(pg_type_for_delta(1700).is_err());
        assert!(build_delta_table_ddl("lamina.\"_delta_7\"", &[]).is_err());
    }

    #[test]
    fn projection_select_casts_text_and_includes_regex_and_sort() {
        let src_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("url", DataType::Utf8, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        ]);
        let target = TargetSchemas {
            cursor_schema: std::sync::Arc::new(src_schema.clone()),
            parquet_schema: src_schema.clone(),
            regex_columns: BTreeMap::from([(
                "domain".to_owned(),
                "pg_catalog.regexp_replace(\"url\"::pg_catalog.text, '^https?://([^/]+)/.*$', '\\1')"
                    .to_owned(),
            )]),
            length_indices: Vec::new(),
            sort_expressions: vec![
                "pg_catalog.regexp_replace(\"url\"::pg_catalog.text, '^https?://([^/]+)/.*$', '\\1')::text COLLATE \"C\" ASC NULLS LAST".to_owned(),
                "\"id\" ASC NULLS LAST".to_owned(),
            ],
        };

        let with_order = build_projection_select_sql(&src_schema, &target, "del", true);
        assert!(with_order.starts_with("SELECT \"id\", \"url\"::text, \"ts\", "));
        assert!(with_order.contains(" AS \"domain\" FROM del ORDER BY "));
        assert!(with_order.contains("COLLATE \"C\" ASC NULLS LAST"));

        let without_order =
            build_projection_select_sql(&src_schema, &target, "lamina.\"_delta_1\"", false);
        assert!(!without_order.contains("ORDER BY"));
        assert!(without_order.contains("FROM lamina.\"_delta_1\""));
    }

    #[test]
    fn threshold_tracker_amortizes_default_batch_and_stays_exact() {
        let mut tracker = DeltaThresholdTracker::default();
        let key = (1_u32, 42_i64);
        let threshold = 131_072_u64;

        let mut probes = 0usize;
        let mut flushed = false;
        for row in 1..=threshold {
            if tracker.record_and_should_probe(key, 1, threshold) {
                probes += 1;
                if row < threshold {
                    tracker.record_probe_below(key, row);
                } else {
                    tracker.invalidate(key);
                    flushed = true;
                }
            }
        }
        assert!(flushed);
        assert_eq!(
            probes, 5,
            "expected 5 probes across 131072 single-row inserts"
        );

        // Small threshold flushes on the exact target row.
        let small_key = (1_u32, 99_i64);
        let mut small_probes = Vec::new();
        for row in 1..=5_u64 {
            if tracker.record_and_should_probe(small_key, 1, 5) {
                small_probes.push(row);
                if row < 5 {
                    tracker.record_probe_below(small_key, row);
                } else {
                    tracker.invalidate(small_key);
                }
            }
        }
        assert_eq!(small_probes, vec![1, 2, 3, 4, 5]);

        // Lowering threshold mid-batch triggers an immediate probe when known_rows >= threshold.
        let lowered_key = (1_u32, 77_i64);
        assert!(tracker.record_and_should_probe(lowered_key, 1, 1000));
        tracker.record_probe_below(lowered_key, 50);
        assert!(tracker.record_and_should_probe(lowered_key, 1, 25));

        // Invalidation after flush/rollback forces re-probe on the next insert.
        tracker.invalidate(lowered_key);
        assert!(tracker.record_and_should_probe(lowered_key, 1, 1000));
    }

    #[test]
    fn projected_delta_plan_pushes_projection_derived_cols_and_limit() {
        use datafusion::arrow::array::{Array, Int64Array, StringArray};

        let src_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("url", DataType::Utf8, true),
        ]);
        let regex_expr =
            "pg_catalog.regexp_replace(\"url\"::pg_catalog.text, '^https?://([^/]+)/.*$', '\\1')"
                .to_owned();
        let cursor_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("url", DataType::Utf8, true),
            Field::new("domain", DataType::Utf8, true),
        ]));
        let parquet_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("url", DataType::Utf8, true),
            Field::new("domain", DataType::Utf8, true),
            Field::new("url_bytes", DataType::Int32, true),
        ]);
        let target = TargetSchemas {
            cursor_schema,
            parquet_schema,
            regex_columns: BTreeMap::from([("domain".to_owned(), regex_expr)]),
            length_indices: vec![1], // url_bytes measures cursor_schema[1] ("url")
            sort_expressions: Vec::new(),
        };

        // Empty projection (COUNT(*)) emits SELECT 1 and 0 columns while preserving row count.
        let empty_plan = build_projected_delta_plan(
            &src_schema,
            &target,
            "lamina.\"_delta_1\"",
            Some(&[]),
            None,
        )
        .unwrap();
        assert_eq!(empty_plan.select_sql, "SELECT 1 FROM lamina.\"_delta_1\"");
        assert_eq!(empty_plan.fetch_schema.fields().len(), 0);
        let empty_fetched = RecordBatch::try_new_with_options(
            empty_plan.fetch_schema.clone(),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(7)),
        )
        .unwrap();
        let empty_out = empty_plan.assemble_batch(&empty_fetched).unwrap();
        assert_eq!(empty_out.num_rows(), 7);
        assert_eq!(empty_out.num_columns(), 0);

        // Subset + reordered projection requesting only [url_bytes, id] with LIMIT 2.
        let len_id_plan = build_projected_delta_plan(
            &src_schema,
            &target,
            "lamina.\"_delta_1\"",
            Some(&[3, 0]),
            Some(2),
        )
        .unwrap();
        assert_eq!(
            len_id_plan.select_sql,
            "SELECT \"id\", \"url\"::text FROM lamina.\"_delta_1\" LIMIT 2"
        );
        assert!(!len_id_plan.select_sql.contains("domain"));
        let fetched = RecordBatch::try_new(
            len_id_plan.fetch_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![Some(10), Some(20)])),
                Arc::new(StringArray::from(vec![Some("東京"), None])),
            ],
        )
        .unwrap();
        let assembled = len_id_plan.assemble_batch(&fetched).unwrap();
        assert_eq!(assembled.schema().field(0).name(), "url_bytes");
        assert_eq!(assembled.schema().field(1).name(), "id");
        let lens = assembled
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int32Array>()
            .unwrap();
        assert_eq!(lens.value(0), 6);
        assert!(lens.is_null(1));

        // Projection requesting [url, url_bytes] fetches "url" once and derives "url_bytes".
        let paired_plan = build_projected_delta_plan(
            &src_schema,
            &target,
            "lamina.\"_delta_1\"",
            Some(&[1, 3]),
            None,
        )
        .unwrap();
        assert_eq!(
            paired_plan.select_sql,
            "SELECT \"url\"::text FROM lamina.\"_delta_1\""
        );
        assert_eq!(paired_plan.fetch_schema.fields().len(), 1);
        assert_eq!(paired_plan.output_schema.fields().len(), 2);

        // Full projection (None) fetches id, url, domain and derives url_bytes.
        let full_plan =
            build_projected_delta_plan(&src_schema, &target, "lamina.\"_delta_1\"", None, None)
                .unwrap();
        assert!(full_plan.select_sql.contains("AS \"domain\""));
        assert_eq!(full_plan.fetch_schema.fields().len(), 3);
        assert_eq!(full_plan.output_schema.fields().len(), 4);
    }
}
