//! Heap-table preservation, staging-table attachment, statement-trigger delta
//! buffering, MVCC-safe flushing, and delta batch fetching for hybrid queries.
use datafusion::arrow::{datatypes::Schema, record_batch::RecordBatch};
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

    // Canonical lock order: lamina.tables row FOR UPDATE first, then source table.
    let table = append::lock_table_row(destination)?;
    let inspected = schema::lock_and_inspect_source(source)?;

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
    let table = append::lock_table_row(destination)?;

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

    let persist_meta = schema::has_v030_segment_meta_columns()?;
    let (_, schema_hash) = crate::segment_meta::encode_parquet_schema(&schema)?;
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
            convert::store_segment_for_schema(
                table.id,
                ordinal,
                bytes,
                &schema,
                schema_hash,
                persist_meta,
            )
        })?;
    }

    if pipeline.total() > 0 {
        let written = pipeline.finish(&mut |ordinal, bytes| {
            convert::store_segment_for_schema(
                table.id,
                ordinal,
                bytes,
                &schema,
                schema_hash,
                persist_meta,
            )
        })?;
        Spi::run_with_args(
            "UPDATE lamina.tables SET row_count = row_count + $1 WHERE id = $2",
            &[written.into(), table.id.into()],
        )?;
        Ok(written)
    } else {
        Ok(0)
    }
}

pub(crate) fn fetch_delta_batches(
    client: &pgrx::spi::SpiClient<'_>,
    table_id: i64,
    qualified_delta: &str,
) -> Result<Vec<RecordBatch>> {
    let meta_row = client
        .select(
            "SELECT pg_catalog.to_json(sort_keys)::text, source_schema::text, config::text
             FROM lamina.tables WHERE id = $1",
            None,
            &[table_id.into()],
        )?
        .next()
        .ok_or_else(|| format!("lamina table id {table_id} disappeared during query"))?;

    let sort_keys = meta_row
        .get::<String>(1)?
        .map(|raw| {
            let keys: Vec<Option<String>> = serde_json::from_str(&raw)?;
            keys.into_iter()
                .map(|k| k.ok_or_else(|| "sort_keys cannot contain NULL".into()))
                .collect::<Result<Vec<_>>>()
        })
        .transpose()?
        .unwrap_or_default();
    let schema_raw = meta_row
        .get::<String>(2)?
        .ok_or("delta table query requires 0.3.0 source_schema metadata")?;
    let config_raw = meta_row
        .get::<String>(3)?
        .ok_or("delta table query requires 0.3.0 config metadata")?;

    let source_columns =
        schema::source_schema_from_json(&serde_json::from_str::<Value>(&schema_raw)?)?;
    let source_arrow_schema = schema::source_arrow_schema(&source_columns)?;
    let config = TableConfig::from_json(&serde_json::from_str::<Value>(&config_raw)?)?;
    let target = schema::build_target_schemas(&source_arrow_schema, &config, &sort_keys)?;
    let parquet_schema = std::sync::Arc::new(target.parquet_schema.clone());
    let fetch_schema = if target.length_indices.is_empty() {
        parquet_schema.clone()
    } else {
        target.cursor_schema.clone()
    };

    let select_sql =
        build_projection_select_sql(&source_arrow_schema, &target, qualified_delta, false);
    let cursor_name = client.try_open_cursor(&select_sql, &[])?.detach_into_name();

    let mut batches = Vec::new();
    loop {
        pgrx::check_for_interrupts();
        let batch = Spi::connect(|batch_client| -> Result<Option<RecordBatch>> {
            let mut cursor = batch_client.find_cursor(&cursor_name)?;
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
            crate::byte_lengths::append(&batch, parquet_schema.clone(), &target.length_indices)?
        };
        batches.push(batch);
    }
    Ok(batches)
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

    let threshold_i64 = i64::from(threshold);
    let over_threshold = inserted >= threshold as usize
        || Spi::get_one_with_args::<bool>(
            &format!(
                "SELECT (SELECT count(*) FROM (SELECT 1 FROM {qualified_delta} LIMIT $1) _t) >= $1"
            ),
            &[threshold_i64.into()],
        )?
        .unwrap_or(false);

    if over_threshold {
        let locked = append::lock_table_row_by_id(table_id)?;
        // Re-check under FOR UPDATE in case a concurrent flush already drained prior rows.
        let still_over = Spi::get_one_with_args::<bool>(
            &format!(
                "SELECT (SELECT count(*) FROM (SELECT 1 FROM {qualified_delta} LIMIT $1) _t) >= $1"
            ),
            &[threshold_i64.into()],
        )?
        .unwrap_or(false);
        if still_over {
            flush_locked(&locked)?;
        }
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
    if old_row.get_by_name::<i32>("format_version")? == Some(2) {
        if let Ok(dir) = crate::native_store::table_dir(table_id) {
            crate::native_store::schedule_remove_on_commit(dir);
        }
    }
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
}
