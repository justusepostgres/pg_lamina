//! Read a cursor batch into Arrow. Walking the heap tuple once is important on
//! wide tables containing variable-length fields.
use super::*;

pub(crate) fn next(
    cursor: &mut pgrx::spi::SpiCursor<'_>,
    schema: &Arc<Schema>,
) -> Result<Option<RecordBatch>> {
    next_n(cursor, schema, BATCH_ROWS)
}

pub(crate) fn next_n(
    cursor: &mut pgrx::spi::SpiCursor<'_>,
    schema: &Arc<Schema>,
    max_rows: i64,
) -> Result<Option<RecordBatch>> {
    // pgrx 0.16 borrows SPI_tuptable in SpiTupleTable. Release that borrow
    // before reading PostgreSQL's current tuple table; SPI owns the storage
    // until the connection ends. No further SPI command runs in this function.
    let count = cursor.fetch(max_rows.max(1))?.len();
    if count == 0 {
        return Ok(None);
    }
    if schema.fields().is_empty() {
        let options =
            datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(count));
        return Ok(Some(RecordBatch::try_new_with_options(
            schema.clone(),
            Vec::new(),
            &options,
        )?));
    }
    // SAFETY: the successful nonempty cursor fetch populated SPI_tuptable on
    // this backend thread. All datum reads finish before returning to SPI.
    let table = unsafe { pg_sys::SPI_tuptable.as_ref() }.ok_or("missing SPI fetch result")?;
    let descriptor = table.tupdesc;
    if descriptor.is_null() || table.vals.is_null() || table.numvals != count as u64 {
        return Err("invalid SPI fetch result".into());
    }
    let width = schema.fields().len();
    if unsafe { (*descriptor).natts } as usize != width {
        return Err("cursor width changed".into());
    }
    for (i, field) in schema.fields().iter().enumerate() {
        // SAFETY: i is in the validated tuple descriptor. The query casts all
        // text-like columns to PostgreSQL text before they reach this boundary.
        let oid = unsafe { pg_sys::SPI_gettypeid(descriptor, (i + 1) as i32) }.to_u32();
        if &field_type(oid)? != field.data_type() {
            return Err("cursor type changed".into());
        }
    }
    // A small tile keeps deformed datums hot while each typed Arrow builder
    // consumes a column. PostgreSQL still walks each input tuple only once.
    const TILE_ROWS: usize = 32;
    let slots = width * TILE_ROWS.min(count);
    let mut datums = vec![pg_sys::Datum::from(0usize); slots];
    let mut nulls = vec![false; slots];
    // SAFETY: the fetch returned exactly count live pointers in table.vals.
    let tuples = unsafe { std::slice::from_raw_parts(table.vals, count) };
    let mut builders = schema
        .fields()
        .iter()
        .map(|f| builder(f.data_type()))
        .collect::<Vec<_>>();
    for tile in tuples.chunks(TILE_ROWS) {
        for (row, &tuple) in tile.iter().enumerate() {
            let start = row * width;
            // SAFETY: PostgreSQL supplied the tuple and descriptor. The buffers
            // have width initialized slots for this row.
            unsafe {
                pg_sys::heap_deform_tuple(
                    tuple,
                    descriptor,
                    datums[start..].as_mut_ptr(),
                    nulls[start..].as_mut_ptr(),
                );
            }
        }

        for (col, field) in schema.fields().iter().enumerate() {
            let builder = builders[col].as_any_mut();
            let slots = (0..tile.len()).map(|row| row * width + col);
            // The checked descriptor and fetched tuples remain live throughout the tile.
            macro_rules! read {
                ($ty:ty, $slot:expr) => {
                    unsafe { <$ty as pgrx::FromDatum>::from_datum(datums[$slot], nulls[$slot]) }
                };
            }
            macro_rules! append_values {
                ($builder:ty, $value:ty) => {{
                    let output = builder.downcast_mut::<$builder>().unwrap();
                    for i in slots {
                        output.append_option(read!($value, i));
                    }
                }};
            }
            match field.data_type() {
                DataType::Int16 => append_values!(Int16Builder, i16),
                DataType::Int32 => append_values!(Int32Builder, i32),
                DataType::Int64 => append_values!(Int64Builder, i64),
                DataType::Float64 => append_values!(Float64Builder, f64),
                DataType::Boolean => append_values!(BooleanBuilder, bool),
                DataType::Date32 => {
                    let output = builder.downcast_mut::<Date32Builder>().unwrap();
                    for i in slots {
                        if let Some(date) = read!(pgrx::datum::Date, i) {
                            if !date.is_finite() {
                                return Err("infinite dates are unsupported".into());
                            }
                            output.append_value(
                                date.to_pg_epoch_days()
                                    .checked_add(10_957)
                                    .ok_or("date exceeds Arrow range")?,
                            );
                        } else {
                            output.append_null();
                        }
                    }
                }
                DataType::Timestamp(TimeUnit::Microsecond, None) => {
                    let output = builder
                        .downcast_mut::<TimestampMicrosecondBuilder>()
                        .unwrap();
                    for i in slots {
                        if let Some(timestamp) = read!(pgrx::datum::Timestamp, i) {
                            let raw = timestamp.into_inner();
                            if raw == i64::MIN || raw == i64::MAX {
                                return Err("infinite timestamps are unsupported".into());
                            }
                            output.append_value(
                                raw.checked_add(946_684_800_000_000)
                                    .ok_or("timestamp exceeds Arrow range")?,
                            );
                        } else {
                            output.append_null();
                        }
                    }
                }
                DataType::Utf8 => {
                    let output = builder.downcast_mut::<StringBuilder>().unwrap();
                    for i in slots {
                        if nulls[i] {
                            output.append_null();
                            continue;
                        }
                        let ptr = datums[i].cast_mut_ptr::<pg_sys::varlena>();
                        // Arrow copies inline text immediately. For external or compressed
                        // text the owned conversion releases the detoasted allocation.
                        if unsafe {
                            pg_sys::VARATT_IS_EXTERNAL!(ptr) || pg_sys::VARATT_IS_COMPRESSED!(ptr)
                        } {
                            output.append_option(read!(String, i));
                        } else {
                            output.append_option(read!(&str, i));
                        }
                    }
                }
                _ => unreachable!(),
            }
        }
    }
    let arrays: Vec<ArrayRef> = builders.iter_mut().map(|b| b.finish()).collect();
    Ok(Some(RecordBatch::try_new(schema.clone(), arrays)?))
}
