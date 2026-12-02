//! Build text projections evaluated by PostgreSQL while reading the locked heap.
use super::*;
use std::collections::BTreeMap;

pub(super) fn projections(source: &Schema) -> Result<BTreeMap<String, String>> {
    let setting = crate::REGEXP_REPLACE_COLUMNS.get();
    let json = setting
        .as_ref()
        .map(|s| s.to_str())
        .transpose()?
        .unwrap_or("{}");
    let configured: BTreeMap<String, [String; 3]> = serde_json::from_str(json)?;
    let mut expressions = BTreeMap::new();
    for (output, [input, pattern, replacement]) in configured {
        if output.is_empty()
            || output.len() > 63
            || output.contains('\0')
            || source.index_of(&output).is_ok()
        {
            return Err("regexp_replace_columns requires a new output name of 1–63 bytes".into());
        }
        if source.field_with_name(&input)?.data_type() != &DataType::Utf8 {
            return Err("regexp_replace_columns requires a text input column".into());
        }
        if pattern.contains('\0') || replacement.contains('\0') {
            return Err("PostgreSQL text cannot contain NUL".into());
        }
        // Validate even for empty heaps. Ask PostgreSQL to quote both literal
        // operands so the projection also works with nonstandard string settings.
        let args = [pattern.as_str().into(), replacement.as_str().into()];
        let literals = Spi::get_one_with_args::<String>(
            "SELECT pg_catalog.quote_literal($1::text) || ', ' || pg_catalog.quote_literal($2::text) WHERE pg_catalog.regexp_replace(''::text,$1,$2) IS NOT NULL",
            &args,
        )?.ok_or("invalid regexp_replace projection")?;
        expressions.insert(
            output,
            format!(
                "pg_catalog.regexp_replace({}::pg_catalog.text, {literals})",
                identifier(&input)
            ),
        );
    }
    Ok(expressions)
}
