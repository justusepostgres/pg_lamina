//! Sample the locked heap once for all frequency columns. The Parquet writers
//! count every row independently of this choice of candidate values.
use super::{identifier, Result};
use pgrx::prelude::*;

#[derive(Default)]
pub(super) struct Candidates {
    pub words: Vec<String>,
    pub integers: Vec<Vec<i64>>,
}

pub(super) fn candidates(source: &str, text: Option<&str>, names: &[String]) -> Result<Candidates> {
    if text.is_none() && names.is_empty() {
        return Ok(Candidates::default());
    }
    let pilot = Spi::get_one::<i64>(&format!(
        "SELECT count(*) FROM {source} TABLESAMPLE SYSTEM (0.1) REPEATABLE (37)"
    ))?
    .unwrap_or(0);
    let percent = (100.0 * 524_288.0 / (pilot.max(1) as f64 * 1000.0)).min(100.0);
    let sampling = format!("TABLESAMPLE BERNOULLI ({percent}) REPEATABLE (17) LIMIT 1048576");
    let mut result = read(source, text, names, &sampling)?;
    let missing_text = text.filter(|_| result.words.is_empty());
    let missing: Vec<_> = names
        .iter()
        .enumerate()
        .filter(|(i, _)| result.integers[*i].is_empty())
        .collect();
    if missing_text.is_some() || !missing.is_empty() {
        let columns = missing
            .iter()
            .map(|(_, name)| (*name).clone())
            .collect::<Vec<_>>();
        let fallback = read(source, missing_text, &columns, "LIMIT 16384")?;
        if missing_text.is_some() {
            result.words = fallback.words;
        }
        for ((index, _), values) in missing.into_iter().zip(fallback.integers) {
            result.integers[index] = values;
        }
    }
    Ok(result)
}

fn read(source: &str, text: Option<&str>, names: &[String], sampling: &str) -> Result<Candidates> {
    let mut fields = Vec::new();
    let mut arrays = Vec::new();
    if let Some(expression) = text {
        fields.push(format!("{expression}::text COLLATE \"C\" AS word"));
        arrays.push("ARRAY(SELECT word FROM sampled WHERE word IS NOT NULL AND octet_length(word)<=512 GROUP BY word ORDER BY count(*) DESC,word LIMIT 128)".to_owned());
    }
    for (index, name) in names.iter().enumerate() {
        let column = format!("c{index}");
        fields.push(format!("{} AS {column}", identifier(name)));
        arrays.push(format!("ARRAY(SELECT {column}::bigint FROM sampled WHERE {column} IS NOT NULL GROUP BY {column} ORDER BY count(*) DESC,{column} LIMIT 128)"));
    }
    // Multiple subqueries refer to the same materialized sample. PostgreSQL
    // can inline the CTE when only one frequency column is configured.
    let sql = format!(
        "WITH sampled AS (SELECT {} FROM {source} {sampling}) SELECT {}",
        fields.join(", "),
        arrays.join(", ")
    );
    Spi::connect(|client| {
        let result = client.select(&sql, None, &[])?;
        let row = result.first();
        let words = if text.is_some() {
            row.get::<Vec<String>>(1)?.ok_or("missing sampled words")?
        } else {
            Vec::new()
        };
        let mut integers = Vec::with_capacity(names.len());
        for index in 0..names.len() {
            integers.push(
                row.get::<Vec<i64>>(index + 1 + usize::from(text.is_some()))?
                    .ok_or("missing sampled integer keys")?,
            );
        }
        Ok(Candidates { words, integers })
    })
}
