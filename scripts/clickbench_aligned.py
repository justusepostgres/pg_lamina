"""Comparable dialect variants for the three ClickBench queries with different native semantics."""
import json
import math

from benchmark import literal


def validation_statements(number, timed, pg_check, ch_check, analytical_table, source_columns):
    """Use timed SQL for deterministic dialect variants and stable tie breaks elsewhere."""
    if number in (4, 28, 29):
        return timed['pg'], timed['ch'], timed['timescaledb']
    pg_check = pg_check.replace('phrase_hits', analytical_table)
    ch_check = ch_check.replace('phrase_hits', analytical_table)
    if number == 24:
        # A converted table can expose derived fields. Preserve the source row shape.
        columns = ','.join('"' + c.replace('"', '""') + '"' for c in source_columns)
        if not columns or not pg_check.startswith('SELECT * FROM '):
            raise ValueError('Q24 requires source columns and a wildcard projection')
        pg_check = pg_check.replace('SELECT * FROM ', 'SELECT ' + columns + ' FROM ', 1)
    ts_check = pg_check.replace('FROM ' + analytical_table, 'FROM timescale_hits')
    if number == 43:
        ts_check = ts_check.replace("ORDER BY DATE_TRUNC('minute', M)", "ORDER BY M")
    return pg_check, ch_check, ts_check


def statement(number, table, clickhouse=False):
    """Caller supplies its validated table identifier. Each result has explicit column names."""
    if number == 4:
        value = 'toFloat64(UserID)' if clickhouse else 'CAST(userid AS DOUBLE PRECISION)'
        return f'SELECT AVG({value}) AS l FROM {table}'
    if number == 28:
        key = 'CounterID' if clickhouse else 'counterid'
        column = 'URL' if clickhouse else 'url'
        extra = ''
    elif number == 29:
        column = 'Referer' if clickhouse else 'referer'
        # ClickHouse parses backslashes in SQL strings; PG standard strings retain them.
        replacement = r"'\\1'" if clickhouse else r"'\1'"
        key = f"regexp_replace({column}, '(?s)^https?://(?:www[.])?([^/]+)/.*$', {replacement})"
        extra = f', MIN({column}) AS min_ref'
    else:
        raise ValueError(f'unsupported query number {number}')
    length = 'length' if clickhouse else 'octet_length'
    return (f'SELECT {key} AS k, AVG({length}({column})) AS l, COUNT(*) AS c{extra} '
            f"FROM {table} WHERE {column} <> '' GROUP BY k HAVING COUNT(*) > 100000 "
            'ORDER BY l DESC, k ASC LIMIT 25')


def verify(pg, ch, analytical_sql, timescale_sql, native_sql, profile_function='analytics.profile_query'):
    native = ch.query(native_sql + ' SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSON')
    expected = native['data']
    analytical = json.loads(pg.query(f'SELECT {profile_function}(' + literal(analytical_sql) + ')'))['rows']
    outputs = {'pg_analytics': analytical}
    if timescale_sql is not None:
        outputs['timescaledb'] = [json.loads(line) for line in pg.query(
            f'SELECT row_to_json(t) FROM ({timescale_sql}) AS t').splitlines()]
    if not expected:
        raise ValueError('empty reference gives no evidence for the adapted comparison')
    for name, rows in outputs.items():
        if len(rows) != len(expected):
            raise ValueError(f'{name} returned {len(rows)} rows, expected {len(expected)}')
        for index, (actual, reference) in enumerate(zip(rows, expected)):
            if actual.keys() != reference.keys():
                raise ValueError(f'{name} row {index} has different result columns')
            for key, value in reference.items():
                if key == 'l':
                    matches = math.isclose(actual[key], value, rel_tol=1e-9, abs_tol=1e-9)
                else:
                    matches = actual[key] == value
                if not matches:
                    raise ValueError(f'{name} row {index}, column {key}: {actual[key]!r} differs from ClickHouse {value!r}')
    return dict(rows=expected, checked_engines=[*outputs, 'clickhouse'],
                average_relative_tolerance=1e-9, average_absolute_tolerance=1e-9)
