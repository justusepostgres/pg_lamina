#!/usr/bin/env python3
"""Resolve nondeterministic output and dialect differences separately from timing."""
import importlib.util
import argparse
import hashlib
import json
import re
from pathlib import Path

spec = importlib.util.spec_from_file_location('compare', Path(__file__).with_name('clickbench-compare.py'))
compare = importlib.util.module_from_spec(spec)
spec.loader.exec_module(compare)


def deterministic(sql, width):
    sql = sql.rstrip(';')
    limit = re.search(r'\bLIMIT\b', sql, re.I)
    head, tail = (sql[:limit.start()], sql[limit.start():]) if limit else (sql, '')
    if 'ORDER BY' in head.upper():
        head += ', '+','.join(str(i+1) for i in range(width))+' '
    elif limit:
        head += ' ORDER BY '+','.join(str(i+1) for i in range(width))+' '
    return head+tail


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--timescale', action='store_true')
    parser.add_argument('--table', default='hits')
    args = parser.parse_args()
    if not re.fullmatch(r'[a-z_][a-z0-9_]*', args.table):
        parser.error('invalid analytical table name')
    if args.timescale and args.table != 'hits':
        parser.error('--table applies only to the extension')
    ch = compare.ClickHouse()
    baseline = json.loads((compare.OUT/'comparison-partition-0.json').read_text())
    output = dict(scope=baseline['scope'], policy='Deterministic tie-breaks before LIMIT, compare row multisets; timestamp separators normalized by ClickHouse output type; floats use 1e-9 tolerance', results=[])
    output['engine'] = 'timescaledb' if args.timescale else 'pg_analytics'
    tracked_sources = list((compare.ROOT/'src').glob('*.rs')) + [
        compare.ROOT/'vendor/datafusion-physical-plan'/relative for relative in (
            'src/topk/mod.rs', 'src/repartition/mod.rs',
            'src/aggregates/group_values/multi_group_by/bytes_view.rs')]
    output['source_sha256'] = {str(path.relative_to(compare.ROOT)):hashlib.sha256(path.read_bytes()).hexdigest()
                               for path in tracked_sources}
    ts_queries = (compare.OUT/'upstream/postgresql/queries.sql').read_text().splitlines()
    for item in baseline['results']:
        result = dict(number=item['number'], original_status=item['status'])
        try:
            cq = item['clickhouse_sql'].rstrip(';').replace('FROM hits','FROM clickbench.hits')
            pq = item['pg_sql'].rstrip(';').replace('FROM hits', 'FROM '+args.table)
            if args.timescale:
                pq = ts_queries[item['number']-1].rstrip(';').replace('FROM hits', 'FROM timescale_hits')
                if item['number'] in (28,29):
                    pq = pq.replace('length(', 'octet_length(')
                    result['length_adjustment'] = 'PG character length changed to byte length for CH equivalence; validation only'
            meta = ch.query(cq+' FORMAT JSONCompact')['meta']
            width = len(meta)
            pq, cq = deterministic(pq,width), deterministic(cq,width)
            if item['number'] == 4:
                cq = cq.replace('AVG(UserID)', 'AVG(toFloat64(UserID))')
                result['adjustment'] = 'CH integer AVG disagrees with Decimal128 sum/count; float AVG used only for this validation'
                result['numeric_witness'] = ch.query('SELECT avg(UserID),avg(toFloat64(UserID)),sum(toDecimal128(UserID,0))/count() FROM clickbench.hits FORMAT JSONCompact')['data']
            if item['number'] == 29:
                pq = pq.replace("'^https", "'(?s)^https")
                result['adjustment'] = 'Explicit regex dotall matches CH handling of embedded newlines; 16 input Referer values contain newline'
            expected = ch.query(cq+' FORMAT JSONCompact')['data']
            aq = 'SELECT * FROM ('+pq+') AS result('+','.join('c'+str(i) for i in range(width))+')'
            statement = ('SELECT row_to_json(result) FROM ('+aq+') result' if args.timescale
                         else 'SELECT * FROM analytics.query('+compare.literal(aq)+')')
            rows = [json.loads(line) for line in compare.pg(statement).splitlines()]
            actual = [[row.get('c'+str(i)) for i in range(width)] for row in rows]
            for row in expected:
                for i, column in enumerate(meta):
                    if 'DateTime' in column['type'] and isinstance(row[i],str):
                        row[i] = row[i].replace(' ', 'T', 1)
            # JSON may print a large Float64 without a decimal point. Use SQL
            # output types, not Python's JSON integer inference, for tolerance.
            for row in actual + expected:
                for i, column in enumerate(meta):
                    if 'Float' in column['type'] and row[i] is not None:
                        row[i] = float(row[i])
            remaining = list(expected)
            for row in actual:
                for i, candidate in enumerate(remaining):
                    if compare.equal(row,candidate):
                        remaining.pop(i)
                        break
                else:
                    break
            else:
                if not remaining:
                    result['status'] = 'match_after_validation_adaptations'
            result.setdefault('status','mismatch')
            result.update(pg_sql=pq, clickhouse_sql=cq, actual=actual, expected=expected)
        except Exception as error:
            result.update(status='error',error=str(error))
        output['results'].append(result)
        print(result['number'],result['status'],result.get('error','')[:100],flush=True)
        filename = 'timescale-validation-partition-0.json' if args.timescale else 'validation-partition-0.json'
        if args.table != 'hits':
            filename = 'validation-partition-0-'+args.table+'.json'
        (compare.OUT/filename).write_text(json.dumps(output,indent=2)+'\n')
    ch.connection.close()


if __name__ == '__main__':
    main()
