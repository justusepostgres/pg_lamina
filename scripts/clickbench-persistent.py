#!/usr/bin/env python3
"""Interleaved ClickBench timings for selected engines with persistent connections."""
import argparse
import hashlib
import importlib.util
import json
import platform
import statistics
import subprocess
from pathlib import Path
from benchmark import ROOT, PG_BIN, literal
from benchmark_host import snapshot, normal_driver_scheduling, process_scheduling


def module(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(filename))
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def execution_schedule(engines, repeats, query_number, policy):
    """Keep warmups adjacent to samples in block mode; rotate blocks by query."""
    if policy == 'engine-blocks':
        offset = (query_number - 1) % len(engines)
        order = engines[offset:] + engines[:offset]
        return [(engine, phase, i) for engine in order
                for phase, count in [('warmup', 2), ('sample', repeats)]
                for i in range(count)]
    if policy != 'rotated-samples':
        raise ValueError('unknown execution schedule')
    warmups = [(engine, 'warmup', i) for engine in engines for i in range(2)]
    return warmups + [(engine, 'sample', i) for i in range(repeats)
                      for engine in engines[i % len(engines):] + engines[:i % len(engines)]]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--label', required=True)
    parser.add_argument('--binary-build-manifest', type=Path, help='Build provenance for the installed library; checkout hashes alone are not build provenance')
    parser.add_argument('--candidate-library', type=Path,
                        help='Benchmark this local library using session-private PostgreSQL functions on the existing converted data')
    parser.add_argument('--repeats', type=int, default=6)
    parser.add_argument('--schedule', choices=['rotated-samples', 'engine-blocks'],
                        default='rotated-samples',
                        help='Engine blocks keep two warmups and all samples together; block order rotates by query')
    parser.add_argument('--sample-host-observations', action='store_true',
                        help='Capture host counters outside each warmup/sample timing; adds diagnostic overhead between executions')
    parser.add_argument('--queries', type=int, nargs='+', help='Explicit query subset; report is labelled as screening, not a complete ClickBench suite')
    parser.add_argument('--analytics-table', default='hits')
    parser.add_argument('--align-semantics', action='store_true', help='Use matched numeric, string and tie-order semantics for Q4/Q28/Q29 and verify their results across the selected engines after timing')
    parser.add_argument('--full', action='store_true', help='Use separately loaded full-input databases')
    parser.add_argument('--query-memory-mb', type=int, default=256)
    parser.add_argument('--analytics-memory-mb', type=int, help='Override Lamina execution memory when reserving part of the budget for its selection cache')
    parser.add_argument('--statistics-cache-mb', type=int)
    parser.add_argument('--pg-work-mem-mb', type=int, help='Per-operation PostgreSQL budget; full mode defaults to 256 MiB')
    parser.add_argument('--timeout-seconds', type=int, default=60)
    parser.add_argument('--engines', nargs='+', choices=['pg_analytics','timescaledb','clickhouse'],
                        default=['pg_analytics','timescaledb','clickhouse'],
                        help='Engines to measure; query coverage is controlled separately by --queries')
    args = parser.parse_args()
    if args.queries is not None and (len(set(args.queries)) != len(args.queries) or any(n < 1 or n > 43 for n in args.queries)):
        parser.error('queries must be distinct ClickBench numbers 1 through 43')
    requested_queries = sorted(args.queries) if args.queries is not None else list(range(1, 44))
    if len(set(args.engines)) != len(args.engines) or 'pg_analytics' not in args.engines:
        parser.error('choose distinct engines including pg_analytics')
    if args.align_semantics and 'clickhouse' not in args.engines:
        parser.error('--align-semantics requires clickhouse as the reference')
    if not 1 <= args.query_memory_mb <= 65536 or args.timeout_seconds < 1:
        parser.error('memory must be 1–65536 MiB and timeout must be positive')
    analytics_memory_mb = args.query_memory_mb if args.analytics_memory_mb is None else args.analytics_memory_mb
    if not 1 <= analytics_memory_mb <= 65536:
        parser.error('analytics memory must be 1–65536 MiB')
    if args.statistics_cache_mb is not None and not 1 <= args.statistics_cache_mb <= 1024:
        parser.error('statistics cache must be 1–1024 MiB')
    if not args.analytics_table or not all(c.islower() or c.isdigit() or c == '_' for c in args.analytics_table) or not (args.analytics_table[0].islower() or args.analytics_table[0] == '_'):
        parser.error('invalid analytical table name')
    if not args.label or not all(c.isalnum() or c in '-_' for c in args.label):
        parser.error('invalid label')
    if args.repeats < 3:
        parser.error('at least three repetitions are required')
    if args.pg_work_mem_mb is not None and not 1 <= args.pg_work_mem_mb <= 65536:
        parser.error('PostgreSQL work_mem must be 1–65536 MiB')
    work_mem_mb = args.pg_work_mem_mb if args.pg_work_mem_mb is not None else (256 if args.full else None)
    normal_driver_scheduling()
    persistent = module('persistent', 'persistent-compare.py')
    compare = module('compare', 'clickbench-compare.py')
    database = 'pg_analytics_clickbench_full' if args.full else 'pg_analytics_clickbench'
    ch_database = 'clickbench_full' if args.full else 'clickbench'
    out = ROOT/'benchmarks/clickbench'
    output = out/'full'/f'persistent-{args.label}.json' if args.full else out/f'persistent-partition-0-{args.label}.json'
    if output.exists():
        parser.error('output already exists; use a new label')
    load = json.loads((out/'full/load.json').read_text()) if args.full else None
    if load is not None and (load['status'] != 'converted' or load['rows'] != 99997497):
        parser.error('full-input conversion must be complete with the expected row count')
    expected_rows = load['rows'] if load else 1000000
    candidate = args.candidate_library.resolve(strict=True) if args.candidate_library else None
    functions = 'pg_temp' if candidate else 'analytics'
    pg = persistent.Postgres(database)
    ch = compare.ClickHouse(args.query_memory_mb, args.timeout_seconds, external_spill=args.full)
    def configure_pg():
        pg.query(f"SET statement_timeout='{args.timeout_seconds}s'")
        if work_mem_mb is not None:
            pg.query(f"SET work_mem='{work_mem_mb}MB'")
        if candidate:
            pg.query(f"LOAD {literal(str(candidate))}")
            for name, returns in [('query', 'SETOF jsonb'), ('profile_query', 'jsonb')]:
                pg.query(f"CREATE FUNCTION pg_temp.{name}(text) RETURNS {returns} "
                         f"AS {literal(str(candidate))}, '{name}_wrapper' LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE")
        pg.query(f"SELECT {functions}.profile_query('SELECT 1')")
        pg.query(f"SET analytics.memory_limit_mb={analytics_memory_mb}")
        if args.statistics_cache_mb is not None:
            pg.query(f"SET analytics.statistics_cache_mb={args.statistics_cache_mb}")
            assert pg.query('SHOW analytics.statistics_cache_mb') == str(args.statistics_cache_mb)
    input_queries = json.loads((out/'compatibility-partition-0.json').read_text())['queries']
    ts_queries = (out/'upstream/postgresql/queries.sql').read_text().splitlines()
    ch_queries = (out/'upstream/clickhouse/queries.sql').read_text().splitlines()
    report = dict(scope='Official full ClickBench input, 99,997,497 rows' if args.full else 'Official partition zero, 1M rows; not full ClickBench',
                  dataset_load=load, database=database, expected_rows=expected_rows,
                  query_memory_mb=args.query_memory_mb, analytics_memory_mb=analytics_memory_mb, timeout_seconds=args.timeout_seconds, pg_work_mem_mb=work_mem_mb,
                  memory_policy="DataFusion/ClickHouse query budgets differ from PostgreSQL per-operation work_mem and hash_mem_multiplier; not an equal RSS cap",
                  timing=('Persistent connections; two warmups per engine; '
                          + ('warmups and samples contiguous per engine, block order rotates by query; '
                             if args.schedule == 'engine-blocks' else 'then rotated sample order across engines; ')
                          + 'PG planning+execution; CH elapsed when selected'),
                  schedule=args.schedule,
                  cache_scope=('Engine blocks prevent benchmark-driven cross-engine eviction between warmups and samples; '
                               'OS caches are not reset and resident state of other engines remains. Warm residency is not guaranteed.'
                               if args.schedule == 'engine-blocks' else
                               'Other engines execute between samples and can evict shared OS file-cache pages.'),
                  measured_engines=args.engines,
                  requested_queries=requested_queries,
                  query_coverage='complete_suite' if len(requested_queries)==43 else 'selected_queries_only',
                  comparison_coverage={3: 'all_three_engines', 2: 'two_engine_comparison', 1: 'single_engine_timing'}[len(args.engines)],
                  validation='Timing run only; independent correctness validation must use the same dataset and engine build. Q4, Q28, Q29 excluded from comparison summary for semantic differences.',
                  repeats=args.repeats, analytics_table=args.analytics_table,
                  host_observation_note='Snapshots outside query timing; ps CPU percentages are OS estimates, not isolation proof. Non-engine RSS includes shared memory.',
                  sample_host_observations=args.sample_host_observations,
                  sample_host_observation_scope='Visible cgroup and process snapshots around each execution; background work may contribute; not an isolated per-query resource measurement',
                  host_start=snapshot(),
                  source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'src').glob('*.rs'))},
                  harness_sha256={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in [Path(__file__), Path(__file__).with_name('benchmark_host.py')]},
                  vendor_patches=json.loads((ROOT/'vendor/patch-manifest.json').read_text()), results=[])
    if args.align_semantics:
        import clickbench_aligned
        report['validation'] = ('Q4, Q28 and Q29 use adapted SQL with row verification on the measured engines after timing. '
                                'Other queries use the standard timing workload and separate result validation.')
        report['harness_sha256']['clickbench_aligned.py'] = hashlib.sha256(Path(clickbench_aligned.__file__).read_bytes()).hexdigest()
    try:
        configure_pg()
        assert len(input_queries) == len(ts_queries) == len(ch_queries) == 43
        if 'timescaledb' in args.engines:
            assert int(pg.query('SELECT count(*) FROM timescale_hits')) == expected_rows
        if 'clickhouse' in args.engines:
            assert ch.query(f'SELECT count(*) FROM {ch_database}.hits FORMAT JSONCompact')['data'] == [[expected_rows]]
        actual_rows = json.loads(pg.query(f'SELECT * FROM {functions}.query('+literal('SELECT count(*) AS n FROM '+args.analytics_table)+')'))
        assert int(actual_rows['n']) == expected_rows
        report['engine_scheduling'] = dict(postgres_backend=process_scheduling(pg.query('SELECT pg_backend_pid()')))
        if 'clickhouse' in args.engines:
            report['engine_scheduling']['clickhouse'] = process_scheduling(int((ROOT/'.local/clickhouse-server.pid').read_text()))
        if platform.system() == 'Darwin' and any(p['priority'] <= 4 for p in report['engine_scheduling'].values()):
            raise RuntimeError('Benchmark server still has background priority; normalize local server scheduling after timing')
        report['versions'] = dict(postgres=pg.query('SELECT version()'),
                                  pg_analytics=pg.query("SELECT extversion FROM pg_extension WHERE extname='pg_analytics'"),
                                  timescaledb=pg.query("SELECT extversion FROM pg_extension WHERE extname='timescaledb'") if 'timescaledb' in args.engines else None,
                                  clickhouse=ch.query('SELECT version() FORMAT JSONCompact')['data'][0][0] if 'clickhouse' in args.engines else None)
        library_directory = Path(subprocess.check_output([str(PG_BIN/'pg_config'), '--pkglibdir'], text=True).strip())
        installed_library = library_directory/('pg_analytics.dylib' if platform.system() == 'Darwin' else 'pg_analytics.so')
        measured_library = candidate or installed_library
        report['extension_library_scope'] = 'session-private benchmark functions' if candidate else 'installed extension'
        report['extension_binary_sha256'] = hashlib.sha256(measured_library.read_bytes()).hexdigest()
        if candidate:
            report['session_candidate_library'] = str(candidate)
        report['source_hash_scope'] = 'On-disk checkout at benchmark start; not proof that these files built the installed binary'
        if args.binary_build_manifest is not None:
            build = json.loads(args.binary_build_manifest.read_text())
            assert build['binary_sha256'] == report['extension_binary_sha256'], 'build manifest does not match installed binary'
            report['binary_build_manifest'] = build
            report['binary_build_manifest_sha256'] = hashlib.sha256(args.binary_build_manifest.read_bytes()).hexdigest()
        report['cargo_lock_sha256'] = hashlib.sha256((ROOT/'Cargo.lock').read_bytes()).hexdigest()
        report['pg_settings'] = json.loads(pg.query("SELECT json_object_agg(name,setting) FROM pg_settings WHERE name LIKE 'analytics.%' OR name IN ('work_mem','hash_mem_multiplier','max_parallel_workers_per_gather','max_parallel_workers','jit','shared_buffers')"))
        if 'timescaledb' in args.engines:
            report['timescale_settings'] = json.loads(pg.query(
                "SELECT coalesce(json_object_agg(name,setting), '{}'::json) FROM pg_settings "
                "WHERE name IN ('timescaledb.enable_vectorized_aggregation',"
                "'timescaledb.enable_chunkwise_aggregation','timescaledb.enable_columnarscan',"
                "'timescaledb.enable_decompression_sorted_merge')"))
        if 'clickhouse' in args.engines:
            report['ch_settings'] = ch.query("SELECT name,value FROM system.settings WHERE name IN ('max_threads','max_threads_min_free_memory_per_thread','max_memory_usage','use_query_cache','use_query_condition_cache','use_uncompressed_cache','max_bytes_before_external_group_by','max_bytes_before_external_sort','max_bytes_ratio_before_external_group_by') FORMAT JSONCompact")['data']
            report['ch_server_settings'] = ch.query("SELECT name,value FROM system.server_settings WHERE name IN ('max_server_memory_usage','memory_worker_use_cgroup','memory_worker_correct_memory_tracker','mark_cache_size','uncompressed_cache_size') FORMAT JSONCompact")['data']
        for entry, ts, cq in zip(input_queries, ts_queries, ch_queries):
            if entry['number'] not in requested_queries:
                continue
            aq = entry['executed_sql'].replace('FROM hits', 'FROM '+args.analytics_table)
            ts = ts.rstrip(';').replace('FROM hits', 'FROM timescale_hits')
            cq = cq.rstrip(';').replace('FROM hits', 'FROM '+ch_database+'.hits')
            item = dict(number=entry['number'], pg_sql=aq, timescale_sql=ts,
                        clickhouse_sql=cq, comparable=entry['number'] not in (4,28,29))
            try:
                verify_adapted = args.align_semantics and entry['number'] in (4, 28, 29)
                if verify_adapted:
                    aq = clickbench_aligned.statement(entry['number'], args.analytics_table)
                    ts = clickbench_aligned.statement(entry['number'], 'timescale_hits')
                    cq = clickbench_aligned.statement(entry['number'], ch_database+'.hits', clickhouse=True)
                    item.update(pg_sql=aq, timescale_sql=ts, clickhouse_sql=cq)
                def run(engine):
                    if engine == 'clickhouse':
                        return ch.query(cq+' FORMAT JSONCompact')['statistics']['elapsed']*1000
                    statement = ts if engine == 'timescaledb' else f'SELECT * FROM {functions}.query('+literal(aq)+')'
                    plan = json.loads(pg.query('EXPLAIN (ANALYZE, FORMAT JSON) '+statement))[0]
                    return plan['Planning Time']+plan['Execution Time']
                engines = args.engines
                samples = {engine:[] for engine in engines}
                item['execution_trace'] = []
                profile = None
                for engine, phase, i in execution_schedule(engines, args.repeats, entry['number'], args.schedule):
                    count = 2 if phase == 'warmup' else args.repeats
                    print(f'progress query={entry["number"]} engine={engine} {phase}={i+1}/{count} started', flush=True)
                    trace = dict(engine=engine, phase=phase, index=i)
                    item['execution_trace'].append(trace)
                    if args.sample_host_observations:
                        trace['host_before'] = snapshot()
                    try:
                        elapsed_ms = run(engine)
                        trace.update(status='executed', elapsed_ms=elapsed_ms)
                    except Exception as error:
                        trace.update(status='error', error=str(error))
                        raise
                    finally:
                        if args.sample_host_observations:
                            trace['host_after'] = snapshot()
                    if phase == 'sample':
                        samples[engine].append(elapsed_ms)
                        print(f'progress query={entry["number"]} engine={engine} sample={i+1}/{args.repeats} elapsed_ms={elapsed_ms}', flush=True)
                        if args.schedule == 'engine-blocks' and engine == 'pg_analytics' and i == args.repeats-1:
                            profile = json.loads(pg.query(f'SELECT {functions}.profile_query('+literal(aq)+')'))
                if profile is None:
                    profile = json.loads(pg.query(f'SELECT {functions}.profile_query('+literal(aq)+')'))
                profile.pop('rows')
                item['profile_scope'] = ('Separate untimed execution immediately after Lamina samples'
                                         if args.schedule == 'engine-blocks' else
                                         'Separate untimed execution after all engine samples')
                if verify_adapted:
                    item['row_verification'] = clickbench_aligned.verify(pg, ch, aq, ts if 'timescaledb' in engines else None, cq, profile_function=functions+'.profile_query')
                    item['comparable'] = True
                item.update(status='executed',samples_ms=samples,profile=profile,
                            medians_ms={engine:statistics.median(values) for engine,values in samples.items()})
            except Exception as error:
                item.update(status='error',error=str(error))
                if pg.process.poll() is not None:
                    pg.close()
                    pg = persistent.Postgres(database)
                    configure_pg()
            item['host_after']=snapshot()
            report['results'].append(item)
            output.write_text(json.dumps(report,indent=2)+'\n')
            print(item['number'],item.get('medians_ms',item.get('error')),flush=True)
    finally:
        pg.close()
        ch.connection.close()


if __name__ == '__main__':
    main()
