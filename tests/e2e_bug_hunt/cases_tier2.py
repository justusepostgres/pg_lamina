"""Tier 2: Boundary & Corner Cases — 96 tests (T2-01 .. T2-96)."""
from __future__ import annotations

from .oracle import (
    assert_error,
    assert_lamina_matches_oracle,
    assert_oracle_error,
    assert_overflow_safe,
    compare_results,
    query_lamina,
    query_pg_oracle,
)
from .pg_client import PostgresSession, PsqlError, query_scalar, run_sql, sql_ident, sql_literal
from .registry import TestContext, register_test


# ===========================================================================
# T2-01 .. T2-05: Bug #11 — smallint (i16) bounds
# ===========================================================================


def _setup_i16_bounds(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="id int, s smallint",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, -32768),
            (2, -1),
            (3, 0),
            (4, 1),
            (5, 32767),
            (6, NULL);
        """,
        prefix="t2_i16",
    )


@register_test(test_id="T2-01", tier=2, bug_ids=("B11",), name="T2_01_i16_min_eq", description="smallint s = -32768", requires_extension=False)
def test_t2_01(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i16_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id, s FROM {l} WHERE s = -32768 ORDER BY id", f"SELECT id, s FROM {sql_ident(sch)}.{sql_ident(h)} WHERE s = -32768 ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id", "s"))


@register_test(test_id="T2-02", tier=2, bug_ids=("B11",), name="T2_02_i16_max_eq", description="smallint s = 32767", requires_extension=False)
def test_t2_02(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i16_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id, s FROM {l} WHERE s = 32767 ORDER BY id", f"SELECT id, s FROM {sql_ident(sch)}.{sql_ident(h)} WHERE s = 32767 ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id", "s"))


@register_test(test_id="T2-03", tier=2, bug_ids=("B11",), name="T2_03_i16_lt_min", description="smallint s < -32768 returns 0", requires_extension=False)
def test_t2_03(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i16_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE s < -32768", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE s < -32768", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-04", tier=2, bug_ids=("B11",), name="T2_04_i16_gt_max", description="smallint s > 32767 returns 0", requires_extension=False)
def test_t2_04(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i16_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE s > 32767", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE s > 32767", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-05", tier=2, bug_ids=("B11",), name="T2_05_i16_in_between_order", description="smallint IN (-32768, 0, 32767), BETWEEN, ORDER BY s", requires_extension=False)
def test_t2_05(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i16_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id, s FROM {l} WHERE s IN (-32768, 0, 32767) ORDER BY s ASC", f"SELECT id, s FROM {sql_ident(sch)}.{sql_ident(h)} WHERE s IN (-32768, 0, 32767) ORDER BY s ASC", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id", "s"))
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE s BETWEEN -32768 AND 32767", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE s BETWEEN -32768 AND 32767", oracle_only=ctx.oracle_only, int_cols=("c",))


# ===========================================================================
# T2-06 .. T2-10: Bug #11 — integer (i32) bounds
# ===========================================================================


def _setup_i32_bounds(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="id int, i integer",
        rows_sql="INSERT INTO {heap} VALUES (1, -2147483648), (2, -1), (3, 0), (4, 2147483647), (5, NULL);",
        prefix="t2_i32",
    )


@register_test(test_id="T2-06", tier=2, bug_ids=("B11",), name="T2_06_i32_min_eq", description="integer i = -2147483648", requires_extension=False)
def test_t2_06(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i32_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id, i FROM {l} WHERE i = -2147483648 ORDER BY id", f"SELECT id, i FROM {sql_ident(sch)}.{sql_ident(h)} WHERE i = -2147483648 ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id", "i"))


@register_test(test_id="T2-07", tier=2, bug_ids=("B11",), name="T2_07_i32_max_eq", description="integer i = 2147483647", requires_extension=False)
def test_t2_07(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i32_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id, i FROM {l} WHERE i = 2147483647 ORDER BY id", f"SELECT id, i FROM {sql_ident(sch)}.{sql_ident(h)} WHERE i = 2147483647 ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id", "i"))


@register_test(test_id="T2-08", tier=2, bug_ids=("B11",), name="T2_08_i32_le_min", description="integer i <= -2147483648", requires_extension=False)
def test_t2_08(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i32_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE i <= -2147483648", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE i <= -2147483648", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-09", tier=2, bug_ids=("B11",), name="T2_09_i32_ge_max", description="integer i >= 2147483647", requires_extension=False)
def test_t2_09(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i32_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE i >= 2147483647", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE i >= 2147483647", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-10", tier=2, bug_ids=("B11",), name="T2_10_i32_between_min_max_agg", description="integer BETWEEN -2147483648 AND 2147483647 with MIN/MAX/COUNT", requires_extension=False)
def test_t2_10(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i32_bounds(ctx)
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT min(i) AS mn, max(i) AS mx, count(*) AS c FROM {l} WHERE i BETWEEN -2147483648 AND 2147483647",
        f"SELECT min(i) AS mn, max(i) AS mx, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE i BETWEEN -2147483648 AND 2147483647",
        oracle_only=ctx.oracle_only,
        int_cols=("mn", "mx", "c"),
    )


# ===========================================================================
# T2-11 .. T2-15: Bug #11 — bigint (i64) bounds
# ===========================================================================


def _setup_i64_bounds(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="id int, bi bigint",
        rows_sql="INSERT INTO {heap} VALUES (1, -9223372036854775808), (2, 0), (3, 9223372036854775807), (4, NULL);",
        prefix="t2_i64",
    )


@register_test(test_id="T2-11", tier=2, bug_ids=("B11",), name="T2_11_i64_min_eq", description="bigint bi = -9223372036854775808", requires_extension=False)
def test_t2_11(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i64_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id, bi FROM {l} WHERE bi = -9223372036854775808 ORDER BY id", f"SELECT id, bi FROM {sql_ident(sch)}.{sql_ident(h)} WHERE bi = -9223372036854775808 ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id", "bi"))


@register_test(test_id="T2-12", tier=2, bug_ids=("B11",), name="T2_12_i64_max_eq", description="bigint bi = 9223372036854775807", requires_extension=False)
def test_t2_12(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i64_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id, bi FROM {l} WHERE bi = 9223372036854775807 ORDER BY id", f"SELECT id, bi FROM {sql_ident(sch)}.{sql_ident(h)} WHERE bi = 9223372036854775807 ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id", "bi"))


@register_test(test_id="T2-13", tier=2, bug_ids=("B11",), name="T2_13_i64_flipped_lt", description="bigint -9223372036854775808 < bi", requires_extension=False)
def test_t2_13(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i64_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT min(bi) AS mn, max(bi) AS mx, count(*) AS c FROM {l} WHERE -9223372036854775808 < bi", f"SELECT min(bi) AS mn, max(bi) AS mx, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE -9223372036854775808 < bi", oracle_only=ctx.oracle_only, int_cols=("mn", "mx", "c"))


@register_test(test_id="T2-14", tier=2, bug_ids=("B11",), name="T2_14_i64_in_extremes", description="bigint IN (-9223372036854775808, 9223372036854775807)", requires_extension=False)
def test_t2_14(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i64_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE bi IN (-9223372036854775808, 9223372036854775807)", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE bi IN (-9223372036854775808, 9223372036854775807)", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-15", tier=2, bug_ids=("B11",), name="T2_15_i64_out_of_range_literal", description="Out-of-range -9223372036854775809 literal is rejected cleanly or matches 0", requires_extension=False)
def test_t2_15(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_i64_bounds(ctx)
    ora_sql = f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE bi = -9223372036854775809"
    expected = query_pg_oracle(cfg, ora_sql)
    assert expected == [{"c": 0}]
    if ctx.oracle_only:
        return
    try:
        actual = query_lamina(cfg, f"SELECT count(*) AS c FROM {l} WHERE bi = -9223372036854775809")
    except PsqlError as exc:
        err_text = (exc.stderr or str(exc)).lower()
        for fatal_tok in (
            "fatal:",
            "panic:",
            "server closed the connection",
            "connection to server",
            "terminating connection",
            "signal ",
            "segmentation fault",
        ):
            assert fatal_tok not in err_text, (
                f"T2-15 crashed/lost connection instead of clean ERROR: {exc.stderr or exc}"
            )
        assert "error:" in err_text, f"T2-15 expected PostgreSQL ERROR, got: {exc.stderr or exc}"
        assert query_scalar(cfg, "SELECT 1;") == "1", "Backend did not remain healthy after T2-15 error"
        return  # Expected clean ERROR rejection of out-of-range i64 literal
    compare_results(actual, expected, int_cols=("c",), context="T2-15")


# ===========================================================================
# T2-16 .. T2-21: Bug #7 — -0.0 / 0.0 boundaries
# ===========================================================================


def _setup_neg_zero_bounds(ctx: TestContext, *, sort_keys=None):
    return ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, -0.0), (2, 0.0), (3, -1e-308), (4, 1e-308), (5, NULL);",
        sort_keys=sort_keys,
        prefix="t2_nz",
    )


@register_test(test_id="T2-16", tier=2, bug_ids=("B07",), name="T2_16_neg_zero_eq_zero", description="WHERE f = 0.0 matches -0.0 and 0.0", requires_extension=False)
def test_t2_16(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_neg_zero_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE f = 0.0", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE f = 0.0", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-17", tier=2, bug_ids=("B07",), name="T2_17_neg_zero_eq_neg_zero", description="WHERE f = -0.0 matches -0.0 and 0.0", requires_extension=False)
def test_t2_17(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_neg_zero_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE f = -0.0", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE f = -0.0", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-18", tier=2, bug_ids=("B07",), name="T2_18_neg_zero_ne_zero", description="WHERE f <> 0.0 excludes both -0.0 and 0.0", requires_extension=False)
def test_t2_18(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_neg_zero_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id FROM {l} WHERE f <> 0.0 ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE f <> 0.0 ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",))


@register_test(test_id="T2-19", tier=2, bug_ids=("B07",), name="T2_19_neg_zero_le_ge", description="WHERE f <= -0.0 and WHERE f >= 0.0 with subnormal +/-1e-308", requires_extension=False)
def test_t2_19(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_neg_zero_bounds(ctx)
    for pred in ("f <= -0.0", "f >= 0.0"):
        assert_lamina_matches_oracle(cfg, f"SELECT id FROM {l} WHERE {pred} ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE {pred} ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",))


@register_test(test_id="T2-20", tier=2, bug_ids=("B07",), name="T2_20_neg_zero_between_and_groupby", description="BETWEEN 0.0 AND 0.0 and GROUP BY f with -0.0 and 0.0", requires_extension=False)
def test_t2_20(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_neg_zero_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE f BETWEEN 0.0 AND 0.0", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE f BETWEEN 0.0 AND 0.0", oracle_only=ctx.oracle_only, int_cols=("c",))
    assert_lamina_matches_oracle(cfg, f"SELECT f, count(*) AS c FROM {l} GROUP BY f", f"SELECT f, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY f", oracle_only=ctx.oracle_only, int_cols=("c",), float_cols=("f",), abs_tol=0.0)


@register_test(test_id="T2-21", tier=2, bug_ids=("B07",), name="T2_21_neg_zero_sorted_key", description="-0.0 as sort key in convert_table_sorted with zone-map lookup", requires_extension=False)
def test_t2_21(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_neg_zero_bounds(ctx, sort_keys=("f", "id"))
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c, count(DISTINCT f) AS d FROM {l} WHERE f = 0.0", f"SELECT count(*) AS c, count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(h)} WHERE f = 0.0", oracle_only=ctx.oracle_only, int_cols=("c", "d"))


# ===========================================================================
# T2-22 .. T2-30: Bug #6 — NaN / Infinity / -Infinity boundaries
# ===========================================================================


@register_test(test_id="T2-22", tier=2, bug_ids=("B06",), name="T2_22_all_nan_granule_8192", description="All-NaN 8192-row granule MIN/MAX/SUM/AVG all return NaN", requires_extension=False)
def test_t2_22(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} SELECT g, 'NaN'::double precision FROM generate_series(1, 8192) AS g;",
        prefix="t2_nan22",
    )
    assert_lamina_matches_oracle(cfg, f"SELECT min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av FROM {l}", f"SELECT min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av FROM {sql_ident(sch)}.{sql_ident(h)}", oracle_only=ctx.oracle_only, float_cols=("mn", "mx", "sm", "av"))


@register_test(test_id="T2-23", tier=2, bug_ids=("B06",), name="T2_23_all_nan_plus_null_granule", description="All-NaN + NULL granule aggregates match PG17", requires_extension=False)
def test_t2_23(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} SELECT g, CASE WHEN g % 2 = 0 THEN 'NaN'::double precision ELSE NULL END FROM generate_series(1, 100) AS g;",
        prefix="t2_nan23",
    )
    assert_lamina_matches_oracle(cfg, f"SELECT count(f) AS cf, min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av FROM {l}", f"SELECT count(f) AS cf, min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av FROM {sql_ident(sch)}.{sql_ident(h)}", oracle_only=ctx.oracle_only, int_cols=("cf",), float_cols=("mn", "mx", "sm", "av"))


@register_test(test_id="T2-24", tier=2, bug_ids=("B06",), name="T2_24_mixed_1_nan_pruning_gt", description="[1.0, NaN] WHERE f > 2.0 does not prune", requires_extension=False)
def test_t2_24(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="id int, f double precision", rows_sql="INSERT INTO {heap} VALUES (1, 1.0), (2, 'NaN'::double precision);", prefix="t2_nan24")
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE f > 2.0", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE f > 2.0", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-25", tier=2, bug_ids=("B06",), name="T2_25_mixed_1_nan_pruning_ne", description="[1.0, NaN] WHERE f <> 1.0 matches NaN row", requires_extension=False)
def test_t2_25(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="id int, f double precision", rows_sql="INSERT INTO {heap} VALUES (1, 1.0), (2, 'NaN'::double precision);", prefix="t2_nan25")
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE f <> 1.0", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE f <> 1.0", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-26", tier=2, bug_ids=("B06",), name="T2_26_mixed_inf_nan_aggs", description="[-Infinity, 0.0, Infinity, NaN] unfiltered MIN/MAX/SUM/AVG", requires_extension=False)
def test_t2_26(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, '-Infinity'::double precision), (2, 0.0), (3, 'Infinity'::double precision), (4, 'NaN'::double precision);",
        prefix="t2_nan26",
    )
    assert_lamina_matches_oracle(cfg, f"SELECT min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av FROM {l}", f"SELECT min(f) AS mn, max(f) AS mx, sum(f) AS sm, avg(f) AS av FROM {sql_ident(sch)}.{sql_ident(h)}", oracle_only=ctx.oracle_only, float_cols=("mn", "mx", "sm", "av"))


@register_test(test_id="T2-27", tier=2, bug_ids=("B06",), name="T2_27_inf_without_nan_min_max", description="[-Infinity, 0.0, Infinity] MIN=-Infinity and MAX=Infinity", requires_extension=False)
def test_t2_27(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, '-Infinity'::double precision), (2, 0.0), (3, 'Infinity'::double precision);",
        prefix="t2_nan27",
    )
    assert_lamina_matches_oracle(cfg, f"SELECT min(f) AS mn, max(f) AS mx FROM {l}", f"SELECT min(f) AS mn, max(f) AS mx FROM {sql_ident(sch)}.{sql_ident(h)}", oracle_only=ctx.oracle_only, float_cols=("mn", "mx"))


@register_test(test_id="T2-28", tier=2, bug_ids=("B06",), name="T2_28_nan_lt_huge_finite", description="WHERE f < 1e308 excludes NaN and Infinity", requires_extension=False)
def test_t2_28(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, '-Infinity'::double precision), (2, 0.0), (3, 'Infinity'::double precision), (4, 'NaN'::double precision);",
        prefix="t2_nan28",
    )
    assert_lamina_matches_oracle(cfg, f"SELECT id FROM {l} WHERE f < 1e308 ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE f < 1e308 ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",))


@register_test(test_id="T2-29", tier=2, bug_ids=("B06",), name="T2_29_nan_between_finite_bounds", description="WHERE f BETWEEN -1e308 AND 1e308 excludes NaN, Infinity, -Infinity", requires_extension=False)
def test_t2_29(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, '-Infinity'::double precision), (2, 0.0), (3, 'Infinity'::double precision), (4, 'NaN'::double precision), (5, NULL);",
        prefix="t2_nan29",
    )
    assert_lamina_matches_oracle(cfg, f"SELECT id FROM {l} WHERE f BETWEEN -1e308 AND 1e308 ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE f BETWEEN -1e308 AND 1e308 ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",))


@register_test(test_id="T2-30", tier=2, bug_ids=("B06",), name="T2_30_nan_order_desc_nulls_first", description="ORDER BY f DESC NULLS FIRST places NULL then NaN then Infinity", requires_extension=False)
def test_t2_30(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, '-Infinity'::double precision), (2, 0.0), (3, 'Infinity'::double precision), (4, 'NaN'::double precision), (5, NULL);",
        prefix="t2_nan30",
    )
    assert_lamina_matches_oracle(cfg, f"SELECT id, f FROM {l} ORDER BY f DESC NULLS FIRST, id ASC", f"SELECT id, f FROM {sql_ident(sch)}.{sql_ident(h)} ORDER BY f DESC NULLS FIRST, id ASC", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",), float_cols=("f",))


# ===========================================================================
# T2-31 .. T2-36: Bug #4 — COUNT(DISTINCT f64) boundaries
# ===========================================================================


@register_test(test_id="T2-31", tier=2, bug_ids=("B04",), name="T2_31_count_distinct_f64_all_null", description="COUNT(DISTINCT f) on all-NULL f64 returns 0", requires_extension=False)
def test_t2_31(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="id int, f double precision", rows_sql="INSERT INTO {heap} VALUES (1, NULL), (2, NULL);", prefix="t2_cd31")
    assert_lamina_matches_oracle(cfg, f"SELECT count(DISTINCT f) AS d FROM {l}", f"SELECT count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(h)}", oracle_only=ctx.oracle_only, int_cols=("d",))


@register_test(test_id="T2-32", tier=2, bug_ids=("B04",), name="T2_32_count_distinct_f64_all_nan", description="COUNT(DISTINCT f) on all-NaN f64 returns 1", requires_extension=False)
def test_t2_32(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="id int, f double precision", rows_sql="INSERT INTO {heap} VALUES (1, 'NaN'::double precision), (2, 'NaN'::double precision);", prefix="t2_cd32")
    assert_lamina_matches_oracle(cfg, f"SELECT count(DISTINCT f) AS d FROM {l}", f"SELECT count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(h)}", oracle_only=ctx.oracle_only, int_cols=("d",))


@register_test(test_id="T2-33", tier=2, bug_ids=("B04",), name="T2_33_count_distinct_f64_specials", description="COUNT(DISTINCT f) on [-0.0, 0.0, NaN, Infinity, -Infinity, NULL] returns 4", requires_extension=False)
def test_t2_33(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, -0.0), (2, 0.0), (3, 'NaN'::double precision), (4, 'Infinity'::double precision), (5, '-Infinity'::double precision), (6, NULL);",
        prefix="t2_cd33",
    )
    assert_lamina_matches_oracle(cfg, f"SELECT count(DISTINCT f) AS d FROM {l}", f"SELECT count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(h)}", oracle_only=ctx.oracle_only, int_cols=("d",))


@register_test(test_id="T2-34", tier=2, bug_ids=("B04",), name="T2_34_count_distinct_f64_multi_granule", description="COUNT(DISTINCT f) across > 8192 rows (2 granules)", requires_extension=False)
def test_t2_34(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int, f double precision",
        rows_sql="INSERT INTO {heap} SELECT g, (g % 250)::double precision + 0.25 FROM generate_series(1, 9000) AS g;",
        prefix="t2_cd34",
    )
    assert_lamina_matches_oracle(cfg, f"SELECT count(DISTINCT f) AS d FROM {l}", f"SELECT count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(h)}", oracle_only=ctx.oracle_only, int_cols=("d",))


@register_test(test_id="T2-35", tier=2, bug_ids=("B04",), name="T2_35_count_distinct_f64_zero_matching_rows", description="COUNT(DISTINCT f) with WHERE matching 0 rows returns 0", requires_extension=False)
def test_t2_35(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="id int, f double precision", rows_sql="INSERT INTO {heap} VALUES (1, 1.5), (2, 2.5);", prefix="t2_cd35")
    assert_lamina_matches_oracle(cfg, f"SELECT count(DISTINCT f) AS d FROM {l} WHERE id < 0", f"SELECT count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(h)} WHERE id < 0", oracle_only=ctx.oracle_only, int_cols=("d",))


@register_test(test_id="T2-36", tier=2, bug_ids=("B04",), name="T2_36_count_distinct_f64_groupby_all_null", description="GROUP BY k with COUNT(DISTINCT f) on all-NULL group", requires_extension=False)
def test_t2_36(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="k int, f double precision", rows_sql="INSERT INTO {heap} VALUES (1, NULL), (1, NULL), (2, 1.0), (2, NULL);", prefix="t2_cd36")
    assert_lamina_matches_oracle(cfg, f"SELECT k, count(DISTINCT f) AS d FROM {l} GROUP BY k ORDER BY k", f"SELECT k, count(DISTINCT f) AS d FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY k ORDER BY k", oracle_only=ctx.oracle_only, ordered=True, int_cols=("k", "d"))


# ===========================================================================
# T2-37 .. T2-43: Bug #3 — 3VL NOT boundaries
# ===========================================================================


def _setup_3vl_bounds(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="id int, a int, b int, c text, all_null int",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, 1, 2, 'x', NULL),
            (2, 1, 0, 'y', NULL),
            (3, NULL, 1, 'x', NULL),
            (4, NULL, 0, 'y', NULL),
            (5, 0, NULL, 'x', NULL),
            (6, NULL, NULL, NULL, NULL);
        """,
        prefix="t2_3vl",
    )


@register_test(test_id="T2-37", tier=2, bug_ids=("B03",), name="T2_37_3vl_not_all_null_col", description="NOT (all_null = 1) returns 0 rows", requires_extension=False)
def test_t2_37(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_3vl_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE NOT (all_null = 1)", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE NOT (all_null = 1)", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-38", tier=2, bug_ids=("B03",), name="T2_38_3vl_not_zero_matching_inner", description="NOT (a = 999) returns only non-NULL rows", requires_extension=False)
def test_t2_38(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_3vl_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id FROM {l} WHERE NOT (a = 999) ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE NOT (a = 999) ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",))


@register_test(test_id="T2-39", tier=2, bug_ids=("B03",), name="T2_39_3vl_not_all_match_inner", description="NOT (a > -10) with NULLs returns 0", requires_extension=False)
def test_t2_39(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_3vl_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE NOT (a > -10)", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE NOT (a > -10)", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-40", tier=2, bug_ids=("B03",), name="T2_40_3vl_double_negation", description="NOT (NOT (a = 1)) excludes NULLs", requires_extension=False)
def test_t2_40(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_3vl_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id FROM {l} WHERE NOT (NOT (a = 1)) ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE NOT (NOT (a = 1)) ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",))


@register_test(test_id="T2-41", tier=2, bug_ids=("B03",), name="T2_41_3vl_not_is_null", description="NOT (a IS NULL) matches IS NOT NULL", requires_extension=False)
def test_t2_41(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_3vl_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id FROM {l} WHERE NOT (a IS NULL) ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE NOT (a IS NULL) ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",))


@register_test(test_id="T2-42", tier=2, bug_ids=("B03",), name="T2_42_3vl_not_or_mixed_true_unknown", description="NOT (a = 1 OR b = 1) matches 3VL when a is NULL and b=1 vs b=0", requires_extension=False)
def test_t2_42(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_3vl_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id FROM {l} WHERE NOT (a = 1 OR b = 1) ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE NOT (a = 1 OR b = 1) ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",))


@register_test(test_id="T2-43", tier=2, bug_ids=("B03",), name="T2_43_3vl_demorgan_nested", description="De Morgan nested NOT (a > 0 AND (b < 5 OR c = 'x'))", requires_extension=False)
def test_t2_43(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_3vl_bounds(ctx)
    pred = "NOT (a > 0 AND (b < 5 OR c = 'x'))"
    assert_lamina_matches_oracle(cfg, f"SELECT id FROM {l} WHERE {pred} ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE {pred} ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",))


# ===========================================================================
# T2-44 .. T2-48: Bug #5 — COUNT(NULL) boundaries
# ===========================================================================


def _setup_count_null_bounds(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="k int, v double precision",
        rows_sql="INSERT INTO {heap} VALUES (1, NULL), (1, NULL), (2, 1.5), (2, 2.5), (2, 1.5);",
        prefix="t2_cn",
    )


@register_test(test_id="T2-44", tier=2, bug_ids=("B05",), name="T2_44_count_null_having", description="COUNT(NULL) with HAVING COUNT(*) > 2", requires_extension=False)
def test_t2_44(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_count_null_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT k, count(NULL) AS cn, count(*) AS c FROM {l} GROUP BY k HAVING count(*) > 2 ORDER BY k", f"SELECT k, count(NULL) AS cn, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY k HAVING count(*) > 2 ORDER BY k", oracle_only=ctx.oracle_only, ordered=True, int_cols=("k", "cn", "c"))


@register_test(test_id="T2-45", tier=2, bug_ids=("B05",), name="T2_45_count_null_with_distinct_col", description="COUNT(NULL) alongside COUNT(DISTINCT v) in same SELECT", requires_extension=False)
def test_t2_45(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_count_null_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(NULL) AS cn, count(DISTINCT v) AS dv FROM {l}", f"SELECT count(NULL) AS cn, count(DISTINCT v) AS dv FROM {sql_ident(sch)}.{sql_ident(h)}", oracle_only=ctx.oracle_only, int_cols=("cn", "dv"))


@register_test(test_id="T2-46", tier=2, bug_ids=("B05",), name="T2_46_count_null_all_null_group", description="COUNT(NULL) on all-NULL group returns 0", requires_extension=False)
def test_t2_46(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_count_null_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT k, count(NULL) AS cn, count(v) AS cv FROM {l} GROUP BY k ORDER BY k", f"SELECT k, count(NULL) AS cn, count(v) AS cv FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY k ORDER BY k", oracle_only=ctx.oracle_only, ordered=True, int_cols=("k", "cn", "cv"))


@register_test(test_id="T2-47", tier=2, bug_ids=("B05",), name="T2_47_count_null_where_false", description="COUNT(NULL) with WHERE k < 0 returns 0", requires_extension=False)
def test_t2_47(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_count_null_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(NULL) AS cn FROM {l} WHERE k < 0", f"SELECT count(NULL) AS cn FROM {sql_ident(sch)}.{sql_ident(h)} WHERE k < 0", oracle_only=ctx.oracle_only, int_cols=("cn",))


@register_test(test_id="T2-48", tier=2, bug_ids=("B05",), name="T2_48_count_distinct_null_groupby_empty", description="COUNT(DISTINCT NULL) in GROUP BY with 0 matching rows returns empty set", requires_extension=False)
def test_t2_48(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_count_null_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT k, count(DISTINCT NULL) AS cdn FROM {l} WHERE k < 0 GROUP BY k", f"SELECT k, count(DISTINCT NULL::int) AS cdn FROM {sql_ident(sch)}.{sql_ident(h)} WHERE k < 0 GROUP BY k", oracle_only=ctx.oracle_only, int_cols=("k", "cdn"))


# ===========================================================================
# T2-49 .. T2-54: Bug #14 — LIKE / NOT LIKE boundaries
# ===========================================================================


def _setup_like_bounds(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="id int, txt text",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, ''),
            (2, 'a'),
            (3, 'café'),
            (4, 'line1' || chr(10) || 'line2'),
            (5, NULL);
        """,
        prefix="t2_like",
    )


@register_test(test_id="T2-49", tier=2, bug_ids=("B14",), name="T2_49_like_percent_all_cases", description="LIKE '%' with empty, ASCII, UTF-8, newline, NULL", requires_extension=False)
def test_t2_49(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_like_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id FROM {l} WHERE txt LIKE '%' ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE txt LIKE '%' ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",))


@register_test(test_id="T2-50", tier=2, bug_ids=("B14",), name="T2_50_not_like_percent", description="NOT LIKE '%' excludes NULL and returns 0", requires_extension=False)
def test_t2_50(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_like_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE txt NOT LIKE '%'", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE txt NOT LIKE '%'", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-51", tier=2, bug_ids=("B14",), name="T2_51_like_double_triple_percent", description="LIKE '%%' and LIKE '%%%' match non-NULL rows", requires_extension=False)
def test_t2_51(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_like_bounds(ctx)
    for pat in ("%%", "%%%"):
        assert_lamina_matches_oracle(cfg, f"SELECT id FROM {l} WHERE txt LIKE '{pat}' ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE txt LIKE '{pat}' ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",))


@register_test(test_id="T2-52", tier=2, bug_ids=("B14",), name="T2_52_not_like_double_percent", description="NOT LIKE '%%' returns 0", requires_extension=False)
def test_t2_52(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_like_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE txt NOT LIKE '%%'", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE txt NOT LIKE '%%'", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-53", tier=2, bug_ids=("B14",), name="T2_53_like_empty_literal", description="LIKE '' matches only empty string ''", requires_extension=False)
def test_t2_53(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_like_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id FROM {l} WHERE txt LIKE '' ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE txt LIKE '' ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",))


@register_test(test_id="T2-54", tier=2, bug_ids=("B14",), name="T2_54_not_like_empty_literal", description="NOT LIKE '' excludes '' and NULL", requires_extension=False)
def test_t2_54(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_like_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT id FROM {l} WHERE txt NOT LIKE '' ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE txt NOT LIKE '' ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",))


# ===========================================================================
# T2-55 .. T2-64: Bug #17 — Calendar dates & timestamps
# ===========================================================================


def _setup_date_bounds(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="id int, d date, ts timestamp",
        rows_sql="INSERT INTO {heap} VALUES (1, '2024-02-29', '2024-02-29 23:59:59.999999'), (2, '2000-02-29', '2000-02-29 00:00:00');",
        prefix="t2_dt",
    )


@register_test(test_id="T2-55", tier=2, bug_ids=("B17",), name="T2_55_date_2024_02_29_valid", description="Valid leap date 2024-02-29 succeeds", requires_extension=False)
def test_t2_55(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_date_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE d = '2024-02-29'", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE d = '2024-02-29'", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-56", tier=2, bug_ids=("B17",), name="T2_56_date_2023_02_29_invalid", description="Invalid 2023-02-29 raises ERROR", requires_extension=False)
def test_t2_56(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_date_bounds(ctx)
    assert_oracle_error(cfg, f"SELECT count(*) FROM {l} WHERE d = '2023-02-29'", f"SELECT count(*) FROM {sql_ident(sch)}.{sql_ident(h)} WHERE d = '2023-02-29'", oracle_only=ctx.oracle_only)


@register_test(test_id="T2-57", tier=2, bug_ids=("B17",), name="T2_57_date_2024_02_30_invalid", description="Invalid 2024-02-30 raises ERROR", requires_extension=False)
def test_t2_57(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_date_bounds(ctx)
    assert_oracle_error(cfg, f"SELECT count(*) FROM {l} WHERE d = '2024-02-30'", f"SELECT count(*) FROM {sql_ident(sch)}.{sql_ident(h)} WHERE d = '2024-02-30'", oracle_only=ctx.oracle_only)


@register_test(test_id="T2-58", tier=2, bug_ids=("B17",), name="T2_58_date_2024_02_31_invalid", description="Invalid 2024-02-31 raises ERROR", requires_extension=False)
def test_t2_58(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_date_bounds(ctx)
    assert_oracle_error(cfg, f"SELECT count(*) FROM {l} WHERE d = '2024-02-31'", f"SELECT count(*) FROM {sql_ident(sch)}.{sql_ident(h)} WHERE d = '2024-02-31'", oracle_only=ctx.oracle_only)


@register_test(test_id="T2-59", tier=2, bug_ids=("B17",), name="T2_59_date_1900_02_29_invalid", description="Invalid century non-leap 1900-02-29 raises ERROR", requires_extension=False)
def test_t2_59(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_date_bounds(ctx)
    assert_oracle_error(cfg, f"SELECT count(*) FROM {l} WHERE d = '1900-02-29'", f"SELECT count(*) FROM {sql_ident(sch)}.{sql_ident(h)} WHERE d = '1900-02-29'", oracle_only=ctx.oracle_only)


@register_test(test_id="T2-60", tier=2, bug_ids=("B17",), name="T2_60_date_2000_02_29_valid", description="Valid 400-year leap 2000-02-29 succeeds", requires_extension=False)
def test_t2_60(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_date_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE d = '2000-02-29'", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE d = '2000-02-29'", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-61", tier=2, bug_ids=("B17",), name="T2_61_date_30_day_month_and_month_bounds", description="Invalid 2024-04-31, 2024-00-01, 2024-13-01 raise ERROR", requires_extension=False)
def test_t2_61(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_date_bounds(ctx)
    for bad in ("2024-04-31", "2024-00-01", "2024-13-01"):
        assert_oracle_error(cfg, f"SELECT count(*) FROM {l} WHERE d = '{bad}'", f"SELECT count(*) FROM {sql_ident(sch)}.{sql_ident(h)} WHERE d = '{bad}'", oracle_only=ctx.oracle_only)


@register_test(test_id="T2-62", tier=2, bug_ids=("B17",), name="T2_62_date_day_00_and_32", description="Invalid 2024-01-00 and 2024-01-32 raise ERROR", requires_extension=False)
def test_t2_62(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_date_bounds(ctx)
    for bad in ("2024-01-00", "2024-01-32"):
        assert_oracle_error(cfg, f"SELECT count(*) FROM {l} WHERE d = '{bad}'", f"SELECT count(*) FROM {sql_ident(sch)}.{sql_ident(h)} WHERE d = '{bad}'", oracle_only=ctx.oracle_only)


@register_test(test_id="T2-63", tier=2, bug_ids=("B17",), name="T2_63_ts_valid_microsecond_leap", description="Valid timestamp 2024-02-29 23:59:59.999999 succeeds", requires_extension=False)
def test_t2_63(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_date_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l} WHERE ts = '2024-02-29 23:59:59.999999'", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE ts = '2024-02-29 23:59:59.999999'", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-64", tier=2, bug_ids=("B17",), name="T2_64_ts_invalid_hms", description="Invalid timestamps 25:00:00, 00:60:00, 00:00:61 raise ERROR", requires_extension=False)
def test_t2_64(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_date_bounds(ctx)
    for bad in ("2024-01-01 25:00:00", "2024-01-01 00:60:00", "2024-01-01 00:00:61"):
        assert_oracle_error(cfg, f"SELECT count(*) FROM {l} WHERE ts = '{bad}'", f"SELECT count(*) FROM {sql_ident(sch)}.{sql_ident(h)} WHERE ts = '{bad}'", oracle_only=ctx.oracle_only)


# ===========================================================================
# T2-65 .. T2-71: Bug #12 — REGEXP_REPLACE boundaries
# ===========================================================================


def _setup_regex_bounds(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="id int, s text",
        rows_sql="""
        INSERT INTO {heap} VALUES
            (1, 'http://www./foo'),
            (2, 'https://www./'),
            (3, 'http://www.a/b'),
            (4, 'https://example.com/a' || chr(10) || 'b'),
            (5, 'abc'),
            (6, ''),
            (7, NULL);
        """,
        prefix="t2_re",
    )


@register_test(test_id="T2-65", tier=2, bug_ids=("B12",), name="T2_65_regex_www_dot_slash_foo", description="UrlHost on http://www./foo", requires_extension=False)
def test_t2_65(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_regex_bounds(ctx)
    expr = r"REGEXP_REPLACE(s, '^https?://(?:www\.)?([^/]+)/.*$', '\1')"
    assert_lamina_matches_oracle(cfg, f"SELECT {expr} AS r, count(*) AS c FROM {l} WHERE id = 1 GROUP BY r", f"SELECT {expr} AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE id = 1 GROUP BY r", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-66", tier=2, bug_ids=("B12",), name="T2_66_regex_https_www_dot_root", description="UrlHost on https://www./", requires_extension=False)
def test_t2_66(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_regex_bounds(ctx)
    expr = r"REGEXP_REPLACE(s, '^https?://(?:www\.)?([^/]+)/.*$', '\1')"
    assert_lamina_matches_oracle(cfg, f"SELECT {expr} AS r, count(*) AS c FROM {l} WHERE id = 2 GROUP BY r", f"SELECT {expr} AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE id = 2 GROUP BY r", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-67", tier=2, bug_ids=("B12",), name="T2_67_regex_www_a", description="UrlHost on http://www.a/b returns a", requires_extension=False)
def test_t2_67(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_regex_bounds(ctx)
    expr = r"REGEXP_REPLACE(s, '^https?://(?:www\.)?([^/]+)/.*$', '\1')"
    assert_lamina_matches_oracle(cfg, f"SELECT {expr} AS r, count(*) AS c FROM {l} WHERE id = 3 GROUP BY r", f"SELECT {expr} AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE id = 3 GROUP BY r", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-68", tier=2, bug_ids=("B12",), name="T2_68_regex_newline_without_dotall", description="UrlHost with embedded newline without (?s)", requires_extension=False)
def test_t2_68(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_regex_bounds(ctx)
    expr = r"REGEXP_REPLACE(s, '^https?://(?:www\.)?([^/]+)/.*$', '\1')"
    assert_lamina_matches_oracle(cfg, f"SELECT {expr} AS r, count(*) AS c FROM {l} WHERE id = 4 GROUP BY r", f"SELECT {expr} AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE id = 4 GROUP BY r", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-69", tier=2, bug_ids=("B12",), name="T2_69_regex_literal_dollar_and_double_dollar", description="Literal '$1' and '$$' replacements", requires_extension=False)
def test_t2_69(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_regex_bounds(ctx)
    for rep in ("$1", "$$"):
        expr = f"REGEXP_REPLACE(s, 'a', '{rep}')"
        assert_lamina_matches_oracle(cfg, f"SELECT {expr} AS r, count(*) AS c FROM {l} WHERE id = 5 GROUP BY r", f"SELECT {expr} AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE id = 5 GROUP BY r", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-70", tier=2, bug_ids=("B12",), name="T2_70_regex_mixed_backref_dollar", description="Mixed \\1\\2$1 replacement on abc", requires_extension=False)
def test_t2_70(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_regex_bounds(ctx)
    expr = r"REGEXP_REPLACE(s, '(a)(b)', '\1\2$1')"
    assert_lamina_matches_oracle(cfg, f"SELECT {expr} AS r, count(*) AS c FROM {l} WHERE id = 5 GROUP BY r", f"SELECT {expr} AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE id = 5 GROUP BY r", oracle_only=ctx.oracle_only, int_cols=("c",))


@register_test(test_id="T2-71", tier=2, bug_ids=("B12",), name="T2_71_regex_empty_and_null", description="REGEXP_REPLACE on empty string and NULL preserves '' and NULL group", requires_extension=False)
def test_t2_71(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_regex_bounds(ctx)
    expr = r"REGEXP_REPLACE(s, '^https?://(?:www\.)?([^/]+)/.*$', '\1')"
    assert_lamina_matches_oracle(cfg, f"SELECT {expr} AS r, count(*) AS c FROM {l} WHERE id IN (6, 7) GROUP BY r ORDER BY r NULLS LAST", f"SELECT {expr} AS r, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE id IN (6, 7) GROUP BY r ORDER BY r NULLS LAST", oracle_only=ctx.oracle_only, ordered=True, int_cols=("c",))


# ===========================================================================
# T2-72 .. T2-77: Bug #13 — GROUP BY alias/col validation
# ===========================================================================


def _setup_groupby_bounds(ctx: TestContext):
    return ctx.setup_converted_table(
        columns_sql="a int, b int",
        rows_sql="INSERT INTO {heap} VALUES (1, 10), (1, 20), (2, 10);",
        prefix="t2_gb",
    )


@register_test(test_id="T2-72", tier=2, bug_ids=("B13",), name="T2_72_gb_alias_matches_col", description="SELECT a AS b, count(*) GROUP BY b errors because table col b beats alias", requires_extension=False)
def test_t2_72(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_groupby_bounds(ctx)
    assert_oracle_error(cfg, f"SELECT a AS b, count(*) FROM {l} GROUP BY b", f"SELECT a AS b, count(*) FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY b", oracle_only=ctx.oracle_only)


@register_test(test_id="T2-73", tier=2, bug_ids=("B13",), name="T2_73_gb_alias_no_collision", description="SELECT a AS x, count(*) GROUP BY x succeeds", requires_extension=False)
def test_t2_73(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_groupby_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT a AS x, count(*) AS c FROM {l} GROUP BY x ORDER BY x", f"SELECT a AS x, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY x ORDER BY x", oracle_only=ctx.oracle_only, ordered=True, int_cols=("x", "c"))


@register_test(test_id="T2-74", tier=2, bug_ids=("B13",), name="T2_74_gb_missing_b_in_groupby", description="SELECT a, b, count(*) GROUP BY a errors", requires_extension=False)
def test_t2_74(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_groupby_bounds(ctx)
    assert_oracle_error(cfg, f"SELECT a, b, count(*) FROM {l} GROUP BY a", f"SELECT a, b, count(*) FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY a", oracle_only=ctx.oracle_only)


@register_test(test_id="T2-75", tier=2, bug_ids=("B13",), name="T2_75_gb_extra_col_in_groupby", description="SELECT a, count(*) GROUP BY a, b succeeds matching PG17", requires_extension=False)
def test_t2_75(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_groupby_bounds(ctx)
    assert_lamina_matches_oracle(cfg, f"SELECT a, count(*) AS c FROM {l} GROUP BY a, b ORDER BY a, c", f"SELECT a, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY a, b ORDER BY a, c", oracle_only=ctx.oracle_only, ordered=True, int_cols=("a", "c"))


@register_test(test_id="T2-76", tier=2, bug_ids=("B13",), name="T2_76_gb_out_of_bounds_ordinal", description="GROUP BY 0 and GROUP BY 99 raise ERROR", requires_extension=False)
def test_t2_76(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_groupby_bounds(ctx)
    for ord_val in (0, 99):
        assert_oracle_error(cfg, f"SELECT a, count(*) FROM {l} GROUP BY {ord_val}", f"SELECT a, count(*) FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY {ord_val}", oracle_only=ctx.oracle_only)


@register_test(test_id="T2-77", tier=2, bug_ids=("B13",), name="T2_77_gb_ungrouped_order_by", description="SELECT a, count(*) GROUP BY a ORDER BY b raises ERROR", requires_extension=False)
def test_t2_77(ctx: TestContext) -> None:
    cfg, sch, h, l = _setup_groupby_bounds(ctx)
    assert_oracle_error(cfg, f"SELECT a, count(*) FROM {l} GROUP BY a ORDER BY b", f"SELECT a, count(*) FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY a ORDER BY b", oracle_only=ctx.oracle_only)


# ===========================================================================
# T2-78 .. T2-83: Bug #8 & #9 — Integer overflow exact boundaries
# ===========================================================================


@register_test(test_id="T2-78", tier=2, bug_ids=("B08",), name="T2_78_sum_bigint_exact_i64_max", description="SUM(bigint) summing exactly to i64::MAX succeeds", requires_extension=False)
def test_t2_78(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="k int, bi bigint", rows_sql="INSERT INTO {heap} VALUES (1, 9223372036854775800), (1, 7);", prefix="t2_ov78")
    assert_lamina_matches_oracle(cfg, f"SELECT k, sum(bi) AS s FROM {l} GROUP BY k", f"SELECT k, sum(bi) AS s FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY k", oracle_only=ctx.oracle_only, int_cols=("k",), numeric_cols=("s",))


@register_test(test_id="T2-79", tier=2, bug_ids=("B08",), name="T2_79_sum_bigint_i64_max_plus_1", description="SUM(bigint) at i64::MAX + 1 errors or widens cleanly", requires_extension=False)
def test_t2_79(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="k int, bi bigint", rows_sql="INSERT INTO {heap} VALUES (1, 9223372036854775807), (1, 1);", prefix="t2_ov79")
    assert_overflow_safe(cfg, f"SELECT k, sum(bi) AS s FROM {l} GROUP BY k", f"SELECT k, sum(bi::numeric) AS s FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY k", oracle_only=ctx.oracle_only, int_cols=("k",), numeric_cols=("s",))


@register_test(test_id="T2-80", tier=2, bug_ids=("B08",), name="T2_80_sum_bigint_exact_i64_min", description="SUM(bigint) summing exactly to i64::MIN succeeds", requires_extension=False)
def test_t2_80(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="k int, bi bigint", rows_sql="INSERT INTO {heap} VALUES (1, -9223372036854775800), (1, -8);", prefix="t2_ov80")
    assert_lamina_matches_oracle(cfg, f"SELECT k, sum(bi) AS s FROM {l} GROUP BY k", f"SELECT k, sum(bi) AS s FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY k", oracle_only=ctx.oracle_only, int_cols=("k",), numeric_cols=("s",))


@register_test(test_id="T2-81", tier=2, bug_ids=("B08",), name="T2_81_sum_bigint_i64_min_minus_1", description="SUM(bigint) at i64::MIN - 1 errors or widens cleanly", requires_extension=False)
def test_t2_81(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="k int, bi bigint", rows_sql="INSERT INTO {heap} VALUES (1, -9223372036854775808), (1, -1);", prefix="t2_ov81")
    assert_overflow_safe(cfg, f"SELECT k, sum(bi) AS s FROM {l} GROUP BY k", f"SELECT k, sum(bi::numeric) AS s FROM {sql_ident(sch)}.{sql_ident(h)} GROUP BY k", oracle_only=ctx.oracle_only, int_cols=("k",), numeric_cols=("s",))


@register_test(test_id="T2-82", tier=2, bug_ids=("B09",), name="T2_82_groupby_i16_32766_vs_32767_plus_1", description="GROUP BY s + 1 at 32766 (exact 32767) vs 32767 (overflow)", requires_extension=False)
def test_t2_82(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="s smallint", rows_sql="INSERT INTO {heap} VALUES (32766), (32767);", prefix="t2_ov82")
    assert_lamina_matches_oracle(cfg, f"SELECT s + 1 AS k, count(*) AS c FROM {l} WHERE s = 32766 GROUP BY s + 1", f"SELECT s::bigint + 1 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE s = 32766 GROUP BY s::bigint + 1", oracle_only=ctx.oracle_only, int_cols=("k", "c"))
    assert_overflow_safe(cfg, f"SELECT s + 1 AS k, count(*) AS c FROM {l} WHERE s = 32767 GROUP BY s + 1", f"SELECT s::bigint + 1 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE s = 32767 GROUP BY s::bigint + 1", oracle_only=ctx.oracle_only, int_cols=("k", "c"))


@register_test(test_id="T2-83", tier=2, bug_ids=("B09",), name="T2_83_groupby_i32_max_minus_1_vs_max", description="GROUP BY i + 1 at 2147483646 vs 2147483647", requires_extension=False)
def test_t2_83(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="i integer", rows_sql="INSERT INTO {heap} VALUES (2147483646), (2147483647);", prefix="t2_ov83")
    assert_lamina_matches_oracle(cfg, f"SELECT i + 1 AS k, count(*) AS c FROM {l} WHERE i = 2147483646 GROUP BY i + 1", f"SELECT i::bigint + 1 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE i = 2147483646 GROUP BY i::bigint + 1", oracle_only=ctx.oracle_only, int_cols=("k", "c"))
    assert_overflow_safe(cfg, f"SELECT i + 1 AS k, count(*) AS c FROM {l} WHERE i = 2147483647 GROUP BY i + 1", f"SELECT i::bigint + 1 AS k, count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)} WHERE i = 2147483647 GROUP BY i::bigint + 1", oracle_only=ctx.oracle_only, int_cols=("k", "c"))


# ===========================================================================
# T2-84 .. T2-87: Bug #1 — Nested & repeated savepoint boundaries
# ===========================================================================


@register_test(test_id="T2-84", tier=2, bug_ids=("B01",), name="T2_84_nested_savepoints_s1_s2", description="Nested savepoints s1, s2: rollback s2, commit s1 preserves live files")
def test_t2_84(ctx: TestContext) -> None:
    ctx.require_extension("nested savepoints require pg_lamina")
    db_cfg = ctx.new_db("t2_84")
    _, sch, _, lname = ctx.setup_converted_table(cfg=db_cfg, columns_sql="id int", rows_sql="INSERT INTO {heap} VALUES (1), (2);", lamina_name="l_nsp")
    with PostgresSession(db_cfg) as sess:
        sess.execute("BEGIN;")
        sess.execute("SAVEPOINT s1;")
        sess.execute(f"INSERT INTO {sql_ident(sch)}.h VALUES (3);")
        sess.execute(f"SELECT lamina.reconcile_table({sql_literal(lname)});")
        sess.execute("SAVEPOINT s2;")
        sess.execute(f"DELETE FROM lamina.tables WHERE name = {sql_literal(lname)};")
        sess.execute("ROLLBACK TO SAVEPOINT s2;")
        sess.execute("RELEASE SAVEPOINT s1;")
        sess.execute("COMMIT;")
    assert_lamina_matches_oracle(db_cfg, f"SELECT id FROM {lname} ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.h ORDER BY id", ordered=True, int_cols=("id",))


@register_test(test_id="T2-85", tier=2, bug_ids=("B01",), name="T2_85_repeated_savepoint_rollback_5x", description="Repeated SAVEPOINT / ROLLBACK TO 5x in one transaction")
def test_t2_85(ctx: TestContext) -> None:
    ctx.require_extension("savepoint loop requires pg_lamina")
    db_cfg = ctx.new_db("t2_85")
    _, sch, _, lname = ctx.setup_converted_table(cfg=db_cfg, columns_sql="id int", rows_sql="INSERT INTO {heap} VALUES (1);", lamina_name="l_rsp")
    with PostgresSession(db_cfg) as sess:
        sess.execute("BEGIN;")
        for idx in range(5):
            sess.execute(f"SAVEPOINT sp_{idx};")
            sess.execute(f"INSERT INTO {sql_ident(sch)}.h VALUES ({10 + idx});")
            sess.execute(f"SELECT lamina.reconcile_table({sql_literal(lname)});")
            sess.execute(f"ROLLBACK TO SAVEPOINT sp_{idx};")
        sess.execute("COMMIT;")
    assert_lamina_matches_oracle(db_cfg, f"SELECT id FROM {lname} ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.h ORDER BY id", ordered=True, int_cols=("id",))


@register_test(test_id="T2-86", tier=2, bug_ids=("B01",), name="T2_86_mixed_reconcile_delete_rollback", description="ROLLBACK TO s1 after mixed reconcile_table + DELETE FROM lamina.tables")
def test_t2_86(ctx: TestContext) -> None:
    ctx.require_extension("mixed savepoint rollback requires pg_lamina")
    db_cfg = ctx.new_db("t2_86")
    _, sch, _, lname = ctx.setup_converted_table(cfg=db_cfg, columns_sql="id int", rows_sql="INSERT INTO {heap} VALUES (1);", lamina_name="l_msp")
    run_sql(db_cfg, f"UPDATE {sql_ident(sch)}.h SET id = 2;")
    with PostgresSession(db_cfg) as sess:
        sess.execute("BEGIN;")
        sess.execute("SAVEPOINT s1;")
        sess.execute(f"SELECT lamina.reconcile_table({sql_literal(lname)});")
        sess.execute(f"DELETE FROM lamina.tables WHERE name = {sql_literal(lname)};")
        sess.execute("ROLLBACK TO SAVEPOINT s1;")
        sess.execute("COMMIT;")
    run_sql(db_cfg, f"SELECT lamina.reconcile_table({sql_literal(lname)});")
    assert_lamina_matches_oracle(db_cfg, f"SELECT id FROM {lname} ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.h ORDER BY id", ordered=True, int_cols=("id",))


@register_test(test_id="T2-87", tier=2, bug_ids=("B01",), name="T2_87_outer_rollback_after_release_savepoint", description="Outer ROLLBACK after RELEASE SAVEPOINT restores pre-transaction state")
def test_t2_87(ctx: TestContext) -> None:
    ctx.require_extension("outer rollback after RELEASE SAVEPOINT requires pg_lamina")
    db_cfg = ctx.new_db("t2_87")
    _, sch, _, lname = ctx.setup_converted_table(cfg=db_cfg, columns_sql="id int", rows_sql="INSERT INTO {heap} VALUES (1);", lamina_name="l_rel")
    with PostgresSession(db_cfg) as sess:
        sess.execute("BEGIN;")
        sess.execute("SAVEPOINT s1;")
        sess.execute(f"DELETE FROM lamina.tables WHERE name = {sql_literal(lname)};")
        sess.execute("RELEASE SAVEPOINT s1;")
        sess.execute("ROLLBACK;")
    assert_lamina_matches_oracle(db_cfg, f"SELECT id FROM {lname} ORDER BY id", f"SELECT id FROM {sql_ident(sch)}.h ORDER BY id", ordered=True, int_cols=("id",))


# ===========================================================================
# T2-88 .. T2-90: Bug #10 & #15 — SUN_LEN path lengths, 0-row, 8192 granules
# ===========================================================================


@register_test(
    test_id="T2-88",
    tier=2,
    bug_ids=("B15",),
    name="T2_88_pgdata_path_lengths_95_96_108_120",
    description="bgworker binds and serves queries at $PGDATA lengths 95, 96, 108, and 120",
    requires_bgworker=True,
    requires_long_pgdata=True,
)
def test_t2_88(ctx: TestContext) -> None:
    ctx.require_extension("SUN_LEN bgworker path test requires pg_lamina")
    for target_len in (95, 96, 108, 120):
        cl = ctx.new_ephemeral_cluster(profile="standard", target_pgdata_len=target_len)
        assert len(str(cl.pgdata)) >= target_len - 1
        db_cfg = ctx.new_db(f"len{target_len}", cluster=cl)
        _, sch, _, lname = ctx.setup_converted_table(
            cfg=db_cfg,
            columns_sql="id int",
            rows_sql="INSERT INTO {heap} VALUES (1), (2);",
            lamina_name=f"t_len_{target_len}",
        )
        assert_lamina_matches_oracle(db_cfg, f"SELECT count(*) AS c FROM {lname}", f"SELECT count(*) AS c FROM {sql_ident(sch)}.h", int_cols=("c",))
        cl.cleanup()


@register_test(test_id="T2-89", tier=2, bug_ids=("B10",), name="T2_89_zero_row_table_convert_and_truncate", description="0-row table convert_table + query + TRUNCATE lamina.tables + re-convert", requires_extension=False)
def test_t2_89(ctx: TestContext) -> None:
    if ctx.oracle_only:
        cfg, sch, h, l = ctx.setup_converted_table(columns_sql="id int, f double precision", rows_sql="", prefix="t2_0r")
        assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c FROM {l}", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)}", oracle_only=True, int_cols=("c",))
        return
    db_cfg = ctx.new_db("t2_89")
    _, sch, h, l = ctx.setup_converted_table(cfg=db_cfg, columns_sql="id int, f double precision", rows_sql="", lamina_name="l_empty")
    assert_lamina_matches_oracle(db_cfg, f"SELECT count(*) AS c FROM {l}", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)}", int_cols=("c",))
    run_sql(db_cfg, "TRUNCATE lamina.tables RESTART IDENTITY CASCADE;")
    run_sql(db_cfg, f"SELECT lamina.convert_table({sql_literal(sch + '.' + h)}::regclass, 'l_empty');")
    assert_lamina_matches_oracle(db_cfg, "SELECT count(*) AS c FROM l_empty", f"SELECT count(*) AS c FROM {sql_ident(sch)}.{sql_ident(h)}", int_cols=("c",))


@register_test(test_id="T2-90", tier=2, bug_ids=("B10", "B15"), name="T2_90_granule_boundaries_8191_8192_8193", description="Granule boundaries 8191, 8192, 8193 rows across TRUNCATE lamina.tables + reinstall", requires_extension=False)
def test_t2_90(ctx: TestContext) -> None:
    if ctx.oracle_only:
        for n in (8191, 8192, 8193):
            cfg, sch, h, l = ctx.setup_converted_table(
                columns_sql="id int",
                rows_sql=f"INSERT INTO {{heap}} SELECT g FROM generate_series(1, {n}) AS g;",
                prefix=f"t2_g{n}",
            )
            assert_lamina_matches_oracle(cfg, f"SELECT count(*) AS c, sum(id) AS s FROM {l}", f"SELECT count(*) AS c, sum(id) AS s FROM {sql_ident(sch)}.{sql_ident(h)}", oracle_only=True, int_cols=("c", "s"))
        return

    db_cfg = ctx.new_db("t2_90")
    for n in (8191, 8192, 8193):
        sch = ctx.new_schema(f"g{n}", cfg=db_cfg)
        run_sql(db_cfg, f"CREATE TABLE {sql_ident(sch)}.h (id int); INSERT INTO {sql_ident(sch)}.h SELECT g FROM generate_series(1, {n}) AS g;")
        run_sql(db_cfg, f"SELECT lamina.convert_table({sql_literal(sch + '.h')}::regclass, 'l_gran');")
        assert_lamina_matches_oracle(db_cfg, "SELECT count(*) AS c, sum(id) AS s FROM l_gran", f"SELECT count(*) AS c, sum(id) AS s FROM {sql_ident(sch)}.h", int_cols=("c", "s"))
        run_sql(db_cfg, "TRUNCATE lamina.tables RESTART IDENTITY CASCADE;")


# ===========================================================================
# T2-91 .. T2-96: Bug #16, #18 & General Limits
# ===========================================================================


@register_test(test_id="T2-91", tier=2, bug_ids=("B16",), name="T2_91_drop_first_column", description="ALTER TABLE DROP COLUMN on first column + INSERT + reconcile", requires_extension=False)
def test_t2_91(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="c1 int, c2 text, c3 int", rows_sql="INSERT INTO {heap} VALUES (1, 'a', 10);", prefix="t2_dc1")
    run_sql(cfg, f"ALTER TABLE {sql_ident(sch)}.{sql_ident(h)} DROP COLUMN c1; INSERT INTO {sql_ident(sch)}.{sql_ident(h)} (c2, c3) VALUES ('b', 20);")
    if not ctx.oracle_only:
        run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(l)});")
    assert_lamina_matches_oracle(cfg, f"SELECT c2, c3 FROM {l} ORDER BY c3", f"SELECT c2, c3 FROM {sql_ident(sch)}.{sql_ident(h)} ORDER BY c3", oracle_only=ctx.oracle_only, ordered=True, int_cols=("c3",))


@register_test(test_id="T2-92", tier=2, bug_ids=("B16",), name="T2_92_drop_middle_column", description="ALTER TABLE DROP COLUMN on middle column + INSERT + reconcile", requires_extension=False)
def test_t2_92(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="c1 int, c2 text, c3 int", rows_sql="INSERT INTO {heap} VALUES (1, 'a', 10);", prefix="t2_dc2")
    run_sql(cfg, f"ALTER TABLE {sql_ident(sch)}.{sql_ident(h)} DROP COLUMN c2; INSERT INTO {sql_ident(sch)}.{sql_ident(h)} (c1, c3) VALUES (2, 20);")
    if not ctx.oracle_only:
        run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(l)});")
    assert_lamina_matches_oracle(cfg, f"SELECT c1, c3 FROM {l} ORDER BY c1", f"SELECT c1, c3 FROM {sql_ident(sch)}.{sql_ident(h)} ORDER BY c1", oracle_only=ctx.oracle_only, ordered=True, int_cols=("c1", "c3"))


@register_test(test_id="T2-93", tier=2, bug_ids=("B16",), name="T2_93_drop_last_column", description="ALTER TABLE DROP COLUMN on last column + INSERT + reconcile", requires_extension=False)
def test_t2_93(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="c1 int, c2 text, c3 int", rows_sql="INSERT INTO {heap} VALUES (1, 'a', 10);", prefix="t2_dc3")
    run_sql(cfg, f"ALTER TABLE {sql_ident(sch)}.{sql_ident(h)} DROP COLUMN c3; INSERT INTO {sql_ident(sch)}.{sql_ident(h)} (c1, c2) VALUES (2, 'b');")
    if not ctx.oracle_only:
        run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(l)});")
    assert_lamina_matches_oracle(cfg, f"SELECT c1, c2 FROM {l} ORDER BY c1", f"SELECT c1, c2 FROM {sql_ident(sch)}.{sql_ident(h)} ORDER BY c1", oracle_only=ctx.oracle_only, ordered=True, int_cols=("c1",))


@register_test(test_id="T2-94", tier=2, bug_ids=("B16",), name="T2_94_drop_varchar_column", description="ALTER TABLE DROP COLUMN on varchar(16) column + INSERT + reconcile", requires_extension=False)
def test_t2_94(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(columns_sql="id int, code varchar(16), v double precision", rows_sql="INSERT INTO {heap} VALUES (1, 'ABC', 1.25);", prefix="t2_dc4")
    run_sql(cfg, f"ALTER TABLE {sql_ident(sch)}.{sql_ident(h)} DROP COLUMN code; INSERT INTO {sql_ident(sch)}.{sql_ident(h)} (id, v) VALUES (2, 2.5);")
    if not ctx.oracle_only:
        run_sql(cfg, f"SELECT lamina.reconcile_table({sql_literal(l)});")
    assert_lamina_matches_oracle(cfg, f"SELECT id, v FROM {l} ORDER BY id", f"SELECT id, v FROM {sql_ident(sch)}.{sql_ident(h)} ORDER BY id", oracle_only=ctx.oracle_only, ordered=True, int_cols=("id",), float_cols=("v",))


@register_test(test_id="T2-95", tier=2, bug_ids=("B15",), name="T2_95_scan_select_10000_vs_10001_limit", description="ScanSelect 10,000 rows without LIMIT succeeds; 10,001 rows errors with 10000 row limit", requires_extension=False)
def test_t2_95(ctx: TestContext) -> None:
    cfg, sch, h, l = ctx.setup_converted_table(
        columns_sql="id int",
        rows_sql="INSERT INTO {heap} SELECT g FROM generate_series(1, 10001) AS g;",
        prefix="t2_lim",
    )
    assert_lamina_matches_oracle(
        cfg,
        f"SELECT id FROM {l} WHERE id <= 10000 ORDER BY id",
        f"SELECT id FROM {sql_ident(sch)}.{sql_ident(h)} WHERE id <= 10000 ORDER BY id",
        oracle_only=ctx.oracle_only,
        ordered=True,
        int_cols=("id",),
    )
    if not ctx.oracle_only:
        assert_error(
            cfg,
            f"SELECT q::text FROM lamina.query('SELECT id FROM {l}') AS q;",
            expected_substrings=("10000",),
            context="T2-95 10001 rows limit",
        )


@register_test(test_id="T2-96", tier=2, bug_ids=("B18",), name="T2_96_ingest_csv_tsv_edge_inputs", description="lamina.ingest_csv/tsv absent from pg_proc OR handle empty file / invalid path cleanly")
def test_t2_96(ctx: TestContext) -> None:
    ctx.require_extension("pg_proc / ingest_csv edge check requires pg_lamina")
    ctx.ensure_extension()
    for fn_name in ("ingest_csv", "ingest_tsv"):
        cnt = int(
            query_scalar(
                ctx.cfg,
                "SELECT count(*) FROM pg_catalog.pg_proc p "
                "JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace "
                f"WHERE n.nspname = 'lamina' AND p.proname = {sql_literal(fn_name)};",
            )
        )
        if cnt == 0:
            continue
        # If exposed, invoking with a nonexistent path must error cleanly without crashing backend
        assert_error(
            ctx.cfg,
            f"SELECT lamina.{fn_name}('/nonexistent/pgl_missing.{fn_name[-3:]}', 'bad_dest', NULL, NULL);",
            context=f"T2-96 {fn_name} missing path",
        )
