"""Test registration, metadata, filtering, and result types for pg_lamina E2E tests."""
from __future__ import annotations

from dataclasses import dataclass, field
import fnmatch
from typing import Callable, Iterable, Sequence

from .isolation import TestContext


FEATURES: dict[str, str] = {
    "F01": "convert_table Core Conversion & Supported Types",
    "F02": "convert_table_sorted & Stored Ordering (use_file_ordering)",
    "F03": "append_table Core, Cleanup (drop/truncate/keep) & FOR UPDATE",
    "F04": "append_table Schema Validation & Error Atomicity",
    "F05": "compact_table Global Sort, 131072 Merge & Summary Rebuild",
    "F06": "Heap Table Preservation on Conversion",
    "F07": "Hybrid / Automatic Ingestion (attach/detach/flush/ingest_batch_rows)",
    "F08": "query / profile_query Parity & Summary Fast Paths (FQC2/IFN1/LAMSTR01)",
    "F09": "Derived Columns (regexp_replace_columns, byte_length_columns)",
    "F10": "Extension Lifecycle (0.3.0 install, 0.2.0->0.3.0, pg_dump/pg_restore)",
    "F11": "131072 Segment Boundaries & Edge Types (NaN, NULL, char(N), overlaps)",
}


class SkipTest(Exception):
    """Raised by a test when a prerequisite (e.g. 0.2.0 upgrade script) is unavailable."""


@dataclass(frozen=True)
class TestCase:
    id: str
    tier: int
    feature: str
    description: str
    fn: Callable[[TestContext], None]
    tags: tuple[str, ...] = ()
    related_features: tuple[str, ...] = ()

    def matches_filter(
        self,
        *,
        tier: int | None = None,
        feature: str | None = None,
        pattern: str | None = None,
    ) -> bool:
        if tier is not None and self.tier != tier:
            return False
        if feature is not None:
            feat_upper = feature.upper()
            if self.feature != feat_upper and feat_upper not in self.related_features:
                return False
        if pattern is not None:
            pat_lower = pattern.lower()
            id_lower = self.id.lower()
            if not (fnmatch.fnmatch(id_lower, pat_lower) or pat_lower in id_lower):
                return False
        return True


@dataclass
class TestResult:
    id: str
    tier: int
    feature: str
    status: str  # "PASS" | "FAIL" | "SKIP"
    duration_s: float
    message: str = ""


class TestRegistry:
    """In-memory registry collecting all 4 tiers of E2E tests."""

    def __init__(self) -> None:
        self._cases: list[TestCase] = []
        self._ids: set[str] = set()

    def register(
        self,
        *,
        id: str,
        tier: int,
        feature: str,
        description: str,
        tags: Sequence[str] = (),
        related_features: Sequence[str] = (),
    ) -> Callable[[Callable[[TestContext], None]], Callable[[TestContext], None]]:
        if tier not in (1, 2, 3, 4):
            raise ValueError(f"Invalid tier {tier!r} for {id}")
        feat_upper = feature.upper()
        if feat_upper not in FEATURES:
            raise ValueError(f"Unknown feature {feature!r} for {id}")
        if id in self._ids:
            raise ValueError(f"Duplicate test id {id!r}")

        def decorator(fn: Callable[[TestContext], None]) -> Callable[[TestContext], None]:
            self._ids.add(id)
            self._cases.append(
                TestCase(
                    id=id,
                    tier=tier,
                    feature=feat_upper,
                    description=description,
                    fn=fn,
                    tags=tuple(tags),
                    related_features=tuple(f.upper() for f in related_features),
                )
            )
            return fn

        return decorator

    @property
    def cases(self) -> list[TestCase]:
        return list(self._cases)

    def filter(
        self,
        *,
        tier: int | None = None,
        feature: str | None = None,
        pattern: str | None = None,
    ) -> list[TestCase]:
        return [
            tc
            for tc in self._cases
            if tc.matches_filter(tier=tier, feature=feature, pattern=pattern)
        ]

    def summary_counts(self) -> dict[str, object]:
        by_tier: dict[int, int] = {1: 0, 2: 0, 3: 0, 4: 0}
        by_feature_tier: dict[str, dict[int, int]] = {
            f: {1: 0, 2: 0, 3: 0, 4: 0} for f in FEATURES
        }
        for tc in self._cases:
            by_tier[tc.tier] += 1
            by_feature_tier[tc.feature][tc.tier] += 1
            for rf in tc.related_features:
                if rf != tc.feature and tc.tier in (3, 4):
                    by_feature_tier[rf][tc.tier] += 1
        return {
            "total": len(self._cases),
            "by_tier": by_tier,
            "by_feature_tier": by_feature_tier,
            "feature_count": len(FEATURES),
        }


REGISTRY = TestRegistry()
test_case = REGISTRY.register
