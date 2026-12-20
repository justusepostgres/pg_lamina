"""Test registration, metadata, filtering, and result types for pg_lamina Verus E2E tests."""
from __future__ import annotations

from dataclasses import dataclass
import re
import fnmatch
from typing import TYPE_CHECKING, Callable, Sequence

if TYPE_CHECKING:
    from .isolation import VerusTestContext


FEATURES: dict[str, str] = {
    "F1": "Standalone lamina_core crate & Cargo workspace",
    "F2": "pg_lamina integration & zero runtime overhead",
    "F3": "Pinned Verus toolchain & CI verification job",
    "F4": "Varint LEB128 & offset decoding + StringArray unsafe safety",
    "F5": "BlockPacker / MarkEntry framing & null bitmaps",
    "F6": "PrimaryKeyIndex::encode / decode corruption resilience",
    "F7": "Prefix-truncated StringZoneMap pruning soundness",
    "F8": "Sparse PrimaryKeyIndex::range_for_prefix & cmp_asc_nulls_last",
    "F9": "Trigram Bloom filter soundness & bounds",
    "F10": "Zone-map 0-data-read aggregate fast path & F64 NaN fix",
    "F11": "ColAggState::merge parallel reduction algebra",
    "F12": "RLE / fast scans & from_utf8_unchecked UTF-8 safety",
    "F13": "Reconciliation & transactional part-lifecycle protocol",
}

_FEATURE_RE = re.compile(r"F0*([1-9][0-9]*)")


def sorted_features() -> list[str]:
    """Return canonical feature IDs sorted numerically (F1..F13)."""
    return sorted(FEATURES.keys(), key=lambda f: int(f[1:]))


def normalize_feature(feature: str) -> str:
    """Normalize feature inputs like 'F01' or 'f1' into canonical 'F1'..'F13'."""
    cleaned = feature.strip().upper()
    m = _FEATURE_RE.fullmatch(cleaned)
    if not m:
        raise ValueError(
            f"Unknown feature {feature!r}. Valid: {', '.join(sorted_features())}"
        )
    norm = f"F{int(m.group(1))}"
    if norm not in FEATURES:
        raise ValueError(
            f"Unknown feature {feature!r}. Valid: {', '.join(sorted_features())}"
        )
    return norm


class SkipTest(Exception):
    """Raised by a test when a prerequisite is unavailable."""


@dataclass(frozen=True)
class TestCase:
    id: str
    tier: int
    feature: str
    description: str
    fn: Callable[[VerusTestContext], None]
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
            norm_feat = normalize_feature(feature)
            if self.feature != norm_feat and norm_feat not in self.related_features:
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
    ) -> Callable[[Callable[[VerusTestContext], None]], Callable[[VerusTestContext], None]]:
        if tier not in (1, 2, 3, 4):
            raise ValueError(f"Invalid tier {tier!r} for {id}")
        norm_feat = normalize_feature(feature)
        norm_related = tuple(normalize_feature(rf) for rf in related_features)
        if id in self._ids:
            raise ValueError(f"Duplicate test id {id!r}")

        def decorator(
            fn: Callable[[VerusTestContext], None],
        ) -> Callable[[VerusTestContext], None]:
            self._ids.add(id)
            self._cases.append(
                TestCase(
                    id=id,
                    tier=tier,
                    feature=norm_feat,
                    description=description,
                    fn=fn,
                    tags=tuple(tags),
                    related_features=norm_related,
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
            f: {1: 0, 2: 0, 3: 0, 4: 0} for f in sorted_features()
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
