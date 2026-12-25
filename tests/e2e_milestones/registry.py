"""Test registration, feature metadata (F1..F11), auto-discovery, and coverage checks."""
from __future__ import annotations

from dataclasses import dataclass
import fnmatch
import importlib
from pathlib import Path
import re
from typing import Any, Callable, Iterable, Sequence


FEATURES: dict[str, str] = {
    "F1": "Rebase onto origin/main (ClickHouse vs Postgres SQL dialect)",
    "F2": "Regression baseline (generic expressions, NaN/Inf/-0.0, bpchar/varchar, reconcile)",
    "F3": "Hash JOIN (INNER & LEFT, NULL/unmatched/multi-match keys, aliases, pushdown)",
    "F4": "Window functions (OVER PARTITION/ORDER/frames, named windows, ranking/value/agg)",
    "F5": "WITH TOTALS & ROLLUP (GROUP BY ROLLUP, WITH ROLLUP, ClickHouse WITH TOTALS)",
    "F6": "EXPLAIN observability (fast_path/metadata_only/generic, granules_pruned/scanned)",
    "F7": "generic Top-K & memory cap (streaming Top-K, early LIMIT, generic_max_memory_mb)",
    "F8": "Typed SQL & BI compatibility (lamina_fdw FOREIGN TABLE, real PG types)",
    "F9": "Non-superuser role support (NOSUPERUSER GRANT USAGE/SELECT, SecCtxGuard)",
    "F10": "Partitions & lifecycle ops (set_partition_by, pruning, drop/detach/truncate/compact)",
    "F11": "Incremental rollups & projections (create/list/refresh/drop, incremental maintenance & rewrite)",
}

_FEATURE_RE = re.compile(r"F0*([1-9][0-9]*)")


def sorted_features() -> list[str]:
    """Return canonical feature IDs sorted numerically (F1..F11)."""
    return sorted(FEATURES.keys(), key=lambda f: int(f[1:]))


def normalize_feature(feature_id: str) -> str:
    """Normalize feature inputs such as 'F01' or 'f1' into 'F1'..'F11'."""
    cleaned = feature_id.strip().upper()
    m = _FEATURE_RE.fullmatch(cleaned)
    if not m:
        raise ValueError(
            f"Unknown feature {feature_id!r}. Valid: {', '.join(sorted_features())}"
        )
    norm = f"F{int(m.group(1))}"
    if norm not in FEATURES:
        raise ValueError(
            f"Unknown feature {feature_id!r}. Valid: {', '.join(sorted_features())}"
        )
    return norm


class TestSkip(Exception):
    """Raised cleanly when a test cannot execute under current prerequisites."""


SkipTest = TestSkip


@dataclass(frozen=True)
class TestCaseEntry:
    test_id: str
    tier: int
    feature: str
    related_features: tuple[str, ...]
    name: str
    description: str
    fn: Callable[[Any], None]
    module: str
    tags: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.tier not in (1, 2, 3, 4):
            raise ValueError(f"Invalid tier {self.tier!r} for {self.test_id}")
        norm_primary = normalize_feature(self.feature)
        object.__setattr__(self, "feature", norm_primary)
        norm_rel = tuple(normalize_feature(f) for f in self.related_features)
        object.__setattr__(self, "related_features", norm_rel)

    @property
    def all_features(self) -> tuple[str, ...]:
        seen = [self.feature]
        for rf in self.related_features:
            if rf not in seen:
                seen.append(rf)
        return tuple(seen)

    def matches_filter(
        self,
        *,
        tiers: Iterable[int] | None = None,
        features: Iterable[str] | None = None,
        pattern: str | None = None,
    ) -> bool:
        if tiers is not None:
            tier_set = set(tiers)
            if self.tier not in tier_set:
                return False
        if features is not None:
            feat_set = {normalize_feature(f) for f in features}
            if not (feat_set & set(self.all_features)):
                return False
        if pattern is not None:
            pat = pattern.lower()
            if not (
                pat in self.test_id.lower()
                or pat in self.name.lower()
                or pat in self.description.lower()
                or fnmatch.fnmatch(self.test_id.lower(), pat)
                or fnmatch.fnmatch(self.name.lower(), pat)
            ):
                return False
        return True


@dataclass
class TestResult:
    test_id: str
    tier: int
    feature: str
    related_features: list[str]
    name: str
    status: str  # "PASS" | "FAIL" | "SKIP"
    elapsed_s: float
    message: str = ""


class TestRegistry:
    """Global or per-test in-memory registry for 4-tier milestone E2E tests."""

    def __init__(self) -> None:
        self._cases: dict[str, TestCaseEntry] = {}

    def clear(self) -> None:
        self._cases.clear()

    def register(self, entry: TestCaseEntry) -> TestCaseEntry:
        if entry.test_id in self._cases:
            raise ValueError(f"Duplicate test_id {entry.test_id!r}")
        self._cases[entry.test_id] = entry
        return entry

    def register_fn(
        self,
        fn: Callable[[Any], None],
        *,
        tier_level: int,
        features: Sequence[str],
        test_id: str | None = None,
        name: str | None = None,
        description: str | None = None,
        tags: Sequence[str] = (),
    ) -> TestCaseEntry:
        if not features:
            raise ValueError("At least one feature ID is required")
        norm_feats = [normalize_feature(f) for f in features]
        primary = norm_feats[0]
        related = tuple(f for f in norm_feats[1:] if f != primary)
        resolved_id = test_id or getattr(fn, "_e2e_test_id", None) or fn.__name__
        resolved_name = name or getattr(fn, "_e2e_name", None) or fn.__name__
        doc = (fn.__doc__ or "").strip().splitlines()[0].strip() if fn.__doc__ else ""
        resolved_desc = description or getattr(fn, "_e2e_description", None) or doc or resolved_name
        resolved_tags = tuple(tags or getattr(fn, "_e2e_tags", ()))
        entry = TestCaseEntry(
            test_id=resolved_id,
            tier=tier_level,
            feature=primary,
            related_features=related,
            name=resolved_name,
            description=resolved_desc,
            fn=fn,
            module=fn.__module__,
            tags=resolved_tags,
        )
        return self.register(entry)

    @property
    def cases(self) -> list[TestCaseEntry]:
        return sorted(
            self._cases.values(),
            key=lambda c: (c.tier, int(c.feature[1:]), c.module, c.test_id),
        )

    def filter(
        self,
        *,
        tier: int | Iterable[int] | None = None,
        feature: str | Iterable[str] | None = None,
        pattern: str | None = None,
    ) -> list[TestCaseEntry]:
        tiers: Iterable[int] | None
        if tier is None:
            tiers = None
        elif isinstance(tier, int):
            tiers = (tier,)
        else:
            tiers = tuple(tier)

        features: Iterable[str] | None
        if feature is None:
            features = None
        elif isinstance(feature, str):
            features = (feature,)
        else:
            features = tuple(feature)

        return [
            c
            for c in self.cases
            if c.matches_filter(tiers=tiers, features=features, pattern=pattern)
        ]

    def summary_counts(self, cases: Sequence[TestCaseEntry] | None = None) -> dict[str, Any]:
        target = list(cases) if cases is not None else self.cases
        by_tier: dict[int, int] = {1: 0, 2: 0, 3: 0, 4: 0}
        by_feature_tier: dict[str, dict[int, int]] = {
            f: {1: 0, 2: 0, 3: 0, 4: 0} for f in sorted_features()
        }
        for c in target:
            by_tier[c.tier] += 1
            by_feature_tier[c.feature][c.tier] += 1
            if c.tier in (3, 4):
                for rf in c.related_features:
                    if rf != c.feature:
                        by_feature_tier[rf][c.tier] += 1
        return {
            "total": len(target),
            "by_tier": by_tier,
            "by_feature_tier": by_feature_tier,
            "feature_count": len(FEATURES),
        }


REGISTRY = TestRegistry()


def _maybe_register(fn: Callable[[Any], None], target_registry: TestRegistry | None = None) -> None:
    reg = target_registry or getattr(fn, "_e2e_registry", None) or REGISTRY
    tier_level = getattr(fn, "_e2e_tier", None)
    features = getattr(fn, "_e2e_features", None)
    if tier_level is not None and features is not None:
        if getattr(fn, "_e2e_registered", False):
            return
        reg.register_fn(
            fn,
            tier_level=tier_level,
            features=features,
            test_id=getattr(fn, "_e2e_test_id", None),
            name=getattr(fn, "_e2e_name", None),
            description=getattr(fn, "_e2e_description", None),
            tags=getattr(fn, "_e2e_tags", ()),
        )
        setattr(fn, "_e2e_registered", True)


def tier(
    level: int,
    *,
    registry: TestRegistry | None = None,
) -> Callable[[Callable[[Any], None]], Callable[[Any], None]]:
    """Decorator assigning tier (1..4); works above or below @feature(...)."""
    if level not in (1, 2, 3, 4):
        raise ValueError(f"Invalid tier level {level!r}; expected 1, 2, 3, or 4")

    def _decorator(fn: Callable[[Any], None]) -> Callable[[Any], None]:
        setattr(fn, "_e2e_tier", level)
        if registry is not None:
            setattr(fn, "_e2e_registry", registry)
        _maybe_register(fn, registry)
        return fn

    return _decorator


def feature(
    *features: str,
    test_id: str | None = None,
    name: str | None = None,
    description: str | None = None,
    tags: Sequence[str] = (),
    registry: TestRegistry | None = None,
) -> Callable[[Callable[[Any], None]], Callable[[Any], None]]:
    """Decorator assigning feature IDs ('F1'..'F11'); works above or below @tier(...)."""
    if not features:
        raise ValueError("@feature requires at least one feature ID (F1..F11)")
    norm_features = tuple(normalize_feature(f) for f in features)

    def _decorator(fn: Callable[[Any], None]) -> Callable[[Any], None]:
        setattr(fn, "_e2e_features", norm_features)
        if test_id is not None:
            setattr(fn, "_e2e_test_id", test_id)
        if name is not None:
            setattr(fn, "_e2e_name", name)
        if description is not None:
            setattr(fn, "_e2e_description", description)
        if tags:
            setattr(fn, "_e2e_tags", tuple(tags))
        if registry is not None:
            setattr(fn, "_e2e_registry", registry)
        _maybe_register(fn, registry)
        return fn

    return _decorator


def register_test(
    *,
    tier: int,
    feature: str | Sequence[str],
    test_id: str | None = None,
    name: str | None = None,
    description: str | None = None,
    related_features: Sequence[str] = (),
    tags: Sequence[str] = (),
    registry: TestRegistry | None = None,
) -> Callable[[Callable[[Any], None]], Callable[[Any], None]]:
    """Single-decorator test registration helper."""
    if tier not in (1, 2, 3, 4):
        raise ValueError(f"Invalid tier {tier!r}; expected 1, 2, 3, or 4")
    feat_list = [feature] if isinstance(feature, str) else list(feature)
    feat_list.extend(related_features)
    if not feat_list:
        raise ValueError("register_test requires at least one feature")
    norm_features = tuple(normalize_feature(f) for f in feat_list)
    reg = registry or REGISTRY

    def _decorator(fn: Callable[[Any], None]) -> Callable[[Any], None]:
        reg.register_fn(
            fn,
            tier_level=tier,
            features=norm_features,
            test_id=test_id,
            name=name,
            description=description,
            tags=tags,
        )
        return fn

    return _decorator


def discover_tests(
    *,
    tier: int | Iterable[int] | None = None,
    feature: str | Iterable[str] | None = None,
    pattern: str | None = None,
    package_dir: Path | None = None,
    package_name: str = "tests.e2e_milestones",
    registry: TestRegistry | None = None,
) -> list[TestCaseEntry]:
    """Auto-discover all test_*.py modules (excluding test_self_test.py) and return sorted entries."""
    base_dir = package_dir if package_dir is not None else Path(__file__).resolve().parent
    reg = registry or REGISTRY

    module_files = sorted(
        p for p in base_dir.glob("test_*.py") if p.name != "test_self_test.py"
    )
    for mod_path in module_files:
        importlib.import_module(f"{package_name}.{mod_path.stem}")

    return reg.filter(tier=tier, feature=feature, pattern=pattern)


def validate_coverage(
    cases: Sequence[TestCaseEntry],
    *,
    min_t1_per_feature: int = 5,
    min_t2_per_feature: int = 5,
    min_t3: int = 11,
    min_t4: int = 6,
) -> list[str]:
    """Return human-readable coverage threshold violations (empty list means compliant)."""
    t1_counts: dict[str, int] = {f: 0 for f in sorted_features()}
    t2_counts: dict[str, int] = {f: 0 for f in sorted_features()}
    t3_total = 0
    t4_total = 0

    for c in cases:
        if c.tier == 1:
            t1_counts[c.feature] = t1_counts.get(c.feature, 0) + 1
        elif c.tier == 2:
            t2_counts[c.feature] = t2_counts.get(c.feature, 0) + 1
        elif c.tier == 3:
            t3_total += 1
        elif c.tier == 4:
            t4_total += 1

    violations: list[str] = []
    for feat in sorted_features():
        if t1_counts[feat] < min_t1_per_feature:
            violations.append(
                f"{feat} Tier 1 count {t1_counts[feat]} < required {min_t1_per_feature}"
            )
        if t2_counts[feat] < min_t2_per_feature:
            violations.append(
                f"{feat} Tier 2 count {t2_counts[feat]} < required {min_t2_per_feature}"
            )

    if t3_total < min_t3:
        violations.append(f"Tier 3 total count {t3_total} < required {min_t3}")
    if t4_total < min_t4:
        violations.append(f"Tier 4 total count {t4_total} < required {min_t4}")

    return violations


def assert_coverage_thresholds(
    cases: Sequence[TestCaseEntry],
    *,
    min_t1_per_feature: int = 5,
    min_t2_per_feature: int = 5,
    min_t3: int = 11,
    min_t4: int = 6,
) -> None:
    """Raise AssertionError if discovered tests fail coverage thresholds."""
    violations = validate_coverage(
        cases,
        min_t1_per_feature=min_t1_per_feature,
        min_t2_per_feature=min_t2_per_feature,
        min_t3=min_t3,
        min_t4=min_t4,
    )
    if violations:
        raise AssertionError("Coverage threshold violations:\n  - " + "\n  - ".join(violations))
