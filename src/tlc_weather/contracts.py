"""Schema contracts: expected columns per feed, checked against a file's actual schema.

Types are families, not exact DuckDB types, because TLC drifts physical types across
years (e.g. passenger_count DOUBLE vs BIGINT). Column names match case-insensitively,
plus any listed aliases.
"""

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

_FAMILY_PATTERNS: dict[str, re.Pattern[str]] = {
    "int": re.compile(r"^U?(TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT)$"),
    "float": re.compile(r"^(FLOAT|DOUBLE|DECIMAL(\(\d+,\s*\d+\))?)$"),
    # Naive only: CAST(TIMESTAMPTZ AS TIMESTAMP) uses the session TimeZone, so a tz-aware
    # file would load different values on different machines. Fail it loudly instead.
    "timestamp": re.compile(r"^TIMESTAMP(_S|_MS|_NS)?$"),
    "string": re.compile(r"^VARCHAR$"),
}
TYPES = frozenset({*_FAMILY_PATTERNS, "number"})
# DuckDB's type for a parquet column with no values at all (e.g. green ehail_fee 2020-2022).
# Fine for an optional column (it casts to NULL); a required one is still an error.
ALL_NULL = '"NULL"'


def type_matches(family: str, duck_type: str) -> bool:
    if family == "number":
        return type_matches("int", duck_type) or type_matches("float", duck_type)
    return bool(_FAMILY_PATTERNS[family].match(duck_type.upper()))


@dataclass(frozen=True)
class ColumnSpec:
    type: str
    required: bool = False
    aliases: tuple[str, ...] = ()


@dataclass(frozen=True)
class Contract:
    feed: str
    columns: dict[str, ColumnSpec]


@dataclass
class SchemaCheck:
    mapping: dict[str, str] = field(default_factory=dict)  # canonical -> source column
    unknown: list[str] = field(default_factory=list)  # source columns not in contract
    errors: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors


def load_contract(path: Path) -> Contract:
    raw = yaml.safe_load(path.read_text())
    columns: dict[str, ColumnSpec] = {}
    for name, spec in raw["columns"].items():
        if spec["type"] not in TYPES:
            raise ValueError(f"{path.name}: {name}: unknown type {spec['type']!r}")
        columns[name] = ColumnSpec(
            type=spec["type"],
            required=bool(spec.get("required", False)),
            aliases=tuple(spec.get("aliases", ())),
        )
    return Contract(feed=raw["feed"], columns=columns)


def check_schema(contract: Contract, actual: dict[str, str]) -> SchemaCheck:
    """Compare actual {column: duckdb_type} to the contract."""
    by_lower = {col.lower(): col for col in actual}
    result = SchemaCheck()
    for name, spec in contract.columns.items():
        source = next(
            (by_lower[c.lower()] for c in (name, *spec.aliases) if c.lower() in by_lower),
            None,
        )
        if source is None:
            if spec.required:
                result.errors.append(f"missing required column: {name}")
            continue
        result.mapping[name] = source
        if actual[source] == ALL_NULL and not spec.required:
            continue
        if not type_matches(spec.type, actual[source]):
            result.errors.append(f"{name}: expected {spec.type}, got {actual[source]}")
    matched = set(result.mapping.values())
    result.unknown = [col for col in actual if col not in matched]
    return result
