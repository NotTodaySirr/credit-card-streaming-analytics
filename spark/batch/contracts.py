"""Data contract loaders for Silver and Gold Spark schemas (aligned with S1-02).

Loads `schemas/silver.schema.json` and `schemas/gold.schema.json` directly when
available (e.g. once S1-02 is merged into main or mounted at `/opt/schemas`),
and falls back to the exact canonical S1-02 v1 StructType definitions otherwise.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Iterable

from pyspark.sql.types import StructType

SILVER_COLUMNS = (
    "card",
    "transaction_date",
    "transaction_time",
    "merchant_name",
    "merchant_city",
    "amount_vnd",
)

GOLD_COLUMNS = (
    "period_grain",
    "period_start",
    "merchant_name",
    "total_amount_vnd",
    "transaction_count",
)

CANONICAL_SILVER_SCHEMA_JSON: dict = {
    "type": "struct",
    "fields": [
        {"name": "card", "type": "string", "nullable": False, "metadata": {}},
        {"name": "transaction_date", "type": "string", "nullable": False, "metadata": {}},
        {"name": "transaction_time", "type": "string", "nullable": False, "metadata": {}},
        {"name": "merchant_name", "type": "string", "nullable": False, "metadata": {}},
        {"name": "merchant_city", "type": "string", "nullable": False, "metadata": {}},
        {"name": "amount_vnd", "type": "decimal(28,0)", "nullable": False, "metadata": {}},
    ],
}

CANONICAL_GOLD_SCHEMA_JSON: dict = {
    "type": "struct",
    "fields": [
        {"name": "period_grain", "type": "string", "nullable": False, "metadata": {}},
        {"name": "period_start", "type": "date", "nullable": False, "metadata": {}},
        {"name": "merchant_name", "type": "string", "nullable": False, "metadata": {}},
        {"name": "total_amount_vnd", "type": "decimal(38,0)", "nullable": False, "metadata": {}},
        {"name": "transaction_count", "type": "long", "nullable": False, "metadata": {}},
    ],
}

_FALLBACK_SCHEMAS = {
    "silver": CANONICAL_SILVER_SCHEMA_JSON,
    "gold": CANONICAL_GOLD_SCHEMA_JSON,
}


def _candidate_schema_dirs(schema_dir: str | None) -> Iterable[Path]:
    if schema_dir:
        yield Path(schema_dir)
    # Docker mount configured in docker-compose.yml (Spark & Airflow containers)
    yield Path("/opt/schemas")
    yield Path("/opt/project/schemas")
    # Repository-relative schemas/ directory (spark/batch/contracts.py -> repo root)
    yield Path(__file__).resolve().parents[2] / "schemas"


def load_contract_schema(
    name: str, schema_dir: str | None = None
) -> tuple[StructType, str]:
    """Load Spark StructType for 'silver' or 'gold', returning (schema, source)."""
    if name not in _FALLBACK_SCHEMAS:
        raise ValueError(f"Unsupported contract schema '{name}'. Expected 'silver' or 'gold'.")

    filename = f"{name}.schema.json"
    for directory in _candidate_schema_dirs(schema_dir):
        candidate = directory / filename
        if candidate.is_file():
            payload = json.loads(candidate.read_text(encoding="utf-8"))
            return StructType.fromJson(payload), str(candidate)

    return StructType.fromJson(_FALLBACK_SCHEMAS[name]), f"canonical_s1_02_fallback:{name}"
