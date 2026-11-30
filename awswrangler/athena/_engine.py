"""Amazon Athena engine detection."""

from __future__ import annotations

from typing import Any

_DUCKDB_ENGINE_NAME: str = "DuckDB"


def _is_duckdb_engine(engine_version: Any) -> bool:
    """Return True if an Athena ``EngineVersion`` structure refers to the Athena DuckDB engine."""
    if not engine_version:
        return False
    name = engine_version.get("EffectiveEngineVersion") or engine_version.get("SelectedEngineVersion") or ""
    return str(name).strip().lower() == _DUCKDB_ENGINE_NAME.lower()
