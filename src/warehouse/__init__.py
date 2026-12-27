"""Role 2: Idempotent PostgreSQL / Supabase Warehouse Loader."""

from .postgres_loader import (
    apply_schema,
    get_connection,
    load_pipeline_outputs,
    verify_warehouse_integrity,
)

__all__ = [
    "apply_schema",
    "get_connection",
    "load_pipeline_outputs",
    "verify_warehouse_integrity",
]
