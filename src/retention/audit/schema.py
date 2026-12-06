"""Decision-audit schema v1 (X3). The only definition in the repo: import it, don't copy it.

See docs/audit-schema.md for the field notes and the invariant.
"""
import pyarrow as pa

SCHEMA_VERSION = "1.0"

AUDIT_SCHEMA = pa.schema([
    pa.field("trace_id", pa.string(), nullable=False),
    pa.field("window_id", pa.int64(), nullable=False),
    pa.field("schema_version", pa.string(), nullable=False),
    pa.field("importance_score", pa.float64(), nullable=True),   # null unless the method ranks by I(t)
    pa.field("reason_codes", pa.list_(pa.string()), nullable=False),
    pa.field("method", pa.string(), nullable=False),
    pa.field("budget", pa.float64(), nullable=False),
    pa.field("seed", pa.int32(), nullable=False),
    pa.field("selected", pa.bool_(), nullable=False),
    pa.field("selection_step", pa.string(), nullable=True),      # which bucket kept it; null if dropped
    pa.field("est_trace_bytes", pa.int64(), nullable=False),
    pa.field("processing_time_ms", pa.float64(), nullable=False),
    pa.field("run_id", pa.string(), nullable=False),
])
AUDIT_COLUMNS = AUDIT_SCHEMA.names
PARTITION_KEYS = ["run_id", "method", "budget", "seed"]

# Raw rows that failed S1 validation (features invalid_rows/), kept per run so the
# audit also accounts for inputs that never became traces.
EXCLUDED_INPUTS_SCHEMA = pa.schema([
    pa.field("traceid", pa.string()),
    pa.field("timestamp", pa.string()),
    pa.field("rpcid", pa.string()),
    pa.field("um", pa.string()),
    pa.field("rpctype", pa.string()),
    pa.field("dm", pa.string()),
    pa.field("interface", pa.string()),
    pa.field("rt", pa.string()),
    pa.field("invalid_reason", pa.string(), nullable=False),
    pa.field("run_id", pa.string(), nullable=False),
])
