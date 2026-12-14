"""Explicit schema for GH Archive events, and a schema-drift diff.

Reading JSON with an explicit schema instead of inference does three things:
- it skips the inference pass (a full extra read of tens of GB of gzip),
- it pins column types, so a field that changes type in one hour cannot change the table type,
- unknown fields are dropped and missing fields become null, so drift never fails the load silently;
  `diff_schema` reports it instead.

The drift diff works on `StructType.jsonValue()` dicts, so it needs no running Spark.
"""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CORRUPT_COLUMN = "_corrupt_record"

_PULL_REQUEST = StructType(
    [
        StructField("id", LongType()),
        StructField("number", LongType()),
        StructField("state", StringType()),
        StructField("merged", BooleanType()),
        StructField("created_at", TimestampType()),
        StructField("merged_at", TimestampType()),
        StructField("closed_at", TimestampType()),
        StructField("additions", LongType()),
        StructField("deletions", LongType()),
        StructField("changed_files", LongType()),
        StructField("commits", LongType()),
    ]
)

_PAYLOAD = StructType(
    [
        StructField("action", StringType()),
        StructField("ref", StringType()),
        StructField("ref_type", StringType()),
        StructField("push_id", LongType()),
        StructField("size", LongType()),
        StructField("distinct_size", LongType()),
        StructField("number", LongType()),
        StructField("pull_request", _PULL_REQUEST),
        StructField("forkee", StructType([StructField("id", LongType()), StructField("full_name", StringType())])),
        StructField("issue", StructType([StructField("id", LongType()), StructField("number", LongType())])),
        StructField("release", StructType([StructField("id", LongType()), StructField("tag_name", StringType())])),
    ]
)

# `id` stays a string here, as GH Archive ships it; silver casts it with try_cast so one bad id
# becomes a null that a data-quality check catches, instead of an exception mid-job.
RAW_EVENT_SCHEMA = StructType(
    [
        StructField("id", StringType()),
        StructField("type", StringType()),
        StructField(
            "actor",
            StructType(
                [
                    StructField("id", LongType()),
                    StructField("login", StringType()),
                    StructField("display_login", StringType()),
                ]
            ),
        ),
        StructField("repo", StructType([StructField("id", LongType()), StructField("name", StringType())])),
        StructField("org", StructType([StructField("id", LongType()), StructField("login", StringType())])),
        StructField("public", BooleanType()),
        StructField("created_at", TimestampType()),
        StructField("payload", _PAYLOAD),
        StructField(CORRUPT_COLUMN, StringType()),
    ]
)


def leaf_types(schema_json: dict, prefix: str = "") -> dict[str, str]:
    """Flatten a `StructType.jsonValue()` dict into {"a.b.c": "long", ...}. Arrays are leaves."""
    out: dict[str, str] = {}
    for field in schema_json.get("fields", []):
        path = f"{prefix}{field['name']}"
        ftype = field["type"]
        if isinstance(ftype, dict) and ftype.get("type") == "struct":
            out.update(leaf_types(ftype, prefix=f"{path}."))
        elif isinstance(ftype, dict):
            out[path] = ftype.get("type", "complex")
        else:
            out[path] = ftype
    return out


# Inference leaves ISO timestamps as strings (timestamp inference is off by default): not drift.
# The probe infers with dropFieldIfAllNull, so an always-null field shows up as missing rather
# than as a spurious string.
_COMPATIBLE = {("timestamp", "string")}


def diff_schema(declared: dict, inferred: dict) -> dict:
    """Compare the declared schema with one inferred from a sample of raw data.

    Returns
    - new_top_level: top-level fields the source now sends that the declared schema drops,
    - missing: declared leaves never seen in the sample (removed upstream, or just rare),
    - type_changes: declared leaves whose inferred type is incompatible with the declared one.
    Nested payload fields we never declared are expected (GH Archive payloads are wide) and ignored.
    """
    declared_leaves = {k: v for k, v in leaf_types(declared).items() if k != CORRUPT_COLUMN}
    inferred_leaves = leaf_types(inferred)
    declared_top = {path.split(".")[0] for path in declared_leaves}
    inferred_top = {path.split(".")[0] for path in inferred_leaves} - {CORRUPT_COLUMN}

    missing = sorted(p for p in declared_leaves if p not in inferred_leaves)
    type_changes = []
    for path, declared_type in sorted(declared_leaves.items()):
        seen = inferred_leaves.get(path)
        if seen is None or seen == declared_type or (declared_type, seen) in _COMPATIBLE:
            continue
        if declared_type == "string":  # the JSON reader renders any value as text into a string column
            continue
        type_changes.append({"field": path, "declared": declared_type, "inferred": seen})
    return {
        "new_top_level": sorted(inferred_top - declared_top),
        "missing": missing,
        "type_changes": type_changes,
    }
