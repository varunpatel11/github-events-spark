from __future__ import annotations

import pytest

from gh_events.bots import classify_login
from gh_events.schema import RAW_EVENT_SCHEMA, diff_schema, leaf_types


@pytest.mark.parametrize(
    ("login", "reason"),
    [
        ("dependabot[bot]", "app_suffix"),
        ("github-actions[bot]", "app_suffix"),
        ("k8s-ci-robot", "name_pattern"),
        ("some_org_BOT", "name_pattern"),
        ("bot", "name_pattern"),
        ("abbot", None),  # a surname, not a bot: the pattern needs a separator before "bot"
        ("robotics-fan", None),
        ("octocat", None),
        (None, None),
        ("", None),
    ],
)
def test_classify_login(login, reason):
    assert classify_login(login) == reason


def test_leaf_types_flattens_nested_structs():
    leaves = leaf_types(RAW_EVENT_SCHEMA.jsonValue())
    assert leaves["actor.id"] == "long"
    assert leaves["payload.pull_request.merged_at"] == "timestamp"
    assert leaves["_corrupt_record"] == "string"


def _schema(fields: dict) -> dict:
    def to_field(name, value):
        if isinstance(value, dict):
            return {"name": name, "type": _schema(value), "nullable": True, "metadata": {}}
        return {"name": name, "type": value, "nullable": True, "metadata": {}}

    return {"type": "struct", "fields": [to_field(k, v) for k, v in fields.items()]}


def test_diff_schema_reports_new_missing_and_changed_fields():
    declared = _schema({"id": "string", "actor": {"id": "long", "login": "string"}, "created_at": "timestamp"})
    inferred = _schema(
        {
            "id": "long",  # fine: a string column accepts anything
            "actor": {"id": "string", "avatar_url": "string"},  # id changed type; login missing
            "created_at": "string",  # fine: inference leaves ISO timestamps as strings
            "new_thing": {"x": "long"},
        }
    )
    diff = diff_schema(declared, inferred)
    assert diff["new_top_level"] == ["new_thing"]
    assert diff["missing"] == ["actor.login"]
    # actor.id arriving as a string would make every row corrupt under the declared long type
    assert diff["type_changes"] == [{"field": "actor.id", "declared": "long", "inferred": "string"}]


def test_diff_schema_flags_incompatible_type_change():
    declared = _schema({"payload": {"size": "long"}})
    inferred = _schema({"payload": {"size": "struct_or_array"}})
    assert diff_schema(declared, inferred)["type_changes"] == [
        {"field": "payload.size", "declared": "long", "inferred": "struct_or_array"}
    ]


def test_diff_schema_clean_when_identical():
    schema = RAW_EVENT_SCHEMA.jsonValue()
    assert diff_schema(schema, schema) == {"new_top_level": [], "missing": [], "type_changes": []}
