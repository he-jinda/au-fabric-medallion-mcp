"""Consistency tests for the Silver data contract (`src/quality/contracts.py`).

They check that the contract agrees with itself, with the Bronze extractors and
with the documented rules. Pipeline behaviour is covered by the acceptance tests.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from src.ingestion.base_extractor import BaseExtractor
from src.ingestion.open_meteo_extractor import (
    RAW_OPEN_METEO_COLUMNS,
    SYDNEY_CORRIDORS,
    OpenMeteoExtractor,
)
from src.ingestion.tfnsw_hazards_extractor import (
    RAW_TFNSW_HAZARDS_COLUMNS,
    TfNSWHazardsExtractor,
)
from src.ingestion.tfnsw_static_stops_extractor import TfNSWStaticStopsExtractor
from src.ingestion.tfnsw_trains_extractor import (
    RAW_TFNSW_TRAINS_COLUMNS,
    TfNSWTrainsExtractor,
)
from src.quality import contracts as c

REPO_ROOT = Path(__file__).resolve().parents[1]

BRONZE_COLUMNS = {
    c.RAW_WEATHER: set(RAW_OPEN_METEO_COLUMNS),
    c.RAW_TRAINS: set(RAW_TFNSW_TRAINS_COLUMNS),
    c.RAW_HAZARDS: set(RAW_TFNSW_HAZARDS_COLUMNS),
}
DERIVED_COLUMNS = {
    c.RAW_WEATHER: {"is_forecast"},
    c.RAW_TRAINS: {"service_date"},
    c.RAW_HAZARDS: set(),
}
ALL_SCHEMAS = {
    **{s.silver_table: s.columns for s in c.SOURCES},
    c.SILVER_QUARANTINE: c.QUARANTINE_COLUMNS,
    c.AUDIT_PIPELINE_RUNS: c.AUDIT_COLUMNS,
}


def test_table_names_match_the_extractors() -> None:
    assert c.RAW_WEATHER == OpenMeteoExtractor.table_name
    assert c.RAW_TRAINS == TfNSWTrainsExtractor.table_name
    assert c.RAW_HAZARDS == TfNSWHazardsExtractor.table_name
    assert c.RAW_STATIC_STOPS == TfNSWStaticStopsExtractor.table_name


@pytest.mark.parametrize("source", c.SOURCES, ids=lambda s: s.silver_table)
def test_silver_columns_exist_in_bronze_or_are_derived(
    source: c.SourceContract,
) -> None:
    names = {col.name for col in source.columns}
    missing = names - BRONZE_COLUMNS[source.bronze_table]
    assert missing == DERIVED_COLUMNS[source.bronze_table]


@pytest.mark.parametrize("source", c.SOURCES, ids=lambda s: s.silver_table)
def test_merge_keys_are_not_null_and_duplicate_rule_is_last(
    source: c.SourceContract,
) -> None:
    nullable = {col.name: col.nullable for col in source.columns}
    assert [nullable[key] for key in source.merge_key] == [False] * len(
        source.merge_key
    )
    assert source.rules[-1].rule_id.endswith("_DUPLICATE_IN_BATCH")


def test_quarantine_and_audit_keys_are_not_null() -> None:
    for columns, key in (
        (c.QUARANTINE_COLUMNS, c.QUARANTINE_ROW_KEY),
        (c.AUDIT_COLUMNS, c.BATCH_REPLACE_KEY),
    ):
        nullable = {col.name: col.nullable for col in columns}
        assert not any(nullable[name] for name in key)


@pytest.mark.parametrize("table", ALL_SCHEMAS)
def test_schemas_have_unique_columns_and_utc_timestamps(table: str) -> None:
    columns = ALL_SCHEMAS[table]
    assert len({col.name for col in columns}) == len(columns)
    for col in columns:
        is_utc_column = col.name.endswith("_utc")
        assert is_utc_column == (col.sql_type == c.TIMESTAMP_TYPE), col.name


def test_columns_the_feed_never_sends_are_not_required() -> None:
    never_sent = set(c.TRAIN_COLUMNS_NEVER_SENT)
    assert never_sent <= BRONZE_COLUMNS[c.RAW_TRAINS]
    assert never_sent.isdisjoint(col.name for col in c.SILVER_TRAIN_COLUMNS)
    assert set(c.TRAIN_STOP_LEVEL_COLUMNS) <= BRONZE_COLUMNS[c.RAW_TRAINS]


def test_rule_ids_are_unique_and_cover_the_documented_rules() -> None:
    rule_ids = [rule.rule_id for source in c.SOURCES for rule in source.rules]
    assert len(set(rule_ids)) == len(rule_ids)

    skill_files = list((REPO_ROOT / "skills").glob("*/SKILL.md"))
    documented = {
        rule_id
        for path in skill_files
        for rule_id in re.findall(
            r"^\s+\d+\. `([A-Z_]+)`:", path.read_text(encoding="utf-8"), re.MULTILINE
        )
    }
    assert documented, "no rule list found in skills/"
    assert documented <= set(rule_ids)


def test_corridors_match_the_weather_extractor() -> None:
    contract = [(x.code, x.latitude, x.longitude) for x in c.CORRIDORS]
    extractor = [(x.code, x.latitude, x.longitude) for x in SYDNEY_CORRIDORS]
    assert contract == extractor


def test_batch_id_pattern_accepts_real_ids_and_rejects_unsafe_ones() -> None:
    for extractor_cls in (
        OpenMeteoExtractor,
        TfNSWTrainsExtractor,
        TfNSWHazardsExtractor,
    ):
        batch_id = BaseExtractor.generate_batch_id(extractor_cls)
        assert c.BATCH_ID_PATTERN.fullmatch(batch_id)

    assert c.BATCH_ID_PATTERN.fullmatch(c.ANOMALY_WEATHER_BATCH_ID)

    good = "tfnsw_sydney_trains_20261221T221320Z_2976a872"
    for bad in ("", "B1", good + "' OR 1=1", good + "\n", good.upper()):
        assert not c.BATCH_ID_PATTERN.fullmatch(bad)


@pytest.mark.parametrize(
    ("label", "in_scope"),
    [("T1", True), ("T9", True), ("T10", False), ("CCN", False), ("STH", False)],
)
def test_suburban_line_pattern_matches_whole_labels(label: str, in_scope: bool) -> None:
    assert bool(c.SUBURBAN_LINE_PATTERN.fullmatch(label)) is in_scope


def test_reconciliation_detects_a_silent_drop() -> None:
    balanced = c.BatchReconciliation(c.RAW_TRAINS, "batch", 10, 8, 2)
    dropped = c.BatchReconciliation(c.RAW_TRAINS, "batch", 10, 8, 1)
    assert balanced.is_balanced
    assert not dropped.is_balanced
