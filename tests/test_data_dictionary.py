"""Check docs/DATA_DICTIONARY.md against the contracts and the Power BI model."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from src.ingestion.open_meteo_extractor import RAW_OPEN_METEO_COLUMNS
from src.ingestion.tfnsw_hazards_extractor import RAW_TFNSW_HAZARDS_COLUMNS
from src.ingestion.tfnsw_trains_extractor import RAW_TFNSW_TRAINS_COLUMNS
from src.quality import contracts
from src.quality import gold_contracts as gold
from tests.test_power_bi_model import HELPER, MODEL, TmdlTable, read_table

ROOT = Path(__file__).parents[1]
PAGE = ROOT / "docs" / "DATA_DICTIONARY.md"
TYPES = {
    "VARCHAR": "string",
    "BIGINT": "long",
    "DOUBLE": "double",
    "BOOLEAN": "boolean",
    "DATE": "date",
    contracts.TIMESTAMP_TYPE: "timestamp",
}
TABLES = {
    **{table.name: (table.key, table.columns) for table in gold.GOLD_TABLES},
    **{s.silver_table: (s.merge_key, s.columns) for s in contracts.SOURCES},
    contracts.SILVER_QUARANTINE: (
        contracts.QUARANTINE_ROW_KEY,
        contracts.QUARANTINE_COLUMNS,
    ),
    contracts.AUDIT_PIPELINE_RUNS: (
        contracts.BATCH_REPLACE_KEY,
        contracts.AUDIT_COLUMNS,
    ),
}
BRONZE = {
    contracts.RAW_WEATHER: RAW_OPEN_METEO_COLUMNS,
    contracts.RAW_TRAINS: RAW_TFNSW_TRAINS_COLUMNS,
    contracts.RAW_HAZARDS: (*RAW_TFNSW_HAZARDS_COLUMNS, "raw_properties_json"),
}
RULES = [(rule.rule_id, s) for s in contracts.SOURCES for rule in s.rules]
LIMITS = {
    "TEMP_OUT_OF_BOUNDS": (contracts.TEMPERATURE_C,),
    "HUMIDITY_OUT_OF_BOUNDS": (contracts.HUMIDITY_PCT,),
    "DELAY_OUT_OF_BOUNDS": (contracts.ARRIVAL_DELAY_SECONDS,),
    "INVALID_SYDNEY_COORDS": (contracts.SYDNEY_LATITUDE, contracts.SYDNEY_LONGITUDE),
}


@pytest.fixture(scope="module")
def page() -> str:
    return PAGE.read_text("utf-8")


@pytest.fixture(scope="module")
def model() -> dict[str, TmdlTable]:
    return {path.stem: read_table(path) for path in (MODEL / "tables").glob("*.tmdl")}


def section(page: str, heading: str) -> str:
    """Text below a heading, up to the next heading of any level."""
    parts = re.split(rf"^#+ {re.escape(heading)}$", page, flags=re.MULTILINE)
    assert len(parts) == 2, f"'{heading}' must occur exactly once"
    return re.split(r"^#+ ", parts[1], flags=re.MULTILINE)[0]


def table_rows(text: str) -> list[list[str]]:
    lines = [line for line in text.splitlines() if line.startswith("| `")]
    return [[cell.strip() for cell in line.strip("|").split(" | ")] for line in lines]


def test_every_table_is_described_once_and_no_other(page):
    described = re.findall(r"^### `(\w+)`$", page, re.MULTILINE)
    assert sorted(described) == sorted(TABLES)
    listed = re.findall(r"^\| \[`(\w+)`\]\(#(\w+)\)", page, re.MULTILINE)
    assert listed == [(name, name) for name in described]


@pytest.mark.parametrize("name", TABLES)
def test_keys_and_columns_are_those_of_the_contract(page, name):
    key, columns = TABLES[name]
    text = section(page, f"`{name}`")
    assert f"\n**Key**: {', '.join(f'`{column}`' for column in key)}\n" in text
    assert [row[:3] for row in table_rows(text)] == [
        [f"`{c.name}`", TYPES[c.sql_type], "yes" if c.nullable else "no"]
        for c in columns
    ]
    assert all(len(row) == 4 and row[3] for row in table_rows(text))


def test_column_meanings_begin_with_the_description_in_power_bi(page, model):
    different = []
    for name in TABLES.keys() & model.keys():
        columns = model[name].of("column")
        for column, _, _, meaning in table_rows(section(page, f"`{name}`")):
            described = columns.get(column.strip("`"))
            if described and not meaning.startswith(described.description):
                different.append(f"{name}.{column}")
    assert different == []


def test_measures_have_the_meaning_and_the_formula_of_the_model(page, model):
    folders: dict[str, list] = {}
    for table in model.values():
        for measure in table.of("measure").values():
            folders.setdefault(measure.properties["displayFolder"], []).append(measure)
    assert len(folders) == 5
    for folder, measures in folders.items():
        text = section(page, folder)
        assert sorted(table_rows(text)) == sorted(
            [f"`{measure.name}`", measure.description] for measure in measures
        )
        (code,) = re.findall(r"```dax\n(.*?)\n```", text, re.DOTALL)
        formulas = [" ".join(formula.split()) for formula in code.split("\n\n")]
        assert sorted(formulas) == sorted(
            " ".join(f"{measure.name} = {measure.expression}".split())
            for measure in measures
        )


def test_the_diagram_shows_the_relationships_of_the_model(page):
    text = (MODEL / "relationships.tmdl").read_text("utf-8")
    pattern = r"fromColumn: (\w+)\.(\w+)\n\ttoColumn: (\w+)\.(\w+)"
    found = re.findall(pattern, text)
    assert all(key == same for _, key, _, same in found)
    expected = {(one, many, key) for many, key, one, _ in found}
    drawn = re.findall(r"^    (\w+) \|\|--o\{ (\w+) : \"(\w+)\"$", page, re.MULTILINE)
    assert expected and sorted(drawn) == sorted(expected)


def test_quarantine_rules_have_the_order_and_limits_of_the_contract(page):
    rows = table_rows(section(page, "Quarantine rules"))
    assert [row[0] for row in rows] == [f"`{rule_id}`" for rule_id, _ in RULES]
    assert contracts.PRECIPITATION_MM == contracts.Bounds(0, None)
    (rain,) = (row[2] for row in rows if row[0] == "`NEGATIVE_PRECIPITATION`")
    assert rain == "the rain is below 0 mm"
    for rule_id, _, condition, _ in rows:
        for bounds in LIMITS.get(rule_id.strip("`"), ()):
            assert f"{bounds.lower:g} to {bounds.upper:g}" in condition, rule_id


def test_bronze_files_name_the_columns_that_silver_leaves_out(page):
    rows = table_rows(section(page, "Bronze files"))
    assert [row[0] for row in rows] == [
        f"`{name}`" for name in (*BRONZE, contracts.RAW_STATIC_STOPS)
    ]
    silver = {s.bronze_table: {c.name for c in s.columns} for s in contracts.SOURCES}
    for (name, columns), row in zip(BRONZE.items(), rows, strict=False):
        assert set(re.findall(r"`(\w+)`", row[3])) == set(columns) - silver[name]


def test_definitions_use_the_limits_of_the_contract(page):
    text = section(page, "Key definitions")
    assert f"({gold.LATE_AFTER_SECONDS} seconds)" in text
    assert f"at most {gold.MAX_PREDICTION_LEAD_MINUTES} minutes before" in text
    assert f"less than {gold.MODERATE_RAIN_MM:g} mm" in text
    codes = [corridor.code for corridor in contracts.CORRIDORS]
    corridors = section(page, "`dim_corridor`")
    assert all(f"`{c}`" in corridors for c in (*codes, contracts.OUTSIDE_CORRIDOR_CODE))
    days = f"{gold.FIRST_DATE:%B %Y} to {gold.LAST_DATE:%B %Y}"
    assert days in section(page, "Tables at a glance")
    assert text.count(f"up to {contracts.MAX_CORRIDOR_DISTANCE_KM:g} km away") == 2


def test_links_reach_a_file_or_heading(page):
    def anchors(text: str) -> set[str]:
        headings = re.findall(r"^#+ (.+)$", text, re.MULTILINE)
        kept = (re.sub(r"[^\w\- ]", "", heading.lower()) for heading in headings)
        return {heading.replace(" ", "-") for heading in kept}

    for target in re.findall(r"\]\(([^)]+)\)", page):
        if target.startswith("https://"):
            continue
        path, _, anchor = target.partition("#")
        file = (PAGE.parent / path) if path else PAGE
        assert file.exists(), target
        assert not anchor or anchor in anchors(file.read_text("utf-8")), target


def test_headings_follow_an_empty_line(page):
    # Without it, GitHub shows a heading after </details> as plain text.
    assert re.findall(r"[^\n]\n#+ .+", page) == []


def test_the_helper_table_is_mentioned(page):
    assert f"`{HELPER}`" in section(page, "Power BI measures")
