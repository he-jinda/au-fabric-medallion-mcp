"""Check the Power BI project files against the Gold contract.

The files are read as text, so these tests need neither Power BI nor Fabric.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from itertools import combinations
from pathlib import Path

import pytest

from src.quality import contracts
from src.quality import gold_contracts as gold
from src.quality.contracts import TIMESTAMP_TYPE

WORKSPACE = Path(__file__).parents[1] / "fabric" / "workspace"
MODEL = WORKSPACE / "SydneyTransportWeather.SemanticModel" / "definition"
REPORT = WORKSPACE / "SydneyTransportWeather.Report" / "definition"

TMDL_TYPES = {
    "VARCHAR": "string",
    "BIGINT": "int64",
    "DOUBLE": "double",
    "BOOLEAN": "boolean",
    "DATE": "dateTime",
    TIMESTAMP_TYPE: "dateTime",
}
SORTED_BY = {
    "month_name": "month_number",
    "day_name": "day_of_week_number",
    "season": "season_sort",
    "commute_band": "commute_band_sort",
    "rain_band": "rain_band_sort",
    "corridor_name": "corridor_sort",
}
# Columns that only join or sort, or that a measure turns into a readable unit.
TECHNICAL = re.compile(r"_(key|sk|id|utc|sort|seconds|code)$")
VISIBLE_CODES = {"line_code"}
# Measures that return text and so have no number format.
TEXT_MEASURES = {"Station"}
AUDIT = contracts.AUDIT_PIPELINE_RUNS
QUARANTINE = contracts.SILVER_QUARANTINE
# A small table that is written in the model itself.
HELPER = "late_limit"
# Columns that the model leaves out on purpose.
LEFT_OUT = {QUARANTINE: {"raw_payload_json"}}
CONTRACT_COLUMNS = {
    **{table.name: table.columns for table in gold.GOLD_TABLES},
    AUDIT: contracts.AUDIT_COLUMNS,
    QUARANTINE: contracts.QUARANTINE_COLUMNS,
}
# A rate of a smaller group is decided by a few trains.
SMALLEST_GROUP = 100


@dataclass
class TmdlObject:
    """One column, measure or partition of a table."""

    kind: str
    name: str
    expression: str
    description: str
    properties: dict[str, str] = field(default_factory=dict)


@dataclass
class TmdlTable:
    description: str
    text: str
    objects: list[TmdlObject]

    def of(self, kind: str) -> dict[str, TmdlObject]:
        return {item.name: item for item in self.objects if item.kind == kind}


def read_table(path: Path) -> TmdlTable:
    text = path.read_text("utf-8")
    head = re.search(r"^((?:/// .*\n)*)table ", text, re.MULTILINE)
    assert head, f"{path.name} does not declare a table"
    objects = []
    pattern = re.compile(
        r"^((?:\t/// .*\n)*)\t(column|measure|partition) ('[^']+'|\S+)(?: =(.*))?\n"
        r"((?:\t\t.*\n|\n(?=\t\t))*)",
        re.MULTILINE,
    )
    for match in pattern.finditer(text + "\n"):
        about, kind, name, expression, body = match.groups()
        properties = {}
        for line in re.findall(r"^\t\t(\w.*)$", body, re.MULTILINE):
            key, _, value = line.partition(": ")
            properties[key] = value.strip()
        multi_line = "\n".join(re.findall(r"^\t\t\t+(.*)$", body, re.MULTILINE))
        objects.append(
            TmdlObject(
                kind,
                name.strip("'"),
                f"{(expression or '').strip()}\n{multi_line}".strip(),
                about.replace("\t/// ", "").strip(),
                properties,
            )
        )
    return TmdlTable(head[1].strip(), text, objects)


@pytest.fixture(scope="module")
def tables() -> dict[str, TmdlTable]:
    return {path.stem: read_table(path) for path in (MODEL / "tables").glob("*.tmdl")}


@pytest.fixture(scope="module")
def visuals() -> dict[str, dict]:
    files = sorted(REPORT.glob("pages/*/visuals/*/visual.json"))
    return {
        f"{path.parts[-4]}/{path.parts[-2]}": json.loads(path.read_text("utf-8"))
        for path in files
    }


def field_references(node: object) -> list[tuple[str, str, str]]:
    """All (kind, table, name) that a visual uses, at any depth."""
    found = []
    if isinstance(node, dict):
        for kind in ("Column", "Measure"):
            inner = node.get(kind)
            if isinstance(inner, dict) and "Property" in inner:
                entity = inner["Expression"]["SourceRef"].get("Entity")
                if entity:
                    found.append((kind, entity, inner["Property"]))
        for value in node.values():
            found += field_references(value)
    elif isinstance(node, list):
        for value in node:
            found += field_references(value)
    return found


# --- Semantic model ---------------------------------------------------------------


def test_tables_and_columns_are_those_of_the_contracts(tables):
    expected = {
        name: [
            (column.name, TMDL_TYPES[column.sql_type])
            for column in columns
            if column.name not in LEFT_OUT.get(name, ())
        ]
        for name, columns in CONTRACT_COLUMNS.items()
    }
    expected[HELPER] = [("minutes", "int64")]
    actual = {
        name: [(c.name, c.properties["dataType"]) for c in table.of("column").values()]
        for name, table in tables.items()
    }
    assert actual == expected


def test_no_calculated_columns_so_that_direct_lake_can_use_the_model(tables):
    for name, table in tables.items():
        for column in table.of("column").values():
            source = f"[{column.name}]" if name == HELPER else column.name
            assert column.properties.get("sourceColumn") == source, (
                f"{name}.{column.name}"
            )
            assert not column.expression, f"{name}.{column.name} is calculated"


def test_every_table_reads_its_own_delta_table_under_the_parameter(tables):
    for name, table in tables.items():
        (partition,) = table.of("partition").values()
        if name == HELPER:
            # Direct Lake accepts a calculated table only if it reads no other table.
            assert re.search(
                r"source = DATATABLE\([^\[\]]*\)$", table.text, re.MULTILINE
            )
            continue
        assert partition.properties["mode"] == "import"
        source = f'DeltaLake.Table(Folder.Contents(LakehousePath & "\\{name}"))'
        assert source in table.text, name
        for column in LEFT_OUT.get(name, ()):
            assert f'Table.RemoveColumns(Source, {{"{column}"}})' in table.text


def test_only_the_neutral_default_path_is_stored():
    # Power BI writes your own path into expressions.tmdl when you save the project.
    text = (MODEL / "expressions.tmdl").read_text("utf-8")
    assert 'expression LakehousePath = "C:\\au-fabric-lakehouse" meta' in text
    for path in WORKSPACE.rglob("*"):
        if path.is_file() and ".pbi" not in path.parts:
            paths = re.findall(r"\b[A-Za-z]:\\+\w[\w-]*", path.read_text("utf-8"))
            assert set(paths) <= {"C:\\au-fabric-lakehouse"}, path.name


def test_relationships_connect_each_fact_once_to_each_dimension():
    text = (MODEL / "relationships.tmdl").read_text("utf-8")
    actual = set(re.findall(r"fromColumn: (\S+)\n\ttoColumn: (\S+)", text))
    facts = (
        gold.FACT_WEATHER,
        gold.FACT_HAZARDS,
        gold.FACT_TRAINS,
        gold.VIEW_RAIN_DELAY,
    )
    expected = {(f"{f}.date_key", f"{gold.DIM_DATE}.date_key") for f in facts}
    expected |= {(f"{f}.time_key", f"{gold.DIM_TIME_HOUR}.time_key") for f in facts}
    expected |= {
        (f"{f}.station_sk", f"{gold.DIM_STATION}.station_sk")
        for f in (gold.FACT_TRAINS, gold.VIEW_RAIN_DELAY)
    }
    # Trains and the view get the corridor through their station. A second path is
    # ambiguous, and Power BI refuses it.
    expected |= {
        (f"{f}.corridor_code", f"{gold.DIM_CORRIDOR}.corridor_code")
        for f in (gold.FACT_WEATHER, gold.FACT_HAZARDS, gold.DIM_STATION)
    }
    expected.add((f"{QUARANTINE}._batch_id", f"{AUDIT}._batch_id"))
    assert actual == expected
    assert text.count("relationship ") == len(expected)
    assert "crossFilteringBehavior" not in text and "isActive" not in text


def test_every_table_column_and_measure_has_a_description(tables):
    missing = [name for name, table in tables.items() if not table.description]
    missing += [
        f"{name}.{item.name}"
        for name, table in tables.items()
        for item in table.objects
        if item.kind != "partition" and not item.description
    ]
    assert missing == []


def test_text_columns_are_sorted_by_their_number(tables):
    for name, table in tables.items():
        columns = table.of("column")
        for text_column, number in SORTED_BY.items():
            if text_column in columns:
                actual = columns[text_column].properties.get("sortByColumn")
                assert actual == number, f"{name}.{text_column}"


def test_technical_columns_are_hidden_and_columns_are_never_summed(tables):
    for name, table in tables.items():
        for column in table.of("column").values():
            assert column.properties.get("summarizeBy") == "none", (
                f"{name}.{column.name}"
            )
            if TECHNICAL.search(column.name) and column.name not in VISIBLE_CODES:
                assert "isHidden" in column.properties, f"{name}.{column.name}"


def test_measures_have_a_format_and_a_folder_and_use_real_columns(tables):
    measures = [m for table in tables.values() for m in table.of("measure").values()]
    names = [measure.name for measure in measures]
    assert measures and len(names) == len(set(names))
    columns = {name: set(table.of("column")) for name, table in tables.items()}
    for measure in measures:
        assert measure.properties.get("displayFolder"), measure.name
        if not measure.name.endswith("Note") and measure.name not in TEXT_MEASURES:
            assert measure.properties.get("formatString"), measure.name
        # A division by zero must give a blank, not an error.
        without_text = re.sub(r'"[^"]*"', "", measure.expression)
        assert not re.search(r"/(?!\s*60\b)", without_text), measure.name
        for table, column in re.findall(r"(\w+)\[(\w+)\]", measure.expression):
            assert column in columns[table], f"{measure.name}: {table}[{column}]"
        for used in re.findall(r"(?<!\w)\[([^\]]+)\]", measure.expression):
            assert used in names, f"{measure.name}: [{used}]"


def test_a_group_without_data_does_not_look_punctual(tables):
    # In DAX, 1 minus a blank is 1, so an empty group would show 100% on time.
    for table in tables.values():
        for measure in table.of("measure").values():
            for used in re.findall(r"1 - (\[[^\]]+\])", measure.expression):
                assert f"IF(NOT ISBLANK({used})," in measure.expression, measure.name


def test_rates_of_small_groups_are_hidden(tables, visuals):
    guarded = {
        measure.name
        for table in tables.values()
        for measure in table.of("measure").values()
        if f">= {SMALLEST_GROUP}, " in measure.expression
    }
    named = {
        measure
        for table in tables.values()
        for measure in table.of("measure")
        if f"({SMALLEST_GROUP}+)" in measure
    }
    assert named and guarded == named
    # Lines and stations have groups of a few stops, so their rates need the guard.
    small = {"line_code", "station_id", "hour_of_day", "commute_band"}
    unguarded = {"Late %", "On-Time %", "Matched Late %", "Matched On-Time %"}
    for name, visual in visuals.items():
        used = {field for _, _, field in field_references(visual)}
        # The overview has only three commute bands of all trains together.
        if small & used and name != "overview/late_by_band":
            assert not unguarded & used, name


def test_text_measures_are_blank_in_a_total(tables):
    # Otherwise the total of a table shows the first name as if it were a result.
    for table in tables.values():
        for name in TEXT_MEASURES & set(table.of("measure")):
            assert "HASONEVALUE(" in table.of("measure")[name].expression, name


def test_limits_include_the_late_rule_of_the_contract(tables):
    limits = {int(n) for n in re.findall(r"\{(\d+)\}", tables[HELPER].text)}
    assert gold.LATE_AFTER_SECONDS // 60 in limits


def test_every_lost_row_would_show(tables):
    expression = tables[AUDIT].of("measure")["Unexplained Rows"].expression
    # A click on one failed check filters only the quarantine. Without REMOVEFILTERS
    # the rows of all other checks would look lost.
    assert expression == (
        "[Source Rows] - [Accepted Rows] - CALCULATE([Set Aside Rows], "
        f"REMOVEFILTERS({QUARANTINE}[rule_failed]))"
    )
    # Counted in the stored table: the audit total alone could hide a loss.
    assert tables[QUARANTINE].of("measure")["Set Aside Rows"].expression == (
        f"COUNTROWS({QUARANTINE})"
    )


def test_incident_rates_compare_the_same_hours(tables):
    hours = tables[gold.FACT_WEATHER].of("measure")
    incidents = tables[gold.FACT_HAZARDS].of("measure")["New Incidents Captured"]
    for measure in (
        hours["Corridor Hours Captured"],
        hours["Clock Hours Captured"],
        incidents,
    ):
        for needed in (
            "[was_captured] = TRUE()",
            "[is_forecast] = FALSE()",
            "NOT ISBLANK(fact_weather_hourly[rain_band])",
            "[event_ts_utc]",
        ):
            assert needed in measure.expression, f"{measure.name}: {needed}"
    assert '<> "ADVERSE WEATHER"' in incidents.expression
    # With only the excluded type selected, 0 would read as "no incidents".
    rate = tables[gold.FACT_HAZARDS].of("measure")["Incidents per 100 Corridor Hours"]
    assert "NOT ISEMPTY(CountedTypes)" in rate.expression
    for measure in (hours["Corridor Hours Captured"], hours["Clock Hours Captured"]):
        assert "REMOVEFILTERS(dim_corridor)" in measure.expression
        assert (
            "REMOVEFILTERS(fact_traffic_hazards[main_category])" in measure.expression
        )


def test_the_timeline_shows_the_latest_selected_days(tables):
    # Calendar days would leave empty panels when only weekends are selected.
    for table, name in (
        (gold.FACT_WEATHER, "Rain by Hour (mm)"),
        (gold.VIEW_RAIN_DELAY, "On-Time % by Hour"),
    ):
        expression = tables[table].of("measure")[name].expression
        assert "TOPN(6, SelectedDays" in expression and "ALLSELECTED()" in expression


def test_synonyms_belong_to_real_fields(tables):
    text = (MODEL / "cultures" / "en-US.tmdl").read_text("utf-8")
    assert "ref cultureInfo en-US" in (MODEL / "model.tmdl").read_text("utf-8")
    words = json.loads(text.split("linguisticMetadata =")[1].split("\tcontentType")[0])
    bindings = [
        entity["Definition"]["Binding"] for entity in words["Entities"].values()
    ]
    assert bindings and all(entity["Terms"] for entity in words["Entities"].values())
    for binding in bindings:
        table = tables[binding["ConceptualEntity"]]
        field_name = binding.get("ConceptualProperty")
        if field_name:
            fields = {**table.of("column"), **table.of("measure")}
            assert "isHidden" not in fields[field_name].properties, field_name


def test_implicit_measures_and_automatic_date_tables_are_off():
    text = (MODEL / "model.tmdl").read_text("utf-8")
    assert "discourageImplicitMeasures" in text
    assert "annotation __PBI_TimeIntelligenceEnabled = 0" in text


def test_on_time_figures_use_the_late_rule_of_the_contract(tables):
    description = tables[gold.FACT_TRAINS].of("measure")["On-Time %"].description
    assert f"{gold.LATE_AFTER_SECONDS // 60} minutes" in description
    assert "not the official" in description


# --- Report -----------------------------------------------------------------------


def test_visuals_use_only_fields_of_the_model(tables, visuals):
    assert visuals
    for name, visual in visuals.items():
        for kind, table, used in field_references(visual):
            assert used in tables[table].of(kind.lower()), f"{name}: {table}.{used}"
        assert '"Aggregation"' not in json.dumps(visual), (
            f"{name} sums a column by itself"
        )


def test_filters_use_values_that_exist(visuals):
    allowed = {
        "service_group": {"SUBURBAN", "INTERCITY"},
        "corridor_name": set(gold.CORRIDOR_NAMES.values()),
        "rain_band": {"NONE", "LIGHT", "MODERATE_PLUS"},
    }
    filtered = 0
    for name, visual in visuals.items():
        for item in visual.get("filterConfig", {}).get("filters", []):
            column = item["field"]["Column"]["Property"]
            condition = item["filter"]["Where"][0]["Condition"]["In"]
            values = {
                row[0]["Literal"]["Value"].strip("'") for row in condition["Values"]
            }
            assert values and values <= allowed[column], name
            filtered += 1
    assert filtered
    # Groups without any figure must not be offered: they would empty the page.
    outside = gold.CORRIDOR_NAMES[contracts.OUTSIDE_CORRIDOR_CODE]
    for name in ("rain_and_delays/corridor", "rain_trend/corridor"):
        text = json.dumps(visuals[name]["filterConfig"])
        assert outside not in text, name
    assert "filterConfig" in visuals["overview/service_group"]


def test_visuals_stay_on_the_page_and_do_not_overlap(visuals):
    pages: dict[str, list[tuple[str, float, float, float, float]]] = {}
    for name, visual in visuals.items():
        p = visual["position"]
        page, _ = name.split("/")
        box = (name, p["x"], p["y"], p["x"] + p["width"], p["y"] + p["height"])
        pages.setdefault(page, []).append(box)
    for page, boxes in pages.items():
        size = json.loads((REPORT / "pages" / page / "page.json").read_text("utf-8"))
        for name, left, top, right, bottom in boxes:
            assert left >= 0 and top >= 0, name
            assert right <= size["width"] and bottom <= size["height"], name
        for a, b in combinations(boxes, 2):
            apart = a[3] <= b[1] or b[3] <= a[1] or a[4] <= b[2] or b[4] <= a[2]
            assert apart, f"{a[0]} overlaps {b[0]}"


def test_every_page_shows_how_much_data_there_is(visuals):
    order = json.loads((REPORT / "pages" / "pages.json").read_text("utf-8"))[
        "pageOrder"
    ]
    assert sorted(order) == sorted(
        path.name for path in (REPORT / "pages").iterdir() if path.is_dir()
    )
    for page in order:
        used = {
            name
            for key, visual in visuals.items()
            if key.startswith(f"{page}/")
            for kind, _, name in field_references(visual)
            if kind == "Measure"
        }
        assert any(name.endswith("Note") for name in used), page
        # The view has fewer days than the trains, because forecast hours are left out.
        if page in ("rain_and_delays", "rain_trend"):
            assert "Matched Data Note" in used and "Data Note" not in used, page


def test_the_hazard_page_answers_when_where_and_rain(visuals):
    shown = {
        field
        for name, visual in visuals.items()
        if name.startswith("road_hazards/")
        and visual["visual"]["visualType"] not in ("slicer", "textbox")
        for _, _, field in field_references(visual)
    }
    assert {"main_category", "corridor_name", "hour_of_day", "rain_band"} <= shown


@pytest.mark.parametrize(
    ("table", "hours"),
    [
        (gold.VIEW_RAIN_DELAY, {"Clock Hours", "Corridor Hours"}),
        (gold.FACT_WEATHER, {"Clock Hours Captured", "Corridor Hours Captured"}),
    ],
)
def test_rain_figures_are_shown_with_the_number_of_hours(visuals, table, hours):
    rain_pages = {
        name.split("/")[0]
        for name, visual in visuals.items()
        if ("Column", table, "rain_band") in field_references(visual)
    }
    assert rain_pages
    for page in rain_pages:
        used = {
            field
            for name, visual in visuals.items()
            if name.startswith(f"{page}/")
            for _, _, field in field_references(visual)
        }
        assert hours <= used, page


def test_aligned_charts_show_the_same_hours(visuals):
    # Both charts must return a row for the same days and hours. Each has the figure
    # of the other as a tooltip, so an hour with only one figure stays in both.
    rain = visuals["rain_trend/rain_by_hour"]
    trains = visuals["rain_trend/on_time_by_hour"]
    assert set(field_references(rain["visual"]["query"])) == set(
        field_references(trains["visual"]["query"])
    )
    layouts = [
        chart["visual"]["objects"]["smallMultiplesLayout"] for chart in (rain, trains)
    ]
    assert layouts[0] == layouts[1]
    sorts = [
        chart["visual"]["query"]["sortDefinition"]["sort"] for chart in (rain, trains)
    ]
    assert sorts[0] == sorts[1]
    # A click on a rain band would filter the trains but not the rain.
    page = json.loads((REPORT / "pages/rain_trend/page.json").read_text("utf-8"))
    off = {
        (item["source"], item["target"])
        for item in page["visualInteractions"]
        if item["type"] == "NoFilter"
    }
    sources = [
        name.split("/")[1]
        for name, visual in visuals.items()
        if name.startswith("rain_trend/")
        and ("Column", gold.VIEW_RAIN_DELAY, "rain_band") in field_references(visual)
    ]
    assert sources
    for source in sources:
        assert {(source, "rain_by_hour"), (source, "on_time_by_hour")} <= off, source
    for side in ("x", "width"):
        assert rain["position"][side] == trains["position"][side]
    ends = [
        chart["visual"]["objects"]["categoryAxis"][0]["properties"]
        for chart in (rain, trains)
    ]
    assert ends[0]["start"] == ends[1]["start"] and ends[0]["end"] == ends[1]["end"]


def test_hour_charts_do_not_cut_off_any_hour(visuals):
    for name, visual in visuals.items():
        if ("Column", gold.DIM_TIME_HOUR, "hour_of_day") in field_references(visual):
            axis = visual["visual"]["objects"]["categoryAxis"][0]["properties"]
            if "start" in axis:
                limits = [
                    axis[end]["expr"]["Literal"]["Value"] for end in ("start", "end")
                ]
                assert limits == ["0D", "23D"], name
