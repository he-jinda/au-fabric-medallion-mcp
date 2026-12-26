# Sydney Weather & Train Delays: from live data to Power BI

Are Sydney trains late more often when it rains? This project collects live train, road
hazard and weather data, checks every row, and shows the result in a six-page
Power BI report. An AI assistant can also query the tested figures.

**The focus is trust: how do you know that a figure in a report, or in an AI answer, is right?**

![Power BI overview page: 96.3% of train stops on time, late stops by day and by commute band](docs/assets/overview.jpg)

## At a glance

Figures as of 26 December 2026. Data collection is still running.

| | |
| :-- | :-- |
| **Data** | About 543,000 train records, 6,600 road hazard records and 3 years of hourly weather |
| **Trust** | Every one of these source rows is accounted for; about 18,800 were set aside with a reason, not deleted |
| **Tests** | 404 automated tests, run on every pull request. On small test data, separate code also calculates the reporting tables a second time, and the results must match |
| **Stack** | Python, SQL, dbt, DuckDB, Delta Lake, Power BI, GitHub Actions, MCP |
| **Microsoft Fabric** | Designed for it, **not tested yet**; planned for January 2027 |

## What this project covers

| Area | What is in the project |
| :-- | :-- |
| Automation | Scheduled data capture, retries, daily health checks, tests on every pull request |
| SQL, dbt and modelling | Star schema with three fact tables, SCD Type 2, window functions, Australian financial year |
| Power BI | [Six-page report](fabric/README.md) and DAX measures, stored as text in Git |
| Data quality | Data contracts, quarantine with reasons, source-to-table reconciliation, [data dictionary](docs/DATA_DICTIONARY.md) |
| AI-enabled analytics | An AI assistant answers questions from tested figures and cannot change the data; important AI work is reviewed by a different AI model before a person approves it |

## AI-enabled, with controls

> **Question:** Are trains late more often when it rains?
>
> **Answer:** Not proven. Late stops: 3.47% with no rain (93 hours), 2.00% with
> light rain (50 hours) and 1.75% with 1 mm or more (29 hours). This is one
> holiday week, so it is a check of the pipeline, not a finding.

*Example wording; the figures come from the tool. Late means more than 5
minutes, by the latest published delay. An hour can be in more than one group,
because rain differs between the four areas.*

- **AI cannot change the data.** It uses [six fixed, read-only tools](mcp_server/README.md) that accept no SQL.
- **Outside text is treated as unsafe.** Free text from the data sources is not passed to the AI, because it could contain hidden instructions. Only short, filtered names (stations, lines, columns) get through.
- **AI follows written rules.** Reusable [skills](skills/) hold the data quality rules.
- **AI work is checked.** Two AI models built the same part, and both passed all
  154 tests for it. Code review and extra failure tests still found one
  data-safety problem in each: old rows that stayed after a correction, and valid
  rows deleted when a source file was lost. The version in use has neither problem.
  [Read the comparison](docs/BENCHMARK.md)

## Key decisions

| Decision | Why |
| :-- | :-- |
| DuckDB and dbt instead of Spark | 60 days of raw data are estimated at under 500 MB, so a cluster adds cost without a benefit |
| Set rows that fail a check aside instead of deleting them | Every source row can be traced, and rejected rows stay visible |
| Keep trains without an arrival time, and mark replacement trains | 99% of the rows for regular trains have no arrival time. A simple filter on arrival time would keep mostly replacement trains, which were late far more often in this one holiday week (21.8% against 2.9%) |
| Show the missing captures instead of hiding them | A reader can judge how far to trust a figure |

The full trade-offs are in the [decision records](docs/ADR/), and the data quality rules in [skills](skills/).

## Current Status

| Part | Status |
| :-- | :-- |
| Data capture | Running until about 16 February 2027. About 66% of the planned train captures arrive, because GitHub does not start every scheduled run ([details](docs/CAPTURE_SCHEDULE.md)) |
| Data model, quality checks, Power BI report, AI tool | Done; run on a local computer |
| Microsoft Fabric | Planned for January 2027 |

The full plan is in [`docs/PLAN.md`](docs/PLAN.md); the project rules are in [`AGENTS.md`](AGENTS.md).

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        OM["Open-Meteo API<br/>hourly weather, 4 Sydney corridors"]
        TR["TfNSW GTFS-Realtime v2<br/>Sydney Trains trip updates"]
        HZ["TfNSW Live Traffic<br/>hazards GeoJSON"]
        ST["TfNSW static GTFS<br/>Sydney Trains stops and routes"]
    end

    GA["GitHub Actions<br/>scheduled_ingest.yml"]

    subgraph Snapshots["data-snapshots branch (isolated, orphan)"]
        BR["Bronze Parquet<br/>+ gzipped raw payloads<br/>+ JSON run manifests"]
    end

    subgraph Local["Local-first transforms (dbt-duckdb + deltalake + pytest)"]
        SV["Silver<br/>cleansed, idempotent MERGE"]
        QR["silver_quarantine<br/>zero silent drops"]
        GD["Gold star schema<br/>SCD Type 2 station dimension"]
    end

    FB["Microsoft Fabric<br/>Lakehouse validation"]
    PBI["Power BI<br/>TMDL semantic model and report"]
    MCP["Read-only MCP<br/>QA server"]

    OM --> GA
    TR --> GA
    HZ --> GA
    ST --> GA
    GA --> BR
    BR --> SV
    BR --> QR
    SV --> GD
    BR --> GD
    QR --> GD
    GD --> PBI
    GD -.-> FB
    FB -.-> PBI
    GD --> MCP
    QR --> MCP
```

Solid arrows are built and running; dashed arrows are planned (see [Current Status](#current-status)).

Key design decisions are recorded in [`docs/ADR/`](docs/ADR/):

- [`ADR-001`](docs/ADR/ADR-001-utc-keys-and-snapshot-branch.md) — UTC primary keys (Sydney local time is a reporting attribute only) and the isolated `data-snapshots` branch.
- [`ADR-002`](docs/ADR/ADR-002-static-gtfs-and-corridor-mapping.md) — static GTFS, the station → weather-corridor join rule, capture cadence, raw payload replay and run manifests.
- [`ADR-003`](docs/ADR/ADR-003-transformation-engine-and-fabric-layout.md) — `dbt-duckdb` + `deltalake` transformation stack, Direct Lake `TIMESTAMPTZ` protocol discipline, deterministic window-function SCD2, and Microsoft Fabric / Power BI PBIP/TMDL workspace layout.

## Repository Layout

```text
.github/workflows/   scheduled_ingest.yml (capture), snapshot_healthcheck.yml (freshness + completeness),
                     ci_tests.yml (lint + tests)
src/ingestion/       base_extractor.py, cadence.py and one extractor per source
src/quality/         contracts.py (Silver) and gold_contracts.py (Gold): rules, limits, keys and schemas
src/transform/       builds the Silver, quarantine, audit and Gold Delta tables
transform/           dbt-duckdb project: staging, Silver and Gold models and tests
tests/               pytest suites (ingestion, contract, transform stack, Silver acceptance, Gold, Power BI, MCP, data dictionary) and a small real-data fixture
docs/                PLAN, ADRs, BENCHMARK, DATA_DICTIONARY, CAPTURE_SCHEDULE and visual assets
skills/              AI agent skills: core-data-qa (platform-agnostic), project-sydney-fabric (Fabric / Power BI), phase-review (end-of-phase check)
fabric/              Power BI project: semantic model (TMDL) and report (PBIR)
mcp_server/          read-only MCP server with six checks of the lakehouse for AI assistants
templates/           scaffold for Phase 4
```

Raw captures are never committed to `main`, except a 0.4 MB test fixture in `tests/fixtures/`. Snapshots live only on the [`data-snapshots`](https://github.com/he-jinda/au-fabric-medallion-mcp/tree/data-snapshots) branch.

## Local Commands

```bash
# Environment setup
python -m venv .venv
source .venv/bin/activate      # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt

# Run the test suite
pytest tests/test_pipeline.py -v

# Open-Meteo (no API key required)
python -m src.ingestion.open_meteo_extractor --mode incremental --past-days 2
python -m src.ingestion.open_meteo_extractor --mode backfill --years 3

# TfNSW extractors (require TFNSW_API_KEY in .env — see .env.example)
python -m src.ingestion.tfnsw_trains_extractor
python -m src.ingestion.tfnsw_hazards_extractor
python -m src.ingestion.tfnsw_static_stops_extractor

# Build the Silver and then the Gold tables from the captured snapshots (no API key required)
pip install -r requirements-dev.txt -c constraints-dev.txt
git fetch origin data-snapshots
git archive -o data/bronze/snapshots.tar FETCH_HEAD bronze
tar -xf data/bronze/snapshots.tar -C data
python -m src.transform.silver_delta_writer --bronze-root data/bronze --lakehouse-root data/lakehouse
python -m src.transform.gold_delta_writer --bronze-root data/bronze --lakehouse-root data/lakehouse

# Let an AI assistant check the tables (read-only, see mcp_server/README.md)
pip install -r requirements-mcp.txt -c constraints-dev.txt
python mcp_server/server.py --lakehouse-root data/lakehouse

# Run every test, including the transform, Silver, Gold and MCP tests
pytest -n auto --dist worksteal
```

A free TfNSW Open Data Hub API key is required for the TfNSW extractors. Keys are loaded from environment variables only and are never committed or logged.

## Data Sources & Licences

**The code and the data in this repository are licensed separately.**

### Code

The source code, tests, workflows and documentation on the `main` branch are released under the [MIT License](LICENSE).

### Third-party data

The MIT License does **not** apply to the data on the `data-snapshots` branch. That data belongs to its original providers and is redistributed here under their licences:

| Provider | Datasets used | Licence |
| :-- | :-- | :-- |
| [Transport for NSW (TfNSW) Open Data Hub](https://opendata.transport.nsw.gov.au/) | [Public Transport – Realtime Trip Update v2](https://opendata.transport.nsw.gov.au/data/dataset/public-transport-realtime-trip-update-v2) (Sydney Trains), [Public Transport – Timetables – For Realtime](https://opendata.transport.nsw.gov.au/data/dataset/public-transport-timetables-realtime) (Sydney Trains), [Live Traffic Hazards](https://opendata.transport.nsw.gov.au/data/dataset/live-traffic-hazards) | [Creative Commons Attribution 4.0 International (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/) — see the TfNSW [Data Licence](https://opendata.transport.nsw.gov.au/datalicence) |
| [Open-Meteo](https://open-meteo.com/) | Historical Weather (Archive) API and Forecast API, hourly variables for four Sydney locations | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) — see the Open-Meteo [Licence](https://open-meteo.com/en/licence) and [Terms](https://open-meteo.com/en/terms) |

**Attribution**

- Contains data sourced from Transport for NSW (TfNSW Open Data Hub), licensed under CC BY 4.0.
- [Weather data by Open-Meteo.com](https://open-meteo.com/), licensed under CC BY 4.0. Open-Meteo aggregates open data from national weather services; the upstream sources are listed on its licence page.

**Changes made to the data**

The data on `data-snapshots` has been transformed from the providers' original formats:

- TfNSW Protobuf (GTFS-Realtime), GeoJSON and GTFS CSV responses, and Open-Meteo JSON responses, are parsed and flattened into Parquet tables.
- Audit columns are added to every row (`_source_system`, `_ingestion_ts_utc`, `_batch_id`, `_raw_payload_hash`), and a Sydney local timestamp is derived from the UTC timestamp for reporting.
- The original TfNSW real-time and hazards responses are also kept unmodified as gzipped files (`.pb.gz`, `.geojson.gz`) so the Parquet tables can be rebuilt. For the static GTFS timetable only a subset is kept (stops and routes, as gzipped JSON).
- No records are corrected or removed at this stage; malformed and partial records are preserved and flagged.

The Silver and Gold tables that this code builds from the data are derivative works under the same attribution requirements.

**No endorsement, no warranty**

This is an independent, non-commercial educational portfolio project. It is not affiliated with, endorsed by, or an official product of Transport for NSW, the NSW Government, Sydney Trains or Open-Meteo, and it uses none of their logos or trade marks. The snapshots are point-in-time copies taken by a best-effort scheduled job; they may be incomplete, delayed or inaccurate and must not be used for journey planning, safety or operational decisions. For current information use the providers' own services.

**Open-Meteo usage note**

Open-Meteo's free API is offered for non-commercial use only. This project calls it once per day for four locations (plus a one-off historical backfill) as a non-commercial educational project. Anyone reusing this code for commercial purposes needs an Open-Meteo API subscription.
