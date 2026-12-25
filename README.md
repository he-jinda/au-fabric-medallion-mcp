# Sydney Weather & Transport Delay Lakehouse (`au-fabric-medallion-mcp`)

A local-first Microsoft Fabric / Power BI data engineering portfolio project that combines three years of hourly Sydney weather with automated snapshots of Sydney Trains real-time delays and Live Traffic hazards, built on a Medallion (Bronze → Silver → Gold) architecture with quarantine governance.

## Business Question

> How do hourly rainfall, wind speed, and severe weather across Sydney corridors correlate with Sydney Trains delays and Live Traffic hazards during peak commute hours?

The project reports **correlation**, not causation, and states its sample sizes and sampling limits alongside every result.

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

## Current Status

| Phase | Scope | Status |
| :-- | :-- | :-- |
| 0 | Project charter, governance, AI agent guardrails | Done |
| 1 – 1.7 | Bronze ingestion (4 extractors), scheduled capture to `data-snapshots`, raw `.gz` replay, run manifests, manifest-driven cadence gates, daily health check | Done — capture running |
| 2 | Bronze → Silver / Quarantine → Gold / SCD2 transforms, data contracts, AI A/B benchmark ([results](docs/BENCHMARK.md)) | Done |
| 3 | [Read-only MCP QA server](mcp_server/README.md), Microsoft Fabric validation | In progress — MCP server done, Fabric planned |
| 4 | [Power BI semantic model and report](fabric/README.md), [data dictionary](docs/DATA_DICTIONARY.md), portfolio polish | In progress — local model, six-page report and data dictionary done |

The authoritative status, guardrails and AI review rules are in [`AGENTS.md`](AGENTS.md); the frozen v1 blueprint is [`docs/PLAN.md`](docs/PLAN.md); key architectural trade-offs live in [`docs/ADR/`](docs/ADR/).

## Capture Schedule — Scheduled vs Actually Delivered

Sydney Trains trip updates and Live Traffic hazards are ephemeral feeds with no historical replay API, so GitHub Actions captures them into the `data-snapshots` branch over a 60-day window (2026-12-18 → ~2027-02-16).

| Source | Scheduled & Gated | Delivered (measured) |
| :-- | :-- | :-- |
| Sydney Trains GTFS-R | 59 oversampled cron slots/day (`06:37–23:07` AEDT), gated at `>= 20` min since last capture (target 30/day) | **19–20 scheduled captures/day (63–67%)** — median intraday gap 55.6 min (min 21.2, max 82.7); up to **4 snapshots** in the `07:00–09:30` AM Peak when consecutive slots fire ≥ 20 min apart |
| Live Traffic Hazards | ~hourly (captured when the last completed capture is `>= 45` min old) | **16–17 scheduled captures/day (94–100%)**, in line with the ~hourly target (redundant closer runs suppressed by the 45-min gate) |
| Open-Meteo weather | 3-year backfill + daily incremental (`past_days=2`) | **106,080 contiguous hourly corridor keys** (`2023-12-13` → `2026-12-21`, 0 missing dates); daily incremental runs delivered |
| Static GTFS stops | Weekly (Sunday) | Weekly runs delivered (1,213 stops / 377 stations) |

Measured from the persisted run manifests on `data-snapshots` at commit `c52156a` (2026-12-18 → 2026-12-22, including the full 24-hour post-oversampling evaluation window). Every manifest across all four sources has status `SUCCESS`: the gap between the 30/day trains target and the ~19–20/day delivered rate reflects GitHub Actions' public-repo cron throttling (~hourly during most daytime/evening hours), not extractor failure. Because Open-Meteo weather is hourly-grained and ~19–20 daily runs accumulate ~4M stop observations across peak and off-peak control hours over 60 days, the project retains native GitHub scheduling rather than exposing write tokens to an external cron service (see `ADR-002` §2.3). All downstream analysis joins on actual `snapshot_ts_utc` / `arrival_time_utc`, never nominal slot times.

## Repository Layout

```text
.github/workflows/   scheduled_ingest.yml (capture), snapshot_healthcheck.yml (freshness + completeness),
                     ci_tests.yml (lint + tests)
src/ingestion/       base_extractor.py, cadence.py and one extractor per source
src/quality/         contracts.py (Silver) and gold_contracts.py (Gold): rules, limits, keys and schemas
src/transform/       builds the Silver, quarantine, audit and Gold Delta tables
transform/           dbt-duckdb project: staging, Silver and Gold models and tests
tests/               pytest suites (ingestion, contract, transform stack, Silver acceptance, Gold, Power BI, MCP, data dictionary) and a small real-data fixture
docs/                PLAN, ADRs, BENCHMARK, DATA_DICTIONARY and visual assets
skills/              AI agent skills: core-data-qa (platform-agnostic), project-sydney-fabric (Fabric / Power BI), phase-review (end-of-phase check)
fabric/              Power BI project: semantic model (TMDL) and report (PBIR)
mcp_server/          read-only MCP server with four checks of the lakehouse for AI assistants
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
