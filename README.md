# Automated Bronze Snapshots (`data-snapshots`)

This isolated orphan branch stores the automated Bronze snapshots captured by `.github/workflows/scheduled_ingest.yml` (on the `main` branch): Open-Meteo hourly weather, TfNSW Sydney Trains GTFS-Realtime v2 trip updates, TfNSW Live Traffic hazards, and TfNSW Sydney Trains static GTFS stops.

**Do NOT merge this branch into `main`.** Code, tests and documentation live on [`main`](https://github.com/he-jinda/au-fabric-medallion-mcp).

## Layout

```text
bronze/<table_name>/ingestion_date=YYYY-MM-DD/*.parquet            parsed Bronze tables
bronze/_raw_payloads/<table_name>/ingestion_date=YYYY-MM-DD/*.gz   original TfNSW responses, gzipped
bronze/_manifests/ingestion_date=YYYY-MM-DD/*.json                 one run manifest per extraction (SUCCESS / EMPTY / FAILED)
```

Tables: `raw_open_meteo_hourly`, `raw_tfnsw_train_trip_updates`, `raw_tfnsw_traffic_hazards`, `raw_tfnsw_static_stops`.

## Data Sources & Licences

The data on this branch is third-party data. It is **not** covered by the MIT License that applies to the code on `main`; it is redistributed under the providers' own licences:

| Provider | Datasets used | Licence |
| :-- | :-- | :-- |
| [Transport for NSW (TfNSW) Open Data Hub](https://opendata.transport.nsw.gov.au/) | [Public Transport – Realtime Trip Update v2](https://opendata.transport.nsw.gov.au/data/dataset/public-transport-realtime-trip-update-v2) (Sydney Trains), [Public Transport – Timetables – For Realtime](https://opendata.transport.nsw.gov.au/data/dataset/public-transport-timetables-realtime) (Sydney Trains), [Live Traffic Hazards](https://opendata.transport.nsw.gov.au/data/dataset/live-traffic-hazards) | [Creative Commons Attribution 4.0 International (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/) — see the TfNSW [Data Licence](https://opendata.transport.nsw.gov.au/datalicence) |
| [Open-Meteo](https://open-meteo.com/) | Historical Weather (Archive) API and Forecast API, hourly variables for four Sydney locations | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) — see the Open-Meteo [Licence](https://open-meteo.com/en/licence) and [Terms](https://open-meteo.com/en/terms) |

**Attribution**

- Contains data sourced from Transport for NSW (TfNSW Open Data Hub), licensed under CC BY 4.0.
- [Weather data by Open-Meteo.com](https://open-meteo.com/), licensed under CC BY 4.0. Open-Meteo aggregates open data from national weather services; the upstream sources are listed on its licence page.

**Changes made to the data**

- TfNSW Protobuf (GTFS-Realtime), GeoJSON and GTFS CSV responses, and Open-Meteo JSON responses, are parsed and flattened into Parquet tables.
- Audit columns are added to every row (`_source_system`, `_ingestion_ts_utc`, `_batch_id`, `_raw_payload_hash`), and a Sydney local timestamp is derived from the UTC timestamp for reporting.
- The original TfNSW real-time and hazards responses are also kept unmodified as gzipped files (`.pb.gz`, `.geojson.gz`) so the Parquet tables can be rebuilt. For the static GTFS timetable only a subset is kept (stops and routes, as gzipped JSON).
- No records are corrected or removed; malformed and partial records are preserved and flagged.

**No endorsement, no warranty**

This is an independent, non-commercial educational portfolio project. It is not affiliated with, endorsed by, or an official product of Transport for NSW, the NSW Government, Sydney Trains or Open-Meteo. The snapshots are point-in-time copies taken by a best-effort scheduled job; they may be incomplete, delayed or inaccurate and must not be used for journey planning, safety or operational decisions. For current information use the providers' own services.
