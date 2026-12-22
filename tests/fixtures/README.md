# Test fixture: real Bronze files

Seven unmodified Parquet files and their run manifests from the `data-snapshots` branch at commit `ae0ee5b` (2026-12-22), in the original folder layout. Total size is about 0.35 MB; the limit is 500 KB.

| Source | Batches | Why these |
| :-- | :-- | :-- |
| Open-Meteo | `20261219T124429Z`, `20261220T124654Z` | Both deliver some of the same hours; the second replaces forecasts with later values |
| Sydney Trains | `20261218T152917Z`, `20261220T124655Z` | The first has no manifest; the second has a delay outside the bounds |
| Live Traffic Hazards | `20261218T152918Z`, `20261222T043845Z` | Before and after `raw_properties_json` was removed; the first has no manifest |
| Static GTFS stops | `20261220T124658Z` | Stop list for `UNMATCHED_STOP_ID` |

Do not edit these files. The acceptance tests contain row counts taken from them.

**Attribution**: weather data by [Open-Meteo.com](https://open-meteo.com/) (CC BY 4.0). Transport data by Transport for NSW (CC BY 4.0). Licence details are in the repository `README.md`.
