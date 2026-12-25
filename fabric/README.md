# Power BI project

`workspace/SydneyTransportWeather.pbip` holds the semantic model (TMDL) and the report (PBIR) as text files. No data is stored in Git.

## Open it locally

1. Build the Delta tables with the two Phase 2 commands in [`AGENTS.md`](../AGENTS.md) section 6.
2. Open the `.pbip` file in Power BI Desktop. No sign-in is needed.
3. In **Transform data > Edit parameters**, set `LakehousePath` to the absolute path of your lakehouse folder.
4. Select **Refresh**.

Power BI writes your path into `expressions.tmdl` when you save. Set it back to `C:\au-fabric-lakehouse` before a commit; `tests/test_power_bi_model.py` checks this.

## Pages

| Page | Question |
| :-- | :-- |
| Overview | How punctual are the trains, and how much data is there? |
| Rain and delays | Are trains late more often when it rains? |
| Rain trend | Do delays move together with rain, hour by hour? |
| Lines and stations | Which lines and stations have the most late stops? |
| Road hazards | When and where do road hazards begin, and does rain matter? |
| Data quality | How far can the figures be trusted? |

## Rules

- The model has the tables and columns of `src/quality/gold_contracts.py`, and the audit and quarantine tables of `src/quality/contracts.py` without the raw source rows. It has no calculated columns, so that it can move to Direct Lake.
- `late_limit` is a small table written in the model. It reads no other table.
- Rates of lines, stations and hours are blank below 100 stop records.
- The synonyms in `cultures/en-US.tmdl` are for Copilot and Fabric data agents. They are not tested with either.
- Direct Lake and Microsoft Fabric are not tested yet. The local model imports the Delta tables.
- On-time figures use the latest published delay and are not the official TfNSW punctuality figures.
