# Read-only MCP server

It lets an AI assistant check the lakehouse and answers with finished figures. MCP (Model Context Protocol) is a standard way to give an assistant tools.

| Tool | Answers |
| :-- | :-- |
| `check_row_counts` | How many rows does each table have, and is any source row lost? |
| `check_capture_gaps` | Which days have too few or too many captures, how long were the gaps, are weather hours missing, and has a source stopped? |
| `inspect_quarantine` | Which rows were set aside, by which check, and what does the check mean? |
| `validate_schema_drift` | Do the stored tables still have the columns and types of the data contracts? |
| `summarize_rain_vs_delays` | How many train stops are late with no, light and more rain, and how much data is behind it? |
| `summarize_delays` | Which lines, times of day or stations have the highest share of late trains? |

## Use it

```bash
pip install -r requirements-mcp.txt -c constraints-dev.txt
python mcp_server/server.py --lakehouse-root data/lakehouse
```

Build the Delta tables first, with the two Phase 2 commands in [`AGENTS.md`](../AGENTS.md) section 6. The default folder is `data/lakehouse`.

Claude Code finds the server through [`.mcp.json`](../.mcp.json) and asks before the first use in an interactive session; `claude -p` loads it without asking. It runs the `python` on your path, so start Claude Code from the environment in which you installed the packages. Other clients can run the command above.

## Why it cannot change data

- The tools are fixed. None takes SQL, a path or free text; sources, checks, corridors and groups come from fixed lists.
- The code imports no function that writes. A test compares its imports with a short list.
- The DuckDB connection is in memory and locked: no files, no extensions, no network, no changed settings.
- The server talks over standard input and output and opens no network port.
- A test starts the real server, uses every tool, and compares all files before and after.

Text from the data sources is not shown, because it could contain instructions for the assistant. Examples show numbers, times and flags; of other text only the length. The exception is `summarize_delays`: it shows names of lines and stations from the official timetable. They are limited to 30 letters, digits and a few signs; this keeps out markup and long text, but cannot tell a name from a short English phrase. Columns that are not in a contract are shown by name only if the name is short and has no spaces or capitals. Unexpected errors reach the assistant without details, because they can contain local paths; the details are in the server log.

## Limits

- It compares stored tables with each other. Single rows lost from a Silver or Gold table after the build are not found, and neither is a capture that is missing in the audit table and has no rows in quarantine. Build the tables again from Bronze for that.
- `check_capture_gaps` does not check the weekly station list.
- While the tables are being built, the counts can differ for a moment.
- It was not tested against Microsoft Fabric or OneLake.
