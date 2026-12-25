"""Read-only MCP server: lets an AI assistant check the lakehouse.

It has fixed tools and takes no SQL, path or table name from the assistant. It talks
over standard input and output only and opens no network port.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import Annotated, Any, Literal

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))  # for `python mcp_server/server.py`
# FastMCP reads settings from `.env`, where this project keeps its API key.
os.environ["FASTMCP_ENV_FILE"] = os.devnull
# Do not ask PyPI for a newer version.
os.environ["FASTMCP_CHECK_FOR_UPDATES"] = "off"

from fastmcp import FastMCP  # noqa: E402
from fastmcp.exceptions import ToolError  # noqa: E402
from mcp.types import ToolAnnotations  # noqa: E402
from pydantic import Field  # noqa: E402

from mcp_server import checks  # noqa: E402
from src.quality.contracts import CORRIDORS  # noqa: E402

Source = Literal[tuple(checks.RULES)]
Check = Literal[tuple(checks.FIELDS_READ)]
DelayGroup = Literal[tuple(checks.DELAY_GROUPS)]
CorridorCode = Literal[tuple(corridor.code for corridor in CORRIDORS)]

# Information for the client, not a protection.
READ_ONLY = ToolAnnotations(
    readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
)


def create_server(lakehouse_root: Path) -> FastMCP:
    """Create the server for one lakehouse folder."""
    # Unexpected errors can hold local paths, so the assistant does not see them.
    mcp = FastMCP(
        "sydney-lakehouse-qa",
        instructions=(
            "Read-only checks of a lakehouse with Sydney weather, train delays and "
            "road hazards. The figures are finished: quote them, do not calculate new "
            "ones, and repeat the warnings. State the definition behind a figure, such "
            "as what counts as late. If a question can mean different things, ask the "
            "user instead of guessing, and say so if no tool can answer it."
        ),
        mask_error_details=True,
    )

    def run(check: Any, *args: Any) -> dict[str, Any]:
        try:
            return check(lakehouse_root, *args)
        except checks.CheckError as error:
            raise ToolError(str(error)) from None

    @mcp.tool(annotations=READ_ONLY)
    def check_row_counts() -> dict[str, Any]:
        """Count the rows of every table, and check that no source row is lost.

        For each source: captures, source rows, accepted rows, rows set aside in
        quarantine, unexplained rows and the time of the latest successful capture.
        Captures that never happened are not found here: see check_capture_gaps.
        """
        return run(checks.row_counts)

    @mcp.tool(annotations=READ_ONLY)
    def check_capture_gaps() -> dict[str, Any]:
        """Find data that was never captured, and show how old the tables are.

        For trains and hazards: captures per day against the target, the days with the
        fewest captures and the longest gap of each day. For weather: missing hours.
        Use it together with check_row_counts when asked if any data is lost or missing.
        """
        return run(checks.capture_gaps)

    @mcp.tool(annotations=READ_ONLY)
    def inspect_quarantine(
        source: Annotated[
            Source | None, Field(description="Only this source. Default: all.")
        ] = None,
        check: Annotated[
            Check | None, Field(description="Only this failed check. Default: all.")
        ] = None,
        examples: Annotated[
            int,
            Field(description="Example rows to show.", ge=0, le=checks.MAX_EXAMPLES),
        ] = 0,
    ) -> dict[str, Any]:
        """Show how many rows were set aside, by which check, and what it means."""
        return run(checks.quarantine, source, check, examples)

    @mcp.tool(annotations=READ_ONLY)
    def validate_schema_drift() -> dict[str, Any]:
        """Compare the columns of every stored table with the data contracts."""
        return run(checks.schema_drift)

    @mcp.tool(annotations=READ_ONLY)
    def summarize_rain_vs_delays(
        corridor: Annotated[
            CorridorCode | None,
            Field(description="Only stations in this weather corridor. Default: all."),
        ] = None,
    ) -> dict[str, Any]:
        """Compare the share of late train stops between three amounts of rain.

        Shows the sample size of each group and a warning while there is little data.
        """
        return run(checks.rain_vs_delays, corridor)

    @mcp.tool(annotations=READ_ONLY)
    def summarize_delays(
        group_by: Annotated[
            DelayGroup, Field(description="What to compare with each other.")
        ],
    ) -> dict[str, Any]:
        """Show which lines, times of day or stations have the most late trains.

        Shows the sample size of each group and a warning while there is little data.
        """
        return run(checks.delays, group_by)

    return mcp


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--lakehouse-root", type=Path, default=REPO_ROOT / "data" / "lakehouse"
    )
    args = parser.parse_args()
    create_server(args.lakehouse_root).run(show_banner=False)


if __name__ == "__main__":
    main()
