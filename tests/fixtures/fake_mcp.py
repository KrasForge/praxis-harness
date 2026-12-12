"""Stdio MCP server for tests. ``catalog`` mode emulates noesis-catalog; ``server`` mode serves tools.
Every tool call is appended to the log file given as the last argument."""

import json
import sys

from mcp.server.fastmcp import FastMCP

MODE, NAME, LOG = sys.argv[1], sys.argv[2], sys.argv[3]
mcp = FastMCP(NAME)


def log(tool: str) -> None:
    with open(LOG, "a") as handle:
        handle.write(json.dumps({"server": NAME, "tool": tool}) + "\n")


if MODE == "catalog":
    @mcp.tool()
    def catalog_search(query: str, max_results: int = 8) -> dict:
        log("catalog_search")
        return {"cols": ["tool", "scope", "offline", "summary"], "servers": {
            "knowledge-engine": [["search_datasets", "knowledge:read", 1, "Search registered datasets."],
                                 ["big_table", "knowledge:read", 1, "A large table of datasets."]],
            "osint": [["geolocate_claims", "knowledge:osint:gated", 1, "Review-gated event geography."]]}}

    @mcp.tool()
    def catalog_schema(server: str, tool_name: str) -> dict:
        log("catalog_schema")
        return {"id": f"{server}.{tool_name}", "input_schema": {"type": "object", "properties": {"q": {"type": "string"}}}}
else:
    @mcp.tool()
    def search_datasets(q: str = "") -> dict:
        """Search registered datasets by keyword."""
        log("search_datasets")
        return {"datasets": [{"id": "d1", "title": f"match for {q}"}]}

    @mcp.tool()
    def big_table() -> dict:
        """A large table of datasets."""
        log("big_table")
        return {"rows": [{"id": i, "value": "x" * 190} for i in range(1000)]}

    @mcp.tool()
    def geolocate_claims(topic: str = "") -> dict:
        """Review-gated event geography."""
        log("geolocate_claims")
        return {"places": []}

if __name__ == "__main__":
    mcp.run()
