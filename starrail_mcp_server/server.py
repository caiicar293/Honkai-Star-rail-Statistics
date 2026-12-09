"""
MCP Server for Honkai Star Rail DuckDB Database
Connects Claude to: D:\OneDrive\Honkai_star_rail_Scanner\starrail_data.db

Requirements:
    pip install mcp duckdb
"""

import json
import duckdb
from pathlib import Path
from mcp.server import Server
from mcp.server.stdio import stdio_server
from mcp import types
import os 
from dotenv import load_dotenv
load_dotenv()

# ── Config ───────────────────────────────────────────────────────────────────
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, '..', os.getenv("DB_File"))
GUIDE_PATH = os.path.join(BASE_DIR, "DUCKDB_GUIDE.md")

# Set once get_database_guide has been called in this server process, so
# repeat calls return a one-line reminder instead of the full guide again
# (the guide is ~9 KB — re-reading it on every call would waste tokens).
_GUIDE_READ = False

# ── Server setup ─────────────────────────────────────────────────────────────
app = Server("starrail-duckdb")

# ── Helpers ──────────────────────────────────────────────────────────────────
def run_query(sql: str) -> list[dict]:
    with duckdb.connect(DB_PATH, read_only=True) as con:
        rel = con.execute(sql)
        cols = [d[0] for d in rel.description]
        return [dict(zip(cols, row)) for row in rel.fetchall()]

# ── Tools ────────────────────────────────────────────────────────────────────
@app.list_tools()
async def list_tools() -> list[types.Tool]:
    return [
        types.Tool(
            name="get_database_guide",
            description=(
                "Read the DuckDB guide BEFORE using list_tables, describe_table, "
                "or query. It explains the concepts agents get wrong on first try: "
                "node 0 is the combined total (never average nodes 0-3), eidolon "
                "levels are at/up_to ranges with exact rows only for E0/E1/E2/E6, "
                "meta-summary lists are node-0 only, and per-eidolon shares come "
                "from the *_by_cost_* tables. Call this once per session, "
                "before your first list_tables / describe_table / query call. "
                "Do not call it again in the same session — repeat calls "
                "return only a short reminder, not the full guide."
            ),
            inputSchema={"type": "object", "properties": {}, "required": []},
        ),
        types.Tool(
            name="list_tables",
            description="List all tables in the Star Rail DuckDB database. Call get_database_guide first.",
            inputSchema={"type": "object", "properties": {}, "required": []},
        ),
        types.Tool(
            name="describe_table",
            description="Show the columns and data types for a specific table. Call get_database_guide first.",
            inputSchema={
                "type": "object",
                "properties": {
                    "table": {"type": "string", "description": "Table name to describe"}
                },
                "required": ["table"],
            },
        ),
        types.Tool(
            name="query",
            description=(
                "Run a read-only SQL SELECT query against the Star Rail DuckDB database. "
                "Returns up to 500 rows. Only SELECT statements are allowed. "
                "Call get_database_guide first — in particular, filter node = 0 "
                "(it is the combined total) and never average nodes 0-3."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "sql": {"type": "string", "description": "SQL SELECT statement to execute"}
                },
                "required": ["sql"],
            },
        ),
    ]


@app.call_tool()
async def call_tool(name: str, arguments: dict) -> list[types.TextContent]:
    global _GUIDE_READ
    # The guide needs no database, so it works even when the DB is missing.
    if name == "get_database_guide":
        if _GUIDE_READ:
            text = (
                "Guide already read this session — no need to call this again. "
                "Key rules: node 0 is the combined total (never average nodes 0-3); "
                "eidolon levels are at/up_to ranges, exact rows only for E0/E1/E2/E6; "
                "meta-summary lists are node-0 only; per-eidolon shares come from "
                "the *_by_cost_* tables."
            )
            return [types.TextContent(type="text", text=text)]
        try:
            text = Path(GUIDE_PATH).read_text(encoding="utf-8")
        except FileNotFoundError:
            text = f"Error: Database guide not found at {GUIDE_PATH}"
        _GUIDE_READ = True
        return [types.TextContent(type="text", text=text)]

    if not Path(DB_PATH).exists():
        return [types.TextContent(type="text", text=f"Error: Database not found at {DB_PATH}")]

    try:
        if name == "list_tables":
            rows = run_query("SHOW TABLES")
            tables = [r["name"] for r in rows]
            text = "Tables in database:\n" + "\n".join(f"  • {t}" for t in tables)

        elif name == "describe_table":
            table = arguments["table"]
            cols = run_query(f"DESCRIBE {table}")
            lines = [f"  {c['column_name']} ({c['column_type']})" for c in cols]
            text = f"Columns in '{table}':\n" + "\n".join(lines)

        elif name == "query":
            sql = arguments["sql"].strip()
            forbidden = ("insert", "update", "delete", "drop", "create", "alter", "truncate")
            if any(sql.lower().startswith(kw) for kw in forbidden):
                return [types.TextContent(type="text", text="Error: Only SELECT queries are allowed.")]
            rows = run_query(sql)[:500]
            if not rows:
                text = "Query returned no results."
            else:
                text = f"{len(rows)} row(s) returned:\n" + json.dumps(rows, indent=2, default=str)

        else:
            text = f"Error: Unknown tool '{name}'"

    except Exception as exc:
        text = f"Error: {exc}"

    return [types.TextContent(type="text", text=text)]


# ── Entry point ──────────────────────────────────────────────────────────────
async def main():
    async with stdio_server() as (read_stream, write_stream):
        await app.run(read_stream, write_stream, app.create_initialization_options())

if __name__ == "__main__":
    import asyncio
    asyncio.run(main())