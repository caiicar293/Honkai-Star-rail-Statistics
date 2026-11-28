"""
generate_dashboards.py
-----------------------
Unified generator for HSR endgame telemetry dashboards.
Builds Character, Archetype, and Team stats across all modes,
plus the root index.html routing hub.

Usage:
    python generate_dashboards.py --version 4.3.1
    python generate_dashboards.py --version 4.3.1 --db path/to/hsr.duckdb

Outputs to:
    docs/
    ├── index.html
    ├── moc/
    ├── apoc/
    ├── pure_fiction/
    └── anomaly_arbitration/

Each mode folder holds ONE page per dashboard type, named without a version
(e.g. docs/moc/moc_characters.html). The page is a static shell that loads
{prefix}_{version}_{page}_data.json.br at runtime and switches between them
in-page, so regenerating for a new version overwrites the same HTML file
instead of leaving a version-named duplicate behind. Only the compressed
data files keep the version in their names, since the version switcher needs
one per version.
"""

import argparse
import json
import math
import os
import sys
from pathlib import Path
from dotenv import load_dotenv
try:
    import duckdb
except ImportError:  # optional: --step pages --no-db renders HTML without it
    duckdb = None
import gzip
import brotli
from jinja2 import Environment, FileSystemLoader, select_autoescape

load_dotenv()

class DashboardGenerator:
    def get_env_list(key):
            val = os.getenv(key)
            return val.split(",") if val else []
        
        
        
    # Core mode configurations mapped to their specific database tables and output routes
    MODE_CONFIG = {
        "moc": {
            "folder": "moc",
            "file_prefix": "moc",
            "char_db_mode": "MOC",
            "versions": get_env_list("MOC_VERSIONS"),
            "arch_table": "moc_stats_archetypes",
            "team_table": "moc_stats_teams",
            "cost_archetype_table": "moc_by_cost_archetypes",
            "cost_team_table": "moc_by_cost_teams",
            "cost_char_table": "moc_by_cost_chars",
            "cost_char_eidolon_table": "moc_by_cost_chars_by_eidolon",
            "cost_char_no_eidolon_table": "moc_by_cost_chars_no_eidolon",
            "duo_table": "moc_stats_duos",
            "mode_label": "MOC",
            "full_name": "Memory of Chaos",
            "subtitle": "FLOOR 12",
            "dim_field": "node",
            "dim_label": "Node",
            "dim_values": [0, 1, 2,3],
            "planner_dims": [1, 2, 3],
            "dim_group_labels": {0: "NODE 0 — All Nodes", 1: "NODE 1 — First Half", 2: "NODE 2 — Second Half", 3: "NODE 3 — Third Half"},
            "dim_btn_label": lambda d: f"N{d}",
            "is_legacy": False,
        },
        "moc_legacy": {
            "folder": "moc",
            "file_prefix": "moc",
            "char_db_mode": "MOC_LEGACY",
            "versions": get_env_list("MOC_VERSIONS_LEGACY"),
            "arch_table": "moc_stats_archetypes",
            "team_table": "moc_stats_teams",
            "duo_table": "moc_stats_duos",
            "mode_label": "MOC",
            "full_name": "Memory of Chaos",
            "subtitle": "FLOOR 10",
            "dim_field": "node",
            "dim_label": "Node",
            "dim_values": [0, 1, 2],
            "dim_group_labels": {0: "NODE 0 — All Nodes", 1: "NODE 1 — First Half", 2: "NODE 2 — Second Half"},
            "dim_btn_label": lambda d: f"N{d}",
            "is_legacy": True,
        },
        "moc_late_legacy": {
            "folder": "moc",
            "file_prefix": "moc",
            "char_db_mode": "MOC_LATE_LEGACY",
            "versions": get_env_list("MOC_VERSIONS_LATE_LEGACY"),
            "arch_table": "moc_stats_archetypes",
            "team_table": "moc_stats_teams",
            "duo_table": "moc_stats_duos",
            "mode_label": "MOC",
            "full_name": "Memory of Chaos",
            "subtitle": "FLOOR 10",
            "dim_field": "node",
            "dim_label": "Node",
            "dim_values": [0, 1, 2],
            "dim_group_labels": {0: "NODE 0 — All Nodes", 1: "NODE 1 — First Half", 2: "NODE 2 — Second Half"},
            "dim_btn_label": lambda d: f"N{d}",
            "is_legacy": True,
        },
        "apoc": {
            "folder": "apoc",
            "file_prefix": "apoc",
            "char_db_mode": "APOC",
            "versions": get_env_list("APOC_VERSIONS"),
            "arch_table": "apoc_stats_archetypes",
            "team_table": "apoc_stats_teams",
            "cost_team_table": "apoc_by_cost_teams",
            "cost_archetype_table": "apoc_by_cost_archetypes",
            "cost_char_table": "apoc_by_cost_chars",
            "cost_char_eidolon_table": "apoc_by_cost_chars_by_eidolon",
            "cost_char_no_eidolon_table": "apoc_by_cost_chars_no_eidolon",
            "duo_table": "apoc_stats_duos",
            "mode_label": "APOC",
            "full_name": "Apocalyptic Shadow",
            "subtitle": "FLOOR 4",
            "dim_field": "node",
            "dim_label": "Node",
            "dim_values": [0, 1, 2, 3],
            "planner_dims": [1, 2, 3],
            "dim_group_labels": {0: "NODE 0 — All Nodes", 1: "NODE 1 — First Half", 2: "NODE 2 — Second Half", 3: "NODE 3 — Third Half"},
            "dim_btn_label": lambda d: f"N{d}",
            "is_legacy": False,
            "dist_bin_width": 50,
            "dist_max_bins": 80,
        },
        "pf": {
            "folder": "pure_fiction",
            "file_prefix": "pure_fiction",
            "char_db_mode": "PURE_FICTION",
            "versions": get_env_list("PF_VERSIONS"),
            "arch_table": "pure_fiction_stats_archetypes",
            "team_table": "pure_fiction_stats_teams",
            "cost_team_table": "pure_fiction_by_cost_teams",
            "cost_archetype_table": "pure_fiction_by_cost_archetypes",
            "cost_char_table": "pure_fiction_by_cost_chars",
            "cost_char_eidolon_table": "pure_fiction_by_cost_chars_by_eidolon",
            "cost_char_no_eidolon_table": "pure_fiction_by_cost_chars_no_eidolon",
            "duo_table": "pure_fiction_stats_duos",
            "mode_label": "Pure Fiction",
            "full_name": "Pure Fiction",
            "subtitle": "FLOOR 4",
            "dim_field": "node",
            "dim_label": "Node",
            "dim_values": [0, 1, 2, 3],
            "planner_dims": [1, 2, 3],
            "dim_group_labels": {0: "NODE 0 — All Nodes", 1: "NODE 1 — First Half", 2: "NODE 2 — Second Half", 3: "NODE 3 — Third Half"},
            "dim_btn_label": lambda d: f"N{d}",
            "is_legacy": False,
            "dist_bin_width": 500,
            "dist_max_bins": 80,
        },
        "pf_legacy": {
            "folder": "pure_fiction",
            "file_prefix": "pure_fiction",
            "char_db_mode": "PURE_FICTION_LEGACY",
            "versions": get_env_list("PF_VERSIONS_LEGACY"),
            "arch_table": "pure_fiction_stats_archetypes",
            "team_table": "pure_fiction_stats_teams",
            "duo_table": "pure_fiction_stats_duos",
            "mode_label": "Pure Fiction",
            "full_name": "Pure Fiction",
            "subtitle": "FLOOR 4",
            "dim_field": "node",
            "dim_label": "Node",
            "dim_values": [0, 1, 2, 3],
            "dim_group_labels": {0: "NODE 0 — All Nodes", 1: "NODE 1 — First Half", 2: "NODE 2 — Second Half", 3: "NODE 3 — Third Half"},
            "dim_btn_label": lambda d: f"N{d}",
            "is_legacy": True,
            "dist_bin_width": 500,
            "dist_max_bins": 80,
        },
        "anomaly": {
            "folder": "anomaly_arbitration",
            "file_prefix": "anomaly",
            "char_db_mode": "ANOMALY",
            "versions": get_env_list("ANOMALY_VERSIONS"),
            "arch_table": "anomaly_stats_archetypes",
            "team_table": "anomaly_stats_teams",
            "cost_team_table": "anomaly_by_cost_teams",
            "cost_archetype_table": "anomaly_by_cost_archetypes",
            "cost_char_table": "anomaly_by_cost_chars",
            "cost_char_eidolon_table": "anomaly_by_cost_chars_by_eidolon",
            "cost_char_no_eidolon_table": "anomaly_by_cost_chars_no_eidolon",
            "duo_table": "anomaly_stats_duos",
            "mode_label": "Anomaly",
            "full_name": "Anomaly Arbitration",
            "subtitle": "FLOORS 0–4 + HARD",
            "dim_field": "floor",
            "dim_label": "Floor",
            "dim_values": [0, 1, 2, 3, 4, 5],
            "planner_dims": [1, 2, 3],
            "dim_group_labels": {0: "FLOOR 0", 1: "FLOOR 1", 2: "FLOOR 2", 3: "FLOOR 3", 4: "FLOOR 4", 5: "FLOOR 5 (HARD)"},
            "dim_btn_label": lambda d: f"F{d}" if d != 5 else "F5*",
            "is_legacy": False,
        }
    }

    CHAR_TABLE = "character_stats"

    def __init__(self, db_path: Path, icons_path: Path, template_dir: Path, output_base: Path,
                 connect: bool = True):
        self.db_path = db_path
        self.output_base = output_base
        self.template_dir = template_dir

        # Initialize dependencies
        self._check_paths(require_db=connect)
        if connect:
            if duckdb is None:
                sys.exit(
                    "[ERROR] duckdb is not installed. To re-render HTML from the "
                    "*_data.json.br files already in docs/, run with "
                    "--step pages --no-db (no statistics are recompiled)."
                )
            self.conn = duckdb.connect(str(self.db_path), read_only=True)
        else:
            self.conn = None
        self.icons = self._load_icons(icons_path)
        self.env = Environment(
            loader=FileSystemLoader(str(self.template_dir)),
            autoescape=select_autoescape(disabled_extensions=["j2", "html"])
        )

    def _check_paths(self, require_db: bool = True):
        if require_db and not self.db_path.exists():
            sys.exit(f"[ERROR] Database not found: {self.db_path}")
        if not self.template_dir.exists():
            sys.exit(f"[ERROR] Template directory not found: {self.template_dir}")

    def _load_icons(self, icons_path: Path) -> dict:
        if not icons_path.exists():
            print(f"[WARN] Icons file skipped. Not found at {icons_path}")
            return {}
        with open(icons_path, encoding="utf-8") as f:
            return json.load(f)

    def _clean_rows(self, cursor) -> list[dict]:
        cols = [desc[0] for desc in cursor.description]
        rows = []
        for raw in cursor.fetchall():
            row = dict(zip(cols, raw))
            for k, v in row.items():
                if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
                    row[k] = None
            rows.append(row)
        return rows

    def _bin_distributions(self, rows: list[dict], cfg: dict) -> list[dict]:
        """Rebins each row's Scores_Distributions into fixed-width bins whose
        labels are the bin's MIN value (e.g. 0, 50, 100, 150, ... for APOC at
        width 50; 0, 500, 1000, 1500, ... for Pure Fiction at width 500). Counts
        from distinct scores landing in the same bin are summed, and anything
        above the last bin is clamped into it. Modes without dist_bin_width
        pass through untouched."""
        width = cfg.get("dist_bin_width")
        if not width:
            return rows
        max_val = width * cfg.get("dist_max_bins", 80)
        for row in rows:
            dist = row.get("Scores_Distributions")
            if not dist:
                continue
            bins: dict[int, int] = {}
            for item in dist:
                score = item.get("Scores")
                count = item.get("count") or 0
                if score is None:
                    continue
                b = int(math.floor(score / width)) * width
                if b > max_val:
                    b = max_val
                bins[b] = bins.get(b, 0) + count
            row["Scores_Distributions"] = [
                {"Scores": b, "count": c} for b, c in sorted(bins.items())
            ]
        return rows

    def _has_data(self, table: str, version: str, mode_col: str = None, mode_val: str = None) -> bool:
        if mode_col:
            res = self.conn.execute(f'SELECT COUNT(*) FROM {table} WHERE "version" = ? AND "{mode_col}" = ?', [version, mode_val]).fetchone()
        else:
            res = self.conn.execute(f"SELECT COUNT(*) FROM {table} WHERE version = ?", [version]).fetchone()
        return res[0] > 0

    # -- Data Fetching --------------------------------------------------------

    def fetch_characters(self, cfg: dict, version: str) -> list[dict]:
        dim_field = cfg["dim_field"]
        placeholders = ", ".join(["?" for _ in cfg["dim_values"]])
        eid_select = ", ".join(f'"{e}" AS "{e}"' for e in [f"Eidolon_{i}_pct_pct" for i in range(7)]) if not cfg["is_legacy"] else ", ".join(f'NULL AS "Eidolon_{i}_pct_pct"' for i in range(7))

        sql = f"""
            SELECT
                "Rank", "version", "at_eidolon_level", "up_to_eidolon_level",
                "{dim_field}", "Character", "Appearance_Rate_pct", "Samples",
                "Min_Score", "Percentile_25", "Median_Score", "Percentile_75",
                "Average_Score", "Std_Dev", "Max_Score", "Sustain_Samples",
                "Sustain_Percentage", "Total_Full_Clears", "Full_Clear_Rate_pct",
                "rarity", "path", "element", "role",
                {eid_select}, Scores_Distributions,"Lightcones_right"
            FROM {self.CHAR_TABLE}
            WHERE "version" = ? AND "mode" = ? AND "{dim_field}" IN ({placeholders})
            ORDER BY "{dim_field}", "at_eidolon_level", "up_to_eidolon_level", "Rank"
        """
        params = [version, cfg["char_db_mode"]] + cfg["dim_values"]
        return self._bin_distributions(self._clean_rows(self.conn.execute(sql, params)), cfg)

    def fetch_archetypes(self, cfg: dict, version: str) -> list[dict]:
        dim_field = cfg["dim_field"]
        placeholders = ", ".join(["?" for _ in cfg["dim_values"]])
        sql = f"""
            SELECT
                Rank, version, at_eidolon_level, up_to_eidolon_level,
                {dim_field}, Archetype_Core, Usage_pct, Samples,
                Sustain_Percentage, Sustain_Samples, Full_Clear_Rate_pct, Total_Full_Clears,
                Min_Score, Percentile_25,
                Median_Score, Percentile_75, Average_Score, Max_Score, Std_Dev, Scores_Distributions
            FROM {cfg['arch_table']}
            WHERE version = ? AND {dim_field} IN ({placeholders})
            ORDER BY {dim_field}, at_eidolon_level, up_to_eidolon_level, Rank
        """
        params = [version] + cfg["dim_values"]
        return self._bin_distributions(self._clean_rows(self.conn.execute(sql, params)), cfg)

    def fetch_cost_teams(self, cfg: dict, version: str) -> list[dict]:
        dim_field = cfg["dim_field"]
        placeholders = ", ".join(["?" for _ in cfg["dim_values"]])
        sql = f"""
            SELECT
                Rank, version, estimated_min_cost, estimated_max_cost,
                {dim_field}, max_eidolon, Team, Archetype_Core, has_sustain,
                Appearance_Rate_pct, Samples, Total_Full_Clears,
                Full_Clear_Rate_pct, Min_Score, Percentile_25, Median_Score,
                Percentile_75, Average_Score, Std_Dev, Max_Score, Scores_Distributions
            FROM {cfg['cost_team_table']}
            WHERE version = ? AND {dim_field} IN ({placeholders})
            ORDER BY {dim_field}, estimated_min_cost, max_eidolon, Rank
        """
        params = [version] + cfg["dim_values"]
        rows = self._clean_rows(self.conn.execute(sql, params))
        for row in rows:
            row["has_sustain"] = bool(row.get("has_sustain") or False)
        return self._bin_distributions(rows, cfg)
    
    def fetch_cost_archetypes(self, cfg: dict, version: str) -> list[dict]:
        dim_field = cfg["dim_field"]
        placeholders = ", ".join(["?" for _ in cfg["dim_values"]])
        sql = f"""
            SELECT
                Rank, version, estimated_min_cost, estimated_max_cost,
                {dim_field}, max_eidolon, Archetype_Core, Usage_pct,
                Sustain_Samples, Sustain_Percentage, Samples, Total_Full_Clears,
                Full_Clear_Rate_pct, Min_Score, Percentile_25, Median_Score,
                Percentile_75, Average_Score, Std_Dev, Max_Score, Scores_Distributions
            FROM {cfg['cost_archetype_table']}
            WHERE version = ? AND {dim_field} IN ({placeholders})
            ORDER BY {dim_field}, estimated_min_cost, max_eidolon, Rank
        """
        params = [version] + cfg["dim_values"]
        return self._bin_distributions(self._clean_rows(self.conn.execute(sql, params)), cfg)

    def fetch_cost_chars(self, cfg: dict, version: str) -> list[dict]:
        """By-cost characters: one row per (Character, cost bracket, max_eidolon)
        combo. Character already encodes its own eidolon, e.g. 'Acheron(E2)'."""
        dim_field = cfg["dim_field"]
        placeholders = ", ".join(["?" for _ in cfg["dim_values"]])
        sql = f"""
            SELECT
                Rank, version, estimated_min_cost, estimated_max_cost,
                {dim_field}, max_eidolon, Character,
                Appearance_Rate_pct, Samples, Total_Full_Clears,
                Full_Clear_Rate_pct, Sustain_Samples, Sustain_Percentage,
                Min_Score, Percentile_25, Median_Score,
                Percentile_75, Average_Score, Std_Dev, Max_Score, Scores_Distributions
            FROM {cfg['cost_char_table']}
            WHERE version = ? AND {dim_field} IN ({placeholders}) AND Character IS NOT NULL
            ORDER BY {dim_field}, estimated_min_cost, max_eidolon, Rank
        """
        params = [version] + cfg["dim_values"]
        return self._bin_distributions(self._clean_rows(self.conn.execute(sql, params)), cfg)

    def fetch_cost_chars_by_eidolon(self, cfg: dict, version: str) -> list[dict]:
        """By-cost characters aggregated purely by (Character, Eidolon) — ignores
        estimated_min_cost/estimated_max_cost and max_eidolon entirely, and ignores
        at_eidolon_level/up_to_eidolon_level (constant/irrelevant for this table)."""
        dim_field = cfg["dim_field"]
        placeholders = ", ".join(["?" for _ in cfg["dim_values"]])
        sql = f"""
            SELECT
                Rank, version, {dim_field}, Character_Eidolon,
                Appearance_Rate_pct, Samples, Total_Full_Clears,
                Full_Clear_Rate_pct, Sustain_Samples, Sustain_Percentage,
                Min_Score, Percentile_25, Median_Score,
                Percentile_75, Average_Score, Std_Dev, Max_Score, Scores_Distributions
            FROM {cfg['cost_char_eidolon_table']}
            WHERE version = ? AND {dim_field} IN ({placeholders}) AND Character_Eidolon IS NOT NULL
            ORDER BY {dim_field}, Rank
        """
        params = [version] + cfg["dim_values"]
        return self._bin_distributions(self._clean_rows(self.conn.execute(sql, params)), cfg)

    def fetch_cost_chars_no_eidolon(self, cfg: dict, version: str) -> list[dict]:
        """By-cost characters with every eidolon dimension stripped out: one row
        per (Character, cost bracket, node/floor). Equivalent to grouping
        by_cost_chars by (Character base name, cost bracket) while pooling over
        max_eidolon AND the character's own eidolon. The source table has no
        max_eidolon column and Character is the bare name (no '(E#)' suffix)."""
        dim_field = cfg['dim_field']
        placeholders = ', '.join(['?' for _ in cfg['dim_values']])
        sql = f"""
            SELECT
                Rank, version, estimated_min_cost, estimated_max_cost,
                {dim_field}, Character,
                Appearance_Rate_pct, Samples, Total_Full_Clears,
                Full_Clear_Rate_pct, Sustain_Samples, Sustain_Percentage,
                Min_Score, Percentile_25, Median_Score,
                Percentile_75, Average_Score, Std_Dev, Max_Score, Scores_Distributions
            FROM {cfg['cost_char_no_eidolon_table']}
            WHERE version = ? AND {dim_field} IN ({placeholders}) AND Character IS NOT NULL
            ORDER BY {dim_field}, estimated_min_cost, Rank
        """
        params = [version] + cfg['dim_values']
        return self._bin_distributions(self._clean_rows(self.conn.execute(sql, params)), cfg)

    def fetch_duos(self, cfg: dict, version: str) -> list[dict]:
        dim_field = cfg["dim_field"]
        placeholders = ", ".join(["?" for _ in cfg["dim_values"]])
        sql = f"""
            SELECT
                version, at_eidolon_level, up_to_eidolon_level,
                {dim_field}, Antecedent, Consequent, Samples,
                Appearance_Rate_pct, Confidence, Lift, Leverage, Conviction,
                Zhang, Certainty, Jaccard,
                Total_Sustains, Sustain_Percentage, Total_Full_Clears, Full_Clear_Rate_pct,
                Percentile_25, Median_Score, Percentile_75, Std_Dev,
                Min_Score, Average_Score, Max_Score, Scores_Distributions
            FROM {cfg['duo_table']}
            WHERE version = ? AND {dim_field} IN ({placeholders})
            ORDER BY {dim_field}, at_eidolon_level, up_to_eidolon_level, Appearance_Rate_pct DESC
        """
        params = [version] + cfg["dim_values"]
        return self._bin_distributions(self._clean_rows(self.conn.execute(sql, params)), cfg)

    def fetch_teams(self, cfg: dict, version: str) -> list[dict]:
        dim_field = cfg["dim_field"]
        placeholders = ", ".join(["?" for _ in cfg["dim_values"]])
        sql = f"""
            SELECT
                Rank, version, at_eidolon_level, up_to_eidolon_level,
                {dim_field}, Team, Archetype_Core, Appearance_Rate_pct, Samples, Min_Score,
                Percentile_25, Median_Score, Percentile_75, Average_Score,
                Std_Dev, Max_Score, Full_Clear_Rate_pct, Total_Full_Clears, "Sustain?" AS sustain, Scores_Distributions
            FROM {cfg['team_table']}
            WHERE version = ? AND {dim_field} IN ({placeholders})
            ORDER BY {dim_field}, at_eidolon_level, up_to_eidolon_level, Rank
        """
        params = [version] + cfg["dim_values"]
        rows = self._clean_rows(self.conn.execute(sql, params))
        for row in rows:
            row["Sustain?"] = bool(row.pop("sustain", False) or False)
        return self._bin_distributions(rows, cfg)

    # -- Rendering ------------------------------------------------------------

    def _write_gz_json(self, out_dir: Path, filename: str, data) -> None:
        with gzip.open(out_dir / filename, 'wb', compresslevel=9) as f:
            f.write(json.dumps(data, ensure_ascii=False).encode('utf-8'))

    def _write_brotli_json(self, out_dir: Path, filename: str, data) -> None:
        with open(out_dir / filename, 'wb') as f:
            f.write(brotli.compress(json.dumps(data, ensure_ascii=False).encode('utf-8'),quality = 8))

    def _write_json(self, out_dir: Path, filename: str, data) -> None:
        with open(out_dir / filename, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False)

    def page_path(self, mode_dir: Path, cfg: dict, page_suffix: str) -> Path:
        """Canonical HTML path for a dashboard page — deliberately WITHOUT the
        version, so a new version overwrites the existing page instead of
        adding a {prefix}_{version}_{page}.html duplicate (same as
        docs/network/index.html and docs/trends/index.html)."""
        return mode_dir / f"{cfg['file_prefix']}_{page_suffix}.html"

    def _discover_versions(self, mode_dir: Path, prefix: str, page: str) -> list[dict]:
        """Scans mode_dir for every already-generated {prefix}_{ver}_{page}_data.json.br
        file and returns [{"label": "4.3.2", "safe": "4_3_2"}, ...] sorted newest-first.
        This lets the in-page version switcher discover every version ever generated,
        not just the one being rendered in this run."""
        if not mode_dir.exists():
            return []
        front = f"{prefix}_"
        back = f"_{page}_data.json.br"
        versions = []
        for f in mode_dir.glob(f"{prefix}_*{back}"):
            name = f.name
            if not name.startswith(front) or not name.endswith(back):
                continue
            safe = name[len(front):-len(back)]
            if not safe:
                continue
            if "by_cost" in safe:
                continue
            label = safe.replace("_", ".")
            versions.append((label, safe))

        def vkey(item):
            parts = []
            for p in item[0].split("."):
                try:
                    parts.append(int(p))
                except ValueError:
                    parts.append(0)
            return tuple(parts)

        uniq = sorted(set(versions), key=vkey, reverse=True)
        return [{"label": label, "safe": safe} for label, safe in uniq]

    def _write_versions_manifest(self, mode_dir: Path, prefix: str, page: str) -> None:
        """Writes {prefix}_{page}_versions.json — a small uncompressed manifest the
        in-browser version switcher fetches at runtime. Regenerated every run so that
        even older, previously-generated pages pick up newly added versions."""
        versions = self._discover_versions(mode_dir, prefix, page)
        if not versions:
            return
        self._write_json(mode_dir, f"{prefix}_{page}_versions.json", versions)
        print(f"  [DONE] {prefix}_{page}_versions.json ({len(versions)} version(s))")

    def render_file(self, template_name: str, out_path: Path, context: dict):
        template = self.env.get_template(template_name)
        html = template.render(**context)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(html, encoding="utf-8")
        print(f"  [DONE] {out_path.name} ({out_path.stat().st_size / 1024:.0f} KB)")
    
    
    def generate_jsons(self, mode_key: str, version: str):
        cfg = self.MODE_CONFIG[mode_key]
        print(f"\n[INFO] Generating JSONs for {cfg['full_name']} ({version})...")

        safe_version = version.replace(".", "_")
        mode_dir = self.output_base / cfg["folder"]

        # 1. Characters
        if self._has_data(self.CHAR_TABLE, version, "mode", cfg["char_db_mode"]):
            data = self.fetch_characters(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_characters_data.json.br"
            self._write_brotli_json(mode_dir, filename, data)
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"  [SKIP] No character data found for {cfg['char_db_mode']}.")

        # 2. Archetypes
        if self._has_data(cfg["arch_table"], version):
            data = self.fetch_archetypes(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_archetypes_data.json.br"
            self._write_brotli_json(mode_dir, filename, data)
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"  [SKIP] No archetype data found in {cfg['arch_table']}.")

        # 3. Teams
        if self._has_data(cfg["team_table"], version):
            data = self.fetch_teams(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_teams_data.json.br"
            self._write_brotli_json(mode_dir, filename, data)
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"  [SKIP] No team data found in {cfg['team_table']}.")

        # 4. Duos
        duo_table = cfg.get("duo_table")
        if duo_table and self._has_data(duo_table, version):
            data = self.fetch_duos(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_duos_data.json.br"
            self._write_brotli_json(mode_dir, filename, data)
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"  [SKIP] No duo data found for {mode_key}.")
        
        # 5. By-Cost Teams
        cost_table = cfg.get("cost_team_table")
        if cost_table and self._has_data(cost_table, version):
            data = self.fetch_cost_teams(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_by_cost_teams_data.json.br"
            self._write_brotli_json(mode_dir, filename, data) 
            
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"  [SKIP] No by-cost team data found for {mode_key}.")
            
        # 6. By-Cost Archetypes
        cost_arch_table = cfg.get("cost_archetype_table")
        if cost_arch_table and self._has_data(cost_arch_table, version):
            data = self.fetch_cost_archetypes(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_by_cost_archetypes_data.json.br"
            self._write_brotli_json(mode_dir, filename, data) 
            
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"  [SKIP] No by-cost archetype data found for {mode_key}.")

        # 7. By-Cost Characters
        cost_char_table = cfg.get("cost_char_table")
        if cost_char_table and self._has_data(cost_char_table, version):
            data = self.fetch_cost_chars(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_by_cost_characters_data.json.br"
            self._write_brotli_json(mode_dir, filename, data)
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"  [SKIP] No by-cost character data found for {mode_key}.")

        # 8. By-Cost Characters by Eidolon (cost/max_eidolon-agnostic aggregation)
        cost_char_eid_table = cfg.get("cost_char_eidolon_table")
        if cost_char_eid_table and self._has_data(cost_char_eid_table, version):
            data = self.fetch_cost_chars_by_eidolon(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_by_cost_characters_by_eidolon_data.json.br"
            self._write_brotli_json(mode_dir, filename, data)
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"  [SKIP] No by-cost character (by eidolon) data found for {mode_key}.")

        # 9. By-Cost Characters, no eidolons (character-only, pooled over every eidolon)
        no_eid_table = cfg.get("cost_char_no_eidolon_table")
        if no_eid_table and self._has_data(no_eid_table, version):
            data = self.fetch_cost_chars_no_eidolon(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_by_cost_characters_no_eidolon_data.json.br"
            self._write_brotli_json(mode_dir, filename, data)
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"  [SKIP] No by-cost character (no eidolon) data found for {mode_key}.")

    def orchestrate_json_generation(self):
        for mode in self.MODE_CONFIG.keys():
            for version in self.MODE_CONFIG[mode]["versions"]:
                self.generate_jsons(mode, version)

    def generate_mode(self, mode_key: str, version: str):
        """Back-compat wrapper: data step followed by the pages step, same as
        calling both separately. Prefer generate_data / generate_pages directly
        when you only need one half (see --step on the CLI)."""
        self.generate_data(mode_key, version)
        self.generate_pages(mode_key, version)

    # -- Step A: *_data.json.br only (no HTML) --------------------------------
    # Mirrors generate_pages page-for-page. Split out so the pipeline can
    # regenerate data without re-rendering templates, and vice versa — the
    # same split database_trends_export.py / generate_trends_dashboard.py
    # already have.

    def generate_data(self, mode_key: str, version: str):
        cfg = self.MODE_CONFIG[mode_key]
        print(f"\n[INFO] Generating data (.json.br) for {cfg['full_name']} ({version})...")

        safe_version = version.replace(".", "_")
        mode_dir = self.output_base / cfg["folder"]

        # 1. Characters
        if self._has_data(self.CHAR_TABLE, version, "mode", cfg["char_db_mode"]):
            data = self.fetch_characters(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_characters_data.json.br"
            self._write_brotli_json(mode_dir, filename, data)
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"  [SKIP] No character data found for {cfg['char_db_mode']}.")
        self._write_versions_manifest(mode_dir, cfg["file_prefix"], "characters")

        # 2. Archetypes
        if self._has_data(cfg["arch_table"], version):
            data = self.fetch_archetypes(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_archetypes_data.json.br"
            self._write_brotli_json(mode_dir, filename, data)
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"  [SKIP] No archetype data found in {cfg['arch_table']}.")
        self._write_versions_manifest(mode_dir, cfg["file_prefix"], "archetypes")

        # 3. Teams
        if self._has_data(cfg["team_table"], version):
            data = self.fetch_teams(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_teams_data.json.br"
            self._write_brotli_json(mode_dir, filename, data)
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"  [SKIP] No team data found in {cfg['team_table']}.")
        self._write_versions_manifest(mode_dir, cfg["file_prefix"], "teams")

        # 4. Duos
        duo_table = cfg.get("duo_table")
        if duo_table and self._has_data(duo_table, version):
            data = self.fetch_duos(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_duos_data.json.br"
            self._write_brotli_json(mode_dir, filename, data)
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"  [SKIP] No duo data found for {mode_key}.")
        if duo_table:
            self._write_versions_manifest(mode_dir, cfg["file_prefix"], "duos")

        # 5. By-Cost Teams
        cost_table = cfg.get("cost_team_table")
        if cost_table and self._has_data(cost_table, version):
            data = self.fetch_cost_teams(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_by_cost_teams_data.json.br"
            self._write_brotli_json(mode_dir, filename, data)
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"   [SKIP] No by-cost team data found for {mode_key}.")
        if cost_table:
            self._write_versions_manifest(mode_dir, cfg["file_prefix"], "by_cost_teams")

        # 6. By-Cost Archetypes
        cost_arch_table = cfg.get("cost_archetype_table")
        if cost_arch_table and self._has_data(cost_arch_table, version):
            data = self.fetch_cost_archetypes(cfg, version)
            filename = f"{cfg['file_prefix']}_{safe_version}_by_cost_archetypes_data.json.br"
            self._write_brotli_json(mode_dir, filename, data)
            print(f"  [DONE] {filename} ({len(data)} records)")
        else:
            print(f"   [SKIP] No by-cost archetype data found for {mode_key}.")
        if cost_arch_table:
            self._write_versions_manifest(mode_dir, cfg["file_prefix"], "by_cost_archetypes")

        # 7/8. By-Cost Characters (cost-bracket view + max-eidolon view)
        cost_char_table = cfg.get("cost_char_table")
        cost_char_eid_table = cfg.get("cost_char_eidolon_table")
        if (
            cost_char_table and cost_char_eid_table
            and self._has_data(cost_char_table, version)
            and self._has_data(cost_char_eid_table, version)
        ):
            cost_data = self.fetch_cost_chars(cfg, version)
            eid_data = self.fetch_cost_chars_by_eidolon(cfg, version)
            cost_filename = f"{cfg['file_prefix']}_{safe_version}_by_cost_characters_data.json.br"
            eid_filename = f"{cfg['file_prefix']}_{safe_version}_by_cost_characters_by_eidolon_data.json.br"
            self._write_brotli_json(mode_dir, cost_filename, cost_data)
            self._write_brotli_json(mode_dir, eid_filename, eid_data)
            print(f"  [DONE] {cost_filename} ({len(cost_data)} records)")
            print(f"  [DONE] {eid_filename} ({len(eid_data)} records)")
        else:
            print(f"   [SKIP] No by-cost character data found for {mode_key}.")
        # 9. By-Cost Characters, no eidolons (character-only, pooled over every eidolon).
        # Optional: the page hides its third tab when this file is absent.
        no_eid_table = cfg.get("cost_char_no_eidolon_table")
        if no_eid_table and self._has_data(no_eid_table, version):
            no_eid_data = self.fetch_cost_chars_no_eidolon(cfg, version)
            no_eid_filename = f"{cfg['file_prefix']}_{safe_version}_by_cost_characters_no_eidolon_data.json.br"
            self._write_brotli_json(mode_dir, no_eid_filename, no_eid_data)
            print(f"  [DONE] {no_eid_filename} ({len(no_eid_data)} records)")
        else:
            print(f"   [SKIP] No by-cost character (no eidolon) data found for {mode_key}.")

        if cost_char_table:
            self._write_versions_manifest(mode_dir, cfg["file_prefix"], "by_cost_characters")

    # -- Step B: HTML templates only (assumes *_data.json.br already exist) ---

    def generate_pages(self, mode_key: str, version: str):
        cfg = self.MODE_CONFIG[mode_key]
        print(f"\n[INFO] Processing {cfg['full_name']} ({version})...")

        safe_version = version.replace(".", "_")
        mode_dir = self.output_base / cfg["folder"]

        # Which pages have data? With a DB connection this asks DuckDB (the
        # normal pipeline). With --no-db it only checks that the matching
        # *_data.json.br files exist, so the HTML can be re-rendered without
        # recompiling any statistics.
        def has_data(page_suffix: str, table: str, db_mode: str = None, extra: tuple = ()) -> bool:
            if self.conn is None:
                names = [f"{cfg['file_prefix']}_{safe_version}_{page_suffix}_data.json.br"]
                names += [f"{cfg['file_prefix']}_{safe_version}_{e}_data.json.br" for e in extra]
                return all((mode_dir / name).exists() for name in names)
            if db_mode:
                return self._has_data(table, version, "mode", db_mode)
            return self._has_data(table, version)

        base_context = {
            "version": version,
            "path_prefix": "../",
            "mode_label": cfg["mode_label"],
            "subtitle": cfg["subtitle"],
            "dim_field": cfg["dim_field"],
            "dim_label": cfg["dim_label"],
            "dim_values": cfg["dim_values"],
            "dim_group_labels_json": json.dumps(cfg["dim_group_labels"]),
            "planner_dims_json": json.dumps(cfg.get("planner_dims", cfg["dim_values"])),
            "icons_json": json.dumps(self.icons, ensure_ascii=False),
            "safe_version": safe_version,
            "file_prefix": cfg["file_prefix"],
        }
        
        # Register the lambda function for Jinja context dynamically
        self.env.globals["dim_btn_label"] = cfg["dim_btn_label"]

        # 1. Characters
        if has_data("characters", self.CHAR_TABLE, cfg["char_db_mode"]):
            out_file = self.page_path(mode_dir, cfg, "characters")
            filename = f"{cfg['file_prefix']}_{safe_version}_characters_data.json.br"
            self.render_file("character_stats_template.html.j2", out_file, {
                **base_context,
                "is_legacy": cfg["is_legacy"],
                "data_filename": filename,
                "page_suffix": "characters"
            })
        else:
            print(f"  [SKIP] No character data found for {cfg['char_db_mode']}.")

        # 2. Archetypes
        if has_data("archetypes", cfg["arch_table"]):
            out_file = self.page_path(mode_dir, cfg, "archetypes")
            filename = f"{cfg['file_prefix']}_{safe_version}_archetypes_data.json.br"
            self.render_file("archetypes_template.html.j2", out_file, {
                **base_context,
                "data_filename": filename,
                "page_suffix": "archetypes"
            })
        else:
            print(f"  [SKIP] No archetype data found in {cfg['arch_table']}.")

        # 3. Teams
        if has_data("teams", cfg["team_table"]):
            out_file = self.page_path(mode_dir, cfg, "teams")
            filename = f"{cfg['file_prefix']}_{safe_version}_teams_data.json.br"
            self.render_file("teams_template.html.j2", out_file, {
                **base_context,
                "data_filename": filename,
                "page_suffix": "teams"
            })
        else:
            print(f"  [SKIP] No team data found in {cfg['team_table']}.")

        # 4. Duos
        duo_table = cfg.get("duo_table")
        if duo_table and has_data("duos", duo_table):
            out_file = self.page_path(mode_dir, cfg, "duos")
            filename = f"{cfg['file_prefix']}_{safe_version}_duos_data.json.br"
            self.render_file("duos_template.html.j2", out_file, {
                **base_context,
                "data_filename": filename,
                "page_suffix": "duos"
            })
        else:
            print(f"  [SKIP] No duo data found for {mode_key}.")

        cost_table = cfg.get("cost_team_table")
        if cost_table and has_data("by_cost_teams", cost_table):
            out_file = self.page_path(mode_dir, cfg, "by_cost_teams")
            filename = f"{cfg['file_prefix']}_{safe_version}_by_cost_teams_data.json.br"
            self.render_file("by_cost_teams_template.html.j2", out_file, {
                **base_context,
                "data_filename": filename,
                "page_suffix": "by_cost_teams"
            })
        else:
            print(f"   [SKIP] No by-cost team data found for {mode_key}.")

        cost_arch_table = cfg.get("cost_archetype_table")
        if cost_arch_table and has_data("by_cost_archetypes", cost_arch_table):
            out_file = self.page_path(mode_dir, cfg, "by_cost_archetypes")
            filename = f"{cfg['file_prefix']}_{safe_version}_by_cost_archetypes_data.json.br"
            self.render_file("by_cost_archetypes_template.html.j2", out_file, {
                **base_context,
                "data_filename": filename,
                "page_suffix": "by_cost_archetypes"
            })
        else:
            print(f"   [SKIP] No by-cost archetype data found for {mode_key}.")

        # 7/8. By-Cost Characters — single page, tab-switchable between the
        # cost-bracketed view and the max-eidolon view.
        cost_char_table = cfg.get("cost_char_table")
        cost_char_eid_table = cfg.get("cost_char_eidolon_table")
        if (
            cost_char_table and cost_char_eid_table
            and has_data("by_cost_characters", cost_char_table,
                         extra=("by_cost_characters_by_eidolon",))
        ):
            out_file = self.page_path(mode_dir, cfg, "by_cost_characters")
            cost_filename = f"{cfg['file_prefix']}_{safe_version}_by_cost_characters_data.json.br"
            eid_filename = f"{cfg['file_prefix']}_{safe_version}_by_cost_characters_by_eidolon_data.json.br"
            no_eid_table = cfg.get("cost_char_no_eidolon_table")
            no_eid_name = f"{cfg['file_prefix']}_{safe_version}_by_cost_characters_no_eidolon_data.json.br"
            if no_eid_table and self.conn is None:
                no_eid_ready = (mode_dir / no_eid_name).exists()
            elif no_eid_table:
                no_eid_ready = self._has_data(no_eid_table, version)
            else:
                no_eid_ready = False
            no_eid_filename = no_eid_name if no_eid_ready else None
            self.render_file("by_cost_characters_template.html.j2", out_file, {
                **base_context,
                "data_filename_cost": cost_filename,
                "data_filename_eidolon": eid_filename,
                "data_filename_no_eidolon": no_eid_filename,
                "page_suffix": "by_cost_characters",
            })
        else:
            print(f"   [SKIP] No by-cost character data found for {mode_key}.")

    def generate_index(self, version: str):
        print(f"\n[INFO] Generating Hub Index for {version}...")
        out_file = self.output_base / "index.html"
        self.render_file("index_template.html.j2", out_file, {
            "version": version,
            "path_prefix": "./"
        })

    CHARACTERS_JSON = "characters.json"
    CHARACTERS_TEMPLATE = "characters_index_template.html.j2"
    DASHBOARD_SUFFIX = "_Dashboard.html"

    def generate_characters_index(self, version: str, characters_json_path: Path = None):
        """Rebuilds docs/characters/index.html (the Character Database browser)
        from characters.json + character_icons.json + whatever
        *_Dashboard.html files currently exist in docs/characters/.
        Safe to call even if no character sheets have been generated yet.
        """
        print(f"\n[INFO] Generating Character Database for {version}...")
        characters_dir = self.output_base / "characters"
        if not characters_dir.exists():
            print(f"  [SKIP] {characters_dir} does not exist yet.")
            return

        meta_path = characters_json_path or Path(self.CHARACTERS_JSON)
        if not meta_path.exists():
            print(f"  [WARN] {meta_path} not found — character badges will be skipped.")
            meta = {}
        else:
            with open(meta_path, encoding="utf-8") as f:
                meta = json.load(f)

        names = sorted(
            f.name[: -len(self.DASHBOARD_SUFFIX)]
            for f in characters_dir.glob(f"*{self.DASHBOARD_SUFFIX}")
        )
        if not names:
            print(f"  [SKIP] No *{self.DASHBOARD_SUFFIX} files found in {characters_dir}.")
            return

        records, missing_meta, missing_icon = [], [], []
        for name in names:
            m = meta.get(name)
            icon = self.icons.get(name)
            if m is None:
                missing_meta.append(name)
            if icon is None:
                missing_icon.append(name)
            records.append({
                "name": name,
                "file": f"{name}{self.DASHBOARD_SUFFIX}",
                "icon": icon,
                "path": m.get("path") if m else None,
                "element": m.get("element") if m else None,
                "rarity": m.get("rarity") if m else None,
                "role": m.get("role") if m else [],
                "release_phase": m.get("release_phase") if m else None,
                "id": m.get("id") if m else None,
            })

        if missing_meta:
            print(f"  [WARN] Missing characters.json entry for: {', '.join(missing_meta)}")
        if missing_icon:
            print(f"  [WARN] Missing character_icons.json entry for: {', '.join(missing_icon)}")

        records.sort(key=lambda r: r["name"])
        out_file = characters_dir / "index.html"
        self.render_file(self.CHARACTERS_TEMPLATE, out_file, {
            "version": version,
            "characters": records,
            "characters_json": json.dumps(records, ensure_ascii=False),
        })

    def close(self):
        if self.conn is not None:
            self.conn.close()

# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Generate comprehensive HSR dashboards.")
    parser.add_argument("--version", "-v", required=True, help="Target game version (e.g., 4.3.1)")
    parser.add_argument("--db", default=os.getenv("DB_File", "hsr.duckdb"), help="Path to DuckDB file")
    parser.add_argument("--icons", default="character_icons.json", help="Path to character icons JSON")
    parser.add_argument("--template-dir", default=str(Path(__file__).parent), help="Dir containing .j2 templates")
    parser.add_argument("--output", "-o", default="./docs", help="Root output directory (docs/)")
    parser.add_argument(
        "--step", choices=["data", "pages", "all"], default="all",
        help="'data': write *_data.json.br only. 'pages': render HTML templates only "
             "(the matching *_data.json.br files must already exist). 'all' (default): both, "
             "same as the old single-pass behavior."
    )

    parser.add_argument(
        "--no-db", action="store_true",
        help="Pages step only: render HTML whenever the matching *_data.json.br already "
             "exists in docs/, without opening DuckDB or recompiling any statistics."
    )

    args = parser.parse_args()
    if args.no_db and args.step != "pages":
        parser.error("--no-db only makes sense with --step pages")

    generator = DashboardGenerator(
        db_path=Path(args.db),
        icons_path=Path(args.icons),
        template_dir=Path(args.template_dir),
        output_base=Path(args.output),
        connect=not args.no_db,
    )

    try:
        for mode in generator.MODE_CONFIG:
            if not generator.MODE_CONFIG[mode]["is_legacy"]:
                if args.step in ("data", "all"):
                    generator.generate_data(mode, args.version)
                if args.step in ("pages", "all"):
                    generator.generate_pages(mode, args.version)

        # Index/character-database steps only make sense once pages exist.
        if args.step in ("pages", "all"):
            # Generate the root routing hub
            generator.generate_index(args.version)

            # Generate the Character Database browser (docs/characters/index.html)
            generator.generate_characters_index(args.version)

        print("\n[SUCCESS] Pipeline complete.")
    finally:
        generator.close()

if __name__ == "__main__":
    main()
    # parser = argparse.ArgumentParser(description="Generate comprehensive HSR dashboards.")
    # parser.add_argument("--db", default=os.getenv("DB_File", "hsr.duckdb"), help="Path to DuckDB file")
    # parser.add_argument("--icons", default="character_icons.json", help="Path to character icons JSON")
    # parser.add_argument("--template-dir", default=str(Path(__file__).parent), help="Dir containing .j2 templates")
    # parser.add_argument("--output", "-o", default="./docs", help="Root output directory (docs/)")
    
    # args = parser.parse_args()

    # generator = DashboardGenerator(
    #     db_path=Path(args.db),
    #     icons_path=Path(args.icons),
    #     template_dir=Path(args.template_dir),
    #     output_base=Path(args.output)
    # )
    # try:
    #     # Generate all modes iteratively
         
    #     generator.orchestrate_json_generation()
        
        

    #     print("\n[SUCCESS] Pipeline complete.")
    # finally:
    #     generator.close()