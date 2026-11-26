import duckdb
import polars as pl
import os
from dotenv import load_dotenv

load_dotenv()


class HonkaiDuosSummaryAnalyzer:
    def __init__(self, db_name=os.getenv("DB_File")):
        self.db_path = db_name
        self.tasks = [
            {
                "mode":      "MOC",
                "table":     "moc_stats_duos",
                "score_wc":  "Average_Cycles_Without_Consequent",
                "floors":    [10, 12],   # floor 10 (legacy) and 12 treated as same stage
                "perf":      "MIN",
                "node_col":  "node",
                "node_val":  "0",
            },
            {
                "mode":      "APOC",
                "table":     "apoc_stats_duos",
                "score_wc":  "Average_Scores_Without_Consequent",
                "floors":    [4],
                "perf":      "MAX",
                "node_col":  "node",
                "node_val":  "0",
            },
            {
                "mode":      "PURE_FICTION",
                "table":     "pure_fiction_stats_duos",
                "score_wc":  "Average_Points_Without_Consequent",
                "floors":    [4],
                "perf":      "MAX",
                "node_col":  "node",
                "node_val":  "0",
            },
            {
                "mode":      "ANOMALY_F0",
                "table":     "anomaly_stats_duos",
                "score_wc":  "Average_Cycles_Without_Consequent",
                "floors":    [0],
                "perf":      "MIN",
                "node_col":  None,
                "node_val":  None,
            },
            {
                "mode":      "ANOMALY_F4",
                "table":     "anomaly_stats_duos",
                "score_wc":  "Average_Cycles_Without_Consequent",
                "floors":    [4],
                "perf":      "MIN",
                "node_col":  None,
                "node_val":  None,
            },
            {
                "mode":      "ANOMALY_F5",
                "table":     "anomaly_stats_duos",
                "score_wc":  "Average_Cycles_Without_Consequent",
                "floors":    [5],
                "perf":      "MIN",
                "node_col":  None,
                "node_val":  None,
            },
        ]

    @staticmethod
    def _floor_filter(floors: list) -> str:
        if len(floors) == 1:
            return f"AND floor = {floors[0]}"
        return f"AND floor IN ({', '.join(str(f) for f in floors)})"

    WC_METRICS = (
        "Simple_Avg_Score_Without_Consequent",
        "Weighted_Avg_Score_Without_Consequent",
        "Total_Samples_Without_Consequent",
        "Sustain_Percentage_Without_Consequent",
        "Full_Star_Rate_pct_Without_Consequent",
    )

    @classmethod
    def _wc_block(cls, task, has_wc: bool) -> str:
        """SELECT fragment carrying the without-consequent baselines.

        Falls back to NULLs when the table predates those columns (or the
        mode has no score column at all) so the union schema stays stable.
        """
        score   = task["score_wc"]
        samples = "Samples_Without_Consequent"
        if has_wc and score:
            exprs = [
                f"ROUND(AVG({score}), 2)",
                f"ROUND(SUM({score} * {samples}) / NULLIF(SUM({samples}), 0), 2)",
                f"SUM({samples})",
                f"ROUND(100.0 * SUM(Sustains_Without_Consequent) / NULLIF(SUM({samples}), 0), 2)",
                f"ROUND(100.0 * SUM(Total_Full_Clears_Without_Consequent) / NULLIF(SUM({samples}), 0), 2)",
            ]
        else:
            exprs = [
                f"CAST(NULL AS {dtype})"
                for dtype in (
                    "DOUBLE",      # Simple_Avg_Score_Without_Consequent
                    "DOUBLE",      # Weighted_Avg_Score_Without_Consequent
                    "HUGEINT",     # Total_Samples_Without_Consequent (SUM of BIGINT)
                    "DOUBLE",      # Sustain_Percentage_Without_Consequent
                    "DOUBLE",      # Full_Star_Rate_pct_Without_Consequent
                )
            ]
        return ",\n                ".join(
            f"{expr:<72} AS {name}"
            for expr, name in zip(exprs, cls.WC_METRICS)
        )

    @staticmethod
    def _table_columns(con, table: str) -> set:
        try:
            rows = con.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'main' AND table_name = ?", [table]
            ).fetchall()
            return {r[0] for r in rows}
        except Exception:
            return set()

    def _has_wc_columns(self, con, table: str, score_col: str) -> bool:
        cols = self._table_columns(con, table)
        if not cols:            # missing table: let the real query raise
            return True
        needed = {
            score_col,
            "Samples_Without_Consequent",
            "Sustains_Without_Consequent",
            "Total_Full_Clears_Without_Consequent",
        }
        return needed <= cols

    def _generate_query(self, task, limit_recent=False, has_wc=True):
        wc_block = self._wc_block(task, has_wc)
        node_filter = (
            f"AND {task['node_col']} = {task['node_val']}"
            if task["node_col"] is not None
            else ""
        )
        floor_filter = self._floor_filter(task["floors"])

        recent_filter = ""
        if limit_recent:
            recent_filter = (
                f"AND version IN ("
                f"SELECT DISTINCT version FROM {task['table']} "
                f"ORDER BY version DESC LIMIT 3)"
            )

        return f"""
            SELECT
                '{task['mode']}' AS Game_Mode,
                at_eidolon_level,
                up_to_eidolon_level,
                Antecedent,
                Consequent,

                -- Appearance Rate
                ROUND(AVG(Appearance_Rate_pct), 4)                                     AS Simple_Avg_Appearance_Rate,
                ROUND(SUM(Appearance_Rate_pct * Samples) / NULLIF(SUM(Samples), 0), 4) AS Weighted_Avg_Appearance_Rate,
                ( SUM(Samples) / SUM(Samples / Appearance_Rate_pct ))                  AS Real_Appearance_Rate,

                -- Confidence
                ROUND(AVG(Confidence), 4)                                               AS Simple_Avg_Confidence,
                ROUND(SUM(Confidence * Samples) / NULLIF(SUM(Samples), 0), 4)           AS Weighted_Avg_Confidence,
                ROUND( SUM(Samples) / SUM(Samples / Confidence) , 4)                    AS Real_Confidence,
                

                -- Association metrics
                ROUND(AVG(Lift), 4)                                                     AS Simple_Avg_Lift,
                ROUND(MEDIAN(Lift), 4)                                                  AS Median_Lift,
                ROUND(SUM(Lift * Samples) / NULLIF(SUM(Samples), 0), 4)                 AS Weighted_Avg_Lift,
                ROUND(AVG(Leverage), 4)                                                 AS Simple_Avg_Leverage,
                ROUND(AVG(Conviction), 4)                                               AS Simple_Avg_Conviction,
                ROUND(MEDIAN(Conviction), 4)                                            AS Median_Conviction,
                ROUND(AVG(Zhang), 4)                                                    AS Simple_Avg_Zhang,
                ROUND(AVG(Certainty), 4)                                                AS Simple_Avg_Certainty,
                ROUND(AVG(Jaccard), 4)                                                  AS Simple_Avg_Jaccard,

                -- Score metrics
                ROUND(AVG(Average_Score), 2)                                            AS Simple_Avg_Score,
                ROUND(SUM(Average_Score * Samples) / NULLIF(SUM(Samples), 0), 2)        AS Weighted_Avg_Score,
                {task['perf']}(Average_Score)                                            AS Best_Version_Avg,
                ROUND(AVG(Median_Score), 2)                                             AS Simple_Avg_Median_Score,
                ROUND(AVG(Std_Dev), 4)                                                  AS Avg_Std_Dev,

                -- Without-consequent baselines (same player, but the duo broken up)
                {wc_block},

                -- Metadata
                SUM(Samples)                                                            AS Total_Samples,
                ROUND(
                    100.0 * SUM(Total_Sustains) / NULLIF(SUM(Samples), 0),      
                    2
                )                                                                       AS Sustain_Percentage,                                   
                ROUND(
                    100.0 * SUM(Total_Full_Clears) / NULLIF(SUM(Samples), 0),
                    2
                )                                                                      AS Full_Star_Rate_pct,
                STRING_AGG(DISTINCT version, ', ' ORDER BY version DESC)                AS Versions_Used
            FROM {task['table']}
            WHERE Samples > 0
              {floor_filter}
              {node_filter}
              {recent_filter}
            GROUP BY 1, 2, 3, 4,5
        """

    def run_analysis(self):
        con = duckdb.connect(self.db_path)
        all_history = []
        all_recent  = []

        wc_cache = {}

        for task in self.tasks:
            try:
                table = task["table"]
                if table not in wc_cache:
                    wc_cache[table] = self._has_wc_columns(con, table, task["score_wc"])
                    if not wc_cache[table]:
                        print(f"  ~ {table} has no without-consequent columns yet; filling NULLs")
                has_wc = wc_cache[table]

                df_h = con.execute(self._generate_query(task, limit_recent=False, has_wc=has_wc)).pl()
                if not df_h.is_empty():
                    all_history.append(df_h)

                df_r = con.execute(self._generate_query(task, limit_recent=True, has_wc=has_wc)).pl()
                if not df_r.is_empty():
                    all_recent.append(df_r)

                print(f"  + Successfully aggregated {task['mode']}")
            except Exception as e:
                print(f"  ! Error on {task['mode']}: {e}")

        con.execute("BEGIN TRANSACTION")
        try:
            if all_history:
                full_df = pl.concat(all_history)
                con.execute("DROP TABLE IF EXISTS duos_meta_summary")
                con.execute("CREATE TABLE duos_meta_summary AS SELECT * FROM full_df")
                print(f"\n  Wrote duos_meta_summary ({len(full_df):,} rows)")

            if all_recent:
                recent_df = pl.concat(all_recent)
                con.execute("DROP TABLE IF EXISTS duos_recent_meta_summary")
                con.execute("CREATE TABLE duos_recent_meta_summary AS SELECT * FROM recent_df")
                print(f"  Wrote duos_recent_meta_summary ({len(recent_df):,} rows)")

            con.execute("COMMIT")
            print(
                "\n>>> Analysis complete. "
                "Tables 'duos_meta_summary' and 'duos_recent_meta_summary' are ready."
            )
        except Exception as e:
            con.execute("ROLLBACK")
            print(f"\n>>> Error during DB write: {e}")
        finally:
            con.close()


if __name__ == "__main__":
    analyzer = HonkaiDuosSummaryAnalyzer()
    analyzer.run_analysis()
